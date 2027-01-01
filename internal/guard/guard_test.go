package guard

import (
	"context"
	"os"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
)

// These tests need a real Redis because the limiter is a Lua script.
// Set PULSEWIRE_TEST_REDIS (for example localhost:6379) to run them.
func testRedis(t *testing.T) *redis.Client {
	t.Helper()
	addr := os.Getenv("PULSEWIRE_TEST_REDIS")
	if addr == "" {
		t.Skip("PULSEWIRE_TEST_REDIS not set")
	}
	rdb := redis.NewClient(&redis.Options{Addr: addr, DB: 15})
	t.Cleanup(func() { _ = rdb.Close() })
	if err := rdb.FlushDB(context.Background()).Err(); err != nil {
		t.Fatal(err)
	}
	return rdb
}

func TestRateLimiterBurstThenRefuse(t *testing.T) {
	rdb := testRedis(t)
	rl, err := NewRateLimiter(rdb, Limit{PerSecond: 1, Burst: 5}, nil)
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	for i := range 5 {
		ok, _, err := rl.Allow(ctx, "acme", 1)
		if err != nil || !ok {
			t.Fatalf("call %d: ok=%v err=%v", i, ok, err)
		}
	}
	ok, retry, err := rl.Allow(ctx, "acme", 1)
	if err != nil {
		t.Fatal(err)
	}
	if ok {
		t.Fatal("sixth call allowed, want refused")
	}
	if retry <= 0 || retry > time.Second {
		t.Fatalf("retry = %v, want (0, 1s]", retry)
	}
	// Another tenant has its own bucket.
	if ok, _, _ := rl.Allow(ctx, "globex", 1); !ok {
		t.Fatal("other tenant refused")
	}
}

func TestRateLimiterOverride(t *testing.T) {
	rdb := testRedis(t)
	rl, _ := NewRateLimiter(rdb, Limit{PerSecond: 1, Burst: 1}, map[string]Limit{"bigco": {PerSecond: 100, Burst: 50}})
	ok, _, err := rl.Allow(context.Background(), "bigco", 50)
	if err != nil || !ok {
		t.Fatalf("override not applied: ok=%v err=%v", ok, err)
	}
}

func claimOne(t *testing.T, d *Deduper, tenant, token string, at time.Time) Claim {
	t.Helper()
	c, err := d.Claim(context.Background(), tenant, token, []string{"evt_00000001"}, at)
	if err != nil || len(c) != 1 {
		t.Fatalf("claim: %v %v", c, err)
	}
	return c[0]
}

func TestDedupHoldsThenStores(t *testing.T) {
	rdb := testRedis(t)
	// The first call has to load the scripts.
	if err := rdb.ScriptFlush(context.Background()).Err(); err != nil {
		t.Fatal(err)
	}
	d := NewDeduper(rdb, time.Minute, time.Minute)
	ctx, now := context.Background(), time.UnixMilli(1_790_000_000_123).UTC()
	ids := []string{"evt_00000001"}

	if c := claimOne(t, d, "acme", "a", now); c.State != Claimed || !c.At.Equal(now) {
		t.Fatalf("first claim: %+v", c)
	}
	if c := claimOne(t, d, "acme", "b", now.Add(time.Second)); c.State != InFlight {
		t.Fatalf("claim while it is being written: %+v", c)
	}
	if c := claimOne(t, d, "globex", "c", now); c.State != Claimed {
		t.Fatalf("same id in another tenant: %+v", c)
	}
	if err := d.Confirm(ctx, "acme", ids); err != nil {
		t.Fatal(err)
	}
	if c := claimOne(t, d, "acme", "b", now); c.State != Stored {
		t.Fatalf("claim after confirm: %+v", c)
	}
	// Nobody can release an id that is stored.
	if err := d.Release(ctx, "acme", "a", ids); err != nil {
		t.Fatal(err)
	}
	if c := claimOne(t, d, "acme", "b", now); c.State != Stored {
		t.Fatalf("claim after a late release: %+v", c)
	}
}

func TestDedupReleaseIsForTheOwnerOnly(t *testing.T) {
	d := NewDeduper(testRedis(t), time.Minute, time.Minute)
	ctx, now := context.Background(), time.UnixMilli(1_790_000_000_000).UTC()
	claimOne(t, d, "acme", "a", now)
	if err := d.Release(ctx, "acme", "b", []string{"evt_00000001"}); err != nil {
		t.Fatal(err)
	}
	if c := claimOne(t, d, "acme", "b", now); c.State != InFlight {
		t.Fatalf("another request's release freed the id: %+v", c)
	}
	if err := d.Release(ctx, "acme", "a", []string{"evt_00000001"}); err != nil {
		t.Fatal(err)
	}
	// The retry gets the id, and the time it was first seen.
	if c := claimOne(t, d, "acme", "b", now.Add(time.Hour)); c.State != Claimed || !c.At.Equal(now) {
		t.Fatalf("claim after release: %+v", c)
	}
}

// The process that claimed the id died. Its event may or may not be in Kafka,
// so the retry must be accepted, not called a duplicate.
func TestDedupHoldEndsWhenTheWriterDies(t *testing.T) {
	d := NewDeduper(testRedis(t), time.Minute, 50*time.Millisecond)
	now := time.UnixMilli(1_790_000_000_000).UTC()
	claimOne(t, d, "acme", "a", now)
	time.Sleep(80 * time.Millisecond)
	if c := claimOne(t, d, "acme", "b", now.Add(time.Hour)); c.State != Claimed || !c.At.Equal(now) {
		t.Fatalf("claim after the hold: %+v", c)
	}
}

func BenchmarkDedupClaimBatchOf500(b *testing.B) {
	addr := os.Getenv("PULSEWIRE_TEST_REDIS")
	if addr == "" {
		b.Skip("PULSEWIRE_TEST_REDIS not set")
	}
	d := NewDeduper(redis.NewClient(&redis.Options{Addr: addr, DB: 15}), time.Minute, time.Minute)
	for b.Loop() {
		ids := make([]string, 500)
		for i := range ids {
			ids[i] = NewToken()
		}
		if _, err := d.Claim(context.Background(), "bench", "t", ids, time.Now()); err != nil {
			b.Fatal(err)
		}
	}
}

func TestNewRateLimiterRejectsZero(t *testing.T) {
	if _, err := NewRateLimiter(nil, Limit{}, nil); err == nil {
		t.Fatal("want error")
	}
}
