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

func TestDeduper(t *testing.T) {
	rdb := testRedis(t)
	d := NewDeduper(rdb, time.Minute)
	ctx := context.Background()
	first, err := d.Claim(ctx, "acme", "evt_00000001")
	if err != nil || !first {
		t.Fatalf("first claim: %v %v", first, err)
	}
	again, _ := d.Claim(ctx, "acme", "evt_00000001")
	if again {
		t.Fatal("second claim succeeded")
	}
	other, _ := d.Claim(ctx, "globex", "evt_00000001")
	if !other {
		t.Fatal("same id in another tenant was refused")
	}
	if err := d.Release(ctx, "acme", "evt_00000001"); err != nil {
		t.Fatal(err)
	}
	if ok, _ := d.Claim(ctx, "acme", "evt_00000001"); !ok {
		t.Fatal("claim after release refused")
	}
}

func TestNewRateLimiterRejectsZero(t *testing.T) {
	if _, err := NewRateLimiter(nil, Limit{}, nil); err == nil {
		t.Fatal("want error")
	}
}
