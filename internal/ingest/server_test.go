package ingest

import (
	"context"
	"errors"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/twmb/franz-go/pkg/kgo"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"

	pulsewirev1 "github.com/csjony/pulsewire/gen/pulsewire/v1"
	"github.com/csjony/pulsewire/internal/auth"
	"github.com/csjony/pulsewire/internal/guard"
	"github.com/csjony/pulsewire/internal/queue"
)

type fakeLimiter struct {
	allow bool
	err   error
	taken int
}

func (f *fakeLimiter) Allow(_ context.Context, _ string, n int) (bool, time.Duration, error) {
	f.taken += n
	return f.allow, 250 * time.Millisecond, f.err
}

// fakeDedup keeps the same promises as guard.Deduper, without Redis.
type fakeDedup struct {
	mu       sync.Mutex
	state    map[string]guard.Claim
	released []string
}

func (f *fakeDedup) Claim(_ context.Context, tenant, _ string, ids []string, now time.Time) ([]guard.Claim, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([]guard.Claim, len(ids))
	for i, id := range ids {
		c, known := f.state[tenant+"/"+id]
		if !known {
			c = guard.Claim{State: guard.Claimed, At: now}
			f.state[tenant+"/"+id] = guard.Claim{State: guard.InFlight, At: now}
		}
		out[i] = c
	}
	return out, nil
}

func (f *fakeDedup) Confirm(ctx context.Context, tenant string, ids []string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, id := range ids {
		f.state[tenant+"/"+id] = guard.Claim{State: guard.Stored}
	}
	return ctx.Err()
}

func (f *fakeDedup) Release(ctx context.Context, tenant, _ string, ids []string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, id := range ids {
		delete(f.state, tenant+"/"+id)
		f.released = append(f.released, id)
	}
	return ctx.Err()
}

type fakeProducer struct {
	failIDs map[string]bool
	block   chan struct{} // when set, Produce waits for it
	started chan struct{}
	once    sync.Once
	sent    []*pulsewirev1.Event
}

func (f *fakeProducer) Produce(ctx context.Context, records []*kgo.Record) []error {
	if f.block != nil {
		f.once.Do(func() { close(f.started) })
		<-f.block
	}
	errs := make([]error, len(records))
	for i, r := range records {
		if errs[i] = ctx.Err(); errs[i] != nil {
			continue
		}
		ev, err := queue.Decode(r)
		if err != nil {
			errs[i] = err
			continue
		}
		if f.failIDs[ev.GetId()] {
			errs[i] = errors.New("broker down")
			continue
		}
		f.sent = append(f.sent, ev)
	}
	return errs
}

type harness struct {
	client   pulsewirev1.IngestServiceClient
	limiter  *fakeLimiter
	dedup    *fakeDedup
	producer *fakeProducer
}

var fixedNow = time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)

func newHarness(t *testing.T) *harness {
	t.Helper()
	h := &harness{
		limiter:  &fakeLimiter{allow: true},
		dedup:    &fakeDedup{state: map[string]guard.Claim{}},
		producer: &fakeProducer{failIDs: map[string]bool{}},
	}
	keys, err := auth.ParseKeys("acme=" + auth.HashKey("key-acme"))
	if err != nil {
		t.Fatal(err)
	}
	srv := grpc.NewServer(grpc.InTapHandle(keys.TapHandle), grpc.UnaryInterceptor(keys.UnaryInterceptor()))
	pulsewirev1.RegisterIngestServiceServer(srv, &Server{
		Topic: "events", Limiter: h.limiter, Dedup: h.dedup, Producer: h.producer,
		Metrics: NewMetrics(prometheus.NewRegistry()),
		Now:     func() time.Time { return fixedNow },
	})
	lis := bufconn.Listen(1 << 20)
	go func() { _ = srv.Serve(lis) }()
	t.Cleanup(srv.Stop)
	conn, err := grpc.NewClient("passthrough:///bufnet",
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return lis.DialContext(ctx) }),
		grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	h.client = pulsewirev1.NewIngestServiceClient(conn)
	return h
}

func authed() context.Context {
	return metadata.AppendToOutgoingContext(context.Background(), auth.Header, "key-acme")
}

func ev(id string) *pulsewirev1.Event {
	return &pulsewirev1.Event{Id: id, TenantId: "acme", Type: "page.viewed"}
}

func TestPublishAcceptsThenDuplicates(t *testing.T) {
	h := newHarness(t)
	resp, err := h.client.Publish(authed(), &pulsewirev1.PublishRequest{Event: ev("evt_00000001")})
	if err != nil {
		t.Fatal(err)
	}
	if resp.GetResult().GetStatus() != pulsewirev1.Status_STATUS_ACCEPTED {
		t.Fatalf("status = %v", resp.GetResult().GetStatus())
	}
	resp, err = h.client.Publish(authed(), &pulsewirev1.PublishRequest{Event: ev("evt_00000001")})
	if err != nil {
		t.Fatal(err)
	}
	if resp.GetResult().GetStatus() != pulsewirev1.Status_STATUS_DUPLICATE {
		t.Fatalf("second status = %v", resp.GetResult().GetStatus())
	}
	if len(h.producer.sent) != 1 {
		t.Fatalf("produced %d events, want 1", len(h.producer.sent))
	}
	if got := h.producer.sent[0].GetOccurredAt().AsTime(); !got.Equal(fixedNow) {
		t.Fatalf("occurred_at = %v, want receive time", got)
	}
}

func TestPublishErrorsMapToCodes(t *testing.T) {
	h := newHarness(t)
	ctx := authed()

	if _, err := h.client.Publish(context.Background(), &pulsewirev1.PublishRequest{Event: ev("evt_00000001")}); status.Code(err) != codes.Unauthenticated {
		t.Errorf("no key: %v", err)
	}
	if _, err := h.client.Publish(ctx, &pulsewirev1.PublishRequest{Event: ev("x")}); status.Code(err) != codes.InvalidArgument {
		t.Errorf("bad id: %v", err)
	}
	other := ev("evt_00000002")
	other.TenantId = "globex"
	if _, err := h.client.Publish(ctx, &pulsewirev1.PublishRequest{Event: other}); status.Code(err) != codes.PermissionDenied {
		t.Errorf("other tenant: %v", err)
	}
	h.limiter.allow = false
	if _, err := h.client.Publish(ctx, &pulsewirev1.PublishRequest{Event: ev("evt_00000003")}); status.Code(err) != codes.ResourceExhausted {
		t.Errorf("rate limited: %v", err)
	}
	h.limiter.allow, h.limiter.err = true, errors.New("redis down")
	if _, err := h.client.Publish(ctx, &pulsewirev1.PublishRequest{Event: ev("evt_00000004")}); status.Code(err) != codes.Unavailable {
		t.Errorf("redis down: %v", err)
	}
}

func TestProduceFailureReleasesIDForRetry(t *testing.T) {
	h := newHarness(t)
	h.producer.failIDs["evt_00000009"] = true
	_, err := h.client.Publish(authed(), &pulsewirev1.PublishRequest{Event: ev("evt_00000009")})
	if status.Code(err) != codes.Unavailable {
		t.Fatalf("err = %v, want Unavailable", err)
	}
	if len(h.dedup.released) != 1 {
		t.Fatalf("released = %v", h.dedup.released)
	}
	delete(h.producer.failIDs, "evt_00000009")
	resp, err := h.client.Publish(authed(), &pulsewirev1.PublishRequest{Event: ev("evt_00000009")})
	if err != nil || resp.GetResult().GetStatus() != pulsewirev1.Status_STATUS_ACCEPTED {
		t.Fatalf("retry: %v %v", resp, err)
	}
}

func TestPublishBatchPerEventResults(t *testing.T) {
	h := newHarness(t)
	bad := ev("evt_bad")
	foreign := ev("evt_00000020")
	foreign.TenantId = "globex"
	resp, err := h.client.PublishBatch(authed(), &pulsewirev1.PublishBatchRequest{Events: []*pulsewirev1.Event{
		ev("evt_00000010"), bad, ev("evt_00000010"), foreign, ev("evt_00000011"),
	}})
	if err != nil {
		t.Fatal(err)
	}
	want := []pulsewirev1.Status{
		pulsewirev1.Status_STATUS_ACCEPTED,
		pulsewirev1.Status_STATUS_REJECTED,
		pulsewirev1.Status_STATUS_DUPLICATE,
		pulsewirev1.Status_STATUS_REJECTED,
		pulsewirev1.Status_STATUS_ACCEPTED,
	}
	for i, r := range resp.GetResults() {
		if r.GetStatus() != want[i] {
			t.Errorf("result %d = %v (%s), want %v", i, r.GetStatus(), r.GetError(), want[i])
		}
	}
	// Tokens are taken for the three valid events, not the two invalid ones.
	if h.limiter.taken != 3 {
		t.Errorf("tokens taken = %d, want 3", h.limiter.taken)
	}
}

func TestPublishBatchRateLimitedCarriesRetryAfter(t *testing.T) {
	h := newHarness(t)
	h.limiter.allow = false
	resp, err := h.client.PublishBatch(authed(), &pulsewirev1.PublishBatchRequest{Events: []*pulsewirev1.Event{ev("evt_00000030")}})
	if err != nil {
		t.Fatal(err)
	}
	if r := resp.GetResults()[0]; r.GetStatus() != pulsewirev1.Status_STATUS_REJECTED || r.GetRetryAfterMs() != 250 {
		t.Fatalf("result = %v", r)
	}
}

func TestPublishBatchSizeLimits(t *testing.T) {
	h := newHarness(t)
	if _, err := h.client.PublishBatch(authed(), &pulsewirev1.PublishBatchRequest{}); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("empty batch: %v", err)
	}
	big := make([]*pulsewirev1.Event, 501)
	for i := range big {
		big[i] = ev("evt_00000001")
	}
	if _, err := h.client.PublishBatch(authed(), &pulsewirev1.PublishBatchRequest{Events: big}); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("oversized batch: %v", err)
	}
}

// A client that gives up waiting retries. By then the event must be either
// stored or free to be written again, never "duplicate" without being stored.
func TestACallerThatHangsUpGetsTheTruthOnRetry(t *testing.T) {
	h := newHarness(t)
	h.producer.block, h.producer.started = make(chan struct{}), make(chan struct{})
	ctx, cancel := context.WithCancel(authed())
	done := make(chan error, 1)
	go func() {
		_, err := h.client.Publish(ctx, &pulsewirev1.PublishRequest{Event: ev("evt_00000040")})
		done <- err
	}()
	<-h.producer.started
	cancel()
	if err := <-done; status.Code(err) != codes.Canceled {
		t.Fatalf("first call: %v", err)
	}

	// The first write is still running: no answer yet, so "try again", not "duplicate".
	_, err := h.client.Publish(authed(), &pulsewirev1.PublishRequest{Event: ev("evt_00000040")})
	if status.Code(err) != codes.Unavailable {
		t.Fatalf("retry during the write: %v, want Unavailable", err)
	}

	close(h.producer.block)
	deadline := time.Now().Add(5 * time.Second)
	for {
		resp, err := h.client.Publish(authed(), &pulsewirev1.PublishRequest{Event: ev("evt_00000040")})
		if err == nil {
			if got := resp.GetResult().GetStatus(); got != pulsewirev1.Status_STATUS_DUPLICATE {
				t.Fatalf("retry after the write: %v", got)
			}
			break
		}
		if time.Now().After(deadline) {
			t.Fatal(err)
		}
		time.Sleep(5 * time.Millisecond)
	}
	if len(h.producer.sent) != 1 {
		t.Fatalf("written %d times, want 1", len(h.producer.sent))
	}
}

func TestARetryWithoutATimestampKeepsTheFirstOne(t *testing.T) {
	h := newHarness(t)
	// An earlier request saw the event a minute ago and died before answering.
	seen := fixedNow.Add(-time.Minute)
	h.dedup.state["acme/evt_00000050"] = guard.Claim{State: guard.Claimed, At: seen}
	if _, err := h.client.Publish(authed(), &pulsewirev1.PublishRequest{Event: ev("evt_00000050")}); err != nil {
		t.Fatal(err)
	}
	if got := h.producer.sent[0].GetOccurredAt().AsTime(); !got.Equal(seen) {
		t.Fatalf("occurred_at = %v, want %v, so that both copies are one row", got, seen)
	}
}

func TestARepeatInABatchSharesTheFirstOnesFate(t *testing.T) {
	h := newHarness(t)
	h.producer.failIDs["evt_00000060"] = true
	resp, err := h.client.PublishBatch(authed(), &pulsewirev1.PublishBatchRequest{Events: []*pulsewirev1.Event{ev("evt_00000060"), ev("evt_00000060")}})
	if err != nil {
		t.Fatal(err)
	}
	for i, r := range resp.GetResults() {
		if r.GetStatus() != pulsewirev1.Status_STATUS_REJECTED {
			t.Errorf("result %d = %v; the event was not stored", i, r.GetStatus())
		}
	}
}
