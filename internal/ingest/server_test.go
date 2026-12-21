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

type fakeDedup struct {
	mu       sync.Mutex
	seen     map[string]bool
	released []string
}

func (f *fakeDedup) Claim(_ context.Context, tenant, id string) (bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	k := tenant + "/" + id
	if f.seen[k] {
		return false, nil
	}
	f.seen[k] = true
	return true, nil
}

func (f *fakeDedup) Release(_ context.Context, tenant, id string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	delete(f.seen, tenant+"/"+id)
	f.released = append(f.released, id)
	return nil
}

type fakeProducer struct {
	failIDs map[string]bool
	sent    []*pulsewirev1.Event
}

func (f *fakeProducer) Produce(_ context.Context, records []*kgo.Record) []error {
	errs := make([]error, len(records))
	for i, r := range records {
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
		dedup:    &fakeDedup{seen: map[string]bool{}},
		producer: &fakeProducer{failIDs: map[string]bool{}},
	}
	keys, err := auth.ParseKeys("acme=" + auth.HashKey("key-acme"))
	if err != nil {
		t.Fatal(err)
	}
	srv := grpc.NewServer(grpc.UnaryInterceptor(keys.UnaryInterceptor()))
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
