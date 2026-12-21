package sink

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/twmb/franz-go/pkg/kgo"
	"google.golang.org/protobuf/types/known/timestamppb"

	pulsewirev1 "github.com/csjony/pulsewire/gen/pulsewire/v1"
	"github.com/csjony/pulsewire/internal/queue"
)

type fakeClient struct {
	mu        sync.Mutex
	batches   [][]*kgo.Record
	committed []*kgo.Record
	produced  []*kgo.Record
	cancel    context.CancelFunc
}

func (f *fakeClient) PollRecords(ctx context.Context, _ int) kgo.Fetches {
	f.mu.Lock()
	defer f.mu.Unlock()
	if len(f.batches) == 0 {
		f.cancel()
		return nil
	}
	b := f.batches[0]
	f.batches = f.batches[1:]
	return kgo.Fetches{{Topics: []kgo.FetchTopic{{Topic: "events", Partitions: []kgo.FetchPartition{{Records: b}}}}}}
}

func (f *fakeClient) CommitRecords(_ context.Context, rs ...*kgo.Record) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.committed = append(f.committed, rs...)
	return nil
}

func (f *fakeClient) AllowRebalance() {}

func (f *fakeClient) ProduceSync(_ context.Context, rs ...*kgo.Record) kgo.ProduceResults {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.produced = append(f.produced, rs...)
	out := make(kgo.ProduceResults, len(rs))
	for i, r := range rs {
		out[i] = kgo.ProduceResult{Record: r}
	}
	return out
}

type fakeWriter struct {
	failures int
	inserted []*pulsewirev1.Event
}

func (w *fakeWriter) Insert(_ context.Context, events []*pulsewirev1.Event, _ time.Time) error {
	if w.failures > 0 {
		w.failures--
		return errors.New("clickhouse down")
	}
	w.inserted = append(w.inserted, events...)
	return nil
}

func record(t *testing.T, id string) *kgo.Record {
	t.Helper()
	r, err := queue.Record(context.Background(), "events", &pulsewirev1.Event{
		Id: id, TenantId: "acme", Type: "page.viewed", OccurredAt: timestamppb.Now(),
	})
	if err != nil {
		t.Fatal(err)
	}
	return r
}

func run(t *testing.T, client *fakeClient, w *fakeWriter) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	client.cancel = cancel
	s := &Sink{
		Client: client, Writer: w, DLQTopic: "events.dlq", MaxBatch: 100,
		Metrics: NewMetrics(prometheus.NewRegistry()), Now: time.Now, Backoff: time.Millisecond,
	}
	if err := s.Run(ctx); err != nil {
		t.Fatal(err)
	}
}

func TestSinkInsertsThenCommits(t *testing.T) {
	c := &fakeClient{batches: [][]*kgo.Record{{record(t, "evt_00000001"), record(t, "evt_00000002")}}}
	w := &fakeWriter{}
	run(t, c, w)
	if len(w.inserted) != 2 || len(c.committed) != 2 {
		t.Fatalf("inserted %d, committed %d", len(w.inserted), len(c.committed))
	}
}

func TestSinkRetriesInsertBeforeCommitting(t *testing.T) {
	c := &fakeClient{batches: [][]*kgo.Record{{record(t, "evt_00000001")}}}
	w := &fakeWriter{failures: 3}
	run(t, c, w)
	if len(w.inserted) != 1 {
		t.Fatalf("inserted %d after retries", len(w.inserted))
	}
	if len(c.committed) != 1 {
		t.Fatalf("committed %d", len(c.committed))
	}
}

func TestSinkSendsUndecodableRecordsToDLQ(t *testing.T) {
	garbage := &kgo.Record{Topic: "events", Key: []byte("acme"), Value: []byte("not protobuf \xff\xfe")}
	c := &fakeClient{batches: [][]*kgo.Record{{record(t, "evt_00000001"), garbage}}}
	w := &fakeWriter{}
	run(t, c, w)
	if len(w.inserted) != 1 {
		t.Fatalf("inserted %d, want 1", len(w.inserted))
	}
	if len(c.produced) != 1 || c.produced[0].Topic != "events.dlq" {
		t.Fatalf("dead letters = %v", c.produced)
	}
	var reason string
	for _, h := range c.produced[0].Headers {
		if h.Key == "dlq-error" {
			reason = string(h.Value)
		}
	}
	if reason == "" {
		t.Fatal("dead letter has no dlq-error header")
	}
	if len(c.committed) != 2 {
		t.Fatalf("committed %d, want both records", len(c.committed))
	}
}
