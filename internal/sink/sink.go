// Package sink moves events from Kafka into ClickHouse.
//
// Delivery is at least once: offsets are committed only after ClickHouse has
// the batch, and the events table collapses re-inserted rows. Records that
// cannot be decoded go to a dead-letter topic with the reason in a header,
// so one bad record never blocks a partition.
package sink

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/twmb/franz-go/pkg/kgo"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"

	pulsewirev1 "github.com/csjony/pulsewire/gen/pulsewire/v1"
	"github.com/csjony/pulsewire/internal/queue"
	"github.com/csjony/pulsewire/internal/store"
)

// Writer stores decoded events.
type Writer interface {
	Insert(ctx context.Context, events []*pulsewirev1.Event, receivedAt time.Time) error
}

// Consumer is the part of a franz-go client the sink uses.
type Consumer interface {
	PollRecords(ctx context.Context, max int) kgo.Fetches
	CommitRecords(ctx context.Context, rs ...*kgo.Record) error
	AllowRebalance()
	ProduceSync(ctx context.Context, rs ...*kgo.Record) kgo.ProduceResults
}

// Metrics for the sink.
type Metrics struct {
	Records      *prometheus.CounterVec
	InsertErrors prometheus.Counter
	InsertTime   prometheus.Histogram
}

// NewMetrics registers sink metrics on reg.
func NewMetrics(reg prometheus.Registerer) *Metrics {
	m := &Metrics{
		Records: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "pulsewire_sink_records_total",
			Help: "Kafka records handled by the sink, by outcome.",
		}, []string{"outcome"}),
		InsertErrors: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "pulsewire_sink_insert_errors_total",
			Help: "Failed ClickHouse inserts (each is retried).",
		}),
		InsertTime: prometheus.NewHistogram(prometheus.HistogramOpts{
			Name:    "pulsewire_sink_insert_seconds",
			Help:    "Time to insert one batch into ClickHouse.",
			Buckets: prometheus.DefBuckets,
		}),
	}
	reg.MustRegister(m.Records, m.InsertErrors, m.InsertTime)
	return m
}

// Sink runs the consume, insert, commit loop.
type Sink struct {
	Client   Consumer
	Writer   Writer
	DLQTopic string
	MaxBatch int
	Metrics  *Metrics
	Now      func() time.Time
	// Backoff is the first wait after a failed insert; it doubles up to 30s.
	Backoff time.Duration
}

var tracer = otel.Tracer("github.com/csjony/pulsewire/internal/sink")

// Run blocks until ctx is cancelled.
func (s *Sink) Run(ctx context.Context) error {
	// With BlockRebalanceOnPoll the client cannot leave the group (and Close
	// hangs) until rebalances are allowed again, so always allow on the way out.
	defer s.Client.AllowRebalance()
	for {
		fetches := s.Client.PollRecords(ctx, s.MaxBatch)
		if ctx.Err() != nil {
			return nil
		}
		if fetches.IsClientClosed() {
			return nil
		}
		fetches.EachError(func(topic string, p int32, err error) {
			slog.Error("fetch error", "topic", topic, "partition", p, "err", err)
		})
		records := fetches.Records()
		if len(records) > 0 {
			if err := s.handle(ctx, records); err != nil {
				return err
			}
		}
		s.Client.AllowRebalance()
	}
}

func (s *Sink) handle(ctx context.Context, records []*kgo.Record) error {
	links := make([]trace.Link, 0, len(records))
	for _, r := range records {
		sc := trace.SpanContextFromContext(otel.GetTextMapPropagator().Extract(context.Background(), queue.HeaderCarrier{R: r}))
		if sc.IsValid() {
			links = append(links, trace.Link{SpanContext: sc})
		}
	}
	ctx, span := tracer.Start(ctx, "sink.batch", trace.WithLinks(links...),
		trace.WithAttributes(attribute.Int("messaging.batch.message_count", len(records))))
	defer span.End()

	now := s.Now().UTC()
	events := make([]*pulsewirev1.Event, 0, len(records))
	from := make([]*kgo.Record, 0, len(records)) // the record each event came from
	for _, r := range records {
		ev, err := queue.Decode(r)
		if err == nil {
			err = storable(ev, now)
		}
		if err != nil {
			if !s.bury(ctx, r, err) {
				return nil // shutting down; the batch is read again
			}
			continue
		}
		events, from = append(events, ev), append(from, r)
	}

	// Insert until it works: ClickHouse being down is waited out, and an event it
	// can't hold goes to the dead-letter topic so that the rest can be stored.
	for {
		var bad *store.RowError
		ok := s.until(ctx, "insert", func() error {
			bad = nil
			start := time.Now()
			err := s.Writer.Insert(ctx, events, now)
			s.Metrics.InsertTime.Observe(time.Since(start).Seconds())
			if errors.As(err, &bad) {
				return nil
			}
			if err != nil {
				s.Metrics.InsertErrors.Inc()
			}
			return err
		})
		if !ok {
			return nil
		}
		if bad == nil {
			break
		}
		if !s.bury(ctx, from[bad.Index], bad.Err) {
			return nil
		}
		events, from = slices.Delete(events, bad.Index, bad.Index+1), slices.Delete(from, bad.Index, bad.Index+1)
	}
	s.Metrics.Records.WithLabelValues("stored").Add(float64(len(events)))
	if err := s.Client.CommitRecords(ctx, records...); err != nil && ctx.Err() == nil {
		// Not fatal: the batch will be read again and collapse in ClickHouse.
		slog.ErrorContext(ctx, "commit failed", "err", err)
	}
	return nil
}

// storable refuses events that could only have been written to the topic by
// something other than ingest. A batch spread over hundreds of months would be
// more partitions than ClickHouse takes in one insert, and would block forever.
func storable(ev *pulsewirev1.Event, now time.Time) error {
	at := ev.GetOccurredAt()
	if err := at.CheckValid(); err != nil {
		return fmt.Errorf("occurred_at: %w", err)
	}
	if t := at.AsTime(); t.Before(now.AddDate(0, 0, -400)) || t.After(now.AddDate(0, 0, 1)) {
		return fmt.Errorf("occurred_at %s is outside the time events are kept for", t.Format(time.RFC3339))
	}
	return nil
}

// bury writes a record to the dead-letter topic, however long that takes: its
// offset must not be committed before. It returns false when ctx ends first.
func (s *Sink) bury(ctx context.Context, r *kgo.Record, cause error) bool {
	slog.WarnContext(ctx, "sending record to dead-letter topic", "partition", r.Partition, "offset", r.Offset, "err", cause)
	ok := s.until(ctx, "dead letter", func() error {
		return s.Client.ProduceSync(ctx, deadLetter(s.DLQTopic, r, cause)).FirstErr()
	})
	if ok {
		s.Metrics.Records.WithLabelValues("dead_letter").Inc()
	}
	return ok
}

// until repeats f with growing pauses until it succeeds. It returns false when
// ctx ends first.
func (s *Sink) until(ctx context.Context, what string, f func() error) bool {
	wait := s.Backoff
	if wait <= 0 {
		wait = 500 * time.Millisecond
	}
	for {
		err := f()
		if err == nil {
			return true
		}
		slog.ErrorContext(ctx, what+" failed, retrying", "err", err, "wait", wait)
		select {
		case <-ctx.Done():
			return false
		case <-time.After(wait):
		}
		wait = min(wait*2, 30*time.Second)
	}
}

func deadLetter(topic string, r *kgo.Record, cause error) *kgo.Record {
	headers := append([]kgo.RecordHeader{}, r.Headers...)
	headers = append(headers,
		kgo.RecordHeader{Key: "dlq-error", Value: []byte(cause.Error())},
		kgo.RecordHeader{Key: "dlq-source", Value: []byte(r.Topic)},
	)
	return &kgo.Record{Topic: topic, Key: r.Key, Value: r.Value, Headers: headers}
}
