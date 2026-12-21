// Package sink moves events from Kafka into ClickHouse.
//
// Delivery is at least once: offsets are committed only after ClickHouse has
// the batch, and the events table collapses re-inserted rows. Records that
// cannot be decoded go to a dead-letter topic with the reason in a header,
// so one bad record never blocks a partition.
package sink

import (
	"context"
	"log/slog"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/twmb/franz-go/pkg/kgo"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"

	pulsewirev1 "github.com/csjony/pulsewire/gen/pulsewire/v1"
	"github.com/csjony/pulsewire/internal/queue"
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

	events := make([]*pulsewirev1.Event, 0, len(records))
	var dead []*kgo.Record
	for _, r := range records {
		ev, err := queue.Decode(r)
		if err != nil {
			slog.WarnContext(ctx, "sending record to dead-letter topic", "err", err)
			dead = append(dead, deadLetter(s.DLQTopic, r, err))
			continue
		}
		events = append(events, ev)
	}

	if len(dead) > 0 {
		if err := s.Client.ProduceSync(ctx, dead...).FirstErr(); err != nil {
			// Without the DLQ write we must not commit past the bad record.
			return s.retry(ctx, func() error { return s.Client.ProduceSync(ctx, dead...).FirstErr() }, records, events)
		}
		s.Metrics.Records.WithLabelValues("dead_letter").Add(float64(len(dead)))
	}
	return s.retry(ctx, nil, records, events)
}

// retry inserts events (after redoing pre, if given) until it succeeds or ctx
// ends, then commits the offsets.
func (s *Sink) retry(ctx context.Context, pre func() error, records []*kgo.Record, events []*pulsewirev1.Event) error {
	wait := s.Backoff
	if wait <= 0 {
		wait = 500 * time.Millisecond
	}
	for {
		err := error(nil)
		if pre != nil {
			err = pre()
			if err == nil {
				pre = nil
			}
		}
		if err == nil {
			start := time.Now()
			err = s.Writer.Insert(ctx, events, s.Now().UTC())
			s.Metrics.InsertTime.Observe(time.Since(start).Seconds())
		}
		if err == nil {
			break
		}
		s.Metrics.InsertErrors.Inc()
		slog.ErrorContext(ctx, "insert failed, retrying", "err", err, "wait", wait)
		select {
		case <-ctx.Done():
			return nil
		case <-time.After(wait):
		}
		wait = min(wait*2, 30*time.Second)
	}
	s.Metrics.Records.WithLabelValues("stored").Add(float64(len(events)))
	if err := s.Client.CommitRecords(ctx, records...); err != nil && ctx.Err() == nil {
		// Not fatal: the batch will be read again and collapse in ClickHouse.
		slog.ErrorContext(ctx, "commit failed", "err", err)
	}
	return nil
}

func deadLetter(topic string, r *kgo.Record, cause error) *kgo.Record {
	headers := append([]kgo.RecordHeader{}, r.Headers...)
	headers = append(headers,
		kgo.RecordHeader{Key: "dlq-error", Value: []byte(cause.Error())},
		kgo.RecordHeader{Key: "dlq-source", Value: []byte(r.Topic)},
	)
	return &kgo.Record{Topic: topic, Key: r.Key, Value: r.Value, Headers: headers}
}
