// Package queue writes events to Kafka and carries trace context in record
// headers so a trace can be followed from ingest into the sink.
package queue

import (
	"context"
	"fmt"

	"github.com/twmb/franz-go/pkg/kgo"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/propagation"
	"google.golang.org/protobuf/proto"

	pulsewirev1 "github.com/csjony/pulsewire/gen/pulsewire/v1"
)

// ContentType marks records whose value is a serialized pulsewire.v1.Event.
const ContentType = "application/x-protobuf; messageType=pulsewire.v1.Event"

// HeaderCarrier adapts Kafka record headers for OpenTelemetry propagation.
type HeaderCarrier struct{ R *kgo.Record }

func (c HeaderCarrier) Get(key string) string {
	for _, h := range c.R.Headers {
		if h.Key == key {
			return string(h.Value)
		}
	}
	return ""
}

func (c HeaderCarrier) Set(key, value string) {
	for i, h := range c.R.Headers {
		if h.Key == key {
			c.R.Headers[i].Value = []byte(value)
			return
		}
	}
	c.R.Headers = append(c.R.Headers, kgo.RecordHeader{Key: key, Value: []byte(value)})
}

func (c HeaderCarrier) Keys() []string {
	keys := make([]string, 0, len(c.R.Headers))
	for _, h := range c.R.Headers {
		keys = append(keys, h.Key)
	}
	return keys
}

var _ propagation.TextMapCarrier = HeaderCarrier{}

// Record builds the Kafka record for an event. The key is the tenant so one
// tenant's events stay ordered within a partition.
func Record(ctx context.Context, topic string, ev *pulsewirev1.Event) (*kgo.Record, error) {
	b, err := proto.Marshal(ev)
	if err != nil {
		return nil, fmt.Errorf("marshal event: %w", err)
	}
	r := &kgo.Record{
		Topic:   topic,
		Key:     []byte(ev.GetTenantId()),
		Value:   b,
		Headers: []kgo.RecordHeader{{Key: "content-type", Value: []byte(ContentType)}},
	}
	otel.GetTextMapPropagator().Inject(ctx, HeaderCarrier{r})
	return r, nil
}

// Producer is what the ingest service needs from Kafka.
type Producer interface {
	// Produce writes the records and returns one error per record, in order.
	Produce(ctx context.Context, records []*kgo.Record) []error
}

// KafkaProducer wraps a franz-go client configured for durable writes.
type KafkaProducer struct{ Client *kgo.Client }

// Produce waits until every record is acknowledged by all in-sync replicas.
func (p KafkaProducer) Produce(ctx context.Context, records []*kgo.Record) []error {
	results := p.Client.ProduceSync(ctx, records...)
	errs := make([]error, len(records))
	for i, r := range results {
		errs[i] = r.Err
	}
	return errs
}

// Decode turns a record back into an event.
func Decode(r *kgo.Record) (*pulsewirev1.Event, error) {
	ev := &pulsewirev1.Event{}
	if err := proto.Unmarshal(r.Value, ev); err != nil {
		return nil, fmt.Errorf("decode record at %s/%d@%d: %w", r.Topic, r.Partition, r.Offset, err)
	}
	if ev.GetId() == "" || ev.GetTenantId() == "" || ev.GetOccurredAt() == nil {
		return nil, fmt.Errorf("record at %s/%d@%d is not a complete event", r.Topic, r.Partition, r.Offset)
	}
	return ev, nil
}
