package queue

import (
	"context"
	"testing"

	"github.com/twmb/franz-go/pkg/kgo"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/protobuf/types/known/timestamppb"

	pulsewirev1 "github.com/csjony/pulsewire/gen/pulsewire/v1"
)

func TestRecordRoundTripAndTraceHeaders(t *testing.T) {
	otel.SetTextMapPropagator(propagation.TraceContext{})
	sc := trace.NewSpanContext(trace.SpanContextConfig{
		TraceID:    trace.TraceID{1, 2, 3},
		SpanID:     trace.SpanID{4, 5, 6},
		TraceFlags: trace.FlagsSampled,
	})
	ctx := trace.ContextWithSpanContext(context.Background(), sc)
	ev := &pulsewirev1.Event{Id: "evt_00000001", TenantId: "acme", Type: "page.viewed", OccurredAt: timestamppb.Now()}

	r, err := Record(ctx, "events", ev)
	if err != nil {
		t.Fatal(err)
	}
	if string(r.Key) != "acme" {
		t.Fatalf("key = %q, want tenant", r.Key)
	}
	if (HeaderCarrier{r}).Get("content-type") != ContentType {
		t.Fatal("missing content-type header")
	}
	got := trace.SpanContextFromContext(otel.GetTextMapPropagator().Extract(context.Background(), HeaderCarrier{r}))
	if got.TraceID() != sc.TraceID() {
		t.Fatalf("trace id not carried: %v", got.TraceID())
	}

	back, err := Decode(r)
	if err != nil || back.GetId() != ev.GetId() {
		t.Fatalf("decode: %v %v", back, err)
	}
}

func TestDecodeRejectsIncompleteEvents(t *testing.T) {
	if _, err := Decode(&kgo.Record{Value: []byte{0xff, 0xfe}}); err == nil {
		t.Fatal("garbage decoded")
	}
	if _, err := Decode(&kgo.Record{Value: nil}); err == nil {
		t.Fatal("empty record decoded")
	}
}

func TestHeaderCarrierSetReplaces(t *testing.T) {
	r := &kgo.Record{}
	c := HeaderCarrier{r}
	c.Set("a", "1")
	c.Set("a", "2")
	if len(r.Headers) != 1 || c.Get("a") != "2" || len(c.Keys()) != 1 {
		t.Fatalf("headers = %v", r.Headers)
	}
}
