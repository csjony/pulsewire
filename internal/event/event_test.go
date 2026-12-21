package event

import (
	"strings"
	"testing"
	"time"

	"google.golang.org/protobuf/types/known/timestamppb"

	pulsewirev1 "github.com/csjony/pulsewire/gen/pulsewire/v1"
)

var now = time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)

func valid() *pulsewirev1.Event {
	return &pulsewirev1.Event{
		Id:         "evt_0001abcd",
		TenantId:   "acme",
		Type:       "checkout.completed",
		Attributes: map[string]string{"plan": "pro", "country.code": "DE"},
	}
}

func TestNormalizeFillsOccurredAt(t *testing.T) {
	ev := valid()
	if err := Normalize(ev, now); err != nil {
		t.Fatal(err)
	}
	if !ev.GetOccurredAt().AsTime().Equal(now) {
		t.Fatalf("occurred_at = %v, want receive time", ev.GetOccurredAt().AsTime())
	}
}

func TestNormalizeRejects(t *testing.T) {
	cases := map[string]struct {
		mutate func(*pulsewirev1.Event)
		field  string
	}{
		"short id":      {func(e *pulsewirev1.Event) { e.Id = "abc" }, "id"},
		"id with space": {func(e *pulsewirev1.Event) { e.Id = "evt 0001abcd" }, "id"},
		"upper tenant":  {func(e *pulsewirev1.Event) { e.TenantId = "Acme" }, "tenant_id"},
		"bad type":      {func(e *pulsewirev1.Event) { e.Type = "Checkout Completed" }, "type"},
		"future":        {func(e *pulsewirev1.Event) { e.OccurredAt = timestamppb.New(now.Add(time.Hour)) }, "occurred_at"},
		"too old":       {func(e *pulsewirev1.Event) { e.OccurredAt = timestamppb.New(now.Add(-8 * 24 * time.Hour)) }, "occurred_at"},
		"bad attr key":  {func(e *pulsewirev1.Event) { e.Attributes["Bad Key"] = "x" }, "attributes"},
		"long attr":     {func(e *pulsewirev1.Event) { e.Attributes["plan"] = strings.Repeat("x", 300) }, "attributes"},
		"big payload":   {func(e *pulsewirev1.Event) { e.Payload = make([]byte, MaxPayloadBytes+1) }, "payload"},
		"too many attrs": {func(e *pulsewirev1.Event) {
			for i := range 40 {
				e.Attributes["k"+strings.Repeat("a", i)] = "v"
			}
		}, "attributes"},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			ev := valid()
			tc.mutate(ev)
			err := Normalize(ev, now)
			if !IsValidation(err) {
				t.Fatalf("err = %v, want validation error", err)
			}
			if got := err.(*ValidationError).Field; got != tc.field {
				t.Fatalf("field = %q, want %q", got, tc.field)
			}
		})
	}
}

func TestNormalizeNil(t *testing.T) {
	if err := Normalize(nil, now); !IsValidation(err) {
		t.Fatalf("err = %v", err)
	}
}
