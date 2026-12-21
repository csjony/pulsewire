// Package event checks and normalises incoming events before they are queued.
package event

import (
	"errors"
	"fmt"
	"regexp"
	"strings"
	"time"
	"unicode/utf8"

	"google.golang.org/protobuf/types/known/timestamppb"

	pulsewirev1 "github.com/csjony/pulsewire/gen/pulsewire/v1"
)

// Limits applied to every event.
const (
	MaxAttributes     = 32
	MaxAttributeKey   = 64
	MaxAttributeValue = 256
	MaxPayloadBytes   = 32 << 10
	MaxBatch          = 500
	// MaxClockSkew is how far in the future occurred_at may be.
	MaxClockSkew = 5 * time.Minute
	// MaxAge is how old an event may be when it arrives.
	MaxAge = 7 * 24 * time.Hour
)

var (
	idPattern     = regexp.MustCompile(`^[A-Za-z0-9_-]{8,64}$`)
	tenantPattern = regexp.MustCompile(`^[a-z0-9][a-z0-9-]{1,38}[a-z0-9]$`)
	typePattern   = regexp.MustCompile(`^[a-z][a-z0-9_]*(\.[a-z][a-z0-9_]*){0,4}$`)
	keyPattern    = regexp.MustCompile(`^[a-z][a-z0-9_.]*$`)
)

// ValidationError explains why an event was refused.
type ValidationError struct {
	Field  string
	Reason string
}

func (e *ValidationError) Error() string { return e.Field + ": " + e.Reason }

// IsValidation reports whether err is a ValidationError.
func IsValidation(err error) bool {
	var v *ValidationError
	return errors.As(err, &v)
}

// Normalize validates ev in place and fills defaults. now is the receive time.
func Normalize(ev *pulsewirev1.Event, now time.Time) error {
	if ev == nil {
		return &ValidationError{"event", "is required"}
	}
	if !idPattern.MatchString(ev.GetId()) {
		return &ValidationError{"id", "must be 8 to 64 characters of letters, digits, _ or -"}
	}
	if !tenantPattern.MatchString(ev.GetTenantId()) {
		return &ValidationError{"tenant_id", "must be 3 to 40 lowercase letters, digits or -"}
	}
	ev.Type = strings.TrimSpace(ev.GetType())
	if len(ev.Type) > 100 || !typePattern.MatchString(ev.Type) {
		return &ValidationError{"type", `must be a dotted lowercase name such as "checkout.completed"`}
	}

	if ev.GetOccurredAt() == nil {
		ev.OccurredAt = timestamppb.New(now)
	} else {
		if err := ev.GetOccurredAt().CheckValid(); err != nil {
			return &ValidationError{"occurred_at", "is not a valid timestamp"}
		}
		at := ev.GetOccurredAt().AsTime()
		if at.After(now.Add(MaxClockSkew)) {
			return &ValidationError{"occurred_at", "is too far in the future"}
		}
		if at.Before(now.Add(-MaxAge)) {
			return &ValidationError{"occurred_at", "is older than 7 days"}
		}
	}

	if n := len(ev.GetAttributes()); n > MaxAttributes {
		return &ValidationError{"attributes", fmt.Sprintf("has %d entries, the limit is %d", n, MaxAttributes)}
	}
	for k, v := range ev.GetAttributes() {
		if len(k) > MaxAttributeKey || !keyPattern.MatchString(k) {
			return &ValidationError{"attributes", fmt.Sprintf("key %q must be lowercase letters, digits, _ or .", k)}
		}
		if len(v) > MaxAttributeValue || !utf8.ValidString(v) {
			return &ValidationError{"attributes", fmt.Sprintf("value for %q must be valid UTF-8 up to %d bytes", k, MaxAttributeValue)}
		}
	}
	if len(ev.GetPayload()) > MaxPayloadBytes {
		return &ValidationError{"payload", fmt.Sprintf("is larger than %d bytes", MaxPayloadBytes)}
	}
	return nil
}
