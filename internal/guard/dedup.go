package guard

import (
	"context"
	"fmt"
	"time"

	"github.com/redis/go-redis/v9"
)

// Deduper remembers accepted event ids for a window so that client retries
// do not create duplicate rows. The key is claimed before the event is queued
// and released if queuing fails, so a failed publish can be retried.
type Deduper struct {
	rdb    redis.Cmdable
	window time.Duration
}

// NewDeduper keeps ids for window.
func NewDeduper(rdb redis.Cmdable, window time.Duration) *Deduper {
	return &Deduper{rdb: rdb, window: window}
}

func dedupKey(tenant, id string) string { return "pw:dd:" + tenant + ":" + id }

// Claim returns true when the id has not been seen in the window.
func (d *Deduper) Claim(ctx context.Context, tenant, id string) (bool, error) {
	ok, err := d.rdb.SetNX(ctx, dedupKey(tenant, id), 1, d.window).Result()
	if err != nil {
		return false, fmt.Errorf("dedup claim: %w", err)
	}
	return ok, nil
}

// Release forgets an id so that a later retry is accepted.
func (d *Deduper) Release(ctx context.Context, tenant, id string) error {
	if err := d.rdb.Del(ctx, dedupKey(tenant, id)).Err(); err != nil {
		return fmt.Errorf("dedup release: %w", err)
	}
	return nil
}
