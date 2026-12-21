// Package guard holds the Redis-backed checks that run before an event is
// queued: a per-tenant token bucket and an event-id dedup window.
package guard

import (
	"context"
	"fmt"
	"strconv"
	"time"

	"github.com/redis/go-redis/v9"
)

// tokenBucket refills at rate tokens per second up to burst. It uses Redis
// TIME so every ingest replica sees the same clock, and it runs atomically.
// Returns {allowed (0|1), retry_after_ms}.
var tokenBucket = redis.NewScript(`
local key = KEYS[1]
local rate = tonumber(ARGV[1])
local burst = tonumber(ARGV[2])
local cost = tonumber(ARGV[3])
local t = redis.call('TIME')
local now = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)
local state = redis.call('HMGET', key, 'tokens', 'ts')
local tokens = tonumber(state[1])
local ts = tonumber(state[2])
if tokens == nil then
  tokens = burst
  ts = now
end
local elapsed = math.max(0, now - ts) / 1000
tokens = math.min(burst, tokens + elapsed * rate)
local allowed = 0
local retry = 0
if tokens >= cost then
  tokens = tokens - cost
  allowed = 1
else
  retry = math.ceil((cost - tokens) / rate * 1000)
end
redis.call('HSET', key, 'tokens', tostring(tokens), 'ts', now)
redis.call('PEXPIRE', key, math.ceil(burst / rate * 1000) + 1000)
return {allowed, retry}
`)

// Limit is a per-tenant budget.
type Limit struct {
	PerSecond float64
	Burst     int
}

// RateLimiter decides whether a tenant may send more events.
type RateLimiter struct {
	rdb      redis.Scripter
	limit    Limit
	override map[string]Limit
}

// NewRateLimiter applies limit to every tenant except those in override.
func NewRateLimiter(rdb redis.Scripter, limit Limit, override map[string]Limit) (*RateLimiter, error) {
	if limit.PerSecond <= 0 || limit.Burst <= 0 {
		return nil, fmt.Errorf("rate limit must be positive, got %+v", limit)
	}
	return &RateLimiter{rdb: rdb, limit: limit, override: override}, nil
}

// Allow takes n tokens from the tenant's bucket. When refused it returns how
// long to wait before n tokens are available again.
func (r *RateLimiter) Allow(ctx context.Context, tenant string, n int) (bool, time.Duration, error) {
	l := r.limit
	if o, ok := r.override[tenant]; ok {
		l = o
	}
	res, err := tokenBucket.Run(ctx, r.rdb, []string{"pw:rl:" + tenant},
		strconv.FormatFloat(l.PerSecond, 'f', -1, 64), l.Burst, n).Int64Slice()
	if err != nil {
		return false, 0, fmt.Errorf("rate limit: %w", err)
	}
	return res[0] == 1, time.Duration(res[1]) * time.Millisecond, nil
}
