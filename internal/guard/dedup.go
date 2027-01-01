package guard

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"strconv"
	"time"

	"github.com/redis/go-redis/v9"
)

// State is what the dedup store knows about an event id.
type State int

const (
	// Claimed means the id is this request's to write.
	Claimed State = iota
	// Stored means the id was written before.
	Stored
	// InFlight means another request is writing the id right now and its
	// outcome isn't known yet.
	InFlight
)

// Claim is the answer for one id. At is when the id was first seen; a retry of
// an event without a timestamp takes this one, so both copies are the same row.
type Claim struct {
	State State
	At    time.Time
}

// claimScript claims one id. The value is "d" once the event is stored, or
// "p|hold-until-ms|first-seen-ms|token" while a request is writing it. When the
// hold is over the writer died without an answer, and the id can be claimed again.
var claimScript = redis.NewScript(`
local t = redis.call('TIME')
local now = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)
local at = ARGV[2]
local v = redis.call('GET', KEYS[1])
if v then
  if v == 'd' then return {1, '0'} end
  local hold, first = string.match(v, '^p|(%d+)|(%d+)|')
  if hold then
    at = first
    if tonumber(hold) > now then return {2, at} end
  end
end
local hold = string.format('%.0f', now + tonumber(ARGV[3]))
redis.call('SET', KEYS[1], 'p|' .. hold .. '|' .. at .. '|' .. ARGV[1], 'PX', ARGV[4])
return {0, at}
`)

// releaseScript ends this request's own hold, and nobody else's.
var releaseScript = redis.NewScript(`
local v = redis.call('GET', KEYS[1])
if not v then return 0 end
local first, token = string.match(v, '^p|%d+|(%d+)|(.*)$')
if token ~= ARGV[1] then return 0 end
redis.call('SET', KEYS[1], 'p|0|' .. first .. '|', 'KEEPTTL')
return 1
`)

// Deduper remembers event ids for a window so that client retries do not
// create duplicate rows.
//
// An id is held while its event is being written and marked as stored only
// after the queue has it. Marking it stored up front would lose events: if the
// process died in between, the client's retry would be told "duplicate" for an
// event that was never written.
type Deduper struct {
	rdb    redis.UniversalClient
	window time.Duration
	hold   time.Duration
}

// NewDeduper keeps stored ids for window, and lets another request take over
// an id after hold when the first one never answered.
func NewDeduper(rdb redis.UniversalClient, window, hold time.Duration) *Deduper {
	return &Deduper{rdb: rdb, window: window, hold: hold}
}

// NewToken identifies one request's claims.
func NewToken() string {
	b := make([]byte, 8)
	_, _ = rand.Read(b) // never fails; see crypto/rand
	return hex.EncodeToString(b)
}

func dedupKey(tenant, id string) string { return "pw:dd:" + tenant + ":" + id }

// Claim asks for every id in one round trip and answers in the same order.
func (d *Deduper) Claim(ctx context.Context, tenant, token string, ids []string, now time.Time) ([]Claim, error) {
	res, err := d.each(ctx, claimScript, tenant, ids, token, now.UnixMilli(), d.hold.Milliseconds(), d.window.Milliseconds())
	if err != nil {
		return nil, fmt.Errorf("dedup claim: %w", err)
	}
	out := make([]Claim, len(ids))
	for i, r := range res {
		v, err := r.Slice()
		if err != nil || len(v) != 2 {
			return nil, fmt.Errorf("dedup claim: unexpected reply %v: %w", v, err)
		}
		state, _ := v[0].(int64)
		at, _ := v[1].(string)
		ms, _ := strconv.ParseInt(at, 10, 64)
		out[i] = Claim{State: State(state), At: time.UnixMilli(ms).UTC()}
	}
	return out, nil
}

// Confirm marks ids as stored.
func (d *Deduper) Confirm(ctx context.Context, tenant string, ids []string) error {
	pipe := d.rdb.Pipeline()
	for _, id := range ids {
		pipe.Set(ctx, dedupKey(tenant, id), "d", d.window)
	}
	if _, err := pipe.Exec(ctx); err != nil {
		return fmt.Errorf("dedup confirm: %w", err)
	}
	return nil
}

// Release gives up this request's claims so that a retry is accepted at once.
func (d *Deduper) Release(ctx context.Context, tenant, token string, ids []string) error {
	if _, err := d.each(ctx, releaseScript, tenant, ids, token); err != nil {
		return fmt.Errorf("dedup release: %w", err)
	}
	return nil
}

// each runs a one-key script for every id in one pipeline. Redis may not have
// the script yet, or may have restarted; then it is loaded and run again.
func (d *Deduper) each(ctx context.Context, s *redis.Script, tenant string, ids []string, args ...any) ([]*redis.Cmd, error) {
	for try := 0; ; try++ {
		pipe := d.rdb.Pipeline()
		cmds := make([]*redis.Cmd, len(ids))
		for i, id := range ids {
			cmds[i] = s.EvalSha(ctx, pipe, []string{dedupKey(tenant, id)}, args...)
		}
		_, err := pipe.Exec(ctx)
		if err == nil {
			return cmds, nil
		}
		if try > 0 || !redis.HasErrorPrefix(err, "NOSCRIPT") {
			return nil, err
		}
		if err := s.Load(ctx, d.rdb).Err(); err != nil {
			return nil, err
		}
	}
}
