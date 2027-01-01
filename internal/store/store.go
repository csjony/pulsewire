// Package store reads and writes events in ClickHouse.
//
// Raw events land in a ReplacingMergeTree keyed by event id, so a batch that
// the sink re-inserts after a crash collapses into one row. A materialized
// view keeps per-minute unique counts in an AggregatingMergeTree, which is
// what the query API reads, so dashboards never scan raw events.
package store

import (
	"context"
	"embed"
	"fmt"
	"io/fs"
	"sort"
	"time"

	"github.com/ClickHouse/clickhouse-go/v2"
	"github.com/ClickHouse/clickhouse-go/v2/lib/driver"

	pulsewirev1 "github.com/csjony/pulsewire/gen/pulsewire/v1"
)

//go:embed migrations/*.sql
var migrations embed.FS

// Store is a ClickHouse connection.
type Store struct {
	conn driver.Conn
}

// Open connects to ClickHouse at addr (host:9000) and database db.
func Open(ctx context.Context, addr, db, user, password string) (*Store, error) {
	conn, err := clickhouse.Open(&clickhouse.Options{
		Addr: []string{addr},
		Auth: clickhouse.Auth{Database: db, Username: user, Password: password},
		Settings: clickhouse.Settings{
			"max_execution_time": 30,
		},
		DialTimeout: 5 * time.Second,
		Compression: &clickhouse.Compression{Method: clickhouse.CompressionLZ4},
	})
	if err != nil {
		return nil, err
	}
	if err := conn.Ping(ctx); err != nil {
		return nil, fmt.Errorf("clickhouse ping: %w", err)
	}
	return &Store{conn: conn}, nil
}

// Close releases the connection.
func (s *Store) Close() error { return s.conn.Close() }

// Ping is used by readiness checks.
func (s *Store) Ping(ctx context.Context) error { return s.conn.Ping(ctx) }

// Migrate applies the embedded schema files in name order. Every file is
// idempotent, so running it from several replicas is safe.
func (s *Store) Migrate(ctx context.Context) error {
	names, err := fs.Glob(migrations, "migrations/*.sql")
	if err != nil {
		return err
	}
	sort.Strings(names)
	for _, name := range names {
		b, err := migrations.ReadFile(name)
		if err != nil {
			return err
		}
		if err := s.conn.Exec(ctx, string(b)); err != nil {
			return fmt.Errorf("%s: %w", name, err)
		}
	}
	return nil
}

// RowError says which event of a batch ClickHouse's types can't hold. Trying
// the same batch again can't help; storing it without that event can.
type RowError struct {
	Index int
	Err   error
}

func (e *RowError) Error() string { return fmt.Sprintf("event %d: %v", e.Index, e.Err) }
func (e *RowError) Unwrap() error { return e.Err }

// Insert writes a batch of events in one block. An event that can't be stored
// is reported as a *RowError, and nothing is written.
func (s *Store) Insert(ctx context.Context, events []*pulsewirev1.Event, receivedAt time.Time) error {
	if len(events) == 0 {
		return nil
	}
	batch, err := s.conn.PrepareBatch(ctx, "INSERT INTO events (event_id, tenant_id, type, occurred_at, received_at, attributes, payload)")
	if err != nil {
		return err
	}
	for i, ev := range events {
		attrs := ev.GetAttributes()
		if attrs == nil {
			attrs = map[string]string{}
		}
		if err := batch.Append(ev.GetId(), ev.GetTenantId(), ev.GetType(), ev.GetOccurredAt().AsTime(),
			receivedAt, attrs, string(ev.GetPayload())); err != nil {
			_ = batch.Abort()
			return &RowError{Index: i, Err: err}
		}
	}
	return batch.Send()
}

// Bucket is one point of a count series.
type Bucket struct {
	Start time.Time `json:"start"`
	Count uint64    `json:"count"`
}

// Allowed bucket sizes in minutes; the value is placed in SQL, so it must
// come from this list.
var allowedIntervals = map[time.Duration]int{
	time.Minute: 1, 5 * time.Minute: 5, 15 * time.Minute: 15, time.Hour: 60, 24 * time.Hour: 1440,
}

// ValidInterval reports whether d can be used as a bucket size.
func ValidInterval(d time.Duration) bool { _, ok := allowedIntervals[d]; return ok }

// Counts returns unique events per bucket in [from, to). An empty eventType
// counts every type.
func (s *Store) Counts(ctx context.Context, tenant, eventType string, from, to time.Time, interval time.Duration) ([]Bucket, error) {
	minutes, ok := allowedIntervals[interval]
	if !ok {
		return nil, fmt.Errorf("unsupported interval %s", interval)
	}
	q := fmt.Sprintf(`
SELECT toStartOfInterval(minute, INTERVAL %d MINUTE) AS bucket, uniqExactMerge(ids) AS n
FROM events_per_minute
WHERE tenant_id = @tenant AND minute >= @from AND minute < @to
  AND (@type = '' OR type = @type)
GROUP BY bucket
ORDER BY bucket`, minutes)
	rows, err := s.conn.Query(ctx, q,
		clickhouse.Named("tenant", tenant), clickhouse.Named("type", eventType),
		clickhouse.Named("from", from.UTC()), clickhouse.Named("to", to.UTC()))
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []Bucket{}
	for rows.Next() {
		var b Bucket
		if err := rows.Scan(&b.Start, &b.Count); err != nil {
			return nil, err
		}
		b.Start = b.Start.UTC()
		out = append(out, b)
	}
	return out, rows.Err()
}

// TypeCount is one row of TopTypes.
type TypeCount struct {
	Type  string `json:"type"`
	Count uint64 `json:"count"`
}

// TopTypes returns the most frequent event types in [from, to).
func (s *Store) TopTypes(ctx context.Context, tenant string, from, to time.Time, limit int) ([]TypeCount, error) {
	rows, err := s.conn.Query(ctx, `
SELECT type, uniqExactMerge(ids) AS n
FROM events_per_minute
WHERE tenant_id = @tenant AND minute >= @from AND minute < @to
GROUP BY type
ORDER BY n DESC, type
LIMIT @limit`,
		clickhouse.Named("tenant", tenant), clickhouse.Named("from", from.UTC()),
		clickhouse.Named("to", to.UTC()), clickhouse.Named("limit", limit))
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []TypeCount{}
	for rows.Next() {
		var t TypeCount
		if err := rows.Scan(&t.Type, &t.Count); err != nil {
			return nil, err
		}
		out = append(out, t)
	}
	return out, rows.Err()
}
