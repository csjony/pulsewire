//go:build integration

// Package e2e runs the whole pipeline against real Redis, Kafka and
// ClickHouse: publish through the ingest service, let the sink store the
// events, then read them back through the query layer.
//
//	docker compose -f deploy/compose.yaml up -d kafka redis clickhouse
//	make test-integration
package e2e

import (
	"context"
	"errors"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/ClickHouse/clickhouse-go/v2"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/redis/go-redis/v9"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
	"google.golang.org/protobuf/types/known/timestamppb"

	pulsewirev1 "github.com/csjony/pulsewire/gen/pulsewire/v1"
	"github.com/csjony/pulsewire/internal/auth"
	"github.com/csjony/pulsewire/internal/guard"
	"github.com/csjony/pulsewire/internal/ingest"
	"github.com/csjony/pulsewire/internal/queue"
	"github.com/csjony/pulsewire/internal/sink"
	"github.com/csjony/pulsewire/internal/store"
)

func env(t *testing.T, key, def string) string {
	t.Helper()
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}

// diesBeforeAnswering claims ids and is never heard of again, like a process
// that is killed while it writes.
type diesBeforeAnswering struct{ *guard.Deduper }

func (diesBeforeAnswering) Confirm(context.Context, string, []string) error         { return nil }
func (diesBeforeAnswering) Release(context.Context, string, string, []string) error { return nil }

type brokenProducer struct{}

func (brokenProducer) Produce(_ context.Context, records []*kgo.Record) []error {
	errs := make([]error, len(records))
	for i := range errs {
		errs[i] = errors.New("killed")
	}
	return errs
}

func TestPipelineEndToEnd(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()

	run := fmt.Sprintf("e2e%d", time.Now().UnixNano())
	topic, dlq := run+".events", run+".dlq"
	brokers := env(t, "PULSEWIRE_TEST_KAFKA", "localhost:9092")
	chAddr := env(t, "PULSEWIRE_TEST_CLICKHOUSE", "localhost:9000")
	chUser := env(t, "PULSEWIRE_TEST_CLICKHOUSE_USER", "pulsewire")
	chPass := env(t, "PULSEWIRE_TEST_CLICKHOUSE_PASSWORD", "pulsewire")

	// Fresh ClickHouse database for this run.
	admin, err := clickhouse.Open(&clickhouse.Options{Addr: []string{chAddr}, Auth: clickhouse.Auth{Username: chUser, Password: chPass}})
	if err != nil {
		t.Fatal(err)
	}
	if err := admin.Exec(ctx, "CREATE DATABASE "+run); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = admin.Exec(context.Background(), "DROP DATABASE IF EXISTS "+run); _ = admin.Close() })
	st, err := store.Open(ctx, chAddr, run, chUser, chPass)
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	if err := st.Migrate(ctx); err != nil {
		t.Fatal(err)
	}

	// Topics.
	producer, err := kgo.NewClient(kgo.SeedBrokers(brokers), kgo.RequiredAcks(kgo.AllISRAcks()))
	if err != nil {
		t.Fatal(err)
	}
	defer producer.Close()
	if _, err := kadm.NewClient(producer).CreateTopics(ctx, 3, 1, nil, topic, dlq); err != nil {
		t.Fatal(err)
	}

	// Ingest service with real Redis and Kafka.
	rdb := redis.NewClient(&redis.Options{Addr: env(t, "PULSEWIRE_TEST_REDIS", "localhost:6379")})
	defer rdb.Close()
	limiter, err := guard.NewRateLimiter(rdb, guard.Limit{PerSecond: 1000, Burst: 1000}, nil)
	if err != nil {
		t.Fatal(err)
	}
	srv := &ingest.Server{
		Topic: topic, Limiter: limiter, Dedup: guard.NewDeduper(rdb, time.Hour, 30*time.Second),
		Producer: queue.KafkaProducer{Client: producer},
		Metrics:  ingest.NewMetrics(prometheus.NewRegistry()), Now: time.Now,
	}

	// Sink in the background.
	consumer, err := kgo.NewClient(
		kgo.SeedBrokers(brokers), kgo.ConsumerGroup(run), kgo.ConsumeTopics(topic),
		kgo.DisableAutoCommit(), kgo.BlockRebalanceOnPoll(),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()), kgo.FetchMaxWait(500*time.Millisecond),
	)
	if err != nil {
		t.Fatal(err)
	}
	defer consumer.Close()
	sinkCtx, stopSink := context.WithCancel(ctx)
	sinkDone := make(chan error, 1)
	go func() {
		sinkDone <- (&sink.Sink{
			Client: consumer, Writer: st, DLQTopic: dlq, MaxBatch: 500,
			Metrics: sink.NewMetrics(prometheus.NewRegistry()), Now: time.Now,
		}).Run(sinkCtx)
	}()

	// Publish 50 events for tenant acme (30 page.viewed, 20 checkout.completed).
	tenant := "acme-" + run[len(run)-6:]
	base := time.Now().UTC().Truncate(time.Minute).Add(-10 * time.Minute)
	events := make([]*pulsewirev1.Event, 50)
	for i := range events {
		typ := "page.viewed"
		if i%5 >= 3 {
			typ = "checkout.completed"
		}
		events[i] = &pulsewirev1.Event{
			Id: fmt.Sprintf("evt_%s_%03d", run[len(run)-6:], i), TenantId: tenant, Type: typ,
			OccurredAt: timestamppb.New(base.Add(time.Duration(i%10) * time.Minute)),
		}
	}
	callCtx := auth.WithTenant(ctx, tenant)
	resp, err := srv.PublishBatch(callCtx, &pulsewirev1.PublishBatchRequest{Events: events})
	if err != nil {
		t.Fatal(err)
	}
	for i, r := range resp.GetResults() {
		if r.GetStatus() != pulsewirev1.Status_STATUS_ACCEPTED {
			t.Fatalf("event %d: %v %s", i, r.GetStatus(), r.GetError())
		}
	}

	// Client retries the first 10: all duplicates, nothing new in Kafka.
	resp, err = srv.PublishBatch(callCtx, &pulsewirev1.PublishBatchRequest{Events: events[:10]})
	if err != nil {
		t.Fatal(err)
	}
	for _, r := range resp.GetResults() {
		if r.GetStatus() != pulsewirev1.Status_STATUS_DUPLICATE {
			t.Fatalf("retry status = %v", r.GetStatus())
		}
	}

	// Two ingest processes die half way: one before its event reaches Kafka, one right
	// after. Both clients got no answer and retry. Nothing is lost, and nothing is
	// counted twice, even though neither event says when it happened.
	dying := *srv
	dying.Dedup = diesBeforeAnswering{guard.NewDeduper(rdb, time.Hour, time.Second)}
	crash := func(id string) *pulsewirev1.PublishRequest {
		return &pulsewirev1.PublishRequest{Event: &pulsewirev1.Event{Id: id + run[len(run)-6:], TenantId: tenant, Type: "crash.tested"}}
	}
	if _, err := dying.Publish(callCtx, crash("evt_after_")); err != nil {
		t.Fatal(err)
	}
	dying.Producer = brokenProducer{}
	if _, err := dying.Publish(callCtx, crash("evt_before_")); err == nil {
		t.Fatal("published through a broken producer")
	}
	time.Sleep(1100 * time.Millisecond) // the dead processes' holds end
	for _, id := range []string{"evt_after_", "evt_before_"} {
		resp, err := srv.Publish(callCtx, crash(id))
		if err != nil || resp.GetResult().GetStatus() != pulsewirev1.Status_STATUS_ACCEPTED {
			t.Fatalf("retry of %s: %v %v", id, resp, err)
		}
	}

	// A broken record must go to the dead-letter topic, not block the partition.
	if err := producer.ProduceSync(ctx, &kgo.Record{Topic: topic, Key: []byte(tenant), Value: []byte("\xff not an event")}).FirstErr(); err != nil {
		t.Fatal(err)
	}

	from, to := base.Add(-time.Minute), base.Add(10*time.Minute)
	total := func() uint64 {
		buckets, err := st.Counts(ctx, tenant, "", from, to, time.Hour)
		if err != nil {
			t.Fatal(err)
		}
		var n uint64
		for _, b := range buckets {
			n += b.Count
		}
		return n
	}
	deadline := time.Now().Add(60 * time.Second)
	for total() < 50 && time.Now().Before(deadline) {
		time.Sleep(500 * time.Millisecond)
	}
	if got := total(); got != 50 {
		t.Fatalf("stored %d unique events, want 50", got)
	}

	crashed := func() uint64 {
		// Minute buckets: a copy with another time would show up as a second count.
		buckets, err := st.Counts(ctx, tenant, "crash.tested", time.Now().Add(-time.Hour), time.Now().Add(time.Hour), time.Minute)
		if err != nil {
			t.Fatal(err)
		}
		var n uint64
		for _, b := range buckets {
			n += b.Count
		}
		return n
	}
	for crashed() < 2 && time.Now().Before(deadline) {
		time.Sleep(500 * time.Millisecond)
	}
	if got := crashed(); got != 2 {
		t.Fatalf("events from the crashed processes counted %d times, want 2", got)
	}

	types, err := st.TopTypes(ctx, tenant, from, to, 10)
	if err != nil {
		t.Fatal(err)
	}
	if len(types) != 2 || types[0].Type != "page.viewed" || types[0].Count != 30 || types[1].Count != 20 {
		t.Fatalf("top types = %+v", types)
	}

	perMinute, err := st.Counts(ctx, tenant, "checkout.completed", from, to, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	// Checkouts are events 3, 4, 8, 9, 13, ... so they fall in minutes 3, 4, 8 and 9.
	if len(perMinute) != 4 {
		t.Fatalf("per-minute buckets = %d, want 4: %+v", len(perMinute), perMinute)
	}
	for _, b := range perMinute {
		if b.Count != 5 {
			t.Fatalf("bucket %v has %d checkouts, want 5", b.Start, b.Count)
		}
	}

	// A sink crash between insert and commit re-inserts the batch; counts must not change.
	if err := st.Insert(ctx, events, time.Now()); err != nil {
		t.Fatal(err)
	}
	if got := total(); got != 50 {
		t.Fatalf("after replay: %d unique events, want 50", got)
	}

	// The broken record is in the DLQ with its reason.
	dlqClient, err := kgo.NewClient(kgo.SeedBrokers(brokers), kgo.ConsumeTopics(dlq), kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()))
	if err != nil {
		t.Fatal(err)
	}
	defer dlqClient.Close()
	pollCtx, pollCancel := context.WithTimeout(ctx, 30*time.Second)
	defer pollCancel()
	var dead []*kgo.Record
	for len(dead) == 0 && pollCtx.Err() == nil {
		dead = append(dead, dlqClient.PollFetches(pollCtx).Records()...)
	}
	if len(dead) != 1 {
		t.Fatalf("dead letters = %d, want 1", len(dead))
	}
	hasReason := false
	for _, h := range dead[0].Headers {
		hasReason = hasReason || (h.Key == "dlq-error" && len(h.Value) > 0)
	}
	if !hasReason {
		t.Fatal("dead letter missing dlq-error header")
	}

	stopSink()
	if err := <-sinkDone; err != nil {
		t.Fatalf("sink: %v", err)
	}
	_, _ = kadm.NewClient(producer).DeleteTopics(context.Background(), topic, dlq)
}
