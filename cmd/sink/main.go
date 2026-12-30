// Command sink consumes events from Kafka and stores them in ClickHouse.
package main

import (
	"context"
	"errors"
	"log/slog"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"golang.org/x/sync/errgroup"

	"github.com/csjony/pulsewire/internal/config"
	"github.com/csjony/pulsewire/internal/sink"
	"github.com/csjony/pulsewire/internal/store"
	"github.com/csjony/pulsewire/internal/telemetry"
)

func main() {
	slog.SetDefault(slog.New(slog.NewJSONHandler(os.Stdout, nil)).With("service", "pulsewire-sink"))
	if err := run(); err != nil {
		slog.Error("exit", "err", err)
		os.Exit(1)
	}
}

func run() error {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	common := config.LoadCommon()
	maxBatch, err := config.Int("PULSEWIRE_SINK_MAX_BATCH", 5000)
	if err != nil {
		return err
	}
	partitions, err := config.Int("PULSEWIRE_TOPIC_PARTITIONS", 6)
	if err != nil {
		return err
	}

	shutdownTracing, err := telemetry.SetupTracing(ctx, "pulsewire-sink")
	if err != nil {
		return err
	}
	defer func() { _ = shutdownTracing(context.Background()) }()

	st, err := store.Open(ctx, config.Str("PULSEWIRE_CLICKHOUSE_ADDR", "localhost:9000"),
		config.Str("PULSEWIRE_CLICKHOUSE_DB", "default"),
		config.Str("PULSEWIRE_CLICKHOUSE_USER", "default"),
		os.Getenv("PULSEWIRE_CLICKHOUSE_PASSWORD"))
	if err != nil {
		return err
	}
	defer st.Close()
	if err := st.Migrate(ctx); err != nil {
		return err
	}

	client, err := kgo.NewClient(
		kgo.SeedBrokers(common.KafkaBrokers...),
		kgo.ConsumerGroup(config.Str("PULSEWIRE_SINK_GROUP", "pulsewire-sink")),
		kgo.ConsumeTopics(common.EventsTopic),
		kgo.DisableAutoCommit(),
		kgo.BlockRebalanceOnPoll(),
		kgo.FetchMaxWait(time.Second),
		// A sink that dies without a goodbye gives up its partitions after 10 s, not the
		// default 45, so its replacement starts catching up sooner.
		kgo.SessionTimeout(10*time.Second),
	)
	if err != nil {
		return err
	}
	defer client.Close()

	if config.Str("PULSEWIRE_CREATE_TOPICS", "true") == "true" {
		if err := ensureTopics(ctx, client, int32(partitions), common.EventsTopic, common.DLQTopic); err != nil {
			return err
		}
	}

	reg := telemetry.NewRegistry()
	s := &sink.Sink{
		Client:   client,
		Writer:   st,
		DLQTopic: common.DLQTopic,
		MaxBatch: maxBatch,
		Metrics:  sink.NewMetrics(reg),
		Now:      time.Now,
	}
	ready := func(ctx context.Context) error {
		if err := st.Ping(ctx); err != nil {
			return err
		}
		return client.Ping(ctx)
	}

	g, gctx := errgroup.WithContext(ctx)
	g.Go(func() error { return telemetry.ServeOps(gctx, common.OpsAddr, reg, ready) })
	g.Go(func() error {
		slog.Info("consuming", "topic", common.EventsTopic)
		return s.Run(gctx)
	})
	return g.Wait()
}

func ensureTopics(ctx context.Context, client *kgo.Client, partitions int32, topics ...string) error {
	adm := kadm.NewClient(client)
	resp, err := adm.CreateTopics(ctx, partitions, -1, map[string]*string{"retention.ms": ptr("604800000")}, topics...)
	if err != nil {
		return err
	}
	for _, t := range resp.Sorted() {
		if t.Err != nil && !errors.Is(t.Err, kerr.TopicAlreadyExists) {
			return t.Err
		}
	}
	return nil
}

func ptr(s string) *string { return &s }
