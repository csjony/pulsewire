// Command ingest runs the gRPC IngestService.
package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/twmb/franz-go/pkg/kgo"
	"go.opentelemetry.io/contrib/instrumentation/google.golang.org/grpc/otelgrpc"
	"golang.org/x/sync/errgroup"
	"google.golang.org/grpc"
	"google.golang.org/grpc/health"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/reflection"

	pulsewirev1 "github.com/csjony/pulsewire/gen/pulsewire/v1"
	"github.com/csjony/pulsewire/internal/auth"
	"github.com/csjony/pulsewire/internal/config"
	"github.com/csjony/pulsewire/internal/event"
	"github.com/csjony/pulsewire/internal/guard"
	"github.com/csjony/pulsewire/internal/ingest"
	"github.com/csjony/pulsewire/internal/queue"
	"github.com/csjony/pulsewire/internal/telemetry"
)

func main() {
	slog.SetDefault(slog.New(slog.NewJSONHandler(os.Stdout, nil)).With("service", "pulsewire-ingest"))
	if err := run(); err != nil {
		slog.Error("exit", "err", err)
		os.Exit(1)
	}
}

func run() error {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	common := config.LoadCommon()
	keySpec, err := config.Required("PULSEWIRE_API_KEYS")
	if err != nil {
		return err
	}
	keys, err := auth.ParseKeys(keySpec)
	if err != nil {
		return err
	}
	rate, err := config.Float("PULSEWIRE_RATE_PER_SECOND", 200)
	if err != nil {
		return err
	}
	burst, err := config.Int("PULSEWIRE_RATE_BURST", 1000)
	if err != nil {
		return err
	}
	if burst < event.MaxBatch {
		// A full batch would be refused forever, with a promise that it will fit later.
		return fmt.Errorf("PULSEWIRE_RATE_BURST is %d; it must be at least %d, the largest batch", burst, event.MaxBatch)
	}
	window, err := config.Duration("PULSEWIRE_DEDUP_WINDOW", 24*time.Hour)
	if err != nil {
		return err
	}

	shutdownTracing, err := telemetry.SetupTracing(ctx, "pulsewire-ingest")
	if err != nil {
		return err
	}
	defer func() { _ = shutdownTracing(context.Background()) }()

	rdb := redis.NewClient(&redis.Options{Addr: config.Str("PULSEWIRE_REDIS_ADDR", "localhost:6379")})
	defer rdb.Close()
	limiter, err := guard.NewRateLimiter(rdb, guard.Limit{PerSecond: rate, Burst: burst}, nil)
	if err != nil {
		return err
	}

	kafka, err := kgo.NewClient(
		kgo.SeedBrokers(common.KafkaBrokers...),
		kgo.RequiredAcks(kgo.AllISRAcks()),
		kgo.ProducerLinger(5*time.Millisecond),
		kgo.RecordDeliveryTimeout(ingest.WriteTimeout),
		kgo.ProducerBatchCompression(kgo.ZstdCompression(), kgo.Lz4Compression()),
	)
	if err != nil {
		return err
	}
	defer kafka.Close()

	reg := telemetry.NewRegistry()
	srv := &ingest.Server{
		Topic:    common.EventsTopic,
		Limiter:  limiter,
		Dedup:    guard.NewDeduper(rdb, window, 3*ingest.WriteTimeout),
		Producer: queue.KafkaProducer{Client: kafka},
		Metrics:  ingest.NewMetrics(reg),
		Now:      time.Now,
	}

	gs := grpc.NewServer(
		grpc.StatsHandler(otelgrpc.NewServerHandler()),
		// Refuse strangers before reading their message, which may be up to 20 MB.
		grpc.InTapHandle(keys.TapHandle),
		grpc.UnaryInterceptor(keys.UnaryInterceptor()),
		grpc.MaxRecvMsgSize(20<<20),
	)
	pulsewirev1.RegisterIngestServiceServer(gs, srv)
	hs := health.NewServer()
	healthpb.RegisterHealthServer(gs, hs)
	reflection.Register(gs)

	addr := config.Str("PULSEWIRE_GRPC_ADDR", ":8080")
	lis, err := net.Listen("tcp", addr)
	if err != nil {
		return err
	}

	ready := func(ctx context.Context) error {
		if err := rdb.Ping(ctx).Err(); err != nil {
			return err
		}
		return kafka.Ping(ctx)
	}

	g, gctx := errgroup.WithContext(ctx)
	g.Go(func() error { return telemetry.ServeOps(gctx, common.OpsAddr, reg, ready) })
	g.Go(func() error {
		slog.Info("listening", "grpc", addr, "ops", common.OpsAddr)
		if err := gs.Serve(lis); err != nil && !errors.Is(err, grpc.ErrServerStopped) {
			return err
		}
		return nil
	})
	g.Go(func() error {
		<-gctx.Done()
		hs.Shutdown()
		done := make(chan struct{})
		go func() { gs.GracefulStop(); close(done) }()
		select {
		case <-done:
		case <-time.After(15 * time.Second):
			gs.Stop()
		}
		return nil
	})
	return g.Wait()
}
