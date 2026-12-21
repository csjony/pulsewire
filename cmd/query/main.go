// Command query serves the read-only analytics HTTP API.
package main

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp"
	"golang.org/x/sync/errgroup"

	"github.com/csjony/pulsewire/internal/auth"
	"github.com/csjony/pulsewire/internal/config"
	"github.com/csjony/pulsewire/internal/query"
	"github.com/csjony/pulsewire/internal/store"
	"github.com/csjony/pulsewire/internal/telemetry"
)

func main() {
	slog.SetDefault(slog.New(slog.NewJSONHandler(os.Stdout, nil)).With("service", "pulsewire-query"))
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
	shutdownTracing, err := telemetry.SetupTracing(ctx, "pulsewire-query")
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

	api := &query.API{Reader: st, Keys: keys, Now: time.Now}
	addr := config.Str("PULSEWIRE_HTTP_ADDR", ":8081")
	srv := &http.Server{
		Addr:              addr,
		Handler:           otelhttp.NewHandler(api.Handler(), "query"),
		ReadHeaderTimeout: 5 * time.Second,
		WriteTimeout:      35 * time.Second,
	}
	reg := telemetry.NewRegistry()
	g, gctx := errgroup.WithContext(ctx)
	g.Go(func() error { return telemetry.ServeOps(gctx, common.OpsAddr, reg, st.Ping) })
	g.Go(func() error {
		slog.Info("listening", "http", addr)
		if err := srv.ListenAndServe(); !errors.Is(err, http.ErrServerClosed) {
			return err
		}
		return nil
	})
	g.Go(func() error {
		<-gctx.Done()
		sctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		return srv.Shutdown(sctx)
	})
	return g.Wait()
}
