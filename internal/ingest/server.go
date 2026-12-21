// Package ingest implements the gRPC IngestService.
package ingest

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/twmb/franz-go/pkg/kgo"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	pulsewirev1 "github.com/csjony/pulsewire/gen/pulsewire/v1"
	"github.com/csjony/pulsewire/internal/auth"
	"github.com/csjony/pulsewire/internal/event"
	"github.com/csjony/pulsewire/internal/queue"
)

// Limiter is the per-tenant rate limit.
type Limiter interface {
	Allow(ctx context.Context, tenant string, n int) (bool, time.Duration, error)
}

// Dedup tracks event ids that were already accepted.
type Dedup interface {
	Claim(ctx context.Context, tenant, id string) (bool, error)
	Release(ctx context.Context, tenant, id string) error
}

// Metrics counts outcomes; register it once per process.
type Metrics struct {
	Events *prometheus.CounterVec
	Batch  prometheus.Histogram
}

// NewMetrics registers ingest metrics on reg.
func NewMetrics(reg prometheus.Registerer) *Metrics {
	m := &Metrics{
		Events: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "pulsewire_ingest_events_total",
			Help: "Events received, by outcome.",
		}, []string{"outcome"}),
		Batch: prometheus.NewHistogram(prometheus.HistogramOpts{
			Name:    "pulsewire_ingest_batch_size",
			Help:    "Events per publish call.",
			Buckets: []float64{1, 5, 10, 50, 100, 250, 500},
		}),
	}
	reg.MustRegister(m.Events, m.Batch)
	return m
}

// Server implements pulsewirev1.IngestServiceServer.
type Server struct {
	pulsewirev1.UnimplementedIngestServiceServer

	Topic    string
	Limiter  Limiter
	Dedup    Dedup
	Producer queue.Producer
	Metrics  *Metrics
	Now      func() time.Time
}

type rejectKind int

const (
	rejectNone rejectKind = iota
	rejectInvalid
	rejectForbidden
	rejectRateLimited
	rejectUnavailable
)

type outcome struct {
	result *pulsewirev1.PublishResult
	kind   rejectKind
}

// Publish sends one event and maps refusals to gRPC status codes.
func (s *Server) Publish(ctx context.Context, req *pulsewirev1.PublishRequest) (*pulsewirev1.PublishResponse, error) {
	outs, err := s.process(ctx, []*pulsewirev1.Event{req.GetEvent()})
	if err != nil {
		return nil, err
	}
	o := outs[0]
	switch o.kind {
	case rejectInvalid:
		return nil, status.Error(codes.InvalidArgument, o.result.GetError())
	case rejectForbidden:
		return nil, status.Error(codes.PermissionDenied, o.result.GetError())
	case rejectRateLimited:
		return nil, status.Errorf(codes.ResourceExhausted, "%s; retry after %dms", o.result.GetError(), o.result.GetRetryAfterMs())
	case rejectUnavailable:
		return nil, status.Error(codes.Unavailable, o.result.GetError())
	}
	return &pulsewirev1.PublishResponse{Result: o.result}, nil
}

// PublishBatch returns one result per event in request order.
func (s *Server) PublishBatch(ctx context.Context, req *pulsewirev1.PublishBatchRequest) (*pulsewirev1.PublishBatchResponse, error) {
	n := len(req.GetEvents())
	if n == 0 || n > event.MaxBatch {
		return nil, status.Errorf(codes.InvalidArgument, "a batch needs 1 to %d events, got %d", event.MaxBatch, n)
	}
	outs, err := s.process(ctx, req.GetEvents())
	if err != nil {
		return nil, err
	}
	resp := &pulsewirev1.PublishBatchResponse{Results: make([]*pulsewirev1.PublishResult, n)}
	for i, o := range outs {
		resp.Results[i] = o.result
	}
	return resp, nil
}

func (s *Server) process(ctx context.Context, events []*pulsewirev1.Event) ([]outcome, error) {
	tenant, ok := auth.TenantFrom(ctx)
	if !ok {
		return nil, status.Error(codes.Unauthenticated, "no tenant on request")
	}
	s.Metrics.Batch.Observe(float64(len(events)))
	now := s.Now().UTC()
	outs := make([]outcome, len(events))
	var valid []int

	// 1. Validate and check that every event belongs to the caller's tenant.
	for i, ev := range events {
		res := &pulsewirev1.PublishResult{Id: ev.GetId()}
		outs[i] = outcome{result: res}
		if err := event.Normalize(ev, now); err != nil {
			s.reject(&outs[i], rejectInvalid, err.Error())
			continue
		}
		if ev.GetTenantId() != tenant {
			s.reject(&outs[i], rejectForbidden, "tenant_id does not match the API key")
			continue
		}
		valid = append(valid, i)
	}
	if len(valid) == 0 {
		return outs, nil
	}

	// 2. Take tokens for the whole batch at once so a batch is all or nothing
	// against the limit.
	allowed, retry, err := s.Limiter.Allow(ctx, tenant, len(valid))
	if err != nil {
		slog.ErrorContext(ctx, "rate limiter unavailable", "err", err)
		return nil, status.Error(codes.Unavailable, "rate limiter unavailable, retry shortly")
	}
	if !allowed {
		for _, i := range valid {
			s.reject(&outs[i], rejectRateLimited, "tenant is over its event rate limit")
			outs[i].result.RetryAfterMs = retry.Milliseconds()
		}
		return outs, nil
	}

	// 3. Claim ids; anything already claimed is a duplicate (also within this batch).
	var toSend []int
	for _, i := range valid {
		ev := events[i]
		fresh, err := s.Dedup.Claim(ctx, tenant, ev.GetId())
		if err != nil {
			s.releaseAll(ctx, tenant, events, toSend)
			slog.ErrorContext(ctx, "dedup store unavailable", "err", err)
			return nil, status.Error(codes.Unavailable, "dedup store unavailable, retry shortly")
		}
		if !fresh {
			outs[i].result.Status = pulsewirev1.Status_STATUS_DUPLICATE
			s.Metrics.Events.WithLabelValues("duplicate").Inc()
			continue
		}
		toSend = append(toSend, i)
	}
	if len(toSend) == 0 {
		return outs, nil
	}

	// 4. Produce and only then acknowledge. Failed records release their id.
	records := make([]*kgo.Record, len(toSend))
	for j, i := range toSend {
		r, err := queue.Record(ctx, s.Topic, events[i])
		if err != nil {
			s.releaseAll(ctx, tenant, events, toSend)
			return nil, status.Error(codes.Internal, fmt.Sprintf("encode event: %v", err))
		}
		records[j] = r
	}
	errs := s.Producer.Produce(ctx, records)
	for j, i := range toSend {
		if errs[j] != nil {
			slog.ErrorContext(ctx, "produce failed", "event_id", events[i].GetId(), "err", errs[j])
			if err := s.Dedup.Release(ctx, tenant, events[i].GetId()); err != nil {
				slog.ErrorContext(ctx, "release dedup key", "err", err)
			}
			s.reject(&outs[i], rejectUnavailable, "queue unavailable, retry shortly")
			continue
		}
		outs[i].result.Status = pulsewirev1.Status_STATUS_ACCEPTED
		s.Metrics.Events.WithLabelValues("accepted").Inc()
	}
	return outs, nil
}

func (s *Server) reject(o *outcome, kind rejectKind, msg string) {
	o.kind = kind
	o.result.Status = pulsewirev1.Status_STATUS_REJECTED
	o.result.Error = msg
	label := map[rejectKind]string{
		rejectInvalid:     "invalid",
		rejectForbidden:   "forbidden",
		rejectRateLimited: "rate_limited",
		rejectUnavailable: "unavailable",
	}[kind]
	s.Metrics.Events.WithLabelValues(label).Inc()
}

func (s *Server) releaseAll(ctx context.Context, tenant string, events []*pulsewirev1.Event, idx []int) {
	for _, i := range idx {
		_ = s.Dedup.Release(ctx, tenant, events[i].GetId())
	}
}
