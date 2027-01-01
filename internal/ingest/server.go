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
	"google.golang.org/protobuf/types/known/timestamppb"

	pulsewirev1 "github.com/csjony/pulsewire/gen/pulsewire/v1"
	"github.com/csjony/pulsewire/internal/auth"
	"github.com/csjony/pulsewire/internal/event"
	"github.com/csjony/pulsewire/internal/guard"
	"github.com/csjony/pulsewire/internal/queue"
)

// Limiter is the per-tenant rate limit.
type Limiter interface {
	Allow(ctx context.Context, tenant string, n int) (bool, time.Duration, error)
}

// Dedup tracks event ids: held while an event is being written, stored once it is.
type Dedup interface {
	Claim(ctx context.Context, tenant, token string, ids []string, now time.Time) ([]guard.Claim, error)
	Confirm(ctx context.Context, tenant string, ids []string) error
	Release(ctx context.Context, tenant, token string, ids []string) error
}

// WriteTimeout bounds queueing a batch and noting the outcome. It runs to its
// end even when the caller hangs up, because a caller that gave up waiting will
// retry and must then get the true answer.
const WriteTimeout = 10 * time.Second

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
	untimed := make([]bool, len(events))

	// 1. Validate and check that every event belongs to the caller's tenant.
	for i, ev := range events {
		res := &pulsewirev1.PublishResult{Id: ev.GetId()}
		outs[i] = outcome{result: res}
		untimed[i] = ev.GetOccurredAt() == nil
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

	// 3. Claim ids. From here on the work is finished even if the caller leaves.
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), WriteTimeout)
	defer cancel()
	first := map[string]int{} // id -> the event in this batch that stands for it
	var ask []int
	var ids []string
	for _, i := range valid {
		id := events[i].GetId()
		if _, seen := first[id]; !seen {
			first[id] = i
			ask = append(ask, i)
			ids = append(ids, id)
		}
	}
	token := guard.NewToken()
	claims, err := s.Dedup.Claim(ctx, tenant, token, ids, now)
	if err != nil {
		slog.ErrorContext(ctx, "dedup store unavailable", "err", err)
		s.release(ctx, tenant, token, ids) // some may have been claimed
		return nil, status.Error(codes.Unavailable, "dedup store unavailable, retry shortly")
	}

	// 4. Produce, and only then mark the ids as stored and acknowledge.
	var toSend []int
	var records []*kgo.Record
	for j, i := range ask {
		switch claims[j].State {
		case guard.Stored:
			s.duplicate(&outs[i])
			continue
		case guard.InFlight:
			// Neither stored nor refused yet, so "duplicate" could turn out to be a lie.
			s.reject(&outs[i], rejectUnavailable, "another request is writing this id, retry shortly")
			outs[i].result.RetryAfterMs = time.Second.Milliseconds()
			continue
		}
		if untimed[i] {
			events[i].OccurredAt = timestamppb.New(claims[j].At)
		}
		r, err := queue.Record(ctx, s.Topic, events[i])
		if err != nil {
			s.release(ctx, tenant, token, ids)
			return nil, status.Error(codes.Internal, fmt.Sprintf("encode event: %v", err))
		}
		toSend = append(toSend, i)
		records = append(records, r)
	}
	var stored, failed []string
	if len(records) > 0 {
		errs := s.Producer.Produce(ctx, records)
		for j, i := range toSend {
			id := events[i].GetId()
			if errs[j] != nil {
				slog.ErrorContext(ctx, "produce failed", "event_id", id, "err", errs[j])
				s.reject(&outs[i], rejectUnavailable, "queue unavailable, retry shortly")
				failed = append(failed, id)
				continue
			}
			outs[i].result.Status = pulsewirev1.Status_STATUS_ACCEPTED
			s.Metrics.Events.WithLabelValues("accepted").Inc()
			stored = append(stored, id)
		}
	}
	s.release(ctx, tenant, token, failed)
	if len(stored) > 0 {
		cctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
		defer cancel()
		if err := s.Dedup.Confirm(cctx, tenant, stored); err != nil {
			// The events are safe in Kafka. A retry after the hold ends is written
			// again, and the copies collapse in ClickHouse.
			slog.ErrorContext(ctx, "confirm dedup keys", "err", err)
		}
	}

	// 5. Repeats inside the batch share the fate of the first one.
	for _, i := range valid {
		f := first[events[i].GetId()]
		switch {
		case f == i:
		case outs[f].kind == rejectNone:
			s.duplicate(&outs[i])
		default:
			s.reject(&outs[i], outs[f].kind, outs[f].result.GetError())
		}
	}
	return outs, nil
}

func (s *Server) duplicate(o *outcome) {
	o.result.Status = pulsewirev1.Status_STATUS_DUPLICATE
	s.Metrics.Events.WithLabelValues("duplicate").Inc()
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

func (s *Server) release(ctx context.Context, tenant, token string, ids []string) {
	if len(ids) == 0 {
		return
	}
	// A fresh deadline: the write may have used up the other one.
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
	defer cancel()
	if err := s.Dedup.Release(ctx, tenant, token, ids); err != nil {
		slog.ErrorContext(ctx, "release dedup keys", "err", err) // the hold ends by itself
	}
}
