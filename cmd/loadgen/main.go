// Command loadgen sends realistic demo events to the ingest service.
//
// With -report it appends one JSON line per run: what was sent, what the API
// answered (accepted, duplicate, rejected with the reasons), call latency
// percentiles and a per-second timeline, for dashboards and the demo page.
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"math/rand/v2"
	"os"
	"slices"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/protobuf/types/known/timestamppb"

	pulsewirev1 "github.com/csjony/pulsewire/gen/pulsewire/v1"
	"github.com/csjony/pulsewire/internal/auth"
)

var types = []string{"page.viewed", "page.viewed", "page.viewed", "signup.started", "signup.completed", "checkout.started", "checkout.completed"}

// Second is what the API answered during one second of a run.
type Second struct {
	T         int `json:"t"`
	Accepted  int `json:"accepted"`
	Duplicate int `json:"duplicate"`
	Rejected  int `json:"rejected"`
}

// Report sums up one run.
type Report struct {
	Label      string             `json:"label"`
	Started    time.Time          `json:"started"`
	DurationMs int64              `json:"duration_ms"`
	Sent       int                `json:"sent"`
	Calls      int                `json:"calls"`
	Accepted   int                `json:"accepted"`
	Duplicate  int                `json:"duplicate"`
	Rejected   int                `json:"rejected"`
	Reasons    map[string]int     `json:"reasons,omitempty"`
	LatencyMs  map[string]float64 `json:"latency_ms"`
	Timeline   []Second           `json:"timeline"`
}

type run struct {
	start   time.Time
	rep     *Report
	latency []time.Duration
}

func main() {
	addr := flag.String("addr", "localhost:8080", "ingest gRPC address")
	key := flag.String("key", "", "API key")
	tenant := flag.String("tenant", "demo", "tenant id")
	total := flag.Int("n", 5000, "events to send")
	batch := flag.Int("batch", 100, "events per call")
	replay := flag.Int("replay", 0, "batches to send a second time at the end, as a client retry would")
	label := flag.String("label", "", "name of this run in the report")
	reportPath := flag.String("report", "", "append a JSON summary of the run to this file")
	flag.Parse()

	conn, err := grpc.NewClient(*addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		log.Fatal(err)
	}
	defer conn.Close()
	client := pulsewirev1.NewIngestServiceClient(conn)
	ctx := metadata.AppendToOutgoingContext(context.Background(), auth.Header, *key)

	r := &run{start: time.Now(), rep: &Report{Label: *label, Reasons: map[string]int{}}}
	r.rep.Started = r.start.UTC()
	var kept [][]*pulsewirev1.Event
	for sent := 0; sent < *total; sent += *batch {
		n := min(*batch, *total-sent)
		events := make([]*pulsewirev1.Event, n)
		for i := range events {
			events[i] = &pulsewirev1.Event{
				Id:         fmt.Sprintf("lg_%d_%d", r.start.UnixNano(), sent+i),
				TenantId:   *tenant,
				Type:       types[rand.IntN(len(types))],
				OccurredAt: timestamppb.New(time.Now().Add(-time.Duration(rand.IntN(3600)) * time.Second)),
				Attributes: map[string]string{"plan": []string{"free", "pro", "team"}[rand.IntN(3)]},
			}
		}
		if len(kept) < *replay {
			kept = append(kept, events)
		}
		r.publish(ctx, client, events)
	}
	log.Printf("sent %d events in %s: accepted %d, duplicate %d, rejected %d", *total, time.Since(r.start).Round(time.Millisecond), r.rep.Accepted, r.rep.Duplicate, r.rep.Rejected)
	if len(kept) > 0 {
		// A client that timed out retries a little later with the same event ids.
		time.Sleep(6 * time.Second)
		before := *r.rep
		for _, events := range kept {
			r.publish(ctx, client, events)
		}
		log.Printf("sent %d batches again with the same event ids: accepted %d, duplicate %d, rejected %d",
			len(kept), r.rep.Accepted-before.Accepted, r.rep.Duplicate-before.Duplicate, r.rep.Rejected-before.Rejected)
	}
	if *reportPath != "" {
		if err := r.write(*reportPath); err != nil {
			log.Fatal(err)
		}
	}
}

func (r *run) publish(ctx context.Context, client pulsewirev1.IngestServiceClient, events []*pulsewirev1.Event) {
	began := time.Now()
	resp, err := client.PublishBatch(ctx, &pulsewirev1.PublishBatchRequest{Events: events}, grpc.WaitForReady(true))
	if err != nil {
		log.Fatalf("publish: %v", err)
	}
	r.latency = append(r.latency, time.Since(began))
	r.rep.Calls++
	r.rep.Sent += len(events)

	sec := int(time.Since(r.start) / time.Second)
	for len(r.rep.Timeline) <= sec {
		r.rep.Timeline = append(r.rep.Timeline, Second{T: len(r.rep.Timeline)})
	}
	bucket := &r.rep.Timeline[sec]
	for _, res := range resp.GetResults() {
		switch res.GetStatus() {
		case pulsewirev1.Status_STATUS_ACCEPTED:
			r.rep.Accepted++
			bucket.Accepted++
		case pulsewirev1.Status_STATUS_DUPLICATE:
			r.rep.Duplicate++
			bucket.Duplicate++
		default:
			r.rep.Rejected++
			bucket.Rejected++
			r.rep.Reasons[res.GetError()]++
		}
	}
}

func (r *run) write(path string) error {
	r.rep.DurationMs = time.Since(r.start).Milliseconds()
	r.rep.LatencyMs = percentiles(r.latency)
	f, err := os.OpenFile(path, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o644)
	if err != nil {
		return err
	}
	defer f.Close()
	return json.NewEncoder(f).Encode(r.rep)
}

// percentiles of call latencies in milliseconds, nearest rank.
func percentiles(d []time.Duration) map[string]float64 {
	out := map[string]float64{}
	if len(d) == 0 {
		return out
	}
	sorted := slices.Clone(d)
	slices.Sort(sorted)
	at := func(p float64) float64 {
		i := int(p*float64(len(sorted))+0.5) - 1
		i = max(0, min(i, len(sorted)-1))
		return float64(sorted[i].Microseconds()) / 1000
	}
	out["p50"], out["p95"], out["p99"], out["max"] = at(0.50), at(0.95), at(0.99), at(1)
	return out
}
