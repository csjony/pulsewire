// Command loadgen sends realistic demo events to the ingest service.
package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"math/rand/v2"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/protobuf/types/known/timestamppb"

	pulsewirev1 "github.com/csjony/pulsewire/gen/pulsewire/v1"
	"github.com/csjony/pulsewire/internal/auth"
)

var types = []string{"page.viewed", "page.viewed", "page.viewed", "signup.started", "signup.completed", "checkout.started", "checkout.completed"}

func main() {
	addr := flag.String("addr", "localhost:8080", "ingest gRPC address")
	key := flag.String("key", "", "API key")
	tenant := flag.String("tenant", "demo", "tenant id")
	total := flag.Int("n", 5000, "events to send")
	batch := flag.Int("batch", 100, "events per call")
	flag.Parse()

	conn, err := grpc.NewClient(*addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		log.Fatal(err)
	}
	defer conn.Close()
	client := pulsewirev1.NewIngestServiceClient(conn)
	ctx := metadata.AppendToOutgoingContext(context.Background(), auth.Header, *key)

	counts := map[pulsewirev1.Status]int{}
	start := time.Now()
	for sent := 0; sent < *total; sent += *batch {
		n := min(*batch, *total-sent)
		events := make([]*pulsewirev1.Event, n)
		for i := range events {
			events[i] = &pulsewirev1.Event{
				Id:         fmt.Sprintf("lg_%d_%d", start.UnixNano(), sent+i),
				TenantId:   *tenant,
				Type:       types[rand.IntN(len(types))],
				OccurredAt: timestamppb.New(time.Now().Add(-time.Duration(rand.IntN(3600)) * time.Second)),
				Attributes: map[string]string{"plan": []string{"free", "pro", "team"}[rand.IntN(3)]},
			}
		}
		resp, err := client.PublishBatch(ctx, &pulsewirev1.PublishBatchRequest{Events: events}, grpc.WaitForReady(true))
		if err != nil {
			log.Fatalf("publish: %v", err)
		}
		for _, r := range resp.GetResults() {
			counts[r.GetStatus()]++
		}
	}
	log.Printf("sent %d events in %s: %v", *total, time.Since(start).Round(time.Millisecond), counts)
}
