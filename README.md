<div align="center">

# Pulsewire

**Product event ingestion you can trust: every event counted once, queryable in seconds. Go, gRPC, Redis, Kafka, ClickHouse and Kubernetes.**

<p><a href="https://csjony.github.io/pulsewire/"><img alt="See the load test" src="https://img.shields.io/badge/See%20the%20load%20test-from%20the%20last%20push-1e293b?style=for-the-badge"></a></p>

<p><a href="https://github.com/csjony/pulsewire/actions/workflows/ci.yml"><img alt="CI" src="https://github.com/csjony/pulsewire/actions/workflows/ci.yml/badge.svg"></a>
<a href="https://github.com/csjony/pulsewire/actions/workflows/pages.yml"><img alt="Demo site build" src="https://github.com/csjony/pulsewire/actions/workflows/pages.yml/badge.svg"></a><br>
<img alt="Go" src="https://img.shields.io/badge/Go-00ADD8?style=flat-square&logo=go&logoColor=white">
<img alt="gRPC" src="https://img.shields.io/badge/gRPC-244C5A?style=flat-square">
<img alt="Kafka" src="https://img.shields.io/badge/Kafka-231F20?style=flat-square&logo=apachekafka&logoColor=white">
<img alt="ClickHouse" src="https://img.shields.io/badge/ClickHouse-FFCC01?style=flat-square&logo=clickhouse&logoColor=white">
<img alt="Redis" src="https://img.shields.io/badge/Redis-DC382D?style=flat-square&logo=redis&logoColor=white">
<img alt="Kubernetes" src="https://img.shields.io/badge/Kubernetes-326CE5?style=flat-square&logo=kubernetes&logoColor=white">
<img alt="Helm" src="https://img.shields.io/badge/Helm-0F1689?style=flat-square&logo=helm&logoColor=white">
<img alt="license MIT" src="https://img.shields.io/badge/license%20MIT-64748b?style=flat-square"></p>

</div>

> Portfolio project, built with AI-assisted engineering. Every behaviour described here is covered by the tests in this repo.

![Pulsewire walkthrough: a three-minute drill, the moment the database writer is killed, and queries on the stored events](docs/walkthrough.gif)

On every push CI starts the whole stack and runs a three-minute drill: traffic from three customers, one of them retrying batches, one flooding the API, and the only process that writes to ClickHouse killed and restarted midway. It then checks that every accepted event is stored and counted once, and publishes the run as a [replay](https://csjony.github.io/pulsewire/).

## For reviewers

**What it shows, in 30 seconds**

- Exactly-once counting built from at-least-once parts: Redis de-duplication that survives a process dying mid-write, Kafka offsets committed only after ClickHouse has the rows, and a ReplacingMergeTree.
- Per-tenant rate limits and API keys on a gRPC API defined in Protobuf.
- ClickHouse materialized views for per-minute analytics.
- A Helm chart, Prometheus metrics and an end-to-end test of the whole stack.

**Code worth reading**

| File | Why |
| --- | --- |
| [`internal/guard/dedup.go`](internal/guard/dedup.go) | Why an id is held while its event is written and marked as stored only afterwards |
| [`internal/sink/sink.go`](internal/sink/sink.go) | Consume, insert, then commit: at-least-once delivery |
| [`internal/store/migrations/003_events_per_minute_mv.sql`](internal/store/migrations/003_events_per_minute_mv.sql) | The materialized view behind the analytics |
| [`proto/pulsewire/v1/ingest.proto`](proto/pulsewire/v1/ingest.proto) | The gRPC API |
| [`test/e2e/e2e_test.go`](test/e2e/e2e_test.go) | End-to-end test of the whole pipeline |

## Architecture

```mermaid
flowchart LR
    C[Client apps] -- gRPC + API key --> I[ingest]
    I -- token bucket, dedup --> R[(Redis)]
    I -- acks=all --> K[(Kafka<br/>events topic)]
    K --> S[sink]
    S -- bad records --> D[(Kafka<br/>DLQ topic)]
    S -- batch insert --> CH[(ClickHouse<br/>events + per-minute MV)]
    Q[query] --> CH
    U[Dashboards / API users] -- HTTP + API key --> Q
    I & S & Q -. metrics .-> P[Prometheus] --> G[Grafana]
    I & S & Q -. traces .-> O[OTLP collector]
```

| Service | What it does | Port |
|---|---|---|
| `ingest` | gRPC `IngestService` (`Publish`, `PublishBatch`), API-key auth, validation, Redis rate limit and dedup, Kafka producer | 8080 (gRPC), 9090 (ops) |
| `sink` | Kafka consumer group, batch inserts into ClickHouse, dead-letter topic for undecodable records | 9090 (ops) |
| `query` | HTTP analytics API over the per-minute materialized view | 8081 (HTTP), 9090 (ops) |

## Guarantees and how they are kept

| Promise | How |
|---|---|
| A client retry never double-counts | Event ids are held in Redis while the event is written, and marked as stored for 24 h once Kafka has it. A duplicate gets `STATUS_DUPLICATE`, not an error, and only ever for an event that is stored. |
| An acknowledged event is not lost | `ingest` answers only after Kafka acknowledges with `acks=all`. If Kafka fails, the id is released so the client can retry. |
| An event whose answer got lost is not lost either | The write runs to its end when the caller hangs up. If the process is killed, its hold on the id ends after 30 s and the retry is accepted. Should both copies reach Kafka, the second takes the first one's timestamp, so they are the same row. The e2e test kills a writer before and after Kafka has the event. |
| A sink crash does not double-count | Offsets are committed only after ClickHouse has the batch. Replayed rows collapse in a `ReplacingMergeTree`, and counts use `uniqExact(event_id)`. The e2e test replays a full batch to prove it. |
| One bad record never blocks a partition | Records that can't be decoded, or that ClickHouse can't hold, go to a DLQ topic with the reason in a `dlq-error` header, and the rest of the batch is stored. |
| One noisy tenant cannot starve the rest | A Redis token bucket per tenant (Lua script, Redis clock, atomic across replicas). A batch takes all its tokens at once. Refusals carry `retry_after_ms`. |
| Tenants only see their own data | API keys map to a tenant, stored only as SHA-256 hashes and compared in constant time. A tenant can have two keys while one is replaced. Calls without a known key are refused before their message is read. An event whose `tenant_id` differs from the key's tenant is refused. |
| Shutdown loses nothing in flight | gRPC graceful stop, Kubernetes readiness on `/readyz`, and the sink leaves its consumer group cleanly. |

## API

The contract lives in [`proto/pulsewire/v1/ingest.proto`](proto/pulsewire/v1/ingest.proto) and is linted with `buf`.

```bash
# Publish one event (grpcurl, compose stack, demo key)
grpcurl -plaintext -H 'x-api-key: demo-key' -d '{
  "event": {"id": "evt_8f2c1a77", "tenant_id": "demo", "type": "checkout.completed",
            "attributes": {"plan": "pro"}}
}' localhost:8080 pulsewire.v1.IngestService/Publish
```

| gRPC outcome | Meaning |
|---|---|
| `STATUS_ACCEPTED` | Stored in Kafka. |
| `STATUS_DUPLICATE` | Same id already accepted in the window. |
| `InvalidArgument` | Validation failed (id, type, timestamps, attribute and payload limits). |
| `PermissionDenied` | `tenant_id` is not the key's tenant. |
| `ResourceExhausted` | Over the tenant's rate limit; the message says when to retry. |
| `Unavailable` | Redis or Kafka is down, or another request is writing this id right now; safe to retry with the same id. |

`PublishBatch` takes up to 500 events and returns one result per event, so a bad event never fails the batch.

Query API:

```bash
curl -H 'x-api-key: demo-key' 'localhost:8081/v1/counts?type=checkout.completed&interval=5m&from=2026-12-21T00:00:00Z'
curl -H 'x-api-key: demo-key' 'localhost:8081/v1/top-types?limit=5'
```

Counts are kept per minute, so a window is widened to whole minutes; the answer carries the `from` and `to` it used.

## Run it locally

```bash
docker compose -f deploy/compose.yaml up --build   # Kafka, Redis, ClickHouse, 3 services, Prometheus, Grafana
make loadgen                                       # 20,000 demo events
open http://localhost:3000                         # Grafana, "Pulsewire overview" dashboard
```

`loadgen -report run.jsonl -label steady -rate 1200 -for 3m` keeps to a rate and appends a JSON summary: what the API answered (accepted, duplicate, refused with the reasons), gRPC call latency percentiles and a per-second timeline. [demo/drill.py](demo/drill.py) runs the drill on the compose stack: it kills the sink mid-traffic, watches ClickHouse every second, and fails if any accepted event is missing or counted twice.

## Deploy to Kubernetes

```bash
kubectl create secret generic pulsewire-api-keys --from-literal=api-keys="acme=$(printf '%s' "$KEY" | sha256sum | cut -d' ' -f1)"
kubectl create secret generic pulsewire-clickhouse --from-literal=password="$CLICKHOUSE_PASSWORD"
helm install pulsewire deploy/helm/pulsewire \
  --set kafka.brokers=kafka:9092 --set redis.addr=redis-master:6379 --set clickhouse.addr=clickhouse:9000
```

The chart deploys the three services with an HPA and PodDisruptionBudget for `ingest`, gRPC liveness probes, readiness on `/readyz`, non-root read-only containers, a config checksum that rolls pods on config change, and an optional Prometheus Operator `ServiceMonitor`. Kafka, Redis and ClickHouse are brought separately (managed services or their own charts).

## Observability

- **Metrics:** `pulsewire_ingest_events_total{outcome}`, `pulsewire_ingest_batch_size`, `pulsewire_sink_records_total{outcome}`, `pulsewire_sink_insert_seconds`, `pulsewire_sink_insert_errors_total`, plus Go runtime metrics.
- **Alerts:** [`deploy/prometheus/alerts.yml`](deploy/prometheus/alerts.yml) pages when ingest refuses events or the sink cannot write, and opens a ticket for dead letters.
- **Dashboard:** [`deploy/grafana/dashboards/pulsewire-overview.json`](deploy/grafana/dashboards/pulsewire-overview.json).
- **Traces:** set `OTEL_EXPORTER_OTLP_ENDPOINT`. Trace context travels in Kafka headers, and each sink batch span links back to the ingest spans of its events.

## Tests

| Layer | What runs | Command |
|---|---|---|
| Unit | Validation rules, auth interceptor, every ingest outcome over a real gRPC connection (bufconn), sink retry/commit/DLQ order, query API errors | `go test -race ./...` |
| Redis | Token bucket burst and refill, per-tenant overrides, dedup hold, take-over after a crash, and release by the owner only | `PULSEWIRE_TEST_REDIS=localhost:6379 go test ./internal/guard/` |
| End to end | Publish through `ingest` into real Kafka, sink into real ClickHouse, check counts, top types, per-minute buckets, duplicates, writers killed half way, replay safety and the DLQ | `make up && make test-integration` |
| Deploy | `helm lint --strict`, rendered manifests validated with `kubeconform`, Docker image build, compose config | CI |

CI also runs `staticcheck`, `buf lint` and checks that generated protobuf code is up to date.

## Configuration

| Variable | Default | Used by |
|---|---|---|
| `PULSEWIRE_KAFKA_BROKERS` | `localhost:9092` | all |
| `PULSEWIRE_EVENTS_TOPIC` / `PULSEWIRE_DLQ_TOPIC` | `pulsewire.events.v1` / `…dlq` | all |
| `PULSEWIRE_API_KEYS` (`tenant=sha256hex,…`) | required | ingest, query |
| `PULSEWIRE_REDIS_ADDR` | `localhost:6379` | ingest |
| `PULSEWIRE_RATE_PER_SECOND` / `PULSEWIRE_RATE_BURST` | `200` / `1000` | ingest |
| `PULSEWIRE_DEDUP_WINDOW` | `24h` | ingest |
| `PULSEWIRE_CLICKHOUSE_ADDR` / `_DB` / `_USER` / `_PASSWORD` | `localhost:9000` / `default` / `default` / empty | sink, query |
| `PULSEWIRE_SINK_MAX_BATCH` | `5000` | sink |
| `PULSEWIRE_CREATE_TOPICS` / `PULSEWIRE_TOPIC_PARTITIONS` | `true` / `6` | sink |
| `OTEL_EXPORTER_OTLP_ENDPOINT` | unset (tracing off) | all |

## Not included

TLS: the services speak plain gRPC and HTTP inside the cluster, so put TLS at the ingress or the service mesh before an API key crosses a network you don't trust. Kafka, Redis and ClickHouse connections use no TLS or SASL either. One tenant's events share a Kafka partition (the key is the tenant), so a single tenant is limited to what one partition can take.

## Project layout

```
proto/            gRPC contract (buf)
gen/              generated Go code (checked in, verified in CI)
cmd/              ingest, sink, query, loadgen
internal/         auth, event, guard (Redis), queue (Kafka), sink, store (ClickHouse), query, telemetry
deploy/           compose stack, Helm chart, Prometheus rules, Grafana dashboard
test/e2e/         end-to-end test against real infrastructure
```

## License

MIT
