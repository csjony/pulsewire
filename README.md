# Pulsewire

**Product event ingestion you can trust: every event counted once, queryable in seconds.**

Pulsewire takes product events (page views, sign-ups, checkouts) from apps and backends over gRPC, protects the pipeline with per-tenant rate limits and dedup, queues events in Kafka, stores them in ClickHouse, and serves per-minute analytics over a small HTTP API. It runs as three small Go services, ships with a Helm chart for Kubernetes and has Prometheus metrics, Grafana dashboards and OpenTelemetry tracing built in.

> Portfolio project by Md. Jamshedul Hoque, built with AI-assisted engineering. Every behaviour described here is covered by the tests in this repo.

**[See the last load test](https://csjony.github.io/pulsewire/)**: on every push CI starts the whole stack, sends events through the gRPC API (steady traffic, clients retrying batches with `go run ./cmd/loadgen -replay`, and a burst over the rate limit), checks in ClickHouse that every accepted event was stored exactly once, and publishes where each event went, the answers second by second, the query API's results, Prometheus rates and the Grafana dashboard.

| Where every event went | Second by second |
|---|---|
| [![The load test summary and pipeline counts](https://csjony.github.io/pulsewire/shots/overview.png)](https://csjony.github.io/pulsewire/) | [![Accepted, duplicate and refused answers per second](https://csjony.github.io/pulsewire/shots/timeline.png)](https://csjony.github.io/pulsewire/#timeline) |

[![CI](https://github.com/csjony/pulsewire/actions/workflows/ci.yml/badge.svg)](https://github.com/csjony/pulsewire/actions/workflows/ci.yml)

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
| A client retry never double-counts | Event ids are claimed in Redis (`SET NX` with a 24 h window) before producing. A duplicate gets `STATUS_DUPLICATE`, not an error. |
| An acknowledged event is not lost | `ingest` answers only after Kafka acknowledges with `acks=all`. If Kafka fails, the id is released so the client can retry. |
| A sink crash does not double-count | Offsets are committed only after ClickHouse has the batch. Replayed rows collapse in a `ReplacingMergeTree`, and counts use `uniqExact(event_id)`. The e2e test replays a full batch to prove it. |
| One bad record never blocks a partition | Undecodable records go to a DLQ topic with the reason in a `dlq-error` header, then the batch continues. |
| One noisy tenant cannot starve the rest | A Redis token bucket per tenant (Lua script, Redis clock, atomic across replicas). A batch takes all its tokens at once. Refusals carry `retry_after_ms`. |
| Tenants only see their own data | API keys map to a tenant, stored only as SHA-256 hashes and compared in constant time. An event whose `tenant_id` differs from the key's tenant is refused. |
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
| `Unavailable` | Redis or Kafka is down; safe to retry with the same id. |

`PublishBatch` takes up to 500 events and returns one result per event, so a bad event never fails the batch.

Query API:

```bash
curl -H 'x-api-key: demo-key' 'localhost:8081/v1/counts?type=checkout.completed&interval=5m&from=2026-12-21T00:00:00Z'
curl -H 'x-api-key: demo-key' 'localhost:8081/v1/top-types?limit=5'
```

## Run it locally

```bash
docker compose -f deploy/compose.yaml up --build   # Kafka, Redis, ClickHouse, 3 services, Prometheus, Grafana
make loadgen                                       # 20,000 demo events
open http://localhost:3000                         # Grafana, "Pulsewire overview" dashboard
```

`loadgen -report run.jsonl -label steady` appends a JSON summary of each run: what the API answered (accepted, duplicate, refused with the reasons), gRPC call latency percentiles and a per-second timeline. [demo/collect.py](demo/collect.py) adds what ClickHouse stored, the query API's answers and Prometheus series, and fails if any accepted event is missing or stored twice.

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
| Redis | Token bucket burst and refill, per-tenant overrides, dedup claim and release | `PULSEWIRE_TEST_REDIS=localhost:6379 go test ./internal/guard/` |
| End to end | Publish through `ingest` into real Kafka, sink into real ClickHouse, check counts, top types, per-minute buckets, duplicates, replay safety and the DLQ | `make up && make test-integration` |
| Deploy | `helm lint --strict`, rendered manifests validated with `kubeconform`, Docker image build, compose config | CI |

CI also runs `staticcheck`, `buf lint` and checks that generated protobuf code is up to date.

## Configuration

| Variable | Default | Used by |
|---|---|---|
| `PULSEWIRE_KAFKA_BROKERS` | `localhost:9092` | all |
| `PULSEWIRE_EVENTS_TOPIC` / `PULSEWIRE_DLQ_TOPIC` | `pulsewire.events.v1` / `…dlq` | all |
| `PULSEWIRE_API_KEYS` | required | ingest, query |
| `PULSEWIRE_REDIS_ADDR` | `localhost:6379` | ingest |
| `PULSEWIRE_RATE_PER_SECOND` / `PULSEWIRE_RATE_BURST` | `200` / `1000` | ingest |
| `PULSEWIRE_DEDUP_WINDOW` | `24h` | ingest |
| `PULSEWIRE_CLICKHOUSE_ADDR` / `_DB` / `_USER` / `_PASSWORD` | `localhost:9000` / `default` / `default` / empty | sink, query |
| `PULSEWIRE_SINK_MAX_BATCH` | `5000` | sink |
| `PULSEWIRE_CREATE_TOPICS` / `PULSEWIRE_TOPIC_PARTITIONS` | `true` / `6` | sink |
| `OTEL_EXPORTER_OTLP_ENDPOINT` | unset (tracing off) | all |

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
