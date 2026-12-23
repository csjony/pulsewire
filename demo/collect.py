"""Collects what the CI load test did into data.json for the demo page.

Reads loadgen's JSON lines, then asks the running stack: ClickHouse (how many
events are stored, and is each stored once?), the query API (the answers a
dashboard would get) and Prometheus (counters by outcome and rate series).
Measures how long the last accepted event takes to become queryable.

Usage: python3 demo/collect.py <loadgen.jsonl> <out/data.json>
"""

import json
import sys
import time
import urllib.parse
import urllib.request
from datetime import UTC, datetime, timedelta

CLICKHOUSE = "http://localhost:8123/"
QUERY_API = "http://localhost:8081"
PROMETHEUS = "http://localhost:9091"
TENANT = "demo"


def get(url: str, headers: dict | None = None) -> bytes:
    req = urllib.request.Request(url, headers=headers or {})
    with urllib.request.urlopen(req, timeout=30) as resp:  # the local stack CI started
        return resp.read()


def clickhouse(sql: str) -> list[dict]:
    q = urllib.parse.urlencode({"query": sql + " FORMAT JSON"})
    auth = {"X-ClickHouse-User": "pulsewire", "X-ClickHouse-Key": "pulsewire"}
    return json.loads(get(f"{CLICKHOUSE}?{q}", auth))["data"]


def api(path: str) -> dict:
    return json.loads(get(f"{QUERY_API}{path}", {"x-api-key": "demo-key"}))


def prom(query: str) -> list[dict]:
    return json.loads(get(f"{PROMETHEUS}/api/v1/query?" + urllib.parse.urlencode({"query": query})))["data"]["result"]


def prom_range(query: str, start: float, end: float, step: int) -> list[dict]:
    params = urllib.parse.urlencode({"query": query, "start": start, "end": end, "step": step})
    return json.loads(get(f"{PROMETHEUS}/api/v1/query_range?{params}"))["data"]["result"]


def stored() -> tuple[int, int]:
    row = clickhouse(f"SELECT count() AS rows, uniqExact(event_id) AS ids FROM events WHERE tenant_id = '{TENANT}'")[0]
    return int(row["rows"]), int(row["ids"])


def main() -> None:
    runs = [json.loads(line) for line in open(sys.argv[1]) if line.strip()]
    accepted = sum(r["accepted"] for r in runs)
    sent = sum(r["sent"] for r in runs)
    last_end = max(datetime.fromisoformat(r["started"]) + timedelta(milliseconds=r["duration_ms"]) for r in runs)

    # How long until every accepted event is in ClickHouse and the query API counts it.
    rows = ids = 0
    for _ in range(240):
        rows, ids = stored()
        if rows >= accepted:
            break
        time.sleep(0.25)
    queryable_s = (datetime.now(UTC) - last_end).total_seconds()

    # Prometheus scrapes every 15 s: wait until its counters have seen every event.
    counters: dict[str, dict[str, float]] = {}
    for _ in range(40):
        counters = {
            name: {r["metric"].get("outcome", ""): float(r["value"][1]) for r in prom(f"sum by (outcome) ({name})")}
            for name in ("pulsewire_ingest_events_total", "pulsewire_sink_records_total")
        }
        if sum(counters["pulsewire_ingest_events_total"].values()) >= sent:
            break
        time.sleep(2)
    insert_p95 = prom("histogram_quantile(0.95, sum by (le) (rate(pulsewire_sink_insert_seconds_bucket[10m])))")
    first = min(datetime.fromisoformat(r["started"]) for r in runs)
    series = prom_range(
        "sum by (outcome) (rate(pulsewire_ingest_events_total[30s]))",
        first.timestamp() - 15,
        datetime.now(UTC).timestamp(),
        5,
    )

    frm = (datetime.now(UTC) - timedelta(hours=2)).strftime("%Y-%m-%dT%H:%M:%SZ")
    queries = {
        "top": f"/v1/top-types?limit=10&from={frm}",
        "checkouts": f"/v1/counts?type=checkout.completed&interval=5m&from={frm}",
        "views": f"/v1/counts?type=page.viewed&interval=5m&from={frm}",
        "signups": f"/v1/counts?type=signup.completed&interval=15m&from={frm}",
    }
    answers = {name: {"path": path, "body": api(path)} for name, path in queries.items()}

    data = {
        "when": datetime.now(UTC).isoformat(timespec="seconds"),
        "runs": runs,
        "stored": {"rows": rows, "ids": ids},
        "queryable_s": round(queryable_s, 2),
        "counters": counters,
        "insert_p95_s": float(insert_p95[0]["value"][1]) if insert_p95 else None,
        "series": [
            {"outcome": s["metric"].get("outcome", ""), "points": [[float(t), float(v)] for t, v in s["values"]]}
            for s in series
        ],
        "queries": answers,
    }
    with open(sys.argv[2], "w") as f:
        json.dump(data, f)
    print(json.dumps({k: data[k] for k in ("stored", "queryable_s", "counters", "insert_p95_s")}, indent=2))
    if rows != accepted or ids != rows:
        sys.exit(f"expected {accepted} events stored once each, found {rows} rows and {ids} ids")


if __name__ == "__main__":
    main()
