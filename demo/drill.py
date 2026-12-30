"""The drill behind the demo page: three minutes of traffic from three made-up customers, with
three things going wrong along the way.

  0:30  one customer sends 40 batches twice, as a client does when it times out and retries
  1:00  another floods the API at five times its limit for 15 seconds
  1:35  the sink, the only process that writes to ClickHouse, is killed; it's started again
        20 seconds later

Meanwhile it asks ClickHouse every second how many events it holds. Afterwards it checks that
every event the API accepted is stored, once, and writes what happened for the page.

Usage: python3 demo/drill.py <loadgen binary> <out/data.json>
       (with deploy/compose.yaml and demo/compose.demo.yaml running)
"""

import json
import subprocess
import sys
import tempfile
import threading
import time
import urllib.parse
import urllib.request
from datetime import UTC, datetime, timedelta
from pathlib import Path

LOADGEN, OUT = sys.argv[1], Path(sys.argv[2])
CLICKHOUSE, QUERY_API, PROMETHEUS = "http://localhost:8123/", "http://localhost:8081", "http://localhost:9091"
CUSTOMERS = {"greenleaf": 1200, "northpost": 800, "ridekit": 500}  # events per second
LENGTH, RETRY_AT, FLOOD_AT, KILL_AT, START_AT = 180, 30, 60, 95, 115
SINK = "pulsewire-sink-1"


def get(url: str, headers: dict | None = None) -> bytes:
    with urllib.request.urlopen(urllib.request.Request(url, headers=headers or {}), timeout=30) as resp:
        return resp.read()


def clickhouse(sql: str) -> list[dict]:
    auth = {"X-ClickHouse-User": "pulsewire", "X-ClickHouse-Key": "pulsewire"}
    return json.loads(get(f"{CLICKHOUSE}?{urllib.parse.urlencode({'query': sql + ' FORMAT JSON'})}", auth))["data"]


def stored() -> int:
    return int(clickhouse("SELECT uniqExact(event_id) AS n FROM events")[0]["n"])


def send(work: Path, label: str, tenant: str, *args: str) -> subprocess.Popen:
    report = work / f"{label}-{tenant}.jsonl"
    return subprocess.Popen(
        [LOADGEN, "-key", f"{tenant}-key", "-tenant", tenant, "-label", label, "-report", str(report), *args],
        stderr=subprocess.DEVNULL,
    )


def main() -> None:
    with tempfile.TemporaryDirectory() as tmp:
        work = Path(tmp)
        # Warm up first: connections, Kafka metadata and code paths that are slow only once.
        for tenant in CUSTOMERS:
            send(work, "warmup", tenant, "-n", "2000", "-rate", "1000").wait()
        warm = sum(json.loads(p.read_text())["accepted"] for p in work.glob("warmup-*"))
        while stored() < warm:
            time.sleep(0.5)

        start = time.time()
        polls: list[tuple[float, int]] = []
        done = threading.Event()

        def poll() -> None:
            while not done.is_set():
                polls.append((round(time.time() - start, 2), stored() - warm))
                time.sleep(1)

        watcher = threading.Thread(target=poll)
        watcher.start()

        def at(second: float) -> None:
            time.sleep(max(0, start + second - time.time()))

        jobs = [
            send(work, "steady", t, "-rate", str(r), "-for", f"{LENGTH}s", "-batch", "50") for t, r in CUSTOMERS.items()
        ]
        at(RETRY_AT)
        jobs.append(send(work, "retry", "northpost", "-n", "4000", "-replay", "40", "-rate", "800"))
        at(FLOOD_AT)
        jobs.append(send(work, "flood", "ridekit", "-rate", "10000", "-for", "15s", "-batch", "500"))
        at(KILL_AT)
        subprocess.run(["docker", "kill", "-s", "KILL", SINK], check=True, capture_output=True)
        killed = time.time() - start
        at(START_AT)
        subprocess.run(["docker", "start", SINK], check=True, capture_output=True)
        started = time.time() - start
        for job in jobs:
            if job.wait() != 0:
                sys.exit("a load generator failed")

        runs = [json.loads(p.read_text()) for p in sorted(work.glob("*.jsonl")) if not p.name.startswith("warmup")]
        accepted = sum(r["accepted"] for r in runs)
        for _ in range(120):
            if polls[-1][1] >= accepted:
                break
            time.sleep(0.5)
        done.set()
        watcher.join()

    # One row per second: what each customer's calls were answered, and what was stored by then.
    seconds: list[dict] = [{"t": t, "by": {c: [0, 0, 0] for c in CUSTOMERS}, "p95": 0} for t in range(LENGTH + 1)]
    for r in runs:
        offset = datetime.fromisoformat(r["started"]).timestamp() - start
        for s in r["timeline"]:
            t = min(LENGTH, int(offset + s["t"]))
            row = seconds[t]["by"][r["tenant"]]
            for i, key in enumerate(("accepted", "duplicate", "rejected")):
                row[i] += s[key]
            if r["label"] == "steady":
                seconds[t]["p95"] = max(seconds[t]["p95"], s["p95_ms"])

    rows = clickhouse("SELECT count() AS n, uniqExact(event_id) AS ids FROM events")[0]
    counted = 0
    since = (datetime.now(UTC) - timedelta(hours=3)).strftime("%Y-%m-%dT%H:%M:%SZ")
    answers: dict[str, dict] = {}
    for tenant in CUSTOMERS:
        for name, path in {
            "types": f"/v1/top-types?limit=10&from={since}",
            "views": f"/v1/counts?type=page.viewed&interval=5m&from={since}",
            "checkouts": f"/v1/counts?type=checkout.completed&interval=5m&from={since}",
        }.items():
            began = time.perf_counter()
            body = json.loads(get(QUERY_API + path, {"x-api-key": f"{tenant}-key"}))
            ms = round((time.perf_counter() - began) * 1000, 1)
            answers[f"{tenant}/{name}"] = {"path": path, "ms": ms, "body": body}
        counted += sum(t["count"] for t in answers[f"{tenant}/types"]["body"]["types"])

    steady = [r for r in runs if r["label"] == "steady"]
    data = {
        "when": datetime.now(UTC).isoformat(timespec="seconds"),
        "length": LENGTH,
        "events": {"retry": RETRY_AT, "flood": FLOOD_AT, "killed": round(killed, 1), "started": round(started, 1)},
        "limit": 2000,
        "customers": CUSTOMERS,
        "sent": sum(r["sent"] for r in runs),
        "accepted": accepted,
        "duplicate": sum(r["duplicate"] for r in runs),
        "rejected": sum(r["rejected"] for r in runs),
        "stored": int(rows["ids"]) - warm,
        "counted": counted - warm,
        "p95_ms": max(r["latency_ms"]["p95"] for r in steady),
        "p50_ms": sorted(r["latency_ms"]["p50"] for r in steady)[1],
        "seconds": seconds,
        "polls": polls,
        "answers": answers,
    }
    OUT.write_text(json.dumps(data))
    print(json.dumps({k: v for k, v in data.items() if isinstance(v, int | float | str | dict) and k != "answers"}, indent=1))
    if data["stored"] != accepted or data["counted"] != accepted:
        sys.exit(f"accepted {accepted} events, but {data['stored']} are stored and the query API counts {data['counted']}")


if __name__ == "__main__":
    main()
