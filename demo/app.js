// Pulsewire demo: renders the numbers CI collected from its load test.
const $ = (id) => document.getElementById(id);
const esc = (s) => String(s).replace(/[&<>"]/g, (c) => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;" })[c]);
const n = (x) => Math.round(x).toLocaleString("en-GB");
const sum = (xs, f) => xs.reduce((a, x) => a + f(x), 0);
const PHASES = { steady: "Steady traffic", retries: "Client retries", burst: "Burst over the limit" };

const data = await (await fetch("data.json")).json();
const runs = data.runs;
const t0 = Math.min(...runs.map((r) => Date.parse(r.started)));
const total = {
  sent: sum(runs, (r) => r.sent),
  accepted: sum(runs, (r) => r.accepted),
  duplicate: sum(runs, (r) => r.duplicate),
  rejected: sum(runs, (r) => r.rejected),
};
const steadyCalls = runs.filter((r) => r.label === "steady");
const p95 = steadyCalls.length ? Math.max(...steadyCalls.map((r) => r.latency_ms.p95)) : 0;
const once = data.stored.rows === data.stored.ids && data.stored.rows === total.accepted;

$("when").textContent = `· ${new Date(data.when).toLocaleString("en-GB", { timeZone: "UTC", day: "numeric", month: "short", year: "numeric", hour: "2-digit", minute: "2-digit" })} UTC`;
$("headline").innerHTML = [
  [n(total.sent), "events sent over gRPC"],
  [n(total.accepted), "accepted", "ok"],
  [n(total.duplicate), "retries answered as duplicates", "dup"],
  [n(total.rejected), "refused over the rate limit", "rej"],
  [n(data.stored.rows), once ? "stored in ClickHouse, each exactly once ✓" : "stored in ClickHouse (check failed)", once ? "ok" : "bad"],
  [data.queryable_s < 1 ? "< 1 s" : `${data.queryable_s.toFixed(1)} s`, "after the last event, every accepted one was in ClickHouse"],
  [`${p95.toFixed(1)} ms`, "p95 gRPC call, 100 events each"],
].map(([b, t, c]) => `<div class="stat ${c || ""}"><b>${esc(b)}</b><span>${esc(t)}</span></div>`).join("");

// Where every event went.
const ing = data.counters.pulsewire_ingest_events_total || {};
const sink = data.counters.pulsewire_sink_records_total || {};
const boxes = [
  ["Client apps", n(total.sent), "events in batches of 100, with an API key", "client"],
  ["ingest", n(total.accepted), `accepted · ${n(total.duplicate)} duplicates · ${n(total.rejected)} refused`, "svc", "Redis: event-id claims (SET NX) and a token bucket per tenant"],
  ["Kafka", n(total.accepted), "on the events topic, acks from all replicas", "store"],
  ["sink", n(sink.stored || data.stored.rows), `stored in batches · ${n(sink.dead_letter || 0)} to the dead-letter topic`, "svc", data.insert_p95_s != null ? `ClickHouse insert p95 ${(data.insert_p95_s * 1000).toFixed(0)} ms` : ""],
  ["ClickHouse", n(data.stored.rows), `rows · ${n(data.stored.ids)} unique event ids`, "store"],
  ["query API", "HTTP", "per-minute counts and top types for dashboards", "svc"],
];
$("pipeline").innerHTML = boxes.map(([h, b, s, cls, note], i) =>
  `${i ? '<div class="arrow" aria-hidden="true">→</div>' : ""}<div class="box ${cls}"><h3>${esc(h)}</h3><b>${esc(b)}</b><p>${esc(s)}</p>${note ? `<p class="note2">${esc(note)}</p>` : ""}</div>`).join("");

// Second by second, all runs on one time axis.
(function timeline() {
  const seconds = [];
  const bands = [];
  for (const r of runs) {
    const off = Math.round((Date.parse(r.started) - t0) / 1000);
    r.timeline.forEach((s) => {
      const t = off + s.t;
      seconds[t] = seconds[t] || { accepted: 0, duplicate: 0, rejected: 0 };
      seconds[t].accepted += s.accepted;
      seconds[t].duplicate += s.duplicate;
      seconds[t].rejected += s.rejected;
    });
    const end = off + Math.max(1, Math.ceil(r.duration_ms / 1000));
    const last = bands[bands.length - 1];
    if (last && last.label === r.label) last.end = end;
    else bands.push({ label: r.label, start: off, end });
  }
  const len = seconds.length;
  const max = Math.max(1, ...Array.from(seconds, (s) => (s ? s.accepted + s.duplicate + s.rejected : 0)));
  const W = 1000, H = 260, L = 48, B = 26, T = 26, R = 8;
  const x = (t) => L + (t / len) * (W - L - R);
  const bw = Math.max(1, (W - L - R) / len - 0.6);
  const y = (v) => T + (1 - v / max) * (H - T - B);
  let svg = "";
  for (const b of bands) {
    svg += `<rect class="band ${b.label}" x="${x(b.start)}" y="${T - 22}" width="${Math.max(2, x(b.end) - x(b.start))}" height="${H - B - T + 22}"/>`;
    svg += `<text class="bandlabel" x="${x(b.start) + 4}" y="${T - 8}">${esc(PHASES[b.label] || b.label)}</text>`;
  }
  const ticks = 5;
  for (let i = 0; i <= ticks; i++) {
    const v = (max * i) / ticks;
    svg += `<line class="grid" x1="${L}" x2="${W - R}" y1="${y(v)}" y2="${y(v)}"/><text x="${L - 6}" y="${y(v) + 4}" text-anchor="end">${n(v)}</text>`;
  }
  for (let t = 0; t < len; t += 20) svg += `<text x="${x(t)}" y="${H - 6}" text-anchor="middle">${t}s</text>`;
  seconds.forEach((s, t) => {
    if (!s) return;
    let top = H - B;
    for (const k of ["accepted", "duplicate", "rejected"]) {
      if (!s[k]) continue;
      const hh = (s[k] / max) * (H - T - B);
      top -= hh;
      svg += `<rect class="s-${k}" x="${x(t).toFixed(1)}" y="${top.toFixed(1)}" width="${bw.toFixed(1)}" height="${hh.toFixed(1)}"><title>${t}s: ${s.accepted} accepted, ${s.duplicate} duplicates, ${s.rejected} refused</title></rect>`;
    }
  });
  $("chart").innerHTML = `<svg viewBox="0 0 ${W} ${H}" role="img" aria-label="Answers per second during the load test">${svg}</svg>`;

  // One row per phase, the eight steady runs summed.
  const rows = [];
  for (const r of runs) {
    const last = rows[rows.length - 1];
    if (last && last.label === r.label) last.items.push(r);
    else rows.push({ label: r.label, items: [r] });
  }
  const reasons = (items) => {
    const all = {};
    items.forEach((r) => Object.entries(r.reasons || {}).forEach(([k, v]) => (all[k] = (all[k] || 0) + v)));
    return Object.entries(all).map(([k, v]) => `${n(v)} × ${k}`).join("; ");
  };
  $("runs").innerHTML = `<tr><th>Phase</th><th>Sent</th><th>Accepted</th><th>Duplicates</th><th>Refused</th><th>gRPC call p50 / p95 / p99</th></tr>` +
    rows.map(({ label, items }) => {
      const lat = (k) => Math.max(...items.map((r) => r.latency_ms[k] || 0)).toFixed(1);
      const why = reasons(items);
      return `<tr><td><b>${esc(PHASES[label] || label)}</b>${items.length > 1 ? ` <span class="muted small">${items.length} runs</span>` : ""}${why ? `<br><span class="muted small">${esc(why)}</span>` : ""}</td>` +
        `<td>${n(sum(items, (r) => r.sent))}</td><td class="ok">${n(sum(items, (r) => r.accepted))}</td><td class="dup">${n(sum(items, (r) => r.duplicate))}</td><td class="rej">${n(sum(items, (r) => r.rejected))}</td>` +
        `<td class="mono">${lat("p50")} / ${lat("p95")} / ${lat("p99")} ms</td></tr>`;
    }).join("");
})();

// Query API answers.
const QUERIES = [
  ["top", "Top event types"],
  ["checkouts", "Checkouts per 5 minutes"],
  ["views", "Page views per 5 minutes"],
  ["signups", "Sign-ups per 15 minutes"],
];
function bars(items, label, value) {
  const max = Math.max(1, ...items.map(value));
  return `<div class="hbars">${items.map((it) => `<div class="hbar"><span>${esc(label(it))}</span><div class="bar"><i style="width:${((100 * value(it)) / max).toFixed(1)}%"></i></div><b>${n(value(it))}</b></div>`).join("")}</div>`;
}
function columns(buckets) {
  const nonzero = buckets.filter((b) => b.count > 0);
  const show = nonzero.length ? buckets.slice(buckets.indexOf(nonzero[0])) : buckets;
  const max = Math.max(1, ...show.map((b) => b.count));
  const hhmm = (s) => s.slice(11, 16);
  return `<div class="cols">${show.map((b) => `<div class="col" title="${esc(hhmm(b.start))} UTC: ${b.count}"><i style="height:${((100 * b.count) / max).toFixed(1)}%"></i><span>${esc(hhmm(b.start))}</span></div>`).join("")}</div>` +
    `<p class="muted small">Events are stamped with when they happened (up to an hour before they were sent), so the counts spread over the past hour. Total: ${n(sum(show, (b) => b.count))}.</p>`;
}
function showQuery(key) {
  const q = data.queries[key];
  document.querySelectorAll("#tabs button").forEach((b) => b.setAttribute("aria-selected", String(b.dataset.key === key)));
  $("curl").textContent = `curl -H 'x-api-key: …' 'https://pulsewire.example${q.path}'`;
  $("answer").innerHTML = key === "top"
    ? bars(q.body.types, (t) => t.type, (t) => t.count)
    : columns(q.body.buckets || []);
  $("json").textContent = JSON.stringify(q.body, null, 2);
}
$("tabs").innerHTML = QUERIES.map(([k, l]) => `<button type="button" role="tab" data-key="${k}">${esc(l)}</button>`).join("");
$("tabs").addEventListener("click", (e) => { const b = e.target.closest("button"); if (b) showQuery(b.dataset.key); });
showQuery("top");

// Prometheus: ingest rate by outcome.
(function prom() {
  const series = data.series.filter((s) => s.points.some(([, v]) => v > 0));
  if (!series.length) { $("prom").innerHTML = '<p class="muted">No samples.</p>'; return; }
  const ts = series.flatMap((s) => s.points.map(([t]) => t));
  const tmin = Math.min(...ts), tmax = Math.max(...ts);
  const vmax = Math.max(1, ...series.flatMap((s) => s.points.map(([, v]) => v)));
  const W = 520, H = 220, L = 44, B = 24, T = 10, R = 10;
  const x = (t) => L + ((t - tmin) / Math.max(1, tmax - tmin)) * (W - L - R);
  const y = (v) => T + (1 - v / vmax) * (H - T - B);
  const cls = { accepted: "ok", duplicate: "dup", rate_limited: "rej" };
  let svg = [0, 0.5, 1].map((f) => `<line class="grid" x1="${L}" x2="${W - R}" y1="${y(vmax * f)}" y2="${y(vmax * f)}"/><text x="${L - 6}" y="${y(vmax * f) + 4}" text-anchor="end">${n(vmax * f)}/s</text>`).join("");
  for (const s of series) {
    svg += `<path class="line ${cls[s.outcome] || "other"}" d="${s.points.map(([t, v], i) => `${i ? "L" : "M"}${x(t).toFixed(1)},${y(v).toFixed(1)}`).join("")}"/>`;
  }
  $("prom").innerHTML = `<svg viewBox="0 0 ${W} ${H}" role="img" aria-label="Ingest events per second">${svg}</svg>` +
    `<div class="legend">${series.map((s) => `<span><i class="${cls[s.outcome] || "other"}"></i>${esc(s.outcome.replace("_", " "))}</span>`).join("")}</div>`;
  $("promnote").textContent = `rate(pulsewire_ingest_events_total[30s]) by outcome, from the Prometheus that scraped the services every 15 s. Its counters: ${Object.entries(ing).map(([k, v]) => `${n(v)} ${k.replace("_", " ")}`).join(", ")}.`;
})();

document.body.dataset.ready = "1";
