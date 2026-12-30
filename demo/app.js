// The demo page: replays the drill recorded in data.json (demo/drill.py) and shows the query
// API's answers. Every number on the page is counted from that file.
const $ = (id) => document.getElementById(id);
const esc = (s) => String(s ?? "").replace(/[&<>"]/g, (c) => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;" })[c]);
const n = (x) => Math.round(x).toLocaleString("en-US");
const k = (x) => (x >= 1000 ? `${(x / 1000).toFixed(x % 1000 && x < 10000 ? 1 : 0)}k` : `${Math.round(x)}`);
const clock = (s) => `${Math.floor(s / 60)}:${String(Math.floor(s % 60)).padStart(2, "0")}`;
const data = await fetch("data.json").then((r) => r.json());
const { seconds, polls, events: ev } = data;
const names = Object.keys(data.customers);
const T = Math.ceil(Math.max(data.length, polls.at(-1)[0]));

// ---- Second by second ----
const rate = seconds.map((s) => names.reduce((a, c) => a.map((v, i) => v + s.by[c][i]), [0, 0, 0]));
const run = [[0, 0, 0]]; // totals up to each second
rate.forEach((r) => run.push(run.at(-1).map((v, i) => v + r[i])));
const between = (list, t) => { const i = Math.min(Math.floor(t), list.length - 1), j = Math.min(i + 1, list.length - 1); return list[i].map((v, x) => v + (list[j][x] - v) * (t - i)); };
const totals = (t) => (t >= T ? run.at(-1) : between(run, t));
const storedAt = (t) => {
  const i = polls.findLastIndex(([p]) => p <= t);
  if (i < 0) return 0;
  const [a, x] = polls[i], [b, y] = polls[i + 1] ?? [a + 1, x];
  return x + (y - x) * Math.min(1, (t - a) / (b - a));
};
const waiting = (t) => Math.max(0, totals(t)[0] - storedAt(t));
const peak = Math.max(...polls.map(([t]) => waiting(t)));
const caught = polls.find(([t]) => t > ev.started + 1 && waiting(t) < 0.06 * peak)?.[0] ?? polls.at(-1)[0];

$("sub").textContent = `${n(data.accepted)} product events in three minutes, from three customers. All ${n(data.stored)} are stored, each counted once.`;
const MOMENTS = [
  ["Normal traffic", 0, ev.retry, `Three customers send ${n(Object.values(data.customers).reduce((a, b) => a + b))} events a second between them. Half the API's answers arrive within ${data.p50_ms.toFixed(1)} ms.`],
  ["Retries", ev.retry, ev.flood - 14, `Northpost sends 40 batches a second time, as an app does when it never saw the answer. All ${n(data.duplicate)} repeats are recognised and not counted again.`],
  ["A flood", ev.flood, ev.flood + 15, `Ridekit sends five times what it's allowed. ${n(data.rejected)} events are turned away with a time to try again, and the other two customers don't notice.`],
  ["Writer killed", ev.killed, ev.started, `The only process that writes to the database is killed. The API keeps saying yes, because Kafka holds the events until the writer is back.`],
  ["Catching up", ev.started, caught, `The writer is started again and works through what piled up, up to ${n(peak)} events. It's level again ${Math.round(caught - ev.killed)} seconds after the crash, with nothing missing.`],
];
$("moments").innerHTML = MOMENTS.map(([name], i) => `<button type="button" data-i="${i}" aria-pressed="false">${name}</button>`).join("");

// ---- Charts ----
const small = innerWidth < 620;
const W = small ? 400 : 1140, L = 50, R = 6, x = (t) => L + (t / T) * (W - L - R);
const TINT = ["", "#7cb7ff", "#ff7468", "#ffb648", "#ffb648"];
function chart(id, title, H, max, draw, unit = "") {
  const y = (v) => H - 4 - (Math.min(v, max) / max) * (H - 20);
  const bands = MOMENTS.map(([, a, b], i) => (TINT[i] ? `<rect class="band" data-i="${i}" x="${x(a)}" y="0" width="${x(b) - x(a)}" height="${H}" fill="${TINT[i]}" fill-opacity="0.07"/>` : "")).join("");
  const grid = [0, max / 2, max].map((v) => `<line x1="${L}" x2="${W - R}" y1="${y(v)}" y2="${y(v)}" stroke="#22343d"/><text x="${L - 8}" y="${y(v) + 4}" text-anchor="end">${k(v)}${v ? unit : ""}</text>`).join("");
  return `<p class="title">${title}</p><div class="chart"><svg viewBox="0 0 ${W} ${H}" role="img" aria-label="${title.replace(/<[^>]*>/g, "")}"><defs><clipPath id="c-${id}"><rect class="reveal" x="0" y="-10" width="${W}" height="${H + 20}"/></clipPath></defs>${bands}${grid}<g clip-path="url(#c-${id})">${draw(y)}</g><line class="now" x1="${L}" x2="${L}" y1="0" y2="${H}" stroke="#e8f0f2" stroke-width="1.5"/></svg></div>`;
}
const area = (pts, y, base = () => 0) => `M${pts.map(([t, v]) => `${x(t).toFixed(1)},${y(v).toFixed(1)}`).join("L")}L${pts.slice().reverse().map(([t], i) => `${x(t).toFixed(1)},${y(base(pts.length - 1 - i)).toFixed(1)}`).join("L")}Z`;
const nice = (v) => { const p = 10 ** Math.floor(Math.log10(v)); return [1, 1.5, 2, 3, 4, 5, 6, 8, 10].map((m) => m * p).find((m) => m >= v); };
const line = (pts, y) => pts.map(([t, v]) => `${x(t).toFixed(1)},${y(v).toFixed(1)}`).join(" ");
const col = (i, j) => seconds.slice(0, data.length).map((s) => [s.t + 0.5, rate[s.t].slice(i, j).reduce((a, b) => a + b, 0)]);
const sum = (i) => col(0, i + 1);
const back = Array.from({ length: T * 2 + 1 }, (_, i) => [i / 2, waiting(i / 2)]);
const lat = seconds.slice(0, data.length).map((s) => [s.t + 0.5, s.p95]);
const steadyMax = nice(Math.max(...sum(2).map(([, v]) => v)));
addEventListener("resize", () => { if (innerWidth < 620 !== small) location.reload(); });
$("charts").innerHTML =
  chart("a", "<b>Answers a second</b>, accepted, duplicate and refused", 190, steadyMax, (y) => {
    const s0 = sum(0), s1 = sum(1), s2 = sum(2);
    return `<path d="${area(s2, y, (i) => s1[i][1])}" fill="#ff7468" fill-opacity="0.85"/><path d="${area(s1, y, (i) => s0[i][1])}" fill="#7cb7ff"/><path d="${area(s0, y)}" fill="#37d399" fill-opacity="0.85"/>`;
  }) +
  chart("b", "<b>Waiting in Kafka</b>, accepted but not yet in the database", 130, nice(peak), (y) => `<path d="${area(back, y)}" fill="#ffb648" fill-opacity="0.85"/>`) +
  chart("c", "<b>Response time</b>, 95 of 100 calls are faster than this", 110, nice(Math.max(...lat.map(([, v]) => v))), (y) => `<polyline points="${line(lat, y)}" fill="none" stroke="#e8f0f2" stroke-width="1.8"/>`, " ms") +
  `<svg viewBox="0 0 ${W} 20" aria-hidden="true">${Array.from({ length: Math.floor(T / (small ? 60 : 30)) + 1 }, (_, i) => `<text x="${x(i * (small ? 60 : 30))}" y="15" text-anchor="${i ? "middle" : "start"}">${clock(i * (small ? 60 : 30))}</text>`).join("")}</svg>`;

// ---- The replay ----
let now = T, playing = null;
function show(t) {
  now = Math.max(0, Math.min(T, t));
  const [ok, dup, no] = totals(now), stored = Math.min(ok, storedAt(now)), end = now >= T;
  $("clock").textContent = clock(now);
  $("counts").innerHTML = [["Accepted", ok, "--ok"], ["Stored", end ? data.stored : stored, "--ok"], ["Waiting to be stored", end ? 0 : ok - stored, "--wait"], ["Duplicates caught", dup, "--dup"], ["Refused, over the limit", no, "--bad"]]
    .map(([l, v, c]) => `<div style="--c:var(${c})"><b>${n(v)}</b><span>${l}</span></div>`).join("");
  document.querySelectorAll(".now").forEach((l) => { l.setAttribute("x1", x(now)); l.setAttribute("x2", x(now)); });
  document.querySelectorAll(".reveal").forEach((r) => r.setAttribute("width", x(now)));
  const m = end ? -1 : MOMENTS.findLastIndex(([, a, b]) => now >= a && now < b);
  [...$("moments").children].forEach((b, i) => b.setAttribute("aria-pressed", String(i === m)));
  document.querySelectorAll(".band").forEach((b) => b.setAttribute("fill-opacity", Number(b.dataset.i) === m ? 0.2 : 0.07));
  const story = end ? "The whole run. Three things went wrong on purpose, and at the end the database holds exactly what the API accepted. Pick a moment, or replay it." : m >= 0 ? MOMENTS[m][3] : "Traffic is back to normal.";
  if ($("story").textContent !== story) $("story").textContent = story;
}
function stop() { cancelAnimationFrame(playing); playing = null; $("play").textContent = "Replay the run"; }
function play(from, to, speed) {
  stop();
  $("play").textContent = "Pause";
  let last = performance.now();
  now = from;
  const step = (at) => { show(now + ((at - last) / 1000) * speed); last = at; if (now >= to) { if (to >= T) show(T); return stop(); } playing = requestAnimationFrame(step); };
  playing = requestAnimationFrame(step);
}
$("play").addEventListener("click", () => (playing ? stop() : play(now >= T ? 0 : now, T, 12)));
$("moments").addEventListener("click", (e) => { const b = e.target.closest("button"); if (!b) return; const [, a, z] = MOMENTS[b.dataset.i]; play(a, z - 0.05, Math.max(4, (z - a) / 3)); });
$("charts").addEventListener("pointerdown", (e) => { const svg = e.target.closest(".chart svg"); if (!svg) return; const r = svg.getBoundingClientRect(); stop(); show(((((e.clientX - r.left) / r.width) * W - L) / (W - L - R)) * T); });
show(T);

// ---- Each customer ----
const top_ = Math.max(...names.flatMap((c) => seconds.map((s) => s.by[c][0] + s.by[c][2])));
$("customers").innerHTML = names.map((c) => {
  const X = (t) => (t / data.length) * 440, Y = (v) => 56 - Math.sqrt(v / top_) * 52;
  const shape = (f, g) => { const p = seconds.slice(0, data.length); return `M${p.map((s) => `${X(s.t).toFixed(1)},${Y(f(s)).toFixed(1)}`).join("L")}L${p.slice().reverse().map((s) => `${X(s.t).toFixed(1)},${Y(g(s)).toFixed(1)}`).join("L")}Z`; };
  const no = seconds.reduce((a, s) => a + s.by[c][2], 0), ok = seconds.reduce((a, s) => a + s.by[c][0], 0);
  return `<div class="cust"><div><b>${c[0].toUpperCase() + c.slice(1)}</b><small>${k(ok)} accepted<br>${no ? `${k(no)} refused` : "none refused"}</small></div><svg viewBox="0 0 440 58" preserveAspectRatio="none" role="img" aria-label="${c}: ${n(ok)} accepted, ${n(no)} refused"><path d="${shape((s) => s.by[c][0] + s.by[c][2], (s) => s.by[c][0])}" fill="#ff7468"/><path d="${shape((s) => s.by[c][0], () => 0)}" fill="#37d399" fill-opacity="0.85"/></svg></div>`;
}).join("");

// ---- The query API ----
const WHAT = [["types", "What happened most?"], ["views", "Page views over time"], ["checkouts", "Sales over time"]];
let what = "types";
$("who").innerHTML = names.map((c) => `<option value="${c}">${c[0].toUpperCase() + c.slice(1)}</option>`).join("");
$("what").innerHTML = WHAT.map(([v, l]) => `<button type="button" data-v="${v}">${l}</button>`).join("");
function ask() {
  const who = $("who").value, a = data.answers[`${who}/${what}`];
  [...$("what").children].forEach((b) => b.setAttribute("aria-pressed", String(b.dataset.v === what)));
  if (what === "types") {
    const max = Math.max(...a.body.types.map((t) => t.count));
    $("answer").innerHTML = a.body.types.map((t) => `<div class="row"><span>${esc(t.type)}</span><span><i style="width:${(100 * t.count) / max}%"></i></span><b>${n(t.count)}</b></div>`).join("");
  } else {
    // The hour's full five-minute steps; the first and last are only partly covered.
    const all = a.body.buckets, first = all.findIndex((b) => b.count > 0), list = all.slice(first + 1, all.findLastIndex((b) => b.count > 0)).slice(-11);
    const max = Math.max(...list.map((b) => b.count));
    $("answer").innerHTML = `<div class="cols" role="img" aria-label="Counts every five minutes, ${n(Math.min(...list.map((b) => b.count)))} to ${n(max)}">${list.map((b, i) => `<div title="${b.start.slice(11, 16)} UTC: ${n(b.count)}"><i style="height:${(100 * b.count) / max}%"></i><span>${i % 3 === 0 ? b.start.slice(11, 16) : ""}</span></div>`).join("")}</div>`;
  }
  $("curl").textContent = `GET ${a.path.replace(/&from=.*/, "")}\nanswered in ${a.ms} ms`;
}
$("who").addEventListener("change", ask);
$("what").addEventListener("click", (e) => { const b = e.target.closest("button"); if (b) { what = b.dataset.v; ask(); } });
ask();

$("foot").textContent = `The run is from ${new Date(data.when).toLocaleDateString("en-GB", { day: "numeric", month: "long", year: "numeric" })}, on one small build machine with every service on it. The customers and their events are made up by the load generator. A portfolio project by Md. Jamshedul Hoque, built with AI-assisted engineering.`;
document.body.dataset.ready = "1";
