// Prints markdown tables for every results/n*.json file (so RESULTS.md numbers are copied
// from machine output, never typed by hand). Usage: node report.js > tables.md
import { readdirSync, readFileSync } from "node:fs";

// Formats a number (or null) for a table cell.
const f = (x, d = 1) => (x == null ? "n/a" : Number(x).toFixed(d));

// Loads all result files sorted by N.
function load() {
  return readdirSync("results")
    .filter((n) => /^n\d+\.json$/.test(n))
    .map((n) => JSON.parse(readFileSync(`results/${n}`, "utf8")))
    .sort((a, b) => a.config.N - b.config.N);
}

// Renders the per-level tables.
function render(runs) {
  let out = "";
  for (const r of runs) {
    const m = r.messages, l = r.deliveryLatencyMs, h = r.http;
    out += `\n### N = ${r.config.N} concurrent users (${r.config.pairs} pairs, ${m.offeredMsgPerSec} msg/s offered)\n\n`;
    out += `| Metric | Value |\n|---|---|\n`;
    out += `| Sockets connected | ${r.connections.attempted - r.connections.failed} / ${r.connections.attempted} (failures: ${r.connections.failed}) |\n`;
    out += `| Ramp-up (signup / connect / settle) | ${f(r.timings.signupSec)} s / ${f(r.timings.connectSec)} s / ${f(r.timings.settleSec)} s |\n`;
    out += `| Messages sent / delivered / lost | ${m.sent} / ${m.delivered} / ${m.lost} |\n`;
    out += `| Delivery latency p50 / p95 / p99 / max | ${f(l.p50, 2)} / ${f(l.p95, 2)} / ${f(l.p99, 2)} / ${f(l.max, 2)} ms |\n`;
    out += `| Delivery latency mean | ${f(l.mean, 2)} ms |\n`;
    out += `| POST round-trip p50 / p95 / p99 / max | ${f(h.postRoundTripMs.p50, 2)} / ${f(h.postRoundTripMs.p95, 2)} / ${f(h.postRoundTripMs.p99, 2)} / ${f(h.postRoundTripMs.max, 2)} ms |\n`;
    out += `| HTTP errors (network / non-2xx / app success:false) | ${h.networkErrors} / ${h.httpNon2xx} / ${h.appErrors} |\n`;
    out += `| Socket disconnects during run | ${JSON.stringify(r.socketDisconnectsDuringRun)} |\n`;
    out += `| Unknown / duplicate newMessage events | ${m.unknownOrDuplicate.unknown} / ${m.unknownOrDuplicate.duplicate} |\n`;
    out += `| Server CPU (messages phase) peak / mean | ${f(r.server.messages?.peakCpuPct)}% / ${f(r.server.messages?.meanCpuPct)}% of one core |\n`;
    out += `| Server CPU (connect phase) peak / mean | ${f(r.server.connect?.peakCpuPct)}% / ${f(r.server.connect?.meanCpuPct)}% |\n`;
    out += `| Server RSS peak (whole run) | ${f(Math.max(...Object.values(r.server).map((p) => p.peakRssMB)))} MB |\n`;
    out += `| mongod CPU (messages) peak / mean ; RSS peak | ${f(r.mongod.messages?.peakCpuPct)}% / ${f(r.mongod.messages?.meanCpuPct)}% ; ${f(Math.max(...Object.values(r.mongod).map((p) => p.peakRssMB)))} MB |\n`;
    out += `| Load generator CPU (messages) peak / mean | ${f(r.loadGenerator.messages?.peakCpuPct)}% / ${f(r.loadGenerator.messages?.meanCpuPct)}% |\n`;
    out += `| Load generator event-loop lag p99 / max | ${f(r.loadGeneratorEventLoopLagMs.p99, 2)} / ${f(r.loadGeneratorEventLoopLagMs.max, 2)} ms |\n`;
  }
  return out;
}

console.log(render(load()));
