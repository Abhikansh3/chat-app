// Multi-process load generator. Forks WORKERS copies of loadtest.js (each owns N/WORKERS users =
// whole sender/receiver pairs, so latency is still measured inside one process), synchronises them
// with barriers (signup -> connect -> settle -> send) and merges raw samples into one result.
// Env: N, WORKERS, DURATION, RATE, DRAIN, CONNECT_CONC (PER WORKER), SIGNUP_CONC (per worker),
//      BASE_URL, SERVER_PID, MONGO_PID, OUT.
import { fork } from "node:child_process";
import { performance } from "node:perf_hooks";
import { writeFileSync } from "node:fs";
import { fileURLToPath } from "node:url";
import { summarize, startSampler } from "./common.js";

const N = Number(process.env.N || 1000);
const K = Number(process.env.WORKERS || 5);
const OUT = process.env.OUT || `results/multi-n${N}.json`;
if (N % (2 * K) !== 0) throw new Error("N must be divisible by 2*WORKERS so every worker gets whole pairs");
const WORKER_FILE = fileURLToPath(new URL("./loadtest.js", import.meta.url));

// Adds the numeric values of `src` into `dst` key by key (used to merge count maps).
function mergeCounts(dst, src) {
  for (const [k, v] of Object.entries(src || {})) dst[k] = (dst[k] || 0) + v;
  return dst;
}

// Coordinates the whole run: spawn workers, drive barriers, merge results, write JSON.
async function main() {
  let phase = "setup";
  const serverSampler = process.env.SERVER_PID ? startSampler(process.env.SERVER_PID, () => phase) : null;
  const mongoSampler = process.env.MONGO_PID ? startSampler(process.env.MONGO_PID, () => phase) : null;

  const arrivals = {}; // checkpoint type -> per-worker message
  const waiters = {};  // checkpoint type -> resolver
  // Resolves a waiter once every worker has reported the checkpoint.
  const check = (type) => {
    const a = arrivals[type];
    if (!a || !waiters[type]) return;
    for (let i = 0; i < K; i++) if (!a[i]) return;
    const r = waiters[type];
    delete waiters[type];
    r(a);
  };
  // Returns a promise for the K worker messages of a checkpoint.
  const waitAll = (type) => new Promise((res) => { waiters[type] = res; check(type); });

  let finished = false;
  const workers = [...Array(K).keys()].map((i) => {
    const env = {
      ...process.env,
      N: String(N / K),
      WORKER_ID: String(i),
      SIGNUP_CONC: String(Math.max(1, Math.round(8 / K))),
    };
    delete env.SERVER_PID; // the coordinator samples the server/mongod once, workers don't
    delete env.MONGO_PID;
    const w = fork(WORKER_FILE, [], { env, execPath: process.execPath });
    w.on("message", (m) => {
      (arrivals[m.type] ||= [])[i] = m;
      check(m.type);
    });
    w.on("exit", (code) => {
      if (!finished && code !== 0) {
        console.error(`worker ${i} exited early with code ${code}`);
        process.exit(2);
      }
    });
    return w;
  });
  // Tells every worker to proceed past its current checkpoint.
  const release = () => workers.forEach((w) => w.send({ type: "go" }));

  console.log(`[multi N=${N}] ${K} workers x ${N / K} users`);
  phase = "signup";
  await waitAll("signedup");
  phase = "connect";
  const tConnect = performance.now();
  release();
  const connected = await waitAll("connected");
  const connectSec = (performance.now() - tConnect) / 1000;
  console.log(`[multi] all connect attempts finished in ${connectSec.toFixed(1)}s (failures: ${connected.map((c) => c.failed).join(",")})`);
  phase = "settle";
  const tSettle = performance.now();
  release();
  await waitAll("ready");
  const settleSec = (performance.now() - tSettle) / 1000;
  phase = "messages";
  release();
  const results = await waitAll("result");
  finished = true;

  const rs = results.map((m) => m.result);
  const latencies = results.flatMap((m) => m.latencies);
  const httpMs = results.flatMap((m) => m.httpMs);
  const sum = (f) => rs.reduce((a, r) => a + f(r), 0);
  const delivered = latencies.length;
  const sent = sum((r) => r.messages.sent);
  const merged = {
    config: { N, workers: K, usersPerWorker: N / K, connectConcPerWorker: Number(process.env.CONNECT_CONC || 50), durationSec: rs[0].config.durationSec, ratePerPair: rs[0].config.ratePerPair },
    timings: { connectSecWallClockAllWorkers: connectSec, settleSecWallClock: settleSec },
    connections: {
      attempted: sum((r) => r.connections.attempted),
      failed: sum((r) => r.connections.failed),
      errors: rs.reduce((a, r) => mergeCounts(a, r.connections.errors), {}),
      lastOnlineListSizePerWorker: rs.map((r) => r.connections.lastOnlineListSize),
    },
    messages: {
      sent,
      delivered,
      lost: sent - delivered,
      unknownOrDuplicate: { unknown: sum((r) => r.messages.unknownOrDuplicate.unknown), duplicate: sum((r) => r.messages.unknownOrDuplicate.duplicate) },
      offeredMsgPerSec: sum((r) => r.messages.offeredMsgPerSec),
    },
    http: {
      sent: sum((r) => r.http.sent),
      httpOk: sum((r) => r.http.httpOk),
      networkErrors: sum((r) => r.http.networkErrors),
      httpNon2xx: sum((r) => r.http.httpNon2xx),
      appErrors: sum((r) => r.http.appErrors),
      errorSamples: rs.reduce((a, r) => mergeCounts(a, r.http.errorSamples), {}),
      postRoundTripMs: summarize(httpMs),
    },
    deliveryLatencyMs: summarize(latencies),
    socketDisconnectsDuringRun: rs.reduce((a, r) => mergeCounts(a, r.socketDisconnectsDuringRun), {}),
    perWorker: rs.map((r, i) => ({
      worker: i,
      eventLoopLagMs: r.loadGeneratorEventLoopLagMs,
      cpuByPhase: r.loadGenerator,
      disconnects: r.socketDisconnectsDuringRun,
    })),
    server: serverSampler ? await serverSampler.stop() : null,
    mongod: mongoSampler ? await mongoSampler.stop() : null,
    note: "In multi mode the server/mongod 'messages' phase includes the drain wait; phase 'connect' spans the first release to all workers having finished connecting.",
  };
  writeFileSync(OUT, JSON.stringify(merged, null, 2));
  const l = merged.deliveryLatencyMs;
  console.log(`[multi N=${N}] done. connectFailed=${merged.connections.failed} disconnects=${JSON.stringify(merged.socketDisconnectsDuringRun)} sent=${sent} delivered=${delivered} p50=${l.p50} p95=${l.p95} p99=${l.p99} max=${l.max} -> ${OUT}`);
  process.exit(0);
}

main().catch((e) => {
  console.error("MULTI LOAD TEST ABORTED:", e);
  process.exit(2);
});
