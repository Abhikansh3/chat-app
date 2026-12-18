// Load test for the chat-app server (Express + Socket.IO).
// Runs as its own process, separate from the server. Configuration is via env vars:
//   N (users, even), DURATION (send window, seconds), RATE (msgs/sec per pair),
//   BASE_URL, SERVER_PID, MONGO_PID, OUT (json path), CONNECT_CONC, DRAIN (seconds).
import { io } from "socket.io-client";
import { performance, monitorEventLoopDelay } from "node:perf_hooks";
import { sleep, summarize, startSampler } from "./common.js";
import { writeFileSync } from "node:fs";

const N = Number(process.env.N || 100);
const DURATION = Number(process.env.DURATION || 60);
const RATE = Number(process.env.RATE || 1);
const BASE_URL = process.env.BASE_URL || "http://127.0.0.1:5000";
const SERVER_PID = process.env.SERVER_PID;
const MONGO_PID = process.env.MONGO_PID;
const OUT = process.env.OUT || `results/n${N}.json`;
const CONNECT_CONC = Number(process.env.CONNECT_CONC || 50);
const SIGNUP_CONC = Number(process.env.SIGNUP_CONC || 8);
const DRAIN = Number(process.env.DRAIN || 15);
const WORKER_ID = process.env.WORKER_ID; // set only when forked by loadtest-multi.js
const RUN_ID = Date.now().toString(36) + (WORKER_ID !== undefined ? `w${WORKER_ID}` : "");

if (N % 2 !== 0) throw new Error("N must be even (users are paired)");

// Worker mode only (forked by loadtest-multi.js): reports a checkpoint to the coordinator and
// waits for its reply so all workers move between phases together. No-op when run standalone.
function sync(checkpoint, payload = {}) {
  if (!process.send) return Promise.resolve();
  return new Promise((resolve) => {
    process.once("message", () => resolve());
    process.send({ type: checkpoint, ...payload });
  });
}

// Runs async `worker(item, index)` over `items` with at most `conc` in flight.
async function pool(items, conc, worker) {
  let next = 0;
  const runners = Array.from({ length: Math.min(conc, items.length) }, async () => {
    while (next < items.length) {
      const i = next++;
      await worker(items[i], i);
    }
  });
  await Promise.all(runners);
}

// Signs up one user via POST /api/auth/signup and returns {id, token}; throws on failure.
async function signup(i) {
  const res = await fetch(`${BASE_URL}/api/auth/signup`, {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify({
      fullName: `LT User ${i}`,
      email: `lt-${RUN_ID}-${i}@loadtest.local`,
      password: "loadtest-pass-1",
      bio: "load test user",
    }),
  });
  const body = await res.json();
  if (!body.success) throw new Error(`signup ${i} failed: ${body.message}`);
  return { id: body.userData._id, token: body.token };
}

// Opens one Socket.IO connection (query {userId}, default transports like the real client,
// no auto-reconnect so drops stay visible). Resolves with {socket, ok, error}.
function connectUser(user, onDisconnect) {
  return new Promise((resolve) => {
    const socket = io(BASE_URL, { query: { userId: user.id }, reconnection: false });
    let settled = false;
    socket.once("connect", () => {
      settled = true;
      resolve({ socket, ok: true });
    });
    socket.once("connect_error", (e) => {
      if (settled) return;
      settled = true;
      socket.close();
      resolve({ socket, ok: false, error: e.message });
    });
    socket.on("disconnect", (reason) => onDisconnect(reason));
  });
}

// Main flow: signup -> connect -> settle -> message phase -> drain -> report.
async function main() {
  let phase = "setup";
  const serverSampler = SERVER_PID ? startSampler(SERVER_PID, () => phase) : null;
  const mongoSampler = MONGO_PID ? startSampler(MONGO_PID, () => phase) : null;
  const clientSampler = startSampler(process.pid, () => phase);
  console.log(`[N=${N}] run ${RUN_ID}: signing up users...`);

  // --- Signup
  phase = "signup";
  const t0Signup = performance.now();
  const users = new Array(N);
  await pool([...Array(N).keys()], SIGNUP_CONC, async (i) => {
    users[i] = await signup(i);
  });
  const signupSec = (performance.now() - t0Signup) / 1000;
  console.log(`[N=${N}] signed up ${N} users in ${signupSec.toFixed(1)}s`);
  await sync("signedup");

  // --- Connect sockets (batched ramp; every connect makes the server broadcast the full online list)
  phase = "connect";
  const disconnects = {};
  let closing = false;
  let onlineListSeen = 0; // size of the most recent getOnlineUsers array received
  let lastOnlineEvent = performance.now();
  const sockets = new Array(N);
  const connectErrors = {};
  let connectFailures = 0;
  const t0Connect = performance.now();
  await pool([...Array(N).keys()], CONNECT_CONC, async (i) => {
    const r = await connectUser(users[i], (reason) => {
      if (!closing) disconnects[reason] = (disconnects[reason] || 0) + 1;
    });
    if (r.ok) {
      sockets[i] = r.socket;
      r.socket.on("getOnlineUsers", (ids) => {
        onlineListSeen = ids.length;
        lastOnlineEvent = performance.now();
      });
    } else {
      connectFailures++;
      connectErrors[r.error] = (connectErrors[r.error] || 0) + 1;
    }
  });
  const connectSec = (performance.now() - t0Connect) / 1000;
  console.log(`[N=${N}] connected ${N - connectFailures}/${N} in ${connectSec.toFixed(1)}s`);

  await sync("connected", { failed: connectFailures });

  // --- Settle: wait until the getOnlineUsers broadcast storm has drained (2 s quiet, max 120 s)
  phase = "settle";
  const t0Settle = performance.now();
  while (performance.now() - lastOnlineEvent < 2000 && performance.now() - t0Settle < 120000) await sleep(250);
  const settleSec = (performance.now() - t0Settle) / 1000;
  console.log(`[N=${N}] settled after ${settleSec.toFixed(1)}s (last online list size ${onlineListSeen})`);

  // --- Message phase
  const pairs = [];
  for (let p = 0; p < N / 2; p++) {
    const s = 2 * p, r = 2 * p + 1;
    if (sockets[s] && sockets[r]) pairs.push({ p, sender: users[s], receiver: users[r], recvSocket: sockets[r] });
  }
  const pending = new Map(); // text id -> {t0, delivered}
  const latencies = [];
  let unknownMsgs = 0, dupMsgs = 0;
  for (const pair of pairs) {
    pair.recvSocket.on("newMessage", (m) => {
      const t = performance.now();
      const e = pending.get(m.text);
      if (!e) return void unknownMsgs++;
      if (e.delivered) return void dupMsgs++;
      e.delivered = true;
      latencies.push(t - e.t0);
    });
  }

  const counters = { sent: 0, httpOk: 0, networkErrors: 0, httpNon2xx: 0, appErrors: 0 };
  const errorSamples = {};
  const httpMs = [];
  // Sends one message: records t0 right before the POST, then classifies the response.
  async function sendOne(pair, seq) {
    const id = `${RUN_ID}-${pair.p}-${seq}`;
    pending.set(id, { t0: performance.now(), delivered: false });
    counters.sent++;
    const tStart = performance.now();
    try {
      const res = await fetch(`${BASE_URL}/api/messages/send/${pair.receiver.id}`, {
        method: "POST",
        headers: { "content-type": "application/json", token: pair.sender.token },
        body: JSON.stringify({ text: id }),
        signal: AbortSignal.timeout(30000),
      });
      if (!res.ok) {
        counters.httpNon2xx++;
        errorSamples[`HTTP ${res.status}`] = (errorSamples[`HTTP ${res.status}`] || 0) + 1;
        await res.text();
        return;
      }
      const body = await res.json();
      httpMs.push(performance.now() - tStart);
      if (body.success) counters.httpOk++;
      else {
        counters.appErrors++;
        errorSamples[body.message] = (errorSamples[body.message] || 0) + 1;
      }
    } catch (e) {
      counters.networkErrors++;
      errorSamples[e.name + ": " + e.message] = (errorSamples[e.name + ": " + e.message] || 0) + 1;
    }
  }

  // Drives one pair at a fixed rate with drift-free scheduling (due times are absolute).
  // Sends are fire-and-forget so a slow response never lowers the offered rate.
  function drivePair(pair, tStart, total, intervalMs, offsetMs) {
    return new Promise((resolve) => {
      const tick = (k) => {
        sendOne(pair, k);
        if (k + 1 >= total) return resolve();
        const due = tStart + offsetMs + (k + 1) * intervalMs;
        setTimeout(() => tick(k + 1), Math.max(0, due - performance.now()));
      };
      setTimeout(() => tick(0), Math.max(0, tStart + offsetMs - performance.now()));
    });
  }

  await sync("ready");
  phase = "messages";
  const lag = monitorEventLoopDelay({ resolution: 10 });
  lag.enable();
  const total = Math.round(DURATION * RATE);
  const intervalMs = 1000 / RATE;
  const tStart = performance.now() + 500;
  console.log(`[N=${N}] sending ${total} msgs/pair x ${pairs.length} pairs over ${DURATION}s...`);
  await Promise.all(pairs.map((pair, idx) => drivePair(pair, tStart, total, intervalMs, (idx / pairs.length) * intervalMs)));
  const sendWindowSec = (performance.now() - tStart) / 1000;

  // --- Drain: wait for stragglers (until everything is delivered or DRAIN seconds pass)
  phase = "drain";
  const tDrain = performance.now();
  while (latencies.length < counters.sent && performance.now() - tDrain < DRAIN * 1000) await sleep(200);
  lag.disable();

  const delivered = latencies.length;
  const result = {
    config: { N, pairs: pairs.length, durationSec: DURATION, ratePerPair: RATE, connectConc: CONNECT_CONC, drainSec: DRAIN, runId: RUN_ID },
    timings: { signupSec, connectSec, settleSec, sendWindowSec },
    connections: { attempted: N, failed: connectFailures, errors: connectErrors, lastOnlineListSize: onlineListSeen },
    messages: {
      sent: counters.sent,
      delivered,
      lost: counters.sent - delivered,
      unknownOrDuplicate: { unknown: unknownMsgs, duplicate: dupMsgs },
      offeredMsgPerSec: pairs.length * RATE,
      achievedSendRate: counters.sent / sendWindowSec,
    },
    http: { ...counters, errorSamples, postRoundTripMs: summarize(httpMs) },
    deliveryLatencyMs: summarize(latencies),
    socketDisconnectsDuringRun: disconnects,
    loadGeneratorEventLoopLagMs: {
      p99: Math.round(lag.percentile(99) / 1e4) / 100,
      max: Math.round(lag.max / 1e4) / 100,
    },
    server: serverSampler ? await serverSampler.stop() : null,
    mongod: mongoSampler ? await mongoSampler.stop() : null,
    loadGenerator: await clientSampler.stop(),
  };

  closing = true;
  for (const s of sockets) s?.close();
  if (process.send) {
    // Worker mode: hand raw samples to the coordinator (it merges percentiles), then exit.
    process.send({ type: "result", result, latencies, httpMs }, () => process.exit(0));
    return;
  }
  writeFileSync(OUT, JSON.stringify(result, null, 2));
  console.log(`[N=${N}] done. sent=${result.messages.sent} delivered=${delivered} p50=${result.deliveryLatencyMs.p50} p95=${result.deliveryLatencyMs.p95} p99=${result.deliveryLatencyMs.p99} max=${result.deliveryLatencyMs.max} -> ${OUT}`);
  process.exit(0);
}

main().catch((e) => {
  console.error("LOAD TEST ABORTED:", e);
  process.exit(2);
});
