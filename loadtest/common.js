// Shared helpers for loadtest.js (single process / worker) and loadtest-multi.js (coordinator).
import { performance } from "node:perf_hooks";
import { execFile } from "node:child_process";

// Promise-based sleep helper.
export const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

// Nearest-rank percentile over an already-sorted numeric array.
export function pct(sorted, p) {
  if (!sorted.length) return null;
  const idx = Math.min(sorted.length - 1, Math.max(0, Math.ceil((p / 100) * sorted.length) - 1));
  return sorted[idx];
}

// Summarise an array of ms values into p50/p95/p99/max/mean (rounded to 0.01 ms).
export function summarize(values) {
  const s = [...values].sort((a, b) => a - b);
  const r = (x) => (x == null ? null : Math.round(x * 100) / 100);
  return {
    count: s.length,
    p50: r(pct(s, 50)),
    p95: r(pct(s, 95)),
    p99: r(pct(s, 99)),
    max: r(s.length ? s[s.length - 1] : null),
    mean: r(s.length ? s.reduce((a, b) => a + b, 0) / s.length : null),
  };
}

// Convert a macOS `ps -o time` value ("M:SS.cc" or "H:MM:SS.cc") into seconds.
export function parseCpuTime(t) {
  return t.trim().split(":").reduce((acc, part) => acc * 60 + parseFloat(part), 0);
}

// Read RSS (MB) and cumulative CPU seconds of a pid by shelling out to `ps`.
export function readProc(pid) {
  return new Promise((resolve) => {
    execFile("ps", ["-o", "rss=,time=", "-p", String(pid)], (err, out) => {
      if (err || !out.trim()) return resolve(null);
      const [rss, time] = out.trim().split(/\s+/);
      resolve({ rssMB: Number(rss) / 1024, cpuSec: parseCpuTime(time) });
    });
  });
}

// Samples a process once per second; CPU% = delta CPU-time / delta wall-time between
// samples (100% = one full core). Each sample is tagged with the current phase.
export function startSampler(pid, getPhase) {
  const samples = [];
  let prev = null;
  let stopped = false;
  const loop = (async () => {
    while (!stopped) {
      const wall = performance.now();
      const cur = await readProc(pid);
      if (cur) {
        if (prev) {
          const dWall = (wall - prev.wall) / 1000;
          samples.push({
            phase: getPhase(),
            cpuPct: ((cur.cpuSec - prev.cpuSec) / dWall) * 100,
            rssMB: cur.rssMB,
          });
        }
        prev = { wall, cpuSec: cur.cpuSec };
      }
      await sleep(1000);
    }
  })();
  return {
    // Stops sampling and returns {phase: {peakCpuPct, meanCpuPct, peakRssMB}} per phase.
    async stop() {
      stopped = true;
      await loop;
      const byPhase = {};
      for (const s of samples) (byPhase[s.phase] ||= []).push(s);
      const out = {};
      for (const [ph, arr] of Object.entries(byPhase)) {
        out[ph] = {
          samples: arr.length,
          peakCpuPct: Math.round(Math.max(...arr.map((a) => a.cpuPct)) * 10) / 10,
          meanCpuPct: Math.round((arr.reduce((a, b) => a + b.cpuPct, 0) / arr.length) * 10) / 10,
          peakRssMB: Math.round(Math.max(...arr.map((a) => a.rssMB)) * 10) / 10,
        };
      }
      return out;
    },
  };
}

