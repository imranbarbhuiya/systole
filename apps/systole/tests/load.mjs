// node apps/systole/tests/load.mjs ./systole [seconds per case]
import assert from "node:assert/strict";
import { execFileSync } from "node:child_process";
import { mkdtemp, rm, stat } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { binary, exchange, start } from "./server.mjs";

const seconds = Number(process.argv[3] || 2);
assert.ok(seconds > 0 && seconds <= 30);
const uptime = () => execFileSync("uptime", { encoding: "utf8" }).trim();
const rssKiB = pid => Number(execFileSync("ps", ["-p", String(pid), "-o", "rss="]));
console.log({ binary, bytes: (await stat(binary)).size, seconds, uptime: uptime() });

async function run(connections, mode) {
  console.error("case", mode, connections);
  const dir = await mkdtemp(join(tmpdir(), "systole-load-"));
  let s;
  try {
    s = await start(dir);
    const idle = rssKiB(s.child.pid);
    const job = { queue: "load", name: "bench", payload: { n: 1 } };
    const post = async (path, data, status = 200) => {
      const r = await exchange(s, "POST", "/v1/" + path, data);
      assert.equal(r.status, status, r.body.slice(0, 200));
      return JSON.parse(r.body);
    };
    if (mode === "claim+complete") {
      for (let i = 0; i < Math.ceil(8 * seconds); i++) await post("jobs/batch", { jobs: Array(1000).fill(job) });
    }
    const sample = async () => {
      if (mode === "enqueue") {
        await post("jobs", job, 201);
      } else {
        const { jobs } = await post("claim", { queues: ["load"], limit: 1, worker: "bench" });
        assert.equal(jobs.length, 1, "Seed exhausted. Use a shorter run.");
        const [{ id, lease }] = jobs;
        await post("jobs/" + id + "/complete", { lease });
      }
    };
    await Promise.all(Array.from({ length: connections }, sample));
    const latency = [];
    const load = uptime();
    const t0 = performance.now();
    const timer = setTimeout(() => { loaded = rssKiB(s.child.pid); }, seconds * 600);
    let loaded;
    try {
      await Promise.all(Array.from({ length: connections }, async () => {
        while (performance.now() < t0 + seconds * 1000) {
          const t = performance.now();
          await sample();
          latency.push(performance.now() - t);
        }
      }));
    } finally {
      clearTimeout(timer);
    }
    const elapsed = performance.now() - t0;
    latency.sort((a, b) => a - b);
    const p = n => Number(latency[Math.ceil(n * latency.length) - 1].toFixed(2));
    console.log(JSON.stringify({ mode, connections, jobs: latency.length, jobs_per_s: Math.round(1000 * latency.length / elapsed),
      p50_ms: p(0.5), p99_ms: p(0.99), idle_KiB: idle, loaded_KiB: loaded, load }));
  } finally {
    try { await s?.stop(); } finally { await rm(dir, { recursive: true, force: true }); }
  }
}

for (const mode of ["enqueue", "claim+complete"]) {
  for (const connections of [1, 16, 64]) await run(connections, mode);
}
