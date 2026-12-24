// node apps/systole/tests/metrics.mjs ./systole
// Set PROMTOOL to a command that reads metrics on stdin to check the format with a real parser:
//   PROMTOOL="docker run --rm -i --entrypoint promtool prom/prometheus check metrics"
import assert from "node:assert/strict";
import { spawnSync } from "node:child_process";
import { request } from "node:http";
import { mkdtemp, rm, stat } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { setTimeout as sleep } from "node:timers/promises";
import { eventually, exchange, start } from "./server.mjs";

// Strict: every line must match, every family must come once with its HELP and TYPE before it.
function parse(text) {
  const types = {}, values = new Map();
  let family;
  assert.ok(text.endsWith("\n"));
  for (const line of text.slice(0, -1).split("\n")) {
    const help = /^# HELP ([a-z_]+) \S.*$/.exec(line), type = /^# TYPE ([a-z_]+) (counter|gauge|histogram)$/.exec(line);
    if (help) { assert.ok(!(help[1] in types), line); family = help[1]; types[family] = null; continue; }
    if (type) { assert.ok(type[1] === family && types[family] === null, line); types[family] = type[2]; continue; }
    const m = /^([a-z_]+)(?:\{((?:[a-z]+="(?:[^"\\\n]|\\["\\n])*",?)+)\})? (\d+(?:\.\d+)?)$/.exec(line);
    assert.ok(m, line);
    assert.equal(types[family] === "histogram" ? m[1].replace(/_(bucket|sum|count)$/, "") : m[1], family, line);
    if (types[family] === "counter") assert.match(family, /_total$/);
    const labels = {};
    for (const [, k, v] of (m[2] ?? "").matchAll(/([a-z]+)="((?:[^"\\]|\\.)*)"/g)) labels[k] = v.replace(/\\(.)/g, (_, c) => (c === "n" ? "\n" : c));
    const key = JSON.stringify([m[1], labels.queue ?? null, labels.state ?? labels.le ?? labels.result ?? labels.version ?? null]);
    assert.ok(!values.has(key), "twice: " + line);
    values.set(key, Number(m[3]));
  }
  return (name, queue = null, more = null) => values.get(JSON.stringify([name, queue, more]));
}

const dir = await mkdtemp(join(tmpdir(), "systole-metrics-"));
const queue = 'od"d {é="日本"},#\u2028';
let s;
const api = async (method, path, body, status) => {
  const r = await exchange(s, method, "/v1/" + path, body);
  if (status) assert.equal(r.status, status, r.body);
  return JSON.parse(r.body);
};
async function scrape() {
  const r = await exchange(s, "GET", "/metrics");
  assert.equal(r.status, 200);
  assert.equal(r.headers["content-type"], "text/plain; version=0.0.4; charset=utf-8");
  if (process.env.PROMTOOL) {
    const [cmd, ...args] = process.env.PROMTOOL.split(" ");
    const p = spawnSync(cmd, args, { input: r.body, encoding: "utf8" });
    assert.equal(p.status, 0, p.stdout + p.stderr);
  }
  return parse(r.body);
}
try {
  const began = Date.now() / 1000;
  s = await start(dir);
  let get = await scrape();
  assert.equal(get("systole_jobs_added_total", queue), undefined);
  assert.equal(get("systole_webhook_deliveries_total", null, "ok"), 0);
  assert.ok(Math.abs(get("process_start_time_seconds") - began) < 15);

  await api("POST", "jobs", { queue: "a\nb" }, 400);
  const add = more => api("POST", "jobs", { queue, max_attempts: 1, ...more });
  await add({ unique_key: "k" });
  assert.equal((await add({ unique_key: "k" })).duplicate, true);
  for (let i = 0; i < 4; i++) await add({ delay_ms: i === 3 ? 600000 : 0 });
  await sleep(150);
  get = await scrape();
  assert.ok(get("systole_oldest_ready_job_age_seconds", queue) >= 0.15);
  assert.ok(Date.now() - (await api("GET", "queues")).queues.find(q => q.name === queue).oldest_ready_at >= 150);
  const { jobs } = await api("POST", "claim", { queues: [queue], limit: 4, lease_ms: 1000 });
  assert.equal(jobs.length, 4);
  await sleep(120);
  const act = (j, what, body) => api("POST", "jobs/" + j.id + "/" + what, body && { lease: j.lease, ...body });
  await act(jobs[0], "complete", {});
  assert.equal((await act(jobs[0], "complete", {})).error.code, "lease_lost");
  await act(jobs[1], "fail", { error: "no" });
  await act(jobs[2], "cancel");
  await eventually(async () => (await api("GET", "jobs/" + jobs[3].id)).state === "failed");
  const stream = request(s.url + "/v1/events").end();
  stream.on("error", () => {});
  await new Promise(resolve => stream.on("response", resolve));

  get = await scrape();
  const want = {
    systole_jobs_added_total: 5, systole_attempts_started_total: 4, systole_jobs_completed_total: 1, systole_attempts_failed_total: 2,
    systole_jobs_failed_total: 2, systole_jobs_cancelled_total: 1, systole_leases_expired_total: 1,
    systole_attempts_held_total: 0, systole_job_wait_seconds_count: 4, systole_job_run_seconds_count: 3, systole_oldest_ready_job_age_seconds: 0,
  };
  for (const [name, n] of Object.entries(want)) assert.equal(get(name, queue), n, name);
  assert.equal(get("systole_jobs", queue, "failed"), 2);
  assert.equal(get("systole_jobs", queue, "held"), 0);
  assert.equal(get("systole_job_wait_seconds_bucket", queue, "0.1"), 0);
  assert.equal(get("systole_job_wait_seconds_bucket", queue, "+Inf"), 4);
  assert.equal(get("systole_job_run_seconds_bucket", queue, "0.1"), 0);
  assert.ok(get("systole_job_run_seconds_sum", queue) >= 1.24);
  assert.equal(get("systole_event_streams"), 1);
  assert.equal(get("systole_database_size_bytes"), (await stat(join(dir, "systole.db"))).size);
  assert.equal(get("systole_wal_size_bytes"), (await stat(join(dir, "systole.db-wal"))).size);
  const commits = get("systole_commit_seconds_count");
  // 5 adds, the claim, 3 answers, the cancel, the expiry. Ticks and refusals write nothing.
  assert.ok(commits >= 10 && commits <= 13, "commits " + commits);
  await api("POST", "claim", { queues: [queue, "empty"], limit: 1 });
  await sleep(1200);
  assert.equal((await scrape())("systole_commit_seconds_count"), commits);
  const { id } = await api("POST", "jobs", { queue: "held" });
  await api("POST", "jobs", { queue: "blocked", after: { jobs: [id] } });
  const [unsure] = (await api("POST", "claim", { queues: ["held"] })).jobs;
  await act(unsure, "fail", { error: "?", hold: true });
  get = await scrape();
  assert.deepEqual([get("systole_jobs", "held", "held"), get("systole_jobs", "blocked", "blocked")], [1, 1]);
  assert.deepEqual([get("systole_attempts_held_total", "held"), get("systole_attempts_failed_total", "held")], [1, 0]);
  stream.destroy();
  await eventually(async () => (await scrape())("systole_event_streams") === 0);

  // Queues past the limit share a series without a queue label.
  for (let i = 0; i < 1010; i += 505) {
    await api("POST", "jobs/batch", { jobs: Array.from({ length: 505 }, (_, n) => ({ queue: "many-" + (i + n) })) }, 200);
  }
  const t0 = performance.now();
  get = await scrape();
  console.log("scrape with 1013 queues: " + (performance.now() - t0).toFixed(1) + " ms" + (process.env.PROMTOOL ? ", promtool included" : ""));
  assert.equal(get("systole_jobs_added_total", "many-0"), 1);
  assert.equal(get("systole_jobs_added_total", "many-1009"), undefined);
  assert.equal(get("systole_jobs_added_total"), 13);
  assert.equal(get("systole_jobs", "many-1009", "ready"), 1);

  await s.stop();
  s = null;
  s = await start(dir);
  get = await scrape();
  assert.equal(get("systole_jobs_added_total", queue), undefined);
  assert.equal(get("systole_jobs", queue, "failed"), 2);
  console.log("ok metrics" + (process.env.PROMTOOL ? ", checked by promtool" : ""));
} finally {
  try { await s?.stop(); } finally { await rm(dir, { recursive: true, force: true }); }
}
