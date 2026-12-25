// node apps/systole/tests/upgrade.mjs ./systole /path/to/an/older/systole
import assert from "node:assert/strict";
import { spawnSync } from "node:child_process";
import { mkdtemp, readFile, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join, resolve } from "node:path";
import { exchange, start } from "./server.mjs";

const old = resolve(process.argv[3]);
const version = spawnSync(old, ["version"], { encoding: "utf8" }).stdout.trim();
assert.match(version, /^systole 0\.[123]\.0$/);
const sameSchema = version === "systole 0.3.0";
const dir = await mkdtemp(join(tmpdir(), "systole-upgrade-"));
const file = join(dir, "systole.db");
const queue = "upgrade";
let server;
async function api(method, path, body) {
  const r = await exchange(server, method, "/v1/" + path, body);
  assert.equal(r.status, 200, r.body);
  return JSON.parse(r.body);
}
const get = path => api("GET", path);
const post = (path, body) => api("POST", path, body);
try {
  server = await start(dir, "", [], old);
  await api("PUT", "queues/upgrade", { max_active: 9 });
  await api("PUT", "schedules/timer", { every_ms: 60000, paused: true, job: { queue } });
  const states = ["completed", "failed", "cancelled", "waiting", "active", "ready", "scheduled"];
  const { jobs } = await post("jobs/batch", { jobs: states.map((name, i) => ({
    queue, name, payload: { i }, unique_key: name, delay_ms: name === "scheduled" ? 3600000 : 0,
  })) });
  const claimed = (await post("claim", { queues: [queue], limit: 5, lease_ms: 3600000 })).jobs;
  const act = (i, action, data) => post("jobs/" + claimed[i].id + "/" + action, { lease: claimed[i].lease, ...data });
  await act(0, "complete", { result: 42 });
  await act(1, "fail", { error: "test", retry: false });
  await post("jobs/" + jobs[2].id + "/cancel", {});
  await api("PUT", "jobs/" + jobs[3].id + "/steps/first", { lease: claimed[3].lease, result: "saved" });
  await act(3, "wait", { signal: "resume", timeout_ms: 3600000 });
  if (!sameSchema) {
    // No path could reach these, and new ones are refused now.
    await post("jobs/batch", { jobs: [{ queue: "a\\b", payload: 1 }] });
    await api("PUT", "schedules/slash", { every_ms: 3600000, job: { queue: "a\\b" } });
  }
  const details = () => Promise.all(jobs.map(j => get("jobs/" + j.id)));
  const before = await details();
  assert.deepEqual(before.map(j => j.state), states);
  const settings = await get("queues/upgrade"), schedules = await get("schedules");
  await server.stop();
  server = await start(dir);
  if (sameSchema) {
    assert.deepEqual(await details(), before);
    assert.deepEqual(await get("queues/upgrade"), settings);
    assert.deepEqual((await get("schedules")).schedules, schedules.schedules);
  } else {
    assert.deepEqual(await details(), before.map(job => ({ ...job, group: null, on_lost: "retry", after: null, redacted: false, traceparent: null })));
    assert.deepEqual(await get("queues/upgrade"), { ...settings, counts: { ...settings.counts, held: 0, blocked: 0 }, max_active_per_group: 0, keep_done_ms: null, keep_failed_ms: null, redact_after_ms: null, oldest_ready_at: Math.max(before[5].created_at, before[5].run_at) });
    assert.deepEqual((await get("schedules")).schedules, schedules.schedules.map(x => ({ ...x, job: { ...x.job, on_lost: "retry" } })));
    assert.equal((await exchange(server, "POST", "/v1/jobs", { queue: "a\\b" })).status, 201);
    assert.equal((await exchange(server, "POST", "/v1/jobs", { queue: "c\\d" })).status, 400);
    assert.equal((await post("claim", { queues: ["a\\b"], limit: 5 })).jobs.length, 2);
  }
  // Old jobs can be waited for, whether they ended before the upgrade or not.
  const { then } = await post("jobs/batch", { jobs: [{ queue: "p" }], then: { job: { queue: "p" } } });
  const next = await exchange(server, "POST", "/v1/jobs", { queue: "next", after: { jobs: [jobs[0].id, jobs[4].id] } });
  assert.deepEqual((await get("jobs/" + JSON.parse(next.body).id)).after.map(a => a.state), ["completed", "active"]);
  assert.equal((await get("jobs/" + then.id)).state, "blocked");
  await act(4, "fail", { error: "?", hold: true });
  await post(`jobs/${claimed[4].id}/settle`, { result: "checked by hand" });
  assert.equal((await post("claim", { queues: ["next"] })).jobs[0].after.length, 2);
  await api("PUT", "queues/upgrade", { max_active_per_group: 1 });
  await post("jobs/batch", { jobs: [{ queue, group: "x" }, { queue, group: "x" }] });
  assert.deepEqual((await post("claim", { queues: [queue], limit: 5 })).jobs.map(j => j.group), [null, "x"]);
  await server.stop();
  server = null;
  if (sameSchema) {
    server = await start(dir, "", [], old);
    assert.equal((await get("jobs/" + jobs[4].id)).result, "checked by hand");
    await server.stop();
    server = null;
  } else {
    const upgraded = await readFile(file);
    const refusal = spawnSync(old, ["serve", "--addr", "127.0.0.1:0"], { cwd: dir, encoding: "utf8", timeout: 5000 });
    assert.equal(refusal.status, 1, refusal.stderr);
    assert.match(refusal.stderr, /Expected a Systole database|MigrationMismatch/);
    assert.deepEqual(await readFile(file), upgraded);
  }
  server = await start(dir);
  assert.deepEqual((await post("claim", { queues: [queue], limit: 5 })).jobs, []);
  console.log("ok upgrade from " + version + ", all seven states, new features,", sameSchema ? "reopened by 0.3" : "old binary refused");
} finally {
  try { await server?.stop(); } finally { await rm(dir, { recursive: true, force: true }); }
}
