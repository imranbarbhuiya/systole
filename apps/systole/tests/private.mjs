// node apps/systole/tests/private.mjs ./systole
import assert from "node:assert/strict";
import { mkdtemp, rm } from "node:fs/promises";
import { spawnSync } from "node:child_process";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { binary, eventually, exchange, start } from "./server.mjs";

const dir = await mkdtemp(join(tmpdir(), "systole-private-"));
let s;
async function api(method, path, body, want = 200) {
  const r = await exchange(s, method, "/v1/" + path, body);
  assert.equal(r.status, want, `${method} ${path} ${r.body}`);
  return JSON.parse(r.body);
}
const get = path => api("GET", path);
const post = (path, body, want) => api("POST", path, body, want);
const cli = (...args) => spawnSync(binary, args, { encoding: "utf8", env: { ...process.env, SYSTOLE_URL: s.url, SYSTOLE_TOKEN: "" } });
const secret = "ada@example.com";
async function claimed(job, lease_ms = 60000) {
  const { id } = await post("jobs", job, 201);
  const { jobs } = await post("claim", { queues: [job.queue], lease_ms });
  assert.equal(jobs[0].id, id);
  return jobs[0];
}
const has = async id => (await exchange(s, "GET", "/v1/jobs/" + id)).status === 200;

try {
  s = await start(dir);

  // By hand.
  const job = await claimed({ queue: "q", name: "mail", group: "g", payload: { to: secret }, max_attempts: 2, backoff: { kind: "fixed", base_ms: 1 } });
  await api("PUT", `jobs/${job.id}/steps/one`, { lease: job.lease, result: secret });
  await post(`jobs/${job.id}/signals/go`, JSON.stringify(secret));
  await post(`jobs/${job.id}/redact`, undefined, 409);
  await post(`jobs/${job.id}/fail`, { lease: job.lease, error: secret, retry: false });
  assert.ok((await exchange(s, "GET", "/v1/jobs?queue=q")).body.includes(secret));
  assert.deepEqual(await post(`jobs/${job.id}/redact`, undefined), { state: "failed" });
  assert.deepEqual(await post(`jobs/${job.id}/redact`, {}), { state: "failed" });
  const bare = await get("jobs/" + job.id);
  assert.ok(!JSON.stringify(bare).includes(secret));
  assert.deepEqual([bare.redacted, bare.payload, bare.error, bare.steps, bare.signals, bare.attempts.map(a => a.error), bare.name, bare.group],
    [true, null, null, [], [], [""], "mail", "g"]);
  assert.match((await post(`jobs/${job.id}/retry`, undefined, 409)).error.message, /redacted/);
  await post("jobs/999/redact", undefined, 404);
  const done = await claimed({ queue: "q" });
  await post(`jobs/${done.id}/complete`, { lease: done.lease, result: secret });
  assert.equal(cli("redact", done.id).status, 0);
  assert.equal((await get("jobs/" + done.id)).result, null);

  // A queue that redacts at once. The job that waits sees the outcome, and nothing else.
  const set = await api("PUT", "queues/now", { redact_after_ms: 0 });
  assert.deepEqual(set, { ok: true });
  const now = await claimed({ queue: "now", payload: secret });
  const next = await post("jobs", { queue: "next", after: { jobs: [now.id] } }, 201);
  await post(`jobs/${now.id}/complete`, { lease: now.lease, result: secret });
  assert.deepEqual([(await get("jobs/" + now.id)).redacted, (await get("jobs/" + now.id)).result], [true, null]);
  assert.deepEqual((await get("jobs/" + next.id)).after, [{ id: now.id, state: "completed", waiting: false }]);

  // Times that reach jobs which finished before they were set.
  const old = [];
  for (const queue of ["short", "long"]) {
    for (const end of ["complete", "fail"]) {
      const j = await claimed({ queue, payload: secret });
      await post(`jobs/${j.id}/${end}`, { lease: j.lease, ...(end === "fail" ? { error: secret, retry: false } : {}) });
      old.push(j.id);
    }
  }
  await api("PUT", "queues/short", { keep_done_ms: 0, redact_after_ms: 0 });
  await eventually(async () => !await has(old[0]) && (await get("jobs/" + old[1])).redacted);
  await api("PUT", "queues/short", { keep_failed_ms: 0 });
  await eventually(async () => !await has(old[1]));
  assert.ok(await has(old[2]) && !(await get("jobs/" + old[3])).redacted);
  const q = await get("queues/short");
  assert.deepEqual([q.keep_done_ms, q.keep_failed_ms, q.redact_after_ms, q.counts.completed, q.counts.failed], [0, 0, 0, 0, 0]);
  await api("PUT", "queues/short", { keep_done_ms: null, keep_failed_ms: null, redact_after_ms: null });
  const back = await get("queues/short");
  assert.deepEqual([back.keep_done_ms, back.keep_failed_ms, back.redact_after_ms], [null, null, null]);
  for (const bad of [-1, 1.5, "1", 315360000001]) await api("PUT", "queues/short", { keep_done_ms: bad }, 400);

  // Nothing of it changes after a crash.
  const before = await get("jobs/" + job.id);
  await s.stop("SIGKILL");
  s = await start(dir);
  assert.deepEqual(await get("jobs/" + job.id), before);
  console.log("ok private");
} finally {
  try { await s?.stop(); } finally { await rm(dir, { recursive: true, force: true }); }
}
