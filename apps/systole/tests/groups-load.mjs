// node apps/systole/tests/groups-load.mjs ./systole [backlog]
import assert from "node:assert/strict";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { exchange, start } from "./server.mjs";

const backlog = Number(process.argv[3] || 100000);
assert.ok(Number.isSafeInteger(backlog) && backlog > 0);
const dir = await mkdtemp(join(tmpdir(), "systole-groups-"));
let s;
try {
  s = await start(dir);
  async function api(method, path, body) {
    const r = await exchange(s, method, "/v1/" + path, body);
    assert.equal(r.status, 200, r.body.slice(0, 200));
    return JSON.parse(r.body);
  }
  const queue = "shared";
  const cap = n => api("PUT", "queues/" + queue, { max_active_per_group: n });
  const batch = jobs => api("POST", "jobs/batch", { jobs });
  const take = async () => (await api("POST", "claim", { queues: [queue], lease_ms: 3600000 })).jobs[0];
  const busy = { queue, group: "busy", priority: 100 };
  await cap(1);
  await batch([busy]);
  const active = await take();
  assert.equal(active.group, "busy");
  const median = samples => +samples.sort((a, b) => a - b)[Math.floor(samples.length / 2)].toFixed(3);
  const times = async (n, fn) => {
    const samples = [];
    for (let i = 0; i < n; i++) {
      const start = performance.now();
      await fn();
      samples.push(performance.now() - start);
    }
    return median(samples);
  };
  async function measure(held, running) {
    const { counts } = await api("GET", "queues/" + queue);
    assert.equal(counts.ready, held);
    assert.equal(counts.active, running);
    const claims = [], completions = [];
    await batch(Array(51).fill({ queue, group: "other" }));
    const both = await times(51, async () => {
      const start = performance.now();
      const { id, lease, group } = await take();
      const claimed = performance.now();
      assert.equal(group, "other");
      claims.push(claimed - start);
      await api("POST", "jobs/" + id + "/complete", { lease });
      completions.push(performance.now() - claimed);
    });
    const empty = await times(25, async () => assert.equal(await take(), undefined));
    const filter = await times(21, async () => {
      const page = await api("GET", "jobs?queue=shared&group=absent");
      assert.equal(page.jobs.length, 0);
    });
    const newest = await times(21, async () => {
      const page = await api("GET", "jobs?queue=shared&group=busy&limit=1");
      assert.equal(page.jobs[0].group, "busy");
    });
    const change = await times(15, async () => { await cap(0); await cap(1); });
    const median_ms = { claim: median(claims), complete: median(completions), claim_complete: both,
      empty, filter, newest, remove_restore: change };
    console.log(JSON.stringify({ held, running, median_ms }));
    return median_ms;
  }
  const alone = await measure(0, 1);
  for (let i = 0; i < backlog; i += 1000) await batch(Array(Math.min(1000, backlog - i)).fill(busy));
  await measure(backlog, 1);

  // Add many full groups as well as a deep backlog. Each one keeps a lease and a ready head.
  const extra = 8000;
  for (let i = 0; i < extra; i += 1000) {
    const customers = Array.from({ length: 1000 }, (_, n) => ({ queue, group: "full-" + (i + n), priority: 50 }));
    await batch(customers);
    const { jobs } = await api("POST", "claim", { queues: [queue], limit: customers.length, lease_ms: 3600000 });
    assert.deepEqual(jobs.map(j => j.group), customers.map(j => j.group));
    await batch(customers);
  }
  const crowded = await measure(backlog + extra, 1 + extra);
  for (const op of ["claim", "complete"]) {
    assert.ok(crowded[op] < alone[op] * 8, `${op} took ${alone[op]} ms alone and ${crowded[op]} ms under load`);
  }
  await api("POST", "jobs/" + active.id + "/complete", { lease: active.lease });
  assert.equal((await take()).group, "busy");
} finally {
  try { await s?.stop(); } finally { await rm(dir, { recursive: true, force: true }); }
}
