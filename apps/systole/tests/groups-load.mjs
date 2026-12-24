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
  const times = async (n, fn) => {
    const samples = [];
    for (let i = 0; i < n; i++) {
      const start = performance.now();
      await fn();
      samples.push(performance.now() - start);
    }
    return +samples.sort((a, b) => a - b)[Math.floor(n / 2)].toFixed(3);
  };
  async function measure(held) {
    await batch(Array(51).fill({ queue, group: "other" }));
    const claim = await times(51, async () => {
      const { id, lease, group } = await take();
      assert.equal(group, "other");
      await api("POST", "jobs/" + id + "/complete", { lease });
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
    console.log(JSON.stringify({ held, median_ms: { claim_complete: claim, empty, filter, newest, remove_restore: change } }));
  }
  await measure(0);
  for (let i = 0; i < backlog; i += 1000) await batch(Array(Math.min(1000, backlog - i)).fill(busy));
  assert.equal((await api("GET", "queues/" + queue)).counts.ready, backlog);
  await measure(backlog);
  await api("POST", "jobs/" + active.id + "/complete", { lease: active.lease });
  assert.equal((await take()).group, "busy");
} finally {
  try { await s?.stop(); } finally { await rm(dir, { recursive: true, force: true }); }
}
