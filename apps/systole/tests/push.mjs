import assert from "node:assert/strict";
import { once } from "node:events";
import { createServer } from "node:http";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { setTimeout as sleep } from "node:timers/promises";
import { start, exchange, eventually } from "./server.mjs";

const dir = await mkdtemp(join(tmpdir(), "push-"));
let resume = false;
const held = [];
const webhook = createServer((req, res) => {
  req.resume();
  if (resume || req.url === "/fast") res.end("{}");
  else held.push({url:req.url, id:req.headers["webhook-id"]});
});
webhook.listen(0, "127.0.0.1");
await once(webhook, "listening");
const s = await start(dir);
try {
  async function submit(queue, count) {
    const url = "http://127.0.0.1:" + webhook.address().port + "/" + queue;
    const push = {url, secret:"whsec_YWJj"};
    assert.equal((await exchange(s, "PUT", "/v1/queues/" + queue, {push})).status, 200);
    const r = await exchange(s, "POST", "/v1/jobs/batch", {jobs:Array(count).fill({queue, max_attempts:1})});
    assert.equal(r.status, 200);
    return JSON.parse(r.body).jobs[0].id;
  }
  await submit("slow", 8);
  await eventually(() => held.length > 0);
  const id = await submit("fast", 1);
  await eventually(async () => JSON.parse((await exchange(s, "GET", "/v1/jobs/" + id)).body).state === "completed");
  assert.deepEqual(held.map(h => h.url), ["/slow","/slow"]);
  for (const q of ["a","b","c","d"]) await submit(q, 3);
  await eventually(() => held.length >= 8);
  await sleep(200);
  assert.equal(held.length, 8);
} finally {
  const begin = performance.now();
  try {
    await s.stop();
    assert.ok(performance.now() - begin < 2000, "interrupted deliveries stalled shutdown");
    resume = true;
    const again = await start(dir);
    try {
      for (const {id} of held) {
        await eventually(async () => {
          const job = JSON.parse((await exchange(again, "GET", "/v1/jobs/" + id)).body);
          assert.notEqual(job.state, "failed");
          if (job.state !== "completed") return false;
          assert.equal(job.attempt, 1);
          return true;
        });
      }
    } finally {
      await again.stop();
    }
  } finally {
    webhook.closeAllConnections();
    webhook.close();
    await rm(dir, {recursive: true, force:true});
  }
}
console.log("ok concurrent push, queue and global limits, prompt stop");
