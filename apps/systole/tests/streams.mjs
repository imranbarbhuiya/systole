// Measure the first enqueue after a batch with idle worker streams.
import assert from "node:assert/strict";
import { get } from "node:http";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir, loadavg } from "node:os";
import { join } from "node:path";
import { start, exchange } from "./server.mjs";

for (const streams of [0, 500, 1500]) {
  const dir = await mkdtemp(join(tmpdir(), "streams-"));
  const s = await start(dir);
  const clients = new Set();
  let events = 0;
  try {
    function subscribe() {
      return new Promise((resolve, reject) => {
        const request = get(s.url + "/v1/events", { agent: false }, res => {
          if (res.statusCode !== 200) return reject(Error("stream status " + res.statusCode));
          res.on("data", chunk => { events += chunk.toString().split(/event: *job/).length - 1; });
          res.on("error", () => {});
          resolve();
        });
        clients.add(request);
        request.on("error", reject);
        request.setTimeout(60000, () => request.destroy(Error("stream timeout")));
      });
    }
    for (let i = 0; i < streams; i += 50) await Promise.all(Array.from({length: 50}, subscribe));
    const jobs = Array.from({length: 1000}, (_, i) => ({queue: "q" + (i % 5), name: "x"}));
    const startBatch = performance.now();
    assert.equal((await exchange(s, "POST", "/v1/jobs/batch", {jobs})).status, 200);
    const begin = performance.now();
    assert.equal((await exchange(s, "POST", "/v1/jobs", jobs[0])).status, 201);
    const end = performance.now();
    console.log({streams, batch_ms: begin-startBatch, enqueue_ms: end-begin, events, load: loadavg()});
  } finally {
    for (const c of clients) c.destroy();
    await s.stop();
    await rm(dir, {recursive: true, force: true});
  }
}
