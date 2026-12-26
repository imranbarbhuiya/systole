// node apps/systole/tests/alerts.mjs ./systole
import assert from "node:assert/strict";
import { createHmac } from "node:crypto";
import { once } from "node:events";
import { mkdtemp, rm } from "node:fs/promises";
import { createServer } from "node:http";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { setTimeout as sleep } from "node:timers/promises";
import { eventually, exchange, start } from "./server.mjs";

const dir = await mkdtemp(join(tmpdir(), "systole-alerts-"));
const got = [];
let status = 200;
const silent = [];
const receiver = createServer((req, res) => {
  let body = "";
  req.on("data", d => { body += d; });
  req.on("end", () => {
    got.push({ path: req.url, headers: req.headers, body, json: JSON.parse(body), at: Date.now() });
    if (req.url === "/silent") silent.push(res);
    else { res.statusCode = status; res.end("ok"); }
  });
}).listen(0, "127.0.0.1");
await once(receiver, "listening");
const port = receiver.address().port;
const url = path => `http://127.0.0.1:${port}${path}`;
const key = "whsec_" + Buffer.from("an alert").toString("base64");
const main = "main-secret";
let s, log = "";
const watch = child => child.stderr.on("data", d => { log += d; });
const call = (method, path, body) => exchange(s, method, "/v1/" + path, body);
async function api(method, path, body) {
  const r = await call(method, path, body);
  assert.ok(r.status < 300, `${method} ${path} ${r.status} ${r.body}`);
  return JSON.parse(r.body);
}
const list = async () => (await api("GET", "alerts")).alerts;
async function lose(queue, n = 1, body = {}, job = {}) {
  const { jobs } = await api("POST", "jobs/batch", { jobs: Array.from({ length: n }, () => ({ queue, name: "job", payload: "a payload", ...job })) });
  const claimed = (await api("POST", "claim", { queues: [queue], limit: n })).jobs;
  await Promise.all(claimed.map(j => api("POST", `jobs/${j.id}/fail`, { lease: j.lease, error: "no such card\nat pay.js", retry: false, ...body })));
  return jobs.map(j => j.id);
}
const to = path => got.filter(m => m.path === path);

try {
  s = await start(dir, main);
  watch(s.child);
  const secretish = "/T000/hidden-part";
  await api("PUT", "alerts/ops", { url: url("/ops"), secret: key, every_ms: 1000 });
  await api("PUT", "alerts/chat", { url: url(secretish), format: "slack", queues: ["pay"], on: ["failed"] });
  await api("PUT", "alerts/room", { url: url("/room"), format: "discord", queues: ["pay-*"], on: ["held"] });
  assert.deepEqual((await list()).map(a => [a.name, a.host, a.format, a.queues, a.on, a.every_ms, a.waiting, a.last_sent_at, a.error]), [
    ["chat", "127.0.0.1", "slack", ["pay"], ["failed"], 60000, 0, null, null],
    ["ops", "127.0.0.1", "systole", null, ["failed", "held"], 1000, 0, null, null],
    ["room", "127.0.0.1", "discord", ["pay-*"], ["held"], 60000, 0, null, null],
  ]);

  // The first failure goes out at once, with a signature.
  const began = Date.now();
  const [id] = await lose("pay");
  await eventually(() => to("/ops").length === 1 && to(secretish).length === 1);
  assert.ok(Date.now() - began < 1000, "the first failure took " + (Date.now() - began) + " ms");
  const first = to("/ops")[0];
  assert.deepEqual(first.json, { alert: "ops", test: false, failed: 1, held: 0, counts: [{ queue: "pay", failed: 1, held: 0 }],
    jobs: [{ id, queue: "pay", name: "job", state: "failed", error: "no such card" }] });
  const signed = `${first.headers["webhook-id"]}.${first.headers["webhook-timestamp"]}.${first.body}`;
  assert.equal(first.headers["webhook-signature"], "v1," + createHmac("sha256", "an alert").update(signed).digest("base64"));
  assert.match(to(secretish)[0].json.blocks[0].text.text, /Job \d+ pay job: no such card/);
  assert.equal(to(secretish)[0].headers["webhook-signature"], undefined);

  // What follows comes together, and not before the interval is over.
  await lose("pay", 30);
  await lose("other", 5, { hold: true, retry: undefined });
  await eventually(() => to("/ops").reduce((n, m) => n + m.json.failed + m.json.held, 0) === 36);
  const times = to("/ops").map(m => m.at);
  for (let i = 1; i < times.length; i++) assert.ok(times[i] - times[i - 1] > 900, "messages came too close: " + times);
  assert.ok(to("/ops").every(m => m.json.jobs.length <= 10 && !m.body.includes("payload")));
  assert.equal(to(secretish).length, 1);
  assert.equal((await list()).find(a => a.name === "chat").waiting, 30);
  assert.equal(to("/room").length, 0);

  // A test goes to its receiver now, and says what went wrong.
  assert.deepEqual(await api("POST", "alerts/room/test"), { ok: true });
  assert.deepEqual(to("/room")[0].json.allowed_mentions, { parse: [] });
  assert.match(to("/room")[0].json.content, /this is a test/);
  status = 404;
  const refused = await call("POST", "alerts/chat/test", {});
  assert.deepEqual([refused.status, JSON.parse(refused.body).error], [409, { code: "conflict", message: "The alert was not delivered: HTTP 404" }]);
  assert.equal((await call("POST", "alerts/none/test")).status, 404);
  assert.equal((await call("DELETE", "alerts/none")).status, 404);

  // Failed deliveries and what still has to be told survive a kill. The new address gets it at once.
  await sleep(1100);
  const before = to("/ops").length;
  const lost = await lose("pay-1", 2);
  await eventually(async () => (await list()).find(a => a.name === "ops").error === "HTTP 404");
  await lose("pay-1", 1);
  await s.stop("SIGKILL");
  status = 200;
  s = await start(dir, main);
  watch(s.child);
  assert.equal((await list()).find(a => a.name === "ops").waiting, 3);
  await api("PUT", "alerts/ops", { url: url("/new"), secret: key, every_ms: 1000 });
  await eventually(() => to("/new").length === 2);
  assert.deepEqual(to("/new")[0].json.jobs.map(j => j.id).sort(), lost.sort());
  assert.equal(to("/new")[0].headers["webhook-id"], to("/ops")[before].headers["webhook-id"]);
  await eventually(async () => (await list()).find(a => a.name === "ops").waiting === 0);

  // A queue that redacts at once sends no error. A silent receiver holds up nobody else.
  await api("PUT", "queues/private", { redact_after_ms: 0 });
  await api("PUT", "alerts/slow", { url: url("/silent"), secret: key });
  await sleep(1100);
  await lose("private", 1, { error: "ada@example.com" });
  await eventually(() => to("/new").length === 3 && to("/silent").length === 1);
  assert.equal(to("/new")[2].json.jobs[0].error, null);
  assert.ok(!got.some(m => m.body.includes("ada@")));
  await sleep(1100);
  await lose("mail");
  await eventually(() => to("/new").length === 4);
  // Counted once the answer is saved, which is after the receiver has it.
  await eventually(async () => /systole_alert_deliveries_total\{result="ok"\} [4-9]/.test((await exchange(s, "GET", "/metrics")).body));

  // What it refuses.
  const good = { url: url("/x"), secret: key };
  for (const [body, why] of [
    [{ ...good, url: "https://hooks.example.com/x" }, /allow-unaudited-tls/], [{ ...good, url: "http://169.254.169.254/x" }, /link-local/],
    [{ ...good, url: "http://[::1]/x" }, /IPv6/], [{ ...good, url: "x" }, /alert url/], [{ url: url("/x") }, /secret/],
    [{ ...good, secret: "whsec_%" }, /base64/], [{ ...good, format: "slack" }, /secret/], [{ ...good, format: "teams" }, /format/],
    [{ ...good, queues: [] }, /queue/], [{ ...good, on: [] }, /failed, held/], [{ ...good, on: ["lost"] }, /failed or held/],
    [{ ...good, every_ms: 10 }, /every_ms/], [{ ...good, extra: 1 }, /known fields/], [{ secret: key }, /field/],
  ]) {
    const r = await call("PUT", "alerts/bad", body);
    assert.equal(r.status, 400, JSON.stringify(body) + r.body);
    assert.match(JSON.parse(r.body).error.message, why);
  }
  await api("DELETE", "alerts/chat");
  assert.deepEqual((await list()).map(a => a.name), ["ops", "room", "slow"]);
  assert.ok(!/hidden-part|whsec_|\/new|\/silent/.test(log), log);

  // Without a main token local callers may do it, as with push queues. A stop doesn't wait for the silent one.
  const stopping = Date.now();
  await s.stop();
  assert.ok(Date.now() - stopping < 2500, "stopping took " + (Date.now() - stopping) + " ms");
  s = await start(dir);
  assert.equal((await list()).length, 3);
  console.log("ok alerts");
} finally {
  for (const res of silent) res.destroy();
  receiver.close();
  receiver.closeAllConnections();
  try { await s?.stop(); } finally { await rm(dir, { recursive: true, force: true }); }
}
