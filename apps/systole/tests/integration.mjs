import assert from "node:assert/strict";
import { spawnSync } from "node:child_process";
import { createHmac } from "node:crypto";
import { once } from "node:events";
import { createServer } from "node:http";
import { binary, eventually, exchange, start } from "./server.mjs";

export async function push({ put, get, enqueue, job }) {
  const key = "012345678901234567890123";
  const secret = "whsec_" + Buffer.from(key).toString("base64");
  const deliveries = [];
  const webhook = createServer(async (req, res) => {
    const chunks = [];
    for await (const bytes of req) chunks.push(bytes);
    const body = Buffer.concat(chunks).toString();
    const h = req.headers;
    const timestamp = h["webhook-timestamp"];
    const id = h["webhook-id"];
    const mac = createHmac("sha256", key).update([id, timestamp, body].join(".")).digest("base64");
    const data = JSON.parse(body);
    deliveries.push({ data, id, timestamp, sig: h["webhook-signature"], mac });
    if (data.name === "gone") res.writeHead(410);
    else if (data.name === "redirect") res.writeHead(302, { Location: "/ignored" });
    else if (data.attempt === 1) res.writeHead(503, { "Retry-After": "0" });
    else res.writeHead(200, { "Content-Type": "application/json" });
    res.end('{"sent":true}');
  });
  webhook.listen(0, "127.0.0.1");
  await once(webhook, "listening");
  try {
    const url = "http://127.0.0.1:" + webhook.address().port + "/test";
    const path = "/v1/queues/webhook";
    for (const invalid of [{ url: "https://localhost/", secret }, { url: "http://169.254.169.254/", secret }, { url, secret: "whsec_!" }]) {
      await put(path, { push: invalid }, 400, "invalid");
    }
    await put(path, { push: { url, secret } });
    assert.deepEqual((await get(path)).push, { url });
    assert.ok(!JSON.stringify(await get("/v1/queues")).includes(secret));
    const { id } = await enqueue("webhook", { name: "deliver", payload: [1, true] });
    await eventually(async () => (await get(job(id))).state === "completed");
    assert.deepEqual((await get(job(id))).result, { sent: true });
    assert.equal(deliveries.length, 2);
    for (const [i, d] of deliveries.entries()) {
      assert.deepEqual(d.data, { id, queue: "webhook", name: "deliver", payload: [1, true], attempt: i + 1 });
      assert.equal(d.id, id);
      assert.ok(Math.abs(Date.now() / 1000 - Number(d.timestamp)) < 10);
      assert.equal(d.sig, "v1," + d.mac);
    }
    for (const name of ["gone", "redirect"]) {
      const row = await enqueue("webhook", { name, max_attempts: name === "gone" ? 3 : 1 });
      await eventually(async () => (await get(job(row.id))).state === "failed");
      assert.equal((await get(job(row.id))).attempt, 1);
    }
    assert.equal(deliveries.length, 4);
    await put(path, { push: null });
    assert.equal((await get(path)).push, null);
  } finally {
    webhook.closeAllConnections();
    webhook.close();
  }
}

export async function clients(dir) {
  const token = "test-token";
  const s = await start(dir, token);
  try {
    const unauthenticated = { ...s, headers: {} };
    for (const path of ["/", "/healthz", "/readyz", "/metrics", "/v1/queues", "/v1/events", "/mcp"]) {
      const r = await exchange(unauthenticated, path === "/mcp" ? "POST" : "GET", path);
      assert.equal(r.status, ["/", "/healthz"].includes(path) ? 200 : 401, path);
    }
    const cli = (args, input) => {
      const r = spawnSync(binary, args, { input, cwd: dir, timeout: 5000, encoding: "utf8",
        env: { ...process.env, SYSTOLE_URL: s.url, SYSTOLE_TOKEN: token } });
      assert.equal(r.status, 0, args + ": " + r.stderr);
      return r.stdout.trim();
    };
    assert.match(cli(["version"]), /systole/);
    const { id } = JSON.parse(cli(["enqueue", "cli jobs", '{"x":1}', "--key", "k", "--delay", "1m", "--name", "x", "--group", "acme & co"]));
    assert.ok(JSON.parse(cli(["queues"])).queues.some(q => q.name === "cli jobs"));
    assert.equal(JSON.parse(cli(["job", id])).payload.x, 1);
    assert.equal(JSON.parse(cli(["job", id])).group, "acme & co");
    assert.equal(JSON.parse(cli(["jobs", "--queue", "cli jobs", "--group", "acme & co", "--state", "ready"])).jobs[0].id, id);
    assert.equal(JSON.parse(cli(["cancel", id])).state, "cancelled");
    assert.equal(JSON.parse(cli(["retry", id])).state, "ready");
    const flags = ["--key", "again", "--on-duplicate", "replace", "--on-lost", "hold", "--delay", "1m"];
    const later = JSON.parse(cli(["enqueue", "cli two", "1", ...flags])).id;
    assert.deepEqual(JSON.parse(cli(["enqueue", "cli two", "2", ...flags])), { id: later, duplicate: true, replaced: true });
    assert.deepEqual(JSON.parse(cli(["jobs", "--queue", "cli two", "--key", "again"])).jobs.map(j => [j.id, j.on_lost]), [[later, "hold"]]);
    assert.equal(JSON.parse(cli(["run", later])).state, "ready");
    const last = JSON.parse(cli(["enqueue", "cli two", "--after", id + "," + later, "--when", "finished"])).id;
    assert.deepEqual(JSON.parse(cli(["job", last])).after.map(a => a.id), [id, later]);
    const lost = JSON.parse((await exchange(s, "POST", "/v1/claim", { queues: ["cli two"] })).body).jobs[0];
    await exchange(s, "POST", "/v1/jobs/" + later + "/fail", { lease: lost.lease, error: "?", hold: true });
    assert.equal(JSON.parse(cli(["settle", later, '{"by":"hand"}'])).state, "completed");
    assert.deepEqual(JSON.parse(cli(["job", later])).result, { by: "hand" });

    const packet = (method, params = {}) => ({ jsonrpc: "2.0", method, params, id: "test" });
    const rpc = async message => {
      const r = await exchange(s, "POST", "/mcp", message);
      assert.equal(r.status, 200);
      return JSON.parse(r.body);
    };
    assert.ok((await rpc(packet("initialize", { protocolVersion: "2025-11-25" }))).result.capabilities.tools);
    assert.equal((await rpc(packet("tools/list"))).result.tools.length, 13);
    assert.equal((await rpc(packet("unknown"))).error.code, -32601);
    assert.equal((await rpc("{")).error.code, -32700);
    const initialized = { jsonrpc: "2.0", method: "notifications/initialized" };
    assert.equal((await exchange(s, "POST", "/mcp", initialized)).status, 202);
    const stdio = [packet("ping"), initialized, packet("tools/list")].map(x => JSON.stringify(x)).join("\n");
    const lines = cli(["mcp"], stdio + "\n").split("\n").map(x => JSON.parse(x));
    assert.equal(lines.length, 2);
    assert.equal(lines[1].result.tools.length, 13);
    const call = async (name, args = {}, error = false) => {
      const r = await rpc(packet("tools/call", { name, arguments: args }));
      assert.equal(r.result?.isError, error, name + JSON.stringify(r));
      assert.match(r.result.content[0].text, /untrusted/i);
      return JSON.parse(r.result.content[0].text.split("\n").slice(1).join("\n"));
    };
    const queue = "mcp";
    assert.equal(lines[1].result.tools.find(t => t.name === "enqueue_job").inputSchema.properties.group.type, "string");
    const j = await call("enqueue_job", { queue, group: "acme", payload: { note: "hello" } });
    const arg = { id: j.id };
    assert.equal((await call("get_job", arg)).payload.note, "hello");
    assert.equal((await call("list_queues")).queues.find(q => q.name === queue).max_active_per_group, 0);
    assert.equal((await call("list_jobs", { queue, group: "acme", limit: 2 })).jobs[0].group, "acme");
    await call("pause_queue", { queue });
    await call("resume_queue", { queue });
    await call("send_signal", { ...arg, name: "event", payload: null });
    await call("cancel_job", arg);
    await call("retry_job", arg);
    const slow = await call("enqueue_job", { queue, delay_ms: 60000, unique_key: "k", on_lost: "hold", on_duplicate: "replace" });
    assert.equal((await call("list_jobs", { queue, unique_key: "k" })).jobs[0].id, slow.id);
    await call("cancel_job", arg);
    assert.equal((await call("run_job", { id: slow.id })).state, "ready");
    await call("settle_job", { id: slow.id }, true);
    const [held] = JSON.parse((await exchange(s, "POST", "/v1/claim", { queues: [queue] })).body).jobs;
    await exchange(s, "POST", "/v1/jobs/" + held.id + "/fail", { lease: held.lease, error: "?", hold: true });
    assert.equal((await call("settle_job", { id: slow.id, result: [1] })).state, "completed");
    assert.deepEqual((await call("get_job", { id: slow.id })).result, [1]);
    await call("list_schedules");
    await call("run_schedule", { name: "missing" }, true);
  } finally {
    await s.stop();
  }
}

// Kill during concurrent enqueues. A 201 may arrive while the other socket is in flight.
export async function crash(dir) {
  const s = await start(dir);
  const confirmed = new Map();
  let killed = false;
  let n = 0;
  async function load() {
    while (!killed) {
      const payload = { sequence: n++ };
      let r;
      try { r = await exchange(s, "POST", "/v1/jobs", { queue: "crash", payload }); }
      catch (err) {
        if (killed && ["ECONNRESET", "EPIPE", "ECONNREFUSED"].includes(err.code)) return;
        throw err;
      }
      assert.equal(r.status, 201, r.body);
      confirmed.set(JSON.parse(r.body).id, payload);
      if (!killed && confirmed.size >= 64) {
        killed = true;
        s.child.kill("SIGKILL");
      }
    }
  }
  try {
    await Promise.all([load(), load()]);
  } finally {
    await s.stop("SIGKILL");
  }
  assert.ok(confirmed.size >= 64);
  const recovered = await start(dir);
  try {
    for (const [id, payload] of confirmed) {
      const r = await exchange(recovered, "GET", "/v1/jobs/" + id);
      assert.equal(r.status, 200, id);
      assert.deepEqual(JSON.parse(r.body).payload, payload);
    }
    console.log("ok SIGKILL recovery", confirmed.size, "confirmed jobs");
  } finally {
    await recovered.stop();
  }
}
