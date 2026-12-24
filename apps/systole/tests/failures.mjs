// node apps/systole/tests/failures.mjs ./systole
// Why did a webhook fail, and may the receiver have seen it? Each breaks in its own way. Takes 35
// seconds, for the timeout.
import assert from "node:assert/strict";
import { once } from "node:events";
import { mkdtemp, rm } from "node:fs/promises";
import { createServer } from "node:net";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { setTimeout as sleep } from "node:timers/promises";
import { exchange, start } from "./server.mjs";

const dir = await mkdtemp(join(tmpdir(), "systole-failures-"));
const listeners = [];
async function receiver(answer) {
  const server = createServer(socket => {
    socket.on("error", () => {});
    socket.once("data", () => answer(socket));
  }).listen(0, "127.0.0.1");
  listeners.push(server);
  await once(server, "listening");
  return "127.0.0.1:" + server.address().port;
}
const reply = text => receiver(socket => socket.end(text));
const closed = await receiver(() => {});
await new Promise(resolve => listeners.pop().close(resolve));

const cases = {
  refused: [closed, "connection refused", "connect"],
  name: ["no-such-host.invalid", "host name not found", "dns"],
  // Reserved for documentation: nothing answers, or the machine knows no route to it.
  nowhere: ["192.0.2.1", "timed out while connecting", "timeout"],
  silent: [await receiver(() => {}), "timed out waiting for an answer", "timeout"],
  large: [await reply("HTTP/1.1 200 OK\r\nContent-Length: 1048577\r\n\r\n"), "answer larger than 1 MiB", "bad_reply"],
  short: [await reply("HTTP/1.1 200 OK\r\nContent-Length: 10\r\n\r\nabc"), "connection closed before the answer ended", "bad_reply"],
  garbage: [await reply("SSH-2.0-nope\r\n\r\n"), "invalid HTTP answer", "bad_reply"],
  reset: [await receiver(socket => socket.resetAndDestroy()), "connection lost", "connect"],
  plain: [await reply("HTTP/1.1 400 Bad Request\r\n\r\n"), "TLS failed", "tls", "https"],
  moved: [await reply("HTTP/1.1 302 Found\r\nLocation: /x\r\nContent-Length: 0\r\n\r\n"), null, "http_error"],
};
// The rest got nothing, or answered with a status. Only these may have done their work.
const unknown = ["silent", "large", "short", "garbage", "reset"];
const s = await start(dir, "", ["--allow-unaudited-tls"]);
try {
  const api = async (method, path, body) => {
    const r = await exchange(s, method, "/v1/" + path, body);
    assert.ok(r.status < 300, r.body);
    return JSON.parse(r.body);
  };
  const ids = {}, holding = {};
  for (const [name, [host, , , scheme = "http"]] of Object.entries(cases)) {
    await api("PUT", "queues/" + name, { push: { url: scheme + "://" + host + "/hook?token=hidden", secret: "whsec_YWJj" } });
    ids[name] = (await api("POST", "jobs", { queue: name, max_attempts: 1 })).id;
    holding[name] = (await api("POST", "jobs", { queue: name, max_attempts: 1, on_lost: "hold" })).id;
  }
  const wrong = [], want = {};
  for (const [name, [, why, result]] of Object.entries(cases)) {
    let job;
    for (let i = 0; i < 400 && (job = await api("GET", "jobs/" + ids[name])).state !== "failed"; i++) await sleep(100);
    console.log(name + ": " + job.error);
    const error = why ? "Webhook delivery failed: " + why : "HTTP 302 (redirects are not followed)";
    if (job.error !== error || JSON.stringify(job).includes("hidden")) wrong.push([name, job.state, job.error]);
    let other;
    for (let i = 0; i < 400 && !["failed", "held"].includes((other = await api("GET", "jobs/" + holding[name])).state); i++) await sleep(100);
    if (other.state !== (unknown.includes(name) ? "held" : "failed") || other.error !== error) wrong.push([name, "hold", other.state, other.error]);
    if (other.attempts.length !== 1 || other.attempts[0].error !== error) wrong.push([name, "attempts", other.attempts]);
    want[result] = (want[result] ?? 0) + 2;
  }
  assert.deepEqual(wrong, []);
  const metrics = (await exchange(s, "GET", "/metrics")).body;
  for (const [result, n] of Object.entries(want)) {
    assert.ok(metrics.includes('systole_webhook_deliveries_total{result="' + result + '"} ' + n + "\n"), result + " " + n);
  }
  console.log("ok webhook failures");
} finally {
  for (const server of listeners) server.close();
  try { await s.stop(); } finally { await rm(dir, { recursive: true, force: true }); }
}
