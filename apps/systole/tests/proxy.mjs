// node apps/systole/tests/proxy.mjs ./systole
// Sends webhooks to an https receiver through the Caddyfile in docs/webhooks.md, exactly as written.
// Needs Linux, caddy and openssl on the PATH, hooks.example.com as 127.0.0.1 in /etc/hosts and port 443,
// so run it in a container: docker run --rm --add-host hooks.example.com:127.0.0.1 ...
import assert from "node:assert/strict";
import { execFileSync, spawn } from "node:child_process";
import { createHmac } from "node:crypto";
import { lookup } from "node:dns/promises";
import { once } from "node:events";
import { mkdtemp, readFile, rm, writeFile } from "node:fs/promises";
import { createServer } from "node:https";
import { connect } from "node:net";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { eventually, exchange, start } from "./server.mjs";

assert.equal((await lookup("hooks.example.com")).address, "127.0.0.1", "Add hooks.example.com to /etc/hosts first");
const guide = await readFile(new URL("../../../docs/webhooks.md", import.meta.url), "utf8");
const caddyfile = /```caddyfile\n([\s\S]*?)```/.exec(guide)[1].replace(/^   /gm, "");
const secret = "whsec_" + Buffer.from("a secret for the test").toString("base64");

const dir = await mkdtemp(join(tmpdir(), "systole-proxy-"));
const at = name => join(dir, name);
const openssl = (...args) => execFileSync("openssl", args, { stdio: "pipe" });
function cert(name, host, issuer) {
  openssl("req", "-x509", "-newkey", "ec", "-pkeyopt", "ec_paramgen_curve:P-256", "-nodes", "-days", "2", "-subj", "/CN=" + name,
    "-keyout", at(name + ".key"), "-out", at(name + ".pem"),
    ...(issuer ? ["-CA", at(issuer + ".pem"), "-CAkey", at(issuer + ".key"), "-addext", "subjectAltName=DNS:" + host, "-addext", "basicConstraints=critical,CA:FALSE"] : []));
}

let seen = [], receiver, caddy, s, log = "";
async function listen(name, tls) {
  if (receiver) { receiver.closeAllConnections(); await new Promise(resolve => receiver.close(resolve)); }
  receiver = createServer({ key: await readFile(at(name + ".key")), cert: await readFile(at(name + ".pem")), minVersion: tls, maxVersion: tls }, (req, res) => {
    const chunks = [];
    req.on("data", b => chunks.push(b));
    req.on("end", () => {
      const body = Buffer.concat(chunks).toString();
      const id = req.headers["webhook-id"], time = req.headers["webhook-timestamp"];
      const want = "v1," + createHmac("sha256", Buffer.from(secret.slice(6), "base64")).update(id + "." + time + "." + body).digest("base64");
      seen.push({ path: req.url, body: JSON.parse(body), tls: req.socket.getProtocol(), sni: req.socket.servername, headers: req.headers, signed: req.headers["webhook-signature"] === want });
      res.setHeader("Content-Type", "application/json").end('{"got":' + id + "}");
    });
  }).listen(443, "127.0.0.1");
  await once(receiver, "listening");
}
try {
  cert("root");
  cert("good", "hooks.example.com", "root");
  cert("other", "other.example.com", "root");
  await writeFile(at("Caddyfile"), caddyfile);
  // Only this Caddy trusts the test root.
  caddy = spawn("caddy", ["run", "--config", at("Caddyfile")], { env: { ...process.env, SSL_CERT_FILE: at("root.pem"), HOME: dir }, stdio: ["ignore", "pipe", "pipe"] });
  for (const out of [caddy.stdout, caddy.stderr]) out.on("data", b => { log += b; });
  await eventually(() => new Promise(resolve => {
    const c = connect(9000, "127.0.0.1", () => { c.destroy(); resolve(true); }).on("error", () => resolve(false));
  }));
  s = await start(dir);
  const api = async (method, path, body) => {
    const r = await exchange(s, method, "/v1/" + path, body);
    assert.ok(r.status < 300, r.body);
    return JSON.parse(r.body);
  };
  await api("PUT", "queues/orders", { push: { url: "http://127.0.0.1:9000/hooks/orders?shop=a%20b", secret } });
  async function send(payload) {
    const { id } = await api("POST", "jobs", { queue: "orders", name: "paid", payload, max_attempts: 1 });
    let job;
    await eventually(async () => ["completed", "failed"].includes((job = await api("GET", "jobs/" + id)).state));
    return job;
  }
  for (const tls of ["TLSv1.3", "TLSv1.2"]) {
    await listen("good", tls);
    seen = [];
    const payload = { text: 'é "quoted" \u2028 日本', n: 1.5, big: "x".repeat(200000) };
    const job = await send(payload);
    assert.equal(job.state, "completed", job.error + "\n" + log);
    assert.deepEqual(job.result, { got: Number(job.id) });
    assert.equal(seen.length, 1);
    const [r] = seen;
    assert.ok(r.signed, "signature");
    assert.deepEqual([r.tls, r.sni, r.headers.host, r.path], [tls, "hooks.example.com", "hooks.example.com", "/hooks/orders?shop=a%20b"]);
    assert.deepEqual(r.body.payload, payload);
    assert.deepEqual(Object.keys(r.headers).filter(h => h.startsWith("x-forwarded")), []);
    console.log("ok " + tls + ": signature verified, headers " + Object.keys(r.headers).join(", "));
  }
  await listen("other", "TLSv1.3");
  seen = [];
  const job = await send(null);
  assert.deepEqual([job.state, job.error, seen.length], ["failed", "HTTP 502", 0]);
  assert.match(log, /certificate is valid for other\.example\.com/);
  console.log("ok wrong certificate refused by the proxy: " + job.error);
} finally {
  caddy?.kill();
  receiver?.closeAllConnections();
  receiver?.close();
  try { await s?.stop(); } finally { await rm(dir, { recursive: true, force: true }); }
}
