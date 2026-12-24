// node apps/systole/tests/tls.mjs ./systole [file to write the test root to]
// Which certificates does a push queue accept with --allow-unaudited-tls?
// The server only trusts the system's roots, so without the second argument even the good
// certificate is refused. Give it only in a throwaway container: it overwrites the file, which
// must be the root store that the server reads there, /etc/ssl/certs/ca-certificates.crt.
import assert from "node:assert/strict";
import { execFileSync, spawn } from "node:child_process";
import { existsSync } from "node:fs";
import { mkdtemp, readFile, rm, writeFile } from "node:fs/promises";
import { createServer } from "node:net";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { eventually, exchange, start } from "./server.mjs";

const store = process.argv[3];
if (store) assert.ok(existsSync("/.dockerenv"), "Only a container's own root store may be overwritten");
const dir = await mkdtemp(join(tmpdir(), "systole-tls-"));
const at = name => join(dir, name);
const openssl = (...args) => execFileSync("openssl", args, { stdio: ["ignore", "pipe", "pipe"] });
const DAY = 86400e3;
const date = days => new Date(Date.now() + days * DAY).toISOString().replace(/[-:T]|\.\d+/g, "");

const CA = "basicConstraints=critical,CA:TRUE\nkeyUsage=critical,keyCertSign\n";
const leaf = (name = "DNS:localhost", use = "serverAuth") =>
  "basicConstraints=critical,CA:FALSE\nkeyUsage=critical,digitalSignature\nextendedKeyUsage=" + use + "\n" + (name ? "subjectAltName=" + name + "\n" : "");
async function cert(name, issuer, ext, from = -2, to = 30, key = ["EC", "-pkeyopt", "ec_paramgen_curve:P-256"], sign = "-sha256") {
  openssl("genpkey", "-algorithm", ...key, "-out", at(name + ".key"));
  openssl("req", "-new", "-key", at(name + ".key"), "-subj", "/CN=" + (ext === CA ? name : "localhost"), "-out", at(name + ".csr"));
  await writeFile(at(name + ".ext"), ext);
  const by = issuer ? ["-CA", at(issuer + ".pem"), "-CAkey", at(issuer + ".key")] : ["-key", at(name + ".key")];
  openssl("x509", "-req", "-in", at(name + ".csr"), ...by, sign, "-extfile", at(name + ".ext"),
    "-not_before", date(from), "-not_after", date(to), "-out", at(name + ".pem"));
}

async function freePort() {
  const s = createServer().listen(0, "127.0.0.1");
  await new Promise(resolve => s.once("listening", resolve));
  const { port } = s.address();
  await new Promise(resolve => s.close(resolve));
  return port;
}

const children = [];
// One s_server, which must offer even the weak keys. It hands over every decrypted byte, so a refused certificate must leave `seen` empty.
async function receiver(name, chain, version) {
  const port = await freePort();
  await writeFile(at(name + ".chain"), Buffer.concat(await Promise.all(chain.map(c => readFile(at(c + ".pem"))))));
  const child = spawn("openssl", ["s_server", "-accept", "127.0.0.1:" + port, "-cert", at(name + ".pem"), "-key", at(name + ".key"),
    ...(chain.length ? ["-cert_chain", at(name + ".chain")] : []), version, "-cipher", "DEFAULT@SECLEVEL=0", "-quiet"], { stdio: ["pipe", "pipe", "pipe"] });
  children.push(child);
  const r = { port, seen: "", log: "" };
  child.stderr.on("data", b => { r.log += b; });
  child.stdout.on("data", b => {
    r.seen += b;
    if (/\r\n\r\n\{.*\}$/s.test(r.seen)) child.stdin.write("HTTP/1.1 200 OK\r\nContent-Length: 11\r\nConnection: close\r\n\r\n{\"ok\":true}");
  });
  await eventually(() => new Promise(resolve => {
    const probe = createServer().once("error", () => resolve(true)).listen(port, "127.0.0.1", () => probe.close(() => resolve(false)));
  }));
  return r;
}

let s;
try {
  await cert("root", null, CA);
  await cert("mid", "root", CA);
  await cert("oldmid", "root", CA, -20, -10);
  await cert("strange", null, CA);
  await cert("good", "mid", leaf());
  await cert("expired", "mid", leaf(), -20, -10);
  await cert("early", "mid", leaf(), 10, 20);
  await cert("host", "mid", leaf("DNS:other.test"));
  await cert("nosan", "mid", leaf(null));
  await cert("client", "mid", leaf("DNS:localhost", "clientAuth"));
  await cert("self", null, leaf());
  await cert("private", "strange", leaf());
  await cert("orphan", "mid", leaf());
  await cert("late", "oldmid", leaf());
  await cert("forged", "good", leaf());
  await cert("weak", "mid", leaf(), -2, 30, ["RSA", "-pkeyopt", "rsa_keygen_bits:1024"]);
  await cert("sha1", "mid", leaf(), -2, 30, undefined, "-sha1");
  await cert("tls12", "mid", leaf());
  if (store) await writeFile(store, await readFile(at("root.pem")));

  const untrusted = /no path to a trusted root/;
  const reject = /^Webhook delivery failed: TLS certificate rejected: /;
  const cases = [
    ["valid", "good", ["mid"], store ? null : untrusted],
    ["expired", "expired", ["mid"], store ? /: expired$/ : reject],
    ["not valid yet", "early", ["mid"], store ? /not valid yet$/ : reject],
    ["wrong host", "host", ["mid"], store ? /another host$/ : reject],
    ["name only in CN", "nosan", ["mid"], store ? /another host$/ : reject],
    ["client certificate", "client", ["mid"], reject],
    ["self-signed", "self", [], reject],
    ["untrusted root", "private", ["strange"], untrusted],
    ["incomplete chain", "orphan", [], untrusted],
    ["expired intermediate", "late", ["oldmid"], reject],
    ["issued by a non-CA", "forged", ["good", "mid"], reject],
    ["RSA 1024", "weak", ["mid"], reject],
    ["SHA-1 signature", "sha1", ["mid"], reject],
    ["TLS 1.2 only", "tls12", ["mid"], /does not support TLS 1\.3/, "-tls1_2"],
  ];
  s = await start(dir, "", ["--allow-unaudited-tls"]);
  const api = async (method, path, body) => {
    const r = await exchange(s, method, "/v1/" + path, body);
    assert.ok(r.status < 300, r.body);
    return JSON.parse(r.body);
  };
  const wrong = [];
  for (const [title, name, chain, want, version = "-tls1_3"] of cases) {
    const r = await receiver(name, chain, version);
    const push = { url: "https://localhost:" + r.port + "/hook?token=hidden", secret: "whsec_YWJj" };
    await api("PUT", "queues/" + name, { push });
    const { id } = await api("POST", "jobs", { queue: name, max_attempts: 1 });
    let job;
    await eventually(async () => ["completed", "failed"].includes((job = await api("GET", "jobs/" + id)).state));
    console.log("| " + title + " | " + (job.state === "completed" ? "accepted" : "refused") + " | " + (job.error ?? "") + " |");
    const ok = want === null ? job.state === "completed" && r.seen.includes("webhook-signature: v1,") && job.result?.ok === true
      : job.state === "failed" && want.test(job.error) && r.seen === "" && !job.error.includes("hidden");
    if (!ok) wrong.push([title, job.state, job.error, r.seen, r.log]);
  }
  assert.deepEqual(wrong, []);
  console.log("ok certificates, " + (store ? "with the test root trusted" : "with system roots only"));
} finally {
  for (const child of children) child.kill("SIGKILL");
  try { await s?.stop(); } finally { await rm(dir, { recursive: true, force: true }); }
}
