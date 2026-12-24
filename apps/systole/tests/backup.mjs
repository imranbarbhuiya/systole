// Backups of a running server under load, checked with the SQLite that comes with Node.
//   node apps/systole/tests/backup.mjs ./systole
import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import { once } from "node:events";
import { existsSync, mkdirSync, mkdtempSync, readdirSync, readFileSync, rmSync, statSync, writeFileSync } from "node:fs";
import { createServer, request } from "node:http";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { DatabaseSync } from "node:sqlite";
import { setTimeout as sleep } from "node:timers/promises";
import { binary, eventually, exchange, start } from "./server.mjs";

const TOKEN = "main";
const dir = mkdtempSync(join(tmpdir(), "systole-backup-"));
const file = name => join(dir, name);

async function cli(s, args, token = TOKEN) {
  const child = spawn(binary, args, { cwd: dir, env: { ...process.env, SYSTOLE_URL: s.url, SYSTOLE_TOKEN: token } });
  let out = "";
  child.stdout.on("data", x => { out += x; });
  child.stderr.on("data", x => { out += x; });
  const [code] = await once(child, "close");
  return { code, out };
}

/** The head of a backup's answer. Nothing of the body is read until somebody listens. */
function open(s) {
  return new Promise((resolve, reject) => {
    const req = request(s.url + "/v1/backup", { headers: s.headers, agent: false }, res => resolve({ req, res }));
    req.on("error", reject);
    req.end();
  });
}

async function api(s, method, path, body) {
  const r = await exchange(s, method, path, body);
  assert.ok(r.status < 300, method + " " + path + " " + r.status + " " + r.body);
  return r.body ? JSON.parse(r.body) : {};
}

const leftovers = where => readdirSync(where).filter(x => x.includes("unfinished") || x.endsWith(".part"));
const count = async (s, result) => {
  const text = (await exchange(s, "GET", "/metrics")).body;
  return Number(text.match(new RegExp(`systole_backups_total\\{result="${result}"\\} (\\d+)`))[1]);
};

let s = await start(dir, TOKEN);
let restored;
try {
  // Large enough that no socket buffer holds a whole copy.
  const confirmed = new Set();
  const payload = { text: "x".repeat(20_000) };
  async function add(queue, n) {
    const r = await api(s, "POST", "/v1/jobs/batch", { jobs: Array.from({ length: n }, () => ({ queue, payload })) });
    for (const j of r.jobs) confirmed.add(j.id);
  }
  for (let i = 0; i < 60; i++) await add("fill", 25);

  // Jobs come, start and finish all the while.
  let loading = true;
  let finished = 0;
  const adders = Array.from({ length: 4 }, async () => { while (loading) await add("load", 5); });
  const workers = Array.from({ length: 4 }, async () => {
    while (loading) {
      const { jobs } = await api(s, "POST", "/v1/claim", { queues: ["load"], limit: 5 });
      for (const j of jobs) {
        await api(s, "POST", `/v1/jobs/${j.id}/complete`, { lease: j.lease, result: { ok: true } });
        finished++;
      }
    }
  });
  const load = Promise.all([...adders, ...workers]);
  load.catch(() => {}); // Looked at below. A crash here would leave the server running.
  await sleep(300);
  for (let round = 0; round < 6; round++) {
    const before = [...confirmed];
    const done = finished;
    const name = `copy${round}.db`;
    const r = await cli(s, ["backup", name]);
    assert.equal(r.code, 0, r.out);
    assert.equal(statSync(file(name)).mode & 0o777, 0o600);
    assert.equal(r.out, `Saved ${statSync(file(name)).size} bytes to ${name}\n`);
    assert.ok(confirmed.size > before.length, "nothing was written during the backup");
    const db = new DatabaseSync(file(name), { readOnly: true });
    assert.equal(db.prepare("PRAGMA integrity_check").get().integrity_check, "ok");
    assert.equal(db.prepare("PRAGMA foreign_key_check").all().length, 0);
    const ids = new Set(db.prepare("SELECT id FROM jobs").all().map(x => String(x.id)));
    for (const id of before) assert.ok(ids.has(id), `job ${id} was confirmed before the backup and isn't in it`);
    assert.ok(db.prepare("SELECT count(*) AS n FROM jobs WHERE queue = 'load' AND result IS NOT NULL").get().n >= done);
    db.close();
  }
  loading = false;
  await load;
  assert.deepEqual(leftovers(dir), []);

  // The backup has opened and closed the live files. If the server's locks were gone with that,
  // another SQLite would take itself for the last user and delete the log.
  await add("load", 1);
  const wal = statSync(file("systole.db-wal"));
  const visitor = new DatabaseSync(file("systole.db"));
  assert.equal(visitor.prepare("SELECT count(*) AS n FROM jobs").get().n, confirmed.size);
  visitor.close();
  assert.equal(statSync(file("systole.db-wal")).ino, wal.ino);

  // A server starts from the copy, with the tokens in it, and goes on with its jobs.
  const other = file("restored");
  mkdirSync(other);
  writeFileSync(join(other, "systole.db"), readFileSync(file("copy5.db")), { mode: 0o600 });
  restored = await start(other, TOKEN);
  const { jobs } = await api(restored, "POST", "/v1/claim", { queues: ["fill"], limit: 1 });
  assert.equal(jobs[0].payload.text.length, 20_000);
  await api(restored, "POST", `/v1/jobs/${jobs[0].id}/complete`, { lease: jobs[0].lease });
  await api(restored, "POST", "/v1/jobs", { queue: "fill" });
  await restored.stop();

  // What the command line refuses, and that it leaves the files alone.
  const kept = statSync(file("copy0.db"));
  let r = await cli(s, ["backup", "copy0.db"]);
  assert.equal(r.code, 1);
  assert.match(r.out, /is there already/);
  assert.equal(statSync(file("copy0.db")).ino, kept.ino);
  r = await cli(s, ["backup", "--force", "copy0.db"]);
  assert.equal(r.code, 0, r.out);
  assert.notEqual(statSync(file("copy0.db")).ino, kept.ino);
  r = await cli(s, ["backup", "systole.db", "--force"]);
  assert.match(r.out, /belongs to a database/);
  writeFileSync(file("old.db-wal"), "x");
  r = await cli(s, ["backup", "old.db"]);
  assert.match(r.out, /old\.db-wal belongs/);
  r = await cli(s, ["backup", "no/such/dir.db"]);
  assert.equal(r.code, 1);
  r = await cli(s, ["backup", "wrong.db"], "wrong");
  assert.match(r.out, /HTTP 401/);
  assert.ok(!existsSync(file("wrong.db")));
  // One that was cut off left its file. Its name is free again.
  writeFileSync(file("cut.db.part"), "half");
  r = await cli(s, ["backup", "cut.db"]);
  assert.equal(r.code, 0, r.out);
  assert.deepEqual(leftovers(dir), []);

  // An answer that ends early without an error, as HTTP/1.0 proxies give it.
  const part = readFileSync(file("cut.db"));
  const proxy = createServer((req, res) => {
    res.useChunkedEncodingByDefault = false;
    res.writeHead(200, { Connection: "close" });
    res.end(part.subarray(0, 40_960));
  }).listen(0, "127.0.0.1");
  await once(proxy, "listening");
  r = await cli({ url: "http://127.0.0.1:" + proxy.address().port }, ["backup", "half.db"]);
  proxy.close();
  assert.equal(r.code, 1);
  assert.match(r.out, /whole database/);
  assert.ok(!existsSync(file("half.db")));
  assert.deepEqual(leftovers(dir), []);

  // One at a time, and a client that leaves makes room for the next.
  const ok = await count(s, "ok");
  const interrupted = await count(s, "interrupted");
  const first = await open(s);
  assert.equal(first.res.statusCode, 200);
  assert.equal(first.res.headers["content-type"], "application/vnd.sqlite3");
  assert.deepEqual(leftovers(dir), [], "the copy still has a name");
  assert.equal((await exchange(s, "GET", "/v1/backup")).status, 409);
  first.req.on("error", () => {});
  first.req.destroy();
  await eventually(async () => await count(s, "interrupted") === interrupted + 1);
  r = await cli(s, ["backup", "next.db"]);
  assert.equal(r.code, 0, r.out);
  // The client can have it all a moment before the server counts it.
  await eventually(async () => await count(s, "ok") === ok + 1);
  const head = await exchange(s, "HEAD", "/v1/backup");
  assert.notEqual(head.status, 200);

  // A server that stops cuts the download, and the client can tell.
  const cut = await open(s);
  const ended = new Promise(resolve => {
    cut.res.on("error", () => resolve("cut"));
    cut.res.on("end", () => resolve("whole"));
  });
  const stopped = s.stop();
  await sleep(200);
  cut.res.resume();
  assert.equal(await ended, "cut");
  await stopped;
  assert.ok(!existsSync(file("systole.db-wal")) || statSync(file("systole.db-wal")).size === 0, "the log wasn't folded in");

  // A crash during the copy leaves files that hold everything. The next start removes them.
  for (const end of ["", "-wal", "-shm", "-journal"]) writeFileSync(file("systole.db.backup-unfinished" + end), "half");
  s = await start(dir, TOKEN);
  assert.deepEqual(leftovers(dir), []);
  const again = spawn(binary, ["backup", "killed.db"], { cwd: dir, env: { ...process.env, SYSTOLE_URL: s.url, SYSTOLE_TOKEN: TOKEN }, stdio: "ignore" });
  const gone = once(again, "close");
  await eventually(() => existsSync(file("systole.db.backup-unfinished")) || existsSync(file("killed.db")));
  await s.stop("SIGKILL");
  await gone;
  s = await start(dir, TOKEN);
  assert.deepEqual(leftovers(dir), []);
  await s.stop();

  // Nobody reads the log any more. A line that can't be written stops nothing.
  s = await start(dir, TOKEN);
  s.child.stderr.destroy();
  mkdirSync(join(dir, "systole.db.backup-unfinished", "full"), { recursive: true });
  for (let i = 0; i < 3; i++) assert.equal((await exchange(s, "GET", "/v1/backup")).status, 503);
  rmSync(file("systole.db.backup-unfinished"), { recursive: true });
  const after = await open(s);
  after.res.resume();
  await once(after.res, "end");
  await s.stop();

  // Without a main token any local caller could take everything.
  s = await start(dir);
  assert.equal((await exchange(s, "GET", "/v1/backup")).status, 409);
  await s.stop();
  console.log("Backups under load, restored and cut off: ok");
} finally {
  s.child.kill("SIGKILL");
  restored?.child.kill("SIGKILL");
  rmSync(dir, { recursive: true, force: true });
}
