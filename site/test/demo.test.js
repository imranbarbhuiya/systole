// The demo must answer like a server. `answers.json` is what Systole itself said to the calls below.
// Record it again after a change to the API: SYSTOLE_BIN=path/to/systole bun test demo
import { expect, test } from "bun:test";
import { mkdtempSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { createHash } from "node:crypto";
import { api, options, Refusal } from "../../apps/systole/web/mock-core.mjs";

const file = join(import.meta.dirname, "answers.json"), bin = process.env.SYSTOLE_BIN;

// Everything the dashboard can ask for, and what a worker does in between.
const calls = [
  ["GET", "/v1/queues"], ["GET", "/v1/schedules"], ["GET", "/v1/jobs"],
  ["POST", "/v1/jobs", { queue: "mail", payload: null }],
  ["POST", "/v1/jobs", { queue: "mail", payload: { to: "ada" }, name: "welcome", group: "eu", priority: 5, max_attempts: 1, unique_key: "k", on_lost: "hold" }],
  ["POST", "/v1/jobs", { queue: "mail", payload: 1, unique_key: "k" }],
  ["POST", "/v1/jobs", { queue: "mail", payload: [], delay_ms: 3600000 }],
  ["POST", "/v1/jobs", { queue: "" }], ["POST", "/v1/jobs", { queue: "mail", nope: 1 }], ["POST", "/v1/jobs", { queue: "mail", priority: 101 }],
  ["GET", "/v1/jobs?queue=mail&limit=10"], ["GET", "/v1/jobs?state=scheduled"], ["GET", "/v1/jobs?state=ready"], ["GET", "/v1/jobs?name=welcome"], ["GET", "/v1/jobs?before=2"], ["GET", "/v1/jobs?state=odd"],
  ["GET", "/v1/jobs/2"], ["GET", "/v1/jobs/99"], ["GET", "/v1/queues/mail"], ["GET", "/v1/queues/none"],
  ["POST", "/v1/jobs/3/run"], ["POST", "/v1/jobs/3/cancel"], ["POST", "/v1/jobs/3/cancel"], ["POST", "/v1/jobs/3/run"], ["GET", "/v1/jobs/3"],
  ["POST", "/v1/claim", { queues: ["mail"], limit: 1, worker: "w" }], ["GET", "/v1/jobs/2"], ["POST", "/v1/jobs/2/retry"], ["POST", "/v1/jobs/2/settle", {}], ["POST", "/v1/jobs/2/redact"],
  ["POST", "/v1/jobs/2/fail", { lease: "2.1", error: "no answer", hold: true }], ["GET", "/v1/jobs/2"], ["GET", "/v1/jobs?state=held"],
  ["POST", "/v1/jobs/2/settle", { result: { receipt: 7 } }], ["GET", "/v1/jobs/2"], ["POST", "/v1/jobs/2/redact"], ["GET", "/v1/jobs/2"], ["POST", "/v1/jobs/2/retry"],
  ["POST", "/v1/claim", { queues: ["mail"], limit: 1, worker: "w" }], ["POST", "/v1/jobs/1/fail", { lease: "1.1", error: "broken", retry: false }], ["GET", "/v1/jobs?state=failed&limit=5"], ["GET", "/v1/jobs/1"],
  ["POST", "/v1/jobs/1/retry"], ["GET", "/v1/jobs/1"],
  ["POST", "/v1/claim", { queues: ["mail"], limit: 1, worker: "w" }], ["PUT", "/v1/jobs/1/steps/one", { lease: "1.2", result: { a: 1 } }], ["POST", "/v1/jobs/1/wait", { lease: "1.2", signal: "approve", timeout_ms: 3600000 }], ["GET", "/v1/jobs/1"],
  ["POST", "/v1/jobs/1/signals/approve", { by: "ada" }], ["GET", "/v1/jobs/1"], ["POST", "/v1/claim", { queues: ["mail"], limit: 1, worker: "w" }], ["POST", "/v1/jobs/1/complete", { lease: "1.3", result: "ok" }], ["GET", "/v1/jobs/1"],
  ["POST", "/v1/jobs/1/retry"], ["GET", "/v1/jobs/1"],
  ["PUT", "/v1/queues/mail", { paused: true }], ["GET", "/v1/queues/mail"], ["POST", "/v1/claim", { queues: ["mail"], limit: 1, worker: "w" }], ["PUT", "/v1/queues/mail", { paused: false }],
  ["PUT", "/v1/queues/mail", { max_active: 2, max_active_per_group: 1, rate_limit: { limit: 5, per_ms: 1000 }, keep_done_ms: 1000000, keep_failed_ms: null, redact_after_ms: null }], ["PUT", "/v1/queues/mail", { max_active: -1 }], ["GET", "/v1/queues"],
  ["POST", "/v1/jobs", { queue: "reports", payload: null, after: { jobs: ["1"] } }], ["GET", "/v1/jobs/4"], ["GET", "/v1/jobs?state=blocked"], ["POST", "/v1/jobs/1/cancel"], ["GET", "/v1/jobs/4"], ["POST", "/v1/jobs/4/cancel"],
  ["PUT", "/v1/schedules/nightly", { cron: "0 3 * * *", timezone: "Europe/Berlin", job: { queue: "reports", name: "nightly" } }], ["PUT", "/v1/schedules/often", { every_ms: 3600000, paused: true, job: { queue: "reports", payload: { a: 1 } } }],
  ["GET", "/v1/schedules"], ["POST", "/v1/schedules/nightly/run"], ["GET", "/v1/schedules"], ["GET", "/v1/jobs/5"], ["POST", "/v1/claim", { queues: ["reports"], limit: 1, worker: "w" }], ["POST", "/v1/jobs/5/heartbeat", { lease: "5.1", progress: 40 }], ["GET", "/v1/jobs/5"], ["POST", "/v1/jobs/5/fail", { lease: "5.1", error: "again" }], ["GET", "/v1/jobs/5"], ["POST", "/v1/jobs/5/run"], ["GET", "/v1/jobs/5"],
  ["PUT", "/v1/queues/reports", { redact_after_ms: 0 }], ["POST", "/v1/claim", { queues: ["reports"], limit: 1, worker: "w" }], ["POST", "/v1/jobs/5/complete", { lease: "5.2", result: 1 }], ["GET", "/v1/jobs/5"], ["POST", "/v1/schedules/none/run"], ["GET", "/v1/queues"],
];

// Times differ from run to run, and the demo words its refusals in its own way.
const same = (v, k) => Array.isArray(v) ? v.map((x) => same(x)) : v && typeof v === "object" ? Object.fromEntries(Object.keys(v).sort().map((k) => [k, same(v[k], k)])) : k === "message" ? "text" : typeof v === "number" && v > 1e12 ? "time" : v;
function differ(a, b, at, out) {
  if (a && b && typeof a === "object" && typeof b === "object") for (const k of new Set([...Object.keys(a), ...Object.keys(b)])) differ(a[k], b[k], `${at} > ${k}`, out);
  else if (a !== b) out.push(`${at}: ${JSON.stringify(a)}, demo ${JSON.stringify(b)}`);
  return out;
}
async function play(ask) {
  const out = [];
  for (const [method, path, body] of calls) { const [status, value] = await ask(method, path, body); out.push({ call: `${method} ${path}${body === undefined ? "" : " " + JSON.stringify(body)}`, status, answer: same(value) }); }
  return out;
}

test.if(!!bin)("record what the server answers", async () => {
  const dir = mkdtempSync(join(tmpdir(), "systole-")), port = 20000 + (process.pid % 20000), base = `http://127.0.0.1:${port}`;
  const server = Bun.spawn([bin, "serve", "--addr", `127.0.0.1:${port}`, "--data", join(dir, "a.db")], { stdout: "ignore", stderr: "ignore" });
  try {
    for (let i = 0; i < 100 && !(await fetch(base + "/readyz").then((r) => r.ok, () => false)); i++) await Bun.sleep(50);
    const said = await play(async (method, path, body) => { const r = await fetch(base + path, { method, body: body === undefined ? undefined : JSON.stringify(body) }); return [r.status, await r.json()]; });
    writeFileSync(file, `[\n${said.map((x) => JSON.stringify(x)).join(",\n")}\n]\n`);
  } finally { server.kill(); await server.exited; rmSync(dir, { recursive: true, force: true }); }
}, 30000);

test("the demo answers like the server", async () => {
  options.empty = true;
  const said = await play(async (method, path, body) => {
    try { const [status, value] = await api(method, new URL(path, "http://demo"), async () => body); return [status || (value.duplicate ? 200 : 201), JSON.parse(JSON.stringify(value))]; }
    catch (e) { if (!(e instanceof Refusal)) throw e; return [e.status, { error: { code: e.code, message: e.message } }]; }
  });
  const real = JSON.parse(readFileSync(file, "utf8"));
  expect(said.length).toBe(real.length);
  const wrong = said.map((x, i) => [real[i], x]).filter(([a, b]) => JSON.stringify(a) !== JSON.stringify(b));
  expect(wrong.flatMap(([a, b]) => differ(a.answer, b.answer, a.call, a.status === b.status ? [] : [`${a.call}: status ${a.status}, demo ${b.status}`]))).toEqual([]);
});

test("the demo page is the dashboard, may run its script, and can't reach any server", () => {
  const dist = join(import.meta.dirname, "../dist"), page = readFileSync(join(dist, "demo.html"), "utf8"), rule = readFileSync(join(dist, "_headers"), "utf8").match(/^\/demo\n(?:  .*\n)+/m)[0];
  for (const tag of ["script", "style"]) expect(rule).toContain(createHash("sha256").update(page.match(new RegExp(`<${tag}>(.*?)</${tag}>`, "s"))[1]).digest("base64"));
  expect(rule).toContain("connect-src 'none'");
  expect(rule).toContain("frame-ancestors 'self'");
  for (const name of ["const ring = {", "function slot(t)", "url(/fonts/anton.woff2)"]) expect(page).toContain(name); // demo.js fills the first two
});
