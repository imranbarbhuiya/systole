// Tokens of apps against the real server: every route with a token for another queue.
//   node apps/systole/tests/tokens.mjs ./systole
import assert from "node:assert/strict";
import { spawnSync } from "node:child_process";
import { mkdtemp, readFile, rm } from "node:fs/promises";
import { request } from "node:http";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { setTimeout as sleep } from "node:timers/promises";
import { binary, eventually, exchange, start } from "./server.mjs";

const main = "main-secret";
const everything = ["enqueue", "work", "read", "manage", "metrics"];
const every = { every_ms: 3_600_000 };
const missing = "999999";

const source = await readFile(new URL("../routes.blood", import.meta.url), "utf8");
const table = [...source.matchAll(/Route \{ method: \.(\w+), path: "([^"]+)", id: (\w+), need: [^}]+ \}/g)]
  .map(([, method, path, id]) => ({ method: method.toUpperCase(), path, id }));
const declared = Number(source.match(/ROUTES: \[Route; (\d+)\]/)[1]);
assert.equal(table.length, declared, "this test can't read the whole route table");
// Written out again, so that a wrong entry in the table fails.
const takes = {
  nothing: ["ROOT", "HEALTH"],
  "any token": ["READY", "MCP"],
  "the main token": ["TOKENS", "PUT_TOKEN", "DELETE_TOKEN", "BACKUP", "ALERTS", "PUT_ALERT", "DELETE_ALERT", "TEST_ALERT"],
  enqueue: ["ENQUEUE", "BATCH"],
  work: ["EVENTS", "CLAIM", "NEXT", "COMPLETE", "COMPLETE_MANY", "FAIL_JOB", "HEARTBEAT", "SAVE_STEP", "WAIT"],
  read: ["EVENTS", "JOBS", "JOB", "QUEUES", "QUEUE", "SCHEDULES"],
  manage: ["CANCEL", "RETRY", "RUN", "SETTLE", "REDACT", "CANCEL_KEY", "RUN_KEY", "SIGNAL", "PATCH_QUEUE", "PUT_SCHEDULE", "DELETE_SCHEDULE"],
  "manage and enqueue": ["RUN_SCHEDULE"],
  metrics: ["METRICS"],
};

const dir = await mkdtemp(join(tmpdir(), "systole-tokens-"));
let s = await start(dir, main);
const as = token => ({ url: s.url, headers: token ? { Authorization: "Bearer " + token } : {} });
const call = async (token, method, path, body) => {
  const r = await exchange(as(token), method, path, body);
  return { status: r.status, text: r.body, json: r.headers["content-type"]?.startsWith("application/json") ? JSON.parse(r.body) : null };
};
const ok = async (...args) => {
  const r = await call(...args);
  assert.ok(r.status < 300, args.slice(1).join(" ") + " " + r.status + " " + r.text);
  return r.json;
};
const add = async (name, queues, access, extra = {}) => (await ok(main, "PUT", "/v1/tokens/" + name, { queues, access, ...extra })).token;
const code = r => r.json?.error?.code;
const tool = async (token, name, args = {}) =>
  (await ok(token, "POST", "/mcp", { jsonrpc: "2.0", id: 1, method: "tools/call", params: { name, arguments: args } }));

/// An event stream, with everything that came over it so far.
function listen(token, query = "") {
  return new Promise((resolve, reject) => {
    const stream = { text: "", closed: false, status: 0 };
    const req = request(s.url + "/v1/events" + query, { headers: as(token).headers }, res => {
      stream.status = res.statusCode;
      stream.stop = () => req.destroy();
      res.on("data", chunk => { stream.text += chunk; });
      res.on("close", () => { stream.closed = true; });
      res.on("error", () => {});
      resolve(stream);
    });
    req.on("error", err => stream.status ? undefined : reject(err));
    req.end();
  });
}

try {
  // What belongs to somebody else. Its name must never turn up in an answer to the other token.
  const secret = "theirs";
  const ids = {};
  for (const state of ["active", "held", "ready", "scheduled"]) {
    const job = { queue: secret, name: secret, payload: { secret }, on_lost: "hold", unique_key: "key-" + state, ...(state === "scheduled" ? { delay_ms: 3_600_000 } : {}) };
    ids[state] = (await ok(main, "POST", "/v1/jobs", job)).id;
    if (state === "active" || state === "held") {
      const { jobs: [c] } = await ok(main, "POST", "/v1/claim", { queues: [secret], lease_ms: 600_000 });
      assert.equal(c.id, ids[state]);
      if (state === "held") await ok(main, "POST", `/v1/jobs/${c.id}/fail`, { lease: c.lease, error: secret, hold: true });
    }
  }
  await ok(main, "PUT", "/v1/schedules/" + secret, { ...every, job: { queue: secret } });

  const other = await add("other", ["mine", "mine-*"], everything);
  const mine = (await ok(other, "POST", "/v1/jobs", { queue: "mine" })).id;
  const before = JSON.stringify([await ok(main, "GET", "/v1/jobs"), await ok(main, "GET", "/v1/schedules")]);

  /// Asks for a job of the other queue in every state, and for one that never was. The answers must
  /// be the same.
  async function hidden(method, path, body = () => undefined, status = 404) {
    const none = await call(other, method, path(missing), body(missing));
    assert.equal(none.status, status);
    for (const id of Object.values(ids)) {
      const r = await call(other, method, path(id), body(id));
      assert.deepEqual([r.status, r.text], [none.status, none.text], method + " " + path(id));
    }
    return none;
  }
  async function forbidden(method, path, body, token = other) {
    const r = await call(token, method, path, body);
    assert.deepEqual([r.status, code(r)], [403, "forbidden"], method + " " + path + " " + r.text);
    return r;
  }
  /// The same refusal for a queue that exists and one that doesn't.
  async function unnamed(method, path, body = () => undefined) {
    const said = [];
    for (const queue of [secret, "nowhere"]) {
      const r = await forbidden(method, path(queue), body(queue));
      said.push(r.text.replaceAll(queue, "?"));
    }
    assert.equal(said[0], said[1]);
  }
  const lease = id => ({ lease: id + ".1" });

  const cases = {
    ROOT: async () => assert.equal((await call("", "GET", "/")).status, 200),
    HEALTH: async () => assert.equal((await call("", "GET", "/healthz")).status, 200),
    READY: async () => assert.deepEqual(await ok(other, "GET", "/readyz"), { ok: true }),
    // They cover all queues, and the documentation says so.
    METRICS: async () => assert.equal((await call(other, "GET", "/metrics")).status, 200),
    EVENTS: async () => {
      await forbidden("GET", "/v1/events?queues=mine," + secret);
      const [all, some] = [await listen(other, "?jobs=true"), await listen(other, "?queues=mine-1&jobs=true")];
      const theirs = await listen(main, "?jobs=true");
      const { id } = await ok(main, "POST", "/v1/jobs", { queue: secret });
      await ok(main, "POST", `/v1/jobs/${id}/cancel`);
      // More changes than one commit lists.
      await ok(main, "POST", "/v1/jobs/batch", { jobs: Array.from({ length: 100 }, () => ({ queue: "third" })) });
      await eventually(() => theirs.text.includes("event: refresh") && theirs.text.includes("event: cancelled"));
      const own = (await ok(other, "POST", "/v1/jobs", { queue: "mine-1" })).id;
      await eventually(() => all.text.includes(`"id":"${own}"`) && some.text.includes(`"id":"${own}"`));
      for (const stream of [all, some]) {
        assert.doesNotMatch(stream.text, /refresh|theirs|third/);
        assert.equal(stream.text.match(/event: /g).length, 2, stream.text);
        stream.stop();
      }
      theirs.stop();
      await ok(main, "POST", `/v1/jobs/${own}/cancel`);
    },
    ENQUEUE: async () => {
      await unnamed("POST", () => "/v1/jobs", queue => ({ queue }));
      await unnamed("POST", () => "/v1/jobs", queue => ({ queue, unique_key: "key-ready", on_duplicate: "replace" }));
      const none = await call(other, "POST", "/v1/jobs", { queue: "mine", after: { jobs: [missing] } });
      for (const id of Object.values(ids)) {
        const r = await call(other, "POST", "/v1/jobs", { queue: "mine", after: { jobs: [id] } });
        assert.deepEqual([r.status, r.text], [400, none.text.replaceAll(missing, id)]);
      }
    },
    BATCH: async () => {
      await unnamed("POST", () => "/v1/jobs/batch", queue => ({ jobs: [{ queue: "mine" }, { queue }] }));
      await unnamed("POST", () => "/v1/jobs/batch", queue => ({ jobs: [{ queue: "mine" }], then: { job: { queue } } }));
      await unnamed("POST", () => "/v1/jobs/batch", queue => ({ jobs: [{ queue }], then: { job: { queue: "mine" } } }));
    },
    JOBS: async () => {
      for (const query of ["", "?limit=200", "?state=ready", "?state=held", "?name=" + secret, "?before=" + missing]) {
        const { jobs } = await ok(other, "GET", "/v1/jobs" + query);
        for (const j of jobs) assert.match(j.queue, /^mine/);
      }
      assert.ok((await ok(other, "GET", "/v1/jobs")).jobs.some(j => j.id === mine));
      for (const query of ["", "&unique_key=key-active", "&group=g"]) await unnamed("GET", q => `/v1/jobs?queue=${q}${query}`);
    },
    JOB: () => hidden("GET", id => "/v1/jobs/" + id),
    CANCEL: () => hidden("POST", id => `/v1/jobs/${id}/cancel`),
    RETRY: () => hidden("POST", id => `/v1/jobs/${id}/retry`),
    RUN: () => hidden("POST", id => `/v1/jobs/${id}/run`),
    SETTLE: () => hidden("POST", id => `/v1/jobs/${id}/settle`),
    REDACT: () => hidden("POST", id => `/v1/jobs/${id}/redact`),
    CANCEL_KEY: () => unnamed("POST", () => "/v1/jobs/cancel", queue => ({ queue, unique_key: "key-ready" })),
    RUN_KEY: () => unnamed("POST", () => "/v1/jobs/run", queue => ({ queue, unique_key: "key-scheduled" })),
    NEXT: () => unnamed("POST", () => "/v1/next", queue => ({ queues: ["mine", queue] })),
    CLAIM: () => unnamed("POST", () => "/v1/claim", queue => ({ queues: ["mine", queue] })),
    COMPLETE: () => hidden("POST", id => `/v1/jobs/${id}/complete`, lease),
    COMPLETE_MANY: async () => {
      const r = await hidden("POST", () => "/v1/complete", id => ({ jobs: [{ id, ...lease(id) }] }), 200);
      assert.equal(r.json.results[0].error.code, "not_found");
    },
    FAIL_JOB: () => hidden("POST", id => `/v1/jobs/${id}/fail`, id => ({ ...lease(id), error: "x" })),
    HEARTBEAT: () => hidden("POST", id => `/v1/jobs/${id}/heartbeat`, lease),
    SAVE_STEP: () => hidden("PUT", id => `/v1/jobs/${id}/steps/a`, id => ({ ...lease(id), result: 1 })),
    WAIT: () => hidden("POST", id => `/v1/jobs/${id}/wait`, id => ({ ...lease(id), timeout_ms: 5 })),
    SIGNAL: () => hidden("POST", id => `/v1/jobs/${id}/signals/go`, () => "1"),
    QUEUES: async () => {
      const { queues } = await ok(other, "GET", "/v1/queues");
      assert.ok(queues.length > 0 && queues.every(q => q.name.startsWith("mine")));
    },
    QUEUE: async () => {
      await unnamed("GET", queue => "/v1/queues/" + queue);
      // The address can hold a secret.
      await ok(main, "PUT", "/v1/queues/mine-push", { paused: true, push: { url: "http://127.0.0.1:9/hook?key=1", secret: "whsec_YWJj" } });
      assert.equal((await ok(other, "GET", "/v1/queues/mine-push")).push, null);
      assert.equal((await ok(main, "GET", "/v1/queues/mine-push")).push.url, "http://127.0.0.1:9/hook?key=1");
      assert.ok((await ok(other, "GET", "/v1/queues")).queues.every(q => q.push === null));
    },
    PATCH_QUEUE: async () => {
      await unnamed("PUT", queue => "/v1/queues/" + queue, () => ({ paused: true }));
      for (const push of [null, { url: "http://127.0.0.1:9/", secret: "whsec_YWJj" }]) await forbidden("PUT", "/v1/queues/mine", { push });
    },
    SCHEDULES: async () => assert.deepEqual(await ok(other, "GET", "/v1/schedules"), { schedules: [] }),
    PUT_SCHEDULE: async () => {
      await unnamed("PUT", () => "/v1/schedules/new", queue => ({ ...every, job: { queue } }));
      const r = await call(other, "PUT", "/v1/schedules/" + secret, { ...every, job: { queue: "mine" } });
      assert.deepEqual([r.status, code(r)], [409, "conflict"]);
    },
    DELETE_SCHEDULE: async () => {
      for (const name of [secret, "nowhere"]) assert.equal((await call(other, "DELETE", "/v1/schedules/" + name)).status, 404);
    },
    RUN_SCHEDULE: async () => {
      for (const name of [secret, "nowhere"]) assert.equal((await call(other, "POST", `/v1/schedules/${name}/run`)).status, 404);
    },
    MCP: async () => {
      const failing = async (name, args) => {
        const { result } = await tool(other, name, args);
        assert.equal(result.isError, true, name);
        return result.content[0].text;
      };
      for (const name of ["get_job", "retry_job", "cancel_job", "run_job", "settle_job", "redact_job"]) {
        for (const id of [...Object.values(ids), missing]) assert.match(await failing(name, { id }), /not_found/);
      }
      for (const id of [ids.active, missing]) assert.match(await failing("send_signal", { id, name: "go", payload: 1 }), /not_found/);
      for (const name of ["enqueue_job", "pause_queue", "resume_queue", "list_jobs"]) assert.match(await failing(name, { queue: secret }), /forbidden/);
      assert.match(await failing("enqueue_job", { queue: "mine", after: { jobs: [ids.ready] } }), /invalid/);
      assert.match(await failing("run_schedule", { name: secret }), /not_found/);
      for (const name of ["list_queues", "list_jobs", "list_schedules"]) {
        const { result } = await tool(other, name);
        assert.ok(!result.isError && !result.content[0].text.includes(secret), name);
      }
      // Nothing is left out here.
      const { result: { tools } } = await ok(other, "POST", "/mcp", { jsonrpc: "2.0", id: 1, method: "tools/list" });
      assert.equal(tools.length, 14);
    },
    TOKENS: () => forbidden("GET", "/v1/tokens"),
    PUT_TOKEN: async () => {
      for (const name of ["other", "new"]) await forbidden("PUT", "/v1/tokens/" + name, { queues: ["*"], access: everything });
    },
    DELETE_TOKEN: async () => {
      for (const name of ["other", "nobody"]) await forbidden("DELETE", "/v1/tokens/" + name);
    },
    BACKUP: () => forbidden("GET", "/v1/backup"),
    ALERTS: () => forbidden("GET", "/v1/alerts"),
    PUT_ALERT: () => forbidden("PUT", "/v1/alerts/new", { url: "http://127.0.0.1:9/", format: "slack" }),
    DELETE_ALERT: () => forbidden("DELETE", "/v1/alerts/new"),
    TEST_ALERT: () => forbidden("POST", "/v1/alerts/new/test"),
  };

  const narrow = {};
  for (const right of everything) narrow[right] = await add("only-" + right, ["mine"], [right]);
  for (const route of table) {
    assert.ok(cases[route.id], `route ${route.id} has no case here: say what a token for another queue gets`);
    await cases[route.id]();
    assert.ok(Object.values(takes).flat().includes(route.id), `say what ${route.id} takes`);
    const path = route.path.replace("{id}", missing).replace("{q}", "mine").replace("{name}", "none").replace("{key}", "k");
    const bare = token => call(token, route.method, path, route.method === "GET" || route.method === "DELETE" ? undefined : {});
    if (takes.nothing.includes(route.id)) continue;
    for (const wrong of ["", "wrong", "systole_" + "0".repeat(64)]) assert.equal((await bare(wrong)).status, 401, route.id);
    if (takes["any token"].includes(route.id)) {
      for (const right of everything) assert.notEqual((await bare(narrow[right])).status, 403, route.id);
      continue;
    }
    for (const right of everything) {
      const allowed = takes[right].includes(route.id);
      if (allowed && route.id === "EVENTS") {
        const stream = await listen(narrow[right]);
        assert.equal(stream.status, 200);
        stream.stop();
      } else assert.equal((await bare(narrow[right])).status === 403, !allowed, route.id + " with " + right);
    }
  }
  // A schedule adds jobs, and `manage` alone can't.
  await forbidden("PUT", "/v1/schedules/own", { ...every, job: { queue: "mine" } }, narrow.manage);
  const planner = await add("planner", ["mine"], ["enqueue", "manage"]);
  await ok(planner, "PUT", "/v1/schedules/own", { ...every, job: { queue: "mine" } });
  await forbidden("POST", "/v1/schedules/own/run", undefined, narrow.manage);
  await ok(planner, "POST", "/v1/schedules/own/run");
  const runs = async token => JSON.stringify(await tool(token, "run_schedule", { name: "own" }));
  assert.match(await runs(narrow.manage), /no right/);
  assert.doesNotMatch(await runs(planner), /isError":true|"error"/);
  await ok(narrow.manage, "DELETE", "/v1/schedules/own");
  await ok(main, "DELETE", "/v1/tokens/planner");

  // Names of every script, and as many as fit.
  const far = await add("far", ["café", "日本*", ...Array.from({ length: 98 }, (_, i) => "far-" + i)], ["read"]);
  const { id: coffee } = await ok(main, "POST", "/v1/jobs", { queue: "café" });
  assert.deepEqual((await ok(far, "GET", "/v1/jobs")).jobs.map(j => j.id), [coffee]);
  await ok(main, "POST", `/v1/jobs/${coffee}/cancel`);
  await ok(main, "DELETE", "/v1/tokens/far");
  for (const token of [main, other]) assert.equal((await call(token, "GET", "/v1/nothing")).status, 404);
  assert.equal((await call("", "GET", "/v1/nothing")).status, 401);
  const jobs = await ok(main, "GET", "/v1/jobs?queue=" + secret);
  assert.equal(JSON.stringify([{ jobs: JSON.parse(before.slice(1, before.indexOf("]}") + 2)).jobs.filter(j => j.queue === secret) }]),
    JSON.stringify([{ jobs: jobs.jobs.filter(j => Object.values(ids).includes(j.id)) }]), "a refused request changed a job");

  // `work` alone hears of ready jobs, but not of every change.
  assert.equal((await call(narrow.work, "GET", "/v1/events?jobs=true")).status, 403);
  // `after` takes a right to read what it waits for.
  for (const [body, path] of [[{ queue: "mine", after: { jobs: [mine] } }, "/v1/jobs"], [{ jobs: [{ queue: "mine" }], then: { job: { queue: "mine" } } }, "/v1/jobs/batch"]]) {
    await forbidden("POST", path, body, narrow.enqueue);
  }
  assert.equal((await ok(narrow.enqueue, "POST", "/mcp", { jsonrpc: "2.0", id: 1, method: "tools/list" })).result.tools.length, 1);
  assert.equal((await tool(narrow.enqueue, "list_jobs")).result.isError, true);

  // A job that waits for one of another queue doesn't say so.
  const both = (await ok(main, "POST", "/v1/jobs", { queue: "mine-2", after: { jobs: [ids.active, mine] } })).id;
  assert.deepEqual((await ok(other, "GET", "/v1/jobs/" + both)).after, [{ id: mine, state: "ready", waiting: true }]);
  assert.equal((await ok(main, "GET", "/v1/jobs/" + both)).after.length, 2);

  // Changes count with the next request, and streams close.
  const open = [await listen(other), await listen(other, "?jobs=true"), await listen(narrow.read), await listen(main)];
  assert.equal(await add("other", ["mine"], ["read"]), null);
  await forbidden("POST", "/v1/jobs", { queue: "mine" });
  await forbidden("GET", "/v1/queues/mine-1");
  await ok(other, "GET", "/v1/queues/mine");
  await eventually(() => open[0].closed && open[1].closed);
  assert.ok(!open[2].closed && !open[3].closed);
  // Saying the same again disturbs nobody.
  const calm = await listen(other);
  await add("other", ["mine"], ["read"]);
  await sleep(300);
  assert.ok(!calm.closed);
  const renewed = await add("other", ["mine"], ["read"], { renew: true });
  assert.match(renewed, /^systole_[0-9a-f]{64}$/);
  assert.notEqual(renewed, other);
  assert.equal((await call(other, "GET", "/v1/jobs")).status, 401);
  await ok(renewed, "GET", "/v1/jobs");
  await eventually(() => calm.closed);
  const last = await listen(renewed);
  await ok(main, "DELETE", "/v1/tokens/other");
  assert.equal((await call(renewed, "GET", "/v1/jobs")).status, 401);
  await eventually(() => last.closed);
  assert.equal((await call(main, "DELETE", "/v1/tokens/other")).status, 404);
  for (const stream of open.slice(2)) stream.stop();

  // The list and the file say nothing that opens a door.
  const { tokens } = await ok(main, "GET", "/v1/tokens");
  assert.deepEqual(tokens.map(t => t.name), everything.map(r => "only-" + r).sort());
  assert.deepEqual(Object.keys(tokens[0]).sort(), ["access", "created_at", "name", "queues"]);
  for (const file of ["systole.db", "systole.db-wal"]) {
    const bytes = await readFile(join(dir, file));
    for (const token of [other, renewed, ...Object.values(narrow)]) assert.equal(bytes.indexOf(token.slice(8)), -1, file);
  }
  for (const body of [{ queues: ["a*b"], access: ["read"] }, { queues: [], access: ["read"] }, { queues: ["a"], access: [] }, { queues: ["a"], access: ["all"] }, { queues: ["a"] }]) {
    assert.equal((await call(main, "PUT", "/v1/tokens/bad", body)).status, 400, JSON.stringify(body));
  }

  // They outlive the server.
  await s.stop();
  s = await start(dir, main);
  await ok(narrow.read, "GET", "/v1/queues/mine");

  const cli = (token, ...args) => spawnSync(binary, args, { env: { ...process.env, SYSTOLE_URL: s.url, SYSTOLE_TOKEN: token }, encoding: "utf8" });
  const made = cli(main, "token", "add", "bill ing", "--queue", "mail", "--queue", "billing-*", "--access", "enqueue,read");
  assert.equal(made.status, 0, made.stderr);
  const fresh = JSON.parse(made.stdout).token;
  assert.equal(cli(fresh, "enqueue", "billing-eu").status, 0);
  assert.match(cli(fresh, "enqueue", "other").stderr, /403/);
  assert.match(cli(fresh, "token", "list").stderr, /403/);
  assert.match(cli(main, "token", "list").stdout, /"name":"bill ing","queues":\["mail","billing-\*"\],"access":\["enqueue","read"\]/);
  assert.notEqual(JSON.parse(cli(main, "token", "add", "bill ing", "--queue", "mail", "--access", "read", "--renew").stdout).token, null);
  assert.equal(cli(main, "token", "remove", "bill ing").status, 0);
  assert.match(cli(main, "token", "remove", "bill ing").stderr, /404/);
  await s.stop();

  for (const bad of [main + "\n", " ", "a b"]) {
    const r = spawnSync(binary, ["serve", "--addr", "127.0.0.1:0", "--data", join(dir, "never.db")], { env: { ...process.env, SYSTOLE_TOKEN: bad }, encoding: "utf8", timeout: 10_000 });
    assert.equal(r.status, 1);
    assert.match(r.stderr, /SYSTOLE_TOKEN has a space/);
  }

  // Without SYSTOLE_TOKEN every local caller is let in, so a token would only pretend to limit one.
  s = await start(dir);
  for (const [method, path, body] of [["GET", "/v1/tokens"], ["PUT", "/v1/tokens/a", { queues: ["a"], access: ["read"] }], ["DELETE", "/v1/tokens/only-read"]]) {
    const r = await call("", method, path, body);
    assert.deepEqual([r.status, code(r)], [409, "conflict"]);
  }
  await s.stop();
  console.log(`${table.length} routes checked with a token for another queue`);
} finally {
  s.child.kill("SIGKILL");
  await rm(dir, { recursive: true, force: true });
}
