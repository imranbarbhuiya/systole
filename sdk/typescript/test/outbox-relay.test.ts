import assert from "node:assert/strict";
import { test } from "node:test";
import { Client } from "pg";
import { Systole, SystoleError } from "../src/index.ts";
import { Outbox, type RunSql } from "../src/outbox.ts";
import { Network, newQueue, sleep, until, work } from "./harness.ts";
import { RelayProcess, Server, database, empty, fill, jobsIn, namesIn, newOutbox, numbers, onPool, pool, real, relay, rows, shared, sorted } from "./outbox-harness.ts";

const completed = async (client: Systole, queue: string) => (await client.jobs.list({ queue, state: "completed", limit: 200 })).length;

for (const step of ["claimed", "sent", "deleted", "refusing"]) {
  test(`kill -9 of a relay that hangs at "${step}" loses and repeats nothing`, real, async (t) => {
    const client = shared.client();
    const { outbox, table } = await newOutbox(t);
    const queue = newQueue();
    await fill(table, queue, 20);
    // Its key would be free again after it finished, if it had no window.
    await outbox.add(onPool, { queue, name: "20", uniqueKey: "own", uniqueForMs: 60_000 });
    if (step === "refusing") await fill(table, "", 1);

    const doomed = new RelayProcess(t, table, { hangAt: step });
    await doomed.says(`at ${step}`);
    await doomed.end("SIGKILL");
    assert.equal(doomed.child.signalCode, "SIGKILL");
    assert.equal((await jobsIn(client, queue)).length, step === "claimed" ? 0 : 21);

    // Every job that arrived finishes before anyone sends it again.
    const ran: string[] = [];
    work(t, client, { queues: [queue], handlers: Object.fromEntries(numbers(21).map((name) => [name, () => void ran.push(name)])) });
    const arrived = step === "claimed" ? 0 : 21;
    await until("the jobs that arrived finish", async () => (await completed(client, queue)) === arrived);

    if (step === "sent") {
      await shared.kill();
      await shared.start();
    }
    const heir = new RelayProcess(t, table);
    if (step === "refusing") {
      await until("only the bad row is left", async () => (await rows(table)).every((row) => row.ready_at === null));
      assert.equal((await rows(table)).length, 1);
    } else await empty(table);
    await until("every job finishes", async () => (await completed(client, queue)) === 21);
    await heir.end("SIGTERM");
    assert.deepEqual(sorted(await namesIn(client, queue)), numbers(21));
    assert.deepEqual(sorted(ran), numbers(21));
  });
}

test("two relays share the work and send no job twice", real, async (t) => {
  const { table } = await newOutbox(t);
  const queue = newQueue();
  const relays = [new RelayProcess(t, table, { batchSize: 10 }), new RelayProcess(t, table, { batchSize: 10 })];
  await Promise.all(relays.map((process) => process.says("started")));
  await fill(table, queue, 600);
  await empty(table);
  await Promise.all(relays.map((process) => process.end("SIGTERM")));
  const sent = await Promise.all(relays.map(async (process) => Number((await process.says("total")).split(" ")[1])));
  assert.ok(sent.every((count) => count > 0), `one relay did nothing: ${sent}`);
  assert.equal(sent[0]! + sent[1]!, 600);
  assert.deepEqual(sorted(await namesIn(shared.client(), queue)), numbers(600));
});

test("jobs wait while Systole is down, and arrive in order when it is back", real, async (t) => {
  const server = await new Server().start();
  t.after(() => server.remove());
  const { outbox, table } = await newOutbox(t, server.client());
  const queue = newQueue();
  await fill(table, queue, 100);
  const { problems } = relay(t, outbox, { batchSize: 50 });
  await empty(table);

  await server.kill();
  await fill(table, queue, 200, 100);
  await until("the relay notices", () => problems.length >= 3);
  assert.equal((await rows(table)).length, 200);
  assert.ok(problems.every(({ error, row }) => row === undefined && error instanceof SystoleError && error.code === "network"));

  await server.start();
  await empty(table);
  assert.deepEqual(await namesIn(server.client(), queue), numbers(300));
});

test("a lost answer does not add a job twice, even one that has finished", real, async (t) => {
  const network = new Network();
  const { outbox, table } = await newOutbox(t, shared.client(network));
  const client = shared.client();
  const queue = newQueue();
  let lost = 0;
  network.fault = () => {
    if (lost === 3) return undefined;
    lost++;
    return "unanswered";
  };
  await outbox.add(onPool, { queue, name: "plain" });
  await outbox.add(onPool, { queue, name: "own key", uniqueKey: "own", uniqueForMs: 60_000 });
  await outbox.add(onPool, { queue, name: "delayed", delayMs: 1 });
  const ran: string[] = [];
  const handlers = Object.fromEntries(["plain", "own key", "delayed"].map((name) => [name, () => void ran.push(name)]));
  work(t, client, { queues: [queue], handlers });
  const { problems } = relay(t, outbox);
  await empty(table);
  await until("all finish", async () => (await client.queues.get(queue)).counts.completed === 3);
  assert.equal(problems.length, 3);
  assert.ok(network.sent.length > 3);
  assert.deepEqual(ran.toSorted(), ["delayed", "own key", "plain"]);
  assert.equal((await jobsIn(client, queue)).length, 3);
});

test("a failed statement does not stop the relay or add a job twice", real, async (t) => {
  const client = shared.client();
  const { outbox, table } = await newOutbox(t);
  const queue = newQueue();
  await fill(table, queue, 5);
  const failing = new Set(["WITH", "DELETE"]);
  const run: RunSql = async (sql, params) => {
    if (failing.delete(sql.split(" ")[0]!)) throw new Error("connection lost");
    return pool.query(sql, params);
  };
  const { problems } = relay(t, outbox, { run, leaseMs: 1_000 });
  await empty(table);
  assert.equal(problems.length, 2);
  assert.deepEqual(await namesIn(client, queue), numbers(5));
});

test("after its window, a job whose answer was lost is added again", real, async (t) => {
  const network = new Network();
  const { outbox, table } = await newOutbox(t, shared.client(network));
  const queue = newQueue();
  network.fault = () => (network.sent.length === 1 ? "unanswered" : undefined);
  await outbox.add(onPool, { queue });
  await pool.query(`UPDATE ${table} SET unique_for_ms = 1`);
  relay(t, outbox);
  await empty(table);
  assert.equal((await jobsIn(shared.client(), queue)).length, 2);
});

test("bad rows stay in the table with their error, and the rest go on", real, async (t) => {
  const { outbox, table } = await newOutbox(t);
  const queue = newQueue();
  await fill(table, queue, 10);
  const bad = {
    priority: JSON.stringify({ queue, name: "fixed", priority: 101 }),
    large: JSON.stringify({ queue, payload: "x".repeat(1024 * 1024) }),
    huge: JSON.stringify({ queue, payload: "x".repeat(1024 * 1024 + 64 * 1024) }),
    text: "not JSON",
    two: `{"queue":"${queue}"},{"queue":"${queue}"}`,
  };
  for (const job of Object.values(bad)) await pool.query(`INSERT INTO ${table} (job, unique_key, unique_for_ms) VALUES ($1, gen_random_uuid(), 1000)`, [job]);
  await fill(table, queue, 10, 10);
  const { problems } = relay(t, outbox);
  await until("only the bad rows are left", async () => (await rows(table)).filter((row) => row.ready_at !== null).length === 0);
  assert.deepEqual(await namesIn(shared.client(), queue), numbers(20));

  const left = await rows(table);
  assert.equal(left.length, 5);
  assert.ok(problems.every(({ row }) => row?.refused));
  assert.ok(problems.some(({ error }) => error instanceof SystoleError && error.code === "invalid"));
  assert.match(left[0]!.error!, /priority must be -100 to 100/);
  assert.match(left[1]!.error!, /payload must be at most 1 MiB/);
  assert.match(left[2]!.error!, /at most 1114112 bytes/);
  assert.match(left[3]!.error!, /JSON/);
  assert.match(left[4]!.error!, /JSON/);
  assert.deepEqual(problems.map(({ row }) => row?.job).toSorted(), Object.values(bad).toSorted());

  // What the README says to do with one.
  await pool.query(`UPDATE ${table} SET job = replace(job, '"priority":101', '"priority":100') WHERE id = $1`, [left[0]!.id]);
  await pool.query(`UPDATE ${table} SET ready_at = now(), error = NULL WHERE id = $1`, [left[0]!.id]);
  await until("the repaired row is sent", async () => (await rows(table)).length === 4);
  assert.equal((await jobsIn(shared.client(), queue)).at(-1)?.name, "fixed");
});

test("a proxy with a small size limit does not stop the relay", real, async (t) => {
  // Stands in for a proxy: anything above 1,000 bytes gets its own error page.
  const client = new Systole({
    url: shared.url,
    token: "",
    fetch: async (address, init) => (String(init.body).length > 1_000 ? new Response("<h1>413</h1>", { status: 413 }) : fetch(address, init)),
  });
  const { outbox, table } = await newOutbox(t, client);
  const queue = newQueue();
  await fill(table, queue, 20);
  await outbox.add(onPool, { queue, payload: "x".repeat(1_000) });
  relay(t, outbox);
  await until("only the large row is left", async () => (await rows(table)).filter((row) => row.ready_at !== null).length === 0);
  assert.equal((await rows(table)).length, 1);
  assert.deepEqual(await namesIn(shared.client(), queue), numbers(20));
});

test("a job that a firewall turns away does not hold up the rest", real, async (t) => {
  const client = new Systole({
    url: shared.url,
    token: "",
    fetch: async (address, init) => (String(init.body).includes("DROP TABLE") ? new Response("<h1>403</h1>", { status: 403 }) : fetch(address, init)),
  });
  const { outbox, table } = await newOutbox(t, client);
  const queue = newQueue();
  await fill(table, queue, 5);
  await outbox.add(onPool, { queue, payload: "DROP TABLE" });
  await fill(table, queue, 200, 5);
  const { problems } = relay(t, outbox);
  await until("only that row is left", async () => (await rows(table)).length === 1);
  assert.deepEqual(await namesIn(shared.client(), queue), numbers(205));
  const [held] = await rows(table);
  assert.ok(held!.ready_at! > new Date(Date.now() + 30_000) && held!.error === null);
  const about = problems.filter(({ row }) => row !== undefined);
  assert.equal(about.length, 1);
  assert.deepEqual([about[0]!.row!.id, about[0]!.row!.refused], [held!.id, false]);
  assert.ok(about[0]!.error instanceof SystoleError && about[0]!.error.status === 403);
});

test("a statement that never ends does not keep stop() from returning", async () => {
  const problems: unknown[] = [];
  const stuck = new Outbox(new Systole()).relay({ run: () => new Promise(() => {}), onError: (error) => problems.push(error) }).start();
  await stuck.stop({ timeoutMs: 50 });
  assert.match(String(problems), /did not stop in time/);
});

test("a wrong token fails no job", real, async (t) => {
  let blocked = true;
  const client = new Systole({
    url: shared.url,
    token: "",
    fetch: async (address, init) => (blocked ? Response.json({ error: { code: "unauthorized", message: "no" } }, { status: 401 }) : fetch(address, init)),
  });
  const { outbox, table } = await newOutbox(t, client);
  const queue = newQueue();
  await fill(table, queue, 5);
  const { problems } = relay(t, outbox);
  await until("it is reported", () => problems.length >= 2);
  assert.ok((await rows(table)).every((row) => row.ready_at !== null));
  blocked = false;
  await empty(table);
  assert.deepEqual(await namesIn(shared.client(), queue), numbers(5));
});

test("10,000 waiting jobs arrive once and in order", real, async (t) => {
  const { outbox, table } = await newOutbox(t);
  const queue = newQueue();
  await fill(table, queue, 10_000);
  let plan = "";
  const run: RunSql = async (sql, params) => {
    if (plan === "") plan = (await pool.query(`EXPLAIN ${sql}`, params)).rows.map((row) => row["QUERY PLAN"]).join("\n");
    return pool.query(sql, params);
  };
  const { problems } = relay(t, outbox, { run });
  await empty(table);
  // Reading and sorting all of them for every batch would get slower with each waiting job.
  assert.match(plan, /LockRows.*\n\s*->\s+Index Scan using \S+_waiting/);
  assert.deepEqual(await namesIn(shared.client(), queue), numbers(10_000));
  assert.deepEqual(problems, []);
});

test("a notification wakes an idle relay, which else runs one statement per poll", real, async (t) => {
  let statements = 0;
  const run: RunSql = (sql, params) => {
    statements++;
    return pool.query(sql, params);
  };
  const { outbox, table } = await newOutbox(t, shared.client(), { notify: true });
  const { relay: idle } = relay(t, outbox, { run, pollIntervalMs: 3_600_000 });
  const listener = new Client(database);
  await listener.connect();
  t.after(() => listener.end());
  listener.on("notification", () => idle.wake());
  await listener.query("LISTEN systole_outbox");
  await sleep(500);
  assert.equal(statements, 1);
  for (let round = 0; round < 3; round++) {
    await outbox.add(onPool, { queue: newQueue() });
    await empty(table, 5_000);
  }

  const { outbox: other } = await newOutbox(t);
  statements = 0;
  relay(t, other, { run, pollIntervalMs: 200 });
  await sleep(1_100);
  assert.ok(statements >= 2 && statements <= 6, `${statements} statements`);
});

test("stop finishes the batch that is on its way and leaves the rest free", real, async (t) => {
  const network = new Network();
  const { outbox, table } = await newOutbox(t, shared.client(network));
  const queue = newQueue();
  await fill(table, queue, 100);
  let answer = () => {};
  network.fault = () => new Promise((resolve) => (answer = resolve));
  const { relay: started } = relay(t, outbox, { batchSize: 10 });
  await until("a batch is sent", () => network.sent.length === 1);
  const stopped = started.stop();
  await sleep(50);
  answer();
  await stopped;
  const left = await rows(table);
  assert.equal(left.length, 90);
  assert.ok(left.every((row) => row.ready_at !== null && row.ready_at <= new Date(Date.now() + 1_000)));
  assert.deepEqual(await namesIn(shared.client(), queue), numbers(10));
  assert.throws(() => started.start(), /can't start again/);
});
