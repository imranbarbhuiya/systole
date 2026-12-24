import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import { readFile } from "node:fs/promises";
import { test, type TestContext } from "node:test";
import { SpanKind } from "@opentelemetry/api";
import { BasicTracerProvider, InMemorySpanExporter, SimpleSpanProcessor } from "@opentelemetry/sdk-trace-base";
import { drizzle } from "drizzle-orm/node-postgres";
import { sql as drizzleSql } from "drizzle-orm";
import { CompiledQuery, Kysely, PostgresDialect } from "kysely";
import { Pool } from "pg";
import postgres from "postgres";
import { Systole, SystoleError, defineJobs, payload, type StandardSchema } from "../src/index.ts";
import { openTelemetry } from "../src/otel.ts";
import { Outbox, outboxTable, type OutboxJob, type RunSql } from "../src/outbox.ts";
import { newQueue, until } from "./harness.ts";
import { database, empty, jobsIn, namesIn, newOutbox, onPool, pool, real, relay, rows, shared } from "./outbox-harness.ts";

test("the README has the table's SQL", async () => {
  assert.ok((await readFile(new URL("../README.md", import.meta.url), "utf8")).includes(outboxTable()));
});

test("only plain table names are accepted", () => {
  for (const table of ["", "a b", "a;b", "a.b.c", "A", 'a"b', "x".repeat(51)]) assert.throws(() => outboxTable(table), TypeError, table);
  assert.match(outboxTable("app.outbox"), /CREATE TABLE "app"\."outbox" .*CREATE INDEX "outbox_waiting" ON "app"\."outbox" /s);
});

const TRACE = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01";
/** With its quotes 1 MiB, as much as Systole takes. */
const LARGEST = "x".repeat(1024 * 1024 - 2);

const refused: [string, object][] = [
  ["a long queue name", { queue: "q".repeat(201) }],
  ["a long name", { name: "é".repeat(101) }],
  ["an empty name", { name: "" }],
  ["an empty group", { group: "" }],
  ["a control character", { uniqueKey: "a\nb", uniqueForMs: 1 }],
  ["a window without a key", { uniqueForMs: 1 }],
  ["an empty window", { uniqueKey: "a", uniqueForMs: 0 }],
  ["a high priority", { priority: 101 }],
  ["a broken priority", { priority: 0.5 }],
  ["no attempts", { maxAttempts: 0 }],
  ["a negative delay", { delayMs: -1 }],
  ["a delay above ten years", { delayMs: 315_360_000_001 }],
  ["a delay and a time", { delayMs: 1, runAt: 1 }],
  ["a time after 2200", { runAt: 7_258_118_400_001 }],
  ["a negative backoff", { backoff: { baseMs: -1 } }],
  ["a replacement without a key", { onDuplicate: "replace" }],
  ["an unknown onDuplicate", { uniqueKey: "a", uniqueForMs: 60_000, onDuplicate: "merge" }],
  ["an unknown onLost", { onLost: "drop" }],
  ["a wait for nothing", { after: { jobs: [] } }],
  ["a wait for too many", { after: { jobs: Array(1_001).fill("1") } }],
  ["a wait for something else than an id", { after: { jobs: ["order-1"] } }],
  ["an unknown when", { after: { jobs: ["1"], when: "started" } }],
  ["a wait and a delay", { after: { jobs: ["1"] }, delayMs: 1 }],
  ["a malformed traceparent", { traceparent: "00-1-2-3" }],
  ["a large payload", { payload: `${LARGEST}x` }],
];

test("add refuses a bad job before it runs any SQL", async () => {
  const outbox = new Outbox(new Systole());
  const run: RunSql = () => assert.fail("SQL ran");
  for (const [what, options] of refused) await assert.rejects(outbox.add(run, { queue: "q", ...options } as OutboxJob), TypeError, what);
  await assert.rejects(outbox.add(run, { queue: "q", uniqueKey: "a" } as unknown as OutboxJob), /needs uniqueForMs/);
  await assert.rejects(outbox.add(run, { queue: "q", uniqueKey: "a", uniqueForMs: 59_999 }), /uniqueForMs/);
  assert.throws(() => new Outbox(new Systole(), { uniqueForMs: 59_999 }), /uniqueForMs/);
});

test("the server refuses what add refuses", real, async () => {
  const client = shared.client();
  for (const [what, options] of refused) {
    const refusal = (error: unknown) => error instanceof TypeError || (error instanceof SystoleError && ["invalid", "too_large"].includes(error.code));
    await assert.rejects(client.enqueue({ queue: "q", ...options }), refusal, what);
  }
});

test("add checks payloads and types like enqueue", async () => {
  const width: StandardSchema<{ width: number }> = {
    "~standard": {
      version: 1,
      vendor: "test",
      validate: (value) => (typeof (value as { width?: unknown }).width === "number" ? { value: value as { width: number } } : { issues: [{ message: "expected a number", path: ["width"] }] }),
    },
  };
  const outbox = new Outbox(new Systole({ jobs: defineJobs({ welcome: payload<{ to: string }>(), resize: width }) }));
  const ran: string[][] = [];
  const run: RunSql = async (_sql, params) => void ran.push(params);
  await outbox.add(run, { queue: "q", name: "welcome", payload: { to: "ada" }, uniqueKey: "a", uniqueForMs: 60_000 });
  assert.deepEqual(ran, [['{"queue":"q","name":"welcome","payload":{"to":"ada"}}', "a", "60000", ""]]);
  // Unlike a queue, a key is never a part of a path.
  await outbox.add(run, { queue: "q", name: "welcome", payload: { to: "ada" }, uniqueKey: "..", uniqueForMs: 60_000 });
  // @ts-expect-error A payload of another job.
  await outbox.add(run, { queue: "q", name: "welcome", payload: { width: 1 } });
  // @ts-expect-error A key without a window.
  await assert.rejects(outbox.add(run, { queue: "q", name: "welcome", payload: { to: "ada" }, uniqueKey: "a" }), /needs uniqueForMs/);
  // @ts-expect-error A job after others needs their ids, which the outbox doesn't have.
  await assert.rejects(outbox.add(run, { queue: "q", name: "welcome", payload: { to: "ada" }, then: { job: { queue: "q" } } }), /enqueueManyThen/);
  // @ts-expect-error An unknown job.
  await assert.rejects(outbox.add(run, { queue: "q", name: "other" }), /not one of the defined jobs/);
  await assert.rejects(outbox.add(run, { queue: "q", name: "resize", payload: { width: "1" as unknown as number } }), /width: expected a number/);
  assert.equal(ran.length, 3);
});

test("a table can have a name that SQL reserves", real, async (t) => {
  const outbox = new Outbox(shared.client(), { table: "user" });
  t.after(() => pool.query('DROP TABLE IF EXISTS "user"'));
  await outbox.createTable(onPool);
  const queue = newQueue();
  await outbox.add(onPool, { queue, name: "kept" });
  await outbox.createTable(onPool); // Leaves it alone.
  relay(t, outbox);
  await empty('"user"');
  assert.deepEqual(await namesIn(shared.client(), queue), ["kept"]);
});

test("many processes can make the table at once", real, async (t) => {
  const table = `outbox_${randomUUID().replaceAll("-", "")}`;
  const outbox = new Outbox(shared.client(), { table });
  t.after(() => pool.query(`DROP TABLE IF EXISTS ${table}, ${table}b`));
  for (let round = 0; round < 5; round++) {
    await Promise.all(Array.from({ length: 4 }, () => outbox.createTable(onPool)));
    if (round < 4) await pool.query(`DROP TABLE ${table}`);
  }
  await pool.query(outboxTable(`${table}b`));
  const shape = async (name: string) =>
    (await pool.query("SELECT column_name, data_type, is_nullable, identity_generation FROM information_schema.columns WHERE table_name = $1 ORDER BY ordinal_position", [name])).rows;
  assert.equal((await shape(table)).length, 8);
  assert.deepEqual(await shape(table), await shape(`${table}b`));
});

/** Runs `use` in a transaction that commits, or that fails at its end. */
type Transact = (use: (run: RunSql) => Promise<void>) => Promise<void>;

/** What the README shows for each library, on a pool of its own. */
const libraries: Record<string, (t: TestContext) => { transact: Transact; run: RunSql }> = {
  pg: (t) => {
    const own = new Pool({ connectionString: database, max: 2 });
    t.after(() => own.end());
    return {
      run: (text, params) => own.query(text, params),
      transact: async (use) => {
        const client = await own.connect();
        try {
          await client.query("BEGIN");
          await use((text, params) => client.query(text, params));
          await client.query("COMMIT");
        } catch (error) {
          await client.query("ROLLBACK");
          throw error;
        } finally {
          client.release();
        }
      },
    };
  },
  "postgres.js": (t) => {
    const sql = postgres(database, { max: 2 });
    t.after(() => sql.end());
    return {
      run: (text, params) => sql.unsafe(text, params),
      transact: (use) => sql.begin(async (tx) => use((text, params) => tx.unsafe(text, params))) as Promise<void>,
    };
  },
  Drizzle: (t) => {
    const own = new Pool({ connectionString: database, max: 2 });
    t.after(() => own.end());
    const db = drizzle(own);
    const on = (tx: Pick<typeof db, "execute">): RunSql => (text, params) =>
      tx.execute(drizzleSql.join(text.split(/\$\d+/).flatMap((part, i) => (i === 0 ? [drizzleSql.raw(part)] : [drizzleSql`${params[i - 1]}`, drizzleSql.raw(part)]))));
    return { run: on(db), transact: (use) => db.transaction((tx) => use(on(tx))) };
  },
  Kysely: (t) => {
    const db = new Kysely<unknown>({ dialect: new PostgresDialect({ pool: new Pool({ connectionString: database, max: 2 }) }) });
    t.after(() => db.destroy());
    return {
      run: (text, params) => db.executeQuery(CompiledQuery.raw(text, params)),
      transact: (use) => db.transaction().execute((tx) => use((text, params) => tx.executeQuery(CompiledQuery.raw(text, params)))),
    };
  },
};

for (const [name, open] of Object.entries(libraries)) {
  test(`${name}: a job exists only if its transaction commits`, real, async (t) => {
    const { transact, run } = open(t);
    const client = shared.client();
    const { outbox, table } = await newOutbox(t, client, { notify: true });
    const { problems } = relay(t, outbox, { run });
    const queue = newQueue();
    await outbox.createTable(run);

    const failure = new Error("the app failed");
    await assert.rejects(
      transact(async (tx) => {
        await outbox.add(tx, { queue, name: "rolled back" });
        throw failure;
      }),
      failure,
    );
    await transact(async (tx) => {
      await outbox.add(tx, { queue, name: "committed", payload: { text: `"$1" ' \\ é 🌍 \0` } });
      await outbox.add(tx, { queue, name: "second", delayMs: 60_000 });
      await new Promise((resolve) => setTimeout(resolve, 200));
      assert.deepEqual(await namesIn(client, queue), [], "sent before the commit");
    });
    await empty(table);
    const jobs = await jobsIn(client, queue);
    assert.deepEqual(jobs.map((job) => [job.name, job.state]), [["committed", "ready"], ["second", "scheduled"]]);
    assert.deepEqual((await client.jobs.get(jobs[0]!.id))?.payload, { text: `"$1" ' \\ é 🌍 \0` });
    assert.deepEqual(problems, []);
  });
}

test("a job arrives with every option it was added with", real, async (t) => {
  const client = shared.client();
  const { outbox, table } = await newOutbox(t);
  const queue = newQueue();
  const runAt = Date.now() + 60_000;
  await outbox.add(onPool, {
    queue, group: "customer-42", name: "welcome", payload: [1.5, null], priority: 7, runAt: new Date(runAt), maxAttempts: 2,
    backoff: { kind: "fixed", baseMs: 5, maxMs: 9 }, uniqueKey: "ada", uniqueForMs: 60_000,
  });
  await outbox.add(onPool, { queue, traceparent: TRACE, payload: LARGEST });
  const { problems } = relay(t, outbox);
  await until("the relay is done with both", async () => (await rows(table)).every((row) => row.ready_at === null));
  assert.deepEqual(problems, []);
  const [first, second] = await jobsIn(client, queue);
  assert.ok(first && second);
  assert.deepEqual((await client.jobs.get(first.id))?.payload, [1.5, null]);
  assert.deepEqual(
    [first.group, first.name, first.priority, first.runAt, first.maxAttempts, first.backoff, first.uniqueKey],
    ["customer-42", "welcome", 7, runAt, 2, { kind: "fixed", baseMs: 5, maxMs: 9 }, "ada"],
  );
  assert.deepEqual([second.name, second.group, second.priority, second.maxAttempts], ["", null, 0, 5]);
  assert.deepEqual([first.traceparent, second.traceparent], [null, TRACE]);
  assert.equal((await client.jobs.get(second.id))?.payload, LARGEST);
  assert.match(second.uniqueKey ?? "", /^outbox:[0-9a-f-]{36}$/);
});

test("a job from the outbox keeps the trace of whoever added it", real, async (t) => {
  const exporter = new InMemorySpanExporter();
  const provider = new BasicTracerProvider({ spanProcessors: [new SimpleSpanProcessor(exporter)] });
  const client = new Systole({ url: shared.url, token: "", tracing: openTelemetry({ tracerProvider: provider }) });
  const { outbox } = await newOutbox(t, client);
  const queue = newQueue();
  await outbox.add(onPool, { queue, name: "traced" });
  await outbox.add(onPool, { queue, name: "given", traceparent: TRACE });
  await assert.rejects(outbox.add(() => Promise.reject(new RangeError("no table")), { queue }), RangeError);
  relay(t, outbox);
  await until("both arrive", async () => (await jobsIn(client, queue)).length === 2);
  const spans = exporter.getFinishedSpans();
  assert.deepEqual(spans.map((span) => [span.name, span.kind, span.attributes["error.type"]]), [
    [`create ${queue}`, SpanKind.PRODUCER, undefined],
    [`create ${queue}`, SpanKind.PRODUCER, "RangeError"],
  ]);
  const { traceId, spanId } = spans[0]!.spanContext();
  assert.deepEqual((await jobsIn(client, queue)).map((job) => job.traceparent), [`00-${traceId}-${spanId}-01`, TRACE]);
});

test("a delay counts from the call, however long the job waits in the table", real, async (t) => {
  const client = shared.client();
  const { outbox, table } = await newOutbox(t);
  const queue = newQueue();
  await outbox.add(onPool, { queue, name: "later", delayMs: 100_000 });
  await outbox.add(onPool, { queue, name: "overdue", delayMs: 20_000 });
  // As if both had been added 40 s ago.
  await pool.query(`UPDATE ${table} SET due_at = due_at - interval '40 seconds'`);
  relay(t, outbox);
  await empty(table);
  const [later, overdue] = await jobsIn(client, queue);
  assert.ok(later && overdue);
  const left = later.runAt - later.createdAt;
  assert.ok(left > 50_000 && left <= 60_000, `${left} ms left`);
  assert.equal(overdue.state, "ready");
});

test("a job waits for others that Systole has, and one that nobody has stays in the table", real, async (t) => {
  const client = shared.client();
  const { outbox, table } = await newOutbox(t);
  const queue = newQueue();
  const first = await client.enqueue({ queue, name: "first" });
  await outbox.add(onPool, { queue, name: "second", onLost: "hold", after: { jobs: [first.id], when: "finished" } });
  await outbox.add(onPool, { queue, name: "lost", after: { jobs: ["9000000000000000000"] } });
  const { problems } = relay(t, outbox);
  await until("the relay is done with both", async () => (await rows(table)).every((row) => row.ready_at === null));
  assert.deepEqual(problems.map(({ row }) => row?.refused), [true]);
  assert.match((await rows(table))[0]!.error!, /9000000000000000000/);
  const [, second, ...others] = await jobsIn(client, queue);
  assert.ok(second && others.length === 0);
  assert.deepEqual([second.name, second.state, second.onLost], ["second", "blocked", "hold"]);
  assert.deepEqual((await client.jobs.get(second.id))?.after, [{ id: first.id, state: "ready", waiting: true }]);
});

test("a job can replace the waiting one that has its key", real, async (t) => {
  const client = shared.client();
  const { outbox, table } = await newOutbox(t);
  const queue = newQueue();
  for (const name of ["first", "second"]) await outbox.add(onPool, { queue, name, uniqueKey: "same", uniqueForMs: 60_000, onDuplicate: "replace" });
  const { problems } = relay(t, outbox);
  await empty(table);
  assert.deepEqual(await namesIn(client, queue), ["second"]);
  assert.deepEqual(problems, []);
});

test("a job whose own key is taken is dropped, as enqueue does", real, async (t) => {
  const client = shared.client();
  const { outbox, table } = await newOutbox(t);
  const queue = newQueue();
  for (const name of ["first", "second"]) await outbox.add(onPool, { queue, name, uniqueKey: "same", uniqueForMs: 60_000 });
  const { problems } = relay(t, outbox);
  await empty(table);
  assert.deepEqual(await namesIn(client, queue), ["first"]);
  assert.deepEqual(problems, []);
  assert.deepEqual(await rows(table), []);
});
