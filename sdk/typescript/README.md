# systole

The TypeScript client and worker for [Systole](https://github.com/imranbarbhuiya/systole), a background job server. For Node 22+, Bun and Deno. No dependencies.

Avoid Node 24.17 to 24.20 on Linux: a bug in their `fetch` adds 1 to 3 ms to every request.

```sh
npm install systole
```

```ts
import { Systole, Worker } from "systole";

const systole = new Systole(); // reads SYSTOLE_URL and SYSTOLE_TOKEN

await systole.enqueue({ queue: "mail", name: "welcome", payload: { to: "ada@example.com" } });

const worker = new Worker(systole, {
  queues: ["mail"],
  handlers: {
    welcome: async (payload, ctx) => {
      // What you return becomes the job's result. Throwing fails the attempt, and the job runs again.
    },
  },
}).start();

process.once("SIGTERM", () => worker.stop());
```

**Jobs can run more than once.** A worker that dies or loses its network makes its job run again. Use `ctx.id` to make a repeat harmless.

## Typed jobs

```ts
const jobs = defineJobs({
  welcome: payload<{ to: string }>(),        // a type, not checked at run time
  resize: z.object({ width: z.number() }),   // or any Standard Schema validator
});
const systole = new Systole({ jobs });
```

`enqueue` and the worker's handlers now know each payload. A validator runs in both places. A job whose payload doesn't fit fails without a retry.

## Client

| Call | Does |
|---|---|
| `enqueue(job)`, `enqueueMany(jobs)` | Add one job, or up to 1,000, all or none |
| `signal(id, name, payload?)` | Wake a job that waits for a signal |
| `jobs.get`, `.list`, `.cancel`, `.retry` | |
| `queues.list`, `.get`, `.update` | Pause, cap, rate limit or push |
| `schedules.list`, `.put`, `.delete`, `.run` | Cron or fixed interval |

Failed calls throw a `SystoleError`. Its `code` is the server's (`not_found`, `conflict`, ...), or `network` when no answer came.

**Speed.** Jobs you add at the same time share requests, so `Promise.all` over many `enqueue` calls is fine. Each call still succeeds or fails on its own. Use `enqueueMany` when they must be added all or none.

**Retries.** Reads and other calls that are safe to repeat are tried again after a network failure. `enqueue` is only when the job has a `uniqueKey`: without one, a lost answer could mean two jobs, so you get the error and decide. The key blocks duplicates only until its job finishes: a retry after that adds a second job, unless `uniqueForMs` covers the retries. A signal that is sent again after a lost answer can reach a later run of the same job, if somebody retried the job by hand in between.

### Limits per customer

```ts
await systole.queues.update("mail", { maxActive: 10, maxActivePerGroup: 2 });
await systole.enqueue({ queue: "mail", group: "customer-42", name: "welcome" });
const jobs = await systole.jobs.list({ queue: "mail", group: "customer-42" });
```

Groups need server 0.2 or newer. Each group gets up to two running jobs within the queue's ten slots. `enqueueMany` and a schedule's `job` accept the same optional `group`. Read it on jobs or as `ctx.group` in a handler. Ungrouped jobs return `null` and only share the queue limit. Set `maxActivePerGroup` to zero to remove the group limit.

## Worker

It keeps one event stream open, claims when the server reports work, and never claims more jobs than it has free slots (`concurrency`, default 10).

`ctx.signal` aborts when the job is cancelled, when another worker may have taken it over, when it parks, or when `stop()` runs out of time. Pass it to `fetch` and anything else that takes one.

`throw new JobError("no such user", { retry: false })` fails a job for good. `{ retryInMs: 60_000 }` picks the delay.

`stop({ timeoutMs })` lets running jobs finish, for 25 s by default. Then it aborts their signals. A handler that throws the signal's reason, as `fetch` does, puts its job back without using an attempt.

Pass `onError` to send errors to your logger. The default is `console.error`.

## Workflows

```ts
order: async (payload, ctx) => {
  const charge = await ctx.step("charge", () => pay(payload, { idempotencyKey: ctx.id }));
  const approval = await ctx.waitForSignal("approval", { timeoutMs: 86_400_000 });
  if (approval.timedOut) return ctx.step("refund", () => refund(charge));
  await ctx.sleep("cool-off", 60_000);
  await ctx.step("ship", () => ship(payload));
}
```

`sleep` and `waitForSignal` park the job, which then holds no worker. When it wakes, **the handler starts again from the top**, and saved steps return their results without running. So:

- Put every side effect in a step. A crash between the effect and its save repeats that step.
- Give each step and sleep its own key. In a loop, add the index.
- Await your steps before you park, and don't park inside a step.
- A wait that timed out stays timed out, even if the signal comes later.
- Parking throws an internal signal through your handler. If you catch errors around it, let that one pass: `if (isParkSignal(error)) throw error`. If you don't, the job is still parked. What the handler does or returns after that is ignored and reported to `onError`.

## Push queues

```ts
const job = await verifyWebhook({ secret, headers: request.headers, body: await request.text() });
```

Throws unless your server signed the request within the last five minutes. Use the raw body.

## Postgres outbox

From 0.3.0, which isn't released yet.

An app that saves an order in its own Postgres and then calls `enqueue` can crash between the two, and the job is never added. With an outbox, the app writes the job to a table **in the same transaction** as the order. A relay sends it to Systole after the commit.

```ts
import { Systole } from "systole";
import { Outbox } from "systole/outbox";

const outbox = new Outbox(new Systole());

// In your app, in the transaction that saves the order:
await client.query("BEGIN");
await client.query("INSERT INTO orders (id) VALUES ($1)", [id]);
await outbox.add((sql, params) => client.query(sql, params), { queue: "mail", name: "receipt", payload: { id } });
await client.query("COMMIT");

// In one or more long-running processes:
const relay = outbox.relay({ run: (sql, params) => pool.query(sql, params) }).start();
process.once("SIGTERM", () => relay.stop());
```

`add` takes the options of `enqueue`, typed the same way. A job over one of Systole's limits throws there, so your transaction fails and not the relay. Only Systole itself notices a payload nested more than 128 deep or a broken emoji (half of a surrogate pair): that job [stays in the table](#running-the-relay). If the transaction rolls back, there is no job.

### The table

Put this in a migration, or call `await outbox.createTable(run)` when your app starts. `outboxTable("my_schema.my_outbox")` returns it for another name, which you also pass as `new Outbox(systole, { table })`.

```sql
CREATE TABLE "systole_outbox" (
  id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  job text NOT NULL,
  unique_key text NOT NULL,
  unique_for_ms bigint NOT NULL,
  due_at timestamptz,
  created_at timestamptz NOT NULL DEFAULT now(),
  ready_at timestamptz DEFAULT now(),
  error text
);
CREATE INDEX "systole_outbox_waiting" ON "systole_outbox" (id) WHERE ready_at IS NOT NULL;
```

Tested on Postgres 14 and 19. In the app, `INSERT` on the table is enough. The relay needs `SELECT`, `UPDATE` and `DELETE`.

### Your library

`add` needs a function that runs SQL in your transaction. The relay needs one that runs it outside any transaction: the same line, with the pool or `db` in place of `tx`.

```ts
// pg: a client that has begun a transaction
(text, params) => client.query(text, params)

// postgres.js, in sql.begin(async (tx) => ...)
(text, params) => tx.unsafe(text, params)

// Kysely, in db.transaction().execute(async (tx) => ...)
(text, params) => tx.executeQuery(CompiledQuery.raw(text, params))

// Prisma ORM with @prisma/adapter-pg, in prisma.$transaction(async (tx) => ...)
(text, params) => tx.$queryRawUnsafe(text, ...params)

// Drizzle, in db.transaction(async (tx) => ...)
(text, params) =>
  tx.execute(sql.join(text.split(/\$\d+/).flatMap((part, i) =>
    i === 0 ? [sql.raw(part)] : [sql`${params[i - 1]}`, sql.raw(part)])))
```

### What it promises

- **A committed job is not lost.** Its row is deleted only after Systole has confirmed the job. While Systole is down, rows wait.
- **A repeat adds no second job for 24 hours.** After a lost answer or a crash, the relay may send a job again. Each row has its own unique key, which Systole remembers for 24 hours from when it first saved the job, even if the job has finished or either side restarted. `new Outbox(systole, { uniqueForMs })` changes that time.
- **With your own `uniqueKey`, that time is your `uniqueForMs`.** You must set it. Without it the key would be free as soon as the job finishes, and a repeat would add the job again. Make it longer than any outage you want to be safe from. The least is a minute. As with `enqueue`, a job whose key is taken is dropped.

What it doesn't promise:

- **After that time, a repeat can add the job twice.** This takes a repeat after Systole saved the job, and that the time is over by then. A crash or a lost answer causes one, and so does a relay that is slower than `leaseMs` while another one runs.
- **Order.** One relay sends jobs in the order they were added. Overlapping transactions, a second relay or a crash can change that.
- **One run per job.** As with any job, a worker can run it more than once. Use `ctx.id`.

`delayMs` counts from the call to `add`, by Postgres's clock. Time spent in the table is part of the delay, and a job that is overdue runs at once. `uniqueForMs` counts from when Systole saves the job.

### Running the relay

- **Give its pool timeouts** for connecting and for statements. The relay waits for its SQL, so a query that never ends would stop it silently.
- **Several relays** can run at once and share the work. Each takes up to `batchSize` jobs (500) for `leaseMs` (30 s). If one dies, others send its jobs after that.
- **Idle**, it runs one small query every `pollIntervalMs` (1 s). `relay.wake()` makes it look at once. Call it after a commit in the same process.
- **From other processes**, set `new Outbox(systole, { notify: true })` and listen: `await sql.listen("systole_outbox", () => relay.wake())` with postgres.js, or `LISTEN systole_outbox` and the `notification` event on a `pg` client of its own. `LISTEN` doesn't work through a pooler in transaction mode; the relay still polls. It is off by default because Postgres commits transactions that notify one after another.
- **When Systole can't be reached** or refuses the token, nothing is marked as failed. The relay reports it to `onError` and tries again, at most 10 s apart.
- **If something in between turns one job away**, such as a firewall that answers 403, that job waits a minute and the rest go on. `onError` gets it as a `row` with `refused: false`.
- **A transaction that stays open for hours** on the same database keeps Postgres from cleaning up sent rows, and the relay's queries slow down until it ends.

**A job Systole refuses** (invalid, or above 1 MiB) stays in the table with its `error`, and `ready_at` set to null. The rest go on. `onError(error, row)` gets it too, with `row.refused` set. Look at them, then try again or delete them:

```sql
SELECT id, error, job FROM systole_outbox WHERE ready_at IS NULL;
UPDATE systole_outbox SET ready_at = now(), error = NULL WHERE id = 42;
```

To see whether the relay keeps up, watch the oldest waiting job:

```sql
SELECT count(*), now() - min(created_at) AS oldest FROM systole_outbox WHERE ready_at IS NOT NULL;
```

## Examples and tests

[examples/](examples) has a worker, a cron and an approval workflow.

```sh
npm install
npm run check
npm test                                             # against an in-memory fake
SYSTOLE_TEST_URL=http://127.0.0.1:7717 npm test      # against a real server
```

The outbox tests need a Postgres database and the server program. They skip without them:

```sh
SYSTOLE_TEST_POSTGRES=postgres://postgres:postgres@127.0.0.1:5432/outbox_test SYSTOLE_TEST_SERVER=../../systole npm test
```

With the same two variables, `node test/outbox-load.ts` measures how fast one relay empties 50,000 waiting rows.

`SYSTOLE_TEST_TOKEN` is that server's token, if it has one. For Bun, run one file at a time: `bun test ./test/worker.test.ts`.
