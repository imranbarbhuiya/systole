# systole

The TypeScript client and worker for [Systole](https://github.com/imranbarbhuiya/systole), a background job server. For Node 22+ and Bun. No dependencies.

On Node and Bun, plain HTTP calls and event streams use a persistent `node:net` HTTP/1.1 pool when available (so they do not pass through `node:http` or `fetch` — request mocks, proxy variables and APM hooks won't see them unless you pass `fetch`). HTTPS and runtimes without `node:net` or `Buffer` use `fetch`, which can be slow on Linux with Node 24.17 through 24.20. The client also uses `fetch` if you pass one or replace the global one after importing the SDK. If something replaced it earlier, such as a test's setup file or a tracer, or you set a global dispatcher, pass `fetch: globalThis.fetch`. Tokens may not contain control or non-ASCII characters (a TypeScript-only rule, because `fetch` headers require ASCII).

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
| `enqueueManyThen(jobs, then, { when })` | The same, and one more job that runs after them |
| `signal(id, name, payload?)` | Wake a job that waits for a signal |
| `jobs.get`, `.list`, `.cancel`, `.retry` | |
| `jobs.run(id)` | Start a delayed job now, or one that waits for its next retry |
| `jobs.settle(id, result?)` | Complete a held job by hand |
| `jobs.getByKey`, `.runByKey`, `.cancelByKey` | The same for the job that has a `uniqueKey` now: `(queue, uniqueKey)` |
| `jobs.redact(id)` | Remove a finished job's private data |
| `queues.list`, `.get`, `.update` | Pause, cap, rate limit, push, or how long jobs are kept |
| `schedules.list`, `.put`, `.delete`, `.run` | Cron or fixed interval |

Failed calls throw a `SystoleError`. Its `code` is the server's (`not_found`, `conflict`, ...), or `network` when no answer came.

**Speed.** Jobs you add at the same time share requests, so `Promise.all` over many `enqueue` calls is fine. Each call still succeeds or fails on its own. Use `enqueueMany` when they must be added all or none.

**Retries.** Reads and other calls that are safe to repeat are tried again after a network failure. `enqueue` is only when the job has a `uniqueKey`: without one, a lost answer could mean two jobs, so you get the error and decide. The key blocks duplicates only until its job finishes: a retry after that adds a second job, unless `uniqueForMs` covers the retries. A signal that is sent again after a lost answer can reach a later run of the same job, if somebody retried the job by hand in between.

`jobs.cancel`, `.retry`, `.run`, `.settle` and the calls by key are not repeated after a lost answer, because by then they could hit something else: the next job with that key, or a later attempt. The error then has `outcomeUnknown: true`. Look at the job before you try again.

**Newer servers.** A job state this version doesn't know reads as `"unknown"`, so handle that in a `switch` over states.

### Limits per customer

```ts
await systole.queues.update("mail", { maxActive: 10, maxActivePerGroup: 2 });
await systole.enqueue({ queue: "mail", group: "customer-42", name: "welcome" });
const jobs = await systole.jobs.list({ queue: "mail", group: "customer-42" });
```

Groups need server 0.2 or newer. Each group gets up to two running jobs within the queue's ten slots. `enqueueMany` and a schedule's `job` accept the same optional `group`. Read it on jobs or as `ctx.group` in a handler. Ungrouped jobs return `null` and only share the queue limit. Set `maxActivePerGroup` to zero to remove the group limit.

### Replace a waiting job

From here to the worker, everything needs server 0.3. Older ones refuse these options with `invalid`.

```ts
await systole.enqueue({ queue: "mail", name: "digest", payload: { items }, delayMs: 60_000, uniqueKey: "digest:ada", onDuplicate: "replace" });
```

If a job with this key still waits and no worker has had it, it gets the new values, and the answer says `replaced: true`. Otherwise nothing changes, as without the option. The last write wins: a call that is repeated after a lost answer can undo values that somebody else wrote in between.

### Run a job after others

```ts
await systole.enqueue({ queue: "mail", name: "summary", after: { jobs: [a.id, b.id] } });

const { jobs, then } = await systole.enqueueManyThen(pages, { queue: "books", name: "bind" });
```

The job is `blocked` until all of them have completed. If one fails or is cancelled, it stays blocked, because a retry can still complete that one. With `when: "finished"` it runs however they ended, and its handler sees that in `ctx.after`. `after` doesn't work together with a delay, or in a schedule. `enqueueManyThen` is only repeated after a lost answer if every job and the last one have a `uniqueKey`.

### Remove private data

```ts
await systole.jobs.redact(id);
await systole.queues.update("mail", { redactAfterMs: 0, keepDoneMs: 86_400_000, keepFailedMs: 7 * 86_400_000 });
```

Redacting removes the payload, result, errors, steps and signals of a finished job for good. The job stays in lists and counts, with `redacted: true`, and can't be retried. With `redactAfterMs` a queue does it by itself, that long after a job finished. With `0` it happens at once, so whoever reads the result of such a job gets `null`. Return nothing from its handler, or save the result somewhere else.

`keepDoneMs` and `keepFailedMs` say when the queue deletes its jobs. `null` turns any of the three off again.

## Worker

It keeps one event stream open, claims when the server reports work, and never claims more jobs than it has free slots (`concurrency`, default 10).

`ctx.signal` aborts when the job is cancelled, when another worker may have taken it over, when it parks, or when `stop()` runs out of time. Pass it to `fetch` and anything else that takes one. Context methods (`step`, `sleep`, `waitForSignal`, `progress`) and `signal` live on the prototype: destructure or pass `ctx`, don't spread it (`{ ...ctx }`).

`throw new JobError("no such user", { retry: false })` fails a job for good. `{ retryInMs: 60_000 }` picks the delay.

An idle worker lets its open claim finish on stop and returns any jobs it gets without using an attempt. This can add up to a quarter of a lease, at most 3 seconds, even with `timeoutMs: 0`. If the server hangs, it takes up to 10 seconds.

`stop({ timeoutMs })` lets running jobs finish, for 25 s by default. Then it aborts their signals. A handler that throws the signal's reason, as `fetch` does, puts its job back without using an attempt.

A job with `onLost: "hold"` was cut off in the middle then. So any error from its handler makes it `held`, unless that is a `JobError` with `retry: false`, and a person has to decide. Give `stop` enough time for such jobs to finish.

### When you don't know whether it happened

A payment request that times out may have gone through. If a second try could pay twice, don't let the job run again by itself:

```ts
pay: async ({ order }, ctx) => {
  try {
    return await bank.pay(order, { signal: ctx.signal });
  } catch (cause) {
    if (cause instanceof BankRefused) throw cause; // It surely didn't happen, so an ordinary retry is fine.
    throw new OutcomeUnknownError(`No answer for order ${order}`, { cause });
  }
}
```

`OutcomeUnknownError` makes the job `held`, also as the `cause` of another error or inside an `AggregateError`. It stays so until somebody calls `jobs.settle`, `.retry` or `.cancel`. The server has to hear of it, though: if it can't be reached until the lease is over, an ordinary job runs again. Only `onLost: "hold"` rules that out. `onError` gets the error in any case, also when the job was cancelled meanwhile.

The worker never decides this for you. Look for it where a request changes something elsewhere and you got no clear answer: a timeout, a closed connection, a 502 or 504 from a proxy, a `SystoleError` with `outcomeUnknown`, or `ctx.signal` that aborted your request half way. A server before 0.3 can't hold jobs, so there the job fails for good instead.

For a worker that dies in the middle, add the job with `onLost: "hold"`. It is then held when its lease ends, instead of running again. Its last worker may still finish it, as long as nobody else settled it. So the worker lets such a handler go on through a network break, and sends its result when the server is back. No new step starts until then. In a handler, `ctx.onLost` says which kind of job it is.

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

## Tracing

With [OpenTelemetry](https://opentelemetry.io), one trace shows the request that added a job and every attempt that ran it. Needs server 0.3, since older ones refuse a job with a `traceparent`.

Set up [OpenTelemetry for Node](https://opentelemetry.io/docs/languages/js/getting-started/nodejs/) in your app first. Its SDK brings the `@opentelemetry/api` that fits, so don't add a newer one yourself.

```ts
import { Systole } from "systole";
import { openTelemetry } from "systole/otel";

const systole = new Systole({ tracing: openTelemetry() });
```

Its workers and its outbox are traced too. It uses the tracer provider that your app has registered, or the one you pass as `openTelemetry({ tracerProvider })`. Without this option, nothing of OpenTelemetry is loaded.

| Span | Kind | Around |
|---|---|---|
| `send {queue}` | producer | One `enqueue` |
| `create {queue}` | producer | Each job of an `enqueueMany` or `enqueueManyThen`, or one `outbox.add` |
| `send {queue}` | client | The request of such a batch. It links to its jobs |
| `process {queue}` | consumer | One attempt, as a child of the span that added the job |
| `step {key}` | internal | A step that really runs, not one that was saved |

In a handler, the attempt is the active span, so your own spans go under it. Its `systole.job.outcome` says how it ended. `failed` is the only one that is an error, and it has the exception. The others are `completed`, `sleeping`, `waiting`, `held`, `cancelled`, `released` when a worker that stops gave the job back, and `lease_lost`. A workflow that wakes up is a new span in the same trace.

- **What is in a span:** the queue, the job's id and name, the attempt, the worker, step keys and the text of errors. Never payloads, results, groups or unique keys. So keep private data out of names and error messages.
- **Your own `traceparent`** in the options of a job wins. That job gets no producer span. A handler reads it as `ctx.traceparent`, also without `tracing`.
- **`tracestate` is dropped**, because the server doesn't store it. Baggage isn't sent either.
- **Sampling** follows the span that added the job, with the usual parent-based sampler.
- **A tracer that throws** never fails or repeats a job. The error goes to OpenTelemetry's `diag` logger.
- **Names may still change.** They follow the [messaging conventions](https://opentelemetry.io/docs/specs/semconv/messaging/messaging-spans/) of version 1.46, which aren't stable yet.

## Push queues

```ts
const job = await verifyWebhook({ secret, headers: request.headers, body: await request.text() });
```

Throws unless your server signed the request within the last five minutes. Use the raw body. `job.traceparent` comes from a header that the signature doesn't cover, so use it for tracing only.

## Postgres outbox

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

`add` takes the options of `enqueue`, typed the same way. A job over one of Systole's limits throws there, so your transaction fails and not the relay. Only Systole itself notices a payload nested more than 128 deep or a broken emoji (half of a surrogate pair), or an `after` that names a job it doesn't have: that job [stays in the table](#running-the-relay). If the transaction rolls back, there is no job.

`onLost`, `onDuplicate`, `traceparent` and `after` work too. `after` takes ids of jobs that Systole already has. A job that is still in the outbox has no id, so one outbox job can't wait for another, and there is no `enqueueManyThen`. For that, let the job from the outbox add the others from its handler.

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

**A job Systole refuses** (invalid, or with a payload above 1 MiB) stays in the table with its `error`, and `ready_at` set to null. The rest go on. `onError(error, row)` gets it too, with `row.refused` set. Look at them, then try again or delete them:

```sql
SELECT id, error, job FROM systole_outbox WHERE ready_at IS NULL;
UPDATE systole_outbox SET ready_at = now(), error = NULL WHERE id = 42;
```

To see whether the relay keeps up, watch the oldest waiting job:

```sql
SELECT count(*), now() - min(created_at) AS oldest FROM systole_outbox WHERE ready_at IS NOT NULL;
```

## Examples and tests

[examples/](examples) has a worker, a cron, an approval workflow, and payouts that are held when their outcome is unknown.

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

[test/outcomes.test.ts](test/outcomes.test.ts) and [test/otel.test.ts](test/otel.test.ts) need only the program. With `SYSTOLE_TEST_OLD_SERVERS`, paths of older ones with commas between, the first also runs against those.

With the first two variables, `node test/outbox-load.ts` measures how fast one relay empties 50,000 waiting rows.

`SYSTOLE_TEST_TOKEN` is that server's token, if it has one. For Bun, run one file at a time: `bun test ./test/worker.test.ts`.
