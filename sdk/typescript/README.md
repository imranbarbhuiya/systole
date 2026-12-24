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

## Examples and tests

[examples/](examples) has a worker, a cron and an approval workflow.

```sh
npm install
npm run check
npm test                                             # against an in-memory fake
SYSTOLE_TEST_URL=http://127.0.0.1:7717 npm test      # against a real server
```

`SYSTOLE_TEST_TOKEN` is that server's token, if it has one. For Bun, run one file at a time: `bun test ./test/worker.test.ts`.
