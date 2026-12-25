# systole-client

The Python client and worker for [Systole](https://github.com/imranbarbhuiya/systole), a background job server. Python 3.11 or later.

```sh
pip install systole-client
```

`systole` on PyPI is a different project.

```python
from systole_client import Client, Context, Worker

with Client() as client:
    client.enqueue("mail", {"to": "ada@example.com"}, name="welcome", group="team-42")
    worker = Worker(client, ["mail"])

    @worker.handler("welcome")
    def welcome(payload: dict[str, str], ctx: Context) -> str:
        print("Welcome", payload["to"])
        return ctx.id

    worker.run()
```

The client reads `SYSTOLE_URL` (default `http://127.0.0.1:7717`) and `SYSTOLE_TOKEN`. You can pass `url` and `token` instead. Share a client across threads. Create it after forking.

**A job can run more than once.** Use `ctx.id` to make repeats harmless. What you return becomes the result. Raising an exception fails the attempt.

## Asyncio

Use `AsyncClient`, `AsyncWorker` and `await` the same calls. Keep one client per event loop.

```python
import asyncio

from systole_client import AsyncClient, AsyncContext, AsyncWorker


async def main() -> None:
    async with AsyncClient() as client:
        worker = AsyncWorker(client, ["orders"])

        @worker.handler("approve")
        async def approve(payload: object, ctx: AsyncContext) -> bool:
            reply = await ctx.wait_for_signal("approval", timeout_ms=86_400_000)
            return not reply.timed_out and reply.payload is True

        job = await client.enqueue("orders", name="approve")
        await client.signal(job.id, "approval", True)
        await worker.run()


asyncio.run(main())
```

In a web app, use `async with worker:` around the lifespan's `yield`. In a plain script, `with worker:` starts it in the background and stops it on exit. Both workers run plain `def` handlers in threads with a `Context`. Use `async def` with `AsyncWorker` and `AsyncContext`. Keep blocking calls out of async functions. Running asyncio on `uvloop` works too.

## Client

| Call | Does |
|---|---|
| `enqueue(queue, payload, name=...)` | Add a job. Any JSON value works |
| `enqueue_many([{"queue": "mail"}, ...])` | Add up to 1,000 jobs, all or none |
| `enqueue_many_then(jobs, then, when=...)` | The same, and one more job that runs after them |
| `get_job(id)`, `list_jobs(queue=..., before=...)` | Get one job or a page, newest first |
| `cancel(id)`, `retry(id)`, `signal(id, name, payload)` | Stop, restart or wake a job |
| `run_job(id)` | Start a delayed job now, or one that waits for its next retry |
| `settle(id, result)` | Complete a held job by hand |
| `get_job_by_key(queue, key)`, `run_by_key(queue, key)`, `cancel_by_key(queue, key)` | The same for the job that has a `unique_key` now |
| `redact(id)` | Remove a finished job's private data |
| `list_queues()`, `get_queue(name)`, `update_queue(name, ...)` | Pause, limit, push, or how long jobs are kept |
| `list_schedules()`, `put_schedule(name, job, cron=...)`, `delete_schedule(name)`, `run_schedule(name)` | Cron or `every_ms` |

A missing job gives `None`. Failed requests raise `SystoleError`. Check `code`, `status` and `outcome_unknown`. A write may have gone through if a reply was lost or unreadable. Even if the next try is refused, `outcome_unknown` stays true.

Concurrent enqueues share requests. Each succeeds or fails on its own. After a lost reply the client retries reads and other safe calls. It retries enqueues only when every job has a `unique_key`. The key lasts until the job finishes. Set `unique_for_ms` too if it could finish before a retry.

`cancel`, `retry`, `run_job`, `settle` and the writes by key are not repeated after a lost reply. By then they could hit something else: the next job with that key, or a later attempt. If `outcome_unknown` is true, look at the job before you try again.

A job state this version doesn't know reads as `"unknown"`.

For per-customer limits, use `client.update_queue("mail", max_active=10, max_active_per_group=2)`. Pass `group` to enqueue, job filters and schedule templates. Read it on a job or as `ctx.group`. Jobs without a group only share the queue limit.

Pass `validators={"welcome": Welcome.model_validate}` to the client, or use any function that takes a JSON value and raises on invalid input. The client checks the input and sends it unchanged. The handler receives the validator's return value. Invalid payloads fail without a retry.

### Replace a waiting job

This and the next part need server 0.3. Older ones refuse these options with `invalid`.

```python
client.enqueue("mail", items, name="digest", delay_ms=60_000, unique_key="digest:ada", on_duplicate="replace")
```

If a job with this key still waits and no worker has had it, it gets the new values, and the answer has `replaced=True`. Otherwise nothing changes, as without the option. The last write wins: a call that is repeated after a lost reply can undo values that somebody else wrote in between.

### Run a job after others

```python
client.enqueue("mail", name="summary", after={"jobs": [a.id, b.id]})
added = client.enqueue_many_then(pages, {"queue": "books", "name": "bind"})
print(added.then.id)
```

The job is `blocked` until all of them have completed. If one fails or is cancelled, it stays blocked, because a retry can still complete that one. With `when="finished"` it runs however they ended, and its handler sees that in `ctx.after`. `after` can't go with a delay or in a schedule. `enqueue_many_then` is repeated after a lost reply only if every job and the last one have a `unique_key`.

### Remove private data

This needs server 0.3 too.

```python
client.redact(job.id)
client.update_queue("mail", redact_after_ms=0, keep_done_ms=86_400_000, keep_failed_ms=7 * 86_400_000)
```

Redacting removes the payload, result, errors, steps and signals of a finished job for good. The job stays in lists and counts, with `redacted=True`, and can't be retried. With `redact_after_ms` a queue does it by itself, that long after a job finished. With `0` it happens at once, so whoever reads the result of such a job gets `None`. Return nothing from its handler, or save the result somewhere else.

`keep_done_ms` and `keep_failed_ms` say when the queue deletes its jobs. `None` turns any of the three off again.

## Workers and workflows

In the main thread, the first SIGTERM or SIGINT asks `worker.run()` to stop. A second signal goes to the previous handler. If the claim or event loop fails unexpectedly, `run()` raises the error after stopping.

`stop(timeout=25)` stops claiming and gives running jobs that many seconds to finish. An idle worker lets its open request for a job finish on stop and gives back any jobs it gets without using an attempt; this can add up to 3 seconds (a quarter of a lease, capped at 3 s), or 10 seconds if the server doesn't answer, even with `timeout=0`. After `timeout`, `ctx.check_cancelled()` raises `WorkerStoppedError`. Let it through to give the job back without spending an attempt. After one more second the worker releases outstanding leases to expire. Calling `stop()` from a handler requests shutdown and lets that handler finish. A program that ends without `stop()` cuts off sync handlers that still run.

A job with `on_lost="hold"` was cut off in the middle then. So any error from its handler makes it `held`, unless that is a `JobError` with `retry=False`, and a person has to decide. Give `stop` enough time for such jobs to finish.

Python waits for handler threads to exit even after `run()` returns. A stuck thread can keep the process alive. Use timeouts and check `ctx.cancelled` in long loops.

The worker listens for events, takes up to `concurrency` jobs (default 10) and renews each lease every third of `lease_ms` (default 30,000). `ctx.wait_cancelled()` wakes on cancellation, lease loss or shutdown. `ctx.reason` says why. Use `ctx.progress(40)` to report progress. Raise `JobError("bad address", retry=False)` to stop retries or set `retry_in_ms` for a delay.

```python
receipt = ctx.step("charge", lambda: charge(order, key=ctx.id))
ctx.sleep("cool-off", 60_000)
approval = ctx.wait_for_signal("approval", timeout_ms=86_400_000)
if not approval.timed_out:
    ctx.step("ship", lambda: ship(receipt))
```

Sleeping or waiting frees the slot. **The handler starts from the top each time.** Saved steps return their JSON results. If a timeout interrupts saving a step, calling it again with the same key in that attempt retries only the save. A crash between an effect and its save can repeat it. Use a different key for each step and sleep. Finish steps before parking. Let the internal parking exception pass through. A timed-out wait stays timed out even if the signal arrives later.

### When you don't know whether it happened

A payment request that times out may have gone through. If a second try could pay twice, don't let the job run again by itself:

```python
@worker.handler("pay")
def pay(order: dict[str, str], ctx: Context) -> str:
    try:
        return bank.pay(order, timeout=10)
    except (TimeoutError, ConnectionError) as error:
        raise OutcomeUnknownError(f"No answer for {order['id']}") from error
```

`OutcomeUnknownError` makes the job `held`. It stays so until somebody calls `settle`, `retry` or `cancel`. It also counts inside an exception group, and when another exception is raised from it or while handling it. `raise ... from None` or a `JobError` overrules that. The server has to hear of it, though: if it can't be reached until the lease is over, an ordinary job runs again. Only `on_lost="hold"` rules that out. `on_error` gets the error in any case, also when the job was cancelled meanwhile.

The worker never decides this for you. Look for it where a request changes something elsewhere and you got no clear answer: a timeout, a closed connection, a 502 or 504 from a proxy, a `SystoleError` with `outcome_unknown`, or a request you cut off because of `ctx.cancelled`. A server before 0.3 can't hold jobs, so there the job fails for good instead.

For a worker that dies in the middle, add the job with `on_lost="hold"`. It is then held when its lease ends, instead of running again. Its last worker may still finish it, as long as nobody else settled it. So the worker lets such a handler go on through a network break, and sends its result when the server is back. No new step starts until then. In a handler, `ctx.on_lost` says which kind of job it is.

[examples/payout.py](examples/payout.py) shows all of this.

For push queues, `verify_webhook(secret, headers, raw_body)` checks the signature and timestamp before returning a job. Give it the original bytes. The default tolerance is five minutes. Use the id and attempt to spot repeats. `job.traceparent` comes from a header that the signature doesn't cover, so use it for tracing only.

## Tracing

With [OpenTelemetry](https://opentelemetry.io), one trace shows the request that added a job and every attempt that ran it. Needs server 0.3, since older ones refuse a job with a `traceparent`.

```sh
pip install "systole-client[otel]"
```

```python
from systole_client import Client
from systole_client.otel import OpenTelemetry

client = Client(tracing=OpenTelemetry())
```

Its workers are traced too. It uses the tracer provider that your app has set, or the one you pass as `OpenTelemetry(tracer_provider)`. Without this option, nothing of OpenTelemetry is imported.

| Span | Kind | Around |
|---|---|---|
| `send {queue}` | producer | One `enqueue` |
| `create {queue}` | producer | Each job of an `enqueue_many` or `enqueue_many_then` |
| `send {queue}` | client | The request of such a batch. It links to its jobs |
| `process {queue}` | consumer | One attempt, as a child of the span that added the job |
| `step {key}` | internal | A step that really runs, not one that was saved |

In a handler, the attempt is the current span, also in the thread of a plain `def`, so your own spans go under it. Its `systole.job.outcome` says how it ended. `failed` is the only one that is an error, and it has the exception. The others are `completed`, `sleeping`, `waiting`, `held`, `cancelled`, `released` when a worker that stops gave the job back, and `lease_lost`. A workflow that wakes up is a new span in the same trace.

- **What is in a span:** the queue, the job's id and name, the attempt, the worker, step keys and the text of errors. Never payloads, results, groups or unique keys. So keep private data out of names and error messages.
- **Your own `traceparent=`** wins. That job gets no producer span. A handler reads it as `ctx.traceparent`, also without `tracing`.
- **`tracestate` is dropped**, because the server doesn't store it. Baggage isn't sent either.
- **Sampling** follows the span that added the job, with the usual parent-based sampler.
- **A tracer that raises** never fails or repeats a job. The error goes to the `systole_client.otel` logger.
- **Names may still change.** They follow the [messaging conventions](https://opentelemetry.io/docs/specs/semconv/messaging/messaging-spans/) of version 1.46, which aren't stable yet.

## Tests

From this directory, with the package installed, run `python -m unittest` for the fake server. To test a local build as well, run `SYSTOLE_BIN=../../systole python -m unittest`. Each test starts its own server with temporary data. `SYSTOLE_OLD_BINS`, with commas between the paths, adds a test against older versions. The tracing tests need `opentelemetry-sdk` and skip without it.

```sh
python -m pip install mypy build opentelemetry-sdk
python -m mypy
python -m build
python bench.py ../../systole --count 512
```
