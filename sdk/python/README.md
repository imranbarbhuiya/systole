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

In a web app, use `async with worker:` around the lifespan's `yield`. In a plain script, `with worker:` starts it in the background and stops it on exit. Both workers run plain `def` handlers in threads with a `Context`. Use `async def` with `AsyncWorker` and `AsyncContext`. Keep blocking calls out of async functions.

## Client

| Call | Does |
|---|---|
| `enqueue(queue, payload, name=...)` | Add a job. Any JSON value works |
| `enqueue_many([{"queue": "mail"}, ...])` | Add up to 1,000 jobs, all or none |
| `get_job(id)`, `list_jobs(queue=..., before=...)` | Get one job or a page, newest first |
| `cancel(id)`, `retry(id)`, `signal(id, name, payload)` | Stop, restart or wake a job |
| `list_queues()`, `get_queue(name)`, `update_queue(name, ...)` | Pause, limit or push |
| `list_schedules()`, `put_schedule(name, job, cron=...)`, `delete_schedule(name)`, `run_schedule(name)` | Cron or `every_ms` |

A missing job gives `None`. Failed requests raise `SystoleError`. Check `code`, `status` and `outcome_unknown`. A write may have gone through if a reply was lost or unreadable. Even if the next try is refused, `outcome_unknown` stays true.

Concurrent enqueues share requests. Each succeeds or fails on its own. After a lost reply the client retries reads and other safe calls. It retries enqueues only when every job has a `unique_key`. The key lasts until the job finishes. Set `unique_for_ms` too if it could finish before a retry.

For per-customer limits, use `client.update_queue("mail", max_active=10, max_active_per_group=2)`. Pass `group` to enqueue, job filters and schedule templates. Read it on a job or as `ctx.group`. Jobs without a group only share the queue limit.

Pass `validators={"welcome": Welcome.model_validate}` to the client, or use any function that takes a JSON value and raises on invalid input. The client checks the input and sends it unchanged. The handler receives the validator's return value. Invalid payloads fail without a retry.

## Workers and workflows

In the main thread, the first SIGTERM or SIGINT asks `worker.run()` to stop. A second signal goes to the previous handler. If the claim or event loop fails unexpectedly, `run()` raises the error after stopping.

`stop(timeout=25)` stops claiming and gives running jobs that many seconds to finish. After that, `ctx.check_cancelled()` raises `WorkerStoppedError`. Let it through to give the job back without spending an attempt. After one more second the worker releases outstanding leases to expire. Calling `stop()` from a handler requests shutdown and lets that handler finish.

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

For push queues, `verify_webhook(secret, headers, raw_body)` checks the signature and timestamp before returning a job. Give it the original bytes. The default tolerance is five minutes. Use the id and attempt to spot repeats.

## Tests

From this directory, with the package installed, run `python -m unittest` for the fake server. To test a local build as well, run `SYSTOLE_BIN=../../systole python -m unittest`. Each test starts its own server with temporary data.

```sh
python -m pip install mypy build
python -m mypy
python -m build
python bench.py ../../systole --count 512
```
