# Changes

## 0.5.0

A new dashboard, a client for Blood, and faster clients for TypeScript, Python and Rust. In the server only the dashboard changed. With the same server on one Linux machine, a worker of each of the three finishes 1.2 to 1.5 times as many jobs with 64 slots as before, 64 Rust tasks add 1.7 times as many, and 64 Python threads 3.4 times. [The numbers before and after](https://github.com/imranbarbhuiya/systole/pull/7), and [those of 0.5.0](bench/results/v0.5.0.md).

- **The dashboard is redesigned** for daily work. It starts with what needs a person: held jobs, failures grouped by their cause with one retry for all of them, paused queues and queues that fall behind. A job opens beside the list and tells what happened in order, a search box finds jobs by id or name, and each queue has its own chart.
- **A client and worker for [Blood](sdk/blood/README.md)**, the language Systole is written in. It adds, reads and manages jobs, and runs them with typed handlers, steps, sleeps, signals and held jobs. It works with every server so far. Add it with `blood pkg add`: the README has the rights it needs.
- **All workers get their next jobs in the answer to a finished one**, keep one claim open while they are idle, and use one timer for all leases. Before, only the TypeScript worker did the first two.
- **TypeScript**: plain HTTP on Node and Bun uses a small connection pool of its own on `node:net`. Request mocks, proxy variables and APM hooks don't see these calls unless you pass `fetch`. HTTPS still uses `fetch`.
- **TypeScript**: `ctx` can't be spread any more (`{ ...ctx }`). Destructure it or pass it on.
- **TypeScript**: Deno is no longer supported or tested. Node 22 and newer, Bun and runtimes with `fetch` are.
- **Python**: threads that add jobs at the same time share one request, and so do sync handlers that finish together.
- **Python**: a program that ends without `stop()` cuts off sync handlers that still run. Before, it waited for them.
- **Python**: an exception from a signal handler, such as Ctrl+C, no longer freezes a threaded `Client` that you go on using. On Python 3.14 it could freeze for good.
- **Rust**: jobs added at the same moment go to the server in one request. A `Client` now belongs to one Tokio runtime.
- **TypeScript, Python and Rust**: a job refused as `forbidden` no longer fails the jobs added at the same moment.

## 0.4.0

Faster, mostly for the TypeScript client. On one Linux machine, against 0.3.0: jobs are added 1.4 to 1.7 times as fast, completed 1.3 to 2.5 times as fast, and picked up in half the time. [Every number](bench/results/v0.4.0.md).

- **An idle worker keeps one claim open**, and gets a new job in the same write that adds it. This is `POST /v1/next`, which waits up to a quarter of the lease, at most 3 seconds. Only the TypeScript worker uses it so far, and it gets jobs ahead of idle workers that wait for events.
- **Finished jobs are replaced in the same request**: `POST /v1/complete` takes a `claim`.
- Adding jobs, single or in batches, takes less work in the server.
- **TypeScript client**: plain HTTP calls on Node use `node:http` instead of `fetch`, unless you pass a `fetch` or replace the global one. If it was replaced before the client was imported, pass it yourself.
- **TypeScript client**: `stop()` lets an open claim end, so stopping an idle worker can take up to 3 seconds, or 10 if the server hangs.
- Some refusals of an invalid body have another message, with the same status and code.

## 0.3.0

**Before you upgrade:** stop the server and copy the database with the files beside it (`systole.db*`). The first start of 0.3.0 changes the database, and older versions can't open it afterwards. Older servers refuse the new fields, so upgrade the server first. TypeScript clients before 0.3.0 can't read jobs that are `held` or `blocked`, so upgrade them before you use what makes such jobs.

- **Hold instead of retry.** For work that must not silently run twice, such as a payment: with `on_lost: "hold"`, a job whose worker or webhook got lost is `held` until a person settles, retries or cancels it. A worker can hold any job it is unsure about. If the lost worker comes back, it simply goes on.
- **Replace a waiting job.** `on_duplicate: "replace"` puts new values into the job that has the `unique_key`, as long as no worker has had it. Jobs can also be found, cancelled and started by their key.
- **Run a delayed job now**, also one that waits for its next retry.
- **Run a job when others are done.** `after` names up to 1,000 jobs, and `then` adds one job after a whole batch.
- **A token for each app**, for the queues you name and only to add, work, read or manage jobs or to read metrics. Jobs of other queues don't exist for it, in the API, the event stream, the dashboard or MCP. [How it works](docs/design.md#tokens-for-apps).
- **Backups of a running server**: `systole backup copy.db`, also over the network. The copy is checked before it is sent. [Nightly backups and restoring](docs/backups.md).
- **Alerts** in Slack, in Discord or at your own URL when jobs fail for good or are held: the first at once, then at most one message a minute with counts and the first ten jobs. They survive restarts and are sent again until they arrive. [How they work](docs/design.md#alerts-for-people).
- **Redact finished jobs**: remove payload, result, errors, steps and signals, by hand or by itself with a queue's `redact_after_ms`. The job stays in lists and counts. `keep_done_ms` and `keep_failed_ms` set how long a queue keeps its jobs. [What remains in the file and in backups](docs/backups.md#what-stays-after-deleting).
- **`traceparent`** on a job, checked and passed on with claims and webhooks, so that clients can join their traces.
- A payload, result, step or signal of exactly 1 MiB now fits: the request around it has 64 KiB more.
- The Docker image has root certificates, for `--allow-unaudited-tls`.
- Listing the jobs of one queue is much faster when there are many jobs.
- Finishing a job with a `unique_key` and deleting old jobs no longer get slower as the database grows.
- A webhook's lease lasts 35 s instead of 30, so an answer in the last second still counts on a slow server. The request still ends after 29 s.
- The dashboard shows held and blocked jobs and what a blocked job waits for. It can start a delayed job, and settle a held one.
- The command line has `run` and `settle`, agents have `run_job` and `settle_job`, and metrics count held attempts and held and blocked jobs.
- A job that failed because one it waited for was deleted no longer names that job in its error. Its `after` list still does.
- A `refresh` event after a large batch goes only to the listeners of its queues. There is a new error code, `forbidden`.
- Answers to an enqueue say whether a job was `replaced`. `counts` has `held` and `blocked`, and jobs have `on_lost` and `after`.
- **The TypeScript, Python and Rust clients** can do all of this. A handler that can't tell whether its work happened says so with `OutcomeUnknownError`, or `JobError::outcome_unknown` in Rust, and the job is held. A job with `on_lost: "hold"` is also held when `stop` or a shutdown cuts its handler off, so give those enough time, and its handler goes on through a network break. They still work with servers 0.1.0 and 0.2.0, where such a job fails for good instead.
- **Tracing with OpenTelemetry** in the TypeScript, Python and Rust clients: one trace from the request that adds a job, over every attempt, to the steps in it. Off unless you ask for it, and without a new dependency until then. How to turn it on: [TypeScript](sdk/typescript/README.md#tracing), [Python](sdk/python/README.md#tracing), [Rust](sdk/rust/README.md#tracing).
- All three clients can redact a job, set how long a queue keeps its jobs and when it redacts them, and give a job a `traceparent`. Handlers and webhook helpers show it. A job of a queue that redacts at once has the result `null`, or `None` in Python.
- New queues and schedules can't have a backslash in their name: no path could reach them. Existing ones keep working.
- **[Python client and worker](sdk/python/README.md)** for plain functions and asyncio. Install with `pip install systole-client`.
- **Postgres outbox** for the TypeScript client, `systole/outbox`: add a job in the same transaction as your own data. [How it works](sdk/typescript/README.md#postgres-outbox).
- **TypeScript client**: a finished result is always sent, even when the lease seems over, so work that still counts isn't repeated. A job state it doesn't know reads as `"unknown"` instead of making a whole list unreadable. The outbox takes `onLost`, `onDuplicate` and `after`. A slow answer to a claim no longer costs the lease. A sleep or a retry delay of more than ten years is an error that says so. Results may be exactly 1 MiB, and payloads in the outbox too.
- Error messages of the TypeScript and Rust clients no longer quote the query of a request, which can have a unique key or a group in it.
- **Rust client**: `retry_in` no longer turns a `fatal` error into one that is tried again. When a proxy refuses a result for its size, only that job fails, and for good. A handler no longer starts when its lease ran out before the claim was read.

## 0.2.0

**Before you upgrade from 0.1.0:** stop the server and copy the database with the files beside it (`systole.db*`). The first start of 0.2.0 changes the database, and 0.1.0 can't open it afterwards. Upgrade the server before a client uses `group`. Everything else works between 0.1.0 and 0.2.0 clients and servers.

- **Limits per customer.** Give jobs a `group` and set the queue's `max_active_per_group`. A customer at the limit doesn't hold up the others. Jobs can be listed by group.
- **Rust client and worker** for Tokio: `cargo add systole`.
- **Metrics per queue**: how long jobs wait and run, failures, expired leases, the oldest waiting job, webhook deliveries by result, commit times and sizes. [The list](docs/metrics.md).
- **A failed webhook says why**: which step failed, or the status it got. [What each error means](docs/webhooks.md#when-a-delivery-fails).
- **TypeScript client**: jobs added at the same time share a request. When the server refuses one result, only that job fails. A finished job is reported 1 to 2 ms sooner. Reusing the options object right after `enqueue` can no longer add a job twice.
- Completing a job no longer slows down as more jobs run.
- A refused push URL now says what is wrong with it. If queues have `https` URLs and the server starts without `--allow-unaudited-tls`, it names them.
- npm and crates.io packages are built and published by GitHub Actions, and npm shows where each came from.

## 0.1.0

The first release.
