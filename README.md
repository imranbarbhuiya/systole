# Systole

A background job server in one small program. Jobs live in one SQLite file, and any language can use it over HTTP. No Redis, no Postgres.

> **Early.** Systole is written in [Blood](https://github.com/anomalyco/blood), a language that is itself pre-alpha. It is tested hard, but nobody has run it in production yet.

- **Queues** with priorities, delays, retries with backoff, rate limits, a cap on running jobs, and duplicate protection.
- **Schedules** with cron or fixed intervals, in any time zone.
- **Jobs that wait for others**, one by one or for a whole batch.
- **Workflows** that save each step, sleep for days, wait for a person's approval, and go on after a crash.
- **Push queues** that POST signed webhooks, so you don't need a worker.
- **A live dashboard**, [Prometheus metrics](docs/metrics.md), and an MCP server for AI agents, all built in.

## Start

Get it for macOS (`macos-arm64`, version 15 or newer) or Linux (`linux-amd64`, `linux-arm64`):

```sh
curl -fsSL https://github.com/imranbarbhuiya/systole/releases/latest/download/systole-macos-arm64.tar.gz | tar xz
./systole serve
```

Or with Docker, which needs a token because it listens to other machines:

```sh
docker run -p 7717:7717 -v systole:/data -e SYSTOLE_TOKEN=change-me ghcr.io/imranbarbhuiya/systole:latest
```

Open http://127.0.0.1:7717 for the dashboard, and add a job:

```sh
curl http://127.0.0.1:7717/v1/jobs -H 'content-type: application/json' \
  -d '{"queue":"mail","name":"welcome","payload":{"to":"ada@example.com"}}'
```

## Run jobs

With the [TypeScript client](sdk/typescript/README.md), `npm install systole`:

```ts
import { Systole, Worker, defineJobs, payload } from "systole";

const systole = new Systole({ jobs: defineJobs({ welcome: payload<{ to: string }>() }) });

new Worker(systole, {
  queues: ["mail"],
  handlers: {
    welcome: async ({ to }, ctx) => {
      await ctx.step("send", () => sendWelcome(to));
      await ctx.sleep("a-day", 24 * 60 * 60 * 1000);
      await ctx.step("tips", () => sendTips(to));
    },
  },
}).start();
```

If your data is in Postgres, the client's [outbox](sdk/typescript/README.md#postgres-outbox) adds a job only if your transaction commits (from 0.3.0, not released yet).

With the [Rust client](sdk/rust/README.md), `cargo add systole`: the same client, worker and workflows for Tokio, with your own `serde` types.

The [Python client and worker](sdk/python/README.md) work with plain functions and asyncio. Install with `pip install systole-client` and import from `systole_client` (from 0.3.0, not released yet).

From any other language, a worker is three calls: `POST /v1/claim`, do the work, `POST /v1/jobs/{id}/complete` or `/fail`. `GET /v1/events` tells it when to claim. The [HTTP API](docs/design.md#http-api) has every route.

## Limits per customer

Give jobs in a shared queue a `group` so a busy customer leaves room for others. This example allows two running jobs per customer and ten across the queue.

```sh
curl -X PUT http://127.0.0.1:7717/v1/queues/mail -H 'content-type: application/json' \
  -d '{"max_active":10,"max_active_per_group":2}'
./systole enqueue mail '{"to":"ada@example.com"}' --group customer-42
```

When a group is full, its jobs stay ready and workers take the next eligible job. Jobs without a group only share the queue limit. Set the group limit to zero to remove it.

## Jobs that must not run twice

If a worker dies in the middle of a payment, did the customer pay? Systole can't know, and by default it runs the job again. With `"on_lost": "hold"` it stops and waits for you instead:

```sh
./systole enqueue payments '{"order":42}' --on-lost hold
./systole jobs --state held
./systole settle 1    # the payment went through
./systole retry 1     # it did not: run the job again
```

If the worker only lost its network, it can still finish the job when it comes back. [Webhooks](docs/webhooks.md#when-a-request-must-not-be-sent-twice) can be held too.

## Jobs after other jobs

Add a batch and one job that runs when all of it is done:

```sh
curl http://127.0.0.1:7717/v1/jobs/batch -H 'content-type: application/json' \
  -d '{"jobs":[{"queue":"resize","payload":1},{"queue":"resize","payload":2}],"then":{"job":{"queue":"publish"}}}'
```

Or name the jobs: `./systole enqueue publish --after 12,13`. If one of them fails, the job keeps waiting, because a retry can still complete that one. `"when": "finished"` runs it however they end.

## A token for each app

`SYSTOLE_TOKEN` opens everything. Give each app its own token instead, for its queues and for what it does there (from 0.3.0, not released yet):

```sh
./systole token add shop --queue mail --queue 'billing-*' --access enqueue,read
```

This prints the token once. To the app, all other queues and their jobs don't exist. There is also `work` for workers, `manage` to cancel, retry or pause, and `metrics`. `token list` shows what there is, and `token remove shop` ends it at once. [All the rules](docs/design.md#tokens-for-apps).

## Alerts

Hear of jobs that failed for good or are held, in Slack, in Discord or at your own URL (from 0.3.0, not released yet):

```sh
curl -X PUT http://127.0.0.1:7717/v1/alerts/ops -H 'content-type: application/json' \
  -d '{"url":"http://127.0.0.1:9001/services/T000/B000/XXXX","format":"slack"}'
```

The first failure is told at once, and what follows in one message a minute, with counts and the first ten jobs. [Slack and Discord need `https`, so set up a local proxy](docs/webhooks.md#alerts-to-slack-and-discord). [How alerts work](docs/design.md#alerts-for-people).

## Private data

Finished jobs stay for a day, failed ones for a week. A queue can have times of its own, and can drop what is private sooner (from 0.3.0, not released yet):

```sh
curl -X PUT http://127.0.0.1:7717/v1/queues/mail -H 'content-type: application/json' \
  -d '{"redact_after_ms":0,"keep_done_ms":3600000}'
```

Jobs in `mail` now lose their payload, result, steps and errors the moment they finish, and their row an hour later if they completed. `./systole redact 12` does it to one finished job. Names, groups, keys and workers stay, so keep private data out of them. [What remains in the file and in backups](docs/backups.md#what-stays-after-deleting).

## Backups

`./systole backup copy.db` downloads a checked copy of the database while jobs go on (from 0.3.0, not released yet). [Every night, to other storage, and how to restore](docs/backups.md).

## What it promises

- **A confirmed job is never lost.** The server answers only after the job is flushed to disk. Tests cut the power at every disk write, and kill the server under load.
- **A job can run more than once**, if a worker dies or loses its network. Use the job's id to make repeats harmless, or [hold the job](#jobs-that-must-not-run-twice). No queue can honestly promise "exactly once" for your side effects.
- **An old worker can't overwrite a new one.** Every claim gets its own lease.

## How it compares

Medians of five runs on one GitHub Linux machine, with 16 clients or workers:

| | Enqueue/s | Complete/s | Pickup p50 | Server memory, peak | Download | Confirmed jobs lost after `kill -9` |
|---|---:|---:|---:|---:|---:|---:|
| Systole 0.2.0 | 7,907 | 3,532 | 2.7 ms | 94 MiB | 4.1 MiB | 0 |
| BullMQ, Redis flushing every write | 🛡️ **10,304** | 🛡️ **7,163** | 1.6 ms | 136 MiB | 56 MiB | 0 |
| BullMQ, Redis defaults | 22,501 | 🏆 **13,494** | 0.7 ms | 93 MiB | 56 MiB | all |
| Faktory | 🏆 **26,754** | 8,480 | 🏆 **0.5 ms** | 🏆 **60 MiB** | 13 MiB | all |
| beanstalkd, flushing every write | 5,511 | 4,794 | 🛡️ **0.6 ms** | 🛡️ **83 MiB** | 🏆 **0.1 MiB** | 0 |
| River | 5,424 | 5,452 | 1.9 ms | 719 MiB | 162 MiB | 0 |
| Graphile Worker | 2,431 | 3,629 | 1.9 ms | 335 MiB | 162 MiB | 0 |
| pg-boss | 1,903 | 3,593 | 3.6 ms | 468 MiB | 162 MiB | 0 |

🏆 is the best. If that one lost jobs, 🛡️ is the best that lost none.

"All" means about 1,100 jobs in each run, added seconds before the kill: those setups save to disk only now and then. Memory and download are the server with its store, so Postgres or Redis for most. Systole completes jobs slowest here with 1 or 16 workers (354/s with one). With 64 it reaches 7,253/s, ahead of beanstalkd and Graphile Worker. [Every number, with ranges](bench/results/v0.2.0.md), and [how to run it yourself](bench/README.md).

**Pick something else if** you need several servers for failover (Systole is one process on one machine), jobs that commit together with your Postgres data (River, Graphile Worker or pg-boss), or years of production use (Sidekiq, BullMQ, Celery).

## Security

It listens on `127.0.0.1` unless you set `SYSTOLE_TOKEN`. There is no TLS yet, so put Caddy or nginx in front of it on a network. Push queues send to `http` addresses only, because nobody has audited Blood's TLS yet. [Reach `https` receivers through a small local proxy](docs/webhooks.md), or accept the risk with `--allow-unaudited-tls`. Payloads are stored as plain text. Report problems through [a private advisory](https://github.com/imranbarbhuiya/systole/security/advisories/new).

## Build it yourself

Install [Blood](https://github.com/anomalyco/blood) 0.0.20 and Clang 16 or newer, then:

```sh
blood pkg fetch
blood test --timeout 240 pkg/ apps/
blood build systole.app.main -o systole
```

[docs/design.md](docs/design.md) explains how it works and why. MIT licensed.
