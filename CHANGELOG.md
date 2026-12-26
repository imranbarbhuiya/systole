# Changes

## 0.5.0

The first announced version. Versions 0.1 to 0.4 were for trying things out, and [their notes](https://github.com/imranbarbhuiya/systole/releases) stay with their releases.

**The server** is one program with one SQLite file. It has:

- queues with priorities, delays, retries with backoff, rate limits, a cap on running jobs and on those of each customer, and duplicate protection
- schedules with cron or fixed intervals, in any time zone
- jobs that wait for others, one by one or for a whole batch
- workflows that save each step, sleep for days, wait for a signal, and go on after a crash
- jobs that are held for a person instead of run again, when a worker dies in the middle of them
- [push queues](docs/webhooks.md) that send jobs as signed webhooks
- [alerts](docs/design.md#alerts-for-people) in Slack, in Discord or at your own URL when jobs fail for good or are held
- [a token for each app](docs/design.md#tokens-for-apps), for its own queues and for what it does there
- [backups](docs/backups.md) while it runs, and private data that is removed when a job is done
- a live dashboard, [metrics](docs/metrics.md) for Prometheus, a command line, and an MCP server for AI agents

**The clients** for [TypeScript](sdk/typescript/README.md), [Python](sdk/python/README.md), [Rust](sdk/rust/README.md) and [Blood](sdk/blood/README.md) add and manage jobs, and have a worker with workflows. Those for TypeScript, Python and Rust can also trace jobs with OpenTelemetry. The TypeScript client has [an outbox for Postgres](sdk/typescript/README.md#postgres-outbox). Any other language can use the [HTTP API](docs/design.md#http-api).

A confirmed job is on disk before the answer. A job can run more than once, if a worker dies or loses its network. [How fast it is](bench/results/v0.5.0.md).
