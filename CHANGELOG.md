# Changes

## 0.3.0 (not released)

- **[Python client and worker](sdk/python/README.md)** for plain functions and asyncio. Install with `pip install systole-client`.
- **Postgres outbox** for the TypeScript client, `systole/outbox`: add a job in the same transaction as your own data. [How it works](sdk/typescript/README.md#postgres-outbox).
- **TypeScript client**: a finished result is always sent, even when the lease seems over, so work that still counts isn't repeated. A slow answer to a claim no longer costs the lease. A sleep or a retry delay of more than ten years is an error that says so. Results may be exactly 1 MiB.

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
