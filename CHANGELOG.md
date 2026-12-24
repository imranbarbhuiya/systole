# Changes

## 0.2.0

**Before you upgrade from 0.1.0:** stop the server and copy the database with the files beside it (`systole.db*`). The first start of 0.2.0 changes the database, and 0.1.0 can't open it afterwards. Upgrade the server before a client uses `group`. Everything else works between 0.1.0 and 0.2.0 clients and servers.

- **Limits per customer.** Give jobs a `group` and set the queue's `max_active_per_group`. A customer at the limit doesn't hold up the others. Jobs can be listed by group.
- **Rust client and worker** for Tokio: `cargo add systole`.
- **Metrics per queue**: how long jobs wait and run, failures, expired leases, the oldest waiting job, webhook deliveries by result, commit times and sizes. [The list](docs/metrics.md).
- **A failed webhook says why**: which step failed, or the status it got. [What each error means](docs/webhooks.md#when-a-delivery-fails).
- **TypeScript client**: jobs added at the same time share a request. When the server refuses one result, only that job fails. Jobs without a `uniqueKey` are never sent twice when you reuse the options object.
- Completing a job no longer slows down as more jobs run.
- An `https` push URL is refused when you save it, unless the server runs with `--allow-unaudited-tls`. At startup the server names queues that already have one.
- npm and crates.io packages are built and published by GitHub Actions, and npm shows where each came from.

## 0.1.0

The first release.
