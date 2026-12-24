# systole

The Rust client and worker for [Systole](https://github.com/imranbarbhuiya/systole), a background job server. For Tokio.

```sh
cargo add systole
cargo add serde --features derive
cargo add tokio --features macros,rt-multi-thread,signal
```

```rust,no_run
use serde::{Deserialize, Serialize};
use systole::{Client, Context, JobResult, NewJob, Worker};

#[derive(Serialize, Deserialize)]
struct Welcome {
    to: String,
}

async fn welcome(job: Welcome, ctx: Context) -> JobResult {
    println!("attempt {} for {}", ctx.attempt(), job.to);
    Ok(())
}

#[tokio::main]
async fn main() -> Result<(), systole::Error> {
    let client = Client::from_env()?; // reads SYSTOLE_URL and SYSTOLE_TOKEN

    let job = NewJob::new("mail").name("welcome").payload(&Welcome { to: "ada@example.com".into() });
    client.enqueue(job).await?;

    let worker = Worker::builder(client).queue("mail").handle("welcome", welcome).build()?;
    worker.run_until(tokio::signal::ctrl_c()).await;
    Ok(())
}
```

**Jobs can run more than once.** A worker that dies or loses its network makes its job run again. Use `ctx.id()` to make a repeat harmless.

## Client

| Call | Does |
|---|---|
| `enqueue(job)`, `enqueue_many(jobs)` | Add one job, or up to 1,000, all or none |
| `signal(id, name, &payload)` | Wake a job that waits for a signal |
| `job(id)`, `jobs(filter)`, `cancel(id)`, `retry(id)` | |
| `queues()`, `queue(name)`, `update_queue(name, settings)` | Pause, cap, rate limit or push |
| `schedules()`, `put_schedule(name, schedule)`, `delete_schedule(name)`, `run_schedule(name)` | Cron or fixed interval |

`Error` is one enum. `Error::Api` has the server's `Code`, such as `NotFound` or `Conflict`. `error.outcome_unknown()` tells whether a failed write may have happened all the same.

**Retries.** Reads and other calls that are safe to repeat are tried again after a network failure. `enqueue` is only when the job has a `unique_key`: without one, a lost answer could mean two jobs, so you get the error and decide. The key blocks duplicates only until its job finishes: a retry after that adds a second job, unless `unique_for` covers the retries. A signal that is sent again after a lost answer can reach a later run of the same job, if somebody retried the job by hand in between. A call that never got a connection did nothing, so that is always tried again.

**Groups.** `NewJob::group("customer-42")` with `QueueSettings::max_active_per_group(2)` keeps one customer from taking every worker. `JobFilter::new().queue("mail").group("customer-42")` lists their jobs. This needs server 0.2.

## Worker

It keeps one event stream open, claims when the server reports work, and never claims more jobs than it has free slots (`concurrency`, default 10).

A handler takes any `Deserialize` payload and returns `JobResult<T>` with any `Serialize` result. `?` works on every error, `anyhow::Error` included. An error or a panic fails the attempt, and the job runs again. (With `panic = "abort"`, a panic ends the whole program instead.)

- `JobError::fatal("no such user")` fails a job for good. So does a payload that doesn't fit its type.
- `JobError::from(error).retry_in(delay)` picks the delay.

**When a job has to stop**, because somebody cancelled it, another worker may have taken it over, or a shutdown ran out of time, `ctx.cancelled()` resolves with the reason. The handler can clean up and return. After `stop_grace` (default 3 s) its future is dropped where it waits.

**Shutdown** starts when the future you give to `run_until` resolves. Running jobs may finish for `shutdown_timeout` (default 25 s). Those that don't are stopped as above and go back to the server without using an attempt. Wait for `run_until` to return. Dropping the worker instead loses the results it has not sent yet, and those jobs run again.

Use `tokio::task::spawn_blocking` for work that blocks. A handler that blocks its thread can't be stopped, and can hold up the heartbeats that keep its job.

Pass `on_error` to send errors to your logger. By default they go to standard error.

## Workflows

```rust
use std::time::Duration;
use systole::{Context, JobResult};

# #[derive(serde::Serialize, serde::Deserialize)] struct Charge;
# async fn pay(order: &str, idempotency_key: &str) -> Result<Charge, std::io::Error> { Ok(Charge) }
# async fn refund(charge: &Charge) -> Result<(), std::io::Error> { Ok(()) }
# async fn ship(order: &str) -> Result<(), std::io::Error> { Ok(()) }
async fn order(order: String, ctx: Context) -> JobResult<&'static str> {
    let charge = ctx.step("charge", async { Ok(pay(&order, ctx.id()).await?) }).await?;

    let day = Duration::from_secs(86_400);
    let approved_by: Option<String> = ctx.wait_for_signal("approval", day).await?;
    if approved_by.is_none() {
        ctx.step("refund", async { Ok(refund(&charge).await?) }).await?;
        return Ok("nobody approved it");
    }

    ctx.sleep("cool-off", Duration::from_secs(60)).await?;
    ctx.step("ship", async { Ok(ship(&order).await?) }).await?;
    Ok("shipped")
}
```

Approve it from anywhere with `client.signal(id, "approval", "ada").await?`.

`sleep` and `wait_for_signal` park the job, which then holds no worker. The handler's future is dropped right there. When the job wakes, **the handler starts again from the top**, and saved steps return their results without running. So:

- Put every side effect in a step. A crash between the effect and its save repeats that step.
- Give each step and sleep its own key. In a loop, add the index.
- Don't park inside a step, or while one runs.
- Parking ends the whole handler, also from inside `select!` or a spawned task.
- A wait that timed out stays `None`, even if the signal comes later.

## Push queues

```rust,no_run
# fn f(headers: http::HeaderMap, body: &[u8]) -> Result<(), Box<dyn std::error::Error>> {
let webhook = systole::Webhook::new(&std::env::var("SYSTOLE_WEBHOOK_SECRET")?)?;
let job = webhook.verify(&headers, body)?;
# Ok(()) }
```

It refuses a request unless your server signed it within the last five minutes. Use the raw body.

## Features and versions

- `rustls-tls` (default): `https` servers, with the operating system's certificates. Building it needs a C compiler. Without it, `default-features = false`, the client only speaks `http`.
- Needs Rust 1.88 or newer. Raising that is a minor release.
- Works with servers from 0.1.0. It ignores answer fields it doesn't know.

## Example and tests

[`examples/approval.rs`](https://github.com/imranbarbhuiya/systole/blob/main/sdk/rust/examples/approval.rs) is a refund that a person has to approve.

The tests in the [repository](https://github.com/imranbarbhuiya/systole/tree/main/sdk/rust) run against a real server, which they also kill:

```sh
SYSTOLE_BIN=/path/to/systole cargo test
```

Set `SYSTOLE_OLD_SERVER=1` as well for a server before 0.2.
