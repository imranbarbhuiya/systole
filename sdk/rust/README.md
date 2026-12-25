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
| `enqueue_many_then(jobs, then, when)` | The same, and one more job that runs after them |
| `signal(id, name, &payload)` | Wake a job that waits for a signal |
| `job(id)`, `jobs(filter)`, `cancel(id)`, `retry(id)` | |
| `run_job(id)` | Start a delayed job now, or one that waits for its next retry |
| `settle(id, &result)` | Complete a held job by hand |
| `redact(id)` | Remove the private data of a finished job |
| `job_by_key(queue, key)`, `run_by_key(queue, key)`, `cancel_by_key(queue, key)` | The same for the job that has a `unique_key` now |
| `queues()`, `queue(name)`, `update_queue(name, settings)` | Pause, cap, rate limit or push |
| `schedules()`, `put_schedule(name, schedule)`, `delete_schedule(name)`, `run_schedule(name)` | Cron or fixed interval |

`Error` is one enum. `Error::Api` has the server's `Code`, such as `NotFound` or `Conflict`. `error.outcome_unknown()` tells whether a failed write may have happened all the same.

**Concurrent enqueues.** When idle, `Client::enqueue` sends directly on the caller's own task. Calls that overlap are merged into `/v1/jobs/batch` requests without waiting on a timer: up to 1,000 jobs or 8 MiB per request, with up to four requests in flight at once (separately for keyed and unkeyed jobs). A single refused job (`Invalid`, `TooLarge`, `Conflict`, `Forbidden`, or a proxy `413`) is isolated by halving so its neighbours still succeed. Because queued calls wait for one of the four request slots, a call under heavy load may wait behind earlier batches beyond its own per-request timeout.

**One runtime per client.** A `Client` belongs to one Tokio runtime (both its HTTP connections and its enqueue batcher are bound to that runtime). Create a separate `Client` for each runtime.

**Retries.** Reads and other calls that are safe to repeat are tried again after a network failure. `enqueue` is only when the job has a `unique_key`: without one, a lost answer could mean two jobs, so you get the error and decide. The key blocks duplicates only until its job finishes: a retry after that adds a second job, unless `unique_for` covers the retries. A signal that is sent again after a lost answer can reach a later run of the same job, if somebody retried the job by hand in between. A call that never got a connection did nothing, so that is always tried again.

`cancel`, `retry`, `run_job`, `settle` and the writes by key are not repeated after a lost answer, because by then they could hit something else: the next job with that key, or a later attempt. If `outcome_unknown()` is true, look at the job before you try again.

**Groups.** `NewJob::group("customer-42")` with `QueueSettings::max_active_per_group(2)` keeps one customer from taking every worker. `JobFilter::new().queue("mail").group("customer-42")` lists their jobs. This needs server 0.2.

The next two need server 0.3. Older ones refuse these options as `Code::Invalid`.

**Replace a waiting job.** With `unique_key("digest:42").on_duplicate(OnDuplicate::Replace)`, a job that has this key and that no worker has had yet gets the new values, and the answer says `replaced`. Otherwise nothing changes, as without the option. The last write wins: a call that is repeated after a lost answer can undo values that somebody else wrote in between.

**Run a job after others.** `after([a.id, b.id], When::Completed)` keeps a job `Blocked` until all of them have completed. If one fails or is cancelled, it stays blocked, because a retry can still complete that one. With `When::Finished` it runs however they ended, and its handler sees that in `ctx.info().after`. `after` can't go with a delay or in a schedule. `enqueue_many_then` adds a job after a whole batch. It is repeated after a lost answer only if every job and the last one have a `unique_key`.

### Remove private data

This needs server 0.3 too.

```rust
use std::time::Duration;
use systole::QueueSettings;

# async fn f(client: systole::Client, id: &str) -> Result<(), systole::Error> {
client.redact(id).await?;

let day = Duration::from_secs(86_400);
let settings = QueueSettings::new().redact_after(Duration::ZERO).keep_done(day).keep_failed(day * 7);
client.update_queue("mail", settings).await?;
# Ok(()) }
```

Redacting removes the payload, result, errors, steps and signals of a finished job for good. The job stays in lists and counts, with `redacted: true`, and can't be retried. With `redact_after` a queue does it by itself, that long after a job finished. With zero it happens at once, so the result of such a job always reads as `null`: parse it as an `Option`, or save it somewhere else.

`keep_done` and `keep_failed` say when the queue deletes its jobs. `None` turns any of the three off again.

## Worker

It keeps one event stream open, claims when the server reports work, and never claims more jobs than it has free slots (`concurrency`, default 10).

A handler takes any `Deserialize` payload and returns `JobResult<T>` with any `Serialize` result. `?` works on every error, `anyhow::Error` included. An error or a panic fails the attempt, and the job runs again. (With `panic = "abort"`, a panic ends the whole program instead.)

- `JobError::fatal("no such user")` fails a job for good. So does a payload that doesn't fit its type.
- `JobError::from(error).retry_in(delay)` picks the delay.

**When a job has to stop**, because somebody cancelled it, another worker may have taken it over, or a shutdown ran out of time, `ctx.cancelled()` resolves with the reason. The handler can clean up and return. After `stop_grace` (default 3 s) its future is dropped where it waits.

**Shutdown** starts when the future you give to `run_until` resolves. An idle worker lets its open request for a job finish and returns any jobs it gets without using an attempt, which can wait up to 3 seconds (a quarter of a lease, capped at 3 s), or 10 seconds if the server doesn't answer, even with a zero `shutdown_timeout` and `stop_grace`. Running jobs may finish for `shutdown_timeout` (default 25 s). Those that don't are stopped as above and go back to the server without using an attempt. A job with `OnLost::Hold` was cut off in the middle then, so it is `Held` instead, and a person has to decide: give `shutdown_timeout` enough time for such jobs. Only a result or a `JobError::fatal` from its handler still counts. Wait for `run_until` to return. Dropping the worker instead loses the results it has not sent yet, and those jobs run again.

Use `tokio::task::spawn_blocking` for work that blocks. A handler that blocks its thread can't be stopped, and can hold up the heartbeats that keep its job.

Pass `on_error` to send errors to your logger. By default they go to standard error.

### When you don't know whether it happened

A payment request that times out may have gone through. If a second try could pay twice, don't let the job run again by itself:

```rust
use systole::{Context, JobError, JobResult};

# #[derive(Debug)] enum Refusal { NoAnswer, NoMoney }
# impl std::fmt::Display for Refusal { fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result { write!(f, "{self:?}") } }
# impl std::error::Error for Refusal {}
# async fn pay(order: &str) -> Result<String, Refusal> { Ok(order.into()) }
async fn payout(order: String, _ctx: Context) -> JobResult<String> {
    match pay(&order).await {
        Err(error @ Refusal::NoAnswer) => Err(JobError::outcome_unknown(error)),
        answer => Ok(answer?), // It surely didn't happen, so an ordinary retry is fine.
    }
}
```

`JobError::outcome_unknown` makes the job `Held`. It stays so until somebody calls `settle`, `retry` or `cancel`. `?` passes it on. An error that you make from its text is an ordinary one again. The server has to hear of it, though: if it can't be reached until the lease is over, an ordinary job runs again. Only `OnLost::Hold` rules that out. `on_error` gets the error in any case, also when the job was cancelled meanwhile.

The worker never decides this for you. Look for it where a request changes something elsewhere and you got no clear answer: a timeout, a closed connection, a 502 or 504 from a proxy, an `Error` whose `outcome_unknown()` is true, or a request that you dropped when `ctx.cancelled()` resolved. A server before 0.3 can't hold jobs, so there the job fails for good instead.

For a worker that dies in the middle, add the job with `on_lost(OnLost::Hold)`. It is then held when its lease ends, instead of running again. Its last worker may still finish it, as long as nobody else settled it. So the worker lets such a handler go on through a network break, and sends its result when the server is back. No new step starts until then. In a handler, `ctx.info().on_lost` says which kind of job it is.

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

`job.traceparent` has the trace context of the job, if it was added with one.

## Tracing

With the `tracing` feature, one trace shows the request that added a job and every attempt that ran it. Needs server 0.3, since older ones refuse a job with a `traceparent`.

The spans are those of the [`tracing`](https://docs.rs/tracing) crate, with the names and fields that [`tracing-opentelemetry`](https://docs.rs/tracing-opentelemetry) turns into OpenTelemetry's. A few lines in your app carry the trace to the server and back. They are in your app because OpenTelemetry's crates change their types every few months, and this way you choose their versions.

```sh
cargo add systole --features tracing
cargo add tracing tracing-subscriber tracing-opentelemetry opentelemetry opentelemetry_sdk
```

```rust
# #[cfg(feature = "tracing")] mod app {
use std::collections::HashMap;

use opentelemetry::{propagation::TextMapPropagator, trace::TracerProvider};
use opentelemetry_sdk::{propagation::TraceContextPropagator, trace::SdkTracerProvider};
use systole::{Client, TraceContext};
use tracing::Span;
use tracing_opentelemetry::OpenTelemetrySpanExt;
use tracing_subscriber::layer::SubscriberExt;

struct Otel;

impl TraceContext for Otel {
    fn traceparent(&self, span: &Span) -> Option<String> {
        let mut headers = HashMap::new();
        TraceContextPropagator::new().inject_context(&span.context(), &mut headers);
        headers.remove("traceparent")
    }

    fn set_parent(&self, span: &Span, traceparent: &str) {
        let headers = HashMap::from([("traceparent".to_owned(), traceparent.to_owned())]);
        let _ = span.set_parent(TraceContextPropagator::new().extract(&headers));
    }
}

pub fn start() -> Result<Client, Box<dyn std::error::Error>> {
    let provider = SdkTracerProvider::builder().build(); // add your exporter here
    let layer = tracing_opentelemetry::layer().with_tracer(provider.tracer("my-app"));
    tracing::subscriber::set_global_default(tracing_subscriber::registry().with(layer))?;
    Ok(Client::builder().tracing(Otel).build()?)
}
# }
# #[cfg(feature = "tracing")] app::start().unwrap();
```

The client's workers are traced too. Without the feature or without `.tracing(…)`, there are no spans.

| Span | Kind | Around |
|---|---|---|
| `send {queue}` | producer | One `enqueue` |
| `create {queue}` | producer | Each job of an `enqueue_many` or `enqueue_many_then` |
| `send {queue}` | client | The request of such a batch. It links to its jobs |
| `process {queue}` | consumer | One attempt, as a child of the span that added the job |
| `step {key}` | internal | A step that really runs, not one that was saved |

In a handler, the attempt is the current span, so your own spans go under it. A task that you spawn needs [`in_current_span`](https://docs.rs/tracing/latest/tracing/trait.Instrument.html) for that, as always. The attempt's `systole.job.outcome` says how it ended. `failed` is the only one that is an error, and it has the exception. The others are `completed`, `sleeping`, `waiting`, `held`, `cancelled`, `released` when a worker that stops gave the job back, and `lease_lost`. A workflow that wakes up is a new span in the same trace.

- **What is in a span:** the queue, the job's id and name, the attempt, the worker, step keys and the text of errors. Never payloads, results, groups or unique keys. So keep private data out of names and error messages.
- **Your own `NewJob::traceparent`** wins. That job gets no producer span. A handler reads it as `ctx.info().traceparent`, also without the feature.
- **`tracestate` is dropped**, because the server doesn't store it. Baggage isn't sent either.
- **Sampling** follows the span that added the job, with the usual parent-based sampler.
- **Filters:** the spans have the target `systole` and the level `INFO`, and exceptions are events of the level `ERROR`. If a filter hides them, jobs still belong to your own span, but attempts aren't seen.
- **A subscriber that panics** never fails or repeats a job, unless you build with `panic = "abort"`.
- **Names may still change.** They follow the [messaging conventions](https://opentelemetry.io/docs/specs/semconv/messaging/messaging-spans/) of version 1.46, which aren't stable yet.

## Features and versions

- `rustls-tls` (default): `https` servers, with the operating system's certificates. Building it needs a C compiler. Without it, `default-features = false`, the client only speaks `http`.
- `tracing`: spans, as above. Off by default.
- Needs Rust 1.88 or newer. Raising that is a minor release.
- Works with servers from 0.1.0. It ignores answer fields it doesn't know.

## Examples and tests

[`examples/approval.rs`](https://github.com/imranbarbhuiya/systole/blob/main/sdk/rust/examples/approval.rs) is a refund that a person has to approve. [`examples/payout.rs`](https://github.com/imranbarbhuiya/systole/blob/main/sdk/rust/examples/payout.rs) holds payouts whose outcome is unknown.

The tests in the [repository](https://github.com/imranbarbhuiya/systole/tree/main/sdk/rust) run against a real server, which they also kill:

```sh
SYSTOLE_BIN=/path/to/systole cargo test
```

For an older server, set `SYSTOLE_OLD_SERVER` to its version as well, such as `0.1.0`.
