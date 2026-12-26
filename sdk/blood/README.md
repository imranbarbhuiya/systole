# systole

The Blood client and worker for [Systole](https://github.com/imranbarbhuiya/systole), a background job server. Tested with Blood 0.0.20 and 0.0.23.

A package gets no more rights than you give it. These `grants` go into your `package.blood` first. All of them are for Blood's own `http`, which the client is built on:

```blood
Package {
    name: "mail"
    version: "0.1.0"
    entry: "mail.main"
    grants: [
        Grant { via: ["systole", "http"], caps: [.Clock, .Fs, .Net, .Process, .Random, .Scheduler] }
        Grant { via: ["systole", "http", "schedule"], caps: [.Clock] }
        Grant { via: ["systole", "http", "tls"], caps: [.Fs] }
        Grant { via: ["systole", "http", "tls.io"], caps: [.Fs, .Net] }
    ]
}
```

Then add the client, from any [release](https://github.com/imranbarbhuiya/systole/releases) after 0.4.0. It needs the `--name`:

```sh
blood pkg add github:imranbarbhuiya/systole@vX.Y.Z --name systole --path sdk/blood --caps Clock,Fs,Net,Process,Random,Scheduler,Stdio
```

If a right is missing, this changes nothing and prints what to add.

`Process` is for signals, which stop a worker, and `Stdio` for errors on standard error. The client itself doesn't use files or the network: `Fs` and `Net` are there because it has to have what it passes on to `http`. It can't read the environment.

This is a whole program. `mail add ada@example.com` adds a job, and `mail work` runs the jobs:

```blood
namespace mail

@derive(std.Json)
pub struct Welcome { to: str }

@derive(std.Json)
pub struct Receipt { message_id: str }

/// The jobs of this program. Each function handles the jobs with its name.
@derive(systole.Jobs)
pub shareable service Mail {
    fn welcome(mut job: systole.Job, input: Welcome) -> Receipt fails { systole.Error }
}

/// How they are done. What a handler needs, such as a database, goes in `needs`.
pub layer Mail.Live: Mail needs { systole.Client } {
    fn welcome(mut job: systole.Job, input: Welcome) -> Receipt fails { systole.Error } {
        // The step runs once. When the job starts again after the sleep, it gets the saved result.
        let message_id: str = job.step("send") { send_mail(input.to) }?
        job.sleep("pause", std.time.millis(200))?
        job.progress(100)?
        Receipt { message_id }
    }
}

priv fn send_mail(to: str) -> str { "message-to-$to" }

/// `mail add <address>` adds a job. `mail work` works until SIGINT or SIGTERM.
fn main() needs { std.sys.Env } fails { systole.Error, std.sys.IoError } {
    let config = systole.Config.from_vars { name => std.sys.Env.var(name) }
    provide { systole.Host, http.Client.Reactor(systole.http_config()), systole.Client.Live(config), Mail.Live, Mail.Handlers } {
        match std.sys.Env.arg(0) ?? "" {
            "add" => {
                let job = Mail.Job.welcome("mail", Welcome { to: std.sys.Env.arg(1) ?? "ada" })
                std.sys.Stdio.write_out("${systole.Client.enqueue(job)?.id}\n")?
            },
            "work" => systole.Worker { queues: ["mail"] }.run()?,
            _ => std.sys.Stdio.eprintln("usage: mail add <address> | mail work"),
        }
    }
}
```

**Jobs can run more than once.** A worker that dies or loses its network makes its job run again. Use `job.info.id` to make a repeat harmless.

The address comes from `SYSTOLE_URL` and `SYSTOLE_TOKEN`, or set the fields of `systole.Config` yourself. `https` is refused unless you set `allow_unaudited_tls`, because nobody has audited Blood's TLS yet. Use `http` on one machine or a private network, or through a local proxy.

`systole.http_config()` lets the program's `http.Client` speak plain `http` and reach private addresses. Handlers that use `http.Client` get the same rights, which is too much if they fetch addresses that come from outside. Give them one of their own:

```blood
fn main() needs { std.sys.Env } fails { systole.Error, std.sys.IoError } {
    let config = systole.Config.from_vars { name => std.sys.Env.var(name) }
    provide { systole.Host, http.Client.Reactor(systole.http_config()), systole.Client.Live(config) } {
        // What the handlers get: `https` only, and no private addresses.
        provide { http.Client.Reactor(http.ClientReactorConfig {}), Mail.Live, Mail.Handlers } {
            systole.Worker { queues: ["mail"] }.run()?
        }
    }
}
```

## Client

Every call needs `systole.Client` and fails with `systole.Error`.

| Call | Does |
|---|---|
| `enqueue(job)`, `enqueue_many(jobs)` | Add one job, or up to 1,000, all or none |
| `enqueue_many_then(jobs, then, when)` | The same, and one more job that runs after them |
| `signal(id, name, payload)` | Wake a job that waits for a signal |
| `job(id)`, `jobs(filter)`, `cancel(id)`, `retry(id)` | |
| `run_job(id)` | Start a delayed job now, or one that waits for its next retry |
| `settle(id, result)` | Complete a held job by hand |
| `redact(id)` | Remove the private data of a finished job |
| `job_by_key(queue, key)`, `run_by_key(queue, key)`, `cancel_by_key(queue, key)` | The same for the job that has a `unique_key` now |
| `queues()`, `queue(name)`, `update_queue(name, settings)` | Pause, cap, rate limit or push |
| `schedules()`, `put_schedule(name, schedule)`, `delete_schedule(name)`, `run_schedule(name)` | Cron or fixed interval |

`Mail.Job.welcome("mail", payload)` makes a job for that handler, and the compiler checks the name and the payload. For a handler in another program, use `systole.NewJob.new("mail", "welcome", payload)`. Everything else about a job is a field:

```blood
fn remind(to: str) -> str needs { systole.Client } fails { systole.Error } {
    let job = systole.NewJob {
        unique_key: .Some("remind:$to"),
        delay_ms: .Some(60_000),
        max_attempts: .Some(3),
        ..Mail.Job.welcome("mail", Welcome { to: to.clone() })
    }
    systole.Client.enqueue(job)?.id
}
```

**Errors.** `Error.Refused` has the server's `Code`, such as `.NotFound` or `.Conflict`. The others say that no answer came, that it made no sense, that a value doesn't fit its type or that the call was wrong. `error.outcome_unknown()` tells whether a failed write may have happened all the same:

```blood
fn cancel(id: str) -> str needs { systole.Client } {
    let outcome = try systole.Client.cancel(id)
    match outcome {
        .Ok(state) => state.name(),
        .Err(error) => if error.outcome_unknown() { "look at the job before you try again" } else { error.text() },
    }
}
```

**Retries.** Reads and other calls that are safe to repeat are tried again after a network failure. `enqueue` is only when the job has a `unique_key`: without one, a lost answer could mean two jobs, so you get the error and decide. The key blocks duplicates only until its job finishes: a retry after that adds a second job, unless `unique_for_ms` covers the retries. A call that never got a connection did nothing, so that is always tried again.

`cancel`, `retry`, `run_job`, `settle` and the writes by key are not repeated after a lost answer, because by then they could hit something else: the next job with that key, or a later attempt.

`on_duplicate`, `on_lost`, `after`, `traceparent`, `redact` and `settle` need server 0.3. Older ones refuse them. The [HTTP API](https://github.com/imranbarbhuiya/systole/blob/main/docs/design.md#http-api) says what each of them does.

## Worker

It never claims more jobs than it has free places (`concurrency`, default 10), and renews their leases while they run.

`@derive(systole.Jobs)` turns a service into handlers: one function per job name, with `mut job: systole.Job` first and then the payload, if there is one. The payload and the result need `std.Json`. A worker has one such service. What the handlers use, such as a database, goes into the `needs` of the layer that implements them.

A handler can fail with `systole.Error` and with any error of yours that has `std.Show`. The job then runs again while it has attempts left. With a `systole.JobError` you decide:

- `JobError.fatal("no such user")` fails the job for good. So does a payload that doesn't fit its type.
- `JobError.retry_in("busy", std.time.seconds(5))` picks the delay.
- `JobError.outcome_unknown("no answer from the bank")` holds the job until somebody calls `settle`, `retry` or `cancel`. Use it where a second try could do something twice, and you can't tell whether the first one worked. A server before 0.3 can't hold jobs, so there the job fails for good instead.

For a worker that dies in the middle, add the job with `on_lost: .Some(.Hold)`. It is then held when its lease ends, instead of running again.

**When a job has to stop**, because somebody cancelled it, its lease ended or a shutdown ran out of time, `job.stop_reason()` says why. Ask between two parts of a long work. After `stop_grace_ms` (default 3 s) the waits and requests of the handler are cancelled too.

**Shutdown.** `run()` works until SIGINT or SIGTERM. A second signal ends the program at once, and its jobs run again when their leases end. `run_until(stop)` works until another task calls `stop.notify_all()` on a `std.sync.WaitFlag`. Running jobs may then finish for `shutdown_timeout_ms` (default 25 s). Those that don't are stopped as above and go back to the server without using an attempt. A job with `.Hold` was cut off in the middle then, so it is held instead: give `shutdown_timeout_ms` enough time for such jobs. An idle worker can take up to 3 seconds to stop, because it lets its open request end.

Know this about threads:

- Every job takes three: the handler, one that can cut it off and one for heartbeats. Blood 0.0.20 gives a program about 250, so `run()` refuses a `concurrency` over about 79. The jobs of all workers in one program count together, and nothing refuses two workers that are too many only as a pair.
- A handler that never returns can't be stopped. It keeps its job, its lease and the worker, which reports it once. Only a second signal ends the program then. Put a timeout on everything it waits for.
- A trap, such as `v[i]` out of range, ends the whole program. Its jobs run again when their leases end.

The worker reports failed attempts and lost connections through `std.Log`. `systole.Host` writes them to standard error. To send them elsewhere, provide what is in that bundle yourself, with your own `std.Log`.

## Workflows

```blood
@derive(std.Json)
pub struct Order { id: str }

@derive(std.Json)
pub struct Shipment { charge: str, approved_by: Option<str> }

@derive(systole.Jobs)
pub shareable service Shop {
    fn order(mut job: systole.Job, order: Order) -> Shipment fails { systole.Error }
}

pub layer Shop.Live: Shop needs { systole.Client } {
    fn order(mut job: systole.Job, order: Order) -> Shipment fails { systole.Error } {
        let charge: str = job.step("charge") { "paid ${order.id}" }?
        let approved_by: Option<str> = job.wait_for_signal<str>("approval", std.time.seconds(86_400))?
        if approved_by is .None {
            let _: str = job.step("refund") { "refunded $charge" }?
            return Shipment { charge, approved_by }
        }
        job.sleep("cool-off", std.time.seconds(60))?
        let _: str = job.step("ship") { "shipped ${order.id}" }?
        Shipment { charge, approved_by }
    }
}
```

Approve it from anywhere with `systole.Client.signal(id, "approval", "ada")?`.

`sleep` and `wait_for_signal` park the job, which then holds no worker. They fail with `Error.Stopped`: let `?` pass it on. When the job wakes, **the handler starts again from the top**, and saved steps return their results without running. So:

- Put every side effect in a step. A crash between the effect and its save repeats that step.
- Give each step and sleep its own key. In a loop, add the index.
- A wait that timed out stays `.None`, even if the signal comes later.
- The work of a step can fail with one type of error.
- A handler with steps can't return a bare `str`: Blood 0.0.20 then says `a closure is second-class`. Return a struct.

## Not there

Tracing spans and the check of a push queue's signature. `job.info.traceparent` has the trace context that a job was added with.

## Tests

From the root of the repository:

```sh
blood build systole.app.main -o systole
blood test --timeout 120 sdk/blood
```

The tests in `tests` start servers of their own with temporary data. `SYSTOLE_BIN` picks another program than `./systole`, and `SYSTOLE_OLD_BINS`, with commas between the paths, adds a test with older versions. Every example above is in `example`, so that it compiles.
