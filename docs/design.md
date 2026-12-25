# Systole design

Status: normative. If code and this file disagree, fix one of them in the same commit.

Systole is a background job server: one native program, one SQLite file, an HTTP API any language can call. It is written in Blood.

## Promises

1. **A confirmed job is never lost.** The server answers a write only after SQLite has committed it and the disk has flushed it (`synchronous = FULL`, plus `fullfsync = ON` on macOS). `sql.sqlite` opens files with `NORMAL`, so the server sets this itself and refuses to start if reading it back shows anything else.
2. **Delivery is at least once.** A worker that dies, stalls or loses its network makes a job run again. We never say "exactly once". Handlers get a stable job id and attempt number to make repeats harmless. A job that must not silently run twice can be [held](#held-jobs) for a person instead.
3. **An old worker cannot overwrite a new one.** Every claim gets a new fencing number. Completing, failing or extending a job with an old one is refused with `lease_lost`.
4. **When the disk misbehaves, the server stops.** After a failed commit or flush the result is unknown, so every waiting request gets `503 commit_unknown` and the process exits. It does not retry the flush.

Before creating a lock file or modifying a WAL index, the server inspects an existing database through a read-only snapshot. It refuses any object outside the Systole schema, including views. The database, lock and SQLite sidecars are private to the owner (0600). Every group and timer tick verifies the flush settings inside the transaction, including after a connection replacement. A clean shutdown checkpoints and truncates the WAL. If another reader still prevents truncation after a brief retry, shutdown succeeds with a warning. Keep the `-wal` file beside the database until the next successful checkpoint.

## Shape

```text
HTTP reactor ── worker threads ── ops channel ──> writer (one thread, owns writes)
     │                 ^                              │ BEGIN, apply up to 512 ops, COMMIT + flush
     │                 └───────── replies ────────────┘ then reply, wake the reactor and queue hints
     └── SSE hub (idle workers and dashboards wait here, no thread each)
readers (read-only SQLite connections) answer GETs, and lists for app tokens on one of their own
```

For an enqueue, claim or completion of at most 1,024 body bytes, the reactor can decode the request itself and submit it directly to the writer when fewer than two mutations are in flight, excluding claims parked with the writer. Parked claims still count against the admission limit. It uses the same authentication, validation and offload slots as the decoder threads. Larger requests and bursts go through those threads.

**Group commit.** The writer takes one op, then everything already queued (up to 512), and commits them together. One flush pays for the whole group. It never sleeps to make a group bigger.

**Domain errors are not SQL errors.** `not_found`, `lease_lost`, `conflict` and `invalid` are decided before an op writes anything, so one op's refusal can't undo its neighbours. Any `sql.Error` aborts the whole group.

**Time is an argument.** Core functions take `now_ms: i64`. Only the server reads the clock, so tests control time and replays are exact.

**Core is pure policy over `sql.Db`.** `systole.core` never touches sockets, threads, the clock or randomness. Its entry points are in `pkg/core/engine.blood`, the shared types in `pkg/core/types.blood`.

## Workspace

| Path | Namespace | Holds |
|---|---|---|
| `pkg/core` | `systole.core` | Types, schema, every state change, stats |
| `apps/systole` | `systole.app` | Writer loop, HTTP API, SSE, dashboard, MCP, CLI |
| `sdk/typescript` | | Client, worker and Postgres outbox for Node and Bun |
| `sdk/rust` | | Client and worker for Tokio |
| `sdk/python` | `systole_client` | Client and worker for Python 3.11 and later, packaged as `systole-client` |
| `sdk/blood` | `systole` | Client and worker for Blood |
| `bench` | | Comparisons with other job systems |

## Job states

```text
            claim                complete
 ready ───────────────> active ───────────> completed
   ^                    │ │ │
   │ fail/lease expired │ │ └── wait for signal ──> waiting ── signal or timeout ──> ready
   └── attempts left ───┘ └──── no attempts left ─> failed (the dead-letter list)
 active ── nobody knows whether the attempt did its work ──> held
 held ── settle ──> completed,  any call with the lease that ran out ──> active
 blocked ── the jobs in `after` are done ──> ready
 ready, waiting, active, held, blocked ── cancel ──> cancelled
 failed, cancelled, completed, held ── retry ──> ready
```

A ready job that must still wait for its `run_at` is `scheduled`. It becomes `ready` when that time comes, or at once when a person runs it now (`/run`), which sets `run_at` to that moment. That also works for a job that waits for its next retry. A ready job stays as it is. Any other state is a `conflict`: a sleep or a wait for a signal belongs to the handler. Pauses, slots and the rate limit still apply. If the clock then goes back, a claim makes it `scheduled` again; a job that never had to wait stays claimable.

- `attempt` counts started attempts and rises on claim. `max_attempts` defaults to 5.
- A wait for a signal or a `sleep` gives the attempt back: resuming does not use one up.
- `claim_no` rises on every claim and never goes down. The lease token is `"<id>.<claim_no>"`.
- Retry delay: `min(base_ms * 2^(attempt-1), max_ms)` for `exponential`, `base_ms` for `fixed`. Defaults: exponential, 1 s, 1 h. The server spreads retries by up to ±10% using a hash of id and attempt, so it stays deterministic.
- Lease default 30 s, allowed 1 s to 1 h. An expired lease is a failed attempt with error `lease expired`.
- A lease ends when the server takes the job back, normally within a second of `lease_until`. Until then complete, fail, wait, step and heartbeat still count, however late: the work is done and nobody else has the job. After that they are `lease_lost`.
- Only finished or held jobs can be retried, unless they were [redacted](#redacted-jobs), and only unfinished ones cancelled; anything else is a `conflict`. A manual retry gives all attempts back. A failed or cancelled job keeps its steps and signals and goes on from there. A completed one drops them and starts over. If another job has taken its `unique_key` meanwhile, the retry is a `conflict`, unless the key had a window (`unique_for_ms`): then both may run.
- Order within a queue: `priority` descending, then `run_at`, then `id`. Priority is -100 to 100, default 0.

### Held jobs

For work that must not silently run twice, such as a payment. A job with `on_lost: "hold"` becomes `held` when its lease runs out, whatever attempts it has left. A worker can hold any job with `"hold": true` in `fail`, when it doesn't know whether its work happened. An ordinary `fail` still retries.

- A held job uses no slot, keeps its unique key, steps and signals, and is never deleted by retention. Its attempt is in `attempts`, with its error.
- If the lease ran out, it still works, because nobody else has had the job. Any call with it first makes the job active again and takes the attempt back out of `attempts`, then does what it always does. A refused call leaves the job held. After a step, which doesn't say how long the new lease should be, it is 30 s. This may exceed `max_active` and `max_active_per_group`, like lowering a cap.
- `fail` with `hold` ends the lease at once. A heartbeat that arrives after it can't wake the job.
- Otherwise a person decides: `/retry` runs it again with all attempts, `/cancel` cancels it, and `/settle` marks it completed, with an optional result. Then the old lease is over. `/settle` on a job in any other state is a `conflict`.

### Redacted jobs

Redacting takes a finished job's content away and keeps the rest of the job, so counts, lists and jobs that wait for it stay as they were. The payload, the result, the error, steps, signals and the errors of its attempts are gone for good. The job then has `"redacted": true` and can't be retried (`conflict`). Doing it twice changes nothing. An unfinished or held job still needs its content, so there it is a `conflict`.

`POST /v1/jobs/{id}/redact` does this to one job. A queue does it by itself with `redact_after_ms`, that long after a job finished. With 0 it happens in the transaction that ends the job, so a finished job of that queue is never committed with its content. A client that asks for the result of such a job gets `null`.

What stays is the queue, group, name, unique key, schedule, `traceparent` and worker, the times and the ids, so private data doesn't belong in a name, group or key. SQLite doesn't overwrite what it deletes: [backups](backups.md#what-stays-after-deleting) says where it can still be found.

### Unique keys

A `unique_key` belongs to one job of its queue at a time. When another comes with the same key, `on_duplicate` decides: `keep` (the default) leaves the first as it is, and `replace` gives it the new group, name, payload, priority, start time, `max_attempts`, backoff, `on_lost`, `traceparent` and window, counted from now. The id and `created_at` stay. Only a ready or scheduled job that no worker has ever had is replaced. In every other case, also when the new job has `after`, the first is kept. `replaced` in the answer says which it was.

`GET /v1/jobs?queue=..&unique_key=..` gives the job that has the key now, which can be a finished one inside its window. `/v1/jobs/cancel` and `/v1/jobs/run` take the queue and the key in the body, because a key may contain any character.

### Jobs that wait for others

A job with `after` is `blocked` until the jobs it names are done. With `when: "finished"` that is when each has completed, failed for good or been cancelled. With `when: "completed"`, the default, each must complete: if one fails or is cancelled, the job stays blocked, since a retry can still complete that one. When retention deletes a job that never completed, those that need it completed fail with an error that names it. A held job is not done.

- An outcome counts when it happens. A job that completed and is then retried still counts as completed for those that waited for it. One that has already ended when the new job comes counts at once.
- `then` in a batch adds one more job in the same transaction, which waits for every job of the batch, or for the existing job in place of a duplicate. If the key of `then` is taken, nothing is linked. If a duplicate's job has been deleted while the window of its key goes on, `then` is a `conflict`.
- A blocked job uses no slot. It can be cancelled and signalled, but not run, retried, settled or replaced. A blocked job that was cancelled or failed waits again after a retry for those jobs it never saw the end of, if they still exist.
- `after` in a claim or in `GET /v1/jobs/{id}` gives each job's outcome once it counted, before that its state now, and `null` if it was deleted. `waiting` says whether that job still holds this one up.
- `after` can't go with `delay_ms` or `run_at`, nor in a schedule.

A transaction settles at most 512 of these waits. An ending is written down before anyone hears of it, in the transaction that ended the job. What is left over goes on in the next transactions, oldest ending first, before anything else a tick does, so a crash loses none.

## Schema

After validating an ordinary enqueue batch, the writer inserts runs of 16 ready jobs in one SQL statement when none has a group, unique key or dependency. It checks that the database returned one increasing id per input, updates the usual counters and emits the same events in order. Short runs, scheduled jobs, jobs requiring related rows and batches with `then` use individual inserts in the same transaction.

Times are Unix milliseconds. Payloads, results and errors are text. No partial or expression indexes: `bsqlite` refuses them. The tables are in `pkg/core/schema.blood`; this is what their less obvious columns mean.

`bsqlite` stops early on an index only when a query has one `ORDER BY` column, right after the columns it compares for equality, and a `LIMIT` of at most 256. Anything else reads every match first, so a claim would slow down as the table grows. The schema is built around that:

| Column | Meaning |
|---|---|
| `jobs.state` | 0 ready, 1 active, 2 waiting, 3 completed, 4 failed, 5 cancelled, 6 scheduled, kept apart from ready so claims never walk past it, 7 ready with a group, 8 held, 9 blocked. A finished job that was redacted has 10 more: 13, 14 or 15 |
| `jobs.rank` | Claim order of a ready job in one number: `(100 - priority) * 2^43 + run_at`. The time it finished for a finished job, so that `jobs_ready` has those of each queue and state oldest first. The id in the other states a job has left the line for |
| `jobs.wake_at` | When a tick must next look at the job: `run_at` if scheduled, the end of the lease if active, the timeout if waiting, the finishing time once finished, null if ready. If held, when the lease ran out, or null if the worker held the job itself and gave the lease up |
| `jobs.parts` | How many steps and signals the job has, so a claim reads them only if there are any. Each is saved with the count before it, which keeps them in order |
| `jobs.part_bytes` | Bytes of all its steps and signals, names included |
| `jobs.was_active` | For a cancelled job, whether a worker had it. Only that worker's heartbeat hears `cancelled` |
| `jobs.after_count` | How many jobs it waits or waited for, so only a job that has any reads `links` |
| `jobs.awaited` | 1 once another job has waited for it. Only the end of such a job looks for waiting ones |
| `queues.rate_tat` | GCRA's theoretical arrival time, in nanoseconds |
| `queues.wake_at` | When the rate limit lets the next job go, if nothing else holds the queue back |
| `queues.keep_done_ms`, `keep_failed_ms`, `redact_after_ms` | How long finished jobs keep their row and their content. Null for the server's flags, and for never |
| `uniques.expires_at` | Null when the key is held until its job finishes |

`jobs_ready(queue, state, rank)` serves claims and `jobs_wake(state, wake_at)` every timer. More indexes cost more than they save: each one is written on every change of state. `jobs(name, id)` made batches of 512 enqueues 26% slower, and listing a name no job has took as long as before.

### Limits per customer

`group` is a queue-local name. The queue's `max_active_per_group` (default 0, unlimited) applies separately to each named group. Ungrouped jobs are exempt. Every active job still counts toward `max_active`. Waiting and scheduled jobs use neither slot. Jobs held by a full group still show and count as ready. Workers get the first eligible job by priority, run time and id. Lowering a cap leaves existing leases alone, even above the new cap.

Migration 2 adds nullable group names to jobs and schedules, and the cap and a grouped-ready count to queues. Migration 1 is frozen. Old jobs need no backfill. The public ready count adds stored states 0, 7 and 6. Queues with no grouped ready jobs use the original batched claim query. Only grouped jobs write these additional tables.

- `group_jobs` holds one row per grouped job until retention. A negative rank means it is out of line. `group_order(queue, group_name, rank)` finds the first ready member. `group_list(queue, group_name, list_id)` pages a group's ids newest first, then a join with `jobs`, up to 4,096 ids at a time, applies any other filters. `list_id` copies `job_id` because `bsqlite` cannot stop early on a rowid alias. The query names the index because its equality prefix ties with `group_order`.
- `group_heads` holds the active count and first ready job per nonempty group (active or ready). Its rowid is that job's id, so equal ranks break ties by job id. With only active jobs it keeps the last head id and a negative rank. Ids cannot be reused. Each change updates membership, active count and head in the same transaction. A higher priority arrival can replace the head even while every slot is occupied.
- `group_ready(queue, ready, active, rank)` separates groups with ready jobs from those with only leases. Within the ready range it finds the best head at each distinct active count below the cap. A range seek skips to the next occupied count. Cap one needs just the rank probe at zero. Cost depends on distinct eligible active counts, never on the number of held jobs. With no cap, the first grouped job comes straight from `jobs_ready` at state 7. Compare the winner with the first ungrouped job, then repeat after taking a job. No later member can beat its own head.
- Changing the cap writes one queue row. One seek for the least active count among groups with ready work suffices to decide whether to wake workers. No job or head needs reclassification, so the next claim, even in this transaction, sees the new cap. A released slot or raised cap wakes workers when the queue can deliver work.

### Links

Migration 3 adds these tables, `on_lost`, and counters for held and blocked jobs. Jobs without `after` that nobody waits for never touch the tables.

- `links` has a row for each job that another one names in `after`: `open` until it counts, then `state` says how it ended. `links_job(job_id, open)` tells whether a job still waits, `links_on(on_id, open, finished)` finds who waits for a job. `queue` is the queue of the other job, so that [a token](#tokens-for-apps) which may not see it can be told apart even after that job was deleted (migration 4). They go with the waiting job.
- `waiters` counts the open links to a job, for the limit.
- `endings` is the list of what still has to be told. Each has the highest link id of its time, so a job that ends, is retried and is then waited for again doesn't release the later ones. A job that waits again after its own retry gets new links for the same reason. It is empty except between the transactions of a long wake-up.

The `queues` counters change in the same transaction as the job, so stats are always exact and never scan `jobs`. `attempts` records failed and held attempts only, by claim number, since a retried job counts its attempts from 1 again. An index or column that measurements show is wrong gets changed here first.

### Alerts

Migration 5 adds these. A server without alerts never writes to them, and reads the empty `alerts` once in a transaction that failed or held a job.

- `alerts` has a row for each: `batch` numbers the message that is being collected, `pending` counts its jobs. `sending` is the message that is on its way, if any, with `tries` and `error`. `send_at` says when the next one is due, null if there is nothing to tell. `quiet_until` is when the interval ends.
- `alert_counts(alert_id, batch, queue)` counts the jobs of a message for each queue, `alert_jobs(alert_id, batch, seq)` names its first ten. The core adds up what a transaction has to tell in memory and writes it once at its end. The rows go when the message has arrived.

`queues_push(push_url)` finds the queues that the server delivers itself, which `push_queues` returns. Updates never touch it.

`find_job` reads in one transaction on a reader's connection, so the job, its attempts, steps and signals fit together however fast they change, and the writer never waits for it.

Migration 5 adds the three times of a queue. A job that finished before it has its id as `rank`. The ticks give it the time instead, about 256 for each queue and state in a second, so for a while such jobs can outlive a time that is set shorter than before.

A list of a queue's jobs has no index of its own. It looks through the newest 2,048 ids first, which often fills the page, and reads the rest by queue and state through `jobs_ready`. In most states a job's `rank` isn't its id, so that reads all entries of the queue in those states: about 15 ms for 200,000. With so many it first walks further down the ids, up to a sixteenth of their number. It never goes by the time a job finished or was added, since the clock can go back. A token for more than 50 queues, or one that filters by name, walks on through the ids instead, up to 65,536 at a time, so its lists take longer the rarer the match.

`migrate` upgrades an older file and refuses one that a newer version wrote. Older versions refuse a file with tables they don't know during schema inspection.

Core checks stored states, limits and times when it reads them. A value it can't have written is a database error, not a crash.

## Tick

A tick looks up all timers. Between ticks a write can bring the next wake forward. Claims report the earliest new lease and the writer also considers the rate limit of each queue it touched. A job entering a scheduled or waiting state, or an operation other than enqueue, claim or completion, makes the writer look up all timers again. Ending or extending a lease may leave an earlier wake in place until the next tick.

The writer wakes for the next due job, expiring lease or schedule, and at least once per monotonic second even when the wall clock moves back or a claim is waiting. A tick, in its own transaction, handles at most 512 rows of each kind:

1. Jobs that waited for others and are left over from earlier transactions become `ready`, or `failed`.
2. Expired leases become a retry, `failed` or `held`.
3. Scheduled jobs that came due and waiting jobs whose timeout passed become `ready`. The first claim of a transaction does this too, so they never wait for a tick. It can skip the two lookups only if the writer knows the next timer is strictly in the future and no earlier operation in the group could have advanced it. When more than 512 come due together, the rest follow in the next transactions, earliest first.
4. Due schedules enqueue one job each and move `next_at` past now. Missed runs collapse into one.
5. Finished jobs past retention are deleted (completed and cancelled 24 h, failed 7 days, or what their queue says), and those past their queue's `redact_after_ms` are redacted. This looks at each queue once a second, or with more than 1,000 queues every as many milliseconds as there are queues. A tick takes 64 queues and 512 jobs, and 256 jobs of one queue and state, so a queue with many doesn't hold up the others. A changed time reaches jobs that finished earlier too.
6. Unique keys whose window has passed are deleted.

## HTTP API

For plain HTTP JSON calls and event streams on Node and Bun, the TypeScript client uses a pooled `node:net` HTTP/1.1 connection pool when available. It parses the server address and path prefix once, prebuilds static headers, requests uncompressed responses, refuses redirects, caps response headers at 64 KiB, ordinary response bodies at 256 MiB (pass `fetch: globalThis.fetch` for larger reads), and stream chunk-size lines and unfinished SSE lines or events at 64 KiB (with no cap on a declared stream chunk size), closes idle sockets after 30 s, and cancels the socket directly on timeout or abort, with the deadline covering the last byte. It sends `User-Agent: systole`. Because plain-HTTP calls no longer pass through `node:http` or `fetch`, request mocks, proxy environment variables and APM hooks do not see them unless the caller passes their own `fetch`. If the server closes a kept connection just after an answer, the next request written to it can fail with an unknown outcome (retried automatically when repeatable). HTTPS, runtimes without `node:net` or `Buffer`, and calls with a custom `fetch` use `fetch`. Each call also checks whether the global `fetch` has changed since import and uses the replacement if so. The TypeScript client refuses tokens containing control or non-ASCII characters (this non-ASCII rule is TypeScript-only, since `fetch` cannot carry non-ASCII header values; Python refuses control characters only).

The Python client uses `aiohttp` for both HTTP and HTTPS (30 s keep-alive, capped at 100 concurrent connections, with a separate session for priority heartbeats so they cannot starve behind long waits, and a clear error if an `AsyncClient` is used from a second event loop). The threaded `Client` batches concurrent `enqueue` calls through a thread-safe queue with coalesced event-loop wakes, and sync worker handlers run on a coalesced executor queue.

In TypeScript, Python and Rust, concurrent `enqueue` calls on the same client are merged into `/v1/jobs/batch` requests without waiting on a timer: up to 1,000 jobs or 8 MiB per batch and up to four requests in flight at once (separately for keyed and unkeyed jobs). In Rust, when idle with nothing queued or in flight, `Client::enqueue` sends directly on the caller's own task. A Rust `Client` belongs to one Tokio runtime (both its HTTP connections and its enqueue batcher are bound to that runtime); each runtime needs its own `Client`. Because later calls queue behind the four in-flight batches, an individual `enqueue` call may wait behind earlier batches beyond its own per-request timeout. If a batch is refused with `invalid`, `too_large`, `conflict`, `forbidden` or an HTTP 413 from a proxy, the client halves and retries until only the refused job fails.

In the TypeScript worker, handler context (`ctx`) methods (`step`, `sleep`, `waitForSignal`, `progress`) and the `signal` getter live on the prototype rather than as own enumerable properties on every job object; destructure or pass `ctx`, don't spread it (`{ ...ctx }`).

JSON in and out. Errors are `{"error":{"code":"lease_lost","message":"..."}}`. Codes: `invalid` 400, `unauthorized` 401, `forbidden` 403, `not_found` 404, `conflict` 409, `lease_lost` 409, `too_large` 413, `overloaded` 503, `commit_unknown` 503. Ids are strings. Unknown query parameters are invalid, including on writes. JSON strings must contain paired UTF-16 surrogate escapes or none, including in nested payloads and object keys.

The server allows up to 2,048 connections and reserves one eighth for ordinary requests. At startup it tries to raise the open file limit to leave 64 descriptors free and logs smaller caps if the OS requires them. The first request header must arrive within four seconds. After each reply, a connection can stay idle for 65 seconds. Under pressure the server closes the longest-idle connections first. A request has two minutes from accept or the previous reply, with at most 15 seconds between reads after the first byte. A full stream or worker lane returns JSON `503 overloaded`. A refused stream connection closes with the response. Closing the longest-idle connection can cut off a pipelined request, so don't pipeline. Slow uploads keep their memory until they finish or time out, so a proxy in front should limit how many a client can open. For rejected uploads, the server drains incoming bytes for up to two seconds so clients can read the error.

Only `/v1/jobs/batch` and `/v1/complete` accept batches. The HTTP library can reject a request before dispatch, for example for invalid HTTP framing or targets, unsupported methods, an oversized chunked body or a request above a route's transport limit. These protocol responses can be plain text. Application errors, including body lengths checked by the request handler, use the JSON shape above.

| Route | Does |
|---|---|
| `POST /v1/jobs` | Enqueue. `201`, or `200` with `"duplicate": true` when `unique_key` matches |
| `POST /v1/jobs/batch` | `{"jobs":[..],"then"?:{"job":{..},"when"?}}`, up to 1,000 and one after them, all or nothing |
| `GET /v1/jobs?queue&group&state&name&unique_key&before&limit` | Newest first, cursor is `before=<id>`, limit up to 200. `group` and `unique_key` require `queue` |
| `GET /v1/jobs/{id}` | One job with payload, result, attempts, steps |
| `POST /v1/jobs/{id}/cancel`, `/retry`, `/run` | |
| `POST /v1/jobs/{id}/settle` | `{"result"?}`. Completes a held job |
| `POST /v1/jobs/{id}/redact` | [Removes the content](#redacted-jobs) of a finished job |
| `POST /v1/jobs/cancel`, `/v1/jobs/run` | `{"queue","unique_key"}`. The same for the job that has the key, `not_found` if none has |
| `POST /v1/claim` | `{"queues":["mail"],"limit":10,"worker":"host-1","lease_ms":30000}`. Never waits |
| `POST /v1/next` | Like `/v1/claim`, but can wait for work |
| `POST /v1/jobs/{id}/complete` | `{"lease","result"?}` |
| `POST /v1/complete` | `{"jobs":[{"id","lease","result"?}]}`, up to 1,000, one result per job. Optional `claim` takes the body of a claim |
| `POST /v1/jobs/{id}/fail` | `{"lease","error","retry"?: bool,"retry_in_ms"?,"hold"?: bool}`. `hold` with one of the others is `invalid` |
| `POST /v1/jobs/{id}/heartbeat` | `{"lease","lease_ms"?,"progress"?}`, answers `{"cancelled": bool}` |
| `PUT /v1/jobs/{id}/steps/{key}` | `{"lease","result"}`. Saves a step once; a repeat returns the saved result |
| `POST /v1/jobs/{id}/wait` | `{"lease","signal"?,"timeout_ms"}`. Parks the job. No `signal` means sleep |
| `POST /v1/jobs/{id}/signals/{name}` | Any JSON body. Saved even if the job isn't waiting yet; first one wins |
| `GET /v1/queues`, `GET/PUT /v1/queues/{q}` | Stats; `{"paused"?,"max_active"?,"max_active_per_group"?,"rate_limit"?: {"limit","per_ms"} or null, "push"?: {"url","secret"} or null, "keep_done_ms"?, "keep_failed_ms"?, "redact_after_ms"?}`, these three a number or null. Reads never return the secret |
| `GET /v1/schedules`, `PUT/DELETE /v1/schedules/{name}`, `POST /v1/schedules/{name}/run` | `{"cron" or "every_ms","timezone"?,"job":{..},"paused"?}` |
| `GET /v1/events?queues=a,b&jobs=true` | SSE. `ready` `{"queue"}` and `cancelled` `{"id","queue"}` by default. `jobs=true` adds `job` `{"id","queue","state"}` on changes. At most 256 queue names, and about 8 KB of URL. Without `queues`, every queue. A name with a comma can't be in the list, since it is split after decoding. On `refresh` `{}`, check for work or fetch current state |
| `GET /healthz`, `/readyz`, `/metrics` | [Metrics](metrics.md) in Prometheus text |
| `GET /` | Dashboard, embedded in the program |
| `POST /mcp` | MCP server for agents |
| `GET /v1/backup` | [A copy of the database](#backups). Only the main token |
| `GET /v1/alerts`, `PUT/DELETE /v1/alerts/{name}` | [Alerts](#alerts-for-people). `PUT` takes `{"url","secret"?,"format"?: "systole", "slack" or "discord","queues"?: ["pay","mail-*"],"on"?: ["failed","held"],"every_ms"?: 60000}` and replaces all of an existing one. Only the main token |
| `POST /v1/alerts/{name}/test` | Sends a test message now and answers when it has arrived, or with a `conflict` that says why not |
| `GET /v1/tokens`, `PUT/DELETE /v1/tokens/{name}` | [Tokens for apps](#tokens-for-apps). `PUT` takes `{"queues":["mail","billing-*"],"access":["enqueue","read"],"renew"?: bool}` |

Enqueue body:

```json
{
  "queue": "mail", "group": "customer-42", "name": "welcome", "payload": {"to": "ada@example.com"},
  "priority": 0, "delay_ms": 0, "max_attempts": 5,
  "backoff": {"kind": "exponential", "base_ms": 1000, "max_ms": 3600000},
  "unique_key": "welcome:42", "unique_for_ms": 86400000, "on_duplicate": "keep",
  "on_lost": "retry", "after": {"jobs": ["12", "13"], "when": "completed"},
  "traceparent": "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"
}
```

Only `queue` is required. `after` can't go with a delay, so leave out one of the two. `name` defaults to `""`, `payload` to `null`. `run_at` (Unix ms) replaces `delay_ms`; both is `invalid`. A `unique_key` blocks duplicates until its job finishes, or for `unique_for_ms` from creation if that is given. Queue, group, name, key and signal names: 1 to 200 bytes, no control characters. A new queue or schedule can't have a backslash in its name, because the HTTP library refuses one in a path, so nobody could open or change it. Those from older versions still work. A body is at most 1 MiB and 64 KiB, so that a payload or result of the full 1 MiB fits with what stands around it, and a batch 16 MiB. An unknown field is `invalid`, so typos fail loudly. The window limits how often a job is added, not how many run, so an old job can be retried after its window even if a newer one has the key.

Other limits, all checked in core:

| What | Allowed |
|---|---|
| `max_attempts` | 1 to 1,000 |
| Delays, waits, backoffs, intervals, `unique_for_ms` | Up to 10 years. Core's clock stops at the year 2200, so a lease, delay, wait or window that would end later is `invalid`, and a schedule doesn't run again |
| Payload, result, step result, signal payload | 1 MiB each, as the JSON text in the request |
| `error` | Cut to 64 KiB |
| Worker | Up to 200 bytes, may be empty |
| Claim | 1 to 100 queues, `limit` 1 to 1,000. It stops before the job that would take payloads, steps and signals past 16 MiB, counting 32 bytes more for each step and signal and 64 for each job in `after`, but always takes one |
| `progress` | 0 to 100 |
| `after` | 1 to 1,000 jobs that exist, repeats count once, 10,000 in one request together. At most 1,000 jobs may wait for the same one, more is a `conflict` |
| Steps and signals | 10,000 per job together, and 16 MiB with their names; more bytes are `invalid`, more parts a `conflict` |
| `max_active`, `max_active_per_group` | Integers from 0 to 1,000,000, zero means unlimited |
| Alerts | 20, each with 1 to 100 queues or none for all of them. `every_ms` 1 s to 10 years |
| `keep_done_ms`, `keep_failed_ms`, `redact_after_ms` | 0 to 10 years. 0 means at once, `null` the server's flags for the first two and never for the third |
| `rate_limit` | `limit` 1 to 1,000,000, `per_ms` 1 ms to 30 days. Up to `limit` claims may go at once |

### Answers

Times are Unix ms. Unset fields are `null`, never missing. `payload`, step results and signal payloads are the JSON values themselves, not strings of JSON.

| Answer | Shape |
|---|---|
| Job | `{"id","queue","group","name","state","priority","run_at","attempt","max_attempts","worker","lease_until","backoff":{"kind","base_ms","max_ms"},"on_lost","unique_key","schedule","created_at","started_at","finished_at","progress","traceparent","redacted","error","result","payload"}` |
| One job | The job, plus `"attempts":[{"attempt","worker","started_at","ended_at","error"}]`, `"steps":[{"key","result"}]`, `"signals":[{"name","payload"}]`, `"after":[{"id","state","waiting"}]` or `null` |
| Job list | `{"jobs":[..]}`, without `payload` and `result`, and with `error` cut to 1,000 characters |
| Enqueue | `{"id","duplicate","replaced"}`, batch `{"jobs":[{"id","duplicate","replaced"}]}`, with `"then":{"id","duplicate","replaced"}` if it was asked for |
| Claim | `{"jobs":[{"id","lease","queue","group","name","payload","attempt","max_attempts","lease_until","on_lost","traceparent","steps","signals","after"}]}` |
| Batch complete | `{"results":[{"ok":true} or {"error":{"code","message"}}]}`, in order |
| Step | `{"result"}` |
| Heartbeat | `{"lease_until","cancelled"}` |
| Complete, fail, wait, signal, cancel, retry, run, settle, redact | `{"state"}`, the job's state now |
| Queues | One is the bare object. `{"queues":[{"name","paused","max_active","max_active_per_group","rate_limit","push":{"url"},"counts":{"ready","active","waiting","completed","failed","cancelled","held","blocked"},"keep_done_ms","keep_failed_ms","redact_after_ms","oldest_ready_at"}]}` |
| Schedules | `{"schedules":[{"name","cron","every_ms","timezone","job","paused","next_at","last_at","last_job"}]}` |
| Alerts | `{"alerts":[{"name","host","format","queues","on","every_ms","created_at","waiting","last_sent_at","error"}]}`. `waiting` counts the jobs still to be told of. `error` says why the last delivery failed, until one arrives |
| Token | `{"token"}`, the text of a new token or `null`. This is the only time it is shown |
| Tokens | `{"tokens":[{"name","queues","access","created_at"}]}` |
| Everything else | `{"ok":true}` |

`oldest_ready_at` says since when the oldest job that could run has been able to: the later of its `run_at` and `created_at`. It is `null` without such a job, and ignores pauses and limits, so a job held back by a full group counts.

`state` is `scheduled`, `ready`, `active`, `waiting`, `completed`, `failed`, `cancelled`, `held` or `blocked`. Filtering by `ready` includes scheduled jobs, `scheduled` gives only those.

**Completing and claiming together.** During shutdown a batch completion saves its results and leaves out the claim, so the answer has only `results`. Otherwise, with `claim` in a batch completion, the server checks the requested queues, worker, limit and lease before writing any results. If every completion succeeds it claims in the same transaction, after releasing slots and waking dependent jobs. The answer has both `results` and `jobs`, possibly empty. If a completion fails, the others still count and the answer has only `results`. Both parts wait for the same flush. After a lost answer, repeat only the completions. Any jobs in the lost claim keep their leases as usual.

When there may be more work, a worker asks for up to one replacement per completion, even when other handlers are still busy. The jobs being completed keep their slots until the answer. Each slot passes directly to a replacement before the ordinary claim loop can use it. It never delays a result to fill a batch. It counts leases from before the request and returns late claims on shutdown. A server that rejects the extra field gets separate requests from then on.

**Waiting for work.** A plain claim answers at once. `POST /v1/next` takes the same body and returns the same answer. If no jobs are available, the writer can keep the request open for up to a quarter of its lease, capped at 3 seconds on a monotonic clock. On timeout it returns an empty list. One worker keeps at most one such request open. The server reserves at most 128 of its 512 write slots for these requests. Further requests get `overloaded`. No thread is tied up by an open claim.

The writer tries waiting claims in arrival order after applying the ordinary writes in a group and after handling timers in a tick. A worker waiting on another queue cannot block one that can run. If a claim finds only groups at their limit, the writer skips later waits on those queues until a job moves, the limit changes or the transaction ends. New waits and token changes always get a full check. A claim that finds work leaves the line, even if it got fewer jobs than it asked for. It uses the same rights, queue order, pauses, groups, rate limits, slot caps and byte limits as an immediate claim. The writer checks the caller again inside the transaction on each try, including after a token change. A ready job and its lease can share the same commit. Both answers and any events wait for the flush.

Closing the HTTP request cancels the wait. The reactor marks a closed connection so the writer skips it before assigning jobs. During shutdown outstanding waits return empty and new claims are refused. The writer checks the connection again after the flush. If it has closed, the next transaction gives the jobs back before checking expiry. It checks each lease number and returns the attempt, even for a job that would be held on loss. The job goes behind the ready jobs of its priority, and the claim still counts toward the rate limit and the attempt metrics. If the disconnect is detected only after that check, the reply can still be lost and the usual lease rules apply. The worker asks for no more than its free slots and counts the lease conservatively from the start of the request. On stop it lets an open wait finish and gives back every job it won't start, without using an attempt. This can add up to a quarter of a lease, at most 3 seconds, even with a zero handler timeout. If the server hangs, the request ends after 10 seconds at most.

A worker on the waiting list can get a new job before a worker waiting for an event hint, including older workers. Arrival order applies only among waiting claims. A 404 makes the worker use hints and ordinary claims from then on. An overloaded wait, or two failed waits each followed by a successful ordinary claim, makes it do the same for 55 to 65 seconds before trying again. It reports the first failed wait, but treats 404 and overload as normal fallbacks.

**Event hints.** A worker keeps one event stream open for cancellations and for the slots without a waiting claim. A `ready` or `refresh` hint tells the worker to look for work. When waiting claims are unavailable it also checks every 15 s in case an event was lost. Cancellation hints trigger a lease check. The database is the truth.

The reactor sends at most one buffer per subscriber per commit, with at most one ready hint per queue. More than 64 job changes in a commit produce one `refresh` event for the `jobs=true` subscribers of a queue among them. Workers still get filtered hints. More than 64 cancellations or 64 ready queues trigger a refresh for all subscribers. The same applies to an individual stream if its events would exceed 8 KiB. The writer queues at most eight commits of hints and requests a refresh on overflow. The server requests 8 KiB socket send buffers for streams and disconnects a reader on a blocked or partial send. It keeps no backlog for that reader.

A queue gets a `ready` event whenever a claim that would have found nothing may now find a job: a job arrives or comes back, a delayed job comes due, the jobs that one waited for are done, a slot under `max_active` or `max_active_per_group` frees, the rate limit allows another claim, or the queue is resumed. A claim that stops at its `limit` or at 16 MiB names each of its queues that still has a job to give, so a worker that got less than it asked for claims again at once. The stream sends a comment every 15 s, so clients can tell a quiet server from a dead connection.

**Cancelling a running job** ends its lease for everything except `heartbeat`, which answers `"cancelled": true` until the job is claimed again, retried or deleted. `complete` and `fail` answer `lease_lost`.

**Limits.** `max_active` caps running jobs per queue (0 is no cap). `rate_limit` is GCRA over claims. All limits are enforced inside the claim transaction.

### Tokens for apps

`SYSTOLE_TOKEN` is the main token and may do everything. With it, an operator makes a token for each app, which reaches only the queues it names, and only for the kinds of access it names:

| Access | Allows |
|---|---|
| `enqueue` | Add jobs, also in place of one with the same unique key |
| `work` | Claim jobs, and everything a lease allows. Listen for ready and cancelled jobs |
| `read` | Jobs, queues, schedules and all events |
| `manage` | Cancel, retry, run, settle, redact and signal jobs, delete schedules, and the settings of a queue except `push`. Saving or starting a schedule adds jobs, so it takes `enqueue` too |
| `metrics` | `/metrics`, which covers all queues |

A token has 1 to 100 queues, each a name or the beginning of names with a `*` at its end, so a queue whose own name has a `*` can only be reached through a beginning. One with nothing but `metrics` needs no queue. There can be 1,000 tokens. Only the main token may set `push` and alerts, because those make the server call an address, and manage tokens. Other tokens see `push` as `null`, since an address can hold a secret.

Everything of another queue looks as if it didn't exist:

- A job by its id is `not_found`, like an id that never was, whatever the request. So is a schedule, which belongs to the queue of its job.
- Lists, counts and events leave it out. A claim, a job and a list of what a job waited for don't mention the others, and a job that waited only for those says `null`. Why a job failed doesn't name another job.
- Naming a queue without a right to it is `forbidden`, whether that queue exists or not. That goes for every queue in a request, and then none of it happens. Only the results in `/v1/complete` stand alone.
- `after` takes jobs of queues the token may read, and any other id "doesn't exist". `then` takes the right to read the queues of its batch.

Three things are the whole server's and can be noticed: job ids count up over all queues, a schedule can't have the name of another queue's schedule and gets a neutral `conflict`, and a `refresh` after an overflow of events goes to every listener.

The text of a token is `systole_` and 32 random bytes in hex. The file has only its SHA-256, and requests are looked up by that hash, so the time an answer takes says nothing about how close a guess was. `PUT` for an existing name changes what its token may do and keeps the text; `renew` makes a new text, and the old one stops working.

The server checks each request twice. At the head it asks memory whether the token opens the route at all, from the table in `routes.blood`, where a route that isn't listed takes the main token. The writer then looks the token up again in the transaction of the op and settles its rights before the first write, so an op that comes after a change in the queue of writes already meets the new rights. The memory changes after that commit and before its answer: once `PUT` or `DELETE` has answered, every new request meets the change, and open event streams of that token are closed.

Job lists and MCP requests with an app's token go to a reader of their own with 16 places, and get `overloaded` when those are taken. So an app that asks for one list after another can't hold up the other readers, `/readyz` or the dashboard.

Without `SYSTOLE_TOKEN` the server lets every local caller in, so a token would only seem to limit one. `/v1/tokens` is a `conflict` then, and tokens made earlier are ignored.

## Tracing

A job can carry the `traceparent` of the span that added it. The server checks it against W3C's Trace Context, keeps it and hands it on unchanged: in a claim, with the job, and as a header of a push delivery. It makes no spans of its own, that is for the clients. `invalid` is anything that isn't lowercase hex in the right places, version `ff`, an id of only zeros, and more than 200 bytes from a later version. A batch, `then` and a job that replaces another each bring their own. A schedule has none, since nothing that lasts added its jobs. A redacted job keeps it.

## Workflows

A workflow is an ordinary job whose handler saves steps. On resume, `ctx.step(key, fn)` returns the saved result and does not run `fn` again. `ctx.sleep` and `ctx.waitForSignal` park the job, which holds no worker while it waits. A crash between a step's side effect and its save repeats that step, and the docs say so.

A woken handler starts again from the top and learns what happened from the claim alone. The server does not record why it woke, so clients keep that in steps, under keys that start with `$` and are closed to users:

| Key | Result | Saved |
|---|---|---|
| `$sleep:<key>`, `$wait:<signal>` | Deadline in Unix ms, server time | Before the first `wait` call |
| `$timeout:<signal>` | `true` | When a claim made at or after the deadline has no such signal. From then on the wait counts as timed out, even if the signal comes later |

A client that wakes early calls `wait` again for the time left. This needs three things from the server: `lease_until` in a claim is exactly the claim's time plus `lease_ms`, which tells the client the server's time. A `wait` for a signal that is already saved makes the job `ready` at once. A job whose `wait` ran out is never claimable before `timeout_ms` has passed.

## Blood client

`sdk/blood` is a package of its own, `systole`. It depends on Blood's `http` and on nothing of the server, because a user installs only that folder. The [HTTP API](#http-api) is all they share, so it also works with servers from 0.1 on.

- **The network is a service**, `systole.Client`, with one layer over `http.Client`. Tests put a layer in between that loses requests, answers and time.
- **Handlers are a service** of the user's, one function per job name. `@derive(systole.Jobs)` writes the dispatch and a typed constructor for each job, so the compiler checks names and payloads on both sides, and that a handler returns the result it declares. What reads a result picks the type itself, with `result_as`.
- **The board** holds what the worker's threads share: jobs, leases, heartbeats and when to claim. It is plain data behind one mutex. Its functions take the time and send nothing, so tests decide the time. No request is made while the mutex is held.
- **Threads.** One claims, one sends results, one is the timer and one follows the events. Every place for a job has three: the handler's, one that cancels the handler's scope when the timer says so, and one that sends heartbeats. So a heartbeat never waits for the answer to another job's. The timer never waits for the server, so a handler hears that its lease ended on time, also while a heartbeat has no answer.
- **Results** go out as they come. What finishes while a request is out goes with the next one. A batch that is refused as a whole is sent again job by job, so only the culprit fails. A job that can't be read is reported as failed, and the rest of its claim runs.
- **Adding jobs** never merges calls of different callers. Use `enqueue_many` for that.
- **Stopping**: the worker lets the open wait end, gives running handlers their time, then tells them to stop, and then cancels their scopes. It gives back what isn't done, and jobs that arrive late, with `wait` and a timeout of 1 ms, which doesn't use the attempt. It returns when it has no job left. Without a server it gives up after the grace, and the leases end by themselves. The same goes for a worker whose scope is cancelled: it sends nothing more. `run` stops watching for signals after the first one, so a second one ends the program.
- **What Blood can't do**: stop a handler that never waits, or catch a trap in one. The first keeps its lease, since giving the job away would run it twice. The second ends the program, and the leases end by themselves.

## Schedules

Five-field cron and the `@daily` style presets, through Blood's `schedule` and `time` packages, in any IANA time zone (default `UTC`). A local time that a clock change skips fires at the change. One that happens twice fires the first time only. `every_ms` is at least 1,000 and counts from the previous due time, so it doesn't drift. Saving a schedule again with the same timing keeps its next run. A schedule accepts every field of a job in its template except `after` and `traceparent`, and returns `group` when set. A scheduled job may have `delay_ms` but not `run_at`.

## Push queues

A queue with `push` needs no worker: the server claims its jobs and POSTs each to `url`. `2xx` completes the job, with a JSON body kept as the result. `410` fails it for good. Anything else is a failed attempt. `Retry-After` in seconds sets the delay.

A request may take 29 s, 10 s of them to connect. The lease lasts 35 s, so an answer in the last second still counts when the server or its disk is slow, and the job says what went wrong instead of `lease expired`. Without a usable answer the attempt's error is `Webhook delivery failed: ` and a reason from a fixed list in `apps/systole/failures.blood`. Errors of the HTTP client quote URLs, hosts and addresses, so their text is never stored.

The server reads only push queues for delivery. It skips a claim when all jobs counted as ready are still scheduled. Up to eight webhooks run concurrently, at most two from any one queue. A graceful stop returns each outstanding delivery with a 1 ms `Wait`, preserving its attempt budget. A result committed first wins. An endpoint can still see a duplicate if it finished before the interruption.

With `on_lost: "hold"`, a delivery that may have reached the endpoint is held instead of retried when no usable answer comes: a timeout, a connection lost after sending began, an answer that is too large or no HTTP, or a stop of the server while it is out. The server notes just before the first byte leaves that the delivery is on its way. If none left, as with an unknown name or a refused connection, or TLS failed before the request, it is an ordinary failed attempt. Any status is an answer and follows the rules above.

 Once database work drains, shutdown waits at most one second for cancelled network calls, webhooks and alerts, and as long for a backup that is still being checked, before checkpointing and exiting.

Requests follow Standard Webhooks: `webhook-id` (the job id), `webhook-timestamp`, and `webhook-signature: v1,<base64 HMAC-SHA256 of "id.timestamp.body">`. A job's `traceparent` goes along as a header, outside of the signature. The secret is `whsec_` plus base64. The body is `{"id","queue","name","attempt","payload"}`.

`http` URLs only, until Blood's TLS is audited. `https` needs `--allow-unaudited-tls`; without it, saving such a URL is `invalid`, and at startup the server names the queues that already have one and get no deliveries. [Webhooks](webhooks.md) shows how to reach `https` receivers through a local proxy instead. Redirects are not followed. Private and loopback addresses are allowed, since the operator who holds the token sets the URL; link-local ones (cloud metadata) are refused after the name is resolved, including IPv4-compatible, IPv4-mapped and well-known NAT64 representations. IPv6 literals are invalid in push URLs until the client can dial them.

## Alerts for people

An alert sends a message to a URL when jobs fail for good or are held. Nobody has to look at the dashboard to hear of it, and no job is needed for it.

- The first failure after a quiet time goes out at once. What follows within `every_ms` is collected and goes out together when that time is over: one message for each alert and interval at most. It counts the jobs for each queue, and names the first ten with their queue and the first line of their error, up to 200 characters. It never has a payload. An ordinary failed attempt that is retried is no news, nor is a cancelled job.
- What there is to tell is committed with the failure itself, so it survives a crash. A message that doesn't arrive goes out again after 10 s, then 20 s, up to an hour between tries, and never gives up. What fails meanwhile waits for the message after it. If the server dies while one is out, it goes out again a minute later, so a receiver can get a message twice, with the same `webhook-id`.
- A message isn't redacted once it is out. So the error is left out, as `null`, for every queue that has a `redact_after_ms`, whatever its value, and for a job that was redacted or deleted meanwhile. Queue and job names are always there.
- `format` is `systole`, `slack` or `discord`. `systole` needs a `secret` and is signed like [push deliveries](#push-queues). Its body is `{"alert","test","failed","held","counts":[{"queue","failed","held"}],"jobs":[{"id","queue","name","state","error"}]}`, with at most 100 queues in `counts`. The other two have no secret: whoever knows such a URL can write to the channel.
- Text of jobs goes into chat messages only inside a code block, where nothing is a link or a mention. Backticks, which could end the block, become `'`. For Slack `&`, `<` and `>` are escaped and `verbatim` is set, and for Discord `allowed_mentions` is empty. Long messages are cut to what the service takes, at the end of a line.
- The rules for the address are those of push URLs: no link-local ones, and `https` only with `--allow-unaudited-tls`. Slack and Discord take only `https`, so without the flag [send through a local proxy](webhooks.md#alerts-to-slack-and-discord).
- Neither the URL nor the secret is ever returned or logged. The list shows only the host. Errors come from the same fixed list as those of push queues.

Six deliveries run at once, each for at most 10 s, in tasks of their own. The writer never waits for them. One whose last try failed goes after the others that are due, so receivers that don't answer hold up the rest only while all six are taken by first tries.

## Metrics

[metrics.md](metrics.md) lists them. They must cost next to nothing:

- Core counts in the group's own memory while it changes jobs, in `Group.work`. The writer adds that to the server's totals only after the commit, before it answers. A group that rolls back or whose commit is unknown counts nothing. No metric needs a write.
- Totals start at zero with the server. They stop at the largest number instead of overflowing, and a clock that goes back counts as no time.
- Wait time runs from the later of `run_at` and `created_at`, or from the job's return to the queue after a retry or a wait. Run time ends when the attempt completes, fails, expires or starts to wait. A cancelled attempt has none, and neither has a held one: its lease may have run out long after the work ended.
- Commit time covers only the commit and its flush, and only for groups that wrote something.
- Queue names come from requests. The first 1,000 with activity get their own counters. The rest share one series without a `queue` label, which no real queue can have because names are never empty.
- A scrape reads the `queues` rows and, for up to 1,000 queues with a ready job, seeks that job through `jobs_ready`: one row for each priority in use, among plain and grouped jobs apart. How many jobs a full group holds back doesn't matter. A job added with a `run_at` in the past sorts before others that waited longer, so behind one the seek reads up to 256 rows more for each priority. With more such jobs than that, the age can be too low.
- Labels never hold a job's name, id or error.

## Backups

`GET /v1/backup` answers with a copy of the database, `application/vnd.sqlite3`. [How to use it](backups.md).

- A reader of its own holds a snapshot while the main file and then the log are copied. SQLite moves nothing newer than the oldest reader's snapshot into the main file, so its pages stay whole for the copy, and the log only grows. If all of the log was already in the main file, the next commit may start it over once. The copy compares the log's header before and after, and takes the log again if it changed.
- Automatic checkpoints stay on. Nothing has to be switched back after a failure: when the reader closes, they go on.
- The log is copied last and up to its end at that time, so every commit from before the request is in the copy. A half-written frame at the end doesn't count, as after a crash.
- The copy lies beside the database as `<database>.backup-unfinished`, mode 0600. The log is folded in there, then SQLite opens it with its full check and runs `integrity_check`. Before the first byte is sent the file loses its name, so nothing is left whatever happens later. The start removes what a crash leaves, after it has the lock.
- One at a time, another gets a `conflict`. It is also a `conflict` if the disk lacks room for the main file, twice the log and 64 MiB, or runs short of it on the way. While it is sent, the server breaks it off once less than 64 MiB is free: a commit that finds the disk full stops the server. It gives up with `overloaded` if the log passes 512 MiB, since commits fail at 1 GiB.
- It gives up when the client leaves or takes nothing for a minute, and when the server stops. The answer is chunked and then ends without its last chunk, so the client can tell.
- Without a main token it is a `conflict`, because any local program could take everything.

## MCP

`POST /mcp` (streamable HTTP, JSON replies, no sessions) and `systole mcp` (stdio, talks to a running server). Tools: `list_queues`, `list_jobs`, `get_job`, `enqueue_job`, `retry_job`, `cancel_job`, `run_job`, `settle_job`, `redact_job`, `pause_queue`, `resume_queue`, `send_signal`, `list_schedules`, `run_schedule`. Read tools carry `readOnlyHint`, `cancel_job` and `redact_job` `destructiveHint`. Same auth as the API, and a token for an app sees only the tools it may use. JSON-RPC errors echo a readable string or number request id, otherwise the id is null.

## Command line

```text
systole serve [--addr 127.0.0.1:7717] [--data ./systole.db] [--workers N] [--keep-done 24h] [--keep-failed 7d] [--allow-unaudited-tls]
systole enqueue <queue> [json] [--group G] [--name N] [--delay 5m] [--key K] [--on-duplicate keep|replace]
                        [--on-lost retry|hold] [--after ID,ID] [--when completed|finished]
systole queues | jobs [--queue Q] [--group G] [--key K] [--state S] | job <id>
systole run <id> | retry <id> | cancel <id> | settle <id> [json] | redact <id>
systole token add <name> --access A,A [--queue Q]... [--renew] | token list | token remove <name>
systole backup <file> [--force]
systole mcp | version
```

`token add` for an existing name changes its rights. `backup` writes to `<file>.part`, checks the length against the first page, flushes and only then gives it its name. It never replaces a file without `--force`, and never one that has a log or a server's lock beside it. The caller's own token comes only from `SYSTOLE_TOKEN`, never a flag, because process lists show flags. Clients read the server from `SYSTOLE_URL`. `SIGTERM` stops claims, finishes the current group, answers what is waiting and exits 0.

## Security

- Listens on `127.0.0.1:7717`. It refuses to listen anywhere else without `SYSTOLE_TOKEN`, and to start with one that has a space or a control character, which no header could carry.
- With a token set, everything except `/healthz` and the dashboard's own page needs `Authorization: Bearer` with the main token or [an app's](#tokens-for-apps). That page holds no data. It asks for the token and keeps it in session storage. Compare the main token in constant time.
- Without a token, the server checks `Host` and `Origin` so a web page can't reach it through the browser.
- No TLS: Blood's is unaudited. Put Caddy or nginx in front.
- The database and its backups hold the URLs and secrets of push queues and alerts as plain text.
- Payloads are data. The dashboard renders them as text, and MCP tools label them as untrusted.
- Request-supplied keys never go in `std.Map`; use `std.SecureMap`.

## Tests that must exist

- State machine: every arrow above, and every refused arrow.
- Model test: random ops against a simple in-memory model, schedules and clocks that go back included, with every job, counter, unique key, schedule and event compared after each group.
- Power cut at every disk write (`std.sim.sim_fs_cut_sweep`): after reopening, the file holds every confirmed group whole, and at most the next one, compared row by row. It covers every op, ticks, retention, a checkpoint, wake-ups spread over transactions, and separate sweeps for redacting, for alerts, the upgrades from migration 1 to 3 and from 3 to 5, and the first grouped enqueue, with the server's own settings. `PRAGMA integrity_check` is `ok`.
- `kill -9` of the real server under load: every `201` is still there.
- Tokens: every op that names a job, with a job of another queue in every state, answers as for an id that never was and writes nothing. Every route is tried with a token for another queue, from the route table itself, so a route without a case fails.
- Backups: jobs added and checkpoints run between the steps of the copy. The copy has every job confirmed before, `integrity_check` is `ok`, and the log folds in again afterwards. A power cut at every disk write meanwhile leaves the original as after any other cut, and the next start removes the rest.
- `node apps/systole/tests/backup.mjs ./systole`: backups under load, read by the SQLite inside Node, a server started from one, clients that leave, `SIGTERM` and `kill -9` in the middle.
- Redacting: once a job is redacted, no table has any of its content, whatever ended it. A queue that redacts at once has none after the group that ends the job.
- `node apps/systole/tests/private.mjs ./systole`: redacting by hand and by a queue's settings, over HTTP.
- Alerts: text from jobs can't end the code block or make a mention, in either chat format. No message has a payload, nor an error of a queue that redacts.
- `node apps/systole/tests/alerts.mjs ./systole`: timing, signature, retries, `kill -9` with something left to tell, a receiver that never answers, and refused addresses.
- Metrics: the model test also checks every group's counts and each queue's oldest ready job. Rolled-back groups count nothing.
- Two workers, one job: only one current lease.
- `node apps/systole/tests/outcomes.mjs ./systole`: held jobs, unique keys, `after` and `then` over HTTP, webhooks that are out while the server stops, and `kill -9` between the transactions of a wake-up.
- Run `node apps/systole/tests/upgrade.mjs ./systole /path/to/old/systole` with the released binaries of 0.1.0, 0.2.0 and 0.3.0. All seven original job states, a lease and a schedule must survive. The first two servers must refuse the upgraded file. Version 0.3.0 uses the same schema and must reopen it and see a newly saved result.
- `blood test sdk/blood`: the Blood client against real servers, with a network that fails on demand: `kill -9` in each part of a workflow and between confirmed jobs, a stop in the middle of work (no job left active, none run twice), a lease that ends while heartbeats go unanswered, two dozen jobs with slow heartbeats, a cancel, a cancelled scope, a lost answer, a refused batch, and the released servers in `SYSTOLE_OLD_BINS`.
- `bash sdk/blood/tests/install.sh ./systole`: installs that client from the last commit into a new project with the grants of its README, then builds and runs the README's program, and ends one whose handler never returns with a second signal.
- Run `node apps/systole/tests/groups-load.mjs ./systole 100000` to compare claims, completions, cap changes and group lookups with and without a full group's backlog, then with another 8,000 active groups each holding back a job.
