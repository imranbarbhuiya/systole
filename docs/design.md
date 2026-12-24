# Systole design

Status: normative. If code and this file disagree, fix one of them in the same commit.

Systole is a background job server: one native program, one SQLite file, an HTTP API any language can call. It is written in Blood.

## Promises

1. **A confirmed job is never lost.** The server answers a write only after SQLite has committed it and the disk has flushed it (`synchronous = FULL`, plus `fullfsync = ON` on macOS). `sql.sqlite` opens files with `NORMAL`, so the server sets this itself and refuses to start if reading it back shows anything else.
2. **Delivery is at least once.** A worker that dies, stalls or loses its network makes a job run again. We never say "exactly once". Handlers get a stable job id and attempt number to make repeats harmless.
3. **An old worker cannot overwrite a new one.** Every claim gets a new fencing number. Completing, failing or extending a job with an old one is refused with `lease_lost`.
4. **When the disk misbehaves, the server stops.** After a failed commit or flush the result is unknown, so every waiting request gets `503 commit_unknown` and the process exits. It does not retry the flush.

Before creating a lock file or modifying a WAL index, the server inspects an existing database through a read-only snapshot. It refuses any object outside the Systole schema, including views. The database, lock and SQLite sidecars are private to the owner (0600). Every group and timer tick verifies the flush settings inside the transaction, including after a connection replacement. A clean shutdown checkpoints and truncates the WAL. If another reader still prevents truncation after a brief retry, shutdown succeeds with a warning. Keep the `-wal` file beside the database until the next successful checkpoint.

## Shape

```text
HTTP reactor ── worker threads ── ops channel ──> writer (one thread, owns writes)
     │                 ^                              │ BEGIN, apply up to 512 ops, COMMIT + flush
     │                 └───────── replies ────────────┘ then reply, wake the reactor and queue hints
     └── SSE hub (idle workers and dashboards wait here, no thread each)
readers (read-only SQLite connections) answer GETs
```

**Group commit.** The writer takes one op, then everything already queued (up to 512), and commits them together. One flush pays for the whole group. It never sleeps to make a group bigger.

**Domain errors are not SQL errors.** `not_found`, `lease_lost`, `conflict` and `invalid` are decided before an op writes anything, so one op's refusal can't undo its neighbours. Any `sql.Error` aborts the whole group.

**Time is an argument.** Core functions take `now_ms: i64`. Only the server reads the clock, so tests control time and replays are exact.

**Core is pure policy over `sql.Db`.** `systole.core` never touches sockets, threads, the clock or randomness. Its entry points are in `pkg/core/engine.blood`, the shared types in `pkg/core/types.blood`.

## Workspace

| Path | Namespace | Holds |
|---|---|---|
| `pkg/core` | `systole.core` | Types, schema, every state change, stats |
| `apps/systole` | `systole.app` | Writer loop, HTTP API, SSE, dashboard, MCP, CLI |
| `sdk/typescript` | | Client, worker and Postgres outbox for Node, Bun and Deno |
| `sdk/rust` | | Client and worker for Tokio |
| `sdk/python` | `systole_client` | Client and worker for Python 3.11 and later, packaged as `systole-client` |
| `bench` | | Comparisons with other job systems |

## Job states

```text
            claim                complete
 ready ───────────────> active ───────────> completed
   ^                    │ │ │
   │ fail/lease expired │ │ └── wait for signal ──> waiting ── signal or timeout ──> ready
   └── attempts left ───┘ └──── no attempts left ─> failed (the dead-letter list)
 ready, waiting, active ── cancel ──> cancelled
 failed, cancelled, completed ── retry ──> ready
```

A ready job that must still wait for its `run_at` is `scheduled`. It becomes `ready` when that time comes. If the clock then goes back, a claim makes it `scheduled` again; a job that never had to wait stays claimable.

- `attempt` counts started attempts and rises on claim. `max_attempts` defaults to 5.
- A wait for a signal or a `sleep` gives the attempt back: resuming does not use one up.
- `claim_no` rises on every claim and never goes down. The lease token is `"<id>.<claim_no>"`.
- Retry delay: `min(base_ms * 2^(attempt-1), max_ms)` for `exponential`, `base_ms` for `fixed`. Defaults: exponential, 1 s, 1 h. The server spreads retries by up to ±10% using a hash of id and attempt, so it stays deterministic.
- Lease default 30 s, allowed 1 s to 1 h. An expired lease is a failed attempt with error `lease expired`.
- A lease ends when the server takes the job back, normally within a second of `lease_until`. Until then complete, fail, wait, step and heartbeat still count, however late: the work is done and nobody else has the job. After that they are `lease_lost`.
- Only finished jobs can be retried and only unfinished ones cancelled; anything else is a `conflict`. A manual retry gives all attempts back. A failed or cancelled job keeps its steps and signals and goes on from there. A completed one drops them and starts over. If another job has taken its `unique_key` meanwhile, the retry is a `conflict`, unless the key had a window (`unique_for_ms`): then both may run.
- Order within a queue: `priority` descending, then `run_at`, then `id`. Priority is -100 to 100, default 0.

## Schema

Times are Unix milliseconds. Payloads, results and errors are text. No partial or expression indexes: `bsqlite` refuses them. The tables are in `pkg/core/schema.blood`; this is what their less obvious columns mean.

`bsqlite` stops early on an index only when a query has one `ORDER BY` column, right after the columns it compares for equality, and a `LIMIT` of at most 256. Anything else reads every match first, so a claim would slow down as the table grows. The schema is built around that:

| Column | Meaning |
|---|---|
| `jobs.state` | 0 ready, 1 active, 2 waiting, 3 completed, 4 failed, 5 cancelled, 6 scheduled, kept apart from ready so claims never walk past it, 7 ready with a group |
| `jobs.rank` | Claim order of a ready job in one number: `(100 - priority) * 2^43 + run_at`. The id in the states a job has left the line for |
| `jobs.wake_at` | When a tick must next look at the job: `run_at` if scheduled, the end of the lease if active, the timeout if waiting, the finishing time once finished, null if ready |
| `jobs.parts` | How many steps and signals the job has, so a claim reads them only if there are any. Each is saved with the count before it, which keeps them in order |
| `jobs.part_bytes` | Bytes of all its steps and signals, names included |
| `jobs.was_active` | For a cancelled job, whether a worker had it. Only that worker's heartbeat hears `cancelled` |
| `queues.rate_tat` | GCRA's theoretical arrival time, in nanoseconds |
| `queues.wake_at` | When the rate limit lets the next job go, if nothing else holds the queue back |
| `uniques.expires_at` | Null when the key is held until its job finishes |

`jobs_ready(queue, state, rank)` serves claims and `jobs_wake(state, wake_at)` every timer. More indexes cost more than they save: each one is written on every change of state. `jobs(name, id)` made batches of 512 enqueues 26% slower, and listing a name no job has took as long as before.

### Limits per customer

`group` is a queue-local name. The queue's `max_active_per_group` (default 0, unlimited) applies separately to each named group. Ungrouped jobs are exempt. Every active job still counts toward `max_active`. Waiting and scheduled jobs use neither slot. Jobs held by a full group still show and count as ready. Workers get the first eligible job by priority, run time and id. Lowering a cap leaves existing leases alone, even above the new cap.

Migration 2 adds nullable group names to jobs and schedules, and the cap and a grouped-ready count to queues. Migration 1 is frozen. Old jobs need no backfill. The public ready count adds stored states 0, 7 and 6. Queues with no grouped ready jobs use the original batched claim query. Only grouped jobs write these additional tables.

- `group_jobs` holds one row per grouped job until retention. A negative rank means it is out of line. `group_order(queue, group_name, rank)` finds the first ready member. `group_list(queue, group_name, list_id)` pages a group's ids newest first, then a join with `jobs`, up to 4,096 ids at a time, applies any other filters. `list_id` copies `job_id` because `bsqlite` cannot stop early on a rowid alias. The query names the index because its equality prefix ties with `group_order`.
- `group_heads` holds the active count and first ready job per nonempty group (active or ready). Its rowid is that job's id, so equal ranks break ties by job id. With only active jobs it keeps the last head id and a negative rank. Ids cannot be reused. Each change updates membership, active count and head in the same transaction. A higher priority arrival can replace the head even while every slot is occupied.
- `group_ready(queue, ready, active, rank)` separates groups with ready jobs from those with only leases. Within the ready range it finds the best head at each distinct active count below the cap. A range seek skips to the next occupied count. Cap one needs just the rank probe at zero. Cost depends on distinct eligible active counts, never on the number of held jobs. With no cap, the first grouped job comes straight from `jobs_ready` at state 7. Compare the winner with the first ungrouped job, then repeat after taking a job. No later member can beat its own head.
- Changing the cap writes one queue row. One seek for the least active count among groups with ready work suffices to decide whether to wake workers. No job or head needs reclassification, so the next claim, even in this transaction, sees the new cap. A released slot or raised cap wakes workers when the queue can deliver work.

The `queues` counters change in the same transaction as the job, so stats are always exact and never scan `jobs`. `attempts` records failed attempts only, by claim number, since a retried job counts its attempts from 1 again. An index or column that measurements show is wrong gets changed here first.

`queues_push(push_url)` finds the queues that the server delivers itself, which `push_queues` returns. Updates never touch it.

`find_job` reads in one transaction on a reader's connection, so the job, its attempts, steps and signals fit together however fast they change, and the writer never waits for it.

`migrate` upgrades an older file and refuses one that a newer version wrote. Version 0.1.0 refuses a version 2 file during schema inspection.

Core checks stored states, limits and times when it reads them. A value it can't have written is a database error, not a crash.

## Tick

The writer also wakes for the nearest of: next due job, next expiring lease, next schedule, and 1 s. A tick, in its own transaction, handles at most 512 rows of each kind:

1. Expired leases become a retry or `failed`.
2. Scheduled jobs that came due and waiting jobs whose timeout passed become `ready`. The first claim of a transaction does this too, so they never wait for a tick. When more than 512 come due together, the rest follow in the next transactions, earliest first.
3. Due schedules enqueue one job each and move `next_at` past now. Missed runs collapse into one.
4. Finished jobs past retention are deleted (completed and cancelled 24 h, failed 7 days), and so are unique keys whose window has passed.

## HTTP API

JSON in and out. Errors are `{"error":{"code":"lease_lost","message":"..."}}`. Codes: `invalid` 400, `unauthorized` 401, `not_found` 404, `conflict` 409, `lease_lost` 409, `too_large` 413, `overloaded` 503, `commit_unknown` 503. Ids are strings. Unknown query parameters are invalid, including on writes. JSON strings must contain paired UTF-16 surrogate escapes or none, including in nested payloads and object keys.

The server allows up to 2,048 connections and reserves one eighth for ordinary requests. At startup it tries to raise the open file limit to leave 64 descriptors free and logs smaller caps if the OS requires them. The first request header must arrive within four seconds. After each reply, a connection can stay idle for 65 seconds. Under pressure the server closes the longest-idle connections first. A request has two minutes from accept or the previous reply, with at most 15 seconds between reads after the first byte. A full stream or worker lane returns JSON `503 overloaded`. A refused stream connection closes with the response. Closing the longest-idle connection can cut off a pipelined request, so don't pipeline. Slow uploads keep their memory until they finish or time out, so a proxy in front should limit how many a client can open. For rejected uploads, the server drains incoming bytes for up to two seconds so clients can read the error.

Only `/v1/jobs/batch` and `/v1/complete` accept batches. The HTTP library can reject a request before dispatch, for example for invalid HTTP framing or targets, unsupported methods, an oversized chunked body or a request above a route's transport limit. These protocol responses can be plain text. Application errors, including body lengths checked by the request handler, use the JSON shape above.

| Route | Does |
|---|---|
| `POST /v1/jobs` | Enqueue. `201`, or `200` with `"duplicate": true` when `unique_key` matches |
| `POST /v1/jobs/batch` | `{"jobs":[..]}`, up to 1,000, all or nothing |
| `GET /v1/jobs?queue&group&state&name&before&limit` | Newest first, cursor is `before=<id>`, limit up to 200. `group` requires `queue` |
| `GET /v1/jobs/{id}` | One job with payload, result, attempts, steps |
| `POST /v1/jobs/{id}/cancel`, `/retry` | |
| `POST /v1/claim` | `{"queues":["mail"],"limit":10,"worker":"host-1","lease_ms":30000}`. Never waits |
| `POST /v1/jobs/{id}/complete` | `{"lease","result"?}` |
| `POST /v1/complete` | `{"jobs":[{"id","lease","result"?}]}`, up to 1,000, one result per job |
| `POST /v1/jobs/{id}/fail` | `{"lease","error","retry"?: bool,"retry_in_ms"?}` |
| `POST /v1/jobs/{id}/heartbeat` | `{"lease","lease_ms"?,"progress"?}`, answers `{"cancelled": bool}` |
| `PUT /v1/jobs/{id}/steps/{key}` | `{"lease","result"}`. Saves a step once; a repeat returns the saved result |
| `POST /v1/jobs/{id}/wait` | `{"lease","signal"?,"timeout_ms"}`. Parks the job. No `signal` means sleep |
| `POST /v1/jobs/{id}/signals/{name}` | Any JSON body. Saved even if the job isn't waiting yet; first one wins |
| `GET /v1/queues`, `GET/PUT /v1/queues/{q}` | Stats; `{"paused"?,"max_active"?,"max_active_per_group"?,"rate_limit"?: {"limit","per_ms"} or null, "push"?: {"url","secret"} or null}`. Reads never return the secret |
| `GET /v1/schedules`, `PUT/DELETE /v1/schedules/{name}`, `POST /v1/schedules/{name}/run` | `{"cron" or "every_ms","timezone"?,"job":{..},"paused"?}` |
| `GET /v1/events?queues=a,b&jobs=true` | SSE. `ready` `{"queue"}` and `cancelled` `{"id","queue"}` by default. `jobs=true` adds `job` `{"id","queue","state"}` on changes. At most 256 queue names, and about 8 KB of URL. Without `queues`, every queue. A name with a comma can't be in the list, since it is split after decoding. On `refresh` `{}`, check for work or fetch current state |
| `GET /healthz`, `/readyz`, `/metrics` | [Metrics](metrics.md) in Prometheus text |
| `GET /` | Dashboard, embedded in the program |
| `POST /mcp` | MCP server for agents |

Enqueue body:

```json
{
  "queue": "mail", "group": "customer-42", "name": "welcome", "payload": {"to": "ada@example.com"},
  "priority": 0, "delay_ms": 0, "max_attempts": 5,
  "backoff": {"kind": "exponential", "base_ms": 1000, "max_ms": 3600000},
  "unique_key": "welcome:42", "unique_for_ms": 86400000
}
```

Only `queue` is required. `name` defaults to `""`, `payload` to `null`. `run_at` (Unix ms) replaces `delay_ms`; both is `invalid`. A `unique_key` blocks duplicates until its job finishes, or for `unique_for_ms` from creation if that is given. Queue, group, name, key and signal names: 1 to 200 bytes, no control characters. A body is at most 1 MiB, a batch 16 MiB. An unknown field is `invalid`, so typos fail loudly. The window limits how often a job is added, not how many run, so an old job can be retried after its window even if a newer one has the key.

Other limits, all checked in core:

| What | Allowed |
|---|---|
| `max_attempts` | 1 to 1,000 |
| Delays, waits, backoffs, intervals, `unique_for_ms` | Up to 10 years. Core's clock stops at the year 2200, so a lease, delay, wait or window that would end later is `invalid`, and a schedule doesn't run again |
| Payload, result, step result, signal payload | 1 MiB each |
| `error` | Cut to 64 KiB |
| Worker | Up to 200 bytes, may be empty |
| Claim | 1 to 100 queues, `limit` 1 to 1,000. It stops before the job that would take payloads, steps and signals past 16 MiB, counting 32 bytes more for each step and signal, but always takes one |
| `progress` | 0 to 100 |
| Steps and signals | 10,000 per job together, and 16 MiB with their names; more bytes are `invalid`, more parts a `conflict` |
| `max_active`, `max_active_per_group` | Integers from 0 to 1,000,000, zero means unlimited |
| `rate_limit` | `limit` 1 to 1,000,000, `per_ms` 1 ms to 30 days. Up to `limit` claims may go at once |

### Answers

Times are Unix ms. Unset fields are `null`, never missing. `payload`, step results and signal payloads are the JSON values themselves, not strings of JSON.

| Answer | Shape |
|---|---|
| Job | `{"id","queue","group","name","state","priority","run_at","attempt","max_attempts","worker","lease_until","backoff":{"kind","base_ms","max_ms"},"unique_key","schedule","created_at","started_at","finished_at","progress","error","result","payload"}` |
| One job | The job, plus `"attempts":[{"attempt","worker","started_at","ended_at","error"}]`, `"steps":[{"key","result"}]`, `"signals":[{"name","payload"}]` |
| Job list | `{"jobs":[..]}`, without `payload` and `result`, and with `error` cut to 1,000 characters |
| Enqueue | `{"id","duplicate"}`, batch `{"jobs":[{"id","duplicate"}]}` |
| Claim | `{"jobs":[{"id","lease","queue","group","name","payload","attempt","max_attempts","lease_until","steps","signals"}]}` |
| Batch complete | `{"results":[{"ok":true} or {"error":{"code","message"}}]}`, in order |
| Step | `{"result"}` |
| Heartbeat | `{"lease_until","cancelled"}` |
| Complete, fail, wait, signal, cancel, retry | `{"state"}`, the job's state now |
| Queues | One is the bare object. `{"queues":[{"name","paused","max_active","max_active_per_group","rate_limit","push":{"url"},"counts":{"ready","active","waiting","completed","failed","cancelled"},"oldest_ready_at"}]}` |
| Schedules | `{"schedules":[{"name","cron","every_ms","timezone","job","paused","next_at","last_at","last_job"}]}` |
| Everything else | `{"ok":true}` |

`oldest_ready_at` says since when the oldest job that could run has been able to: the later of its `run_at` and `created_at`. It is `null` without such a job, and ignores pauses and limits, so a job held back by a full group counts.

`state` is `scheduled`, `ready`, `active`, `waiting`, `completed`, `failed` or `cancelled`. Filtering by `ready` includes scheduled jobs, `scheduled` gives only those.

**Idle workers don't poll.** A worker opens one event stream and claims on `ready` or `refresh`, plus once every 15 s in case an event was lost. Cancellation hints trigger a lease check. The database is the truth.

The reactor sends at most one buffer per subscriber per commit, with at most one ready hint per queue. More than 64 job changes in a commit produce one `refresh` event for `jobs=true` subscribers. Workers still get filtered hints. More than 64 cancellations or 64 ready queues trigger a refresh for all subscribers. The same applies to an individual stream if its events would exceed 8 KiB. The writer queues at most eight commits of hints and requests a refresh on overflow. The server requests 8 KiB socket send buffers for streams and disconnects a reader on a blocked or partial send. It keeps no backlog for that reader.

A queue gets a `ready` event whenever a claim that would have found nothing may now find a job: a job arrives or comes back, a delayed job comes due, a slot under `max_active` or `max_active_per_group` frees, the rate limit allows another claim, or the queue is resumed. A claim that stops at its `limit` or at 16 MiB names each of its queues that still has a job to give, so a worker that got less than it asked for claims again at once. The stream sends a comment every 15 s, so clients can tell a quiet server from a dead connection.

**Cancelling a running job** ends its lease for everything except `heartbeat`, which answers `"cancelled": true` until the job is claimed again, retried or deleted. `complete` and `fail` answer `lease_lost`.

**Limits.** `max_active` caps running jobs per queue (0 is no cap). `rate_limit` is GCRA over claims. All limits are enforced inside the claim transaction.

## Workflows

A workflow is an ordinary job whose handler saves steps. On resume, `ctx.step(key, fn)` returns the saved result and does not run `fn` again. `ctx.sleep` and `ctx.waitForSignal` park the job, which holds no worker while it waits. A crash between a step's side effect and its save repeats that step, and the docs say so.

A woken handler starts again from the top and learns what happened from the claim alone. The server does not record why it woke, so clients keep that in steps, under keys that start with `$` and are closed to users:

| Key | Result | Saved |
|---|---|---|
| `$sleep:<key>`, `$wait:<signal>` | Deadline in Unix ms, server time | Before the first `wait` call |
| `$timeout:<signal>` | `true` | When a claim made at or after the deadline has no such signal. From then on the wait counts as timed out, even if the signal comes later |

A client that wakes early calls `wait` again for the time left. This needs three things from the server: `lease_until` in a claim is exactly the claim's time plus `lease_ms`, which tells the client the server's time. A `wait` for a signal that is already saved makes the job `ready` at once. A job whose `wait` ran out is never claimable before `timeout_ms` has passed.

## Schedules

Five-field cron and the `@daily` style presets, through Blood's `schedule` and `time` packages, in any IANA time zone (default `UTC`). A local time that a clock change skips fires at the change. One that happens twice fires the first time only. `every_ms` is at least 1,000 and counts from the previous due time, so it doesn't drift. Saving a schedule again with the same timing keeps its next run. A schedule accepts `group` in its job template and returns it when set. A scheduled job may have `delay_ms` but not `run_at`.

## Push queues

A queue with `push` needs no worker: the server claims its jobs and POSTs each to `url`. `2xx` completes the job, with a JSON body kept as the result. `410` fails it for good. Anything else is a failed attempt. `Retry-After` in seconds sets the delay.

A delivery holds a 30 s lease. The request gives up one second before that, so the job says what went wrong instead of `lease expired`, and connecting may take 10 s. Without a usable answer the attempt's error is `Webhook delivery failed: ` and a reason from a fixed list in `apps/systole/failures.blood`. Errors of the HTTP client quote URLs, hosts and addresses, so their text is never stored.

The server reads only push queues for delivery. It skips a claim when all jobs counted as ready are still scheduled. Up to eight webhooks run concurrently, at most two from any one queue. A graceful stop returns each outstanding delivery with a 1 ms `Wait`, preserving its attempt budget. A result committed first wins. An endpoint can still see a duplicate if it finished before the interruption. Once database work drains, shutdown waits at most one second for cancelled network calls before checkpointing and exiting.

Requests follow Standard Webhooks: `webhook-id` (the job id), `webhook-timestamp`, and `webhook-signature: v1,<base64 HMAC-SHA256 of "id.timestamp.body">`. The secret is `whsec_` plus base64. The body is `{"id","queue","name","attempt","payload"}`.

`http` URLs only, until Blood's TLS is audited. `https` needs `--allow-unaudited-tls`; without it, saving such a URL is `invalid`, and at startup the server names the queues that already have one and get no deliveries. [Webhooks](webhooks.md) shows how to reach `https` receivers through a local proxy instead. Redirects are not followed. Private and loopback addresses are allowed, since the operator who holds the token sets the URL; link-local ones (cloud metadata) are refused after the name is resolved, including IPv4-compatible, IPv4-mapped and well-known NAT64 representations. IPv6 literals are invalid in push URLs until the client can dial them.

## Metrics

[metrics.md](metrics.md) lists them. They must cost next to nothing:

- Core counts in the group's own memory while it changes jobs, in `Group.work`. The writer adds that to the server's totals only after the commit, before it answers. A group that rolls back or whose commit is unknown counts nothing. No metric needs a write.
- Totals start at zero with the server. They stop at the largest number instead of overflowing, and a clock that goes back counts as no time.
- Wait time runs from the later of `run_at` and `created_at`, or from the job's return to the queue after a retry or a wait. Run time ends when the attempt completes, fails, expires or starts to wait. A cancelled attempt has none.
- Commit time covers only the commit and its flush, and only for groups that wrote something.
- Queue names come from requests. The first 1,000 with activity get their own counters. The rest share one series without a `queue` label, which no real queue can have because names are never empty.
- A scrape reads the `queues` rows and, for up to 1,000 queues with a ready job, seeks that job through `jobs_ready`: one row for each priority in use, among plain and grouped jobs apart. How many jobs a full group holds back doesn't matter. A job added with a `run_at` in the past sorts before others that waited longer, so behind one the seek reads up to 256 rows more for each priority. With more such jobs than that, the age can be too low.
- Labels never hold a job's name, id or error.

## MCP

`POST /mcp` (streamable HTTP, JSON replies, no sessions) and `systole mcp` (stdio, talks to a running server). Tools: `list_queues`, `list_jobs`, `get_job`, `enqueue_job`, `retry_job`, `cancel_job`, `pause_queue`, `resume_queue`, `send_signal`, `list_schedules`, `run_schedule`. Read tools carry `readOnlyHint`, `cancel_job` `destructiveHint`. Same auth as the API. JSON-RPC errors echo a readable string or number request id, otherwise the id is null.

## Command line

```text
systole serve [--addr 127.0.0.1:7717] [--data ./systole.db] [--workers N] [--keep-done 24h] [--keep-failed 7d] [--allow-unaudited-tls]
systole enqueue <queue> [json] [--group G] [--name N] [--delay 5m] [--key K]
systole queues | jobs [--queue Q] [--group G] [--state S] | job <id> | retry <id> | cancel <id>
systole mcp | version
```

The token comes only from `SYSTOLE_TOKEN`, never a flag, because process lists show flags. Clients read the server from `SYSTOLE_URL`. `SIGTERM` stops claims, finishes the current group, answers what is waiting and exits 0.

## Security

- Listens on `127.0.0.1:7717`. It refuses to listen anywhere else without `SYSTOLE_TOKEN`.
- With a token set, everything except `/healthz` and the dashboard's own page needs `Authorization: Bearer`. That page holds no data. It asks for the token and keeps it in session storage. Compare tokens in constant time.
- Without a token, the server checks `Host` and `Origin` so a web page can't reach it through the browser.
- No TLS: Blood's is unaudited. Put Caddy or nginx in front.
- Payloads are data. The dashboard renders them as text, and MCP tools label them as untrusted.
- Request-supplied keys never go in `std.Map`; use `std.SecureMap`.

## Tests that must exist

- State machine: every arrow above, and every refused arrow.
- Model test: random ops against a simple in-memory model, schedules and clocks that go back included, with every job, counter, unique key, schedule and event compared after each group.
- Power cut at every disk write (`std.sim.sim_fs_cut_sweep`): after reopening, the file holds every confirmed group whole, and at most the next one, compared row by row. It covers every op, ticks, retention, a checkpoint, and separate sweeps for the upgrade from migration 1 and the first grouped enqueue, with the server's own settings. `PRAGMA integrity_check` is `ok`.
- `kill -9` of the real server under load: every `201` is still there.
- Metrics: the model test also checks every group's counts and each queue's oldest ready job. Rolled-back groups count nothing.
- Two workers, one job: only one current lease.
- Run `node apps/systole/tests/upgrade.mjs ./systole /path/to/v0.1.0/systole` with the released binary. All seven job states, a lease and a schedule must survive, and the old server must refuse the upgraded file.
- Run `node apps/systole/tests/groups-load.mjs ./systole 100000` to compare claims, completions, cap changes and group lookups with and without a full group's backlog, then with another 8,000 active groups each holding back a job.
