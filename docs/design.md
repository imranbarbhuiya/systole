# Systole design

Status: normative. If code and this file disagree, fix one of them in the same commit.

Systole is a background job server: one native program, one SQLite file, an HTTP API any language can call. It is written in Blood.

## Promises

1. **A confirmed job is never lost.** The server answers a write only after SQLite has committed it and the disk has flushed it (`synchronous = FULL`, plus `fullfsync = ON` on macOS). `sql.sqlite` opens files with `NORMAL`, so the server sets this itself and refuses to start if reading it back shows anything else.
2. **Delivery is at least once.** A worker that dies, stalls or loses its network makes a job run again. We never say "exactly once". Handlers get a stable job id and attempt number to make repeats harmless.
3. **An old worker cannot overwrite a new one.** Every claim gets a new fencing number. Completing, failing or extending a job with an old one is refused with `lease_lost`.
4. **When the disk misbehaves, the server stops.** After a failed commit or flush the result is unknown, so every waiting request gets `503 commit_unknown` and the process exits. It does not retry the flush.

## Shape

```text
HTTP reactor ── worker threads ── ops channel ──> writer (one thread, owns writes)
     │                 ^                              │ BEGIN, apply up to 512 ops, COMMIT + flush
     │                 └───────── replies ────────────┘ then reply, then publish events
     └── SSE hub (idle workers and dashboards wait here, no thread each)
readers (read-only SQLite connections) answer GETs
```

**Group commit.** The writer takes one op, then everything already queued (up to 512), and commits them together. One flush pays for the whole group. It never sleeps to make a group bigger.

**Domain errors are not SQL errors.** `not_found`, `lease_lost`, `conflict` and `invalid` are decided before an op writes anything, so one op's refusal can't undo its neighbours. Any `sql.Error` aborts the whole group.

**Time is an argument.** Core functions take `now_ms: i64`. Only the server reads the clock, so tests control time and replays are exact.

**Core is pure policy over `sql.Db`.** `systole.core` never touches sockets, threads, the clock or randomness.

## Workspace

| Path | Namespace | Holds |
|---|---|---|
| `pkg/core` | `systole.core` | Types, schema, every state change, stats |
| `pkg/cron` | `systole.cron` | Cron parsing and next-run times with time zones |
| `apps/systole` | `systole.app` | Writer loop, HTTP API, SSE, dashboard, MCP, CLI |
| `sdk/typescript` | | Client and worker for Node, Bun and Deno |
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

A delayed job is `ready` with `run_at` in the future. The API shows it as `scheduled`.

- `attempt` counts started attempts and rises on claim. `max_attempts` defaults to 5.
- A wait for a signal or a `sleep` gives the attempt back: resuming does not use one up.
- `claim_no` rises on every claim and never goes down. The lease token is `"<id>.<claim_no>"`.
- Retry delay: `min(base_ms * 2^(attempt-1), max_ms)` for `exponential`, `base_ms` for `fixed`. Defaults: exponential, 1 s, 1 h. The server spreads retries by up to ±10% using a hash of id and attempt, so it stays deterministic.
- Lease default 30 s, allowed 1 s to 1 h. An expired lease is a failed attempt with error `lease expired`.
- Order within a queue: `priority` descending, then `run_at`, then `id`. Priority is -100 to 100, default 0.

## Schema

Times are Unix milliseconds. Payloads, results and errors are text. No partial or expression indexes: `bsqlite` refuses them.

```sql
CREATE TABLE jobs(
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  queue TEXT NOT NULL, name TEXT NOT NULL,
  state INTEGER NOT NULL,            -- 0 ready 1 active 2 waiting 3 completed 4 failed 5 cancelled
  priority INTEGER NOT NULL, run_at INTEGER NOT NULL,
  attempt INTEGER NOT NULL, max_attempts INTEGER NOT NULL,
  claim_no INTEGER NOT NULL, lease_until INTEGER NOT NULL, worker TEXT NOT NULL,
  backoff INTEGER NOT NULL, backoff_base_ms INTEGER NOT NULL, backoff_max_ms INTEGER NOT NULL,
  unique_key TEXT, schedule TEXT,
  created_at INTEGER NOT NULL, started_at INTEGER, finished_at INTEGER,
  progress INTEGER NOT NULL, error TEXT, result TEXT, payload TEXT NOT NULL
);
CREATE INDEX jobs_ready  ON jobs(queue, state, priority DESC, run_at, id);
CREATE INDEX jobs_due    ON jobs(state, run_at);
CREATE INDEX jobs_lease  ON jobs(state, lease_until);
CREATE INDEX jobs_done   ON jobs(state, finished_at);
CREATE TABLE uniques(queue TEXT NOT NULL, key TEXT NOT NULL, job_id INTEGER NOT NULL, expires_at INTEGER NOT NULL, PRIMARY KEY(queue, key)) WITHOUT ROWID;
CREATE TABLE queues(name TEXT PRIMARY KEY, paused INTEGER NOT NULL, max_active INTEGER NOT NULL, rate_limit INTEGER NOT NULL, rate_per_ms INTEGER NOT NULL, rate_tat INTEGER NOT NULL,
  ready INTEGER NOT NULL, active INTEGER NOT NULL, waiting INTEGER NOT NULL, completed INTEGER NOT NULL, failed INTEGER NOT NULL, cancelled INTEGER NOT NULL) WITHOUT ROWID;
CREATE TABLE schedules(name TEXT PRIMARY KEY, spec TEXT NOT NULL, timezone TEXT NOT NULL, template TEXT NOT NULL, paused INTEGER NOT NULL, next_at INTEGER NOT NULL, last_at INTEGER, last_job INTEGER) WITHOUT ROWID;
CREATE TABLE steps(job_id INTEGER NOT NULL, key TEXT NOT NULL, result TEXT NOT NULL, at INTEGER NOT NULL, PRIMARY KEY(job_id, key)) WITHOUT ROWID;
CREATE TABLE signals(job_id INTEGER NOT NULL, name TEXT NOT NULL, payload TEXT NOT NULL, at INTEGER NOT NULL, PRIMARY KEY(job_id, name)) WITHOUT ROWID;
CREATE TABLE attempts(job_id INTEGER NOT NULL, attempt INTEGER NOT NULL, worker TEXT NOT NULL, started_at INTEGER NOT NULL, ended_at INTEGER NOT NULL, error TEXT NOT NULL, PRIMARY KEY(job_id, attempt)) WITHOUT ROWID;
```

`queues` counters change in the same transaction as the job, so stats are always exact and never scan `jobs`. `attempts` records failed attempts only. An index or column that measurements show is wrong gets changed here first.

## Tick

The writer also wakes for the nearest of: next due job, next expiring lease, next schedule, and 1 s. A tick, in its own transaction, handles at most 512 rows of each kind:

1. Expired leases become a retry or `failed`.
2. Waiting jobs whose timeout passed become `ready`.
3. Due schedules enqueue one job each and move `next_at` past now. Missed runs collapse into one.
4. Finished jobs past retention are deleted (completed and cancelled 24 h, failed 7 days).

## HTTP API

JSON in and out. Errors are `{"error":{"code":"lease_lost","message":"..."}}`. Codes: `invalid` 400, `unauthorized` 401, `not_found` 404, `conflict` 409, `lease_lost` 409, `too_large` 413, `overloaded` 503, `commit_unknown` 503. Ids are strings.

| Route | Does |
|---|---|
| `POST /v1/jobs` | Enqueue. `201`, or `200` with `"duplicate": true` when `unique_key` matches |
| `POST /v1/jobs/batch` | `{"jobs":[..]}`, up to 1,000, all or nothing |
| `GET /v1/jobs?queue&state&name&before&limit` | Newest first, cursor is `before=<id>`, limit up to 200 |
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
| `GET /v1/queues`, `GET/PUT /v1/queues/{q}` | Stats; `{"paused"?,"max_active"?,"rate_limit"?: {"limit","per_ms"} or null}` |
| `GET /v1/schedules`, `PUT/DELETE /v1/schedules/{name}`, `POST /v1/schedules/{name}/run` | `{"cron" or "every_ms","timezone"?,"job":{..},"paused"?}` |
| `GET /v1/events?queues=a,b` | SSE. `ready` `{"queue"}` when a queue has work; `job` `{"id","queue","state"}` on changes |
| `GET /healthz`, `/readyz`, `/metrics` | Metrics in Prometheus text |
| `GET /` | Dashboard, embedded in the program |
| `POST /mcp` | MCP server for agents |

Enqueue body:

```json
{
  "queue": "mail", "name": "welcome", "payload": {"to": "ada@example.com"},
  "priority": 0, "delay_ms": 0, "max_attempts": 5,
  "backoff": {"kind": "exponential", "base_ms": 1000, "max_ms": 3600000},
  "unique_key": "welcome:42", "unique_for_ms": 86400000
}
```

Only `queue` is required. `name` defaults to `""`, `payload` to `null`. `run_at` (Unix ms) replaces `delay_ms`; both is `invalid`. A `unique_key` blocks duplicates until its job finishes, or for `unique_for_ms` from creation if that is given. Queue, name, key and signal names: 1 to 200 bytes, no control characters. A body is at most 1 MiB, a batch 16 MiB. An unknown field is `invalid`, so typos fail loudly.

**Idle workers don't poll.** A worker opens one event stream, and claims when it sees `ready`, plus once every 15 s in case an event was dropped. Events are hints. The database is the truth.

**Limits.** `max_active` caps running jobs per queue (0 is no cap). `rate_limit` is GCRA over claims. Both are enforced inside the claim transaction.

## Workflows

A workflow is an ordinary job whose handler saves steps. On resume, `ctx.step(key, fn)` returns the saved result and does not run `fn` again. `ctx.sleep` and `ctx.waitForSignal` park the job, which holds no worker while it waits. A crash between a step's side effect and its save repeats that step, and the docs say so.

## Security

- Listens on `127.0.0.1:7717`. It refuses to listen anywhere else without `SYSTOLE_TOKEN`.
- With a token set, everything except `/healthz` needs `Authorization: Bearer`. The dashboard asks for it and keeps it in session storage. Compare tokens in constant time.
- Without a token, the server checks `Host` and `Origin` so a web page can't reach it through the browser.
- No TLS: Blood's is unaudited. Put Caddy or nginx in front.
- Payloads are data. The dashboard renders them as text, and MCP tools label them as untrusted.
- Request-supplied keys never go in `std.Map`; use `std.SecureMap`.

## Tests that must exist

- State machine: every arrow above, and every refused arrow.
- Model test: random ops against a simple in-memory model, with counters and invariants checked after every op.
- Power cut at every disk write (`std.sim.sim_fs_cut_sweep`): after reopening, every confirmed op is present and `PRAGMA integrity_check` is `ok`.
- `kill -9` of the real server under load: every `201` is still there.
- Two workers, one job: only one current lease.
