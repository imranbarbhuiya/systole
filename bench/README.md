# Queue benchmark

Run **Queue benchmarks** manually in Actions for the five-round comparison. It has two suites, each on one `ubuntu-24.04` runner of its own:

- `tools` compares Systole with other job systems. Each is measured through a client its users would use.
- `clients` measures one Systole server through plain HTTP, which shows the server by itself, and through each of its own clients.

Compare numbers within a suite only. Download `queue-results-tools` and `queue-results-clients` for host and version metadata, the random seed, arguments, one JSON file per system per round, raw pickup samples in microseconds, memory samples in KiB, crash IDs and the Markdown tables. The job summary contains the same tables. Manual dispatch requires the workflow on the default branch.

A push touching `bench/**` on the `bench` branch runs one quick validation round. It uses 2,000 measured enqueues per case and 500 finished jobs for disk. **Do not use it to rank systems.** It catches integration errors, including version and protocol mismatches.

## Reproduce

After placing the Linux Systole binary as described below (or selecting only external tools), run from this directory with Docker (including Buildx and cgroup v2), Python 3.10+, Node 24.24.0 and Go 1.27.5:

```sh
(cd ../sdk/typescript && npm ci --ignore-scripts && npm run build)
npm ci --ignore-scripts
go build -mod=readonly -o driver .
go test -p 2 .
python3 run.py --out out
python3 report.py out
```

The `clients` suite also needs the Python, Rust and Blood clients:

```sh
uv venv -p 3.14 .venv && uv pip install -p .venv/bin/python -r requirements.txt ../sdk/python
cargo build --release --locked --manifest-path rust/Cargo.toml
blood build driver.main -o blood/driver
python3 run.py --suite clients --out out/clients
python3 report.py out/clients
```

For a short targeted check use e.g. `python3 run.py --seed 7 --out out/redis bullmq bullmq-aof`. Use a new output directory each time. To render an extracted artifact, pass its directory to `report.py`. The workflow runs `python3 run.py --official` on dispatch. Each report records the equivalent seeded command. The seed orders systems independently within each round and shuffles the concurrency and bulk cases.

All workload knobs, store images, durability modes and worker overrides are in [settings.json](settings.json). npm and Go lock the clients and transitive dependencies. The [beanstalkd build](Beanstalk.Dockerfile) checks the release archive and uses GNU C17 for the release's legacy C function declarations. Each experiment creates a new volume and container with unique names and an ephemeral loopback port. No shared stores or cleanup by prefix. Preparation pulls images before timing. Only one system runs at a time.

## What runs

| System | Producer | No-op worker and confirmation |
|---|---|---|
| BullMQ 6.9.1, ioredis 6.2.0, Redis 8.12.2 | Queue.add and [addBulk](https://docs.bullmq.io/guide/queues/adding-bulks) on one queue | Worker concurrency and completed events |
| pg-boss 12.43.0, Postgres 19.0 | send and insert | [work](https://pgboss.io/api/workers) with a batch up to concurrency, LISTEN/NOTIFY and immediate refill after a full batch. Check no unfinished rows remain. |
| Graphile Worker 0.18.1, Postgres 19.0 | [addJob and addJobs](https://worker.graphile.org/docs/library/add-job) with no serial queue key | run with concurrent tasks, per-job info logging muted. Wait for committed deletes because job:complete can precede deletion. |
| River 0.51.3, Postgres 19.0 | Insert and [InsertManyFast](https://riverqueue.com/docs/batch-insert) via COPY | MaxWorkers, completion subscription, 1 ms cooldown for both insert notifications and fetches. The default 100 ms cooldown caps each at ten per second. |
| Faktory 1.10.0 including its Redis | Bundled Go client Push and PushBulk | One connection per lane, Fetch and Ack |
| beanstalkd 1.13, go-beanstalk 0.2.0 | Put, single only | One connection per lane, Reserve and Delete |
| Systole, provisional build | `enqueue` and `enqueueMany` of [our TypeScript client](../sdk/typescript), which puts jobs added at the same time into one request | `Worker` with the given concurrency. Wait until the server counts no unfinished jobs. |

Actions builds the ref in `tools.systole.ref` using Blood 0.0.20 and records its resolved commit in `host.json`. Use that SHA to reproduce a particular run. For local tests, first build the Linux binary for the Docker architecture with `blood build systole.app.main -o systole` at that revision and place it at `bench/systole`. To run only Systole use `python3 run.py --out out/systole systole`.

## One server, every client

| Name | What drives the server |
|---|---|
| `http` | [A load generator in Go](http.go) that only frames requests on kept connections. Adding uses one connection per producer. Finishing uses one connection per 100 slots, which finishes all jobs it holds and claims as many in the same request. |
| `typescript` | The same as Systole in the other suite, on Node 24 |
| `python` | [`AsyncClient` and `AsyncWorker`](driver.py) on CPython 3.14 |
| `python-threads` | `Client` and `Worker`, the blocking ones, with one thread per producer and a plain function as the handler |
| `rust` | [The Rust client](rust/src/main.rs) on Tokio's multi-threaded runtime |
| `blood` | [The Blood client](blood/main.blood), with a thread per producer and three per slot. Blood 0.0.20 gives a program about 250 threads, so it has no figures for 400 slots. The jobs of that case are still drained and checked, with 75 slots. |

The jobs, cases and checks are those of the other suite, without the disk, memory and crash runs. One case is added: four producers sending batches of 100, then a worker with 400 slots.

`http` is not an upper limit for the clients. They put jobs added at the same time into one request, and it sends one request for each, so a client can add more jobs per second than plain requests do.

Server CPU is the processor time of the server's container, over all jobs including the warm-up. Client CPU is that of the producer or worker process after its warm-up. Both are read from the kernel, so they say more than jobs per second about work that waits for the disk. The load generator and the clients share four virtual processors with the server.

## Reading the tables

1. **Enqueue.** A 500-job warm-up and drain precedes the cases. Each producer warms another 500 on its own client before timing 5,000 acknowledged enqueues. The batch column measures jobs per second at one producer sending 100 per call. Concurrency counts outstanding operations in one process. The Postgres pools have ten connections, with separate framework listeners and a verification connection where needed. Redis can multiplex requests. Concurrency does not imply 64 TCP connections.
2. **Throughput.** A separate worker process drains the preloaded warm and measured jobs. Timing starts before starting claims on the initialized client and ends at confirmed completion, including worker startup and the final database check where required. The timer excludes waiting for an idle worker to shut down after the last confirmation. pg-boss uses batches of up to the specified number of slots. The others use concurrent handlers. This measures a backlog with no business logic. Every drain checks distinct integer IDs in range, expected count, payload padding and zero outstanding jobs. Timeouts or invalid drains fail the run and exclude the system from the report.
3. **Pickup.** Sixteen producer lanes target absolute 5 ms intervals with 16 worker slots. After 500 warm-up jobs, record 2,000 differences between the client timestamp just before enqueue and handler entry on the same host. This includes enqueue time. Percentiles use nearest rank. Inspect maximum send lag and raw producer elapsed time for saturation or scheduling stalls. A delayed producer can bunch requests.
4. **Memory.** During the separate disk workload, sample container cgroup memory.current, including cache, idle and at roughly 250 ms intervals plus a final sample. The probe costs memory and may miss short spikes. Report producer and worker process RSS at initialization and high-water marks separately. On macOS the Go idle reading is the high-water mark at initialization. Client runtimes and verification sets contribute to RSS. Each Node process imports only the selected adapter. Systole runs the JavaScript built for its package. Earlier runs also loaded Systole’s TypeScript source in every Node driver, which affected process memory.
5. **Disk.** On a fresh store enqueue 100,000 jobs, then drain with 16 slots. Use native batches of 100 when available. Measure allocated KiB with du before and immediately after, including WAL, preallocated logs and database initialization. Leave retention and checkpoint schedules alone. Snapshots might not have run. Disk footprint does not measure recoverability.
6. **Size.** Sum compressed registry layer sizes for the runner architecture, and report Docker image inspect Size for installed images. Count the whole Redis or Postgres image even if already present. Faktory includes Redis. For standalone programs measure gzip and raw executable bytes, excluding the harness container. Excludes application runtimes, client libraries, shared-layer savings and data volumes. Images include a base OS so the two packaging formats differ.
7. **Crash.** On a fresh store with no consumers, trigger Docker SIGKILL during a continuous sequence of single enqueues after 1,000 confirmations. Kill the entire container including any embedded store, record all further positive responses through disconnect, restart the same container, drain, and compare IDs. An unacknowledged in-flight job may survive. A recovered beanstalkd job whose body is unreadable counts as damaged, and as missing too if it was confirmed. **SIGKILL leaves the OS page cache intact and does not simulate power loss.** Timing relative to periodic snapshots matters. Zero missing jobs cannot establish a durability guarantee.

Values are medians of per-run metrics with minimum and maximum. 🏆 marks the best median of a column. If that system lost confirmed jobs in the crash test, 🛡️ marks the best one that lost none. Hosted CPU, disk, caching and scheduling vary. Compare within one artifact. The JSON body carries an integer ID, microsecond timestamp and fixed padding for about 200 bytes. Client envelopes differ. Every system is measured through a client its users would use, in Node or Go, so a number can be the client's limit and not the server's. The server CPU table leaves the client out, but some systems do more of the work in the client than others. The tables for v0.1.0 used a hand-written HTTP client for Systole instead of its own. Redis RESP, Postgres wire protocol, Faktory and beanstalkd commands, and HTTP JSON have different costs.

[Redis snapshots and AOF](https://redis.io/docs/latest/operate/oss_and_stack/management/persistence/), [Postgres synchronous commits](https://www.postgresql.org/docs/current/runtime-config-wal.html), [Faktory's Redis configuration](https://github.com/contribsys/faktory/blob/v1.10.0/storage/redis.go), [beanstalkd binlog sync](https://github.com/beanstalkd/beanstalkd/blob/v1.13/doc/beanstalkd.ronn) and SQLite FULL have different persistence boundaries. Postgres-backed queues can share transactions with application data. BullMQ supports [parent-child flows](https://docs.bullmq.io/guide/flows). Systole lacks these integrations. The no-op workload assigns no value to them, retention, scheduling or operational features.

The optional systems are excluded from this queue comparison. [Hatchet Lite](https://docs.hatchet.run/self-hosting/hatchet-lite) targets development and low-volume use and needs separate workflow registration. [Restate](https://docs.restate.dev/develop/ts/services) dispatches durable invocations to registered services. [Inngest](https://www.inngest.com/docs/dev-server) routes events to registered functions and its dev server targets local development. These need separate definitions of accepted work and completed executions for a meaningful crash check.
