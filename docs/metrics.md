# Metrics

`GET /metrics` answers in the Prometheus text format. It needs the token like the rest of the API:

```yaml
scrape_configs:
  - job_name: systole
    authorization:
      credentials_file: /etc/prometheus/systole-token
    static_configs:
      - targets: ["127.0.0.1:7717"]
```

Counters and histograms live in memory. They start at zero when the server starts, which `rate()` and `increase()` handle. They count work only after it is saved to disk.

## Jobs, by `queue`

| Metric | Type | Counts |
|---|---|---|
| `systole_jobs{state}` | gauge | Jobs now, by state. `ready` includes jobs scheduled for later and jobs that a full group holds back. `held` jobs need a person, `blocked` ones wait for other jobs |
| `systole_oldest_ready_job_age_seconds` | gauge | How long the oldest job that could run has waited, 0 if there is none. Pauses and limits don't stop the clock, so a job held back by a full group counts too |
| `systole_jobs_added_total` | counter | Jobs added, by requests and schedules. Not duplicates |
| `systole_attempts_started_total` | counter | Claims, including those that resume a workflow after a wait |
| `systole_jobs_completed_total` | counter | Jobs completed |
| `systole_attempts_failed_total` | counter | Failed attempts, including expired leases. Not held ones |
| `systole_attempts_held_total` | counter | Attempts that ended without anyone knowing whether they did their work, so the job is held |
| `systole_jobs_failed_total` | counter | Jobs that failed for good |
| `systole_jobs_cancelled_total` | counter | Jobs cancelled |
| `systole_leases_expired_total` | counter | Leases that ran out before the worker answered |
| `systole_job_wait_seconds` | histogram | From when a job could run until its claim. After a retry or a wait, it counts from when the job was ready again |
| `systole_job_run_seconds` | histogram | From a claim until the job completed, failed or began to wait. Not for cancelled or held jobs |

The time buckets end at 1, 5, 25, 100 and 500 ms, 1, 5 and 30 s, 2 and 10 min, 1 and 6 h. If the clock goes back, a time counts as 0.

A queue's counters appear with its first job after a start. The first 1,000 queues get their own. The rest share one series without a `queue` label, until the next start. `systole_jobs` has every queue. The age gauge covers the first 1,000 queues, by name, that have a job ready, and leaves out later ones. If more than 256 jobs of one priority were added with a `run_at` in the past, it can miss an older job behind them and show too low an age.

## Server

| Metric | Type | Counts |
|---|---|---|
| `systole_commit_seconds` | histogram | Time to commit a group of writes and flush it to disk |
| `systole_webhook_deliveries_total{result}` | counter | Webhook requests. `ok`, `http_error` (any status but 2xx), `timeout`, `dns`, `refused_address`, `connect`, `tls`, `bad_reply` or `other` |
| `systole_alert_deliveries_total{result}` | counter | [Alert](design.md#alerts-for-people) messages, without tests, with the same results |
| `systole_backups_total{result}` | counter | [Backups](backups.md). `ok` was handed to the network to its end, which doesn't prove that the client saved it, `failed` was not made, and `interrupted` means that the client left or the server stopped |
| `systole_event_streams` | gauge | Open event streams |
| `systole_database_size_bytes` | gauge | Size of the database file |
| `systole_wal_size_bytes` | gauge | Size of the write-ahead log beside it |
| `systole_build_info{version}` | gauge | Always 1 |
| `process_start_time_seconds` | gauge | When the server started |

There are no labels for job names, ids or errors: each value would be a new series.

## Queries

```promql
# Jobs completed per second, by queue
sum by (queue) (rate(systole_jobs_completed_total[5m]))

# Time that 95% of jobs wait at most
histogram_quantile(0.95, sum by (queue, le) (rate(systole_job_wait_seconds_bucket[5m])))

# Average run time
rate(systole_job_run_seconds_sum[5m]) / rate(systole_job_run_seconds_count[5m])

# Is the queue growing? Above 0, more jobs arrive than finish.
sum by (queue) (rate(systole_jobs_added_total[15m]))
  - sum by (queue) (rate(systole_jobs_completed_total[15m]) + rate(systole_jobs_failed_total[15m]) + rate(systole_jobs_cancelled_total[15m]))

# Average commit time. A slow disk slows every write.
rate(systole_commit_seconds_sum[5m]) / rate(systole_commit_seconds_count[5m])
```

## Alerts

```yaml
groups:
  - name: systole
    rules:
      - alert: SystoleJobsWaiting
        expr: systole_oldest_ready_job_age_seconds > 600
        for: 5m
        annotations:
          summary: "A job in {{ $labels.queue }} has waited {{ $value | humanizeDuration }}. Are its workers running?"

      - alert: SystoleAttemptsFailing
        expr: |
          sum by (instance, queue) (rate(systole_attempts_failed_total[15m]))
            / sum by (instance, queue) (rate(systole_attempts_started_total[15m])) > 0.2
          and sum by (instance, queue) (increase(systole_attempts_failed_total[15m])) >= 5
        for: 10m
        annotations:
          summary: "{{ $value | humanizePercentage }} of attempts in {{ $labels.queue }} fail"

      - alert: SystoleJobsHeld
        expr: systole_jobs{state="held"} > 0
        annotations:
          summary: "{{ $value }} jobs in {{ $labels.queue }} are held. Check whether their work was done, then settle, retry or cancel them"

      # Only if you take a backup every night.
      - alert: SystoleBackupMissing
        expr: sum by (instance) (increase(systole_backups_total{result="ok"}[26h])) < 0.5
        for: 1h
        annotations:
          summary: "No backup of Systole for more than a day"

      - alert: SystoleDatabaseGrowing
        expr: |
          systole_database_size_bytes > 1e9
          and systole_database_size_bytes > 1.5 * (systole_database_size_bytes offset 1d)
        for: 1h
        annotations:
          summary: "The database grew by half in a day, to {{ $value | humanize1024 }}B"
```

Choose limits that suit your jobs. The database file never shrinks: SQLite reuses the space of deleted jobs. It grows while more jobs are added than `--keep-done` and `--keep-failed` let go.
