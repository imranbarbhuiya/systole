import { SystoleError, isApiErrorCode, type ApiErrorCode } from "./errors.ts";
import type { Json } from "./json.ts";

/** `scheduled` is a ready job whose time has not come yet. */
export type JobState = "scheduled" | "ready" | "active" | "waiting" | "completed" | "failed" | "cancelled";

export interface Backoff {
  kind: "fixed" | "exponential";
  baseMs: number;
  maxMs: number;
}

/** A job as lists show it. Times are Unix milliseconds. */
export interface JobSummary {
  id: string;
  queue: string;
  group: string | null;
  name: string;
  state: JobState;
  priority: number;
  runAt: number;
  attempt: number;
  maxAttempts: number;
  worker: string | null;
  leaseUntil: number | null;
  backoff: Backoff;
  uniqueKey: string | null;
  schedule: string | null;
  createdAt: number;
  startedAt: number | null;
  finishedAt: number | null;
  progress: number;
  error: string | null;
}

/** A failed attempt. */
export interface Attempt {
  attempt: number;
  worker: string;
  startedAt: number;
  endedAt: number;
  error: string;
}

export interface JobDetail extends JobSummary {
  payload: Json;
  result: Json;
  attempts: Attempt[];
  steps: { key: string; result: Json }[];
  signals: { name: string; payload: Json }[];
}

export interface Enqueued {
  id: string;
  /** A job with the same `uniqueKey` was already there, and `id` is that job. */
  duplicate: boolean;
}

export interface Queue {
  name: string;
  paused: boolean;
  /** `0` is no cap. */
  maxActive: number;
  maxActivePerGroup: number;
  rateLimit: { limit: number; perMs: number } | null;
  push: { url: string } | null;
  counts: { ready: number; active: number; waiting: number; completed: number; failed: number; cancelled: number };
  /** Since when the oldest job that could run has been able to. `null` without one, and before server 0.2. */
  oldestReadyAt: number | null;
}

export interface Schedule {
  name: string;
  cron: string | null;
  everyMs: number | null;
  timezone: string | null;
  /** The body each run enqueues, as the server stores it. */
  job: { [key: string]: Json | undefined; queue: string; group?: string };
  paused: boolean;
  nextAt: number;
  lastAt: number | null;
  lastJob: string | null;
}

export interface Claimed {
  id: string;
  lease: string;
  queue: string;
  group: string | null;
  name: string;
  payload: Json;
  attempt: number;
  maxAttempts: number;
  leaseUntil: number;
  steps: { key: string; result: Json }[];
  signals: { name: string; payload: Json }[];
}

const STATES: ReadonlySet<string> = new Set<JobState>(["scheduled", "ready", "active", "waiting", "completed", "failed", "cancelled"]);

function isState(value: string): value is JobState {
  return STATES.has(value);
}

function bad(what: string): SystoleError {
  return new SystoleError("unexpected_response", `The server's answer has no usable ${what}`);
}

/** An object from an answer. Each getter checks what it returns. */
export class Fields {
  readonly #fields: { [key: string]: Json };

  constructor(value: Json | undefined, what = "object") {
    if (typeof value !== "object" || value === null || Array.isArray(value)) throw bad(what);
    this.#fields = value;
  }

  json(key: string): Json {
    return this.#fields[key] ?? null;
  }

  string(key: string): string {
    const value = this.#fields[key];
    if (typeof value !== "string") throw bad(key);
    return value;
  }

  number(key: string): number {
    const value = this.#fields[key];
    if (typeof value !== "number") throw bad(key);
    return value;
  }

  boolean(key: string): boolean {
    const value = this.#fields[key];
    if (typeof value !== "boolean") throw bad(key);
    return value;
  }

  stringOrNull(key: string): string | null {
    return this.json(key) === null ? null : this.string(key);
  }

  numberOrNull(key: string): number | null {
    return this.json(key) === null ? null : this.number(key);
  }

  object(key: string): Fields {
    return new Fields(this.#fields[key], key);
  }

  objectOrNull(key: string): Fields | null {
    return this.json(key) === null ? null : this.object(key);
  }

  list<T>(key: string, read: (item: Fields) => T): T[] {
    const value = this.#fields[key];
    if (!Array.isArray(value)) throw bad(key);
    return value.map((item) => read(new Fields(item, key)));
  }

  state(): JobState {
    const value = this.string("state");
    if (!isState(value)) throw bad("state");
    return value;
  }
}

export function readSummary(job: Fields): JobSummary {
  const backoff = job.object("backoff");
  return {
    id: job.string("id"),
    queue: job.string("queue"),
    group: job.stringOrNull("group"),
    name: job.string("name"),
    state: job.state(),
    priority: job.number("priority"),
    runAt: job.number("run_at"),
    attempt: job.number("attempt"),
    maxAttempts: job.number("max_attempts"),
    worker: job.stringOrNull("worker"),
    leaseUntil: job.numberOrNull("lease_until"),
    backoff: {
      kind: backoff.string("kind") === "fixed" ? "fixed" : "exponential",
      baseMs: backoff.number("base_ms"),
      maxMs: backoff.number("max_ms"),
    },
    uniqueKey: job.stringOrNull("unique_key"),
    schedule: job.stringOrNull("schedule"),
    createdAt: job.number("created_at"),
    startedAt: job.numberOrNull("started_at"),
    finishedAt: job.numberOrNull("finished_at"),
    progress: job.number("progress"),
    error: job.stringOrNull("error"),
  };
}

const readStep = (step: Fields) => ({ key: step.string("key"), result: step.json("result") });
const readSignal = (signal: Fields) => ({ name: signal.string("name"), payload: signal.json("payload") });

export function readDetail(job: Fields): JobDetail {
  return {
    ...readSummary(job),
    payload: job.json("payload"),
    result: job.json("result"),
    attempts: job.list("attempts", (attempt) => ({
      attempt: attempt.number("attempt"),
      worker: attempt.string("worker"),
      startedAt: attempt.number("started_at"),
      endedAt: attempt.number("ended_at"),
      error: attempt.string("error"),
    })),
    steps: job.list("steps", readStep),
    signals: job.list("signals", readSignal),
  };
}

export function readEnqueued(job: Fields): Enqueued {
  return { id: job.string("id"), duplicate: job.boolean("duplicate") };
}

export function readClaimed(job: Fields): Claimed {
  return {
    id: job.string("id"),
    lease: job.string("lease"),
    queue: job.string("queue"),
    group: job.stringOrNull("group"),
    name: job.string("name"),
    payload: job.json("payload"),
    attempt: job.number("attempt"),
    maxAttempts: job.number("max_attempts"),
    leaseUntil: job.number("lease_until"),
    steps: job.list("steps", readStep),
    signals: job.list("signals", readSignal),
  };
}

export function readQueue(queue: Fields): Queue {
  const rate = queue.objectOrNull("rate_limit");
  const push = queue.objectOrNull("push");
  const counts = queue.object("counts");
  return {
    name: queue.string("name"),
    paused: queue.boolean("paused"),
    maxActive: queue.number("max_active"),
    maxActivePerGroup: queue.numberOrNull("max_active_per_group") ?? 0,
    rateLimit: rate === null ? null : { limit: rate.number("limit"), perMs: rate.number("per_ms") },
    push: push === null ? null : { url: push.string("url") },
    counts: {
      ready: counts.number("ready"),
      active: counts.number("active"),
      waiting: counts.number("waiting"),
      completed: counts.number("completed"),
      failed: counts.number("failed"),
      cancelled: counts.number("cancelled"),
    },
    oldestReadyAt: queue.numberOrNull("oldest_ready_at"),
  };
}

export function readSchedule(schedule: Fields): Schedule {
  const job = schedule.object("job");
  job.string("queue");
  if (job.json("group") !== null) job.string("group");
  return {
    name: schedule.string("name"),
    cron: schedule.stringOrNull("cron"),
    everyMs: schedule.numberOrNull("every_ms"),
    timezone: schedule.stringOrNull("timezone"),
    job: schedule.json("job") as Schedule["job"],
    paused: schedule.boolean("paused"),
    nextAt: schedule.number("next_at"),
    lastAt: schedule.numberOrNull("last_at"),
    lastJob: schedule.stringOrNull("last_job"),
  };
}

/** One entry of a batch complete: `null` is success. */
export function readCompletion(item: Fields): { code: ApiErrorCode; message: string } | null {
  const error = item.objectOrNull("error");
  if (error === null) {
    if (item.json("ok") !== true) throw bad("ok");
    return null;
  }
  const code = error.string("code");
  if (!isApiErrorCode(code)) throw bad("code");
  return { code, message: error.string("message") };
}
