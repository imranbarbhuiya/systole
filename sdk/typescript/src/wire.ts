import { SystoleError, isApiErrorCode, type ApiErrorCode } from "./errors.ts";
import type { Json } from "./json.ts";

/**
 * `scheduled` is a ready job whose time has not come yet. A `held` one waits for a person, because
 * nobody knows whether its last attempt did its work. A `blocked` one waits for other jobs.
 * `unknown` stands for any state that only a newer server knows.
 */
export type JobState =
  | "scheduled"
  | "ready"
  | "active"
  | "waiting"
  | "completed"
  | "failed"
  | "cancelled"
  | "held"
  | "blocked"
  | "unknown";

/** What happens when a job's worker or webhook gets lost: another attempt, or `held` for a person. */
export type OnLost = "retry" | "hold";

/** A job that another one waits for, or waited for. */
export interface AwaitedJob {
  id: string;
  /** How it ended, once that counted. Before that its state now. `null` if it was deleted. */
  state: JobState | null;
  /** Whether it still holds up the other job. */
  waiting: boolean;
}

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
  /** `null` before server 0.3, which always retries. `unknown` is a value from a newer server. */
  onLost: OnLost | "unknown" | null;
  uniqueKey: string | null;
  schedule: string | null;
  createdAt: number;
  startedAt: number | null;
  finishedAt: number | null;
  progress: number;
  error: string | null;
  /** The W3C trace context it was added with. */
  traceparent: string | null;
  /** Its payload, result, errors, steps and signals were removed. */
  redacted: boolean;
}

/** A failed or held attempt. */
export interface Attempt {
  attempt: number;
  worker: string;
  startedAt: number;
  endedAt: number;
  /** Empty once the job is redacted. */
  error: string;
}

export interface JobDetail extends JobSummary {
  payload: Json;
  result: Json;
  attempts: Attempt[];
  steps: { key: string; result: Json }[];
  signals: { name: string; payload: Json }[];
  /** The jobs that this one waits or waited for. `null` without any. */
  after: AwaitedJob[] | null;
}

export interface Enqueued {
  id: string;
  /** A job with the same `uniqueKey` was already there, and `id` is that job. */
  duplicate: boolean;
  /** That job now has the new values, because of `onDuplicate: "replace"`. */
  replaced: boolean;
}

/** The answer to `enqueueManyThen`. */
export interface EnqueuedThen {
  /** In the order of the batch. */
  jobs: Enqueued[];
  /** The job that waits for them. */
  then: Enqueued;
}

export interface Queue {
  name: string;
  paused: boolean;
  /** `0` is no cap. */
  maxActive: number;
  maxActivePerGroup: number;
  rateLimit: { limit: number; perMs: number } | null;
  push: { url: string } | null;
  /** When completed and cancelled jobs are deleted. `null` is the server's own time. */
  keepDoneMs: number | null;
  /** The same for failed jobs. */
  keepFailedMs: number | null;
  /** When finished jobs are redacted. `0` is at once, `null` never. */
  redactAfterMs: number | null;
  /** `held` and `blocked` are `0` before server 0.3. */
  counts: {
    ready: number;
    active: number;
    waiting: number;
    completed: number;
    failed: number;
    cancelled: number;
    held: number;
    blocked: number;
  };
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
  after: AwaitedJob[] | null;
  /** `null` if the server doesn't say. */
  onLost: OnLost | "unknown" | null;
  traceparent: string | null;
}

const STATES: ReadonlySet<string> = new Set<JobState>([
  "scheduled",
  "ready",
  "active",
  "waiting",
  "completed",
  "failed",
  "cancelled",
  "held",
  "blocked",
]);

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

  /** One state that this version doesn't know must not make a whole list unreadable. */
  state(): JobState {
    const value = this.string("state");
    return isState(value) ? value : "unknown";
  }
}

function readOnLost(job: Fields): OnLost | "unknown" | null {
  const value = job.stringOrNull("on_lost");
  return value === null || value === "retry" || value === "hold" ? value : "unknown";
}

function readAfter(job: Fields): AwaitedJob[] | null {
  if (job.json("after") === null) return null;
  return job.list("after", (other) => ({
    id: other.string("id"),
    state: other.json("state") === null ? null : other.state(),
    waiting: other.boolean("waiting"),
  }));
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
    onLost: readOnLost(job),
    uniqueKey: job.stringOrNull("unique_key"),
    schedule: job.stringOrNull("schedule"),
    createdAt: job.number("created_at"),
    startedAt: job.numberOrNull("started_at"),
    finishedAt: job.numberOrNull("finished_at"),
    progress: job.number("progress"),
    error: job.stringOrNull("error"),
    traceparent: job.stringOrNull("traceparent"),
    redacted: job.json("redacted") !== null && job.boolean("redacted"),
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
    after: readAfter(job),
  };
}

export function readEnqueued(job: Fields): Enqueued {
  return { id: job.string("id"), duplicate: job.boolean("duplicate"), replaced: job.json("replaced") !== null && job.boolean("replaced") };
}

const EMPTY_STEPS: { key: string; result: Json }[] = [];
const EMPTY_SIGNALS: { name: string; payload: Json }[] = [];

function asRecord(value: unknown, what: string): Record<string, Json> {
  if (typeof value !== "object" || value === null || Array.isArray(value)) throw bad(what);
  return value as Record<string, Json>;
}

/** Allocation-free readers for the hot paths (enqueue, batch enqueue, claim, batch complete). */
export function readEnqueuedRaw(value: unknown, what = "object"): Enqueued {
  const rec = asRecord(value, what);
  const id = rec["id"];
  if (typeof id !== "string") throw bad("id");
  const duplicate = rec["duplicate"];
  if (typeof duplicate !== "boolean") throw bad("duplicate");
  const replaced = rec["replaced"];
  if (replaced === undefined || replaced === null) {
    rec["replaced"] = false;
  } else if (typeof replaced !== "boolean") {
    throw bad("replaced");
  }
  return rec as unknown as Enqueued;
}

export function readEnqueuedList(answer: Json): Enqueued[] {
  const rec = asRecord(answer, "object");
  const list = rec["jobs"];
  if (!Array.isArray(list)) throw bad("jobs");
  for (let i = 0; i < list.length; i++) readEnqueuedRaw(list[i], "jobs");
  return list as unknown as Enqueued[];
}

export function readClaimedRaw(value: unknown, what = "jobs"): Claimed {
  const rec = asRecord(value, what);
  const id = rec["id"];
  const lease = rec["lease"];
  const queue = rec["queue"];
  const name = rec["name"];
  const attempt = rec["attempt"];
  const maxAttempts = rec["max_attempts"];
  const leaseUntil = rec["lease_until"];
  if (typeof id !== "string") throw bad("id");
  if (typeof lease !== "string") throw bad("lease");
  if (typeof queue !== "string") throw bad("queue");
  if (typeof name !== "string") throw bad("name");
  if (typeof attempt !== "number") throw bad("attempt");
  if (typeof maxAttempts !== "number") throw bad("max_attempts");
  if (typeof leaseUntil !== "number") throw bad("lease_until");

  const groupVal = rec["group"];
  let group: string | null;
  if (groupVal === undefined || groupVal === null) group = null;
  else if (typeof groupVal === "string") group = groupVal;
  else throw bad("group");

  const traceVal = rec["traceparent"];
  let traceparent: string | null;
  if (traceVal === undefined || traceVal === null) traceparent = null;
  else if (typeof traceVal === "string") traceparent = traceVal;
  else throw bad("traceparent");

  const onLostVal = rec["on_lost"];
  let onLost: OnLost | "unknown" | null;
  if (onLostVal === undefined || onLostVal === null) onLost = null;
  else if (onLostVal === "retry" || onLostVal === "hold") onLost = onLostVal;
  else if (typeof onLostVal === "string") onLost = "unknown";
  else throw bad("on_lost");

  const stepsVal = rec["steps"];
  if (!Array.isArray(stepsVal)) throw bad("steps");
  let steps: { key: string; result: Json }[];
  if (stepsVal.length === 0) {
    steps = EMPTY_STEPS;
  } else {
    steps = new Array(stepsVal.length);
    for (let i = 0; i < stepsVal.length; i++) {
      const s = asRecord(stepsVal[i], "steps");
      const key = s["key"];
      if (typeof key !== "string") throw bad("key");
      steps[i] = { key, result: s["result"] ?? null };
    }
  }

  const signalsVal = rec["signals"];
  if (!Array.isArray(signalsVal)) throw bad("signals");
  let signals: { name: string; payload: Json }[];
  if (signalsVal.length === 0) {
    signals = EMPTY_SIGNALS;
  } else {
    signals = new Array(signalsVal.length);
    for (let i = 0; i < signalsVal.length; i++) {
      const s = asRecord(signalsVal[i], "signals");
      const sname = s["name"];
      if (typeof sname !== "string") throw bad("name");
      signals[i] = { name: sname, payload: s["payload"] ?? null };
    }
  }

  const afterVal = rec["after"];
  let after: AwaitedJob[] | null;
  if (afterVal === undefined || afterVal === null) {
    after = null;
  } else {
    if (!Array.isArray(afterVal)) throw bad("after");
    after = new Array(afterVal.length);
    for (let i = 0; i < afterVal.length; i++) {
      const o = asRecord(afterVal[i], "after");
      const oid = o["id"];
      const waiting = o["waiting"];
      if (typeof oid !== "string") throw bad("id");
      if (typeof waiting !== "boolean") throw bad("waiting");
      const st = o["state"];
      let state: JobState | null;
      if (st === undefined || st === null) state = null;
      else if (typeof st === "string") state = isState(st) ? st : "unknown";
      else throw bad("state");
      after[i] = { id: oid, state, waiting };
    }
  }

  return {
    id,
    lease,
    queue,
    group,
    name,
    payload: rec["payload"] ?? null,
    attempt,
    maxAttempts,
    leaseUntil,
    steps,
    signals,
    after,
    onLost,
    traceparent,
  };
}

export function readClaimedList(answer: Json): Claimed[] {
  const rec = asRecord(answer, "object");
  const list = rec["jobs"];
  if (!Array.isArray(list)) throw bad("jobs");
  const out = new Array<Claimed>(list.length);
  for (let i = 0; i < list.length; i++) out[i] = readClaimedRaw(list[i], "jobs");
  return out;
}

export function readCompleteResponse(
  answer: Json,
  withClaim: boolean,
): { results: ({ code: ApiErrorCode; message: string } | null)[]; refill: Claimed[] | undefined; refillError?: unknown } {
  const rec = asRecord(answer, "object");
  const resList = rec["results"];
  if (!Array.isArray(resList)) throw bad("results");
  const results = new Array<{ code: ApiErrorCode; message: string } | null>(resList.length);
  for (let i = 0; i < resList.length; i++) {
    const item = asRecord(resList[i], "results");
    const err = item["error"];
    if (err === undefined || err === null) {
      if (item["ok"] !== true) throw bad("ok");
      results[i] = null;
    } else {
      const e = asRecord(err, "error");
      const code = e["code"];
      const message = e["message"];
      if (typeof code !== "string" || !isApiErrorCode(code)) throw bad("code");
      if (typeof message !== "string") throw bad("message");
      results[i] = { code, message };
    }
  }
  let refill: Claimed[] | undefined;
  let refillError: unknown;
  if (withClaim && rec["jobs"] !== undefined && rec["jobs"] !== null) {
    try {
      const jobList = rec["jobs"];
      if (!Array.isArray(jobList)) throw bad("jobs");
      refill = new Array<Claimed>(jobList.length);
      for (let i = 0; i < jobList.length; i++) refill[i] = readClaimedRaw(jobList[i], "jobs");
    } catch (error) {
      refill = undefined;
      refillError = error;
    }
  }
  return refillError === undefined ? { results, refill } : { results, refill, refillError };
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
    after: readAfter(job),
    onLost: readOnLost(job),
    traceparent: job.stringOrNull("traceparent"),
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
    keepDoneMs: queue.numberOrNull("keep_done_ms"),
    keepFailedMs: queue.numberOrNull("keep_failed_ms"),
    redactAfterMs: queue.numberOrNull("redact_after_ms"),
    counts: {
      ready: counts.number("ready"),
      active: counts.number("active"),
      waiting: counts.number("waiting"),
      completed: counts.number("completed"),
      failed: counts.number("failed"),
      cancelled: counts.number("cancelled"),
      held: counts.numberOrNull("held") ?? 0,
      blocked: counts.numberOrNull("blocked") ?? 0,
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
