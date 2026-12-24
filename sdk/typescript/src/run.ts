import {
  JobCancelledError,
  JobError,
  LeaseLostError,
  ParkSignal,
  SystoleError,
  WorkerStoppedError,
  hasCode,
} from "./errors.ts";
import { checkName, encode, type Json, type Jsonify } from "./json.ts";
import type { LeaseApi } from "./lease-api.ts";
import { validate, type StandardSchema } from "./schema.ts";
import { MAX_DELAY_MS, MAX_TIME_MS, delay, monotonic } from "./time.ts";
import type { AttemptOutcome, AttemptSpan } from "./tracing.ts";
import type { AwaitedJob, Claimed, OnLost } from "./wire.ts";

export interface JobInfo {
  readonly id: string;
  readonly queue: string;
  readonly group: string | null;
  readonly name: string;
  /** 1 on the first try. Waking from a sleep or a wait does not count. */
  readonly attempt: number;
  readonly maxAttempts: number;
}

export type SignalResult<T> = { timedOut: false; payload: T } | { timedOut: true; payload?: undefined };

export interface JobContext extends JobInfo {
  /**
   * Aborts when the job is cancelled, its lease is lost, it parks, or `stop()` runs out of time. Pass
   * it to `fetch` and the like: after that, another worker may be running this job.
   */
  readonly signal: AbortSignal;

  /** The jobs that this one waited for, with how each ended. `null` without any. */
  readonly after: readonly AwaitedJob[] | null;

  /**
   * What happens to the job when its worker is lost: `hold` keeps it for a person instead of running
   * it again. `null` before server 0.3.
   */
  readonly onLost: OnLost | "unknown" | null;

  /** The W3C trace context the job was added with. */
  readonly traceparent: string | null;

  /** Shows how far the job is, as a whole number from 0 to 100. */
  progress(value: number): Promise<void>;

  /**
   * Runs `fn` once and saves its result. When the job runs again, the saved result comes back and
   * `fn` does not run. A crash after `fn` and before the save repeats it, so make its effect safe to
   * repeat. The result always comes back as JSON would carry it, the first time too.
   */
  step<T>(key: string, fn: () => T | Promise<T>): Promise<Jsonify<T>>;

  /** Parks the job. It holds no worker meanwhile, and the handler then starts again from the top. */
  sleep(key: string, ms: number): Promise<void>;

  /** Parks the job until `systole.signal(id, name, payload)` or the timeout. */
  waitForSignal(name: string, options: { timeoutMs: number }): Promise<SignalResult<Json>>;
  waitForSignal<T>(name: string, options: { timeoutMs: number; schema: StandardSchema<unknown, T> }): Promise<SignalResult<T>>;
}

/** Leaves room for the longest prefix below within the server's 200 bytes. */
const MAX_KEY = 190;

/** One claim of one job: its lease, its heartbeats and what its handler may do. */
export class Run implements JobInfo {
  readonly id: string;
  readonly queue: string;
  readonly group: string | null;
  readonly name: string;
  readonly attempt: number;
  readonly maxAttempts: number;
  readonly lease: string;
  /** What the handler gets. Its functions work when taken out of the object. */
  readonly context: JobContext;
  /** Only with `tracing`, and once the handler has started. */
  span: AttemptSpan | undefined;
  /** How the attempt ended, once the server knows it or the job is parked. */
  outcome: AttemptOutcome | undefined;
  /** Why it failed. */
  failure: unknown;

  readonly #api: LeaseApi;
  readonly #leaseMs: number;
  /**
   * The server holds this job when its lease runs out, and then still takes the lease until a person
   * decides. So nobody else can have the job, and our own clock doesn't end the run.
   */
  readonly #outlivesLease: boolean;
  readonly #steps = new Map<string, Json>();
  readonly #signals = new Map<string, Json>();
  readonly #used = new Set<string>();
  readonly #running = new Set<string>();
  readonly #waiting = new Set<Promise<unknown>>();
  /** Requests with the lease that are on their way for the handler. */
  readonly #requests = new Set<Promise<unknown>>();
  /** Aborts `signal`. The lease may still be ours, when the worker is stopping. */
  readonly #handler = new AbortController();
  /** Aborts when the lease is gone, and with it every request that needs it. */
  readonly #lease = new AbortController();
  /** The server's clock when it made the claim. */
  readonly #claimedAt: number;
  readonly #receivedAt = monotonic();
  #leaseEnds: number;
  #timer: ReturnType<typeof setTimeout> | undefined;
  #beating: Promise<void> | undefined;
  #settling = false;
  /** Nothing but the worker's last request may use the lease any more. */
  #quiet = false;
  #parking: Promise<void> | undefined;
  /** Why the server says that the lease is gone. */
  #gone: Error | undefined;
  /** Only our own clock says that the lease is over. */
  #expired = false;

  constructor(api: LeaseApi, claimed: Claimed, leaseMs: number, askedAt: number) {
    this.id = claimed.id;
    this.queue = claimed.queue;
    this.group = claimed.group;
    this.name = claimed.name;
    this.attempt = claimed.attempt;
    this.maxAttempts = claimed.maxAttempts;
    this.lease = claimed.lease;
    this.#api = api;
    this.#leaseMs = leaseMs;
    this.#outlivesLease = claimed.onLost === "hold";
    this.#claimedAt = claimed.leaseUntil - leaseMs;
    for (const { key, result } of claimed.steps) this.#steps.set(key, result);
    for (const { name, payload } of claimed.signals) this.#signals.set(name, payload);
    // Counted from before the request, so that we never think we hold a lease that has ended.
    this.#leaseEnds = askedAt + leaseMs;
    this.context = {
      id: this.id,
      queue: this.queue,
      group: this.group,
      name: this.name,
      attempt: this.attempt,
      maxAttempts: this.maxAttempts,
      signal: this.#handler.signal,
      after: claimed.after,
      onLost: claimed.onLost,
      traceparent: claimed.traceparent,
      progress: (value) => this.#progress(value),
      step: (key, fn) => this.#step(key, fn),
      sleep: (key, ms) => this.#track(this.#sleep(key, ms)),
      waitForSignal: <T>(name: string, options: { timeoutMs: number; schema?: StandardSchema<unknown, T> }) =>
        // Without a schema `T` is `Json`, which is what the signal holds.
        this.#track(this.#waitForSignal(name, options.timeoutMs, options.schema)) as Promise<SignalResult<T>>,
    };
    // Counted from the same moment, so that a slow answer to the claim leads to a heartbeat at once.
    this.#schedule(askedAt + leaseMs / 3 - this.#receivedAt);
  }

  /** Aborts when the lease is gone. Its reason says why. */
  get leaseSignal(): AbortSignal {
    return this.#lease.signal;
  }

  /** Whether a lost worker means a held job. */
  get holdsWhenLost(): boolean {
    return this.#outlivesLease;
  }

  /** Whether the server may still hold the lease for us, although it is over by our own clock. */
  get mayStillCount(): boolean {
    return this.#expired && this.#gone === undefined;
  }

  // For the handler

  async #progress(value: number): Promise<void> {
    if (!Number.isInteger(value) || value < 0 || value > 100) throw new TypeError(`Progress must be a whole number from 0 to 100, not ${value}`);
    this.#lease.signal.throwIfAborted();
    try {
      await this.#leased(() => this.#api.heartbeat(this.lease, this.id, { signal: this.#lease.signal, progress: value }));
    } catch (error) {
      // Nobody's work should fail over a progress bar.
      if (!(error instanceof SystoleError && (error.outcomeUnknown || error.code === "overloaded"))) throw error;
    }
  }

  async #step<T>(key: string, fn: () => T | Promise<T>): Promise<Jsonify<T>> {
    checkKey("step key", key);
    await this.ready();
    this.#use(key, "step key");
    const saved = this.#steps.get(key);
    // The type is what `fn` returns. A step saved by an older version of the handler may differ.
    if (saved !== undefined) return saved as Jsonify<T>;
    this.#running.add(key);
    try {
      const value = await (this.span ? this.span.step(key, async () => fn(), (error) => this.#handler.signal.aborted && causedBy(error, this.#handler.signal.reason)) : fn());
      return (await this.#save(key, encode(value))) as Jsonify<T>;
    } catch (error) {
      this.#used.delete(key); // It saved nothing, so the handler may try it again.
      throw error;
    } finally {
      this.#running.delete(key);
    }
  }

  /**
   * Remembers a sleep or a wait until it is over, in case the handler returns without awaiting it.
   * Its rejection counts as handled, because it would end the process otherwise.
   */
  #track<T>(waiting: Promise<T>): Promise<T> {
    this.#waiting.add(waiting);
    const over = () => void this.#waiting.delete(waiting);
    waiting.then(over, over);
    return waiting;
  }

  async #sleep(key: string, ms: number): Promise<void> {
    checkKey("sleep key", key);
    checkDuration("sleep", ms);
    await this.#mayPark();
    this.#use(`$sleep:${key}`, "sleep key");
    const deadline = await this.#deadline(`$sleep:${key}`, ms);
    const left = deadline - this.#serverNow();
    if (left > 0) await this.#park(undefined, left);
  }

  async #waitForSignal(name: string, timeoutMs: number, schema: StandardSchema | undefined): Promise<SignalResult<unknown>> {
    checkKey("signal name", name);
    checkDuration("timeoutMs", timeoutMs);
    await this.#mayPark();
    // Before the signal: once a run went on without it, every later run must do the same.
    if (this.#steps.has(`$timeout:${name}`)) return { timedOut: true };
    const payload = this.#signals.get(name);
    if (payload !== undefined) {
      return { timedOut: false, payload: schema ? await validate(`The payload of signal "${name}"`, schema, payload) : payload };
    }
    const deadline = await this.#deadline(`$wait:${name}`, timeoutMs);
    // Only the claim knows which signals are in, so only its time can say that this one is late.
    if (this.#claimedAt >= deadline) {
      await this.#save(`$timeout:${name}`, "true");
      return { timedOut: true };
    }
    return this.#park(name, deadline - this.#serverNow());
  }

  /** Refuses to go on after the job parked, even if the handler swallowed the signal that said so. */
  async #mayGoOn(): Promise<void> {
    if (this.#parking) await this.#parking;
    this.#lease.signal.throwIfAborted();
  }

  /**
   * Waits until the server confirms a lease that is over by our own clock. Work that already runs may
   * go on, but a person may have given the job to another worker, so nothing new starts before that.
   */
  async #confirmLease(): Promise<void> {
    while (monotonic() >= this.#leaseEnds) {
      await this.check();
      if (monotonic() >= this.#leaseEnds) await delay(this.#leaseMs / 10, this.#handler.signal);
      this.#handler.signal.throwIfAborted();
    }
  }

  async #mayPark(): Promise<void> {
    await this.#mayGoOn();
    const [step] = this.#running;
    if (step !== undefined) {
      throw new JobError(`The job can't park while the step "${step}" runs. Await the step first.`, { retry: false });
    }
  }

  #use(key: string, kind: string): void {
    if (this.#used.has(key)) {
      throw new JobError(`The ${kind} "${key}" is used twice. In a loop, add the index to it.`, { retry: false });
    }
    this.#used.add(key);
  }

  /** The server's clock, never ahead of it. */
  #serverNow(): number {
    return Math.floor(this.#claimedAt + monotonic() - this.#receivedAt);
  }

  async #deadline(key: string, ms: number): Promise<number> {
    let saved = this.#steps.get(key);
    if (saved === undefined) {
      const deadline = this.#serverNow() + Math.ceil(ms);
      if (deadline > MAX_TIME_MS) throw new TypeError(`The wait must end before the year 2200, not after ${ms} ms`);
      saved = await this.#save(key, encode(deadline));
    }
    if (typeof saved !== "number") throw new JobError(`The step "${key}" holds no time`, { retry: false });
    return saved;
  }

  /** Saves a step and returns what the server holds, which is the older result if there was one. */
  async #save(key: string, text: string): Promise<Json> {
    await this.#mayGoOn();
    const result = await this.#leased(() => this.#api.saveStep(this.lease, this.id, key, text, this.#lease.signal));
    this.#steps.set(key, result);
    return result;
  }

  async #park(signal: string | undefined, ms: number): Promise<never> {
    await this.#mayGoOn();
    const timeoutMs = Math.max(1, Math.ceil(ms));
    this.#parking = this.#leased(() => this.#api.wait(this.lease, this.id, signal, timeoutMs, this.#lease.signal), true).then(() => {
      this.outcome = signal === undefined ? "sleeping" : "waiting";
      this.#detach(new ParkSignal());
    });
    try {
      await this.#parking;
    } catch (error) {
      this.#parking = undefined;
      throw error;
    }
    throw this.#lease.signal.reason;
  }

  // For the worker

  /** Resolves when something new may start: a step, or the handler itself. Rejects if the job has to stop. */
  async ready(): Promise<void> {
    this.#checkLease(); // A blocked event loop holds up the timer that would notice.
    await this.#mayGoOn();
    await this.#confirmLease();
    this.#handler.signal.throwIfAborted();
  }

  /**
   * The handler has returned or thrown. From here on, losing the lease is news only to the last
   * request. A wait that nobody awaits and that gets no answer may hold up the job for one more lease.
   */
  async settle(): Promise<void> {
    if (this.#waiting.size > 0) {
      const over = new AbortController();
      const late = delay(this.#leaseMs, over.signal).then(() => {
        if (!over.signal.aborted) this.#detach(new LeaseLostError("A sleep or a wait got no answer from the server, and nothing awaited it"));
      });
      await Promise.race([Promise.allSettled(this.#waiting), late]);
      over.abort();
    }
    this.#settling = true;
  }

  /**
   * Stops the heartbeats and waits for every request that is out. Holding a job ends its lease, so
   * nothing may come after it: the result of a step, for one, would be lost.
   */
  async quiet(): Promise<void> {
    this.#quiet = true;
    this.#schedule(); // Only for the end of the lease.
    await Promise.allSettled([...this.#requests, this.#beating]);
  }

  /** Aborts the handler's signal but keeps the lease. */
  interrupt(): void {
    this.#handler.abort(new WorkerStoppedError("The worker is stopping"));
  }

  /** Stops the heartbeats and every request of this run. */
  close(): void {
    this.#detach(new LeaseLostError("The worker let go of this job"));
  }

  /** Asks the server now whether the job is still ours. */
  check(): Promise<void> {
    if (this.#lease.signal.aborted || this.#quiet) return Promise.resolve();
    this.#beating ??= this.#beat().finally(() => (this.#beating = undefined));
    return this.#beating;
  }

  async #beat(): Promise<void> {
    clearTimeout(this.#timer);
    const askedAt = monotonic();
    let next = this.#leaseMs / 3;
    try {
      const { cancelled } = await this.#api.heartbeat(this.lease, this.id, {
        signal: this.#lease.signal,
        timeoutMs: this.#leaseMs / 3,
      });
      if (cancelled) this.#gone = new JobCancelledError("The job was cancelled");
      else this.#leaseEnds = askedAt + this.#leaseMs;
    } catch (error) {
      if (hasCode(error, "lease_lost") || hasCode(error, "not_found")) this.#gone ??= new LeaseLostError("The lease ended before the job did");
      next = this.#leaseMs / 10;
    }
    // While the job's last request is out, a refused heartbeat may only mean that it got through.
    if (this.#gone && !this.#settling && !this.#parking) this.#detach(this.#gone);
    this.#schedule(next);
  }

  /** Sets the timer for the next heartbeat or the end of the lease, whichever comes first. */
  #schedule(ms = Infinity): void {
    if (this.#lease.signal.aborted) return;
    clearTimeout(this.#timer);
    const next = Math.min(this.#quiet ? Infinity : ms, this.#outlivesLease ? Infinity : this.#leaseEnds - monotonic());
    if (next === Infinity) return;
    this.#timer = setTimeout(
      () => {
        if (this.#checkLease()) return;
        if (this.#quiet) this.#schedule(); // The timer was early, or a last heartbeat had moved the end.
        else void this.check();
      },
      Math.max(0, next),
    );
  }

  /** Whether the lease has run out by our own clock, and with it the run. */
  #checkLease(): boolean {
    if (monotonic() < this.#leaseEnds || this.#outlivesLease) return false;
    this.#expired ||= !this.#lease.signal.aborted;
    this.#detach(new LeaseLostError("No heartbeat reached the server before the lease ended"));
    return true;
  }

  #detach(reason: unknown): void {
    clearTimeout(this.#timer);
    this.#lease.abort(reason);
    this.#handler.abort(reason);
  }

  /** Runs a request that needs the lease. When the server refuses it, finds out why. */
  async #leased<T>(request: () => Promise<T>, parks = false): Promise<T> {
    if (this.#quiet) throw new LeaseLostError("The handler is already over");
    const sent = request();
    this.#requests.add(sent);
    const over = () => void this.#requests.delete(sent);
    sent.then(over, over);
    try {
      return await sent;
    } catch (error) {
      this.#lease.signal.throwIfAborted();
      if (!hasCode(error, "lease_lost")) throw error;
      if (!parks && this.#parking) await this.#parking; // Parallel to a sleep that has just parked the job.
      this.#lease.signal.throwIfAborted();
      await this.check(); // A cancelled job says so here.
      this.#detach(this.#gone ?? new LeaseLostError("The lease ended before the job did", { cause: error }));
      throw this.#lease.signal.reason;
    }
  }
}

function checkKey(kind: string, key: string): void {
  checkName(kind, key, MAX_KEY);
  if (key.startsWith("$")) throw new TypeError(`The ${kind} "${key}" may not start with "$"`);
}

function checkDuration(what: string, ms: number): void {
  if (!(ms >= 0 && ms <= MAX_DELAY_MS)) throw new TypeError(`${what} must be from zero to ten years in milliseconds, not ${ms}`);
}

/** Timers and streams wrap an abort reason in an error of their own, as its `cause`. */
export function causedBy(error: unknown, reason: unknown): boolean {
  return error === reason || (error instanceof Error && error.cause === reason);
}

/** Text for the job's `error` field. */
export function describe(error: unknown): string {
  try {
    const text = error instanceof Error ? (error.stack ?? `${error.name}: ${error.message}`) : `Thrown: ${String(error)}`;
    return String(text).slice(0, 4_000);
  } catch {
    return "Thrown: a value that can't be turned into text"; // An object without a prototype, for one.
  }
}

