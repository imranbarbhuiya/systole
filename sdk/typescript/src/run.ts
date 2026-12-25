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
/** Shared abort reason when disposing a run whose signal was accessed. Avoids capturing a stack trace per job. */
const RELEASED_REASON = new LeaseLostError("The worker let go of this job");

/**
 * One claim of one job: its lease, its heartbeats and what its handler may do.
 * Implements `JobContext` directly so handlers receive the Run itself with zero wrapper allocation,
 * while all internal worker/completer state stays in `#private` fields inaccessible to user code.
 */
export class Run implements JobContext {
  readonly id: string;
  readonly queue: string;
  readonly group: string | null;
  readonly name: string;
  readonly attempt: number;
  readonly maxAttempts: number;
  readonly after: readonly AwaitedJob[] | null;
  readonly onLost: OnLost | "unknown" | null;
  readonly traceparent: string | null;

  readonly #leaseToken: string;
  #span: AttemptSpan | undefined;
  #outcome: AttemptOutcome | undefined;
  #failure: unknown;
  #nextTickAt: number;
  /** Completion batch scratch fields owned by Completer (avoids per-job Item/closure allocations). */
  #resultJson: string | undefined;
  #resultBytes = 0;
  #unsure = false;
  #onComplete: ((error?: unknown) => void) | undefined;

  readonly #api: LeaseApi;
  readonly #leaseMs: number;
  readonly #onSchedule: (at: number) => void;
  /**
   * The server holds this job when its lease runs out, and then still takes the lease until a person
   * decides. So nobody else can have the job, and our own clock doesn't end the run.
   */
  readonly #outlivesLease: boolean;
  #steps: Map<string, Json> | undefined;
  #signals: Map<string, Json> | undefined;
  #used: Set<string> | undefined;
  #running: Set<string> | undefined;
  #waiting: Set<Promise<unknown>> | undefined;
  /** Requests with the lease that are on their way for the handler. */
  #requests: Set<Promise<unknown>> | undefined;
  /** Lazy AbortControllers: allocated only if a handler reads `ctx.signal` or makes lease calls. */
  #handler: AbortController | undefined;
  #handlerAborted = false;
  #handlerReason: unknown;
  #lease: AbortController | undefined;
  #leaseAborted = false;
  #leaseReason: unknown;
  /** The server's clock when it made the claim. */
  readonly #claimedAt: number;
  readonly #receivedAt: number;
  #leaseEnds: number;
  #beating: Promise<void> | undefined;
  #settling = false;
  /** Nothing but the worker's last request may use the lease any more. */
  #quiet = false;
  #parking: Promise<void> | undefined;
  /** Why the server says that the lease is gone. */
  #gone: Error | undefined;
  /** Only our own clock says that the lease is over. */
  #expired = false;

  constructor(api: LeaseApi, claimed: Claimed, leaseMs: number, askedAt: number, now: number, onSchedule: (at: number) => void) {
    this.id = claimed.id;
    this.queue = claimed.queue;
    this.group = claimed.group;
    this.name = claimed.name;
    this.attempt = claimed.attempt;
    this.maxAttempts = claimed.maxAttempts;
    this.after = claimed.after;
    this.onLost = claimed.onLost;
    this.traceparent = claimed.traceparent;
    this.#leaseToken = claimed.lease;
    this.#api = api;
    this.#leaseMs = leaseMs;
    this.#onSchedule = onSchedule;
    this.#outlivesLease = claimed.onLost === "hold";
    this.#claimedAt = claimed.leaseUntil - leaseMs;
    this.#receivedAt = now;
    if (claimed.steps.length > 0) {
      this.#steps = new Map();
      for (const { key, result } of claimed.steps) this.#steps.set(key, result);
    }
    if (claimed.signals.length > 0) {
      this.#signals = new Map();
      for (const { name, payload } of claimed.signals) this.#signals.set(name, payload);
    }
    // Counted from before the request, so that we never think we hold a lease that has ended.
    this.#leaseEnds = askedAt + leaseMs;
    // Counted from the same moment, so that a slow answer to the claim leads to a heartbeat at once.
    this.#nextTickAt = askedAt + leaseMs / 3;
  }

  // Public JobContext getters (bound on access so destructuring `const { step } = ctx` works).

  get signal(): AbortSignal {
    if (!this.#handler) {
      this.#handler = new AbortController();
      if (this.#handlerAborted) this.#handler.abort(this.#handlerReason);
    }
    return this.#handler.signal;
  }

  get progress(): (value: number) => Promise<void> {
    return (value) => this.#progress(value);
  }

  get step(): <T>(key: string, fn: () => T | Promise<T>) => Promise<Jsonify<T>> {
    return (key, fn) => this.#step(key, fn);
  }

  get sleep(): (key: string, ms: number) => Promise<void> {
    return (key, ms) => this.#track(this.#sleep(key, ms));
  }

  get waitForSignal(): JobContext["waitForSignal"] {
    return (<T>(name: string, options: { timeoutMs: number; schema?: StandardSchema<unknown, T> }) =>
      this.#track(this.#waitForSignal(name, options.timeoutMs, options.schema))) as JobContext["waitForSignal"];
  }

  // Internal static accessors for Worker and Completer (keeps JobContext surface clean).

  static lease(run: Run): string { return run.#leaseToken; }
  static span(run: Run): AttemptSpan | undefined { return run.#span; }
  static setSpan(run: Run, span: AttemptSpan | undefined): void { run.#span = span; }
  static outcome(run: Run): AttemptOutcome | undefined { return run.#outcome; }
  static setOutcome(run: Run, outcome: AttemptOutcome): void { run.#outcome = outcome; }
  static failure(run: Run): unknown { return run.#failure; }
  static setFailure(run: Run, failure: unknown): void { run.#failure = failure; }
  static nextTickAt(run: Run): number { return run.#nextTickAt; }
  static handlerAborted(run: Run): boolean { return run.#handlerAborted; }
  static handlerReason(run: Run): unknown { return run.#handlerReason; }
  static leaseSignal(run: Run): AbortSignal { return run.#leaseSignal(); }
  static leaseAborted(run: Run): boolean { return run.#leaseAborted; }
  static leaseReason(run: Run): unknown { return run.#leaseReason; }
  static holdsWhenLost(run: Run): boolean { return run.#outlivesLease; }
  static mayStillCount(run: Run): boolean { return run.#expired && run.#gone === undefined; }
  static isReadyFast(run: Run, now: number): boolean {
    return !run.#leaseAborted && !run.#handlerAborted && !run.#parking && now < run.#leaseEnds;
  }
  static hasWaiting(run: Run): boolean { return run.#waiting !== undefined && run.#waiting.size > 0; }
  static markSettling(run: Run): void { run.#settling = true; }
  static ready(run: Run): Promise<void> { return run.#ready(); }
  static settle(run: Run): Promise<void> { return run.#settle(); }
  static quiet(run: Run): Promise<void> { return run.#quietNow(); }
  static interrupt(run: Run): void { run.#interrupt(); }
  static dispose(run: Run): void { run.#dispose(); }
  static close(run: Run): void { run.#close(); }
  static onTimer(run: Run, now: number): void { run.#onTimer(now); }
  static check(run: Run): Promise<void> { return run.#check(); }

  static prepareComplete(run: Run, resultJson: string | undefined, resultBytes: number, onComplete: ((error?: unknown) => void) | undefined): void {
    run.#resultJson = resultJson;
    run.#resultBytes = resultBytes;
    run.#unsure = false;
    run.#onComplete = onComplete;
  }
  static resultJson(run: Run): string | undefined { return run.#resultJson; }
  static resultBytes(run: Run): number { return run.#resultBytes; }
  static unsure(run: Run): boolean { return run.#unsure; }
  static markUnsure(run: Run): void { run.#unsure = true; }
  static takeOnComplete(run: Run): ((error?: unknown) => void) | undefined {
    const fn = run.#onComplete;
    run.#onComplete = undefined;
    return fn;
  }

  #leaseSignal(): AbortSignal {
    if (!this.#lease) {
      this.#lease = new AbortController();
      if (this.#leaseAborted) this.#lease.abort(this.#leaseReason);
    }
    return this.#lease.signal;
  }

  // For the handler

  async #progress(value: number): Promise<void> {
    if (!Number.isInteger(value) || value < 0 || value > 100) throw new TypeError(`Progress must be a whole number from 0 to 100, not ${value}`);
    this.#throwIfLeaseAborted();
    try {
      await this.#leased(() => this.#api.heartbeat(this.#leaseToken, this.id, { signal: this.#leaseSignal(), progress: value }));
    } catch (error) {
      // Nobody's work should fail over a progress bar.
      if (!(error instanceof SystoleError && (error.outcomeUnknown || error.code === "overloaded"))) throw error;
    }
  }

  async #step<T>(key: string, fn: () => T | Promise<T>): Promise<Jsonify<T>> {
    checkKey("step key", key);
    await this.#ready();
    this.#use(key, "step key");
    const saved = this.#steps?.get(key);
    // The type is what `fn` returns. A step saved by an older version of the handler may differ.
    if (saved !== undefined) return saved as Jsonify<T>;
    (this.#running ??= new Set()).add(key);
    try {
      const value = await (this.#span ? this.#span.step(key, async () => fn(), (error) => this.#handlerAborted && causedBy(error, this.#handlerReason)) : fn());
      return (await this.#save(key, encode(value))) as Jsonify<T>;
    } catch (error) {
      this.#used?.delete(key); // It saved nothing, so the handler may try it again.
      throw error;
    } finally {
      this.#running?.delete(key);
    }
  }

  /**
   * Remembers a sleep or a wait until it is over, in case the handler returns without awaiting it.
   * Its rejection counts as handled, because it would end the process otherwise.
   */
  #track<T>(waiting: Promise<T>): Promise<T> {
    const set = (this.#waiting ??= new Set());
    set.add(waiting);
    const over = () => void set.delete(waiting);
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
    if (this.#steps?.has(`$timeout:${name}`)) return { timedOut: true };
    const payload = this.#signals?.get(name);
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

  #throwIfLeaseAborted(): void {
    if (this.#leaseAborted) throw this.#leaseReason;
  }

  #throwIfHandlerAborted(): void {
    if (this.#handlerAborted) throw this.#handlerReason;
  }

  /** Refuses to go on after the job parked, even if the handler swallowed the signal that said so. */
  async #mayGoOn(): Promise<void> {
    if (this.#parking) await this.#parking;
    this.#throwIfLeaseAborted();
  }

  /**
   * Waits until the server confirms a lease that is over by our own clock. Work that already runs may
   * go on, but a person may have given the job to another worker, so nothing new starts before that.
   */
  async #confirmLease(): Promise<void> {
    while (monotonic() >= this.#leaseEnds) {
      await this.#check();
      if (monotonic() >= this.#leaseEnds) await delay(this.#leaseMs / 10, this.signal);
      this.#throwIfHandlerAborted();
    }
  }

  async #mayPark(): Promise<void> {
    await this.#mayGoOn();
    if (this.#running && this.#running.size > 0) {
      const [step] = this.#running;
      if (step !== undefined) {
        throw new JobError(`The job can't park while the step "${step}" runs. Await the step first.`, { retry: false });
      }
    }
  }

  #use(key: string, kind: string): void {
    const used = (this.#used ??= new Set());
    if (used.has(key)) {
      throw new JobError(`The ${kind} "${key}" is used twice. In a loop, add the index to it.`, { retry: false });
    }
    used.add(key);
  }

  /** The server's clock, never ahead of it. */
  #serverNow(): number {
    return Math.floor(this.#claimedAt + monotonic() - this.#receivedAt);
  }

  async #deadline(key: string, ms: number): Promise<number> {
    let saved = this.#steps?.get(key);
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
    const result = await this.#leased(() => this.#api.saveStep(this.#leaseToken, this.id, key, text, this.#leaseSignal()));
    (this.#steps ??= new Map()).set(key, result);
    return result;
  }

  async #park(signal: string | undefined, ms: number): Promise<never> {
    await this.#mayGoOn();
    const timeoutMs = Math.max(1, Math.ceil(ms));
    this.#parking = this.#leased(() => this.#api.wait(this.#leaseToken, this.id, signal, timeoutMs, this.#leaseSignal()), true).then(() => {
      this.#outcome = signal === undefined ? "sleeping" : "waiting";
      this.#detach(new ParkSignal());
    });
    try {
      await this.#parking;
    } catch (error) {
      this.#parking = undefined;
      throw error;
    }
    throw this.#leaseReason;
  }

  // For the worker

  /** Resolves when something new may start: a step, or the handler itself. Rejects if the job has to stop. */
  async #ready(): Promise<void> {
    this.#checkLease(monotonic()); // A blocked event loop holds up the timer that would notice.
    await this.#mayGoOn();
    await this.#confirmLease();
    this.#throwIfHandlerAborted();
  }

  /**
   * The handler has returned or thrown. From here on, losing the lease is news only to the last
   * request. A wait that nobody awaits and that gets no answer may hold up the job for one more lease.
   */
  async #settle(): Promise<void> {
    if (this.#waiting && this.#waiting.size > 0) {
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
  async #quietNow(): Promise<void> {
    this.#quiet = true;
    this.#schedule(); // Only for the end of the lease.
    const pending: Promise<unknown>[] = [];
    if (this.#requests) pending.push(...this.#requests);
    if (this.#beating) pending.push(this.#beating);
    if (pending.length > 0) await Promise.allSettled(pending);
  }

  /** Aborts the handler's signal but keeps the lease. */
  #interrupt(): void {
    if (this.#handlerAborted) return;
    this.#handlerAborted = true;
    this.#handlerReason = new WorkerStoppedError("The worker is stopping");
    this.#handler?.abort(this.#handlerReason);
  }

  /** Normal end of a finished run: stops timers and aborts only if signals were actually materialized. */
  #dispose(): void {
    this.#nextTickAt = Infinity;
    if (!this.#leaseAborted) {
      this.#leaseAborted = true;
      this.#leaseReason = RELEASED_REASON;
      if (this.#lease) this.#lease.abort(RELEASED_REASON);
    }
    if (!this.#handlerAborted) {
      this.#handlerAborted = true;
      this.#handlerReason = RELEASED_REASON;
      if (this.#handler) this.#handler.abort(RELEASED_REASON);
    }
  }

  /** Stops the heartbeats and every request of this run when abandoning a stuck handler. */
  #close(): void {
    this.#detach(new LeaseLostError("The worker let go of this job"));
  }

  /** Called by the worker's shared lease timer when `now >= this.#nextTickAt`. */
  #onTimer(now: number): void {
    if (this.#leaseAborted) {
      this.#nextTickAt = Infinity;
      return;
    }
    if (this.#checkLease(now)) return;
    if (this.#quiet) this.#schedule(); // The timer was early, or a last heartbeat had moved the end.
    else void this.#check();
  }

  /** Asks the server now whether the job is still ours. */
  #check(): Promise<void> {
    if (this.#leaseAborted || this.#quiet) return Promise.resolve();
    this.#schedule();
    this.#beating ??= this.#beat().finally(() => (this.#beating = undefined));
    return this.#beating;
  }

  async #beat(): Promise<void> {
    this.#schedule();
    const askedAt = monotonic();
    let next = this.#leaseMs / 3;
    try {
      const { cancelled } = await this.#api.heartbeat(this.#leaseToken, this.id, {
        signal: this.#leaseSignal(),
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

  /** Updates `#nextTickAt` for the next heartbeat or the end of the lease, whichever comes first. */
  #schedule(ms = Infinity): void {
    if (this.#leaseAborted) {
      this.#nextTickAt = Infinity;
      return;
    }
    const now = monotonic();
    const beatAt = this.#quiet || ms === Infinity ? Infinity : now + ms;
    const endAt = this.#outlivesLease ? Infinity : this.#leaseEnds;
    const at = Math.min(beatAt, endAt);
    this.#nextTickAt = at;
    if (at < Infinity) this.#onSchedule(at);
  }

  /** Whether the lease has run out by our own clock, and with it the run. */
  #checkLease(now: number): boolean {
    if (now < this.#leaseEnds || this.#outlivesLease) return false;
    this.#expired ||= !this.#leaseAborted;
    this.#detach(new LeaseLostError("No heartbeat reached the server before the lease ended"));
    return true;
  }

  #detach(reason: unknown): void {
    this.#nextTickAt = Infinity;
    if (!this.#leaseAborted) {
      this.#leaseAborted = true;
      this.#leaseReason = reason;
      this.#lease?.abort(reason);
    }
    if (!this.#handlerAborted) {
      this.#handlerAborted = true;
      this.#handlerReason = reason;
      this.#handler?.abort(reason);
    }
  }

  /** Runs a request that needs the lease. When the server refuses it, finds out why. */
  async #leased<T>(request: () => Promise<T>, parks = false): Promise<T> {
    if (this.#quiet) throw new LeaseLostError("The handler is already over");
    const sent = request();
    const reqs = (this.#requests ??= new Set());
    reqs.add(sent);
    const over = () => void reqs.delete(sent);
    sent.then(over, over);
    try {
      return await sent;
    } catch (error) {
      this.#throwIfLeaseAborted();
      if (!hasCode(error, "lease_lost")) throw error;
      if (!parks && this.#parking) await this.#parking; // Parallel to a sleep that has just parked the job.
      this.#throwIfLeaseAborted();
      await this.#check(); // A cancelled job says so here.
      this.#detach(this.#gone ?? new LeaseLostError("The lease ended before the job did", { cause: error }));
      throw this.#leaseReason;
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
