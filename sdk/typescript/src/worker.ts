import { getTracing, getTransport, type Systole } from "./client.ts";
import { Completer } from "./completer.ts";
import {
  JobCancelledError,
  JobError,
  ParkSignal,
  SwallowedParkError,
  SystoleError,
  hasCode,
  isBadRequest,
  WorkerStoppedError,
  asksToHold,
} from "./errors.ts";
import { listen, type ServerEvent } from "./events.ts";
import { byteLength, checkName, encode, whole } from "./json.ts";
import { LeaseApi } from "./lease-api.ts";
import { Run, causedBy, describe, type JobContext, type JobInfo } from "./run.ts";
import { validate, type JobDefinitions, type PayloadOutput, type UntypedJobs } from "./schema.ts";
import { MAX_DELAY_MS, backoff, delay, monotonic } from "./time.ts";
import type { Spans } from "./tracing.ts";
import { Fields, type Claimed } from "./wire.ts";

/** What it returns becomes the job's result. Throwing fails the attempt. */
export type Handler<Payload> = (payload: Payload, ctx: JobContext) => unknown;

export type Handlers<Jobs extends JobDefinitions> = string extends keyof Jobs
  ? Readonly<Record<string, Handler<PayloadOutput<Jobs[string]>>>>
  : { readonly [K in keyof Jobs & string]?: Handler<PayloadOutput<Jobs[K]>> };

export interface WorkerOptions<Jobs extends JobDefinitions = UntypedJobs> {
  queues: readonly string[];
  /** By job name. A job without a handler here fails its attempt. */
  handlers: Handlers<Jobs>;
  /** How many jobs may run at once. Default 10. */
  concurrency?: number | undefined;
  /** 1 s to 1 h. Heartbeats go out every third of it. Default 30 s. */
  leaseMs?: number | undefined;
  /** How often to claim without being told of new work. Default 15 s. */
  pollIntervalMs?: number | undefined;
  /** Shown on the jobs it runs. Default: a random name. */
  name?: string | undefined;
  /**
   * Hears of failed handlers, lost leases and connection trouble. `job` is missing when the error
   * is about no job in particular. Default: `console.error`.
   */
  onError?: ((error: unknown, job?: JobInfo) => void) | undefined;
}

/** How many jobs one claim may ask for. */
const MAX_CLAIM = 100;
/** The server's limit for one result. A batch of them may be larger. */
const MAX_RESULT_BYTES = 1024 * 1024;
/** The server sends a comment every 15 s. */
const STREAM_IDLE_MS = 45_000;
/** How long `stop()` waits for handlers after it aborted their signal. */
const GRACE_MS = 1_000;

export class Worker<Jobs extends JobDefinitions = UntypedJobs> {
  readonly name: string;
  readonly #definitions: Jobs | undefined;
  readonly #options: WorkerOptions<Jobs>;
  readonly #concurrency: number;
  readonly #leaseMs: number;
  readonly #pollMs: number;
  readonly #transport: ReturnType<typeof getTransport>;
  readonly #tracing: Spans | undefined;
  readonly #api: LeaseApi;
  readonly #completer: Completer;
  readonly #runs = new Set<Run>();
  /** Aborts when `stop()` is called: no more claims. */
  readonly #stopping = new AbortController();
  #claiming: Promise<void> | undefined;
  #stopped: Promise<void> | undefined;
  /** Whether a claim may find something. */
  #mayHaveWork = true;
  #lastClaim = 0;
  #waiting = false;
  #refilling = false;
  #wake: () => void = () => {};
  #drainWaiters: (() => void)[] | undefined;
  #leaseTimer: ReturnType<typeof setTimeout> | undefined;
  #leaseTimerAt = Infinity;
  readonly #scheduleLease = (at: number) => this.#armLeaseTimer(at);

  constructor(client: Systole<Jobs>, options: WorkerOptions<Jobs>) {
    this.#concurrency = whole("concurrency", options.concurrency ?? 10, 1, Number.MAX_SAFE_INTEGER);
    this.#leaseMs = whole("leaseMs", options.leaseMs ?? 30_000, 1_000, 3_600_000);
    this.#pollMs = whole("pollIntervalMs", options.pollIntervalMs ?? 15_000, 1, 3_600_000);
    if (options.queues.length === 0) throw new TypeError("A worker needs at least one queue");
    for (const queue of options.queues) checkName("queue", queue);
    this.name = checkName("worker name", options.name ?? `worker-${crypto.randomUUID().slice(0, 8)}`);
    this.#options = options;
    this.#definitions = client.definitions;
    this.#transport = getTransport(client);
    this.#tracing = getTracing(client);
    this.#api = new LeaseApi(this.#transport, this.#leaseMs);
    this.#completer = new Completer(
      this.#api,
      Math.min(this.#leaseMs / 2, 10_000),
      (n) => this.#refill(n),
      (run, error) => this.#onFastComplete(run, error),
      () => this.#afterBatch(),
    );
  }

  /** How many jobs are running here now. */
  get running(): number {
    return this.#runs.size;
  }

  /** Starts to claim and run jobs. Returns at once. */
  start(): this {
    if (this.#stopping.signal.aborted) throw new Error("A stopped worker can't start again. Make a new one.");
    if (this.#claiming) return this;
    void listen({
      transport: this.#transport,
      queues: this.#options.queues,
      signal: this.#stopping.signal,
      idleMs: STREAM_IDLE_MS,
      onOpen: () => this.#look(), // Events may have passed while there was no stream.
      onEvent: (event) => this.#onEvent(event),
      onError: (error) => this.#report(error),
    });
    this.#claiming = this.#claimLoop();
    return this;
  }

  /**
   * Stops claiming, and resolves when the running jobs are done. After `timeoutMs` (default 25 s) it
   * aborts their `ctx.signal`, gives them one more second and lets go of the rest, which run again
   * elsewhere once their lease ends, or are `held` with `onLost: "hold"`.
   * An idle claim can take up to another quarter of a lease, at most three seconds, or ten if the server hangs.
   */
  stop(options: { timeoutMs?: number } = {}): Promise<void> {
    this.#stopped ??= this.#stop(options.timeoutMs ?? 25_000);
    return this.#stopped;
  }

  async #stop(timeoutMs: number): Promise<void> {
    this.#stopping.abort(new WorkerStoppedError("The worker is stopping"));
    this.#wake();
    // An open wait can already own a lease. Let it return, even for a zero timeout.
    if (this.#waiting) await this.#claiming;
    const idle = this.#idle();
    if (await within(idle, timeoutMs)) {
      this.#clearLeaseTimer();
      return;
    }
    for (const run of this.#runs) Run.interrupt(run);
    if (await within(idle, GRACE_MS)) {
      this.#clearLeaseTimer();
      return;
    }
    for (const run of this.#runs) {
      const then = Run.holdsWhenLost(run) ? "is held" : "runs again";
      this.#report(new WorkerStoppedError(`The handler did not stop in time. The job ${then} when its lease ends.`), run);
      Run.close(run);
      Run.span(run)?.end("lease_lost"); // The process may end before the handler does.
    }
    this.#clearLeaseTimer();
  }

  async #idle(): Promise<void> {
    await this.#claiming;
    // A claim sent with the last completions may still arrive. Wait for its put-backs too.
    while (this.#runs.size > 0) {
      await new Promise<void>((resolve) => {
        (this.#drainWaiters ??= []).push(resolve);
      });
    }
  }

  #checkDrain(): void {
    if (this.#runs.size === 0) {
      this.#clearLeaseTimer();
      if (this.#drainWaiters) {
        const waiters = this.#drainWaiters;
        this.#drainWaiters = undefined;
        for (const resolve of waiters) resolve();
      }
    }
  }

  #armLeaseTimer(at: number): void {
    if (at >= this.#leaseTimerAt) return;
    if (this.#leaseTimer !== undefined) clearTimeout(this.#leaseTimer);
    this.#leaseTimerAt = at;
    const wait = Math.max(0, Math.ceil(at - monotonic()));
    this.#leaseTimer = setTimeout(() => this.#tickLeases(), wait);
  }

  #clearLeaseTimer(): void {
    if (this.#leaseTimer !== undefined) {
      clearTimeout(this.#leaseTimer);
      this.#leaseTimer = undefined;
      this.#leaseTimerAt = Infinity;
    }
  }

  #tickLeases(): void {
    this.#leaseTimer = undefined;
    this.#leaseTimerAt = Infinity;
    const now = monotonic();
    let next = Infinity;
    for (const run of this.#runs) {
      if (Run.nextTickAt(run) <= now) Run.onTimer(run, now);
      const nextAt = Run.nextTickAt(run);
      if (nextAt < next) next = nextAt;
    }
    if (next < Infinity) this.#armLeaseTimer(next);
  }

  #look(): void {
    this.#mayHaveWork = true;
    this.#wake();
  }

  #onEvent({ event, data }: ServerEvent): void {
    if (event === "ready" || event === "refresh") return this.#look();
    if (event !== "cancelled") return;
    try {
      const id = new Fields(data).string("id");
      for (const run of this.#runs) if (run.id === id) void Run.check(run);
    } catch {
      // An event we can't read is a lost hint. The next heartbeat brings the same news.
    }
  }

  /** These completions still occupy their slots in #runs. The claim loop can
   * use other free slots, even while the server is finding replacements. */
  #refill(count: number) {
    if (this.#refilling || count > MAX_CLAIM || !this.#mayHaveWork || this.#stopping.signal.aborted) return;
    this.#mayHaveWork = false;
    this.#refilling = true;
    const askedAt = monotonic();
    this.#lastClaim = askedAt;
    return {
      queues: this.#options.queues,
      worker: this.name,
      receive: (jobs: Claimed[] | undefined, error?: unknown) => {
        this.#refilling = false;
        if (error !== undefined) this.#report(error);
        if (!jobs || jobs.length === count) this.#mayHaveWork = true;
        if (jobs && jobs.length > 0) this.#startJobs(jobs, askedAt);
      },
    };
  }

  #afterBatch(): void {
    this.#checkDrain();
    this.#wake();
  }

  async #claimLoop(): Promise<void> {
    const stopping = this.#stopping.signal;
    let failures = 0;
    let waitFailures = 0;
    let reportedWait = false;
    let retryWaitAt = 0;
    const retryWait = () => monotonic() + 55_000 + Math.random() * 10_000;
    while (!stopping.aborted) {
      const free = this.#concurrency - this.#runs.size;
      // Shorter custom poll intervals still use the event stream and the configured timer.
      const idle = !this.#mayHaveWork && !this.#runs.size && this.#pollMs >= Math.min(3_000, this.#leaseMs / 4);
      const wait = idle && monotonic() >= retryWaitAt;
      if (free <= 0 || (!this.#mayHaveWork && !wait)) {
        await this.#sleepUntilWoken(free > 0, idle ? retryWaitAt : Infinity);
        continue;
      }
      // Before the request, so that an event during it leads to another claim.
      this.#mayHaveWork = false;
      const limit = Math.min(free, MAX_CLAIM);
      const askedAt = monotonic();
      this.#lastClaim = askedAt;
      try {
        this.#waiting = wait;
        const jobs = await this.#api.claim(this.#options.queues, limit, this.name, wait);
        failures = 0;
        if (wait) {
          waitFailures = 0;
          reportedWait = false;
        } else if (waitFailures === 2) {
          // A proxy may cut long requests while ordinary claims keep succeeding.
          retryWaitAt = retryWait();
          waitFailures = 0;
        }
        if (jobs.length > 0) this.#startJobs(jobs, askedAt);
        if (jobs.length >= limit) this.#mayHaveWork = true;
      } catch (error) {
        if (wait && stopping.aborted) return;
        if (wait && error instanceof SystoleError && (error.status === 404 || hasCode(error, "overloaded"))) {
          retryWaitAt = error.status === 404 ? Infinity : retryWait();
          waitFailures = 0;
          continue;
        }
        if (failures === 0 && !(wait && reportedWait)) this.#report(error); // Once per outage.
        if (wait) reportedWait = true;
        waitFailures = wait ? waitFailures + 1 : 0;
        this.#mayHaveWork = true;
        await delay(backoff(failures++, 250, 15_000), stopping);
      } finally {
        this.#waiting = false;
      }
    }
  }

  /** Until there may be work, a slot is free or it is time to claim anyway. */
  async #sleepUntilWoken(poll: boolean, retryWaitAt: number): Promise<void> {
    let timer: ReturnType<typeof setTimeout> | undefined;
    await new Promise<void>((resolve) => {
      this.#wake = resolve;
      if (poll) timer = setTimeout(() => this.#look(), Math.max(0, Math.min(this.#lastClaim + this.#pollMs, retryWaitAt) - monotonic()));
    });
    clearTimeout(timer);
  }

  #finishRun(run: Run, notify = true): void {
    Run.span(run)?.end(Run.outcome(run) ?? (Run.leaseReason(run) instanceof JobCancelledError ? "cancelled" : "lease_lost"), Run.failure(run));
    Run.dispose(run);
    this.#runs.delete(run);
    if (notify) {
      this.#checkDrain();
      this.#wake();
    }
  }

  #onFastComplete(run: Run, error?: unknown): void {
    if (error === undefined) {
      Run.setOutcome(run, "completed");
      this.#finishRun(run, false);
    } else if (isBadRequest(error)) {
      void this.#refuseResult(run, error, Run.leaseSignal(run)).catch((err: unknown) => this.#report(err, run)).finally(() => this.#finishRun(run));
    } else {
      this.#report(error, run);
      this.#finishRun(run, false);
    }
  }

  #startJobs(jobs: Claimed[], askedAt: number): void {
    const now = monotonic();
    for (let i = 0; i < jobs.length; i++) {
      try {
        this.#begin(jobs[i]!, askedAt, now);
      } catch (error) {
        this.#report(error);
      }
    }
  }

  #begin(job: Claimed, askedAt: number, now: number): void {
    const run = new Run(this.#api, job, this.#leaseMs, askedAt, now, this.#scheduleLease);
    this.#runs.add(run);
    this.#armLeaseTimer(Run.nextTickAt(run));

    try {
      if (this.#stopping.signal.aborted) {
        void this.#putBack(run).catch((error: unknown) => this.#report(error, run)).finally(() => this.#finishRun(run));
        return;
      }

      // Zero-promise fast path for normal jobs (fresh lease, no tracing, no schema validator, non-held).
      if (!this.#tracing && !this.#definitions && !Run.holdsWhenLost(run) && Run.isReadyFast(run, now)) {
        const { handlers } = this.#options;
        const handler = Object.hasOwn(handlers, job.name) ? (handlers as Readonly<Record<string, Handler<unknown> | undefined>>)[job.name] : undefined;
        if (handler) {
          let value: unknown;
          let pending: Promise<unknown> | undefined;
          try {
            value = handler(job.payload, run);
            if (value instanceof Promise && value.then === Promise.prototype.then) {
              pending = value;
            } else if (value !== null && (typeof value === "object" || typeof value === "function")) {
              const then = (value as { then?: unknown }).then;
              if (typeof then === "function") {
                // Non-native thenables go through a real Promise so a throwing `then` fails only
                // this job and a double-settling thenable can never settle the job twice.
                pending = new Promise<unknown>((resolve, reject) => {
                  then.call(value, resolve, reject);
                });
              }
            }
          } catch (error) {
            void this.#afterOutcome(run, { error }, Run.handlerAborted(run)).catch((err: unknown) => this.#report(err, run)).finally(() => this.#finishRun(run));
            return;
          }
          if (pending !== undefined) {
            void pending.then(
              (resolved) => this.#afterSyncOrAsyncSuccess(run, resolved),
              (error) => void this.#afterOutcome(run, { error }, Run.handlerAborted(run)).catch((err: unknown) => this.#report(err, run)).finally(() => this.#finishRun(run)),
            );
            return;
          }
          this.#afterSyncOrAsyncSuccess(run, value);
          return;
        }
      }

      void this.#run(run, job).catch((error: unknown) => this.#report(error, run)).finally(() => this.#finishRun(run));
    } catch (error) {
      this.#report(error, run);
      this.#finishRun(run);
    }
  }

  #afterSyncOrAsyncSuccess(run: Run, value: unknown): void {
    if (Run.hasWaiting(run) || Run.leaseAborted(run)) {
      void this.#afterOutcome(run, { value }, Run.handlerAborted(run)).catch((err: unknown) => this.#report(err, run)).finally(() => this.#finishRun(run));
      return;
    }
    Run.markSettling(run);
    let result: string | undefined;
    try {
      result = value === undefined ? undefined : encode(value);
      if (result !== undefined && result.length > MAX_RESULT_BYTES / 3 && byteLength(result) > MAX_RESULT_BYTES) {
        throw new JobError("The result is larger than 1 MiB");
      }
    } catch (error) {
      void this.#refuseResult(run, error, Run.leaseSignal(run)).catch((err: unknown) => this.#report(err, run)).finally(() => this.#finishRun(run));
      return;
    }
    this.#completer.complete(run, result);
  }

  /** Gives a job back without using up its attempt, which only a wait does. */
  #putBack(run: Run): Promise<void> {
    return this.#api.wait(Run.lease(run), run.id, undefined, 1, Run.leaseSignal(run));
  }

  /** Full async path for traced, validated, held, or slow-claim jobs. */
  async #run(run: Run, job: Claimed): Promise<void> {
    try {
      await Run.ready(run); // The answer to the claim may have taken longer than the lease.
    } catch {
      return Run.leaseAborted(run) ? this.#reportLost(run) : this.#putBack(run); // The handler never started.
    }
    if (this.#tracing) {
      const { id, queue, name, attempt, traceparent } = job;
      Run.setSpan(run, this.#tracing.attempt({ id, queue, name, attempt, traceparent, worker: this.name }, this.#transport.server));
    }
    const span = Run.span(run);
    let outcome: { value: unknown } | { error: unknown };
    try {
      outcome = { value: await (span ? span.run(() => this.#handle(run, job)) : this.#handle(run, job)) };
    } catch (error) {
      outcome = { error };
    }
    const toldToStop = Run.handlerAborted(run); // Not later: an abort from here on didn't cause the error.
    await this.#afterOutcome(run, outcome, toldToStop);
  }

  async #afterOutcome(run: Run, outcome: { value: unknown } | { error: unknown }, toldToStop: boolean): Promise<void> {
    if (Run.hasWaiting(run)) await Run.settle(run);
    else Run.markSettling(run);

    const hold = "error" in outcome && asksToHold(outcome.error);
    // Work that is done, or may be, is still sent when only our own clock ended the lease: the server
    // decides. Any other error may come from the abort itself, so it says nothing about the work.
    if (Run.leaseAborted(run) && (("error" in outcome && !hold) || !Run.mayStillCount(run))) {
      // Whatever the handler made of it, the job is no longer ours to complete or fail.
      const leaseReason = Run.leaseReason(run);
      if (leaseReason instanceof ParkSignal) {
        if (!("error" in outcome) || !causedBy(outcome.error, leaseReason)) {
          this.#report(
            new SwallowedParkError(
              "The handler went on after its job was parked, so its outcome is ignored. Rethrow the error in your catch block when isParkSignal(error) is true.",
              "error" in outcome ? { cause: outcome.error } : {},
            ),
            run,
          );
        }
        return;
      }
      // The one thing worth hearing about a job that is gone. Other errors mostly repeat why it is.
      if ("error" in outcome && hold) this.#report(outcome.error, run);
      return this.#reportLost(run);
    }

    if ("error" in outcome) {
      const { error } = outcome;
      const { retry, retryInMs, note = "" } = retryOf(error);
      // Cut off in the middle. For a job that must not silently run twice, that is as good as lost.
      if (hold || (toldToStop && retry && Run.holdsWhenLost(run))) return this.#hold(run, error, Run.leaseSignal(run));
      if (toldToStop && causedBy(error, Run.handlerReason(run))) {
        await this.#putBack(run);
        Run.setOutcome(run, "released");
        return;
      }
      this.#report(error, run);
      await this.#api.fail(Run.lease(run), run.id, { error: describe(error) + note, ...(retry ? {} : { retry }), retryInMs }, Run.leaseSignal(run));
      Run.setOutcome(run, "failed");
      Run.setFailure(run, error);
      return;
    }

    let result: string | undefined;
    try {
      result = outcome.value === undefined ? undefined : encode(outcome.value);
      if (result !== undefined && result.length > MAX_RESULT_BYTES / 3 && byteLength(result) > MAX_RESULT_BYTES) {
        throw new JobError("The result is larger than 1 MiB");
      }
    } catch (error) {
      return this.#refuseResult(run, error, Run.leaseSignal(run));
    }
    const completion = { id: run.id, lease: Run.lease(run), result };
    try {
      // The result of a job that waits for us is sent until the server answers, and must not hold up others.
      if (Run.holdsWhenLost(run)) {
        await this.#api.completeAlone(completion, Run.leaseSignal(run));
      } else {
        await new Promise<void>((resolve, reject) => {
          this.#completer.complete(run, result, (err) => (err === undefined ? resolve() : reject(err)));
        });
      }
    } catch (error) {
      if (!isBadRequest(error)) throw error;
      return this.#refuseResult(run, error, Run.leaseSignal(run));
    }
    Run.setOutcome(run, "completed");
  }

  #reportLost(run: Run): void {
    const reason = Run.leaseReason(run);
    if (!(reason instanceof JobCancelledError)) this.#report(reason, run);
  }

  /** Nobody knows whether the work is done, so a person has to decide. */
  async #hold(run: Run, error: unknown, lease: AbortSignal): Promise<void> {
    this.#report(error, run);
    await Run.quiet(run);
    Run.setOutcome(run, (await this.#api.hold(Run.lease(run), run.id, describe(error), lease)) ? "held" : "failed");
    Run.setFailure(run, error);
  }

  /** The work is done, so running it again would only repeat it. */
  async #refuseResult(run: Run, error: unknown, lease: AbortSignal): Promise<void> {
    this.#report(error, run);
    await this.#api.fail(Run.lease(run), run.id, { error: `The result can't be saved: ${describe(error)}`, retry: false }, lease);
    Run.setOutcome(run, "failed");
    Run.setFailure(run, error);
  }

  async #handle(run: Run, job: Claimed): Promise<unknown> {
    const { handlers } = this.#options;
    // The type of `handlers` ties each name to its payload. That can't be followed through a name
    // known only at run time, so the definition checks the payload instead.
    const handler = Object.hasOwn(handlers, job.name) ? (handlers as Readonly<Record<string, Handler<unknown> | undefined>>)[job.name] : undefined;
    if (!handler) throw new JobError(`This worker has no handler for "${job.name}"`);
    const definitions = this.#definitions;
    const definition = definitions && Object.hasOwn(definitions, job.name) ? definitions[job.name] : undefined;
    const payload = definition ? await validate(`The payload of "${job.name}"`, definition, job.payload) : job.payload;
    return handler(payload, run);
  }

  #report(error: unknown, job?: JobInfo): void {
    const { onError } = this.#options;
    try {
      if (onError) onError(error, job && { id: job.id, queue: job.queue, group: job.group, name: job.name, attempt: job.attempt, maxAttempts: job.maxAttempts });
      else if (job) console.error(`systole: job ${job.id} ("${job.name}" in "${job.queue}", attempt ${job.attempt})`, error);
      else console.error("systole:", error);
    } catch (thrown) {
      console.error("systole: onError threw", thrown);
    }
  }
}

/** Whether the promise settles in time. */
async function within(promise: Promise<void>, ms: number): Promise<boolean> {
  const timer = new AbortController();
  const settled = await Promise.race([promise.then(() => true), delay(ms, timer.signal).then(() => false)]);
  timer.abort();
  return settled;
}

function retryOf(error: unknown): { retry: boolean; retryInMs?: number | undefined; note?: string } {
  if (error instanceof JobError) {
    const { retry, retryInMs } = error;
    if (!retry || retryInMs === undefined) return { retry };
    if (retryInMs >= 0 && retryInMs <= MAX_DELAY_MS) return { retry, retryInMs: Math.ceil(retryInMs) };
    // The server would refuse the whole call, and with it the reason.
    return { retry: false, note: `\n(Not tried again: retryInMs must be from zero to ten years, not ${retryInMs})` };
  }
  // Too large or malformed today is too large or malformed tomorrow.
  if (isBadRequest(error)) return { retry: false };
  return { retry: true };
}
