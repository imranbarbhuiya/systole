import { getTracing, getTransport, type Systole } from "./client.ts";
import { Completer } from "./completer.ts";
import {
  JobCancelledError,
  JobError,
  LeaseLostError,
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
  readonly #runs = new Map<Run, Promise<void>>();
  /** Aborts when `stop()` is called: no more claims. */
  readonly #stopping = new AbortController();
  #claiming: Promise<void> | undefined;
  #stopped: Promise<void> | undefined;
  /** Whether a claim may find something. */
  #mayHaveWork = true;
  #lastClaim = 0;
  #waiting = false;
  #pending: { jobs: Claimed[]; askedAt: number } | undefined;
  #wake: () => void = () => {};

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
    this.#completer = new Completer(this.#api, Math.min(this.#leaseMs / 2, 10_000), (n) => this.#refill(n));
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
    if (await within(idle, timeoutMs)) return;
    for (const run of this.#runs.keys()) run.interrupt();
    if (await within(idle, GRACE_MS)) return;
    for (const run of this.#runs.keys()) {
      const then = run.holdsWhenLost ? "is held" : "runs again";
      this.#report(new WorkerStoppedError(`The handler did not stop in time. The job ${then} when its lease ends.`), run);
      run.close();
      run.span?.end("lease_lost"); // The process may end before the handler does.
    }
  }

  async #idle(): Promise<void> {
    await this.#claiming;
    // A claim sent with the last completions may still arrive. Wait for its put-backs too.
    while (this.#runs.size > 0) await Promise.all(this.#runs.values());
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
      for (const run of this.#runs.keys()) if (run.id === id) void run.check();
    } catch {
      // An event we can't read is a lost hint. The next heartbeat brings the same news.
    }
  }

  /** These completions still occupy their slots in #runs. The claim loop can
   * use other free slots, even while the server is finding replacements. */
  #refill(count: number) {
    if (this.#pending || count > MAX_CLAIM || !this.#mayHaveWork || this.#stopping.signal.aborted) return;
    this.#mayHaveWork = false;
    const askedAt = monotonic();
    this.#lastClaim = askedAt;
    return {
      queues: this.#options.queues,
      worker: this.name,
      receive: (jobs: Claimed[] | undefined) => {
        if (!jobs || jobs.length === count) this.#mayHaveWork = true;
        if (jobs?.length) this.#pending = { jobs: jobs.reverse(), askedAt };
      },
    };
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
      if (free <= 0 || this.#pending || (!this.#mayHaveWork && !wait)) {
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
        for (const job of jobs) this.#begin(job, askedAt);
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

  #begin(job: Claimed, askedAt: number): void {
    const run = new Run(this.#api, job, this.#leaseMs, askedAt);
    const done = (this.#stopping.signal.aborted ? this.#putBack(run) : this.#run(run, job))
      .catch((error: unknown) => this.#report(error, run))
      .finally(() => {
        run.span?.end(run.outcome ?? (run.leaseSignal.reason instanceof JobCancelledError ? "cancelled" : "lease_lost"), run.failure);
        run.close();
        this.#runs.delete(run);
        // Transfer this slot before waking the ordinary claim loop. At most one
        // replacement per completion, so the last completion drains the batch.
        if (this.#pending) {
          const { jobs, askedAt } = this.#pending;
          const next = jobs.pop()!;
          if (!jobs.length) this.#pending = undefined;
          this.#begin(next, askedAt);
        }
        this.#wake();
      });
    this.#runs.set(run, done);
  }

  /** Gives a job back without using up its attempt, which only a wait does. */
  #putBack(run: Run): Promise<void> {
    return this.#api.wait(run.lease, run.id, undefined, 1, run.leaseSignal);
  }

  /** Runs the handler and tells the server how it ended. */
  async #run(run: Run, job: Claimed): Promise<void> {
    const { signal: handlerSignal } = run.context;
    const lease = run.leaseSignal;
    try {
      await run.ready(); // The answer to the claim may have taken longer than the lease.
    } catch {
      return lease.aborted ? this.#reportLost(run) : this.#putBack(run); // The handler never started.
    }
    if (this.#tracing) {
      const { id, queue, name, attempt, traceparent } = job;
      run.span = this.#tracing.attempt({ id, queue, name, attempt, traceparent, worker: this.name }, this.#transport.server);
    }
    let outcome: { value: unknown } | { error: unknown };
    try {
      outcome = { value: await (run.span ? run.span.run(() => this.#handle(run, job)) : this.#handle(run, job)) };
    } catch (error) {
      outcome = { error };
    }
    const toldToStop = handlerSignal.aborted; // Not later: an abort from here on didn't cause the error.
    await run.settle();

    const hold = "error" in outcome && asksToHold(outcome.error);
    // Work that is done, or may be, is still sent when only our own clock ended the lease: the server
    // decides. Any other error may come from the abort itself, so it says nothing about the work.
    if (lease.aborted && (("error" in outcome && !hold) || !run.mayStillCount)) {
      // Whatever the handler made of it, the job is no longer ours to complete or fail.
      if (lease.reason instanceof ParkSignal) {
        if (!("error" in outcome) || !causedBy(outcome.error, lease.reason)) {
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
      if (hold || (toldToStop && retry && run.holdsWhenLost)) return this.#hold(run, error, lease);
      if (toldToStop && causedBy(error, handlerSignal.reason)) {
        await this.#putBack(run);
        run.outcome = "released";
        return;
      }
      this.#report(error, run);
      await this.#api.fail(run.lease, run.id, { error: describe(error) + note, ...(retry ? {} : { retry }), retryInMs }, lease);
      run.outcome = "failed";
      run.failure = error;
      return;
    }

    let result: string | undefined;
    try {
      result = outcome.value === undefined ? undefined : encode(outcome.value);
      if (result !== undefined && byteLength(result) > MAX_RESULT_BYTES) throw new JobError("The result is larger than 1 MiB");
    } catch (error) {
      return this.#refuseResult(run, error, lease);
    }
    const completion = { id: run.id, lease: run.lease, result };
    try {
      // The result of a job that waits for us is sent until the server answers, and must not hold up others.
      await (run.holdsWhenLost ? this.#api.completeAlone(completion, lease) : this.#completer.complete(completion, lease));
    } catch (error) {
      if (!isBadRequest(error)) throw error;
      return this.#refuseResult(run, error, lease);
    }
    run.outcome = "completed";
  }

  #reportLost(run: Run): void {
    const { reason } = run.leaseSignal;
    if (!(reason instanceof JobCancelledError)) this.#report(reason, run);
  }

  /** Nobody knows whether the work is done, so a person has to decide. */
  async #hold(run: Run, error: unknown, lease: AbortSignal): Promise<void> {
    this.#report(error, run);
    await run.quiet();
    run.outcome = (await this.#api.hold(run.lease, run.id, describe(error), lease)) ? "held" : "failed";
    run.failure = error;
  }

  /** The work is done, so running it again would only repeat it. */
  async #refuseResult(run: Run, error: unknown, lease: AbortSignal): Promise<void> {
    this.#report(error, run);
    await this.#api.fail(run.lease, run.id, { error: `The result can't be saved: ${describe(error)}`, retry: false }, lease);
    run.outcome = "failed";
    run.failure = error;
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
    return handler(payload, run.context);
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
