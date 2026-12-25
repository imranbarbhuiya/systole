import { Enqueuer } from "./enqueuer.ts";
import { SystoleError } from "./errors.ts";
import { Transport, type Call, type Fetch } from "./http.ts";
import { checkName, checkText, decode, encode, segment } from "./json.ts";
import { validate, type JobDefinitions, type PayloadInput, type UntypedJobs } from "./schema.ts";
import type { ServerAddress, Spans, Tracing } from "./tracing.ts";
import {
  Fields,
  readDetail,
  readEnqueued,
  readEnqueuedList,
  readQueue,
  readSchedule,
  readSummary,
  type Backoff,
  type Enqueued,
  type EnqueuedThen,
  type JobDetail,
  type JobState,
  type JobSummary,
  type OnLost,
  type Queue,
  type Schedule,
} from "./wire.ts";

export interface SystoleOptions<Jobs extends JobDefinitions = UntypedJobs> {
  /** Default: `SYSTOLE_URL`, then `http://127.0.0.1:7717`. */
  url?: string | undefined;
  /** Default: `SYSTOLE_TOKEN`. */
  token?: string | undefined;
  /** From `defineJobs`: types and checks payloads. */
  jobs?: Jobs | undefined;
  /** How long one request may take. Default 10 s. */
  timeoutMs?: number | undefined;
  /** How often a call that is safe to repeat is tried again. Default 3. */
  retries?: number | undefined;
  /** Replaces the global `fetch`. */
  fetch?: Fetch | undefined;
  /** Makes spans for the jobs you add and for the ones a worker runs. `openTelemetry()` from `systole/otel`. */
  tracing?: Tracing | undefined;
}

/** What each run of a schedule enqueues. */
export interface JobSettings {
  queue: string;
  /** Shares the queue's per-group concurrency limit with jobs of this group. */
  group?: string | undefined;
  /** -100 to 100, higher first. Default 0. */
  priority?: number | undefined;
  /** Default 5. */
  maxAttempts?: number | undefined;
  /** Default: exponential from 1 s to 1 h. */
  backoff?: Partial<Backoff> | undefined;
  /** Refuses a second job with this key until the first one finishes, or for `uniqueForMs`. */
  uniqueKey?: string | undefined;
  /** Counted from when the first job was created. */
  uniqueForMs?: number | undefined;
  /**
   * What to do when another job has the `uniqueKey`. `keep`, the default, leaves it as it is.
   * `replace` gives it the values of the new one, as long as no worker has ever had it. Needs server 0.3.
   */
  onDuplicate?: "keep" | "replace" | undefined;
  /**
   * What to do when the worker or webhook that runs the job gets lost. `retry` is the default. With
   * `hold` the job is `held` until a person decides, for work that must not silently run twice. An
   * attempt that fails is tried again either way. Needs server 0.3.
   */
  onLost?: OnLost | undefined;
}

/** `finished` is completed, failed for good or cancelled. */
export type When = "completed" | "finished";

/** Which jobs have to be done first. */
export interface After {
  /** The ids of 1 to 1,000 jobs that exist. */
  jobs: readonly string[];
  /** Default `completed`. If a job fails instead, this one stays blocked, since a retry can still complete that job. */
  when?: When | undefined;
}

export interface JobOptions extends JobSettings {
  /** Keeps the job `blocked` until these are done. Not with `delayMs` or `runAt`. Needs server 0.3. */
  after?: After | undefined;
  /** Not with `runAt`. */
  delayMs?: number | undefined;
  /** A `Date` or Unix milliseconds. */
  runAt?: Date | number | undefined;
  /**
   * The W3C trace context that the job belongs to. A handler finds it in `ctx.traceparent`. With
   * `tracing` it is set for you, and one that you give wins. `null` is none. Needs server 0.3.
   */
  traceparent?: string | null | undefined;
}

type WithPayload<T> = undefined extends T ? { payload?: T } : { payload: T };

type Named<Jobs extends JobDefinitions, Options> = string extends keyof Jobs
  ? Options & { name?: string | undefined; payload?: unknown }
  : { [K in keyof Jobs & string]: Options & { name: K } & WithPayload<PayloadInput<Jobs[K]>> }[keyof Jobs & string];

export type NewJob<Jobs extends JobDefinitions = UntypedJobs> = Named<Jobs, JobOptions>;

export type NewSchedule<Jobs extends JobDefinitions = UntypedJobs> = {
  job: Named<Jobs, JobSettings>;
  /** An IANA name. Default `UTC`. */
  timezone?: string | undefined;
  paused?: boolean | undefined;
} & ({ cron: string; everyMs?: undefined } | { everyMs: number; cron?: undefined });

export interface JobFilter {
  /** Requires a queue. */
  group?: string | undefined;
  queue?: string | undefined;
  /** `ready` includes `scheduled`. */
  state?: Exclude<JobState, "unknown"> | undefined;
  name?: string | undefined;
  /** Only jobs older than this id: pass the last id of a page to get the next one. */
  before?: string | undefined;
  /** Up to 200. */
  limit?: number | undefined;
}

/** Fields left out stay as they are. */
export interface QueueSettings {
  paused?: boolean | undefined;
  /** `0` is no cap. */
  maxActive?: number | undefined;
  /** Applied separately to each group in this queue. Zero removes the cap. */
  maxActivePerGroup?: number | undefined;
  rateLimit?: { limit: number; perMs: number } | null | undefined;
  push?: { url: string; secret: string } | null | undefined;
  /** When completed and cancelled jobs are deleted. `null` is the server's own time. Needs server 0.3, like the next two. */
  keepDoneMs?: number | null | undefined;
  /** The same for failed jobs. */
  keepFailedMs?: number | null | undefined;
  /** When finished jobs are redacted, as with `jobs.redact`. `0` is at once, `null` never. */
  redactAfterMs?: number | null | undefined;
}

const MAX_BATCH = 1_000;

let transportOf: (client: Systole<never>) => Transport;
let bodyOf: (client: Systole<never>, job: JobOptions) => Promise<JobBody>;
let tracingOf: (client: Systole<never>) => Spans | undefined;

interface JobBody {
  queue: string;
  name: string | undefined;
  unique_key: string | undefined;
  traceparent: string | undefined;
  [field: string]: unknown;
}

/** For the worker only: not part of the package's API. */
export function getTransport(client: object): Transport {
  return transportOf(client as Systole<never>);
}

/** For the outbox only: checks a job and makes the body of its request. */
export function getJobBody(client: object, job: JobOptions): Promise<JobBody> {
  return bodyOf(client as Systole<never>, job);
}

/** For the worker and the outbox only. */
export function getTracing(client: object): Spans | undefined {
  return tracingOf(client as Systole<never>);
}

export class Systole<Jobs extends JobDefinitions = UntypedJobs> {
  readonly #transport: Transport;
  readonly #enqueuer: Enqueuer;
  readonly #uniqueEnqueuer: Enqueuer;
  readonly #tracing: Spans | undefined;
  readonly definitions: Jobs | undefined;

  static {
    transportOf = (client) => client.#transport;
    bodyOf = (client, job) => client.#jobBody(job);
    tracingOf = (client) => client.#tracing;
  }

  constructor(options: SystoleOptions<Jobs> = {}) {
    this.definitions = options.jobs;
    this.#transport = new Transport({
      url: options.url ?? environment("SYSTOLE_URL") ?? "http://127.0.0.1:7717",
      token: options.token ?? environment("SYSTOLE_TOKEN"),
      fetch: options.fetch,
      timeoutMs: options.timeoutMs ?? 10_000,
      retries: options.retries ?? 3,
    });
    this.#tracing = options.tracing as unknown as Spans | undefined;
    this.#enqueuer = new Enqueuer(this.#transport, false);
    this.#uniqueEnqueuer = new Enqueuer(this.#transport, true);
  }

  /**
   * Adds a job. Jobs added while others are on their way share a request, but each succeeds or
   * fails on its own. If the network fails, it is tried again only when the job has a `uniqueKey`,
   * because otherwise a lost answer would mean a second job. Set `uniqueForMs` as well if the job
   * could finish before the retry. With `onDuplicate: "replace"`, a second try can also undo what
   * somebody else put into the job in between.
   */
  enqueue(job: NewJob<Jobs>): Promise<Enqueued> {
    if (!this.definitions && !this.#tracing) {
      let json: string;
      let hasKey: boolean;
      try {
        const opts = job as JobOptions & { name?: string | undefined; payload?: unknown };
        hasKey = opts.uniqueKey !== undefined;
        json = serializeJob(opts);
      } catch (error) {
        return Promise.reject(error);
      }
      return (hasKey ? this.#uniqueEnqueuer : this.#enqueuer).add(json);
    }
    return this.#enqueueSlow(job);
  }

  async #enqueueSlow(job: NewJob<Jobs>): Promise<Enqueued> {
    const body = await this.#jobBody(job);
    const enqueuer = body.unique_key === undefined ? this.#enqueuer : this.#uniqueEnqueuer;
    if (!this.#tracing) return enqueuer.add(encode(body));
    return traced(this.#tracing, "one", [body], this.#transport.server, () => enqueuer.add(encode(body)), (answer) => [answer]);
  }

  /**
   * Adds up to 1,000 jobs, all or none. The answers are in the same order. Tried again after a
   * network failure only when every job has a `uniqueKey`.
   */
  enqueueMany(jobs: readonly NewJob<Jobs>[]): Promise<Enqueued[]> {
    const len = jobs.length;
    if (len === 0) return Promise.resolve([]);
    if (!this.definitions && !this.#tracing) {
      if (len > MAX_BATCH) return Promise.reject(new TypeError(`At most ${MAX_BATCH} jobs at a time, not ${len}`));
      let body: string;
      let repeatable = true;
      try {
        const first = jobs[0] as JobOptions & { name?: string | undefined; payload?: unknown };
        if (first.uniqueKey === undefined) repeatable = false;
        body = `{"jobs":[${serializeJob(first)}`;
        for (let i = 1; i < len; i++) {
          const item = jobs[i] as JobOptions & { name?: string | undefined; payload?: unknown };
          if (item.uniqueKey === undefined) repeatable = false;
          body += `,${serializeJob(item)}`;
        }
        body += "]}";
      } catch (error) {
        return Promise.reject(error);
      }
      return this.#transport.call({ method: "POST", path: "/v1/jobs/batch", body, repeatable }).then((answer) => {
        const added = readEnqueuedList(answer);
        if (added.length !== len) throw new SystoleError("unexpected_response", `The server answered for ${added.length} of ${len} jobs`);
        return added;
      });
    }
    return this.#addMany(jobs).then((r) => r.jobs);
  }

  /**
   * Like `enqueueMany`, with one more job that runs after all of them. With `when: "finished"` it
   * also runs if some of them fail or are cancelled. If a job of the batch is a duplicate, it waits
   * for the job that was already there. After an empty batch it can run at once. Tried again after a
   * network failure only when every job has a `uniqueKey`, the last one too. Needs server 0.3.
   */
  async enqueueManyThen(jobs: readonly NewJob<Jobs>[], then: NewJob<Jobs>, options: { when?: When | undefined } = {}): Promise<EnqueuedThen> {
    if (jobs.length === 0) return { jobs: [], then: await this.enqueue(then) };
    const { jobs: added, last } = await this.#addMany(jobs, { job: then, when: options.when });
    if (!last) throw new SystoleError("unexpected_response", "The server skipped the last job");
    return { jobs: added, then: last };
  }

  async #addMany(jobs: readonly NewJob<Jobs>[], then?: { job: NewJob<Jobs>; when: When | undefined }): Promise<{ jobs: Enqueued[]; last: Enqueued | undefined }> {
    if (jobs.length > MAX_BATCH) throw new TypeError(`At most ${MAX_BATCH} jobs at a time, not ${jobs.length}`);
    const [bodies, last] = await Promise.all([Promise.all(jobs.map((job) => this.#jobBody(job))), then && this.#jobBody(then.job)]);
    const all = last ? [...bodies, last] : bodies;
    const send = async () => {
      const answer = new Fields(
        await this.#transport.call({
          method: "POST",
          path: "/v1/jobs/batch",
          body: encode({ jobs: bodies, then: last && { job: last, when: then?.when } }),
          repeatable: all.every((body) => body.unique_key !== undefined),
        }),
      );
      const added = answer.list("jobs", readEnqueued);
      if (added.length !== jobs.length) throw new SystoleError("unexpected_response", `The server answered for ${added.length} of ${jobs.length} jobs`);
      return { jobs: added, last: last && readEnqueued(answer.object("then")) };
    };
    if (!this.#tracing) return send();
    return traced(this.#tracing, "batch", all, this.#transport.server, send, (answer) => [...answer.jobs, ...(answer.last ? [answer.last] : [])]);
  }

  /** Sends a signal to a job. It is kept if the job isn't waiting yet. The first one with a name wins. */
  async signal(id: string, name: string, payload?: unknown): Promise<JobState> {
    const path = `/v1/jobs/${segment("job id", id)}/signals/${segment("signal name", name)}`;
    return this.#state({ method: "POST", path, body: encode(payload), repeatable: true });
  }

  readonly jobs = {
    /** `null` when there is no such job. */
    get: async (id: string): Promise<JobDetail | null> => {
      try {
        return readDetail(new Fields(await this.#get(`/v1/jobs/${segment("job id", id)}`)));
      } catch (error) {
        if (error instanceof SystoleError && error.code === "not_found") return null;
        throw error;
      }
    },

    /** Newest first. */
    list: async (filter: JobFilter = {}): Promise<JobSummary[]> => {
      const query = new URLSearchParams();
      for (const key of ["queue", "group", "state", "name", "before", "limit"] as const) {
        const value = filter[key];
        if (value !== undefined) query.set(key, String(value));
      }
      return new Fields(await this.#get(`/v1/jobs?${query}`)).list("jobs", readSummary);
    },

    /**
     * The job that has this `uniqueKey` now, or `null`. With `uniqueForMs` that can be a finished
     * one. Needs server 0.3.
     */
    getByKey: async (queue: string, uniqueKey: string): Promise<JobSummary | null> => {
      const query = new URLSearchParams({ queue: checkName("queue", queue), unique_key: checkText("uniqueKey", uniqueKey) });
      return new Fields(await this.#get(`/v1/jobs?${query}`)).list("jobs", readSummary)[0] ?? null;
    },

    /** Stops a job for good. A running handler sees its `ctx.signal` abort. */
    cancel: (id: string): Promise<JobState> =>
      this.#state({ method: "POST", path: `/v1/jobs/${segment("job id", id)}/cancel`, repeatable: false }),

    /**
     * Cancels the job that has this `uniqueKey` now. Not tried again after a lost answer, because
     * another job may have the key by then. Needs server 0.3.
     */
    cancelByKey: (queue: string, uniqueKey: string): Promise<JobState> => this.#byKey("cancel", queue, uniqueKey),

    /**
     * Lets a `scheduled` job go now, also one that waits for its next attempt. Not tried again after a
     * lost answer, because that could cut short the wait after another failure. Needs server 0.3.
     */
    run: (id: string): Promise<JobState> =>
      this.#state({ method: "POST", path: `/v1/jobs/${segment("job id", id)}/run`, repeatable: false }),

    /** `run` for the job that has this `uniqueKey` now. Needs server 0.3. */
    runByKey: (queue: string, uniqueKey: string): Promise<JobState> => this.#byKey("run", queue, uniqueKey),

    /**
     * Marks a `held` job as completed: you found out that it did its work. `jobs.retry` runs it again
     * instead, and `jobs.cancel` cancels it. Not tried again after a lost answer, because the job may
     * have been retried and held again by then. Needs server 0.3.
     */
    settle: (id: string, result?: unknown): Promise<JobState> =>
      this.#state({ method: "POST", path: `/v1/jobs/${segment("job id", id)}/settle`, body: encode({ result }), repeatable: false }),

    /**
     * Removes the payload, result, errors, steps and signals of a finished job for good. The rest
     * stays, with `redacted: true`, but it can't be retried any more. A second time changes nothing.
     * Needs server 0.3.
     */
    redact: (id: string): Promise<JobState> =>
      this.#state({ method: "POST", path: `/v1/jobs/${segment("job id", id)}/redact`, repeatable: true }),

    /** Runs a failed, cancelled, completed or held job again. */
    retry: (id: string): Promise<JobState> =>
      this.#state({ method: "POST", path: `/v1/jobs/${segment("job id", id)}/retry`, repeatable: false }),
  };

  readonly queues = {
    list: async (): Promise<Queue[]> => new Fields(await this.#get("/v1/queues")).list("queues", readQueue),

    get: async (name: string): Promise<Queue> => readQueue(new Fields(await this.#get(`/v1/queues/${segment("queue", name)}`))),

    update: async (name: string, settings: QueueSettings): Promise<void> => {
      const { rateLimit } = settings;
      const body = encode({
        paused: settings.paused,
        max_active: settings.maxActive,
        max_active_per_group: settings.maxActivePerGroup,
        rate_limit: rateLimit ? { limit: rateLimit.limit, per_ms: rateLimit.perMs } : rateLimit,
        push: settings.push,
        keep_done_ms: settings.keepDoneMs,
        keep_failed_ms: settings.keepFailedMs,
        redact_after_ms: settings.redactAfterMs,
      });
      await this.#transport.done({ method: "PUT", path: `/v1/queues/${segment("queue", name)}`, body, repeatable: true });
    },
  };

  readonly schedules = {
    list: async (): Promise<Schedule[]> => new Fields(await this.#get("/v1/schedules")).list("schedules", readSchedule),

    /** Creates or replaces a schedule. */
    put: async (name: string, schedule: NewSchedule<Jobs>): Promise<void> => {
      const body = encode({
        cron: schedule.cron,
        every_ms: schedule.everyMs,
        timezone: schedule.timezone,
        job: await this.#jobBody(schedule.job),
        paused: schedule.paused,
      });
      await this.#transport.done({ method: "PUT", path: `/v1/schedules/${segment("schedule", name)}`, body, repeatable: true });
    },

    delete: async (name: string): Promise<void> => {
      await this.#transport.done({ method: "DELETE", path: `/v1/schedules/${segment("schedule", name)}`, repeatable: false });
    },

    /** Runs it now, on top of its usual times. */
    run: async (name: string): Promise<void> => {
      await this.#transport.done({ method: "POST", path: `/v1/schedules/${segment("schedule", name)}/run`, repeatable: false });
    },
  };

  #get(path: string) {
    return this.#transport.call({ method: "GET", path, repeatable: true });
  }

  async #state(call: Call): Promise<JobState> {
    return new Fields(await this.#transport.call(call)).state();
  }

  #byKey(action: "cancel" | "run", queue: string, uniqueKey: string): Promise<JobState> {
    const body = encode({ queue: checkName("queue", queue), unique_key: checkText("uniqueKey", uniqueKey) });
    return this.#state({ method: "POST", path: `/v1/jobs/${action}`, body, repeatable: false });
  }

  /** `undefined` fields disappear when this becomes JSON, so the server's defaults apply. */
  async #jobBody(options: JobOptions & { name?: string | undefined; payload?: unknown }): Promise<JobBody> {
    const job = { ...options }; // The caller may reuse the object for the next job while this one is checked.
    const definition = job.name !== undefined && this.definitions && Object.hasOwn(this.definitions, job.name) ? this.definitions[job.name] : undefined;
    if (this.definitions && definition === undefined) throw new TypeError(`"${job.name}" is not one of the defined jobs`);
    // Check what the worker will receive, after JSON. Send the input, since the worker's validator
    // runs on that and may transform it.
    if (definition) await validate(`The payload of "${job.name}"`, definition, decode(encode(job.payload)));
    const { runAt, backoff, after } = job;
    return {
      queue: checkName("queue", job.queue),
      group: job.group,
      name: job.name,
      payload: job.payload,
      priority: job.priority,
      delay_ms: job.delayMs,
      run_at: runAt instanceof Date ? runAt.getTime() : runAt,
      max_attempts: job.maxAttempts,
      backoff: backoff && { kind: backoff.kind, base_ms: backoff.baseMs, max_ms: backoff.maxMs },
      unique_key: job.uniqueKey,
      unique_for_ms: job.uniqueForMs,
      on_duplicate: job.onDuplicate,
      on_lost: job.onLost,
      after: after && { jobs: after.jobs, when: after.when },
      traceparent: job.traceparent ?? undefined,
    };
  }
}

/** Sends jobs inside their spans. `send` runs after each job has its `traceparent`. */
export async function traced<T>(
  tracing: Spans,
  kind: "one" | "batch" | "outbox",
  jobs: JobBody[],
  server: ServerAddress,
  send: () => Promise<T>,
  answersOf: (answer: T) => readonly Enqueued[],
): Promise<T> {
  const span = tracing.add(kind, jobs, server);
  if (!span) return send();
  jobs.forEach((job, i) => (job.traceparent ??= span.traceparents[i]));
  try {
    const answer = await send();
    span.added(answersOf(answer));
    return answer;
  } catch (error) {
    span.failed(error);
    throw error;
  }
}

/** Serializes a job directly to JSON without intermediate object copies on the hot path. */
function serializeJob(job: JobOptions & { name?: string | undefined; payload?: unknown }): string {
  const queue = checkName("queue", job.queue);
  let out = `{"queue":${JSON.stringify(queue)}`;
  if (job.group !== undefined) out += `,"group":${JSON.stringify(job.group)}`;
  if (job.name !== undefined) out += `,"name":${JSON.stringify(job.name)}`;
  if (job.payload !== undefined) {
    const payloadJson = JSON.stringify(job.payload);
    if (payloadJson !== undefined) out += `,"payload":${payloadJson}`;
  }
  if (job.priority !== undefined) out += `,"priority":${JSON.stringify(job.priority)}`;
  if (job.delayMs !== undefined) out += `,"delay_ms":${JSON.stringify(job.delayMs)}`;
  if (job.runAt !== undefined) out += `,"run_at":${JSON.stringify(job.runAt instanceof Date ? job.runAt.getTime() : job.runAt)}`;
  if (job.maxAttempts !== undefined) out += `,"max_attempts":${JSON.stringify(job.maxAttempts)}`;
  if (job.backoff !== undefined) {
    out += `,"backoff":${JSON.stringify({ kind: job.backoff.kind, base_ms: job.backoff.baseMs, max_ms: job.backoff.maxMs })}`;
  }
  if (job.uniqueKey !== undefined) out += `,"unique_key":${JSON.stringify(job.uniqueKey)}`;
  if (job.uniqueForMs !== undefined) out += `,"unique_for_ms":${JSON.stringify(job.uniqueForMs)}`;
  if (job.onDuplicate !== undefined) out += `,"on_duplicate":${JSON.stringify(job.onDuplicate)}`;
  if (job.onLost !== undefined) out += `,"on_lost":${JSON.stringify(job.onLost)}`;
  if (job.after !== undefined) out += `,"after":${JSON.stringify({ jobs: job.after.jobs, when: job.after.when })}`;
  if (job.traceparent !== undefined && job.traceparent !== null) out += `,"traceparent":${JSON.stringify(job.traceparent)}`;
  return out + "}";
}

/** Node and Bun both have `process.env`. Browsers and edge runtimes may not. */
function environment(name: string): string | undefined {
  const { process } = globalThis as { process?: { env?: Record<string, string | undefined> } };
  return process?.env?.[name] || undefined;
}
