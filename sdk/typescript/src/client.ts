import { Enqueuer } from "./enqueuer.ts";
import { SystoleError } from "./errors.ts";
import { Transport, type Call, type Fetch } from "./http.ts";
import { checkName, decode, encode, segment } from "./json.ts";
import { validate, type JobDefinitions, type PayloadInput, type UntypedJobs } from "./schema.ts";
import {
  Fields,
  readDetail,
  readEnqueued,
  readQueue,
  readSchedule,
  readSummary,
  type Backoff,
  type Enqueued,
  type JobDetail,
  type JobState,
  type JobSummary,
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
}

export interface JobOptions extends JobSettings {
  /** Not with `runAt`. */
  delayMs?: number | undefined;
  /** A `Date` or Unix milliseconds. */
  runAt?: Date | number | undefined;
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
  state?: JobState | undefined;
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
}

const MAX_BATCH = 1_000;

let transportOf: (client: Systole<never>) => Transport;
let bodyOf: (client: Systole<never>, job: JobOptions) => Promise<object>;

/** For the worker only: not part of the package's API. */
export function getTransport(client: object): Transport {
  return transportOf(client as Systole<never>);
}

/** For the outbox only: checks a job and makes the body of its request. */
export function getJobBody(client: object, job: JobOptions): Promise<object> {
  return bodyOf(client as Systole<never>, job);
}

export class Systole<Jobs extends JobDefinitions = UntypedJobs> {
  readonly #transport: Transport;
  readonly #enqueuer: Enqueuer;
  readonly #uniqueEnqueuer: Enqueuer;
  readonly definitions: Jobs | undefined;

  static {
    transportOf = (client) => client.#transport;
    bodyOf = (client, job) => client.#jobBody(job);
  }

  constructor(options: SystoleOptions<Jobs> = {}) {
    this.definitions = options.jobs;
    this.#transport = new Transport({
      url: options.url ?? environment("SYSTOLE_URL") ?? "http://127.0.0.1:7717",
      token: options.token ?? environment("SYSTOLE_TOKEN"),
      fetch: options.fetch ?? ((url, init) => globalThis.fetch(url, init)),
      timeoutMs: options.timeoutMs ?? 10_000,
      retries: options.retries ?? 3,
    });
    this.#enqueuer = new Enqueuer(this.#transport, false);
    this.#uniqueEnqueuer = new Enqueuer(this.#transport, true);
  }

  /**
   * Adds a job. Jobs added while others are on their way share a request, but each succeeds or
   * fails on its own. If the network fails, it is tried again only when the job has a `uniqueKey`,
   * because otherwise a lost answer would mean a second job. Set `uniqueForMs` as well if the job
   * could finish before the retry.
   */
  async enqueue(job: NewJob<Jobs>): Promise<Enqueued> {
    const body = await this.#jobBody(job);
    return (body.unique_key === undefined ? this.#enqueuer : this.#uniqueEnqueuer).add(encode(body));
  }

  /**
   * Adds up to 1,000 jobs, all or none. The answers are in the same order. Tried again after a
   * network failure only when every job has a `uniqueKey`.
   */
  async enqueueMany(jobs: readonly NewJob<Jobs>[]): Promise<Enqueued[]> {
    if (jobs.length === 0) return [];
    if (jobs.length > MAX_BATCH) throw new TypeError(`At most ${MAX_BATCH} jobs at a time, not ${jobs.length}`);
    const bodies = await Promise.all(jobs.map((job) => this.#jobBody(job)));
    const answer = await this.#transport.call({
      method: "POST",
      path: "/v1/jobs/batch",
      body: encode({ jobs: bodies }),
      repeatable: bodies.every((body) => body.unique_key !== undefined),
    });
    const added = new Fields(answer).list("jobs", readEnqueued);
    if (added.length !== jobs.length) throw new SystoleError("unexpected_response", `The server answered for ${added.length} of ${jobs.length} jobs`);
    return added;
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

    /** Stops a job for good. A running handler sees its `ctx.signal` abort. */
    cancel: (id: string): Promise<JobState> =>
      this.#state({ method: "POST", path: `/v1/jobs/${segment("job id", id)}/cancel`, repeatable: false }),

    /** Runs a failed, cancelled or completed job again. */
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
      });
      await this.#transport.call({ method: "PUT", path: `/v1/queues/${segment("queue", name)}`, body, repeatable: true });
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
      await this.#transport.call({ method: "PUT", path: `/v1/schedules/${segment("schedule", name)}`, body, repeatable: true });
    },

    delete: async (name: string): Promise<void> => {
      await this.#transport.call({ method: "DELETE", path: `/v1/schedules/${segment("schedule", name)}`, repeatable: false });
    },

    /** Runs it now, on top of its usual times. */
    run: async (name: string): Promise<void> => {
      await this.#transport.call({ method: "POST", path: `/v1/schedules/${segment("schedule", name)}/run`, repeatable: false });
    },
  };

  #get(path: string) {
    return this.#transport.call({ method: "GET", path, repeatable: true });
  }

  async #state(call: Call): Promise<JobState> {
    return new Fields(await this.#transport.call(call)).state();
  }

  /** `undefined` fields disappear when this becomes JSON, so the server's defaults apply. */
  async #jobBody(options: JobOptions & { name?: string | undefined; payload?: unknown }): Promise<{ unique_key: string | undefined; [field: string]: unknown }> {
    const job = { ...options }; // The caller may reuse the object for the next job while this one is checked.
    const definition = job.name !== undefined && this.definitions && Object.hasOwn(this.definitions, job.name) ? this.definitions[job.name] : undefined;
    if (this.definitions && definition === undefined) throw new TypeError(`"${job.name}" is not one of the defined jobs`);
    // Check what the worker will receive, after JSON. Send the input, since the worker's validator
    // runs on that and may transform it.
    if (definition) await validate(`The payload of "${job.name}"`, definition, decode(encode(job.payload)));
    const { runAt, backoff } = job;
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
    };
  }
}

/** Node, Bun and Deno all have `process.env`. Browsers and edge runtimes may not. */
function environment(name: string): string | undefined {
  const { process } = globalThis as { process?: { env?: Record<string, string | undefined> } };
  return process?.env?.[name] || undefined;
}
