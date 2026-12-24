import { getJobBody, getTracing, getTransport, traced, type NewJob, type Systole } from "./client.ts";
import { Enqueuer } from "./enqueuer.ts";
import { isBadRequest, SystoleError } from "./errors.ts";
import { byteLength, checkText, decode, encode, whole } from "./json.ts";
import type { JobDefinitions, UntypedJobs } from "./schema.ts";
import { backoff, delay } from "./time.ts";
import { parseTraceparent } from "./traceparent.ts";

/**
 * Runs one SQL statement with `$1`, `$2`, ... in it. Answers with the rows, or with an object that
 * has them in `rows`.
 */
export type RunSql = (sql: string, params: string[]) => PromiseLike<unknown>;

export interface OutboxOptions {
  /** `name` or `schema.name`, in lower case. Default `systole_outbox`. */
  table?: string | undefined;
  /**
   * How long Systole remembers a job that has no `uniqueKey` of its own, so that sending it again
   * doesn't add it twice. At least a minute. Default 24 hours.
   */
  uniqueForMs?: number | undefined;
  /** Also sends `NOTIFY systole_outbox` when the transaction commits. Default false. */
  notify?: boolean | undefined;
}

/** A key without a window is free again when its job finishes, so a repeat after that would add a second job. */
type Key = { uniqueKey?: undefined; uniqueForMs?: undefined } | { uniqueKey: string; uniqueForMs: number };

/**
 * What `client.enqueue` takes, but a `uniqueKey` needs `uniqueForMs`. `after` can only name jobs that
 * Systole already has: one that still waits in the outbox has no id yet.
 */
export type OutboxJob<Jobs extends JobDefinitions = UntypedJobs> = NewJob<Jobs> & Key;

/** The row an error is about. */
export interface OutboxRow {
  id: string;
  /** The JSON text of the job. */
  job: string;
  /** True: it stays in the table until you repair it. False: the relay tries it again in a minute. */
  refused: boolean;
}

export interface RelayOptions {
  /**
   * Runs SQL outside any transaction, for example on your pool. The relay waits for it, so give the
   * pool a statement and a connection timeout.
   */
  run: RunSql;
  /** Up to 1,000 jobs in one request. Default 500. */
  batchSize?: number | undefined;
  /** How often an idle relay looks for jobs. Default 1 s. */
  pollIntervalMs?: number | undefined;
  /** How long the jobs of a relay that died stay untouched before another one sends them. Default 30 s. */
  leaseMs?: number | undefined;
  /** With a `row`, the error is about that job. Without one, the relay tries again soon by itself. Default `console.error`. */
  onError?: ((error: unknown, row?: OutboxRow) => void) | undefined;
}

const TABLE = "systole_outbox";
const CHANNEL = "systole_outbox";
const DAY_MS = 86_400_000;
const TEN_YEARS_MS = 315_360_000_000;
/** Shorter, and an ordinary retry could come too late to be recognized. */
const MIN_WINDOW_MS = 60_000;
/** How long a job waits that something in front of Systole turned away. */
const HOLD_MS = 60_000;
const YEAR_2200_MS = 7_258_118_400_000;
/** The server's limit for one payload. */
const MAX_PAYLOAD_BYTES = 1024 * 1024;
/** And for the whole request that adds one job. */
const MAX_JOB_BYTES = MAX_PAYLOAD_BYTES + 64 * 1024;
/** Of jobs read at once. */
const MAX_BATCH_BYTES = 4 * 1024 * 1024;

function quote(table: string): { table: string; index: string } {
  const [name = "", schema] = table.split(".").reverse();
  if (!/^([a-z_][a-z0-9_]*\.)?[a-z_][a-z0-9_]*$/.test(table) || name.length > 50) {
    throw new TypeError(`The table must be a lower case name of up to 50 characters, with or without a schema: ${table}`);
  }
  // Quoted, because a name can be a word that SQL reserves.
  return { table: schema === undefined ? `"${name}"` : `"${schema}"."${name}"`, index: `"${name}_waiting"` };
}

/** The SQL that makes the table, for your own migrations. */
export function outboxTable(table: string = TABLE): string {
  const names = quote(table);
  return `CREATE TABLE ${names.table} (
  id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  job text NOT NULL,
  unique_key text NOT NULL,
  unique_for_ms bigint NOT NULL,
  due_at timestamptz,
  created_at timestamptz NOT NULL DEFAULT now(),
  ready_at timestamptz DEFAULT now(),
  error text
);
CREATE INDEX ${names.index} ON ${names.table} (id) WHERE ready_at IS NOT NULL;
`;
}

/** Adds jobs inside your own Postgres transactions, for a relay to send to Systole after the commit. */
export class Outbox<Jobs extends JobDefinitions = UntypedJobs> {
  readonly #client: Systole<Jobs>;
  readonly #name: string;
  readonly #table: string;
  readonly #uniqueForMs: number;
  readonly #notify: boolean;

  constructor(client: Systole<Jobs>, options: OutboxOptions = {}) {
    this.#client = client;
    this.#name = options.table ?? TABLE;
    this.#table = quote(this.#name).table;
    this.#uniqueForMs = whole("uniqueForMs", options.uniqueForMs ?? DAY_MS, MIN_WINDOW_MS, TEN_YEARS_MS);
    this.#notify = options.notify ?? false;
  }

  /** Makes the table unless it is there. Safe to call from several processes at once. */
  async createTable(run: RunSql): Promise<void> {
    // One statement, because not every driver runs several. Without the lock, two processes that
    // both find no table would both make it, and one would fail.
    await run(`DO $do$ BEGIN\nPERFORM pg_advisory_xact_lock(hashtext('${this.#name}'));\nIF to_regclass('${this.#table}') IS NULL THEN\n${outboxTable(this.#name)}END IF;\nEND $do$`, []);
  }

  /**
   * Adds a job in the transaction that `run` belongs to. It reaches Systole only if that commits.
   * A job over one of Systole's limits throws here, before any SQL runs. `delayMs` counts from this
   * call, by Postgres's clock. There is no `then` here, because the relay sends every job by itself.
   */
  async add(run: RunSql, job: OutboxJob<Jobs>): Promise<void> {
    const { delayMs, uniqueKey, uniqueForMs, ...rest } = job;
    check(job);
    const body = await getJobBody(this.#client, rest);
    const key = uniqueKey ?? `outbox:${crypto.randomUUID()}`;
    const window = String(uniqueForMs ?? this.#uniqueForMs);
    const wait = delayMs === undefined ? "" : String(delayMs);
    const insert = `INSERT INTO ${this.#table} (job, unique_key, unique_for_ms, due_at)
VALUES ($1::text, $2::text, $3::text::bigint, clock_timestamp() + nullif($4::text, '')::bigint * interval '1 millisecond')`;
    const sql = this.#notify ? `WITH added AS (${insert}) SELECT pg_notify('${CHANNEL}', '')::text AS sent` : insert;
    const save = async () => {
      const text = encode(body);
      const bytes = checkSize("job", requestBody(text, key, window, wait), MAX_JOB_BYTES);
      if (bytes > MAX_PAYLOAD_BYTES) checkSize("payload", encode(body["payload"]), MAX_PAYLOAD_BYTES);
      await run(sql, [text, key, window, wait]);
    };
    const tracing = getTracing(this.#client);
    await (tracing ? traced(tracing, "outbox", [body], getTransport(this.#client).server, save, () => []) : save());
  }

  /** A relay for this table. Several can run at once, in one process or many. */
  relay(options: RelayOptions): Relay {
    return new Relay(this.#client, this.#table, options);
  }
}

export type { Relay };

/** The server's limits, so that a mistake fails the caller's transaction and not the relay. */
function check(job: OutboxJob): void {
  if ("then" in job) throw new TypeError("An outbox can't add a job after others with `then`, because it sends each job by itself. Use enqueueManyThen.");
  if (job.uniqueKey !== undefined) {
    checkText("uniqueKey", job.uniqueKey);
    if (job.uniqueForMs === undefined) {
      throw new TypeError("In an outbox, a uniqueKey needs uniqueForMs. Without it, the key is free as soon as the job finishes, and sending the job again would add it twice.");
    }
    whole("uniqueForMs", job.uniqueForMs, MIN_WINDOW_MS, TEN_YEARS_MS);
  } else if (job.uniqueForMs !== undefined) {
    throw new TypeError("uniqueForMs needs a uniqueKey");
  }
  if (job.onDuplicate !== undefined) {
    // The outbox gives a job without a key one of its own, so Systole wouldn't notice.
    if (job.uniqueKey === undefined) throw new TypeError("onDuplicate needs a uniqueKey");
    oneOf("onDuplicate", job.onDuplicate, ["keep", "replace"]);
  }
  if (job.onLost !== undefined) oneOf("onLost", job.onLost, ["retry", "hold"]);
  if (job.after !== undefined) {
    const { jobs, when } = job.after;
    if (!Array.isArray(jobs) || jobs.length < 1 || jobs.length > 1_000) throw new TypeError("after.jobs must name 1 to 1,000 jobs");
    const bad = jobs.find((id) => !/^[1-9][0-9]{0,18}$/.test(id));
    if (bad !== undefined) throw new TypeError(`after.jobs must be ids that Systole gave out, not ${JSON.stringify(bad)}`);
    if (when !== undefined) oneOf("after.when", when, ["completed", "finished"]);
    if (job.delayMs !== undefined || job.runAt !== undefined) throw new TypeError("Use after or a delay, not both");
  }
  if (typeof job.traceparent === "string" && !parseTraceparent(job.traceparent)) {
    throw new TypeError(`traceparent must be as W3C Trace Context says, not ${JSON.stringify(job.traceparent)}`);
  }
  if (job.group !== undefined) checkText("group", job.group);
  if (job.name !== undefined) checkText("name", job.name);
  if (job.priority !== undefined) whole("priority", job.priority, -100, 100);
  if (job.maxAttempts !== undefined) whole("maxAttempts", job.maxAttempts, 1, 1_000);
  if (job.backoff?.baseMs !== undefined) whole("backoff.baseMs", job.backoff.baseMs, 0, TEN_YEARS_MS);
  if (job.backoff?.maxMs !== undefined) whole("backoff.maxMs", job.backoff.maxMs, 0, TEN_YEARS_MS);
  if (job.delayMs !== undefined) whole("delayMs", job.delayMs, 0, TEN_YEARS_MS);
  if (job.runAt !== undefined) {
    if (job.delayMs !== undefined) throw new TypeError("Use delayMs or runAt, not both");
    whole("runAt", Number(job.runAt), 0, YEAR_2200_MS);
  }
}

function oneOf(what: string, value: string, allowed: readonly string[]): void {
  if (!allowed.includes(value)) throw new TypeError(`${what} must be ${allowed.map((one) => `"${one}"`).join(" or ")}, not ${JSON.stringify(value)}`);
}

function checkSize(what: string, text: string, max: number): number {
  const bytes = byteLength(text);
  if (bytes > max) throw new TypeError(`A ${what} can be at most ${max} bytes of JSON, not ${bytes}`);
  return bytes;
}

/** Puts the row's own columns in front of the fields of its job. Empty `wait` means no delay. */
function requestBody(job: string, key: string, window: string, wait: string): string {
  return `{"unique_key":${encode(key)},"unique_for_ms":${window},${wait === "" ? "" : `"delay_ms":${wait},`}${job.trimStart().slice(1)}`;
}

interface Row {
  id: string;
  job: string;
  key: string;
  keep: string;
  wait: string;
}

type Outcome = "sent" | { refused: unknown } | { failed: unknown };

/** Moves committed jobs to Systole. */
class Relay {
  readonly #run: RunSql;
  readonly #table: string;
  readonly #enqueuer: Enqueuer;
  readonly #batchSize: number;
  readonly #pollMs: number;
  readonly #leaseMs: number;
  readonly #onError: (error: unknown, row?: OutboxRow) => void;
  readonly #stopping = new AbortController();
  #loop: Promise<void> | undefined;
  /** Whether `wake()` was called since the last look at the table. */
  #woken = false;
  #endSleep: () => void = () => {};

  constructor(client: object, table: string, options: RelayOptions) {
    this.#run = options.run;
    this.#table = table;
    // The relay repeats what got no answer itself. It then works out delays anew, and can stop in between.
    this.#enqueuer = new Enqueuer(getTransport(client), false);
    this.#batchSize = whole("batchSize", options.batchSize ?? 500, 1, 1_000);
    this.#pollMs = whole("pollIntervalMs", options.pollIntervalMs ?? 1_000, 1, 3_600_000);
    this.#leaseMs = whole("leaseMs", options.leaseMs ?? 30_000, 1_000, 3_600_000);
    this.#onError = options.onError ?? ((error, row) => console.error(row?.refused ? `Systole refused the job in outbox row ${row.id}:` : `The outbox relay will try again${row ? ` with row ${row.id} in a minute` : ""}:`, error));
  }

  /** Returns at once. */
  start(): this {
    if (this.#stopping.signal.aborted) throw new Error("A stopped relay can't start again. Make a new one.");
    this.#loop ??= this.#work();
    return this;
  }

  /**
   * Resolves when the batch that is on its way is done, or after `timeoutMs` (default 25 s). The rest
   * stays in the table.
   */
  async stop(options: { timeoutMs?: number } = {}): Promise<void> {
    this.#stopping.abort();
    this.#endSleep();
    const done = new AbortController();
    const timeout = delay(options.timeoutMs ?? 25_000, done.signal).then(() => {
      if (!done.signal.aborted) this.#report(new Error("The outbox relay did not stop in time. Its last batch is sent again when the lease ends."));
    });
    await Promise.race([this.#loop, timeout]);
    done.abort();
  }

  /** Looks for jobs now instead of at the next poll. Call it after a commit, or on a notification. */
  wake(): void {
    this.#woken = true;
    this.#endSleep();
  }

  async #work(): Promise<void> {
    const { signal } = this.#stopping;
    let size = this.#batchSize;
    let failures = 0;
    while (!signal.aborted) {
      this.#woken = false;
      try {
        const rows = await this.#claim(size);
        if (rows.length > 0) await this.#deliver(rows);
        failures = 0;
        size = Math.min(size * 2, this.#batchSize);
        if (rows.length === 0) await this.#sleep();
      } catch (error) {
        this.#report(error);
        // Try with one job until it works again, so that an outage costs Postgres little.
        size = 1;
        await delay(backoff(failures++, 250, 10_000), signal);
      }
    }
  }

  async #sleep(): Promise<void> {
    if (this.#woken || this.#stopping.signal.aborted) return;
    const awake = new AbortController();
    this.#endSleep = () => awake.abort();
    await delay(this.#pollMs, awake.signal);
  }

  /**
   * Takes the oldest jobs nobody else has. They come back by themselves if this process dies.
   * `ready_at` is the end of the lease then, and null in a refused row. One comparison covers both,
   * because Postgres expects few rows from `IS NULL` until it has analyzed the table, and would then
   * read and sort all of them for every batch.
   */
  async #claim(limit: number): Promise<Row[]> {
    const rows = await this.#rows(
      `WITH waiting AS (
  SELECT id, octet_length(job) AS bytes FROM ${this.#table}
  WHERE ready_at <= now()
  ORDER BY id LIMIT $1::text::int FOR UPDATE SKIP LOCKED
), sized AS (
  SELECT id, sum(bytes) OVER (ORDER BY id) - bytes AS before FROM waiting
)
UPDATE ${this.#table} SET ready_at = now() + $2::text::bigint * interval '1 millisecond'
WHERE id = ANY(ARRAY(SELECT id FROM sized WHERE before < ${MAX_BATCH_BYTES}))
RETURNING id::text AS id, job, unique_key AS key, unique_for_ms::text AS keep,
  CASE WHEN due_at IS NULL THEN '' ELSE greatest(0, ceil(extract(epoch FROM due_at - clock_timestamp()) * 1000))::bigint::text END AS wait`,
      [String(limit), String(this.#leaseMs)],
    );
    // `RETURNING` has no order of its own.
    return rows.sort((a, b) => (BigInt(a.id) < BigInt(b.id) ? -1 : 1));
  }

  async #deliver(rows: Row[]): Promise<void> {
    const outcomes = await Promise.all(rows.map((row) => this.#send(row)));
    const sent: string[] = [];
    const back: string[] = [];
    const refused: { row: Row; error: unknown }[] = [];
    let failure: { error: unknown } | undefined;
    rows.forEach((row, i) => {
      const outcome = outcomes[i]!;
      if (outcome === "sent") sent.push(row.id);
      else if ("refused" in outcome) refused.push({ row, error: outcome.refused });
      else {
        back.push(row.id);
        failure ??= { error: outcome.failed };
      }
    });
    if (sent.length > 0) await this.#run(`DELETE FROM ${this.#table} WHERE id = ANY($1::text::bigint[])`, [`{${sent}}`]);
    if (refused.length > 0) {
      await this.#run(
        `UPDATE ${this.#table} AS o SET ready_at = NULL, error = r.error
FROM json_to_recordset($1::text::json) AS r(id bigint, error text) WHERE o.id = r.id`,
        [encode(refused.map(({ row, error }) => ({ id: row.id, error: plain(error) })))],
      );
      for (const { row: { id, job }, error } of refused) this.#report(error, { id, job, refused: true });
    }
    const [only] = rows;
    if (failure && only && rows.length === 1 && isTurnedAway(failure.error)) {
      // It was alone, so this may be about the job itself. The ones behind it must not wait for that.
      await this.#run(`UPDATE ${this.#table} SET ready_at = now() + ${HOLD_MS} * interval '1 millisecond' WHERE id = $1::text::bigint`, [only.id]);
      this.#report(failure.error, { id: only.id, job: only.job, refused: false });
      return;
    }
    if (back.length > 0) await this.#run(`UPDATE ${this.#table} SET ready_at = now() WHERE id = ANY($1::text::bigint[])`, [`{${back}}`]);
    if (failure) throw failure.error;
  }

  async #send(row: Row): Promise<Outcome> {
    let body: string;
    try {
      const job = decode(row.job);
      if (typeof job !== "object" || job === null || Array.isArray(job)) throw new TypeError("The job is not a JSON object");
      body = requestBody(row.job, row.key, row.keep, row.wait);
      checkSize("job", body, MAX_JOB_BYTES);
    } catch (error) {
      return { refused: error };
    }
    try {
      await this.#enqueuer.add(body);
      return "sent";
    } catch (error) {
      return isBadRequest(error) ? { refused: error } : { failed: error };
    }
  }

  async #rows(sql: string, params: string[]): Promise<Row[]> {
    const answer = await this.#run(sql, params);
    const rows: unknown = Array.isArray(answer) ? answer : typeof answer === "object" && answer !== null && "rows" in answer ? answer.rows : undefined;
    if (!Array.isArray(rows)) throw new TypeError("`run` must answer with the rows, or with an object that has them in `rows`");
    return rows.map(({ id, job, key, keep, wait }: Row) => ({ id, job, key, keep, wait }));
  }

  #report(error: unknown, row?: OutboxRow): void {
    try {
      this.#onError(error, row);
    } catch {
      // A broken logger must not stop the relay.
    }
  }
}

/**
 * Whether something in front of Systole, such as a firewall, answered that it doesn't want this
 * request. Not for a wrong token, too many requests or an outage: those are not about one job.
 */
function isTurnedAway(error: unknown): boolean {
  const status = error instanceof SystoleError ? (error.status ?? 0) : 0;
  return status >= 400 && status < 500 && ![401, 408, 429].includes(status);
}

/** An error's text without what Postgres can't store. */
function plain(error: unknown): string {
  const text = error instanceof Error ? error.message : String(error);
  return text.slice(0, 2_000).replace(/[\0\ud800-\udfff]/gu, "\ufffd");
}
