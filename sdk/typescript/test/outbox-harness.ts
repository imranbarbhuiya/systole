import { spawn, type ChildProcess } from "node:child_process";
import { randomUUID } from "node:crypto";
import { once } from "node:events";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join, resolve } from "node:path";
import { createInterface, type Interface } from "node:readline";
import { after, type TestContext } from "node:test";
import { Pool } from "pg";
import { Systole, type JobSummary } from "../src/index.ts";
import { Outbox, type OutboxOptions, type OutboxRow, type RelayOptions, type RunSql } from "../src/outbox.ts";
import { until, type Network } from "./harness.ts";

export const database = process.env["SYSTOLE_TEST_POSTGRES"] ?? "";
const binary = process.env["SYSTOLE_TEST_SERVER"] ?? "";

/** Options for tests that need the real things. */
export const real = {
  skip:
    database === "" || binary === ""
      ? "needs SYSTOLE_TEST_POSTGRES, the address of a Postgres database, and SYSTOLE_TEST_SERVER, the path of the systole program"
      : false,
  timeout: 60_000,
};

export const pool = new Pool({ connectionString: database, max: 4 });
export const onPool: RunSql = (sql, params) => pool.query(sql, params);
after(() => pool.end());

/** A real server that can die and come back on the same port with the same data. */
export class Server {
  url = "";
  #dir = "";
  #child: ChildProcess | undefined;

  async start(): Promise<this> {
    this.#dir ||= await mkdtemp(join(tmpdir(), "systole-outbox-"));
    const child = spawn(resolve(binary), ["serve", "--addr", this.url === "" ? "127.0.0.1:0" : new URL(this.url).host, "--workers", "2"], {
      cwd: this.#dir,
      env: { ...process.env, SYSTOLE_TOKEN: "" },
      stdio: ["ignore", "ignore", "pipe"],
    });
    this.#child = child;
    for await (const line of createInterface({ input: child.stderr! })) {
      const address = /^Listening on (\S+)$/.exec(line)?.[1];
      if (address === undefined) continue;
      this.url = address;
      child.stderr!.resume();
      return this;
    }
    throw new Error("The server did not start");
  }

  async kill(): Promise<void> {
    if (!this.#child || this.#child.exitCode !== null || this.#child.signalCode !== null) return;
    const gone = once(this.#child, "exit");
    this.#child.kill("SIGKILL");
    await gone;
  }

  async remove(): Promise<void> {
    await this.kill();
    if (this.#dir !== "") await rm(this.#dir, { recursive: true });
  }

  client(network?: Network): Systole {
    return new Systole({ url: this.url, token: "", retries: 0, ...(network && { fetch: network.fetch }) });
  }
}

/** One server for all tests of a file. */
export const shared = new Server();
if (!real.skip) await shared.start();
after(() => shared.remove());

/** An outbox with a table of its own, dropped when the test ends. */
export async function newOutbox(t: TestContext, client: Systole = shared.client(), options: OutboxOptions = {}): Promise<{ outbox: Outbox; table: string }> {
  const table = `outbox_${randomUUID().replaceAll("-", "")}`;
  const outbox = new Outbox(client, { table, ...options });
  await outbox.createTable(onPool);
  t.after(() => pool.query(`DROP TABLE ${table}`));
  return { outbox, table };
}

export interface Problem {
  error: unknown;
  row: OutboxRow | undefined;
}

/** A started relay that the test stops at its end. */
export function relay(t: TestContext, outbox: Outbox, options: Partial<RelayOptions> = {}) {
  const problems: Problem[] = [];
  const started = outbox.relay({ run: onPool, pollIntervalMs: 50, onError: (error, row) => problems.push({ error, row }), ...options }).start();
  t.after(() => started.stop());
  return { relay: started, problems };
}

/** Adds `count` jobs named `0`, `1`, ... in one statement, as `add` would one by one. */
export async function fill(table: string, queue: string, count: number, from = 0): Promise<void> {
  await pool.query(
    `INSERT INTO ${table} (job, unique_key, unique_for_ms)
     SELECT json_build_object('queue', $1::text, 'name', n::text, 'payload', repeat('x', 100))::text, 'outbox:' || gen_random_uuid(), 86400000
     FROM generate_series($2::int, $3::int) AS n ORDER BY n`,
    [queue, from, from + count - 1],
  );
}

export async function rows(table: string): Promise<{ id: string; ready_at: Date | null; error: string | null }[]> {
  return (await pool.query(`SELECT * FROM ${table} ORDER BY id`)).rows;
}

export async function empty(table: string, ms = 30_000): Promise<void> {
  await until("the outbox is empty", async () => (await rows(table)).length === 0, ms);
}

/** Every job of a queue, oldest first. */
export async function jobsIn(client: Systole, queue: string): Promise<JobSummary[]> {
  const jobs: JobSummary[] = [];
  for (;;) {
    const page = await client.jobs.list({ queue, limit: 200, before: jobs.at(-1)?.id });
    jobs.push(...page);
    if (page.length < 200) return jobs.reverse();
  }
}

export async function namesIn(client: Systole, queue: string): Promise<string[]> {
  return (await jobsIn(client, queue)).map((job) => job.name);
}

export const numbers = (count: number, from = 0) => Array.from({ length: count }, (_, i) => String(from + i));
export const sorted = (names: string[]) => names.toSorted((a, b) => Number(a) - Number(b));

/** A relay in a process of its own, from outbox-child.ts. It says where it hangs, and waits there to be killed. */
export class RelayProcess {
  readonly child: ChildProcess;
  readonly #lines: Interface;
  readonly #seen: string[] = [];

  constructor(t: TestContext, table: string, options: { hangAt?: string; batchSize?: number } = {}) {
    this.child = spawn(process.execPath, [join(import.meta.dirname, "outbox-child.ts"), JSON.stringify({ table, url: shared.url, ...options })], {
      stdio: ["ignore", "pipe", "inherit"],
    });
    this.#lines = createInterface({ input: this.child.stdout! });
    this.#lines.on("line", (line) => this.#seen.push(line));
    t.after(() => this.end("SIGKILL"));
  }

  async says(start: string): Promise<string> {
    await until(`the relay says ${start}`, () => this.#seen.some((line) => line.startsWith(start)), 20_000);
    return this.#seen.find((line) => line.startsWith(start))!;
  }

  async end(signal: NodeJS.Signals): Promise<void> {
    if (this.child.exitCode !== null || this.child.signalCode !== null) return;
    const gone = once(this.child, "exit");
    this.child.kill(signal);
    await gone;
  }
}
