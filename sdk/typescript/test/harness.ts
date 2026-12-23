import { randomUUID } from "node:crypto";
import { after, type TestContext } from "node:test";
import { setTimeout as sleep } from "node:timers/promises";
import { Systole, Worker, type Fetch, type JobDetail, type JobDefinitions, type UntypedJobs, type WorkerOptions } from "../src/index.ts";
import { startFakeServer } from "./fake-server.ts";

const realUrl = process.env["SYSTOLE_TEST_URL"];
export const token = realUrl ? process.env["SYSTOLE_TEST_TOKEN"] : "test-token";
const fake = realUrl ? undefined : await startFakeServer("test-token");
export const url = realUrl ?? fake!.url;
after(() => fake?.close());

export interface Sent {
  method: string;
  path: string;
  body: string;
}

/** Faults happen in the client's network, so they work the same against any server. */
export class Network {
  readonly sent: Sent[] = [];
  readonly #streams = new Set<AbortController>();
  /** `lost`: never arrives. `unanswered`: takes effect, but the answer is lost. */
  fault: (request: Sent) => "lost" | "unanswered" | Promise<void> | undefined = () => undefined;

  readonly fetch: Fetch = async (address, init) => {
    const { pathname, search } = new URL(address);
    const request = { method: init.method ?? "GET", path: pathname + search, body: typeof init.body === "string" ? init.body : "" };
    this.sent.push(request);
    const fault = this.fault(request);
    if (fault === "lost") throw new TypeError("fetch failed");
    if (request.path.startsWith("/v1/events")) {
      const cut = new AbortController();
      this.#streams.add(cut);
      return fetch(address, { ...init, signal: AbortSignal.any([cut.signal, ...(init.signal ? [init.signal] : [])]) });
    }
    const response = await fetch(address, init);
    if (fault === "unanswered") {
      await response.text();
      throw new TypeError("fetch failed");
    }
    await fault; // A slow answer.
    return response;
  };

  cutStreams(): void {
    for (const stream of this.#streams) stream.abort(new TypeError("terminated"));
    this.#streams.clear();
  }

  count(part: string): number {
    return this.sent.filter((request) => request.path.includes(part)).length;
  }
}

export function newQueue(): string {
  return `test-${randomUUID()}`;
}

export function connect(network = new Network()): Systole {
  return new Systole({ url, token, fetch: network.fetch });
}

export interface Reported {
  error: unknown;
  id: string | undefined;
}

/** A started worker that the test stops at its end. */
export function work<Jobs extends JobDefinitions = UntypedJobs>(
  t: TestContext,
  client: Systole<Jobs>,
  options: WorkerOptions<Jobs>,
): { worker: Worker<Jobs>; errors: Reported[] } {
  const errors: Reported[] = [];
  const worker = new Worker(client, { onError: (error, job) => errors.push({ error, id: job?.id }), ...options });
  worker.start();
  t.after(() => worker.stop({ timeoutMs: 0 }));
  return { worker, errors };
}

export async function until(what: string, check: () => boolean | Promise<boolean>, ms = 8_000): Promise<void> {
  for (const end = Date.now() + ms; Date.now() < end; await sleep(10)) if (await check()) return;
  throw new Error(`Timed out: ${what}`);
}

export async function finished(client: Pick<Systole, "jobs">, id: string): Promise<JobDetail> {
  let job: JobDetail | null = null;
  await until(`job ${id} finishes`, async () => {
    job = await client.jobs.get(id);
    return job !== null && ["completed", "failed", "cancelled"].includes(job.state);
  });
  return job!;
}

export { sleep };
