import { SystoleError } from "./errors.ts";
import type { Transport } from "./http.ts";
import { byteLength } from "./json.ts";
import { Fields, readEnqueued, type Enqueued } from "./wire.ts";

const MAX_ITEMS = 1_000;
/** Half of what the server takes. */
const MAX_BYTES = 8 * 1024 * 1024;
/** Several, so that a slow answer doesn't hold up every other job. */
const MAX_REQUESTS = 4;

interface Item {
  /** JSON text. */
  job: string;
  bytes: number;
  resolve: (answer: Enqueued) => void;
  reject: (error: unknown) => void;
}

/** Whether the jobs themselves are at fault. A proxy in front of the server may have a size limit of its own. */
export function isRefusal(error: unknown): error is SystoleError {
  return error instanceof SystoleError && (error.code === "invalid" || error.code === "too_large" || error.status === 413);
}

/**
 * Sends jobs that are added at the same time together, without ever waiting to fill a request. A
 * request costs far more than a job, for the server's disk and for Node.
 */
export class Enqueuer {
  readonly #transport: Transport;
  readonly #repeatable: boolean;
  #queue: Item[] = [];
  #requests = 0;
  #scheduled = false;

  /** `repeatable` if every job has a unique key, so that a lost answer can't add it twice. */
  constructor(transport: Transport, repeatable: boolean) {
    this.#transport = transport;
    this.#repeatable = repeatable;
  }

  add(job: string): Promise<Enqueued> {
    return new Promise((resolve, reject) => {
      this.#queue.push({ job, bytes: byteLength(job) + 1, resolve, reject });
      if (this.#scheduled) return;
      this.#scheduled = true;
      // Jobs added in the same turn share the first request.
      queueMicrotask(() => {
        this.#scheduled = false;
        this.#start();
      });
    });
  }

  #start(): void {
    while (this.#queue.length > 0 && this.#requests < MAX_REQUESTS) {
      this.#requests++;
      void this.#send(this.#take()).finally(() => {
        this.#requests--;
        this.#start();
      });
    }
  }

  async #send(items: Item[]): Promise<void> {
    try {
      const [only] = items;
      if (items.length === 1 && only) {
        only.resolve(readEnqueued(new Fields(await this.#call("/v1/jobs", only.job))));
        return;
      }
      const answer = await this.#call("/v1/jobs/batch", `{"jobs":[${items.map((item) => item.job).join(",")}]}`);
      const jobs = new Fields(answer).list("jobs", readEnqueued);
      items.forEach((item, i) => {
        const job = jobs[i];
        if (job) item.resolve(job);
        else item.reject(new SystoleError("unexpected_response", "The server skipped a job"));
      });
    } catch (error) {
      if (items.length > 1 && isRefusal(error)) {
        // The server added none of them. Halve until the bad one is alone with its error.
        const half = items.length >> 1;
        await this.#send(items.slice(0, half));
        await this.#send(items.slice(half));
        return;
      }
      for (const item of items) item.reject(error);
    }
  }

  #call(path: string, body: string) {
    return this.#transport.call({ method: "POST", path, body, repeatable: this.#repeatable });
  }

  #take(): Item[] {
    let bytes = 0;
    let count = 0;
    for (const item of this.#queue) {
      bytes += item.bytes;
      if (count === MAX_ITEMS || (count > 0 && bytes > MAX_BYTES)) break;
      count++;
    }
    return this.#queue.splice(0, count);
  }
}
