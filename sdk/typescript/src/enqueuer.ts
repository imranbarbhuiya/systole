import { hasCode, isBadRequest, SystoleError } from "./errors.ts";
import type { Transport } from "./http.ts";
import { byteLength } from "./json.ts";
import { readEnqueuedList, readEnqueuedRaw, type Enqueued } from "./wire.ts";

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
      const len = items.length;
      if (len === 1) {
        const only = items[0]!;
        only.resolve(readEnqueuedRaw(await this.#call("/v1/jobs", only.job)));
        return;
      }
      let body = `{"jobs":[${items[0]!.job}`;
      for (let i = 1; i < len; i++) body += `,${items[i]!.job}`;
      body += "]}";
      const jobs = readEnqueuedList(await this.#call("/v1/jobs/batch", body));
      for (let i = 0; i < len; i++) {
        const job = jobs[i];
        if (job) items[i]!.resolve(job);
        else items[i]!.reject(new SystoleError("unexpected_response", "The server skipped a job"));
      }
    } catch (error) {
      // `conflict`: too many jobs wait for one that is in some `after`. `forbidden`: token can't add to one queue.
      if (items.length > 1 && (isBadRequest(error) || hasCode(error, "conflict") || hasCode(error, "forbidden"))) {
        // The server added none of them. Halve until the bad one is alone with its error.
        const half = items.length >> 1;
        await this.#send(items.slice(0, half));
        await this.#send(items.slice(half));
        return;
      }
      for (let i = 0; i < items.length; i++) items[i]!.reject(error);
    }
  }

  #call(path: string, body: string) {
    return this.#transport.call({ method: "POST", path, body, repeatable: this.#repeatable });
  }

  #take(): Item[] {
    const queue = this.#queue;
    const len = queue.length;
    let bytes = 0;
    let count = 0;
    for (; count < len; count++) {
      bytes += queue[count]!.bytes;
      if (count === MAX_ITEMS || (count > 0 && bytes > MAX_BYTES)) break;
    }
    if (count === len) {
      this.#queue = [];
      return queue;
    }
    return queue.splice(0, count);
  }
}
