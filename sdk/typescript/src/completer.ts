import { hasCode, isBadRequest, SystoleError, worthRepeating } from "./errors.ts";
import { byteLength } from "./json.ts";
import type { Completion, LeaseApi } from "./lease-api.ts";
import type { Run } from "./run.ts";
import { backoff, delay } from "./time.ts";
import type { Claimed } from "./wire.ts";

const MAX_ITEMS = 1_000;
/** Half of what the server takes. */
const MAX_BYTES = 8 * 1024 * 1024;

export interface Refill {
  queues: readonly string[];
  worker: string;
  receive: (jobs: Claimed[] | undefined) => void;
}

interface Item extends Completion {
  bytes: number;
  /** An earlier request with this result got no answer. */
  unsure: boolean;
  run: Run;
  onDone: (error?: unknown) => void;
}

/**
 * Sends results in batches without ever waiting to fill one: whatever finishes while a request is
 * out goes with the next.
 */
export class Completer {
  readonly #api: LeaseApi;
  readonly #refill: (count: number) => Refill | undefined;
  readonly #onSettled: () => void;
  #supported = true;
  readonly #timeoutMs: number;
  #queue: Item[] = [];
  #sending = false;
  #failures = 0;

  constructor(api: LeaseApi, timeoutMs: number, refill: (count: number) => Refill | undefined, onSettled: () => void) {
    this.#refill = refill;
    this.#onSettled = onSettled;
    this.#api = api;
    this.#timeoutMs = timeoutMs;
  }

  /**
   * Calls `onDone` once the server has saved the result, or with an error if refused or if a try
   * gets no answer and the lease has ended. Zero Promise allocation on the hot path.
   */
  complete(run: Run, result: string | undefined, onDone: (error?: unknown) => void): void {
    const bytes = result === undefined ? 200 : byteLength(result) + 200;
    this.#queue.push({ id: run.id, lease: run.lease, result, bytes, unsure: false, run, onDone });
    if (!this.#sending) {
      this.#sending = true;
      // Handlers that finish in the same turn share the first request.
      queueMicrotask(() => void this.#send());
    }
  }

  async #send(): Promise<void> {
    for (;;) {
      const batch = this.#take();
      if (batch.length === 0) break;
      await this.#deliver(batch);
    }
    this.#sending = false;
  }

  async #sendOnce(batch: Item[]): Promise<{ results: ({ code: import("./errors.ts").ApiErrorCode; message: string } | null)[]; next: Refill | undefined; refill: Claimed[] | undefined }> {
    const next = this.#supported && !batch.some((item) => item.unsure) ? this.#refill(batch.length) : undefined;
    if (next) {
      try {
        const { results, refill } = await this.#api.complete(batch, this.#timeoutMs, { queues: next.queues, worker: next.worker });
        return { results, next, refill };
      } catch (error) {
        next.receive(undefined);
        // Older servers refuse unknown fields. The token may also have lost a queue,
        // or the extra field may put this request over a proxy's limit.
        if (!isBadRequest(error) && !hasCode(error, "forbidden")) throw error;
        if (hasCode(error, "invalid")) this.#supported = false;
      }
    }
    return { results: (await this.#api.complete(batch, this.#timeoutMs)).results, next: undefined, refill: undefined };
  }

  async #deliver(batch: Item[]): Promise<void> {
    try {
      const { results, next, refill } = await this.#sendOnce(batch);
      this.#failures = 0;
      for (let i = 0; i < batch.length; i++) {
        const item = batch[i]!;
        const refusal = results[i];
        // After a lost answer, a refusal within the lease means that the first request got through.
        if (refusal === null || (refusal?.code === "lease_lost" && item.unsure && !item.run.leaseAborted)) {
          item.onDone();
        } else if (refusal === undefined) {
          item.onDone(new SystoleError("unexpected_response", "The server skipped a result"));
        } else {
          item.onDone(new SystoleError(refusal.code, `The result was refused: ${refusal.message}`));
        }
      }
      // Deliver replacements right after the completed slots are freed and before waking the claim loop or drain waiters.
      if (next) next.receive(refill);
      this.#onSettled();
    } catch (error) {
      if (worthRepeating(error)) {
        const retry: Item[] = [];
        for (const item of batch) {
          item.unsure ||= error.outcomeUnknown;
          if (item.run.leaseAborted) item.onDone(item.run.leaseReason);
          else retry.push(item);
        }
        if (retry.length < batch.length) this.#onSettled();
        if (retry.length > 0) this.#queue.unshift(...retry); // Fencing makes the repeat safe.
        await delay(backoff(this.#failures++, 100, 2_000));
      } else if (batch.length > 1 && isBadRequest(error)) {
        // One bad result makes the server refuse them all, so find it by halves.
        const half = batch.length >> 1;
        await this.#deliver(batch.slice(0, half));
        await this.#deliver(batch.slice(half));
      } else {
        for (const item of batch) item.onDone(error);
        this.#onSettled();
      }
    }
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
