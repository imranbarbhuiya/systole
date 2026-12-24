import { isBadRequest, SystoleError, worthRepeating } from "./errors.ts";
import { byteLength } from "./json.ts";
import type { Completion, LeaseApi } from "./lease-api.ts";
import { backoff, delay, soon } from "./time.ts";

const MAX_ITEMS = 1_000;
/** Half of what the server takes. */
const MAX_BYTES = 8 * 1024 * 1024;

interface Item extends Completion {
  bytes: number;
  /** An earlier request with this result got no answer. */
  unsure: boolean;
  signal: AbortSignal;
  resolve: () => void;
  reject: (error: unknown) => void;
}

/**
 * Sends results in batches without ever waiting to fill one: whatever finishes while a request is
 * out goes with the next.
 */
export class Completer {
  readonly #api: LeaseApi;
  readonly #timeoutMs: number;
  #queue: Item[] = [];
  #sending = false;
  #failures = 0;

  constructor(api: LeaseApi, timeoutMs: number) {
    this.#api = api;
    this.#timeoutMs = timeoutMs;
  }

  /**
   * Resolves once the server has saved the result. Rejects with the signal's reason if a try gets no
   * answer and the lease has ended. The server gets every result at least once, because it may keep
   * a job for longer than we count on.
   */
  complete(completion: Completion, signal: AbortSignal): Promise<void> {
    return new Promise((resolve, reject) => {
      const bytes = byteLength(completion.result ?? "") + 200;
      this.#queue.push({ ...completion, bytes, unsure: false, signal, resolve, reject });
      if (!this.#sending) {
        this.#sending = true;
        // Handlers that finish in the same turn share the first request.
        soon(() => void this.#send());
      }
    });
  }

  async #send(): Promise<void> {
    for (;;) {
      const batch = this.#take();
      if (batch.length === 0) break;
      await this.#deliver(batch);
    }
    this.#sending = false;
  }

  async #deliver(batch: Item[]): Promise<void> {
    try {
      const results = await this.#api.complete(batch, this.#timeoutMs);
      this.#failures = 0;
      batch.forEach((item, i) => {
        const refusal = results[i];
        // After a lost answer, a refusal within the lease means that the first request got through.
        if (refusal === null || (refusal?.code === "lease_lost" && item.unsure && !item.signal.aborted)) item.resolve();
        else if (refusal === undefined) item.reject(new SystoleError("unexpected_response", "The server skipped a result"));
        else item.reject(new SystoleError(refusal.code, `The result was refused: ${refusal.message}`));
      });
    } catch (error) {
      if (worthRepeating(error)) {
        for (const item of batch) {
          item.unsure ||= error.outcomeUnknown;
          if (item.signal.aborted) item.reject(item.signal.reason);
        }
        this.#queue.unshift(...batch.filter((item) => !item.signal.aborted)); // Fencing makes the repeat safe.
        await delay(backoff(this.#failures++, 100, 2_000));
      } else if (batch.length > 1 && isBadRequest(error)) {
        // One bad result makes the server refuse them all, so find it by halves.
        const half = batch.length >> 1;
        await this.#deliver(batch.slice(0, half));
        await this.#deliver(batch.slice(half));
      } else {
        for (const item of batch) item.reject(error);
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
