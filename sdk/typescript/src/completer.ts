import { hasCode, isBadRequest, SystoleError, worthRepeating } from "./errors.ts";
import { byteLength } from "./json.ts";
import type { LeaseApi } from "./lease-api.ts";
import { Run } from "./run.ts";
import { backoff, delay } from "./time.ts";
import type { Claimed } from "./wire.ts";

const MAX_ITEMS = 1_000;
/** Half of what the server takes. */
const MAX_BYTES = 8 * 1024 * 1024;

export interface Refill {
  queues: readonly string[];
  worker: string;
  receive: (jobs: Claimed[] | undefined, error?: unknown) => void;
}

/**
 * Sends results in batches without ever waiting to fill one: whatever finishes while a request is
 * out goes with the next. Stores pending state directly on `Run` to avoid per-job wrapper or
 * closure allocations.
 */
export class Completer {
  readonly #api: LeaseApi;
  readonly #refill: (count: number) => Refill | undefined;
  readonly #onFastDone: (run: Run, error?: unknown) => void;
  readonly #onSettled: () => void;
  #supported = true;
  readonly #timeoutMs: number;
  #queue: Run[] = [];
  #sending = false;
  #failures = 0;

  constructor(
    api: LeaseApi,
    timeoutMs: number,
    refill: (count: number) => Refill | undefined,
    onFastDone: (run: Run, error?: unknown) => void,
    onSettled: () => void,
  ) {
    this.#refill = refill;
    this.#onFastDone = onFastDone;
    this.#onSettled = onSettled;
    this.#api = api;
    this.#timeoutMs = timeoutMs;
  }

  /**
   * Queues `run` for batched completion. When `onDone` is omitted, calls the worker's shared
   * `#onFastDone` callback — zero Promise, Item, or closure allocation on the hot path.
   */
  complete(run: Run, result: string | undefined, onDone?: (error?: unknown) => void): void {
    const bytes = result === undefined ? 200 : byteLength(result) + 200;
    Run.prepareComplete(run, result, bytes, onDone);
    this.#queue.push(run);
    if (!this.#sending) {
      this.#sending = true;
      // Handlers that finish in the same turn share the first request.
      queueMicrotask(() => void this.#send());
    }
  }

  #notify(run: Run, error?: unknown): void {
    const custom = Run.takeOnComplete(run);
    if (custom) custom(error);
    else this.#onFastDone(run, error);
  }

  async #send(): Promise<void> {
    for (;;) {
      const batch = this.#take();
      if (batch.length === 0) break;
      await this.#deliver(batch);
    }
    this.#sending = false;
  }

  async #sendOnce(
    batch: Run[],
  ): Promise<{ results: ({ code: import("./errors.ts").ApiErrorCode; message: string } | null)[]; next: Refill | undefined; refill: Claimed[] | undefined; refillError?: unknown }> {
    let anyUnsure = false;
    for (let i = 0; i < batch.length; i++) {
      if (Run.unsure(batch[i]!)) {
        anyUnsure = true;
        break;
      }
    }
    const next = this.#supported && !anyUnsure ? this.#refill(batch.length) : undefined;
    if (next) {
      try {
        const { results, refill, refillError } = await this.#api.complete(batch, this.#timeoutMs, { queues: next.queues, worker: next.worker });
        return { results, next, refill, refillError };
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

  async #deliver(batch: Run[]): Promise<void> {
    let sent: { results: ({ code: import("./errors.ts").ApiErrorCode; message: string } | null)[]; next: Refill | undefined; refill: Claimed[] | undefined; refillError?: unknown };
    try {
      sent = await this.#sendOnce(batch);
    } catch (error) {
      if (worthRepeating(error)) {
        const retry: Run[] = [];
        for (let i = 0; i < batch.length; i++) {
          const run = batch[i]!;
          if (error.outcomeUnknown) Run.markUnsure(run);
          if (Run.leaseAborted(run)) this.#notify(run, Run.leaseReason(run));
          else retry.push(run);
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
        for (let i = 0; i < batch.length; i++) this.#notify(batch[i]!, error);
        this.#onSettled();
      }
      return;
    }
    this.#failures = 0;
    const { results, next, refill, refillError } = sent;
    for (let i = 0; i < batch.length; i++) {
      const run = batch[i]!;
      const refusal = results[i];
      // After a lost answer, a refusal within the lease means that the first request got through.
      if (refusal === null || (refusal?.code === "lease_lost" && Run.unsure(run) && !Run.leaseAborted(run))) {
        this.#notify(run);
      } else if (refusal === undefined) {
        this.#notify(run, new SystoleError("unexpected_response", "The server skipped a result"));
      } else {
        this.#notify(run, new SystoleError(refusal.code, `The result was refused: ${refusal.message}`));
      }
    }
    // Deliver replacements right after the completed slots are freed and before waking the claim loop or drain waiters.
    if (next) next.receive(refill, refillError);
    this.#onSettled();
  }

  #take(): Run[] {
    const queue = this.#queue;
    const len = queue.length;
    if (len === 0) return queue;
    let bytes = 0;
    let count = 0;
    for (; count < len; count++) {
      bytes += Run.resultBytes(queue[count]!);
      if (count === MAX_ITEMS || (count > 0 && bytes > MAX_BYTES)) break;
    }
    if (count === len) {
      this.#queue = [];
      return queue;
    }
    return queue.splice(0, count);
  }
}
