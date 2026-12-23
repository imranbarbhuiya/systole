import type { Transport } from "./http.ts";
import { encode, segment, type Json } from "./json.ts";
import type { ApiErrorCode } from "./errors.ts";
import { Fields, readClaimed, readCompletion, type Claimed } from "./wire.ts";

export interface Completion {
  id: string;
  lease: string;
  /** JSON text. */
  result: string | undefined;
}

/**
 * The calls only a worker makes. All but `claim` are safe to repeat, because the server refuses a
 * lease that is no longer current. They repeat until `signal` says that the lease has ended.
 */
export class LeaseApi {
  readonly #transport: Transport;

  constructor(transport: Transport) {
    this.#transport = transport;
  }

  async claim(queues: readonly string[], limit: number, worker: string, leaseMs: number): Promise<Claimed[]> {
    const answer = await this.#transport.call({
      method: "POST",
      path: "/v1/claim",
      body: encode({ queues, limit, worker, lease_ms: leaseMs }),
      // If the answer got lost, the jobs in it are leased until the lease ends. More would be too.
      repeatable: false,
      retries: 0,
      timeoutMs: Math.min(leaseMs, 10_000),
    });
    return new Fields(answer).list("jobs", readClaimed);
  }

  /** One answer per item, in order. `null` is success. The caller repeats it. */
  async complete(items: readonly Completion[], timeoutMs: number): Promise<({ code: ApiErrorCode; message: string } | null)[]> {
    const jobs = items.map(({ id, lease, result }) => `{"id":${encode(id)},"lease":${encode(lease)}${result === undefined ? "" : `,"result":${result}`}}`);
    const answer = await this.#transport.call({
      method: "POST",
      path: "/v1/complete",
      body: `{"jobs":[${jobs.join(",")}]}`,
      repeatable: true,
      retries: 0,
      timeoutMs,
    });
    return new Fields(answer).list("results", readCompletion);
  }

  async fail(lease: string, id: string, failure: { error: string; retry?: boolean; retryInMs?: number | undefined }, signal: AbortSignal): Promise<void> {
    const body = encode({ lease, error: failure.error, retry: failure.retry, retry_in_ms: failure.retryInMs });
    await this.#repeat(`/v1/jobs/${segment("job id", id)}/fail`, body, signal);
  }

  async heartbeat(
    lease: string,
    id: string,
    leaseMs: number,
    options: { signal: AbortSignal; progress?: number; timeoutMs?: number },
  ): Promise<{ cancelled: boolean }> {
    const answer = await this.#transport.call({
      method: "POST",
      path: `/v1/jobs/${segment("job id", id)}/heartbeat`,
      body: encode({ lease, lease_ms: leaseMs, progress: options.progress }),
      repeatable: true,
      retries: 0,
      signal: options.signal,
      ...(options.timeoutMs === undefined ? {} : { timeoutMs: options.timeoutMs }),
    });
    return { cancelled: new Fields(answer).boolean("cancelled") };
  }

  async saveStep(lease: string, id: string, key: string, result: string, signal: AbortSignal): Promise<Json> {
    const answer = await this.#transport.call({
      method: "PUT",
      path: `/v1/jobs/${segment("job id", id)}/steps/${segment("step key", key)}`,
      body: `{"lease":${encode(lease)},"result":${result}}`,
      repeatable: true,
      retries: Infinity,
      signal,
    });
    return new Fields(answer).json("result");
  }

  async wait(lease: string, id: string, name: string | undefined, timeoutMs: number, signal: AbortSignal): Promise<void> {
    await this.#repeat(`/v1/jobs/${segment("job id", id)}/wait`, encode({ lease, signal: name, timeout_ms: timeoutMs }), signal);
  }

  async #repeat(path: string, body: string, signal: AbortSignal): Promise<void> {
    await this.#transport.call({ method: "POST", path, body, repeatable: true, retries: Infinity, signal });
  }
}
