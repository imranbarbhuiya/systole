import type { Transport } from "./http.ts";
import { encode, segment, type Json } from "./json.ts";
import { hasCode, SystoleError } from "./errors.ts";
import { Run } from "./run.ts";
import { Fields, readClaimedList, readCompleteResponse, type Claimed } from "./wire.ts";

export interface Completion {
  id: string;
  lease: string;
  /** JSON text. */
  result: string | undefined;
}

function isSimpleId(value: string): boolean {
  const len = value.length;
  for (let i = 0; i < len; i++) {
    const c = value.charCodeAt(i);
    if ((c < 48 || c > 57) && c !== 46) return false;
  }
  return len > 0;
}

/**
 * A request that claims work must never be repeated blindly. A completion alone is safe
 * to repeat because the server refuses a lease that is no longer current.
 */
export class LeaseApi {
  readonly #transport: Transport;
  readonly #leaseMs: number;
  #cachedQueues: readonly string[] | undefined;
  #cachedWorker: string | undefined;
  #cachedClaimPrefix = "";

  constructor(transport: Transport, leaseMs: number) {
    this.#transport = transport;
    this.#leaseMs = leaseMs;
  }

  #claimPrefix(queues: readonly string[], worker: string): string {
    if (this.#cachedQueues !== queues || this.#cachedWorker !== worker) {
      this.#cachedQueues = queues;
      this.#cachedWorker = worker;
      this.#cachedClaimPrefix = `,"claim":{"queues":${encode(queues)},"worker":${encode(worker)},"lease_ms":${this.#leaseMs},"limit":`;
    }
    return this.#cachedClaimPrefix;
  }

  async claim(queues: readonly string[], limit: number, worker: string, wait = false): Promise<Claimed[]> {
    const answer = await this.#transport.call({
      method: "POST",
      path: wait ? "/v1/next" : "/v1/claim",
      body: encode({ queues, limit, worker, lease_ms: this.#leaseMs }),
      // If the answer got lost, the jobs in it are leased until the lease ends. More would be too.
      repeatable: false,
      retries: 0,
      timeoutMs: Math.min(this.#leaseMs, 10_000),
    });
    return readClaimedList(answer);
  }

  /** One answer per item, in order. A claim runs only if every result was accepted. */
  async complete(
    items: readonly Run[],
    timeoutMs: number,
    claim?: { queues: readonly string[]; worker: string },
  ) {
    let body = '{"jobs":[';
    for (let i = 0; i < items.length; i++) {
      if (i > 0) body += ",";
      const run = items[i]!;
      const id = run.id;
      const lease = Run.lease(run);
      const result = Run.resultJson(run);
      const idJson = isSimpleId(id) ? `"${id}"` : encode(id);
      const leaseJson = isSimpleId(lease) ? `"${lease}"` : encode(lease);
      body += result === undefined ? `{"id":${idJson},"lease":${leaseJson}}` : `{"id":${idJson},"lease":${leaseJson},"result":${result}}`;
    }
    if (claim) {
      body += `]${this.#claimPrefix(claim.queues, claim.worker)}${items.length}}}`;
    } else {
      body += "]}";
    }
    const answer = await this.#transport.call({
      method: "POST",
      path: "/v1/complete",
      body,
      repeatable: !claim,
      retries: 0,
      timeoutMs,
    });
    const parsed = readCompleteResponse(answer, claim !== undefined);
    let { refill, refillError } = parsed;
    const { results } = parsed;
    if (results.length !== items.length) {
      throw new SystoleError("unexpected_response", "The completion results do not match the completed jobs");
    }
    if (refill && (refill.length > items.length || results.some((r) => r !== null))) {
      refill = undefined;
      refillError = new SystoleError("unexpected_response", "The claim does not match the completed jobs");
    }
    return refillError === undefined ? { results, refill } : { results, refill, refillError };
  }

  async fail(lease: string, id: string, failure: { error: string; retry?: boolean; retryInMs?: number | undefined }, signal: AbortSignal): Promise<void> {
    const body = encode({ lease, error: failure.error, retry: failure.retry, retry_in_ms: failure.retryInMs });
    await this.#settle(id, "fail", body, signal);
  }

  /** Holds the job, and with that ends its lease. `false` if the server can't, and the job failed instead. */
  async hold(lease: string, id: string, error: string, signal: AbortSignal): Promise<boolean> {
    try {
      await this.#settle(id, "fail", encode({ lease, error, hold: true }), signal);
      return true;
    } catch (refusal) {
      if (!hasCode(refusal, "invalid")) throw refusal;
      await this.fail(lease, id, { error: `${error}\n(Failed for good, because this server can't hold jobs)`, retry: false }, signal);
      return false;
    }
  }

  /** Completes one job by itself, for as long as it takes. A request it shared would hold up the others too. */
  async completeAlone({ id, lease, result }: Completion, signal: AbortSignal): Promise<void> {
    const body = `{"lease":${encode(lease)}${result === undefined ? "" : `,"result":${result}`}}`;
    await this.#settle(id, "complete", body, signal);
  }

  /**
   * Says how the job ended. Tried once to its end even if the lease seems over by then, because the
   * server may still count it, and would otherwise not learn what happened.
   */
  async #settle(id: string, action: "complete" | "fail", body: string, signal: AbortSignal): Promise<void> {
    const timeoutMs = Math.min(this.#transport.timeoutMs, this.#leaseMs / 2);
    const path = `/v1/jobs/${segment("job id", id)}/${action}`;
    try {
      await this.#transport.call({ method: "POST", path, body, repeatable: true, retries: Infinity, timeoutMs, signal, insist: true });
    } catch (error) {
      // After a lost answer, a refusal means that an earlier try got through and ended the lease.
      if (!(hasCode(error, "lease_lost") && (error as SystoleError).outcomeUnknown)) throw error;
    }
  }

  async heartbeat(
    lease: string,
    id: string,
    options: { signal: AbortSignal; progress?: number; timeoutMs?: number },
  ): Promise<{ cancelled: boolean }> {
    const answer = await this.#transport.call({
      method: "POST",
      path: `/v1/jobs/${segment("job id", id)}/heartbeat`,
      body: encode({ lease, lease_ms: this.#leaseMs, progress: options.progress }),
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
