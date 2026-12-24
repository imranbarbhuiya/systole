/** The codes the server answers with. */
export type ApiErrorCode =
  | "invalid"
  | "unauthorized"
  | "forbidden"
  | "not_found"
  | "conflict"
  | "lease_lost"
  | "too_large"
  | "overloaded"
  | "commit_unknown";

/**
 * `network`: no answer arrived, so a write may or may not have happened. `unexpected_response`: an
 * answer that isn't the server's, such as a proxy's error page.
 */
export type ErrorCode = ApiErrorCode | "network" | "unexpected_response";

const API_CODES: ReadonlySet<string> = new Set<ApiErrorCode>([
  "invalid",
  "unauthorized",
  "forbidden",
  "not_found",
  "conflict",
  "lease_lost",
  "too_large",
  "overloaded",
  "commit_unknown",
]);

export function isApiErrorCode(code: string): code is ApiErrorCode {
  return API_CODES.has(code);
}

/** Every failed call to the server throws this. Switch on `code`. */
export class SystoleError extends Error {
  override readonly name = "SystoleError";
  readonly code: ErrorCode;
  /** The HTTP status, when there was an answer. */
  readonly status: number | undefined;
  readonly #answerLost: boolean;

  /** `answerLost`: an earlier try of the same request got no answer, so this refusal may be about what that one did. */
  constructor(code: ErrorCode, message: string, options: { status?: number | undefined; cause?: unknown; answerLost?: boolean } = {}) {
    super(message, "cause" in options ? { cause: options.cause } : {});
    this.code = code;
    this.status = options.status;
    this.#answerLost = options.answerLost ?? false;
  }

  /** Whether the write may have happened even though this call failed. */
  get outcomeUnknown(): boolean {
    if (this.#answerLost || this.code === "network" || this.code === "commit_unknown") return true;
    const status = this.status ?? 200;
    return this.code === "unexpected_response" && (status >= 500 || (status >= 200 && status < 300));
  }
}

/** Whether another try of a repeatable call may do better. The server did act on a 2xx, and would answer the same again. */
export function worthRepeating(error: unknown): error is SystoleError {
  if (!(error instanceof SystoleError)) return false;
  return error.code === "overloaded" || (error.outcomeUnknown && (error.code !== "unexpected_response" || (error.status ?? 200) >= 500));
}

export function hasCode(error: unknown, code: ErrorCode): boolean {
  return error instanceof SystoleError && error.code === code;
}

/** Nobody will ever take this request as it is. A proxy in front of the server may have a size limit of its own. */
export function isBadRequest(error: unknown): boolean {
  return hasCode(error, "invalid") || hasCode(error, "too_large") || (error instanceof SystoleError && error.status === 413);
}

/** Throw this from a handler to choose what happens to the failed attempt. */
export class JobError extends Error {
  override readonly name = "JobError";
  readonly retry: boolean;
  readonly retryInMs: number | undefined;

  /**
   * `retry: false` fails the job for good. `retryInMs` replaces the job's own backoff for this
   * attempt, if attempts are left.
   */
  constructor(message: string, options: { retry?: boolean; retryInMs?: number; cause?: unknown } = {}) {
    super(message, "cause" in options ? { cause: options.cause } : {});
    this.retry = options.retry ?? true;
    this.retryInMs = options.retryInMs;
  }
}

/** A payload that its validator refused. The message may quote it, so it stays out of traces. */
export class InvalidPayloadError extends JobError {}

/**
 * Throw this from a handler when you can't tell whether its work happened. The job is then `held`
 * until a person settles, retries or cancels it. If the server can't be reached until the lease is
 * over, it doesn't hear of this, and only a job with `onLost: "hold"` is sure not to run again. A
 * server before 0.3 can't hold jobs, so there it fails for good.
 *
 * Nothing else a handler throws holds its job, so look for these cases yourself: a request that
 * timed out, lost its connection or was aborted after it was sent, an answer you can't read, a 5xx
 * from something in between, or a `SystoleError` with `outcomeUnknown`.
 */
export class OutcomeUnknownError extends Error {
  override readonly name = "OutcomeUnknownError";
}

/** Whether the handler asked to hold the job, also through errors that it wrapped around that. */
export function asksToHold(error: unknown): boolean {
  const errors = new Set([error]); // The loop also visits what it adds, and each error only once.
  for (const one of errors) {
    if (one instanceof OutcomeUnknownError) return true;
    if (!(one instanceof Error) || one instanceof JobError) continue; // A `JobError` is a decision of its own.
    errors.add(one.cause);
    if (one instanceof AggregateError) for (const inner of one.errors) errors.add(inner);
  }
  return false;
}

/** `ctx.signal.reason` when somebody cancelled the job. */
export class JobCancelledError extends Error {
  override readonly name = "JobCancelledError";
}

/** `ctx.signal.reason` when this worker no longer holds the job. Another one may be running it. */
export class LeaseLostError extends Error {
  override readonly name = "LeaseLostError";
}

/**
 * `ctx.signal.reason` when `stop()` ran out of time. Throw it from the handler to put the job back
 * without using up an attempt. A job with `onLost: "hold"` is held instead, because it was cut off in
 * the middle.
 */
export class WorkerStoppedError extends Error {
  override readonly name = "WorkerStoppedError";
}

/** Reported when a handler caught the internal signal of `ctx.sleep` or `ctx.waitForSignal` and went on. */
export class SwallowedParkError extends Error {
  override readonly name = "SwallowedParkError";
}

/**
 * Stops a handler whose job is parked. Not an `Error`, so that `instanceof Error` checks in a
 * handler's `catch` don't log it as a failure.
 */
export class ParkSignal {
  readonly message = "This job is parked. Let this pass through your catch block.";
}

/**
 * Whether a caught value is the internal signal that parks a job. Rethrow it:
 * `catch (error) { if (isParkSignal(error)) throw error; ... }`
 */
export function isParkSignal(error: unknown): boolean {
  return error instanceof ParkSignal;
}
