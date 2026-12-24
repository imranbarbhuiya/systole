/** The server's limit for delays and waits: ten years. */
export const MAX_DELAY_MS = 315_360_000_000;
/** The server's clock stops at the year 2200, and nothing may end later. */
export const MAX_TIME_MS = 7_258_118_400_000;

/** Monotonic milliseconds. */
export function monotonic(): number {
  return performance.now();
}

/** Resolves after `ms`, or as soon as `signal` aborts. Never rejects. */
export function delay(ms: number, signal?: AbortSignal): Promise<void> {
  return new Promise((resolve) => {
    if (signal?.aborted) return resolve();
    const done = () => {
      clearTimeout(timer);
      signal?.removeEventListener("abort", done);
      resolve();
    };
    const timer = setTimeout(done, ms);
    signal?.addEventListener("abort", done);
  });
}

declare const setImmediate: ((run: () => void) => unknown) | undefined;

/** Runs after everything that is ready now. A timer of 0 ms would add a millisecond or two. */
export function soon(run: () => void): void {
  if (typeof setImmediate === "function") setImmediate(run);
  else setTimeout(run, 0);
}

/** Doubles from `baseMs` to `maxMs`. The random half keeps many clients from returning at once. */
export function backoff(failures: number, baseMs: number, maxMs: number): number {
  const full = Math.min(baseMs * 2 ** Math.min(failures, 30), maxMs);
  return full / 2 + Math.random() * (full / 2);
}
