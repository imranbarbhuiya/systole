import type { Enqueued } from "./wire.ts";

// What the client asks of a tracer. This file has no code, so that nothing of it is there for those
// who don't trace: `systole/otel` has the only implementation.

/** How an attempt ended. Only `failed` is an error. */
export type AttemptOutcome =
  | "completed"
  | "failed"
  /** In `ctx.sleep`. */
  | "sleeping"
  /** In `ctx.waitForSignal`. */
  | "waiting"
  | "held"
  | "cancelled"
  /** Or the server never heard how it ended. */
  | "lease_lost"
  /** Given back by a worker that stops. */
  | "released";

export interface ServerAddress {
  address: string;
  port: number;
}

/** A job that is about to be added. */
export interface AddedJob {
  queue: string;
  name?: string | undefined;
  traceparent?: string | undefined;
}

export interface AddSpan {
  /** For each job in order. `undefined` leaves the job as it is. */
  readonly traceparents: readonly (string | undefined)[];
  added(answers: readonly Enqueued[]): void;
  failed(error: unknown): void;
}

export interface TracedAttempt {
  id: string;
  queue: string;
  name: string;
  attempt: number;
  traceparent: string | null;
  worker: string;
}

/** `run` and `step` call their function exactly once, whatever the tracer does. */
export interface AttemptSpan {
  run<T>(handler: () => Promise<T>): Promise<T>;
  /** `stopped` says whether an error only means that the handler was told to stop. */
  step<T>(key: string, fn: () => Promise<T>, stopped: (error: unknown) => boolean): Promise<T>;
  /** Only the first call counts. */
  end(outcome: AttemptOutcome, error?: unknown): void;
}

declare const inside: unique symbol;

/** Makes spans for a client and its workers. Get one from `openTelemetry()` in `systole/otel`. */
export interface Tracing {
  /** What it can do may change in any release, so there are no others. */
  readonly [inside]: Spans;
}

/** What a `Tracing` really is. Its methods must not throw. */
export interface Spans {
  /** `outbox`: the job goes into a table, and somebody else sends it. */
  add(kind: "one" | "batch" | "outbox", jobs: readonly AddedJob[], server: ServerAddress): AddSpan | undefined;
  attempt(job: TracedAttempt, server: ServerAddress): AttemptSpan | undefined;
}
