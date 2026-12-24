import {
  ROOT_CONTEXT,
  SpanKind,
  SpanStatusCode,
  context,
  diag,
  isSpanContextValid,
  trace,
  type Attributes,
  type Context,
  type Span,
  type Tracer,
  type TracerProvider,
} from "@opentelemetry/api";
import { InvalidPayloadError, JobError, SystoleError } from "./errors.ts";
import { parseTraceparent } from "./traceparent.ts";
import type { AddSpan, AddedJob, AttemptOutcome, AttemptSpan, ServerAddress, Spans, TracedAttempt, Tracing } from "./tracing.ts";

// Names from the messaging conventions of OpenTelemetry 1.46, which are still in development.
// Payloads, results, groups and unique keys stay out: they may be private.

export interface OpenTelemetryOptions {
  /** Default: the one your app registered, looked up when a span starts. */
  tracerProvider?: TracerProvider | undefined;
}

/**
 * Traces jobs from where they are added to every attempt that runs them:
 * `new Systole({ tracing: openTelemetry() })`. A tracer that throws never fails or repeats a job.
 * What it threw goes to OpenTelemetry's own `diag` logger.
 */
export function openTelemetry(options: OpenTelemetryOptions = {}): Tracing {
  const tracer = () => (options.tracerProvider ?? trace).getTracer("systole");
  const spans: Spans = {
    add: (kind, jobs, server) => safe(() => startAdd(tracer(), kind, jobs, server)),
    attempt: (job, server) => safe(() => new Attempt(tracer(), job, server)),
  };
  return spans as unknown as Tracing;
}

/** Whatever a tracer throws must not reach the job. */
function safe<T>(call: () => T): T | undefined {
  try {
    return call();
  } catch (error) {
    try {
      diag.error("systole: the tracer threw", error);
    } catch {
      // A logger can be broken as well.
    }
    return undefined;
  }
}

function startAdd(tracer: Tracer, kind: "one" | "batch" | "outbox", jobs: readonly AddedJob[], server: ServerAddress): AddSpan | undefined {
  // The producer of a job with a `traceparent` of its own is a span somewhere else.
  if (jobs.every((job) => job.traceparent !== undefined)) return undefined;
  const parent = context.active();
  const target = kind === "outbox" ? {} : serverAttributes(server);
  const operation = kind === "one" ? "send" : "create";
  const spans = jobs.map((job) =>
    job.traceparent !== undefined
      ? undefined
      : safe(() =>
          tracer.startSpan(
            `${operation} ${job.queue}`,
            {
              kind: SpanKind.PRODUCER,
              attributes: { ...operationAttributes(operation, operation), ...target, "messaging.destination.name": job.queue, ...nameAttribute(job.name) },
            },
            parent,
          ),
        ),
  );
  const request = kind === "batch" ? safe(() => startBatch(tracer, jobs, spans, target, parent)) : undefined;
  return {
    traceparents: spans.map((span) => span && safe(() => traceparentOf(span))),
    added: (answers) => {
      spans.forEach((span, i) => {
        const id = answers[i]?.id;
        if (span && id !== undefined) safe(() => span.setAttribute("messaging.message.id", id));
        safe(() => span?.end());
      });
      safe(() => request?.end());
    },
    failed: (error) => {
      // One request failed, so its exception is told once.
      for (const span of spans) {
        if (span) endFailed(span, error, request === undefined);
      }
      if (request) endFailed(request, error, true);
    },
  };
}

/** The one request that carries jobs with spans of their own. */
function startBatch(tracer: Tracer, jobs: readonly AddedJob[], spans: readonly (Span | undefined)[], target: Attributes, parent: Context): Span {
  const queue = jobs[0]?.queue ?? "";
  const oneQueue = jobs.every((job) => job.queue === queue);
  return tracer.startSpan(
    oneQueue ? `send ${queue}` : "send",
    {
      kind: SpanKind.CLIENT,
      attributes: {
        ...operationAttributes("send", "send"),
        ...target,
        ...(oneQueue && { "messaging.destination.name": queue }),
        "messaging.batch.message_count": jobs.length,
      },
      links: spans.flatMap((span) => (span ? [{ context: span.spanContext() }] : [])),
    },
    parent,
  );
}

class Attempt implements AttemptSpan {
  readonly #tracer: Tracer;
  readonly #span: Span;
  readonly #context: Context;
  #ended = false;

  constructor(tracer: Tracer, job: TracedAttempt, server: ServerAddress) {
    // Never the worker's own context: that has nothing to do with this job.
    const parent = parentOf(job.traceparent);
    this.#tracer = tracer;
    this.#span = tracer.startSpan(
      `process ${job.queue}`,
      {
        kind: SpanKind.CONSUMER,
        attributes: {
          ...operationAttributes("process", "process"),
          ...serverAttributes(server),
          "messaging.destination.name": job.queue,
          "messaging.message.id": job.id,
          "messaging.client.id": job.worker,
          ...nameAttribute(job.name),
          "systole.job.attempt": job.attempt,
        },
      },
      parent,
    );
    this.#context = trace.setSpan(parent, this.#span);
  }

  run<T>(handler: () => Promise<T>): Promise<T> {
    return within(this.#context, handler);
  }

  async step<T>(key: string, fn: () => Promise<T>, stopped: (error: unknown) => boolean): Promise<T> {
    const started = safe(() => {
      const active = context.active();
      // Without a context manager nothing is active in the handler.
      const parent = trace.getSpan(active) ? active : this.#context;
      const span = this.#tracer.startSpan(`step ${key}`, { attributes: { "systole.step.key": key } }, parent);
      return { span, inside: trace.setSpan(parent, span) };
    });
    if (!started) return fn();
    const { span, inside } = started;
    try {
      const value = await within(inside, fn);
      safe(() => span.end());
      return value;
    } catch (error) {
      if (stopped(error)) safe(() => span.end());
      else endFailed(span, error, true);
      throw error;
    }
  }

  end(outcome: AttemptOutcome, error?: unknown): void {
    if (this.#ended) return;
    this.#ended = true;
    safe(() => this.#span.setAttribute("systole.job.outcome", outcome));
    if (outcome === "failed") endFailed(this.#span, error, true);
    else safe(() => this.#span.end());
  }
}

/** Calls `fn` once, in this context if the context manager lets it. */
function within<T>(where: Context, fn: () => Promise<T>): Promise<T> {
  let running: Promise<T> | undefined;
  const once = () => (running ??= fn());
  safe(() => void context.with(where, once));
  return once();
}

function endFailed(span: Span, thrown: unknown, record: boolean): void {
  const error = thrown instanceof InvalidPayloadError ? new JobError("The payload is not valid") : thrown;
  safe(() => span.setAttribute("error.type", typeOf(error)));
  if (record) safe(() => span.recordException(error instanceof Error ? error : String(error)));
  safe(() => span.setStatus({ code: SpanStatusCode.ERROR, message: error instanceof Error ? error.message : String(error) }));
  safe(() => span.end());
}

function typeOf(error: unknown): string {
  if (error instanceof SystoleError) return error.code;
  return error instanceof Error ? error.name || "Error" : typeof error;
}

function operationAttributes(name: string, type: string): Attributes {
  return { "messaging.system.name": "systole", "messaging.operation.name": name, "messaging.operation.type": type };
}

function serverAttributes({ address, port }: ServerAddress): Attributes {
  return { "server.address": address, "server.port": port };
}

function nameAttribute(name: string | undefined): Attributes {
  return name === undefined || name === "" ? {} : { "systole.job.name": name };
}

/** Written by hand: a job has room for this header only, whichever propagators the app uses. */
function traceparentOf(span: Span): string | undefined {
  const spanContext = span.spanContext();
  if (!isSpanContextValid(spanContext)) return undefined;
  const text = `00-${spanContext.traceId}-${spanContext.spanId}-${(spanContext.traceFlags & 0xff).toString(16).padStart(2, "0")}`;
  // The server takes less than the API does, and would refuse the job.
  return parseTraceparent(text) && text;
}

function parentOf(traceparent: string | null): Context {
  const parent = traceparent === null ? undefined : parseTraceparent(traceparent);
  if (!parent) return ROOT_CONTEXT;
  return trace.setSpanContext(ROOT_CONTEXT, { traceId: parent.traceId, spanId: parent.spanId, traceFlags: parent.flags, isRemote: true });
}
