import { SystoleError, isApiErrorCode, worthRepeating } from "./errors.ts";
import { decode, type Json } from "./json.ts";
import { backoff, delay } from "./time.ts";

export type Fetch = (url: string, init: RequestInit) => Promise<Response>;

export interface TransportOptions {
  url: string;
  token: string | undefined;
  fetch: Fetch;
  timeoutMs: number;
  retries: number;
}

export interface Call {
  method: "GET" | "POST" | "PUT" | "DELETE";
  path: string;
  /** JSON text. */
  body?: string;
  /** Whether running it twice does no harm. Only then is it retried when the outcome is unknown. */
  repeatable: boolean;
  retries?: number;
  timeoutMs?: number;
  /** Gives up at once, throwing the signal's reason. */
  signal?: AbortSignal | undefined;
  /** The first try runs to its end whatever `signal` says. */
  insist?: boolean;
}

export class Transport {
  readonly #options: TransportOptions;
  readonly #base: string;
  /** Where the requests go, for a tracer. */
  readonly server: { readonly address: string; readonly port: number };

  constructor(options: TransportOptions) {
    const url = new URL(options.url);
    if (url.protocol !== "http:" && url.protocol !== "https:") throw new TypeError(`The server URL must be http or https: ${options.url}`);
    this.#options = options;
    this.server = { address: url.hostname.replace(/^\[|\]$/g, ""), port: Number(url.port) || (url.protocol === "https:" ? 443 : 80) };
    this.#base = `${url.origin}${url.pathname.replace(/\/+$/, "")}`;
  }

  get timeoutMs(): number {
    return this.#options.timeoutMs;
  }

  async call(call: Call): Promise<Json> {
    const retries = call.retries ?? this.#options.retries;
    let answerLost = false;
    for (let failures = 0; ; failures++) {
      try {
        return await this.#once(call.insist && failures === 0 ? { ...call, signal: undefined } : call);
      } catch (error) {
        // The server refuses with `overloaded` before it writes anything.
        const again = worthRepeating(error) && (call.repeatable || error.code === "overloaded");
        if (!again || failures >= retries) {
          if (!answerLost || !(error instanceof SystoleError) || error.outcomeUnknown) throw error;
          throw new SystoleError(error.code, `${error.message} (an earlier try got no answer)`, { status: error.status, cause: error, answerLost });
        }
        answerLost ||= call.method !== "GET" && error.outcomeUnknown;
        await delay(backoff(failures, 200, 5_000), call.signal);
        call.signal?.throwIfAborted();
      }
    }
  }

  /** For a call whose answer says no more than that it worked. */
  async done(call: Call): Promise<void> {
    const answer = await this.call(call);
    if (typeof answer === "object" && answer !== null && !Array.isArray(answer) && answer["ok"] === true) return;
    throw new SystoleError("unexpected_response", `${call.method} ${call.path}: the answer is not the server's`, { status: 200 });
  }

  /** Opens the event stream. The caller reads the body and owns `signal`. */
  async open(path: string, signal: AbortSignal): Promise<ReadableStream<Uint8Array>> {
    const response = await this.#fetch({ method: "GET", path, repeatable: true }, "text/event-stream", signal).catch((cause: unknown) => {
      throw noAnswer("GET", path, signal.aborted ? signal.reason : cause);
    });
    if (!response.ok) throw failure("GET", path, response.status, await response.text());
    if (response.body === null) throw new SystoleError("unexpected_response", `${requestName("GET", path)}: no body`, { status: response.status });
    return response.body;
  }

  async #once(call: Call): Promise<Json> {
    call.signal?.throwIfAborted();
    const controller = new AbortController();
    const giveUp = () => controller.abort(call.signal?.reason);
    call.signal?.addEventListener("abort", giveUp);
    const timeoutMs = call.timeoutMs ?? this.#options.timeoutMs;
    const timer = setTimeout(() => controller.abort(new Error(`no answer in ${Math.round(timeoutMs)} ms`)), timeoutMs);
    try {
      let status: number;
      let text: string;
      try {
        const response = await this.#fetch(call, "application/json", controller.signal);
        status = response.status;
        text = await response.text();
      } catch (cause) {
        call.signal?.throwIfAborted();
        throw noAnswer(call.method, call.path, controller.signal.aborted ? controller.signal.reason : cause);
      }
      if (status < 200 || status > 299) throw failure(call.method, call.path, status, text);
      try {
        return decode(text);
      } catch (cause) {
        throw new SystoleError("unexpected_response", `${requestName(call.method, call.path)}: the answer is not JSON`, { status, cause });
      }
    } finally {
      clearTimeout(timer);
      call.signal?.removeEventListener("abort", giveUp);
    }
  }

  #fetch(call: Call, accept: string, signal: AbortSignal): Promise<Response> {
    const headers: Record<string, string> = { accept };
    if (this.#options.token !== undefined) headers["authorization"] = `Bearer ${this.#options.token}`;
    if (call.body !== undefined) headers["content-type"] = "application/json";
    return this.#options.fetch(this.#base + call.path, {
      method: call.method,
      headers,
      signal,
      // Following one could hand the token or a payload to another host.
      redirect: "error",
      ...(call.body === undefined ? {} : { body: call.body }),
    });
  }
}

/** The request as an error names it. The query can have a unique key or a group, which may be private. */
function requestName(method: string, path: string): string {
  return `${method} ${path.split("?", 1)[0]}`;
}

function noAnswer(method: string, path: string, cause: unknown): SystoleError {
  const parts = [cause, cause instanceof Error ? cause.cause : undefined].flatMap((error) => (error instanceof Error && error.message ? [error.message] : []));
  return new SystoleError("network", `${requestName(method, path)}: ${parts.join(": ") || "request failed"}`, { cause });
}

function failure(method: string, path: string, status: number, text: string): SystoleError {
  try {
    // The server only fails with 503. Another one is a proxy's, whatever it says.
    if (status >= 500 && status !== 503) throw new Error("not the server's");
    const answer = decode(text);
    if (typeof answer === "object" && answer !== null && !Array.isArray(answer)) {
      const error = answer["error"];
      if (typeof error === "object" && error !== null && !Array.isArray(error)) {
        const { code, message } = error;
        if (typeof code === "string" && isApiErrorCode(code)) {
          return new SystoleError(code, `${requestName(method, path)}: ${typeof message === "string" ? message : code}`, { status });
        }
      }
    }
  } catch {
    // Not JSON: handled below like any other foreign answer.
  }
  return new SystoleError("unexpected_response", `${requestName(method, path)}: HTTP ${status}`, { status });
}
