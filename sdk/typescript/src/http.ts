import { SystoleError, isApiErrorCode, worthRepeating } from "./errors.ts";
import { decode, type Json } from "./json.ts";
import { NetPool } from "./net-pool.ts";
import { backoff, delay } from "./time.ts";

const initialFetch = globalThis.fetch;

export type Fetch = (url: string, init: RequestInit) => Promise<Response>;

export interface TransportOptions {
  url: string;
  token: string | undefined;
  fetch: Fetch | undefined;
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
  readonly #prefix: string;
  readonly #pool: NetPool | undefined;
  /** Where the requests go, for a tracer. */
  readonly server: { readonly address: string; readonly port: number };

  constructor(options: TransportOptions) {
    const url = new URL(options.url);
    if (url.protocol !== "http:" && url.protocol !== "https:") throw new TypeError(`The server URL must be http or https: ${options.url}`);
    if (options.token !== undefined) {
      for (let i = 0; i < options.token.length; i++) {
        const c = options.token.charCodeAt(i);
        if (c < 0x20 || c >= 0x7f) throw new TypeError("The token must not contain control or non-ASCII characters");
      }
    }
    this.#options = options;
    this.server = Object.freeze({ address: url.hostname.replace(/^\[|\]$/g, ""), port: Number(url.port) || (url.protocol === "https:" ? 443 : 80) });
    this.#prefix = url.pathname.replace(/\/+$/, "");
    this.#base = url.origin + this.#prefix;
    // Keep custom fetch and TLS on the web transport. On Node and Bun, plain HTTP uses
    // raw persistent TCP sockets to avoid per-request HTTP stream/agent/timer overhead
    // and avoid loading undici for plain-HTTP SSE streams.
    const runtime = globalThis.process;
    if (!options.fetch && url.protocol === "http:" && typeof Buffer === "function" && typeof Buffer.byteLength === "function") {
      const net = runtime?.getBuiltinModule?.("node:net");
      if (net) this.#pool = new NetPool(net, this.server.address, this.server.port, url.host, this.#prefix, options.token);
    }
  }

  get timeoutMs(): number {
    return this.#options.timeoutMs;
  }

  call(call: Call): Promise<Json> {
    const retries = call.retries ?? this.#options.retries;
    if (retries === 0 && !call.insist) return this.#once(call);
    return this.#callWithRetries(call, retries);
  }

  async #callWithRetries(call: Call, retries: number): Promise<Json> {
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
  async open(path: string, signal: AbortSignal): Promise<AsyncIterable<Uint8Array>> {
    if (this.#pool && globalThis.fetch === initialFetch) {
      const result = await this.#pool.openStream(path, signal).catch((cause: unknown) => {
        throw noAnswer("GET", path, signal.aborted ? signal.reason : cause);
      });
      if (result.status < 200 || result.status > 299) throw failure("GET", path, result.status, result.errorText ?? "");
      return result.body;
    }
    const response = await this.#fetch({ method: "GET", path, repeatable: true }, "text/event-stream", signal).catch((cause: unknown) => {
      throw noAnswer("GET", path, signal.aborted ? signal.reason : cause);
    });
    if (!response.ok) throw failure("GET", path, response.status, await response.text());
    if (response.body === null) throw new SystoleError("unexpected_response", `${requestName("GET", path)}: no body`, { status: response.status });
    return response.body;
  }

  #once(call: Call): Promise<Json> {
    if (call.signal?.aborted) return Promise.reject(call.signal.reason);
    const timeoutMs = call.timeoutMs ?? this.#options.timeoutMs;
    if (this.#pool && globalThis.fetch === initialFetch) {
      return this.#pool.requestMapped(
        call.method,
        call.path,
        call.body,
        timeoutMs,
        call.signal,
        (status, text) => this.#read(call, status, text),
        (cause) => (call.signal?.aborted ? call.signal.reason : noAnswer(call.method, call.path, cause)),
      );
    }
    return this.#onceFetch(call, timeoutMs);
  }

  async #onceFetch(call: Call, timeoutMs: number): Promise<Json> {
    const controller = new AbortController();
    const giveUp = () => controller.abort(call.signal?.reason);
    call.signal?.addEventListener("abort", giveUp);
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
      return this.#read(call, status, text);
    } finally {
      clearTimeout(timer);
      call.signal?.removeEventListener("abort", giveUp);
    }
  }

  #read(call: Call, status: number, text: string): Json {
    if (status < 200 || status > 299) throw failure(call.method, call.path, status, text);
    try {
      return decode(text);
    } catch (cause) {
      throw new SystoleError("unexpected_response", `${requestName(call.method, call.path)}: the answer is not JSON`, { status, cause });
    }
  }

  #headers(call: Call, accept: string) {
    const headers: Record<string, string> = { accept };
    if (this.#options.token !== undefined) headers["authorization"] = `Bearer ${this.#options.token}`;
    if (call.body !== undefined) headers["content-type"] = "application/json";
    return headers;
  }

  #fetch(call: Call, accept: string, signal: AbortSignal): Promise<Response> {
    const headers = this.#headers(call, accept);
    const url = this.#base + call.path;
    const init: RequestInit = {
      method: call.method,
      headers,
      signal,
      // Following one could hand the token or a payload to another host.
      redirect: "error",
      ...(call.body === undefined ? {} : { body: call.body }),
    };
    return this.#options.fetch ? this.#options.fetch(url, init) : globalThis.fetch(url, init);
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
