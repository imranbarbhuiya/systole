import type { Transport } from "./http.ts";
import { byteLength, decode, type Json } from "./json.ts";
import { backoff, delay, monotonic } from "./time.ts";

const MAX_LIST = 7_000;
/** The server's events are far shorter. */
const MAX_LINE = 64 * 1024;
const MAX_EVENT = 64 * 1024;

export interface ServerEvent {
  event: string;
  data: Json;
}

/** Splits a server-sent event stream into events, whatever way the chunks fall. */
export class EventParser {
  #buffer = "";
  #event = "";
  #data: string[] = [];
  #dataBytes = 0;

  push(text: string): ServerEvent[] {
    this.#buffer += text;
    const events: ServerEvent[] = [];
    // A lone "\r" at the end may be half of "\r\n", so it waits for the next chunk.
    for (let match; (match = /\r\n|\n|\r(?!$)/.exec(this.#buffer)) !== null; ) {
      const line = this.#buffer.slice(0, match.index);
      this.#buffer = this.#buffer.slice(match.index + match[0].length);
      if (line.length > MAX_LINE) throw new Error("the event stream sent a line that is too long");
      const event = this.#line(line);
      if (event) events.push(event);
    }
    if (this.#buffer.length > MAX_LINE) throw new Error("the event stream sent a line that is too long");
    return events;
  }

  #line(line: string): ServerEvent | undefined {
    if (line === "") {
      const text = this.#data.join("\n");
      const event = this.#event;
      this.#data = [];
      this.#dataBytes = 0;
      this.#event = "";
      if (text === "") return undefined;
      try {
        return { event, data: decode(text) };
      } catch {
        return undefined; // Events are hints: the regular claim covers one we can't read.
      }
    }
    const colon = line.indexOf(":");
    const field = colon < 0 ? line : line.slice(0, colon);
    const value = colon < 0 ? "" : line.slice(colon + 1).replace(/^ /, "");
    if (field === "event") this.#event = value;
    if (field === "data") {
      const added = (this.#data.length > 0 ? 1 : 0) + byteLength(value);
      if (this.#dataBytes + added > MAX_EVENT) throw new Error("the event stream sent an event that is too large");
      this.#dataBytes += added;
      this.#data.push(value);
    }
    return undefined;
  }
}

export interface EventStreamOptions {
  transport: Transport;
  queues: readonly string[];
  signal: AbortSignal;
  /** Reconnects when nothing, not even a comment, arrives for this long. */
  idleMs: number;
  onOpen: () => void;
  onEvent: (event: ServerEvent) => void;
  onError: (error: unknown) => void;
}

/** The server splits the list at commas after decoding it, and takes about 8 KB. Without a list it sends every queue's events. */
function eventsPath(queues: readonly string[]): string {
  const list = queues.map(encodeURIComponent).join(",");
  return list.length > MAX_LIST || queues.some((queue) => queue.includes(",")) ? "/v1/events" : `/v1/events?queues=${list}`;
}

/** Keeps one event stream open until `signal` aborts. Never rejects. */
export async function listen(options: EventStreamOptions): Promise<void> {
  const path = eventsPath(options.queues);
  let failures = 0;
  while (!options.signal.aborted) {
    const connection = new AbortController();
    const close = () => connection.abort(options.signal.reason);
    options.signal.addEventListener("abort", close);
    let openedAt: number | undefined;
    let idle: ReturnType<typeof setTimeout> | undefined;
    const alive = () => {
      clearTimeout(idle);
      idle = setTimeout(() => connection.abort(new Error("the event stream went quiet")), options.idleMs);
    };
    try {
      alive();
      const body = await options.transport.open(path, connection.signal);
      openedAt = monotonic();
      options.onOpen();
      const parser = new EventParser();
      const text = new TextDecoder();
      for await (const value of body) {
        alive();
        for (const event of parser.push(text.decode(value, { stream: true }))) options.onEvent(event);
      }
    } catch (error) {
      if (!options.signal.aborted && failures === 0) options.onError(error);
    } finally {
      clearTimeout(idle);
      options.signal.removeEventListener("abort", close);
      connection.abort();
    }
    // A server that accepts and then hangs up must not reset the backoff.
    failures = openedAt !== undefined && monotonic() - openedAt > 5_000 ? 0 : failures + 1;
    await delay(backoff(Math.max(failures - 1, 0), 250, 15_000), options.signal);
  }
}
