import type * as Net from "node:net";
import { monotonic } from "./time.ts";

/** Close idle sockets well before the server's 65 s idle limit. */
const IDLE_MS = 30_000;
/** Cap idle pooled sockets so bursts don't hold descriptors forever. */
const MAX_IDLE = 64;
/** Cap cached static header prefixes so dynamic paths (e.g. /v1/jobs/{id}) stay bounded. */
const MAX_HEAD_CACHE = 32;
/** Cap HTTP response headers (status line + header block). */
const MAX_HEAD_BYTES = 64 * 1024;
/**
 * Cap ordinary HTTP response bodies well below V8's string limit while allowing large
 * job reads (payload + steps + failed attempt errors) and unbounded queue/schedule lists.
 */
const MAX_BODY_BYTES = 256 * 1024 * 1024;
/** Cap buffered non-200 error bodies on event streams so oversized error pages still report status. */
const MAX_ERROR_BODY_BYTES = 64 * 1024;

let crlf2: Buffer | undefined;
function getCrlf2(): Buffer {
  return (crlf2 ??= Buffer.from("\r\n\r\n"));
}

/** Module-level scratch fields populated by `parseHead` (JS is single-threaded, zero allocation). */
let pStatus = 0;
let pContentLength = -1;
let pChunked = false;
let pCloseAfter = false;

export interface RawResponse {
  status: number;
  text: string;
}

interface ActiveReq {
  resolve: (value: any) => void;
  reject: (error: unknown) => void;
  onResponse: ((status: number, text: string) => unknown) | undefined;
  onError: ((cause: unknown) => unknown) | undefined;
  timeoutMs: number;
  deadline: number;
  signal: AbortSignal | undefined;
  onAbort: (() => void) | undefined;
  aborted: boolean;
}

interface GrowBuf {
  buf: Buffer;
  len: number;
}

interface ChunkDecoder {
  out: GrowBuf;
  /** -1 = size line, >0 = remaining payload bytes, -2 = CRLF after payload, -3 = trailer end after 0\r\n */
  rem: number;
  tail: Buffer | null;
}

interface Conn {
  socket: Net.Socket;
  active: ActiveReq | undefined;
  idleAt: number;
  body: GrowBuf | null;
  chunkDec: ChunkDecoder | null;
  headEnd: number;
  status: number;
  contentLength: number;
  chunked: boolean;
  closeAfter: boolean;
  closed: boolean;
}

/**
 * Persistent HTTP/1.1 connection pool over raw `node:net` sockets.
 * Avoids `node:http` per-request streams, EventEmitters and per-request timers.
 */
export class NetPool {
  readonly #net: typeof Net;
  readonly #host: string;
  readonly #port: number;
  readonly #prefix: string;
  readonly #idleMs: number;
  readonly #maxBodyBytes: number;
  readonly #postHead: string;
  readonly #noBodyHead: string;
  readonly #emptyPostHead: string;
  readonly #sseHead: string;
  readonly #headAscii: boolean;
  readonly #free: Conn[] = [];
  readonly #active = new Set<Conn>();
  readonly #postCache = new Map<string, string>();
  readonly #noBodyCache = new Map<string, string>();
  #timer: ReturnType<typeof setTimeout> | undefined;
  #timerAt = Infinity;

  constructor(
    net: typeof Net,
    host: string,
    port: number,
    hostHeader: string,
    prefix: string,
    token: string | undefined,
    idleMs = IDLE_MS,
    maxBodyBytes = MAX_BODY_BYTES,
  ) {
    this.#net = net;
    this.#host = host;
    this.#port = port;
    this.#prefix = prefix;
    this.#idleMs = idleMs;
    this.#maxBodyBytes = maxBodyBytes;
    const auth = token === undefined ? "" : `Authorization: Bearer ${token}\r\n`;
    const common = ` HTTP/1.1\r\nHost: ${hostHeader}\r\n${auth}Accept: application/json\r\nAccept-Encoding: identity\r\nUser-Agent: systole\r\n`;
    this.#postHead = `${common}Content-Type: application/json\r\nContent-Length: `;
    this.#noBodyHead = `${common}\r\n`;
    this.#emptyPostHead = `${common}Content-Length: 0\r\n\r\n`;
    this.#sseHead = ` HTTP/1.1\r\nHost: ${hostHeader}\r\n${auth}Accept: text/event-stream\r\nAccept-Encoding: identity\r\nUser-Agent: systole\r\nConnection: close\r\n\r\n`;
    this.#headAscii = Buffer.byteLength(this.#postHead) === this.#postHead.length && Buffer.byteLength(prefix) === prefix.length;
  }

  request(method: string, path: string, body: string | undefined, timeoutMs: number, signal?: AbortSignal): Promise<RawResponse> {
    return this.requestMapped(method, path, body, timeoutMs, signal, undefined, undefined);
  }

  /**
   * Sends an HTTP/1.1 request and transforms the response (or transport error) directly before
   * settling the returned Promise, avoiding intermediate `{ status, text }` objects and async hops.
   */
  requestMapped<T>(
    method: string,
    path: string,
    body: string | undefined,
    timeoutMs: number,
    signal: AbortSignal | undefined,
    onResponse: ((status: number, text: string) => T) | undefined,
    onError: ((cause: unknown) => unknown) | undefined,
  ): Promise<T> {
    return new Promise((resolve, reject) => {
      if (signal?.aborted) return reject(signal.reason ?? new Error("aborted"));
      const conn = this.#acquire();
      const deadline = monotonic() + timeoutMs;
      const active: ActiveReq = { resolve, reject, onResponse, onError, timeoutMs, deadline, signal, onAbort: undefined, aborted: false };
      if (signal) {
        const onAbort = () => {
          active.aborted = true;
          this.#fail(conn, signal.reason ?? new Error("aborted"));
        };
        active.onAbort = onAbort;
        signal.addEventListener("abort", onAbort, { once: true });
      }
      conn.active = active;
      this.#active.add(conn);
      this.#armTimer(deadline);

      if (body === undefined) {
        let head: string | undefined;
        if (method === "GET") {
          head = this.#noBodyCache.get(path);
          if (head === undefined) {
            head = `GET ${this.#prefix}${path}${this.#noBodyHead}`;
            if (this.#noBodyCache.size < MAX_HEAD_CACHE && path.length <= 40) this.#noBodyCache.set(path, head);
          }
        } else {
          head = `${method} ${this.#prefix}${path}${method === "DELETE" ? this.#noBodyHead : this.#emptyPostHead}`;
        }
        conn.socket.write(head, this.#headAscii && Buffer.byteLength(path) === path.length ? "latin1" : "utf8");
      } else {
        const bytes = Buffer.byteLength(body, "utf8");
        let headPrefix: string | undefined;
        if (method === "POST") {
          headPrefix = this.#postCache.get(path);
          if (headPrefix === undefined) {
            headPrefix = `POST ${this.#prefix}${path}${this.#postHead}`;
            if (this.#postCache.size < MAX_HEAD_CACHE && path.length <= 40) this.#postCache.set(path, headPrefix);
          }
        } else {
          headPrefix = `${method} ${this.#prefix}${path}${this.#postHead}`;
        }
        const msg = `${headPrefix}${bytes}\r\n\r\n${body}`;
        if (this.#headAscii && bytes === body.length && Buffer.byteLength(path) === path.length) {
          conn.socket.write(msg, "latin1");
        } else {
          conn.socket.write(msg, "utf8");
        }
      }
    });
  }

  /** Opens a dedicated plain-HTTP SSE stream without loading `fetch`/undici. */
  openStream(path: string, signal: AbortSignal): Promise<{ status: number; body: AsyncIterable<Uint8Array>; errorText?: string }> {
    return new Promise((resolve, reject) => {
      if (signal.aborted) return reject(signal.reason ?? new Error("aborted"));
      const socket = this.#net.createConnection({ host: this.#host, port: this.#port, noDelay: true });
      let settled = false;
      let headBuf: Buffer | null = null;
      let chunked = false;
      let streamClosed = false;
      let streamError: unknown;
      const queue: Buffer[] = [];
      let waiter: { resolve: (r: IteratorResult<Uint8Array>) => void; reject: (e: unknown) => void } | undefined;
      // Incremental chunked parser state for 200 SSE streams (passes decoded bytes straight through).
      let streamRem = -1;
      let streamTail: Buffer | null = null;

      const pushChunk = (data: Buffer) => {
        if (data.length === 0) return;
        if (waiter) {
          const w = waiter;
          waiter = undefined;
          w.resolve({ value: data, done: false });
        } else {
          queue.push(data);
        }
      };

      const finishStream = (err?: unknown) => {
        if (streamClosed) return;
        streamClosed = true;
        streamError = err;
        signal.removeEventListener("abort", onAbort);
        if (waiter) {
          const w = waiter;
          waiter = undefined;
          if (err !== undefined) w.reject(err);
          else w.resolve({ value: undefined, done: true });
        }
      };

      const failBeforeOpen = (err: unknown) => {
        if (settled) return;
        settled = true;
        signal.removeEventListener("abort", onAbort);
        socket.destroy();
        reject(err);
      };

      const onAbort = () => {
        const reason = signal.reason ?? new Error("aborted");
        if (!settled) failBeforeOpen(reason);
        else {
          socket.destroy();
          finishStream(reason);
        }
      };
      signal.addEventListener("abort", onAbort, { once: true });

      const feedBody = (data: Buffer) => {
        if (!chunked) {
          pushChunk(data);
          return;
        }
        const buf = streamTail ? Buffer.concat([streamTail, data]) : data;
        streamTail = null;
        let pos = 0;
        for (;;) {
          if (streamRem === -1) {
            const crlf = buf.indexOf("\r\n", pos);
            if (crlf === -1) {
              const left = buf.subarray(pos);
              if (left.length > MAX_HEAD_BYTES) {
                socket.destroy();
                finishStream(new Error("stream chunk header exceeds 64 KiB"));
                return;
              }
              streamTail = left.length > 0 ? left : null;
              return;
            }
            if (crlf - pos > MAX_HEAD_BYTES) {
              socket.destroy();
              finishStream(new Error("stream chunk header exceeds 64 KiB"));
              return;
            }
            const size = parseChunkSize(buf, pos, crlf);
            if (size < 0) {
              socket.destroy();
              finishStream(new Error("malformed chunked stream"));
              return;
            }
            pos = crlf + 2;
            if (size === 0) {
              streamRem = -3;
              continue;
            }
            streamRem = size;
          }
          if (streamRem > 0) {
            const avail = buf.length - pos;
            if (avail === 0) return;
            const take = avail < streamRem ? avail : streamRem;
            pushChunk(buf.subarray(pos, pos + take));
            streamRem -= take;
            pos += take;
            if (streamRem === 0) streamRem = -2;
          }
          if (streamRem === -2) {
            if (buf.length - pos < 2) {
              streamTail = buf.subarray(pos);
              return;
            }
            if (buf[pos] !== 13 || buf[pos + 1] !== 10) {
              socket.destroy();
              finishStream(new Error("malformed chunked stream"));
              return;
            }
            pos += 2;
            streamRem = -1;
          }
          if (streamRem === -3) {
            if (buf.length - pos < 2) {
              streamTail = buf.subarray(pos);
              return;
            }
            if (buf[pos] === 13 && buf[pos + 1] === 10) {
              socket.destroy();
              finishStream();
              return;
            }
            const end = buf.indexOf(getCrlf2(), pos);
            if (end === -1) {
              const left = buf.subarray(pos);
              if (left.length > MAX_HEAD_BYTES) {
                socket.destroy();
                finishStream(new Error("stream trailer exceeds 64 KiB"));
                return;
              }
              streamTail = left;
              return;
            }
            socket.destroy();
            finishStream();
            return;
          }
        }
      };

      const iterable: AsyncIterable<Uint8Array> = {
        [Symbol.asyncIterator]() {
          return {
            next(): Promise<IteratorResult<Uint8Array>> {
              if (queue.length > 0) return Promise.resolve({ value: queue.shift()!, done: false });
              if (streamClosed) {
                return streamError !== undefined ? Promise.reject(streamError) : Promise.resolve({ value: undefined, done: true });
              }
              return new Promise((res, rej) => {
                waiter = { resolve: res, reject: rej };
              });
            },
            return(): Promise<IteratorResult<Uint8Array>> {
              socket.destroy();
              finishStream();
              return Promise.resolve({ value: undefined, done: true });
            },
          };
        },
      };

      let errorStatus = 0;
      let errorContentLength = -1;
      let errorBuf: GrowBuf | null = null;
      let errorChunkDec: ChunkDecoder | null = null;

      const resolveError = (text: string) => {
        if (settled) return;
        settled = true;
        signal.removeEventListener("abort", onAbort);
        socket.destroy();
        resolve({ status: errorStatus, body: iterable, errorText: text });
      };

      const feedError = (data: Buffer) => {
        if (errorChunkDec) {
          const state = feedChunked(errorChunkDec, data, MAX_ERROR_BODY_BYTES);
          if (state === "invalid") {
            resolveError("");
            return;
          }
          if (state === "too_large") {
            // Stop buffering oversized error bodies and still report the HTTP status.
            resolveError("");
            return;
          }
          if (state === "done" || state === "done_extra") {
            resolveError(errorChunkDec.out.buf.toString("utf8", 0, errorChunkDec.out.len));
          }
          return;
        }
        if (data.length > 0) {
          const need = errorBuf!.len + data.length;
          if (need > MAX_ERROR_BODY_BYTES) {
            resolveError("");
            return;
          }
          growAppend(errorBuf!, data, 0, data.length, MAX_ERROR_BODY_BYTES);
        }
        if (errorContentLength >= 0 && errorBuf!.len >= errorContentLength) {
          resolveError(errorBuf!.buf.toString("utf8", 0, errorContentLength));
        }
      };

      socket.on("data", (chunk: Buffer) => {
        if (errorBuf || errorChunkDec) {
          feedError(chunk);
          return;
        }
        if (settled) {
          feedBody(chunk);
          return;
        }
        headBuf = headBuf === null ? chunk : Buffer.concat([headBuf, chunk]);
        for (;;) {
          const sep = headBuf.indexOf(getCrlf2());
          if (sep === -1) {
            if (headBuf.length > MAX_HEAD_BYTES) failBeforeOpen(new Error("response headers exceed 64 KiB"));
            return;
          }
          if (sep > MAX_HEAD_BYTES) {
            failBeforeOpen(new Error("response headers exceed 64 KiB"));
            return;
          }
          if (!parseHead(headBuf, sep)) {
            failBeforeOpen(new Error("malformed HTTP response"));
            return;
          }
          const status = pStatus;
          const contentLength = pContentLength;
          const isChunked = pChunked;
          const rest = headBuf.subarray(sep + 4);
          if (status >= 100 && status < 200) {
            headBuf = rest.length > 0 ? rest : null;
            if (!headBuf) return;
            continue;
          }
          if (status >= 300 && status < 400) {
            failBeforeOpen(new Error("unexpected redirect"));
            return;
          }
          headBuf = null;
          chunked = isChunked;
          if (status < 200 || status > 299) {
            errorStatus = status;
            errorContentLength = contentLength;
            if (!isChunked && contentLength > MAX_ERROR_BODY_BYTES) {
              // Still report the HTTP status instead of turning an oversized error page into a network error.
              resolveError("");
              return;
            }
            if (isChunked) {
              errorChunkDec = newChunkDecoder();
            } else {
              errorBuf = newGrowBuf();
            }
            feedError(rest);
            return;
          }
          settled = true;
          resolve({ status, body: iterable });
          if (rest.length > 0) feedBody(rest);
          return;
        }
      });

      socket.on("error", (err) => {
        if (!settled) failBeforeOpen(err);
        else finishStream(err);
      });

      socket.on("end", () => {
        if (!settled) {
          if (errorBuf && errorContentLength === -1) {
            resolveError(errorBuf.buf.toString("utf8", 0, errorBuf.len));
            return;
          }
          failBeforeOpen(new Error("unexpected end of response"));
        } else {
          finishStream();
        }
      });

      socket.on("close", () => {
        if (!settled) failBeforeOpen(new Error("socket closed"));
        else finishStream();
      });

      socket.write(`GET ${this.#prefix}${path}${this.#sseHead}`);
    });
  }

  #acquire(): Conn {
    while (this.#free.length > 0) {
      const conn = this.#free.pop()!;
      if (!conn.closed && !conn.socket.destroyed && conn.socket.writable) {
        conn.socket.ref();
        return conn;
      }
    }
    const socket = this.#net.createConnection({ host: this.#host, port: this.#port, noDelay: true });
    const conn: Conn = {
      socket,
      active: undefined,
      idleAt: 0,
      body: null,
      chunkDec: null,
      headEnd: -1,
      status: 0,
      contentLength: -1,
      chunked: false,
      closeAfter: false,
      closed: false,
    };
    socket.on("data", (chunk: Buffer) => this.#onData(conn, chunk));
    socket.on("error", (err: Error) => this.#fail(conn, err));
    socket.on("end", () => this.#onEnd(conn));
    socket.on("close", () => this.#onClose(conn));
    return conn;
  }

  #reset(conn: Conn): void {
    conn.body = null;
    conn.chunkDec = null;
    conn.headEnd = -1;
    conn.status = 0;
    conn.contentLength = -1;
    conn.chunked = false;
    conn.closeAfter = false;
  }

  #finish(conn: Conn, status: number, text: string, close: boolean): void {
    const active = conn.active;
    if (!active) return;
    conn.active = undefined;
    this.#active.delete(conn);
    if (active.onAbort && active.signal) active.signal.removeEventListener("abort", active.onAbort);
    this.#reset(conn);
    if (close || conn.closed || conn.socket.destroyed || this.#free.length >= MAX_IDLE) {
      conn.closed = true;
      conn.socket.destroy();
    } else {
      conn.idleAt = monotonic();
      conn.socket.unref();
      this.#free.push(conn);
      this.#armTimer(conn.idleAt + this.#idleMs);
    }
    if (!active.aborted) {
      if (active.onResponse) {
        try {
          active.resolve(active.onResponse(status, text));
        } catch (err) {
          active.reject(err);
        }
      } else {
        active.resolve({ status, text });
      }
    }
  }

  #fail(conn: Conn, error: unknown): void {
    conn.closed = true;
    const active = conn.active;
    if (active) {
      conn.active = undefined;
      this.#active.delete(conn);
      if (active.onAbort && active.signal) active.signal.removeEventListener("abort", active.onAbort);
      conn.socket.destroy();
      if (active.onError && !active.aborted) active.reject(active.onError(error));
      else active.reject(error);
    } else {
      this.#removeFree(conn);
      conn.socket.destroy();
    }
  }

  #removeFree(conn: Conn): void {
    const idx = this.#free.indexOf(conn);
    if (idx !== -1) this.#free.splice(idx, 1);
  }

  #onEnd(conn: Conn): void {
    const active = conn.active;
    if (!active) {
      conn.closed = true;
      this.#removeFree(conn);
      conn.socket.destroy();
      return;
    }
    // EOF-delimited response (Connection: close without Content-Length or Transfer-Encoding).
    if (conn.headEnd !== -1 && !conn.chunked && conn.contentLength === -1) {
      const text = conn.body ? conn.body.buf.toString("utf8", 0, conn.body.len) : "";
      this.#finish(conn, conn.status, text, true);
      return;
    }
    this.#fail(conn, new Error("socket hang up"));
  }

  #onClose(conn: Conn): void {
    if (conn.active) this.#fail(conn, new Error("socket closed"));
    else {
      conn.closed = true;
      this.#removeFree(conn);
    }
  }

  #feedChunkedBody(conn: Conn, data: Buffer): void {
    const dec = (conn.chunkDec ??= newChunkDecoder());
    const state = feedChunked(dec, data, this.#maxBodyBytes);
    if (state === "invalid") {
      this.#fail(conn, new Error("malformed chunked response"));
      return;
    }
    if (state === "too_large") {
      this.#fail(conn, new Error(`response body exceeds ${this.#maxBodyBytes} bytes`));
      return;
    }
    if (state === "done" || state === "done_extra") {
      this.#finish(conn, conn.status, dec.out.buf.toString("utf8", 0, dec.out.len), conn.closeAfter || state === "done_extra");
    }
  }

  #onData(conn: Conn, chunk: Buffer): void {
    for (;;) {
      if (!conn.active) {
        this.#fail(conn, new Error("unexpected data on idle socket"));
        return;
      }

      // Fast path: entire response (headers + Content-Length body) in a single TCP chunk.
      if (conn.body === null && conn.chunkDec === null && conn.headEnd === -1) {
        const sep = chunk.indexOf(getCrlf2());
        if (sep !== -1) {
          if (sep > MAX_HEAD_BYTES) {
            this.#fail(conn, new Error("response headers exceed 64 KiB"));
            return;
          }
          if (!parseHead(chunk, sep)) {
            this.#fail(conn, new Error("malformed HTTP response"));
            return;
          }
          const status = pStatus;
          const contentLength = pContentLength;
          const chunked = pChunked;
          const closeAfter = pCloseAfter;
          if (status >= 100 && status < 200) {
            chunk = chunk.subarray(sep + 4);
            if (chunk.length === 0) return;
            continue;
          }
          if (status >= 300 && status < 400) {
            this.#fail(conn, new Error("unexpected redirect"));
            return;
          }
          if (status === 204 || status === 304) {
            this.#finish(conn, status, "", closeAfter || chunk.length > sep + 4);
            return;
          }
          if (!chunked && contentLength > this.#maxBodyBytes) {
            this.#fail(conn, new Error(`response body exceeds ${this.#maxBodyBytes} bytes`));
            return;
          }
          const bodyStart = sep + 4;
          if (!chunked && contentLength >= 0) {
            const bodyEnd = bodyStart + contentLength;
            if (chunk.length === bodyEnd) {
              this.#finish(conn, status, chunk.toString("utf8", bodyStart, bodyEnd), closeAfter);
              return;
            }
            if (chunk.length > bodyEnd) {
              this.#finish(conn, status, chunk.toString("utf8", bodyStart, bodyEnd), true);
              return;
            }
          }
          const bodyPart = chunk.subarray(bodyStart);
          conn.headEnd = 0;
          conn.status = status;
          conn.contentLength = contentLength;
          conn.chunked = chunked;
          conn.closeAfter = closeAfter;
          if (chunked) {
            this.#feedChunkedBody(conn, bodyPart);
            return;
          }
          if (contentLength === -1 && bodyPart.length > this.#maxBodyBytes) {
            this.#fail(conn, new Error(`response body exceeds ${this.#maxBodyBytes} bytes`));
            return;
          }
          const gb = newGrowBuf();
          growAppend(gb, bodyPart, 0, bodyPart.length, contentLength >= 0 ? contentLength : this.#maxBodyBytes);
          conn.body = gb;
          return;
        }
        if (chunk.length > MAX_HEAD_BYTES) {
          this.#fail(conn, new Error("response headers exceed 64 KiB"));
          return;
        }
        const gb = newGrowBuf();
        growAppend(gb, chunk, 0, chunk.length, MAX_HEAD_BYTES + 4);
        conn.body = gb;
        return;
      }

      // Multi-chunk path: if we are already decoding a chunked body, feed directly (O(N), bounded buffers).
      if (conn.headEnd !== -1 && conn.chunked) {
        this.#feedChunkedBody(conn, chunk);
        return;
      }

      // Multi-chunk path: accumulating headers or Content-Length / EOF body in a single growing Buffer.
      if (conn.headEnd === -1) {
        const gb = conn.body!;
        const prevLen = gb.len;
        if (prevLen + chunk.length > MAX_HEAD_BYTES + 4 && gb.buf.subarray(0, prevLen).indexOf(getCrlf2()) === -1) {
          // Still check across the boundary of the incoming chunk in case \r\n\r\n ends before MAX_HEAD_BYTES.
          const tailKeep = Math.min(chunk.length, MAX_HEAD_BYTES + 4 - prevLen);
          if (tailKeep > 0) growAppend(gb, chunk, 0, tailKeep, MAX_HEAD_BYTES + 4);
          const sepCheck = gb.buf.subarray(0, gb.len).indexOf(getCrlf2(), Math.max(0, prevLen - 3));
          if (sepCheck === -1 || sepCheck > MAX_HEAD_BYTES) {
            this.#fail(conn, new Error("response headers exceed 64 KiB"));
            return;
          }
          // Rare: header ended right at the boundary and body spilled past MAX_HEAD_BYTES + 4.
          const restFromChunk = chunk.subarray(tailKeep);
          const full = Buffer.concat([gb.buf.subarray(0, gb.len), restFromChunk]);
          conn.body = null;
          chunk = full;
          continue;
        }
        growAppend(gb, chunk, 0, chunk.length, MAX_HEAD_BYTES + 4);
        const view = gb.buf.subarray(0, gb.len);
        const sep = view.indexOf(getCrlf2(), Math.max(0, prevLen - 3));
        if (sep === -1) {
          if (gb.len > MAX_HEAD_BYTES) {
            this.#fail(conn, new Error("response headers exceed 64 KiB"));
            return;
          }
          return;
        }
        if (sep > MAX_HEAD_BYTES) {
          this.#fail(conn, new Error("response headers exceed 64 KiB"));
          return;
        }
        if (!parseHead(view, sep)) {
          this.#fail(conn, new Error("malformed HTTP response"));
          return;
        }
        const status = pStatus;
        const contentLength = pContentLength;
        const chunked = pChunked;
        const closeAfter = pCloseAfter;
        if (status >= 100 && status < 200) {
          conn.body = null;
          chunk = view.subarray(sep + 4);
          if (chunk.length === 0) return;
          continue;
        }
        if (status >= 300 && status < 400) {
          this.#fail(conn, new Error("unexpected redirect"));
          return;
        }
        if (status === 204 || status === 304) {
          this.#finish(conn, status, "", closeAfter || view.length > sep + 4);
          return;
        }
        if (!chunked && contentLength > this.#maxBodyBytes) {
          this.#fail(conn, new Error(`response body exceeds ${this.#maxBodyBytes} bytes`));
          return;
        }
        const bodyPart = view.subarray(sep + 4);
        conn.headEnd = 0;
        conn.status = status;
        conn.contentLength = contentLength;
        conn.chunked = chunked;
        conn.closeAfter = closeAfter;
        if (chunked) {
          conn.body = null;
          this.#feedChunkedBody(conn, bodyPart);
          return;
        }
        if (contentLength >= 0 && bodyPart.length >= contentLength) {
          this.#finish(conn, status, bodyPart.toString("utf8", 0, contentLength), closeAfter || bodyPart.length > contentLength);
          return;
        }
        if (contentLength === -1 && bodyPart.length > this.#maxBodyBytes) {
          this.#fail(conn, new Error(`response body exceeds ${this.#maxBodyBytes} bytes`));
          return;
        }
        const bodyGb = newGrowBuf();
        growAppend(bodyGb, bodyPart, 0, bodyPart.length, contentLength >= 0 ? contentLength : this.#maxBodyBytes);
        conn.body = bodyGb;
        return;
      }

      const gb = conn.body!;
      if (conn.contentLength >= 0) {
        const remaining = conn.contentLength - gb.len;
        const take = chunk.length < remaining ? chunk.length : remaining;
        if (take > 0) growAppend(gb, chunk, 0, take, conn.contentLength);
        if (gb.len >= conn.contentLength) {
          this.#finish(conn, conn.status, gb.buf.toString("utf8", 0, conn.contentLength), conn.closeAfter || chunk.length > remaining);
        }
        return;
      }
      // EOF-delimited body cap.
      if (gb.len + chunk.length > this.#maxBodyBytes) {
        this.#fail(conn, new Error(`response body exceeds ${this.#maxBodyBytes} bytes`));
        return;
      }
      growAppend(gb, chunk, 0, chunk.length, this.#maxBodyBytes);
      return;
    }
  }

  #armTimer(at: number): void {
    if (at >= this.#timerAt) return;
    if (this.#timer !== undefined) clearTimeout(this.#timer);
    this.#timerAt = at;
    const wait = Math.max(1, Math.ceil(at - monotonic()));
    this.#timer = setTimeout(() => this.#tick(), wait);
    this.#timer.unref();
  }

  #tick(): void {
    this.#timer = undefined;
    this.#timerAt = Infinity;
    const now = monotonic();
    let next = Infinity;
    for (const conn of this.#active) {
      const active = conn.active;
      if (!active) continue;
      if (active.deadline <= now) {
        this.#fail(conn, new Error(`no answer in ${Math.round(active.timeoutMs)} ms`));
      } else if (active.deadline < next) {
        next = active.deadline;
      }
    }
    for (let i = this.#free.length - 1; i >= 0; i--) {
      const conn = this.#free[i]!;
      const expireAt = conn.idleAt + this.#idleMs;
      if (expireAt <= now) {
        this.#free.splice(i, 1);
        conn.closed = true;
        conn.socket.destroy();
      } else if (expireAt < next) {
        next = expireAt;
      }
    }
    if (next < Infinity) this.#armTimer(next);
  }
}

let emptyBuf: Buffer | undefined;
function getEmptyBuf(): Buffer {
  return (emptyBuf ??= Buffer.alloc(0));
}

function newGrowBuf(): GrowBuf {
  return { buf: getEmptyBuf(), len: 0 };
}

function growAppend(gb: GrowBuf, data: Buffer, start: number, end: number, maxBytes: number): void {
  const add = end - start;
  if (add <= 0) return;
  const need = gb.len + add;
  if (need > gb.buf.length) {
    let cap = gb.buf.length || 4096;
    while (cap < need && cap < maxBytes) cap = Math.min(maxBytes, cap * 2);
    if (cap < need) cap = need;
    const next = Buffer.allocUnsafe(cap);
    if (gb.len > 0) gb.buf.copy(next, 0, 0, gb.len);
    gb.buf = next;
  }
  data.copy(gb.buf, gb.len, start, end);
  gb.len = need;
}

function newChunkDecoder(): ChunkDecoder {
  return { out: newGrowBuf(), rem: -1, tail: null };
}

/**
 * Incrementally decodes HTTP/1.1 chunked transfer encoding into a single doubling Buffer
 * (O(N) time and bounded heap even for 1-byte chunks).
 * Enforces `MAX_HEAD_BYTES` on chunk headers/trailers and `maxBodyBytes` on decoded body length.
 */
function feedChunked(dec: ChunkDecoder, data: Buffer, maxBodyBytes: number): "more" | "done" | "done_extra" | "invalid" | "too_large" {
  const buf = dec.tail ? (data.length > 0 ? Buffer.concat([dec.tail, data]) : dec.tail) : data;
  dec.tail = null;
  let pos = 0;
  for (;;) {
    if (dec.rem === -1) {
      const crlf = buf.indexOf("\r\n", pos);
      if (crlf === -1) {
        const left = buf.subarray(pos);
        if (left.length > MAX_HEAD_BYTES) return "too_large";
        dec.tail = left.length > 0 ? left : null;
        return "more";
      }
      if (crlf - pos > MAX_HEAD_BYTES) return "too_large";
      const size = parseChunkSize(buf, pos, crlf);
      if (size < 0) return "invalid";
      pos = crlf + 2;
      if (size === 0) {
        dec.rem = -3;
        continue;
      }
      if (dec.out.len + size > maxBodyBytes) return "too_large";
      dec.rem = size;
    }
    if (dec.rem > 0) {
      const avail = buf.length - pos;
      if (avail === 0) return "more";
      const take = avail < dec.rem ? avail : dec.rem;
      growAppend(dec.out, buf, pos, pos + take, maxBodyBytes);
      dec.rem -= take;
      pos += take;
      if (dec.rem === 0) dec.rem = -2;
    }
    if (dec.rem === -2) {
      if (buf.length - pos < 2) {
        dec.tail = buf.subarray(pos);
        return "more";
      }
      if (buf[pos] !== 13 || buf[pos + 1] !== 10) return "invalid";
      pos += 2;
      dec.rem = -1;
    }
    if (dec.rem === -3) {
      if (buf.length - pos < 2) {
        dec.tail = buf.subarray(pos);
        return "more";
      }
      if (buf[pos] === 13 && buf[pos + 1] === 10) {
        pos += 2;
        return pos < buf.length ? "done_extra" : "done";
      }
      const end = buf.indexOf(getCrlf2(), pos);
      if (end === -1) {
        const left = buf.subarray(pos);
        if (left.length > MAX_HEAD_BYTES) return "too_large";
        dec.tail = left;
        return "more";
      }
      pos = end + 4;
      return pos < buf.length ? "done_extra" : "done";
    }
  }
}

/** Zero-allocation HTTP/1.x status line and header scanner. Populates module-level scratch vars. */
function parseHead(buf: Buffer, sep: number): boolean {
  if (sep < 12) return false;
  // "HTTP/1.x NNN"
  if (buf[0] !== 72 || buf[1] !== 84 || buf[2] !== 84 || buf[3] !== 80 || buf[4] !== 47 || buf[8] !== 32) return false;
  const d0 = buf[9]! - 48;
  const d1 = buf[10]! - 48;
  const d2 = buf[11]! - 48;
  if (d0 < 0 || d0 > 9 || d1 < 0 || d1 > 9 || d2 < 0 || d2 > 9) return false;
  const status = d0 * 100 + d1 * 10 + d2;
  const http10 = buf[5] === 49 && buf[6] === 46 && buf[7] === 48;

  let contentLength = -1;
  let chunked = false;
  let closeAfter = http10;

  let pos = buf.indexOf(10, 12); // '\n' after status line
  if (pos === -1 || pos > sep) {
    pStatus = status;
    pContentLength = contentLength;
    pChunked = chunked;
    pCloseAfter = closeAfter;
    return true;
  }
  pos++;

  while (pos < sep) {
    let lineEnd = buf.indexOf(10, pos);
    if (lineEnd === -1 || lineEnd > sep) lineEnd = sep;
    const end = lineEnd > pos && buf[lineEnd - 1] === 13 ? lineEnd - 1 : lineEnd;
    const colon = buf.indexOf(58, pos); // ':'
    if (colon !== -1 && colon < end) {
      const nameLen = colon - pos;
      let valStart = colon + 1;
      while (valStart < end && (buf[valStart] === 32 || buf[valStart] === 9)) valStart++;
      let valEnd = end;
      while (valEnd > valStart && (buf[valEnd - 1] === 32 || buf[valEnd - 1] === 9)) valEnd--;
      if (nameLen === 14 && matchAsciiLower(buf, pos, "content-length")) {
        if (valStart >= valEnd) return false;
        let n = 0;
        for (let i = valStart; i < valEnd; i++) {
          const c = buf[i]! - 48;
          if (c < 0 || c > 9) return false;
          n = n * 10 + c;
          if (n > Number.MAX_SAFE_INTEGER) return false;
        }
        if (contentLength !== -1 && contentLength !== n) return false;
        contentLength = n;
      } else if (nameLen === 17 && matchAsciiLower(buf, pos, "transfer-encoding")) {
        if (containsAsciiLower(buf, valStart, valEnd, "chunked")) chunked = true;
      } else if (nameLen === 10 && matchAsciiLower(buf, pos, "connection")) {
        if (containsAsciiLower(buf, valStart, valEnd, "close")) closeAfter = true;
        else if (http10 && containsAsciiLower(buf, valStart, valEnd, "keep-alive")) closeAfter = false;
      }
    }
    pos = lineEnd + 1;
  }

  pStatus = status;
  pContentLength = contentLength;
  pChunked = chunked;
  pCloseAfter = closeAfter;
  return true;
}

function matchAsciiLower(buf: Buffer, offset: number, lower: string): boolean {
  for (let i = 0; i < lower.length; i++) {
    let b = buf[offset + i]!;
    if (b >= 65 && b <= 90) b += 32;
    if (b !== lower.charCodeAt(i)) return false;
  }
  return true;
}

function containsAsciiLower(buf: Buffer, start: number, end: number, needle: string): boolean {
  const len = needle.length;
  for (let i = start; i + len <= end; i++) {
    if (matchAsciiLower(buf, i, needle)) return true;
  }
  return false;
}

function parseChunkSize(buf: Buffer, start: number, end: number): number {
  let n = 0;
  let digits = 0;
  for (let i = start; i < end; i++) {
    const b = buf[i]!;
    if (b === 59 || b === 32 || b === 9) break; // ';' or whitespace
    let d: number;
    if (b >= 48 && b <= 57) d = b - 48;
    else if (b >= 97 && b <= 102) d = b - 87;
    else if (b >= 65 && b <= 70) d = b - 55;
    else return -1;
    n = n * 16 + d;
    if (n > Number.MAX_SAFE_INTEGER) return -1;
    digits++;
  }
  return digits > 0 ? n : -1;
}
