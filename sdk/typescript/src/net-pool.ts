import type * as Net from "node:net";
import { monotonic } from "./time.ts";

/** Close idle sockets well before the server's 65 s idle limit. */
const IDLE_MS = 30_000;
/** Cap idle pooled sockets so bursts don't hold descriptors forever. */
const MAX_IDLE = 64;
/** Cap cached static header prefixes so dynamic paths (e.g. /v1/jobs/{id}) stay bounded. */
const MAX_HEAD_CACHE = 32;
const CRLF2 = Buffer.from("\r\n\r\n");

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
  deadline: number;
  signal: AbortSignal | undefined;
  onAbort: (() => void) | undefined;
  aborted: boolean;
}

interface Conn {
  socket: Net.Socket;
  active: ActiveReq | undefined;
  idleAt: number;
  chunks: Buffer[] | null;
  chunksBytes: number;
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

  constructor(net: typeof Net, host: string, port: number, hostHeader: string, prefix: string, token: string | undefined) {
    this.#net = net;
    this.#host = host;
    this.#port = port;
    this.#prefix = prefix;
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
      const active: ActiveReq = { resolve, reject, onResponse, onError, deadline, signal, onAbort: undefined, aborted: false };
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
      let chunkBuf: Buffer = Buffer.alloc(0);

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
        chunkBuf = chunkBuf.length === 0 ? data : Buffer.concat([chunkBuf, data]);
        for (;;) {
          const crlf = chunkBuf.indexOf("\r\n");
          if (crlf === -1) return;
          const size = parseChunkSize(chunkBuf, 0, crlf);
          if (size < 0) {
            socket.destroy();
            finishStream(new Error("malformed chunked stream"));
            return;
          }
          if (size === 0) {
            if (chunkBuf.length < crlf + 4) return;
            socket.destroy();
            finishStream();
            return;
          }
          const end = crlf + 2 + size;
          if (chunkBuf.length < end + 2) return;
          pushChunk(chunkBuf.subarray(crlf + 2, end));
          chunkBuf = chunkBuf.subarray(end + 2);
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

      let errorChunks: Buffer[] | undefined;
      let errorStatus = 0;
      let errorContentLength = -1;

      socket.on("data", (chunk: Buffer) => {
        if (errorChunks) {
          errorChunks.push(chunk);
          if (errorContentLength >= 0) {
            let total = 0;
            for (const c of errorChunks) total += c.length;
            if (total >= errorContentLength) {
              const text = Buffer.concat(errorChunks).toString("utf8", 0, errorContentLength);
              settled = true;
              signal.removeEventListener("abort", onAbort);
              socket.destroy();
              resolve({ status: errorStatus, body: iterable, errorText: text });
            }
          }
          return;
        }
        if (settled) {
          feedBody(chunk);
          return;
        }
        headBuf = headBuf === null ? chunk : Buffer.concat([headBuf, chunk]);
        const sep = headBuf.indexOf(CRLF2);
        if (sep === -1) return;
        if (!parseHead(headBuf, sep)) {
          failBeforeOpen(new Error("malformed HTTP response"));
          return;
        }
        const status = pStatus;
        const contentLength = pContentLength;
        const isChunked = pChunked;
        if (status >= 300 && status < 400) {
          failBeforeOpen(new Error("unexpected redirect"));
          return;
        }
        const rest = headBuf.subarray(sep + 4);
        headBuf = null;
        chunked = isChunked;
        if (status < 200 || status > 299) {
          errorStatus = status;
          errorContentLength = contentLength;
          errorChunks = rest.length > 0 ? [rest] : [];
          if (errorContentLength >= 0 && rest.length >= errorContentLength) {
            settled = true;
            signal.removeEventListener("abort", onAbort);
            socket.destroy();
            resolve({ status: errorStatus, body: iterable, errorText: rest.toString("utf8", 0, errorContentLength) });
          }
          return;
        }
        settled = true;
        resolve({ status, body: iterable });
        if (rest.length > 0) feedBody(rest);
      });

      socket.on("error", (err) => {
        if (!settled) failBeforeOpen(err);
        else finishStream(err);
      });

      socket.on("end", () => {
        if (errorChunks && !settled) {
          settled = true;
          signal.removeEventListener("abort", onAbort);
          const raw = Buffer.concat(errorChunks);
          const decoded = chunked ? decodeChunked(raw) : undefined;
          const text = decoded && decoded !== "invalid" ? decoded.body.toString("utf8") : raw.toString("utf8");
          resolve({ status: errorStatus, body: iterable, errorText: text });
          return;
        }
        if (!settled) failBeforeOpen(new Error("unexpected end of response"));
        else finishStream();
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
      chunks: null,
      chunksBytes: 0,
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
    conn.chunks = null;
    conn.chunksBytes = 0;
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
      this.#armTimer(conn.idleAt + IDLE_MS);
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
      const buf = conn.chunks ? (conn.chunks.length === 1 ? conn.chunks[0]! : Buffer.concat(conn.chunks, conn.chunksBytes)) : Buffer.alloc(0);
      this.#finish(conn, conn.status, buf.toString("utf8"), true);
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

  #onData(conn: Conn, chunk: Buffer): void {
    if (!conn.active) {
      this.#fail(conn, new Error("unexpected data on idle socket"));
      return;
    }

    // Fast path: entire response (headers + Content-Length body) in a single TCP chunk.
    if (conn.chunks === null && conn.headEnd === -1) {
      const sep = chunk.indexOf(CRLF2);
      if (sep !== -1) {
        if (!parseHead(chunk, sep)) {
          this.#fail(conn, new Error("malformed HTTP response"));
          return;
        }
        const status = pStatus;
        const contentLength = pContentLength;
        const chunked = pChunked;
        const closeAfter = pCloseAfter;
        if (status >= 100 && status < 200) {
          const rest = chunk.subarray(sep + 4);
          if (rest.length > 0) this.#onData(conn, rest);
          return;
        }
        if (status >= 300 && status < 400) {
          this.#fail(conn, new Error("unexpected redirect"));
          return;
        }
        if (status === 204 || status === 304) {
          this.#finish(conn, status, "", closeAfter || chunk.length > sep + 4);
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
        if (chunked) {
          const decoded = decodeChunked(chunk, bodyStart);
          if (decoded === "invalid") {
            this.#fail(conn, new Error("malformed chunked response"));
            return;
          }
          if (decoded !== undefined) {
            this.#finish(conn, status, decoded.body.toString("utf8"), closeAfter || decoded.end !== chunk.length);
            return;
          }
        }
        const bodyPart = chunk.subarray(bodyStart);
        conn.headEnd = 0;
        conn.status = status;
        conn.contentLength = contentLength;
        conn.chunked = chunked;
        conn.closeAfter = closeAfter;
        conn.chunks = bodyPart.length > 0 ? [bodyPart] : [];
        conn.chunksBytes = bodyPart.length;
        return;
      }
      conn.chunks = [chunk];
      conn.chunksBytes = chunk.length;
      return;
    }

    // Slow path: multi-chunk response.
    conn.chunks!.push(chunk);
    conn.chunksBytes += chunk.length;

    if (conn.headEnd === -1) {
      const buf = Buffer.concat(conn.chunks!, conn.chunksBytes);
      const sep = buf.indexOf(CRLF2);
      if (sep === -1) {
        conn.chunks = [buf];
        return;
      }
      if (!parseHead(buf, sep)) {
        this.#fail(conn, new Error("malformed HTTP response"));
        return;
      }
      const status = pStatus;
      const contentLength = pContentLength;
      const chunked = pChunked;
      const closeAfter = pCloseAfter;
      if (status >= 100 && status < 200) {
        conn.chunks = null;
        conn.chunksBytes = 0;
        const rest = buf.subarray(sep + 4);
        if (rest.length > 0) this.#onData(conn, rest);
        return;
      }
      if (status >= 300 && status < 400) {
        this.#fail(conn, new Error("unexpected redirect"));
        return;
      }
      if (status === 204 || status === 304) {
        this.#finish(conn, status, "", closeAfter || buf.length > sep + 4);
        return;
      }
      const bodyPart = buf.subarray(sep + 4);
      conn.headEnd = 0;
      conn.status = status;
      conn.contentLength = contentLength;
      conn.chunked = chunked;
      conn.closeAfter = closeAfter;
      conn.chunks = bodyPart.length > 0 ? [bodyPart] : [];
      conn.chunksBytes = bodyPart.length;
    }

    if (!conn.chunked && conn.contentLength >= 0) {
      if (conn.chunksBytes >= conn.contentLength) {
        const buf = conn.chunks!.length === 1 ? conn.chunks![0]! : Buffer.concat(conn.chunks!, conn.chunksBytes);
        this.#finish(conn, conn.status, buf.toString("utf8", 0, conn.contentLength), conn.closeAfter || conn.chunksBytes > conn.contentLength);
      }
      return;
    }
    if (conn.chunked) {
      const buf = conn.chunks!.length === 1 ? conn.chunks![0]! : Buffer.concat(conn.chunks!, conn.chunksBytes);
      conn.chunks = [buf];
      const decoded = decodeChunked(buf, 0);
      if (decoded === "invalid") {
        this.#fail(conn, new Error("malformed chunked response"));
        return;
      }
      if (decoded !== undefined) {
        this.#finish(conn, conn.status, decoded.body.toString("utf8"), conn.closeAfter || decoded.end !== buf.length);
      }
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
        this.#fail(conn, new Error("no answer in time"));
      } else if (active.deadline < next) {
        next = active.deadline;
      }
    }
    for (let i = this.#free.length - 1; i >= 0; i--) {
      const conn = this.#free[i]!;
      const expireAt = conn.idleAt + IDLE_MS;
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
        let n = 0;
        let valid = valStart < valEnd;
        for (let i = valStart; i < valEnd; i++) {
          const c = buf[i]! - 48;
          if (c < 0 || c > 9) {
            valid = false;
            break;
          }
          n = n * 10 + c;
        }
        if (valid) contentLength = n;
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
    digits++;
  }
  return digits > 0 ? n : -1;
}

/** Decodes a complete HTTP/1.1 chunked body starting at `offset`, or returns `undefined` if incomplete. */
function decodeChunked(buf: Buffer, offset = 0): { body: Buffer; end: number } | "invalid" | undefined {
  const parts: Buffer[] = [];
  let total = 0;
  let pos = offset;
  for (;;) {
    const crlf = buf.indexOf("\r\n", pos);
    if (crlf === -1) return undefined;
    const size = parseChunkSize(buf, pos, crlf);
    if (size < 0) return "invalid";
    pos = crlf + 2;
    if (size === 0) {
      // Must see terminating CRLF (either immediately or after trailer headers).
      if (pos + 2 <= buf.length && buf[pos] === 13 && buf[pos + 1] === 10) {
        return { body: parts.length === 1 ? parts[0]! : Buffer.concat(parts, total), end: pos + 2 };
      }
      const end = buf.indexOf(CRLF2, pos - 2);
      if (end === -1) return undefined;
      return { body: parts.length === 1 ? parts[0]! : Buffer.concat(parts, total), end: end + 4 };
    }
    const end = pos + size;
    if (end + 2 > buf.length) return undefined;
    if (buf[end] !== 13 || buf[end + 1] !== 10) return "invalid";
    parts.push(buf.subarray(pos, end));
    total += size;
    pos = end + 2;
  }
}
