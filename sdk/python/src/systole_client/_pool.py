from __future__ import annotations

import asyncio
import socket
import urllib.parse
from collections.abc import AsyncIterator

from .errors import SystoleError

# Close idle sockets well before the server's 65 s idle limit.
_IDLE_S = 30.0
_MAX_IDLE = 64
_MAX_CONNS = 100
_MAX_HEAD_CACHE = 32
_MAX_HEAD_BYTES = 64 * 1024
# Server MAX_CLAIM_BYTES / MAX_PART_BYTES (16 MiB) + 1 MiB payload + JSON framing overhead.
_MAX_CLAIM_RESPONSE_BYTES = 20 * 1024 * 1024
# Server SSE FRAME_BYTES is 8 KiB; cap an unfinished chunk or stream error body at 64 KiB.
_MAX_STREAM_CHUNK_BYTES = 64 * 1024
_ACCEPT_JSON = "application/json"


def _parse_chunk_size(raw: bytes) -> int | None:
    """Parse a strict HTTP/1.1 hexadecimal chunk size (ASCII hex digits only, no signs/underscores)."""
    if not raw or len(raw) > 16:
        return None
    val = 0
    for b in raw:
        if 48 <= b <= 57:
            val = (val << 4) | (b - 48)
        elif 65 <= b <= 70:
            val = (val << 4) | (b - 55)
        elif 97 <= b <= 102:
            val = (val << 4) | (b - 87)
        else:
            return None
    return val


def _parse_head(buf: bytes | bytearray, sep: int) -> tuple[int, int, bool, bool, bytes] | None:
    """Parse HTTP/1.x status line and relevant headers.

    Returns `(status, content_length, chunked, close_after, content_type)` or `None` if malformed.
    """
    if sep < 12 or buf[:5] != b"HTTP/" or buf[8] != 32:
        return None
    d0 = buf[9] - 48
    d1 = buf[10] - 48
    d2 = buf[11] - 48
    if not (0 <= d0 <= 9 and 0 <= d1 <= 9 and 0 <= d2 <= 9):
        return None
    status = d0 * 100 + d1 * 10 + d2
    http10 = buf[5] == 49 and buf[6] == 46 and buf[7] == 48
    content_length = -1
    chunked = False
    close_after = http10
    content_type = b""

    pos = buf.find(b"\n", 12, sep)
    if pos == -1:
        return status, content_length, chunked, close_after, content_type
    pos += 1
    while pos < sep:
        line_end = buf.find(b"\n", pos, sep)
        if line_end == -1:
            line_end = sep
        end = line_end - 1 if line_end > pos and buf[line_end - 1] == 13 else line_end
        colon = buf.find(b":", pos, end)
        if colon != -1:
            name_len = colon - pos
            if name_len == 14 and bytes(buf[pos:colon]).lower() == b"content-length":
                val = bytes(buf[colon + 1 : end]).strip()
                if not val or len(val) > 20 or not all(48 <= b <= 57 for b in val):
                    return None
                n = int(val)
                if content_length != -1 and content_length != n:
                    return None
                content_length = n
            elif name_len == 17 and bytes(buf[pos:colon]).lower() == b"transfer-encoding":
                if b"chunked" in bytes(buf[colon + 1 : end]).lower():
                    chunked = True
            elif name_len == 10 and bytes(buf[pos:colon]).lower() == b"connection":
                val = bytes(buf[colon + 1 : end]).lower()
                if b"close" in val:
                    close_after = True
                elif http10 and b"keep-alive" in val:
                    close_after = False
            elif name_len == 12 and bytes(buf[pos:colon]).lower() == b"content-type":
                content_type = bytes(buf[colon + 1 : end]).strip()
        pos = line_end + 1
    return status, content_length, chunked, close_after, content_type


class _ChunkDecoder:
    """Incremental HTTP/1.1 chunked decoder (O(N), avoids re-joining earlier chunks)."""

    __slots__ = ("parts", "decoded_bytes", "rem", "tail")

    def __init__(self) -> None:
        self.parts: list[bytes] = []
        self.decoded_bytes = 0
        # -1 = size line, >0 = remaining payload bytes, -2 = CRLF after payload, -3 = trailer end after 0\r\n
        self.rem = -1
        self.tail = b""

    def feed(self, data: bytes, max_body_bytes: int) -> str:
        buf = self.tail + data if self.tail else data
        self.tail = b""
        pos = 0
        n = len(buf)
        while True:
            if self.rem == -1:
                crlf = buf.find(b"\r\n", pos)
                if crlf == -1:
                    left = buf[pos:]
                    if len(left) > _MAX_HEAD_BYTES:
                        return "too_large"
                    self.tail = left
                    return "more"
                if crlf - pos > _MAX_HEAD_BYTES:
                    return "too_large"
                size_field = buf[pos:crlf].split(b";", 1)[0].strip()
                size = _parse_chunk_size(size_field)
                if size is None:
                    return "invalid"
                pos = crlf + 2
                if size == 0:
                    self.rem = -3
                    continue
                if self.decoded_bytes + size > max_body_bytes:
                    return "too_large"
                self.rem = size
            if self.rem > 0:
                avail = n - pos
                if avail == 0:
                    return "more"
                take = avail if avail < self.rem else self.rem
                self.parts.append(buf[pos : pos + take])
                self.decoded_bytes += take
                self.rem -= take
                pos += take
                if self.rem == 0:
                    self.rem = -2
            if self.rem == -2:
                if n - pos < 2:
                    self.tail = buf[pos:]
                    return "more"
                if buf[pos] != 13 or buf[pos + 1] != 10:
                    return "invalid"
                pos += 2
                self.rem = -1
            if self.rem == -3:
                if n - pos < 2:
                    self.tail = buf[pos:]
                    return "more"
                if buf[pos] == 13 and buf[pos + 1] == 10:
                    pos += 2
                    return "done_extra" if pos < n else "done"
                end = buf.find(b"\r\n\r\n", pos)
                if end == -1:
                    left = buf[pos:]
                    if len(left) > _MAX_HEAD_BYTES:
                        return "too_large"
                    self.tail = left
                    return "more"
                pos = end + 4
                return "done_extra" if pos < n else "done"

    def body(self) -> bytes:
        return self.parts[0] if len(self.parts) == 1 else b"".join(self.parts)


class _Conn(asyncio.Protocol):
    __slots__ = (
        "pool",
        "transport",
        "future",
        "idle_at",
        "buf",
        "chunk_dec",
        "head_end",
        "status",
        "content_length",
        "chunked",
        "close_after",
        "closed",
    )

    def __init__(self, pool: HttpPool):
        self.pool = pool
        self.transport: asyncio.Transport | None = None
        self.future: asyncio.Future[tuple[int, bytes]] | None = None
        self.idle_at = 0.0
        self.buf: bytearray | None = None
        self.chunk_dec: _ChunkDecoder | None = None
        self.head_end = -1
        self.status = 0
        self.content_length = -1
        self.chunked = False
        self.close_after = False
        self.closed = False

    def connection_made(self, transport: asyncio.BaseTransport) -> None:
        self.transport = transport  # type: ignore[assignment]
        sock = transport.get_extra_info("socket")
        if sock is not None:
            try:
                sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
            except OSError:
                pass

    def _reset(self) -> None:
        self.buf = None
        self.chunk_dec = None
        self.head_end = -1
        self.status = 0
        self.content_length = -1
        self.chunked = False
        self.close_after = False

    def _finish(self, status: int, body: bytes, close: bool) -> None:
        fut = self.future
        self.future = None
        self._reset()
        self.pool._release(self, close)
        if fut is not None and not fut.done():
            fut.set_result((status, body))

    def _fail(self, error: Exception) -> None:
        self.closed = True
        fut = self.future
        self.future = None
        self._reset()
        self.pool._drop(self)
        if self.transport is not None:
            self.transport.close()
        if fut is not None and not fut.done():
            fut.set_exception(error)

    def _feed_chunked(self, data: bytes) -> None:
        if self.chunk_dec is None:
            self.chunk_dec = _ChunkDecoder()
        state = self.chunk_dec.feed(data, _MAX_CLAIM_RESPONSE_BYTES)
        if state == "invalid":
            self._fail(OSError("malformed chunked response"))
            return
        if state == "too_large":
            self._fail(OSError("response body exceeds limit"))
            return
        if state in ("done", "done_extra"):
            self._finish(self.status, self.chunk_dec.body(), self.close_after or state == "done_extra")

    def data_received(self, data: bytes) -> None:
        while True:
            if self.future is None:
                self._fail(OSError("unexpected data on idle socket"))
                return

            # Fast path: complete headers + Content-Length body in a single read.
            if self.buf is None and self.chunk_dec is None and self.head_end == -1:
                sep = data.find(b"\r\n\r\n")
                if sep != -1:
                    if sep > _MAX_HEAD_BYTES:
                        self._fail(OSError("response headers exceed 64 KiB"))
                        return
                    parsed = _parse_head(data, sep)
                    if parsed is None:
                        self._fail(OSError("malformed HTTP response"))
                        return
                    status, content_length, chunked, close_after, _ = parsed
                    if 100 <= status < 200:
                        data = data[sep + 4 :]
                        if not data:
                            return
                        continue
                    if status in (204, 304):
                        self._finish(status, b"", close_after or len(data) > sep + 4)
                        return
                    if not chunked and content_length > _MAX_CLAIM_RESPONSE_BYTES:
                        self._fail(OSError("response body exceeds limit"))
                        return
                    body_start = sep + 4
                    if not chunked and content_length >= 0:
                        body_end = body_start + content_length
                        if len(data) >= body_end:
                            self._finish(status, data[body_start:body_end], close_after or len(data) > body_end)
                            return
                    self.head_end = 0
                    self.status = status
                    self.content_length = content_length
                    self.chunked = chunked
                    self.close_after = close_after
                    rest = data[body_start:]
                    if chunked:
                        self._feed_chunked(rest)
                        return
                    if content_length == -1 and len(rest) > _MAX_CLAIM_RESPONSE_BYTES:
                        self._fail(OSError("response body exceeds limit"))
                        return
                    self.buf = bytearray(rest)
                    return
                if len(data) > _MAX_HEAD_BYTES:
                    self._fail(OSError("response headers exceed 64 KiB"))
                    return
                self.buf = bytearray(data)
                return

            if self.head_end != -1 and self.chunked:
                self._feed_chunked(data)
                return

            assert self.buf is not None
            self.buf.extend(data)
            if self.head_end == -1:
                sep = self.buf.find(b"\r\n\r\n")
                if sep == -1:
                    if len(self.buf) > _MAX_HEAD_BYTES:
                        self._fail(OSError("response headers exceed 64 KiB"))
                    return
                if sep > _MAX_HEAD_BYTES:
                    self._fail(OSError("response headers exceed 64 KiB"))
                    return
                parsed = _parse_head(self.buf, sep)
                if parsed is None:
                    self._fail(OSError("malformed HTTP response"))
                    return
                status, content_length, chunked, close_after, _ = parsed
                if 100 <= status < 200:
                    data = bytes(self.buf[sep + 4 :])
                    self.buf = None
                    if not data:
                        return
                    continue
                if status in (204, 304):
                    self._finish(status, b"", close_after or len(self.buf) > sep + 4)
                    return
                if not chunked and content_length > _MAX_CLAIM_RESPONSE_BYTES:
                    self._fail(OSError("response body exceeds limit"))
                    return
                self.head_end = 0
                self.status = status
                self.content_length = content_length
                self.chunked = chunked
                self.close_after = close_after
                rest = bytes(self.buf[sep + 4 :])
                if chunked:
                    self.buf = None
                    self._feed_chunked(rest)
                    return
                self.buf = bytearray(rest)

            if self.content_length >= 0:
                if len(self.buf) >= self.content_length:
                    extra = len(self.buf) > self.content_length
                    body = bytes(self.buf[: self.content_length])
                    self._finish(self.status, body, self.close_after or extra)
                return
            if len(self.buf) > _MAX_CLAIM_RESPONSE_BYTES:
                self._fail(OSError("response body exceeds limit"))
            return

    def eof_received(self) -> bool | None:
        if self.future is not None and self.head_end != -1 and not self.chunked and self.content_length == -1:
            body = bytes(self.buf) if self.buf is not None else b""
            self._finish(self.status, body, True)
            return False
        self._fail(OSError("server closed connection"))
        return False

    def connection_lost(self, exc: Exception | None) -> None:
        if self.future is not None:
            self._fail(exc or OSError("connection lost"))
        else:
            self.closed = True
            self.pool._drop(self)


class HttpPool:
    """Persistent plain-HTTP/1.1 connection pool over raw asyncio TCP transports."""

    def __init__(self, host: str, port: int, host_header: str, prefix: str, token: str | None):
        self._host = host
        self._port = port
        self._prefix = urllib.parse.quote(prefix, safe="/:@!$&'()*+,;=-._~%").encode("ascii")
        auth = f"Authorization: Bearer {token}\r\n" if token else ""
        common = (
            f" HTTP/1.1\r\nHost: {host_header}\r\n{auth}"
            f"Accept: {_ACCEPT_JSON}\r\nAccept-Encoding: identity\r\nUser-Agent: systole-python\r\n"
        )
        self._post_head = f"{common}Content-Type: application/json\r\nContent-Length: ".encode("utf-8")
        self._no_body_head = f"{common}\r\n".encode("utf-8")
        self._empty_post_head = f"{common}Content-Length: 0\r\n\r\n".encode("utf-8")
        self._sse_head = (
            f" HTTP/1.1\r\nHost: {host_header}\r\n{auth}"
            "Accept: text/event-stream\r\nAccept-Encoding: identity\r\n"
            "User-Agent: systole-python\r\nConnection: close\r\n\r\n"
        ).encode("utf-8")
        self._post_cache: dict[str, bytes] = {}
        self._get_cache: dict[str, bytes] = {}
        self._free: list[_Conn] = []
        self._active: set[_Conn] = set()
        self._loop: asyncio.AbstractEventLoop | None = None
        self._sem: asyncio.Semaphore | None = None
        self._closed = False

    def _ensure_loop(self, loop: asyncio.AbstractEventLoop) -> asyncio.Semaphore:
        if self._loop is not loop or self._sem is None:
            # Drop idle connections from any earlier event loop without writing to them.
            for conn in self._free:
                conn.closed = True
                if conn.transport is not None:
                    try:
                        conn.transport.close()
                    except RuntimeError:
                        pass
            self._free.clear()
            self._active.clear()
            self._loop = loop
            self._sem = asyncio.Semaphore(_MAX_CONNS)
        return self._sem

    def _release(self, conn: _Conn, close: bool) -> None:
        self._active.discard(conn)
        if (
            close
            or self._closed
            or conn.closed
            or conn.transport is None
            or conn.transport.is_closing()
            or len(self._free) >= _MAX_IDLE
        ):
            conn.closed = True
            if conn.transport is not None:
                conn.transport.close()
        else:
            assert self._loop is not None
            conn.idle_at = self._loop.time()
            self._free.append(conn)

    def _drop(self, conn: _Conn) -> None:
        self._active.discard(conn)
        try:
            self._free.remove(conn)
        except ValueError:
            pass

    async def _acquire(self, loop: asyncio.AbstractEventLoop) -> _Conn:
        now = loop.time()
        while self._free:
            conn = self._free.pop()
            if (
                not conn.closed
                and conn.transport is not None
                and not conn.transport.is_closing()
                and now - conn.idle_at < _IDLE_S
            ):
                return conn
            conn.closed = True
            if conn.transport is not None:
                conn.transport.close()
        _, proto = await loop.create_connection(lambda: _Conn(self), self._host, self._port)
        return proto

    async def request(
        self, method: str, path: str, body: bytes | None, timeout: float, *, priority: bool = False
    ) -> tuple[int, bytes]:
        if self._closed:
            raise RuntimeError("Client closed")
        loop = asyncio.get_running_loop()
        sem = self._ensure_loop(loop)
        conn: _Conn | None = None
        acquired = False
        try:
            async with asyncio.timeout(timeout):
                if not priority:
                    await sem.acquire()
                    acquired = True
                conn = await self._acquire(loop)
                fut: asyncio.Future[tuple[int, bytes]] = loop.create_future()
                conn.future = fut
                self._active.add(conn)
                assert conn.transport is not None
                if body is None:
                    if method == "GET":
                        wire = self._get_cache.get(path)
                        if wire is None:
                            wire = b"GET " + self._prefix + path.encode("ascii") + self._no_body_head
                            if len(self._get_cache) < _MAX_HEAD_CACHE and len(path) <= 40:
                                self._get_cache[path] = wire
                        conn.transport.write(wire)
                    else:
                        tail = self._no_body_head if method == "DELETE" else self._empty_post_head
                        conn.transport.write(method.encode("ascii") + b" " + self._prefix + path.encode("ascii") + tail)
                else:
                    if method == "POST":
                        prefix = self._post_cache.get(path)
                        if prefix is None:
                            prefix = b"POST " + self._prefix + path.encode("ascii") + self._post_head
                            if len(self._post_cache) < _MAX_HEAD_CACHE and len(path) <= 40:
                                self._post_cache[path] = prefix
                        conn.transport.write(prefix + f"{len(body)}\r\n\r\n".encode("ascii") + body)
                    else:
                        conn.transport.write(
                            method.encode("ascii")
                            + b" "
                            + self._prefix
                            + path.encode("ascii")
                            + self._post_head
                            + f"{len(body)}\r\n\r\n".encode("ascii")
                            + body
                        )
                return await fut
        except BaseException:
            if conn is not None and conn.future is not None:
                conn.closed = True
                conn.future = None
                self._active.discard(conn)
                if conn.transport is not None:
                    conn.transport.close()
            raise
        finally:
            if acquired:
                sem.release()

    async def open_stream(
        self, path: str, connect_timeout: float, read_timeout: float
    ) -> tuple[int, bytes, AsyncIterator[bytes]]:
        if self._closed:
            raise RuntimeError("Client closed")
        async with asyncio.timeout(connect_timeout):
            reader, writer = await asyncio.open_connection(self._host, self._port)
        sock = writer.get_extra_info("socket")
        if sock is not None:
            try:
                sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
            except OSError:
                pass
        try:
            async with asyncio.timeout(connect_timeout):
                writer.write(b"GET " + self._prefix + path.encode("ascii") + self._sse_head)
                await writer.drain()
                head_buf = bytearray()
                while True:
                    sep = head_buf.find(b"\r\n\r\n")
                    while sep == -1:
                        chunk = await reader.read(4096)
                        if not chunk:
                            raise OSError("unexpected EOF reading response headers")
                        head_buf.extend(chunk)
                        sep = head_buf.find(b"\r\n\r\n")
                        if sep == -1 and len(head_buf) > _MAX_HEAD_BYTES:
                            raise OSError("response headers exceed 64 KiB")
                    if sep > _MAX_HEAD_BYTES:
                        raise OSError("response headers exceed 64 KiB")
                    parsed = _parse_head(head_buf, sep)
                    if parsed is None:
                        raise OSError("malformed HTTP response")
                    status, content_length, chunked, _, content_type = parsed
                    rest = bytes(head_buf[sep + 4 :])
                    if 100 <= status < 200:
                        head_buf = bytearray(rest)
                        continue
                    break
                if status != 200:
                    if chunked:
                        dec = _ChunkDecoder()
                        state = dec.feed(rest, _MAX_STREAM_CHUNK_BYTES)
                        while state == "more":
                            more = await reader.read(65536)
                            if not more:
                                raise OSError("unexpected EOF reading chunked error")
                            state = dec.feed(more, _MAX_STREAM_CHUNK_BYTES)
                        if state == "invalid":
                            raise OSError("malformed chunked response")
                        if state == "too_large":
                            raise OSError("response body exceeds limit")
                        err_body = dec.body()
                    elif content_length >= 0:
                        if content_length > _MAX_STREAM_CHUNK_BYTES:
                            raise OSError("response body exceeds limit")
                        body_buf = bytearray(rest)
                        while len(body_buf) < content_length:
                            more = await reader.read(content_length - len(body_buf))
                            if not more:
                                raise OSError("unexpected EOF reading error body")
                            body_buf.extend(more)
                        err_body = bytes(body_buf[:content_length])
                    else:
                        body_buf = bytearray(rest)
                        if len(body_buf) > _MAX_STREAM_CHUNK_BYTES:
                            raise OSError("response body exceeds limit")
                        while True:
                            more = await reader.read(65536)
                            if not more:
                                break
                            body_buf.extend(more)
                            if len(body_buf) > _MAX_STREAM_CHUNK_BYTES:
                                raise OSError("response body exceeds limit")
                        err_body = bytes(body_buf)
                    writer.close()

                    async def _empty() -> AsyncIterator[bytes]:
                        if False:
                            yield b""

                    return status, err_body, _empty()
                ctype = content_type.split(b";", 1)[0].strip().lower()
                if ctype != b"text/event-stream":
                    writer.close()

                    async def _empty_wrong_type() -> AsyncIterator[bytes]:
                        if False:
                            yield b""

                    return status, content_type, _empty_wrong_type()
        except BaseException:
            writer.close()
            raise

        async def _chunks() -> AsyncIterator[bytes]:
            try:
                if not chunked:
                    if rest:
                        yield rest
                    while True:
                        async with asyncio.timeout(read_timeout):
                            data = await reader.read(65536)
                        if not data:
                            break
                        yield data
                else:
                    rem = -1
                    tail = rest
                    while True:
                        pos = 0
                        n = len(tail)
                        while True:
                            if rem == -1:
                                crlf = tail.find(b"\r\n", pos)
                                if crlf == -1:
                                    tail = tail[pos:]
                                    if len(tail) > _MAX_STREAM_CHUNK_BYTES:
                                        raise OSError("stream chunk exceeds 64 KiB")
                                    break
                                if crlf - pos > _MAX_STREAM_CHUNK_BYTES:
                                    raise OSError("stream chunk exceeds 64 KiB")
                                size_field = tail[pos:crlf].split(b";", 1)[0].strip()
                                size = _parse_chunk_size(size_field)
                                if size is None:
                                    raise OSError("malformed chunked stream")
                                if size > _MAX_STREAM_CHUNK_BYTES:
                                    raise OSError("stream chunk exceeds 64 KiB")
                                pos = crlf + 2
                                if size == 0:
                                    rem = -3
                                    continue
                                rem = size
                            if rem > 0:
                                avail = n - pos
                                if avail == 0:
                                    tail = b""
                                    break
                                take = avail if avail < rem else rem
                                yield tail[pos : pos + take]
                                rem -= take
                                pos += take
                                if rem == 0:
                                    rem = -2
                            if rem == -2:
                                if n - pos < 2:
                                    tail = tail[pos:]
                                    break
                                if tail[pos] != 13 or tail[pos + 1] != 10:
                                    raise OSError("malformed chunked stream")
                                pos += 2
                                rem = -1
                            if rem == -3:
                                if n - pos < 2:
                                    tail = tail[pos:]
                                    break
                                if tail[pos] == 13 and tail[pos + 1] == 10:
                                    return
                                end = tail.find(b"\r\n\r\n", pos)
                                if end == -1:
                                    tail = tail[pos:]
                                    if len(tail) > _MAX_STREAM_CHUNK_BYTES:
                                        raise OSError("stream chunk exceeds 64 KiB")
                                    break
                                return
                        async with asyncio.timeout(read_timeout):
                            data = await reader.read(65536)
                        if not data:
                            break
                        tail = tail + data if tail else data
            finally:
                writer.close()

        return status, content_type, _chunks()

    def close(self) -> None:
        self._closed = True
        for conn in self._free:
            conn.closed = True
            if conn.transport is not None:
                conn.transport.close()
        self._free.clear()
        for conn in list(self._active):
            conn._fail(SystoleError("network", "Client closed before receiving a reply"))
        self._active.clear()
