from __future__ import annotations

import asyncio
import socket
from collections.abc import AsyncIterator

from .errors import SystoleError

# Close idle sockets well before the server's 65 s idle limit.
_IDLE_S = 30.0
_MAX_IDLE = 64
_MAX_HEAD_CACHE = 32
_ACCEPT_JSON = "application/json"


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
                if val.isdigit():
                    content_length = int(val)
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


def _decode_chunked(buf: bytes | bytearray, offset: int = 0) -> tuple[bytes, int] | str | None:
    parts: list[bytes] = []
    pos = offset
    n = len(buf)
    while True:
        crlf = buf.find(b"\r\n", pos)
        if crlf == -1:
            return None
        size_field = bytes(buf[pos:crlf]).split(b";", 1)[0].strip()
        if not size_field:
            return "invalid"
        try:
            size = int(size_field, 16)
        except ValueError:
            return "invalid"
        if size < 0:
            return "invalid"
        pos = crlf + 2
        if size == 0:
            if pos + 2 <= n and buf[pos] == 13 and buf[pos + 1] == 10:
                return (parts[0] if len(parts) == 1 else b"".join(parts)), pos + 2
            end = buf.find(b"\r\n\r\n", pos - 2)
            if end == -1:
                return None
            return (parts[0] if len(parts) == 1 else b"".join(parts)), end + 4
        end = pos + size
        if end + 2 > n:
            return None
        if buf[end] != 13 or buf[end + 1] != 10:
            return "invalid"
        parts.append(bytes(buf[pos:end]))
        pos = end + 2


class _Conn(asyncio.Protocol):
    __slots__ = (
        "pool",
        "transport",
        "future",
        "idle_at",
        "buf",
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

    def data_received(self, data: bytes) -> None:
        if self.future is None:
            self._fail(OSError("unexpected data on idle socket"))
            return

        # Fast path: complete headers + Content-Length body in a single read.
        if self.buf is None and self.head_end == -1:
            sep = data.find(b"\r\n\r\n")
            if sep != -1:
                parsed = _parse_head(data, sep)
                if parsed is None:
                    self._fail(OSError("malformed HTTP response"))
                    return
                status, content_length, chunked, close_after, _ = parsed
                if 100 <= status < 200:
                    rest = data[sep + 4 :]
                    if rest:
                        self.data_received(rest)
                    return
                if status in (204, 304):
                    self._finish(status, b"", close_after or len(data) > sep + 4)
                    return
                body_start = sep + 4
                if not chunked and content_length >= 0:
                    body_end = body_start + content_length
                    if len(data) >= body_end:
                        self._finish(status, data[body_start:body_end], close_after or len(data) > body_end)
                        return
                if chunked:
                    decoded = _decode_chunked(data, body_start)
                    if decoded == "invalid":
                        self._fail(OSError("malformed chunked response"))
                        return
                    if isinstance(decoded, tuple):
                        body, end = decoded
                        self._finish(status, body, close_after or end != len(data))
                        return
                self.head_end = 0
                self.status = status
                self.content_length = content_length
                self.chunked = chunked
                self.close_after = close_after
                self.buf = bytearray(data[body_start:])
                return
            self.buf = bytearray(data)
            return

        assert self.buf is not None
        self.buf.extend(data)
        if self.head_end == -1:
            sep = self.buf.find(b"\r\n\r\n")
            if sep == -1:
                return
            parsed = _parse_head(self.buf, sep)
            if parsed is None:
                self._fail(OSError("malformed HTTP response"))
                return
            status, content_length, chunked, close_after, _ = parsed
            if 100 <= status < 200:
                rest = bytes(self.buf[sep + 4 :])
                self.buf = None
                if rest:
                    self.data_received(rest)
                return
            if status in (204, 304):
                self._finish(status, b"", close_after or len(self.buf) > sep + 4)
                return
            self.head_end = 0
            self.status = status
            self.content_length = content_length
            self.chunked = chunked
            self.close_after = close_after
            del self.buf[: sep + 4]

        if not self.chunked and self.content_length >= 0:
            if len(self.buf) >= self.content_length:
                extra = len(self.buf) > self.content_length
                body = bytes(self.buf[: self.content_length])
                self._finish(self.status, body, self.close_after or extra)
            return
        if self.chunked:
            decoded = _decode_chunked(self.buf, 0)
            if decoded == "invalid":
                self._fail(OSError("malformed chunked response"))
                return
            if isinstance(decoded, tuple):
                body, end = decoded
                self._finish(self.status, body, self.close_after or end != len(self.buf))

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
        self._prefix = prefix.encode("ascii")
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
        self._closed = False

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

    async def request(self, method: str, path: str, body: bytes | None, timeout: float) -> tuple[int, bytes]:
        if self._closed:
            raise RuntimeError("Client closed")
        loop = asyncio.get_running_loop()
        self._loop = loop
        conn: _Conn | None = None
        try:
            async with asyncio.timeout(timeout):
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
                    chunk = await reader.read(4096)
                    if not chunk:
                        raise OSError("unexpected EOF reading response headers")
                    head_buf.extend(chunk)
                    sep = head_buf.find(b"\r\n\r\n")
                    if sep != -1:
                        break
                    if len(head_buf) > 65536:
                        raise OSError("response headers too large")
                parsed = _parse_head(head_buf, sep)
                if parsed is None:
                    raise OSError("malformed HTTP response")
                status, content_length, chunked, _, content_type = parsed
                rest = bytes(head_buf[sep + 4 :])
                if status != 200:
                    body_buf = bytearray(rest)
                    if not chunked and content_length >= 0:
                        while len(body_buf) < content_length:
                            more = await reader.read(content_length - len(body_buf))
                            if not more:
                                break
                            body_buf.extend(more)
                        err_body = bytes(body_buf[:content_length])
                    else:
                        while True:
                            more = await reader.read(65536)
                            if not more:
                                break
                            body_buf.extend(more)
                            if chunked:
                                decoded = _decode_chunked(body_buf, 0)
                                if isinstance(decoded, tuple):
                                    body_buf = bytearray(decoded[0])
                                    break
                        err_body = bytes(body_buf)
                    writer.close()

                    async def _empty() -> AsyncIterator[bytes]:
                        if False:
                            yield b""

                    return status, err_body, _empty()
        except BaseException:
            writer.close()
            raise

        async def _chunks() -> AsyncIterator[bytes]:
            try:
                buf = bytearray(rest)
                if not chunked:
                    if buf:
                        yield bytes(buf)
                        buf.clear()
                    while True:
                        async with asyncio.timeout(read_timeout):
                            data = await reader.read(65536)
                        if not data:
                            break
                        yield data
                else:
                    while True:
                        while True:
                            crlf = buf.find(b"\r\n")
                            if crlf == -1:
                                break
                            size_field = bytes(buf[:crlf]).split(b";", 1)[0].strip()
                            if not size_field:
                                raise OSError("malformed chunked stream")
                            size = int(size_field, 16)
                            if size == 0:
                                return
                            end = crlf + 2 + size
                            if len(buf) < end + 2:
                                break
                            yield bytes(buf[crlf + 2 : end])
                            del buf[: end + 2]
                        async with asyncio.timeout(read_timeout):
                            data = await reader.read(65536)
                        if not data:
                            break
                        buf.extend(data)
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
