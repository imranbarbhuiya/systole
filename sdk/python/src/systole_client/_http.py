import asyncio
import os
import random
from collections.abc import AsyncIterator
from urllib.parse import urlsplit

import aiohttp

from ._pool import HttpPool
from ._wire import check_controls, decode, fields, refusal, segment, unexpected
from .errors import SystoleError
from .models import JSON


def backoff(failures: int, base: float = 0.2, cap: float = 5.0) -> float:
    return random.uniform(0.5, 1) * min(base * 2 ** min(failures, 30), cap)


async def _once(request: aiohttp.ClientRequest, send: aiohttp.ClientHandlerType) -> aiohttp.ClientResponse:
    # Keep the HTTP layer from silently repeating a disconnected DELETE.
    try:
        return await send(request)
    except (aiohttp.ClientOSError, aiohttp.ServerDisconnectedError) as exc:
        raise SystoleError(
            "network", f"{request.method} {request.url.path}: {str(exc) or 'no answer'}"
        ) from exc


def _answer(status: int, body: bytes) -> dict[str, JSON]:
    try:
        data = decode(body)
    except (ValueError, RecursionError) as exc:
        raise SystoleError("unexpected_response", f"HTTP {status} without JSON", status) from exc
    if not 200 <= status < 300:
        raise refusal(data, status)
    return fields(data)


class Transport:
    def __init__(self, url: str | None, token: str | None, timeout: float, retries: int):
        self.url = (url or os.getenv("SYSTOLE_URL") or "http://127.0.0.1:7717").rstrip("/")
        parts = urlsplit(self.url)
        if (
            parts.scheme not in ("http", "https")
            or not parts.hostname
            or parts.username is not None
            or parts.query
            or parts.fragment
        ):
            raise ValueError("Expected an HTTP or HTTPS server URL without credentials, query or fragment")
        if timeout <= 0 or retries < 0:
            raise ValueError("Expected a positive timeout and nonnegative retries")
        #: Host and port, for a tracer.
        self.server = (parts.hostname, parts.port or (443 if parts.scheme == "https" else 80))
        self.token = os.getenv("SYSTOLE_TOKEN") if token is None else token
        if self.token:
            check_controls(self.token, "Bearer token")
            if not self.token.isascii():
                raise ValueError("Bearer token must contain only ASCII characters")
        self.timeout = timeout
        self.retries = retries
        self._session: aiohttp.ClientSession | None = None
        self._pool: HttpPool | None = (
            HttpPool(parts.hostname, self.server[1], parts.netloc, parts.path.rstrip("/"), self.token)
            if parts.scheme == "http"
            else None
        )
        self._closed = False

    @property
    def session(self) -> aiohttp.ClientSession:
        if self._closed:
            raise RuntimeError("Client closed")
        if self._session is None:
            headers = {"Accept": "application/json"}
            if self.token:
                headers["Authorization"] = f"Bearer {self.token}"
            self._session = aiohttp.ClientSession(
                headers=headers,
                cookie_jar=aiohttp.DummyCookieJar(),
                middlewares=(_once,),
            )
        return self._session

    async def close(self) -> None:
        self._closed = True
        if self._pool is not None:
            self._pool.close()
        if self._session is not None:
            await self._session.close()

    async def request(
        self,
        method: str,
        path: str,
        body: bytes | None = None,
        *,
        repeatable: bool = False,
        retries: int | None = None,
        timeout: float | None = None,
        priority: bool = False,
    ) -> dict[str, JSON]:
        attempts = self.retries if retries is None else retries
        wait = timeout or self.timeout
        answer_lost = False
        if self._pool is not None:
            for n in range(attempts + 1):
                try:
                    status, raw = await self._pool.request(method, path, body, wait, priority=priority)
                    return _answer(status, raw)
                except (OSError, TimeoutError) as exc:
                    if not repeatable or n == attempts:
                        raise SystoleError("network", f"{method} {path}: {str(exc) or 'no answer'}") from exc
                    answer_lost = method != "GET"
                except SystoleError as exc:
                    if n == attempts or not (exc.code == "overloaded" or (repeatable and exc.outcome_unknown)):
                        exc._answer_lost = answer_lost
                        raise
                    answer_lost |= method != "GET" and exc.outcome_unknown
                await asyncio.sleep(backoff(n))
            raise AssertionError("unreachable")

        headers = {"Content-Type": "application/json"} if body is not None else None
        deadline = aiohttp.ClientTimeout(total=wait, ceil_threshold=float("inf"))
        for n in range(attempts + 1):
            try:
                async with self.session.request(
                    method,
                    self.url + path,
                    data=body,
                    headers=headers,
                    timeout=deadline,
                    allow_redirects=False,
                ) as response:
                    return _answer(response.status, await response.read())
            except (aiohttp.ClientError, TimeoutError) as exc:
                if not repeatable or n == attempts:
                    raise SystoleError("network", f"{method} {path}: {str(exc) or 'no answer'}") from exc
                answer_lost = method != "GET"
            except SystoleError as exc:
                if n == attempts or not (exc.code == "overloaded" or (repeatable and exc.outcome_unknown)):
                    # A later refusal tells us nothing about an earlier unanswered write.
                    exc._answer_lost = answer_lost
                    raise
                answer_lost |= method != "GET" and exc.outcome_unknown
            await asyncio.sleep(backoff(n))
        raise AssertionError("unreachable")

    async def events(self, queues: list[str]) -> AsyncIterator[tuple[str, dict[str, JSON]]]:
        query = ",".join(map(segment, queues))
        path = "/v1/events"
        # A long filter may exceed the server's URL limit. Extra hints are harmless.
        if len(query) <= 8000:
            path += "?queues=" + query
        if self._pool is not None:
            try:
                status, meta, chunks = await self._pool.open_stream(path, self.timeout, 45.0)
                try:
                    if status != 200:
                        _answer(status, meta)
                        raise unexpected("an event stream")
                    ctype = meta.split(b";", 1)[0].strip().lower()
                    if ctype != b"text/event-stream":
                        raise unexpected("an event stream")
                    yield "open", {}
                    async for item in parse_events(chunks):
                        yield item
                finally:
                    aclose = getattr(chunks, "aclose", None)
                    if aclose is not None:
                        await aclose()
                return
            except (OSError, TimeoutError) as exc:
                raise SystoleError("network", f"GET {path}: {str(exc) or 'no answer'}") from exc
        timeout = aiohttp.ClientTimeout(total=None, connect=self.timeout, sock_read=45)
        try:
            async with self.session.get(
                self.url + path,
                headers={"Accept": "text/event-stream"},
                timeout=timeout,
                allow_redirects=False,
            ) as response:
                if response.status != 200:
                    _answer(response.status, await response.read())
                    raise unexpected("an event stream")
                if response.content_type != "text/event-stream":
                    raise unexpected("an event stream")
                yield "open", {}
                async for item in parse_events(response.content.iter_any()):
                    yield item
        except (aiohttp.ClientError, TimeoutError) as exc:
            raise SystoleError("network", f"GET {path}: {str(exc) or 'no answer'}") from exc


async def parse_events(chunks: AsyncIterator[bytes]) -> AsyncIterator[tuple[str, dict[str, JSON]]]:
    buffer = b""
    event = b""
    data: list[bytes] = []
    size = 0
    async for chunk in chunks:
        buffer += chunk
        # A trailing CR may be the first half of a CRLF split over two reads.
        tail = b"\r" if buffer.endswith(b"\r") else b""
        lines = buffer.removesuffix(tail).replace(b"\r\n", b"\n").replace(b"\r", b"\n").split(b"\n")
        buffer = lines.pop() + tail
        for line in lines:
            size += len(line) + 1
            if size > 65536:
                raise unexpected("a bounded event")
            if not line:
                if data:
                    try:
                        yield event.decode(), fields(decode(b"\n".join(data)))
                    except (ValueError, RecursionError, SystoleError):
                        pass  # A malformed hint is covered by the next periodic claim.
                event, data, size = b"", [], 0
            else:
                key, _, value = line.partition(b":")
                if key == b"event":
                    event = value.removeprefix(b" ")
                elif key == b"data":
                    data.append(value.removeprefix(b" "))
        if len(buffer) > 65536:
            raise unexpected("a bounded event line")
