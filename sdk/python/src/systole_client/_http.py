import asyncio
import os
import random
from collections.abc import AsyncIterator
from urllib.parse import urlsplit

import aiohttp
from yarl import URL

from ._wire import check_controls, decode, fields, refusal, segment, unexpected
from .errors import SystoleError
from .models import JSON

_MAX_CONNS = 100
_KEEPALIVE_S = 30.0
_MAX_URL_CACHE = 32
_JSON_HEADERS = {"Content-Type": "application/json"}
_SSE_HEADERS = {"Accept": "text/event-stream"}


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
        self._loop: asyncio.AbstractEventLoop | None = None
        self._session: aiohttp.ClientSession | None = None
        self._priority_session: aiohttp.ClientSession | None = None
        self._default_timeout = aiohttp.ClientTimeout(total=timeout, ceil_threshold=float("inf"))
        self._events_timeout = aiohttp.ClientTimeout(total=None, connect=timeout, sock_read=45)
        self._urls: dict[str, URL] = {}
        self._closed = False

    def _check_loop(self) -> None:
        if self._closed:
            raise RuntimeError("Client closed")
        loop = asyncio.get_running_loop()
        if self._loop is None:
            self._loop = loop
        elif self._loop is not loop:
            raise RuntimeError("AsyncClient cannot be used from another event loop")

    def _new_session(self) -> aiohttp.ClientSession:
        headers = {"Accept": "application/json"}
        if self.token:
            headers["Authorization"] = f"Bearer {self.token}"
        connector = aiohttp.TCPConnector(limit=_MAX_CONNS, keepalive_timeout=_KEEPALIVE_S)
        return aiohttp.ClientSession(
            connector=connector,
            headers=headers,
            cookie_jar=aiohttp.DummyCookieJar(),
            middlewares=(_once,),
        )

    @property
    def session(self) -> aiohttp.ClientSession:
        self._check_loop()
        if self._session is None:
            self._session = self._new_session()
        return self._session

    @property
    def _heartbeat_session(self) -> aiohttp.ClientSession:
        self._check_loop()
        if self._priority_session is None:
            self._priority_session = self._new_session()
        return self._priority_session

    def _target(self, path: str) -> URL | str:
        cached = self._urls.get(path)
        if cached is not None:
            return cached
        if len(self._urls) < _MAX_URL_CACHE and "?" not in path and len(path) <= 40:
            parsed = URL(self.url + path)
            self._urls[path] = parsed
            return parsed
        return self.url + path

    async def close(self) -> None:
        self._closed = True
        if self._priority_session is not None:
            await self._priority_session.close()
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
        deadline = (
            self._default_timeout
            if (timeout is None or timeout == self.timeout)
            else aiohttp.ClientTimeout(total=timeout, ceil_threshold=float("inf"))
        )
        headers = _JSON_HEADERS if body is not None else None
        target = self._target(path)
        answer_lost = False
        sess = self._heartbeat_session if priority else self.session
        for n in range(attempts + 1):
            try:
                async with sess.request(
                    method,
                    target,
                    data=body,
                    headers=headers,
                    timeout=deadline,
                    allow_redirects=False,
                ) as response:
                    return _answer(response.status, await response.read())
            except (aiohttp.ClientError, TimeoutError, OSError) as exc:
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
        try:
            async with self.session.get(
                self.url + path,
                headers=_SSE_HEADERS,
                timeout=self._events_timeout,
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
        except (aiohttp.ClientError, TimeoutError, OSError) as exc:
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
