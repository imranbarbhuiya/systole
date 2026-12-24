from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from typing import Literal

from aiohttp import ClientSession, web


@dataclass
class Late:
    """The request arrives after this."""

    until: Awaitable[object]


@dataclass
class Reply:
    """The server never sees the request, and this comes back."""

    status: int
    text: str


Fault = Literal["lost", "unanswered"] | Late | Reply | None


class Relay:
    """Sits between a client and a real server, to lose requests or answers and to change answers."""

    def __init__(self, url: str, session: ClientSession):
        self.url = url
        self.session = session
        self.sent: list[tuple[str, str]] = []
        # `lost` never arrives. `unanswered` takes effect, but its answer is lost.
        self.fault: Callable[[str, str], Fault] = lambda path, body: None
        self.answer: Callable[[str, str], str] = lambda path, text: text
        self.app = web.Application(client_max_size=16 * 1024 * 1024)
        self.app.router.add_route("*", "/{path:.*}", self._forward)

    def count(self, path: str) -> int:
        return sum(sent == path for sent, _ in self.sent)

    async def _forward(self, req: web.Request) -> web.StreamResponse:
        body = await req.read()
        self.sent.append((req.path, body.decode()))
        fault = self.fault(req.path, body.decode())
        assert req.transport
        if fault == "lost":
            req.transport.close()
            return web.Response()
        if isinstance(fault, Reply):
            return web.Response(status=fault.status, text=fault.text)
        if isinstance(fault, Late):
            await fault.until
        headers = {k: v for k, v in req.headers.items() if k in ("Authorization", "Content-Type", "Accept")}
        async with self.session.request(
            req.method, self.url + req.path_qs, data=body or None, headers=headers
        ) as got:
            if got.content_type == "text/event-stream":
                stream = web.StreamResponse(headers={"Content-Type": "text/event-stream"})
                await stream.prepare(req)
                async for chunk in got.content.iter_any():
                    await stream.write(chunk)
                return stream
            text = self.answer(req.path, await got.text())
            if fault == "unanswered":
                req.transport.close()
            return web.Response(status=got.status, text=text, content_type="application/json")
