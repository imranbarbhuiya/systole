"""Measure CPU in the Python process. The server runs in a separate process."""

import argparse
import asyncio
import http.client
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from urllib.parse import urlsplit

import aiohttp

from systole_client import AsyncClient, AsyncContext, AsyncWorker, Client, Context, Worker
from tests.server import TOKEN, server


def report(label: str, start: float, count: int) -> None:
    print(f"{label:24s} {(time.process_time() - start) * 1e6 / count:9.1f} us CPU", flush=True)


async def compare_http(url: str, count: int) -> None:
    connection = http.client.HTTPConnection(urlsplit(url).netloc, timeout=10)
    start = time.process_time()
    try:
        for _ in range(count):
            connection.request("GET", "/healthz")
            response = connection.getresponse()
            assert response.status == 200
            response.read()
        report("http.client GET", start, count)
    finally:
        connection.close()
    async with aiohttp.ClientSession() as session:
        start = time.process_time()
        for _ in range(count):
            async with session.get(url + "/healthz") as answer:
                assert answer.status == 200
                await answer.read()
        report("aiohttp GET", start, count)


async def measure_async(url: str, width: int, count: int) -> None:
    q = f"async-{width}"
    async with AsyncClient(url, token=TOKEN) as client:
        await client.list_queues()
        start = time.process_time()
        for i in range(0, count, width):
            if width == 1:
                await client.enqueue(q, i)
            else:
                await asyncio.gather(*(client.enqueue(q, i + j) for j in range(width)))
        report(f"{q} enqueue", start, count)
        worker = AsyncWorker(client, [q], concurrency=width)
        done = asyncio.Event()
        seen = 0

        @worker.handler()
        async def handle(value: int, ctx: AsyncContext) -> int:
            nonlocal seen
            seen += 1
            if seen == count:
                done.set()
            return value

        start = time.process_time()
        async with worker:
            await asyncio.wait_for(done.wait(), 120)
        report(f"{q} finish", start, count)
        assert (await client.get_queue(q)).counts.completed == count


def measure_sync(url: str, width: int, count: int) -> None:
    q = f"sync-{width}"
    with Client(url, token=TOKEN) as client, ThreadPoolExecutor(max_workers=width) as pool:
        client.list_queues()
        start = time.process_time()
        if width == 1:
            for i in range(count):
                client.enqueue(q, i)
        else:
            list(pool.map(lambda i: client.enqueue(q, i), range(count)))
        report(f"{q} enqueue", start, count)
        worker = Worker(client, [q], concurrency=width)
        done = threading.Event()
        lock = threading.Lock()
        seen = 0

        @worker.handler()
        def handle(value: int, ctx: Context) -> int:
            nonlocal seen
            with lock:
                seen += 1
                if seen == count:
                    done.set()
            return value

        start = time.process_time()
        with worker:
            assert done.wait(120)
        report(f"{q} finish", start, count)
        assert client.get_queue(q).counts.completed == count


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("binary")
    parser.add_argument("--count", type=int, default=512)
    args = parser.parse_args()
    if args.count <= 0 or args.count % 64:
        parser.error("count must be a positive multiple of 64")
    with server(args.binary) as url:
        asyncio.run(compare_http(url, args.count))
        for width in (1, 64):
            asyncio.run(measure_async(url, width, args.count))
            measure_sync(url, width, args.count)
