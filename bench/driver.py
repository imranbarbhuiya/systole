"""One producer or worker process with the Python client, like driver.mjs. `python-threads` uses the blocking client."""
import asyncio
import json
import os
import resource
import sys
import threading
import time
from concurrent.futures import ThreadPoolExecutor

from systole_client import AsyncClient, AsyncWorker, Client, Worker

opts = json.loads(sys.argv[1])
tool, role, n, c, batch, rate, warm = (opts[k] for k in ("tool", "role", "n", "c", "batch", "rate", "warm"))
Q, PAD, URL = "bench", "x" * opts["pad"], f"http://127.0.0.1:{opts['port']}"
seen, latency, late = set(), [], [0.0]


def now():
    return time.time_ns() // 1000


def cpu():
    return sum(resource.getrusage(resource.RUSAGE_SELF)[:2])


def handle(job):
    start = now()
    i = job["id"]
    assert job["data"] == PAD and 0 <= i < n and i not in seen, i
    seen.add(i)
    if rate and i >= warm:
        latency.append(start - job["sent"])


def left(counts):
    return counts.ready + counts.active + counts.waiting + counts.failed


def finish(result):
    if sys.platform == "linux":
        # getrusage can include the parent's high water mark before exec.
        with open("/proc/self/status") as status:
            result["peak"] = next(int(line.split()[1]) for line in status if line.startswith("VmHWM:"))
    else:
        result["peak"] = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss // 1024
    result["lagMs"] = max(late) * 1000
    data = (json.dumps(result) + "\n").encode()
    while data:
        data = data[os.write(1, data):]
    os._exit(0)


def failed(error, job=None):
    print("worker error", repr(error), job, file=sys.stderr, flush=True)
    os._exit(1)


def items(first, sent):
    return [{"id": first + i, "sent": sent, "data": PAD} for i in range(batch)]


async def main_async():
    client = AsyncClient(URL, token=opts["token"])
    if role == "work":
        done = asyncio.Event()
        worker = AsyncWorker(client, [Q], concurrency=c, on_error=failed)

        @worker.handler(Q)
        async def run(payload, ctx):
            handle(payload)
            if len(seen) == n:
                done.set()

        os.write(1, b'"ready"\n')
        start, used = time.perf_counter(), cpu()
        await worker.start()
        await done.wait()
        while left((await client.get_queue(Q)).counts):
            await asyncio.sleep(0.001)
        finish({"seconds": time.perf_counter() - start, "cpu": cpu() - used, "verified": len(seen), "latency": latency})

    async def send(at, end):
        begin = time.perf_counter()

        async def one():
            nonlocal at
            while at < end:
                first, at = at, at + batch
                if rate:
                    while (wait := begin + first / rate - time.perf_counter()) > 0:
                        await asyncio.sleep(wait)
                    late.append(-wait)
                jobs = items(first, now())
                if batch == 1:
                    assert (await client.enqueue(Q, jobs[0], name=Q)).id
                else:
                    assert len(await client.enqueue_many([{"queue": Q, "name": Q, "payload": j} for j in jobs])) == batch

        await asyncio.gather(*(one() for _ in range(c)))
        return time.perf_counter() - begin

    if not rate:
        await send(0, warm)
    used = cpu()
    seconds = await send(0 if rate else warm, n)
    finish({"seconds": seconds, "cpu": cpu() - used})


def main_sync():
    client = Client(URL, token=opts["token"])
    if role == "work":
        done, lock = threading.Event(), threading.Lock()
        worker = Worker(client, [Q], concurrency=c, on_error=failed)

        @worker.handler(Q)
        def run(payload, ctx):
            with lock:
                handle(payload)
                if len(seen) == n:
                    done.set()

        os.write(1, b'"ready"\n')
        start, used = time.perf_counter(), cpu()
        worker.start()
        done.wait()
        while left(client.get_queue(Q).counts):
            time.sleep(0.001)
        finish({"seconds": time.perf_counter() - start, "cpu": cpu() - used, "verified": len(seen), "latency": latency})

    pool = ThreadPoolExecutor(c)

    def send(at, end):
        begin, lock = time.perf_counter(), threading.Lock()

        def one():
            nonlocal at
            while True:
                with lock:
                    if at >= end:
                        return
                    first, at = at, at + batch
                if rate:
                    while (wait := begin + first / rate - time.perf_counter()) > 0:
                        time.sleep(wait)
                    late.append(-wait)
                jobs = items(first, now())
                if batch == 1:
                    assert client.enqueue(Q, jobs[0], name=Q).id
                else:
                    assert len(client.enqueue_many([{"queue": Q, "name": Q, "payload": j} for j in jobs])) == batch

        for f in [pool.submit(one) for _ in range(c)]:
            f.result()
        return time.perf_counter() - begin

    if not rate:
        send(0, warm)
    used = cpu()
    seconds = send(0 if rate else warm, n)
    finish({"seconds": seconds, "cpu": cpu() - used})


if tool == "python-threads":
    main_sync()
else:
    asyncio.run(main_async())
