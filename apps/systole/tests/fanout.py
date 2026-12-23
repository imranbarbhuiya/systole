"""Run with SYSTOLE_BIN set if needed. Uses only loopback and OS-assigned ports."""
import contextlib
import os
import resource
import socket
import sys
import tempfile
import time

from boundaries import request, server


def stream(stack, port, jobs, small=False, queues=""):
    s = stack.enter_context(socket.socket())
    s.settimeout(4)
    if small:
        s.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 1024)
    s.connect(("127.0.0.1", port))
    query = "?jobs=true" if jobs else ("?queues=" + queues if queues else "")
    s.sendall(f"GET /v1/events{query} HTTP/1.1\r\nHost: 127.0.0.1:{port}\r\n\r\n".encode())
    head = b""
    while b"\r\n\r\n" not in head:
        part = s.recv(1024)
        assert part
        head += part
    assert head.startswith(b"HTTP/1.1 200"), head
    return s


def publish(port, queues, count=1000):
    batch = {"jobs": [{"queue": f"q{i % queues}"} for i in range(count)]}
    begin = time.monotonic()
    assert request(port, "POST", "/v1/jobs/batch", batch)[0] == 200
    sent = time.monotonic()
    assert request(port, "GET", "/healthz")[0] == 200
    return sent - begin, time.monotonic() - sent


def run(count, jobs, read, rounds):
    with tempfile.TemporaryDirectory() as directory, server(directory) as (port, _), contextlib.ExitStack() as stack:
        clients = [stream(stack, port, jobs) for _ in range(count)]
        batches, health = [], []
        for _ in range(rounds):
            batch, check = publish(port, 5 if jobs else 1000)
            batches.append(batch)
            health.append(check)
            if read:
                for s in clients:
                    frame = b""
                    while b"\n\n" not in frame:
                        part = s.recv(1024)
                        assert part
                        frame += part
                    assert b"event: refresh" in frame and b"event: job" not in frame, frame[:100]
        print(f"{count=} {jobs=} {read=} worst batch {max(batches):.3f}s health {max(health):.3f}s", flush=True)
        assert max(health) < 1, health
    peak = resource.getrusage(resource.RUSAGE_CHILDREN).ru_maxrss
    if sys.platform == "darwin":
        peak //= 1024
    print(f"peak child RSS so far {peak} KiB, load {os.getloadavg()}", flush=True)


def filtered():
    with tempfile.TemporaryDirectory() as directory, server(directory) as (port, _), contextlib.ExitStack() as stack:
        other = stream(stack, port, False, queues="other")
        worker = stream(stack, port, False, queues="q0")
        publish(port, 1, 65)
        assert request(port, "POST", "/v1/jobs", {"queue": "other"})[0] == 201
        for s, q in ((worker, b"q0"), (other, b"other")):
            frame = b""
            while b"\n\n" not in frame:
                part = s.recv(1024)
                assert part
                frame += part
            assert frame.startswith(b"event: ready") and q in frame, frame[:100]


def stalled():
    with tempfile.TemporaryDirectory() as directory, server(directory) as (port, _), contextlib.ExitStack() as stack:
        s = stream(stack, port, True, small=True)
        for _ in range(40):
            publish(port, 1, 48)
        # Under pressure the server must have disconnected this reader. Drain
        # the small prefix the kernel already accepted and insist on EOF.
        try:
            while s.recv(16384):
                pass
        except ConnectionResetError:
            pass


if __name__ == "__main__":
    soft, hard = resource.getrlimit(resource.RLIMIT_NOFILE)
    if soft < 1500:
        resource.setrlimit(resource.RLIMIT_NOFILE, (1500, hard))
    run(1, True, True, 1)
    filtered()
    stalled()
    if "--small" not in sys.argv:
        run(400, False, False, 12)
        run(300, True, False, 12)
        run(1000, True, True, 8)
