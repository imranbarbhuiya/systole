"""Verify that a blocked system resolver cannot hold up a durable stop."""
import contextlib
from pathlib import Path
import shutil
import sqlite3
import subprocess
import tempfile
import time

import boundaries
from boundaries import request, server

root = Path(__file__).resolve().parents[3]
with tempfile.TemporaryDirectory() as directory:
    tmp = Path(directory)
    app = tmp / "apps/systole"
    app.mkdir(parents=True)
    for name in ("workspace.blood", "package.lock"):
        shutil.copy(root / name, tmp)
    shutil.copytree(root / "pkg/core", tmp / "pkg/core")
    for path in (root / "apps/systole").glob("*.blood"):
        shutil.copy(path, app)

    # Getaddrinfo runs outside the cancellable HTTP poll loop. Model a
    # resolver call that won't observe cancellation for five seconds.
    push = app / "push.blood"
    code = push.read_text()
    site = "    provide { http.DnsLookup, SafeLookup,"
    assert code.count(site) == 1
    push.write_text(code.replace(site, """    let blocked = std.sync.Channel.new<bool>(1)
    defer blocked.release()
    let _ = blocked.recv_timeout(5_000_000_000)
""" + site))
    subprocess.run(["blood", "build", "--dev", "systole.app.main", "-o", "probe"], cwd=tmp, check=True)
    boundaries.BINARY = tmp / "probe"
    with server(tmp) as (port, _):
        push = {"url": f"http://127.0.0.1:{port}/", "secret": "whsec_YWJj"}
        assert request(port, "PUT", "/v1/queues/hook", {"push": push})[0] == 200
        job = request(port, "POST", "/v1/jobs", {"queue": "hook"})[1]
        for _ in range(40):
            if request(port, "GET", "/v1/jobs/" + job["id"])[1]["state"] == "active":
                break
            time.sleep(0.05)
        else:
            raise AssertionError("No delivery")
        time.sleep(0.2)
        begin = time.monotonic()
    elapsed = time.monotonic() - begin
    assert elapsed < 2, elapsed
    copy = tmp / "copy.db"
    shutil.copy(tmp / "systole.db", copy)
    with contextlib.closing(sqlite3.connect(copy)) as db:
        state = db.execute("SELECT state, attempt FROM jobs").fetchone()
        assert state in ((0,0), (2,0)), state
    print("ok stalled transport, checkpoint and prompt shutdown", elapsed)
