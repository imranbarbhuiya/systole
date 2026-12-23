"""Run python3 apps/systole/tests/boundaries.py with SYSTOLE_BIN set if needed."""
import contextlib
import http.client
import json
import os
from pathlib import Path
import re
import resource
import select
import shutil
import socket
import sqlite3
import subprocess
import tempfile
import time
import unittest

BINARY = Path(os.environ.get("SYSTOLE_BIN", "./systole")).resolve()


@contextlib.contextmanager
def server(directory, limits=None):
    def setup():
        os.umask(0)
        if limits:
            resource.setrlimit(resource.RLIMIT_NOFILE, limits)

    p = subprocess.Popen([BINARY, "serve", "--addr", "127.0.0.1:0", "--workers", "2"],
                         cwd=directory, env={**os.environ, "SYSTOLE_TOKEN": ""},
                         stderr=subprocess.PIPE, bufsize=0, preexec_fn=setup)
    try:
        log = []
        while select.select([p.stderr], [], [], 10)[0]:
            line = p.stderr.readline().decode()
            if not line:
                break
            log.append(line)
            if line.startswith("Listening on "):
                yield int(line.rsplit(":", 1)[1]), log
                p.terminate()
                assert p.wait(timeout=8) == 0, p.stderr.read()
                log.append(p.stderr.read().decode())
                return
        raise RuntimeError(log)
    finally:
        if p.poll() is None:
            p.kill()
            p.wait()
        p.stderr.close()


def request(port, method, path, data=None):
    with contextlib.closing(http.client.HTTPConnection("127.0.0.1", port, timeout=5)) as c:
        c.request(method, path, json.dumps(data) if data is not None else None)
        response = c.getresponse()
        return response.status, json.loads(response.read())


class Boundaries(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.dir = Path(tmp.name)
        self.db = self.dir / "systole.db"

    def test_reader(self):
        with contextlib.ExitStack() as stack:
            with server(self.dir) as (port, log):
                request(port,"POST","/v1/jobs",{"queue":"r"})
                db = stack.enter_context(contextlib.closing(sqlite3.connect(self.db)))
                db.execute("BEGIN")
                self.assertEqual(db.execute("SELECT count(*) FROM jobs").fetchone()[0], 1)
                self.assertEqual(request(port,"POST","/v1/jobs",{"queue":"r"})[0], 201)
            self.assertIn("-wal", "".join(log))
            self.assertTrue(Path(str(self.db) + "-wal").stat().st_size)
            db.commit()
            self.assertEqual(db.execute("SELECT count(*) FROM jobs").fetchone()[0], 2)

    def test_foreign_sidecars(self):
        def snapshot():
            return {p.name:(p.stat().st_mode, p.read_bytes()) for p in self.dir.iterdir() if p.is_file()}
        for case in ("view","wal","table","extra"):
            with self.subTest(case=case):
                target = self.dir / (case + ".db")
                if case == "extra":
                    with server(self.dir):
                        pass
                    shutil.copy(self.db, target)
                with contextlib.closing(sqlite3.connect(target)) as db:
                    if case == "wal":
                        db.execute("PRAGMA journal_mode=WAL")
                        db.execute("PRAGMA wal_autocheckpoint=0")
                    db.execute("CREATE VIEW v AS SELECT 1" if case == "view" else "CREATE TABLE extra(x)")
                    db.commit()
                    before = snapshot()
                    with subprocess.Popen([BINARY,"serve","--addr","127.0.0.1:0","--workers","2","--data",target],
                                          stderr=subprocess.PIPE, cwd=self.dir) as p:
                        try:
                            self.assertTrue(select.select([p.stderr], [], [], 6)[0])
                            self.assertNotIn(b"Listening",p.stderr.readline())
                            self.assertEqual(p.wait(4), 1)
                        finally:
                            if p.poll() is None:
                                p.kill()
                                p.wait()
                            after = snapshot()
                            self.assertEqual([name for name in before.keys() | after.keys() if before.get(name) != after.get(name)], [])

    def test_permissions(self):
        with server(self.dir) as (port, _):
            self.assertEqual(request(port, "POST", "/v1/jobs", {"queue": "q"})[0], 201)
            self.assertTrue(Path(str(self.db) + "-wal").exists())
            for path in self.dir.iterdir():
                with self.subTest(path=path.name):
                    self.assertEqual(path.stat().st_mode & 0o777, 0o600)
        for path in self.dir.iterdir():
            path.chmod(0o644)
        with server(self.dir):
            for path in self.dir.iterdir():
                self.assertEqual(path.stat().st_mode & 0o777, 0o600)

    def test_checkpoint(self):
        with server(self.dir) as (port, _):
            request(port, "POST", "/v1/jobs", {"queue": "keep"})
        wal = Path(str(self.db) + "-wal")
        self.assertTrue(not wal.exists() or wal.stat().st_size == 0)
        copy = self.dir / "copy.db"
        copy.write_bytes(self.db.read_bytes())
        with contextlib.closing(sqlite3.connect(copy)) as db:
            self.assertEqual(db.execute("SELECT queue FROM jobs").fetchall(), [("keep",)])

    def test_foreign(self):
        for table in ("jobs", "unrelated"):
            with self.subTest(table=table):
                db = self.dir / (table + ".db")
                with contextlib.closing(sqlite3.connect(db)) as conn:
                    conn.execute("PRAGMA auto_vacuum = NONE")
                    conn.execute(f"CREATE TABLE {table}(k TEXT)")
                original = db.read_bytes()
                p = subprocess.Popen([BINARY, "serve", "--addr", "127.0.0.1:0",
                                      "--data", db, "--workers", "2"], stderr=subprocess.PIPE)
                try:
                    self.assertTrue(select.select([p.stderr], [], [], 6)[0])
                    line = p.stderr.readline()
                    self.assertNotIn(b"Listening", line)
                    self.assertEqual(p.wait(5), 1)
                finally:
                    if p.poll() is None:
                        p.kill()
                        p.wait()
                    p.stderr.close()
                    self.assertTrue(original == db.read_bytes(), "Modified a foreign database")
                    self.assertFalse(Path(str(db) + "-wal").exists())

    def test_analyzed(self):
        with server(self.dir) as (port, _):
            self.assertEqual(request(port, "POST", "/v1/jobs", {"queue": "q"})[0], 201)
        with contextlib.closing(sqlite3.connect(self.db)) as db:
            db.execute("ANALYZE")
        with self.assertRaises(RuntimeError) as refused, server(self.dir):
            pass
        with contextlib.closing(sqlite3.connect(self.db)) as db:
            db.executescript(re.search("'(DROP .*)'", str(refused.exception))[1])
        with server(self.dir) as (port, _):
            self.assertEqual(request(port, "POST", "/v1/jobs", {"queue": "q"})[0], 201)

    def test_invalid(self):
        with server(self.dir) as (port, _):
            for path, data in [
                ("/v1/jobs?typo=1", {"queue": "q"}),
                ("/v1/jobs", {"queue": "q", "unique_key": "\ud800"}),
                ("/v1/jobs", {"queue": "q", "payload": ["\udc00"]}),
                ("/v1/jobs", {"queue": "\ud800x"}),
                ("/v1/jobs", {"queue": "q", "payload": {"\udc00": 1}}),
            ]:
                with self.subTest(data=repr(data)):
                    code, body = request(port, "POST", path, data)
                    self.assertEqual(code, 400)
                    self.assertEqual(body["error"]["code"], "invalid")
            self.assertEqual(request(port, "GET", "/v1/jobs")[1]["jobs"], [])
            for key in ["🌲", r"\ud800", "\ufffd"]:
                self.assertEqual(request(port, "POST", "/v1/jobs", {"queue": "q", "unique_key": key})[0], 201)

    def test_mcp(self):
        with server(self.dir) as (port, _):
            for ident in (7, "caller"):
                r = request(port, "POST", "/mcp", {"jsonrpc": "2.0", "method": "initialize", "id": ident})[1]
                self.assertIn("error", r)
                self.assertEqual(r["id"], ident)

    def test_ipv6(self):
        with server(self.dir) as (port, _):
            for host in ["::1", "fe80::1", "::ffff:169.254.169.254", "::169.254.169.254", "64:ff9b::a9fe:a9fe"]:
                with self.subTest(host=host):
                    push = {"url": f"http://[{host}]/", "secret": "whsec_YWJj"}
                    self.assertEqual(request(port, "PUT", "/v1/queues/test", {"push": push})[0], 400)

    def test_overload(self):
        # Hold bodies until all headers pass the gate. Then saturate the read
        # lane with requests that each have to wait for a commit.
        with server(self.dir) as (port, _), contextlib.ExitStack() as sockets:
            body = json.dumps({"jsonrpc":"2.0", "id":1, "method":"tools/call",
                               "params":{"name":"enqueue_job", "arguments":{"queue":"slow"}}}).encode()
            clients = []
            for _ in range(120):
                c = sockets.enter_context(contextlib.closing(http.client.HTTPConnection("127.0.0.1", port, timeout=10)))
                c.putrequest("POST", "/mcp")
                c.putheader("Content-Length", str(len(body)))
                c.putheader("Expect", "100-continue")
                c.endheaders()
                self.assertIn(b" 100 ", c.sock.recv(200))
                clients.append(c)
            for c in clients:
                c.send(body)
            refused = 0
            for c in clients:
                with c.getresponse() as r:
                    data = r.read()
                    if r.status == 503:
                        self.assertEqual(json.loads(data)["error"]["code"], "overloaded")
                        refused += 1
                    else:
                        self.assertEqual(r.status, 200)
            self.assertGreater(refused, 0)

    def test_chunked(self):
        with server(self.dir) as (port, _):
            with socket.create_connection(("127.0.0.1", port), timeout=3) as sock:
                sock.sendall(f"POST /v1/jobs HTTP/1.1\r\nHost: 127.0.0.1:{port}\r\nTransfer-Encoding: chunked\r\n\r\n100001\r\n".encode())
                self.assertIn(b" 413 ", sock.recv(500))

    def test_large_batch(self):
        with server(self.dir) as (port, _):
            jobs = [{"queue": "q", "payload": "x" * 550000}] * 2
            self.assertEqual(request(port, "POST", "/v1/jobs/batch", {"jobs": jobs})[0], 200)

    def test_silent(self):
        with server(self.dir, (256, 256)) as (port, log), contextlib.ExitStack() as sockets:
            for _ in range(260):
                sockets.enter_context(socket.create_connection(("127.0.0.1", port), timeout=2))
            time.sleep(6)
            self.assertEqual(request(port, "GET", "/healthz")[0], 200)
            self.assertTrue(any("limit" in line for line in log), log)

    def test_stream_cap(self):
        with server(self.dir, (256, 256)) as (port, log), contextlib.ExitStack() as sockets:
            status = 0
            for _ in range(230):
                c = sockets.enter_context(contextlib.closing(http.client.HTTPConnection("127.0.0.1", port, timeout=2)))
                c.request("GET", "/v1/events")
                r = sockets.enter_context(c.getresponse())
                if r.status == 503:
                    self.assertEqual(json.loads(r.read())["error"]["code"], "overloaded")
                    break
                self.assertEqual(r.status, 200)
                status += 1
            self.assertGreater(status, 0)
            self.assertLess(status, 230)
            self.assertEqual(request(port, "GET", "/healthz")[0], 200)

    def test_raise_limit(self):
        with server(self.dir, (128, 4096)) as (port, log), contextlib.ExitStack() as sockets:
            for _ in range(160):
                sockets.enter_context(socket.create_connection(("127.0.0.1", port), timeout=2))
            self.assertEqual(request(port, "GET", "/readyz")[0], 200)


if __name__ == "__main__":
    unittest.main()
