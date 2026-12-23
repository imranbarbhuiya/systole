"""Run python3 apps/systole/tests/boundaries.py with SYSTOLE_BIN set if needed."""
import contextlib
import http.client
import json
import os
from pathlib import Path
import resource
import select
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

if __name__ == "__main__":
    unittest.main()
