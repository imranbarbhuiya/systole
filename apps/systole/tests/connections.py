"""Real HTTP connection deadlines, admission and shutdown. Set SYSTOLE_BIN if needed."""
import contextlib
import http.client
import json
from pathlib import Path
import select
import socket
import tempfile
import time
import unittest

from boundaries import request, server


class Connections(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.path = Path(tmp.name)

    def test_upload_and_idle(self):
        with server(self.path) as (port, _), contextlib.ExitStack() as stack:
            def connect():
                return stack.enter_context(contextlib.closing(http.client.HTTPConnection("127.0.0.1", port, timeout=3)))
            idle, slow = connect(), connect()
            idle.request("GET", "/healthz")
            idle.getresponse().read()
            original = idle.sock
            body = json.dumps({"queue":"upload", "payload":"x"*900000}).encode()
            slow.putrequest("POST", "/v1/jobs")
            slow.putheader("Content-Length", str(len(body)))
            slow.endheaders()
            drip = stack.enter_context(socket.create_connection(("127.0.0.1", port), timeout=1))
            drip.sendall(b"GET /healthz HTTP/1.1\r\nX-Slow: ")
            for i in range(6):
                if i < 4:
                    drip.sendall(b"a")
                time.sleep(1)
                with self.subTest(chunk=i):
                    slow.send(body[i*len(body)//6:(i+1)*len(body)//6])
            with self.subTest("slow body"):
                self.assertEqual(slow.getresponse().status, 201)
            with self.subTest("reuse"):
                idle.request("POST", "/v1/jobs", '{"queue":"idle"}')
                self.assertIs(idle.sock, original)
                self.assertEqual(idle.getresponse().status, 201)
            with self.subTest("partial header"):
                self.assertIn(drip.recv(200).split(b" ")[0], (b"", b"HTTP/1.1"))

    def test_rejected_upload(self):
        with server(self.path) as (port, _), socket.socket() as s:
            s.setsockopt(socket.SOL_SOCKET, socket.SO_SNDBUF, 4096)
            s.settimeout(4)
            s.connect(("127.0.0.1", port))
            body = b"x" * 1048580
            s.sendall(f"POST /v1/jobs HTTP/1.1\r\nHost: 127.0.0.1:{port}\r\nContent-Length: {len(body)}\r\n\r\n".encode())
            # The server may have already rejected the header while this
            # upload is in flight. A reset would mask the 413 from the client.
            time.sleep(0.05)
            s.sendall(body)
            self.assertIn(b"413", s.recv(256))

    def test_pressure(self):
        with server(self.path, (128,128)) as (port, _), contextlib.ExitStack() as stack:
            def connect():
                c = stack.enter_context(contextlib.closing(http.client.HTTPConnection("127.0.0.1", port, timeout=2)))
                c.request("GET", "/healthz")
                r = c.getresponse()
                self.assertEqual(r.status, 200)
                r.read()
                return c
            first = connect()
            time.sleep(0.1)
            recent = [connect() for _ in range(75)]
            self.assertTrue(select.select([first.sock], [], [], 1)[0])
            self.assertEqual(first.sock.recv(1), b"")
            recent[-1].request("GET", "/readyz")
            self.assertEqual(recent[-1].getresponse().status, 200)

    def test_full_before_first_reply(self):
        with server(self.path, (128,128)) as (port, _), contextlib.ExitStack() as stack:
            # Every slot fills before any client has sent its first header.
            clients = [stack.enter_context(socket.create_connection(("127.0.0.1", port), timeout=2)) for _ in range(64)]
            for c in clients:
                c.sendall(f"GET /healthz HTTP/1.1\r\nHost: 127.0.0.1:{port}\r\n\r\n".encode())
            for c in clients:
                self.assertIn(b"200 OK", c.recv(256))
            self.assertEqual(request(port, "GET", "/healthz")[0], 200)

    def test_stream_cap(self):
        with server(self.path, (128,128)) as (port, _), contextlib.ExitStack() as stack:
            for _ in range(56):
                c = stack.enter_context(contextlib.closing(http.client.HTTPConnection("127.0.0.1", port, timeout=2)))
                c.request("GET","/v1/events")
                self.assertEqual(stack.enter_context(c.getresponse()).status, 200)
            for i in range(20):
                c = stack.enter_context(contextlib.closing(http.client.HTTPConnection("127.0.0.1", port, timeout=2)))
                c.request("GET","/v1/events")
                r = c.getresponse()
                self.assertEqual(r.status, 503)
                self.assertTrue(r.will_close, i)
                self.assertEqual(json.loads(r.read())["error"]["code"], "overloaded")
            self.assertEqual(request(port,"GET","/healthz")[0], 200)
            for _ in range(20):
                s = stack.enter_context(socket.create_connection(("127.0.0.1", port), timeout=2))
                s.sendall(f"GET /v1/events HTTP/1.1\r\nHost: 127.0.0.1:{port}\r\n\r\n".encode())
            self.assertEqual(request(port, "GET", "/healthz")[0], 200)
            stack.close()
            time.sleep(0.15)
            with contextlib.closing(http.client.HTTPConnection("127.0.0.1", port, timeout=2)) as c:
                c.request("GET", "/v1/events")
                with c.getresponse() as r:
                    self.assertEqual(r.status, 200)

    def test_queue_limit(self):
        with server(self.path) as (port, _):
            path = "/v1/events?queues=" + ",".join(f"q{i}" for i in range(600))
            self.assertEqual(request(port,"GET",path)[0], 400)


if __name__ == "__main__":
    unittest.main()
