"""A private container and a fresh data volume for each experiment."""
import contextlib
import gzip
import json
import secrets
import socket
import subprocess
import time
from pathlib import Path

SETTINGS = json.loads(Path("settings.json").read_text())
SUITES = {
    "tools": SETTINGS["tools"],
    # The same server, driven by each of its clients and by plain HTTP.
    "clients": {name: SETTINGS["tools"]["systole"] | spec for name, spec in SETTINGS["clients"].items()},
}


def docker(*args, **kw):
    return subprocess.check_output(["docker", *args], **kw).decode().strip()


def prepare(store):
    spec = SETTINGS["stores"][store]
    if "image" in spec:
        image = spec["image"]
        docker("pull", image)
        return image
    if store == "beanstalkd":
        return docker("build", "-q", "-", input=Path("Beanstalk.Dockerfile").read_bytes())
    return docker("build", "-q", "-f", "-", ".", input=b"""
FROM debian:trixie-slim@sha256:faa19aad47c2bab02ff384beff2e98af8a452d6a089015a639b502e123d48979
COPY systole /systole
""")


def size(store, image):
    if store in ("beanstalkd", "systole"):
        cid = docker("create", image, "/" + store)
        try:
            binary = subprocess.check_output(["docker", "cp", f"{cid}:/{store}", "-"])
            import io
            import tarfile
            with tarfile.open(fileobj=io.BytesIO(binary)) as archive:
                data = archive.extractfile(archive.next()).read()
            return dict(download=len(gzip.compress(data, mtime=0)), installed=len(data))
        finally:
            docker("rm", cid)

    def manifest(ref):
        return json.loads(docker("buildx", "imagetools", "inspect", "--raw", ref))

    info = json.loads(docker("image", "inspect", image))[0]
    layers = manifest(image)
    if "manifests" in layers:
        digest = next(m["digest"] for m in layers["manifests"]
                      if m["platform"]["os"] == "linux" and
                      m["platform"]["architecture"] == info["Architecture"])
        layers = manifest(image.split("@")[0] + "@" + digest)
    return dict(download=sum(layer["size"] for layer in layers["layers"]),
                installed=info["Size"], image=image)


class Store:
    def __init__(self, tool, image):
        self.tool = tool
        self.config = (SUITES["tools"] | SUITES["clients"])[tool]
        self.store = self.config["store"]
        self.spec = SETTINGS["stores"][self.store]
        self.image = image
        self.token = secrets.token_hex(16)

    def execute(self, *args):
        return docker("exec", self.cid, *args, stderr=subprocess.PIPE)

    @contextlib.contextmanager
    def running(self):
        name = "systole-bench-" + secrets.token_hex(10)
        volume = docker("volume", "create", name)
        try:
            args = ["--name", name, "-v", volume + ":" + self.spec["volume"],
                    "-p", f"127.0.0.1::{self.spec['port']}"]
            if self.store == "postgres":
                args += ["-e", "POSTGRES_PASSWORD=" + self.token]
            if self.store == "systole":
                args += ["-e", "SYSTOLE_TOKEN=" + self.token]
            self.cid = docker("create", *args, self.image, *self.config.get("cmd", []))
            try:
                self.start()
                yield self
            except Exception:
                print(docker("logs", "--tail", "15", self.cid), flush=True)
                raise
            finally:
                docker("rm", "-fv", self.cid)
        finally:
            docker("volume", "rm", volume)

    def start(self):
        docker("start", self.cid)
        self.port = int(docker("port", self.cid, str(self.spec["port"])).split(":")[-1])
        for _ in range(150):
            try:
                with socket.create_connection(("127.0.0.1", self.port), timeout=1) as sock:
                    sock.settimeout(1)
                    if self.store == "postgres":
                        if self.execute("psql", "-U", "postgres", "-Atc",
                                        "show synchronous_commit; show fsync") != "on\non":
                            raise RuntimeError("unsafe Postgres settings")
                        # During init the temporary postmaster only accepts Unix sockets.
                        self.execute("pg_isready", "-h", "127.0.0.1", "-U", "postgres")
                    elif self.store == "redis":
                        sock.sendall(b"PING\r\n")
                        if b"PONG" not in sock.recv(100):
                            raise OSError()
                        values = self.execute("redis-cli", "--raw", "config", "get",
                                              "save", "appendonly", "appendfsync").splitlines()
                        policy = dict(zip(values[::2], values[1::2]))
                        if self.tool == "bullmq-aof":
                            if policy["appendonly"] != "yes" or policy["appendfsync"] != "always":
                                raise RuntimeError("unexpected AOF policy")
                        elif policy["appendonly"] != "no" or policy["save"] != "3600 1 300 100 60 10000":
                            raise RuntimeError("unexpected snapshot policy")
                    elif self.store == "faktory":
                        if b"HI " not in sock.recv(100):
                            raise OSError()
                    elif self.store == "systole":
                        sock.sendall(b"GET /healthz HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")
                        if b"200" not in sock.recv(100):
                            raise OSError()
                    else:
                        sock.sendall(b"list-tubes\r\n")
                        if b"OK" not in sock.recv(100):
                            raise OSError()
                return
            except (OSError, subprocess.CalledProcessError):
                time.sleep(.2)
        raise TimeoutError("server did not start")

    def memory(self):
        return int(self.execute("cat", "/sys/fs/cgroup/memory.current")) // 1024

    def cpu(self):
        """Seconds of processor time the container has used."""
        path = Path(f"/sys/fs/cgroup/system.slice/docker-{self.cid}.scope/cpu.stat")
        # Reading it from the host costs the container nothing.
        text = path.read_text() if path.exists() else self.execute("cat", "/sys/fs/cgroup/cpu.stat")
        return int(dict(line.split() for line in text.splitlines())["usage_usec"]) / 1e6

    def disk(self):
        return int(self.execute("du", "-sk", self.spec["volume"]).split()[0])

    def command(self, role, n=0, c=1, batch=1, rate=0, warm=0, recovery=False):
        opts = {k: SETTINGS[k] for k in ("pad", "pool", "riverFetchCooldownMs", "notify", "burstWhenBatchFull")}
        opts.update(tool=self.config.get("adapter", self.tool), port=self.port, token=self.token, role=role, n=n,
                    c=c, batch=batch, rate=rate, warm=warm, recovery=recovery)
        return self.config.get("command", ["node", "driver.mjs"]) + [json.dumps(opts)]

    def run(self, *args, **kw):
        before = self.cpu()
        output = subprocess.check_output(self.command(*args, **kw), timeout=SETTINGS["timeout"])
        return json.loads(output.splitlines()[-1]) | {"serverCpu": self.cpu() - before}
