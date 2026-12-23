"""Exercise read isolation and commit failure in a disposable copy of the server."""
import http.client
import json
import os
import select
import shutil
import subprocess
from pathlib import Path
from tempfile import TemporaryDirectory

root = Path(__file__).resolve().parents[3]


def replace(path, old, new):
    code = path.read_text()
    assert code.count(old) == 1, old
    path.write_text(code.replace(old, new))


def build(tmp):
    for name in ("workspace.blood", "package.lock"):
        shutil.copy(root / name, tmp)
    shutil.copytree(root / "pkg/core", tmp / "pkg/core")
    app = tmp / "apps/systole"
    app.mkdir(parents=True)
    for path in (root / "apps/systole").glob("*.blood"):
        shutil.copy(path, app)
    replace(app / "readers.blood", "let a = query(", """std.sys.Stdio.eprintln("reading")
        std.sys.Clock.sleep(std.time.seconds(1))
        let a = query(""")
    writer = app / "writer.blood"
    replace(writer, "let deadline = now_ms()", """let fail_next = false
    let deadline = now_ms()""")
    call = "commit_group(hints, ch, move first, now_ms())?"
    replace(writer, call, "provide { CommitProbe(fail_next) } { " + call + " }\n                fail_next = true")
    with writer.open("a") as f:
        f.write("""
priv layer CommitProbe(broken: bool): sql.Db needs { sql.Db } {
    fn commit(id: u64) fails { sql.Error } {
        if broken { fail sql.Error.Transaction }
        sql.Db.commit(id)?
    }
    ..
}
""")
    subprocess.run(["blood", "build", "--dev", "systole.app.main", "-o", "probe"], check=True, cwd=tmp)


def verify(process):
    def line():
        assert select.select([process.stderr], [], [], 5)[0], "Missing server output"
        return process.stderr.readline().strip()

    port = int(line().rsplit(b":", 1)[1])
    connections = [http.client.HTTPConnection("127.0.0.1", port, timeout=4) for _ in range(3)]
    try:
        a, b, writer = connections
        for reader in (a, b):
            reader.request("GET", "/readyz")
            assert line() == b"reading"
        writer.request("POST", "/v1/jobs", '{"queue":"probe"}')
        r = writer.getresponse()
        assert r.status == 201, r.read()
        r.read()
        assert not select.select([a.sock, b.sock], [], [], 0)[0], "Readers blocked a write"
        print("ok write completed before both blocked reads")
        for reader in (a, b):
            assert reader.getresponse().status == 200
        writer.request("POST", "/v1/jobs", '{"queue":"probe"}')
        r = writer.getresponse()
        assert r.status == 503, r.read()
        assert json.loads(r.read())["error"]["code"] == "commit_unknown"
        assert process.wait(timeout=8) == 1
        print("ok 503 commit_unknown, exit 1")
    finally:
        for conn in connections:
            conn.close()


with TemporaryDirectory() as directory:
    build(Path(directory))
    p = subprocess.Popen(
        ["./probe", "serve", "--addr", "127.0.0.1:0", "--workers", "2"],
        cwd=directory, env={**os.environ, "SYSTOLE_TOKEN": ""}, stderr=subprocess.PIPE, bufsize=0,
    )
    try:
        verify(p)
    finally:
        if p.poll() is None:
            p.kill()
            p.wait()
        print(p.stderr.read().decode().strip())
