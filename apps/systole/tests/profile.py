"""Build a disposable instrumented executable to inspect group sizes and disk costs.

Run node apps/systole/tests/load.mjs dist/instrumented 1 with stderr redirected.
Timings are nanoseconds. Group fields are count, begin, apply, finish, commit,
then replies and enqueueing hints. Sync time is included in commit time.
"""
import shutil
import subprocess
from pathlib import Path
from tempfile import TemporaryDirectory

root = Path(__file__).resolve().parents[3]
destination = root / "dist" / "instrumented"
destination.parent.mkdir(exist_ok=True)

def edit(path, old, new):
    text = path.read_text()
    if old not in text:
        raise ValueError("missing instrumentation site " + old)
    path.write_text(text.replace(old, new, 1))

with TemporaryDirectory() as directory:
    tmp = Path(directory)
    for name in ("workspace.blood", "package.lock"):
        shutil.copy(root / name, tmp / name)
    shutil.copytree(root / "pkg/core", tmp / "pkg/core")
    app = tmp / "apps/systole"
    app.mkdir(parents=True)
    for path in (root / "apps/systole").glob("*.blood"):
        shutil.copy(path, app)
    main = app / "main.blood"
    edit(main, "start(server_config(args)?,token)?", "provide { ProbeFs } { start(server_config(args)?,token)? }")
    with main.open("a") as f:
        f.write("""
priv layer ProbeFs: std.sys.Fs needs { std.sys.Fs, std.sys.Clock, std.sys.Stdio } {
    fn sync(fd: std.os.Fd, how: std.os.SyncMode) fails { std.sys.IoError } {
        let start = std.sys.Clock.now()
        std.sys.Fs.sync(fd, how)?
        let elapsed = std.sys.Clock.now() - start
        let stable = how is .Stable
        std.sys.Stdio.eprintln("sync $stable $elapsed")
    }
    ..
}
""")
    writer = app / "writer.blood"
    # Allow commit_group, tick and write_loop to print their samples.
    for _ in range(3):
        edit(writer, "needs { sql.Db, systole.core.Zones, Hints, std.sys.Clock } fails",
             "needs { std.sys.Stdio, sql.Db, systole.core.Zones, Hints, std.sys.Clock } fails")
    edit(writer, "let result = try sql.tx_write", """let count = ops.len()
    let begin = std.sys.Clock.now()
    let applying = begin
    let checking = begin
    let result = try sql.tx_write""")
    edit(writer, "let group = systole.core.Group.new(now,deadline)", """applying = std.sys.Clock.now()
            let group = systole.core.Group.new(now,deadline)""")
    edit(writer, "work = group.work()", """checking = std.sys.Clock.now()
            work = group.work()""")
    edit(writer, "    next\n}", """    let done = std.sys.Clock.now()
    std.sys.Stdio.eprintln("group $count ${applying-begin} ${checking-applying} ${applied-checking} $commit_ns ${done-applied-commit_ns}")
    next
}""")
    edit(writer, "deadline = tick(stats, hints, ring, now, keep, mut sweep, door, mut waits)?", """let t = std.sys.Clock.now()
            deadline = tick(stats, hints, ring, now, keep, mut sweep, door, mut waits)?
            std.sys.Stdio.eprintln("tick ${std.sys.Clock.now()-t}")""")
    subprocess.run(["blood", "build", "systole.app.main", "-o", destination], cwd=tmp, check=True)
