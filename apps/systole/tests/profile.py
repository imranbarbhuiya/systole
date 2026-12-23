"""Build a disposable instrumented executable to inspect group sizes and disk costs.

Run node apps/systole/tests/load.mjs dist/instrumented 1 with stderr redirected.
Timings are nanoseconds. Group fields are count, begin, apply, next_wake, commit,
then replies and event delivery. Sync time is included in commit time.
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
    edit(writer, "needs { sql.Db, systole.core.Zones, http.SseHub } fails",
         "needs { std.sys.Clock, std.sys.Stdio, sql.Db, systole.core.Zones, http.SseHub } fails")
    edit(writer, "needs { sql.Db, systole.core.Zones, http.SseHub, std.sys.Clock } fails",
         "needs { std.sys.Stdio, sql.Db, systole.core.Zones, http.SseHub, std.sys.Clock } fails")
    edit(writer, "let result = try sql.tx_write", """let count = ops.len()
    let begin = std.sys.Clock.now()
    let applying = begin
    let checking = begin
    let committing = begin
    let result = try sql.tx_write""")
    edit(writer, "let group = systole.core.Group.new(now)", """applying = std.sys.Clock.now()
            let group = systole.core.Group.new(now)""")
    edit(writer, "(move events, systole.core.next_wake()?)", """checking = std.sys.Clock.now()
            let deadline = systole.core.next_wake()?
            committing = std.sys.Clock.now()
            (move events, deadline)""")
    edit(writer, "if result is .Err(e)", """let committed = std.sys.Clock.now()
    if result is .Err(e)""")
    edit(writer, "    next\n}", """    let done = std.sys.Clock.now()
    std.sys.Stdio.eprintln("group $count ${applying-begin} ${checking-applying} ${committing-checking} ${committed-committing} ${done-committed}")
    next
}""")
    edit(writer, "deadline = tick(hints, now, keep)?", """let t = std.sys.Clock.now()
            deadline = tick(hints, now, keep)?
            std.sys.Stdio.eprintln("tick ${std.sys.Clock.now()-t}")""")
    subprocess.run(["blood", "build", "systole.app.main", "-o", destination], cwd=tmp, check=True)
