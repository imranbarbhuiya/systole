"""Build a disposable instrumented executable to inspect group sizes and disk costs."""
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
    for fn in ("commit_group", "write_loop"):
        text = writer.read_text()
        i = text.index("needs { ", text.index("priv fn " + fn)) + len("needs { ")
        writer.write_text(text[:i] + "std.sys.Clock, std.sys.Stdio, " + text[i:].replace(", std.sys.Clock } fails", " } fails", 1) if fn == "write_loop" else text[:i] + "std.sys.Clock, std.sys.Stdio, " + text[i:])
    edit(writer, "let result = try sql.tx_write", """let count = ops.len()
    let begin = std.sys.Clock.now()
    let applying = begin
    let committing = begin
    let result = try sql.tx_write""")
    edit(writer, "let group = systole.core.Group.new(now)", """applying = std.sys.Clock.now()
            let group = systole.core.Group.new(now)""")
    edit(writer, "group.finish()?", """let changes = group.finish()?
            committing = std.sys.Clock.now()
            changes""")
    edit(writer, "if result is .Err(e)", """let committed = std.sys.Clock.now()
    std.sys.Stdio.eprintln("group $count ${applying-begin} ${committing-applying} ${committed-committing}")
    if result is .Err(e)""")
    edit(writer, "let wake = std.num.min(deadline,", "let t = std.sys.Clock.now()\n        let wake = std.num.min(deadline,")
    edit(writer, "let delay = std.num.clamp", 'std.sys.Stdio.eprintln("next ${std.sys.Clock.now()-t}")\n        let delay = std.num.clamp')
    subprocess.run(["blood", "build", "systole.app.main", "-o", destination], cwd=tmp, check=True)
