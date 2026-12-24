"""Render only complete, validated trials. No dependencies outside Python."""
import json
import math
import statistics
import sys
from pathlib import Path


def percentile(samples, p):
    return sorted(samples)[math.ceil(p * len(samples) / 100) - 1] / 1000


def summary(values, mark=""):
    if values[0] is None:
        return "—"
    text = f"{statistics.median(values):,.2f}"
    if mark:
        text = f"**{text}**" if mark == "best" else text + " †"
    if len(values) > 1:
        text += f" [{min(values):,.2f}–{max(values):,.2f}]"
    return text


def report(folder):
    meta = json.loads((folder / "host.json").read_text())
    cfg = meta["config"]
    profile = cfg[meta["mode"]]
    runs = {}
    invalid = []
    for tool in meta["tools"]:
        group = []
        for trial in range(1, profile["runs"] + 1):
            path = folder / f"run-{trial}-{tool}.json"
            if not path.exists():
                break
            r = json.loads(path.read_text())
            if "error" in r or r["tool"] != tool or r["trial"] != trial:
                break
            group.append(r)
        if len(group) != profile["runs"]:
            invalid.append(tool)
        else:
            runs[tool] = group
    print("# Queue benchmarks")
    print("\n`" + meta["command"].strip() + "` in the benchmark directory. "
          f"{profile['runs']} run(s) per tool. Values are medians with [min–max] across runs. "
          "**Bold** is the best of a column. If that system lost confirmed jobs in the crash test, † is the best that lost none.")
    if meta["mode"] == "quick":
        print("\n**Smoke test only.** Short samples include startup effects and cannot establish performance.")
    if invalid:
        print("\nIncomplete or failed, excluded from all tables — " + ", ".join(invalid))

    def table(title, columns, row):
        print("\n## " + title + "\n")
        print("| System | " + " | ".join(columns) + " |")
        print("|---|" + "---|" * len(columns))
        for tool, group in runs.items():
            print("| " + tool + " | " + " | ".join(row(tool, group)) + " |")

    safe = {tool for tool, group in runs.items() if not any(r["crash"]["missing"] for r in group)}

    def metrics(title, columns, extract, best=min):
        """Marks the best median of each column, and the best among the systems that lost nothing."""
        values = {tool: list(zip(*map(extract, group), strict=True)) for tool, group in runs.items()}
        marks = {}
        for column in range(len(columns)):
            medians = {tool: statistics.median(v[column]) for tool, v in values.items() if v[column][0] is not None}
            if not medians:
                continue
            winner = best(medians, key=medians.get)
            marks[winner, column] = "best"
            if winner not in safe and safe & medians.keys():
                marks[best(safe & medians.keys(), key=medians.get), column] = "safe"
        table(title, columns, lambda tool, _: [summary(v, marks.get((tool, i), "")) for i, v in enumerate(values[tool])])

    keys = list(map(str, cfg["concurrency"]))
    n = profile["jobs"]
    metrics("Enqueue, jobs/s", keys + ["Batch × 100, one producer"],
            lambda r: [n / r["timings"][k]["producer"]["seconds"] if k in r["timings"] else None
                       for k in keys + ["batch"]], max)
    metrics("Claim through confirmed completion, jobs/s", keys,
            lambda r: [(n + profile["warm"]) / r["timings"][k]["worker"]["seconds"] for k in keys], max)
    metrics(f"Pickup at {cfg['rate']} jobs/s, ms", ["p50", "p95", "p99", "Max send lag"],
            lambda r: [percentile(r["pickup"]["worker"]["latency"], p) for p in (50, 95, 99)]
            + [r["pickup"]["producer"]["lagMs"]])
    metrics("Memory, MiB", ["Server idle", "Server peak", "Producer idle", "Producer peak",
                            "Worker idle", "Worker peak"],
            lambda r: [v / 1024 for v in [r["resources"]["memory"][0], max(r["resources"]["memory"])]
                       + [r["resources"][role][key] for role in ("producer", "worker") for key in ("idle", "peak")]])
    metrics(f"Data volume after {profile['disk']:,} finished jobs, MiB", ["Empty", "After", "Growth"],
            lambda r: [v / 1024 for v in [r["resources"]["before"], r["resources"]["after"],
                                          r["resources"]["after"] - r["resources"]["before"]]])
    metrics("Server and store distribution, MiB", ["Compressed", "Installed"],
            lambda r: [r["size"][key] / 2**20 for key in ("download", "installed")])
    table("SIGKILL during single enqueues", ["Confirmed", "Missing", "Damaged", "Missing / confirmed per run", "Flush policy"],
          lambda t, group: [summary([r["crash"][k] for r in group]) for k in ("confirmed", "missing", "corrupt")]
          + [", ".join(f"{r['crash']['missing']}/{r['crash']['confirmed']}" for r in group), cfg["tools"][t]["flush"]])
    print("\nSIGKILL leaves the OS page cache intact. This does not simulate power loss.")
    if invalid:
        raise SystemExit(1)


if __name__ == "__main__":
    report(Path(sys.argv[1] if len(sys.argv) > 1 else "out"))
