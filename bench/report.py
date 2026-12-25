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
        text = f"{'🏆' if mark == 'best' else '🛡️'} **{text}**"
    if len(values) > 1:
        text += f" [{min(values):,.2f}–{max(values):,.2f}]"
    return text


def load(folder, meta, profile):
    """The systems with a full set of valid runs, and the names of the others."""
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
    return runs, invalid


def clients(folder, meta):
    """One Systole server, driven by plain HTTP and by each of its clients."""
    cfg = meta["config"]
    profile = cfg[meta["mode"]]
    runs, invalid = load(folder, meta, profile)
    n, drained = profile["jobs"], profile["jobs"] + profile["warm"]
    producers, slots = cfg["full"]["producers"], cfg["full"]["slots"]
    plain = list(map(str, cfg["concurrency"]))
    puts, works = [*plain, "batch", "full"], [*plain, "full"]
    adding = [*plain, "Batch × 100", f"Batch × 100, {producers} at once"]
    finishing = [*plain, str(slots)]

    def table(first, columns, rows):
        print(f"\n| {first} | " + " | ".join(columns) + " |\n|" + "---|" * (len(columns) + 1))
        for name, values in rows:
            print(f"| {name} | " + " | ".join(map(summary, values)) + " |")

    def each(keys, extract):
        return [[extract(r["timings"][key]) for r in group] for key in keys]

    if invalid:
        print("\nIncomplete or failed, excluded from the tables below — " + ", ".join(invalid))
    if group := runs.pop("http", None):
        print("\n## Server only: direct HTTP requests, no client library")
        table("Adding", adding, [
            ("Jobs/s", each(puts, lambda t: n / t["producer"]["seconds"])),
            ("Server CPU, µs per job", each(puts, lambda t: t["producer"]["serverCpu"] / drained * 1e6)),
        ])
        table("Finishing, jobs per request", finishing, [
            ("Jobs/s", each(works, lambda t: drained / t["worker"]["seconds"])),
            ("Server CPU, µs per job", each(works, lambda t: t["worker"]["serverCpu"] / drained * 1e6)),
        ])
        table(f"Pickup at {cfg['rate']} jobs/s", ["p50", "p95", "p99"], [
            ("ms", [[percentile(r["pickup"]["worker"]["latency"], p) for r in group] for p in (50, 95, 99)])])

    def finished(r, key, extract):
        worker = r["timings"][key]["worker"]
        return None if worker.get("limited") else extract(worker)

    def by_client(title, columns, extract):
        print("\n## By language: " + title)
        table("Client", columns, [(tool, zip(*map(extract, group), strict=True)) for tool, group in runs.items()])

    def why_dash():
        for tool, group in runs.items():
            if any(t["worker"].get("limited") for r in group for t in r["timings"].values()):
                print(f"\n—: `{tool}` can't run {slots} jobs at once. It finished them {cfg['clients'][tool]['maxSlots']} at a time, "
                      "so there is no figure to compare.")

    if runs:
        by_client("adding, jobs/s", adding, lambda r: [n / r["timings"][k]["producer"]["seconds"] for k in puts])
        by_client("finishing, jobs/s", finishing, lambda r: [finished(r, k, lambda w: drained / w["seconds"]) for k in works])
        why_dash()
        by_client("client CPU while adding, µs per job", adding,
                  lambda r: [r["timings"][k]["producer"]["cpu"] / n * 1e6 for k in puts])
        by_client("client CPU while finishing, µs per job", finishing,
                  lambda r: [finished(r, k, lambda w: w["cpu"] / drained * 1e6) for k in works])
        why_dash()
        by_client(f"pickup at {cfg['rate']} jobs/s in ms, peak memory in MiB", ["p50", "p95", "p99", "Producer", "Worker"],
                  lambda r: [percentile(r["pickup"]["worker"]["latency"], p) for p in (50, 95, 99)]
                  + [r["timings"]["64"][role]["peak"] / 1024 for role in ("producer", "worker")])
    if invalid:
        raise SystemExit(1)


def report(folder):
    meta = json.loads((folder / "host.json").read_text())
    if meta["suite"] == "clients":
        return clients(folder, meta)
    cfg = meta["config"]
    profile = cfg[meta["mode"]]
    runs, invalid = load(folder, meta, profile)
    print("# Queue benchmarks")
    print("\n`" + meta["command"].strip() + "` in the benchmark directory. "
          f"{profile['runs']} run(s) per tool. Values are medians with [min–max] across runs. "
          "🏆 is the best of a column. If that system lost confirmed jobs in the crash test, 🛡️ is the best that lost none.")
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
    drained = n + profile["warm"]
    metrics("Server CPU, µs per job", [f"Adding, {k}" for k in keys] + ["Adding, batch × 100"] + [f"Finishing, {k}" for k in keys],
            lambda r: [r["timings"][k]["producer"]["serverCpu"] / drained * 1e6 if k in r["timings"] else None for k in keys + ["batch"]]
            + [r["timings"][k]["worker"]["serverCpu"] / drained * 1e6 for k in keys])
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
