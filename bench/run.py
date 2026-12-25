import argparse
import concurrent.futures
import contextlib
import json
import os
import platform
import random
import secrets
import select
import subprocess
import threading
import time
import traceback
from pathlib import Path

from store import SETTINGS as cfg, SUITES, Store, docker, prepare, size

aux = cfg["auxConcurrency"]
timeout = cfg["timeout"]


@contextlib.contextmanager
def child(command, **kwargs):
    process = subprocess.Popen(command, stdout=subprocess.PIPE, **kwargs)
    try:
        yield process
    finally:
        if process.poll() is None:
            process.kill()
        process.wait()
        process.stdout.close()


def pickup(s, profile):
    warm = profile["warm"]
    n = warm + profile["latency"]
    args = dict(n=n, c=aux, rate=cfg["rate"], warm=warm)
    with child(s.command("work", **args)) as worker:
        if not select.select([worker.stdout], [], [], timeout)[0] or json.loads(worker.stdout.readline()) != "ready":
            raise RuntimeError("worker did not initialize")
        producer = s.run("put", **args)
        data, _ = worker.communicate(timeout=timeout)
        if worker.returncode:
            raise RuntimeError("pickup worker failed")
        result = json.loads(data.splitlines()[-1])
        if len(result["latency"]) != n - warm or min(result["latency"]) < 0:
            raise ValueError("invalid pickup samples")
        return dict(producer=producer, worker=result)


def timings(s, profile, rng):
    warm, n = profile["warm"], profile["jobs"]
    s.run("put", warm, aux)
    s.run("work", warm, aux)
    cases = list(cfg["concurrency"])
    if not s.config.get("singleOnly"):
        cases.append("batch")
    if s.tool in cfg["clients"]:
        cases.append("full")
    rng.shuffle(cases)
    results = {}
    for case in cases:
        batch = cfg["batch"] if case in ("batch", "full") else 1
        c = {"batch": 1, "full": cfg["full"]["producers"]}.get(case, case)
        slots = {"batch": aux, "full": cfg["full"]["slots"]}.get(case, case)
        limit = s.config.get("maxSlots", slots)
        if n % batch or warm % batch:
            raise ValueError("job counts must be multiples of batch size")
        producer = s.run("put", n + warm, c, batch=batch, warm=warm)
        # A client that can't have that many still has to drain the queue. The report leaves it out.
        worker = s.run("work", n + warm, min(slots, limit)) | {"limited": slots > limit}
        results[str(case)] = dict(producer=producer, worker=worker)
    return results


def resources(s, profile):
    n = profile["disk"]
    before = s.disk()
    idle = s.memory()
    stop = threading.Event()

    def sample():
        values = [idle]
        while not stop.wait(cfg["sampleSeconds"]):
            values.append(s.memory())
        values.append(s.memory())
        return values

    with concurrent.futures.ThreadPoolExecutor(1) as pool:
        samples = pool.submit(sample)
        try:
            producer = s.run("put", n, aux, batch=1 if s.config.get("singleOnly") else cfg["batch"])
            worker = s.run("work", n, aux)
        finally:
            stop.set()
        return dict(before=before, after=s.disk(), memory=samples.result(), producer=producer, worker=worker)


def crash(s, profile):
    # No consumers. A single producer writes one line after each positive reply.
    with child(s.command("crash"), stderr=subprocess.PIPE, bufsize=0) as producer:
        received = []
        while len(received) < profile["crashAfter"]:
            if not select.select([producer.stdout], [], [], timeout)[0]:
                raise TimeoutError("no enqueue confirmations")
            line = producer.stdout.readline()
            if not line:
                raise RuntimeError(producer.stderr.read().decode())
            received.append(int(line))
        docker("kill", "--signal=KILL", s.cid)
        try:
            tail, _ = producer.communicate(timeout=3)
        except subprocess.TimeoutExpired:
            producer.kill()
            tail, _ = producer.communicate()
        received.extend(map(int, tail.splitlines()))
    if received != list(range(len(received))):
        raise ValueError("noncontiguous confirmation log")
    s.start()
    count = s.run("count")["count"]
    work = s.run("work", count, aux, recovery=True) if count else {"ids": []}
    ids, corrupt = work["ids"], work.get("corrupt", 0)
    if len(set(ids)) + corrupt != count or set(ids) - set(range(len(received) + 1)):
        raise ValueError("unexpected recovered IDs")
    missing = sorted(set(received) - set(ids))
    return dict(confirmed=len(received), missing=len(missing), lostIds=missing, recovered=sorted(ids), corrupt=corrupt)


def metadata():
    commands = ["uname -a", "node -v", "npm ls --depth=0", "go version", "go list -m all",
                "docker version", "df -h .", "git rev-parse HEAD"]
    if platform.system() == "Linux":
        commands += ["lscpu", "lsblk -o NAME,TYPE,SIZE,ROTA,MODEL", "findmnt -T ."]
    return {cmd: subprocess.check_output(cmd.split(), text=True).strip() for cmd in commands}


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--official", action="store_true")
    parser.add_argument("--seed", type=int, default=secrets.randbits(52))
    parser.add_argument("--out", type=Path, default=Path("out"))
    parser.add_argument("--suite", choices=SUITES, default="tools")
    parser.add_argument("tools", nargs="*")
    args = parser.parse_args()
    mode = "official" if args.official else "quick"
    if args.official and (args.tools or os.getenv("GITHUB_EVENT_NAME") != "workflow_dispatch"):
        parser.error("official runs require a manual workflow dispatch with all tools")
    profile = cfg[mode]
    rng = random.Random(args.seed)
    specs = SUITES[args.suite]
    tools = args.tools or [k for k, v in specs.items() if v.get("enabled", True)]
    args.out.mkdir(parents=True, exist_ok=False)
    meta = dict(suite=args.suite, mode=mode, seed=args.seed, config=cfg, tools=tools, host=metadata(),
                server_sha=os.getenv("SERVER_SHA"), run=os.getenv("GITHUB_RUN_ID"), command="python3 run.py " +
                ("--official " if args.official else "") + ("--suite clients " if args.suite == "clients" else "") + f"--seed {args.seed} " + " ".join(args.tools))
    (args.out / "host.json").write_text(json.dumps(meta, indent=2))
    images, sizes = {}, {}
    for store in sorted({specs[t]["store"] for t in tools}):
        print("Preparing", store, flush=True)
        images[store] = prepare(store)
        sizes[store] = size(store, images[store])
    failed = False
    for trial in range(1, profile["runs"] + 1):
        order = rng.sample(tools, len(tools))
        for index, tool in enumerate(order):
            print(f"Run {trial} • {tool}", flush=True)
            store = specs[tool]["store"]
            s = Store(tool, images[store])
            result = dict(tool=tool, trial=trial, position=index, size=sizes[store])
            try:
                with s.running():
                    result["timings"] = timings(s, profile, rng)
                    result["pickup"] = pickup(s, profile)
                if args.suite == "tools":
                    with s.running():
                        result["resources"] = resources(s, profile)
                    with s.running():
                        result["crash"] = crash(s, profile)
            except Exception as error:
                failed = True
                result["error"] = type(error).__name__
                traceback.print_exc()
            path = args.out / f"run-{trial}-{tool}.json"
            path.write_text(json.dumps(result, indent=2))
    if failed:
        raise SystemExit("Some runs failed validation")


if __name__ == "__main__":
    main()
