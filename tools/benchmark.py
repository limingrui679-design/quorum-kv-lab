"""Replay two Twitter cache workloads under the three registered commit policies."""

import argparse
import collections
import hashlib
import json
import platform
import random
import statistics
import subprocess
from pathlib import Path

from cluster import ROOT, Cluster, check_history, read_trace, save_history, write_json
from source_archive import archive_source

POLICIES = ("single", "fixed", "adaptive")


def quantile(values, p):
    ordered = sorted(values)
    pos = p * (len(ordered) - 1)
    lo = int(pos)
    frac = pos - lo
    if lo == len(ordered) - 1:
        return ordered[lo]
    return ordered[lo] + frac * (ordered[lo + 1] - ordered[lo])


def workload(number, window):
    rows = read_trace(number, window)
    keys = collections.Counter(r["key"] for r in rows)
    prefill = [
        {"id": f"prefill{i}", "op": "put", "key": key, "value": "seed"}
        for i, (key, _) in enumerate(keys.most_common(32))
    ]
    warm = [
        {"id": f"warm{i}", "op": "put", "key": f"warm-{i % 4}", "value": str(i)}
        for i in range(24)
    ]
    operations = [
        {
            "id": f"t{r['source_row']}",
            "op": r["op"],
            "key": r["key"],
            "value": r["value"],
        }
        for r in rows
    ]
    return prefill + warm, operations


def cell_name(number, window, clients, policy, repeat):
    return f"c{number:03}-{window}-n{clients:02}-{policy}-r{repeat}"


def schedule():
    output = []
    for repeat in range(3):
        cells = [
            (number, window, count)
            for number in (12, 17)
            for window in ("early", "late")
            for count in ((1, 8, 32) if window == "early" else (32,))
        ]
        random.Random(731 + repeat).shuffle(cells)
        policies = POLICIES[repeat:] + POLICIES[:repeat]
        for number, window, count in cells:
            for policy in policies:
                output.append((number, window, count, policy, repeat + 1))
    return output


def measure(out, number, window, clients, policy, repeat):
    name = cell_name(number, window, clients, policy, repeat)
    warmed, cmds = workload(number, window)
    with Cluster(policy) as c:
        warm = c.dispatch(warmed, 8, "warm")
        leader = c.find_leader()
        before = c.send(leader, "/status")
        rows = c.dispatch(cmds, clients, "measure")
        after = c.send(leader, "/status")
        if before["term"] != after["term"] or after["role"] != "leader":
            raise RuntimeError("leader changed in the steady-state experiment")
    stem = out / "histories" / f"{name}.jsonl.gz"
    save_history(stem, warm + rows)
    verdict = check_history(stem)
    durations = [(r["end"] - r["call"]) / 1e6 for r in rows]
    span = max(r["end"] for r in rows) - min(r["call"] for r in rows)
    result = {
        "cell": name,
        "cluster": number,
        "window": window,
        "clients": clients,
        "policy": policy,
        "repeat": repeat,
        "requests": len(rows),
        "elapsed_ns": span,
        "throughput": len(rows) * 1e9 / span,
        "median_ms": statistics.median(durations),
        "p95_ms": quantile(durations, 0.95),
        "extra_attempts": sum(r["attempts"] - 1 for r in rows),
        "leader_syncs": after["syncs"] - before["syncs"],
        "leader_batches": after["batches"] - before["batches"],
        "leader_commands": after["commands"] - before["commands"],
        "history_check": verdict,
        "before": before,
        "after": after,
    }
    write_json(out / "cells" / (name + ".json"), result)
    return result


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--out", type=Path, required=True)
    p.add_argument("--smoke", action="store_true")
    p.add_argument("--resume", action="store_true")
    a = p.parse_args()
    if a.out.exists() and any(a.out.iterdir()) and not a.resume:
        p.error("select a fresh output directory, or resume the same run")
    a.out.mkdir(parents=True, exist_ok=True)
    cells = schedule()
    if a.smoke:
        cells = [(17, "early", 8, "adaptive", 1)]
    env = {
        "platform": platform.platform(),
        "machine": platform.machine(),
        "python": platform.python_version(),
        "go": subprocess.check_output(["go", "version"], text=True).strip(),
        "gomaxprocs_per_replica": 2,
        "porcupine_version": "v1.3.1",
        "replicas": 3,
        "replica_processes": 3,
        "benchmark_type": "closed-loop, single host, fsync before quorum acknowledgement",
    }
    if platform.system() == "Darwin":
        env["processor"] = subprocess.check_output(
            ["sysctl", "-n", "machdep.cpu.brand_string"], text=True
        ).strip()
    sources = [ROOT / "go.mod", ROOT / "go.sum"]
    for subdirectory in ("raft", "cmd"):
        sources.extend(
            file
            for file in (ROOT / subdirectory).rglob("*.go")
            if not file.name.endswith("_test.go")
        )
    env["go_source_sha256"] = {
        file.relative_to(ROOT).as_posix(): hashlib.sha256(file.read_bytes()).hexdigest()
        for file in sorted(sources)
    }
    env_file = a.out / "environment.json"
    ordered = [cell_name(*c) for c in cells]
    order_file = a.out / "order.json"
    if order_file.is_file() and json.loads(order_file.read_text()) != ordered:
        p.error("the requested design differs from the saved run order")
    if env_file.is_file():
        recorded = json.loads(env_file.read_text())
        if any(env.get(k) != v for k, v in recorded.items()):
            p.error(
                "the running environment or Go implementation differs from the saved experiment"
            )
    archive_source(a.out / "go-source.zip", env["go_source_sha256"], lambda name: (ROOT / name).read_bytes())
    write_json(env_file, env)
    write_json(order_file, ordered)
    for i, cell in enumerate(cells, 1):
        name = cell_name(*cell)
        if a.resume and (a.out / "cells" / (name + ".json")).exists():
            continue
        row = measure(a.out, *cell)
        if i % 6 == 0 or i == 1 or i == len(cells):
            print(
                f"{i}/{len(cells)} {name} {row['throughput']:.1f} requests/s",
                flush=True,
            )


if __name__ == "__main__":
    main()
