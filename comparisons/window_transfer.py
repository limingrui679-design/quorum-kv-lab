"""Choose a batching policy on the early trace, then score it on the late trace."""

import argparse
import csv
import json
import math
from collections import defaultdict
from pathlib import Path
from statistics import median

ROOT = Path(__file__).resolve().parents[1]


def winner(rows):
    return min(rows, key=lambda r: (-r["throughput"], r["p95"], r["policy"]))


def build():
    groups = defaultdict(dict)
    for path in sorted((ROOT / "results/cells").glob("*.json")):
        run = json.loads(path.read_text())
        key = (run["cluster"], run["window"], run["clients"], run["policy"])
        if run["repeat"] in groups[key]:
            raise ValueError("duplicate run")
        groups[key][run["repeat"]] = run
    measured = {}
    with (ROOT / "results/summary.csv").open() as stream:
        expected = {
            (int(r["cluster"]), r["window"], int(r["clients"]), r["policy"]): r
            for r in csv.DictReader(stream)
        }
    if groups.keys() != expected.keys() or len(groups) != 24:
        raise ValueError("incomplete benchmark grid")
    for key, runs in groups.items():
        if set(runs) != {1, 2, 3}:
            raise ValueError("expected three fresh clusters per policy")
        throughput = [r["requests"] * 1e9 / r["elapsed_ns"] for r in runs.values()]
        row = dict(
            policy=key[-1],
            throughput=median(throughput),
            low=min(throughput),
            high=max(throughput),
            p95=median(r["p95_ms"] for r in runs.values()),
        )
        if not math.isclose(
            float(expected[key]["throughput_median"]), row["throughput"]
        ) or not math.isclose(float(expected[key]["p95_ms"]), row["p95"]):
            raise ValueError("raw cluster runs disagree with published summary")
        measured[key] = row
    scenarios = {}
    for city, window, clients, policy in sorted(measured):
        name = f"{city:03d}/{window}/{clients}"
        scenarios.setdefault(name, []).append(measured[city, window, clients, policy])
    transfer = []
    for cluster in (12, 17):
        early = scenarios[f"{cluster:03d}/early/32"]
        late = scenarios[f"{cluster:03d}/late/32"]
        frozen = winner(early)["policy"]
        (tested,) = [r for r in late if r["policy"] == frozen]
        best = winner(late)
        transfer.append(
            dict(
                cluster=cluster,
                early_policy=frozen,
                late_best=best["policy"],
                late_requests_s=tested["throughput"],
                hindsight_requests_s=best["throughput"],
                regret_pct=100
                * (best["throughput"] - tested["throughput"])
                / best["throughput"],
                p95_delta_ms=tested["p95"] - best["p95"],
            )
        )
    trace = json.loads((ROOT / "comparisons/retry-recovery/faults.json").read_text())
    events = [
        dict(
            time_ms=e["time_ms"],
            event=e["event"],
            members={
                key: {k: r.get(k) for k in ("role", "term", "commit", "isolated")}
                for key, r in e["members"].items()
                if isinstance(r, dict)
            },
        )
        for e in trace["events"]
    ]
    return dict(scenarios=scenarios, transfer=transfer, events=events)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--write", action="store_true")
    out = ROOT / "showcase/bench.json"
    content = json.dumps(build(), indent=2) + "\n"
    if parser.parse_args().write:
        out.write_text(content)
    elif out.read_text() != content:
        raise SystemExit("window-transfer output changed")
