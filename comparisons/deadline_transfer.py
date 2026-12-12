"""Select batching by completed requests within a latency budget, then replay later input."""

import argparse
import gzip
import json
from collections import defaultdict
from pathlib import Path
from statistics import median

ROOT = Path(__file__).resolve().parents[1]
DEADLINES = (10, 25, 50, 100, 250)


def study():
    runs = defaultdict(list)
    for p in sorted((ROOT / "results/cells").glob("*.json")):
        cell = json.loads(p.read_text())
        if cell["clients"] != 32:
            continue
        with gzip.open(
            ROOT / "results/histories" / f"{p.stem}.jsonl.gz", "rt"
        ) as handle:
            measured = [
                r for line in handle if (r := json.loads(line))["phase"] == "measure"
            ]
        latencies = [r["end"] - r["call"] for r in measured]
        if (
            len(latencies) != cell["requests"]
            or min(latencies) < 0
            or len({r["id"] for r in measured}) != len(measured)
        ):
            raise ValueError("Inconsistent request history")
        for deadline in DEADLINES:
            count = sum(t <= deadline * 1_000_000 for t in latencies)
            runs[cell["cluster"], cell["window"], deadline, cell["policy"]].append(
                count * 1e9 / cell["elapsed_ns"]
            )
    if len(runs) != 2 * 2 * len(DEADLINES) * 3 or any(
        len(v) != 3 for v in runs.values()
    ):
        raise ValueError("Incomplete fresh-cluster repetitions")
    rows = []
    for cluster in [12, 17]:
        for deadline in DEADLINES:
            rates = {
                window: {
                    policy: median(runs[cluster, window, deadline, policy])
                    for policy in ("single", "fixed", "adaptive")
                }
                for window in ("early", "late")
            }

            def winner(v):
                return min(v, key=lambda key: (-v[key], key))

            selected = winner(rates["early"])
            best = winner(rates["late"])
            rows.append(
                {
                    "cluster": cluster,
                    "deadline_ms": deadline,
                    "selected": selected,
                    "early_ties": sorted(
                        k
                        for k, v in rates["early"].items()
                        if v == rates["early"][selected]
                    ),
                    "late_best": best,
                    "early": rates["early"],
                    "late": rates["late"],
                    "regret": rates["late"][best] - rates["late"][selected],
                }
            )
    return rows


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--write", action="store_true")
    args = parser.parse_args()
    out = ROOT / "showcase/deadlines.json"
    text = json.dumps(study(), indent=2) + "\n"
    if args.write:
        out.write_text(text)
    elif out.read_text() != text:
        raise SystemExit("Deadline replay differs")
