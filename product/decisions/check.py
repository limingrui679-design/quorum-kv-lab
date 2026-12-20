"""Rebuild local data and reconcile the complete product with its detail pages."""

import argparse
import json
import runpy
import sys
from pathlib import Path

HERE = Path(__file__).resolve().parent
PUBLIC = HERE.parent / "public"


def data(stem):
    text = (PUBLIC / (stem + "-data.js")).read_text(encoding="utf-8")
    return json.loads(text.split(" = ", 1)[1].strip().removesuffix(";"))


def require(condition, label):
    if not condition:
        raise ValueError(label)


def receipts(rows):
    raw = data("receipt")
    remaining = {(key, phase) for key in raw for phase in ("successor", "reopened")}
    for row in rows:
        key = row["policy"] + "-" + str(row["offset"])
        remaining.remove((key, row["phase"]))
        require(
            len(raw[key]["events"]) == 96
            and len({r[0] for r in raw[key]["events"]}) == 96,
            "request sequence",
        )
        high = 288 if row["phase"] == "successor" else 384
        require(row["ages"] == list(range(high, high - 96, -1)), "wrong FIFO order")
        for n in range(192, 385):
            require(
                sum(x <= n for x in row["ages"]) == min(96, max(0, n - high + 96)),
                "boundary mismatch",
            )
    require(len(rows) == 18 and not remaining, "all policy and slice pairs")


def check():
    if sys.version_info < (3, 11):
        raise SystemExit("Use Python 3.11 or newer for the study replays.")
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--also",
        action="append",
        type=Path,
        default=[],
        help="Additional checkout for rebuilding a companion dataset",
    )
    parser.add_argument(
        "--write",
        action="store_true",
        help="Refresh results for available sources after checking the underlying data",
    )
    args = parser.parse_args()
    payload = data("decision")
    jobs = {
        "lab": ("retention.py", "comparisons/receipts/results/hashes.json", receipts)
    }
    require(sorted(payload) == sorted(jobs), "incomplete study")
    roots = [HERE.parent.parent] + [x.resolve() for x in args.also]
    for key, (script, source, guard) in jobs.items():
        local = [root for root in roots if (root / source).is_file()]
        for root in local:
            build = runpy.run_path(str(HERE / script))["build"]
            result = build(root)
            if args.write:
                payload[key] = result
            require(result == payload[key], key + " recomputation differs")
        guard(payload[key])
        print(
            key,
            "source replay and independent totals"
            if local
            else "companion totals only",
        )
    require((roots[0] / jobs["lab"][1]).is_file(), "primary raw archive required")
    for extra in roots[1:]:
        require(
            any((extra / s).is_file() for _, s, _ in jobs.values()),
            "unrecognized companion",
        )
    if args.write:
        (PUBLIC / "decision-data.js").write_text(
            "export const measurements = "
            + json.dumps(payload, separators=(",", ":"))
            + ";\n",
            encoding="utf-8",
        )


if __name__ == "__main__":
    check()
