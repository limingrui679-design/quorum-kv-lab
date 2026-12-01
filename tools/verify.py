"""Rebuild published measurements from client intervals and independently check every history."""

import argparse
import csv
import gzip
import hashlib
import json
import math
import statistics
import subprocess
from pathlib import Path

from cluster import ROOT
from journal_audit import inspect


def required(test, label):
    if not test:
        raise ValueError(label)


def load_history(path):
    with gzip.open(path, "rt") as f:
        return [json.loads(line) for line in f]


def near(value, expected, label):
    required(math.isclose(value, expected, rel_tol=1e-10, abs_tol=1e-9), label)


def audit(out):
    environment = json.loads((out / "environment.json").read_text())
    for relative, digest in environment["go_source_sha256"].items():
        required(
            hashlib.sha256((ROOT / relative).read_bytes()).hexdigest() == digest,
            "Go source changed since the registered experiment: " + relative,
        )
    sources = json.loads((ROOT / "data/sources.json").read_text())
    required(len(sources) == 4, "four source windows")
    windows = {}
    for s in sources:
        num, win = s["cluster"], s["window"]
        name = f"cluster{num:03}" + ("-late" if win == "late" else "") + ".csv"
        file = ROOT / "data" / name
        required(
            hashlib.sha256(file.read_bytes()).hexdigest() == s["derived_sha256"], name
        )
        with file.open() as f:
            rows = list(csv.DictReader(f))
        required(
            len(rows) == s["selected_requests"] == 1500
            and len({r["key"] for r in rows}) == s["distinct_keys"],
            name + " counts",
        )
        windows[num, win] = rows
    for num in (12, 17):
        required(
            int(windows[num, "late"][0]["second"])
            > int(windows[num, "early"][-1]["second"]),
            "distinct trace windows",
        )
    order = json.loads((out / "order.json").read_text())
    cells = sorted((out / "cells").glob("*.json"))
    expected = {
        (n, w, c, p, r)
        for n in (12, 17)
        for w in ("early", "late")
        for c in ((1, 8, 32) if w == "early" else (32,))
        for p in ("single", "fixed", "adaptive")
        for r in (1, 2, 3)
    }
    actual = set()
    measurements = {}
    total = 0
    required(len(order) == len(set(order)) == len(cells) == 72, "all experiments")
    required(set(order) == {p.stem for p in cells}, "cell manifest")
    history_paths = []
    for path in cells:
        s = json.loads(path.read_text())
        label = s["cell"]
        n, w, c, p, r = (
            s[x] for x in ("cluster", "window", "clients", "policy", "repeat")
        )
        actual.add((n, w, c, p, r))
        measurements[n, w, c, p, r] = s
        hist = out / "histories" / (label + ".jsonl.gz")
        history_paths.append(hist)
        rows = load_history(hist)
        measure = [v for v in rows if v["phase"] == "measure"]
        warm = [v for v in rows if v["phase"] == "warm"]
        required(
            len(warm) == 56 and len(measure) == s["requests"] == 1500, label + " cohort"
        )
        required(
            max(x["end"] for x in warm) <= min(x["call"] for x in measure),
            label + " warmup ordering",
        )
        required(len({x["id"] for x in rows}) == len(rows), label + " logical ids")
        # Different workers may invoke simultaneously. Each source row appears once.
        on_disk = {x["id"]: (x["op"], x["key"], x["value"]) for x in measure}
        required(
            on_disk
            == {
                "t" + a["source_row"]: (a["op"], a["key"], a["value"])
                for a in windows[n, w]
            },
            label + " actual trace",
        )
        required(
            all(
                0 <= q["client"] < c and q["end"] > q["call"] and q["attempts"] >= 1
                for q in measure
            ),
            label + " interval",
        )
        d = sorted((q["end"] - q["call"]) / 1e6 for q in measure)
        last_return = {}
        for q in sorted(measure, key=lambda record: record["call"]):
            required(
                q["call"] >= last_return.get(q["client"], 0),
                label + " closed-loop client",
            )
            last_return[q["client"]] = q["end"]
        required(len(last_return) == c, label + " actual client participation")
        span = max(x["end"] for x in measure) - min(x["call"] for x in measure)
        near(s["median_ms"], statistics.median(d), label + " median")
        near(
            s["p95_ms"],
            statistics.quantiles(d, n=100, method="inclusive")[94],
            label + " p95",
        )
        near(s["throughput"], len(d) * 1e9 / span, label + " throughput")
        required(
            span == s["elapsed_ns"]
            and sum(x["attempts"] - 1 for x in measure) == s["extra_attempts"],
            label + " elapsed",
        )
        before, after = s["before"], s["after"]
        required(
            before["term"] == after["term"]
            and before["id"] == after["id"]
            and before["role"] == after["role"] == "leader",
            label + " stable leader",
        )
        for key in ("syncs", "commands", "batches"):
            required(
                after[key] - before[key] == s["leader_" + key],
                label + " leader counters",
            )
        batches = s["leader_batches"]
        advanced = after["commit"] - before["commit"]
        # In a stable term each append writes one frame. A synced commit watermark
        # can cover multiple entries if a timed-out batch later catches up.
        watermark_syncs = s["leader_syncs"] - batches
        required(
            before["last"] == before["commit"]
            and after["last"] == after["commit"]
            and advanced == after["last"] - before["last"] == batches
            and s["leader_commands"] == 1500
            and 1 <= watermark_syncs <= advanced,
            label + " durable append and commit watermarks",
        )
        if s["extra_attempts"] == 0:
            required(
                watermark_syncs == batches, label + " serial commit without retries"
            )
        maximum = {"single": 1, "fixed": 16, "adaptive": 32}[p]
        required(
            s["leader_batches"] <= 1500 <= maximum * s["leader_batches"],
            label + " batch cap",
        )
        required(
            s["history_check"] == f"{len(rows)} operations: Ok",
            label + " original checker",
        )
        total += len(measure)
    required(actual == expected and total == 108000, "factorial design")
    for pos in range(0, len(order), 3):
        block = [
            json.loads((out / "cells" / (name + ".json")).read_text())
            for name in order[pos : pos + 3]
        ]
        repeat = pos // 24 + 1
        idx = repeat - 1
        policies = ["single", "fixed", "adaptive"]
        required(
            len({(q["cluster"], q["window"], q["clients"], q["repeat"]) for q in block})
            == 1
            and block[0]["repeat"] == repeat
            and [q["policy"] for q in block] == policies[idx:] + policies[:idx],
            "rotated policy order",
        )
    strata = {key[:4] for key in measurements}
    with (out / "summary.csv").open() as stream:
        summaries = list(csv.DictReader(stream))
    remaining = set(strata)
    for summary in summaries:
        key = (
            int(summary["cluster"]),
            summary["window"],
            int(summary["clients"]),
            summary["policy"],
        )
        required(key in remaining, "unexpected or duplicate summary stratum")
        remaining.remove(key)
        repetitions = [measurements[(*key, r)] for r in (1, 2, 3)]
        speed = [m["throughput"] for m in repetitions]
        tails = [m["p95_ms"] for m in repetitions]
        required(int(summary["repeats"]) == len(repetitions), "summary denominator")
        for column, expected_value in {
            "throughput_median": statistics.median(speed),
            "throughput_low": min(speed),
            "throughput_high": max(speed),
            "p50_ms": statistics.median(m["median_ms"] for m in repetitions),
            "p95_ms": statistics.median(tails),
            "p95_low": min(tails),
            "p95_high": max(tails),
            "mean_batch": statistics.median(
                m["leader_commands"] / m["leader_batches"] for m in repetitions
            ),
            "syncs_per_op": statistics.median(
                m["leader_syncs"] / m["requests"] for m in repetitions
            ),
        }.items():
            near(float(summary[column]), expected_value, "summary " + column)
    required(not remaining, "missing summary strata")
    with (out / "paired.csv").open() as stream:
        comparisons = list(csv.DictReader(stream))
    required(len(comparisons) == 16, "all paired comparisons")
    missing_pairs = {(n, w, c, p) for n, w, c, _ in strata for p in ("single", "fixed")}
    for delta in comparisons:
        n, w, c, p = (
            int(delta["cluster"]),
            delta["window"],
            int(delta["clients"]),
            delta["comparator"],
        )
        pair_key = (n, w, c, p)
        required(
            pair_key in missing_pairs and int(delta["repeats"]) == 3, "paired strata"
        )
        missing_pairs.remove(pair_key)
        for name, metric, win in (
            ("throughput", "throughput", "higher_throughput_runs"),
            ("p95", "p95_ms", "lower_p95_runs"),
        ):
            ratios = [
                measurements[n, w, c, "adaptive", r][metric]
                / measurements[n, w, c, p, r][metric]
                for r in (1, 2, 3)
            ]
            for label, fn in (("ratio", statistics.median), ("min", min), ("max", max)):
                near(float(delta[name + "_" + label]), fn(ratios), "paired " + name)
            expected_wins = (
                sum(x > 1 for x in ratios)
                if name == "throughput"
                else sum(x < 1 for x in ratios)
            )
            required(int(delta[win]) == expected_wins, "paired repetitions")
    required(not missing_pairs, "missing paired strata")
    execution = subprocess.run(
        [ROOT / "bin/checkhistory", *history_paths],
        capture_output=True,
        text=True,
        timeout=180,
        check=False,
    )
    required(
        execution.returncode == 0
        and len(execution.stdout.splitlines()) == len(history_paths),
        "recheck all workload histories " + execution.stderr,
    )
    faults = []
    for path in sorted((out / "faults").glob("trial-*/faults.json")):
        f = json.loads(path.read_text())
        e = f["evidence"]
        dir = path.parent
        rows = load_history(dir / "fault-history.jsonl.gz")
        required(len(rows) == f["logical_operations"] == 372, "fault denominator")
        required(
            e["confirmed_write_after_leader_kill"]
            and e["all_nodes_recovered_from_durable_journals"],
            "durability",
        )
        required(e["client_calls_in_flight_at_second_kill"] > 0, "concurrency at crash")
        required(
            not e["minority_reply"]["ok"]
            and e["duplicates_preserved_original_read_and_later_write"],
            "partition and exactly-once reply",
        )
        disk = e["independent_journal_audit"]
        for entry in disk:
            snapshot = dir / "journals" / f"replica-{entry['node']}.wal.gz"
            parsed, state, terms = inspect(snapshot)
            required(
                all(entry.get(field) == observed for field, observed in parsed.items()),
                "recorded journal summary disagrees with archived bytes",
            )
            required(
                terms.get("minority") == entry["minority_request_committed_terms"]
                and state.get("majority") == "survived"
                and state.get("fork") == "newer"
                and state.get("marker") == "durable",
                "archived final state",
            )
        required(
            {v["node"] for v in disk} == {0, 1, 2}
            and len({v["committed_sha256"] for v in disk})
            == len({v["state_sha256"] for v in disk})
            == 1,
            "replica journal equality",
        )
        required(
            all(
                v["last"] == v["commit"]
                and min(v["minority_request_committed_terms"])
                > e["minority_entry_term"]
                for v in disk
            ),
            "fork repair",
        )
        good = subprocess.run(
            [ROOT / "bin/checkhistory", dir / "fault-history.jsonl.gz"],
            capture_output=True,
            text=True,
            check=False,
        )
        bad = subprocess.run(
            [ROOT / "bin/checkhistory", dir / "negative-control.jsonl.gz"],
            capture_output=True,
            text=True,
            check=False,
        )
        required(
            good.returncode == 0 and bad.returncode != 0 and "Illegal" in bad.stderr,
            "checker positive and negative controls",
        )
        faults.append(f)
    required(len(faults) == 3, "three recorded fault runs")
    print(
        f"Verified {len(cells)} experiments, {total:,} measured public-trace requests, {len(faults)} fault histories and all negative controls."
    )


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("results", type=Path)
    audit(p.parse_args().results)
