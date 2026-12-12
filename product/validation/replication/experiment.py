"""Measure which committed register versions a bounded read schedule can witness."""

import argparse
import csv
import gzip
import hashlib
import json
import os
import subprocess
import sys
import tempfile
from collections import defaultdict
from pathlib import Path
from statistics import median

HERE = Path(__file__).resolve().parent
ARCHIVE = HERE / "probes.json.gz"
SOURCE = "https://github.com/twitter/cache-trace/tree/1c503676d6972d4394a360e09162149a6c00f516/samples/2020Mar"
HASHES = {
    "cluster012.csv": "ae31b13ac6666b7793a653485afd27d1a77bef34a9982b982d032a9cf85018ca",
    "cluster012-late.csv": "bb875dd8308a3bcbd3d14b7ccd4337f32bac1a37473671fe4c96047529df0a2f",
}
ARMS = ["Unprobed", "At the end", "Every 24 requests"]
STARTS = (0, 600, 1200)
N = 192


def require(condition, reason):
    if not condition:
        raise ValueError(reason)


def digest(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def waves(rows):
    """Order requests per register while retaining cross-register concurrency."""
    count = defaultdict(int)
    groups = defaultdict(list)
    for r in rows:
        groups[count[r["key"]]].append(r)
        count[r["key"]] += 1
    return list(groups.values())


def schedules(root):
    for i, (name, sha) in enumerate(HASHES.items()):
        path = root / "data" / name
        require(digest(path) == sha, name)
        with path.open() as f:
            trace = list(csv.DictReader(f))
        for j, start in enumerate(STARTS):
            for slots in (0, 32):
                workload = []
                for n, row in enumerate(trace[start : start + N]):
                    key = row["key"]
                    if slots:
                        key = f"k{int(key, 16) % slots}"
                    workload.append(
                        {
                            "id": f"w{n}",
                            "key": key,
                            "op": row["op"],
                            "value": row["value"],
                        }
                    )
                batches, probes = [], []
                for idx in range(0, N, 24):
                    items = workload[idx : idx + 24]
                    batches.append(waves(items))
                    written = {x["key"] for x in items if x["op"] == "put"}

                    # A seeded permutation of distinct just-written keys, independent of reads.
                    def rank(key, i=i, start=start, idx=idx):
                        return hashlib.sha256(
                            f"{i}/{start}/{idx}/{key}".encode()
                        ).digest()

                    keys = sorted(written, key=rank)[:3]
                    require(len(keys) == 3, "unused read budget")
                    probes.append(
                        [
                            {"id": f"p{idx + p}", "op": "get", "key": k, "value": ""}
                            for p, k in enumerate(keys)
                        ]
                    )
                # Rotate execution order within each matched triplet.
                for r in range(3):
                    arm = ARMS[(r + i + j) % 3]
                    plan = []
                    for batch, reads in zip(batches, probes):
                        plan.extend(batch)
                        if arm == ARMS[2]:
                            plan.append(reads)
                    if arm == ARMS[1]:
                        plan.extend(probes)
                    scenario = f"{name}/{start}/{slots}/{arm}"
                    yield scenario, plan


def collect(root, binaries):
    sys.path.insert(0, str(root / "tools"))
    from cluster import Cluster

    os.environ["KVNODE"] = str(binaries / "kvnode")
    archive = {}
    with tempfile.TemporaryDirectory() as tmp:
        history = Path(tmp) / "current.ndjson"
        for scenario, plan in schedules(root):
            observations = []
            with Cluster("fixed") as cluster:
                for wave in plan:
                    observations.extend(
                        cluster.dispatch(wave, min(8, len(wave)), phase="observed")
                    )
            history.write_text("".join(json.dumps(r) + "\n" for r in observations))
            result = subprocess.run(
                [binaries / "checkhistory", history],
                check=True,
                text=True,
                capture_output=True,
            )
            print(scenario, result.stdout.strip(), flush=True)
            archive[scenario] = {
                r["id"]: [
                    r[k]
                    for k in (
                        "call",
                        "end",
                        "client",
                        "attempts",
                        "found",
                        "read_value",
                    )
                ]
                for r in observations
            }
    return gzip.compress(
        json.dumps(archive, sort_keys=True, separators=(",", ":")).encode(), mtime=0
    )


def legal(events):
    """Same-key operations never overlap, so each key has one possible order."""
    value = ""
    for op, arg, found, got in events:
        if op == "put":
            if found or got:
                return False
            value = arg
        elif (found, got) != (bool(value), value):
            return False
    return True


def evaluate(plan, log):
    seen, groups, returned, latencies = set(), defaultdict(list), set(), []
    last_end, first, retries = -1, None, 0
    for wave in plan:
        require(len({x["key"] for x in wave}) == len(wave), "overlapping key")
        times = []
        for r in wave:
            idx = r["id"]
            a, b, c, attempts, found, value = log[idx]
            require(
                0 <= a < b
                and last_end < a
                and 0 <= c < min(8, len(wave))
                and attempts >= 1
                and idx not in seen,
                "invalid history",
            )
            times.append(b)
            first = a if first is None else min(first, a)
            retries += attempts - 1
            seen.add(idx)
            if idx.startswith("w"):
                latencies.append(b - a)
            groups[r["key"]].append((r["op"], r["value"], found, value))
            if found:
                returned.add(value)
        last_end = max(times)
    require(seen == set(log), "unaccounted observations")
    writes = set()
    detectable = set()
    for events in groups.values():
        require(legal(events), "invalid intact register")
        for i, (op, token, _, _) in enumerate(events):
            if op != "put":
                continue
            require(token and token not in writes, "write versions must be unique")
            writes.add(token)
            if not legal(events[:i] + events[i + 1 :]):
                detectable.add(token)
    require(returned == detectable, "independent unique-value check disagrees")
    return {
        "writes": len(writes),
        "witnessed": len(detectable),
        "probes": len(log) - N,
        "elapsed_ms": round((last_end - first) / 1e6, 3),
        "work_p95_ms": round(sorted(latencies)[182] / 1e6, 3),
        "retries": retries,
    }


def describe(root, compressed):
    data = json.loads(gzip.decompress(compressed))
    runs = {s: evaluate(p, data[s]) for s, p in schedules(root)}
    require(set(data) == set(runs), "missing or extra runs")
    rows = []
    for slots in (0, 32):
        for arm in ARMS:
            subset = [r for s, r in runs.items() if s.endswith(f"/{slots}/{arm}")]
            n = sum(r["writes"] for r in subset)
            k = sum(r["witnessed"] for r in subset)
            probes = subset[0]["probes"]
            ms = median(r["elapsed_ms"] for r in subset)
            label = (
                ("Native" if not slots else "32 keys")
                + " · "
                + {ARMS[0]: "none", ARMS[1]: "end", ARMS[2]: "periodic"}[arm]
            )
            rows.append(
                [
                    label,
                    round(100 * k / n, 3),
                    f"{k}/{n} write omissions caught · {probes} probes per run · median {ms:.1f} ms",
                ]
            )
    gains = [
        r["witnessed"] - runs[s.replace(ARMS[2], ARMS[1])]["witnessed"]
        for s, r in runs.items()
        if s.endswith("/32/" + ARMS[2])
    ]
    return {
        "title": "When should a replica audit spend its read budget?",
        "answer": f"With 32 keys, periodic probes caught {rows[5][1]:.1f}% of single missing writes "
        f"versus {rows[4][1]:.1f}% for identical end probes. Native keys showed "
        f"{rows[2][1]:.1f}% versus {rows[1][1]:.1f}%.",
        "metric": "Single-write omissions detectable by replay (%)",
        "unit": "%",
        "digits": 2,
        "rows": rows,
        "method": "Thirty-six fresh three-process runs replayed six Twitter trace slices with native keys "
        "and a 32-key collision stress test. Each schedule added zero or 24 real reads. We checked "
        "each intact history, then removed each write individually offline to test for a contradiction.",
        "boundary": "Detection measures audit sensitivity to an omitted log entry. The 32-key mapping is imposed, "
        "and these runs do not estimate replica failure rates.",
        "source": "Twitter cache traces · cluster 012 and local QuorumKV runs",
        "sourceUrl": SOURCE,
        "details": {
            "archive_sha256": hashlib.sha256(compressed).hexdigest(),
            "input_hashes": HASHES,
            "extra_witnesses_by_stress_pair": gains,
            "runs": runs,
        },
    }


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--root", required=True, type=Path)
    parser.add_argument("--bin", type=Path)
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--record", action="store_true")
    mode.add_argument("--check", action="store_true")
    args = parser.parse_args()
    root = args.root.resolve()
    raw = (
        collect(root, (args.bin or root / "bin").resolve())
        if args.record
        else ARCHIVE.read_bytes()
    )
    output = describe(root, raw)
    location = HERE / "results.json"
    if args.check:
        require(json.loads(location.read_text()) == output, "published results differ")
    else:
        if args.record:
            ARCHIVE.write_bytes(raw)
        location.write_text(
            json.dumps(output, indent=2, ensure_ascii=False, allow_nan=False) + "\n"
        )
    print(output["answer"])
