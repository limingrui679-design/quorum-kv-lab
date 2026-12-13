"""Real leader exits with equal readback budgets on a second public trace family."""

import argparse
import csv
import gzip
import hashlib
import importlib.util
import io
import json
import math
import os
import statistics
import subprocess
import sys
import tempfile
import urllib.request
from pathlib import Path

HERE = Path(__file__).resolve().parent
REV = "1c503676d6972d4394a360e09162149a6c00f516"
SOURCE = f"https://github.com/twitter/cache-trace/tree/{REV}/samples/2020Mar"
SOURCES = {
    7: (
        "6a453e6aeab25d8ee09d0efee04ce352d73605e83a0462802ef2c97d517305de",
        "6a35cc970f5c53c371eccbf3068ab19336de8078a8e9e748435713d241560ce3",
        "51115e4d8d1434df556671aab7a92a2b0fc7b035fcdd962fa7300c250a8849a6",
    ),
    15: (
        "97fdb5eab4a569d64861151f1b75b173171aa6632baec48e536221f3c61b0b74",
        "0bb7d27883dd0eebf8ab3df7f714023a2006244c209edd629101e2272b13f496",
        "593379481371e69724d04ebb9d23eb7480616a88c11cd8df01e012bc66c8ce14",
    ),
}
TRACES = ("015 original", "007 original", "007 writes")
HISTORY = HERE / "histories.json.gz"
SLICES = HERE / "slices.csv.gz"
OFFSETS = (262144, 524288, 786432)
PINS = {
    "tools/cluster.py": "36a95acc92ffdaa34d29348f0084379b585daa7c73f71ae3f60c015af6f8e500",
    "product/validation/replication/experiment.py": "46e16de8b51dfe63ed71e04c34ecbbc85041cf5581e1405a51520e809b626fb0",
}


def require(ok, why):
    if not ok:
        raise ValueError(why)


def reference(root):
    for rel, sha in PINS.items():
        require(hashlib.sha256((root / rel).read_bytes()).hexdigest() == sha, rel)
    path = root / "product/validation/replication/experiment.py"
    spec = importlib.util.spec_from_file_location("prior", path)
    m = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(m)
    return m


def extract(cache):
    cache.mkdir(parents=True, exist_ok=True)
    known = {}
    out = io.StringIO()
    csvout = csv.writer(out, lineterminator="\n")
    for cluster in (15, 7):
        for offset, sha in zip(OFFSETS, SOURCES[cluster], strict=True):
            key = f"cluster{cluster:03d}"
            path = cache / f"{key}-{offset}"
            if not path.is_file():
                end = offset + 262143
                url = f"https://raw.githubusercontent.com/twitter/cache-trace/{REV}/samples/2020Mar/{key}?range={offset}-{end}"
                req = urllib.request.Request(
                    url,
                    headers={
                        "Range": f"bytes={offset}-{end}",
                        "Accept-Encoding": "identity",
                    },
                )
                with urllib.request.urlopen(req, timeout=40) as response:
                    data = response.read(262144)
                require(
                    hashlib.sha256(data).hexdigest() == sha,
                    "unexpected publisher bytes",
                )
                path.write_bytes(data)
            data = path.read_bytes()
            require(hashlib.sha256(data).hexdigest() == sha, "changed source slice")
            # Discard both boundary lines, then select complete requests in file order.
            rows = []
            for idx, line in enumerate(data.splitlines()[1:-1], 1):
                _, raw_key, _, _, _, op, _ = line.split(b",")
                require(op in (b"get", b"set"), "unmapped operation")
                token = hashlib.sha256(raw_key).hexdigest()[:24]
                require(
                    known.setdefault(token, raw_key) == raw_key, "key hash collision"
                )
                rows.append((idx, token, "put" if op == b"set" else "get"))
            for idx, token, op in rows[:384]:
                csvout.writerow([0 if cluster == 15 else 1, offset, idx, token, op])
            if cluster == 7:
                projected = [r for r in rows if r[2] == "put"][384:768]
                require(projected[0][0] > 384, "overlap")
                for idx, token, op in projected:
                    csvout.writerow([2, offset, idx, token, op])
    return out.getvalue().encode("ascii")


def schedules(raw, prior):
    groups = {}
    for code, offset, idx, token, op in csv.reader(io.StringIO(raw.decode())):
        group = groups.setdefault((int(code), int(offset)), [])
        require(
            len(token) == 24
            and op in ("get", "put")
            and (not group or group[-1][0] < int(idx)),
            "source order or key",
        )
        group.append((int(idx), token, op))
    require(len(groups) == 9, "missing source slice")
    for n, ((code, offset), rows) in enumerate(sorted(groups.items())):
        require(len(rows) == 384, "short source slice")
        for h in range(2):
            workload = [
                {
                    "id": f"w{i}",
                    "op": op,
                    "key": key,
                    "value": f"v{i}" if op == "put" else "",
                }
                for i, (_, key, op) in enumerate(rows[192 * h : 192 * (h + 1)])
            ]
            blocks, reads = [], []
            written, known = set(), set()
            for i in range(0, 192, 24):
                items = workload[i : i + 24]
                blocks.append(prior.waves(items))
                recent = {r["key"] for r in items if r["op"] == "put"}
                written |= recent
                known.update(r["key"] for r in items)

                def rank(k, i=i, offset=offset, h=h, recent=recent, written=written):
                    return (
                        k not in recent,
                        k not in written,
                        hashlib.sha256(f"{offset}/{h}/{i}/{k}".encode()).digest(),
                    )

                targets = sorted(known, key=rank)[:3]
                require(len(targets) == 3, "not enough observed keys")
                reads.append(
                    [
                        {"id": f"p{i + j}", "op": "get", "key": k, "value": ""}
                        for j, k in enumerate(targets)
                    ]
                )
            for j in range(4):
                arm = (j + n + h) % 4
                periodic = arm % 2
                outage = arm // 2
                waves = []
                for batch, (block, probes) in enumerate(
                    zip(blocks, reads, strict=True)
                ):
                    if batch == 4:
                        at = len(waves)
                    waves.extend(block)
                    if periodic:
                        waves.append(probes)
                if not periodic:
                    waves.extend(reads)
                name = f"{code}/{offset}/{h}/{outage}/{periodic}"
                yield name, waves, at if outage else None


def collect(root, binaries, raw, prior):
    sys.path.insert(0, str(root / "tools"))
    from cluster import CLOCK, Cluster

    os.environ["KVNODE"] = str(binaries / "kvnode")
    out = {}
    with tempfile.TemporaryDirectory() as tmp:
        history = Path(tmp) / "run.ndjson"
        for name, waves, at in schedules(raw, prior):
            records = []
            election = []
            with Cluster("fixed") as c:
                for idx, wave in enumerate(waves):
                    if idx == at:
                        leader = c.fast_leader
                        term = c.statuses()[leader]["term"]
                        start = CLOCK() - c.origin
                        c.kill(leader)
                        c.fast_leader = c.find_leader(timeout=8)
                        stop = CLOCK() - c.origin
                        newterm = c.statuses()[c.fast_leader]["term"]
                        require(
                            c.fast_leader != leader and newterm > term,
                            "no replacement leader",
                        )
                        election = [leader, c.fast_leader, term, newterm, start, stop]
                    records.extend(
                        c.dispatch(wave, min(8, len(wave)), phase="measured")
                    )
            history.write_text("".join(json.dumps(r) + "\n" for r in records))
            accepted = subprocess.run(
                [binaries / "checkhistory", history],
                check=True,
                text=True,
                capture_output=True,
            )
            print(name, accepted.stdout.strip(), flush=True)
            compact = {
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
                for r in records
            }
            prior.evaluate(waves, compact)
            out[name] = [election, compact]
    return json.dumps(out, sort_keys=True, separators=(",", ":")).encode()


def pct(values, percent):
    return sorted(values)[math.ceil(len(values) * percent / 100) - 1]


def describe(prior, raw, logs):
    require(
        hashlib.sha256(raw).hexdigest()
        == "7764f9dd2883536eb03035271c25b54d6c614fa971918f57a8ac7f974ebcfa0a",
        "unexpected workload",
    )
    runs = json.loads(logs)
    require(len(runs) == 72, "incomplete experiment")
    observations = {}
    for name, plan, at in schedules(raw, prior):
        election, log = runs[name]
        require(
            len(log) == 216 and bool(election) == (at is not None), "bad fault schedule"
        )
        if election:
            old, new, first, second, a, b = election
            before = [x for wave in plan[:at] for x in wave]
            require(
                sum(x["id"][0] == "w" for x in before) == 96
                and old != new
                and second > first
                and max(log[x["id"]][1] for x in before)
                < a
                < b
                < min(log[x["id"]][0] for x in plan[at]),
                "fault boundary",
            )
        scored = prior.evaluate(plan, log)
        work = [r for wave in plan for r in wave if r["id"].startswith("w")]
        keys = {r["key"] for r in work if r["op"] == "put"}
        base = {x[5] for k, x in log.items() if k.startswith("w") and x[4]}
        probe_times = [(r[1] - r[0]) / 1e6 for k, r in log.items() if k.startswith("p")]
        require(
            len(probe_times) == 24 and len(base) <= scored["witnessed"],
            "bad read budget",
        )
        probes = {x["id"]: x["key"] for wave in plan for x in wave if x["id"][0] == "p"}
        observations[name] = (scored, len(keys), len(base), probe_times, probes)
    panels = []
    rows = []
    for code, trace in enumerate(TRACES):
        subset = []
        for arm in range(2):
            totals = []
            for fault in range(2):
                pairs = [
                    f"{code}/{offset}/{half}/{fault}"
                    for offset in OFFSETS
                    for half in range(2)
                ]
                sample = [observations[f"{s}/{arm}"] for s in pairs]
                for s in pairs:
                    final, periodic = (observations[f"{s}/{v}"] for v in (0, 1))
                    require(
                        final[1:3] == periodic[1:3] and final[4] == periodic[4],
                        "unmatched schedules",
                    )
                elapsed = [x[0]["elapsed_ms"] for x in sample]
                probe = [t for x in sample for t in x[3]]
                totals.append(
                    {
                        "leader_exit": bool(fault),
                        "writes": sum(x[0]["writes"] for x in sample),
                        "overwrites": sum(x[0]["writes"] - x[1] for x in sample),
                        "base_witnesses": sum(x[2] for x in sample),
                        "witnesses": sum(x[0]["witnessed"] for x in sample),
                        "witness_by_slice": [x[0]["witnessed"] for x in sample],
                        "median_elapsed_ms": round(statistics.median(elapsed), 4),
                        "probe_p50_p95_ms": [round(pct(probe, q), 4) for q in (50, 95)],
                    }
                )
            require(
                totals[0]["witness_by_slice"] == totals[1]["witness_by_slice"],
                "failover changed witnesses",
            )
            subset.append(totals)
            k, n = totals[0]["witnesses"], totals[0]["writes"]
            rows.append(
                [
                    trace + (" · periodic" if arm else " · end"),
                    round(100 * k / n, 5),
                    f"{k}/{n} omissions · {totals[0]['overwrites']} overwrites · same result after leader exit",
                ]
            )
        paired = [
            b - a
            for a, b in zip(
                subset[0][0]["witness_by_slice"],
                subset[1][0]["witness_by_slice"],
                strict=True,
            )
        ]
        panels.append(
            {
                "trace": trace,
                "end": subset[0],
                "periodic": subset[1],
                "paired_gain": paired,
            }
        )
    elections = [(x[0][5] - x[0][4]) / 1e6 for x in runs.values() if x[0]]
    require(len(elections) == 36, "leader exits")
    return {
        "title": "Do periodic probes help with natural key reuse?",
        "answer": f"On cluster 007’s original stream, periodic reads exposed {rows[3][1]:.1f}% of missing writes "
        f"versus {rows[2][1]:.1f}% at the end. On its write-only slice the rates were "
        f"{rows[5][1]:.1f}% and {rows[4][1]:.1f}%.",
        "metric": "Detectable single-write log omissions (%)",
        "unit": "%",
        "digits": 2,
        "rows": rows,
        "method": "We ran 72 three-node clusters with 192 requests and 24 matched readbacks each. "
        "Twitter 015 supplies frequent writes and 007 supplies natural overwrites. A separate 007 "
        "slice retains writes in source order. Half the runs stopped the leader after request 96.",
        "boundary": "Each omission is an offline sensitivity test. The leader exits were real. The write-only slice "
        "filters reads and does not represent the original traffic mix.",
        "source": "Twitter cache traces · clusters 007 and 015",
        "sourceUrl": SOURCE,
        "details": {
            "timings_sha256": hashlib.sha256(logs).hexdigest(),
            "source_pins": PINS,
            "input_sha256": {str(k): list(v) for k, v in SOURCES.items()},
            "election_count": len(elections),
            "median_election_ms": round(statistics.median(elections), 4),
            "panels": panels,
        },
    }


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--root", type=Path, required=True)
    parser.add_argument("--check", action="store_true")
    parser.add_argument("--cache", type=Path, help="verify original publisher slices")
    parser.add_argument("--record", type=Path, help="new .json.gz destination")
    parser.add_argument("--bin", type=Path, help="directory with built Go binaries")
    args = parser.parse_args()
    prior = reference(args.root.resolve())
    raw = gzip.decompress(SLICES.read_bytes())
    if args.cache:
        require(extract(args.cache) == raw, "source extraction differs")
    if args.record:
        if args.check or args.record.exists() or not args.bin:
            parser.error(
                "use --record with a new destination and --bin, separately from --check"
            )
        logs = collect(args.root.resolve(), args.bin.resolve(), raw, prior)
        fresh = describe(prior, raw, logs)
        args.record.write_bytes(gzip.compress(logs, mtime=0))
        print(json.dumps(fresh["details"], indent=2))
        return
    result = describe(prior, raw, gzip.decompress(HISTORY.read_bytes()))
    path = HERE / "results.json"
    if args.check:
        require(result == json.loads(path.read_text()), "published observations differ")
    else:
        path.write_text(
            json.dumps(result, indent=2, ensure_ascii=False, allow_nan=False) + "\n"
        )
    print(result["answer"])


if __name__ == "__main__":
    main()
