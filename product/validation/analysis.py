"""Measure the sensitivity of a per-key history audit to isolated errors."""

import argparse
import csv
import gzip
import hashlib
import json
from collections import Counter, defaultdict
from functools import lru_cache
from pathlib import Path

HERE = Path(__file__).resolve().parent
PIN = "bff16859c5cbd85e15aacab7859ed3fe81debd16"
MANIFEST = "6505355a0176419522a9a5f0f2fa9aeb5a318b7a32180436575eb3030196f4bf"
INPUTS = {
    "c012-early": "ae31b13ac6666b7793a653485afd27d1a77bef34a9982b982d032a9cf85018ca",
    "c012-late": "bb875dd8308a3bcbd3d14b7ccd4337f32bac1a37473671fe4c96047529df0a2f",
    "c017-early": "6515dacf7b88becd2b4392e665a150ad919c3788053f52def58a371844885375",
    "c017-late": "97874a36a6eabbcc916dce18a1aab9c5aac57513b66b3cd4aabb307b7f5c6846",
}


def require(ok, why):
    if not ok:
        raise ValueError(why)


def verified(p, digest):
    raw = p.read_bytes()
    require(hashlib.sha256(raw).hexdigest() == digest, str(p))
    return raw


def legal(group):
    """Exhaustively search linear extensions, with the register initially empty."""
    before = [
        sum(1 << j for j, x in enumerate(group) if x["end"] < y["call"]) for y in group
    ]

    @lru_cache(None)
    def visit(remaining, state):
        if not remaining:
            return True
        for j, x in enumerate(group):
            if not remaining & (1 << j) or remaining & before[j]:
                continue
            if x["op"] == "get" and (x["found"], x["read_value"]) != (
                state is not None,
                state or "",
            ):
                continue
            if visit(remaining ^ (1 << j), x["value"] if x["op"] == "put" else state):
                return True
        return False

    return visit((1 << len(group)) - 1, None)


def checks():
    put = {"op": "put", "value": "x", "call": 1, "end": 5}
    miss = {"op": "get", "found": False, "read_value": "", "call": 2, "end": 7}
    hit = dict(miss, found=True, read_value="x")
    require(legal([miss, put]) and legal([hit, put]), "overlap")
    require(not legal([put, dict(miss, call=6)]), "stale read")
    require(not legal([hit, dict(put, call=8, end=10)]), "future read")
    require(
        not legal([dict(put, end=10), dict(hit, end=4), dict(miss, call=5)]),
        "read reversal",
    )


def audit(rows, source):
    groups = defaultdict(list)
    seen = set()
    for x in rows:
        require(
            x["id"] not in seen and x["op"] in ("put", "get") and x["call"] < x["end"],
            "invalid interval",
        )
        seen.add(x["id"])
        groups[x["key"]].append(x)
    observed = {
        x["id"]: (x["op"], x["key"], x["value"])
        for x in rows
        if x["phase"] == "measure"
    }
    require(observed == source and len(rows) == 1556, "workload mismatch")
    counts = Counter(runs=1, operations=len(rows), key_histories=len(groups))
    for group in groups.values():
        require(legal(group), "unmodified history failed")
        require(
            sum(x["op"] == "put" and x["phase"] == "measure" for x in group) <= 1,
            "multiple measured writes",
        )
        for i, x in enumerate(group):
            if x["phase"] != "measure":
                continue
            rest = group[:i] + group[i + 1 :]
            if x["op"] == "get":
                counts["reads"] += 1
                counts["misses"] += int(not x["found"])
                counts["seed_hits"] += int(x["read_value"] == "seed")
                counts["measured_hits"] += int(x["found"] and x["read_value"] != "seed")
                changed = dict(
                    x,
                    found=not x["found"],
                    read_value="" if x["found"] else "never-written",
                )
                counts["flips_rejected"] += int(not legal(rest + [changed]))
                if x["found"] and x["read_value"] != "seed":
                    require(
                        any(
                            z["value"] == "seed"
                            and z["op"] == "put"
                            and z["end"] < x["call"]
                            for z in group
                        ),
                        "no seed",
                    )
                    counts["stale_rejected"] += int(
                        not legal(rest + [dict(x, read_value="seed")])
                    )
            else:
                counts["writes"] += 1
                counts["omissions_rejected"] += int(not legal(rest))
                # Sensitivity design only. No such probe was run on the server.
                t = 1 + max(y["end"] for y in group)
                probe = {
                    "op": "get",
                    "found": True,
                    "read_value": x["value"],
                    "call": t,
                    "end": t + 1,
                }
                require(legal(group + [probe]), "invalid hypothetical probe")
                counts["probed_rejected"] += int(not legal(rest + [probe]))
    return counts


def run(root):
    checks()
    hashes = json.loads(
        verified(root / "product/checks/source-histories.json", MANIFEST)
    )
    require(len(hashes) == 72, "incomplete archive")
    slices = {}
    for key, digest in INPUTS.items():
        path = "cluster" + key[1:4] + ("-late" if key.endswith("late") else "") + ".csv"
        raw = verified(root / "data" / path, digest)
        source = {
            "t" + r["source_row"]: (r["op"], r["key"], r["value"])
            for r in csv.DictReader(raw.decode().splitlines())
        }
        require(len(source) == 1500, "source row collision")
        total = Counter(stale_rejected=0)
        for name, sha in sorted(hashes.items()):
            if not name.startswith(key + "-"):
                continue
            raw = verified(root / "results/histories" / (name + ".jsonl.gz"), sha)
            total.update(
                audit(
                    [json.loads(line) for line in gzip.decompress(raw).splitlines()],
                    source,
                )
            )
        require(
            total["runs"] == (27 if key.endswith("early") else 9), "missing repetitions"
        )
        slices[key] = dict(total)
    totals = Counter()
    for row in slices.values():
        totals.update(row)
    totals["omissions_undetected"] = totals["writes"] - totals["omissions_rejected"]
    require(
        totals["writes"] + totals["reads"] == 108000 and totals["measured_hits"] == 9,
        "incorrect counts",
    )
    return {
        "revision": PIN,
        "source_operations": 6000,
        "slices": slices,
        "totals": dict(totals),
    }


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument(
        "--root",
        type=Path,
        default=next(
            (d for d in HERE.parents if (d / "results/histories").is_dir()), Path.cwd()
        ),
    )
    p.add_argument("--check", action="store_true")
    args = p.parse_args()
    out = run(args.root)
    dest = HERE / "results.json"
    if args.check:
        require(json.loads(dest.read_text()) == out, "result drift")
    else:
        dest.write_text(json.dumps(out, indent=2) + "\n")
    print(json.dumps(out["totals"]))
