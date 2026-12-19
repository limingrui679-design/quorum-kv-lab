"""Independently fold the nine archived process logs into per-frame restart oracles."""

import argparse
import gzip
import hashlib
import json
import struct
import zlib
from collections import Counter
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
SOURCE = ROOT / "results/faults"
DEST = ROOT / "comparisons/restart-oracle.json"


def replay(path):
    raw = gzip.decompress(path.read_bytes())
    log = []
    values = {}
    receipts = {}
    term, vote, commit = 0, -1, 0
    offset = 0
    trace = hashlib.sha256()
    counts = Counter()
    replaced = 0

    def record():
        # Include uncommitted suffixes, but apply only committed commands to the registers.
        point = [offset, term, vote, commit, log, values, receipts]
        trace.update(
            (json.dumps(point, separators=(",", ":"), sort_keys=True) + "\n").encode()
        )

    record()
    while offset < len(raw):
        n, check = struct.unpack_from("<II", raw, offset)
        payload = raw[offset + 8 : offset + 8 + n]
        if n < 1 or len(payload) != n or zlib.crc32(payload) != check:
            raise ValueError("Invalid reference journal")
        f = json.loads(payload)
        kind = f["kind"]
        counts[kind] += 1
        offset += n + 8
        if kind == "term":
            new, ballot = f["term"], f.get("vote", 0)
            if new < term or (new == term and vote not in (-1, ballot)):
                raise ValueError("Invalid ballot")
            term, vote = new, ballot
        elif kind == "entries":
            j = f["from"] - 1
            if not commit <= j <= len(log):
                raise ValueError("Invalid suffix")
            replaced += len(log) - j
            log[j:] = [
                [
                    e["term"],
                    [
                        [c["id"], c["op"], c["key"], c.get("value", "")]
                        for c in e.get("commands", [])
                    ],
                ]
                for e in f["entries"]
            ]
        elif kind == "commit":
            end = f["commit"]
            if not commit <= end <= len(log):
                raise ValueError("Invalid commit")
            for _, batch in log[commit:end]:
                for rid, op, key, value in batch:
                    if rid in receipts:
                        continue
                    found, reply = False, ""
                    if op == "put":
                        values[key] = value
                    elif op == "delete":
                        values.pop(key, None)
                    elif op == "get":
                        found, reply = key in values, values.get(key, "")
                    else:
                        raise ValueError("Invalid operation")
                    receipts[rid] = [op, key, value, found, reply]
            commit = end
        else:
            raise ValueError("Invalid frame")
        record()
    return {
        "bytes": offset,
        "source_sha256": hashlib.sha256(raw).hexdigest(),
        "states_sha256": trace.hexdigest(),
        "frames": sum(counts.values()),
        "kinds": dict(counts),
        "superseded_entries": replaced,
        "committed_commands": len(receipts),
    }


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--write", action="store_true")
    args = parser.parse_args()
    rows = {
        f"trial-{i}/journals/replica-{j}.wal.gz": None
        for i in range(1, 4)
        for j in range(3)
    }
    rows = {name: replay(SOURCE / name) for name in rows}
    text = json.dumps(rows, indent=2, sort_keys=True) + "\n"
    if args.write:
        DEST.write_text(text)
    elif DEST.read_text() != text:
        raise SystemExit("Journal restart reference differs")
    print(
        {
            k: sum(x[k] for x in rows.values())
            for k in ("bytes", "frames", "superseded_entries")
        }
    )
