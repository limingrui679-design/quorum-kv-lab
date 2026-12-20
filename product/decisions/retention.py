"""Counterfactual FIFO horizons at recorded retry checkpoints. No server changes."""

import gzip
import json
import struct
import zlib


def recover(wal):
    log = []
    commit = 0
    with gzip.open(wal, "rb") as f:
        while header := f.read(8):
            size, crc = struct.unpack("<II", header)
            payload = f.read(size)
            if len(payload) != size or zlib.crc32(payload) != crc:
                raise ValueError("damaged frame")
            data = json.loads(payload)
            if data["kind"] == "entries":
                first = data["from"] - 1
                if first < commit or first > len(log):
                    raise ValueError("broken journal")
                log[first:] = data["entries"]
            elif data["kind"] == "commit":
                if not commit <= data["commit"] <= len(log):
                    raise ValueError("commit mismatch")
                commit = data["commit"]
            elif data["kind"] != "term":
                raise ValueError("unknown frame")
    if commit != len(log):
        raise ValueError("uncommitted tail")
    return log


def build(root):
    runs = []
    for trial in sorted(
        (root / "comparisons/receipts/results").glob("*/attempts.json.gz")
    ):
        data = json.loads(gzip.decompress(trial.read_bytes()))
        folder = trial.parent
        e = data["events"]
        lost = [x["cmd"] for x in e["lost"]]
        if len(lost) != 96:
            raise ValueError("loss count")
        for phase in ("successor", "reopened"):
            stop = e[phase + "_start"]["commit"]
            if stop != e[phase + "_end"]["commit"]:
                raise ValueError("retry advanced commit")
            # An empty leader-election entry does not occupy a response slot.
            parts = ["seed", "lost", "witness", "replace"]
            if phase == "reopened":
                parts.append("after_successor")
            sequence = [x["cmd"]["id"] for part in parts for x in e[part]]
            if len(sequence) != len(set(sequence)):
                raise ValueError("non-unique logical command")
            ages = [len(sequence) - sequence.index(x["id"]) for x in lost]
            for i in range(3):
                stream = recover(folder / f"final-{i}.wal.gz")
                if len(stream) < stop:
                    raise ValueError("truncated log")
                commands = [
                    c["id"] for row in stream[:stop] for c in row.get("commands", [])
                ]
                if commands != sequence:
                    raise ValueError("event and log diverged")
                aged = {uid: j for j, uid in enumerate(reversed(commands), 1)}
                if ages != [aged[x["id"]] for x in lost]:
                    raise ValueError("snapshot mismatch")
            runs.append(
                {
                    "policy": data["policy"],
                    "offset": data["offset"],
                    "phase": phase,
                    "ages": ages,
                }
            )
    if len(runs) != 18:
        raise ValueError("missing replay")
    return runs
