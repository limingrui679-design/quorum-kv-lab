"""Reconstruct both client histories and every durable command from the release."""

import argparse
import csv
import gzip
import hashlib
import io
import json
import struct
import subprocess
import tempfile
from collections import Counter
from pathlib import Path

from tools.cluster import check_history, save_history
from tools.journal_audit import inspect

from .protocol import (
    DATA,
    OFFSETS,
    POLICIES,
    ROOT,
    SESSIONS,
    TARGETS,
    command,
    ensure,
    plan,
)


def read(folder):
    return json.loads(gzip.decompress((folder / "attempts.json.gz").read_bytes()))


def check_phases(e, cases):
    """A retry returns the first result, even if a different result is now visible."""
    register = {}
    history = []
    receipts = {}
    sequence = []
    steps = (
        "initial",
        "seed",
        "lost",
        "killed",
        "election",
        "witness",
        "replace",
        "successor_start",
        "successor",
        "successor_end",
        "after_successor",
        "caught_up",
        "offline",
        "restart",
        "reopened_start",
        "reopened",
        "reopened_end",
        "after_reopened",
        "fresh",
        "final",
        "complete",
    )
    ensure(set(e) == set(steps), "unknown or missing phase")
    current = 0
    terms = {}
    for step in steps:
        group = e[step]
        if step in ("killed", "offline"):
            ensure(current < group, step)
            current = group
        elif step in (
            "initial",
            "election",
            "successor_start",
            "successor_end",
            "caught_up",
            "restart",
            "reopened_start",
            "reopened_end",
            "complete",
        ):
            ensure(isinstance(group, dict), "missing barrier")
            ensure(group["at"] > current and group["commit"] > 0, "invalid barrier")
            expected_members = [0, 1, 2]
            if step in ("election", "successor_start", "successor_end"):
                expected_members.remove(e["initial"]["leader"])
            ensure(
                group["members"] == expected_members
                and group["leader"] in expected_members,
                "wrong cluster",
            )
            terms[step] = (group["term"], group["leader"])
            current = group["at"]
        else:
            ensure(
                group and current < min(x["call"] for x in group),
                "crossed phase boundary",
            )
            ensure(all(x["call"] < x["end"] for x in group), "invalid event interval")
            if step not in SESSIONS:
                ensure(
                    all(
                        x["end"] < y["call"]
                        for x, y in zip(group[:-1], group[1:], strict=True)
                    ),
                    "sequential order",
                )
            current = max(x["end"] for x in group)
    ensure(
        terms["initial"][0] < terms["election"][0] < terms["restart"][0], "stale leader"
    )
    ensure(
        terms["caught_up"] == terms["election"]
        and terms["complete"] == terms["restart"],
        "unexpected term",
    )
    for session, baseline in zip(SESSIONS, ("election", "restart"), strict=True):
        before, after = session + "_start", session + "_end"
        ensure(terms[before] == terms[after] == terms[baseline], "leader churn")
        ensure(e[before]["commit"] == e[after]["commit"], "retry added log entries")
        wave = e[session]
        ensure(len(wave) == TARGETS * 3, "missing reply")
        ensure(
            any(
                wave[i]["call"] < wave[i + 2]["end"]
                and wave[i + 2]["call"] < wave[i]["end"]
                for i in range(0, len(wave), 3)
            ),
            "no overlapping duplicates",
        )

    def regular(step):
        selected = [c for c in cases if step != "seed" or c["seed"]]
        ensure(len(e[step]) == len(selected), "phase length")
        for i, (case, row) in enumerate(zip(selected, e[step], strict=True)):
            cmd = command(case, step)
            ensure(row["cmd"] == cmd, "workload changed")
            op, key = cmd["op"], cmd["key"]
            expected = {"ok": True}
            if op == "get" and key in register:
                expected.update(found=True, value=register[key])
            elif op == "put":
                register[key] = cmd["value"]
            elif op == "delete":
                register.pop(key, None)
            ensure(row["reply"] == expected, "wrong register response: " + step)
            sequence.append(cmd)
            end = row["end"]
            if step == "lost":
                ensure(
                    row["eof"] is True and row["call"] < row["confirmed"] < end,
                    "loss must follow confirmation",
                )
                receipts[key] = expected
                # A separate client per outstanding request. Complete its logical
                # interval at the first successful response that the caller saw.
                wave = e["successor"]
                end = min(wave[3 * i + j]["end"] for j in (0, 2))
            history.append(
                {
                    **cmd,
                    "client": i + 1 if step == "lost" else 0,
                    "call": row["call"],
                    "end": end,
                    "found": expected.get("found", False),
                    "read_value": expected.get("value", ""),
                }
            )

    for stage in ("seed", "lost", "witness", "replace"):
        regular(stage)
    for session in SESSIONS:
        for i, case in enumerate(cases):
            for j, kind in enumerate(("lost", "conflict", "lost")):
                row = e[session][3 * i + j]
                ensure(row["cmd"] == command(case, kind), "wrong retry payload")
                reply = (
                    receipts[case["key"]]
                    if kind == "lost"
                    else {"ok": False, "error": "request id reused"}
                )
                ensure(reply == row["reply"], "receipt or conflict mismatch")
        regular("after_" + session)
        if session == "successor":
            cold = (sequence.copy(), dict(register))
    regular("fresh")
    regular("final")
    fresh_differences = 0
    for i, case in enumerate(cases):
        if case["op"] == "get":
            changed = e["fresh"][i]["reply"] != receipts[case["key"]]
        else:
            changed = e["final"][i]["reply"] != e["after_reopened"][i]["reply"]
        ensure(changed, "uninformative new-ID control")
        fresh_differences += 1
    return history, {"cold": cold, "final": (sequence, register)}, fresh_differences


def durable(folder, prefixes, e):
    """Check ordered commands, multiplicity and state, even when overwrites would hide a duplicate."""
    checkpoints = {}
    for phase, mark in (("cold", "caught_up"), ("final", "complete")):
        expected, state = prefixes[phase]
        family = set()
        for node in range(3):
            path = folder / f"{phase}-{node}.wal.gz"
            summary, values, commands = inspect(path)
            ensure(
                summary["commit"] == summary["last"] == e[mark]["commit"],
                "unstable commit",
            )
            ensure(summary["term"] == e[mark]["term"], "incorrect journal term")
            ensure(
                state == values and all(len(v) == 1 for v in commands.values()),
                "wrong durable state or duplicate",
            )
            family.add(summary["committed_sha256"])
            raw = gzip.decompress(path.read_bytes())
            if phase == "final":
                original = gzip.decompress(
                    (folder / f"cold-{node}.wal.gz").read_bytes()
                )
                ensure(raw.startswith(original), "cold prefix changed")
            # inspect() already checks lengths, CRCs, term and truncation constraints.
            stream = io.BytesIO(raw)
            log = []
            while header := stream.read(8):
                frame = json.loads(stream.read(struct.unpack("<II", header)[0]))
                if frame["kind"] == "entries":
                    log[frame["from"] - 1 :] = frame["entries"]
            actual = [
                {"value": "", **c} for entry in log for c in entry.get("commands", [])
            ]
            ensure(actual == expected, "durable command order or content changed")
        ensure(len(family) == 1, "replicas disagree")
        checkpoints[phase] = family.pop()
    return checkpoints


def linearize(history):
    with tempfile.TemporaryDirectory() as d:
        path = Path(d) / "history.jsonl.gz"
        save_history(path, history)
        check_history(path)
        # No operation after the last read can supply this invented response.
        wrong = history.copy()
        wrong[-1] = {**wrong[-1], "found": True, "read_value": "impossible"}
        save_history(path, wrong)
        p = subprocess.run(
            [ROOT / "bin/checkhistory", path],
            text=True,
            capture_output=True,
            timeout=25,
        )
        ensure(
            p.returncode == 1 and "illegal" in p.stderr.lower(),
            "corrupt control not rejected",
        )


def evaluate(folder, policy, offset):
    trial = read(folder)
    ensure((trial["policy"], trial["offset"]) == (policy, offset), "trial identity")
    cases = plan(offset)
    e = trial["events"]
    history, prefixes, changes = check_phases(e, cases)
    commits = durable(folder, prefixes, e)
    linearize(history)
    counts = Counter(x["op"] for x in cases)
    return {
        "policy": policy,
        "offset": offset,
        "lost": len(cases),
        "puts": counts["put"],
        "deletes": counts["delete"],
        "get_hits": sum(x["op"] == "get" and x["seed"] for x in cases),
        "get_misses": sum(x["op"] == "get" and not x["seed"] for x in cases),
        "logical_commands": len(history),
        "recovered": sum(t["reply"].get("ok", False) for k in SESSIONS for t in e[k]),
        "conflicts": sum(
            t["reply"].get("error") == "request id reused"
            for k in SESSIONS
            for t in e[k]
        ),
        "retry_entries": sum(
            e[k + "_end"]["commit"] - e[k + "_start"]["commit"] for k in SESSIONS
        ),
        "fresh_differences": changes,
        "cold_digest": commits["cold"],
        "final_digest": commits["final"],
    }


def full(dest, smoke, write):
    rows = []
    for offset in OFFSETS:
        for policy in POLICIES:
            if not smoke or (offset == 0 and policy == "adaptive"):
                rows.append(evaluate(dest / f"{policy}-{offset}", policy, offset))
    if not smoke:
        buf = io.StringIO()
        out = csv.DictWriter(buf, fieldnames=list(rows[0]), lineterminator="\n")
        out.writeheader()
        out.writerows(rows)
        assets = sorted([*dest.glob("*/*.gz"), *(ROOT / "data").glob("cluster*.csv")])
        ensure(len(assets) == 9 * 7 + 4, "missing or extra archive")
        hashes = {}
        for f in assets:
            ref = f.relative_to(dest) if dest in f.parents else f.relative_to(ROOT)
            hashes[str(ref)] = hashlib.sha256(f.read_bytes()).hexdigest()
        for name, payload in (
            ("summary.csv", buf.getvalue()),
            ("hashes.json", json.dumps(hashes, indent=2, sort_keys=True) + "\n"),
        ):
            if write:
                (dest / name).write_bytes(payload.encode())
            ensure((dest / name).read_bytes() == payload.encode(), name + " differs")
    print(
        len(rows),
        "trials",
        {
            k: sum(r[k] for r in rows)
            for k in rows[0]
            if isinstance(rows[0][k], int) and k != "offset"
        },
    )


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("path", nargs="?", type=Path, default=DATA)
    parser.add_argument("--smoke", action="store_true")
    parser.add_argument("--write", action="store_true")
    args = parser.parse_args()
    full(args.path.resolve(), args.smoke, args.write)
