"""Predeclare disjoint trace rows, injected register states and control operations."""

from pathlib import Path

from tools.cluster import read_trace

ROOT = Path(__file__).resolve().parents[2]
DATA = Path(__file__).resolve().parent / "results"
POLICIES = ("single", "fixed", "adaptive")
OFFSETS = (0, 500, 1000)
SESSIONS = ("successor", "reopened")
TARGETS = 96


def ensure(ok, why):
    if not ok:
        raise ValueError(why)


def plan(offset):
    ensure(offset in OFFSETS, "unknown trace section")
    cases = []
    for cluster in (12, 17):
        for window in ("early", "late"):
            rows = read_trace(cluster, window)
            used = set()
            hits = 0
            for item in rows[offset : offset + 500]:
                key = item["key"]
                if key in used:
                    continue
                used.add(key)
                i = len(used) - 1
                prefix = f"{cluster}-{window}-{item['source_row']}"
                case_key = f"{cluster}-{window}-{key}"
                # Preserve the first 20 distinct operations in each slice.
                # The remaining four keys exercise injected delete controls.
                op = item["op"] if i < 20 else "delete"
                if op == "get":
                    hits += 1
                seed = (op == "get" and hits % 2 == 1) or (
                    op == "delete" and i % 2 == 0
                )
                cases.append(
                    {
                        "id": prefix,
                        "op": op,
                        "key": case_key,
                        "value": item["value"] if op == "put" else "",
                        "seed": seed,
                    }
                )
                if len(used) == 24:
                    break
            ensure(len(used) == 24, "incomplete slice")
    ensure(
        len(cases)
        == len({c["key"] for c in cases})
        == len({c["id"] for c in cases})
        == TARGETS,
        "keys",
    )
    return cases


def command(row, step):
    key = row["key"]
    base = row["id"]
    rid = step + "-" + base
    op, value = row["op"], row["value"]
    if step == "seed":
        op, value = "put", "old-" + base
    elif step == "replace":
        op, value = "put", "new-" + base
    elif step in ("witness", "after_successor", "after_reopened", "final"):
        op, value = "get", ""
    elif step == "conflict":
        rid = "lost-" + base
        op, value = "put", "conflict-" + base
    else:
        ensure(step in ("lost", "fresh"), "bad phase")
    return dict(id=rid, op=op, key=key, value=value)
