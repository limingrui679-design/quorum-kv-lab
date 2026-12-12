"""Translate checked study outputs into public comparison views."""

import json
import math
import sys
from pathlib import Path


def row(name, val, note, ci=None):
    return [name, val, *(ci or [None, None]), note]


def chart(
    label,
    axis,
    unit,
    note,
    question,
    read,
    rows,
    goal=0,
    step=0.1,
    precision=2,
    lower=False,
):
    assert rows and len({r[0] for r in rows}) == len(rows)
    assert all(math.isfinite(r[1]) and (r[2] is None or r[3] >= r[2]) for r in rows)
    return dict(
        id=label.lower().replace(" ", "-"),
        label=label,
        axis=axis,
        unit=unit,
        note=note,
        question=question,
        read=read,
        rows=rows,
        goal=goal,
        step=step,
        precision=precision,
        direction="le" if lower else "ge",
    )


def story(tag, title, lead, source, method, scope, views):
    return dict(
        tag=tag,
        title=title,
        lead=lead,
        source=source,
        method=method,
        scope=scope,
        views=views,
    )


def build(x):
    t = x["totals"]
    assert t["reads"] + t["writes"] == 108000 and t["omissions_undetected"] == 43632
    return story(
        "72 process runs · 108,000 measured operations",
        "Which missing writes would a test notice?",
        "Removing one write at a time reveals a blind spot. Only nine of 43,641 omissions contradict a later read. All nine repeat the same underlying observation.",
        "Quorum KV Lab · recorded client histories · workloads C012 and C017",
        "Replay each key independently with the original setup. Flip each read, remove each measured write, and test the resulting trace in isolation. Also simulate one explicit read-back of the expected value after the write.",
        "The input histories come from process runs. Mutations and added probes are synthetic counterfactuals. The results measure what these traces can detect under the checker, without establishing safety for arbitrary interleavings.",
        [
            chart(
                "Detection",
                "Mutations rejected by the checker",
                "percent rejected",
                "Each row uses its own mutation count. Probed reads are hypothetical.",
                "Would a clean run catch data loss?",
                "Nearly every omission stays compatible with the recorded reads. A targeted read-back exposes the gap in this experiment. Running such probes against the actual system is a separate test.",
                [
                    row(
                        name,
                        100 * t[num] / t[den],
                        f"{t[num]:,} rejected / {t[den]:,} trials",
                    )
                    for name, num, den in [
                        ("Read flipped", "flips_rejected", "reads"),
                        ("Write removed", "omissions_rejected", "writes"),
                        ("With read-back", "probed_rejected", "writes"),
                    ]
                ],
                99,
                1,
                3,
            ),
            chart(
                "Read evidence",
                "Reads by value source",
                "reads",
                "All measured reads, including repeated requests across runs.",
                "What do the successful reads prove?",
                "Most reads encounter an absent key. A preloaded value tests the starting state. Only the final group can directly witness a new write.",
                [
                    row(
                        name,
                        t[key],
                        f"{100 * t[key] / t['reads']:.3f}% of measured reads",
                    )
                    for name, key in [
                        ("Absent key", "misses"),
                        ("Preloaded", "seed_hits"),
                        ("New value", "measured_hits"),
                    ]
                ],
                1000,
                100,
                0,
            ),
            chart(
                "Workload slices",
                "Missed write omissions",
                "missed omissions",
                "Counts reflect the write volume in each workload and phase.",
                "Which traces need additional probes?",
                "The workload mix drives the apparent coverage. Inspect the volume of writes in each phase before interpreting the number that passed unnoticed.",
                [
                    row(
                        k.upper(),
                        v["writes"] - v["omissions_rejected"],
                        f"{v['writes']:,} writes · {v['runs']} runs",
                    )
                    for k, v in x["slices"].items()
                ],
                0,
                1,
                0,
                True,
            ),
        ],
    )


HERE = Path(__file__).resolve().parent
MODEL = {
    "name": "Quorum KV Lab",
    "key": "quorum",
    "ink": "#18505b",
    "pale": "#e0f4ee",
    "bg": "#0b2127",
    "accent": "#7eefc2",
    "headline": "Would a lost write be noticed?",
    "context": "72 runs  /  recorded histories",
    "cap": "Rejected mutations in trace replay",
    "nav": "Fault injection",
    "repo": "https://github.com/limingrui679-design/quorum-kv-lab/tree/main/product/validation",
}


def payload():
    base = json.loads((HERE / "results.json").read_text())
    return dict(**MODEL, **build(base))


if __name__ == "__main__":
    data = payload()
    out = HERE / "evidence.json"
    if "--check" in sys.argv:
        if data != json.loads(out.read_text()):
            raise SystemExit("Public view differs from the study")
    else:
        out.write_text(
            json.dumps(data, ensure_ascii=False, indent=2, allow_nan=False) + "\n"
        )
    print(data["key"], len(data["views"]), "comparisons")
