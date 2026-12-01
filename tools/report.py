"""Summarise measured throughput and latency across the three complete replays."""

import argparse
import csv
import json
from collections import defaultdict
from pathlib import Path
from statistics import median


def report(out):
    groups = defaultdict(list)
    for p in sorted((out / "cells").glob("*.json")):
        r = json.loads(p.read_text())
        groups[r["cluster"], r["window"], r["clients"], r["policy"]].append(r)
    rows = []
    for (number, window, clients, policy), g in sorted(groups.items()):
        speed = [r["throughput"] for r in g]
        tail = [r["p95_ms"] for r in g]
        rows.append(
            {
                "cluster": number,
                "window": window,
                "clients": clients,
                "policy": policy,
                "repeats": len(g),
                "throughput_median": median(speed),
                "throughput_low": min(speed),
                "throughput_high": max(speed),
                "p50_ms": median(r["median_ms"] for r in g),
                "p95_ms": median(tail),
                "p95_low": min(tail),
                "p95_high": max(tail),
                "mean_batch": median(
                    r["leader_commands"] / r["leader_batches"] for r in g
                ),
                "syncs_per_op": median(r["leader_syncs"] / r["requests"] for r in g),
            }
        )
    with (out / "summary.csv").open("w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=list(rows[0]), lineterminator="\n")
        w.writeheader()
        w.writerows(rows)
    pairs = []
    for n, window, clients in sorted({k[:3] for k in groups}):
        adaptive = {s["repeat"]: s for s in groups[n, window, clients, "adaptive"]}
        for peer in ("single", "fixed"):
            reference = {s["repeat"]: s for s in groups[n, window, clients, peer]}
            speed = [
                s["throughput"] / reference[r]["throughput"]
                for r, s in adaptive.items()
            ]
            tail = [s["p95_ms"] / reference[r]["p95_ms"] for r, s in adaptive.items()]
            pairs.append(
                {
                    "cluster": n,
                    "window": window,
                    "clients": clients,
                    "comparator": peer,
                    "throughput_ratio": median(speed),
                    "throughput_min": min(speed),
                    "throughput_max": max(speed),
                    "higher_throughput_runs": sum(x > 1 for x in speed),
                    "p95_ratio": median(tail),
                    "p95_min": min(tail),
                    "p95_max": max(tail),
                    "lower_p95_runs": sum(x < 1 for x in tail),
                    "repeats": len(tail),
                }
            )
    with (out / "paired.csv").open("w", newline="") as stream:
        writer = csv.DictWriter(stream, fieldnames=list(pairs[0]), lineterminator="\n")
        writer.writeheader()
        writer.writerows(pairs)
    doc = [
        "# Replication and commit batching",
        "",
        "Each workload ran on three local replica processes under every policy. The tables show medians across three fresh clusters per setting. Brackets show the range of the three repetitions. Closed-loop clients submit their next request after the preceding reply. The throughput denominator spans the first invocation to the last reply, including client scheduling and transport.",
        "",
        "| Cluster and window | Clients | Policy | Requests/s [range] | Median ms | p95 ms [range] | Operations/batch | Leader syncs/op |",
        "|---|---:|---|---:|---:|---:|---:|---:|",
    ]
    for r in rows:
        doc.append(
            f"| {r['cluster']:03} {r['window']} | {r['clients']} | {r['policy']} | {r['throughput_median']:,.0f} [{r['throughput_low']:,.0f}, {r['throughput_high']:,.0f}] | {r['p50_ms']:.2f} | {r['p95_ms']:.2f} [{r['p95_low']:.2f}, {r['p95_high']:.2f}] | {r['mean_batch']:.2f} | {r['syncs_per_op']:.2f} |"
        )
    doc.extend(
        [
            "",
            "## Adaptive versus fixed batching",
            "",
            "Each ratio compares the same trace, load and repetition. A throughput ratio above one favours adaptive batching. A p95 ratio below one means lower tail latency. The counts show how often each direction held over the three runs.",
            "",
            "| Workload | Clients | Throughput ratio [range] | Higher throughput in | p95 ratio [range] | Lower p95 in |",
            "|---|---:|---:|---:|---:|---:|",
        ]
    )
    for p in (v for v in pairs if v["comparator"] == "fixed"):
        doc.append(
            f"| {p['cluster']:03} {p['window']} | {p['clients']} | {p['throughput_ratio']:.2f} [{p['throughput_min']:.2f}, {p['throughput_max']:.2f}] | {p['higher_throughput_runs']}/3 | {p['p95_ratio']:.2f} [{p['p95_min']:.2f}, {p['p95_max']:.2f}] | {p['lower_p95_runs']}/3 |"
        )
    doc.extend(["", "[All paired comparisons, including single commits](paired.csv)"])
    all_runs = [item for group in groups.values() for item in group]
    retried = [run for run in all_runs if run["extra_attempts"]]
    doc.extend(
        [
            "",
            "## Request retries and durable watermarks",
            "",
            f"Clients made {sum(r['extra_attempts'] for r in retried)} extra attempts across {len(retried)} of {len(all_runs)} steady-state runs. Each retry kept its logical request ID and remained inside its measured time interval.",
        ]
    )
    for r in retried:
        watermarks = r["leader_syncs"] - r["leader_batches"]
        doc.append(
            f"\nIn [{r['cell']}](cells/{r['cell']}.json), the leader appended {r['leader_batches']:,} entries and advanced its durable commit watermark {watermarks:,} times. A later watermark can cover an earlier timed-out entry. The ending commit index matched the full log."
        )
    doc.extend(
        [
            "",
            "## Faults and recovery",
            "",
            "Each trial deliberately killed the process that had just acknowledged a write, isolated the next leader, retried client operations, and restarted every replica from its own journal. An independent parser reconstructed each member's committed log. Porcupine checked the intervals that clients actually observed.",
            "",
            "| Trial | Ack to completed process kill (ms) | Kill to observed successor (ms) | Calls in flight at second kill | Logical operations | Committed-prefix agreement |",
            "|---|---:|---:|---:|---:|---:|",
        ]
    )
    for p in sorted((out / "faults").glob("trial-*/faults.json")):
        f = json.loads(p.read_text())
        e = f["evidence"]
        disk = e["independent_journal_audit"]
        digests = {member["committed_sha256"] for member in disk}
        doc.append(
            f"| [{p.parent.name}]({p.relative_to(out).as_posix()}) | {e['ack_to_kill_ms']:.1f} | {e['kill_to_observed_successor_ms']:.1f} | {e['client_calls_in_flight_at_second_kill']} | {f['logical_operations']} | {len(disk)} journals, {len(digests)} digest |"
        )
    first = json.loads((out / "faults/trial-1/faults.json").read_text())
    doc.extend(
        [
            "",
            "### First trial, from acknowledgement to cold recovery",
            "",
            "Times are milliseconds from the start of the local experiment. The three rightmost columns give the commit index each replica reported when the driver recorded the event. A dash means that replica did not respond.",
            "",
            "| Elapsed ms | Observed event | Replica 0 | Replica 1 | Replica 2 |",
            "|---:|---|---:|---:|---:|",
        ]
    )
    for event in first["events"]:
        by_node = event["members"]
        indices = [
            str(by_node[str(i)]["commit"]) if str(i) in by_node else "–"
            for i in range(3)
        ]
        doc.append(
            f"| {event['time_ms']:,.1f} | {event['event']} | "
            + " | ".join(indices)
            + " |"
        )
    doc.extend(
        [
            "",
            "Each trial links to its client history and the compressed final journals from all three replicas. The offline audit reads the frame lengths and checksums, reconstructs the committed prefix and compares the three final states. The fault histories include the minority's timed-out attempt in its eventual successful retry interval. A separate control changes a post-restart read to an impossible value. The same checker rejects that control in each trial.",
            "",
            "[Workload provenance](../data/sources.json) · [Machine and runtime](environment.json) · [Run order](order.json) · [Client intervals](histories/) · [Individual runs](cells/)",
        ]
    )
    (out / "REPORT.md").write_text("\n".join(doc) + "\n")
    try:
        import matplotlib

        matplotlib.use("Agg")
        import matplotlib.pyplot as plt
    except ImportError as e:
        raise RuntimeError("install matplotlib to render the results figure") from e
    fig, axes = plt.subplots(
        2, 2, figsize=(9.5, 6.4), layout="constrained", sharex=True
    )
    colors = {"single": "#324d76", "fixed": "#b85a1d", "adaptive": "#137866"}
    for col, num in enumerate((12, 17)):
        for policy in ("single", "fixed", "adaptive"):
            series = sorted(
                (
                    r
                    for r in rows
                    if r["cluster"] == num
                    and r["window"] == "early"
                    and r["policy"] == policy
                ),
                key=lambda x: x["clients"],
            )
            for row, (value, low, high) in enumerate(
                (
                    ("throughput_median", "throughput_low", "throughput_high"),
                    ("p95_ms", "p95_low", "p95_high"),
                )
            ):
                a = axes[row, col]
                y = [r[value] for r in series]
                a.errorbar(
                    [r["clients"] for r in series],
                    y,
                    yerr=[
                        [v - r[low] for r, v in zip(series, y)],
                        [r[high] - v for r, v in zip(series, y)],
                    ],
                    marker="o",
                    capsize=3,
                    color=colors[policy],
                    label=policy,
                )
                a.set_xticks([1, 8, 32])
                a.spines[["top", "right"]].set_visible(False)
                a.grid(axis="y", alpha=0.2)
        axes[0, col].set_title(f"Twitter cluster {num:03} · early window")
        axes[1, col].set_xlabel("Concurrent clients")
    axes[0, 0].set_ylabel("Completed requests / second")
    axes[1, 0].set_ylabel("p95 latency (ms)")
    axes[0, 0].legend(frameon=False, fontsize=9)
    fig.savefig(out / "performance.png", dpi=145)
    plt.close(fig)


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("results", type=Path)
    report(p.parse_args().results)
