"""Project matched attempts to a public event timeline, retaining every case."""

import argparse
import json

from .protocol import DATA, OFFSETS, POLICIES, ROOT, plan
from .verify import check_phases, read

SITE = ROOT / "showcase"


def short(reply):
    if not reply.get("found"):
        return "absent"
    return reply["value"].split("-")[0]


def build(dest):
    result = {}
    for offset in OFFSETS:
        for policy in POLICIES:
            events = read(dest / f"{policy}-{offset}")["events"]
            cases = plan(offset)
            check_phases(events, cases)

            def status(k, events=events):
                r = events[k]
                return [r["leader"], r["term"], r["commit"]]

            lines = []
            for i, c in enumerate(cases):
                row = events["lost"][i]

                def ms(t, row=row):
                    return round((t - row["call"]) / 1e6, 3)

                times = [ms(row["confirmed"]), ms(row["end"]), ms(events["killed"])]
                for wave in ("successor", "reopened"):
                    pair = [events[wave][3 * i + j] for j in (0, 2)]
                    times.append(ms(min(p["end"] for p in pair)))
                op = c["op"]
                lines.append(
                    [
                        c["id"],
                        op,
                        c["seed"],
                        short(events["witness"][i]["reply"]),
                        short(events["after_reopened"][i]["reply"]),
                        short(events["final"][i]["reply"]),
                        *times,
                    ]
                )
            result[f"{policy}-{offset}"] = {
                "events": lines,
                "status": [
                    status(k)
                    for k in (
                        "initial",
                        "successor_start",
                        "successor_end",
                        "reopened_start",
                        "reopened_end",
                    )
                ],
            }
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--write", action="store_true")
    args = parser.parse_args()
    payload = (
        "const receiptEvents = "
        + json.dumps(build(DATA), sort_keys=True, separators=(",", ":"))
        + "\n"
    )
    for name, data in [
        ("receipt-data.js", payload.encode()),
        ("receipts.csv", (DATA / "summary.csv").read_bytes()),
    ]:
        path = SITE / name
        if args.write:
            path.write_bytes(data)
        if path.read_bytes() != data:
            raise ValueError("regenerate " + name)


if __name__ == "__main__":
    main()
