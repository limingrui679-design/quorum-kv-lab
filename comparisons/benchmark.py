"""Check archived cluster histories plus legal and stale-read controls with Porcupine."""

import json
import subprocess
import tempfile
from pathlib import Path


def operation(name, value, start, end, *, read=False):
    return {
        "id": name,
        "key": "balance",
        "op": "get" if read else "put",
        "value": "" if read else value,
        "found": bool(value) if read else False,
        "read_value": value if read else "",
        "client": int(read),
        "call": start,
        "end": end,
    }


def measure():
    rows = []
    with tempfile.TemporaryDirectory() as tmp:
        folder = Path(tmp)
        binary = folder / "checkhistory"
        subprocess.run(
            ["go", "build", "-o", str(binary), "./cmd/checkhistory"], check=True
        )
        for scope in ("histories", "faults"):
            files = sorted(
                Path("results", scope).rglob(
                    "fault-history.jsonl.gz" if scope == "faults" else "*.jsonl.gz"
                )
            )
            if not files:
                continue
            p = subprocess.run(
                [str(binary), *map(str, files)],
                check=True,
                text=True,
                capture_output=True,
            )
            rows.append(
                [
                    scope,
                    len(files),
                    sum(int(line.split()[0]) for line in p.stdout.splitlines()),
                    "linearizable",
                    "linearizable",
                ]
            )
        for archived in sorted(
            Path("results/faults").rglob("negative-control.jsonl.gz")
        ):
            p = subprocess.run(
                [str(binary), str(archived)],
                text=True,
                capture_output=True,
                check=False,
            )
            if p.returncode == 0 or "Illegal" not in p.stderr:
                raise ValueError((archived, p.stdout, p.stderr))
            import gzip

            with gzip.open(archived, "rt") as source:
                size = sum(1 for _ in source)
            rows.append(
                [
                    archived.parent.name + " deliberately corrupted read",
                    1,
                    size,
                    "illegal",
                    "illegal",
                ]
            )
        write = operation("write", "one", 1, 3)
        for name, read, expected in [
            (
                "acknowledged value",
                operation("read", "one", 4, 6, read=True),
                "linearizable",
            ),
            (
                "stale read after acknowledgement",
                operation("read", "", 4, 6, read=True),
                "illegal",
            ),
            (
                "concurrent read before write takes effect",
                operation("read", "", 2, 4, read=True),
                "linearizable",
            ),
        ]:
            f = folder / "control.jsonl"
            f.write_text("".join(json.dumps(op) + "\n" for op in (write, read)))
            check = subprocess.run(
                [str(binary), str(f)], text=True, capture_output=True, check=False
            )
            observed = (
                "linearizable"
                if check.returncode == 0
                else ("illegal" if "Illegal" in check.stderr else check.stderr.strip())
            )
            if observed != expected:
                raise ValueError((name, expected, observed))
            rows.append([name, 1, 2, expected, observed])
    return ["history", "files", "operations", "expected", "actual"], rows


if __name__ == "__main__":
    import csv
    import sys

    columns, records = measure()
    output = csv.writer(sys.stdout, lineterminator="\n")
    output.writerow(columns)
    output.writerows(records)
