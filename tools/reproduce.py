"""Build, replay, run process-failure experiments and independently audit the resulting files."""

import argparse
import subprocess
import sys
import tempfile
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]


def run(*cmd):
    print("+", *cmd, flush=True)
    subprocess.run(cmd, cwd=ROOT, check=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--out", type=Path, help="fresh results directory")
    parser.add_argument(
        "--resume",
        action="store_true",
        help="continue the same replay after interruption",
    )
    parser.add_argument(
        "--check-source",
        action="store_true",
        help="re-download four pinned byte ranges and verify the committed workload",
    )
    a = parser.parse_args()
    out = (
        a.out or ROOT / "runs" / datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S%fZ")
    ).resolve()
    if out.exists() and any(out.iterdir()) and not a.resume:
        parser.error("pick an empty directory")
    if a.check_source:
        with tempfile.TemporaryDirectory() as tmp:
            decoded = Path(tmp) / "decoded"
            run(
                sys.executable,
                ROOT / "tools/trace.py",
                "--cache",
                ROOT / ".cache",
                "--out",
                decoded,
            )
            for source in sorted(decoded.iterdir()):
                if source.read_bytes() != (ROOT / "data" / source.name).read_bytes():
                    raise ValueError(f"source mismatch for {source.name}")
    run("make", "all", "test")
    extra = ["--resume"] if a.resume else []
    run(sys.executable, ROOT / "tools/benchmark.py", "--out", out, *extra)
    for repeat in range(1, 4):
        trial = out / "faults" / f"trial-{repeat}"
        if not a.resume or not (trial / "faults.json").exists():
            run(sys.executable, ROOT / "tools/faults.py", "--out", trial)
    run(sys.executable, ROOT / "tools/report.py", out)
    run(sys.executable, ROOT / "tools/verify.py", out)
    print("Verified", out / "REPORT.md")


if __name__ == "__main__":
    main()
