"""Preserve published experiment rows and compute exact millisecond deadline histograms."""

import gzip
import hashlib
import json
import shutil
import statistics
import sys
import zipfile
from collections import Counter
from pathlib import Path
from statistics import median

HERE = Path(__file__).resolve().parent
OUT = HERE / "public"
ROOT = HERE / ".inputs" / "quorum-kv-lab"
sys.path.insert(0, str(ROOT))
sys.dont_write_bytecode = True
from comparisons.deadline_transfer import study

PIN = "c0ae26c1a89df81a8c9e8695017550ac196d4b86"
sha = lambda p: hashlib.sha256(p.read_bytes()).hexdigest()


def main():
    env = json.loads((ROOT / "results/environment.json").read_text())
    with zipfile.ZipFile(ROOT / "results/go-source.zip") as z:
        for name, digest in env["go_source_sha256"].items():
            assert hashlib.sha256(z.read(name)).hexdigest() == digest
    deadlines = study()
    assert deadlines == json.loads((ROOT / "showcase/deadlines.json").read_text())
    bench = json.loads((ROOT / "showcase/bench.json").read_text())
    files = list(sorted((ROOT / "results/cells").glob("*.json")))
    assert len(files) == 72
    cells = []
    runs = []
    hashes = {}
    for src in files:
        c = json.loads(src.read_text())
        cells.append(c)
        hist = ROOT / "results/histories" / (src.stem + ".jsonl.gz")
        quantized = Counter()
        records = set()
        with gzip.open(hist, "rt") as f:
            for line in f:
                row = json.loads(line)
                if row["phase"] != "measure":
                    continue
                assert row["id"] not in records and row["end"] >= row["call"]
                records.add(row["id"])
                quantized[(row["end"] - row["call"] + 999999) // 1000000] += 1
        assert len(records) == c["requests"]
        assert abs(len(records) * 1e9 / c["elapsed_ns"] - c["throughput"]) < 1e-8
        hashes[src.stem] = sha(hist)
        runs.append(
            dict(
                cluster=c["cluster"],
                window=c["window"],
                clients=c["clients"],
                policy=c["policy"],
                repeat=c["repeat"],
                elapsed=c["elapsed_ns"],
                requests=len(records),
                histogram=sorted(quantized.items()),
            )
        )
    for sample, policies in bench["scenarios"].items():
        cid, window, clients = sample.split("/")
        for entry in policies:
            source = [
                c
                for c in cells
                if c["cluster"] == int(cid)
                and c["window"] == window
                and c["clients"] == int(clients)
                and c["policy"] == entry["policy"]
            ]
            assert len(source) == 3
            throughputs = [c["throughput"] for c in source]
            assert all(
                abs(expected - observed) < 1e-9
                for expected, observed in [
                    (median(throughputs), entry["throughput"]),
                    (min(throughputs), entry["low"]),
                    (max(throughputs), entry["high"]),
                    (median(c["p95_ms"] for c in source), entry["p95"]),
                ]
            )
    (OUT / "quorum-bench.json").write_text(
        json.dumps(dict(bench=bench, deadlines=deadlines, runs=runs), separators=(",", ":"))
        + "\n"
    )
    (HERE / "checks" / "source-histories.json").write_text(json.dumps(hashes, indent=2) + "\n")
    shutil.copyfile(ROOT / "LICENSE", OUT / "quorum-license.txt")
    (OUT / "quorum-notice.txt").write_text(
        (ROOT / "data/NOTICE.md").read_text()
        + "\nBrowser edition modifications\n\nOnly aggregate request timing histograms and experiment summaries are included here. Each measured latency rounds up to whole milliseconds before aggregation. The finite fault branches use new local example values unrelated to the Twitter samples.\n"
    )
    source = dict(
        repository="https://github.com/limingrui679-design/quorum-kv-lab/tree/" + PIN,
        traceHost="Apple silicon, macOS arm64",
        traceGo="Go 1.26.12",
        traceRevision=PIN,
        traceProtocol="Three loopback Go processes with separate durable journals, adaptive batching and two logical processors per node. Values are local fixtures. Measurements use monotonic elapsed milliseconds. Each offline state is reconstructed from the remaining on-disk journal.",
        traceLimits="Finite recorded branches. Each snapshot samples responding members sequentially. The independent register check covers unique logical operations and their invocation intervals. Retries and conflicting IDs are checked separately. No live cluster is exposed.",
        benchmarkHost=env["processor"],
        benchmarkPlatform=env["platform"],
        benchmarkGo=env["go"],
        benchmark=env,
        benchmarkSource="https://github.com/limingrui679-design/quorum-kv-lab/blob/"
        + PIN
        + "/results/REPORT.md",
        attribution="Juncheng Yang, Yao Yue and K. V. Rashmi. Twitter cache samples, March 2020. CC BY 4.0.",
        traces="https://github.com/twitter/cache-trace/tree/1c503676d6972d4394a360e09162149a6c00f516/samples/2020Mar",
        benchmarkProtocol="Closed-loop clients on a single Apple M4 host. Results use the earlier archived Go implementation. Three fresh clusters per setting, 72 runs total. Exclude warm-up. Each cell reports the median qualified completions per elapsed second. Only the 32-client setting includes both early and late samples.",
        runs=len(runs),
        measured=sum(c["requests"] for c in runs),
        testRunner="Porcupine v1.3.1",
        archiveSourceSha256=sha(ROOT / "results/go-source.zip"),
        nodeBinarySha256=sha(HERE / ".build" / "kvnode"),
        traceSha256=sha(OUT / "quorum-traces.json"),
        benchmarkSha256=sha(OUT / "quorum-bench.json"),
    )
    (OUT / "quorum-source.json").write_text(json.dumps(source, indent=2) + "\n")
    print(
        "Validated",
        len(runs),
        "runs",
        source["measured"],
        "measured requests",
        len(deadlines),
        "published deadlines",
    )


if __name__ == "__main__":
    main()
