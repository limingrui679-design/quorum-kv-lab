"""Recreate four workload slices from two pinned, openly licensed Twitter cache traces."""

import argparse
import collections
import csv
import hashlib
import json
import re
import tempfile
import urllib.request
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
REVISION = "1c503676d6972d4394a360e09162149a6c00f516"
PINS = {
    12: "96083b7b3397364403f2da13d259b2f406c484452396be3d19a0db2725b533af",
    17: "4b182f0dc79ccdb7009f9ba3a5a23a1e5a79d32ccea6b78078287f4513e15832",
}
CHUNK = 1 << 20
LIMIT = 1500
FULL_BYTES = {12: 66_489_984, 17: 37_468_997}
LATE_PINS = {
    12: "4ec0aea6d108ca7d73c1274e31bddb08df2092d5d058367f27117beebdf5bd40",
    17: "81e86f11506a4f98dd3b58dba91e3fa624770c00e0061d689e8b19d735e77494",
}


def download_slice(url, start, source_size):
    """Continue a short HTTP range response from the first missing byte."""
    complete = bytearray()
    last = start + CHUNK - 1
    failures = 0
    while len(complete) < CHUNK:
        first = start + len(complete)
        end = min(last, first + (256 << 10) - 1)
        request = urllib.request.Request(
            f"{url}?range={first}-{end}&attempt={failures}",
            headers={"Range": f"bytes={first}-{end}", "Accept-Encoding": "identity"},
        )
        try:
            with urllib.request.urlopen(request, timeout=30) as response:
                interval = re.fullmatch(
                    r"bytes (\d+)-(\d+)/(\d+)",
                    response.headers.get("Content-Range", ""),
                )
                if (
                    response.status != 206
                    or interval is None
                    or tuple(map(int, interval.groups())) != (first, end, source_size)
                ):
                    raise OSError("publisher did not serve the requested interval")
                piece = response.read(end - first + 1)
            if not piece:
                raise OSError("empty range response")
            complete.extend(piece)
            failures = 0
        except OSError as exc:
            failures += 1
            if failures == 4:
                raise OSError(
                    f"could not read byte {first} from the pinned source"
                ) from exc
    return bytes(complete)


def extract(number, cache, late=False):
    url = f"https://raw.githubusercontent.com/twitter/cache-trace/{REVISION}/samples/2020Mar/cluster{number:03}"
    target = LATE_PINS[number] if late else PINS[number]
    offset = FULL_BYTES[number] - CHUNK if late else 0
    path = cache / f"cluster{number:03}.{'suffix' if late else 'prefix'}"
    data = path.read_bytes() if path.is_file() else b""
    if len(data) != CHUNK or hashlib.sha256(data).hexdigest() != target:
        data = download_slice(url, offset, FULL_BYTES[number])
        if hashlib.sha256(data).hexdigest() != target:
            raise ValueError(f"source slice for cluster {number} changed")
        cache.mkdir(parents=True, exist_ok=True)
        with tempfile.NamedTemporaryFile(dir=cache, delete=False) as written:
            written.write(data)
        Path(written.name).replace(path)
    counts = collections.Counter()
    rows = []
    begin = data.index(b"\n") + 1 if late else 0
    for idx, row in enumerate(
        csv.reader(data[begin : data.rindex(b"\n")].decode().splitlines()), 1
    ):
        if len(row) != 7:
            raise ValueError(f"invalid source row {idx}")
        stamp, key, _, _, _, operation, _ = row
        counts[operation] += 1
        if operation not in {"get", "gets", "set", "delete"}:
            continue
        # A hash retains key equality without republishing Twitter's namespace tokens.
        key = hashlib.sha256(key.encode()).hexdigest()[:24]
        mapped = {"get": "get", "gets": "get", "set": "put", "delete": "delete"}[
            operation
        ]
        rows.append(
            (idx, int(stamp), mapped, key, f"v{idx}" if mapped == "put" else "")
        )
        if len(rows) == LIMIT:
            break
    if len(rows) != LIMIT:
        raise ValueError("insufficient eligible source requests")
    frequency = collections.Counter(r[3] for r in rows)
    top = sum(v for _, v in frequency.most_common(max(1, (len(frequency) + 99) // 100)))
    return rows, {
        "cluster": number,
        "window": "late" if late else "early",
        "url": url,
        "offset_bytes": offset,
        "range_bytes": CHUNK,
        "range_sha256": target,
        "scanned_records": sum(counts.values()),
        "operations_scanned": dict(sorted(counts.items())),
        "selected_requests": len(rows),
        "distinct_keys": len(frequency),
        "top_one_percent_key_share": top / len(rows),
        "source_first_second": rows[0][1],
        "source_last_second": rows[-1][1],
    }


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--cache", type=Path, default=ROOT / ".cache")
    p.add_argument("--out", type=Path, default=ROOT / "data")
    a = p.parse_args()
    a.out.mkdir(parents=True, exist_ok=True)
    sources = []
    for n, late in [(n, w) for n in PINS for w in (False, True)]:
        rows, info = extract(n, a.cache, late)
        out = a.out / f"cluster{n:03}{'-late' if late else ''}.csv"
        with out.open("w", newline="") as stream:
            writer = csv.writer(stream, lineterminator="\n")
            writer.writerow(["source_row", "second", "op", "key", "value"])
            writer.writerows(rows)
        info["derived_sha256"] = hashlib.sha256(out.read_bytes()).hexdigest()
        sources.append(info)
    (a.out / "sources.json").write_text(json.dumps(sources, indent=2) + "\n")


if __name__ == "__main__":
    main()
