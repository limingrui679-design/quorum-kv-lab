"""Generate the public comparison module directly from the verified results."""

import argparse
import json
from pathlib import Path

HERE = Path(__file__).resolve().parent


def build(data):
    core = {k: v for k, v in data.items() if k not in ("details", "rows")}
    d = data["details"]
    views = []

    def add(title, caption, rows=None, metric=None, unit=None, digits=None):
        active = rows if rows is not None else data["rows"]
        if len({r[0] for r in active}) != len(active) or len(active) < 2:
            raise ValueError(title)
        for r in active:
            if len(r) == 4 and not r[3][0] <= r[1] <= r[3][1]:
                raise ValueError(r)
        views.append(
            {
                "name": title,
                "note": caption,
                "rows": active,
                "metric": metric or data["metric"],
                "unit": data["unit"] if unit is None else unit,
                "digits": data["digits"] if digits is None else digits,
            }
        )

    tag, teaser, button = (
        "72 cluster runs",
        "Periodic reads caught ten more omitted writes on a trace with natural key reuse.",
        "Inspect traces",
    )
    add(
        "Omissions detected",
        "Compare end and periodic reads in the same trace. Offline deletion tests count missing writes that a real recorded read would expose.",
    )
    for j, kind in enumerate(["Stable leader", "Leader exit"]):
        for at, pct in enumerate(["Median", "95th percentile"]):
            vals = []
            for panel in d["panels"]:
                for method in ["end", "periodic"]:
                    v = panel[method][j]
                    vals.append(
                        [
                            panel["trace"] + " · " + method,
                            v["probe_p50_p95_ms"][at],
                            f"{v['witnesses']}/{v['writes']} log omissions detectable with {v['overwrites']} overwrites",
                        ]
                    )
            add(
                kind + " · " + pct,
                "Timings come from the local three-node runs. A quorum check identifies omissions by replaying the observed versions.",
                vals,
                pct + " probe latency (ms)",
                " ms",
                2,
            )
    core.update(
        {
            "key": "quorum",
            "tag": tag,
            "teaser": teaser,
            "action": button,
            "filter": "Measure",
            "code": "https://github.com/limingrui679-design/quorum-kv-lab/tree/main/product/validation/extension",
            "views": views,
        }
    )
    return core


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--check", action="store_true")
    parser.add_argument(
        "--public", type=Path, default=(HERE / "../../public").resolve()
    )
    a = parser.parse_args()
    src = HERE / "results.json"
    module = build(json.loads(src.read_text(encoding="utf-8")))
    text = (
        "// Generated from product/validation/extension/results.json by views.py.\nexport default "
        + json.dumps(module, ensure_ascii=False, indent=2, allow_nan=False)
        + ";\n"
    )
    js = a.public / "extension.js"
    raw = a.public / "extension.json"
    if a.check:
        if (
            js.read_text(encoding="utf-8") != text
            or raw.read_bytes() != src.read_bytes()
        ):
            raise SystemExit("The public views or the machine-readable results changed")
    else:
        js.write_text(text, encoding="utf-8")
        raw.write_bytes(src.read_bytes())
    print(
        len(module["views"]),
        "public views checked" if a.check else "public views generated",
    )


if __name__ == "__main__":
    main()
