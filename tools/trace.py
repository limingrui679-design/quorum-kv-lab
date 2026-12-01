"""Recreate the two workload slices from pinned, openly licensed Twitter cache traces."""
import argparse
import collections
import csv
import hashlib
import json
from pathlib import Path
import urllib.request

ROOT = Path(__file__).resolve().parents[1]
REVISION = "1c503676d6972d4394a360e09162149a6c00f516"
PINS = {
    12: "96083b7b3397364403f2da13d259b2f406c484452396be3d19a0db2725b533af",
    17: "4b182f0dc79ccdb7009f9ba3a5a23a1e5a79d32ccea6b78078287f4513e15832",
}
CHUNK = 1 << 20
LIMIT = 1500

def extract(number, cache):
    url = f"https://raw.githubusercontent.com/twitter/cache-trace/{REVISION}/samples/2020Mar/cluster{number:03}"
    path = cache / f"cluster{number:03}.prefix"
    if path.exists():
        data = path.read_bytes()
    else:
        req = urllib.request.Request(url + "?prefix=v1", headers={"Range": f"bytes=0-{CHUNK-1}"})
        with urllib.request.urlopen(req,timeout=60) as response:
            data = response.read(CHUNK)
        cache.mkdir(parents=True,exist_ok=True)
    if len(data) != CHUNK or hashlib.sha256(data).hexdigest() != PINS[number]:
        raise ValueError(f"source prefix for cluster {number} changed")
    if not path.exists():
        temp = path.with_suffix(".part")
        temp.write_bytes(data)
        temp.replace(path)
    counts = collections.Counter()
    rows = []
    for idx, row in enumerate(csv.reader(data[:data.rindex(b"\n")].decode().splitlines()),1):
        if len(row)!=7:
            raise ValueError(f"invalid source row {idx}")
        stamp, key, _, _, _, operation, _ = row
        counts[operation] += 1
        if operation not in {"get","gets","set","delete"}:
            continue
        # A hash retains key equality without republishing Twitter's namespace tokens.
        key = hashlib.sha256(key.encode()).hexdigest()[:24]
        mapped = {"get":"get","gets":"get","set":"put","delete":"delete"}[operation]
        rows.append((idx,int(stamp),mapped,key,f"v{idx}" if mapped=="put" else ""))
        if len(rows)==LIMIT:
            break
    if len(rows)!=LIMIT:
        raise ValueError("insufficient eligible source requests")
    frequency = collections.Counter(r[3] for r in rows)
    top = sum(v for _,v in frequency.most_common(max(1,(len(frequency)+99)//100)))
    return rows,{"cluster":number,"url":url,"prefix_bytes":CHUNK,"prefix_sha256":PINS[number],
                 "scanned_records":sum(counts.values()),"operations_scanned":dict(sorted(counts.items())),
                 "selected_requests":len(rows),"distinct_keys":len(frequency),"top_one_percent_key_share":top/len(rows),
                 "source_first_second":rows[0][1],"source_last_second":rows[-1][1]}

def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("--cache",type=Path,default=ROOT/".cache")
    p.add_argument("--out",type=Path,default=ROOT/"data")
    a=p.parse_args();a.out.mkdir(parents=True,exist_ok=True)
    sources=[]
    for n in PINS:
        rows,info=extract(n,a.cache)
        out=a.out/f"cluster{n:03}.csv"
        with out.open("w",newline="") as stream:
            writer=csv.writer(stream,lineterminator="\n");writer.writerow(["source_row","second","op","key","value"]);writer.writerows(rows)
        info["derived_sha256"]=hashlib.sha256(out.read_bytes()).hexdigest();sources.append(info)
    (a.out/"sources.json").write_text(json.dumps(sources,indent=2)+"\n")

if __name__=="__main__":
    main()
