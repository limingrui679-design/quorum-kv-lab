# Natural overwrites, 24 probes and a leader exit

The same extra reads saw more versions in five of six original cluster 007 slices. Two hundred and fifty-nine writes included 138 native overwrites. Periodic probes exposed 123 single-write omissions versus 113 at the end. With a separate 007 write stream, the difference shrank to three of 1,152. In cluster 015, 1,149 of 1,152 requests were writes but only four overwrote a prior value. Both schedules exposed 146 omissions. The results separate how often a workload writes from how often it revisits a key.

| Six paired slices | Existing reads alone | End reads | Periodic reads | Extra witnesses per slice |
|---|---:|---:|---:|---|
| 015 original | 2 | 146 | 146 | 0, 0, 0, 0, 0, 0 |
| 007 original | 9 | 113 | 123 | 0, 2, 4, 2, 1, 1 |
| 007 writes | 0 | 141 | 144 | 1, 0, 0, 1, 0, 1 |

### Source and sampling

Juncheng Yang, Yao Yue and K. V. Rashmi released the [anonymised Twitter cache traces](https://github.com/twitter/cache-trace/tree/1c503676d6972d4394a360e09162149a6c00f516/samples/2020Mar) under [CC BY 4.0](https://creativecommons.org/licenses/by/4.0/). The same licence applies to the derived table. A separate first 256 KiB screen of operation frequencies and repeated keys suggested 015 for write volume and 007 for high native overwrite share. The replay uses the next three 256 KiB segments of each source, starting at bytes 262144, 524288 and 786432. All six ranges have pinned SHA-256 hashes.

Discard both boundary lines of each range, take the first 384 complete requests, and split into two consecutive 192-request slices. A separate 007 sample keeps writes 385–768 per range with no overlapping source rows. That selection deliberately removes reads. It provides a write-heavy stream with frequent original overwrites. Only the first two panels preserve the original operation mix. The derived CSV records panel, byte offset, row index within the selected range, anonymised key and operation. Hashing the source keys again preserves equality with an explicit collision check. Persistent registers, unique fixture values and untimed dispatch replace cache TTLs, values and arrival times.

### System experiment

Seventy-two fresh clusters each used three local Go nodes, the fixed policy and at most eight client threads. Each pair replayed identical requests in 24-request batches, serialising each key in file order. Three probes targeted distinct keys after each batch. The seeded order favoured just-written keys, then previously written keys, then other observed keys. The end arm issued exactly the same 24 requests after the workload. Each comparison ran with and without a leader exit. The six-slice counts above describe one condition, since failover yielded the same per-slice counts. The repeats do not double the independent sample.

After 96 completed requests in each of 36 runs we stopped the actual elected process, waited for a different leader in a higher term and resumed on the surviving majority. Median time from initiating the stop to detecting the replacement was 558.46 ms. This controlled interruption is between completed waves. It leaves in-flight failure behaviour untested.

Porcupine accepted every intact history during collection. The [independent replay](../replication/README.md) checks register order and removes each write individually offline. The observed read tokens must identify exactly the same omitted versions. These perturbations measure audit sensitivity. Six adjacent pairs per stream offer limited generalisation to other workloads.

### Verify or repeat

From the quorum-kv-lab repository root, the first command needs Python 3.10+ only. The optional second check downloads and verifies six public ranges. To perform a fresh recording, build Go binaries (tested with Go 1.24) and give a new destination. Wall times and election details vary between runs.

```sh
python3 -B product/validation/extension/experiment.py --root . --check
tmp=$(mktemp -d)
python3 -B product/validation/extension/experiment.py --root . --cache "$tmp" --check
go build -o "$tmp/kvnode" ./cmd/kvnode && go build -o "$tmp/checkhistory" ./cmd/checkhistory
python3 -B product/validation/extension/experiment.py --root . --bin "$tmp" --record "$tmp/new.json.gz"
```

The compressed JSON records all 15,552 calls. Each key gives panel, offset, half, exit flag and periodic flag. For every request, the timed fields are call and completion nanoseconds from the experiment origin, followed by worker, attempts, found and returned token. The election tuple records leaders, terms and stop/detection times. Published details include the per-schedule readback p50 and p95 plus median elapsed time with and without the exit.
