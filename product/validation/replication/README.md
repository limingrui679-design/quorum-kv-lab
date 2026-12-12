# A read budget for observing overwritten versions

**When does probe timing matter?** Across six slices with native keys, the two schedules each exposed 144 of 928 single-write omissions. Under a controlled 32-key collision mapping, reading throughout the run exposed 273 omissions versus 241 at the end. Five paired slices improved and one tied. The difference was 32 additional version witnesses for exactly the same requests.

### Recorded comparison

The [cluster 012 workloads](https://github.com/limingrui679-design/quorum-kv-lab/tree/ee934ecc472a8c6f1093a11e6d1de6daf2eeba40/data) are derived from Juncheng Yang, Yao Yue and K. V. Rashmi’s [Twitter cache traces](https://github.com/twitter/cache-trace/tree/1c503676d6972d4394a360e09162149a6c00f516/samples/2020Mar). The [CC BY 4.0 licence](https://creativecommons.org/licenses/by/4.0/) applies to the derived workload. The project maps operations to persistent registers with rehashed keys and unique fixture values. This study takes 192 requests at zero-based offsets 0, 600 and 1,200 in each of the early and late windows. It retains each key or remaps its low five bits to one of 32 slots. The latter deliberately forces overwrites. Trace arrival times are discarded.

Each of 36 independent runs starts three real loopback Go processes with the fixed policy and empty storage. In each 24-operation batch, the first operation for each key runs in wave one, the second in wave two and so on, with up to eight clients. Each probe group reads three distinct just-written keys ranked by a seeded SHA-256 permutation. Execute each group immediately after its batch, replay the same groups in order at the end, or omit all probes. The arms rotate within triplets. The archive retains 7,488 completed requests, including 576 probes, from a single machine. Times span the first call to the last completion and include dispatch barriers. Startup is excluded. Timing is descriptive.

### Checks and interpretation

Porcupine accepted all intact histories during recording. The offline check reconstructs commands from both SHA-256-pinned CSVs, verifies IDs, client ranges and interval separation, and checks every read against a sequential register. Per-key non-overlap makes the order unique. It then removes each write separately, with every returned value held fixed, and tests whether the remaining history is legal. A second calculation counts distinct returned write tokens. With unique versions these two sets must agree. A later overwrite can leave an earlier unobserved version invisible to both procedures.

An omitted history entry is an offline perturbation. These measurements say how much a checker could observe under each schedule. They cannot establish the probability of a replica losing a write or the cost of monitoring in production. The six slices come from a single workload.

### Reproduce

From the QuorumKV repository root, Python 3.10+ needs only the standard library. The first command validates the archive digest and recomputes every published statistic. To record a fresh experiment in a temporary directory, use Go 1.24 and the three remaining commands. A new recording has different timestamps, so its results file will also change.

```sh
python3 -B product/validation/replication/experiment.py --root . --check
tmp=$(mktemp -d)
go build -o "$tmp/kvnode" ./cmd/kvnode && go build -o "$tmp/checkhistory" ./cmd/checkhistory
cp product/validation/replication/experiment.py "$tmp/" && python3 -B "$tmp/experiment.py" --root . --bin "$tmp" --record
```

The compressed JSON stores each scenario and request ID with call and completion offsets in nanoseconds, worker ID, attempt count, found flag and returned token. Scenario keys encode filename, slice offset, slot count (zero for native keys) and probe schedule.
