# Local quorum execution archive

The public/ directory holds the runtime module and its data. This archive covers eight recorded choices on the local Go store. The browser never starts a process or sends a write to a database.

## Browser API

```js
import {loadQuorum,selectTrace,inspectStep,rates,deadline} from './quorum.js'
const data=await loadQuorum()
const trace=selectTrace(data,'partition','cart:42')
const event=inspectStep(trace,4)
const qualified=deadline(data,12,50)
const earlyEight=rates(data,12,'early',8,50)
```

A loader callback can be supplied to loadQuorum for tests. It accepts `traces`, `bench` or `source` and returns parsed JSON. Data includes traces, runs, bench, deadlines and source. The original bench.events series belongs to the earlier benchmark archive. Use traces for interactive fault choices.

- Scenarios are `leader_exit` after acknowledgement, `partition` before acknowledgement, `restart` of all members after acknowledgement and `follower_exit` before a write. Each has keys `cart:42` (1, 2, 3) and `order:17` (queued, paid, shipped). Both are illustrative local values. The choice is finite. A custom payload or new fault order needs a separate capture.
- A trace has id, scenario, key, initial, value, newer, initialLeader, target, events and checks. Node IDs are 0, 1 and 2. For an all-member restart, target identifies the original leader. Each event has kind, label, ms, leader, acknowledged, request, reply and nodes. The acknowledged flag follows the target write only. The submitted step shows the pending client choice before the operation runs. All times are elapsed monotonic milliseconds from process setup, including observation overhead.
- Each node has id, role, up, isolated, term, commit, last, value, journal, wal, prefix and state. Commit is the durable local watermark. Last is the tail including uncommitted entries. Offline values are independent journal reconstructions, not network reads. Journal entries have index, term, committed and commands. Empty command arrays correspond to leader term entries. An isolated leader may still report its old role even after the majority elects a successor. The event leader is the highest-term connected leader, or null.
- InspectStep adds online, connected, quorum, replicated, committed, converged and changeMs. Quorum means at least two connected processes are up. A leader may still need election. Replicated counts local journals containing the target request ID. Committed counts nodes that have advanced their own watermark through that entry. These counts include readable offline journals. Converged compares committed prefixes only.
- Recovery reads verify the target value. A newer write follows. An identical duplicate reuses its receipt, an old read returns its original value and a conflicting reuse of the write ID returns an error. A fresh read finally confirms the newer value. Partition cases also show the lower-term suffix, a retry adding no extra entry, the majority reading the original value and the subsequent replacement of the uncommitted suffix.
- Deadline queries cover 32-client early and later cluster 012 and 017 samples. `deadline(data,12,ms)` returns the same fields as the published deadline table, including early, late, selected, early_ties, late_best and regret. `rates(data,12,'early',8,ms)` returns median qualified requests per second for single, fixed and adaptive. Early slices cover 1, 8 and 32 clients. Later slices cover 32. A histogram stores each latency rounded up to whole milliseconds, preserving exact inclusion for any whole-ms budget between 0 and 60,000.
- The 72 throughput repetitions use the original archived Go source and Apple M4 host described in quorum-source.json. The browser branches are separate new local executions of the pinned revision. Their elapsed times cannot be used as throughput benchmarks.

## Reproduction

Run `node test.mjs` with Node 22+. The tests require no network, Go installation or live cluster. They independently parse each journal's CRC-protected frames, recompute the committed state and prefix digests, check successive watermarks and verify each short history against a register with exhaustive real-time order constraints. The stale controls must fail. The tests also compare every original deadline and throughput row with the browser calculations.

The checks/ directory preserves raw unique journal bytes keyed by SHA-256, per-branch snapshots, client intervals, modified stale controls, Porcupine results and the hashes of all benchmark histories. Snapshot collection reads members sequentially. Each responding member must agree with its complete parsed journal on term, tail and commit. No claim is made that all three statuses were read atomically.

For a fresh local capture use the pinned checkout under `.inputs/` with Go 1.23+ and Python 3.10+. Run `sh compile.sh`, `python3 -B capture.py`, `python3 -B benchmarks.py`, and `node test.mjs`. Compilation uses a local Go installation or GOROOT override, writes executables into .build/ and leaves the source checkout untouched. The original capture used Go 1.26.12 and Porcupine 1.3.1. Re-capture changes elections, monotonic times and journal hashes. Benchmarks are recomputed from archived histories, excluding warm-up, without rerunning throughput tests. The capture script and its temporary loopback processes use only their own directories.
