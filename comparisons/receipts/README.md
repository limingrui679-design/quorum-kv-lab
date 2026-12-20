# When a committed request loses its reply

[Inspect all 864 disconnects](https://limingrui679-design.github.io/quorum-kv-lab/receipts.html) · [Trial summary](results/summary.csv) · [Workload selection](protocol.py) · [Relay](collect.py) · [Offline checker](verify.py)

A client sees an empty connection after a successful request. In the meantime, another writer changes the key. A retry must recover the first response without undoing that later write. Returning the latest value on an old read would violate the same contract.

## Results

Nine fresh, three-process loopback clusters ran three policies and three disjoint trace selections. Across **864 dropped replies**, the first command was a write in 279 cases, a delete in 144, a read hit in 228 and a read miss in 213. Each ID was repeated twice after leader replacement and twice after a full restart.

| Policy | Dropped | Identical replies recovered | Conflicting commands rejected | Extra entries in retry waves | New-ID differences | Logical commands |
|---|---:|---:|---:|---:|---:|---:|
| Single | 288 | 1,152 | 576 | 0 | 288 | 2,116 |
| Fixed | 288 | 1,152 | 576 | 0 | 288 | 2,116 |
| Queue-draining | 288 | 1,152 | 576 | 0 | 288 | 2,116 |
| Total | 864 | 3,456 | 1,728 | 0 | 864 | 6,348 |

The comparison is deliberately sensitive to stale effects. With a new ID, the same payload is a fresh operation. The 441 reads returned a changed response. The remaining 423 operations replaced or deleted the intervening value. This control shows why a retrying client needs to preserve request identity. The three policies share the same underlying 288 cases and the same state machine.

## Failure schedule

1. Within each 1,500-row [public workload slice](../../data/NOTICE.md), start at offsets 0, 500 and 1,000. At each offset take the first 24 distinct keys within the next 500 rows. Keep the first 20 mapped operations and inject deletes for the last four. Use clusters 012 and 017, early and late, for 96 targets per trial. Namespace keys by window and seed alternating reads and half the deletes with an older value.
2. A loopback HTTP relay passes each operation to an elected server. It consumes the successful upstream response and closes the downstream socket before sending any response bytes. The caller must observe a disconnect. Capture the confirmation and EOF separately. No application-level success reaches this client.
3. Kill the original leader after the loss wave. Wait for the remaining two nodes to agree on their term and committed log length. Read every key, write a replacement value, then issue two copies of each original command and one ID conflict using a pool of 12 workers. Wait for all members to agree again. Verify all replacement values. A reply to a duplicate read may legitimately differ from the current value.
4. Rejoin the old node, wait for convergence and stop all three processes. Save each journal. Restart in the same directories. Repeat the retry wave and the state checks. Finally perform the new-ID controls, read the resulting state and retain all three journals again.

## Why check more than the final keys?

* The [register checker](../../cmd/checkhistory/main.go) uses Porcupine. For a lost reply, the logical interval starts at the first call and ends at the first successful retry visible to the client. Each ID appears once. The additional attempts and rejected conflicts are checked separately against expected receipts. The nine histories passed. All nine negative controls with an impossible final read failed.
* The [independent WAL reader](../../tools/journal_audit.py) checks framing, CRC, durable votes, commit order and suffix replacement. The release verifier additionally reconstructs every ordered command including its payload, requires one occurrence per ID and compares all replica digests. The final file must preserve that replica's entire cold snapshot as a byte prefix. All 54 snapshots passed.
* [Mutation tests](test_verify.py) change the drop ordering, receipt, payload, membership, log index, retry count or restored journal. A matching final value alone cannot satisfy these checks.

The traces supply request keys and mapped operations. Networking, forced exits, values, overwrites and the delete controls are local experiments. The fault point follows a successful upstream reply. An ambiguous failure before commitment, receipt expiration, external network latency and other fault schedules require separate tests.

## Separating the intended cut from an upstream failure

A node connection can fail before the relay has received a response. During a macOS CI run an upstream reset produced a second error when the harness tried to unpack an empty observation. The collector now isolates each operation on its own upstream connection, preserves the original exception and closes both sockets on failure. A deterministic test injects a reset and an unsuccessful server reply. Neither can qualify as a successful cut. The published timings come from the original nine completed trials, which each have all three timestamps and a successful upstream reply for every drop.

## Reproduce

Use Go 1.23+ and Python 3.10+ from the repository root. The input traces are included. No external service is contacted by the test. Go may download its pinned dependency during the build.

~~~sh
make verify
python3 -m comparisons.receipts.collect runs/receipt-trials
python3 -m comparisons.receipts.verify runs/receipt-trials --write
python3 -m comparisons.receipts.verify runs/receipt-trials
~~~

Choose a new directory for each collection. A fresh run has different times, leaders and journal bytes. The writer records its own hashes and CSV only after all trials pass. Run both collection and verification with `--smoke` for the queue-draining offset-zero case. CI runs this case with race instrumentation on Linux and macOS. The release's [hash manifest](results/hashes.json) pins 63 compressed recordings and the four trace files. The [explorer generator](view.py) verifies every displayed record against the checked attempts.

The cache traces are derived from Yang, Yue and Rashmi's [Twitter cache samples](https://github.com/twitter/cache-trace/tree/1c503676d6972d4394a360e09162149a6c00f516/samples/2020Mar), CC BY 4.0. The same licence applies to the derived workload data. See [attribution and transformations](../../data/NOTICE.md).
