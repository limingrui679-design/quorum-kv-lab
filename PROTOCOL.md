# Quorum commit experiment

With three locally running processes, how does commit batching affect tail latency and throughput under two public cache workloads? All policies acknowledge a new command only after its entry reaches stable storage on at least two nodes and the leader applies it.

## Data and workload

Pin Twitter's March 2020 cache samples to commit `1c503676d6972d4394a360e09162149a6c00f516`. Use cluster 012 from the publisher's write-heavy group and cluster 017 from its low-miss group. Retain the first 1,500 get, gets, set or delete operations in source order from each cluster. Map gets to a register read and use deterministic version values for set. Preserve the operation mix and key repetitions. Report the original and retained counts and the truncated time window. The replay models a persistent register. TTLs, payload sizes and original timing do not enter its performance measurements.

## Design and controls

Run a fresh three-process cluster on loopback for each cell. All reads and writes go through the replicated log. Randomized elections and current-term commit rules are the same across policies. The batch worker waits for its current batch to commit or time out before dequeuing the next group. After a timeout, one later durable watermark can commit several entries. Each client's success still requires its applied receipt. Three policies differ in how they form a batch.

* Single commits one operation per log entry.
* Fixed collects up to 16 operations or waits up to 2 ms from the first request.
* Queue-adaptive drains requests already waiting, up to 32 per entry, without adding a coalescing timer.

Use 1, 8 and 32 concurrent clients, 3 independently ordered repeats, and the same two trace slices in every cell. Rotate the policy order by repeat. Warm up with separate keys before collecting measurements. Include successful applications and all client retries in elapsed time. Measure throughput, median and p95 end-to-end time, batch size, and leader disk syncs per operation. Publish the raw intervals, the host description and the deterministic ordering. Results represent one host with a shared filesystem.

## Temporal replication

Before timing any workload, add a temporal replication. Take the first 1,500
eligible complete records from the last MiB of each source file and repeat all
three policies at 32 clients three times. The first and last slices have distinct
time ranges. For every replay, prefill the 32 most frequent measured keys with
synthetic values through the normal API, then warm up with disjoint keys. Include
these operations in the correctness history and exclude them from measured time.
Source row numbers in the late slice count from its first full record.

## Correctness experiments

Use an independent per-key register specification with Porcupine to check completed operations, including all measured workloads. Audit real process exits after an acknowledgement, a minority unable to confirm a write, divergent uncommitted suffix repair, request retries and a restart of all three nodes. If a timed-out operation is allowed to commit, include its subsequent retry within the original invocation interval or distinctly label its outcome. A negative-control history injects a stale acknowledged read and must fail the same checker.

## Carrying the batching choice into a later workload

The late archive has a 32-client run for both traces under all three policies. For each trace, select a policy using only its early 32-client runs. Maximise median throughput across the three fresh clusters, breaking an exact tie on lower median p95, then policy name. Freeze that choice and evaluate it on the matching later window. Report the late measurements for every policy, the gap to the hindsight-best late throughput, and the latency difference. Recompute from individual run records. These two comparisons describe transfer across the observed windows, under the benchmark's closed-loop client load.
