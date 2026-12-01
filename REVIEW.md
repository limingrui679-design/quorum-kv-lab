# Release checks

The maintainer's engineering review has ten reproducible checks. Each carries ten points.

| Check | Acceptance evidence |
|---|---|
| Actual workload | Two immutable public cache files, four independently hashed byte ranges, original operation names, time windows and key frequencies. [Source records](data/sources.json) |
| Replication safety | Up-to-date vote, durable term/vote, majority of current-term entries, backtracking over conflicting suffixes, committed prefix preservation. [Protocol tests](raft/protocol_test.go) |
| Disk durability | Length and CRC framed journal, file sync before response, directory sync, exclusive writer, replay of torn tails and rejection of corrupt complete frames. [Recovery tests](raft/wal_test.go) |
| Strict client semantics | Reads and writes are quorum-committed log commands. Durable per-request receipts reconstruct the result of retries, including earlier reads. [Client and batch implementation](raft/node.go) |
| Independent histories | Porcupine checks every full workload run and concurrent failure history. The explicit stale read must be rejected. [Register model](cmd/checkhistory/main.go) |
| Fault recovery | Terminate the acknowledged writer, isolate the replacement, overwrite its uncommitted branch, retry commands and restart the cluster on disk. Compare all three journals independently. [Failure experiment](tools/faults.py) |
| Fair baselines | Single, fixed-size-with-timeout and queue-adaptive commits use the same durability path and hardware. Two trace windows, rotated order, three repeats and three loads form the registered design. [Protocol](PROTOCOL.md) |
| Performance evidence | Release per-request invocation and response times, leader sync counts, batch sizes, throughput and tail latency. [Measured runs](results/REPORT.md) |
| Independent recalculation | Check all trace cohorts and recompute percentiles, throughput and paired ratios. Decode the public journal snapshots and compare the committed prefixes and final register states. [Audit](tools/verify.py) |
| Reproduction | Go race detector, Linux and macOS cluster jobs, stale-history controls and clean-checkout verification. [Build and verification](.github/workflows/verify.yml) |
