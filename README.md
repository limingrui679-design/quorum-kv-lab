<h1 align="center">Quorum KV Lab</h1>

<p align="center"><a href="https://limingrui679-design.github.io/quorum-kv-lab/"><strong>Open the results explorer</strong></a> · <a href="comparisons/README.md">Reference comparison</a> · <a href=".github/workflows/verify.yml">Verification</a></p>

A three-process key-value store for studying a practical durability question. A client receives a successful write and the leader immediately exits. What does the newly elected leader return?

Each node has its own on-disk journal. The Go implementation handles randomized elections, one durable vote per term, matching log prefixes, majority replication, current-term commitment and replay after restart. Reads travel through the same log as writes. A repeated request ID returns its original result, including the value observed by an earlier read.

[Measured performance and fault timelines](results/REPORT.md) · [Experiment design](PROTOCOL.md) · [Client histories](results/histories/) · [Verification criteria](REVIEW.md)

On the write-heavy trace, waiting briefly to fill a batch was valuable at eight clients. Fixed batching completed **441 requests/s** with **23.0 ms p95** latency. Draining the queue immediately completed **189 requests/s** with **48.0 ms p95**. At 32 clients, the same two policies reached **755 and 770 requests/s** respectively, compared with **51 requests/s** for individual commits. On the read-heavy trace at 32 clients, fixed batching led at **771 versus 746 requests/s**. These are medians of three fresh clusters per setting from the early trace windows. The paired results and later windows are in the [full comparison](results/REPORT.md).

## What happens when two requests share an ID?

A leader now appends the first command for each request ID in a batch and resolves each caller from its durable receipt. A regression test submits six commands, including a repeated read after another write and a conflicting reuse of its ID. Three distinct commands reach the journal. Reopening the leader restores both the original read reply and the final written value.

A second test replays 128 operations from four public Twitter cache-trace slices. It injects 32 same-batch retries and checks all 160 replies against the committed receipts. The measured retry frequency is imposed by this test. Run `go test -race ./raft -run 'TestRetriesWithinABatchSurviveRestart|TestTraceBatchesWithInjectedRetries'`. [Trace provenance](data/NOTICE.md) · [Durable replay tests](raft/batch_retry_test.go)

The published timing histories retain their [registered Go source](results/go-source.zip). The audit verifies all eight files against the original [SHA-256 manifest](results/environment.json). New runs save the exact source they evaluated alongside their results.

A retry after a batch times out now waits for the first pending entry bearing its request ID. A newly elected leader rebuilds that lookup from its uncommitted suffix. Receipts become visible after majority commitment. The three-replica fault demo sends the same write twice to an isolated leader and checks that the second timeout adds zero log entries. Separate tests exercise conflicting payloads and a pending entry inherited from an earlier term. [Fault demo](tools/faults.py) · [Retry tests](raft/batch_retry_test.go)

## How to use it

Use Go 1.23 or newer and Python 3.10 or newer on macOS or Linux. The following command builds both executables and independently checks the committed benchmark files using Porcupine.

```sh
make verify
```

To see an acknowledged write survive the exit of its leader, run the fault experiment. It starts three child processes on available loopback ports and prints the observed results. Each member uses its own temporary journal. The client timeline and checker controls are saved in `runs/fault-demo`.

```sh
make demo
```

The complete experiment builds the code, compares the three commit policies, runs three fault trials, and produces a new report. Its plotting step uses Matplotlib. Passing `--check-source` retrieves the four registered byte ranges and compares the derived workloads with the copies in Git.

```sh
python3 -m venv .venv
. .venv/bin/activate
python -m pip install matplotlib
python tools/reproduce.py --check-source
```

## What is measured

The single-commit policy replicates one operation per entry. The fixed policy collects up to 16 operations with a 2 ms timer. The queue-adaptive policy immediately takes up to 32 requests already waiting. Each uses the same acknowledgement rule, the same storage engine and the same client driver. The comparison includes low load, where waiting to fill a batch adds latency, and high concurrency, where sharing a sync can pay off.

The workload keeps the access order, read/write mix and key reuse from two public Twitter traces. Local values, concurrency and clocks belong to the experiment. [Trace attribution and source](data/NOTICE.md)

![Measured throughput and p95 latency by workload and concurrent client count](results/performance.png)

## How recovery is checked

The failure driver kills the elected writer after an acknowledgement, isolates the next leader while a majority continues, and later restarts all three members. A second leader exit occurs with concurrent operations in flight. Each client operation has an invocation and a response time from the same monotonic clock. An independently implemented register model supplies Porcupine with the allowed sequential results. A second auditor parses all three durable journals and compares their committed prefixes. An intentionally stale post-restart read exercises the checker's rejection path. [Raft paper and project](https://raft.github.io/) · [Porcupine](https://github.com/anishathalye/porcupine)

The fixed-membership cluster models process crashes on one host. The implementation and reproduction tools were developed with Codex assistance. The code uses the MIT license. The derived Twitter workloads use CC BY 4.0.
