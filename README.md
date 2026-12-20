# Quorum KV Lab

**[Live Demo · Failure lab](https://quorum-kv.limingrui2.chatgpt.site/#lab)**  ·  [Source](product/public/)  ·  [Architecture & walkthrough](product/README.md)  ·  [Test runs](https://github.com/limingrui679-design/quorum-kv-lab/actions/workflows/product.yml)

Step through a replicated write during a partition. Inspect the journal, acknowledgement and recovery on each node.

<details>
<summary>Preview on desktop and mobile</summary>

[![Quorum KV Lab · Failure lab on desktop](product/screens/desktop.png)](https://quorum-kv.limingrui2.chatgpt.site/#lab)

[Mobile view](product/screens/mobile.png) · [Reproduce these results](product/README.md#verification)

</details>

A three-process Go key-value store lets you follow a write from the client into replicated journals. Compare three batching policies on public cache traces, then replay the cluster through leader exits, a partition and a restart.

**A committed write loses its reply. Is it safe to retry?** A loopback relay cut 864 confirmed responses. After leader replacement and a full restart, 3,456 same-ID retries returned the original result without adding log entries. In the new-ID control, 423 writes or deletes displaced a newer value and 441 reads returned a different response. [Replay a specific request](https://limingrui679-design.github.io/quorum-kv-lab/receipts.html) · [Inspect 54 journal snapshots and the controls](comparisons/receipts/)

**Can a lagging replica catch up?** A byte budget now keeps complete log entries together while splitting large transfers. All 6,000 commands across four public cache slices retained their receipts after the receiver restarted. A separate large-value fixture that previously stalled recovered all 384 receipts in 12 requests. [Compare payload sizes and replay both checks](comparisons/CATCHUP.md)

**Which state survives a partial write?** The [restart experiment](comparisons/RESTARTS.md) checks every frame in nine archived replica logs. Across 1,146 on-disk reopens, the recovered votes, log suffixes, committed values and client replies matched a separate Python reconstruction. The decoder also checks 251,012 possible byte cuts in memory.

[**Explore throughput and replay the faults**](https://limingrui679-design.github.io/quorum-kv-lab/) · [Project guide](PROJECT_GUIDE.md) · [Replication implementation](raft/)

![Commit throughput and tail latency across client concurrency levels on the Twitter trace replay](results/performance.png)

At eight concurrent clients on the early write-heavy trace, fixed batching reached **441 requests/s**, versus **189 requests/s** for queue-draining batching. At 32 clients, the better choice depended on the workload. Using only the early slice to select a policy yielded **759 requests/s** with queue-draining batching on the later cluster-012 slice and **764 requests/s** with fixed batching on cluster 017. Both choices retained first place across these two trace pairs. [Experiment and repetitions](results/REPORT.md) · [Paired comparison](comparisons/window_transfer.py)

**[How much retry history should a server keep?](https://quorum-kv.limingrui2.chatgpt.site/?view=lab&limit=320&pick=1#lab)** · [Replication](product/decisions/README.md)

At restart, a hypothetical 320-entry FIFO cache would still hold 288 of the 864 withheld responses. Move the limit to 384, then inspect the oldest request in a recorded trial.

## Select a policy for a latency deadline

At 32 clients on cluster 012, selecting on 50 ms picked queue-draining batches in the early trace; the later trace sustained **743.3** deadline-qualified requests/s. Tightening that budget to 25 ms picked fixed batching and yielded **8.0** requests/s. The replay inspects measured client call/end timestamps and excludes warm-up. Each rate is the median of three fresh clusters. These are local process measurements on replayed public cache requests. [Compare on-time completions](https://limingrui679-design.github.io/quorum-kv-lab/#follow-up) · [Inspect the selection rule](comparisons/deadline_transfer.py)

## How to use it

Run `make verify` to build the executables and check the archived histories, or `make demo` to watch an acknowledged write survive a leader exit. Requires Go 1.23+ and Python 3.10+ on macOS or Linux. [Full reproduction](PROJECT_GUIDE.md#how-to-use-it)

<a id="what-happens-when-two-requests-share-an-id"></a>[Duplicate request IDs](PROJECT_GUIDE.md#what-happens-when-two-requests-share-an-id) · <a id="what-is-measured"></a>[Batching policies](PROJECT_GUIDE.md#what-is-measured) · <a id="how-recovery-is-checked"></a>[Recovery checks](PROJECT_GUIDE.md#how-recovery-is-checked)
