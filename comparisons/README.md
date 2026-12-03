# Reference comparison

The [cross-batch retry trial](retry-recovery/faults.json) recorded zero additional log entries on the second isolated request. Porcupine accepted [372 logical operations](retry-recovery/fault-history.jsonl.gz) and rejected the [stale-read control](retry-recovery/negative-control.jsonl.gz). All three restarted replicas had the same committed-prefix and state digests.

A Porcupine register specification evaluates the same invocation/response histories emitted by the three Go nodes. The comparison also tests whether the checker accepts a legal concurrent read and rejects a stale read that follows an acknowledged write.

[Measured comparison](results.csv) · [Implementation](benchmark.py)

## Result

All 72 archived benchmark histories (112,032 recorded operations, including workload checks) and all three fault histories (1,116 operations) pass. All three deliberately corrupted copies are rejected. A read that overlaps a write may legally observe the prior value.

The added controls distinguish real-time precedence from wall-clock completion order. The application’s independent journal check provides an additional view of durable state after recovery.

## Reproduce

Go 1.26 or later is suitable for the helper; Porcupine v1.3.1 is locked by go.mod. Only a Go installation and Python’s standard library are needed.

From the repository root, run `python -m comparisons.check`. The command recomputes every row of the public comparison.

[Upstream project](https://github.com/anishathalye/porcupine) · [Upstream source snapshot inspected](https://github.com/anishathalye/porcupine/tree/97cd067defd99df172053ba7f4ca5bbae57fe446)
