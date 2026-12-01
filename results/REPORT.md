# Replication and commit batching

Each workload ran on three local replica processes under every policy. The tables show medians across three fresh clusters per setting. Brackets show the range of the three repetitions. Closed-loop clients submit their next request after the preceding reply. The throughput denominator spans the first invocation to the last reply, including client scheduling and transport.

| Cluster and window | Clients | Policy | Requests/s [range] | Median ms | p95 ms [range] | Operations/batch | Leader syncs/op |
|---|---:|---|---:|---:|---:|---:|---:|
| 012 early | 1 | adaptive | 57 [54, 59] | 17.42 | 22.66 [22.21, 23.80] | 1.00 | 2.00 |
| 012 early | 1 | fixed | 55 [54, 56] | 18.12 | 23.08 [22.89, 23.39] | 1.00 | 2.00 |
| 012 early | 1 | single | 57 [54, 58] | 17.35 | 22.77 [22.57, 22.99] | 1.00 | 2.00 |
| 012 early | 8 | adaptive | 189 [186, 195] | 41.26 | 47.99 [46.62, 50.54] | 3.99 | 0.50 |
| 012 early | 8 | fixed | 441 [437, 456] | 18.05 | 22.98 [22.90, 23.28] | 7.98 | 0.25 |
| 012 early | 8 | single | 49 [48, 52] | 162.24 | 179.05 [175.39, 185.35] | 1.00 | 2.00 |
| 012 early | 32 | adaptive | 770 [667, 793] | 41.19 | 48.33 [47.18, 64.23] | 15.96 | 0.13 |
| 012 early | 32 | fixed | 755 [737, 832] | 41.24 | 48.66 [44.84, 51.47] | 15.96 | 0.13 |
| 012 early | 32 | single | 51 [49, 53] | 629.13 | 691.15 [683.96, 747.19] | 1.00 | 2.00 |
| 012 late | 32 | adaptive | 759 [737, 775] | 41.81 | 47.96 [47.24, 50.17] | 15.96 | 0.13 |
| 012 late | 32 | fixed | 746 [731, 780] | 42.71 | 48.76 [46.24, 50.31] | 15.96 | 0.13 |
| 012 late | 32 | single | 51 [49, 52] | 627.75 | 690.62 [683.81, 717.77] | 1.00 | 2.00 |
| 017 early | 1 | adaptive | 54 [54, 55] | 18.11 | 22.78 [22.62, 22.94] | 1.00 | 2.00 |
| 017 early | 1 | fixed | 57 [55, 60] | 17.35 | 22.86 [21.93, 22.97] | 1.00 | 2.00 |
| 017 early | 1 | single | 55 [55, 58] | 18.05 | 22.97 [22.21, 22.99] | 1.00 | 2.00 |
| 017 early | 8 | adaptive | 187 [171, 194] | 41.86 | 48.78 [46.59, 64.57] | 3.99 | 0.50 |
| 017 early | 8 | fixed | 433 [394, 438] | 18.47 | 23.46 [23.27, 23.91] | 7.98 | 0.25 |
| 017 early | 8 | single | 47 [45, 50] | 167.11 | 189.04 [180.65, 211.30] | 1.00 | 2.00 |
| 017 early | 32 | adaptive | 746 [737, 776] | 42.87 | 48.32 [47.41, 49.59] | 15.96 | 0.13 |
| 017 early | 32 | fixed | 771 [763, 799] | 41.33 | 47.43 [46.76, 47.66] | 15.96 | 0.13 |
| 017 early | 32 | single | 50 [48, 50] | 642.76 | 697.60 [696.14, 710.78] | 1.00 | 2.00 |
| 017 late | 32 | adaptive | 762 [752, 765] | 41.81 | 47.33 [47.31, 47.82] | 15.96 | 0.13 |
| 017 late | 32 | fixed | 764 [735, 806] | 41.62 | 47.91 [45.20, 50.06] | 15.96 | 0.13 |
| 017 late | 32 | single | 50 [36, 52] | 648.40 | 690.03 [689.67, 1187.83] | 1.00 | 2.00 |

## Adaptive versus fixed batching

Each ratio compares the same trace, load and repetition. A throughput ratio above one favours adaptive batching. A p95 ratio below one means lower tail latency. The counts show how often each direction held over the three runs.

| Workload | Clients | Throughput ratio [range] | Higher throughput in | p95 ratio [range] | Lower p95 in |
|---|---:|---:|---:|---:|---:|
| 012 early | 1 | 1.04 [1.00, 1.06] | 2/3 | 0.99 [0.95, 1.03] | 2/3 |
| 012 early | 8 | 0.43 [0.42, 0.43] | 0/3 | 2.10 [2.00, 2.20] | 0/3 |
| 012 early | 32 | 0.93 [0.88, 1.08] | 1/3 | 1.08 [0.97, 1.25] | 1/3 |
| 012 late | 32 | 1.01 [0.97, 1.04] | 2/3 | 1.03 [0.94, 1.04] | 1/3 |
| 017 early | 1 | 0.96 [0.91, 1.00] | 0/3 | 0.99 [0.99, 1.05] | 2/3 |
| 017 early | 8 | 0.44 [0.39, 0.47] | 0/3 | 2.04 [1.99, 2.77] | 0/3 |
| 017 early | 32 | 0.97 [0.92, 1.02] | 1/3 | 1.01 [1.00, 1.06] | 1/3 |
| 017 late | 32 | 0.98 [0.95, 1.04] | 1/3 | 1.00 [0.95, 1.05] | 2/3 |

[All paired comparisons, including single commits](paired.csv)

## Request retries and durable watermarks

Clients made 32 extra attempts across 1 of 72 steady-state runs. Each retry kept its logical request ID and remained inside its measured time interval.

In [c017-late-n32-single-r2](cells/c017-late-n32-single-r2.json), the leader appended 1,500 entries and advanced its durable commit watermark 1,499 times. A later watermark can cover an earlier timed-out entry. The ending commit index matched the full log.

## Faults and recovery

Each trial deliberately killed the process that had just acknowledged a write, isolated the next leader, retried client operations, and restarted every replica from its own journal. An independent parser reconstructed each member's committed log. Porcupine checked the intervals that clients actually observed.

| Trial | Ack to completed process kill (ms) | Kill to observed successor (ms) | Calls in flight at second kill | Logical operations | Committed-prefix agreement |
|---|---:|---:|---:|---:|---:|
| [trial-1](faults/trial-1/faults.json) | 4.1 | 475.5 | 12 | 372 | 3 journals, 1 digest |
| [trial-2](faults/trial-2/faults.json) | 4.0 | 611.9 | 12 | 372 | 3 journals, 1 digest |
| [trial-3](faults/trial-3/faults.json) | 3.8 | 527.4 | 12 | 372 | 3 journals, 1 digest |

### First trial, from acknowledgement to cold recovery

Times are milliseconds from the start of the local experiment. The three rightmost columns give the commit index each replica reported when the driver recorded the event. A dash means that replica did not respond.

| Elapsed ms | Observed event | Replica 0 | Replica 1 | Replica 2 |
|---:|---|---:|---:|---:|
| 1,158.2 | first leader elected | 1 | 1 | 1 |
| 1,179.4 | acknowledged writer killed | – | 2 | 2 |
| 1,674.9 | successor returned the confirmed write | – | 4 | 4 |
| 1,755.8 | restarted node caught up | 4 | 4 | 4 |
| 2,864.7 | majority committed while isolated leader had a conflicting suffix | 7 | 7 | 4 |
| 2,964.1 | partition healed and duplicate commands preserved the original responses | 12 | 12 | 12 |
| 7,547.2 | completed 360 contended client operations across a second leader exit | – | 75 | 75 |
| 8,335.0 | all three nodes restarted from their own journals | 79 | 79 | 79 |
| 8,353.7 | all persisted committed logs and state digests agreed | 79 | 79 | 79 |

Each trial links to its client history and the compressed final journals from all three replicas. The offline audit reads the frame lengths and checksums, reconstructs the committed prefix and compares the three final states. The fault histories include the minority's timed-out attempt in its eventual successful retry interval. A separate control changes a post-restart read to an impossible value. The same checker rejects that control in each trial.

[Workload provenance](../data/sources.json) · [Machine and runtime](environment.json) · [Run order](order.json) · [Client intervals](histories/) · [Individual runs](cells/)
