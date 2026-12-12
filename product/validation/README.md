# Which faults could these histories expose?

The checker rejected every flipped read. Removing a measured write from the transcript produced a contradiction only **9 times in 43,641 trials**. Each of those nine tests replays the same write followed by a read in the later cluster 012 slice.

| One change per trial | Trials | Inconsistent histories |
| --- | ---: | ---: |
| Flip a read between present and missing | 64,359 | 64,359 |
| Replace a measured value with its previous seed | 9 | 9 |
| Remove a measured write while retaining all observed reads | 43,641 | 9 |
| Remove that write after adding a synthetic end-of-key read of its expected value | 43,641 | 43,641 |

### Why so few write omissions were detected

Across 72 local Go runs, 55,827 measured reads returned no value, 8,523 saw a prefill and nine saw a value from a measured write. Three of the four input slices have no measured read that sees a measured write. Even a correct register checker learns little about a write if no later observation depends on it.

The deletion experiment tests the evidence supplied by the remaining transcript. It cannot establish that a server lost a write. The final row adds one **hypothetical** read after the last operation on each tested key. Its value is the expected outcome from the unmodified history. The increase in sensitivity follows from that assumption. No such read reached a database. A fresh fault test could read back acknowledged writes after a crash and verify their actual values.

### Checks and interpretation

1. Verify all 72 compressed histories against the pinned SHA-256 manifest. Match request IDs, keys, operations and input values to four 1,500-row workload slices. Repeats reuse the same 6,000 input operations.
2. Include setup operations for register state. Check 112,032 total operations across 93,564 run-key pairs. Restrict mutations to the 108,000 measured operations. Every measured key has at most one measured write per run.
3. For each key, enumerate candidate serial orders with memoization. An operation ending strictly before another starts must precede it. Overlaps allow either order. Start from an empty register. A read must agree with the latest preceding write. All original histories admit an order. Built-in examples also check legal overlaps, stale and future reads, and an impossible read reversal.
4. Change one operation at a time. A present result becomes absent. An absent result becomes a value never written. Recheck the entire affected key after each mutation. Other keys have already passed. This model assumes independent registers, unique operation IDs and completed intervals. It does not cover multi-key transactions or every possible crash schedule.

### Reproduce

Use Python 3.9+ with the standard library. Run from this directory and supply the [pinned Quorum KV Lab checkout](https://github.com/limingrui679-design/quorum-kv-lab/tree/bff16859c5cbd85e15aacab7859ed3fe81debd16). The script hashes the four data files and the history manifest before reading the histories. Drop `--check` to rebuild [results.json](results.json).

```sh
python3 analysis.py --root /path/to/quorum-kv-lab --check
```

The input keys and operations derive from [March 2020 Twitter cache samples](https://github.com/twitter/cache-trace/tree/1c503676d6972d4394a360e09162149a6c00f516/samples/2020Mar) by Juncheng Yang, Yao Yue and K. V. Rashmi, [CC BY 4.0](https://creativecommons.org/licenses/by/4.0/). The lab mapped them to persistent registers with synthetic version values. The timings and responses came from local replay.

### Inspect the published figures

[Open the interactive study](https://quorum-kv.limingrui2.chatgpt.site/?study=detection). The target control changes the decision threshold on a fixed comparison. The values in the table and downloaded chart use the same rows. From this directory, run `python3 figures.py --check` to compare computed results with the published panels. Run `node cover.mjs preview.png` with Chrome installed after installing the product’s pinned Playwright dependency to render the social preview. The readout uses the same numeric data as the study. The main experiment retains its own settings when the study closes.
