# What survives when the last journal write stops early?

A replica can receive a write and persist it before a majority commits it.
After a crash, the log may still contain that command. Returning a receipt
too early could tell a retrying client that the operation succeeded.

The three archived [process-failure trials](../results/faults/) cover nine
replica journals and include three superseded entries. These are recorded
test-cluster histories. The separate public cache workload measures throughput
and latency.

| Check | Cases | Result |
|---|---:|---|
| Cut each frame before the first byte | 1,137 | Clean end of input |
| Cut inside the header or payload | 249,875 | Incomplete frame, zero bytes accepted |
| Keep the complete frame | 1,137 | Read the exact frame length |
| Change the final byte of each complete payload | 1,137 | All rejected |
| Reopen on disk with the final byte of a frame missing | 1,137 | Recovered the preceding complete prefix byte for byte |
| Reopen each full journal | 9 | Recovered the final state |

## Two checks with different failure modes

The [production decoder](../raft/wal.go) reads every byte prefix of each
frame in memory. Its 251,012 cut positions include empty inputs. A complete
eight-byte header with no payload counts as interrupted. Five additional
read-error controls check that a storage error propagates to the caller.

The [disk test](../raft/journal_cuts_test.go) copies each full prefix ending one byte
short of a frame into a temporary directory. It opens a fresh node, lets the
real recovery code truncate the partial write and compares the surviving bytes.
The nine intact final logs supply the last boundary of each trial. This covers
all 1,146 complete-prefix states, including empty ones. No archived file is
opened for writing.

For each state, a [separate Python decoder](journal_cuts.py) parses the original
journal, applies term and vote changes, replaces uncommitted suffixes and
advances the commit watermark. It reconstructs each key and the first reply to
each request ID. The Go test compares a rolling digest of the ordered states
against the [per-journal record](restart-oracle.json). The digest includes
the full retained log, even entries that have yet to affect the registers.
The existing process tests still check live majority recovery and client
histories. The prefix experiment exercises interrupted final frames. Controller
reordering, media loss and simultaneous loss of a majority require different tests.

## Reproduce

```sh
python3 -m comparisons.journal_cuts
go test -race -count=1 -v -run 'TestArchivedRestartCuts|TestReadErrorsAreNotTornTails' ./raft
make verify
```

The first command independently checks all reference states. To regenerate the
file in a working copy use `python3 -m comparisons.journal_cuts --write`.
