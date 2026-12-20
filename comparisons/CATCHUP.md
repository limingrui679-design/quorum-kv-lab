# Catching up after a replica falls behind

A new leader can inherit a long committed prefix while a follower still has an empty journal. The old sender copied up to 32 entries at a time. That works on the public cache slices. A large batch of perfectly valid values can expand during JSON encoding, though, and the follower rejects HTTP bodies above 16 MiB. Retrying the same prefix then makes no progress.

[Sender](../raft/node.go) · [Byte bounds](../raft/catchup.go) · [Recovery and concurrency tests](../raft/catchup_test.go) · [Trace provenance](../data/NOTICE.md)

## Keep entries intact

The sender now stops at 32 entries or a conservative 2 MiB estimate, whichever comes first. Each successive request begins after the last acknowledged entry. A follower can apply only the part of the committed prefix it has matched.

The estimate allows 256 bytes for the envelope, 64 per entry and 64 per command for field names, separators and integer fields. It budgets six bytes for each input string byte to cover JSON escapes. A locally formed entry can hold up to 32 commands. Even with a full ID, key, value and the longest valid operation name, one such entry fits. The prefix calculation reads string lengths while holding the log lock. It copies the selected entry headers and releases the lock before serialization and network I/O.

## What the receiver recovered

The replay seeds a committed journal on the sender. A second node starts empty. Requests go through the loopback HTTP handler and the journal writer. After closing and reopening the receiver's journal, the test compares the commit index, every request receipt and all register values with the sender. The public rows retain their operation order and rehashed keys. Values follow the repository's deterministic mapping. For this check the sender packs 32 commands per entry and includes one initial empty leader entry.

| Input | Commands | Former first body, bytes | New requests | Largest body, bytes | Receipts after reopen |
|---|---:|---:|---:|---:|---:|
| Cluster 012, early | 1,500 | 70,384 | 2 | 70,384 | 1,500 |
| Cluster 012, later | 1,500 | 69,972 | 2 | 69,972 | 1,500 |
| Cluster 017, early | 1,500 | 58,258 | 2 | 58,258 | 1,500 |
| Cluster 017, later | 1,500 | 58,303 | 2 | 58,303 | 1,500 |
| Generated escaping fixture | 384 | 18,896,126 | 12 | 1,574,756 | 384 |

Only the last row uses generated 8 KiB values chosen for their encoded size. Under the old code that request left the follower at index zero. The new sender transfers all 13 entries in 12 requests. The four public slices still take two requests each. The test extends the client timeout to isolate payload size from race-detector overhead. These measurements concern request sizes and recovery. Timing comparisons use the separate [workload experiment](../results/REPORT.md).

Two synchronization checks hold an acknowledgement until either another entry arrives or a higher term takes over. The first reply can commit only its original prefix. The second reply must leave the old leader's commit and match indexes unchanged.

## Replay locally

```sh
go test -count=1 -v -run '^TestCatchUp' ./raft
go test -race -count=25 -run '^TestCatchUpInflightReply' ./raft
go test -race ./...
```

The regular cluster workflow also replays a leader exit, a partition, a journal restart and lost client responses with race instrumentation.
