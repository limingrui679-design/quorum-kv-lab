package raft

// Admit whole log entries under both the entry and byte budgets. Count a
// conservative JSON size before allocating a request. The fixed allowances
// cover field names, separators and decimal integers in the wire types.
// Each string byte costs at most six bytes after JSON and HTML escaping.
const (
	appendLimit  = 32
	appendBudget = 2 << 20
	batchLimit   = 32
	maxID        = 128
	maxKey       = 1024
	maxValue     = 8192
)

func entryBound(e Entry) int {
	size := 64
	for _, c := range e.Commands {
		size += 64 + 6*(len(c.ID)+len(c.Op)+len(c.Key)+len(c.Value))
	}
	return size
}

func catchUpPrefix(entries []Entry) []Entry {
	remaining := appendBudget - 256
	end := min(appendLimit, len(entries))
	for i, e := range entries[:end] {
		remaining -= entryBound(e)
		if remaining < 0 {
			// Any locally formed batch fits alone. Still try one if replaying
			// a journal made by a different writer, so a heartbeat cannot
			// silently replace a nonempty prefix.
			end = max(i, 1)
			break
		}
	}
	return entries[:end]
}
