// Package raft implements a fixed, three-replica, durable register state machine.
package raft

type Command struct {
	ID    string `json:"id"`
	Op    string `json:"op"`
	Key   string `json:"key"`
	Value string `json:"value,omitempty"`
}

type Reply struct {
	OK    bool   `json:"ok"`
	Found bool   `json:"found,omitempty"`
	Value string `json:"value,omitempty"`
	Error string `json:"error,omitempty"`
}

type Entry struct {
	Term     int       `json:"term"`
	Commands []Command `json:"commands,omitempty"`
}

type voteRequest struct{ Term, Candidate, LastIndex, LastTerm int }
type voteResponse struct {
	Term    int
	Granted bool
}
type appendRequest struct {
	Term, Leader, Previous, PreviousTerm, Commit int
	Entries                                      []Entry
}
type appendResponse struct {
	Term, Match, Next int
	Success           bool
}

type receipt struct {
	Command Command
	Reply   Reply
}

type Stats struct {
	ID       int    `json:"id"`
	Term     int    `json:"term"`
	Role     string `json:"role"`
	Leader   int    `json:"leader"`
	Last     int    `json:"last"`
	Commit   int    `json:"commit"`
	Syncs    uint64 `json:"syncs"`
	Batches  uint64 `json:"batches"`
	Commands uint64 `json:"commands"`
	Isolated bool   `json:"isolated"`
}
