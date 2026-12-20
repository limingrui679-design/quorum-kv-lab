package raft

import (
	"context"
	"fmt"
	"math/rand"
	"net/http"
	"sort"
	"sync"
	"time"
)

const members = 3

type submission struct {
	cmd  Command
	done chan Reply
}

type Node struct {
	mu                sync.Mutex
	id                int
	peers             [members]string
	wal               *journal
	h                 hardState
	applied           int
	values            map[string]string
	receipts          map[string]receipt
	pendingIndex      map[string]int // first uncommitted entry for an ID in the current leader's log
	role              string
	leader            int
	isolated          bool
	failure           error
	termVotes         [members]bool
	next, match       [members]int
	deadline          time.Time
	random            *rand.Rand
	client            *http.Client
	policy            string
	queue             chan submission
	kick              [members]chan struct{}
	changed           chan struct{}
	stop              chan struct{}
	batches, commands uint64
}

func New(id int, peers [members]string, dir, policy string) (*Node, error) {
	if id < 0 || id >= members {
		return nil, fmt.Errorf("node id must be 0, 1 or 2")
	}
	if policy != "single" && policy != "fixed" && policy != "adaptive" {
		return nil, fmt.Errorf("unknown batching policy %q", policy)
	}
	w, s, err := openJournal(dir)
	if err != nil {
		return nil, err
	}
	n := &Node{id: id, peers: peers, wal: w, h: s, role: "follower", leader: -1, policy: policy,
		values: make(map[string]string), receipts: make(map[string]receipt), random: rand.New(rand.NewSource(time.Now().UnixNano() + int64(id))),
		client: &http.Client{Timeout: 240 * time.Millisecond}, queue: make(chan submission, 2048),
		changed: make(chan struct{}), stop: make(chan struct{})}
	n.applyCommitted()
	n.resetTimer()
	for i := range n.kick {
		n.kick[i] = make(chan struct{}, 1)
	}
	return n, nil
}

func (n *Node) Start() {
	for i := range n.peers {
		if i != n.id {
			go n.replicator(i)
		}
	}
	go n.elections()
	go n.batchLoop()
}

func (n *Node) resetTimer() {
	n.deadline = time.Now().Add(time.Duration(400+n.random.Intn(360)) * time.Millisecond)
}
func (n *Node) signal() { close(n.changed); n.changed = make(chan struct{}) }
func (n *Node) broadcast() {
	for i, ch := range n.kick {
		if i != n.id {
			select {
			case ch <- struct{}{}:
			default:
			}
		}
	}
}

func (n *Node) persist(f frame) bool {
	if err := n.h.validate(f); err != nil {
		return false
	}
	if err := n.wal.persist(f); err != nil {
		n.failure = err
		n.role = "failed"
		n.leader = -1
		n.signal()
		return false
	}
	n.h.install(f)
	return true
}

func (n *Node) follow(term, leader int) bool {
	if n.failure != nil || term < n.h.term {
		return false
	}
	if term > n.h.term && !n.persist(frame{Kind: "term", Term: term, Vote: -1}) {
		return false
	}
	n.role = "follower"
	n.pendingIndex = nil
	n.leader = leader
	n.resetTimer()
	n.signal()
	return true
}

func (n *Node) applyCommitted() {
	for n.applied < n.h.commit {
		n.applied++
		for _, cmd := range n.h.log[n.applied].Commands {
			delete(n.pendingIndex, cmd.ID)
			if _, exists := n.receipts[cmd.ID]; exists {
				continue
			}
			res := Reply{OK: true}
			switch cmd.Op {
			case "put":
				n.values[cmd.Key] = cmd.Value
			case "delete":
				delete(n.values, cmd.Key)
			case "get":
				res.Value, res.Found = n.values[cmd.Key]
			}
			n.receipts[cmd.ID] = receipt{Command: cmd, Reply: res}
		}
	}
}

func (n *Node) commit(index int) bool {
	if index <= n.h.commit {
		return true
	}
	if !n.persist(frame{Kind: "commit", Commit: index}) {
		return false
	}
	n.applyCommitted()
	n.signal()
	return true
}

func (n *Node) localAppend(entries []Entry) bool {
	return n.persist(frame{Kind: "entries", From: len(n.h.log), Entries: entries})
}

func (n *Node) becomeLeader() {
	n.role = "leader"
	n.leader = n.id
	n.pendingIndex = make(map[string]int)
	for i := n.h.commit + 1; i < len(n.h.log); i++ {
		for _, cmd := range n.h.log[i].Commands {
			if _, exists := n.pendingIndex[cmd.ID]; !exists {
				n.pendingIndex[cmd.ID] = i
			}
		}
	}
	first := len(n.h.log)
	for i := range n.peers {
		n.next[i] = first
		n.match[i] = 0
	}
	// A current-term entry lets the new leader establish commitment of inherited entries.
	if !n.localAppend([]Entry{{Term: n.h.term}}) {
		return
	}
	n.match[n.id] = len(n.h.log) - 1
	n.signal()
	n.broadcast()
}

func (n *Node) elections() {
	t := time.NewTicker(20 * time.Millisecond)
	defer t.Stop()
	for {
		select {
		case <-n.stop:
			return
		case now := <-t.C:
			n.mu.Lock()
			if n.failure == nil && n.role != "leader" && now.After(n.deadline) {
				term := n.h.term + 1
				if n.persist(frame{Kind: "term", Term: term, Vote: n.id}) {
					n.role = "candidate"
					n.leader = -1
					n.termVotes = [members]bool{}
					n.termVotes[n.id] = true
					n.resetTimer()
					n.signal()
					last := len(n.h.log) - 1
					req := voteRequest{Term: term, Candidate: n.id, LastIndex: last, LastTerm: n.h.log[last].Term}
					for i := range n.peers {
						if i != n.id {
							go n.askVote(i, req)
						}
					}
				}
			}
			n.mu.Unlock()
		}
	}
}

func (n *Node) vote(req voteRequest) voteResponse {
	n.mu.Lock()
	defer n.mu.Unlock()
	reply := voteResponse{Term: n.h.term}
	if n.failure != nil || n.isolated || req.Candidate < 0 || req.Candidate >= members || req.Term < n.h.term {
		return reply
	}
	if req.Term > n.h.term {
		if !n.follow(req.Term, -1) {
			return reply
		}
	}
	reply.Term = n.h.term
	last := len(n.h.log) - 1
	upToDate := req.LastTerm > n.h.log[last].Term || (req.LastTerm == n.h.log[last].Term && req.LastIndex >= last)
	if upToDate && (n.h.vote == -1 || n.h.vote == req.Candidate) {
		if n.h.vote != req.Candidate && !n.persist(frame{Kind: "term", Term: n.h.term, Vote: req.Candidate}) {
			return reply
		}
		n.resetTimer()
		reply.Granted = true
	}
	return reply
}

func (n *Node) askVote(peer int, req voteRequest) {
	var res voteResponse
	if !n.post(peer, "/raft/vote", req, &res) {
		return
	}
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.failure != nil {
		return
	}
	if res.Term > n.h.term {
		n.follow(res.Term, -1)
		return
	}
	if n.role != "candidate" || n.h.term != req.Term || !res.Granted {
		return
	}
	n.termVotes[peer] = true
	count := 0
	for _, v := range n.termVotes {
		if v {
			count++
		}
	}
	if count >= 2 {
		n.becomeLeader()
	}
}

func (n *Node) appendEntries(req appendRequest) appendResponse {
	n.mu.Lock()
	defer n.mu.Unlock()
	reply := appendResponse{Term: n.h.term, Next: len(n.h.log)}
	if n.failure != nil || n.isolated || req.Term < n.h.term || req.Leader < 0 || req.Leader >= members || req.Previous < 0 {
		return reply
	}
	if !n.follow(req.Term, req.Leader) {
		return reply
	}
	reply.Term = n.h.term
	if req.Previous >= len(n.h.log) {
		return reply
	}
	if n.h.log[req.Previous].Term != req.PreviousTerm {
		conflictTerm := n.h.log[req.Previous].Term
		start := req.Previous
		for start > 0 && n.h.log[start-1].Term == conflictTerm {
			start--
		}
		reply.Next = max(1, start)
		return reply
	}
	index := req.Previous + 1
	for offset, e := range req.Entries {
		if index >= len(n.h.log) || n.h.log[index].Term != e.Term {
			if index <= n.h.commit {
				return reply
			}
			if !n.persist(frame{Kind: "entries", From: index, Entries: req.Entries[offset:]}) {
				return reply
			}
			break
		}
		index++
	}
	matched := req.Previous + len(req.Entries)
	if !n.commit(min(req.Commit, matched)) {
		return reply
	}
	return appendResponse{Term: n.h.term, Success: true, Match: matched, Next: matched + 1}
}

func (n *Node) replicate(peer int) bool {
	n.mu.Lock()
	if n.failure != nil || n.role != "leader" || n.isolated {
		n.mu.Unlock()
		return false
	}
	next := n.next[peer]
	prefix := catchUpPrefix(n.h.log[next:])
	req := appendRequest{Term: n.h.term, Leader: n.id, Previous: next - 1, PreviousTerm: n.h.log[next-1].Term,
		Commit: n.h.commit, Entries: append([]Entry(nil), prefix...)}
	n.mu.Unlock()
	var res appendResponse
	if !n.post(peer, "/raft/append", req, &res) {
		return false
	}
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.failure != nil {
		return false
	}
	if res.Term > n.h.term {
		n.follow(res.Term, -1)
		return false
	}
	if n.role != "leader" || req.Term != n.h.term || n.isolated {
		return false
	}
	if !res.Success {
		newNext := max(1, min(next-1, res.Next))
		n.next[peer] = newNext
		return newNext < next
	}
	n.match[peer] = max(n.match[peer], res.Match)
	n.next[peer] = n.match[peer] + 1
	acks := n.match
	sort.Ints(acks[:])
	majority := acks[1]
	if majority > n.h.commit && n.h.log[majority].Term == n.h.term {
		if !n.commit(majority) {
			return false
		}
		n.broadcast()
	}
	return n.next[peer] < len(n.h.log)
}

func (n *Node) replicator(peer int) {
	t := time.NewTicker(65 * time.Millisecond)
	defer t.Stop()
	for {
		select {
		case <-n.stop:
			return
		case <-n.kick[peer]:
		case <-t.C:
		}
		for n.replicate(peer) {
		}
	}
}

func (n *Node) Status() Stats {
	n.mu.Lock()
	defer n.mu.Unlock()
	return Stats{ID: n.id, Term: n.h.term, Role: n.role, Leader: n.leader, Last: len(n.h.log) - 1, Commit: n.h.commit,
		Syncs: n.wal.syncs, Batches: n.batches, Commands: n.commands, Isolated: n.isolated}
}

func (n *Node) Submit(ctx context.Context, c Command) Reply {
	if c.ID == "" || c.Key == "" || len(c.ID) > maxID || len(c.Key) > maxKey || len(c.Value) > maxValue ||
		(c.Op != "get" && c.Op != "put" && c.Op != "delete") {
		return Reply{Error: "invalid command"}
	}
	n.mu.Lock()
	validLeader := n.role == "leader" && n.failure == nil
	n.mu.Unlock()
	if !validLeader {
		return Reply{Error: "retry"}
	}
	s := submission{cmd: c, done: make(chan Reply, 1)}
	select {
	case n.queue <- s:
	case <-ctx.Done():
		return Reply{Error: "retry"}
	}
	select {
	case res := <-s.done:
		return res
	case <-ctx.Done():
		return Reply{Error: "retry"}
	}
}

func (n *Node) batchLoop() {
	for {
		select {
		case <-n.stop:
			return
		case first := <-n.queue:
			group := []submission{first}
			switch n.policy {
			case "fixed":
				wait := time.NewTimer(2 * time.Millisecond)
			fixedLoop:
				for len(group) < 16 {
					select {
					case s := <-n.queue:
						group = append(group, s)
					case <-wait.C:
						break fixedLoop
					}
				}
				wait.Stop()
			case "adaptive":
				available := min(batchLimit-1, len(n.queue))
				for i := 0; i < available; i++ {
					group = append(group, <-n.queue)
				}
			}
			n.commitGroup(group)
		}
	}
}

func (n *Node) commitGroup(group []submission) {
	n.mu.Lock()
	defer n.mu.Unlock()
	retry := func() {
		for _, s := range group {
			s.done <- Reply{Error: "retry"}
		}
	}
	if n.failure != nil || n.role != "leader" {
		retry()
		return
	}
	term := n.h.term
	commands := make([]Command, 0, len(group))
	pending := make(map[string]struct{}, len(group))
	waitFor := n.h.commit
	for _, s := range group {
		id := s.cmd.ID
		if _, applied := n.receipts[id]; applied {
			continue
		}
		if index, exists := n.pendingIndex[id]; exists {
			waitFor = max(waitFor, index)
			continue
		}
		if _, queued := pending[id]; queued {
			continue
		}
		pending[id] = struct{}{}
		commands = append(commands, s.cmd)
	}
	if len(commands) > 0 {
		if !n.localAppend([]Entry{{Term: term, Commands: commands}}) {
			retry()
			return
		}
		idx := len(n.h.log) - 1
		for _, cmd := range commands {
			n.pendingIndex[cmd.ID] = idx
		}
		waitFor = idx
		n.match[n.id] = idx
		n.batches++
		n.commands += uint64(len(commands))
	}
	if waitFor > n.h.commit {
		n.broadcast()
		timer := time.NewTimer(1100 * time.Millisecond)
		defer timer.Stop()
		for n.h.commit < waitFor && n.role == "leader" && n.h.term == term && n.failure == nil {
			change := n.changed
			n.mu.Unlock()
			timedOut := false
			select {
			case <-change:
			case <-timer.C:
				timedOut = true
			}
			n.mu.Lock()
			if timedOut {
				retry()
				return
			}
		}
	}
	for _, s := range group {
		rec, applied := n.receipts[s.cmd.ID]
		switch {
		case !applied:
			s.done <- Reply{Error: "retry"}
		case rec.Command != s.cmd:
			s.done <- Reply{Error: "request id reused"}
		default:
			s.done <- rec.Reply
		}
	}
}
