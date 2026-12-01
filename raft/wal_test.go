package raft

import (
	"os"
	"path/filepath"
	"testing"
)

func TestJournalRecovery(t *testing.T) {
	dir := t.TempDir()
	w, _, err := openJournal(dir)
	if err != nil {
		t.Fatal(err)
	}
	trace := []frame{{Kind: "term", Term: 1, Vote: 0}, {Kind: "entries", From: 1, Entries: []Entry{{Term: 1, Commands: []Command{{ID: "p", Op: "put", Key: "k", Value: "v"}}}}}, {Kind: "commit", Commit: 1}}
	for _, f := range trace {
		if err = w.persist(f); err != nil {
			t.Fatal(err)
		}
	}
	if err = w.file.Close(); err != nil {
		t.Fatal(err)
	}
	file := filepath.Join(dir, "journal.wal")
	info, _ := os.Stat(file)
	size := info.Size()
	appendFile, err := os.OpenFile(file, os.O_APPEND|os.O_WRONLY, 0600)
	if err != nil {
		t.Fatal(err)
	}
	appendFile.Write([]byte{42, 0, 0, 0, 1, 2, 3, 4, 'a', 'b'})
	appendFile.Close()
	w, s, err := openJournal(dir)
	if err != nil {
		t.Fatal(err)
	}
	if s.term != 1 || s.vote != 0 || s.commit != 1 || s.log[1].Commands[0].Value != "v" {
		t.Fatal(s)
	}
	info, _ = os.Stat(file)
	if info.Size() != size {
		t.Fatal("incomplete frame was not trimmed")
	}
	w.file.Close()
	data, _ := os.ReadFile(file)
	data[len(data)-1] ^= 1
	os.WriteFile(file, data, 0600)
	if _, _, err := openJournal(dir); err == nil {
		t.Fatal("complete corrupt frame accepted")
	}
}

func TestCommittedPrefixAndVote(t *testing.T) {
	s := hardState{vote: -1, log: []Entry{{}}}
	for _, f := range []frame{{Kind: "term", Term: 1, Vote: 0}, {Kind: "entries", From: 1, Entries: []Entry{{Term: 1}}}, {Kind: "commit", Commit: 1}} {
		if err := s.apply(f); err != nil {
			t.Fatal(err)
		}
	}
	for _, f := range []frame{{Kind: "term", Term: 1, Vote: 1}, {Kind: "term", Term: 0, Vote: -1}, {Kind: "entries", From: 1, Entries: []Entry{{Term: 1}}}, {Kind: "commit", Commit: 2}} {
		if err := s.apply(f); err == nil {
			t.Fatalf("accepted unsafe transition %+v", f)
		}
	}
}

func TestFollowerVoteAndCommitRules(t *testing.T) {
	n, err := New(0, [3]string{}, t.TempDir(), "single")
	if err != nil {
		t.Fatal(err)
	}
	defer n.wal.file.Close()
	if !n.vote(voteRequest{Term: 1, Candidate: 2}).Granted || n.vote(voteRequest{Term: 1, Candidate: 1}).Granted {
		t.Fatal("double vote")
	}
	first := appendRequest{Term: 1, Leader: 2, Entries: []Entry{{Term: 1, Commands: []Command{{ID: "w", Op: "put", Key: "a", Value: "confirmed"}}}, {Term: 1}}}
	if !n.appendEntries(first).Success {
		t.Fatal("append failed")
	}
	if n.vote(voteRequest{Term: 2, Candidate: 1, LastIndex: 1, LastTerm: 1}).Granted {
		t.Fatal("voted for an out-of-date candidate")
	}
	// An empty heartbeat matching only the first entry must not commit an unverified suffix.
	heartbeat := appendRequest{Term: 2, Leader: 1, Previous: 1, PreviousTerm: 1, Commit: 2}
	if !n.appendEntries(heartbeat).Success || n.h.commit != 1 {
		t.Fatal("commit exceeded matching prefix")
	}
	if n.values["a"] != "confirmed" {
		t.Fatal("state machine not applied")
	}
	rewrite := appendRequest{Term: 2, Leader: 1, Previous: 0, PreviousTerm: 0, Entries: []Entry{{Term: 2}}}
	if n.appendEntries(rewrite).Success {
		t.Fatal("committed prefix modified")
	}
}
