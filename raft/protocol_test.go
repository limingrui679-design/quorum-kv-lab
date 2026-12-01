package raft

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
)

func TestMajorityOfOlderTermAloneCannotCommit(t *testing.T) {
	peer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req appendRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			t.Error(err)
			return
		}
		match := req.Previous + len(req.Entries)
		json.NewEncoder(w).Encode(appendResponse{Success: true, Term: req.Term, Match: match, Next: match + 1})
	}))
	defer peer.Close()
	n, err := New(0, [3]string{"", peer.URL, ""}, t.TempDir(), "single")
	if err != nil {
		t.Fatal(err)
	}
	defer n.wal.file.Close()
	if !n.persist(frame{Kind: "term", Term: 1, Vote: 0}) {
		t.Fatal("persist term")
	}
	old := make([]Entry, 35)
	for i := range old {
		old[i] = Entry{Term: 1}
	}
	if !n.localAppend(old) || !n.persist(frame{Kind: "term", Term: 2, Vote: 0}) {
		t.Fatal("construct prior-term suffix")
	}
	n.becomeLeader()
	n.next[1] = 1
	if !n.replicate(1) || n.match[1] != 32 || n.h.commit != 0 {
		t.Fatalf("old-term copies advanced commit to %d", n.h.commit)
	}
	n.replicate(1)
	if n.h.commit != 36 || n.h.log[36].Term != 2 {
		t.Fatalf("current-term majority did not establish commitment: %d", n.h.commit)
	}
}

func TestRejectedMutationDoesNotPoisonJournal(t *testing.T) {
	dir := t.TempDir()
	n, err := New(0, [3]string{}, dir, "single")
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err = openJournal(dir); err == nil {
		t.Fatal("second process obtained the same journal")
	}
	if !n.persist(frame{Kind: "term", Term: 2, Vote: 1}) {
		t.Fatal("persist term")
	}
	p := filepath.Join(dir, "journal.wal")
	before, _ := os.Stat(p)
	if n.persist(frame{Kind: "entries", From: 1, Entries: []Entry{{Term: 3}}}) {
		t.Fatal("entry from a future term was accepted")
	}
	after, _ := os.Stat(p)
	if before.Size() != after.Size() {
		t.Fatal("invalid transition changed the durable journal")
	}
	n.wal.file.Close()
	owner, s, err := openJournal(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer owner.file.Close()
	if s.term != 2 || s.vote != 1 || len(s.log) != 1 {
		t.Fatal(s)
	}
}
