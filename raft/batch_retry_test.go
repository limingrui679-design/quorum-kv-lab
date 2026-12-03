package raft

import (
	"encoding/csv"
	"io"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func retryLeader(t *testing.T) (*Node, string) {
	t.Helper()
	follower, err := New(1, [3]string{}, t.TempDir(), "single")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { follower.wal.file.Close() })
	server := httptest.NewServer(endpoint(func(req appendRequest) any {
		return follower.appendEntries(req)
	}))
	t.Cleanup(server.Close)
	dir := t.TempDir()
	n, err := New(0, [3]string{"", server.URL, ""}, dir, "fixed")
	if err != nil {
		t.Fatal(err)
	}
	if !n.persist(frame{Kind: "term", Term: 1, Vote: 0}) {
		t.Fatal("record term")
	}
	n.becomeLeader()
	return n, dir
}

func submitBatch(t *testing.T, n *Node, commands []Command) []Reply {
	t.Helper()
	group := make([]submission, len(commands))
	for i, c := range commands {
		group[i] = submission{cmd: c, done: make(chan Reply, 1)}
	}
	completed := make(chan struct{})
	go func() { n.commitGroup(group); close(completed) }()
	deadline := time.After(3 * time.Second)
	tick := time.NewTicker(time.Millisecond)
	defer tick.Stop()
	for {
		select {
		case <-completed:
			replies := make([]Reply, len(group))
			for i, s := range group {
				replies[i] = <-s.done
			}
			return replies
		case <-deadline:
			t.Fatal("timed out waiting for commit")
		case <-tick.C:
			n.replicate(1)
		}
	}
}

func TestRetriesWithinABatchSurviveRestart(t *testing.T) {
	n, dir := retryLeader(t)
	a := Command{ID: "write", Op: "put", Key: "k", Value: "first"}
	read := Command{ID: "read", Op: "get", Key: "k"}
	b := Command{ID: "next", Op: "put", Key: "k", Value: "second"}
	conflict := Command{ID: "read", Op: "put", Key: "k", Value: "wrong"}
	replies := submitBatch(t, n, []Command{a, read, b, read, conflict, a})
	for i, reply := range replies {
		switch i {
		case 4:
			if reply.Error != "request id reused" {
				t.Fatalf("conflict replied %+v", reply)
			}
		case 1, 3:
			if !reply.OK || !reply.Found || reply.Value != "first" {
				t.Fatalf("first read lost: %+v", reply)
			}
		default:
			if !reply.OK {
				t.Fatalf("request %d: %+v", i, reply)
			}
		}
	}
	if got := len(n.h.log[n.h.commit].Commands); got != 3 {
		t.Fatalf("journal contains %d commands", got)
	}
	if err := n.wal.file.Close(); err != nil {
		t.Fatal(err)
	}
	recovered, err := New(0, [3]string{}, dir, "fixed")
	if err != nil {
		t.Fatal(err)
	}
	defer recovered.wal.file.Close()
	if recovered.receipts["read"].Reply.Value != "first" || recovered.values["k"] != "second" {
		t.Fatal("restart changed the persisted read receipt or final value")
	}
}

func TestTraceBatchesWithInjectedRetries(t *testing.T) {
	for _, name := range []string{"cluster012", "cluster012-late", "cluster017", "cluster017-late"} {
		t.Run(name, func(t *testing.T) {
			n, _ := retryLeader(t)
			defer n.wal.file.Close()
			file, err := os.Open(filepath.Join("..", "data", name+".csv"))
			if err != nil {
				t.Fatal(err)
			}
			defer file.Close()
			source := csv.NewReader(file)
			if _, err = source.Read(); err != nil {
				t.Fatal(err)
			}
			for batch := 0; batch < 4; batch++ {
				var commands []Command
				for i := 0; i < 8; i++ {
					row, err := source.Read()
					if err == io.EOF {
						t.Fatal("sample ended before expected")
					}
					if err != nil {
						t.Fatal(err)
					}
					c := Command{ID: row[0], Op: row[2], Key: row[3], Value: row[4]}
					commands = append(commands, c)
					if i%4 == 0 {
						commands = append(commands, c)
					}
				}
				replies := submitBatch(t, n, commands)
				for i, r := range replies {
					if !r.OK || r != n.receipts[commands[i].ID].Reply {
						t.Fatalf("batch %d invalid reply %d: %+v", batch, i, r)
					}
				}
				if got := len(n.h.log[n.h.commit].Commands); got != 8 {
					t.Fatalf("wrote %d entries for 8 unique commands", got)
				}
			}
		})
	}
}
