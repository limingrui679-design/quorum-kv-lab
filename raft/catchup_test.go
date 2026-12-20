package raft

import (
	"encoding/csv"
	"encoding/json"
	"fmt"
	"maps"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

// Send a committed prefix to a lagging member through the actual HTTP and
// durable journal implementations. No election timer or sleep is necessary.
func catchUp(t *testing.T, commands []Command, batchSize int, overLimit bool) {
	t.Helper()
	dir := t.TempDir()
	follower, err := New(1, [3]string{}, dir, "adaptive")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { follower.wal.file.Close() })
	var mu sync.Mutex
	var lengths []int64
	handler := follower.Handler(false)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		lengths = append(lengths, r.ContentLength)
		mu.Unlock()
		handler.ServeHTTP(w, r)
	}))
	defer server.Close()
	leader, err := New(0, [3]string{"", server.URL, ""}, t.TempDir(), "adaptive")
	if err != nil {
		t.Fatal(err)
	}
	defer leader.wal.file.Close()
	// Separate payload limits from scheduling jitter under -race.
	leader.client.Timeout = 15 * time.Second
	if !leader.persist(frame{Kind: "term", Term: 1, Vote: 0}) {
		t.Fatal("term")
	}
	leader.becomeLeader()
	for i := 0; i < len(commands); i += batchSize {
		if !leader.localAppend([]Entry{{Term: 1, Commands: commands[i:min(i+batchSize, len(commands))]}}) {
			t.Fatal("seed journal")
		}
	}
	last := len(leader.h.log) - 1
	leader.match[0] = last
	if !leader.commit(last) {
		t.Fatal("seed commit")
	}
	leader.next[1] = 1
	// The old implementation sent at most 32 entries regardless of JSON size.
	legacy, err := json.Marshal(appendRequest{Term: 1, Commit: last, Entries: leader.h.log[1:min(33, last+1)]})
	if err != nil || (len(legacy) > 16<<20) != overLimit {
		t.Fatalf("unexpected control length %d", len(legacy))
	}
	for leader.match[1] < last {
		prev := leader.match[1]
		again := leader.replicate(1)
		if leader.match[1] <= prev || again != (leader.match[1] < last) {
			t.Fatalf("no catch-up progress from %d of %d, old first request %d bytes", prev, last, len(legacy))
		}
	}
	server.Close()
	mu.Lock()
	defer mu.Unlock()
	var largest int64
	for _, size := range lengths {
		if size <= 0 || size > 2<<20 {
			t.Fatalf("unexpected request size %d", size)
		}
		largest = max(largest, size)
	}
	if !overLimit && len(lengths) != (last+31)/32 {
		t.Fatalf("small batches unnecessarily split into %d requests", len(lengths))
	}
	if err := follower.wal.file.Close(); err != nil {
		t.Fatal(err)
	}
	reopened, err := New(1, [3]string{}, dir, "adaptive")
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.wal.file.Close()
	if reopened.h.commit != last || len(reopened.h.log) != last+1 || len(reopened.receipts) != len(commands) ||
		!maps.Equal(leader.receipts, reopened.receipts) || !maps.Equal(leader.values, reopened.values) {
		t.Fatal("reopened follower differs from committed prefix")
	}
	t.Logf("commands=%d entries=%d control_first_bytes=%d requests=%d peak_bytes=%d reopened_receipts=%d", len(commands), last, len(legacy), len(lengths), largest, len(reopened.receipts))
}

func TestCatchUpLargeValues(t *testing.T) {
	// A boundary fixture, separate from the four public workload slices.
	value := strings.Repeat("<", 8192)
	commands := make([]Command, 12*32)
	for i := range commands {
		commands[i] = Command{ID: fmt.Sprintf("write-%03d", i), Op: "put", Key: fmt.Sprintf("key-%d", i%32), Value: value}
	}
	catchUp(t, commands, 32, true)
}

func TestCatchUpTraceWindows(t *testing.T) {
	for _, name := range []string{"cluster012", "cluster012-late", "cluster017", "cluster017-late"} {
		t.Run(name, func(t *testing.T) {
			f, err := os.Open(filepath.Join("..", "data", name+".csv"))
			if err != nil {
				t.Fatal(err)
			}
			defer f.Close()
			rows, err := csv.NewReader(f).ReadAll()
			if err != nil || len(rows) != 1501 {
				t.Fatalf("trace %d %v", len(rows), err)
			}
			commands := make([]Command, 0, len(rows)-1)
			for _, r := range rows[1:] {
				commands = append(commands, Command{ID: "t" + r[0], Op: r[2], Key: r[3], Value: r[4]})
			}
			catchUp(t, commands, 32, false)
		})
	}
}

func TestCatchUpBound(t *testing.T) {
	c := Command{ID: strings.Repeat("&", maxID), Op: "delete", Key: strings.Repeat("\x00", maxKey), Value: strings.Repeat(">", maxValue)}
	entry := Entry{Term: 1 << 30, Commands: make([]Command, batchLimit)}
	for j := range entry.Commands {
		entry.Commands[j] = c
	}
	b, err := json.Marshal(entry)
	if err != nil || len(b) > entryBound(entry) || entryBound(entry)+256 > appendBudget {
		t.Fatalf("largest legal entry %d bound %d", len(b), entryBound(entry))
	}
	for _, tc := range []struct {
		entries []Entry
		want    int
	}{
		{nil, 0}, {[]Entry{entry}, 1}, {[]Entry{entry, entry}, 1},
		{make([]Entry, appendLimit+2), appendLimit}, {[]Entry{{}, entry, {}, entry}, 3},
	} {
		prefix := catchUpPrefix(tc.entries)
		if len(prefix) != tc.want {
			t.Fatalf("got %d want %d", len(prefix), tc.want)
		}
		req, err := json.Marshal(appendRequest{Term: 1 << 30, Leader: 1, Previous: 1 << 30, PreviousTerm: 1 << 30, Commit: 1 << 30, Entries: prefix})
		if err != nil || len(req) > appendBudget {
			t.Fatalf("encoded payload %d", len(req))
		}
	}
}

// Pause exactly one successful response until the leader's state has changed.
// No schedule or delay assumptions determine the order of the two events.
func TestCatchUpInflightReply(t *testing.T) {
	for _, stepDown := range []bool{false, true} {
		t.Run(fmt.Sprintf("new_term=%t", stepDown), func(t *testing.T) {
			arrived := make(chan struct{})
			release := make(chan struct{})
			unblock := sync.OnceFunc(func() { close(release) })
			server := httptest.NewServer(endpoint(func(req appendRequest) any {
				close(arrived)
				<-release
				index := req.Previous + len(req.Entries)
				return appendResponse{Term: req.Term, Match: index, Next: index + 1, Success: true}
			}))
			defer server.Close()
			leader, err := New(0, [3]string{"", server.URL, ""}, t.TempDir(), "adaptive")
			if err != nil {
				t.Fatal(err)
			}
			defer leader.wal.file.Close()
			defer unblock()
			leader.client.Timeout = 10 * time.Second
			if !leader.persist(frame{Kind: "term", Term: 1, Vote: 0}) {
				t.Fatal("term")
			}
			leader.becomeLeader()
			done := make(chan bool, 1)
			go func() { done <- leader.replicate(1) }()
			select {
			case <-arrived:
			case more := <-done:
				t.Fatalf("RPC returned before arrival: %t", more)
			case <-time.After(12 * time.Second):
				t.Fatal("no RPC")
			}
			leader.mu.Lock()
			var accepted bool
			if stepDown {
				accepted = leader.follow(2, 2)
			} else {
				accepted = leader.localAppend([]Entry{{Term: 1, Commands: []Command{{ID: "late", Op: "put", Key: "k", Value: "new"}}}})
				leader.match[0] = 2
			}
			leader.mu.Unlock()
			unblock()
			more := <-done
			if !accepted {
				t.Fatal("state transition")
			}
			if stepDown {
				if more || leader.h.commit != 0 || leader.match[1] != 0 || leader.h.term != 2 || leader.role != "follower" {
					t.Fatal("late response advanced a superseded leader")
				}
			} else if !more || leader.h.commit != 1 || leader.match[1] != 1 || leader.next[1] != 2 || len(leader.receipts) != 0 {
				t.Fatal("new entry committed or lost before being replicated")
			}
		})
	}
}
