package raft

import (
	"bytes"
	"compress/gzip"
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"hash"
	"io"
	"os"
	"path/filepath"
	"testing"
	"testing/iotest"
)

type prefixEvidence struct {
	Bytes  int
	Frames int
	Source string `json:"source_sha256"`
	States string `json:"states_sha256"`
}

// Encode the state exposed by a real restart in the order used by the separate Python fold.
func recordRestart(t *testing.T, file string, want []byte, digest hash.Hash) {
	t.Helper()
	node, err := New(0, [3]string{}, filepath.Dir(file), "adaptive")
	if err != nil {
		t.Fatal(err)
	}
	if err := node.wal.file.Close(); err != nil {
		t.Fatal(err)
	}
	got, err := os.ReadFile(file)
	if err != nil || !bytes.Equal(got, want) {
		t.Fatalf("wanted %d intact bytes, got %d: %v", len(want), len(got), err)
	}
	if node.applied != node.h.commit {
		t.Fatal("commit not fully replayed")
	}
	log := make([]any, 0, len(node.h.log)-1)
	for _, entry := range node.h.log[1:] {
		batch := make([][4]string, 0, len(entry.Commands))
		for _, c := range entry.Commands {
			batch = append(batch, [4]string{c.ID, c.Op, c.Key, c.Value})
		}
		log = append(log, []any{entry.Term, batch})
	}
	receipts := make(map[string][]any)
	for id, r := range node.receipts {
		if r.Command.ID != id || !r.Reply.OK || r.Reply.Error != "" {
			t.Fatal("invalid receipt")
		}
		receipts[id] = []any{r.Command.Op, r.Command.Key, r.Command.Value, r.Reply.Found, r.Reply.Value}
	}
	point := []any{len(got), node.h.term, node.h.vote, node.h.commit, log, node.values, receipts}
	if err := json.NewEncoder(digest).Encode(point); err != nil {
		t.Fatal(err)
	}
}

func archivedBytes(t *testing.T, name string) []byte {
	t.Helper()
	data, err := os.ReadFile(filepath.Join("..", "results", "faults", name))
	if err != nil {
		t.Fatal(err)
	}
	r, err := gzip.NewReader(bytes.NewReader(data))
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	decoded, err := io.ReadAll(r)
	if err != nil {
		t.Fatal(err)
	}
	return decoded
}

func TestArchivedRestartCuts(t *testing.T) {
	data, err := os.ReadFile("../comparisons/restart-oracle.json")
	if err != nil {
		t.Fatal(err)
	}
	var evidence map[string]prefixEvidence
	if err := json.Unmarshal(data, &evidence); err != nil {
		t.Fatal(err)
	}
	if len(evidence) != 9 {
		t.Fatal("expected all nine process journals")
	}
	for trial := 1; trial <= 3; trial++ {
		for replica := 0; replica < 3; replica++ {
			name := fmt.Sprintf("trial-%d/journals/replica-%d.wal.gz", trial, replica)
			t.Run(name, func(t *testing.T) {
				raw := archivedBytes(t, name)
				ref := evidence[name]
				if len(raw) != ref.Bytes || fmt.Sprintf("%x", sha256.Sum256(raw)) != ref.Source {
					t.Fatal("wrong source")
				}
				file := filepath.Join(t.TempDir(), "journal.wal")
				digest := sha256.New()
				count := 0
				for pos := 0; pos < len(raw); {
					if len(raw)-pos < 8 {
						t.Fatal("short archived header")
					}
					end := pos + 8 + int(binary.LittleEndian.Uint32(raw[pos:]))
					if end > len(raw) || end <= pos+8 {
						t.Fatal("bad archived length")
					}
					// All interior byte cuts exercise the production decoder in memory.
					for cut := pos; cut < end; cut++ {
						_, n, err := readFrame(bytes.NewReader(raw[pos:cut]), int64(pos))
						want := io.ErrUnexpectedEOF
						if cut == pos {
							want = io.EOF
						}
						if n != 0 || err != want {
							t.Fatalf("offset %d, cut %d accepted %d bytes: %v", pos, cut, n, err)
						}
					}
					_, n, err := readFrame(bytes.NewReader(raw[pos:end]), int64(pos))
					if err != nil || int(n) != end-pos {
						t.Fatalf("complete frame at %d: %v", pos, err)
					}

					// One real, last-byte-missing restart per frame, including overwritten suffixes.
					if err := os.WriteFile(file, raw[:end-1], 0600); err != nil {
						t.Fatal(err)
					}
					recordRestart(t, file, raw[:pos], digest)
					// A complete record with the final payload byte changed must fail closed.
					damaged := bytes.Clone(raw[pos:end])
					damaged[len(damaged)-1] ^= 1
					_, n, err = readFrame(bytes.NewReader(damaged), int64(pos))
					if err == nil || n != 0 || err == io.ErrUnexpectedEOF || err == io.EOF {
						t.Fatalf("accepted damage at %d", pos)
					}
					pos = end
					count++
				}
				if err := os.WriteFile(file, raw, 0600); err != nil {
					t.Fatal(err)
				}
				recordRestart(t, file, raw, digest)
				if count != ref.Frames || fmt.Sprintf("%x", digest.Sum(nil)) != ref.States {
					t.Fatalf("restart states differ from Python reference at %d frames", count)
				}
				t.Logf("%d cuts, %d full frames, %d disk restarts", len(raw), count, count+1)
			})
		}
	}
}

func TestReadErrorsAreNotTornTails(t *testing.T) {
	src := archivedBytes(t, "trial-1/journals/replica-0.wal.gz")
	failed := errors.New("injected read failure")
	for _, n := range []int{0, 1, 7, 8, 9} {
		reader := io.MultiReader(bytes.NewReader(src[:n]), iotest.ErrReader(failed))
		if _, size, err := readFrame(reader, 0); size != 0 || err != failed {
			t.Fatalf("lost read failure at %d: %v", n, err)
		}
	}
}
