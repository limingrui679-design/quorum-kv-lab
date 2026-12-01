// Check a client-visible history with Porcupine and a single-key register model.
package main

import (
	"bufio"
	"compress/gzip"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"sort"
	"strings"
	"time"

	"github.com/anishathalye/porcupine"
)

type record struct {
	ID, Op, Key, Value string
	ReadValue          string `json:"read_value"`
	Found              bool
	Client             int
	Call, End          int64
}
type register struct {
	Exists bool
	Value  string
}

func model() porcupine.Model {
	return porcupine.Model{
		Partition: func(ops []porcupine.Operation) [][]porcupine.Operation {
			byKey := make(map[string][]porcupine.Operation)
			for _, op := range ops {
				k := op.Input.(record).Key
				byKey[k] = append(byKey[k], op)
			}
			keys := make([]string, 0, len(byKey))
			for k := range byKey {
				keys = append(keys, k)
			}
			sort.Strings(keys)
			sequences := make([][]porcupine.Operation, 0, len(keys))
			for _, k := range keys {
				sequences = append(sequences, byKey[k])
			}
			return sequences
		},
		Init: func() any { return register{} },
		Step: func(state, input, output any) (bool, any) {
			st, c, got := state.(register), input.(record), output.(register)
			switch c.Op {
			case "put":
				return got == (register{}), register{true, c.Value}
			case "delete":
				return got == (register{}), register{}
			case "get":
				return got == st, st
			default:
				return false, st
			}
		},
	}
}

func verify(path string) error {
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	defer f.Close()
	var reader io.Reader = f
	if strings.HasSuffix(path, ".gz") {
		z, err := gzip.NewReader(f)
		if err != nil {
			return err
		}
		defer z.Close()
		reader = z
	}
	var ops []porcupine.Operation
	ids := make(map[string]bool)
	s := bufio.NewScanner(reader)
	s.Buffer(make([]byte, 4096), 1<<20)
	for s.Scan() {
		var r record
		if err = json.Unmarshal(s.Bytes(), &r); err != nil {
			return err
		}
		if r.ID == "" || r.Key == "" || ids[r.ID] || r.End < r.Call {
			return fmt.Errorf("invalid interval or duplicate logical request id %q", r.ID)
		}
		ids[r.ID] = true
		ops = append(ops, porcupine.Operation{ClientId: r.Client, Input: r, Output: register{r.Found, r.ReadValue}, Call: r.Call, Return: r.End})
	}
	if err = s.Err(); err != nil {
		return err
	}
	if len(ops) == 0 {
		return fmt.Errorf("empty history")
	}
	result := porcupine.CheckOperationsTimeout(model(), ops, 15*time.Second)
	if result != porcupine.Ok {
		return fmt.Errorf("%s (%d operations)", result, len(ops))
	}
	fmt.Printf("%d operations: %s\n", len(ops), result)
	return nil
}
func main() {
	if len(os.Args) < 2 {
		fmt.Fprintln(os.Stderr, "usage: checkhistory FILE [FILE...]")
		os.Exit(2)
	}
	for _, file := range os.Args[1:] {
		if err := verify(file); err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
	}
}
