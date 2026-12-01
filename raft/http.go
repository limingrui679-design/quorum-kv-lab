package raft

import (
	"bytes"
	"encoding/json"
	"io"
	"net/http"
)

func (n *Node) post(peer int, path string, request, response any) bool {
	n.mu.Lock()
	disabled := n.isolated || n.failure != nil
	n.mu.Unlock()
	if disabled {
		return false
	}
	data, err := json.Marshal(request)
	if err != nil {
		return false
	}
	res, err := n.client.Post(n.peers[peer]+path, "application/json", bytes.NewReader(data))
	if err != nil {
		return false
	}
	defer res.Body.Close()
	return res.StatusCode == http.StatusOK && json.NewDecoder(res.Body).Decode(response) == nil
}

func endpoint[T any](fn func(T) any) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		defer r.Body.Close()
		var input T
		dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, 16<<20))
		if err := dec.Decode(&input); err != nil {
			http.Error(w, "invalid body", 400)
			return
		}
		if dec.Decode(&struct{}{}) != io.EOF {
			http.Error(w, "unexpected body", 400)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(fn(input))
	}
}

func (n *Node) Handler(enableFaults bool) http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/raft/vote", endpoint(func(req voteRequest) any { return n.vote(req) }))
	mux.HandleFunc("/raft/append", endpoint(func(req appendRequest) any { return n.appendEntries(req) }))
	mux.HandleFunc("GET /status", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(n.Status())
	})
	mux.HandleFunc("POST /op", func(w http.ResponseWriter, r *http.Request) {
		endpoint(func(cmd Command) any { return n.Submit(r.Context(), cmd) })(w, r)
	})
	if enableFaults {
		mux.HandleFunc("/test/isolate", endpoint(func(q struct{ Isolate bool }) any {
			n.mu.Lock()
			n.isolated = q.Isolate
			n.mu.Unlock()
			return n.Status()
		}))
	}
	return mux
}
