package main

import (
	"flag"
	"fmt"
	"log"
	"net"
	"net/http"
	"net/url"
	"os"
	"strings"
	"time"

	"github.com/limingrui679-design/quorum-kv-lab/raft"
)

func main() {
	id := flag.Int("id", -1, "node id, 0 to 2")
	addresses := flag.String("peers", "", "three comma-separated loopback HTTP addresses, in node order")
	dir := flag.String("dir", "", "private journal directory for this member")
	policy := flag.String("policy", "adaptive", "single, fixed or adaptive")
	faults := flag.Bool("test-faults", false, "enable the local link-isolation control")
	flag.Parse()
	list := strings.Split(*addresses, ",")
	if len(list) != 3 || *id < 0 || *id > 2 || *dir == "" {
		flag.Usage()
		os.Exit(2)
	}
	var peers [3]string
	var listenAddr string
	used := make(map[string]bool)
	for i, addr := range list {
		u, err := url.Parse(addr)
		if err != nil || u.Scheme != "http" || u.User != nil || u.Path != "" || u.RawQuery != "" || u.Fragment != "" || u.Port() == "" || !net.ParseIP(u.Hostname()).IsLoopback() || used[u.Host] {
			log.Fatal("peers must be distinct loopback HTTP addresses with explicit ports")
		}
		used[u.Host] = true
		peers[i] = addr
		if i == *id {
			listenAddr = u.Host
		}
	}
	n, err := raft.New(*id, peers, *dir, *policy)
	if err != nil {
		log.Fatal(err)
	}
	ln, err := net.Listen("tcp", listenAddr)
	if err != nil {
		log.Fatal(err)
	}
	server := &http.Server{Handler: n.Handler(*faults), ReadHeaderTimeout: 3 * time.Second, ReadTimeout: 4 * time.Second, WriteTimeout: 6 * time.Second}
	n.Start()
	fmt.Fprintln(os.Stderr, "node", *id, "listening at", listenAddr)
	log.Fatal(server.Serve(ln))
}
