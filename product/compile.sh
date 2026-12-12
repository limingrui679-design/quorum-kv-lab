#!/bin/sh
set -eu
cd "$(dirname "$0")"
mkdir -p .build/home .build/cache .build/mod .build/tmp
cd .build
if [ -x "$PWD/go/bin/go" ]; then
  export GOROOT="$PWD/go"
fi
if [ -n "${GOROOT:-}" ]; then
  export PATH="$GOROOT/bin:$PATH"
fi
export HOME="$PWD/home" GOCACHE="$PWD/cache" GOMODCACHE="$PWD/mod" GOTOOLCHAIN=local GOENV=off GOTMPDIR="$PWD/tmp" TMPDIR="$PWD/tmp" GOTELEMETRY=off
go version
out="$PWD"
cd ../.inputs/quorum-kv-lab
go build -mod=readonly -trimpath -o "$out/kvnode" ./cmd/kvnode
go build -mod=readonly -trimpath -o "$out/checkhistory" ./cmd/checkhistory
go test -mod=readonly -count=1 ./raft
go version -m "$out/kvnode"
