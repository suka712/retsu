#!/bin/sh
# Starts a fresh three-node cluster on this machine and measures it.
# usage: scripts/bench.sh [seconds per run]
# Data goes under ./data: benchmarking on tmpfs would make fsync free.
set -eu
cd "$(dirname "$0")/.."
secs=${1:-10}
dir=data/bench-$$
mkdir -p "$dir"
scripts/cluster.sh "$dir" >"$dir.log" 2>&1 &
cluster=$!
trap 'kill $cluster 2>/dev/null; wait $cluster 2>/dev/null || true; rm -rf "$dir" "$dir.log"' EXIT
trap 'exit 1' INT TERM
export RETSU_ADDRS=127.0.0.1:7001,127.0.0.1:7002,127.0.0.1:7003
until curl -sf 127.0.0.1:7201/readyz >/dev/null; do sleep 0.2; done
run() {
	echo "--- $*"
	bin/retsu bench -time "${secs}s" "$@"
}
run -mode enqueue -producers 1
run -mode enqueue -producers 256
run -mode enqueue -producers 32 -batch 100
run -mode e2e -producers 256
run -mode e2e -producers 16 -batch 100
run -mode latency -rate 1000
run -mode latency -rate 5000
