#!/bin/sh
# Runs a three-node cluster on this machine until interrupted.
# usage: scripts/cluster.sh [data directory]
set -eu
cd "$(dirname "$0")/.."
dir=${1:-data}
go build -o bin/retsu ./cmd/retsu
mkdir -p "$dir"
peers=""
for i in 1 2 3; do peers="$peers -peer n$i=127.0.0.1:710$i/127.0.0.1:700$i"; done
pids=""
trap 'kill $pids 2>/dev/null; wait' EXIT
trap 'exit 0' INT TERM
for i in 1 2 3; do
	# shellcheck disable=SC2086
	bin/retsu server -id "n$i" -data "$dir/n$i" -raft "127.0.0.1:710$i" -api "127.0.0.1:700$i" \
		-http "127.0.0.1:720$i" $peers &
	pids="$pids $!"
done
echo "export RETSU_ADDRS=127.0.0.1:7001,127.0.0.1:7002,127.0.0.1:7003"
wait
