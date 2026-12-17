#!/usr/bin/env bash
# Run from the repository root against dedicated local benchmark databases.
set -euo pipefail
: "${POSTGRES_URL:?Set POSTGRES_URL}" "${MONGODB_URL:?Set MONGODB_URL}"
out=$(realpath -m "${1:?Supply an unused output directory}")
mkdir "$out"
export SAMPLES=100 ROWS=1000 WIDTH=32
unset STATS BULK_GRAPH AGGREGATES CLIENTS TRACK_UPDATES LARGE_JOIN DEEP_JOIN PROPERTIES
snapshot() {
  "$@" | tee /dev/stderr | sed -n '/^operation,/,$p'
}
snapshot env MIX_ENV=test mix run bench/native.exs >"$out/native.csv"
snapshot env MIX_ENV=test mix run bench/fanout.exs >"$out/fanout.csv"
cd bench
snapshot env MIX_ENV=dev DEEP_JOIN=db PROPERTIES=32 mix run run.exs >"$out/serial.csv"
snapshot env MIX_ENV=dev CLIENTS=4 mix run run.exs >"$out/clients.csv"
