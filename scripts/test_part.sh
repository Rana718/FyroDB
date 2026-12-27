#!/usr/bin/env bash
# Runs one of three parts of the Rust tests that take about as long as each other:
# `units`, `integration 1` or `integration 2`. Further arguments go to cargo.
set -euo pipefail
cd "$(dirname "$0")/.."

part=$1
shift
if [ "$part" = units ]; then
  cargo test --workspace --exclude fyro_db --locked --no-fail-fast "$@"
  cargo test -p fyro_db --lib --bins --locked --no-fail-fast "$@"
  cargo test -p fyro_db --doc --locked --no-fail-fast "$@"
  exit
fi

half=$1
shift
# The slowest files, dealt out by hand; the others take turns.
slow=(loom_seqlock cluster_tombstone_regressions hard_memory_audit pubsub_wakeup
  snapshot_mutation damaged_snapshots aof_kill9 maxmemory)
tests=()
index=0
for file in tests/*.rs; do
  name=$(basename "$file" .rs)
  at=-1
  for i in "${!slow[@]}"; do
    if [ "${slow[$i]}" = "$name" ]; then at=$i; fi
  done
  if [ "$at" -ge 0 ]; then
    side=$((at / 4 + 1))
  else
    side=$((index % 2 + 1))
    index=$((index + 1))
  fi
  if [ "$side" -eq "$half" ]; then tests+=(--test "$name"); fi
done
[ "${#tests[@]}" -gt 0 ]
cargo test -p fyro_db "${tests[@]}" --locked --no-fail-fast "$@"
