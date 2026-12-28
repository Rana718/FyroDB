#!/usr/bin/env bash
# Runs one part of the Rust tests: `crates`, `server`, or `integration` with 1, 2 or 3.
# Further arguments go to cargo.
set -euo pipefail
cd "$(dirname "$0")/.."

part=$1
shift
case "$part" in
crates)
  exec cargo test --workspace --exclude fyro_db --locked --no-fail-fast "$@"
  ;;
server)
  cargo test -p fyro_db --lib --bins --locked --no-fail-fast "$@"
  exec cargo test -p fyro_db --doc --locked --no-fail-fast "$@"
  ;;
integration) ;;
*)
  echo "unknown part: $part" >&2
  exit 2
  ;;
esac

third=$1
shift
# The slowest files, dealt out by hand; the others take turns.
declare -A slow=(
  [loom_seqlock]=1 [hard_memory_audit]=1
  [cluster_tombstone_regressions]=2 [maxmemory]=2
  [snapshot_mutation]=3 [aof_kill9]=3 [damaged_snapshots]=3
)
tests=()
index=0
for file in tests/*.rs; do
  name=$(basename "$file" .rs)
  side=${slow[$name]:-}
  if [ -z "$side" ]; then
    side=$((index % 3 + 1))
    index=$((index + 1))
  fi
  if [ "$side" = "$third" ]; then tests+=(--test "$name"); fi
done
[ "${#tests[@]}" -gt 0 ]
cargo test -p fyro_db "${tests[@]}" --locked --no-fail-fast "$@"
