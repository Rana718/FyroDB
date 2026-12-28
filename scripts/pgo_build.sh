#!/bin/sh
# Profile-guided release build, extra arguments go to cargo: scripts/pgo_build.sh [--features io-uring]
# Env: CARGO_TARGET_DIR, LLVM_PROFDATA, PGO_TRAIN_ROUNDS (default 4). Needs python3 and llvm-profdata.
set -eu
root="$(cd "$(dirname "$0")/.." && pwd)"
cd "$root"
host="$(rustc -vV | sed -n 's/^host: //p')"
target="${CARGO_TARGET_DIR:-$root/target}"
case "$target" in /*) ;; *) target="$root/$target" ;; esac
work="$target/pgo"

# The one of `rustup component add llvm-tools` always fits the compiler.
profdata="${LLVM_PROFDATA:-$(rustc --print sysroot)/lib/rustlib/$host/bin/llvm-profdata}"
[ -x "$profdata" ] || profdata="$(command -v llvm-profdata)" || {
    echo "pgo_build: llvm-profdata not found, run: rustup component add llvm-tools" >&2
    exit 1
}
command -v python3 >/dev/null || { echo "pgo_build: python3 not found" >&2; exit 1; }

# RUSTFLAGS replaces all other flags, so add to it when it is set.
if [ -n "${RUSTFLAGS:-}" ]; then
    name=RUSTFLAGS
else
    name="CARGO_TARGET_$(echo "$host" | tr 'a-z-' 'A-Z_')_RUSTFLAGS"
fi
flags="$(printenv "$name" || printenv CARGO_BUILD_RUSTFLAGS || true)"
# Without the limit the extra inlining overflows the 128 KiB worker stack. Both builds need the same.
flags="$flags -Cllvm-args=-inline-max-stacksize=1024"

echo "pgo_build: 1/3 instrumented build"
# Fast settings for the last step only. In the profile they would change the name of every
# function, and the counts would then fit none of the optimized build.
env "$name=$flags -Cprofile-generate=$work/build-scripts" CARGO_TARGET_DIR="$work" \
    cargo rustc --release --locked --bin fyro_db "$@" -- -Clto=thin -Copt-level=1

echo "pgo_build: 2/3 training"
rm -rf "$work/train"
LLVM_PROFILE_FILE="$work/train/%p-%m.profraw" python3 scripts/pgo_train.py "$work/release/fyro_db" "${PGO_TRAIN_ROUNDS:-4}"
"$profdata" merge -o "$work/fyro_db.profdata" "$work/train"

echo "pgo_build: 3/3 optimized build"
env "$name=$flags -Cprofile-use=$work/fyro_db.profdata" CARGO_TARGET_DIR="$target" \
    cargo build --release --locked --bin fyro_db "$@"
echo "pgo_build: $target/release/fyro_db"
