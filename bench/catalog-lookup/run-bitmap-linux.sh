#!/usr/bin/env bash
# Run inside the authorized Linux benchmark allocation, using existing objects and crates.
set -euo pipefail
if [[ $# != 2 ]]; then
    echo 'usage: bash run-bitmap-linux.sh EXISTING_REPO NEW_RESULT_DIR' >&2
    exit 2
fi
[[ $(uname -s) == Linux ]] || { echo 'Linux required' >&2; exit 2; }
gate=$(cd -- "$(dirname -- "$0")" && pwd)
repo=$(cd -- "$1" && pwd)
historical_rev=572ecb027fe9ca89ab51585a656641a3da67b6fe
tree=07ca12cd8fa82a5558746ecea6cc326838ed13cb
export GIT_ALLOW_PROTOCOL= GIT_NO_LAZY_FETCH=1 GIT_NO_REPLACE_OBJECTS=1
export CARGO_NET_OFFLINE=true CARGO_BUILD_JOBS=1
export RUSTUP_AUTO_INSTALL=0 RUSTUP_NO_UPDATE_CHECK=1
unset GIT_DIR GIT_WORK_TREE GIT_COMMON_DIR GIT_INDEX_FILE GIT_OBJECT_DIRECTORY GIT_ALTERNATE_OBJECT_DIRECTORIES
exec 9>>/tmp/hourwing-offline-bench.lock
flock -n 9 || { echo 'benchmark lock held' >&2; exit 75; }
mkdir -- "$2"
out=$(cd -- "$2" && pwd)
stage() {
    local name=$1 rc=0
    shift
    printf '%q ' "$@" >"$out/$name.argv"
    printf '\n' >>"$out/$name.argv"
    "$@" >"$out/$name.out" 2>"$out/$name.err" || rc=$?
    printf '%s\t%s\t%s\n' "$(date -u +%FT%TZ)" "$name" "$rc" >>"$out/status.tsv"
    return "$rc"
}
stage source-tree git -C "$repo" rev-parse --verify "$tree^{tree}"
test "$(cat "$out/source-tree.out")" = "$tree"
stage source printf '%s\n' "$historical_rev"
mkdir -- "$out/src"
git -C "$repo" archive "$tree" engine | tar -x -C "$out/src"
cd "$out/src"
export GIT_CEILING_DIRECTORIES="$out" CARGO_TARGET_DIR="$out/target"
stage input-hashes sha256sum "$gate/bitmap64.patch" "$gate/bitmap_projection.py" "$gate/observations.csv" "$gate/bitmap64-expected.csv" engine/Cargo.lock
stage patch-check git apply --check "$gate/bitmap64.patch"
stage patch git apply "$gate/bitmap64.patch"
cd engine
toolchain=()
if command -v rustup >/dev/null; then toolchain=(rustup run 1.88.0); fi
stage rustc "${toolchain[@]}" rustc -V
stage cargo "${toolchain[@]}" cargo -V
stage rustc-version grep -Eq '^rustc 1\.88\.0( |$)' "$out/rustc.out"
stage cargo-version grep -Eq '^cargo 1\.88\.0( |$)' "$out/cargo.out"
stage projection python3 -I -S -B "$gate/bitmap_projection.py" --expected-csv "$out/expected.csv"
stage frozen cmp "$out/expected.csv" "$gate/bitmap64-expected.csv"
flags=(--locked --offline -j1 -p cdb-engine --example catalog_lookup_cost)
for test in last_block_and_collision_match_full_labels rejects_more_than_64_blocks; do
    fullname="bitmap64::tests::$test"
    stage "$test" "${toolchain[@]}" cargo test "${flags[@]}" -- "$fullname" --exact --test-threads=1
    stage "$test-matched" grep -Fx "test $fullname ... ok" "$out/$test.out"
done
stage measure "${toolchain[@]}" cargo run --profile test "${flags[@]}" -- --bitmap64
stage routes python3 -I -S -B "$gate/bitmap_projection.py" --check-engine "$out/measure.out" --build-log "$out/measure.err"
stage clippy "${toolchain[@]}" cargo clippy "${flags[@]}" -- -D warnings
