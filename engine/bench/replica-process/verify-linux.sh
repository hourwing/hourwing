#!/usr/bin/env bash
# Run only on an authorized, prepared Linux machine. Requires cached tools/dependencies.
set -euo pipefail
[[ $(uname -s) == Linux ]] || { echo 'Linux required' >&2; exit 2; }
mode=${1:-all}
case "$mode" in windows|order|retry|engine|ledger|all) ;; *) echo 'expected windows, order, retry, engine, ledger or all' >&2; exit 2 ;; esac
engine=$(cd "$(dirname "$0")/../.." && pwd -P)
: "${EVIDENCE_ROOT:?set an existing evidence directory outside the checkout}"
evidence=$(mktemp -d "$(cd "$EVIDENCE_ROOT" && pwd -P)/replica-process.XXXXXXXX")
echo "$evidence"
export HOURWING_RF2_EVIDENCE="$evidence" CARGO_NET_OFFLINE=true CARGO_BUILD_JOBS=1
cd "$engine"
if [[ $mode == all ]]; then
  # Workspace/Clippy include hourwing-loadgen. Attribute a missing Linux ABI prerequisite separately.
  printf '%s  %s\n' d13e1666ec45a2a655adcd85b33223308486f57f99effd8143a71fcba7c8863a crates/hourwing-loadgen/src/dataset.rs |
    sha256sum --check --strict 2>&1 | tee "$evidence/mincore-prerequisite.log"
fi
run_case() {
  local target=$1 name=$2 option=${3:-} log="$evidence/${2##*::}.log"
  local package=hourwing
  local -a args
  case "$target" in
    store) package=hourwing-engine; args=(--lib) ;;
    lib) args=(--lib) ;;
    bin) args=(--bin hourwing) ;;
    *) return 2 ;;
  esac
  local -a flags=(--exact --test-threads=1 --show-output)
  if [[ $option == ignored ]]; then flags+=(--ignored); fi
  timeout 30m rustup run 1.88.0 cargo test --locked --offline -j1 -p "$package" "${args[@]}" "$name" -- "${flags[@]}" 2>&1 | tee "$log"
  grep -Fx "test $name ... ok" "$log" >/dev/null
}
if [[ $mode != ledger ]]; then
  run_case bin http::write_ack::process_tests::order::windows::wire_ready_cannot_authorize_an_append_after_durable_epoch_fence
  run_case bin http::write_ack::process_tests::order::windows::primary_sigkill_after_wal_before_secondary_receipt_preserves_isolation
  run_case bin http::write_ack::process_tests::order::competing_connection_is_refused_while_synced_receipt_is_in_transit
  if [[ $mode == windows ]]; then exit 0; fi
  run_case bin http::write_ack::process_tests::order::separate_connections_cannot_ack_inverted_same_point_writes
  run_case bin http::write_ack::process_tests::order::asymmetric_histories_reject_before_primary_append_even_after_reopen
  run_case bin http::write_ack::process_tests::order::uncertain_tail_blocks_unrelated_writes_until_exact_repair
  run_case bin http::write_ack::process_tests::order::cancelled_confirmation_pins_the_primary_until_exchange_finishes
  run_case bin http::write_ack::process_tests::order::stale_receiver_preparation_cannot_append_after_a_different_batch
  if [[ $mode == order ]]; then exit 0; fi
  run_case store store::tests::replica::torn_replica_frame_recovers_both_rows_and_key_or_neither
  run_case store store::tests::replica::checkpoint_manifest_rename_preserves_original_replica_lsn
  run_case store store::tests::replica::concurrent_replica_retries_publish_one_frame
  run_case store store::tests::replica::legacy_stream_with_samples_cannot_guess_a_retry_identity
  run_case store store::tests::replica::full_receipt_index_keeps_old_results_and_rejects_new_keys
  run_case bin http::write_ack::process_tests::lost_reply_reopen_reuses_original_receipt_and_rejects_conflict
  run_case bin http::write_ack::process_tests::synced_fence_sigkill_before_checkpoint_rejects_cached_receipt
  if [[ $mode == retry ]]; then exit 0; fi
  run_case lib replica::tests::wire_receipt_must_match_member_disk_batch_digest_epoch_and_durable_range
  run_case bin http::write_ack::process_tests::http_waits_for_process_and_rechecks_authority
  run_case bin http::write_ack::process_tests::http_rejects_failed_sync_wrong_member_disk_and_fenced_epoch
fi
if [[ $mode != engine ]]; then
  export HOURWING_ACKCHECK="$evidence/ackcheck"
  (
    if [[ -n ${ACKCHECK_MODULE:-} ]]; then
      cd "$ACKCHECK_MODULE"
    else
      : "${ACKCHECK_CHECKOUT:?set the strict checkout or verified source module}"
      cd "$ACKCHECK_CHECKOUT"
      unset GIT_DIR GIT_WORK_TREE GIT_COMMON_DIR GIT_INDEX_FILE GIT_OBJECT_DIRECTORY GIT_ALTERNATE_OBJECT_DIRECTORIES
      tree=$(GIT_ALLOW_PROTOCOL= GIT_NO_LAZY_FETCH=1 git --no-replace-objects rev-parse --verify 'HEAD^{tree}')
      case "$tree" in
        33a90ae1ab0daf723e2e2f8467be482c13bc6874) ;; # Original baseline 033e145.
        5fc97c5725b62bdabee395090c9e2735a5d9b704) ;; # Original baseline 2c7a0dd.
        *) echo "unexpected ackcheck baseline tree: $tree" >&2; exit 2 ;;
      esac
      sha256sum --check --strict <<'ACK_INPUTS'
b108cb5badd1d2e3045a67225ba1d483f464e2ddb044856b246170d983b2ce1d  tools/ackcheck/README.md
5578191f354a9114624b0d8af2dea54f8e401b2cac281c86914291d57e501588  tools/ackcheck/ackcheck_test.go
d83041eb69238e2f180dde25d9b918a32e64403348d2b3391a777c6d8bc36492  tools/ackcheck/main.go
686fcb359877b2e1e7705db9f89dede9064d016803c8a8f3f336a12f25a04120  tools/ackcheck/verify.go
c9198fbf557816336f51f9b21a2f68c25540106e3efda56fbef55e464d952933  tools/ackcheck/go.mod
43ceae24647e5626c9c017d87bd5bbb76f96fc661f27061594c8214945b0f73d  tools/ackcheck/go.sum
ACK_INPUTS
      cd tools/ackcheck
    fi
    sha256sum --check --strict <<'COMPILED_INPUTS'
43c7205089c3ee65d271013cb4d1013bed7f0c164372730064e1f39bd64eae9b  fault.go
c9198fbf557816336f51f9b21a2f68c25540106e3efda56fbef55e464d952933  go.mod
43ceae24647e5626c9c017d87bd5bbb76f96fc661f27061594c8214945b0f73d  go.sum
79a49887d5c2bac21888ff0c167b0892e8fc19faa6a1f92eb705bf68d59b0890  ledger.go
d83041eb69238e2f180dde25d9b918a32e64403348d2b3391a777c6d8bc36492  main.go
4fe3928e9fdb7bfcdad3b904c6e213fb3ab7f4ed20b86279fb36e8042b1bb314  model.go
fd3282387cc067404ee018284700c354548de6244f1b276325b3d44457f6c299  reader.go
686fcb359877b2e1e7705db9f89dede9064d016803c8a8f3f336a12f25a04120  verify.go
169e4044fe0f6ab0ab4d0149b701469b12cfc0d8d1a23de20a5d98d84b4d2288  writer.go
COMPILED_INPUTS
    export GOTOOLCHAIN=local GOWORK=off GOPROXY=off GOSUMDB=off GOMAXPROCS=1 GOFLAGS=
    go version
    go build -buildvcs=false -mod=readonly -p=1 -o "$HOURWING_ACKCHECK" fault.go ledger.go main.go model.go reader.go verify.go writer.go
  )
  run_case bin http::write_ack::process_tests::independent_ledger_checks_both_cold_exports ignored
fi
if [[ $mode == all ]]; then
  timeout 45m rustup run 1.88.0 cargo test --locked --offline -j1 --workspace -- --test-threads=1 2>&1 | tee "$evidence/workspace.log"
  timeout 45m rustup run 1.88.0 cargo clippy --locked --offline -j1 --workspace --all-targets -- -D warnings 2>&1 | tee "$evidence/clippy.log"
fi
