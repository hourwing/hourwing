#!/usr/bin/env bash
# Run one v4 acceptance stage on a prepared Linux host. Logs stay in the evidence directory.
set -euo pipefail
stage=${1:-all}
case "$stage" in manifest|enrollment|checkpoint|wire|all) ;; *) echo 'expected manifest, enrollment, checkpoint, wire or all' >&2; exit 2 ;; esac
[[ $(uname -s) == Linux ]] || { echo 'Linux required' >&2; exit 2; }
engine=$(cd "$(dirname "$0")/../.." && pwd -P)
root=$(cd "${EVIDENCE_ROOT:?set an existing private evidence directory}" && pwd -P)
evidence=$(mktemp -d "$root/v4-$stage.XXXXXXXX")
export CARGO_NET_OFFLINE=true CARGO_BUILD_JOBS=1
cd "$engine"
echo "evidence $evidence"

exact() {
  local package=$1 target=$2 name=$3
  local log="$evidence/${name##*::}.log"
  local -a args=(--lib)
  if [[ $target == bin ]]; then args=(--bin hourwing); fi
  printf 'START\t%s\n' "$name" | tee -a "$evidence/cases.tsv"
  timeout 30m rustup run 1.88.0 cargo test --locked --offline -j1 -p "$package" "${args[@]}" "$name" \
    -- --exact --test-threads=1 --show-output 2>&1 | tee "$log"
  grep -Fxq "test $name ... ok" "$log"
  grep -Eq '^test result: ok\. 1 passed; 0 failed; 0 ignored;' "$log"
  printf 'PASS\t%s\n' "$name" | tee -a "$evidence/cases.tsv"
}

members=store::tests::replica::membership
process=http::write_ack::process_tests
if [[ $stage == manifest || $stage == all ]]; then
  exact hourwing-engine lib manifest::v4_tests::valid_crc_rejects_v4_field_and_version_mismatches
  exact hourwing-engine lib manifest::v4_tests::valid_crc_cannot_authorize_a_legacy_or_replaced_contract
fi
if [[ $stage == enrollment || $stage == all ]]; then
  exact hourwing-engine lib "$members::real_empty_replica_requires_its_original_ordered_members"
  exact hourwing-engine lib "$members::initial_membership_survives_power_loss_before_first_wal_access"
  exact hourwing-engine lib "$members::legacy_scoped_manifests_never_bootstrap_replica_membership"
  exact hourwing-engine lib "$members::real_lock::competing_preregistrations_publish_only_the_flock_winner"
fi
if [[ $stage == checkpoint || $stage == all ]]; then
  exact hourwing-engine lib "$members::checkpoint_fence::checkpointed_v4_fence_preserves_receipt_without_reauthorizing_writes"
  exact hourwing-engine lib store::tests::replica::checkpoint_manifest_rename_preserves_original_replica_lsn
  exact hourwing bin "$process::synced_fence_sigkill_before_checkpoint_rejects_cached_receipt"
fi
if [[ $stage == wire || $stage == all ]]; then
  exact hourwing lib replica::enrollment_tests::enrollment_mismatch_precedes_hello_on_both_roles
  exact hourwing bin "$process::order::legacy_secondary_with_unkeyed_history_is_refused_before_hello"
  exact hourwing bin "$process::order::windows::wire_ready_cannot_authorize_an_append_after_durable_epoch_fence"
fi
printf 'PASS\t%s\n' "$stage" > "$evidence/stage.tsv"
