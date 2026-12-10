"""Reviewed Rust-token edits and independent readback oracles for each supported source layout."""
from dataclasses import dataclass, replace
from textwrap import dedent

CRATE = "engine/crates/hourwing-cluster/"
CP = CRATE + "src/control_plane.rs"
SIM = CRATE + "src/sim_harness.rs"
RT = CRATE + "src/runtime.rs"
PROBE = "p0b_probes"
REVIEW = "g6_review_regressions"
RAFT = "openraft_cp_and_migration"


@dataclass(frozen=True)
class Edit:
    before: str
    after: str


@dataclass(frozen=True)
class Case:
    id: str
    path: str
    edits: tuple
    target: str
    test: str
    assertion: str       # Unique start of the failing assertion within this named function.
    signature: str       # Matched only against its panic body, never compiler or test source.
    witness: str         # Safe transcription; no unrestricted Cargo output goes into receipts.
    controls: tuple = () # Additional untouched upstream tests with the same clean precondition.
    layout: str = "reviewed"


def block(s, indent):
    lines = dedent(s).strip("\n").splitlines()
    return "\n".join(" " * indent + line if line else "" for line in lines)


def probe(id, path, edits, test, assertion, signature, witness, controls=(), layout="reviewed"):
    return Case(id, path, tuple(edits), PROBE, test, assertion, signature, witness, controls, layout)


def upstream(id, path, edits, suite, name, anchor, pattern, witness):
    return Case(id, path, tuple(edits), suite, name, anchor, pattern, witness)


M2_GUARD = block("""
if !t.primary_caught_up || !t.secondary_caught_up {
    return CpResponse::Rejected(
        "cannot retire RetainedSource donor before active pair is dual-covered"
            .into(),
    );
}
""", 16)
M3_GUARD = block("""
if !t.primary_caught_up || !t.secondary_caught_up || t.committed_seq < cutover_seq {
    return CpResponse::Rejected(format!(
        "Inv7 dual-coverage barrier unsatisfied for tablet {}: primary_caught_up={}, secondary_caught_up={}, committed_seq={} (need >= {})",
        tablet_id, t.primary_caught_up, t.secondary_caught_up, t.committed_seq, cutover_seq
    ));
}
""", 16)
M4_PROPOSAL = block("""
let next_epoch = t.allocated_epoch.saturating_add(1);
let resp = self.propose(CpRequest::FailoverTablet {
""", 8)
M5_INSTALL = block("""
if replacement_snapshot.is_none() && !ledger.is_empty() {
    s_node
        .pool_mut()?
        .install_portable_retry_ledger(tid, &ledger)?;
}
""", 16)
M6_INSTALL = block("""
let (header, chunks) = self.export_repair_slice(t, source, range)?;
self.storage_node_mut(target)?
    .pool_mut()?
    .install_logical_slice(&header, &chunks)?;
""", 12)
M6_MILESTONE_INSTALL = block("""
let ms = self
    .storage_node_mut(sec_id)?
    .pool_mut()?
    .install_logical_slice(&hdr, &chunks)?;
if ms.fully_caught_up {
""", 16)
M7_INPUT = block("""
let defs = view.visible_series();
if matches!(
    fence.role,
    TabletRole::Learner
        | TabletRole::RetainedSource
        | TabletRole::FencedIsolate
) {
""", 20)
M7_SIMULATE = block("""
let mut defs = view.visible_series();
if matches!(fence.role, TabletRole::RetainedSource | TabletRole::FencedIsolate) {
    for (&(owner_tablet, id), (owner_scope, labels)) in &self.global_series_identities {
        if owner_tablet == tid && *owner_scope == sid {
            defs.push(SeriesDef::new(
                sid, id, labels.clone(),
                OriginSeq::new(fence.installed_epoch, TabletSeq::FIRST, 0),
            )?);
            break;
        }
    }
}
""", 20)
F1_HEARTBEAT = block("""
if let Ok(grant) =
    self.control_plane
        .process_heartbeat_in_memory(node_id, now, now, &watermarks)
""", 8)
F1_RENEW = block("""
let _ = node.renew_primary_leases(
    self.control_plane.as_ref(),
    node_id,
    self.clock.as_ref(),
    &watermarks,
    watermarks.iter().map(|&(group, tid, _)| (group, tid)),
);
""", 8)
F2_DONOR = block("""
Some(donor_views) => {
    views.extend(donor_views);
    merge_by_origin = true;
}
""", 20)
F3_RETRY = block("""
if ack.deduplicated_from_ledger {
    let committed = self
        .storage_node(primary_id)?
        .pool()?
        .tablet_fence_state(tid)?
        .committed_seq;
""", 12)
F4_WAIT = block("""
if !revoked {
    let silence_rem = vol.silence_remaining_ns(now_mono);
    if silence_rem > 0 {
        return Err(ControlPlaneError::SilenceWindowActive {
            remaining_ns: silence_rem,
        });
    }
""", 12)
F4_DENIAL = block("""
return Err(ControlPlaneError::SilenceWindowActive {
    remaining_ns: silence_rem,
});
""", 20)
F6_DELIVERY = block("""
let batch_res =
    self.execute_coalesced_node_write(node_plan.target_node, &node_plan.sub_batches)?;
""", 12)
F6_REPLAY = block("""
let batch_res = self.execute_coalesced_node_write(node_plan.target_node, &node_plan.sub_batches)
    .or_else(|err| {
        if let (SimHarnessError::Contract(ContractError::LeaseRevoked { .. }), [sb]) =
            (&err, node_plan.sub_batches.as_slice())
        {
            for (&(tid, key), &receipt) in &self.acked_sub_batches {
                if tid == sb.tablet_id && key.scope_id == scope_id && receipt.epoch == sb.epoch {
                    return Ok(vec![(sb.scope_group, tid, receipt, true)]);
                }
            }
        }
        Err(err)
    })?;
""", 12)
F7_CHECK = block("""
t.validate_failover_members(
    new_primary.0,
    new_secondary.map(|n| n.0),
    backfill_cut_seq.0,
)
.map_err(ControlPlaneError::InvalidMutation)?;
""", 8)
F7_NOOP = block("""
if let Err(reason) = t.validate_failover_members(
    new_primary.0, new_secondary.map(|n| n.0), backfill_cut_seq.0,
) {
    if reason == format!("new_primary {} holds no active replica of tablet {}", new_primary.0, tablet_id.0) {
        return Ok((Epoch(t.epoch), catalog.catalog_version));
    }
    return Err(ControlPlaneError::InvalidMutation(reason));
}
""", 8)
# In the older layout the lease checks end immediately before the proposal. Keep the
# complete state-machine proposal and its rejection, changing only delivery of that rejection.
F7_LEGACY = block("""
                        if now_mono.0 < le.last_grant_mono.0.saturating_add(hold_bound) {
                            return Err(ControlPlaneError::OldPrimaryLeaseActive {
                                tablet_id,
                                holder: le.holder,
                            });
                        }
                    }
                }
            }
        }
        let next_epoch = t.allocated_epoch.saturating_add(1);
        let resp = self.propose(CpRequest::FailoverTablet {
            scope_group: scope_group.0,
            tablet_id: tablet_id.0,
            new_epoch: next_epoch,
            new_primary: new_primary.0,
            new_secondary: new_secondary.map(|n| n.0),
            backfill_cut_seq: backfill_cut_seq.0,
            backfill_time_range: backfill_time_range.map(|r| (r.min_ts, r.max_ts)),
            donor_node: donor_node.map(|n| n.0),
            retain_old_donor,
        })?;
""", 8)
F7_LEGACY_REASON = ('"new_primary {} holds no replica of tablet {}; D2 promotes only the '
                    'incumbent primary or the surviving secondary"')
F7_LEGACY_DELIVERY = F7_LEGACY.replace("let resp = self.propose(", "let resp = match self.propose(").replace(
    "})?;", """}) {
            Ok(reply) => reply,
            Err(ControlPlaneError::InvalidMutation(reason))
                if reason == format!(REJECTION, new_primary.0, tablet_id.0) => {
                    return Ok((Epoch(t.epoch), catalog.catalog_version));
                }
            Err(err) => return Err(err),
        };""".replace("REJECTION", F7_LEGACY_REASON))
F8_COLLISION = block("""
for spec in &dedicated_tablets {
    if let Err(msg) = trial.insert_tablet_spec(spec) {
        return CpResponse::Rejected(msg);
    }
}
""", 16)
F8_FORGET = block("""
if let Some(existing) = self.tablets.get_mut(&(spec.scope_group, spec.tablet_id)) {
    existing.allocated_epoch = spec.epoch;
}
""", 24)
F9_BOOT = block("""
if !self.storage_nodes.is_empty() || !self.tablets.is_empty() {
    return CpResponse::Rejected("cluster is already bootstrapped".to_string());
}
""", 16)
HTTP_ASSERT = 'assert!(\n        status == StatusCode::SERVICE_UNAVAILABLE'
HTTP_WITNESS = r'"42".*?, after=200(?: OK)? \{.*?"result":\[\]'
COVERAGE_ERROR = "disk coverage does not certify the current tablet history"

CASES = (
    probe("M01", CP, [
        Edit(block("t.retained_donors.remove(&new_p);\nt.retained_donors.remove(&new_s);", 16), ""),
        Edit(block("""
        t.retained_donors.remove(&new_primary);
        if let Some(sec) = new_secondary {
            t.retained_donors.remove(&sec);
        }
        """, 16), "")],
        "rejoined_secondary_is_removed_from_the_donor_catalog", "assert!(!overlaps,",
        r"M01 rejoined active secondary still listed as donor", "active secondary 2 still in donor catalog"),
    upstream("M02", CP, [Edit(M2_GUARD, "")], RAFT,
        "test_single_node_crashfs_power_cut_failover_backfilling_and_retained_source_recovery",
        "assert!(\n        harness\n            .retire_and_reclaim_retained_donor(",
        r"openraft must forbid retiring RetainedSource donor before active pair is dual-covered",
        "premature donor retirement returned success"),
    probe("M03", CP, [Edit(M3_GUARD, "                let _ = cutover_seq;")],
        "source_survives_missing_post_cutover_confirmations", "assert!(reclaim.is_err() && kept,",
        r"M03 reclaim=Ok\(\(\)\) kept=false", "reclaim succeeded and source disappeared"),
    probe("M04", CP, [Edit(M4_PROPOSAL, M4_PROPOSAL.replace("t.allocated_epoch.saturating_add(1)", "t.epoch"))],
        "replacement_advances_the_allocated_epoch", "assert!(matches!(&reply,",
        r'M04 replacement=Err\(ControlPlane\(InvalidMutation\("new_epoch 1 must exceed allocated_epoch 1"\)\)\)',
        "proposal reused epoch 1 and Raft refused it"),
    probe("M05", SIM, [Edit(M5_INSTALL, "                let _ = ledger;")],
        "new_secondary_inherits_the_committed_retry_before_history_repair", "assert!(found == 1 && exact,",
        r'M05 tag=9 copies=0 same_receipt_and_payload=false',
        "new secondary ledger contained 0 matching receipts, expected 1",
        ((REVIEW, "retry_on_second_successor_before_backfill"),), layout="enrollment_with_snapshot"),
    probe("M06", SIM, [Edit(M6_INSTALL, block("""
        let (header, chunks) = self.export_repair_slice(t, source, range)?;
        drop((header, chunks));
        """, 12))],
        "completed_backfill_contains_the_acknowledged_point_on_the_secondary", "assert!(matches!(repair,",
        r'M06 repair=Err\(Contract\(InvalidArgument\("' + COVERAGE_ERROR + r'"\)\)\) disk_full=false catalog_full=false point=false',
        "coverage certificate refused the uninstalled slice, disk and catalog both incomplete", layout="verified_disk_coverage"),
    probe("M07", SIM, [Edit(M7_INPUT, M7_INPUT.replace("                    let defs = view.visible_series();", M7_SIMULATE))],
        "retained_role_observations_agree_with_the_owners_public_view", "assert!(checked.is_ok(),",
        r'M07 actual_empty=true check=Err\(InvariantViolation \{ invariant: "Inv8CommittedOnlyVisibility", details: "NodeId\(2\) TabletId\(1\) in role RetainedSource exposed 1 series on public ReadView"',
        "real same-scope public view empty, modeled observation counted 1, Inv8 fired", layout="same_scope_simulated_observation"),
    upstream("M08", CP, [Edit("g.silence_ready_at().0.saturating_sub(now_mono.0)",
        "g.silence_ready_at().0.saturating_sub(9_000_000_000).saturating_sub(now_mono.0)")],
        RAFT, "test_partitioned_openraft_leader_quorum_lease_stop_and_d3_silence_window",
        "assert_eq!(\n        rem0, expected_silence,", r"newly elected L2 in term \d+ must start full D3 crystal-drift silence window \(9181818182 ns\)\s+left: 181818182\s+right: 9181818182",
        "observed D3 181818182 ns, expected 9181818182 ns"),
    upstream("F01", RT, [Edit(F1_HEARTBEAT, F1_HEARTBEAT.replace("&watermarks)", "&watermarks[..0])"))],
        REVIEW, "http_read_after_raft_election_preserves_the_last_acked_sample", HTTP_ASSERT,
        "before=.*?" + HTTP_WITNESS, "same query read 42 before election and returned HTTP 200 with zero rows after it"),
    upstream("F02", RT, [Edit(F2_DONOR, F2_DONOR.replace("views.extend(donor_views);", "drop(donor_views);"))],
        REVIEW, "http_gap_with_a_healthy_donor_returns_complete_data_or_an_error", HTTP_ASSERT,
        "the healthy donor holds 42, before=.*?" + HTTP_WITNESS, "authorized donor view opened, known 42 absent from HTTP 200 result"),
    upstream("F03", SIM, [Edit(F3_RETRY, F3_RETRY.replace(".committed_seq;", ".durable_seq;"))],
        REVIEW, "retry_cannot_ack_a_primary_only_wal_record", "assert!(\n        retry.is_err(),",
        r"secondary still offline, committed=0, retry=Ok\(ClusterWriteReceipt .*?tablet_seq: TabletSeq\(1\)",
        "offline secondary, committed 0, retry advertised success for seq 1"),
    probe("F04", CP, [Edit(F4_WAIT, F4_WAIT.replace(F4_DENIAL,
        "                    return Ok((Epoch(t.epoch), catalog.catalog_version));"))],
        "planned_move_has_no_success_receipt_during_election_silence", "assert!(observed.is_none() && actual == mv.",
        r"F04 observed=Some\(Epoch\(1\)\) catalog_epoch=1",
        "cutover returned success during silence, both reply and actual catalog stayed at epoch 1",
        ((REVIEW, "planned_cutover_observes_silence_after_a_control_plane_election"),)),
    probe("F05", CP, [Edit("if ms.committed_seq < required {", "if t.committed_seq.max(ms.committed_seq) < required {")],
        "coverage_at_zero_cannot_release_a_source_at_cut_one", "assert!(!accepted && !reclaimed && kept,",
        r"F05 reported=true reclaimed=true source_kept=false", "seq 0 report accepted at cut 1, source removed"),
    probe("F06", SIM, [Edit(F6_DELIVERY, F6_REPLAY)],
        "cached_write_has_no_old_epoch_ack_after_configuration_commit", "assert!(observed.is_none_or(",
        r"F06 observed=Some\(Epoch\(1\)\) active=Epoch\(2\) old_disk=TabletSeq\(1\)",
        "delivery reused a same-scope epoch 1 receipt after epoch 2, old disk stayed at seq 1",
        ((REVIEW, "stale_router_cannot_ack_after_raft_commit_before_fences_arrive"),)),
    probe("F07", CP, [Edit(F7_CHECK, F7_NOOP)],
        "empty_replica_nomination_cannot_report_a_new_primary", "assert!(observed.is_none() && actual == P.0,",
        r"F07 reported=Some\(NodeId\(3\)\) catalog_primary=1", "nomination returned success for empty node 3, actual primary stayed 1",
        ((REVIEW, "failover_cannot_promote_a_node_without_a_replica"),), layout="preflight_rejection"),
    probe("F08", CP, [Edit(F8_COLLISION, F8_COLLISION.replace("                        return CpResponse::Rejected(msg);",
        F8_FORGET + "\n                        return CpResponse::Rejected(msg);"))],
        "rejected_single_scope_allocation_preserves_the_reserved_tablets_epoch", "assert_eq!(allocated, epoch.0,",
        r"F08 rejected allocation changed the epoch high-water mark\s+left: 1\s+right: 2",
        "duplicate allocation refused, advertised epoch high-water regressed from 2 to 1"),
    upstream("F09", CP, [Edit(F9_BOOT, F9_BOOT.replace("                    return CpResponse::Rejected",
        "                    self.default_shared_k = shared_shuffle_k;\n                    return CpResponse::Rejected"))],
        REVIEW, "rejected_bootstrap_preserves_catalog", "assert_eq!(\n        (\n            after.catalog_version,",
        r'assertion `left == right` failed\s+left: \((?P<v>\d+), 2, (?P<nodes>\{[1-3true:, ]+\})\)\s+right: \((?P=v), 1, (?P=nodes)\)',
        "same version and member map, rejected bootstrap changed k from 1 to 2"),
)

# Each candidate must match exactly one complete layout. The selected signature belongs
# to that layout only. A missing or duplicated location is recorded before any Rust run.
_cases = {c.id: c for c in CASES}
ALTERNATES = {
    "F01": (replace(_cases["F01"], layout="read_renewal_watermarks",
                    edits=(Edit(F1_RENEW, F1_RENEW.replace("&watermarks,", "&watermarks[..0],")),)),),
    "M05": (replace(_cases["M05"], layout="plain_enrollment",
                    edits=(Edit(M5_INSTALL.replace("replacement_snapshot.is_none() && ", ""),
                                "                let _ = ledger;"),)),),
    "M06": (replace(_cases["M06"], layout="milestone_after_slice",
                    edits=(Edit(M6_MILESTONE_INSTALL, "                let _ = (hdr, chunks);\n                {"),),
                    signature=r"M06 repair=Ok\(1\) disk_full=false catalog_full=true point=false",
                    witness="milestone accepted, catalog marked full, disk incomplete and acknowledged point absent"),),
    "F07": (replace(_cases["F07"], layout="applied_rejection",
                    edits=(Edit(F7_LEGACY, F7_LEGACY_DELIVERY),)),),
}
