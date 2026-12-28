// SPDX-License-Identifier: Apache-2.0
//! Gate `M1-G8` criterion `G8-5`: deterministic membership operations (`join`, `drain`, `remove`,
//! and rebalance) under continuous writes, reusing the `M1-G6` product state machine
//! (`DiskClusterSimHarness` + `OpenRaftControlPlane` + `PersistentTabletPool<CrashFs, SimClock>`)
//! and seed utilities.
//!
//! # Architecture Capability Audit (without modifying engine or control plane)
//!
//! - **Supported end-to-end on real `DiskClusterSimHarness`:**
//!   - `SetNodeDrain { draining: true | false }` via `openraft`;
//!   - RF=2 drain safety boundary (rejects draining below 2 non-draining nodes and unknown nodes);
//!   - live tablet evacuation off a drained node onto the 2 surviving non-draining peers using
//!     `BeginRebalance` -> D5 5-step migration with in-flight foreground writes, stale-router write
//!     checks (`Inv1`), cross-migration retry idempotency (`Inv6`), and `FinishExpansion`;
//!   - zero-failover `planned_stop_node` + `reboot_crashed_node` of a fully evacuated drained node
//!     under continuous writes;
//!   - undrain + rebalance back onto the returning node under continuous writes;
//!   - control-plane partitions (`IsolateLeader`, `IsolateFollower`, `CutLeaderLink`, `Heal`)
//!     interleaved with drain, evacuation, undrain, and rebalance.
//!
//! - **Currently blocked for true 4..6-node disk-backed `join` and `remove` (witnessed below):**
//!   1. `DiskClusterSimHarness` hardcodes 3 `DiskStorageNode`s (`NodeId(1..=3)`); `nodes` and
//!      `DiskStorageNode::open_fresh` are private with no public `join_storage_node` /
//!      `remove_storage_node` harness API (and `promote_tenant_to_dedicated_group` /
//!      `failover_tablets_from_crashed_node` hardcode `[1, 2, 3]`). `CpRequest::BeginExpansion`
//!      for `NodeId(4)` commits in `openraft`, but `storage_node(NodeId(4))` and
//!      `migration_step1_register_learner(..., NodeId(4))` immediately fail with
//!      `ContractError::InvalidArgument("unknown storage node_id")`.
//!   2. `OpenRaftCluster` hardcodes 3 voters (`1, 2, 3`) and exposes no public Raft
//!      `add_learner` / `change_membership` (voter relocation) API, so `RemoveStorageNode` on a
//!      3-node cluster is always rejected by `CpReplicatedCatalog::remove_storage_node` because
//!      every member is an active Raft voter (and at the 3-node floor).
//!
//! Environment (for [`g8_5_seeded_membership_fault_matrix`]):
//! - `HOURWING_G8_5_SEEDS` (default 16) and `HOURWING_G8_5_SEED_START` (default 0)
//! - `HOURWING_G8_5_STEPS` (default 24)
//! - `HOURWING_G8_5_RECEIPT` writes a JSON receipt to that path
//! - `HOURWING_G8_5_TRACE=1` prints every step of every seed
//! - `HOURWING_G8_5_STOP_ON_FAILURE=1` stops after the first failing seed

use super::*;
use hourwing_cluster::control_plane::{
    CpReplicatedCatalog, CpRequest, CpResponse, StorageExpansion,
};
use hourwing_cluster::types::ControlPlaneError;
use hourwing_tablet_contract::ContractError;

const G8_5_FIXED_SEEDS: [u64; 4] = [8500, 8501, 8502, 8503];

fn catalog_snapshot(run: &SeedRun) -> Result<CpReplicatedCatalog, SimHarnessError> {
    Ok(run
        .harness
        .control_plane()
        .active_leader()?
        .store()
        .catalog_snapshot())
}

fn catalog_is_settled(cat: &CpReplicatedCatalog) -> bool {
    cat.storage_nodes.values().all(|&healthy| healthy)
        && cat.tablets.values().all(|t| {
            t.primary_is_verified_through_committed()
                && t.secondary_is_verified_through_committed()
                && t.retained_donors.is_empty()
                && t.active_migration.is_none()
                && t.allocated_epoch == t.epoch
        })
}

fn expect_invalid_mutation(
    res: Result<CpResponse, ControlPlaneError>,
    expected_substr: &str,
    context: &str,
) -> Result<(), SimHarnessError> {
    match res {
        Err(ControlPlaneError::InvalidMutation(msg)) if msg.contains(expected_substr) => Ok(()),
        other => Err(violation(
            "G85MembershipSafetyBoundary",
            format!(
                "{context}: expected InvalidMutation containing {expected_substr:?}, got {other:?}"
            ),
        )),
    }
}

/// Checks membership and RF=2 invariants on top of `DiskClusterSimHarness::verify_all_invariants`.
fn assert_membership_safety_invariants(
    run: &SeedRun,
    expected_drained: Option<NodeId>,
) -> Result<(), SimHarnessError> {
    let cat = catalog_snapshot(run)?;
    if cat.storage_nodes.len() < 3 {
        return Err(violation(
            "G85MinStorageNodes",
            format!(
                "active storage_nodes dropped below 3: {:?}",
                cat.storage_nodes
            ),
        ));
    }
    let non_draining = cat
        .storage_nodes
        .keys()
        .filter(|id| !cat.draining_nodes.contains(id))
        .count();
    if non_draining < 2 {
        return Err(violation(
            "G85Rf2DrainFloor",
            format!(
                "non-draining storage nodes dropped below 2: storage_nodes={:?} draining={:?}",
                cat.storage_nodes, cat.draining_nodes
            ),
        ));
    }
    for &draining_id in &cat.draining_nodes {
        if !cat.storage_nodes.contains_key(&draining_id) {
            return Err(violation(
                "G85DrainingSubsetOfStorageNodes",
                format!("draining node {draining_id} is not in storage_nodes"),
            ));
        }
    }
    for &removed_id in &cat.removed_nodes {
        if cat.storage_nodes.contains_key(&removed_id) || cat.draining_nodes.contains(&removed_id) {
            return Err(violation(
                "G85TombstoneDisjoint",
                format!("removed node {removed_id} reappeared in active or draining sets"),
            ));
        }
    }
    if let Some(node) = expected_drained {
        if !cat.draining_nodes.contains(&node.0) {
            return Err(violation(
                "G85DrainStateConsistent",
                format!(
                    "expected {node:?} in draining_nodes, got {:?}",
                    cat.draining_nodes
                ),
            ));
        }
    } else if !cat.draining_nodes.is_empty() {
        return Err(violation(
            "G85DrainStateConsistent",
            format!(
                "expected empty draining_nodes, got {:?}",
                cat.draining_nodes
            ),
        ));
    }

    for t in cat.tablets.values() {
        let Some(sec) = t.secondary else {
            return Err(violation(
                "G85Rf2ReplicaPairIntact",
                format!("tablet {} lost RF=2 secondary", t.tablet_id),
            ));
        };
        if t.primary == 0 || sec == 0 || t.primary == sec {
            return Err(violation(
                "G85Rf2ReplicaPairIntact",
                format!(
                    "tablet {} has invalid pair ({}, {sec})",
                    t.tablet_id, t.primary
                ),
            ));
        }
        if cat.removed_nodes.contains(&t.primary)
            || cat.removed_nodes.contains(&sec)
            || t.retained_donors
                .keys()
                .any(|id| cat.removed_nodes.contains(id))
        {
            return Err(violation(
                "G85TombstoneUnreferenced",
                format!(
                    "tablet {} still references tombstoned node(s): primary={} secondary={sec} donors={:?}",
                    t.tablet_id, t.primary, t.retained_donors
                ),
            ));
        }
    }
    Ok(())
}

/// Asserts that `node` holds zero active tablets, zero retained donors, zero active migrations
/// in `openraft`, and zero registered tablets in its on-disk `PersistentTabletPool` (when online).
fn assert_node_fully_evacuated(run: &SeedRun, node: NodeId) -> Result<(), SimHarnessError> {
    let cat = catalog_snapshot(run)?;
    if !cat.draining_nodes.contains(&node.0) {
        return Err(violation(
            "G85EvacuatedNodeMustBeDraining",
            format!("{node:?} is not marked draining in catalog"),
        ));
    }
    for t in cat.tablets.values() {
        let referenced = t.primary == node.0
            || t.secondary == Some(node.0)
            || t.retained_donors.contains_key(&node.0)
            || t.active_migration.as_ref().is_some_and(|m| {
                m.source_node == node.0 || m.target_node == node.0 || m.companion_node == node.0
            });
        if referenced {
            return Err(violation(
                "G85DrainEvacuationIncomplete",
                format!(
                    "drained {node:?} still referenced by tablet {}",
                    t.tablet_id
                ),
            ));
        }
    }
    if let Ok(pool) = run.harness.storage_node(node).and_then(|n| n.pool()) {
        for t in cat.tablets.values() {
            let tid = TabletId(t.tablet_id);
            if pool.tablet_fence_state(tid).is_ok() {
                return Err(violation(
                    "G85DrainDiskReplicaLeaked",
                    format!("drained {node:?} still holds physical replica {tid:?} on CrashFs"),
                ));
            }
        }
    }
    Ok(())
}

fn tablets_touching_node(
    cat: &CpReplicatedCatalog,
    node: NodeId,
) -> Vec<(ScopeGroupId, TabletId, bool)> {
    cat.tablets
        .values()
        .filter_map(|t| {
            if t.primary == node.0 {
                Some((ScopeGroupId(t.scope_group), TabletId(t.tablet_id), true))
            } else if t.secondary == Some(node.0) {
                Some((ScopeGroupId(t.scope_group), TabletId(t.tablet_id), false))
            } else {
                None
            }
        })
        .collect()
}

fn write_step(run: &mut SeedRun) -> Result<Outcome, SimHarnessError> {
    let out = run.write()?;
    run.ts += STEP_MS;
    Ok(out)
}

#[derive(Default)]
struct DeterministicDrainCounts {
    writes_effective: u64,
    writes_rejected: u64,
    stale_router_writes: u64,
    retry_writes_effective: u64,
    strong_reads_effective: u64,
    drains_effective: u64,
    undrains_effective: u64,
    evacuation_migrations_effective: u64,
    rebalance_back_migrations_effective: u64,
    rebalance_plans_completed: u64,
    evacuated_planned_stops_zero_failover: u64,
    safety_rejections: u64,
}

/// Executes a full real `BeginRebalance` -> D5 5-step migration (with continuous foreground writes
/// interleaved across Learner registration, slice export, and cutover) -> `FinishExpansion` cycle.
#[allow(clippy::too_many_arguments)]
fn run_rebalance_migration_with_writes(
    run: &mut SeedRun,
    sg: ScopeGroupId,
    tid: TabletId,
    source: NodeId,
    dest: NodeId,
    migrating_primary: bool,
    pre_export_writes: usize,
    post_export_writes: usize,
    do_stale_router_probe: bool,
    do_post_cutover_write: bool,
    do_retry_probe: bool,
    check_busy_guard: bool,
    expected_drained: Option<NodeId>,
    counts: &mut DeterministicDrainCounts,
) -> Result<(), SimHarnessError> {
    let cat = catalog_snapshot(run)?;
    let plan = StorageExpansion {
        node: dest.0,
        primaries: if migrating_primary {
            BTreeSet::from([tid.0])
        } else {
            BTreeSet::new()
        },
        secondaries: if migrating_primary {
            BTreeSet::new()
        } else {
            BTreeSet::from([tid.0])
        },
    };
    let resp = run
        .harness
        .control_plane()
        .active_leader()?
        .propose(CpRequest::BeginRebalance {
            version: cat.catalog_version,
            plan: plan.clone(),
        })?;
    assert!(matches!(resp, CpResponse::CatalogVersion(_)));

    if check_busy_guard {
        let cur_ver = catalog_snapshot(run)?.catalog_version;
        let busy =
            run.harness
                .control_plane()
                .active_leader()?
                .propose(CpRequest::BeginRebalance {
                    version: cur_ver,
                    plan,
                });
        expect_invalid_mutation(
            busy,
            "stale or invalid rebalance placement",
            "concurrent BeginRebalance while rebalance active",
        )?;
        counts.safety_rejections += 1;
    }

    let session = run
        .harness
        .migration_step1_register_learner(sg, tid, source, dest)?;
    let stale_router = run.harness.router().clone();

    for _ in 0..pre_export_writes {
        match write_step(run)? {
            Outcome::Effective => counts.writes_effective += 1,
            Outcome::Rejected => counts.writes_rejected += 1,
            Outcome::Noop => {}
        }
        run.harness.verify_all_invariants()?;
    }

    let slice = run.harness.migration_step2_export_slice(&session)?;

    for _ in 0..post_export_writes {
        match write_step(run)? {
            Outcome::Effective => counts.writes_effective += 1,
            Outcome::Rejected => counts.writes_rejected += 1,
            Outcome::Noop => {}
        }
    }

    run.harness
        .migration_step3_install_slice_and_catchup_tail(&session, slice.as_ref())?;
    run.harness
        .migration_step4_revoke_lease_and_cutover(&session)?;

    if do_stale_router_probe {
        let _ = run.stale_router_write(stale_router)?;
        run.ts += STEP_MS;
        counts.stale_router_writes += 1;
    }

    if do_post_cutover_write {
        match write_step(run)? {
            Outcome::Effective => counts.writes_effective += 1,
            Outcome::Rejected => counts.writes_rejected += 1,
            Outcome::Noop => {}
        }
    }

    if do_retry_probe {
        let retry_out = run.retry_write()?;
        if retry_out != Outcome::Effective {
            return Err(violation(
                "Inv6CrossFailoverIdempotency",
                format!("expected effective retry_write after cutover, got {retry_out:?}"),
            ));
        }
        counts.retry_writes_effective += 1;
    }

    run.harness
        .migration_step5_verify_coverage_and_reclaim_source(&session, true)?;

    let finish = run
        .harness
        .control_plane()
        .active_leader()?
        .propose(CpRequest::FinishExpansion { node: dest.0 })?;
    assert!(matches!(finish, CpResponse::CatalogVersion(_)));
    counts.rebalance_plans_completed += 1;

    run.tick()?;
    run.harness.verify_all_invariants()?;
    assert_membership_safety_invariants(run, expected_drained)?;
    Ok(())
}

/// Deterministic fixed-seed M1-G8-5 coverage on `[8500, 8501, 8502, 8503]`:
/// continuous writes -> drain + RF=2/voter safety boundaries -> live D5 evacuation with in-flight
/// writes -> zero-failover planned stop & reboot of evacuated node -> undrain -> rebalance back ->
/// full ledger readback and `Inv1`–`Inv10` verification.
#[test]
fn g8_5_drain_evacuate_undrain_rebalance_under_continuous_writes() {
    let mut totals = DeterministicDrainCounts::default();
    let mut total_acked_samples = 0u64;

    for seed in G8_5_FIXED_SEEDS {
        let mut run = SeedRun::new(seed, Profile::V2).expect("bootstrap G8-5 fixed seed");
        let target = NODES[(seed as usize) % NODES.len()];
        let other = NODES[((seed as usize) + 1) % NODES.len()];

        // Phase A: Pre-drain continuous writes + strong read.
        for _ in 0..6 {
            assert_eq!(
                write_step(&mut run).expect("pre-drain write"),
                Outcome::Effective
            );
            totals.writes_effective += 1;
            run.tick().expect("tick");
            run.harness.verify_all_invariants().expect("invariants");
        }
        assert_eq!(
            run.strong_read().expect("pre-drain strong read"),
            Outcome::Effective
        );
        totals.strong_reads_effective += 1;

        // Phase B: Drain `target` + real product safety boundaries.
        let drain_resp = run
            .harness
            .control_plane()
            .active_leader()
            .expect("leader")
            .propose(CpRequest::SetNodeDrain {
                node_id: target.0,
                draining: true,
            })
            .expect("drain target");
        assert!(matches!(drain_resp, CpResponse::CatalogVersion(_)));
        totals.drains_effective += 1;
        assert_membership_safety_invariants(&run, Some(target)).expect("drain invariants");

        // Idempotent re-drain preserves catalog_version.
        let ver_before = catalog_snapshot(&run).expect("cat").catalog_version;
        let idem = run
            .harness
            .control_plane()
            .active_leader()
            .expect("leader")
            .propose(CpRequest::SetNodeDrain {
                node_id: target.0,
                draining: true,
            })
            .expect("idempotent re-drain");
        assert_eq!(idem, CpResponse::CatalogVersion(ver_before));

        // Safety boundary 1: cannot drain a 2nd node on a 3-node cluster (RF=2 floor).
        let rf2_guard = run
            .harness
            .control_plane()
            .active_leader()
            .expect("leader")
            .propose(CpRequest::SetNodeDrain {
                node_id: other.0,
                draining: true,
            });
        expect_invalid_mutation(
            rf2_guard,
            "at least 2 non-draining storage nodes must remain for RF=2",
            "RF=2 drain floor",
        )
        .expect("RF=2 drain floor guard");
        totals.safety_rejections += 1;

        // Safety boundary 2: unknown storage node drain rejected.
        let unknown_guard = run
            .harness
            .control_plane()
            .active_leader()
            .expect("leader")
            .propose(CpRequest::SetNodeDrain {
                node_id: 99,
                draining: true,
            });
        expect_invalid_mutation(
            unknown_guard,
            "unknown storage node 99",
            "unknown node drain",
        )
        .expect("unknown node drain guard");
        totals.safety_rejections += 1;

        // Safety boundary 3: active Raft voter removal rejected even when draining.
        let voter_guard = run
            .harness
            .control_plane()
            .active_leader()
            .expect("leader")
            .propose(CpRequest::RemoveStorageNode { node_id: target.0 });
        expect_invalid_mutation(
            voter_guard,
            "node is an active Raft voter",
            "active voter remove guard",
        )
        .expect("active voter remove guard");
        totals.safety_rejections += 1;

        // Phase C: Evacuate every tablet off `target` under continuous in-flight writes.
        loop {
            let cat = catalog_snapshot(&run).expect("cat");
            let remaining = tablets_touching_node(&cat, target);
            let Some((sg, tid, migrating_primary)) = remaining.first().copied() else {
                break;
            };
            let t = &cat.tablets[&(sg.0, tid.0)];
            let dest = NODES
                .into_iter()
                .find(|n| n.0 != t.primary && Some(n.0) != t.secondary)
                .expect("unique non-draining destination");
            run_rebalance_migration_with_writes(
                &mut run,
                sg,
                tid,
                target,
                dest,
                migrating_primary,
                2,
                1,
                true,
                true,
                true,
                true,
                Some(target),
                &mut totals,
            )
            .expect("evacuate tablet under continuous writes");
            totals.evacuation_migrations_effective += 1;
        }
        assert_node_fully_evacuated(&run, target).expect("drained node fully evacuated");

        // Phase D: Maintenance planned stop of fully evacuated `target` (0 failovers, 0 write loss).
        let transitioned = run
            .harness
            .planned_stop_node(target)
            .expect("planned stop of evacuated node");
        assert!(
            transitioned.is_empty(),
            "seed {seed}: stopping evacuated {target:?} must require 0 tablet failovers, got {transitioned:?}"
        );
        totals.evacuated_planned_stops_zero_failover += 1;
        run.crashed = Some(target);
        run.planned_down = true;

        for _ in 0..4 {
            assert_eq!(
                write_step(&mut run).expect("write while evacuated node stopped"),
                Outcome::Effective
            );
            totals.writes_effective += 1;
            run.tick().expect("tick");
            run.harness.verify_all_invariants().expect("invariants");
        }
        assert_eq!(
            run.strong_read()
                .expect("strong read while evacuated node stopped"),
            Outcome::Effective
        );
        totals.strong_reads_effective += 1;
        let _ = run.compact().expect("compact while evacuated node stopped");

        let recovered = run
            .harness
            .reboot_crashed_node(target)
            .expect("reboot evacuated node");
        assert!(
            recovered.is_empty(),
            "seed {seed}: evacuated {target:?} must have 0 leftover tablets on reboot"
        );
        run.crashed = None;
        run.planned_down = false;

        for _ in 0..2 {
            assert_eq!(
                write_step(&mut run).expect("post-reboot write"),
                Outcome::Effective
            );
            totals.writes_effective += 1;
            run.tick().expect("tick");
            run.harness.verify_all_invariants().expect("invariants");
        }

        // Phase E: Undrain `target` and rebalance 1 primary + 1 secondary back under writes.
        let undrain = run
            .harness
            .control_plane()
            .active_leader()
            .expect("leader")
            .propose(CpRequest::SetNodeDrain {
                node_id: target.0,
                draining: false,
            })
            .expect("undrain target");
        assert!(matches!(undrain, CpResponse::CatalogVersion(_)));
        totals.undrains_effective += 1;
        assert_membership_safety_invariants(&run, None).expect("post-undrain invariants");

        for move_primary in [true, false] {
            let cat = catalog_snapshot(&run).expect("cat");
            let (sg, tid, source) = cat
                .tablets
                .values()
                .find(|t| t.primary != target.0 && t.secondary != Some(target.0))
                .map(|t| {
                    let src = if move_primary {
                        NodeId(t.primary)
                    } else {
                        NodeId(t.secondary.expect("RF=2 secondary"))
                    };
                    (ScopeGroupId(t.scope_group), TabletId(t.tablet_id), src)
                })
                .expect("tablet available to rebalance back onto target");
            run_rebalance_migration_with_writes(
                &mut run,
                sg,
                tid,
                source,
                target,
                move_primary,
                1,
                1,
                false,
                false,
                true,
                false,
                None,
                &mut totals,
            )
            .expect("rebalance tablet back onto undrained node");
            totals.rebalance_back_migrations_effective += 1;
        }

        let final_cat = catalog_snapshot(&run).expect("final cat");
        let touched = tablets_touching_node(&final_cat, target);
        assert_eq!(
            touched.len(),
            2,
            "seed {seed}: expected 2 tablets rebalanced back onto {target:?}, got {touched:?}"
        );
        assert!(touched.iter().any(|(_, _, is_p)| *is_p));
        assert!(touched.iter().any(|(_, _, is_p)| !*is_p));
        assert!(final_cat.expansion.is_none());

        // Phase F: Full restore + client ledger readback.
        run.restore(99).expect("restore");
        run.readback().expect("readback");
        total_acked_samples += run.acked.values().map(|v| v.len() as u64).sum::<u64>();
        run.harness.shutdown().expect("shutdown");
    }

    // Exact expected raw counts across fixed seeds [8500, 8501, 8502, 8503]:
    // Targets: 8500->Node(2)[3], 8501->Node(3)[2], 8502->Node(1)[3], 8503->Node(2)[3] => 11 evacs.
    assert_eq!(totals.drains_effective, 4);
    assert_eq!(totals.undrains_effective, 4);
    assert_eq!(totals.evacuated_planned_stops_zero_failover, 4);
    assert_eq!(totals.evacuation_migrations_effective, 11);
    assert_eq!(totals.rebalance_back_migrations_effective, 8);
    assert_eq!(totals.rebalance_plans_completed, 19);
    assert_eq!(totals.writes_effective, 108);
    assert_eq!(totals.writes_rejected, 0);
    assert_eq!(totals.stale_router_writes, 11);
    assert_eq!(totals.retry_writes_effective, 19);
    assert_eq!(totals.strong_reads_effective, 8);
    assert_eq!(totals.safety_rejections, 23);
    assert!(total_acked_samples >= 108);
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum MembershipOp {
    Write,
    RetryWrite,
    StrongRead,
    Compact,
    DrainNode,
    EvacuateDrainedTablet,
    PlannedStopEvacuated,
    UndrainNode,
    RebalanceOntoNode,
    RebootDrained,
    IsolateLeader,
    IsolateFollower,
    CutLeaderLink,
    Heal,
}

impl MembershipOp {
    fn name(self) -> &'static str {
        match self {
            Self::Write => "write",
            Self::RetryWrite => "retry_write",
            Self::StrongRead => "strong_read",
            Self::Compact => "compact",
            Self::DrainNode => "drain_node",
            Self::EvacuateDrainedTablet => "evacuate_drained_tablet",
            Self::PlannedStopEvacuated => "planned_stop_evacuated",
            Self::UndrainNode => "undrain_node",
            Self::RebalanceOntoNode => "rebalance_onto_node",
            Self::RebootDrained => "reboot_drained",
            Self::IsolateLeader => "isolate_leader",
            Self::IsolateFollower => "isolate_follower",
            Self::CutLeaderLink => "cut_leader_link",
            Self::Heal => "heal",
        }
    }
}

struct MembershipSeedRun {
    run: SeedRun,
    drained: Option<NodeId>,
    evacuated_drains: u64,
    evacuated_stops: u64,
    safety_rejections: u64,
}

impl MembershipSeedRun {
    fn new(seed: u64) -> Result<Self, SimHarnessError> {
        Ok(Self {
            run: SeedRun::new(seed, Profile::V2)?,
            drained: None,
            evacuated_drains: 0,
            evacuated_stops: 0,
            safety_rejections: 0,
        })
    }

    fn has_tablet_on_drained(&self) -> Result<bool, SimHarnessError> {
        let Some(d) = self.drained else {
            return Ok(false);
        };
        let cat = catalog_snapshot(&self.run)?;
        Ok(!tablets_touching_node(&cat, d).is_empty())
    }

    fn pick_op(&mut self) -> Result<MembershipOp, SimHarnessError> {
        let has_on_drained = self.has_tablet_on_drained()?;
        loop {
            let op = match self.run.rng.below(100) {
                0..=24 => MembershipOp::Write,
                25..=30 => MembershipOp::RetryWrite,
                31..=36 => MembershipOp::StrongRead,
                37..=39 => MembershipOp::Compact,
                40..=50 => MembershipOp::DrainNode,
                51..=66 => MembershipOp::EvacuateDrainedTablet,
                67..=74 => MembershipOp::PlannedStopEvacuated,
                75..=81 => MembershipOp::UndrainNode,
                82..=86 => MembershipOp::RebalanceOntoNode,
                87..=92 => MembershipOp::RebootDrained,
                93..=94 => MembershipOp::IsolateLeader,
                95..=96 => MembershipOp::IsolateFollower,
                97 => MembershipOp::CutLeaderLink,
                _ => MembershipOp::Heal,
            };
            let allowed = match op {
                MembershipOp::Write
                | MembershipOp::RetryWrite
                | MembershipOp::StrongRead
                | MembershipOp::Compact => true,
                MembershipOp::DrainNode => self.drained.is_none() && self.run.crashed.is_none(),
                MembershipOp::EvacuateDrainedTablet => {
                    self.drained.is_some() && self.run.crashed.is_none() && has_on_drained
                }
                MembershipOp::PlannedStopEvacuated => {
                    self.drained.is_some() && self.run.crashed.is_none() && !has_on_drained
                }
                MembershipOp::UndrainNode => self.drained.is_some() && self.run.crashed.is_none(),
                MembershipOp::RebalanceOntoNode => {
                    self.drained.is_none() && self.run.crashed.is_none()
                }
                MembershipOp::RebootDrained => self.run.crashed.is_some(),
                MembershipOp::IsolateLeader
                | MembershipOp::IsolateFollower
                | MembershipOp::CutLeaderLink => self.run.partition == Partition::None,
                MembershipOp::Heal => self.run.partition != Partition::None,
            };
            if allowed {
                return Ok(op);
            }
        }
    }

    fn drain_node(&mut self) -> Result<Outcome, SimHarnessError> {
        let target = NODES[self.run.rng.below(3) as usize];
        let other = NODES.into_iter().find(|&n| n != target).expect("peer node");
        let resp =
            self.run
                .harness
                .control_plane()
                .active_leader()?
                .propose(CpRequest::SetNodeDrain {
                    node_id: target.0,
                    draining: true,
                })?;
        assert!(matches!(resp, CpResponse::CatalogVersion(_)));
        self.drained = Some(target);

        // Always verify RF=2 safety floor rejects draining a 2nd node on a 3-node cluster.
        let rf2 =
            self.run
                .harness
                .control_plane()
                .active_leader()?
                .propose(CpRequest::SetNodeDrain {
                    node_id: other.0,
                    draining: true,
                });
        expect_invalid_mutation(
            rf2,
            "at least 2 non-draining storage nodes must remain for RF=2",
            "seeded RF=2 drain floor",
        )?;
        self.safety_rejections += 1;
        Ok(Outcome::Effective)
    }

    fn migrate_one_with_rebalance(
        &mut self,
        sg: ScopeGroupId,
        tid: TabletId,
        source: NodeId,
        dest: NodeId,
        migrating_primary: bool,
    ) -> Result<(), SimHarnessError> {
        let cat = catalog_snapshot(&self.run)?;
        let use_rebalance = cat.expansion.is_none() && catalog_is_settled(&cat);
        if use_rebalance {
            let plan = StorageExpansion {
                node: dest.0,
                primaries: if migrating_primary {
                    BTreeSet::from([tid.0])
                } else {
                    BTreeSet::new()
                },
                secondaries: if migrating_primary {
                    BTreeSet::new()
                } else {
                    BTreeSet::from([tid.0])
                },
            };
            let resp = self.run.harness.control_plane().active_leader()?.propose(
                CpRequest::BeginRebalance {
                    version: cat.catalog_version,
                    plan,
                },
            )?;
            assert!(matches!(resp, CpResponse::CatalogVersion(_)));
        }

        let session = self
            .run
            .harness
            .migration_step1_register_learner(sg, tid, source, dest)?;
        let stale_router = self.run.harness.router().clone();

        // Continuous foreground write in-flight while learner catches up.
        let write_out = self.run.write()?;
        self.run.ts += STEP_MS;
        *self.run.counts.selected.entry("write").or_default() += 1;
        self.run.counts.record("write", write_out);

        let slice = self.run.harness.migration_step2_export_slice(&session)?;
        self.run
            .harness
            .migration_step3_install_slice_and_catchup_tail(&session, slice.as_ref())?;
        self.run
            .harness
            .migration_step4_revoke_lease_and_cutover(&session)?;
        self.run
            .harness
            .migration_step5_verify_coverage_and_reclaim_source(&session, true)?;

        if use_rebalance {
            let finish = self
                .run
                .harness
                .control_plane()
                .active_leader()?
                .propose(CpRequest::FinishExpansion { node: dest.0 })?;
            assert!(matches!(finish, CpResponse::CatalogVersion(_)));
        }

        if self.run.rng.below(2) == 0 {
            *self
                .run
                .counts
                .selected
                .entry(STALE_ROUTER_WRITE)
                .or_default() += 1;
            let outcome = self.run.stale_router_write(stale_router)?;
            self.run.ts += STEP_MS;
            self.run.counts.record(STALE_ROUTER_WRITE, outcome);
        }
        Ok(())
    }

    fn evacuate_drained_tablet(&mut self) -> Result<Outcome, SimHarnessError> {
        let Some(drained) = self.drained else {
            return Ok(Outcome::Noop);
        };
        let cat = catalog_snapshot(&self.run)?;
        let candidates = tablets_touching_node(&cat, drained);
        if candidates.is_empty() {
            return Ok(Outcome::Noop);
        }
        let idx = self.run.rng.below(candidates.len() as u64) as usize;
        let (sg, tid, migrating_primary) = candidates[idx];
        let t = &cat.tablets[&(sg.0, tid.0)];
        let dest = NODES
            .into_iter()
            .find(|n| n.0 != t.primary && Some(n.0) != t.secondary)
            .expect("unique non-draining target");

        self.migrate_one_with_rebalance(sg, tid, drained, dest, migrating_primary)?;

        if !self.has_tablet_on_drained()? {
            assert_node_fully_evacuated(&self.run, drained)?;
            self.evacuated_drains += 1;
        }
        Ok(Outcome::Effective)
    }

    fn planned_stop_evacuated(&mut self) -> Result<Outcome, SimHarnessError> {
        let Some(drained) = self.drained else {
            return Ok(Outcome::Noop);
        };
        assert_node_fully_evacuated(&self.run, drained)?;
        let transitioned = self.run.harness.planned_stop_node(drained)?;
        if !transitioned.is_empty() {
            return Err(violation(
                "G85EvacuatedStopZeroFailover",
                format!(
                    "planned stop of fully evacuated {drained:?} triggered failovers: {transitioned:?}"
                ),
            ));
        }
        self.run.crashed = Some(drained);
        self.run.planned_down = true;
        self.evacuated_stops += 1;
        Ok(Outcome::Effective)
    }

    fn undrain_node(&mut self) -> Result<Outcome, SimHarnessError> {
        let Some(drained) = self.drained else {
            return Ok(Outcome::Noop);
        };
        if !self.has_tablet_on_drained()? {
            // Confirm active Raft voter removal guard on a fully evacuated drained node.
            let guard = self
                .run
                .harness
                .control_plane()
                .active_leader()?
                .propose(CpRequest::RemoveStorageNode { node_id: drained.0 });
            expect_invalid_mutation(
                guard,
                "node is an active Raft voter",
                "seeded active voter remove guard",
            )?;
            self.safety_rejections += 1;
        }
        let resp =
            self.run
                .harness
                .control_plane()
                .active_leader()?
                .propose(CpRequest::SetNodeDrain {
                    node_id: drained.0,
                    draining: false,
                })?;
        assert!(matches!(resp, CpResponse::CatalogVersion(_)));
        self.drained = None;
        Ok(Outcome::Effective)
    }

    fn rebalance_onto_node(&mut self) -> Result<Outcome, SimHarnessError> {
        let cat = catalog_snapshot(&self.run)?;
        let mut load: BTreeMap<NodeId, usize> = NODES.into_iter().map(|n| (n, 0)).collect();
        for t in cat.tablets.values() {
            *load.entry(NodeId(t.primary)).or_default() += 1;
            if let Some(sec) = t.secondary {
                *load.entry(NodeId(sec)).or_default() += 1;
            }
        }
        let low = *load.values().min().expect("non-empty nodes");
        let targets: Vec<NodeId> = load
            .into_iter()
            .filter_map(|(n, c)| (c == low).then_some(n))
            .collect();
        let target = targets[self.run.rng.below(targets.len() as u64) as usize];
        let candidates: Vec<(ScopeGroupId, TabletId, NodeId, NodeId)> = cat
            .tablets
            .values()
            .filter_map(|t| {
                let sec = t.secondary?;
                (t.primary != target.0 && sec != target.0).then_some((
                    ScopeGroupId(t.scope_group),
                    TabletId(t.tablet_id),
                    NodeId(t.primary),
                    NodeId(sec),
                ))
            })
            .collect();
        if candidates.is_empty() {
            return Ok(Outcome::Noop);
        }
        let (sg, tid, primary, secondary) =
            candidates[self.run.rng.below(candidates.len() as u64) as usize];
        let migrating_primary = self.run.rng.below(2) == 0;
        let source = if migrating_primary {
            primary
        } else {
            secondary
        };
        self.migrate_one_with_rebalance(sg, tid, source, target, migrating_primary)?;
        Ok(Outcome::Effective)
    }

    fn apply(&mut self, op: MembershipOp) -> Result<Outcome, SimHarnessError> {
        match op {
            MembershipOp::Write => self.run.write(),
            MembershipOp::RetryWrite => self.run.retry_write(),
            MembershipOp::StrongRead => self.run.strong_read(),
            MembershipOp::Compact => self.run.compact(),
            MembershipOp::DrainNode => self.drain_node(),
            MembershipOp::EvacuateDrainedTablet => self.evacuate_drained_tablet(),
            MembershipOp::PlannedStopEvacuated => self.planned_stop_evacuated(),
            MembershipOp::UndrainNode => self.undrain_node(),
            MembershipOp::RebalanceOntoNode => self.rebalance_onto_node(),
            MembershipOp::RebootDrained => self.run.reboot_backfill(),
            MembershipOp::IsolateLeader => self.run.isolate(true),
            MembershipOp::IsolateFollower => self.run.isolate(false),
            MembershipOp::CutLeaderLink => self.run.cut_leader_link(),
            MembershipOp::Heal => self.run.heal(),
        }
    }

    fn classify_err(step: usize, op: MembershipOp, err: SimHarnessError) -> SeedFailure {
        match err {
            SimHarnessError::InvariantViolation { invariant, details } => SeedFailure::Invariant {
                step,
                op: op.name(),
                detail: format!("{invariant}: {details}"),
            },
            other => SeedFailure::Harness {
                step,
                op: op.name(),
                detail: other.to_string(),
            },
        }
    }

    fn run_steps(&mut self, steps: usize) -> Result<(), SeedFailure> {
        let trace = std::env::var_os("HOURWING_G8_5_TRACE").is_some();
        for step in 0..steps {
            let op = self.pick_op().map_err(|e| SeedFailure::Harness {
                step,
                op: "select",
                detail: e.to_string(),
            })?;
            if trace {
                eprintln!("g8_5 seed {} step {step}: {}", self.run.seed, op.name());
            }
            *self.run.counts.selected.entry(op.name()).or_default() += 1;
            let outcome = self
                .apply(op)
                .map_err(|e| Self::classify_err(step, op, e))?;
            self.run.counts.record(op.name(), outcome);
            self.run.ts += STEP_MS;
            self.run
                .tick()
                .map_err(|e| Self::classify_err(step, op, e))?;
            self.run
                .harness
                .verify_all_invariants()
                .map_err(|e| Self::classify_err(step, op, e))?;
            assert_membership_safety_invariants(&self.run, self.drained)
                .map_err(|e| Self::classify_err(step, op, e))?;
            self.run.track_disk();
        }
        self.run.restore(steps)?;
        assert_membership_safety_invariants(&self.run, self.drained)
            .map_err(|e| Self::classify_err(steps, MembershipOp::Heal, e))?;
        self.run.readback()
    }
}

/// Seeded `M1-G8-5` membership fault matrix reusing `M1-G6`'s product state machine and RNG.
///
/// Default window: seeds `0..16`, `24` steps per seed. Asserts non-zero effective membership
/// transitions, continuous write progress (`0` blanket rejections), `0` invariant violations,
/// and 100% client ledger readback.
#[test]
fn g8_5_seeded_membership_fault_matrix() {
    let seeds = env_u64("HOURWING_G8_5_SEEDS", 16);
    let start = env_u64("HOURWING_G8_5_SEED_START", 0);
    let steps = env_u64("HOURWING_G8_5_STEPS", 24) as usize;
    let stop_on_failure = std::env::var("HOURWING_G8_5_STOP_ON_FAILURE").as_deref() == Ok("1");
    let started = Instant::now();

    let mut totals = OpCounts::default();
    let mut acked_samples = 0u64;
    let mut attempted_samples = 0u64;
    let mut evacuated_drains = 0u64;
    let mut evacuated_stops = 0u64;
    let mut safety_rejections = 0u64;
    let mut max_disk_bytes = 0usize;
    let mut max_disk_inodes = 0usize;
    let mut failures = Vec::new();
    let mut executed = 0u64;

    for seed in start..start + seeds {
        if stop_on_failure && !failures.is_empty() {
            break;
        }
        executed += 1;
        let mut runner = match MembershipSeedRun::new(seed) {
            Ok(r) => r,
            Err(e) => {
                failures.push((
                    seed,
                    SeedFailure::Harness {
                        step: 0,
                        op: "bootstrap",
                        detail: e.to_string(),
                    },
                ));
                continue;
            }
        };
        let outcome = runner.run_steps(steps);
        totals.merge(&runner.run.counts);
        acked_samples += runner
            .run
            .acked
            .values()
            .map(|v| v.len() as u64)
            .sum::<u64>();
        attempted_samples += runner
            .run
            .attempted
            .values()
            .map(|v| v.len() as u64)
            .sum::<u64>();
        evacuated_drains += runner.evacuated_drains;
        evacuated_stops += runner.evacuated_stops;
        safety_rejections += runner.safety_rejections;
        max_disk_bytes = max_disk_bytes.max(runner.run.max_disk_bytes);
        max_disk_inodes = max_disk_inodes.max(runner.run.max_disk_inodes);
        let _ = runner.run.harness.shutdown();
        if let Err(failure) = outcome {
            eprintln!("g8_5 seed {seed}: {failure}");
            failures.push((seed, failure));
        }
    }

    let violations = failures.iter().filter(|(_, f)| f.is_invariant()).count();
    let harness_errors = failures.len() - violations;
    let elapsed = started.elapsed().as_secs_f64();
    eprintln!(
        "M1-G8-5 membership matrix: seeds {start}..{} steps {steps} violations {violations} harness_errors {harness_errors} acked_samples {acked_samples} attempted_samples {attempted_samples} evacuated_drains {evacuated_drains} evacuated_stops {evacuated_stops} safety_rejections {safety_rejections} max_disk_bytes {max_disk_bytes} max_disk_inodes {max_disk_inodes} in {elapsed:.1}s\n  selected {:?}\n  effective {:?}\n  noop {:?}\n  rejected {:?}",
        start + executed,
        totals.selected,
        totals.effective,
        totals.noop,
        totals.rejected,
    );

    if let Ok(path) = std::env::var("HOURWING_G8_5_RECEIPT") {
        let receipt = serde_json::json!({
            "gate": "M1-G8",
            "criterion": "G8-5",
            "scope": "3-node-drain-evacuate-undrain-rebalance-under-writes",
            "seed_start": start,
            "seeds": executed,
            "steps_per_seed": steps,
            "ops": totals.selected,
            "effective_ops": totals.effective,
            "noop_ops": totals.noop,
            "rejected_ops": totals.rejected,
            "acked_samples": acked_samples,
            "attempted_samples": attempted_samples,
            "evacuated_drains": evacuated_drains,
            "evacuated_stops": evacuated_stops,
            "safety_rejections": safety_rejections,
            "max_disk_bytes": max_disk_bytes,
            "max_disk_inodes": max_disk_inodes,
            "invariant_violations": violations,
            "harness_errors": harness_errors,
            "failures": failures
                .iter()
                .map(|(seed, f)| serde_json::json!({"seed": seed, "failure": f.to_string()}))
                .collect::<Vec<_>>(),
            "elapsed_seconds": elapsed,
            "passed": failures.is_empty(),
        });
        std::fs::write(&path, serde_json::to_vec_pretty(&receipt).expect("json"))
            .expect("write G8-5 receipt");
    }

    assert!(
        failures.is_empty(),
        "{violations} invariant violations and {harness_errors} harness errors over {executed} seeds"
    );

    // Anti-fake-pass assertions: real writes and real membership transitions must execute.
    if seeds >= 16 && steps >= 24 {
        let eff = |name: &'static str| totals.effective.get(name).copied().unwrap_or(0);
        let rej = |name: &'static str| totals.rejected.get(name).copied().unwrap_or(0);
        assert!(eff("write") > 0, "expected effective continuous writes");
        assert_eq!(
            rej("write"),
            0,
            "writes must not pass via blanket rejection"
        );
        assert!(eff("drain_node") > 0, "expected effective drain_node ops");
        assert!(
            eff("evacuate_drained_tablet") > 0,
            "expected effective evacuate_drained_tablet ops"
        );
        assert!(
            evacuated_drains > 0,
            "expected at least one drained node to reach 0 tablets"
        );
        assert!(
            eff("planned_stop_evacuated") > 0 && evacuated_stops > 0,
            "expected zero-failover planned stops of evacuated nodes"
        );
        assert!(
            eff("undrain_node") > 0,
            "expected effective undrain_node ops"
        );
        assert!(
            eff("rebalance_onto_node") > 0,
            "expected effective rebalance_onto_node ops"
        );
        assert!(eff("retry_write") > 0, "expected effective Inv6 retries");
        assert!(eff("strong_read") > 0, "expected effective strong reads");
        assert!(
            safety_rejections > 0,
            "expected real product safety-boundary rejections"
        );
        if start == 0 && seeds == 16 && steps == 24 {
            assert!(
                eff("reboot_drained") > 0,
                "expected mid-schedule reboot_drained on default 0..16 x 24"
            );
        }
        assert!(acked_samples >= eff("write"));
    }
}

/// Verifies real `OpenRaftControlPlane` / `CpReplicatedCatalog::apply_entry` validation and
/// safety boundaries for `BeginExpansion`, `FinishExpansion`, `SetNodeDrain`, and
/// `RemoveStorageNode` on a live 3-node cluster without hand-writing a substitute state machine.
#[test]
fn g8_5_cp_catalog_membership_guards_and_expansion_validation() {
    let mut run = SeedRun::new(8510, Profile::V2).expect("bootstrap");
    for _ in 0..4 {
        assert_eq!(write_step(&mut run).expect("write"), Outcome::Effective);
        run.tick().expect("tick");
    }

    let leader = run.harness.control_plane().active_leader().expect("leader");
    let cat = leader.store().catalog_snapshot();
    assert_eq!(cat.storage_nodes.len(), 3);
    assert_eq!(cat.tablets.len(), 4);

    // 1. BeginExpansion rejects stale version, wrong next_id, overlapping roles, or wrong share.
    expect_invalid_mutation(
        leader.propose(CpRequest::BeginExpansion {
            version: cat.catalog_version.saturating_sub(1),
            plan: StorageExpansion {
                node: 4,
                primaries: BTreeSet::from([1]),
                secondaries: BTreeSet::from([2]),
            },
        }),
        "stale or invalid expansion placement",
        "stale BeginExpansion version",
    )
    .expect("stale version rejected");

    expect_invalid_mutation(
        leader.propose(CpRequest::BeginExpansion {
            version: cat.catalog_version,
            plan: StorageExpansion {
                node: 5,
                primaries: BTreeSet::from([1]),
                secondaries: BTreeSet::from([2]),
            },
        }),
        "stale or invalid expansion placement",
        "non-sequential next_id BeginExpansion",
    )
    .expect("non-sequential next_id rejected");

    expect_invalid_mutation(
        leader.propose(CpRequest::BeginExpansion {
            version: cat.catalog_version,
            plan: StorageExpansion {
                node: 4,
                primaries: BTreeSet::from([1]),
                secondaries: BTreeSet::from([1]),
            },
        }),
        "stale or invalid expansion placement",
        "overlapping primaries/secondaries BeginExpansion",
    )
    .expect("overlapping roles rejected");

    expect_invalid_mutation(
        leader.propose(CpRequest::BeginExpansion {
            version: cat.catalog_version,
            plan: StorageExpansion {
                node: 4,
                primaries: BTreeSet::from([1, 3]),
                secondaries: BTreeSet::from([2]),
            },
        }),
        "stale or invalid expansion placement",
        "unbalanced share BeginExpansion",
    )
    .expect("wrong share rejected");

    // 2. RemoveStorageNode rejects unknown node 0, unknown node 4, and active voters 1..=3.
    expect_invalid_mutation(
        leader.propose(CpRequest::RemoveStorageNode { node_id: 0 }),
        "unknown storage node 0",
        "remove node 0",
    )
    .expect("remove node 0 rejected");
    expect_invalid_mutation(
        leader.propose(CpRequest::RemoveStorageNode { node_id: 4 }),
        "unknown storage node 4",
        "remove unknown node 4",
    )
    .expect("remove unknown node 4 rejected");
    for voter in [1u64, 2, 3] {
        expect_invalid_mutation(
            leader.propose(CpRequest::RemoveStorageNode { node_id: voter }),
            "node is an active Raft voter",
            "remove active voter",
        )
        .expect("active voter removal rejected");
    }

    // 3. Valid BeginExpansion for NodeId(4) commits in openraft, blocks duplicate expansion,
    //    blocks RemoveStorageNode while expansion is active, and blocks premature FinishExpansion.
    let plan = StorageExpansion {
        node: 4,
        primaries: BTreeSet::from([1]),
        secondaries: BTreeSet::from([2]),
    };
    let ver_before = leader.store().catalog_snapshot().catalog_version;
    let began = leader
        .propose(CpRequest::BeginExpansion {
            version: ver_before,
            plan: plan.clone(),
        })
        .expect("valid BeginExpansion for NodeId(4)");
    assert_eq!(began, CpResponse::CatalogVersion(ver_before + 1));

    let cat_after = leader.store().catalog_snapshot();
    assert!(cat_after.storage_nodes.contains_key(&4));
    assert_eq!(cat_after.expansion.as_ref(), Some(&plan));

    expect_invalid_mutation(
        leader.propose(CpRequest::BeginExpansion {
            version: cat_after.catalog_version,
            plan: StorageExpansion {
                node: 5,
                primaries: BTreeSet::from([3]),
                secondaries: BTreeSet::from([4]),
            },
        }),
        "stale or invalid expansion placement",
        "concurrent second BeginExpansion",
    )
    .expect("concurrent expansion rejected");

    expect_invalid_mutation(
        leader.propose(CpRequest::RemoveStorageNode { node_id: 4 }),
        "while an expansion or rebalance is in progress",
        "remove node during active expansion",
    )
    .expect("remove during expansion rejected");

    expect_invalid_mutation(
        leader.propose(CpRequest::FinishExpansion { node: 4 }),
        "expansion is not covered yet",
        "premature FinishExpansion",
    )
    .expect("premature FinishExpansion rejected");

    // Existing writes and invariants on {1, 2, 3} remain completely intact.
    assert_eq!(
        write_step(&mut run).expect("write after BeginExpansion"),
        Outcome::Effective
    );
    run.tick().expect("tick");
    run.harness.verify_all_invariants().expect("invariants");
    run.readback().expect("readback");
    run.harness.shutdown().expect("shutdown");
}

/// Minimal reproducible witness of the two exact interface blockers preventing true 4..6-node
/// disk-backed `join` and post-relocation `remove` inside `g6_seed_matrix` without modifying
/// `hourwing-cluster/src/`:
///
/// 1. `DiskClusterSimHarness` has no public API to attach a 4th `DiskStorageNode` (`CrashFs` +
///    `PersistentTabletPool`) after `BeginExpansion { node: 4 }` commits in `openraft`.
/// 2. `OpenRaftCluster` has no public `add_learner` / `change_membership` API to enroll a 4th
///    learner or relocate a founding Raft voter before `RemoveStorageNode`.
#[test]
fn g8_5_blocker_witness_sim_harness_missing_dynamic_node_and_raft_membership_apis() {
    // Blocker 1: BeginExpansion(NodeId(4)) commits in real openraft, but DiskClusterSimHarness
    // has no DiskStorageNode(4) so both storage_node(4) and D5 migration onto NodeId(4) fail.
    {
        let mut run = SeedRun::new(8520, Profile::V2).expect("bootstrap blocker 1");
        assert_eq!(
            write_step(&mut run).expect("pre-join write"),
            Outcome::Effective
        );
        run.tick().expect("tick");

        let leader = run.harness.control_plane().active_leader().expect("leader");
        let ver = leader.store().catalog_snapshot().catalog_version;
        let plan = StorageExpansion {
            node: 4,
            primaries: BTreeSet::from([1]),
            secondaries: BTreeSet::from([2]),
        };
        let resp = leader
            .propose(CpRequest::BeginExpansion { version: ver, plan })
            .expect("openraft accepts BeginExpansion for NodeId(4)");
        assert!(matches!(resp, CpResponse::CatalogVersion(_)));

        assert!(matches!(
            run.harness.storage_node(NodeId(4)),
            Err(SimHarnessError::Contract(ContractError::InvalidArgument(
                "unknown storage node_id"
            )))
        ));
        let mig_err = run.harness.migration_step1_register_learner(
            ScopeGroupId::SHARED,
            TabletId(1),
            NodeId(1),
            NodeId(4),
        );
        assert!(
            matches!(
                mig_err,
                Err(SimHarnessError::Contract(ContractError::InvalidArgument(
                    "unknown storage node_id"
                )))
            ),
            "expected unknown storage node_id blocker when migrating onto NodeId(4), got {mig_err:?}"
        );
        expect_invalid_mutation(
            leader.propose(CpRequest::FinishExpansion { node: 4 }),
            "expansion is not covered yet",
            "FinishExpansion blocked without DiskStorageNode(4)",
        )
        .expect("FinishExpansion remains blocked");

        run.harness
            .verify_all_invariants()
            .expect("invariants intact");
        run.readback().expect("acked writes preserved");
        run.harness.shutdown().expect("shutdown");
    }

    // Blocker 2: After fully draining and evacuating NodeId(3) to 0 tablets on 3 nodes,
    // RemoveStorageNode(3) is rejected because OpenRaftCluster exposes no public Raft
    // add_learner / voter-relocation API to move voting rights off NodeId(3) onto a 4th node.
    {
        let mut run = SeedRun::new(8521, Profile::V2).expect("bootstrap blocker 2");
        assert_eq!(write_step(&mut run).expect("write"), Outcome::Effective);
        run.tick().expect("tick");

        let target = NodeId(3);
        let leader = run.harness.control_plane().active_leader().expect("leader");
        assert!(matches!(
            leader
                .propose(CpRequest::SetNodeDrain {
                    node_id: target.0,
                    draining: true,
                })
                .expect("drain NodeId(3)"),
            CpResponse::CatalogVersion(_)
        ));
        loop {
            let cat = catalog_snapshot(&run).expect("cat");
            let remaining = tablets_touching_node(&cat, target);
            let Some((sg, tid, _)) = remaining.first().copied() else {
                break;
            };
            let t = &cat.tablets[&(sg.0, tid.0)];
            let dest = NODES
                .into_iter()
                .find(|n| n.0 != t.primary && Some(n.0) != t.secondary)
                .expect("dest");
            run.harness
                .run_full_tablet_migration(sg, tid, target, dest)
                .expect("evacuate tablet off NodeId(3)");
        }
        assert_node_fully_evacuated(&run, target).expect("NodeId(3) evacuated to 0 tablets");

        let remove_res = run
            .harness
            .control_plane()
            .active_leader()
            .expect("leader")
            .propose(CpRequest::RemoveStorageNode { node_id: target.0 });
        expect_invalid_mutation(
            remove_res,
            "node is an active Raft voter; relocate its voter role first",
            "RemoveStorageNode blocked without public Raft voter relocation + 4th node",
        )
        .expect("RemoveStorageNode rejected as active voter");

        assert_eq!(
            write_step(&mut run).expect("write after blocked remove"),
            Outcome::Effective
        );
        run.tick().expect("tick");
        run.harness
            .verify_all_invariants()
            .expect("invariants intact");
        run.readback().expect("acked writes preserved");
        run.harness.shutdown().expect("shutdown");
    }
}
