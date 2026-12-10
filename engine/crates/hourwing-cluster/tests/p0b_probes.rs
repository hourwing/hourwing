// SPDX-License-Identifier: Apache-2.0
// Single-process fixtures. Every sample belongs to the same synthetic RouteKey.
use hourwing_cluster::control_plane::{OpenRaftCluster, OpenRaftControlPlane};
use hourwing_cluster::sim_harness::{
    ClusterWriteReceipt, DiskClusterSimHarness, SimClusterConfig, SimHarnessError,
};
use hourwing_cluster::types::{ControlPlaneError, ControlPlaneService, InitialTabletSpec};
use hourwing_router::{IncomingSample, IncomingWriteSeries, RouteKey};
use hourwing_tablet_contract::{
    Clock, CommittedReadView, ContractError, CoverageMilestone, Epoch, NodeId, ReadWatermark,
    RetryLedgerKey, SampleValue, ScopeGroupId, SimClock, SlotRange, SubBatchId, TabletId,
    TabletRole, TabletSeq, TabletStorageEngine, TimeRange,
};
use std::sync::Arc;
use std::time::Duration;

const G: ScopeGroupId = ScopeGroupId::SHARED;
const T: TabletId = TabletId(1);
const P: NodeId = NodeId(1);
const S: NodeId = NodeId(2);
const SPARE: NodeId = NodeId(3);

fn one() -> DiskClusterSimHarness {
    DiskClusterSimHarness::bootstrap(SimClusterConfig {
        tablets_per_group: 1,
        shared_shuffle_k: 1,
        ..Default::default()
    })
    .unwrap()
}

fn key() -> RouteKey {
    RouteKey::parse("p0b:local").unwrap()
}

fn series(ts: i64, value: f64) -> [IncomingWriteSeries; 1] {
    [IncomingWriteSeries {
        raw_labels: vec![(b"__name__".to_vec(), b"p0b_value".to_vec())],
        samples: vec![IncomingSample::float(ts, value)],
    }]
}

fn seed(h: &mut DiskClusterSimHarness) -> ClusterWriteReceipt {
    let ack = h
        .write_series_for_route_key(&key(), Some(1), &series(1000, 42.0), 1000)
        .unwrap();
    assert_eq!(ack.tablet_commits.len(), 1);
    let (group, tablet, r, dedup) = ack.tablet_commits[0];
    assert_eq!(
        (group, tablet, r.epoch, r.tablet_seq, dedup),
        (G, T, Epoch(1), TabletSeq::FIRST, false)
    );
    ack
}

fn returned_donor() -> (DiskClusterSimHarness, ClusterWriteReceipt) {
    let mut h = one();
    let ack = seed(&mut h);
    h.crash_node_power_loss(S).unwrap();
    h.advance_clock_ns(10_000_000_000);
    h.failover_tablets_from_crashed_node(S).unwrap();
    h.reboot_crashed_node(S).unwrap();
    let disk = h
        .storage_node(S)
        .unwrap()
        .pool()
        .unwrap()
        .tablet_fence_state(T)
        .unwrap();
    assert_eq!(disk.role, TabletRole::RetainedSource);
    let cat = h
        .control_plane()
        .active_leader()
        .unwrap()
        .store()
        .catalog_snapshot();
    let record = &cat.tablets[&(G.0, T.0)];
    assert_eq!((record.primary, record.secondary), (P.0, Some(SPARE.0)));
    assert!(record.retained_donors.contains_key(&S.0) && !record.secondary_caught_up);
    (h, ack)
}

#[test]
fn rejoined_secondary_is_removed_from_the_donor_catalog() {
    let (mut h, ack) = returned_donor();
    h.run_background_backfill(None).unwrap();
    h.crash_node_power_loss(SPARE).unwrap();
    let now = h.advance_clock_ns(10_000_000_000);
    let leader = h.control_plane().active_leader().unwrap();
    leader
        .failover_tablet_unplanned(
            G,
            T,
            P,
            Some(S),
            ack.tablet_commits[0].2.tablet_seq,
            Some(TimeRange::inclusive(1000, 1000).unwrap()),
            Some(P),
            None,
            now,
        )
        .unwrap();
    let cat = leader.store().catalog_snapshot();
    let t = &cat.tablets[&(G.0, T.0)];
    assert_eq!(t.secondary, Some(S.0));
    let overlaps = t.retained_donors.contains_key(&S.0);
    h.shutdown().unwrap();
    assert!(
        !overlaps,
        "M01 rejoined active secondary still listed as donor"
    );
}

#[test]
fn source_survives_missing_post_cutover_confirmations() {
    let mut h = one();
    seed(&mut h);
    let migration = h.migration_step1_register_learner(G, T, S, SPARE).unwrap();
    let slice = h.migration_step2_export_slice(&migration).unwrap();
    h.migration_step3_install_slice_and_catchup_tail(&migration, slice.as_ref())
        .unwrap();
    h.migration_step4_revoke_lease_and_cutover(&migration)
        .unwrap();
    let reclaim = h.migration_step5_verify_coverage_and_reclaim_source(&migration, false);
    let kept = h
        .storage_node(S)
        .unwrap()
        .pool()
        .unwrap()
        .tablet_fence_state(T)
        .is_ok();
    h.shutdown().unwrap();
    assert!(
        reclaim.is_err() && kept,
        "M03 reclaim={reclaim:?} kept={kept}"
    );
}

#[test]
fn replacement_advances_the_allocated_epoch() {
    let mut h = one();
    seed(&mut h);
    h.crash_node_power_loss(S).unwrap();
    h.advance_clock_ns(10_000_000_000);
    let reply = h.failover_tablets_from_crashed_node(S);
    h.shutdown().unwrap();
    assert!(
        matches!(&reply, Ok(v) if v.as_slice() == [(T, Epoch(2))]),
        "M04 replacement={reply:?}"
    );
}

#[test]
fn new_secondary_inherits_the_committed_retry_before_history_repair() {
    let mut h = one();
    let tag = 9u64;
    let ack = h
        .write_series_for_route_key(&key(), Some(tag), &series(1000, 42.0), 1000)
        .unwrap();
    assert_eq!(ack.tablet_commits.len(), 1);
    let (group, tablet, committed, duplicate) = ack.tablet_commits[0];
    assert_eq!(
        (
            group,
            tablet,
            committed.epoch,
            committed.tablet_seq,
            duplicate
        ),
        (G, T, Epoch(1), TabletSeq::FIRST, false)
    );
    // Derive the old client's D6 key before the fault, independently of any exported ledger.
    let mut request = [0u8; 32];
    request[..4].copy_from_slice(&ack.scope_id.0.to_le_bytes());
    request[8..16].copy_from_slice(&tag.to_le_bytes());
    let key = RetryLedgerKey::new(ack.scope_id, SubBatchId::derive(&request, group, tablet));
    let source = h
        .storage_node(P)
        .unwrap()
        .pool()
        .unwrap()
        .export_portable_retry_ledger(tablet)
        .unwrap();
    let mut entries = source.iter().filter(|entry| entry.key == key);
    let original = entries.next().unwrap();
    assert!(entries.next().is_none());
    assert_eq!(original.receipt, committed);
    h.crash_node_power_loss(P).unwrap();
    h.advance_clock_ns(10_000_000_000);
    h.failover_tablets_from_crashed_node(P).unwrap();
    // No reboot, history repair, second election or client retry between enrollment and export.
    let pool = h.storage_node(SPARE).unwrap().pool().unwrap();
    let ledger = pool.export_portable_retry_ledger(tablet).unwrap();
    let fence = pool.tablet_fence_state(tablet).unwrap();
    assert_eq!(
        (fence.role, fence.installed_epoch),
        (TabletRole::Secondary, Epoch(2))
    );
    assert!(!pool.tablet_coverage(tablet).unwrap().is_fully_caught_up());
    let catalog = h
        .control_plane()
        .active_leader()
        .unwrap()
        .store()
        .catalog_snapshot();
    let enrolled = &catalog.tablets[&(group.0, tablet.0)];
    assert_eq!((enrolled.primary, enrolled.secondary), (S.0, Some(SPARE.0)));
    let matching: Vec<_> = ledger.iter().filter(|entry| entry.key == key).collect();
    let found = matching.len();
    let observed = matching
        .first()
        .map(|entry| (entry.receipt.epoch.0, entry.receipt.tablet_seq.0));
    let same_payload = matching
        .first()
        .is_some_and(|entry| entry.payload_sha256 == original.payload_sha256);
    let exact = same_payload
        && matching
            .first()
            .is_some_and(|entry| entry.receipt == committed);
    println!(
        "P0B_M05 tag={tag} scope={} tablet={} node={} original=({},{}) copies={found} observed={observed:?} same_payload={same_payload}",
        ack.scope_id.0, tablet.0, SPARE.0, committed.epoch.0, committed.tablet_seq.0
    );
    h.shutdown().unwrap();
    assert!(
        found == 1 && exact,
        "M05 tag=9 copies={found} same_receipt_and_payload={exact}"
    );
}

#[test]
fn completed_backfill_contains_the_acknowledged_point_on_the_secondary() {
    let (mut h, ack) = returned_donor();
    let repair = h.run_background_backfill(Some(S));
    let pool = h.storage_node(SPARE).unwrap().pool().unwrap();
    let disk_full = pool.tablet_coverage(T).unwrap().is_fully_caught_up();
    let cat = h
        .control_plane()
        .active_leader()
        .unwrap()
        .store()
        .catalog_snapshot();
    let record = &cat.tablets[&(G.0, T.0)];
    let catalog_full = record.secondary_caught_up;
    let mut point = false;
    let view = pool
        .open_read_view(
            T,
            ack.scope_id,
            ReadWatermark::new(Epoch(record.epoch), ack.tablet_commits[0].2.tablet_seq),
        )
        .unwrap();
    for def in view.visible_series() {
        point |= view
            .query_series_samples(def.series_id, TimeRange::inclusive(1000, 1000).unwrap())
            .unwrap()
            .iter()
            .any(|s| s.timestamp_ms == 1000 && s.value == SampleValue::Float(42.0));
    }
    h.shutdown().unwrap();
    assert!(
        matches!(repair, Ok(1)) && disk_full && catalog_full && point,
        "M06 repair={repair:?} disk_full={disk_full} catalog_full={catalog_full} point={point}"
    );
}

#[test]
fn retained_role_observations_agree_with_the_owners_public_view() {
    let (mut h, ack) = returned_donor();
    let empty = h
        .storage_node(S)
        .unwrap()
        .pool()
        .unwrap()
        .open_read_view(
            T,
            ack.scope_id,
            ReadWatermark::new(Epoch(u64::MAX), TabletSeq(u64::MAX)),
        )
        .unwrap()
        .visible_series()
        .is_empty();
    assert!(empty, "real public view of a retained copy");
    let checked = h.verify_all_invariants();
    h.shutdown().unwrap();
    assert!(
        checked.is_ok(),
        "M07 actual_empty={empty} check={checked:?}"
    );
}

#[test]
fn planned_move_has_no_success_receipt_during_election_silence() {
    let mut h = one();
    let mv = h.migration_step1_register_learner(G, T, P, SPARE).unwrap();
    let slice = h.migration_step2_export_slice(&mv).unwrap();
    h.migration_step3_install_slice_and_catchup_tail(&mv, slice.as_ref())
        .unwrap();
    let cluster = h.control_plane().cluster();
    let old = cluster.wait_for_leader(Duration::from_secs(4)).unwrap();
    let old_term = old.current_term();
    cluster.network_hub().isolate_node(old.voter_id().0);
    let next = [P, S, SPARE]
        .into_iter()
        .find(|n| *n != old.voter_id())
        .unwrap();
    cluster.trigger_election_on(next).unwrap();
    let leader = cluster.wait_for_leader(Duration::from_secs(4)).unwrap();
    assert!(leader.current_term() > old_term);
    let now = h.clock().now();
    assert!(leader.silence_window_remaining_ns(now) > 0);
    assert!(h.storage_node(P).unwrap().has_valid_primary_lease(T));
    let reply = leader.cutover_migration(G, T, mv.start_epoch, mv.snapshot_cut_seq, now);
    if let Err(err) = &reply {
        assert!(
            matches!(err, ControlPlaneError::SilenceWindowActive { remaining_ns } if *remaining_ns > 0)
        );
    }
    let observed = reply.ok().map(|(epoch, _)| epoch);
    let cat = leader.store().catalog_snapshot();
    let actual = cat.tablets[&(G.0, T.0)].epoch;
    h.shutdown().unwrap();
    assert!(
        observed.is_none() && actual == mv.start_epoch.0,
        "F04 observed={observed:?} catalog_epoch={actual}"
    );
}

#[test]
fn coverage_at_zero_cannot_release_a_source_at_cut_one() {
    let mut h = one();
    seed(&mut h);
    let mv = h.migration_step1_register_learner(G, T, S, SPARE).unwrap();
    assert_eq!(mv.snapshot_cut_seq, TabletSeq::FIRST);
    let leader = h.control_plane().active_leader().unwrap();
    let (epoch, _) = leader
        .cutover_migration(G, T, mv.start_epoch, mv.snapshot_cut_seq, h.clock().now())
        .unwrap();
    let disk_seq = h
        .storage_node(SPARE)
        .unwrap()
        .pool()
        .unwrap()
        .tablet_fence_state(T)
        .unwrap()
        .durable_seq;
    assert_eq!(disk_seq, TabletSeq::ZERO);
    let report = leader.record_coverage_milestone_for_replica(
        SPARE,
        CoverageMilestone {
            scope_group: G,
            tablet_id: T,
            epoch,
            committed_seq: disk_seq,
            fully_caught_up: true,
            remaining_pending_time_ranges: vec![],
        },
    );
    let accepted = report.is_ok();
    let reclaimed = h
        .migration_step5_verify_coverage_and_reclaim_source(&mv, false)
        .is_ok();
    let kept = h
        .storage_node(S)
        .unwrap()
        .pool()
        .unwrap()
        .tablet_fence_state(T)
        .is_ok();
    h.shutdown().unwrap();
    assert!(
        !accepted && !reclaimed && kept,
        "F05 reported={accepted} reclaimed={reclaimed} source_kept={kept}"
    );
}

#[test]
fn cached_write_has_no_old_epoch_ack_after_configuration_commit() {
    let mut h = one();
    let ack = seed(&mut h);
    let last = ack.tablet_commits[0].2;
    let leader = h.control_plane().active_leader().unwrap();
    leader.set_node_membership(P, false).unwrap();
    let now = h.advance_clock_ns(10_000_000_000);
    let (epoch, _) = leader
        .failover_tablet_unplanned(
            G,
            T,
            S,
            Some(SPARE),
            last.tablet_seq,
            Some(TimeRange::inclusive(1000, 1000).unwrap()),
            Some(S),
            None,
            now,
        )
        .unwrap();
    let reply = h.write_series_for_route_key(&key(), Some(2), &series(2000, 43.0), 2000);
    if let Err(err) = &reply {
        assert!(
            matches!(err, SimHarnessError::Contract(ContractError::LeaseRevoked { tablet_id, .. }) if *tablet_id == T)
        );
    }
    let observed = reply
        .ok()
        .and_then(|r| r.tablet_commits.first().map(|entry| entry.2.epoch));
    let stored = h
        .storage_node(P)
        .unwrap()
        .pool()
        .unwrap()
        .tablet_fence_state(T)
        .unwrap()
        .durable_seq;
    h.shutdown().unwrap();
    assert!(
        observed.is_none_or(|e| e == epoch) && stored == last.tablet_seq,
        "F06 observed={observed:?} active={epoch:?} old_disk={stored:?}"
    );
}

#[test]
fn empty_replica_nomination_cannot_report_a_new_primary() {
    let h = one();
    assert!(h
        .storage_node(SPARE)
        .unwrap()
        .pool()
        .unwrap()
        .tablet_fence_state(T)
        .is_err());
    let leader = h.control_plane().active_leader().unwrap();
    let now = h.advance_clock_ns(10_000_000_000);
    let reply = leader.failover_tablet_unplanned(
        G,
        T,
        SPARE,
        Some(S),
        TabletSeq::ZERO,
        None,
        None,
        None,
        now,
    );
    if let Err(err) = &reply {
        assert!(
            matches!(err, ControlPlaneError::InvalidMutation(reason) if matches!(
                reason.as_str(),
                "new_primary 3 holds no active replica of tablet 1" |
                "new_primary 3 holds no replica of tablet 1; D2 promotes only the incumbent primary or the surviving secondary"
            ))
        );
    }
    let observed = reply.ok().map(|_| SPARE);
    let cat = leader.store().catalog_snapshot();
    let actual = cat.tablets[&(G.0, T.0)].primary;
    h.shutdown().unwrap();
    assert!(
        observed.is_none() && actual == P.0,
        "F07 reported={observed:?} catalog_primary={actual}"
    );
}

#[test]
fn rejected_single_scope_allocation_preserves_the_reserved_tablets_epoch() {
    // An unassigned dedicated tablet already exists in the bootstrap catalog. No other tenant.
    let group = ScopeGroupId(21);
    let tid = TabletId(2);
    let spec = |g, t| InitialTabletSpec {
        scope_group: g,
        tablet_id: t,
        slot_range: SlotRange::new(0, 4095).unwrap(),
        epoch: Epoch(1),
        primary: P,
        secondary: Some(S),
    };
    let clock = Arc::new(SimClock::new(10_000_000_000));
    let cluster = OpenRaftCluster::bootstrap_with_sim_clock(
        clock.clone(),
        &[P, S, SPARE],
        1,
        &[spec(G, T), spec(group, tid)],
    )
    .unwrap();
    let cp = OpenRaftControlPlane::new(cluster.clone());
    let scope = cp.ensure_route_key(&key()).unwrap();
    let leader = cp.active_leader().unwrap();
    let (epoch, _) = leader
        .failover_tablet_unplanned(
            group,
            tid,
            P,
            Some(SPARE),
            TabletSeq::ZERO,
            None,
            None,
            None,
            clock.now(),
        )
        .unwrap();
    assert_eq!(epoch, Epoch(2));
    let before = leader.store().catalog_snapshot();
    let reply = leader.promote_scope_to_dedicated(scope, group, 2000, vec![spec(group, tid)]);
    let after = leader.store().catalog_snapshot();
    assert!(
        matches!(reply, Err(ControlPlaneError::InvalidMutation(ref msg)) if msg.contains("already exists"))
    );
    assert_eq!(before.scope_placements, after.scope_placements);
    let record = &after.tablets[&(group.0, tid.0)];
    assert_eq!(record.epoch, epoch.0);
    let allocated = record.allocated_epoch;
    cluster.shutdown().unwrap();
    assert_eq!(
        allocated, epoch.0,
        "F08 rejected allocation changed the epoch high-water mark"
    );
}
