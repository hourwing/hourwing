// SPDX-License-Identifier: Apache-2.0
//! M1-G6 independent review. Each case uses synthetic nodes and data.

#[path = "g6_review/r2.rs"]
mod r2;

use bytes::Bytes;
use hourwing_cluster::control_plane::{
    CpRequest, OpenRaftCluster, OpenRaftControlPlane, OpenRaftVoterHandle,
};
use hourwing_cluster::http_server::ClusterHttpApp;
use hourwing_cluster::runtime::{ClusterRuntime, ClusterRuntimeConfig, SystemMonoClock};
use hourwing_cluster::sim_harness::{DiskClusterSimHarness, SimClusterConfig};
use hourwing_cluster::types::{ControlPlaneService, InitialTabletSpec};
use hourwing_remote::{encode_series, snappy_compress, Sample};
use hourwing_router::{IncomingSample, IncomingWriteSeries, RouteKey};
use hourwing_tablet_contract::{
    Clock, CoverageMilestone, Epoch, NodeId, ScopeGroupId, SlotRange, TabletId, TabletSeq,
};
use http_body_util::{BodyExt, Full};
use hyper::{Request, StatusCode};
use serde_json::Value;
use std::sync::Arc;
use std::time::Duration;

const GROUP: ScopeGroupId = ScopeGroupId::SHARED;
const TABLET: TabletId = TabletId(1);
const NODES: [NodeId; 3] = [NodeId(1), NodeId(2), NodeId(3)];

fn one_tablet() -> DiskClusterSimHarness {
    DiskClusterSimHarness::bootstrap(SimClusterConfig {
        tablets_per_group: 1,
        shared_shuffle_k: 1,
        ..Default::default()
    })
    .unwrap()
}

fn spec(group: ScopeGroupId, tablet: TabletId) -> InitialTabletSpec {
    InitialTabletSpec {
        scope_group: group,
        tablet_id: tablet,
        slot_range: SlotRange::new(0, 4095).unwrap(),
        epoch: Epoch(1),
        primary: NODES[0],
        secondary: Some(NODES[1]),
    }
}

fn series() -> [IncomingWriteSeries; 1] {
    [IncomingWriteSeries {
        raw_labels: vec![(b"__name__".to_vec(), b"review_metric".to_vec())],
        samples: vec![IncomingSample::float(1000, 42.0)],
    }]
}

fn change_leader(cluster: &OpenRaftCluster) -> OpenRaftVoterHandle {
    let old = cluster.wait_for_leader(Duration::from_secs(4)).unwrap();
    cluster.network_hub().isolate_node(old.voter_id().0);
    let candidate = NODES.into_iter().find(|&n| n != old.voter_id()).unwrap();
    cluster.trigger_election_on(candidate).unwrap();
    let new = cluster.wait_for_leader(Duration::from_secs(4)).unwrap();
    assert_ne!(new.voter_id(), old.voter_id());
    assert!(new.current_term() > old.current_term());
    new
}

#[test]
fn retry_cannot_ack_a_primary_only_wal_record() {
    let mut h = one_tablet();
    let key = RouteKey::parse("review:retry").unwrap();
    h.crash_node_power_loss(NODES[1]).unwrap();
    assert!(h
        .write_series_for_route_key(&key, Some(7), &series(), 1000)
        .is_err());
    let fence = h
        .storage_node(NODES[0])
        .unwrap()
        .pool()
        .unwrap()
        .tablet_fence_state(TABLET)
        .unwrap();
    assert_eq!(
        (fence.durable_seq, fence.committed_seq),
        (TabletSeq(1), TabletSeq(0))
    );
    let retry = h.write_series_for_route_key(&key, Some(7), &series(), 1000);
    let checker = h.verify_all_invariants();
    h.shutdown().unwrap();
    assert!(
        retry.is_err(),
        "secondary still offline, committed=0, retry={retry:?}, checker={checker:?}"
    );
}

#[test]
fn migration_without_foreground_writes_installs_the_snapshot_watermark() {
    let mut harness = one_tablet();
    let route = RouteKey::parse("review:migration").unwrap();
    harness
        .write_series_for_route_key(&route, Some(7), &series(), 1000)
        .unwrap();
    let session = harness
        .migration_step1_register_learner(GROUP, TABLET, NODES[0], NODES[2])
        .unwrap();
    let snapshot = harness.migration_step2_export_slice(&session).unwrap();
    let milestone = harness
        .migration_step3_install_slice_and_catchup_tail(&session, snapshot.as_ref())
        .unwrap();
    assert_eq!(session.snapshot_cut_seq, TabletSeq(1));
    assert_eq!(milestone.committed_seq, session.snapshot_cut_seq);
    assert!(milestone.fully_caught_up);
    harness.shutdown().unwrap();
}

#[test]
fn planned_cutover_observes_silence_after_a_control_plane_election() {
    let mut h = one_tablet();
    let session = h
        .migration_step1_register_learner(GROUP, TABLET, NODES[0], NODES[2])
        .unwrap();
    let slice = h.migration_step2_export_slice(&session).unwrap();
    h.migration_step3_install_slice_and_catchup_tail(&session, slice.as_ref())
        .unwrap();
    let leader = change_leader(h.control_plane().cluster());
    let now = h.clock().now();
    let silence = leader.silence_window_remaining_ns(now);
    assert!(silence > 0);
    assert!(h
        .storage_node(NODES[0])
        .unwrap()
        .has_valid_primary_lease(TABLET));
    // No revoke acknowledgement has been sent. A new leader has no local record of the old grant.
    let cutover = leader.cutover_migration(
        GROUP,
        TABLET,
        session.start_epoch,
        session.snapshot_cut_seq,
        now,
    );
    let target_lease = leader
        .routing_snapshot(now)
        .unwrap()
        .group_topology(GROUP)
        .unwrap()
        .tablets()[0]
        .primary
        .read_lease_valid;
    let old_lease = h
        .storage_node(NODES[0])
        .unwrap()
        .has_valid_primary_lease(TABLET);
    h.shutdown().unwrap();
    assert!(cutover.is_err(), "silence={silence}ns, old lease={old_lease}, cutover={cutover:?}, catalog primary lease={target_lease}");
}

#[test]
fn source_reclaim_needs_target_coverage_through_cutover() {
    let mut h = one_tablet();
    let key = RouteKey::parse("review:barrier").unwrap();
    h.write_series_for_route_key(&key, Some(8), &series(), 1000)
        .unwrap();
    let migration = h
        .migration_step1_register_learner(GROUP, TABLET, NODES[1], NODES[2])
        .unwrap();
    assert_eq!(migration.snapshot_cut_seq, TabletSeq(1));
    let leader = h.control_plane().active_leader().unwrap();
    // Deliver the control messages before the learner receives its data.
    let Ok((epoch, _)) = leader.cutover_migration(
        GROUP,
        TABLET,
        migration.start_epoch,
        migration.snapshot_cut_seq,
        h.clock().now(),
    ) else {
        return;
    };
    let target_seq = h
        .storage_node(NODES[2])
        .unwrap()
        .pool()
        .unwrap()
        .tablet_fence_state(TABLET)
        .unwrap()
        .durable_seq;
    assert_eq!(target_seq, TabletSeq::ZERO);
    let report = CoverageMilestone {
        scope_group: GROUP,
        tablet_id: TABLET,
        epoch,
        committed_seq: target_seq,
        remaining_pending_time_ranges: vec![],
        fully_caught_up: true,
    };
    if leader
        .record_coverage_milestone_for_replica(NODES[2], report)
        .is_err()
    {
        return;
    }
    let reclaim = h.migration_step5_verify_coverage_and_reclaim_source(&migration, false);
    let source_present = h
        .storage_node(NODES[1])
        .unwrap()
        .pool()
        .unwrap()
        .tablet_fence_state(TABLET)
        .is_ok();
    let checker = h.verify_all_invariants();
    h.shutdown().unwrap();
    assert!(
        reclaim.is_err() && source_present,
        "cut=1 target=0, reclaim={reclaim:?}, source_present={source_present}, checker={checker:?}"
    );
}

#[test]
fn rejected_bootstrap_preserves_catalog() {
    let h = one_tablet();
    let leader = h.control_plane().active_leader().unwrap();
    let before = leader.store().catalog_snapshot();
    assert!(leader
        .propose(CpRequest::BootstrapCluster {
            storage_nodes: vec![4, 0],
            shared_shuffle_k: 2,
            initial_tablets: vec![],
        })
        .is_err());
    h.control_plane()
        .cluster()
        .wait_for_log_convergence(Duration::from_secs(4))
        .unwrap();
    let after = leader.store().catalog_snapshot();
    h.shutdown().unwrap();
    assert_eq!(
        (
            after.catalog_version,
            after.default_shared_k,
            after.storage_nodes
        ),
        (
            before.catalog_version,
            before.default_shared_k,
            before.storage_nodes
        )
    );
}

#[test]
fn failover_cannot_promote_a_node_without_a_replica() {
    let h = one_tablet();
    let leader = h.control_plane().active_leader().unwrap();
    assert!(h
        .storage_node(NODES[2])
        .unwrap()
        .pool()
        .unwrap()
        .tablet_fence_state(TABLET)
        .is_err());
    let now = h.advance_clock_ns(10_000_000_000);
    let result = leader.failover_tablet_unplanned(
        GROUP,
        TABLET,
        NODES[2],
        Some(NODES[1]),
        TabletSeq::ZERO,
        None,
        None,
        None,
        now,
    );
    h.shutdown().unwrap();
    assert!(
        result.is_err(),
        "new primary has never hosted this tablet: {result:?}"
    );
}

#[test]
fn a_second_promotion_cannot_reset_an_allocated_epoch() {
    let mut h = one_tablet();
    let group = ScopeGroupId(21);
    let first = RouteKey::parse("review:first").unwrap();
    h.promote_tenant_to_dedicated_group(&first, group, 2000)
        .unwrap();
    let leader = h.control_plane().active_leader().unwrap();
    let tablet = TabletId(2);
    let (epoch, _) = leader
        .failover_tablet_unplanned(
            group,
            tablet,
            NODES[0],
            Some(NODES[2]),
            TabletSeq::ZERO,
            None,
            None,
            None,
            h.clock().now(),
        )
        .unwrap();
    assert_eq!(epoch, Epoch(2));
    let second = h
        .control_plane()
        .ensure_route_key(&RouteKey::parse("review:second").unwrap())
        .unwrap();
    let result = leader.promote_scope_to_dedicated(second, group, 3000, vec![spec(group, tablet)]);
    let allocated = leader.store().catalog_snapshot().tablets[&(group.0, tablet.0)].allocated_epoch;
    h.shutdown().unwrap();
    assert!(
        result.is_err() && allocated >= epoch.0,
        "previous epoch 2, now {allocated}, promotion={result:?}"
    );
}

#[test]
fn retry_on_second_successor_before_backfill() {
    let mut h = one_tablet();
    let key = RouteKey::parse("review:successor").unwrap();
    let original = h
        .write_series_for_route_key(&key, Some(9), &series(), 1000)
        .unwrap()
        .tablet_commits[0]
        .2;
    h.crash_node_power_loss(NODES[0]).unwrap();
    h.advance_clock_ns(10_000_000_000);
    h.failover_tablets_from_crashed_node(NODES[0]).unwrap();
    h.reboot_crashed_node(NODES[0]).unwrap();
    h.crash_node_power_loss(NODES[1]).unwrap();
    h.advance_clock_ns(10_000_000_000);
    h.failover_tablets_from_crashed_node(NODES[1]).unwrap();
    let retry = h
        .write_series_for_route_key(&key, Some(9), &series(), 1000)
        .unwrap()
        .tablet_commits[0];
    h.shutdown().unwrap();
    assert_eq!((retry.2, retry.3), (original, true));
}

async fn query(app: &Arc<ClusterHttpApp>) -> (StatusCode, Value) {
    let resp = app
        .clone()
        .handle(
            Request::get("/r/review:http/api/v1/query?query=review_metric&time=1")
                .body(Full::new(Bytes::new()))
                .unwrap(),
        )
        .await;
    let status = resp.status();
    let bytes = resp.into_body().collect().await.unwrap().to_bytes();
    (status, serde_json::from_slice(&bytes).unwrap())
}

async fn write_and_read(app: &Arc<ClusterHttpApp>) -> Value {
    let mut raw = Vec::new();
    encode_series(
        &mut raw,
        &[(b"__name__", b"review_metric")],
        &[Sample {
            timestamp: 1000,
            value: 42.0,
        }],
    );
    let write = app
        .clone()
        .handle(
            Request::post("/r/review:http/api/v1/write")
                .header("content-type", "application/x-protobuf")
                .header("content-encoding", "snappy")
                .body(Full::new(Bytes::from(snappy_compress(&raw))))
                .unwrap(),
        )
        .await;
    assert_eq!(write.status(), StatusCode::NO_CONTENT);
    let (status, before) = query(app).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(before["data"]["result"][0]["value"][1], "42");
    before
}

#[tokio::test]
async fn http_read_after_raft_election_preserves_the_last_acked_sample() {
    let dir = tempfile::tempdir().unwrap();
    let mut cfg = ClusterRuntimeConfig::new(dir.path());
    cfg.tablet_count = 1;
    let cp = Arc::new(
        OpenRaftControlPlane::bootstrap_default(
            Arc::new(SystemMonoClock::new()),
            &NODES,
            1,
            &[spec(GROUP, TABLET)],
        )
        .unwrap(),
    );
    let rt = ClusterRuntime::open_with_control_plane(cfg, cp.clone()).unwrap();
    let app = ClusterHttpApp::new(rt);
    let before = write_and_read(&app).await;
    change_leader(cp.cluster());
    let (status, after) = query(&app).await;
    cp.cluster().shutdown().unwrap();
    assert!(
        status == StatusCode::SERVICE_UNAVAILABLE
            || (status == StatusCode::OK && after["data"] == before["data"]),
        "before={before}, after={status} {after}"
    );
}

#[test]
fn stale_router_cannot_ack_after_storage_cutover_or_failover() {
    for planned in [true, false] {
        let mut h = one_tablet();
        let key = RouteKey::parse("review:route").unwrap();
        h.write_series_for_route_key(&key, Some(20), &series(), 1000)
            .unwrap();
        let old = h.router().clone();
        if planned {
            h.run_full_tablet_migration(GROUP, TABLET, NODES[0], NODES[2])
                .unwrap();
        } else {
            h.crash_node_power_loss(NODES[0]).unwrap();
            h.advance_clock_ns(10_000_000_000);
            h.failover_tablets_from_crashed_node(NODES[0]).unwrap();
            h.reboot_crashed_node(NODES[0]).unwrap();
        }
        let new = std::mem::replace(h.router_mut(), old);
        assert!(h
            .write_series_for_route_key(&key, Some(21), &series(), 1000)
            .is_err());
        *h.router_mut() = new;
        h.write_series_for_route_key(&key, Some(21), &series(), 1000)
            .unwrap();
        h.shutdown().unwrap();
    }
}

#[test]
fn isolated_raft_voter_cannot_apply_even_with_recent_quorum_contact() {
    let h = one_tablet();
    let cluster = h.control_plane().cluster();
    let old = h.control_plane().active_leader().unwrap();
    assert!(old.refresh_quorum_contact(h.clock().now()).0);
    cluster.network_hub().isolate_node(old.voter_id().0);
    // Keep the injected clock still. A cached quorum contact cannot authorize applying a log entry.
    let result = old.propose(CpRequest::EnsureRouteKey {
        route_key: "review:minority".into(),
        shared_k: None,
    });
    assert!(result.is_err());
    for voter in NODES {
        assert!(!cluster
            .voter(voter)
            .unwrap()
            .store()
            .catalog_snapshot()
            .route_key_to_scope
            .contains_key("review:minority"));
    }
    h.shutdown().unwrap();
}

#[tokio::test]
async fn http_gap_with_a_healthy_donor_returns_complete_data_or_an_error() {
    use hourwing_tablet_contract::{CoverageManifest, TabletRole, TimeRange};
    let dir = tempfile::tempdir().unwrap();
    let mut cfg = ClusterRuntimeConfig::new(dir.path());
    cfg.tablet_count = 1;
    let runtime = ClusterRuntime::open(cfg).unwrap();
    let app = ClusterHttpApp::new(Arc::clone(&runtime));
    let before = write_and_read(&app).await;
    let gap = CoverageManifest::new_enrolling_with_backfill(
        GROUP,
        TABLET,
        SlotRange::new(0, 4095).unwrap(),
        Epoch(1),
        TabletSeq(1),
        Some(TimeRange::inclusive(1000, 1000).unwrap()),
        NODES[1],
    )
    .unwrap();
    // Use the runtime's recovery hook to install the gap on the primary alone.
    // The acknowledged write remains on its healthy secondary.
    runtime
        .install_tablet_coverage(NODES[0], TABLET, TabletRole::Primary, gap)
        .unwrap();
    let (status, after) = query(&app).await;
    runtime.close().unwrap();
    assert!(
        status == StatusCode::SERVICE_UNAVAILABLE
            || (status == StatusCode::OK && after["data"] == before["data"]),
        "the healthy donor holds 42, before={before}, after={status} {after}"
    );
}

#[test]
fn stale_router_cannot_ack_after_raft_commit_before_fences_arrive() {
    let mut harness = one_tablet();
    let key = RouteKey::parse("review:inflight").unwrap();
    let original = harness
        .write_series_for_route_key(&key, Some(30), &series(), 1000)
        .unwrap();
    let cut = original.tablet_commits[0].2.tablet_seq;
    let leader = harness.control_plane().active_leader().unwrap();
    // Only the control-plane connection to the old storage primary has failed.
    // Its former secondary and a client with a cached route are still reachable.
    leader.set_node_membership(NODES[0], false).unwrap();
    let now = harness.advance_clock_ns(10_000_000_000);
    let (active_epoch, _) = leader
        .failover_tablet_unplanned(
            GROUP,
            TABLET,
            NODES[1],
            Some(NODES[2]),
            cut,
            Some(hourwing_tablet_contract::TimeRange::inclusive(1000, 1000).unwrap()),
            Some(NODES[1]),
            None,
            now,
        )
        .unwrap();
    let mut later = series();
    later[0].samples = vec![IncomingSample::float(2000, 43.0)];
    let stale = harness.write_series_for_route_key(&key, Some(31), &later, 2000);
    harness.shutdown().unwrap();
    if let Ok(ack) = stale {
        assert_eq!(ack.tablet_commits[0].2.epoch, active_epoch,
            "a write issued after Raft committed epoch {} was acknowledged by the previous pair: {:?}", active_epoch.0, ack.tablet_commits);
    }
}
