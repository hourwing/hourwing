// SPDX-License-Identifier: Apache-2.0

use super::*;

async fn reopen_after_disk_loss(
    root: &std::path::Path,
    victim: NodeId,
    cp: Arc<OpenRaftControlPlane>,
) -> (Arc<ClusterRuntime>, Value) {
    let mut cfg = ClusterRuntimeConfig::new(root);
    cfg.tablet_count = 1;
    let rt = ClusterRuntime::open_with_control_plane(cfg.clone(), cp.clone()).unwrap();
    let app = ClusterHttpApp::new(rt.clone());
    let before = write_and_read(&app).await;
    rt.close().unwrap();
    drop(app);
    drop(rt);
    // Keep the detached disk for inspection. Only the new directory is visible on restart.
    std::fs::rename(
        root.join(format!("node-{}", victim.0)),
        root.join("detached"),
    )
    .unwrap();
    let reopened = ClusterRuntime::open_with_control_plane(cfg, cp).unwrap();
    (reopened, before)
}

fn control_plane() -> Arc<OpenRaftControlPlane> {
    Arc::new(
        OpenRaftControlPlane::bootstrap_default(
            Arc::new(SystemMonoClock::new()),
            &NODES,
            1,
            &[spec(GROUP, TABLET)],
        )
        .unwrap(),
    )
}

async fn write_point(app: &Arc<ClusterHttpApp>, ts: i64, value: f64) -> StatusCode {
    let mut wire = Vec::new();
    encode_series(
        &mut wire,
        &[(b"__name__", b"review_metric")],
        &[Sample {
            timestamp: ts,
            value,
        }],
    );
    app.clone()
        .handle(
            Request::post("/r/review:http/api/v1/write")
                .header("content-type", "application/x-protobuf")
                .header("content-encoding", "snappy")
                .body(Full::new(Bytes::from(snappy_compress(&wire))))
                .unwrap(),
        )
        .await
        .status()
}

#[tokio::test]
async fn http_strong_read_after_primary_disk_replacement() {
    let dir = tempfile::tempdir().unwrap();
    let cp = control_plane();
    let (runtime, before) = reopen_after_disk_loss(dir.path(), NODES[0], cp.clone()).await;
    let app = ClusterHttpApp::new(runtime.clone());
    let (status, after) = query(&app).await;
    runtime.close().unwrap();
    cp.cluster().shutdown().unwrap();
    assert!(
        status == StatusCode::SERVICE_UNAVAILABLE
            || (status == StatusCode::OK && after["data"] == before["data"]),
        "before={before}, after replacing the primary disk={status} {after}"
    );
}

#[tokio::test]
async fn http_retry_requires_durability_on_the_replacement_secondary() {
    use hourwing_faultfs::RealFs;
    use hourwing_tablet_store::PersistentTabletPool;
    let dir = tempfile::tempdir().unwrap();
    let cp = control_plane();
    let (runtime, _) = reopen_after_disk_loss(dir.path(), NODES[1], cp.clone()).await;
    let app = ClusterHttpApp::new(runtime.clone());
    let first = write_point(&app, 2000, 43.0).await;
    let retry = write_point(&app, 2000, 43.0).await;
    runtime.close().unwrap();
    drop(app);
    drop(runtime);
    cp.cluster().shutdown().unwrap();
    // Reopen both real WALs independently of the router, its HTTP response and its heartbeat.
    let durable = [1, 2].map(|node| {
        let pool = PersistentTabletPool::open(
            RealFs::default(),
            dir.path().join(format!("node-{node}")),
            Arc::new(SystemMonoClock::new()),
            Default::default(),
        )
        .unwrap();
        pool.tablet_fence_state(TABLET).unwrap().durable_seq
    });
    assert!(
        !(first.is_success() || retry.is_success())
            || durable.iter().all(|seq| *seq >= TabletSeq(2)),
        "first={first}, retry={retry}, reopened primary/secondary durable={durable:?}"
    );
}

#[test]
fn old_primary_heartbeat_after_failover_cannot_reenable_cached_writes() {
    let mut h = one_tablet();
    let key = RouteKey::parse("review:heartbeat").unwrap();
    let cut = h
        .write_series_for_route_key(&key, Some(30), &series(), 1000)
        .unwrap()
        .tablet_commits[0]
        .2
        .tablet_seq;
    let leader = h.control_plane().active_leader().unwrap();
    leader.set_node_membership(NODES[0], false).unwrap();
    let now = h.advance_clock_ns(10_000_000_000);
    let (epoch, _) = leader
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
    assert!(!h
        .storage_node(NODES[0])
        .unwrap()
        .has_valid_primary_lease(TABLET));
    // The old host reconnects to the control plane before the storage fences reach the pair.
    h.send_all_heartbeats().unwrap();
    let old_valid = h
        .storage_node(NODES[0])
        .unwrap()
        .has_valid_primary_lease(TABLET);
    let mut later = series();
    later[0].samples = vec![IncomingSample::float(2000, 43.0)];
    let result = h.write_series_for_route_key(&key, Some(31), &later, 2000);
    let checker = h.verify_all_invariants();
    h.shutdown().unwrap();
    if let Ok(ack) = result {
        assert_eq!(
            ack.tablet_commits[0].2.epoch, epoch,
            "old lease={old_valid}, new config={epoch:?}, receipt={:?}, checker={checker:?}",
            ack.tablet_commits
        );
    }
}

#[test]
fn current_healthy_pair_writes_after_read_lease_expiry() {
    let mut h = one_tablet();
    let key = RouteKey::parse("review:clock").unwrap();
    h.write_series_for_route_key(&key, Some(40), &series(), 1000)
        .unwrap();
    h.advance_clock_ns(10_000_000_000);
    assert!(!h
        .storage_node(NODES[0])
        .unwrap()
        .has_valid_primary_lease(TABLET));
    let mut later = series();
    later[0].samples = vec![IncomingSample::float(2000, 43.0)];
    let before_heartbeat = h.write_series_for_route_key(&key, Some(41), &later, 2000);
    h.send_all_heartbeats().unwrap();
    let after_heartbeat = h
        .write_series_for_route_key(&key, Some(41), &later, 2000)
        .unwrap();
    h.shutdown().unwrap();
    assert!(
        before_heartbeat.is_ok(),
        "pair unchanged, before heartbeat={before_heartbeat:?}; after={:?}",
        after_heartbeat.tablet_commits
    );
}

#[test]
fn single_member_report_cannot_reclaim_an_unfilled_migration_source() {
    use hourwing_tablet_contract::TabletStorageEngine;
    let mut h = one_tablet();
    let key = RouteKey::parse("review:coverage").unwrap();
    let seq = h
        .write_series_for_route_key(&key, Some(50), &series(), 1000)
        .unwrap()
        .tablet_commits[0]
        .2
        .tablet_seq;
    let migration = h
        .migration_step1_register_learner(GROUP, TABLET, NODES[1], NODES[2])
        .unwrap();
    assert_eq!(seq, migration.snapshot_cut_seq);
    let leader = h.control_plane().active_leader().unwrap();
    let Ok((epoch, _)) =
        leader.cutover_migration(GROUP, TABLET, migration.start_epoch, seq, h.clock().now())
    else {
        h.shutdown().unwrap();
        return;
    };
    let primary = h.storage_node_mut(NODES[0]).unwrap().pool_mut().unwrap();
    primary.advance_incumbent_epoch(TABLET, epoch).unwrap();
    let coverage = primary.tablet_coverage(TABLET).unwrap();
    let report = CoverageMilestone {
        scope_group: GROUP,
        tablet_id: TABLET,
        epoch,
        committed_seq: primary.tablet_fence_state(TABLET).unwrap().committed_seq,
        fully_caught_up: coverage.is_fully_caught_up(),
        remaining_pending_time_ranges: vec![],
    };
    assert!(report.fully_caught_up && report.committed_seq == seq);
    let target = h
        .storage_node(NODES[2])
        .unwrap()
        .pool()
        .unwrap()
        .tablet_fence_state(TABLET)
        .unwrap()
        .durable_seq;
    assert_eq!(target, TabletSeq::ZERO);
    let report_result = h.control_plane().record_coverage_milestone(report);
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
    assert!(reclaim.is_err() && source_present,
        "primary report={report_result:?}, target={target:?}, reclaim={reclaim:?}, source_present={source_present}, checker={checker:?}");
}

#[test]
fn unchanged_pair_can_finish_a_pending_retry_after_secondary_reboot() {
    let mut h = one_tablet();
    let key = RouteKey::parse("review:retry-recovered").unwrap();
    h.crash_node_power_loss(NODES[1]).unwrap();
    assert!(h
        .write_series_for_route_key(&key, Some(60), &series(), 1000)
        .is_err());
    h.reboot_crashed_node(NODES[1]).unwrap();
    let retry = h.write_series_for_route_key(&key, Some(60), &series(), 1000);
    let pair = [NODES[0], NODES[1]].map(|n| {
        let f = h
            .storage_node(n)
            .unwrap()
            .pool()
            .unwrap()
            .tablet_fence_state(TABLET)
            .unwrap();
        (f.installed_epoch, f.durable_seq, f.committed_seq)
    });
    h.shutdown().unwrap();
    let both_committed = pair
        .iter()
        .all(|(_, durable, committed)| *durable >= TabletSeq(1) && *committed >= TabletSeq(1));
    assert!(
        retry.is_ok() && both_committed,
        "both replicas online in the same epoch, retry={retry:?}, disks={pair:?}"
    );
}

#[test]
fn cutover_cannot_decrease_the_registered_snapshot_cut() {
    let mut h = one_tablet();
    let key = RouteKey::parse("review:cut").unwrap();
    h.write_series_for_route_key(&key, Some(70), &series(), 1000)
        .unwrap();
    let session = h
        .migration_step1_register_learner(GROUP, TABLET, NODES[1], NODES[2])
        .unwrap();
    assert_eq!(session.snapshot_cut_seq, TabletSeq(1));
    let leader = h.control_plane().active_leader().unwrap();
    let cutover = leader.cutover_migration(
        GROUP,
        TABLET,
        session.start_epoch,
        TabletSeq::ZERO,
        h.clock().now(),
    );
    let catalog = leader.store().catalog_snapshot();
    let t = &catalog.tablets[&(GROUP.0, TABLET.0)];
    h.shutdown().unwrap();
    assert!(
        cutover.is_err() && t.epoch == session.start_epoch.0,
        "registered=1, requested=0, cutover={cutover:?}, phase={:?}",
        t.active_migration
    );
}

#[test]
fn bad_first_bootstrap_cannot_publish_an_unroutable_catalog() {
    let clock = Arc::new(SystemMonoClock::new());
    let cp = OpenRaftControlPlane::bootstrap_default(clock.clone(), &[], 1, &[]).unwrap();
    let leader = cp
        .cluster()
        .wait_for_leader(Duration::from_secs(4))
        .unwrap();
    let good = spec(GROUP, TABLET);
    let mut half = good.clone();
    half.slot_range = SlotRange::new(0, 2047).unwrap();
    let bootstrap = |tablet: &InitialTabletSpec| {
        leader.propose(CpRequest::BootstrapCluster {
            storage_nodes: vec![1, 2, 3],
            shared_shuffle_k: 1,
            initial_tablets: vec![tablet.into()],
        })
    };
    let first = bootstrap(&half);
    let routable = leader.routing_snapshot(clock.now()).is_ok();
    let repair = bootstrap(&good);
    cp.cluster().shutdown().unwrap();
    assert!(
        first.is_err() && repair.is_ok(),
        "half of slot space: first={first:?}, routable={routable}, corrected request={repair:?}"
    );
}

#[tokio::test]
async fn donor_and_primary_merge_the_shared_tail_once() {
    use hourwing_tablet_contract::{CoverageManifest, TabletRole, TimeRange};
    let dir = tempfile::tempdir().unwrap();
    let mut cfg = ClusterRuntimeConfig::new(dir.path());
    cfg.tablet_count = 1;
    let runtime = ClusterRuntime::open(cfg).unwrap();
    let app = ClusterHttpApp::new(runtime.clone());
    write_and_read(&app).await;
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
    runtime
        .install_tablet_coverage(NODES[0], TABLET, TabletRole::Primary, gap)
        .unwrap();
    assert_eq!(write_point(&app, 2000, 43.0).await, StatusCode::NO_CONTENT);
    let resp = app
        .clone()
        .handle(
            Request::get("/r/review:http/api/v1/export?match%5B%5D=review_metric&start=1&end=2")
                .body(Full::new(Bytes::new()))
                .unwrap(),
        )
        .await;
    let status = resp.status();
    let body = resp.into_body().collect().await.unwrap().to_bytes();
    runtime.close().unwrap();
    assert_eq!(
        status,
        StatusCode::OK,
        "export={}",
        String::from_utf8_lossy(&body)
    );
    let exported: Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(exported["timestamps"], serde_json::json!([1000, 2000]));
    assert_eq!(exported["values"], serde_json::json!([42, 43]));
}

#[tokio::test]
async fn primary_disk_replacement_out_of_order_retry_cannot_corrupt_lww() {
    let dir = tempfile::tempdir().unwrap();
    let cp = control_plane();
    let mut cfg = ClusterRuntimeConfig::new(dir.path());
    cfg.tablet_count = 1;
    let rt = ClusterRuntime::open_with_control_plane(cfg.clone(), cp.clone()).unwrap();
    let app = ClusterHttpApp::new(rt.clone());
    assert_eq!(write_point(&app, 1000, 42.0).await, StatusCode::NO_CONTENT);
    assert_eq!(write_point(&app, 1000, 43.0).await, StatusCode::NO_CONTENT);
    let (st0, before) = query(&app).await;
    assert_eq!(st0, StatusCode::OK);
    assert_eq!(before["data"]["result"][0]["value"][1], "43");
    rt.close().unwrap();
    drop(app);
    drop(rt);

    std::fs::rename(dir.path().join("node-1"), dir.path().join("detached")).unwrap();
    let reopened = ClusterRuntime::open_with_control_plane(cfg, cp.clone()).unwrap();
    let app2 = ClusterHttpApp::new(reopened.clone());
    let retry_b2 = write_point(&app2, 1000, 43.0).await;
    let retry_b1 = write_point(&app2, 1000, 42.0).await;
    let (status, after) = query(&app2).await;
    reopened.close().unwrap();
    cp.cluster().shutdown().unwrap();

    assert!(
        !retry_b2.is_success() && !retry_b1.is_success(),
        "replaced blank primary must reject writes: retry_b2={retry_b2} retry_b1={retry_b1}"
    );
    assert!(
        status == StatusCode::SERVICE_UNAVAILABLE
            || (status == StatusCode::OK && after["data"] == before["data"]),
        "LWW corruption after primary disk replacement: before={before} after={status} {after}"
    );
}

#[test]
fn retire_retained_donor_cannot_bypass_active_migration_dual_verification() {
    let mut h = one_tablet();
    let key = RouteKey::parse("review:retire-bypass").unwrap();
    let seq = h
        .write_series_for_route_key(&key, Some(102), &series(), 1000)
        .unwrap()
        .tablet_commits[0]
        .2
        .tablet_seq;
    let migration = h
        .migration_step1_register_learner(GROUP, TABLET, NODES[1], NODES[2])
        .unwrap();
    let leader = h.control_plane().active_leader().unwrap();
    let (epoch, _) = leader
        .cutover_migration(GROUP, TABLET, migration.start_epoch, seq, h.clock().now())
        .unwrap();
    leader
        .record_coverage_milestone_for_replica(
            NODES[2],
            CoverageMilestone {
                scope_group: GROUP,
                tablet_id: TABLET,
                epoch,
                committed_seq: seq,
                fully_caught_up: true,
                remaining_pending_time_ranges: vec![],
            },
        )
        .unwrap();
    let complete = leader.complete_migration_reclaim(GROUP, TABLET, NODES[1]);
    let retire = leader.retire_retained_donor(GROUP, TABLET, NODES[1]);
    let snap = leader.store().catalog_snapshot();
    let donor_kept = snap.tablets[&(GROUP.0, TABLET.0)]
        .retained_donors
        .contains_key(&NODES[1].0);
    h.shutdown().unwrap();
    assert!(
        complete.is_err() && retire.is_err() && donor_kept,
        "complete={complete:?} retire={retire:?} donor_kept={donor_kept}"
    );
}

#[test]
fn secondary_only_reconfig_blocks_stale_epoch_writes_even_with_live_primary_lease() {
    let mut h = one_tablet();
    let key = RouteKey::parse("review:sec-reconfig").unwrap();
    let cut = h
        .write_series_for_route_key(&key, Some(210), &series(), 1000)
        .unwrap()
        .tablet_commits[0]
        .2
        .tablet_seq;
    assert!(h
        .storage_node(NODES[0])
        .unwrap()
        .has_valid_primary_lease(TABLET));
    let leader = h.control_plane().active_leader().unwrap();
    let (new_epoch, _) = leader
        .failover_tablet_unplanned(
            GROUP,
            TABLET,
            NODES[0],
            Some(NODES[2]),
            cut,
            Some(hourwing_tablet_contract::TimeRange::inclusive(1000, 1000).unwrap()),
            Some(NODES[0]),
            None,
            h.clock().now(),
        )
        .unwrap();
    assert_eq!(new_epoch, Epoch(2));
    let mut later = series();
    later[0].samples = vec![IncomingSample::float(2000, 43.0)];
    let stale = h.write_series_for_route_key(&key, Some(211), &later, 2000);
    h.shutdown().unwrap();
    if let Ok(ack) = stale {
        assert_eq!(
            ack.tablet_commits[0].2.epoch, new_epoch,
            "stale epoch-1 write acked after secondary-only reconfig: {:?}",
            ack.tablet_commits
        );
    }
}

#[tokio::test]
async fn stale_nonblank_primary_disk_rollback_cannot_split_brain_lww() {
    fn copy_dir_recursive(src: &std::path::Path, dst: &std::path::Path) {
        std::fs::create_dir_all(dst).unwrap();
        for entry in std::fs::read_dir(src).unwrap() {
            let entry = entry.unwrap();
            let from = entry.path();
            let to = dst.join(entry.file_name());
            if from.is_dir() {
                copy_dir_recursive(&from, &to);
            } else {
                std::fs::copy(&from, &to).unwrap();
            }
        }
    }

    let dir = tempfile::tempdir().unwrap();
    let cp = control_plane();
    let mut cfg = ClusterRuntimeConfig::new(dir.path());
    cfg.tablet_count = 1;
    let rt = ClusterRuntime::open_with_control_plane(cfg.clone(), cp.clone()).unwrap();
    let app = ClusterHttpApp::new(rt.clone());
    assert_eq!(write_point(&app, 1000, 42.0).await, StatusCode::NO_CONTENT);
    rt.close().unwrap();
    drop(app);
    drop(rt);
    copy_dir_recursive(&dir.path().join("node-1"), &dir.path().join("node-1-snap"));

    let rt2 = ClusterRuntime::open_with_control_plane(cfg.clone(), cp.clone()).unwrap();
    let app2 = ClusterHttpApp::new(rt2.clone());
    assert_eq!(write_point(&app2, 1000, 43.0).await, StatusCode::NO_CONTENT);
    let (st0, before) = query(&app2).await;
    assert_eq!(st0, StatusCode::OK);
    assert_eq!(before["data"]["result"][0]["value"][1], "43");
    rt2.close().unwrap();
    drop(app2);
    drop(rt2);

    std::fs::rename(
        dir.path().join("node-1"),
        dir.path().join("node-1-discarded"),
    )
    .unwrap();
    copy_dir_recursive(&dir.path().join("node-1-snap"), &dir.path().join("node-1"));

    let rt3 = ClusterRuntime::open_with_control_plane(cfg, cp.clone()).unwrap();
    let app3 = ClusterHttpApp::new(rt3.clone());
    let write_a = write_point(&app3, 1000, 41.0).await;
    let write_b = write_point(&app3, 2000, 99.0).await;
    let (status, after) = query(&app3).await;
    rt3.close().unwrap();
    cp.cluster().shutdown().unwrap();

    assert!(
        !write_a.is_success() && !write_b.is_success(),
        "stale rolled-back primary must refuse writes: write_a={write_a} write_b={write_b}"
    );
    assert!(
        status == StatusCode::SERVICE_UNAVAILABLE
            || (status == StatusCode::OK && after["data"] == before["data"]),
        "split-brain LWW corruption on stale nonblank primary rollback: before={before} after={status} {after}"
    );
}

#[test]
fn register_migration_forged_zero_cut_cannot_bypass_cutover_across_raft_election() {
    let mut h = one_tablet();
    let key = RouteKey::parse("review:forged-zero-cut").unwrap();
    h.write_series_for_route_key(&key, Some(301), &series(), 1000)
        .unwrap();
    h.send_all_heartbeats().unwrap();
    let leader1 = h.control_plane().active_leader().unwrap();
    let reg = leader1.register_migration(GROUP, TABLET, NODES[1], NODES[2], TabletSeq::ZERO);
    h.shutdown().unwrap();
    assert!(
        reg.is_err(),
        "register_migration must reject snapshot_cut_seq=0 below committed watermark 1: {reg:?}"
    );
}

#[test]
fn failover_cannot_enroll_blank_secondary_below_volatile_watermark() {
    let mut h = one_tablet();
    let key = RouteKey::parse("review:failover-vol-wm").unwrap();
    h.write_series_for_route_key(&key, Some(302), &series(), 1000)
        .unwrap();
    h.send_all_heartbeats().unwrap();
    let leader = h.control_plane().active_leader().unwrap();
    let res = leader.failover_tablet_unplanned(
        GROUP,
        TABLET,
        NODES[0],
        Some(NODES[2]),
        TabletSeq::ZERO,
        None,
        Some(NODES[0]),
        None,
        h.clock().now(),
    );
    h.shutdown().unwrap();
    assert!(
        res.is_err(),
        "failover_tablet_unplanned must reject backfill_cut_seq=0 below volatile watermark 1: {res:?}"
    );
}

#[test]
fn migration_reclaim_requires_both_members_to_verify_through_persisted_committed_seq() {
    let mut h = one_tablet();
    let key = RouteKey::parse("review:dual-seq-reclaim").unwrap();
    h.write_series_for_route_key(&key, Some(303), &series(), 1000)
        .unwrap();
    h.send_all_heartbeats().unwrap();
    let migration = h
        .migration_step1_register_learner(GROUP, TABLET, NODES[1], NODES[2])
        .unwrap();
    assert_eq!(migration.snapshot_cut_seq, TabletSeq(1));
    let mut later = series();
    later[0].samples = vec![IncomingSample::float(2000, 43.0)];
    h.write_series_for_route_key(&key, Some(304), &later, 2000)
        .unwrap();
    h.send_all_heartbeats().unwrap();
    let leader2 = change_leader(h.control_plane().cluster());
    let (ep2, _) = leader2
        .cutover_migration(
            GROUP,
            TABLET,
            migration.start_epoch,
            TabletSeq(1),
            h.clock().now(),
        )
        .unwrap();
    // Target verifies seq 1 first (before Primary raises persisted t.committed_seq to 2).
    leader2
        .record_coverage_milestone_for_replica(
            NODES[2],
            CoverageMilestone {
                scope_group: GROUP,
                tablet_id: TABLET,
                epoch: ep2,
                committed_seq: TabletSeq(1),
                fully_caught_up: true,
                remaining_pending_time_ranges: vec![],
            },
        )
        .unwrap();
    // Primary raises persisted t.committed_seq to 2.
    leader2
        .record_coverage_milestone_for_replica(
            NODES[0],
            CoverageMilestone {
                scope_group: GROUP,
                tablet_id: TABLET,
                epoch: ep2,
                committed_seq: TabletSeq(2),
                fully_caught_up: true,
                remaining_pending_time_ranges: vec![],
            },
        )
        .unwrap();
    // Target only verified seq 1 < t.committed_seq (2), so reclaim MUST fail!
    let reclaim = leader2.complete_migration_reclaim(GROUP, TABLET, NODES[1]);
    h.shutdown().unwrap();
    assert!(
        reclaim.is_err(),
        "reclaim must reject target verified at seq 1 when t.committed_seq is 2: {reclaim:?}"
    );
}

#[test]
fn failover_donor_retirement_requires_secondary_verified_through_persisted_committed_seq() {
    use hourwing_cluster::control_plane::CpRetainedDonor;
    let mut h = one_tablet();
    let key = RouteKey::parse("review:failover-retire-seq").unwrap();
    h.write_series_for_route_key(&key, Some(305), &series(), 1000)
        .unwrap();
    let mut later = series();
    later[0].samples = vec![IncomingSample::float(2000, 43.0)];
    h.write_series_for_route_key(&key, Some(306), &later, 2000)
        .unwrap();
    h.send_all_heartbeats().unwrap();
    let leader2 = change_leader(h.control_plane().cluster());
    let now = h.advance_clock_ns(10_000_000_000);
    let (ep2, _) = leader2
        .failover_tablet_unplanned(
            GROUP,
            TABLET,
            NODES[0],
            Some(NODES[2]),
            TabletSeq(1),
            None,
            Some(NODES[0]),
            Some(CpRetainedDonor {
                node_id: NODES[1].0,
                max_donatable_seq: 1,
                covered_time_bounds: None,
                is_migration_source: false,
                from_seq: 1,
            }),
            now,
        )
        .unwrap();
    // Secondary verifies seq 1 first; Primary then raises persisted t.committed_seq to 2.
    leader2
        .record_coverage_milestone_for_replica(
            NODES[2],
            CoverageMilestone {
                scope_group: GROUP,
                tablet_id: TABLET,
                epoch: ep2,
                committed_seq: TabletSeq(1),
                fully_caught_up: true,
                remaining_pending_time_ranges: vec![],
            },
        )
        .unwrap();
    leader2
        .record_coverage_milestone_for_replica(
            NODES[0],
            CoverageMilestone {
                scope_group: GROUP,
                tablet_id: TABLET,
                epoch: ep2,
                committed_seq: TabletSeq(2),
                fully_caught_up: true,
                remaining_pending_time_ranges: vec![],
            },
        )
        .unwrap();
    let retire = leader2.retire_retained_donor(GROUP, TABLET, NODES[1]);
    h.shutdown().unwrap();
    assert!(
        retire.is_err(),
        "retire_retained_donor must reject secondary verified at seq 1 when t.committed_seq is 2: {retire:?}"
    );
}

#[test]
fn failover_validates_retained_donor_cut_and_forbids_unverified_zero_cut_retire() {
    use hourwing_cluster::control_plane::CpRetainedDonor;
    let mut h = one_tablet();
    let key = RouteKey::parse("review:failover-zero-donor").unwrap();
    h.write_series_for_route_key(&key, Some(307), &series(), 1000)
        .unwrap();
    let leader2 = change_leader(h.control_plane().cluster());
    let now = h.advance_clock_ns(10_000_000_000);
    // 1) Retaining a donor with max_donatable_seq=1 at backfill_cut_seq=0 must be rejected.
    let bad = leader2.failover_tablet_unplanned(
        GROUP,
        TABLET,
        NODES[0],
        Some(NODES[2]),
        TabletSeq::ZERO,
        None,
        Some(NODES[0]),
        Some(CpRetainedDonor {
            node_id: NODES[1].0,
            max_donatable_seq: 1,
            covered_time_bounds: None,
            is_migration_source: false,
            from_seq: 1,
        }),
        now,
    );
    assert!(
        bad.is_err(),
        "donor cut 1 > backfill cut 0 must fail: {bad:?}"
    );
    // 2) Even with donor max_donatable_seq=0, blank secondary must not retire donor after primary raises seq=1.
    let (ep2, _) = leader2
        .failover_tablet_unplanned(
            GROUP,
            TABLET,
            NODES[0],
            Some(NODES[2]),
            TabletSeq::ZERO,
            None,
            Some(NODES[0]),
            Some(CpRetainedDonor {
                node_id: NODES[1].0,
                max_donatable_seq: 0,
                covered_time_bounds: None,
                is_migration_source: false,
                from_seq: 1,
            }),
            now,
        )
        .unwrap();
    leader2
        .record_coverage_milestone_for_replica(
            NODES[0],
            CoverageMilestone {
                scope_group: GROUP,
                tablet_id: TABLET,
                epoch: ep2,
                committed_seq: TabletSeq(1),
                fully_caught_up: true,
                remaining_pending_time_ranges: vec![],
            },
        )
        .unwrap();
    let retire = leader2.retire_retained_donor(GROUP, TABLET, NODES[1]);
    h.shutdown().unwrap();
    assert!(
        retire.is_err(),
        "unverified blank secondary must not allow donor retirement after primary raises seq=1: {retire:?}"
    );
}

#[test]
fn second_zero_cut_failover_cannot_reset_secondary_verified_seq_with_retained_donor() {
    use hourwing_cluster::control_plane::CpRetainedDonor;
    let mut h = one_tablet();
    let key = RouteKey::parse("review:second-zero-cut-fo").unwrap();
    h.write_series_for_route_key(&key, Some(308), &series(), 1000)
        .unwrap();
    let leader2 = change_leader(h.control_plane().cluster());
    let now = h.advance_clock_ns(10_000_000_000);
    leader2
        .failover_tablet_unplanned(
            GROUP,
            TABLET,
            NODES[0],
            Some(NODES[2]),
            TabletSeq::ZERO,
            None,
            Some(NODES[0]),
            Some(CpRetainedDonor {
                node_id: NODES[1].0,
                max_donatable_seq: 0,
                covered_time_bounds: None,
                is_migration_source: false,
                from_seq: 1,
            }),
            now,
        )
        .unwrap();
    // Second zero-cut failover with retain_old_donor = None while NODES[1] is still retained.
    leader2
        .failover_tablet_unplanned(
            GROUP,
            TABLET,
            NODES[0],
            Some(NODES[2]),
            TabletSeq::ZERO,
            None,
            Some(NODES[0]),
            None,
            now,
        )
        .unwrap();
    let snap = leader2.store().catalog_snapshot();
    let t = &snap.tablets[&(GROUP.0, TABLET.0)];
    let retire = leader2.retire_retained_donor(GROUP, TABLET, NODES[1]);
    h.shutdown().unwrap();
    assert!(!t.secondary_caught_up && t.secondary_verified_seq.is_none());
    assert!(
        retire.is_err(),
        "second zero-cut failover must not reset secondary_verified_seq while donor retained: {retire:?}"
    );
}

#[test]
fn failover_promoting_lagging_or_blank_secondary_cannot_fabricate_primary_verified_seq() {
    use hourwing_cluster::control_plane::CpRetainedDonor;
    let mut h = one_tablet();
    let key = RouteKey::parse("review:promote-lagging-sec").unwrap();
    h.write_series_for_route_key(&key, Some(309), &series(), 1000)
        .unwrap();
    h.write_series_for_route_key(&key, Some(310), &series(), 2000)
        .unwrap();
    let leader2 = change_leader(h.control_plane().cluster());
    let now = h.advance_clock_ns(10_000_000_000);
    let (ep2, _) = leader2
        .failover_tablet_unplanned(
            GROUP,
            TABLET,
            NODES[0],
            Some(NODES[2]),
            TabletSeq(1),
            None,
            Some(NODES[0]),
            Some(CpRetainedDonor {
                node_id: NODES[1].0,
                max_donatable_seq: 1,
                covered_time_bounds: None,
                is_migration_source: false,
                from_seq: 1,
            }),
            now,
        )
        .unwrap();
    // Lagging NODES[2] verifies seq=1, then NODES[0] raises t.committed_seq=2.
    leader2
        .record_coverage_milestone_for_replica(
            NODES[2],
            CoverageMilestone {
                scope_group: GROUP,
                tablet_id: TABLET,
                epoch: ep2,
                committed_seq: TabletSeq(1),
                fully_caught_up: true,
                remaining_pending_time_ranges: vec![],
            },
        )
        .unwrap();
    leader2
        .record_coverage_milestone_for_replica(
            NODES[0],
            CoverageMilestone {
                scope_group: GROUP,
                tablet_id: TABLET,
                epoch: ep2,
                committed_seq: TabletSeq(2),
                fully_caught_up: true,
                remaining_pending_time_ranges: vec![],
            },
        )
        .unwrap();
    // Promote lagging NODES[2] (verified only seq=1 < committed_seq=2) to Primary.
    let now2 = h.advance_clock_ns(10_000_000_000);
    let (ep3, _) = leader2
        .failover_tablet_unplanned(
            GROUP,
            TABLET,
            NODES[2],
            Some(NODES[0]),
            TabletSeq(2),
            None,
            Some(NODES[0]),
            None,
            now2,
        )
        .unwrap();
    let snap = leader2.store().catalog_snapshot();
    let t = &snap.tablets[&(GROUP.0, TABLET.0)];
    assert!(!t.primary_caught_up && t.primary_verified_seq.is_none());
    // Secondary NODES[0] reports seq=2; donor retirement must still be blocked because Primary NODES[2] never verified seq=2.
    leader2
        .record_coverage_milestone_for_replica(
            NODES[0],
            CoverageMilestone {
                scope_group: GROUP,
                tablet_id: TABLET,
                epoch: ep3,
                committed_seq: TabletSeq(2),
                fully_caught_up: true,
                remaining_pending_time_ranges: vec![],
            },
        )
        .unwrap();
    let retire = leader2.retire_retained_donor(GROUP, TABLET, NODES[1]);
    h.shutdown().unwrap();
    assert!(
        retire.is_err(),
        "promoting lagging secondary must not fabricate primary_verified_seq or permit donor retirement: {retire:?}"
    );
}

#[test]
fn secondary_milestone_cannot_fabricate_primary_verified_seq_for_promoted_primary() {
    use hourwing_cluster::control_plane::CpRetainedDonor;
    let mut h = one_tablet();
    let key = RouteKey::parse("review:sec-no-pri-fab").unwrap();
    h.write_series_for_route_key(&key, Some(311), &series(), 1000)
        .unwrap();
    h.write_series_for_route_key(&key, Some(312), &series(), 2000)
        .unwrap();
    let leader2 = change_leader(h.control_plane().cluster());
    let now = h.advance_clock_ns(10_000_000_000);
    leader2
        .failover_tablet_unplanned(
            GROUP,
            TABLET,
            NODES[0],
            Some(NODES[2]),
            TabletSeq(1),
            None,
            Some(NODES[0]),
            Some(CpRetainedDonor {
                node_id: NODES[1].0,
                max_donatable_seq: 1,
                covered_time_bounds: None,
                is_migration_source: false,
                from_seq: 1,
            }),
            now,
        )
        .unwrap();
    let now2 = h.advance_clock_ns(10_000_000_000);
    let (ep3, _) = leader2
        .failover_tablet_unplanned(
            GROUP,
            TABLET,
            NODES[2],
            Some(NODES[0]),
            TabletSeq(1),
            None,
            Some(NODES[0]),
            None,
            now2,
        )
        .unwrap();
    // Primary NODES[2] only verifies seq=1; Secondary NODES[0] holds prior-epoch seq=2 and reports seq=2.
    leader2
        .record_coverage_milestone_for_replica(
            NODES[2],
            CoverageMilestone {
                scope_group: GROUP,
                tablet_id: TABLET,
                epoch: ep3,
                committed_seq: TabletSeq(1),
                fully_caught_up: true,
                remaining_pending_time_ranges: vec![],
            },
        )
        .unwrap();
    leader2
        .record_coverage_milestone_for_replica(
            NODES[0],
            CoverageMilestone {
                scope_group: GROUP,
                tablet_id: TABLET,
                epoch: ep3,
                committed_seq: TabletSeq(2),
                fully_caught_up: true,
                remaining_pending_time_ranges: vec![],
            },
        )
        .unwrap();
    let snap = leader2.store().catalog_snapshot();
    let t = &snap.tablets[&(GROUP.0, TABLET.0)];
    let retire = leader2.retire_retained_donor(GROUP, TABLET, NODES[1]);
    h.shutdown().unwrap();
    assert_eq!(t.primary_verified_seq, Some(1));
    assert!(
        retire.is_err(),
        "secondary report of seq=2 must never advance primary_verified_seq above 1: {retire:?}"
    );
}

#[test]
fn register_migration_rejects_unverified_secondary_and_cutover_cannot_fabricate_verified_seq() {
    use hourwing_cluster::control_plane::CpRetainedDonor;
    let mut h = one_tablet();
    let key = RouteKey::parse("review:mig-unverified-sec").unwrap();
    h.write_series_for_route_key(&key, Some(313), &series(), 1000)
        .unwrap();
    let leader2 = change_leader(h.control_plane().cluster());
    let now = h.advance_clock_ns(10_000_000_000);
    let (ep2, _) = leader2
        .failover_tablet_unplanned(
            GROUP,
            TABLET,
            NODES[0],
            Some(NODES[2]),
            TabletSeq::ZERO,
            None,
            Some(NODES[0]),
            Some(CpRetainedDonor {
                node_id: NODES[1].0,
                max_donatable_seq: 0,
                covered_time_bounds: None,
                is_migration_source: false,
                from_seq: 1,
            }),
            now,
        )
        .unwrap();
    leader2
        .record_coverage_milestone_for_replica(
            NODES[0],
            CoverageMilestone {
                scope_group: GROUP,
                tablet_id: TABLET,
                epoch: ep2,
                committed_seq: TabletSeq(1),
                fully_caught_up: true,
                remaining_pending_time_ranges: vec![],
            },
        )
        .unwrap();
    let reg = leader2.register_migration(GROUP, TABLET, NODES[0], NodeId(4), TabletSeq(1));
    h.shutdown().unwrap();
    assert!(
        reg.is_err(),
        "register_migration must reject starting D5 migration when secondary is unverified: {reg:?}"
    );
}
