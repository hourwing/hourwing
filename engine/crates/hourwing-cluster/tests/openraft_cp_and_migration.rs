// SPDX-License-Identifier: Apache-2.0
//! Gate `M1-G6` (Lane 1) comprehensive integration & fault-injection suite:
//! 1. Embedded 3-voter `openraft` bootstrap, `ControlPlaneService` linearizability, snapshot
//!    compaction + `install_snapshot` follower catch-up, and D1 zero-Raft-write proof (`1,000`
//!    writes + `100` heartbeats + L0/L1 compactions = `0` Raft log entries).
//! 2. Partitioned `openraft` Leader check-quorum lease stop (`<= 1` election timeout) and D3
//!    bidirectional crystal-drift post-election silence window (`SilenceWindowActive`).
//! 3. Three-node `CrashFs`-backed multi-tenant Shuffle Sharding + `T_switch` dedicated promotion
//!    with binary magic verification (`HWTBMAN1`, `HWTBWAL1`, `HWTBL0P1`, `HWPART01`).
//! 4. Full D5 5-step whole-tablet `Learner` migration (both Secondary and Primary migration) with
//!    concurrent foreground writes, SHA-256 slice integrity, and `Inv7` Step 5 dual-coverage
//!    source reclamation barrier.
//! 5. Single-node `CrashFs` power-cut crash, `BackfillingSecondary` immediate foreground writes +
//!    cross-failover `RetryLedger` deduplication, cold `CrashImage::recover()` reboot into
//!    `RetainedSource`, background logical slice backfill, and `Inv1`–`Inv10` verification.

#![forbid(unsafe_code)]

use hourwing_cluster::sim_harness::{DiskClusterSimHarness, SimClusterConfig, SimHarnessError};
use hourwing_cluster::types::{ControlPlaneError, ControlPlaneService};
use hourwing_router::{IncomingSample, IncomingWriteSeries, QuotaLimits, RouteKey};
use hourwing_tablet_contract::{
    CanonicalLabel, Clock, ContractError, Epoch, NodeId, SampleValue, ScopeGroupId, TabletId,
    TabletRole, TabletSeq, WalSegmentSpan,
};
use std::collections::BTreeMap;
use std::time::Duration;

fn mk_series(metric: &str, host: &str, points: &[(i64, f64)]) -> IncomingWriteSeries {
    IncomingWriteSeries {
        raw_labels: vec![
            (b"__name__".to_vec(), metric.as_bytes().to_vec()),
            (b"host".to_vec(), host.as_bytes().to_vec()),
        ],
        samples: points
            .iter()
            .map(|&(ts, v)| IncomingSample::float(ts, v))
            .collect(),
    }
}

fn canonical_pair(metric: &str, host: &str) -> Vec<CanonicalLabel> {
    vec![
        CanonicalLabel {
            name: "__name__".to_owned(),
            value: metric.to_owned(),
        },
        CanonicalLabel {
            name: "host".to_owned(),
            value: host.to_owned(),
        },
    ]
}

// ===========================================================================
// Scenario 1: 3-Voter OpenRaft Bootstrap, Snapshot Install & D1 Zero-Raft-Write
// ===========================================================================

#[test]
fn test_openraft_bootstrap_snapshot_install_and_d1_zero_raft_write_steady_state() {
    let mut harness =
        DiskClusterSimHarness::bootstrap(SimClusterConfig::default()).expect("bootstrap cluster");

    let cluster = harness.control_plane().cluster().clone();
    let leader = harness
        .control_plane()
        .active_leader()
        .expect("active openraft leader");
    let leader_id = leader.voter_id();
    leader
        .ensure_linearizable_leader()
        .expect("leader linearizable read quorum");

    // Follower must reject ControlPlaneService calls with `NotLeader { leader_hint: Some(leader_id) }`.
    let follower_id = [NodeId(1), NodeId(2), NodeId(3)]
        .into_iter()
        .find(|&id| id != leader_id)
        .expect("follower voter");
    let follower = cluster.voter(follower_id).expect("follower handle");
    match follower.routing_snapshot(harness.clock().now()) {
        Err(ControlPlaneError::NotLeader { leader_hint }) => {
            assert_eq!(leader_hint, Some(leader_id));
        }
        other => panic!("expected NotLeader from follower {follower_id:?}, got {other:?}"),
    }

    // First `ensure_route_key` commits 1 Raft entry; repeated calls take the 0-Raft-write fast path!
    let rk_billing = RouteKey::parse("acme:billing").expect("valid route key");
    let mut_before_alloc = harness.control_plane().committed_raft_mutation_count();
    let sid_billing = harness
        .control_plane()
        .ensure_route_key(&rk_billing)
        .expect("allocate acme:billing");
    assert_eq!(
        harness.control_plane().committed_raft_mutation_count(),
        mut_before_alloc + 1
    );
    for _ in 0..10 {
        let sid_again = harness
            .control_plane()
            .ensure_route_key(&rk_billing)
            .expect("idempotent ensure_route_key");
        assert_eq!(sid_again, sid_billing);
    }
    assert_eq!(
        harness.control_plane().committed_raft_mutation_count(),
        mut_before_alloc + 1,
        "repeated ensure_route_key on existing scope must append 0 Raft log entries"
    );

    // O(1) zero-copy RouteKey rename + ScopeQuota replication across all 3 voters.
    let rk_legacy = RouteKey::parse("acme:legacy").expect("valid route key");
    let rk_modern = RouteKey::parse("acme:modern").expect("valid route key");
    let sid_rename = harness
        .control_plane()
        .ensure_route_key(&rk_legacy)
        .expect("allocate acme:legacy");
    let sid_after_rename = leader
        .rename_route_key(&rk_legacy, &rk_modern)
        .expect("rename acme:legacy -> acme:modern");
    assert_eq!(sid_rename, sid_after_rename);

    let custom_quota = QuotaLimits {
        max_active_series: 42_000,
        ..QuotaLimits::default()
    };
    harness
        .control_plane()
        .set_scope_quota(sid_billing, custom_quota)
        .expect("set_scope_quota");
    cluster
        .wait_for_log_convergence(Duration::from_secs(3))
        .expect("3-voter convergence");
    harness.refresh_router().expect("refresh router");
    assert!(harness
        .router()
        .snapshot()
        .resolve_scope_id(&rk_legacy)
        .is_err());
    assert_eq!(
        harness
            .router()
            .snapshot()
            .resolve_scope_id(&rk_modern)
            .expect("modern key"),
        sid_rename
    );

    // Isolate Follower `follower_id`, commit metadata mutations, compact snapshot & purge log on Leader,
    // then rejoin `follower_id` and prove `openraft` recovers it via `install_snapshot`!
    cluster.network_hub().isolate_node(follower_id.0);
    for idx in 0..6 {
        let rk = RouteKey::parse(&format!("snap-tenant:svc-{idx}")).expect("route key");
        let sid = harness
            .control_plane()
            .ensure_route_key(&rk)
            .expect("commit on 2-voter quorum");
        harness
            .control_plane()
            .set_scope_quota(
                sid,
                QuotaLimits {
                    max_active_series: 10_000 + idx,
                    ..QuotaLimits::default()
                },
            )
            .expect("commit quota on 2-voter quorum");
    }

    let active_leader = harness.control_plane().active_leader().expect("leader");
    let last_log_idx = active_leader.raft_metrics().last_log_index;
    let snap_meta = active_leader
        .trigger_snapshot_and_purge(last_log_idx)
        .expect("trigger snapshot and log purge")
        .expect("snapshot metadata present");
    assert!(active_leader.store().snapshots_built() >= 1);
    assert!(snap_meta.last_log_id.is_some());

    // Heal isolated follower and wait for `install_snapshot` catch-up!
    cluster.network_hub().rejoin_node(follower_id.0);
    cluster
        .wait_for_log_convergence(Duration::from_secs(4))
        .expect("follower catches up via install_snapshot");

    // Wait briefly if state machine snapshot install metric is finalizing
    let follower_store = cluster.voter(follower_id).expect("follower").store();
    assert!(
        follower_store.snapshots_installed() >= 1,
        "rejoined lagging follower must recover purged history via openraft install_snapshot"
    );
    assert_eq!(
        follower_store.catalog_snapshot(),
        active_leader.store().catalog_snapshot(),
        "follower catalog state machine must match leader byte-for-byte after snapshot install"
    );

    // =========================================================================
    // D1 Write-Amplification Boundary Proof:
    // 1,000 data writes + 100 1s heartbeats + 4 L0/L1 compactions == 0 Raft entries!
    // =========================================================================
    let rk_steady = RouteKey::parse("acme:steady").expect("route key");
    let _ = harness
        .control_plane()
        .ensure_route_key(&rk_steady)
        .expect("pre-register steady route key");
    harness.refresh_router().expect("refresh router");

    let raft_mutations_before = harness.control_plane().committed_raft_mutation_count();
    for i in 0..1_000i64 {
        let host = format!("pod-{}", i % 8);
        let ts = 100_000 + i * 1_000;
        let val = (i as f64) * 1.5;
        harness
            .write_series_for_route_key(
                &rk_steady,
                None,
                &[mk_series("cpu_usage", &host, &[(ts, val)])],
                ts,
            )
            .expect("steady-state data write");

        if (i + 1) % 10 == 0 {
            // 100 heartbeats across 1,000 writes (1s cadence)
            harness.advance_clock_ns(1_000_000_000);
            harness
                .send_all_heartbeats()
                .expect("in-memory leader heartbeat");
        }
        if (i + 1) % 250 == 0 {
            // Exercise HWTBL0P1 checkpointing, HWPART01 L1 compaction & WAL segment reclamation!
            harness
                .checkpoint_and_compact_all()
                .expect("L0 checkpoint + L1 compaction");
        }
    }

    let raft_mutations_after = harness.control_plane().committed_raft_mutation_count();
    assert_eq!(
        raft_mutations_after, raft_mutations_before,
        "D1 violated: 1,000 steady-state writes + 100 heartbeats + 4 L0/L1 compactions must append 0 Raft log entries!"
    );

    let qr = harness
        .query_range_for_route_key(&rk_steady, 100_000, 1_100_000, None)
        .expect("query back 1,000 steady-state samples");
    let total_pts: usize = qr.series_points.values().map(Vec::len).sum();
    assert_eq!(total_pts, 1_000);

    harness.verify_all_invariants().expect("Inv1..Inv10 hold");
    harness.shutdown().expect("clean shutdown");
}

// ===========================================================================
// Scenario 2: Partitioned OpenRaft Leader Check-Quorum Stop & D3 Silence Window
// ===========================================================================

#[test]
fn test_partitioned_openraft_leader_quorum_lease_stop_and_d3_silence_window() {
    let harness =
        DiskClusterSimHarness::bootstrap(SimClusterConfig::default()).expect("bootstrap cluster");
    let cluster = harness.control_plane().cluster().clone();

    let old_leader = harness
        .control_plane()
        .active_leader()
        .expect("initial leader L1");
    let l1_id = old_leader.voter_id();
    let term1 = old_leader.current_term();
    assert_eq!(
        old_leader.silence_window_remaining_ns(harness.clock().now()),
        0,
        "genesis term 1 must have 0 silence window"
    );

    // Confirm L1 actively grants primary leases while connected to quorum.
    let now0 = harness.clock().now();
    let ok_grant = old_leader
        .process_heartbeat_in_memory(NodeId(1), now0, now0, &[])
        .expect("heartbeat on connected L1");
    assert!(ok_grant.leader_quorum_valid);
    assert!(ok_grant.granted_local_lease_ns > 0);

    // Isolate L1 from the remaining 2 voters!
    cluster.network_hub().isolate_node(l1_id.0);

    // Advance SimClock past 1 election timeout (3.1s > 3.0s `t_election_timeout_ns`).
    let now_after_timeout = harness.advance_clock_ns(3_100_000_000);

    // If L1 has not yet stepped down locally, its check-quorum gate MUST immediately stop renewing
    // primary leases (`!leader_quorum_valid && granted_local_lease_ns == 0`); if it already stepped
    // down, it returns `NotLeader`. Either way, zero split-brain leases can be renewed!
    match old_leader.process_heartbeat_in_memory(
        NodeId(1),
        now_after_timeout,
        now_after_timeout,
        &[],
    ) {
        Ok(grant) => {
            assert!(
                !grant.leader_quorum_valid && grant.granted_local_lease_ns == 0,
                "partitioned old leader L1 must stop renewing primary leases within <= 1 election timeout"
            );
            let stale_snap = old_leader
                .routing_snapshot(now_after_timeout)
                .expect("snapshot on isolated L1");
            for entry in stale_snap
                .group_topology(ScopeGroupId::SHARED)
                .expect("shared group")
                .tablets()
            {
                assert!(
                    !entry.primary.read_lease_valid,
                    "isolated L1 must mark all primary read leases invalid once check-quorum expires"
                );
            }
        }
        Err(ControlPlaneError::NotLeader { .. }) => {}
        Err(other) => panic!("unexpected error on partitioned L1 heartbeat: {other:?}"),
    }

    // Proposing a Raft write on isolated L1 MUST fail closed (`QuorumUnavailable` or `NotLeader`).
    let split_rk = RouteKey::parse("split:brain").expect("route key");
    assert!(
        old_leader.ensure_route_key(&split_rk).is_err(),
        "isolated minority leader L1 must not commit Raft mutations"
    );

    // Wait for (or trigger) the 2-voter majority to elect a new Leader L2 in `term > term1`!
    let majority_candidate = [NodeId(1), NodeId(2), NodeId(3)]
        .into_iter()
        .find(|&n| n != l1_id)
        .expect("majority voter");
    if cluster.current_leader_handle().is_none() {
        let _ = cluster.trigger_election_on(majority_candidate);
    }
    let new_leader = cluster
        .wait_for_leader(Duration::from_secs(4))
        .expect("2-voter majority elects L2");
    assert_ne!(new_leader.voter_id(), l1_id);
    assert!(new_leader.current_term() > term1);

    // L2 counts its silence from the newest contact by an older leader that its voters report:
    // the remaining voter was last counted by L1 at `now0` and reported the age when it voted,
    // which L2 deflates for clock drift. The window covers one check-quorum window plus one
    // lease after that contact, not after the election.
    let election_mono = harness.clock().now();
    let timing = SimClusterConfig::default().lease_timing;
    let reported_age = election_mono.0 - now0.0;
    let expected_silence = timing.contact_silence_duration_ns(timing.t_election_timeout_ns)
        - timing.drift_deflated_ns(reported_age);
    assert!(expected_silence < timing.leader_silence_duration_ns());
    let rem0 = new_leader.silence_window_remaining_ns(election_mono);
    assert_eq!(
        rem0,
        expected_silence,
        "L2 in term {} must count its silence from the newest reported contact",
        new_leader.current_term()
    );

    // Attempting an unplanned epoch bump / failover BEFORE `leader_silence_duration_ns()` MUST fail closed
    // with `ControlPlaneError::SilenceWindowActive`!
    let cat = new_leader.store().catalog_snapshot();
    let t1 = cat
        .tablets
        .get(&(ScopeGroupId::SHARED.0, 1))
        .expect("TabletId(1) record")
        .clone();
    let new_p = NodeId(t1.secondary.expect("secondary"));
    let third_node = [NodeId(1), NodeId(2), NodeId(3)]
        .into_iter()
        .find(|&n| n.0 != t1.primary && n != new_p)
        .expect("third node");

    // Renewing the current primary at the current epoch needs no silence, as in the TLA+ action
    // `RenewTabletLeaseFromCurrentCp`. Epoch changes then also wait for this leader's grants.
    let renewal = new_leader
        .process_heartbeat_in_memory(NodeId(t1.primary), election_mono, election_mono, &[])
        .expect("heartbeat during the silence window");
    assert!(renewal.leader_quorum_valid && renewal.granted_local_lease_ns > 0);
    assert!(renewal.granted_tablets.contains(&(
        ScopeGroupId::SHARED,
        TabletId(1),
        Epoch(t1.epoch)
    )));

    match new_leader.failover_tablet_unplanned(
        ScopeGroupId::SHARED,
        TabletId(1),
        new_p,
        Some(third_node),
        TabletSeq::ZERO,
        None,
        None,
        None,
        election_mono,
    ) {
        Err(ControlPlaneError::SilenceWindowActive { remaining_ns }) => {
            assert_eq!(remaining_ns, expected_silence);
        }
        other => panic!("expected SilenceWindowActive immediately after election, got {other:?}"),
    }

    // Inside the window: still blocked by `SilenceWindowActive`.
    let half_mono = harness.advance_clock_ns(4_500_000_000);
    match new_leader.failover_tablet_unplanned(
        ScopeGroupId::SHARED,
        TabletId(1),
        new_p,
        Some(third_node),
        TabletSeq::ZERO,
        None,
        None,
        None,
        half_mono,
    ) {
        Err(ControlPlaneError::SilenceWindowActive { remaining_ns }) => {
            assert_eq!(remaining_ns, expected_silence - 4_500_000_000);
        }
        other => panic!("expected SilenceWindowActive at +4.5s, got {other:?}"),
    }

    // Past the window and past the lease L2 granted at the election: unplanned failover succeeds.
    let ready_mono = harness.advance_clock_ns(5_000_000_000);
    assert_eq!(new_leader.silence_window_remaining_ns(ready_mono), 0);
    let (bumped_epoch, _) = new_leader
        .failover_tablet_unplanned(
            ScopeGroupId::SHARED,
            TabletId(1),
            new_p,
            Some(third_node),
            TabletSeq::ZERO,
            None,
            None,
            None,
            ready_mono,
        )
        .expect("failover succeeds once D3 silence window has elapsed");
    assert_eq!(bumped_epoch, Epoch(2));

    // Heal network and verify old L1 steps down and converges cleanly on L2's state machine.
    cluster.network_hub().heal_all();
    cluster
        .wait_for_log_convergence(Duration::from_secs(4))
        .expect("healed 3-voter convergence");
    assert_eq!(
        cluster.voter(l1_id).expect("L1").store().catalog_snapshot(),
        new_leader.store().catalog_snapshot()
    );

    harness.shutdown().expect("clean shutdown");
}

// ===========================================================================
// Scenario 3: 3-Node CrashFs Multi-Tenant Shuffle Sharding & T_switch Promotion
// ===========================================================================

#[test]
fn test_three_node_crashfs_multitenant_shuffle_sharding_and_t_switch_promotion() {
    let mut harness =
        DiskClusterSimHarness::bootstrap(SimClusterConfig::default()).expect("bootstrap cluster");

    let alpha = RouteKey::parse("team-alpha:prod").expect("alpha");
    let beta = RouteKey::parse("team-beta:prod").expect("beta");
    let gamma = RouteKey::parse("team-gamma:staging").expect("gamma");

    // 1. Write pre-T_switch samples (`ts in 1_000..=5_000`) across 3 tenants (12 series each).
    for s_idx in 0..12 {
        let host = format!("node-{s_idx}");
        harness
            .write_series_for_route_key(
                &alpha,
                None,
                &[mk_series(
                    "http_requests_total",
                    &host,
                    &[
                        (1_000, 10.0 + s_idx as f64),
                        (3_000, 30.0 + s_idx as f64),
                        (5_000, 50.0 + s_idx as f64),
                    ],
                )],
                5_000,
            )
            .expect("alpha pre-switch write");
        harness
            .write_series_for_route_key(
                &beta,
                None,
                &[mk_series(
                    "http_requests_total",
                    &host,
                    &[(2_000, 200.0 + s_idx as f64), (4_000, 400.0 + s_idx as f64)],
                )],
                4_000,
            )
            .expect("beta write");
        harness
            .write_series_for_route_key(
                &gamma,
                None,
                &[mk_series(
                    "mem_bytes",
                    &host,
                    &[(2_500, 9_000.0 + s_idx as f64)],
                )],
                2_500,
            )
            .expect("gamma write");
    }

    // Compact pre-T_switch data into single-scope `HWPART01` L1 parts across all 3 CrashFs nodes,
    // then checkpoint one fresh write into `HWTBL0P1` L0 so all 4 binary magic formats coexist on disk!
    let (l0_n, l1_n) = harness
        .checkpoint_and_compact_all()
        .expect("compact pre-switch L0 -> L1");
    assert!(l0_n >= 1 && l1_n >= 1);

    harness
        .write_series_for_route_key(
            &beta,
            None,
            &[mk_series(
                "http_requests_total",
                "node-0",
                &[(6_000, 600.0)],
            )],
            6_000,
        )
        .expect("extra beta write for L0 audit");
    for nid in [NodeId(1), NodeId(2), NodeId(3)] {
        let _ = harness.checkpoint_l0_on_node(nid).expect("checkpoint L0");
    }

    let mut total_l0 = 0usize;
    let mut total_l1 = 0usize;
    for nid in [NodeId(1), NodeId(2), NodeId(3)] {
        let audit = harness
            .storage_node(nid)
            .expect("node")
            .audit_on_disk_magic_headers()
            .expect("audit CrashFs magic headers");
        assert!(audit.has_manifest_hwtbman1, "{nid:?} missing HWTBMAN1");
        assert!(
            audit.wal_hwtbwal1_segments >= 1,
            "{nid:?} missing HWTBWAL1 WAL segment"
        );
        total_l0 += audit.l0_hwtbl0p1_parts;
        total_l1 += audit.l1_hwpart01_parts;
    }
    assert!(total_l0 >= 1, "expected live HWTBL0P1 L0 parts on CrashFs");
    assert!(total_l1 >= 3, "expected live HWPART01 L1 parts on CrashFs");

    // 2. Seamlessly promote `team-alpha:prod` to dedicated `ScopeGroupId(1)` at `T_switch = 10_000`!
    let switch_ts_ms = 10_000;
    let sid_alpha = harness
        .promote_tenant_to_dedicated_group(&alpha, ScopeGroupId(1), switch_ts_ms)
        .expect("promote team-alpha:prod to dedicated ScopeGroupId(1)");

    // 3. Write post-T_switch samples (`>= 10_000`), PLUS a mixed batch spanning `< T_switch` (`8_000`)
    //    and `>= T_switch` (`12_000` & `15_000` with LWW overwrite at `12_000`)!
    for s_idx in 0..12 {
        let host = format!("node-{s_idx}");
        harness
            .write_series_for_route_key(
                &alpha,
                None,
                &[mk_series(
                    "http_requests_total",
                    &host,
                    &[
                        (8_000, 80.0 + s_idx as f64),   // routed to SHARED (< 10_000)
                        (10_000, 100.0 + s_idx as f64), // routed to DEDICATED (>= 10_000)
                        (12_000, 119.0 + s_idx as f64),
                        (15_000, 150.0 + s_idx as f64),
                    ],
                )],
                15_000,
            )
            .expect("alpha cross-switch write");
        // Overwrite ts=12_000 with higher OriginSeq to verify LWW semantics on dedicated group
        harness
            .write_series_for_route_key(
                &alpha,
                None,
                &[mk_series(
                    "http_requests_total",
                    &host,
                    &[(12_000, 120.0 + s_idx as f64)],
                )],
                15_001,
            )
            .expect("alpha LWW overwrite at 12_000");
    }

    // 4. Verify pre-T_switch, post-T_switch, stitched full-range, SecondaryOffload, and instant stitch!
    let pre_q = harness
        .query_range_for_route_key(&alpha, 0, 9_999, None)
        .expect("pre-T_switch query");
    assert_eq!(pre_q.scope_id, sid_alpha);
    assert_eq!(pre_q.series_points.len(), 12);
    assert_eq!(
        pre_q.series_points[&canonical_pair("http_requests_total", "node-0")],
        vec![
            (1_000, SampleValue::Float(10.0)),
            (3_000, SampleValue::Float(30.0)),
            (5_000, SampleValue::Float(50.0)),
            (8_000, SampleValue::Float(80.0)),
        ]
    );

    let post_q = harness
        .query_range_for_route_key(&alpha, 10_000, 20_000, None)
        .expect("post-T_switch query");
    assert_eq!(post_q.series_points.len(), 12);
    assert_eq!(
        post_q.series_points[&canonical_pair("http_requests_total", "node-0")],
        vec![
            (10_000, SampleValue::Float(100.0)),
            (12_000, SampleValue::Float(120.0)),
            (15_000, SampleValue::Float(150.0)),
        ]
    );

    let full_q = harness
        .query_range_for_route_key(&alpha, 0, 20_000, None)
        .expect("cross-T_switch stitched range query");
    assert_eq!(full_q.series_points.len(), 12);
    for s_idx in 0..12 {
        let host = format!("node-{s_idx}");
        let pts = &full_q.series_points[&canonical_pair("http_requests_total", &host)];
        assert_eq!(
            pts.len(),
            7,
            "all 4 pre-switch + 3 post-switch points stitched"
        );
    }

    // SecondaryOffload bounded-staleness read (`Some(TabletSeq::FIRST)`)
    let sec_q = harness
        .query_range_for_route_key(&alpha, 0, 20_000, Some(TabletSeq::FIRST))
        .expect("SecondaryOffload stitched query");
    assert_eq!(sec_q.series_points, full_q.series_points);

    // Instant PromQL lookback across `T_switch = 10_000`:
    // At `eval_ts = 9_900` (lookback `5_000`), latest is `8_000` (`80.0 + s_idx`) from SHARED;
    // At `eval_ts = 11_000` (lookback `5_000`), latest is `10_000` (`100.0 + s_idx`) from DEDICATED!
    let inst_before = harness
        .query_instant_stitched_for_route_key(&alpha, 9_900, 5_000)
        .expect("instant lookback before switch");
    assert_eq!(
        inst_before[&canonical_pair("http_requests_total", "node-3")],
        SampleValue::Float(83.0)
    );
    let inst_after = harness
        .query_instant_stitched_for_route_key(&alpha, 11_000, 5_000)
        .expect("instant lookback across switch");
    assert_eq!(
        inst_after[&canonical_pair("http_requests_total", "node-3")],
        SampleValue::Float(103.0)
    );

    // Zero cross-tenant leakage check for `beta` and `gamma`!
    let beta_q = harness
        .query_range_for_route_key(&beta, 0, 20_000, None)
        .expect("beta query");
    assert_eq!(beta_q.series_points.len(), 12);
    assert_eq!(
        beta_q.series_points[&canonical_pair("http_requests_total", "node-0")],
        vec![
            (2_000, SampleValue::Float(200.0)),
            (4_000, SampleValue::Float(400.0)),
            (6_000, SampleValue::Float(600.0)),
        ]
    );

    let gamma_q = harness
        .query_range_for_route_key(&gamma, 0, 20_000, None)
        .expect("gamma query");
    assert_eq!(gamma_q.series_points.len(), 12);
    assert!(
        !gamma_q
            .series_points
            .contains_key(&canonical_pair("http_requests_total", "node-0")),
        "zero cross-tenant metric leakage"
    );

    harness.verify_all_invariants().expect("Inv1..Inv10 hold");
    harness.shutdown().expect("clean shutdown");
}

// ===========================================================================
// Scenario 4: Full D5 5-Step Whole-Tablet `Learner` Migration (Secondary & Primary)
// ===========================================================================

#[test]
fn test_d5_five_step_whole_tablet_learner_migration_primary_and_secondary() {
    let mut harness =
        DiskClusterSimHarness::bootstrap(SimClusterConfig::default()).expect("bootstrap cluster");

    let tenant = RouteKey::parse("mig-org:core").expect("route key");

    // Seed historical data across all tablets so `TabletId(1)` (`Primary = Node 1, Secondary = Node 2`)
    // holds L1 parts (`HWPART01`), L0 parts (`HWTBL0P1`), AND uncheckpointed WAL frames (`HWTBWAL1`)!
    for s_idx in 0..24 {
        let host = format!("srv-{s_idx}");
        harness
            .write_series_for_route_key(
                &tenant,
                None,
                &[mk_series(
                    "disk_io_ops",
                    &host,
                    &[(1_000, 10.0 + s_idx as f64), (2_000, 20.0 + s_idx as f64)],
                )],
                2_000,
            )
            .expect("seed batch 1");
    }
    harness
        .checkpoint_and_compact_all()
        .expect("compact seed batch 1 to L1");

    for s_idx in 0..24 {
        let host = format!("srv-{s_idx}");
        harness
            .write_series_for_route_key(
                &tenant,
                None,
                &[mk_series(
                    "disk_io_ops",
                    &host,
                    &[(3_000, 30.0 + s_idx as f64)],
                )],
                3_000,
            )
            .expect("seed batch 2");
    }
    for nid in [NodeId(1), NodeId(2), NodeId(3)] {
        let _ = harness.checkpoint_l0_on_node(nid).expect("checkpoint L0");
    }

    // Record a tagged write (`tag = 500_111`) before migration to test cross-migration RetryLedger idempotency (`Inv6`)!
    let dedup_series = (0..24)
        .map(|s_idx| {
            mk_series(
                "disk_io_ops",
                &format!("srv-{s_idx}"),
                &[(4_000, 40.0 + s_idx as f64)],
            )
        })
        .collect::<Vec<_>>();
    let first_tagged_receipt = harness
        .write_series_for_route_key(&tenant, Some(500_111), &dedup_series, 4_000)
        .expect("initial tagged write");
    assert!(first_tagged_receipt
        .tablet_commits
        .iter()
        .all(|(_, _, _, dedup)| !dedup));

    // -------------------------------------------------------------------------
    // PART A: D5 5-Step Secondary Migration (`TabletId(1)` Secondary: Node 2 -> Node 3)
    // -------------------------------------------------------------------------
    let s_sec = harness
        .migration_step1_register_learner(ScopeGroupId::SHARED, TabletId(1), NodeId(2), NodeId(3))
        .expect("Step 1: register Node 3 as Learner for Secondary migration");
    assert!(!s_sec.migrating_primary);
    assert_eq!(s_sec.companion_node, NodeId(1));
    assert!(s_sec.snapshot_cut_seq >= TabletSeq::FIRST);
    assert_eq!(
        harness
            .storage_node(NodeId(3))
            .expect("n3")
            .pool()
            .expect("pool")
            .tablet_fence_state(TabletId(1))
            .expect("fence")
            .role,
        TabletRole::Learner
    );

    // Concurrent foreground writes (`ts = 5_000`, `6_000`) arrive WHILE Step 2 snapshot export is in flight!
    // Primary (`Node 1`) tees live WAL frames into `Node 3`'s `ReorderBuffer` without blocking writes or reads!
    for ts in [5_000i64, 6_000i64] {
        let batch = (0..24)
            .map(|s_idx| {
                mk_series(
                    "disk_io_ops",
                    &format!("srv-{s_idx}"),
                    &[(ts, (ts / 100) as f64 + s_idx as f64)],
                )
            })
            .collect::<Vec<_>>();
        harness
            .write_series_for_route_key(&tenant, None, &batch, ts)
            .expect("concurrent write during Step 2");
    }
    let mid_q1 = harness
        .query_range_for_route_key(&tenant, 0, 10_000, None)
        .expect("mid-migration strong read");
    assert_eq!(mid_q1.series_points.len(), 24);

    // Step 2: Export fixed-manifest logical slice (`1..=snapshot_cut_seq`) from `Node 2`.
    let exported_sec = harness
        .migration_step2_export_slice(&s_sec)
        .expect("Step 2: export slice from Node 2")
        .expect("non-empty slice");

    // Verify SHA-256 slice authentication (`DEF-5`): tampering with `content_sha256` MUST fail closed!
    let mut corrupted = exported_sec.clone();
    corrupted.0.content_sha256[0] ^= 0xFF;
    match harness.migration_step3_install_slice_and_catchup_tail(&s_sec, Some(&corrupted)) {
        Err(SimHarnessError::Contract(ContractError::SliceIntegrityMismatch(_))) => {}
        other => panic!("expected SliceIntegrityMismatch on tampered slice, got {other:?}"),
    }

    // Step 3: Install valid logical slice on `Node 3` & drain buffered live WAL tail!
    let ms_sec = harness
        .migration_step3_install_slice_and_catchup_tail(&s_sec, Some(&exported_sec))
        .expect("Step 3: install slice and catch up WAL tail on Node 3");
    assert!(ms_sec.fully_caught_up);

    // Another concurrent write after Step 3 before Step 4 cutover!
    let batch_7k = (0..24)
        .map(|s_idx| {
            mk_series(
                "disk_io_ops",
                &format!("srv-{s_idx}"),
                &[(7_000, 70.0 + s_idx as f64)],
            )
        })
        .collect::<Vec<_>>();
    harness
        .write_series_for_route_key(&tenant, None, &batch_7k, 7_000)
        .expect("concurrent write between Step 3 and Step 4");

    // Step 4: Atomic Raft epoch bump (`Epoch 1 -> 2`) & cutover (`Node 2` -> `RetainedSource`, `Node 3` -> `Secondary`)!
    let ep_after_sec_mig = harness
        .migration_step4_revoke_lease_and_cutover(&s_sec)
        .expect("Step 4: cutover Secondary migration to Node 3");
    assert_eq!(ep_after_sec_mig, Epoch(2));
    assert_eq!(
        harness
            .storage_node(NodeId(2))
            .expect("n2")
            .pool()
            .expect("pool")
            .tablet_fence_state(TabletId(1))
            .expect("n2 fence")
            .role,
        TabletRole::RetainedSource
    );

    // Step 5 `Inv7` Barrier Proof: attempting physical reclamation BEFORE dual-coverage milestone
    // confirmation MUST be rejected by `openraft`, leaving `Node 2`'s replica & WAL tracker pin intact!
    let probe_seg = WalSegmentSpan {
        segment_seq: 999,
        per_tablet_max_seq: BTreeMap::from([(TabletId(1), TabletSeq(u64::MAX))]),
    };
    assert!(
        !harness
            .storage_node(NodeId(2))
            .expect("n2")
            .pool()
            .expect("pool")
            .wal_tracker()
            .can_reclaim_closed_segment(&probe_seg),
        "RetainedSource TabletId(1) on Node 2 must still pin WAL reclamation before Step 5"
    );
    assert!(
        harness
            .migration_step5_verify_coverage_and_reclaim_source(&s_sec, false)
            .is_err(),
        "Inv7 barrier must block Step 5 physical deletion until new active pair confirms dual coverage"
    );
    assert!(harness
        .storage_node(NodeId(2))
        .expect("n2")
        .pool()
        .expect("pool")
        .tablet_fence_state(TabletId(1))
        .is_ok());

    // Now confirm dual-coverage milestones and complete Step 5 physical source deletion!
    harness
        .migration_step5_verify_coverage_and_reclaim_source(&s_sec, true)
        .expect("Step 5: verify dual coverage and reclaim Node 2");
    assert!(matches!(
        harness
            .storage_node(NodeId(2))
            .expect("n2")
            .pool()
            .expect("pool")
            .tablet_fence_state(TabletId(1)),
        Err(ContractError::UnknownTablet(TabletId(1)))
    ));
    assert!(
        harness
            .storage_node(NodeId(2))
            .expect("n2")
            .pool()
            .expect("pool")
            .wal_tracker()
            .can_reclaim_closed_segment(&probe_seg),
        "remove_tablet on Node 2 must immediately release TabletId(1)'s checkpoint_cut_seq WAL pin"
    );

    // -------------------------------------------------------------------------
    // PART B: D5 5-Step Primary Migration (`TabletId(1)` Primary: Node 1 -> Node 2, Secondary stays Node 3)
    // -------------------------------------------------------------------------
    let s_pri = harness
        .migration_step1_register_learner(ScopeGroupId::SHARED, TabletId(1), NodeId(1), NodeId(2))
        .expect("Step 1: register Node 2 as Learner for Primary migration");
    assert!(s_pri.migrating_primary);
    assert_eq!(s_pri.companion_node, NodeId(3));

    // Concurrent writes (`ts = 8_000`, `9_000`) while Primary migration snapshot is exported & installed!
    let batch_8k = (0..24)
        .map(|s_idx| {
            mk_series(
                "disk_io_ops",
                &format!("srv-{s_idx}"),
                &[(8_000, 80.0 + s_idx as f64)],
            )
        })
        .collect::<Vec<_>>();
    harness
        .write_series_for_route_key(&tenant, None, &batch_8k, 8_000)
        .expect("concurrent write during Primary migration Step 2");

    let exported_pri = harness
        .migration_step2_export_slice(&s_pri)
        .expect("Step 2: export slice from Primary Node 1")
        .expect("non-empty slice");
    let ms_pri = harness
        .migration_step3_install_slice_and_catchup_tail(&s_pri, Some(&exported_pri))
        .expect("Step 3: install slice and catch up Learner Node 2");
    assert!(ms_pri.fully_caught_up);

    let batch_9k = (0..24)
        .map(|s_idx| {
            mk_series(
                "disk_io_ops",
                &format!("srv-{s_idx}"),
                &[(9_000, 90.0 + s_idx as f64)],
            )
        })
        .collect::<Vec<_>>();
    harness
        .write_series_for_route_key(&tenant, None, &batch_9k, 9_000)
        .expect("concurrent write between Primary Step 3 and Step 4");

    // Prove that attempting `cutover_migration` BEFORE `confirm_lease_revoked` fails closed with
    // `OldPrimaryLeaseActive` (no premature Primary promotion while outgoing Primary holds lease!).
    let leader = harness.control_plane().active_leader().expect("leader");
    let p1_comm = harness
        .storage_node(NodeId(1))
        .expect("n1")
        .pool()
        .expect("pool")
        .tablet_fence_state(TabletId(1))
        .expect("fence")
        .committed_seq;
    match leader.cutover_migration(
        ScopeGroupId::SHARED,
        TabletId(1),
        s_pri.start_epoch,
        p1_comm,
        harness.clock().now(),
    ) {
        Err(ControlPlaneError::OldPrimaryLeaseActive { tablet_id, holder }) => {
            assert_eq!(tablet_id, TabletId(1));
            assert_eq!(holder, NodeId(1));
        }
        other => panic!("expected OldPrimaryLeaseActive before lease revocation, got {other:?}"),
    }

    // Step 4: Revoke `Node 1`'s lease (`confirm_lease_revoked`) -> immediate 0-wait cutover to `Node 2` (`Epoch 3`)!
    let ep_after_pri_mig = harness
        .migration_step4_revoke_lease_and_cutover(&s_pri)
        .expect("Step 4: revoke Node 1 lease and promote Node 2 to Primary");
    assert_eq!(ep_after_pri_mig, Epoch(3));

    // Verify cross-migration `RetryLedger` deduplication (`Inv6`): re-submitting `tag = 500_111`
    // now hits `Node 2` (the new Primary of `TabletId(1)`) and MUST return `deduplicated == true`!
    let replay_receipt = harness
        .write_series_for_route_key(&tenant, Some(500_111), &dedup_series, 9_500)
        .expect("idempotent replay across Primary & Secondary migrations");
    let orig_by_tid: BTreeMap<_, _> = first_tagged_receipt
        .tablet_commits
        .iter()
        .map(|&(_, tid, rec, _)| (tid, rec))
        .collect();
    assert_eq!(orig_by_tid.len(), replay_receipt.tablet_commits.len());
    for &(_, tid2, rec2, dedup2) in &replay_receipt.tablet_commits {
        assert!(dedup2, "replay on {tid2:?} must hit migrated RetryLedger");
        assert_eq!(
            orig_by_tid[&tid2], rec2,
            "migrated RetryLedger must return identical SubBatchReceipt"
        );
    }

    // Write post-cutover batch (`ts = 10_000`) to the new active pair `(Primary = Node 2, Secondary = Node 3)`.
    let batch_10k = (0..24)
        .map(|s_idx| {
            mk_series(
                "disk_io_ops",
                &format!("srv-{s_idx}"),
                &[(10_000, 100.0 + s_idx as f64)],
            )
        })
        .collect::<Vec<_>>();
    harness
        .write_series_for_route_key(&tenant, None, &batch_10k, 10_000)
        .expect("post-Primary-migration foreground write");

    // Step 5: Reject early drop (`false`), then verify dual coverage & physically reclaim `Node 1` (`true`)!
    assert!(harness
        .migration_step5_verify_coverage_and_reclaim_source(&s_pri, false)
        .is_err());
    harness
        .migration_step5_verify_coverage_and_reclaim_source(&s_pri, true)
        .expect("Step 5: reclaim old Primary Node 1");
    assert!(matches!(
        harness
            .storage_node(NodeId(1))
            .expect("n1")
            .pool()
            .expect("pool")
            .tablet_fence_state(TabletId(1)),
        Err(ContractError::UnknownTablet(TabletId(1)))
    ));

    // Verify zero write loss & zero duplicates across all 10 timestamps (`1_000..=10_000`) on BOTH Primary & Secondary!
    let final_pri_q = harness
        .query_range_for_route_key(&tenant, 0, 20_000, None)
        .expect("final PrimaryLease query");
    let final_sec_q = harness
        .query_range_for_route_key(&tenant, 0, 20_000, Some(TabletSeq::FIRST))
        .expect("final SecondaryOffload query");
    assert_eq!(final_pri_q.series_points.len(), 24);
    assert_eq!(final_pri_q.series_points, final_sec_q.series_points);
    for s_idx in 0..24 {
        let pts =
            &final_pri_q.series_points[&canonical_pair("disk_io_ops", &format!("srv-{s_idx}"))];
        assert_eq!(
            pts.len(),
            10,
            "expected all 10 committed points without loss or duplication"
        );
    }

    harness.verify_all_invariants().expect("Inv1..Inv10 hold");
    harness.shutdown().expect("clean shutdown");
}

// ===========================================================================
// Scenario 5: CrashFs Power Cut, BackfillingSecondary & RetainedSource Reboot
// ===========================================================================

#[test]
fn test_single_node_crashfs_power_cut_failover_backfilling_and_retained_source_recovery() {
    let mut harness =
        DiskClusterSimHarness::bootstrap(SimClusterConfig::default()).expect("bootstrap cluster");

    let tenant = RouteKey::parse("fin-core:ledger").expect("route key");

    // 1. Write historical batches (`ts = 1_000..=3_000`), compact to `HWPART01` L1 + `HWTBL0P1` L0,
    //    AND leave committed WAL tail (`ts = 4_000`, `5_000`) uncheckpointed in `HWTBWAL1`!
    for ts in [1_000i64, 2_000i64] {
        let batch = (0..16)
            .map(|s_idx| {
                mk_series(
                    "tx_latency_ms",
                    &format!("gw-{s_idx}"),
                    &[(ts, (ts / 10) as f64 + s_idx as f64)],
                )
            })
            .collect::<Vec<_>>();
        harness
            .write_series_for_route_key(&tenant, None, &batch, ts)
            .expect("historical L1 batch");
    }
    harness
        .checkpoint_and_compact_all()
        .expect("compact historical batches to HWPART01 L1");

    let batch_3k = (0..16)
        .map(|s_idx| {
            mk_series(
                "tx_latency_ms",
                &format!("gw-{s_idx}"),
                &[(3_000, 300.0 + s_idx as f64)],
            )
        })
        .collect::<Vec<_>>();
    harness
        .write_series_for_route_key(&tenant, None, &batch_3k, 3_000)
        .expect("historical L0 batch");
    for nid in [NodeId(1), NodeId(2), NodeId(3)] {
        let _ = harness.checkpoint_l0_on_node(nid).expect("checkpoint L0");
    }

    // Uncheckpointed WAL-only batches (`ts = 4_000`, and `ts = 5_000` with `request_tag = 777_001`)!
    let batch_4k = (0..16)
        .map(|s_idx| {
            mk_series(
                "tx_latency_ms",
                &format!("gw-{s_idx}"),
                &[(4_000, 400.0 + s_idx as f64)],
            )
        })
        .collect::<Vec<_>>();
    harness
        .write_series_for_route_key(&tenant, None, &batch_4k, 4_000)
        .expect("uncheckpointed WAL batch 4k");

    let batch_5k_tagged = (0..16)
        .map(|s_idx| {
            mk_series(
                "tx_latency_ms",
                &format!("gw-{s_idx}"),
                &[(5_000, 500.0 + s_idx as f64)],
            )
        })
        .collect::<Vec<_>>();
    let pre_crash_receipt = harness
        .write_series_for_route_key(&tenant, Some(777_001), &batch_5k_tagged, 5_000)
        .expect("tagged pre-crash WAL batch 5k");

    // 2. Inject sudden `CrashFs` power cut on `NodeId(1)`!
    harness
        .crash_node_power_loss(NodeId(1))
        .expect("power-cut crash on NodeId(1)");
    assert!(!harness.storage_node(NodeId(1)).expect("n1").is_online());

    // Attempting unplanned failover BEFORE `NodeId(1)`'s monotonic read lease expires MUST fail closed
    // with `ControlPlaneError::OldPrimaryLeaseActive` (`Inv10`)!
    match harness.failover_tablets_from_crashed_node(NodeId(1)) {
        Err(SimHarnessError::ControlPlane(ControlPlaneError::OldPrimaryLeaseActive {
            holder,
            ..
        })) => {
            assert_eq!(holder, NodeId(1));
        }
        other => panic!("expected OldPrimaryLeaseActive before lease expiry, got {other:?}"),
    }

    // Advance clock past lease hold bound (`8.0s > ~7.14s`) and run failover onto surviving `(NodeId(2), NodeId(3))`!
    harness.advance_clock_ns(8_000_000_000);
    let transitioned = harness
        .failover_tablets_from_crashed_node(NodeId(1))
        .expect("failover tablets from crashed NodeId(1)");
    assert!(
        transitioned.len() >= 2,
        "both Primary and Secondary tablets hosted on NodeId(1) must transition to Epoch(2)"
    );

    // 3. BEFORE historical backfill runs:
    //    (a) Cross-failover retry of `request_tag = 777_001` MUST deduplicate cleanly (`Inv6`)!
    let retry_after_crash = harness
        .write_series_for_route_key(&tenant, Some(777_001), &batch_5k_tagged, 5_500)
        .expect("cross-crash idempotent retry");
    let pre_by_tid: BTreeMap<_, _> = pre_crash_receipt
        .tablet_commits
        .iter()
        .map(|&(_, tid, rec, _)| (tid, rec))
        .collect();
    assert_eq!(pre_by_tid.len(), retry_after_crash.tablet_commits.len());
    for &(_, tid2, rec2, dedup2) in &retry_after_crash.tablet_commits {
        assert!(
            dedup2,
            "cross-crash retry on {tid2:?} must hit promoted RetryLedger"
        );
        assert_eq!(pre_by_tid[&tid2], rec2);
    }

    //    (b) Brand-new foreground writes (`ts = 20_000..=22_000`) MUST succeed immediately on
    //        `(Primary, BackfillingSecondary)` without waiting for historical backfill (`D2 rule 4`)!
    for ts in [20_000i64, 21_000i64, 22_000i64] {
        let fg_batch = (0..16)
            .map(|s_idx| {
                mk_series(
                    "tx_latency_ms",
                    &format!("gw-{s_idx}"),
                    &[(ts, (ts / 10) as f64 + s_idx as f64)],
                )
            })
            .collect::<Vec<_>>();
        harness
            .write_series_for_route_key(&tenant, None, &fg_batch, ts)
            .expect("immediate foreground write while BackfillingSecondary has historical gap");
    }

    //    (c) Foreground reads AND full-range reads (via Primary / historical fallback) work immediately!
    let fg_q = harness
        .query_range_for_route_key(&tenant, 20_000, 25_000, None)
        .expect("foreground window query during backfill");
    assert_eq!(fg_q.series_points.len(), 16);
    let full_during_bf = harness
        .query_range_for_route_key(&tenant, 0, 25_000, Some(TabletSeq::FIRST))
        .expect("SecondaryOffload + historical donor fallback query while backfilling");
    for s_idx in 0..16 {
        let pts =
            &full_during_bf.series_points[&canonical_pair("tx_latency_ms", &format!("gw-{s_idx}"))];
        assert_eq!(
            pts.len(),
            8,
            "all 5 pre-crash + 3 post-crash points visible"
        );
    }

    // 4. Reboot `NodeId(1)` from cold `CrashImage::recover()`!
    //    `PersistentTabletPool::open` verifies `HWTBMAN1` + `HWTBL0P1` + `HWPART01` and replays
    //    uncheckpointed `HWTBWAL1` frames (`ts = 4_000, 5_000`), fencing superseded replicas into `RetainedSource`!
    let retained_tids = harness
        .reboot_crashed_node(NodeId(1))
        .expect("reboot NodeId(1) from CrashImage::recover()");
    assert!(!retained_tids.is_empty());
    for &tid in &retained_tids {
        let fence = harness
            .storage_node(NodeId(1))
            .expect("n1")
            .pool()
            .expect("pool")
            .tablet_fence_state(tid)
            .expect("recovered fence");
        assert_eq!(fence.role, TabletRole::RetainedSource);
        assert!(fence.fenced_epoch >= Epoch(2));
    }

    // Premature donor retirement BEFORE `BackfillingSecondary` finishes catch-up MUST be rejected!
    let first_retained = retained_tids[0];
    assert!(
        harness
            .retire_and_reclaim_retained_donor(ScopeGroupId::SHARED, first_retained, NodeId(1))
            .is_err(),
        "openraft must forbid retiring RetainedSource donor before active pair is dual-covered"
    );

    // 5. Run background logical slice backfill pulling historical `1..=backfill_cut_seq` from
    //    rebooted `RetainedSource` `NodeId(1)` into the `BackfillingSecondary` replicas!
    let backfilled_count = harness
        .run_background_backfill(Some(NodeId(1)))
        .expect("background logical slice backfill from rebooted RetainedSource NodeId(1)");
    assert!(backfilled_count >= 2);

    // Now retire & physically reclaim `NodeId(1)`'s superseded `RetainedSource` replicas!
    for tid in retained_tids {
        harness
            .retire_and_reclaim_retained_donor(ScopeGroupId::SHARED, tid, NodeId(1))
            .expect("retire and reclaim RetainedSource after dual coverage restored");
    }

    // Verify 100% of historical (L1 + L0 + WAL-replayed) + post-crash samples across Primary & Secondary!
    let post_bf_pri = harness
        .query_range_for_route_key(&tenant, 0, 30_000, None)
        .expect("PrimaryLease full query after backfill & donor retirement");
    let post_bf_sec = harness
        .query_range_for_route_key(&tenant, 0, 30_000, Some(TabletSeq::FIRST))
        .expect("SecondaryOffload full query after backfill & donor retirement");
    assert_eq!(post_bf_pri.series_points, post_bf_sec.series_points);
    for s_idx in 0..16 {
        let pts =
            &post_bf_pri.series_points[&canonical_pair("tx_latency_ms", &format!("gw-{s_idx}"))];
        assert_eq!(pts.len(), 8);
    }
    assert!(harness.acked_sub_batches_len() >= 8);

    harness.verify_all_invariants().expect("Inv1..Inv10 hold");
    harness.shutdown().expect("clean shutdown");
}

/// The two crashes of v2 seed 10, without a random schedule or a background repair.
#[test]
fn second_failover_preserves_the_returned_donors_history() {
    check_returned_donor_history(false);
}

#[test]
fn replacing_an_unrepaired_secondary_still_preserves_history_on_the_next_failover() {
    check_returned_donor_history(true);
}

#[test]
fn interrupted_secondary_install_keeps_the_donor_readable_and_can_resume() {
    use hourwing_faultfs::CrashLimits;
    use hourwing_tablet_contract::{
        LogicalSliceSelector, SeqRange, TabletStorageEngine, TimeRange,
    };

    let config = SimClusterConfig {
        tablets_per_group: 1,
        ..SimClusterConfig::default()
    };
    let normal = config.disk_limits;
    let mut h = DiskClusterSimHarness::bootstrap(config).unwrap();
    let tenant = RouteKey::parse("recovery:install").unwrap();
    let input = [mk_series("temperature", "a", &[(1_000, 42.0)])];
    let ack = h
        .write_series_for_route_key(&tenant, Some(1), &input, 1_000)
        .unwrap();
    let (group, tid, receipt, _) = ack.tablet_commits[0];
    let donor = NodeId(2);
    let replacement = NodeId(3);
    h.crash_node_power_loss(donor).unwrap();
    h.advance_clock_ns(8_000_000_000);
    h.failover_tablets_from_crashed_node(donor).unwrap();
    h.reboot_crashed_node(donor).unwrap();
    h.crash_node_power_loss(replacement).unwrap();
    h.advance_clock_ns(8_000_000_000);

    let (bytes, inodes) = h.disk_usage()[&donor];
    h.set_node_disk_limits(
        donor,
        CrashLimits {
            max_total_bytes: bytes,
            max_nodes: inodes,
            ..normal
        },
    )
    .unwrap();
    let err = h
        .failover_tablets_from_crashed_node(replacement)
        .unwrap_err();
    assert!(
        matches!(err, SimHarnessError::Contract(ContractError::StorageIo(ref msg)) if msg.contains("os error 28")),
        "{err}"
    );
    h.set_node_disk_limits(donor, normal).unwrap();
    h.crash_node_power_loss(donor).unwrap();
    h.reboot_crashed_node(donor).unwrap();
    let recovered = h.storage_node(donor).unwrap().pool().unwrap();
    let selector = LogicalSliceSelector {
        scope_group: group,
        tablet_id: tid,
        slot_range: recovered.tablet_fence_state(tid).unwrap().slot_range,
        scope_filter: None,
        seq_range: SeqRange::new(receipt.tablet_seq, receipt.tablet_seq).unwrap(),
        time_range: TimeRange::inclusive(0, 2_000).unwrap(),
    };
    let (_, before_retry) = recovered.export_logical_slice(&selector).unwrap();
    assert_eq!(before_retry[0].samples[0].value, SampleValue::Float(42.0));

    h.failover_tablets_from_crashed_node(replacement).unwrap();
    h.run_background_backfill(None).unwrap();
    let fresh = [mk_series("temperature", "a", &[(2_000, 43.0)])];
    h.write_series_for_route_key(&tenant, Some(2), &fresh, 2_000)
        .unwrap();
    let read = h
        .query_range_for_route_key(&tenant, 0, 2_000, Some(TabletSeq(2)))
        .unwrap();
    assert_eq!(
        read.series_points[&canonical_pair("temperature", "a")],
        [
            (1_000, SampleValue::Float(42.0)),
            (2_000, SampleValue::Float(43.0))
        ]
    );
    h.verify_all_invariants().unwrap();
    h.shutdown().unwrap();
}

fn check_returned_donor_history(replace_incomplete_secondary: bool) {
    use hourwing_tablet_contract::{
        LogicalSliceSelector, SeqRange, TabletStorageEngine, TimeRange,
    };

    let mut h = DiskClusterSimHarness::bootstrap(SimClusterConfig::default()).unwrap();
    let tenant = RouteKey::parse("seed-10:gamma").unwrap();
    let batch = [mk_series("g6_metric", "h-4", &[(1_000, 42.0)])];
    let receipt = h
        .write_series_for_route_key(&tenant, Some(1), &batch, 1_000)
        .unwrap();
    let (group, tablet, ack, _) = receipt.tablet_commits[0];
    assert_eq!((tablet, ack.tablet_seq), (TabletId(2), TabletSeq::FIRST));

    let primary = NodeId(2);
    let returned = NodeId(3);
    let replacement = NodeId(1);
    h.crash_node_power_loss(returned).unwrap();
    h.advance_clock_ns(8_000_000_000);
    h.failover_tablets_from_crashed_node(returned).unwrap();
    h.reboot_crashed_node(returned).unwrap();
    let coverage = h
        .storage_node(replacement)
        .unwrap()
        .pool()
        .unwrap()
        .tablet_coverage(tablet)
        .unwrap();
    assert!(!coverage.is_fully_caught_up());
    let donor = h.storage_node(returned).unwrap().pool().unwrap();
    let fence = donor.tablet_fence_state(tablet).unwrap();
    assert_eq!(fence.role, TabletRole::RetainedSource);
    let selector = LogicalSliceSelector {
        scope_group: group,
        tablet_id: tablet,
        slot_range: fence.slot_range,
        scope_filter: None,
        seq_range: SeqRange::new(ack.tablet_seq, ack.tablet_seq).unwrap(),
        time_range: TimeRange::inclusive(0, 2_000).unwrap(),
    };
    let (_, chunks) = donor.export_logical_slice(&selector).unwrap();
    assert_eq!(chunks[0].samples[0].value, SampleValue::Float(42.0));

    if replace_incomplete_secondary {
        h.crash_node_power_loss(replacement).unwrap();
        h.advance_clock_ns(8_000_000_000);
        h.failover_tablets_from_crashed_node(replacement).unwrap();
        h.reboot_crashed_node(replacement).unwrap();
    }
    h.crash_node_power_loss(primary).unwrap();
    h.advance_clock_ns(8_000_000_000);
    if !replace_incomplete_secondary {
        // A caller that skips disk repair must not detach the sole online donor from the catalog.
        let leader = h.control_plane().active_leader().unwrap();
        let before = leader.store().catalog_snapshot();
        let proposal = leader.failover_tablet_unplanned(
            group,
            tablet,
            replacement,
            Some(returned),
            ack.tablet_seq,
            Some(selector.time_range),
            Some(replacement),
            None,
            h.clock().now(),
        );
        assert!(
            proposal.is_err(),
            "unrepaired promotion reusing a retained donor: {proposal:?}"
        );
        assert_eq!(leader.store().catalog_snapshot(), before);
    }
    h.failover_tablets_from_crashed_node(primary).unwrap();
    h.verify_all_invariants().unwrap();
    if !replace_incomplete_secondary {
        // This disk already held the acknowledged prefix when it was assigned the new role.
        // Check it before any background worker can reconstruct an erased copy.
        let disk = h.storage_node(returned).unwrap().pool().unwrap();
        let (_, held) = disk
            .export_logical_slice(&selector)
            .expect("returning donor retains the acknowledged prefix across enrollment");
        assert!(
            held.iter()
                .flat_map(|c| &c.samples)
                .any(|s| { s.value == SampleValue::Float(42.0) }),
            "returning donor lost its acknowledged prefix at enrollment"
        );
    }
    h.run_background_backfill(None).unwrap();
    for member in [replacement, returned] {
        let pool = h.storage_node(member).unwrap().pool().unwrap();
        let (_, chunks) = pool.export_logical_slice(&selector).unwrap();
        assert_eq!(chunks[0].samples[0].value, SampleValue::Float(42.0));
    }
    let result = h
        .query_range_for_route_key(&tenant, 0, 2_000, None)
        .unwrap();
    assert_eq!(
        result.series_points[&canonical_pair("g6_metric", "h-4")],
        [(1_000, SampleValue::Float(42.0))]
    );
    h.shutdown().unwrap();
}

// ===========================================================================
// Scenario 6: Async Tokio Caller Nesting Safety (`DedicatedRaftExecutor`)
// ===========================================================================

#[test]
fn test_openraft_control_plane_safe_inside_tokio_async_caller_context() {
    let caller_rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .expect("build caller tokio runtime");

    caller_rt.block_on(async {
        let jh = tokio::spawn(async move {
            let mut harness = DiskClusterSimHarness::bootstrap(SimClusterConfig::default())
                .expect("bootstrap inside tokio::spawn");
            let rk = RouteKey::parse("async-http:ingest").expect("route key");
            let sid = harness
                .control_plane()
                .ensure_route_key(&rk)
                .expect("ensure_route_key inside async task");
            harness
                .control_plane()
                .set_scope_quota(sid, QuotaLimits::default())
                .expect("set_scope_quota inside async task");
            harness
                .write_series_for_route_key(
                    &rk,
                    None,
                    &[mk_series(
                        "rpc_count",
                        "edge-1",
                        &[(1_000, 7.0), (2_000, 9.0)],
                    )],
                    2_000,
                )
                .expect("write inside async task");
            let qr = harness
                .query_range_for_route_key(&rk, 0, 5_000, None)
                .expect("query inside async task");
            assert_eq!(qr.series_points.len(), 1);
            harness.verify_all_invariants().expect("invariants hold");
            harness.shutdown().expect("shutdown inside async task");
        });
        jh.await
            .expect("async task completed without nested-runtime panic");
    });
}

// ===========================================================================
// Scenario 7: Deterministic Multi-Seed Chaos, Promotion & Migration Matrix
// ===========================================================================

#[test]
fn test_multi_seed_disk_cluster_fault_and_migration_matrix() {
    for seed in 0u64..4 {
        let mut harness = DiskClusterSimHarness::bootstrap(SimClusterConfig::default())
            .expect("bootstrap cluster");
        let rk_a = RouteKey::parse(&format!("seed-{seed}:alpha")).expect("rk_a");
        let rk_b = RouteKey::parse(&format!("seed-{seed}:beta")).expect("rk_b");

        let mut rng = seed
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1442695040888963407);
        let mut next_u64 = || {
            rng ^= rng >> 12;
            rng ^= rng << 25;
            rng ^= rng >> 27;
            rng.wrapping_mul(0x2545F4914F6CDD1D)
        };

        // Phase 1: Interleaved writes & L0/L1 compactions
        for step in 1..=8i64 {
            let ts = step * 1_000;
            let host_idx = next_u64() % 6;
            harness
                .write_series_for_route_key(
                    &rk_a,
                    None,
                    &[mk_series(
                        "chaos_metric",
                        &format!("h-{host_idx}"),
                        &[(ts, (ts as f64) + (seed as f64))],
                    )],
                    ts,
                )
                .expect("phase 1 rk_a write");
            harness
                .write_series_for_route_key(
                    &rk_b,
                    None,
                    &[mk_series(
                        "chaos_metric",
                        &format!("h-{host_idx}"),
                        &[(ts, (ts as f64) * 2.0)],
                    )],
                    ts,
                )
                .expect("phase 1 rk_b write");
            if step % 4 == 0 {
                harness.checkpoint_and_compact_all().expect("compact");
            }
        }
        harness.verify_all_invariants().expect("phase 1 invariants");

        // Phase 2: Promote `rk_a` at `T_switch = 10_000` and migrate a tablet (`Primary` on even seeds, `Secondary` on odd seeds)
        harness
            .promote_tenant_to_dedicated_group(&rk_a, ScopeGroupId(10 + seed as u32), 10_000)
            .expect("promote rk_a");

        let target_tid = TabletId((seed % 4) + 1);
        let (p_id, s_id) = {
            let cat = harness
                .control_plane()
                .active_leader()
                .expect("leader")
                .store()
                .catalog_snapshot();
            let rec = &cat.tablets[&(ScopeGroupId::SHARED.0, target_tid.0)];
            (NodeId(rec.primary), NodeId(rec.secondary.expect("sec")))
        };
        let third_node = [NodeId(1), NodeId(2), NodeId(3)]
            .into_iter()
            .find(|&n| n != p_id && n != s_id)
            .expect("third node");
        let src_node = if seed % 2 == 0 { p_id } else { s_id };
        harness
            .run_full_tablet_migration(ScopeGroupId::SHARED, target_tid, src_node, third_node)
            .expect("D5 full tablet migration");

        // Phase 3: Post-switch writes + CrashFs power loss on one node + failover + reboot + backfill!
        for step in 10..=14i64 {
            let ts = step * 1_000;
            let host_idx = next_u64() % 6;
            harness
                .write_series_for_route_key(
                    &rk_a,
                    None,
                    &[mk_series(
                        "chaos_metric",
                        &format!("h-{host_idx}"),
                        &[(ts, (ts as f64) + (seed as f64))],
                    )],
                    ts,
                )
                .expect("phase 3 rk_a write");
        }

        let victim = NodeId((seed % 3) + 1);
        harness.crash_node_power_loss(victim).expect("crash victim");
        harness.advance_clock_ns(8_000_000_000);
        harness
            .failover_tablets_from_crashed_node(victim)
            .expect("failover victim");

        // Foreground writes while victim is offline & BackfillingSecondary active!
        harness
            .write_series_for_route_key(
                &rk_a,
                None,
                &[mk_series("chaos_metric", "h-0", &[(20_000, 999.0)])],
                20_000,
            )
            .expect("post-crash write rk_a");
        harness
            .write_series_for_route_key(
                &rk_b,
                None,
                &[mk_series("chaos_metric", "h-0", &[(20_000, 888.0)])],
                20_000,
            )
            .expect("post-crash write rk_b");

        let _ = harness.reboot_crashed_node(victim).expect("reboot victim");
        let _ = harness
            .run_background_backfill(None)
            .expect("background backfill");

        let qa = harness
            .query_range_for_route_key(&rk_a, 0, 25_000, None)
            .expect("query rk_a");
        let qb = harness
            .query_range_for_route_key(&rk_b, 0, 25_000, Some(TabletSeq::FIRST))
            .expect("query rk_b SecondaryOffload");
        assert!(!qa.series_points.is_empty());
        assert!(!qb.series_points.is_empty());

        harness
            .verify_all_invariants()
            .expect("final seed invariants");
        harness.shutdown().expect("shutdown");
    }
}
