// SPDX-License-Identifier: Apache-2.0
//! Bounded fixtures for the ordinary strong-read and write paths.
use super::*;
use hourwing_router::plan_decoded_write_batch;
use hourwing_tablet_contract::{
    BackfillSourceState, CommittedReadView, ContractError, CoverageManifest, OriginSeq,
    ReadWatermark, RetryLedgerKey, ScopeId, SeqRange, TabletRegistration, TabletRole, TabletSeq,
    TabletStorageEngine, TimeRange,
};

fn setup(tablets: u16) -> (DiskClusterSimHarness, RouteKey) {
    let h = DiskClusterSimHarness::bootstrap(SimClusterConfig {
        tablets_per_group: tablets,
        shared_shuffle_k: 32,
        ..Default::default()
    })
    .unwrap();
    (h, RouteKey::parse("test:watermarks").unwrap())
}

// Install a controlled, gap-free local prefix. The watermark fixtures query an empty time window.
fn install_prefix(
    h: &mut DiskClusterSimHarness,
    group: ScopeGroupId,
    tid: TabletId,
    node: NodeId,
    seq: u64,
) {
    let pool = h.storage_node_mut(node).unwrap().pool_mut().unwrap();
    let f = pool.tablet_fence_state(tid).unwrap();
    let mut coverage = CoverageManifest::new_full(group, tid, f.slot_range, f.installed_epoch);
    if seq > 0 {
        coverage
            .record_committed_write(
                SeqRange::new(TabletSeq::FIRST, TabletSeq(seq)).unwrap(),
                None,
            )
            .unwrap();
    }
    let reg = TabletRegistration::standard(
        group,
        tid,
        f.slot_range,
        f.installed_epoch,
        f.role,
        coverage,
    );
    pool.register_tablet(reg).unwrap();
}

#[derive(Clone, Copy)]
enum Read {
    PrimaryRange,
    SecondaryRange,
    Instant,
}

fn query(
    h: &mut DiskClusterSimHarness,
    route: &RouteKey,
    read: Read,
) -> Result<(), SimHarnessError> {
    match read {
        Read::PrimaryRange => h.query_range_for_route_key(route, 90, 110, None).map(drop),
        Read::SecondaryRange => h
            .query_range_for_route_key(route, 90, 110, Some(TabletSeq::FIRST))
            .map(drop),
        Read::Instant => h
            .query_instant_stitched_for_route_key(route, 110, 20)
            .map(drop),
    }
}

#[test]
fn successful_reads_share_component_floors_and_failed_fanout_does_not_publish() {
    use Read::*;
    for (first, second) in [
        (PrimaryRange, SecondaryRange),
        (Instant, SecondaryRange),
        (SecondaryRange, PrimaryRange),
        (SecondaryRange, Instant),
    ] {
        let (mut h, route) = setup(2);
        h.promote_tenant_to_dedicated_group(&route, ScopeGroupId(17), 100)
            .unwrap();
        let cat = h
            .control_plane()
            .active_leader()
            .unwrap()
            .store()
            .catalog_snapshot();
        // Both groups have two tablets. The aggregate max increases, but one dedicated
        // tablet regresses. Other tablets need only satisfy the caller's per-tablet minimum.
        let mut last_group = None;
        for t in cat.tablets.values() {
            let group = ScopeGroupId(t.scope_group);
            let (old, new) = if last_group == Some(group) {
                (1, 1)
            } else if group.is_shared() {
                (5, 6)
            } else {
                (2, 1)
            };
            last_group = Some(group);
            let (p, s) = if matches!(first, SecondaryRange) {
                (new, old)
            } else {
                (old, new)
            };
            install_prefix(&mut h, group, TabletId(t.tablet_id), NodeId(t.primary), p);
            install_prefix(
                &mut h,
                group,
                TabletId(t.tablet_id),
                NodeId(t.secondary.unwrap()),
                s,
            );
        }
        query(&mut h, &route, first).unwrap();
        assert!(
            matches!(
                query(&mut h, &route, second),
                Err(SimHarnessError::InvariantViolation {
                    invariant: "Inv9ReadMonotonicity",
                    ..
                })
            ),
            "regression hidden by another tablet's larger watermark"
        );
        query(&mut h, &route, first).expect("failed read must not publish the shared tablet's 6");
        h.shutdown().unwrap();
    }
}

#[test]
fn shared_tablet_history_is_scoped_to_the_observing_tenant() {
    let (mut h, a) = setup(1);
    let b = RouteKey::parse("test:other").unwrap();
    for (route, group) in [(&a, 17), (&b, 18)] {
        h.promote_tenant_to_dedicated_group(route, ScopeGroupId(group), 200)
            .unwrap();
    }
    install_prefix(&mut h, ScopeGroupId::SHARED, TabletId(1), NodeId(1), 1);
    install_prefix(&mut h, ScopeGroupId::SHARED, TabletId(1), NodeId(2), 7);
    let first = h
        .query_range_for_route_key(&a, 90, 110, Some(TabletSeq::FIRST))
        .unwrap();
    assert_eq!(first.max_watermark_seq, TabletSeq(7));
    let other = h.query_range_for_route_key(&b, 90, 110, None).unwrap();
    assert_eq!(other.max_watermark_seq, TabletSeq::FIRST);
    h.shutdown().unwrap();
}

#[test]
fn v2_strong_read_checks_the_same_successful_observation_as_the_range_entry_point() {
    let mut run = SeedRun::new(4242, Profile::V2).unwrap();
    run.write().unwrap();
    let route = run.route_keys[run.recent.back().unwrap().rk].clone();
    let group = ScopeGroupId(17);
    run.harness
        .promote_tenant_to_dedicated_group(&route, group, run.ts + 1)
        .unwrap();
    let cat = run
        .harness
        .control_plane()
        .active_leader()
        .unwrap()
        .store()
        .catalog_snapshot();
    for t in cat.tablets.values().filter(|t| t.scope_group == group.0) {
        install_prefix(
            &mut run.harness,
            group,
            TabletId(t.tablet_id),
            NodeId(t.secondary.unwrap()),
            1,
        );
    }
    // Observe the dedicated secondaries, then call exactly the operation dispatched by profile v2.
    run.harness
        .query_range_for_route_key(&route, run.ts + 1, run.ts + STEP_MS, Some(TabletSeq::FIRST))
        .unwrap();
    assert!(matches!(
        run.strong_read(),
        Err(SimHarnessError::InvariantViolation {
            invariant: "Inv9ReadMonotonicity",
            ..
        })
    ));
    run.harness.shutdown().unwrap();
}

#[test]
fn a_first_strong_read_cannot_drop_below_a_client_receipt_even_in_an_empty_window() {
    let (mut h, route) = setup(1);
    let mut last = None;
    for tag in 1..=2 {
        last = Some(
            h.write_series_for_route_key(&route, Some(tag), &[mk_series(0, 10, tag as f64)], 10)
                .unwrap(),
        );
    }
    let reply = last.unwrap();
    let &[(group, tid, ack, false)] = reply.tablet_commits.as_slice() else {
        panic!("expected fresh receipt")
    };
    assert_eq!(ack.tablet_seq, TabletSeq(2));
    // No read has occurred. The second write has not been advertised by a heartbeat yet.
    install_prefix(&mut h, group, tid, NodeId(2), 1);
    let result = h.query_range_for_route_key(&route, 90, 110, Some(TabletSeq::FIRST));
    assert!(
        matches!(
            result,
            Err(SimHarnessError::InvariantViolation {
                invariant: "Inv5ReadCompletenessFailClosed",
                ..
            })
        ),
        "{result:?}"
    );
    assert!(h
        .query_range_for_route_key(&route, 90, 110, None)
        .unwrap()
        .series_points
        .is_empty());
    // The secondary cannot satisfy this explicit token. The up-to-date primary can.
    let fallback = h
        .query_range_for_route_key(&route, 90, 110, Some(ack.tablet_seq))
        .unwrap();
    assert_eq!(fallback.max_watermark_seq, ack.tablet_seq);
    h.shutdown().unwrap();
}

#[test]
fn client_samples_match_the_window_lww_and_switch_or_the_query_returns_a_gap() {
    let (mut h, route) = setup(1);
    let mut expected = BTreeMap::new();
    for (tag, ts, value) in [(1, 80, 1.0), (2, 90, 2.0), (3, 90, 3.0), (4, 100, 4.0)] {
        if ts == 100 {
            h.promote_tenant_to_dedicated_group(&route, ScopeGroupId(17), ts)
                .unwrap();
        }
        let reply = h
            .write_series_for_route_key(&route, Some(tag), &[mk_series(0, ts, value)], ts)
            .unwrap();
        assert!(matches!(
            reply.tablet_commits.as_slice(),
            [(_, _, _, false)]
        ));
        expected.insert(ts, SampleValue::Float(value)); // one client, successive fresh commits
    }
    let points = expected
        .range(90..=100)
        .map(|(&ts, v)| (ts, v.clone()))
        .collect::<Vec<_>>();
    assert_eq!(
        h.query_range_for_route_key(&route, 90, 100, None)
            .unwrap()
            .series_points,
        BTreeMap::from([(canonical(0), points)])
    );
    assert_eq!(
        h.query_instant_stitched_for_route_key(&route, 100, 11)
            .unwrap(),
        BTreeMap::from([(canonical(0), expected[&100].clone())])
    );
    assert!(h
        .query_instant_stitched_for_route_key(&route, 101, 1)
        .unwrap()
        .is_empty());

    let tid = TabletId(1);
    let pool = h.storage_node_mut(NodeId(1)).unwrap().pool_mut().unwrap();
    let f = pool.tablet_fence_state(tid).unwrap();
    let mut gap = CoverageManifest::new_enrolling_with_backfill(
        ScopeGroupId::SHARED,
        tid,
        f.slot_range,
        f.installed_epoch,
        f.committed_seq,
        Some(TimeRange::inclusive(80, 90).unwrap()),
        NodeId(2),
    )
    .unwrap();
    gap.set_backfill_source_state(BackfillSourceState::PeerTemporarilyOffline {
        source_node: NodeId(2),
    });
    let reg = TabletRegistration::standard(
        ScopeGroupId::SHARED,
        tid,
        f.slot_range,
        f.installed_epoch,
        TabletRole::Primary,
        gap,
    );
    pool.register_tablet(reg).unwrap();
    assert!(matches!(
        h.query_range_for_route_key(&route, 90, 100, None),
        Err(SimHarnessError::Contract(ContractError::CoverageGap(_)))
            | Err(SimHarnessError::Router(
                hourwing_router::RouterError::CoverageGap { .. }
            ))
    ));
    h.shutdown().unwrap();
}

fn disk_points(
    h: &DiskClusterSimHarness,
    node: NodeId,
    tid: TabletId,
    scope: ScopeId,
) -> Vec<(i64, SampleValue, OriginSeq)> {
    let pool = h.storage_node(node).unwrap().pool().unwrap();
    let f = pool.tablet_fence_state(tid).unwrap();
    let time = TimeRange::inclusive(0, 1000).unwrap();
    pool.tablet_coverage(tid)
        .unwrap()
        .require_local_query_complete(f.committed_seq, time)
        .unwrap();
    let view = pool
        .open_read_view(
            tid,
            scope,
            ReadWatermark::new(f.installed_epoch, f.committed_seq),
        )
        .unwrap();
    let defs = view.visible_series();
    assert_eq!(defs.len(), 1);
    assert_eq!(defs[0].canonical_labels, canonical(0));
    view.query_series_samples(defs[0].series_id, time)
        .unwrap()
        .into_iter()
        .map(|s| (s.timestamp_ms, s.value, s.origin))
        .collect()
}

#[test]
fn each_disk_matches_client_input_at_ack_and_after_history_repair() {
    let (mut h, route) = setup(1);
    let mut expected = BTreeMap::new();
    let mut last = None;
    for (tag, ts, value) in [(1u64, 100, 41.0), (2, 100, 42.0), (3, 200, 84.0)] {
        let input = [mk_series(0, ts, value)];
        let reply = h
            .write_series_for_route_key(&route, Some(tag), &input, ts)
            .unwrap();
        let &[(group, tid, ack, false)] = reply.tablet_commits.as_slice() else {
            panic!("expected fresh receipt")
        };
        let scope = reply.scope_id;
        let mut request = [0; 32];
        request[..4].copy_from_slice(&scope.0.to_le_bytes());
        request[8..16].copy_from_slice(&tag.to_le_bytes());
        let plan =
            plan_decoded_write_batch(scope, request, &input, ts, h.router().snapshot()).unwrap();
        let sent = &plan.node_plans[0].sub_batches[0];
        assert_eq!(
            (group, tid, ack.epoch),
            (sent.scope_group, sent.tablet_id, sent.epoch)
        );
        expected.insert(
            ts,
            (
                ts,
                SampleValue::Float(value),
                OriginSeq::new(ack.epoch, ack.tablet_seq, 0),
            ),
        );
        for node in [NodeId(1), NodeId(2)] {
            let pool = h.storage_node(node).unwrap().pool().unwrap();
            let f = pool.tablet_fence_state(tid).unwrap();
            assert_eq!(
                (f.durable_seq, f.committed_seq),
                (ack.tablet_seq, ack.tablet_seq)
            );
            assert!(pool
                .export_portable_retry_ledger(tid)
                .unwrap()
                .iter()
                .any(|e| e.key == RetryLedgerKey::new(scope, sent.sub_batch_id)
                    && e.payload_sha256 == sent.payload_sha256
                    && e.receipt == ack));
            assert_eq!(
                disk_points(&h, node, tid, scope),
                expected.values().cloned().collect::<Vec<_>>()
            );
        }
        last = Some((scope, tid));
    }
    let (scope, tid) = last.unwrap();
    h.crash_node_power_loss(NodeId(2)).unwrap();
    h.advance_clock_ns(10_000_000_000);
    h.failover_tablets_from_crashed_node(NodeId(2)).unwrap();
    assert!(h.run_background_backfill(None).unwrap() > 0);
    for node in [NodeId(1), NodeId(3)] {
        h.crash_node_power_loss(node).unwrap();
        h.reboot_crashed_node(node).unwrap();
    }
    h.advance_clock_ns(601_000_000_000);
    for node in [NodeId(1), NodeId(3)] {
        let pool = h.storage_node(node).unwrap().pool().unwrap();
        assert!(pool.export_portable_retry_ledger(tid).unwrap().is_empty());
        assert_eq!(
            disk_points(&h, node, tid, scope),
            expected.values().cloned().collect::<Vec<_>>()
        );
    }
    h.shutdown().unwrap();
}
