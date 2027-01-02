// SPDX-License-Identifier: Apache-2.0
//! Drive ordinary READ through the stateless gateway with real disk-backed peers.
//!
//! Covers the Q9 / task 446 committed read coverage and placement rejection matrix:
//! - `commit_deadline` (replica ack held past the 250ms commit wait window)
//! - in-flight commit published inside the wait window (complete HTTP 200 without rejection)
//! - `epoch_mismatch` (stale gateway snapshot after incumbent epoch advance)
//! - `coverage:history_gap` (empty shard owing older history: full export 503, narrow export
//!   outside the gap 200, and full export 200 once the gap clears)
//! - `not_durable` (secondary watermark ahead of primary durable prefix: immediate 503 without wait,
//!   followed by full export 200 once primary catches up)
//! - primary handoff `placement` refusal (`read primary placement unavailable` before coverage check,
//!   followed by full export 200 served from the promoted new primary)

use super::*;
use crate::http_server::handle_http_request;
use bytes::Bytes;
use hourwing_tablet_store::RoleChange;
use http_body_util::{BodyExt, Full};
use hyper::{Request, StatusCode};

const EXPORT: &str = "/api/v1/export?match%5B%5D=online_total";

async fn export(gateway: Arc<ClusterRuntime>, uri: &str) -> (StatusCode, Bytes) {
    let req = Request::get(uri).body(Full::new(Bytes::new())).unwrap();
    let res = handle_http_request(gateway, req).await;
    (
        res.status(),
        res.into_body().collect().await.unwrap().to_bytes(),
    )
}

fn refused(case: &str, (status, body): (StatusCode, Bytes)) {
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{case}: {body:?}");
    assert_eq!(
        body, "committed read RPC: read committed coverage unavailable",
        "{case}"
    );
}

fn refused_placement(case: &str, (status, body): (StatusCode, Bytes)) {
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{case}: {body:?}");
    assert_eq!(
        body, "committed read RPC: read primary placement unavailable",
        "{case}"
    );
}

fn complete((status, body): (StatusCode, Bytes), expected: &[serde_json::Value]) {
    assert_eq!(status, StatusCode::OK, "{body:?}");
    let mut rows: Vec<serde_json::Value> = std::str::from_utf8(&body)
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    rows.sort_by(|a, b| {
        a["metric"]["pod"]
            .as_str()
            .cmp(&b["metric"]["pod"].as_str())
    });
    let mut want = expected.to_vec();
    want.sort_by(|a, b| {
        a["metric"]["pod"]
            .as_str()
            .cmp(&b["metric"]["pod"].as_str())
    });
    assert_eq!(rows, want);
}

fn take_coverage_rejection(
    cluster: &MixedWindowCluster,
    case: &str,
    expected_node: u64,
    expected_tablet: u64,
) -> serde_json::Value {
    let events = cluster.take_read_trace();
    let matching: Vec<serde_json::Value> = events
        .into_iter()
        .filter(|e| {
            e["message"] == "committed read coverage rejected"
                && e["node"] == expected_node
                && e["tablet"] == expected_tablet
        })
        .collect();
    assert!(
        !matching.is_empty(),
        "{case}: expected read_coverage rejection on node={expected_node} tablet={expected_tablet}"
    );
    matching[0].clone()
}

#[tokio::test]
async fn export_requires_current_epoch_committed_prefix_and_complete_history() {
    let cluster = MixedWindowCluster::start().await;
    let gateway = cluster.open_fresh_gateway();
    let t = 1_000_000_i64;
    let mut expected = Vec::new();
    let mut batch = |tablet, prefix, value| {
        let mut data = DatasetBuilder::new(&cluster.specs, &cluster.subset);
        data.add_series_on_tablet(
            tablet,
            "online_total",
            &[],
            prefix,
            &[(t, value), (t + 1000, value + 1.0)],
        );
        expected.push(json!({
            "metric": {"__name__": "online_total", "pod": data.used_pods.first().unwrap()},
            "timestamps": [t, t + 1000], "values": [value, value + 1.0]
        }));
        data.raw_write
    };
    // T3 already has confirmed data. Never return it as a partial success if T1 cannot serve.
    cluster.ingest(batch(TabletId(3), "a", 3.5)).await;
    let payload = batch(TabletId(1), "b", 1.5);
    let (hold, mut held) = tokio::sync::mpsc::channel(1);
    cluster.set_behaviors(PeerBehavior::NewNode, PeerBehavior::HoldReplicaAck(hold));
    let write = Request::post("/api/v1/write")
        .header("content-type", "application/x-protobuf")
        .header("content-encoding", "snappy")
        .body(Full::new(Bytes::from(snappy_compress(&payload))))
        .unwrap();
    let mut writer = tokio::spawn(handle_http_request(gateway.clone(), write));
    let resume = tokio::select! {
        signal = held.recv() => signal.unwrap(),
        result = &mut writer => panic!("write finished before replica receipt: {result:?}"),
    };
    cluster.heartbeat().await;
    let tablet = TabletId(1);
    for (peer, committed) in [
        (&cluster.node1, TabletSeq::ZERO),
        (&cluster.node2, TabletSeq::FIRST),
    ] {
        let pool = peer.product_node().unwrap().1.pool.read();
        let fence = pool.tablet_fence_state(tablet).unwrap();
        assert_eq!(
            (fence.durable_seq, fence.committed_seq),
            (TabletSeq::FIRST, committed)
        );
    }

    // Branch 1: `commit_deadline` — secondary committed=1, primary durable=1/committed=0, held past 250ms.
    cluster.clear_read_trace();
    let during_commit = export(gateway.clone(), EXPORT).await;
    let ev_deadline = take_coverage_rejection(&cluster, "commit_deadline", 1, 1);
    assert_eq!(ev_deadline["requested_epoch"], 1);
    assert_eq!(ev_deadline["installed_epoch"], 1);
    assert_eq!(ev_deadline["minimum"], 1);
    assert_eq!(ev_deadline["secondary"], 1);
    assert_eq!(ev_deadline["required"], 1);
    assert_eq!(ev_deadline["durable"], 1);
    assert_eq!(ev_deadline["committed"], 0);
    assert_eq!(ev_deadline["reason"], "commit_deadline");
    assert_eq!(ev_deadline["coverage"], "not_checked");
    assert_eq!(ev_deadline["waited"], true);
    assert_eq!(ev_deadline["expired"], true);

    resume.send(()).unwrap();
    let response = writer.await.unwrap();
    assert_eq!(response.status(), StatusCode::NO_CONTENT, "{response:?}");
    refused("secondary ahead of primary commit", during_commit);
    cluster.set_behaviors(PeerBehavior::NewNode, PeerBehavior::NewNode);
    cluster.heartbeat().await;
    cluster.clear_read_trace();
    complete(export(gateway.clone(), EXPORT).await, &expected);
    assert!(cluster.take_read_trace().is_empty());

    // Branch 2: `epoch_mismatch` — hold only the gateway's already-built snapshot at epoch 1.
    // Both disks and the receiver's route move to epoch 2 without changing owner/history/committed.
    let (entered, wait) = mpsc::channel();
    *cluster.control.pause_next_routing_reply.lock() = Some(entered);
    cluster.clear_read_trace();
    let stale = tokio::spawn(export(gateway.clone(), EXPORT));
    let release = tokio::task::spawn_blocking(move || wait.recv_timeout(Duration::from_secs(10)))
        .await
        .unwrap()
        .unwrap();
    for peer in [&cluster.node1, &cluster.node2] {
        let (id, node) = peer.product_node().unwrap();
        let mut pool = node.pool.write();
        pool.advance_incumbent_epoch(tablet, Epoch(2)).unwrap();
        let cov = pool.tablet_coverage(tablet).unwrap().clone();
        drop(pool);
        cluster.control.sync_replica_state(
            cov.scope_group,
            tablet,
            id,
            cov.epoch,
            cov.committed_seq,
            cov,
        );
    }
    cluster.heartbeat().await;
    release.send(()).unwrap();
    refused("old gateway epoch", stale.await.unwrap());
    let ev_epoch = take_coverage_rejection(&cluster, "epoch_mismatch", 1, 1);
    assert_eq!(ev_epoch["requested_epoch"], 1);
    assert_eq!(ev_epoch["installed_epoch"], 2);
    assert_eq!(ev_epoch["minimum"], 1);
    assert_eq!(ev_epoch["required"], 1);
    assert_eq!(ev_epoch["durable"], 1);
    assert_eq!(ev_epoch["committed"], 1);
    assert_eq!(ev_epoch["reason"], "epoch_mismatch");
    assert_eq!(ev_epoch["coverage"], "not_checked");
    assert_eq!(ev_epoch["waited"], false);
    complete(export(gateway.clone(), EXPORT).await, &expected);

    // Branch 3: `coverage:history_gap` — T4 has no matching rows, yet owes [t-1000, t-1].
    // Full export must fail closed; narrow export outside the gap succeeds; clearing the gap
    // restores full-range export.
    let spec = &cluster.specs[3];
    let gap = CoverageManifest::new_enrolling_with_backfill(
        spec.scope_group,
        spec.tablet_id,
        spec.slot_range,
        spec.epoch,
        TabletSeq::FIRST,
        Some(TimeRange::inclusive(t - 1000, t - 1).unwrap()),
        spec.secondary.unwrap(),
    )
    .unwrap();
    cluster
        .node2
        .product_node()
        .unwrap()
        .1
        .pool
        .write()
        .register_tablet(TabletRegistration::standard(
            spec.scope_group,
            spec.tablet_id,
            spec.slot_range,
            spec.epoch,
            TabletRole::Primary,
            gap,
        ))
        .unwrap();
    cluster.heartbeat().await;
    cluster.clear_read_trace();
    refused("pending history", export(gateway.clone(), EXPORT).await);
    let ev_gap = take_coverage_rejection(&cluster, "coverage:history_gap", 2, 4);
    assert_eq!(ev_gap["requested_epoch"], 1);
    assert_eq!(ev_gap["installed_epoch"], 1);
    assert_eq!(ev_gap["reason"], "coverage");
    assert_eq!(ev_gap["coverage"], "history_gap");
    assert_eq!(ev_gap["waited"], false);

    // Narrow export strictly outside [t-1000, t-1] succeeds even while T4 still has the gap.
    complete(
        export(gateway.clone(), &format!("{EXPORT}&start={}", t / 1000)).await,
        &expected,
    );

    // Clearing the history gap (completing backfill at the same cut seq=1) restores
    // full-range export with exact complete data.
    let mut full_t4 = CoverageManifest::new_full(
        spec.scope_group,
        spec.tablet_id,
        spec.slot_range,
        spec.epoch,
    );
    full_t4.committed_seq = TabletSeq::FIRST;
    cluster
        .node2
        .product_node()
        .unwrap()
        .1
        .pool
        .write()
        .register_tablet(TabletRegistration::standard(
            spec.scope_group,
            spec.tablet_id,
            spec.slot_range,
            spec.epoch,
            TabletRole::Primary,
            full_t4,
        ))
        .unwrap();
    cluster.heartbeat().await;
    cluster.clear_read_trace();
    complete(export(gateway.clone(), EXPORT).await, &expected);
    assert!(cluster.take_read_trace().is_empty());

    eprintln!(
        "[Q9-3A] commit_deadline={ev_deadline} epoch_mismatch={ev_epoch} history_gap={ev_gap}"
    );
    let _ = gateway.close();
    cluster.assert_zero_query_memory();
}

/// Companion matrix for Q9 / task 446 covering the remaining branches deterministically:
/// - Branch 4: In-flight commit published inside the 250ms wait window (complete 200, 0 rejections)
/// - Branch 5: `not_durable` (secondary ahead of primary durable_seq -> immediate 503 without wait,
///   then full 200 once primary catches up)
/// - Branch 6: Primary handoff `placement` refusal (`read primary placement unavailable` prior to
///   coverage checks, followed by full 200 served from the promoted new primary)
#[tokio::test]
async fn export_coverage_matrix_in_flight_publish_not_durable_and_placement_handoff() {
    let cluster = MixedWindowCluster::start().await;
    let gateway = cluster.open_fresh_gateway();
    let t = 1_100_000_i64;
    let tablet = TabletId(1);
    let mut expected = Vec::new();
    let make_batch = |expected: &mut Vec<serde_json::Value>,
                      tid: TabletId,
                      prefix: &str,
                      value: f64,
                      ts: i64| {
        let mut data = DatasetBuilder::new(&cluster.specs, &cluster.subset);
        data.add_series_on_tablet(
            tid,
            "online_total",
            &[],
            prefix,
            &[(ts, value), (ts + 1000, value + 1.0)],
        );
        expected.push(json!({
            "metric": {"__name__": "online_total", "pod": data.used_pods.first().unwrap()},
            "timestamps": [ts, ts + 1000],
            "values": [value, value + 1.0],
        }));
        data.raw_write
    };

    // Seed T3 with confirmed data so any stale/partial read would be immediately exposed.
    let t3_seed = make_batch(&mut expected, TabletId(3), "m3", 3.5, t);
    cluster.ingest(t3_seed).await;

    // --- Branch 4: In-flight commit published inside the wait window ---
    // Hold Node 2's REPLICATE ack for T1 (seq 1). Heartbeat so CP sees secondary=1 while primary
    // has durable=1, committed=0. Wait on deterministic READ-arrival + query_active barrier before
    // releasing the ack so receive_read enters WaitInFlightCommit and wakes on publish.
    assert!(
        !cluster.node1.product_query_active(),
        "fresh node1 must start with query_active=false for deterministic barrier"
    );
    let t1_batch1 = make_batch(&mut expected, tablet, "m1a", 1.5, t);
    let (hold_tx, mut hold_rx) = tokio::sync::mpsc::channel(1);
    let (read_entered_tx, mut read_entered_rx) = tokio::sync::mpsc::channel(4);
    cluster.set_behaviors(
        PeerBehavior::NotifyReadOnTablet {
            tablet,
            entered: read_entered_tx,
        },
        PeerBehavior::HoldReplicaAck(hold_tx),
    );
    let write_req = Request::post("/api/v1/write")
        .header("content-type", "application/x-protobuf")
        .header("content-encoding", "snappy")
        .body(Full::new(Bytes::from(snappy_compress(&t1_batch1))))
        .unwrap();
    let mut writer = tokio::spawn(handle_http_request(gateway.clone(), write_req));
    let resume = tokio::select! {
        signal = hold_rx.recv() => signal.unwrap(),
        result = &mut writer => panic!("write finished before replica ack hold: {result:?}"),
    };
    cluster.heartbeat().await;
    {
        let f1 = cluster
            .node1
            .product_node()
            .unwrap()
            .1
            .pool
            .read()
            .tablet_fence_state(tablet)
            .unwrap()
            .clone();
        let f2 = cluster
            .node2
            .product_node()
            .unwrap()
            .1
            .pool
            .read()
            .tablet_fence_state(tablet)
            .unwrap()
            .clone();
        assert_eq!(
            (f1.durable_seq, f1.committed_seq),
            (TabletSeq(1), TabletSeq::ZERO)
        );
        assert_eq!(
            (f2.durable_seq, f2.committed_seq),
            (TabletSeq(1), TabletSeq(1))
        );
    }

    cluster.clear_log();
    cluster.clear_read_trace();
    let export_task = tokio::spawn(export(gateway.clone(), EXPORT));

    // Deterministic barrier: wait until READ(T1) reaches Node 1 AND receive_read executes record_query().
    read_entered_rx
        .recv()
        .await
        .expect("READ(T1) must arrive at Node 1");
    while !cluster.node1.product_query_active() {
        tokio::task::yield_now().await;
    }
    // Verify commit is still unpublished and export has neither returned stale data nor failed early.
    assert_eq!(
        cluster
            .node1
            .product_node()
            .unwrap()
            .1
            .pool
            .read()
            .tablet_fence_state(tablet)
            .unwrap()
            .committed_seq,
        TabletSeq::ZERO
    );
    assert!(
        !export_task.is_finished(),
        "export must wait for in-flight primary commit rather than returning stale data"
    );

    // Release replica ack -> primary flushes commit & notifies commit_notify within the 250ms window.
    resume.send(()).unwrap();
    let write_resp = writer.await.unwrap();
    assert_eq!(write_resp.status(), StatusCode::NO_CONTENT);
    let in_flight_reply = export_task.await.unwrap();
    complete(in_flight_reply, &expected);
    assert!(
        cluster.take_read_trace().is_empty(),
        "in-flight commit published inside wait window must emit 0 coverage rejections"
    );
    // Check gateway's sent READ minimum for T1 was (e1, seq=1) (driven by secondary heartbeat).
    let t1_read_mins: Vec<ReadWatermark> = cluster
        .recorded(1)
        .into_iter()
        .filter(|r| r.method == peer_rpc::READ && r.tablets.contains(&tablet))
        .filter_map(|r| r.read_minimum)
        .collect();
    assert_eq!(
        t1_read_mins,
        vec![ReadWatermark::new(Epoch(1), TabletSeq(1))],
        "export must request T1 with minimum=1 (secondary committed) while primary commits in-flight"
    );
    // Node 1 receives two VERIFY_BATCH calls after clear_log():
    // 1. writer verifying its write-lease ticket for [T1] (pinned pre-commit at seq=0) before 204;
    // 2. export verifying its read-lease tickets for [T1, T2] (with T1 signed at committed_seq=1).
    let read_verify_batches: Vec<Vec<(TabletId, ReadWatermark)>> = cluster
        .recorded(1)
        .into_iter()
        .filter(|r| {
            r.method == peer_rpc::VERIFY_BATCH
                && r.tablets.contains(&TabletId(1))
                && r.tablets.contains(&TabletId(2))
        })
        .map(|r| r.verify_tickets)
        .collect();
    assert_eq!(
        read_verify_batches.len(),
        1,
        "export must send exactly one read VERIFY_BATCH covering [T1, T2] on Node 1"
    );
    let t1_verify_tickets: Vec<ReadWatermark> = read_verify_batches[0]
        .iter()
        .filter_map(|&(tid, wm)| (tid == tablet).then_some(wm))
        .collect();
    assert_eq!(
        t1_verify_tickets,
        vec![ReadWatermark::new(Epoch(1), TabletSeq(1))],
        "in-flight published read must sign T1 read ticket at committed_seq=1"
    );
    cluster.set_behaviors(PeerBehavior::NewNode, PeerBehavior::NewNode);
    cluster.heartbeat().await;

    // --- Branch 5: `not_durable` — secondary watermark (2) exceeds primary durable_seq (1) ---
    // Must fail closed immediately (no 250ms wait) with reason="not_durable".
    let mut sec_ahead = CoverageManifest::new_full(
        ScopeGroupId::SHARED,
        tablet,
        cluster.specs[0].slot_range,
        Epoch(1),
    );
    sec_ahead.committed_seq = TabletSeq(2);
    cluster.control.sync_replica_state(
        ScopeGroupId::SHARED,
        tablet,
        NodeId(2),
        Epoch(1),
        TabletSeq(2),
        sec_ahead,
    );
    cluster.clear_read_trace();
    let started = Instant::now();
    let not_durable_reply = export(gateway.clone(), EXPORT).await;
    let elapsed = started.elapsed();
    refused("not_durable", not_durable_reply);
    assert!(
        elapsed < Duration::from_millis(180),
        "not_durable must fail closed immediately without waiting 250ms (elapsed={elapsed:?})"
    );
    let ev_not_durable = take_coverage_rejection(&cluster, "not_durable", 1, 1);
    assert_eq!(ev_not_durable["requested_epoch"], 1);
    assert_eq!(ev_not_durable["installed_epoch"], 1);
    assert_eq!(ev_not_durable["minimum"], 2);
    assert_eq!(ev_not_durable["secondary"], 2);
    assert_eq!(ev_not_durable["required"], 2);
    assert_eq!(ev_not_durable["durable"], 1);
    assert_eq!(ev_not_durable["committed"], 1);
    assert_eq!(ev_not_durable["reason"], "not_durable");
    assert_eq!(ev_not_durable["coverage"], "not_checked");
    assert_eq!(ev_not_durable["waited"], false);

    // Clear `not_durable` by advancing both disks to seq=2 via a real write + heartbeat.
    let t1_batch2 = make_batch(&mut expected, tablet, "m1b", 2.5, t + 5_000);
    cluster.ingest(t1_batch2).await;
    cluster.clear_read_trace();
    complete(export(gateway.clone(), EXPORT).await, &expected);
    assert!(cluster.take_read_trace().is_empty());

    // --- Branch 6: Primary handoff `placement` refusal before coverage evaluation ---
    // Pause gateway routing reply at epoch 1 (primary=Node 1). While paused, switch control-plane
    // ownership of T1 to epoch 2 (primary=Node 2, secondary=Node 1) while Node 1 disk remains at
    // (Primary, epoch 1). Releasing the stale gateway snapshot sends READ(T1, e1) to Node 1,
    // which refreshes its snapshot and rejects at `active_primary` with placement unavailable
    // (0 `committed read coverage rejected` events).
    let (entered, wait) = mpsc::channel();
    *cluster.control.pause_next_routing_reply.lock() = Some(entered);
    cluster.clear_log();
    cluster.clear_read_trace();
    let stale_handoff = tokio::spawn(export(gateway.clone(), EXPORT));
    let release = tokio::task::spawn_blocking(move || wait.recv_timeout(Duration::from_secs(10)))
        .await
        .unwrap()
        .unwrap();
    {
        let mut st = cluster.control.state.write();
        let entry = st
            .groups
            .get_mut(&ScopeGroupId::SHARED)
            .unwrap()
            .get_mut(&tablet)
            .unwrap();
        let old_primary = entry.primary.clone();
        let old_secondary = entry.secondary.clone().unwrap();
        entry.epoch = Epoch(2);
        entry.primary = old_secondary;
        entry.primary.coverage.epoch = Epoch(2);
        entry.secondary = Some(old_primary);
        if let Some(sec) = entry.secondary.as_mut() {
            sec.coverage.epoch = Epoch(2);
        }
        st.catalog_version = st.catalog_version.saturating_add(1);
    }
    release.send(()).unwrap();
    let placement_reply = stale_handoff.await.unwrap();
    refused_placement("handoff stale gateway placement", placement_reply);
    assert!(
        cluster.take_read_trace().is_empty(),
        "placement refusal must happen at active_primary before coverage rejection logging"
    );
    assert!(
        cluster
            .tablets_for_method(1, peer_rpc::READ)
            .contains(&tablet),
        "stale gateway must have targeted old primary Node 1 for T1"
    );
    let stale_t1_mins: Vec<ReadWatermark> = cluster
        .recorded(1)
        .into_iter()
        .filter(|r| r.method == peer_rpc::READ && r.tablets.contains(&tablet))
        .filter_map(|r| r.read_minimum)
        .collect();
    assert_eq!(
        stale_t1_mins,
        vec![ReadWatermark::new(Epoch(1), TabletSeq(2))],
        "stale gateway must send old epoch=1 to old primary Node 1"
    );

    // Complete handoff on real disks: promote Node 2 (Secondary -> Primary @ e2) and fence/retain
    // Node 1 (@ e2), then heartbeat so Node 2 holds the active PrimaryLease for T1 @ e2.
    {
        let (_, node2) = cluster.node2.product_node().unwrap();
        let mut pool = node2.pool.write();
        let res = pool
            .apply_prepared_role_changes(&[RoleChange::Promote(tablet, Epoch(2))], BTreeMap::new())
            .expect("promote T1 on Node 2");
        assert!(res[0].is_ok(), "promote T1 result: {res:?}");
    }
    {
        let (_, node1) = cluster.node1.product_node().unwrap();
        let mut pool = node1.pool.write();
        let res = pool
            .apply_prepared_role_changes(&[RoleChange::Retain(tablet, Epoch(2))], BTreeMap::new())
            .expect("retain/fence T1 on Node 1");
        assert!(res[0].is_ok(), "retain T1 result: {res:?}");
    }
    cluster.heartbeat().await;

    // Fresh full-range export routes T1 to promoted Node 2 @ epoch 2 and returns complete exact data.
    cluster.clear_log();
    cluster.clear_read_trace();
    complete(export(gateway.clone(), EXPORT).await, &expected);
    assert!(cluster.take_read_trace().is_empty());
    assert!(
        !cluster
            .tablets_for_method(1, peer_rpc::READ)
            .contains(&tablet),
        "after handoff, Node 1 must no longer receive READ for T1"
    );
    assert!(
        cluster
            .tablets_for_method(2, peer_rpc::READ)
            .contains(&tablet),
        "after handoff, promoted Node 2 must serve READ for T1"
    );
    let post_handoff_t1_tickets: Vec<ReadWatermark> = cluster
        .recorded(2)
        .into_iter()
        .filter(|r| r.method == peer_rpc::VERIFY_BATCH || r.method == peer_rpc::VERIFY)
        .flat_map(|r| r.verify_tickets)
        .filter_map(|(tid, wm)| (tid == tablet).then_some(wm))
        .collect();
    assert_eq!(
        post_handoff_t1_tickets,
        vec![ReadWatermark::new(Epoch(2), TabletSeq(2))],
        "promoted Node 2 must sign T1 ticket at new epoch 2 and committed_seq=2"
    );

    eprintln!(
        "[Q9-3B] in_flight_publish=200(ticket={t1_verify_tickets:?}) \
         not_durable={ev_not_durable} (elapsed_ms={}) \
         placement_refused=503 post_handoff_ticket={post_handoff_t1_tickets:?}",
        elapsed.as_millis()
    );
    let _ = gateway.close();
    cluster.assert_zero_query_memory();
}
