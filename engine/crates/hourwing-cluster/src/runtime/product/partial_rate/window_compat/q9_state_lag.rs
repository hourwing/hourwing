// SPDX-License-Identifier: Apache-2.0
//! Q9 (task 484) deterministic single-process reproduction tests for:
//! - Group 1A: storage-to-control-plane under-reporting after confirmed 204 write, verifying
//!   whether the immediate first raw range-vector read returns HTTP 200 with exact confirmed
//!   points and a ticket signed at local `committed_seq = 1` (not truncated to gateway `minimum = 0`).
//! - Group 2: leader-failover fanout with a new leader lacking heartbeat reports (borrowed valid
//!   claims vs expired claims), tablet-B remote READ refusal while confirmed points reside on
//!   tablet A, recovery after restoring B + refreshing, and post-view-open lease revocation via
//!   `NewNodeFailVerifyOnTablet`.

use super::*;
use crate::control_plane::socket::GatewayControlPlane;
use crate::control_plane::{CpReplicatedCatalog, CpTabletRecord};
use crate::http_server::handle_http_request;
use bytes::Bytes;
use hourwing_tablet_contract::SimClock;
use http_body_util::{BodyExt, Full};
use hyper::{Request, StatusCode};
use std::sync::atomic::{AtomicU64, Ordering};

const SECOND_NS: u64 = 1_000_000_000;

/// Wire-compatible mirror of `control_plane::socket::RoutingState` used solely by the
/// loopback mock leader server in Group 2 to drive production [`GatewayControlPlane`]
/// and its real [`RoutingCache`] + [`SimClock`] without touching any production code.
#[derive(Clone, Serialize)]
struct MockRoutingState {
    catalog: CpReplicatedCatalog,
    reconfiguring: bool,
    healthy: BTreeMap<NodeId, bool>,
    watermarks: Vec<((ScopeGroupId, TabletId, NodeId), u64)>,
    leases: Vec<((TabletId, Epoch, NodeId), bool)>,
    valid_for_ns: u64,
}

impl MockRoutingState {
    fn from_specs(
        specs: &[InitialTabletSpec],
        healthy: bool,
        leased: bool,
        watermarks: Vec<((ScopeGroupId, TabletId, NodeId), u64)>,
        valid_for_ns: u64,
    ) -> Self {
        let mut catalog = CpReplicatedCatalog::default();
        for spec in specs {
            catalog.tablets.insert(
                (spec.scope_group.0, spec.tablet_id.0),
                CpTabletRecord {
                    scope_group: spec.scope_group.0,
                    tablet_id: spec.tablet_id.0,
                    slot_start: spec.slot_range.start,
                    slot_end_inclusive: spec.slot_range.end_inclusive,
                    epoch: spec.epoch.0,
                    allocated_epoch: spec.epoch.0,
                    backfill_started: false,
                    primary: spec.primary.0,
                    secondary: spec.secondary.map(|n| n.0),
                    primary_caught_up: true,
                    secondary_caught_up: spec.secondary.is_some(),
                    primary_verified_seq: Some(0),
                    secondary_verified_seq: spec.secondary.map(|_| 0),
                    committed_seq: 0,
                    primary_pending_time_ranges: Vec::new(),
                    secondary_backfill_cut_seq: 0,
                    secondary_pending_time_ranges: Vec::new(),
                    backfill_donor_node: None,
                    covered_time_bounds: None,
                    retained_donors: BTreeMap::new(),
                    active_migration: None,
                },
            );
        }
        catalog.storage_nodes.insert(1, true);
        catalog.storage_nodes.insert(2, true);
        let leases = specs
            .iter()
            .map(|spec| ((spec.tablet_id, spec.epoch, spec.primary), leased))
            .collect();
        Self {
            catalog,
            reconfiguring: false,
            healthy: BTreeMap::from([(NodeId(1), healthy), (NodeId(2), healthy)]),
            watermarks,
            leases,
            valid_for_ns,
        }
    }
}

async fn http_get(gateway: Arc<ClusterRuntime>, uri: &str) -> (StatusCode, Bytes) {
    let req = Request::get(uri).body(Full::new(Bytes::new())).unwrap();
    let res = handle_http_request(gateway, req).await;
    (
        res.status(),
        res.into_body().collect().await.unwrap().to_bytes(),
    )
}

async fn http_remote_write(gateway: Arc<ClusterRuntime>, raw_write: &[u8]) -> (StatusCode, Bytes) {
    let req = Request::post("/api/v1/write")
        .header("content-type", "application/x-protobuf")
        .header("content-encoding", "snappy")
        .body(Full::new(Bytes::from(snappy_compress(raw_write))))
        .unwrap();
    let res = handle_http_request(gateway, req).await;
    (
        res.status(),
        res.into_body().collect().await.unwrap().to_bytes(),
    )
}

fn assert_raw_range_vector_exact(
    context: &str,
    (status, body): &(StatusCode, Bytes),
    expected_metric: &str,
    expected_pod: &str,
    expected_points: &[(i64, f64)],
) {
    assert_eq!(
        *status,
        StatusCode::OK,
        "{context}: expected HTTP 200, got status={status} body={body:?}"
    );
    let parsed: serde_json::Value =
        serde_json::from_slice(body).expect("valid PromQL JSON response");
    assert_eq!(parsed["status"], "success", "{context}: {parsed}");
    assert_eq!(
        parsed["data"]["resultType"], "matrix",
        "{context}: expected matrix for raw range vector, got {parsed}"
    );
    let series = parsed["data"]["result"]
        .as_array()
        .expect("matrix result array");
    assert_eq!(
        series.len(),
        1,
        "{context}: expected exact 1 series (no missing/duplicate), got {series:?}"
    );
    let labels = parse_metric_labels(series[0]["metric"].as_object().expect("metric object"));
    let expected_labels = BTreeMap::from([
        ("__name__".to_owned(), expected_metric.to_owned()),
        ("pod".to_owned(), expected_pod.to_owned()),
    ]);
    assert_eq!(labels, expected_labels, "{context}: exact label mismatch");

    let values = series[0]["values"].as_array().expect("values array");
    assert_eq!(
        values.len(),
        expected_points.len(),
        "{context}: point count / multiplicity mismatch: got={values:?} expected={expected_points:?}"
    );
    for (idx, (got, &(exp_ts_ms, exp_val))) in values.iter().zip(expected_points).enumerate() {
        let got_ts_ms = (got[0].as_f64().expect("ts f64") * 1000.0).round() as i64;
        let got_val = parse_prom_float(got[1].as_str().expect("val string"));
        assert_eq!(
            got_ts_ms, exp_ts_ms,
            "{context}: timestamp mismatch at point {idx}"
        );
        assert_eq!(
            got_val.to_bits(),
            exp_val.to_bits(),
            "{context}: exact bit value mismatch at point {idx}: got={got_val} expected={exp_val}"
        );
    }
}

fn local_fence(runtime: &ClusterRuntime, tablet: TabletId) -> (u64, u64, u64) {
    let pool = runtime.product_node().unwrap().1.pool.read();
    let fence = pool.tablet_fence_state(tablet).unwrap();
    (
        fence.installed_epoch.0,
        fence.durable_seq.0,
        fence.committed_seq.0,
    )
}

fn cp_tablet_seqs(
    control: &LocalControlPlane,
    clock: &SystemMonoClock,
    tablet: TabletId,
) -> (u64, u64, u64) {
    let snap = control.routing_snapshot(clock.now()).unwrap();
    let route = snap
        .group_topology(ScopeGroupId::SHARED)
        .unwrap()
        .tablets()
        .iter()
        .find(|t| t.tablet_id == tablet)
        .unwrap();
    (
        route.epoch.0,
        route.primary.committed_seq.0,
        route.secondary.as_ref().unwrap().committed_seq.0,
    )
}

fn read_minimum_for(
    cluster: &MixedWindowCluster,
    node_id: u64,
    tablet: TabletId,
) -> Vec<ReadWatermark> {
    cluster.ordinary_read_minimums(node_id, tablet)
}

fn verify_watermarks_for(
    cluster: &MixedWindowCluster,
    node_id: u64,
    tablet: TabletId,
) -> Vec<ReadWatermark> {
    cluster
        .recorded(node_id)
        .into_iter()
        .filter(|r| r.method == peer_rpc::VERIFY_BATCH || r.method == peer_rpc::VERIFY)
        .flat_map(|r| r.verify_tickets)
        .filter_map(|(tid, wm)| (tid == tablet).then_some(wm))
        .collect()
}

/// Group 1A: Under-report separation (storage local committed=1 vs control-plane snapshot=0).
///
/// Confirms that:
/// 1. A direct HTTP 204 write without automatic heartbeat leaves both primary and secondary
///    disks at `(durable=1, committed=1)` while the control plane snapshot still reports `(0, 0)`.
/// 2. An immediate first raw range-vector query (no sleep, no retry overwriting first reply)
///    returns HTTP 200 with exact labels/timestamps/values/multiplicity, carrying gateway
///    `minimum=0` into `READ` and returning a verified ticket signed at local `committed=1`.
/// 3. An explicit heartbeat advances the control-plane snapshot from 0 to 1.
#[tokio::test]
async fn q9_underreport_local_ahead_of_control_plane_serves_confirmed_points_with_local_ticket() {
    let cluster = MixedWindowCluster::start().await;
    let gateway = cluster.open_fresh_gateway();
    let tablet = TabletId(1);
    let metric = "q9_underreport_metric";
    let t0 = 1_200_000_i64;
    let points = [(t0, 12.25_f64), (t0 + 1_000, 34.75_f64)];

    // Precondition after start() heartbeat: routes & valid leases established, all watermarks at 0.
    assert_eq!(local_fence(&cluster.node1, tablet), (1, 0, 0));
    assert_eq!(local_fence(&cluster.node2, tablet), (1, 0, 0));
    assert_eq!(
        cp_tablet_seqs(&cluster.control, &cluster.clock, tablet),
        (1, 0, 0)
    );

    // Build two unique points on T1 and write directly via HTTP (NO cluster.ingest auto-heartbeat).
    // First hold Node 2's REPLICATE ack briefly (still no heartbeat, so CP stays at 0) to verify
    // that the uncommitted primary WAL tail (durable=1, committed=0) is strictly invisible.
    let mut data = DatasetBuilder::new(&cluster.specs, &cluster.subset);
    data.add_series_on_tablet(tablet, metric, &[], "u", &points);
    let pod = data.used_pods.first().unwrap().clone();
    let eval_s = (t0 + 2_000) / 1000;
    let query_uri = format!("/api/v1/query?query={metric}%5B60s%5D&time={eval_s}");

    let (hold_tx, mut hold_rx) = tokio::sync::mpsc::channel(1);
    cluster.set_behaviors(PeerBehavior::NewNode, PeerBehavior::HoldReplicaAck(hold_tx));
    let mut writer = tokio::spawn({
        let gateway = gateway.clone();
        let raw_write = data.raw_write.clone();
        async move { http_remote_write(gateway, &raw_write).await }
    });
    let resume = tokio::select! {
        signal = hold_rx.recv() => signal.unwrap(),
        result = &mut writer => panic!("write finished before replica ack hold: {result:?}"),
    };
    assert_eq!(local_fence(&cluster.node1, tablet), (1, 1, 0));
    assert_eq!(local_fence(&cluster.node2, tablet), (1, 1, 1));
    assert_eq!(
        cp_tablet_seqs(&cluster.control, &cluster.clock, tablet),
        (1, 0, 0)
    );

    // Uncommitted tail invisibility check while n1=(e1,d1,c0) and cp=(e1,p0,s0):
    cluster.clear_log();
    cluster.clear_read_trace();
    let pre_commit_reply = http_get(gateway.clone(), &query_uri).await;
    assert_eq!(
        pre_commit_reply.0,
        StatusCode::OK,
        "pre-commit read at minimum=0 must succeed without exposing uncommitted tail: {:?}",
        pre_commit_reply.1
    );
    let pre_commit_json: serde_json::Value =
        serde_json::from_slice(&pre_commit_reply.1).expect("valid PromQL JSON");
    assert_eq!(pre_commit_json["status"], "success");
    assert_eq!(pre_commit_json["data"]["resultType"], "matrix");
    assert!(
        pre_commit_json["data"]["result"]
            .as_array()
            .unwrap()
            .is_empty(),
        "uncommitted durable WAL tail (d1 > c0) MUST NOT be visible: {pre_commit_json}"
    );
    assert_eq!(
        verify_watermarks_for(&cluster, 1, tablet),
        vec![ReadWatermark::new(Epoch(1), TabletSeq::ZERO)],
        "pre-commit read must sign T1 ticket at committed_seq=0"
    );

    // Release replica ack so primary commits and HTTP returns 204 (still NO heartbeat!).
    resume.send(()).unwrap();
    let (write_status, write_body) = writer.await.unwrap();
    assert_eq!(
        write_status,
        StatusCode::NO_CONTENT,
        "direct HTTP write must succeed with 204: {write_body:?}"
    );
    cluster.set_behaviors(PeerBehavior::NewNode, PeerBehavior::NewNode);

    // Precondition divergence check (must hold immediately without sleep; missing divergence = gap).
    let n1_fence = local_fence(&cluster.node1, tablet);
    let n2_fence = local_fence(&cluster.node2, tablet);
    let cp_before = cp_tablet_seqs(&cluster.control, &cluster.clock, tablet);
    assert_eq!(
        n1_fence,
        (1, 1, 1),
        "primary local fence must advance to (e1, d1, c1)"
    );
    assert_eq!(
        n2_fence,
        (1, 1, 1),
        "secondary local fence must advance to (e1, d1, c1)"
    );
    assert_eq!(
        cp_before,
        (1, 0, 0),
        "control-plane snapshot must still report (e1, pri=0, sec=0) before heartbeat"
    );

    // Immediately issue the FIRST post-204 raw range vector query (zero artificial wait, preserve first reply).
    cluster.clear_log();
    cluster.clear_read_trace();
    let first_reply = http_get(gateway.clone(), &query_uri).await;

    assert_raw_range_vector_exact(
        "Q9-1A first raw range vector reply",
        &first_reply,
        metric,
        &pod,
        &points,
    );

    // Verify wire-level causal chain on this exact first reply:
    // gateway sent minimum=(e1, seq=0), zero retries, storage signed ticket=(e1, seq=1).
    let t1_reads = read_minimum_for(&cluster, 1, tablet);
    assert_eq!(
        t1_reads,
        vec![ReadWatermark::new(Epoch(1), TabletSeq::ZERO)],
        "gateway must issue exactly 1 READ for T1 with lagged minimum=0 (no hidden retries)"
    );
    let t1_tickets = verify_watermarks_for(&cluster, 1, tablet);
    assert_eq!(
        t1_tickets,
        vec![ReadWatermark::new(Epoch(1), TabletSeq::FIRST)],
        "storage primary must sign T1 read ticket at local committed_seq=1, not minimum=0"
    );
    assert_eq!(
        cluster.method_count(1, peer_rpc::READ_BATCH),
        1,
        "node1 must receive exactly 1 batched READ_BATCH covering T1 and T2"
    );
    assert_eq!(
        cluster.ordinary_read_tablets(1),
        BTreeSet::from([TabletId(1), TabletId(2)]),
        "node1 ordinary read batch must cover both T1 and T2"
    );
    assert_eq!(
        cluster.method_count(2, peer_rpc::READ_BATCH),
        1,
        "node2 must receive exactly 1 batched READ_BATCH covering T3 and T4"
    );
    assert_eq!(
        cluster.ordinary_read_tablets(2),
        BTreeSet::from([TabletId(3), TabletId(4)]),
        "node2 ordinary read batch must cover both T3 and T4"
    );
    assert!(
        cluster.take_read_trace().is_empty(),
        "no read_coverage rejection expected on healthy under-reported primary"
    );

    // Explicit heartbeat converges control-plane snapshot from 0 -> 1.
    cluster.heartbeat().await;
    let cp_after = cp_tablet_seqs(&cluster.control, &cluster.clock, tablet);
    assert_eq!(
        cp_after,
        (1, 1, 1),
        "explicit heartbeat must advance control-plane T1 primary and secondary to 1"
    );
    for other in [TabletId(2), TabletId(3), TabletId(4)] {
        assert_eq!(
            cp_tablet_seqs(&cluster.control, &cluster.clock, other),
            (1, 0, 0),
            "unwritten tablet {other:?} must remain at 0"
        );
    }

    eprintln!(
        "[Q9-1A] pre_commit_uncommitted_tail=empty(http={},ticket=0) \
         n1_fence={n1_fence:?} n2_fence={n2_fence:?} cp_before={cp_before:?} \
         gw_read_min={t1_reads:?} signed_ticket={t1_tickets:?} http_first={} cp_after={cp_after:?}",
        pre_commit_reply.0.as_u16(),
        first_reply.0.as_u16()
    );
    let _ = gateway.close();
    cluster.assert_zero_query_memory();
}

/// Group 2: Leader-failover fanout with borrowed vs expired claims, tablet-B READ refusal,
/// recovery after restoring B + refreshing, and post-view-open revocation via
/// `NewNodeFailVerifyOnTablet`.
#[tokio::test]
async fn q9_leader_failover_fanout_borrowed_vs_expired_claims_and_post_open_verify_rejection() {
    let cluster = MixedWindowCluster::start().await;
    let tablet_a = TabletId(1); // Primary on Node 1 (holds confirmed points)
    let tablet_b = TabletId(3); // Primary on Node 2 (empty for this metric, READ refused in 2.1)
    let metric = "q9_fanout_metric";
    let t0 = 1_300_000_i64;
    let points = [(t0, 41.5_f64), (t0 + 1_000, 82.25_f64)];

    let mut data = DatasetBuilder::new(&cluster.specs, &cluster.subset);
    data.add_series_on_tablet(tablet_a, metric, &[], "fa", &points);
    let pod = data.used_pods.first().unwrap().clone();
    cluster.ingest(data.raw_write).await;
    assert_eq!(local_fence(&cluster.node1, tablet_a), (1, 1, 1));
    assert_eq!(local_fence(&cluster.node2, tablet_a), (1, 1, 1));
    assert_eq!(local_fence(&cluster.node2, tablet_b), (1, 0, 0));

    // Spin up a controllable loopback mTLS control-plane leader endpoint serving peer_rpc::ROUTING
    // to drive the REAL production GatewayControlPlane (RoutingCache + SimClock).
    let cp_listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind mock cp");
    let cp_peers = Arc::new(BTreeMap::from([(1u64, cp_listener.local_addr().unwrap())]));
    let wm_t1 = vec![
        ((ScopeGroupId::SHARED, tablet_a, NodeId(1)), 1),
        ((ScopeGroupId::SHARED, tablet_a, NodeId(2)), 1),
    ];
    let leader_state = Arc::new(RwLock::new(MockRoutingState::from_specs(
        &cluster.specs,
        true,
        true,
        wm_t1.clone(),
        5 * SECOND_NS,
    )));
    let routing_fetches = Arc::new(AtomicU64::new(0));
    let cp_server = PeerRpc::for_test(1, Arc::clone(&cp_peers));
    let cp_task = tokio::spawn(cp_server.serve(cp_listener, {
        let leader_state = Arc::clone(&leader_state);
        let routing_fetches = Arc::clone(&routing_fetches);
        move |_peer: u64, method: u8, _body: PeerBody| {
            let leader_state = Arc::clone(&leader_state);
            let routing_fetches = Arc::clone(&routing_fetches);
            async move {
                if method == peer_rpc::ROUTING {
                    routing_fetches.fetch_add(1, Ordering::SeqCst);
                    let state = leader_state.read().clone();
                    peer_rpc::reply(Ok(Ok::<MockRoutingState, ControlPlaneError>(state)))
                        .map_err(|e| e.to_string())
                } else {
                    Err(format!("unexpected control-plane RPC method {method}"))
                }
            }
        }
    }))
    .abort_handle();

    let sim_clock = Arc::new(SimClock::new(10 * SECOND_NS));
    let gw_cp_rpc = PeerRpc::for_test(peer_rpc::GATEWAY_SENDER_ID, Arc::clone(&cp_peers));
    let gw_control = GatewayControlPlane::new(gw_cp_rpc, Arc::clone(&sim_clock) as Arc<dyn Clock>);
    let gateway = cluster.open_gateway_with_control_plane(gw_control.clone());

    let eval_s = (t0 + 2_000) / 1000;
    let raw_query_uri = format!("/api/v1/query?query={metric}%5B60s%5D&time={eval_s}");

    // Baseline (t=10s): old leader healthy + leased -> seeds RoutingCache and returns 200 full.
    cluster.clear_log();
    let baseline = http_get(gateway.clone(), &raw_query_uri).await;
    assert_raw_range_vector_exact("Q9-2 baseline", &baseline, metric, &pod, &points);
    assert_eq!(routing_fetches.load(Ordering::SeqCst), 1);

    // 2.1: New leader lacks heartbeat reports (all unhealthy/unleased, empty watermarks),
    //      but old claims are STILL VALID (t=13s < valid_until ~= 14.9s).
    //      Confirmed points live on Tablet A (T1); ONLY Tablet B (T3) refuses remote READ.
    *leader_state.write() =
        MockRoutingState::from_specs(&cluster.specs, false, false, Vec::new(), 5 * SECOND_NS);
    cluster.set_behaviors(
        PeerBehavior::NewNode,
        PeerBehavior::FailReadOnTablet {
            fail_tablet: tablet_b,
            error: "connection refused",
        },
    );
    sim_clock.advance_ns(3 * SECOND_NS); // t=13s: past fresh_until (11s), inside valid_until
    let fetches_before_2_1 = routing_fetches.load(Ordering::SeqCst);
    cluster.clear_log();

    let cell_2_1 = http_get(gateway.clone(), &raw_query_uri).await;
    let fetches_after_2_1 = routing_fetches.load(Ordering::SeqCst);
    assert!(
        fetches_after_2_1 > fetches_before_2_1,
        "gateway must consult new leader at t=13s and borrow still-valid old claims via adopt_claims"
    );
    assert_eq!(
        cell_2_1.0,
        StatusCode::SERVICE_UNAVAILABLE,
        "2.1: Tablet B READ refusal MUST fail whole query with 503, never partial-200 returning A: {:?}",
        cell_2_1.1
    );
    let body_2_1 = std::str::from_utf8(&cell_2_1.1).unwrap();
    assert!(
        body_2_1.contains("connection refused"),
        "2.1: expected remote READ refusal reason, got {body_2_1}"
    );
    // Planning succeeded via borrowed claims -> entered data-plane RPC on BOTH Node 1 (T1) and Node 2 (T3).
    assert!(
        cluster.ordinary_read_tablets(1).contains(&tablet_a),
        "2.1: valid borrowed claims must enter RPC and read Tablet A on Node 1"
    );
    assert!(
        cluster.ordinary_read_tablets(2).contains(&tablet_b),
        "2.1: valid borrowed claims must enter RPC and hit refused Tablet B on Node 2"
    );
    assert_eq!(
        cluster.method_count(1, peer_rpc::VERIFY_BATCH),
        0,
        "2.1: failed fanout must not verify or return partial results"
    );

    // 2.2a: New leader STILL lacks reports, and old claims have EXPIRED (t=16s > valid_until).
    //       Must stop strictly at planning (HTTP 503, ZERO data-plane RPCs!).
    sim_clock.advance_ns(3 * SECOND_NS); // t=16s > valid_until
    cluster.clear_log();
    let cell_2_2a = http_get(gateway.clone(), &raw_query_uri).await;
    assert_eq!(
        cell_2_2a.0,
        StatusCode::SERVICE_UNAVAILABLE,
        "2.2a: expired claims + unhealthy new leader must return 503: {:?}",
        cell_2_2a.1
    );
    assert!(
        cluster.recorded(1).is_empty() && cluster.recorded(2).is_empty(),
        "2.2a: expired claims with no new lease must stop at planning with ZERO storage RPCs, got n1={:?} n2={:?}",
        cluster.recorded(1),
        cluster.recorded(2)
    );

    // 2.2b: New leader marks nodes healthy but still holds NO primary leases (all 4 leases false).
    //       Advance past ROUTING_RECHECK_NS (250ms) so gateway fetches the healthy-but-unleased view.
    *leader_state.write() =
        MockRoutingState::from_specs(&cluster.specs, true, false, Vec::new(), 5 * SECOND_NS);
    sim_clock.advance_ns(300_000_000); // +300ms > 250ms recheck
    cluster.clear_log();
    let cell_2_2b = http_get(gateway.clone(), &raw_query_uri).await;
    assert_eq!(
        cell_2_2b.0,
        StatusCode::SERVICE_UNAVAILABLE,
        "2.2b: healthy nodes without primary leases must return 503: {:?}",
        cell_2_2b.1
    );
    assert!(
        cluster.recorded(1).is_empty() && cluster.recorded(2).is_empty(),
        "2.2b: missing primary lease must stop strictly at planning with ZERO storage RPCs, got n1={:?} n2={:?}",
        cluster.recorded(1),
        cluster.recorded(2)
    );

    // 2.3: Restore Tablet B, new leader receives full heartbeat reports, refresh -> HTTP 200 full.
    cluster.set_behaviors(PeerBehavior::NewNode, PeerBehavior::NewNode);
    *leader_state.write() =
        MockRoutingState::from_specs(&cluster.specs, true, true, wm_t1, 5 * SECOND_NS);
    let refreshed = tokio::task::spawn_blocking({
        let gw_control = Arc::clone(&gw_control);
        let now = sim_clock.now();
        move || gw_control.current_routing_snapshot(now)
    })
    .await
    .expect("join refresh snapshot")
    .expect("refresh snapshot from recovered new leader");
    assert!(
        refreshed
            .group_topology(ScopeGroupId::SHARED)
            .unwrap()
            .tablets()
            .iter()
            .all(|t| t.primary.healthy && t.primary.read_lease_valid),
        "2.3: refreshed snapshot must restore healthy + leased primaries"
    );
    cluster.clear_log();
    let cell_2_3 = http_get(gateway.clone(), &raw_query_uri).await;
    assert_raw_range_vector_exact("Q9-2.3 recovered query", &cell_2_3, metric, &pod, &points);
    assert_eq!(
        verify_watermarks_for(&cluster, 1, tablet_a),
        vec![ReadWatermark::new(Epoch(1), TabletSeq::FIRST)]
    );
    assert_eq!(
        cluster.tablets_for_method(2, peer_rpc::VERIFY_BATCH),
        BTreeSet::from([TabletId(3), TabletId(4)])
    );

    // 2.4: Post-view-open lease revocation via `NewNodeFailVerifyOnTablet`:
    //      Views open cleanly on all tablets (both ordinary READ and RPC 33 window pushdown),
    //      then VERIFY_BATCH fails for Tablet B -> MUST return 503, NEVER 200!
    cluster.set_behaviors(
        PeerBehavior::NewNode,
        PeerBehavior::NewNodeFailVerifyOnTablet {
            fail_tablet: tablet_b,
        },
    );

    // 2.4a: Ordinary READ path (raw range vector).
    cluster.clear_log();
    let cell_2_4_raw = http_get(gateway.clone(), &raw_query_uri).await;
    assert_eq!(
        cell_2_4_raw.0,
        StatusCode::SERVICE_UNAVAILABLE,
        "2.4a: VERIFY_BATCH failure on ordinary READ must return 503: {:?}",
        cell_2_4_raw.1
    );
    assert_eq!(
        cluster.ordinary_read_tablets(1),
        BTreeSet::from([TabletId(1), TabletId(2)]),
        "2.4a: ordinary READ views must have opened on Node 1 before verify"
    );
    assert_eq!(
        cluster.ordinary_read_tablets(2),
        BTreeSet::from([TabletId(3), TabletId(4)]),
        "2.4a: ordinary READ views must have opened on Node 2 before verify"
    );
    assert!(
        cluster
            .tablets_for_method(2, peer_rpc::VERIFY_BATCH)
            .contains(&tablet_b),
        "2.4a: VERIFY_BATCH must include revoked Tablet B"
    );

    // 2.4b: Aggregated window pushdown path (`READ_WINDOW_NODE` RPC 33 -> `VERIFY_BATCH`).
    cluster.clear_log();
    let pushdown_uri = format!(
        "/api/v1/query_range?query=max+by+(pod)+(max_over_time({metric}%5B60s%5D))&start={}&end={eval_s}&step=1",
        t0 / 1000
    );
    let cell_2_4_win = http_get(gateway.clone(), &pushdown_uri).await;
    assert_eq!(
        cell_2_4_win.0,
        StatusCode::SERVICE_UNAVAILABLE,
        "2.4b: VERIFY_BATCH failure on READ_WINDOW_NODE must return 503: {:?}",
        cell_2_4_win.1
    );
    assert_eq!(
        cluster.tablets_for_method(1, peer_rpc::READ_WINDOW_NODE),
        BTreeSet::from([TabletId(1), TabletId(2)]),
        "2.4b: RPC 33 views must have opened cleanly on Node 1 before verify"
    );
    assert_eq!(
        cluster.tablets_for_method(2, peer_rpc::READ_WINDOW_NODE),
        BTreeSet::from([TabletId(3), TabletId(4)]),
        "2.4b: RPC 33 views must have opened cleanly on Node 2 before verify"
    );
    assert!(
        cluster
            .tablets_for_method(2, peer_rpc::VERIFY_BATCH)
            .contains(&tablet_b),
        "2.4b: VERIFY_BATCH must include revoked Tablet B"
    );

    // 2.4c: Real local PrimaryLease revocation right after READ opens views, hitting the real
    //       `receive_verify_batch` path (not just a mocked VERIFY_BATCH error string).
    cluster.set_behaviors(
        PeerBehavior::NewNode,
        PeerBehavior::RevokeRealLeaseBeforeVerify {
            tablet: tablet_b,
            epoch: Epoch(1),
        },
    );
    cluster.clear_log();
    let cell_2_4_real_revoke = http_get(gateway.clone(), &raw_query_uri).await;
    assert_eq!(
        cell_2_4_real_revoke.0,
        StatusCode::SERVICE_UNAVAILABLE,
        "2.4c: real PrimaryLease::revoke between view open and VERIFY_BATCH must return 503: {:?}",
        cell_2_4_real_revoke.1
    );
    let body_2_4_real = std::str::from_utf8(&cell_2_4_real_revoke.1).unwrap();
    assert!(
        body_2_4_real.contains("primary lease unavailable"),
        "2.4c: expected real receive_verify_batch lease rejection, got {body_2_4_real}"
    );
    assert_eq!(
        cluster.ordinary_read_tablets(2),
        BTreeSet::from([TabletId(3), TabletId(4)]),
        "2.4c: READ views must have opened before real lease revocation"
    );
    assert!(
        cluster
            .tablets_for_method(2, peer_rpc::VERIFY_BATCH)
            .contains(&tablet_b),
        "2.4c: VERIFY_BATCH must reach real engine for revoked Tablet B"
    );

    eprintln!(
        "[Q9-2] baseline={} 2.1_borrowed_refused={} (fetches {}->{}) \
         2.2a_expired_unhealthy={} 2.2b_expired_unleased={} \
         2.3_recovered={} 2.4a_verify_raw={} 2.4b_verify_rpc33={} 2.4c_real_lease_revoke={}",
        baseline.0.as_u16(),
        cell_2_1.0.as_u16(),
        fetches_before_2_1,
        fetches_after_2_1,
        cell_2_2a.0.as_u16(),
        cell_2_2b.0.as_u16(),
        cell_2_3.0.as_u16(),
        cell_2_4_raw.0.as_u16(),
        cell_2_4_win.0.as_u16(),
        cell_2_4_real_revoke.0.as_u16(),
    );

    cp_task.abort();
    let _ = gateway.close();
    cluster.assert_zero_query_memory();
}
