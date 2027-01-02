// SPDX-License-Identifier: Apache-2.0

use super::*;
use crate::peer_rpc::{PeerBody, GATEWAY_SENDER_ID};
use crate::runtime::{
    build_uniform_shared_specs, LocalControlPlane, SystemMonoClock, WriteProtocol,
};
use crate::types::NodeRole;
use hourwing_remote::{encode_series, snappy_compress, Sample};
use hourwing_tablet_contract::LeaseTimingConfig;
use std::sync::atomic::{AtomicUsize, Ordering};

fn test_product_runtime(
    rpc: PeerRpc,
    read_slots: usize,
    config: &ClusterRuntimeConfig,
) -> ProductRuntime {
    let cardinality =
        cardinality::PrimaryCardinality::new(config.quota_limits, Default::default(), None);
    ProductRuntime {
        cluster_name: "q5-phase1b".into(),
        rpc,
        generation: "q5-p1b".into(),
        writes: Default::default(),
        fanout: Default::default(),
        scheduler: scheduler::StorageScheduler::new(read_slots),
        cardinality: RwLock::new(cardinality),
        governance_snapshot_cache: Mutex::default(),
        local_429_cache: Mutex::default(),
        quota_explain: Default::default(),
        maintenance: Default::default(),
        maintenance_backlog: Default::default(),
        maintenance_gate: Default::default(),
        repair: Default::default(),
        backup_op_lock: Mutex::new(()),
        backup_v2: Mutex::default(),
        backup_control: None,
        local_disk: None,
        local_draining: None,
        node_admin: None,
        raft_status: None,
        _dir_lock: None,
    }
}

#[test]
fn q5_phase1b_coordinator_remote_reads_pipeline_on_single_link() {
    let root = tempfile::tempdir().unwrap();
    let tokio_rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(4)
        .enable_all()
        .build()
        .unwrap();

    let peer_listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let peer_addr = peer_listener.local_addr().unwrap();
    let peers = Arc::new(BTreeMap::from([(1u64, peer_addr)]));
    let specs = build_uniform_shared_specs(1, 16).unwrap();

    let mut scfg = ClusterRuntimeConfig::new(root.path().join("storage"));
    scfg.node_count = 1;
    scfg.tablet_count = 16;
    let read_slots = scfg.memory.read_slots();

    let cp =
        LocalControlPlane::new(&[NodeId(1)], &specs, &[], LeaseTimingConfig::default()).unwrap();
    cp.state.write().placements.insert(
        ScopeId::DEFAULT,
        hourwing_router::ScopePlacement::Shared { k: 16 },
    );
    let ctrl: Arc<dyn crate::types::ControlPlaneService> = Arc::new(cp);
    let clock = Arc::new(SystemMonoClock::new());

    let storage = ClusterRuntime::open_product(
        scfg.clone(),
        NodeRole::All,
        Arc::clone(&ctrl),
        Arc::clone(&clock),
        test_product_runtime(PeerRpc::for_test(1, Arc::clone(&peers)), read_slots, &scfg),
        &specs,
        false,
    )
    .unwrap();
    storage.product_heartbeat();

    let current_inflight = Arc::new(AtomicUsize::new(0));
    let peak_inflight = Arc::new(AtomicUsize::new(0));
    let total_reads = Arc::new(AtomicUsize::new(0));
    {
        let _guard = tokio_rt.enter();
        peer_listener.set_nonblocking(true).unwrap();
        let listener = tokio::net::TcpListener::from_std(peer_listener).unwrap();
        let rpc = storage.product().unwrap().rpc.clone();
        let memory = storage.config().memory;
        let runtime = Arc::clone(&storage);
        let cur = Arc::clone(&current_inflight);
        let peak = Arc::clone(&peak_inflight);
        let reads = Arc::clone(&total_reads);
        tokio_rt.spawn(rpc.serve_budgeted(
            listener,
            memory.read_slots(),
            memory.query_bytes(),
            move |peer, method, body: PeerBody| {
                let runtime = Arc::clone(&runtime);
                let cur = Arc::clone(&cur);
                let peak = Arc::clone(&peak);
                let reads = Arc::clone(&reads);
                async move {
                    let scheduler = runtime.product_scheduler().map_err(|e| e.message)?;
                    match method {
                        peer_rpc::VERIFY_BATCH => {
                            let cancel = body.cancel();
                            scheduler
                                .run_replication(move || {
                                    runtime.product_rpc_response_with_cancel(
                                        peer,
                                        method,
                                        &body,
                                        cancel.as_deref(),
                                    )
                                })
                                .await?
                        }
                        peer_rpc::READ_BATCH => {
                            // Simulate a pre-READ_BATCH peer so this regression continues
                            // verifying Phase 1B B-Zero-b READ(9) pipelining on fallback.
                            Err("unknown peer RPC method".into())
                        }
                        peer_rpc::READ => {
                            let now_in = cur.fetch_add(1, Ordering::AcqRel) + 1;
                            peak.fetch_max(now_in, Ordering::AcqRel);
                            reads.fetch_add(1, Ordering::Relaxed);
                            tokio::time::sleep(Duration::from_millis(12)).await;
                            let cancel = body.cancel();
                            let scope = scheduler::extract_read_scope(method, &body);
                            let rt = Arc::clone(&runtime);
                            let res = scheduler
                                .run_read_with_cancel(scope, cancel.clone(), move || {
                                    rt.product_rpc_response_with_cancel(
                                        peer,
                                        method,
                                        &body,
                                        cancel.as_deref(),
                                    )
                                })
                                .await?;
                            cur.fetch_sub(1, Ordering::AcqRel);
                            res
                        }
                        _ => {
                            let cancel = body.cancel();
                            let scope = scheduler::extract_read_scope(method, &body);
                            scheduler
                                .run_read_with_cancel(scope, cancel.clone(), move || {
                                    runtime.product_rpc_response_with_cancel(
                                        peer,
                                        method,
                                        &body,
                                        cancel.as_deref(),
                                    )
                                })
                                .await?
                        }
                    }
                }
            },
        ));
    }

    // Ingest 32 series across the 16 tablets.
    let tip = (std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis() as i64)
        - 15_000;
    let mut pb = Vec::new();
    for s in 0..256u32 {
        let sid = s.to_string();
        encode_series(
            &mut pb,
            &[
                ("__name__", "q5_pipe_metric"),
                ("instance", "host-0:9001"),
                ("series_id", &sid),
            ],
            &[Sample {
                timestamp: tip,
                value: f64::from(s) * 2.5 + 1.0,
            }],
        );
    }
    storage
        .ingest_remote_write(
            "/api/v1/write",
            &[],
            WriteProtocol::V1,
            &snappy_compress(&pb),
            &pb,
        )
        .unwrap();
    storage.product_heartbeat();

    let mut gcfg = ClusterRuntimeConfig::new(root.path().join("gateway"));
    gcfg.node_count = 1;
    gcfg.tablet_count = 16;
    let gateway = ClusterRuntime::open_gateway(
        gcfg.clone(),
        Arc::clone(&ctrl),
        Arc::clone(&clock),
        test_product_runtime(
            PeerRpc::for_test(GATEWAY_SENDER_ID, Arc::clone(&peers)),
            read_slots,
            &gcfg,
        ),
        &specs,
    )
    .unwrap();

    let params = vec![
        (
            "query".into(),
            "q5_pipe_metric{instance=\"host-0:9001\"}".into(),
        ),
        ("time".into(), format!("{:.3}", tip as f64 / 1000.0)),
    ];
    let now = Instant::now();
    let local_body = storage
        .execute_promql(
            "/api/v1/query",
            &[],
            &params,
            false,
            false,
            now,
            now + Duration::from_secs(10),
        )
        .unwrap()
        .0;
    let gw_body = gateway
        .execute_promql(
            "/api/v1/query",
            &[],
            &params,
            false,
            false,
            now,
            now + Duration::from_secs(10),
        )
        .unwrap()
        .0;

    let local_json: serde_json::Value = serde_json::from_slice(&local_body).unwrap();
    let gw_json: serde_json::Value = serde_json::from_slice(&gw_body).unwrap();
    assert_eq!(gw_json["data"], local_json["data"]);
    assert_eq!(
        gw_json["data"]["result"].as_array().map(Vec::len),
        Some(256)
    );
    assert!(
        total_reads.load(Ordering::Relaxed) >= 12,
        "expected multi-tablet fanout, got {}",
        total_reads.load(Ordering::Relaxed)
    );

    let peak = peak_inflight.load(Ordering::Acquire);
    assert!(
        peak >= 8,
        "B-Zero-b must pipeline remote READ(9) streams concurrently on the shared Link (expected peak_inflight >= 8, got {peak})"
    );
    assert_eq!(
        gateway.product().unwrap().rpc.read_token_stats(1),
        (0, 0, 0)
    );
}

#[test]
fn q5_phase1b_single_parse_read_preserves_scope_and_invalid_json_error() {
    let root = tempfile::tempdir().unwrap();
    let specs = build_uniform_shared_specs(1, 4).unwrap();
    let mut scfg = ClusterRuntimeConfig::new(root.path().join("storage"));
    scfg.node_count = 1;
    scfg.tablet_count = 4;
    let read_slots = scfg.memory.read_slots();
    let peers = Arc::new(BTreeMap::<u64, std::net::SocketAddr>::new());
    let cp =
        LocalControlPlane::new(&[NodeId(1)], &specs, &[], LeaseTimingConfig::default()).unwrap();
    let ctrl: Arc<dyn crate::types::ControlPlaneService> = Arc::new(cp);
    let clock = Arc::new(SystemMonoClock::new());
    let storage = ClusterRuntime::open_product(
        scfg.clone(),
        NodeRole::All,
        Arc::clone(&ctrl),
        Arc::clone(&clock),
        test_product_runtime(PeerRpc::for_test(1, peers), read_slots, &scfg),
        &specs,
        false,
    )
    .unwrap();
    storage.product_heartbeat();

    // Malformed JSON must preserve the exact invalid JSON error classification.
    let bad_err = crate::control_plane::socket::parse::<ReadRequest>(b"{not-json")
        .err()
        .expect("malformed JSON must fail");
    let via_rpc = storage.product_rpc_response(GATEWAY_SENDER_ID, peer_rpc::READ, b"{not-json");
    assert_eq!(via_rpc.unwrap_err(), bad_err);

    // Valid ReadRequest parsed once extracts the exact same scope as extract_read_scope
    // and executes cleanly through product_read_response_with_cancel.
    let req = ReadRequest {
        group: ScopeGroupId::SHARED,
        tablet: specs[0].tablet_id,
        minimum: ReadWatermark::new(Epoch(1), TabletSeq::ZERO),
        scopes: vec![ScopeId(7)],
        range: TimeRange::inclusive(0, 1_000).unwrap(),
        selection: ReadSelection::Definitions,
        binary_reply: true,
    };
    let encoded = serde_json::to_vec(&req).unwrap();
    assert_eq!(
        scheduler::extract_read_scope(peer_rpc::READ, &encoded),
        ScopeId(7)
    );
    let parsed: ReadRequest = crate::control_plane::socket::parse(&encoded).unwrap();
    assert_eq!(
        parsed.scopes.first().copied().unwrap_or(ScopeId::DEFAULT),
        ScopeId(7)
    );
    let resp_direct = storage
        .product_read_response_with_cancel(GATEWAY_SENDER_ID, parsed, None)
        .unwrap();
    let resp_rpc = storage
        .product_rpc_response_with_cancel(GATEWAY_SENDER_ID, peer_rpc::READ, &encoded, None)
        .unwrap();
    assert!(wire::is_binary_read_reply(&resp_direct));
    assert!(wire::is_binary_read_reply(&resp_rpc));
}
