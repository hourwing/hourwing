// SPDX-License-Identifier: Apache-2.0

use super::*;
use crate::peer_rpc::{PeerBody, GATEWAY_SENDER_ID};
use crate::runtime::{
    build_uniform_shared_specs, LocalControlPlane, SystemMonoClock, WriteProtocol,
};
use crate::types::NodeRole;
use hourwing_remote::{encode_series, snappy_compress, Sample};
use hourwing_tablet_contract::LeaseTimingConfig;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

fn test_product_runtime(
    rpc: PeerRpc,
    read_slots: usize,
    config: &ClusterRuntimeConfig,
) -> ProductRuntime {
    let cardinality =
        cardinality::PrimaryCardinality::new(config.quota_limits, Default::default(), None);
    ProductRuntime {
        cluster_name: "q5-phase2".into(),
        rpc,
        generation: "q5-p2".into(),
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

struct ReadBatchHarness {
    _root: tempfile::TempDir,
    tokio_rt: tokio::runtime::Runtime,
    storage: Arc<ClusterRuntime>,
    gateway: Arc<ClusterRuntime>,
    tip: i64,
    read_count: Arc<AtomicUsize>,
    batch_count: Arc<AtomicUsize>,
    verify_batch_count: Arc<AtomicUsize>,
    peak_inflight: Arc<AtomicUsize>,
}

#[derive(Clone, Copy)]
enum BatchServerMode {
    Normal,
    RejectUnknownMethod,
    RejectUnknownDataPlane,
    SlowPerCallMs(u64),
}

fn build_harness(
    tablets: u16,
    read_slots_override: Option<usize>,
    mode: BatchServerMode,
    series_count: u32,
) -> ReadBatchHarness {
    let root = tempfile::tempdir().unwrap();
    let tokio_rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(4)
        .enable_all()
        .build()
        .unwrap();

    let peer_listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let peer_addr = peer_listener.local_addr().unwrap();
    let peers = Arc::new(BTreeMap::from([(1u64, peer_addr)]));
    let specs = build_uniform_shared_specs(1, tablets).unwrap();

    let mut scfg = ClusterRuntimeConfig::new(root.path().join("storage"));
    scfg.node_count = 1;
    scfg.tablet_count = tablets;
    let read_slots = read_slots_override.unwrap_or_else(|| scfg.memory.read_slots());

    let cp =
        LocalControlPlane::new(&[NodeId(1)], &specs, &[], LeaseTimingConfig::default()).unwrap();
    cp.state.write().placements.insert(
        ScopeId::DEFAULT,
        hourwing_router::ScopePlacement::Shared { k: tablets },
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

    let read_count = Arc::new(AtomicUsize::new(0));
    let batch_count = Arc::new(AtomicUsize::new(0));
    let verify_batch_count = Arc::new(AtomicUsize::new(0));
    let current_inflight = Arc::new(AtomicUsize::new(0));
    let peak_inflight = Arc::new(AtomicUsize::new(0));
    {
        let _guard = tokio_rt.enter();
        peer_listener.set_nonblocking(true).unwrap();
        let listener = tokio::net::TcpListener::from_std(peer_listener).unwrap();
        let rpc = storage.product().unwrap().rpc.clone();
        let memory = storage.config().memory;
        let runtime = Arc::clone(&storage);
        let rc = Arc::clone(&read_count);
        let bc = Arc::clone(&batch_count);
        let vc = Arc::clone(&verify_batch_count);
        let cur = Arc::clone(&current_inflight);
        let peak = Arc::clone(&peak_inflight);
        tokio_rt.spawn(rpc.serve_budgeted(
            listener,
            read_slots,
            memory.query_bytes(),
            move |peer, method, body: PeerBody| {
                let runtime = Arc::clone(&runtime);
                let rc = Arc::clone(&rc);
                let bc = Arc::clone(&bc);
                let vc = Arc::clone(&vc);
                let cur = Arc::clone(&cur);
                let peak = Arc::clone(&peak);
                async move {
                    let scheduler = runtime.product_scheduler().map_err(|e| e.message)?;
                    match method {
                        peer_rpc::VERIFY_BATCH => {
                            vc.fetch_add(1, Ordering::Relaxed);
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
                            bc.fetch_add(1, Ordering::Relaxed);
                            match mode {
                                BatchServerMode::RejectUnknownMethod => {
                                    return Err("unknown peer RPC method".into());
                                }
                                BatchServerMode::RejectUnknownDataPlane => {
                                    return Err("unknown data-plane RPC".into());
                                }
                                BatchServerMode::SlowPerCallMs(ms) => {
                                    let now_in = cur.fetch_add(1, Ordering::AcqRel) + 1;
                                    peak.fetch_max(now_in, Ordering::AcqRel);
                                    tokio::time::sleep(Duration::from_millis(ms)).await;
                                    let cancel = body.cancel();
                                    if cancel.as_ref().is_some_and(|c| c.is_cancelled()) {
                                        cur.fetch_sub(1, Ordering::AcqRel);
                                        runtime.record_storage_read_cancelled_pre_dispatch();
                                        return Err("query cancelled".into());
                                    }
                                    let req: ReadBatchRequest =
                                        crate::control_plane::socket::parse(&body)?;
                                    let scope = req.primary_scope();
                                    let rt = Arc::clone(&runtime);
                                    let res = scheduler
                                        .run_read_with_cancel(scope, cancel.clone(), move || {
                                            let _body = body;
                                            rt.product_read_batch_response_with_cancel(
                                                peer,
                                                req,
                                                cancel.as_deref(),
                                            )
                                        })
                                        .await?;
                                    cur.fetch_sub(1, Ordering::AcqRel);
                                    return res;
                                }
                                BatchServerMode::Normal => {}
                            }
                            let now_in = cur.fetch_add(1, Ordering::AcqRel) + 1;
                            peak.fetch_max(now_in, Ordering::AcqRel);
                            let cancel = body.cancel();
                            if cancel.as_ref().is_some_and(|c| c.is_cancelled()) {
                                cur.fetch_sub(1, Ordering::AcqRel);
                                runtime.record_storage_read_cancelled_pre_dispatch();
                                return Err("query cancelled".into());
                            }
                            let req: ReadBatchRequest = crate::control_plane::socket::parse(&body)?;
                            let scope = req.primary_scope();
                            let rt = Arc::clone(&runtime);
                            let res = scheduler
                                .run_read_with_cancel(scope, cancel.clone(), move || {
                                    let _body = body;
                                    rt.product_read_batch_response_with_cancel(
                                        peer,
                                        req,
                                        cancel.as_deref(),
                                    )
                                })
                                .await?;
                            cur.fetch_sub(1, Ordering::AcqRel);
                            res
                        }
                        peer_rpc::READ => {
                            rc.fetch_add(1, Ordering::Relaxed);
                            let cancel = body.cancel();
                            let req: ReadRequest = crate::control_plane::socket::parse(&body)?;
                            let scope = req.primary_scope();
                            let rt = Arc::clone(&runtime);
                            scheduler
                                .run_read_with_cancel(scope, cancel.clone(), move || {
                                    let _body = body;
                                    rt.product_read_response_with_cancel(
                                        peer,
                                        req,
                                        cancel.as_deref(),
                                    )
                                })
                                .await?
                        }
                        _ => {
                            let cancel = body.cancel();
                            let scope = scheduler::extract_read_scope(method, &body);
                            let rt = Arc::clone(&runtime);
                            scheduler
                                .run_read_with_cancel(scope, cancel.clone(), move || {
                                    rt.product_rpc_response_with_cancel(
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

    let tip = (std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis() as i64)
        - 15_000;
    let mut pb = Vec::new();
    for s in 0..series_count {
        let sid = s.to_string();
        encode_series(
            &mut pb,
            &[
                ("__name__", "q5_batch_metric"),
                ("instance", "host-0:9001"),
                ("series_id", &sid),
            ],
            &[Sample {
                timestamp: tip,
                value: f64::from(s) * 3.0 + 0.5,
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
    gcfg.tablet_count = tablets;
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

    ReadBatchHarness {
        _root: root,
        tokio_rt,
        storage,
        gateway,
        tip,
        read_count,
        batch_count,
        verify_batch_count,
        peak_inflight,
    }
}

fn query_json(rt: &ClusterRuntime, query: &str, tip: i64) -> serde_json::Value {
    let params = vec![
        ("query".into(), query.into()),
        ("time".into(), format!("{:.3}", tip as f64 / 1000.0)),
    ];
    let now = Instant::now();
    let body = rt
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
    serde_json::from_slice(&body).unwrap()
}

#[test]
fn q5_phase2_read_batch_exact_equivalence_and_single_rpc() {
    let h = build_harness(16, None, BatchServerMode::Normal, 64);

    // 1. Selective Q1-style query: 1 hit tablet + 15 empty tablets.
    let q1 = "q5_batch_metric{instance=\"host-0:9001\",series_id=\"0\"}";
    let local_q1 = query_json(&h.storage, q1, h.tip);
    let gw_q1 = query_json(&h.gateway, q1, h.tip);
    assert_eq!(gw_q1["data"], local_q1["data"]);
    assert_eq!(gw_q1["data"]["result"].as_array().map(Vec::len), Some(1));
    assert_eq!(
        h.verify_batch_count.load(Ordering::Relaxed),
        1,
        "VERIFY_BATCH(13) must remain active"
    );
    assert_eq!(
        h.batch_count.load(Ordering::Relaxed),
        1,
        "16-tablet query to 1 node must coalesce into 1 READ_BATCH(39) RPC (got batch={}, read={})",
        h.batch_count.load(Ordering::Relaxed),
        h.read_count.load(Ordering::Relaxed),
    );
    assert_eq!(
        h.read_count.load(Ordering::Relaxed),
        0,
        "no per-tablet READ(9) RPC should be sent when READ_BATCH(39) succeeds"
    );

    // 2. Multi-tablet hit query returning all 64 series across all tablets.
    let q_all = "q5_batch_metric{instance=\"host-0:9001\"}";
    let local_all = query_json(&h.storage, q_all, h.tip);
    let gw_all = query_json(&h.gateway, q_all, h.tip);
    assert_eq!(gw_all["data"], local_all["data"]);
    assert_eq!(gw_all["data"]["result"].as_array().map(Vec::len), Some(64));
    assert_eq!(h.batch_count.load(Ordering::Relaxed), 2);
    assert_eq!(h.read_count.load(Ordering::Relaxed), 0);

    // 3. Per-tablet error classification preserved (epoch mismatch -> COVERAGE_UNAVAILABLE).
    let bad_req = ReadBatchRequest {
        targets: vec![
            ReadBatchTarget {
                group: ScopeGroupId::SHARED,
                tablet: TabletId(1),
                minimum: ReadWatermark::new(Epoch(1), TabletSeq::ZERO),
            },
            ReadBatchTarget {
                group: ScopeGroupId::SHARED,
                tablet: TabletId(2),
                minimum: ReadWatermark::new(Epoch(999), TabletSeq::ZERO),
            },
        ],
        scopes: vec![ScopeId::DEFAULT],
        range: TimeRange::inclusive(h.tip - 1_000, h.tip + 1_000).unwrap(),
        selection: ReadSelection::default(),
        binary_reply: true,
    };
    let raw_err = h
        .storage
        .product_read_batch_response_with_cancel(GATEWAY_SENDER_ID, bad_req, None)
        .unwrap();
    assert!(wire::is_binary_read_batch_reply(&raw_err));
    match wire::decode_read_batch_reply(&raw_err, 2, &h.gateway.query_memory, None).unwrap() {
        wire::DecodedReadBatch::TabletError { index, message } => {
            assert_eq!(index, 1, "must report exact failing tablet index");
            assert_eq!(message, COVERAGE_UNAVAILABLE);
        }
        wire::DecodedReadBatch::Replies(_) => panic!("expected TabletError for epoch mismatch"),
    }
    assert!(
        h.storage.query_memory.used() > 0,
        "live error reply bytes must remain charged to storage QueryMemory until dropped"
    );
    drop(raw_err);

    // 4. Malformed JSON and invalid empty target count return clean errors.
    let bad_json =
        h.storage
            .product_rpc_response(GATEWAY_SENDER_ID, peer_rpc::READ_BATCH, b"{bad-json");
    assert!(bad_json.is_err());
    let empty_req = ReadBatchRequest {
        targets: Vec::new(),
        scopes: vec![ScopeId::DEFAULT],
        range: TimeRange::inclusive(h.tip - 1_000, h.tip + 1_000).unwrap(),
        selection: ReadSelection::default(),
        binary_reply: true,
    };
    assert!(h
        .storage
        .product_read_batch_response_with_cancel(GATEWAY_SENDER_ID, empty_req, None)
        .is_err());

    assert_eq!(h.gateway.query_memory.used(), 0);
    assert_eq!(h.storage.query_memory.used(), 0);
    drop(h.tokio_rt);
}

#[test]
fn q5_phase2_read_batch_mixed_version_downgrade_falls_back_to_pipelined_read() {
    for mode in [
        BatchServerMode::RejectUnknownMethod,
        BatchServerMode::RejectUnknownDataPlane,
    ] {
        let h = build_harness(16, None, mode, 64);
        let q_all = "q5_batch_metric{instance=\"host-0:9001\"}";
        let local_all = query_json(&h.storage, q_all, h.tip);
        let gw_all = query_json(&h.gateway, q_all, h.tip);
        assert_eq!(gw_all["data"], local_all["data"]);
        assert_eq!(gw_all["data"]["result"].as_array().map(Vec::len), Some(64));
        assert_eq!(
            h.batch_count.load(Ordering::Relaxed),
            1,
            "coordinator should attempt READ_BATCH once before downgrading"
        );
        assert!(
            h.read_count.load(Ordering::Relaxed) >= 12,
            "downgrade must seamlessly complete via pipelined READ(9) fallback (got {})",
            h.read_count.load(Ordering::Relaxed)
        );
        assert_eq!(h.verify_batch_count.load(Ordering::Relaxed), 1);
        assert_eq!(h.gateway.query_memory.used(), 0);
        assert_eq!(h.storage.query_memory.used(), 0);
        drop(h.tokio_rt);
    }
}

#[test]
fn q5_phase2_read_batch_mid_batch_cancel_zero_leak_and_bucket_isolation() {
    // 1. Mid-batch cancellation via real PeerRpc KIND_CANCEL stops promptly and leaks 0 QueryMemory.
    let h = build_harness(16, None, BatchServerMode::SlowPerCallMs(150), 64);
    let cancel = Arc::new(AtomicBool::new(false));
    let cancel_trigger = Arc::clone(&cancel);
    let flipper = std::thread::spawn(move || {
        std::thread::sleep(Duration::from_millis(25));
        cancel_trigger.store(true, Ordering::Relaxed);
    });
    let rpc = h.gateway.product().unwrap().rpc.clone();
    let req = ReadBatchRequest {
        targets: (1..=16)
            .map(|tid| ReadBatchTarget {
                group: ScopeGroupId::SHARED,
                tablet: TabletId(tid),
                minimum: ReadWatermark::new(Epoch(1), TabletSeq::ZERO),
            })
            .collect(),
        scopes: vec![ScopeId::DEFAULT],
        range: TimeRange::inclusive(h.tip - 1_000, h.tip + 1_000).unwrap(),
        selection: ReadSelection::default(),
        binary_reply: true,
    };
    let t0 = Instant::now();
    let err = rpc
        .call_query_with_cancel(
            1,
            peer_rpc::READ_BATCH,
            &req,
            &h.gateway.query_memory,
            Some(&cancel),
        )
        .unwrap_err();
    flipper.join().unwrap();
    assert_eq!(err.kind(), std::io::ErrorKind::Interrupted);
    assert!(
        t0.elapsed() < Duration::from_secs(1),
        "cancelled READ_BATCH must stop promptly (took {:?})",
        t0.elapsed()
    );
    // Allow server task to drop handler permit and verify zero QueryMemory leak on both sides.
    std::thread::sleep(Duration::from_millis(200));
    assert_eq!(h.gateway.query_memory.used(), 0);
    assert_eq!(h.storage.query_memory.used(), 0);

    // 2. Direct in-handler cancellation between tablets stops immediately and leaves 0 leaked memory.
    let stream_cancel = peer_rpc::StreamCancel::new();
    stream_cancel.flag().store(true, Ordering::Release);
    let err = h
        .storage
        .product_read_batch_response_with_cancel(GATEWAY_SENDER_ID, req, Some(&stream_cancel))
        .unwrap_err();
    assert_eq!(err, "query cancelled");
    assert_eq!(h.storage.query_memory.used(), 0);

    // 3. Subsequent uncancelled query on the same connection still succeeds cleanly
    //    (verifies d4ae6aad ControlError / OutboundBucket::Data isolation and zero stuck permits).
    let gw_q1 = query_json(
        &h.gateway,
        "q5_batch_metric{instance=\"host-0:9001\",series_id=\"0\"}",
        h.tip,
    );
    assert_eq!(gw_q1["data"]["result"].as_array().map(Vec::len), Some(1));
    assert_eq!(h.gateway.query_memory.used(), 0);
    assert_eq!(h.storage.query_memory.used(), 0);
    drop(h.tokio_rt);
}

#[test]
fn q5_phase2_read_batch_wide_response_soft_cap_prefix_and_fallback_safety() {
    let h = build_harness(16, None, BatchServerMode::Normal, 128);
    let q_all = "q5_batch_metric{instance=\"host-0:9001\"}";
    let local_all = query_json(&h.storage, q_all, h.tip);
    assert_eq!(
        local_all["data"]["result"].as_array().map(Vec::len),
        Some(128)
    );

    // 1. Prefix-chunking cap: ~1.5 KiB fits several tablets per chunk but forces multiple
    //    READ_BATCH chunks across the 128-series wide response without failing outbound cap.
    {
        let _cap = h.storage.override_read_batch_soft_cap(2_048);
        h.batch_count.store(0, Ordering::Relaxed);
        h.read_count.store(0, Ordering::Relaxed);
        let gw_chunked = query_json(&h.gateway, q_all, h.tip);
        assert_eq!(gw_chunked["data"], local_all["data"]);
        assert!(
            h.batch_count.load(Ordering::Relaxed) >= 2,
            "tight soft cap must cleanly prefix-chunk wide READ_BATCH replies (got batch={}, read={})",
            h.batch_count.load(Ordering::Relaxed),
            h.read_count.load(Ordering::Relaxed)
        );
        assert_eq!(h.gateway.query_memory.used(), 0);
        assert_eq!(h.storage.query_memory.used(), 0);
    }

    // 2. Ultra-tight cap (16 bytes) forces completed==0 on tablet 0 -> clean fallback to
    //    per-tablet pipelined READ(9) without outbound-cap failure or memory leak.
    {
        let _cap = h.storage.override_read_batch_soft_cap(16);
        h.batch_count.store(0, Ordering::Relaxed);
        h.read_count.store(0, Ordering::Relaxed);
        let gw_fallback = query_json(&h.gateway, q_all, h.tip);
        assert_eq!(gw_fallback["data"], local_all["data"]);
        assert_eq!(h.batch_count.load(Ordering::Relaxed), 1);
        assert!(
            h.read_count.load(Ordering::Relaxed) >= 12,
            "completed==0 soft-cap reply must fall back cleanly to per-tablet READ(9) (got {})",
            h.read_count.load(Ordering::Relaxed)
        );
        assert_eq!(h.gateway.query_memory.used(), 0);
        assert_eq!(h.storage.query_memory.used(), 0);
    }
    drop(h.tokio_rt);
}

#[test]
fn q5_phase2_read_batch_high_concurrency_c4_and_c16_single_permit_zero_busy() {
    // Set read_slots = 1 so PeerRpc::serve_budgeted caps Server::reads = 1 + 16 = 17.
    // Under READ_BATCH(39), each 16-tablet query occupies ONLY 1 Server::reads permit,
    // so both c=4 and c=16 concurrent multi-tablet queries complete with 0 BUSY.
    let h = build_harness(16, Some(1), BatchServerMode::SlowPerCallMs(8), 64);
    let q1 = "q5_batch_metric{instance=\"host-0:9001\",series_id=\"0\"}";
    let expected = query_json(&h.storage, q1, h.tip);
    assert_eq!(expected["data"]["result"].as_array().map(Vec::len), Some(1));

    for conc in [4usize, 16] {
        h.batch_count.store(0, Ordering::Relaxed);
        h.read_count.store(0, Ordering::Relaxed);
        h.peak_inflight.store(0, Ordering::Relaxed);
        let barrier = Arc::new(std::sync::Barrier::new(conc));
        let mut handles = Vec::with_capacity(conc);
        for _ in 0..conc {
            let gw = Arc::clone(&h.gateway);
            let exp = expected["data"].clone();
            let tip = h.tip;
            let bar = Arc::clone(&barrier);
            handles.push(std::thread::spawn(move || {
                bar.wait();
                for _ in 0..3 {
                    let got = query_json(&gw, q1, tip);
                    assert_eq!(got["data"], exp);
                }
            }));
        }
        for handle in handles {
            handle.join().unwrap();
        }
        assert_eq!(
            h.read_count.load(Ordering::Relaxed),
            0,
            "c={conc} must stay on READ_BATCH with 0 READ(9) fallback"
        );
        assert_eq!(
            h.batch_count.load(Ordering::Relaxed),
            conc * 3,
            "each 16-tablet query must issue exactly 1 READ_BATCH RPC"
        );
        assert!(
            h.peak_inflight.load(Ordering::Acquire) <= conc,
            "c={conc} must occupy at most 1 Server::reads permit per query (got peak={})",
            h.peak_inflight.load(Ordering::Acquire)
        );
    }
    assert_eq!(h.gateway.query_memory.used(), 0);
    assert_eq!(h.storage.query_memory.used(), 0);
    drop(h.tokio_rt);
}
