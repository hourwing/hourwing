// SPDX-License-Identifier: Apache-2.0
//! Mixed-version compatibility regressions for RPC 34 (`CARDINALITY_STATUS`) along the real
//! [`ClusterRuntime::collect_cardinality_governance`] and
//! [`ClusterRuntime::execute_cardinality_status`] paths over loopback mTLS [`PeerRpc`].
//!
//! Verifies the public `v0.1.0` / `v1.0` compatibility contract (`docs/compatibility.md`):
//! - Only `unknown peer RPC method` degrades to legacy `STATUS`, which supplies active series
//!   totals by scope only and keeps `partial = true`, `coverage_status = "partial_nodes"`, and
//!   `failure_reasons.unsupported` visible so missing data is never misread as zero.
//! - Processing errors, busy peers, disconnects, and timeouts never fall back to `STATUS`,
//!   never count as success, and never fabricate contributors across partial/mixed peers.
//! - Tenant-scoped queries enforce scope isolation across both v2 snapshots and unfiltered
//!   legacy `STATUS` replies while hiding node-global internals (`tracked_schemas`, `sketch_bytes`).
//! - Collection budgets (`MAX_GOVERNANCE_PAGES_PER_NODE`, `GOVERNANCE_RPC_MAX_REQUEST_BYTES`,
//!   continuation errors, cooperative cancellation, and mixed v1/v2 negotiation) preserve
//!   explicit coverage and failure metadata.

use super::cardinality::governance::{
    ActiveSchemaSnapshot, BaselineKind, CardinalityStatusRpcRequest, CompactLabelSummary,
    CompactMetricAttributionEntry, CompactValueSketch, ExactClusterAttribution,
    GovernanceCollectionReport, GovernanceCoverage, GovernancePageCursor, GovernanceProjection,
    LabelChurnSnapshot, MetricChurnSnapshot, NodeGovernanceSnapshot, PeerGovernanceFailureKind,
    ScopeChurnSnapshot, ValueSketch, GOVERNANCE_RPC_PROTOCOL_V2, GOVERNANCE_RPC_TARGET_PAGE_BYTES,
    MAX_GOVERNANCE_PAGES_PER_NODE,
};
use super::*;
use crate::peer_rpc::{self, PeerBody, PeerRpc, StreamCancel};
use tokio::net::TcpListener;
use tokio::task::AbortHandle;

const WINDOW_SECS: u64 = 900;
const WINDOW_MS: i64 = (WINDOW_SECS as i64) * 1000;
const TWO_HOURS_MS: i64 = 2 * 60 * 60 * 1000;

#[derive(Clone, Debug)]
struct RecordedRpc {
    method: u8,
    cardinality_req: Option<CardinalityStatusRpcRequest>,
}

type RpcLog = Arc<Mutex<BTreeMap<u64, Vec<RecordedRpc>>>>;

/// Compact per-scope synthetic payload returned by a healthy v2 loopback storage peer.
#[derive(Clone)]
struct ScopeMetricFixture {
    scope_id: u32,
    metric: &'static str,
    active_series: u64,
    baseline_series: u64,
    new_series: u64,
    pod_prefix: &'static str,
}

#[derive(Clone)]
enum PeerMode {
    /// Healthy v2 compact peer answering RPC 34 cleanly without `STATUS`.
    HealthyV2 {
        fixtures: Vec<ScopeMetricFixture>,
        tracked_schemas: usize,
        sketch_bytes: usize,
    },
    /// Legacy pre-RPC-34 peer returning `unknown peer RPC method` on RPC 34 and
    /// `active_series_by_scope` on legacy `STATUS`.
    LegacyUnknownMethod {
        status_active_by_scope: BTreeMap<String, u64>,
    },
    /// Legacy pre-RPC-34 peer whose `STATUS` fallback also fails.
    LegacyUnknownMethodStatusFails,
    /// Legacy v1 RPC 34 peer (`accepted_version: None`), optionally carrying a cursor that
    /// v2 collectors must ignore rather than looping infinitely.
    LegacyV1 {
        fixtures: Vec<ScopeMetricFixture>,
        attach_spurious_cursor: bool,
    },
    /// Peer failing RPC 34 with a controlled remote error string (e.g. processing error or busy).
    RpcError(&'static str),
    /// Peer that accepts RPC 34, records it, and immediately aborts its server socket mid-flight.
    MidFlightDisconnect,
    /// Peer that accepts RPC 34, records it, and stalls past the 2500ms collector deadline.
    Timeout,
    /// v2 peer that keeps emitting `next_cursor` on every page to hit `MAX_GOVERNANCE_PAGES_PER_NODE`.
    InfinitePages,
    /// v2 peer that succeeds on page 0 with a cursor and fails on page 1 with a processing error.
    ContinuationError(&'static str),
}

fn value_sketch(values: impl IntoIterator<Item = String>) -> ValueSketch {
    let mut sk = ValueSketch::default();
    for val in values {
        sk.insert_bytes(val.as_bytes());
    }
    sk
}

fn build_v2_snapshot(
    req: &CardinalityStatusRpcRequest,
    fixtures: &[ScopeMetricFixture],
    tracked_schemas: usize,
    sketch_bytes: usize,
    accepted_version: Option<u16>,
    continuous_since_ms: Option<i64>,
) -> NodeGovernanceSnapshot {
    let cut_ms = req.cut_ms.unwrap_or(1_766_168_430_000);
    let mut active_by_scope_total: BTreeMap<u32, u64> = BTreeMap::new();
    let mut active_schemas = Vec::new();
    let mut churn_scopes = Vec::new();
    let mut compact_metrics = Vec::new();

    for f in fixtures {
        *active_by_scope_total.entry(f.scope_id).or_default() += f.active_series;
        active_schemas.push(ActiveSchemaSnapshot {
            scope_id: f.scope_id,
            metric: f.metric.to_owned(),
            labels: vec!["env".to_owned(), "pod".to_owned()],
            active_series: f.active_series,
        });

        let env_sk = value_sketch(["prod".to_owned()]);
        let pod_sk = value_sketch((0..f.new_series).map(|i| format!("{}-{i}", f.pod_prefix)));
        if f.new_series > 0 {
            churn_scopes.push(ScopeChurnSnapshot {
                scope_id: f.scope_id,
                new_series: f.new_series,
                overflow_new_series: 0,
                metrics: vec![MetricChurnSnapshot {
                    metric: f.metric.to_owned(),
                    new_series: f.new_series,
                    label_values: BTreeMap::from([
                        ("env".to_owned(), env_sk.clone()),
                        ("pod".to_owned(), pod_sk.clone()),
                    ]),
                }],
                labels: vec![
                    LabelChurnSnapshot {
                        label: "env".to_owned(),
                        new_series: f.new_series,
                        values: env_sk.clone(),
                    },
                    LabelChurnSnapshot {
                        label: "pod".to_owned(),
                        new_series: f.new_series,
                        values: pod_sk.clone(),
                    },
                ],
            });
        }

        if accepted_version == Some(GOVERNANCE_RPC_PROTOCOL_V2) {
            let local_combo_counts = if f.new_series > 0 {
                vec![(vec![1u16], f.new_series)]
            } else {
                Vec::new()
            };
            compact_metrics.push(CompactMetricAttributionEntry {
                scope_id: f.scope_id,
                metric: f.metric.to_owned(),
                baseline_series_count: f.baseline_series,
                created_series_count: f.new_series,
                labels: vec![
                    CompactLabelSummary {
                        label: "env".to_owned(),
                        baseline_series_with_label: f.baseline_series,
                        created_values: (f.new_series > 0)
                            .then(|| CompactValueSketch::from(&env_sk)),
                        ..Default::default()
                    },
                    CompactLabelSummary {
                        label: "pod".to_owned(),
                        baseline_series_with_label: f.baseline_series,
                        created_values: (f.new_series > 0)
                            .then(|| CompactValueSketch::from(&pod_sk)),
                        local_new_values: (f.new_series > 0)
                            .then(|| CompactValueSketch::from(&pod_sk)),
                        ..Default::default()
                    },
                ],
                local_combo_counts,
            });
        }
    }

    NodeGovernanceSnapshot {
        enabled: true,
        wall_ms: cut_ms,
        tracked_schemas,
        sketch_bytes,
        active_by_scope_total,
        overflow_active_by_scope: BTreeMap::new(),
        active_schemas,
        churn_scopes,
        accepted_version,
        cut_ms: accepted_version.map(|_| cut_ms),
        continuous_since_ms,
        exact_compact_metrics: (accepted_version == Some(GOVERNANCE_RPC_PROTOCOL_V2))
            .then_some(compact_metrics),
        ..Default::default()
    }
}

fn default_routes() -> Vec<(RouteKey, ScopeId)> {
    vec![
        (RouteKey::parse_user_key("acme:pay").unwrap(), ScopeId(2)),
        (RouteKey::parse_user_key("beta:search").unwrap(), ScopeId(3)),
    ]
}

struct LoopbackGovernanceCluster {
    runtime: Arc<ClusterRuntime>,
    log: RpcLog,
    tasks: Vec<AbortHandle>,
}

impl Drop for LoopbackGovernanceCluster {
    fn drop(&mut self) {
        for task in &self.tasks {
            task.abort();
        }
        let _ = self.runtime.close();
    }
}

impl LoopbackGovernanceCluster {
    async fn start(peer_modes: Vec<(u64, PeerMode)>) -> Self {
        assert!(
            !peer_modes.is_empty() && peer_modes.len() <= 3,
            "PeerRpc::for_test issues test identities for VOTERS 1..=3"
        );
        let mut listeners = Vec::with_capacity(peer_modes.len());
        let mut peer_addrs: BTreeMap<u64, SocketAddr> = BTreeMap::new();
        for (idx, (node_id, mode)) in peer_modes.into_iter().enumerate() {
            assert_eq!(
                node_id,
                (idx as u64) + 1,
                "node IDs must be contiguous 1..=N to match build_uniform_shared_specs"
            );
            let listener = TcpListener::bind("127.0.0.1:0")
                .await
                .expect("bind loopback peer listener");
            peer_addrs.insert(node_id, listener.local_addr().unwrap());
            listeners.push((node_id, mode, listener));
        }

        let peers = Arc::new(peer_addrs);
        let log: RpcLog = Arc::new(Mutex::new(BTreeMap::new()));
        let mut tasks = Vec::new();

        for (node_id, mode, listener) in listeners {
            let server_rpc = PeerRpc::for_test(node_id, Arc::clone(&peers));
            let node_log = Arc::clone(&log);
            let mode = Arc::new(mode);

            if matches!(*mode, PeerMode::MidFlightDisconnect) {
                let (drop_tx, drop_rx) = tokio::sync::oneshot::channel::<()>();
                let drop_tx = Arc::new(Mutex::new(Some(drop_tx)));
                let server_task = tokio::spawn(server_rpc.serve(
                    listener,
                    move |_sender: u64, method: u8, body: PeerBody| {
                        let node_log = Arc::clone(&node_log);
                        let drop_tx = Arc::clone(&drop_tx);
                        async move {
                            let parsed = (method == peer_rpc::CARDINALITY_STATUS).then(|| {
                                serde_json::from_slice::<CardinalityStatusRpcRequest>(&body)
                                    .expect("valid CardinalityStatusRpcRequest")
                            });
                            node_log
                                .lock()
                                .entry(node_id)
                                .or_default()
                                .push(RecordedRpc {
                                    method,
                                    cardinality_req: parsed,
                                });
                            if let Some(tx) = drop_tx.lock().take() {
                                let _ = tx.send(());
                            }
                            std::future::pending::<Result<Vec<u8>, String>>().await
                        }
                    },
                ));
                let server_abort = server_task.abort_handle();
                let killer = tokio::spawn(async move {
                    if drop_rx.await.is_ok() {
                        server_task.abort();
                        let _ = server_task.await;
                    }
                });
                tasks.push(server_abort);
                tasks.push(killer.abort_handle());
                continue;
            }

            let server_task = tokio::spawn(server_rpc.serve(
                listener,
                move |_sender: u64, method: u8, body: PeerBody| {
                    let node_log = Arc::clone(&node_log);
                    let mode = Arc::clone(&mode);
                    async move {
                        let parsed = (method == peer_rpc::CARDINALITY_STATUS).then(|| {
                            serde_json::from_slice::<CardinalityStatusRpcRequest>(&body)
                                .expect("valid CardinalityStatusRpcRequest")
                        });
                        node_log
                            .lock()
                            .entry(node_id)
                            .or_default()
                            .push(RecordedRpc {
                                method,
                                cardinality_req: parsed.clone(),
                            });

                        match mode.as_ref() {
                            PeerMode::HealthyV2 {
                                fixtures,
                                tracked_schemas,
                                sketch_bytes,
                            } => {
                                if method != peer_rpc::CARDINALITY_STATUS {
                                    return Err(format!("unexpected RPC method {method}"));
                                }
                                let req = parsed.expect("cardinality request");
                                let cut_ms = req.cut_ms.unwrap_or(1_766_168_430_000);
                                let snap = build_v2_snapshot(
                                    &req,
                                    fixtures,
                                    *tracked_schemas,
                                    *sketch_bytes,
                                    Some(GOVERNANCE_RPC_PROTOCOL_V2),
                                    Some(cut_ms - TWO_HOURS_MS),
                                );
                                peer_rpc::reply(Ok(snap)).map_err(|e| e.to_string())
                            }
                            PeerMode::LegacyUnknownMethod {
                                status_active_by_scope,
                            } => match method {
                                peer_rpc::CARDINALITY_STATUS => {
                                    Err("unknown peer RPC method".to_owned())
                                }
                                peer_rpc::STATUS => peer_rpc::reply(Ok(json!({
                                    "raft": { "role": "follower" },
                                    "storage": {
                                        "node": node_id,
                                        "active_series_by_scope": status_active_by_scope,
                                    }
                                })))
                                .map_err(|e| e.to_string()),
                                other => Err(format!("unexpected RPC method {other}")),
                            },
                            PeerMode::LegacyUnknownMethodStatusFails => match method {
                                peer_rpc::CARDINALITY_STATUS => {
                                    Err("unknown peer RPC method".to_owned())
                                }
                                peer_rpc::STATUS => Err("status endpoint unavailable".to_owned()),
                                other => Err(format!("unexpected RPC method {other}")),
                            },
                            PeerMode::LegacyV1 {
                                fixtures,
                                attach_spurious_cursor,
                            } => {
                                if method != peer_rpc::CARDINALITY_STATUS {
                                    return Err(format!("unexpected RPC method {method}"));
                                }
                                let req = parsed.expect("cardinality request");
                                let cut_ms = req.cut_ms.unwrap_or(1_766_168_430_000);
                                let mut snap =
                                    build_v2_snapshot(&req, fixtures, 2, 512, None, None);
                                if *attach_spurious_cursor {
                                    snap.next_cursor = Some(GovernancePageCursor {
                                        snapshot_id: 77,
                                        scope_filter_hash: 0,
                                        window_ms: req.window_ms,
                                        cut_ms,
                                        page_index: 1,
                                        expires_at_ms: cut_ms + 10_000,
                                    });
                                }
                                peer_rpc::reply(Ok(snap)).map_err(|e| e.to_string())
                            }
                            PeerMode::RpcError(msg) => {
                                if method == peer_rpc::CARDINALITY_STATUS {
                                    Err((*msg).to_owned())
                                } else {
                                    Err(format!("unexpected fallback RPC method {method}"))
                                }
                            }
                            PeerMode::Timeout => {
                                if method != peer_rpc::CARDINALITY_STATUS {
                                    return Err(format!("unexpected fallback RPC method {method}"));
                                }
                                if let Some(cancel) = body.cancel() {
                                    tokio::select! {
                                        () = cancel.cancelled() => {}
                                        () = tokio::time::sleep(Duration::from_secs(5)) => {}
                                    }
                                } else {
                                    tokio::time::sleep(Duration::from_secs(5)).await;
                                }
                                Err("peer RPC deadline exceeded".to_owned())
                            }
                            PeerMode::InfinitePages => {
                                if method != peer_rpc::CARDINALITY_STATUS {
                                    return Err(format!("unexpected fallback RPC method {method}"));
                                }
                                let req = parsed.expect("cardinality request");
                                let cut_ms = req.cut_ms.unwrap_or(1_766_168_430_000);
                                let next_idx = req.cursor.as_ref().map_or(1, |c| c.page_index + 1);
                                let snap = NodeGovernanceSnapshot {
                                    enabled: true,
                                    wall_ms: cut_ms,
                                    accepted_version: Some(GOVERNANCE_RPC_PROTOCOL_V2),
                                    cut_ms: Some(cut_ms),
                                    continuous_since_ms: Some(cut_ms - TWO_HOURS_MS),
                                    next_cursor: Some(GovernancePageCursor {
                                        snapshot_id: 901,
                                        scope_filter_hash: 0,
                                        window_ms: req.window_ms,
                                        cut_ms,
                                        page_index: next_idx,
                                        expires_at_ms: cut_ms + 30_000,
                                    }),
                                    ..Default::default()
                                };
                                peer_rpc::reply(Ok(snap)).map_err(|e| e.to_string())
                            }
                            PeerMode::ContinuationError(msg) => {
                                if method != peer_rpc::CARDINALITY_STATUS {
                                    return Err(format!("unexpected fallback RPC method {method}"));
                                }
                                let req = parsed.expect("cardinality request");
                                if req.cursor.is_some() {
                                    return Err((*msg).to_owned());
                                }
                                let cut_ms = req.cut_ms.unwrap_or(1_766_168_430_000);
                                let snap = NodeGovernanceSnapshot {
                                    enabled: true,
                                    wall_ms: cut_ms,
                                    accepted_version: Some(GOVERNANCE_RPC_PROTOCOL_V2),
                                    cut_ms: Some(cut_ms),
                                    continuous_since_ms: Some(cut_ms - TWO_HOURS_MS),
                                    next_cursor: Some(GovernancePageCursor {
                                        snapshot_id: 902,
                                        scope_filter_hash: 0,
                                        window_ms: req.window_ms,
                                        cut_ms,
                                        page_index: 1,
                                        expires_at_ms: cut_ms + 30_000,
                                    }),
                                    ..Default::default()
                                };
                                peer_rpc::reply(Ok(snap)).map_err(|e| e.to_string())
                            }
                            PeerMode::MidFlightDisconnect => unreachable!("handled above"),
                        }
                    }
                },
            ));
            tasks.push(server_task.abort_handle());
        }

        let node_count = peers.len();
        let specs = build_uniform_shared_specs(node_count, 1).expect("uniform shared specs");
        let node_ids: Vec<NodeId> = peers.keys().copied().map(NodeId).collect();
        let control: Arc<dyn ControlPlaneService> = Arc::new(
            LocalControlPlane::new(
                &node_ids,
                &specs,
                &default_routes(),
                LeaseTimingConfig::default(),
            )
            .expect("local control plane"),
        );
        let clock = Arc::new(SystemMonoClock::new());
        let gateway_rpc = PeerRpc::for_test(peer_rpc::GATEWAY_SENDER_ID, Arc::clone(&peers));

        let mut cfg = ClusterRuntimeConfig::new(PathBuf::new());
        cfg.node_count = node_count;
        cfg.tablet_count = 1;
        cfg.auth_policy = AuthPolicy::relaxed();
        let cardinality = cardinality::PrimaryCardinality::new(
            cfg.quota_limits,
            cardinality::CardinalityConfig::default(),
            None,
        );
        let product = ProductRuntime {
            cluster_name: "governance-compat-test".to_owned(),
            rpc: gateway_rpc,
            generation: "gw-governance-compat-test".to_owned(),
            writes: Default::default(),
            fanout: Default::default(),
            scheduler: StorageScheduler::new(cfg.memory.read_slots()),
            cardinality: RwLock::new(cardinality),
            governance_snapshot_cache: Mutex::default(),
            local_429_cache: Mutex::default(),
            quota_explain: Default::default(),
            maintenance: Mutex::default(),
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
        };
        let runtime = ClusterRuntime::open_gateway(cfg, control, clock, product, &specs)
            .expect("open gateway runtime");

        Self {
            runtime,
            log,
            tasks,
        }
    }

    fn clear_log(&self) {
        self.log.lock().clear();
    }

    fn recorded_methods(&self, node_id: u64) -> Vec<u8> {
        self.log
            .lock()
            .get(&node_id)
            .map(|items| items.iter().map(|r| r.method).collect())
            .unwrap_or_default()
    }

    fn recorded_cardinality_reqs(&self, node_id: u64) -> Vec<CardinalityStatusRpcRequest> {
        self.log
            .lock()
            .get(&node_id)
            .map(|items| {
                items
                    .iter()
                    .filter_map(|r| r.cardinality_req.clone())
                    .collect()
            })
            .unwrap_or_default()
    }

    fn attempted_status(&self, node_id: u64) -> bool {
        self.recorded_methods(node_id).contains(&peer_rpc::STATUS)
    }

    async fn collect(
        &self,
        scope_filter: Option<BTreeSet<ScopeId>>,
        cancel: Option<Arc<StreamCancel>>,
    ) -> (
        Vec<NodeGovernanceSnapshot>,
        GovernanceCollectionReport,
        Option<ExactClusterAttribution>,
        GovernanceCoverage,
    ) {
        let runtime = Arc::clone(&self.runtime);
        tokio::task::spawn_blocking(move || {
            let product = runtime.product().expect("gateway product runtime");
            runtime.collect_cardinality_governance(
                product,
                WINDOW_MS,
                WINDOW_SECS,
                scope_filter.as_ref(),
                cancel.as_deref(),
            )
        })
        .await
        .expect("join collect_cardinality_governance")
    }

    async fn execute_status_json(
        &self,
        raw_uri: &str,
        headers: &[(&[u8], &[u8])],
    ) -> serde_json::Value {
        let runtime = Arc::clone(&self.runtime);
        let uri = raw_uri.to_owned();
        let owned_headers: Vec<(Vec<u8>, Vec<u8>)> = headers
            .iter()
            .map(|(k, v)| (k.to_vec(), v.to_vec()))
            .collect();
        tokio::task::spawn_blocking(move || {
            let hdr_refs: Vec<(&[u8], &[u8])> = owned_headers
                .iter()
                .map(|(k, v)| (k.as_slice(), v.as_slice()))
                .collect();
            let params = vec![("window".to_owned(), WINDOW_SECS.to_string())];
            let body = runtime
                .execute_cardinality_status(&uri, &hdr_refs, &params)
                .expect("execute_cardinality_status");
            serde_json::from_slice(&body).expect("parse cardinality status JSON")
        })
        .await
        .expect("join execute_cardinality_status")
    }
}

fn node1_acme_fixture() -> ScopeMetricFixture {
    ScopeMetricFixture {
        scope_id: 2,
        metric: "http_requests_total",
        active_series: 120,
        baseline_series: 100,
        new_series: 20,
        pod_prefix: "n1-pod",
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn all_new_v2_peers_collect_complete_exact_attribution_without_status_fallback() {
    let cluster = LoopbackGovernanceCluster::start(vec![
        (
            1,
            PeerMode::HealthyV2 {
                fixtures: vec![node1_acme_fixture()],
                tracked_schemas: 4,
                sketch_bytes: 2048,
            },
        ),
        (
            2,
            PeerMode::HealthyV2 {
                fixtures: vec![
                    ScopeMetricFixture {
                        scope_id: 2,
                        metric: "orders_created_total",
                        active_series: 80,
                        baseline_series: 70,
                        new_series: 10,
                        pod_prefix: "n2-pod",
                    },
                    ScopeMetricFixture {
                        scope_id: 3,
                        metric: "search_queries_total",
                        active_series: 50,
                        baseline_series: 50,
                        new_series: 0,
                        pod_prefix: "n2-search",
                    },
                ],
                tracked_schemas: 6,
                sketch_bytes: 3072,
            },
        ),
    ])
    .await;

    let (snapshots, report, exact_attr, coverage) = cluster.collect(None, None).await;

    // 1. Per-node request contract: both peers received v2 compact RPC 34 only, zero STATUS calls.
    for node_id in [1, 2] {
        assert_eq!(
            cluster.recorded_methods(node_id),
            vec![peer_rpc::CARDINALITY_STATUS]
        );
        assert!(!cluster.attempted_status(node_id));
        let reqs = cluster.recorded_cardinality_reqs(node_id);
        assert_eq!(reqs.len(), 1);
        assert_eq!(reqs[0].window_ms, WINDOW_MS);
        assert_eq!(reqs[0].scopes, None);
        assert_eq!(reqs[0].protocol_version, Some(GOVERNANCE_RPC_PROTOCOL_V2));
        assert_eq!(
            reqs[0].projection,
            Some(GovernanceProjection::ExactAttributionPage)
        );
        assert_eq!(reqs[0].compact_mode, Some(true));
        assert_eq!(reqs[0].byte_budget, Some(GOVERNANCE_RPC_TARGET_PAGE_BYTES));
    }

    // 2. Collection report & coverage: complete, zero failures, continuous history.
    assert_eq!(snapshots.len(), 2);
    assert_eq!(report.total_nodes, 2);
    assert_eq!(report.complete_nodes, 2);
    assert_eq!(report.active_only_nodes, 0);
    assert_eq!(report.disabled_nodes, 0);
    assert_eq!(report.failed_nodes, 0);
    assert!(!report.partial);
    assert!(report.failure_counts.is_empty());

    assert_eq!(coverage.requested_window_seconds, WINDOW_SECS);
    assert!(coverage.history_complete);
    assert!(coverage.baseline_complete);
    assert!(coverage.covered_seconds >= WINDOW_SECS - 60);
    assert!(coverage.coverage_ratio >= 0.933);
    assert_eq!(coverage.coverage_status, "current_minute_in_progress");

    // 3. Exact attribution separates changing `pod` from static `env` on both nodes.
    let exact = exact_attr.expect("all-v2 healthy cluster must produce exact attribution");
    let http = exact
        .metrics
        .get(&(2, "http_requests_total".to_owned()))
        .expect("http_requests_total attribution");
    assert_eq!(http.baseline_kind, BaselineKind::Established);
    assert_eq!(http.attributed_churn, 20);
    assert_eq!(http.by_label_churn.get("pod"), Some(&20));
    assert_eq!(http.by_label_churn.get("env"), None);

    let orders = exact
        .metrics
        .get(&(2, "orders_created_total".to_owned()))
        .expect("orders_created_total attribution");
    assert_eq!(orders.baseline_kind, BaselineKind::Established);
    assert_eq!(orders.attributed_churn, 10);
    assert_eq!(orders.by_label_churn.get("pod"), Some(&10));
    assert_eq!(orders.by_label_churn.get("env"), None);

    // 4. Public HTTP JSON contract matches complete baseline aggregation.
    cluster.clear_log();
    let body = cluster
        .execute_status_json("/api/v1/status/cardinality", &[])
        .await;
    assert_eq!(body["status"], "success");
    assert_eq!(body["data"]["enabled"], true);
    assert_eq!(body["data"]["partial"], false);
    assert!(body["data"].get("failure_reasons").is_none());
    assert!(body["data"].get("active_only_fallback_nodes").is_none());
    assert_eq!(
        body["data"]["coverage"]["coverage_status"],
        "current_minute_in_progress"
    );
    assert_eq!(body["data"]["coverage"]["baseline_complete"], true);
    assert_eq!(body["data"]["totals"]["active_series"], 250);
    assert_eq!(body["data"]["totals"]["new_series_in_window"], 30);
    assert_eq!(
        body["data"]["totals"]["pure_churn_attributed_new_series"],
        30
    );
    assert_eq!(body["data"]["totals"]["tracked_schemas"], 10);
    assert_eq!(body["data"]["totals"]["sketch_bytes"], 5120);
    let pure = body["data"]["churn_attribution"]["pure_churn_by_label"]
        .as_array()
        .expect("pure_churn_by_label array");
    assert_eq!(pure.len(), 1);
    assert_eq!(pure[0]["label"], "pod");
    assert_eq!(pure[0]["attributed_new_series"], 30);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn mixed_v2_and_legacy_unknown_method_degrades_via_status_without_fabricating_contributors() {
    let cluster = LoopbackGovernanceCluster::start(vec![
        (
            1,
            PeerMode::HealthyV2 {
                fixtures: vec![node1_acme_fixture()],
                tracked_schemas: 4,
                sketch_bytes: 2048,
            },
        ),
        (
            2,
            PeerMode::LegacyUnknownMethod {
                // Scope 3 (`beta:search`) lives ONLY on the legacy peer to verify we never
                // invent metric or label contributors for scopes returned only by legacy STATUS.
                status_active_by_scope: BTreeMap::from([
                    ("2".to_owned(), 80),
                    ("3".to_owned(), 50),
                ]),
            },
        ),
    ])
    .await;

    let (snapshots, report, exact_attr, coverage) = cluster.collect(None, None).await;

    // 1. Only the legacy peer fell back to STATUS after `unknown peer RPC method`.
    assert_eq!(
        cluster.recorded_methods(1),
        vec![peer_rpc::CARDINALITY_STATUS]
    );
    assert!(!cluster.attempted_status(1));
    assert_eq!(
        cluster.recorded_methods(2),
        vec![peer_rpc::CARDINALITY_STATUS, peer_rpc::STATUS]
    );
    assert!(cluster.attempted_status(2));

    // 2. Partial report & coverage mark the cluster degraded so missing data is never read as zero.
    assert_eq!(snapshots.len(), 2);
    assert_eq!(report.total_nodes, 2);
    assert_eq!(report.complete_nodes, 1);
    assert_eq!(report.active_only_nodes, 1);
    assert_eq!(report.disabled_nodes, 0);
    assert_eq!(report.failed_nodes, 0);
    assert!(report.partial);
    assert_eq!(
        report.failure_counts,
        BTreeMap::from([(PeerGovernanceFailureKind::Unsupported, 1)])
    );

    assert!(
        exact_attr.is_none(),
        "mixed cluster with legacy STATUS fallback must not fabricate cross-primary exact attribution"
    );
    assert_eq!(coverage.coverage_status, "partial_nodes");
    assert_eq!(coverage.covered_seconds, 0);
    assert_eq!(coverage.coverage_ratio, 0.0);
    assert!(!coverage.window_complete);
    assert!(!coverage.baseline_complete);
    assert!(!coverage.history_complete);
    assert_eq!(coverage.effective_start_ms, coverage.as_of_ms);

    // 3. Explicit legacy STATUS field contract: active_by_scope_total only, everything else empty.
    let legacy_snap = snapshots
        .iter()
        .find(|s| s.accepted_version.is_none())
        .expect("legacy fallback snapshot");
    assert!(!legacy_snap.enabled);
    assert_eq!(
        legacy_snap.active_by_scope_total,
        BTreeMap::from([(2, 80), (3, 50)])
    );
    assert!(legacy_snap.active_schemas.is_empty());
    assert!(legacy_snap.churn_scopes.is_empty());
    assert!(legacy_snap.exact_compact_metrics.is_none());
    assert!(legacy_snap.exact_baseline_page.is_none());
    assert!(legacy_snap.exact_created_page.is_none());
    assert!(legacy_snap.continuous_since_ms.is_none());
    assert_eq!(legacy_snap.tracked_schemas, 0);
    assert_eq!(legacy_snap.sketch_bytes, 0);

    // 4. Public HTTP JSON contract: error & partial flags visible, active totals include legacy
    //    STATUS, and zero metric/label contributors are fabricated for legacy-only `beta:search`.
    cluster.clear_log();
    let body = cluster
        .execute_status_json("/api/v1/status/cardinality", &[])
        .await;
    assert_eq!(body["status"], "success");
    assert_eq!(body["data"]["enabled"], true);
    assert_eq!(body["data"]["partial"], true);
    assert_eq!(body["data"]["active_only_fallback_nodes"], 1);
    assert_eq!(body["data"]["failure_reasons"], json!({ "unsupported": 1 }));
    assert_eq!(body["data"]["coverage"]["coverage_status"], "partial_nodes");
    assert_eq!(body["data"]["coverage"]["covered_seconds"], 0);
    assert_eq!(body["data"]["coverage"]["coverage_ratio"], json!(0.0));
    assert_eq!(body["data"]["coverage"]["window_complete"], false);
    assert_eq!(body["data"]["coverage"]["baseline_complete"], false);

    assert_eq!(body["data"]["totals"]["active_series"], 250);
    assert_eq!(body["data"]["totals"]["new_series_in_window"], 20);
    assert_eq!(
        body["data"]["totals"]["pure_churn_attributed_new_series"],
        0
    );

    let top_products = body["data"]["top_products"]
        .as_array()
        .expect("top_products array");
    let acme = top_products
        .iter()
        .find(|p| p["product"] == "acme:pay")
        .expect("acme:pay in top_products");
    assert_eq!(acme["active_series"], 200);
    assert_eq!(acme["new_series"], 20);
    let beta = top_products
        .iter()
        .find(|p| p["product"] == "beta:search")
        .expect("beta:search active total from legacy STATUS");
    assert_eq!(beta["active_series"], 50);
    assert_eq!(beta["new_series"], 0);

    let top_metrics = body["data"]["top_metrics"]
        .as_array()
        .expect("top_metrics array");
    assert_eq!(top_metrics.len(), 1);
    assert_eq!(top_metrics[0]["metric"], "http_requests_total");
    assert_eq!(top_metrics[0]["product"], "acme:pay");
    assert_eq!(top_metrics[0]["active_series"], 120);
    assert!(
        top_metrics.iter().all(|m| m["product"] != "beta:search"),
        "legacy STATUS must never fabricate metric contributors"
    );

    let pure_churn = body["data"]["churn_attribution"]["pure_churn_by_label"]
        .as_array()
        .expect("pure_churn_by_label array");
    assert!(
        pure_churn.is_empty(),
        "mixed cluster without all-v2 coverage must not claim pure churn attribution"
    );
    let by_product_label = body["data"]["churn_attribution"]["by_product_label"]
        .as_array()
        .expect("by_product_label array");
    assert!(
        by_product_label
            .iter()
            .all(|e| e["product"] != "beta:search"),
        "legacy-only product must not have fabricated churn contributors"
    );
    assert!(
        by_product_label.iter().all(|e| e["label"] != "env"),
        "static label must remain unattributed"
    );

    // 5. Subcase: when a legacy peer's STATUS fallback also fails, it counts as Failed (NOT
    //    active_only) while preserving `unsupported` and zero fabricated contributors.
    let status_fail_cluster = LoopbackGovernanceCluster::start(vec![
        (
            1,
            PeerMode::HealthyV2 {
                fixtures: vec![node1_acme_fixture()],
                tracked_schemas: 4,
                sketch_bytes: 2048,
            },
        ),
        (2, PeerMode::LegacyUnknownMethodStatusFails),
    ])
    .await;
    let (sf_snaps, sf_report, sf_exact, sf_cov) = status_fail_cluster.collect(None, None).await;
    assert_eq!(
        status_fail_cluster.recorded_methods(2),
        vec![peer_rpc::CARDINALITY_STATUS, peer_rpc::STATUS]
    );
    assert!(status_fail_cluster.attempted_status(2));
    assert_eq!(sf_snaps.len(), 1);
    assert_eq!(sf_report.total_nodes, 2);
    assert_eq!(sf_report.complete_nodes, 1);
    assert_eq!(sf_report.active_only_nodes, 0);
    assert_eq!(sf_report.failed_nodes, 1);
    assert!(sf_report.partial);
    assert_eq!(
        sf_report.failure_counts,
        BTreeMap::from([(PeerGovernanceFailureKind::Unsupported, 1)])
    );
    assert_eq!(sf_cov.coverage_status, "partial_nodes");
    let sf_metric = sf_exact
        .expect("surviving v2 node records incomplete attribution")
        .metrics
        .remove(&(2, "http_requests_total".to_owned()))
        .expect("http_requests_total entry");
    assert_eq!(sf_metric.baseline_kind, BaselineKind::Incomplete);
    assert_eq!(sf_metric.incomplete, 20);
    assert_eq!(sf_metric.attributed_churn, 0);
    assert!(sf_metric.by_label_churn.is_empty());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn processing_error_and_busy_peers_never_fallback_to_status_and_surface_partial_coverage() {
    let cluster = LoopbackGovernanceCluster::start(vec![
        (
            1,
            PeerMode::HealthyV2 {
                fixtures: vec![node1_acme_fixture()],
                tracked_schemas: 4,
                sketch_bytes: 2048,
            },
        ),
        (2, PeerMode::RpcError("internal governance snapshot error")),
        (3, PeerMode::RpcError("peer busy: lane is full")),
    ])
    .await;

    let (snapshots, report, exact_attr, coverage) = cluster.collect(None, None).await;

    // 1. Neither normal processing failure nor busy peer may attempt legacy STATUS fallback.
    for node_id in [1, 2, 3] {
        assert_eq!(
            cluster.recorded_methods(node_id),
            vec![peer_rpc::CARDINALITY_STATUS]
        );
        assert!(
            !cluster.attempted_status(node_id),
            "node {node_id} must not attempt STATUS on processing/busy error"
        );
    }

    // 2. Failures are explicitly preserved and never counted as complete or active-only.
    assert_eq!(snapshots.len(), 1);
    assert_eq!(report.total_nodes, 3);
    assert_eq!(report.complete_nodes, 1);
    assert_eq!(report.active_only_nodes, 0);
    assert_eq!(report.failed_nodes, 2);
    assert!(report.partial);
    assert_eq!(
        report.failure_counts,
        BTreeMap::from([
            (PeerGovernanceFailureKind::Busy, 1),
            (PeerGovernanceFailureKind::Unknown, 1),
        ])
    );

    assert_eq!(coverage.coverage_status, "partial_nodes");
    assert_eq!(coverage.covered_seconds, 0);
    assert_eq!(coverage.coverage_ratio, 0.0);
    assert!(!coverage.window_complete);
    assert!(!coverage.baseline_complete);
    assert!(!coverage.history_complete);

    // 3. Surviving v2 node marks new series `Incomplete` rather than fabricating attribution.
    let exact = exact_attr.expect("surviving v2 node produces incomplete marker");
    let http = exact
        .metrics
        .get(&(2, "http_requests_total".to_owned()))
        .expect("http_requests_total");
    assert_eq!(http.baseline_kind, BaselineKind::Incomplete);
    assert_eq!(http.incomplete, 20);
    assert_eq!(http.attributed_churn, 0);
    assert!(http.by_label_churn.is_empty());
    assert!(http.initial_distribution.is_empty());

    // 4. Public HTTP contract surfaces both failure classes and zero fabricated contributors.
    cluster.clear_log();
    let body = cluster
        .execute_status_json("/api/v1/status/cardinality", &[])
        .await;
    assert_eq!(body["data"]["partial"], true);
    assert!(body["data"].get("active_only_fallback_nodes").is_none());
    assert_eq!(
        body["data"]["failure_reasons"],
        json!({ "busy": 1, "unknown": 1 })
    );
    assert_eq!(body["data"]["coverage"]["coverage_status"], "partial_nodes");
    assert_eq!(body["data"]["totals"]["active_series"], 120);
    assert_eq!(body["data"]["totals"]["new_series_in_window"], 20);
    assert_eq!(body["data"]["totals"]["incomplete_new_series"], 20);
    assert_eq!(body["data"]["totals"]["attributed_new_series"], 0);
    assert_eq!(
        body["data"]["totals"]["pure_churn_attributed_new_series"],
        0
    );
    assert!(body["data"]["churn_attribution"]["by_label"]
        .as_array()
        .expect("by_label")
        .is_empty());
    assert!(!body.to_string().contains("127.0.0.1"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn disconnected_and_timeout_peers_never_fallback_to_status_and_preserve_failure_reasons() {
    let cluster = LoopbackGovernanceCluster::start(vec![
        (
            1,
            PeerMode::HealthyV2 {
                fixtures: vec![node1_acme_fixture()],
                tracked_schemas: 4,
                sketch_bytes: 2048,
            },
        ),
        (2, PeerMode::MidFlightDisconnect),
        (3, PeerMode::Timeout),
    ])
    .await;

    let (snapshots, report, exact_attr, coverage) = cluster.collect(None, None).await;

    // 1. All three peers received RPC 34; neither disconnect nor timeout attempted STATUS.
    assert_eq!(
        cluster.recorded_methods(1),
        vec![peer_rpc::CARDINALITY_STATUS]
    );
    assert!(
        !cluster.recorded_methods(2).is_empty()
            && cluster
                .recorded_methods(2)
                .iter()
                .all(|&m| m == peer_rpc::CARDINALITY_STATUS),
        "disconnected peer must only observe CARDINALITY_STATUS, got {:?}",
        cluster.recorded_methods(2)
    );
    assert_eq!(
        cluster.recorded_methods(3),
        vec![peer_rpc::CARDINALITY_STATUS]
    );
    for node_id in [1, 2, 3] {
        assert!(!cluster.attempted_status(node_id));
    }

    // 2. Both failures remain visible with distinct categories and degraded coverage.
    assert_eq!(snapshots.len(), 1);
    assert_eq!(report.total_nodes, 3);
    assert_eq!(report.complete_nodes, 1);
    assert_eq!(report.active_only_nodes, 0);
    assert_eq!(report.failed_nodes, 2);
    assert!(report.partial);
    assert_eq!(
        report.failure_counts,
        BTreeMap::from([
            (PeerGovernanceFailureKind::Disconnected, 1),
            (PeerGovernanceFailureKind::Timeout, 1),
        ])
    );

    assert_eq!(coverage.coverage_status, "partial_nodes");
    assert_eq!(coverage.covered_seconds, 0);
    assert_eq!(coverage.coverage_ratio, 0.0);
    assert!(!coverage.window_complete);
    assert!(!coverage.baseline_complete);
    assert!(!coverage.history_complete);

    let exact = exact_attr
        .as_ref()
        .expect("surviving v2 node emits incomplete attribution");
    let http = exact
        .metrics
        .get(&(2, "http_requests_total".to_owned()))
        .expect("http_requests_total");
    assert_eq!(http.baseline_kind, BaselineKind::Incomplete);
    assert_eq!(http.incomplete, 20);
    assert_eq!(http.attributed_churn, 0);
    assert!(http.by_label_churn.is_empty());

    let names = BTreeMap::from([
        (2u32, "acme:pay".to_owned()),
        (3u32, "beta:search".to_owned()),
    ]);
    let aggregated = super::cardinality::governance::aggregate_cluster_governance_exact_sorted(
        &snapshots,
        &names,
        &cardinality::CardinalityConfig::default(),
        QuotaLimits::default(),
        10,
        WINDOW_SECS,
        report.partial,
        false,
        Some(&report),
        exact_attr.as_ref(),
        Some(&coverage),
        super::cardinality::governance::GovernanceSortOrder::Active,
    );
    assert_eq!(aggregated["data"]["partial"], true);
    assert!(aggregated["data"]
        .get("active_only_fallback_nodes")
        .is_none());
    assert_eq!(
        aggregated["data"]["failure_reasons"],
        json!({ "disconnected": 1, "timeout": 1 })
    );
    assert_eq!(
        aggregated["data"]["coverage"]["coverage_status"],
        "partial_nodes"
    );
    assert_eq!(aggregated["data"]["totals"]["incomplete_new_series"], 20);
    assert_eq!(aggregated["data"]["totals"]["attributed_new_series"], 0);
    assert!(aggregated["data"]["churn_attribution"]["by_label"]
        .as_array()
        .expect("by_label")
        .is_empty());
}

const BETA_V2_ACTIVE: u64 = 999;
const BETA_LEGACY_ACTIVE: u64 = 777;

// Check complete values anywhere in the response, including nested rankings. Report only the
// path on failure: a whole-second timestamp can contain either peer's count as a substring.
fn beta_count_path(value: &serde_json::Value) -> Option<String> {
    use serde_json::Value;
    match value {
        Value::Object(fields) => fields
            .iter()
            .find_map(|(key, child)| beta_count_path(child).map(|path| format!("/{key}{path}"))),
        Value::Array(items) => items.iter().enumerate().find_map(|(index, child)| {
            beta_count_path(child).map(|path| format!("/{index}{path}"))
        }),
        _ if matches!(value.as_u64(), Some(BETA_V2_ACTIVE | BETA_LEGACY_ACTIVE))
            || matches!(value.as_str(), Some("999" | "777")) =>
        {
            Some(String::new())
        }
        _ => None,
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn scoped_tenant_query_isolates_scopes_across_v2_legacy_status_and_failed_peers() {
    let cluster = LoopbackGovernanceCluster::start(vec![
        (
            1,
            PeerMode::HealthyV2 {
                // Intentionally return BOTH scope 2 (`acme:pay`) and unauthorized scope 3
                // (`beta:search`) from the peer to verify gateway-side defensive filtering.
                fixtures: vec![
                    ScopeMetricFixture {
                        scope_id: 2,
                        metric: "http_requests_total",
                        active_series: 40,
                        baseline_series: 30,
                        new_series: 10,
                        pod_prefix: "acme-pod",
                    },
                    ScopeMetricFixture {
                        scope_id: 3,
                        metric: "secret_search_metric",
                        active_series: BETA_V2_ACTIVE,
                        baseline_series: 499,
                        new_series: 500,
                        pod_prefix: "beta-pod",
                    },
                ],
                tracked_schemas: 12,
                sketch_bytes: 8192,
            },
        ),
        (
            2,
            PeerMode::LegacyUnknownMethod {
                // Legacy STATUS carries no scope filter and returns every scope on the node.
                status_active_by_scope: BTreeMap::from([
                    ("2".to_owned(), 30),
                    ("3".to_owned(), BETA_LEGACY_ACTIVE),
                ]),
            },
        ),
        (3, PeerMode::RpcError("peer busy: lane is full")),
    ])
    .await;

    // 1. Direct `collect_cardinality_governance` with `scope_filter = {ScopeId(2)}`.
    let scope_filter = BTreeSet::from([ScopeId(2)]);
    let (mut snapshots, report, exact_attr, coverage) =
        cluster.collect(Some(scope_filter), None).await;

    for node_id in [1, 2, 3] {
        let reqs = cluster.recorded_cardinality_reqs(node_id);
        assert_eq!(reqs.len(), 1);
        assert_eq!(reqs[0].scopes, Some(vec![2]));
    }
    assert!(!cluster.attempted_status(1));
    assert!(cluster.attempted_status(2));
    assert!(!cluster.attempted_status(3));

    assert_eq!(report.total_nodes, 3);
    assert_eq!(report.complete_nodes, 1);
    assert_eq!(report.active_only_nodes, 1);
    assert_eq!(report.failed_nodes, 1);
    assert!(report.partial);
    assert_eq!(
        report.failure_counts,
        BTreeMap::from([
            (PeerGovernanceFailureKind::Unsupported, 1),
            (PeerGovernanceFailureKind::Busy, 1),
        ])
    );
    assert!(exact_attr.is_none());
    assert_eq!(coverage.coverage_status, "partial_nodes");

    for snap in &snapshots {
        assert!(snap.active_by_scope_total.keys().all(|&sid| sid == 2));
        assert!(snap.active_schemas.iter().all(|s| s.scope_id == 2));
        assert!(snap.churn_scopes.iter().all(|s| s.scope_id == 2));
        if let Some(compact) = &snap.exact_compact_metrics {
            assert!(compact.iter().all(|c| c.scope_id == 2));
        }
    }

    // 2. Public tenant-scoped HTTP endpoint `/api/v1/status/cardinality` with `X-Hourwing-Route-Key`.
    cluster.clear_log();
    let body = cluster
        .execute_status_json(
            "/api/v1/status/cardinality",
            &[(b"x-hourwing-route-key", b"acme:pay")],
        )
        .await;
    assert_eq!(beta_count_path(&body), None);
    assert_eq!(body["status"], "success");
    assert_eq!(body["data"]["partial"], true);
    assert_eq!(body["data"]["active_only_fallback_nodes"], 1);
    assert_eq!(
        body["data"]["failure_reasons"],
        json!({ "unsupported": 1, "busy": 1 })
    );
    assert_eq!(body["data"]["coverage"]["coverage_status"], "partial_nodes");
    assert_eq!(body["data"]["coverage"]["covered_seconds"], 0);
    assert_eq!(body["data"]["totals"]["active_series"], 70);
    assert_eq!(body["data"]["totals"]["new_series_in_window"], 10);
    // Scoped tenant views hide node-global schema table and sketch memory internals.
    assert!(body["data"]["totals"].get("tracked_schemas").is_none());
    assert!(body["data"]["totals"].get("sketch_bytes").is_none());

    let data = &body["data"];
    let reqs = cluster.recorded_cardinality_reqs(1);
    assert_eq!(reqs.len(), 1);
    assert_eq!(reqs[0].scopes, Some(vec![2]));
    let cut_ms = reqs[0].cut_ms.expect("v2 cut");
    assert_eq!(data["generated_at_ms"], cut_ms);
    assert_eq!(data["coverage"]["as_of_ms"], cut_ms);
    assert_eq!(data["coverage"]["effective_start_ms"], cut_ms);
    assert_eq!(
        data["coverage"]["continuous_since_ms"],
        cut_ms - TWO_HOURS_MS
    );
    assert_eq!(
        data["coverage"]["bucket_start_ms"],
        cardinality::governance::governance_window_start_ms(cut_ms, WINDOW_MS)
    );

    // Only the tenant and product totals include the legacy peer's 30 active series.
    for (key, len, active) in [
        ("top_tenants", 1, 70),
        ("top_products", 1, 70),
        ("top_metrics", 1, 40),
        ("top_labels", 2, 40),
    ] {
        let rows = data[key].as_array().expect(key);
        assert_eq!(rows.len(), len, "{key}");
        assert!(
            rows.iter()
                .all(|row| row["active_series"] == active && row["new_series"] == 10),
            "{key} counts"
        );
        assert!(data[format!("{key}_by_rate")] == data[key], "{key}_by_rate");
    }
    assert!(data["top_tenants"][0]["tenant"] == "acme");
    assert_eq!(data["top_tenants"][0]["products"], 1);
    for key in ["top_products", "top_metrics"] {
        assert!(data[key][0]["tenant"] == "acme", "{key} tenant");
        assert!(data[key][0]["product"] == "acme:pay", "{key} product");
    }
    assert!(data["top_metrics"][0]["metric"] == "http_requests_total");

    let serialized = body.to_string();
    assert!(!serialized.contains("\"beta\""));
    assert!(!serialized.contains("beta:search"));
    assert!(!serialized.contains("secret_search_metric"));
    assert!(!serialized.contains("127.0.0.1"));

    // Replay the collected snapshots through the public response builder at a valid cut that
    // trips both old substring checks. Reintroduce each peer's excluded scope independently.
    let cut_ms = 1_798_999_777_000;
    let v2 = snapshots
        .iter_mut()
        .find(|s| s.accepted_version == Some(GOVERNANCE_RPC_PROTOCOL_V2))
        .expect("v2 snapshot");
    v2.wall_ms = cut_ms;
    v2.cut_ms = Some(cut_ms);
    v2.continuous_since_ms = Some(cut_ms - TWO_HOURS_MS);
    let names = BTreeMap::from([(2, "acme:pay".to_owned()), (3, "beta:search".to_owned())]);
    let render = |inputs: &[NodeGovernanceSnapshot]| {
        let (exact, coverage) =
            cardinality::governance::build_cluster_exact_attribution_and_coverage(
                inputs,
                &report,
                WINDOW_SECS,
                cut_ms,
            );
        cardinality::governance::aggregate_cluster_governance_exact_sorted(
            inputs,
            &names,
            &cardinality::CardinalityConfig::default(),
            cluster.runtime.config().quota_limits,
            10,
            WINDOW_SECS,
            report.partial,
            true,
            Some(&report),
            exact.as_ref(),
            Some(&coverage),
            cardinality::governance::GovernanceSortOrder::Active,
        )
    };
    let clean = render(&snapshots);
    assert_eq!(clean["data"]["generated_at_ms"], cut_ms);
    let timestamp = clean["data"]["generated_at_ms"].to_string();
    assert!(timestamp.contains("999") && timestamp.contains("777"));
    assert_eq!(clean["data"]["coverage"]["as_of_ms"], cut_ms);
    assert_eq!(clean["data"]["totals"]["active_series"], 70);
    assert_eq!(beta_count_path(&clean), None);
    for (version, count) in [
        (Some(GOVERNANCE_RPC_PROTOCOL_V2), BETA_V2_ACTIVE),
        (None, BETA_LEGACY_ACTIVE),
    ] {
        let mut contaminated = snapshots.clone();
        let peer = contaminated
            .iter_mut()
            .find(|s| s.accepted_version == version)
            .expect("peer snapshot");
        peer.active_by_scope_total.insert(3, count);
        let leaked = render(&contaminated);
        assert_eq!(leaked["data"]["top_products"][0]["active_series"], count);
        let path = beta_count_path(&leaked).expect("missing out-of-scope count");
        assert_eq!(
            leaked.pointer(&path).and_then(serde_json::Value::as_u64),
            Some(count),
            "{path}"
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn partial_result_budgets_pagination_cap_continuation_error_oversized_request_and_v1_mix() {
    // 1. Page budget cap (`MAX_GOVERNANCE_PAGES_PER_NODE = 64`) stops pagination with
    //    `OversizedResponse` and never falls back to legacy STATUS.
    {
        let cluster = LoopbackGovernanceCluster::start(vec![
            (
                1,
                PeerMode::HealthyV2 {
                    fixtures: vec![node1_acme_fixture()],
                    tracked_schemas: 4,
                    sketch_bytes: 2048,
                },
            ),
            (2, PeerMode::InfinitePages),
        ])
        .await;

        let (snapshots, report, _, coverage) = cluster.collect(None, None).await;
        assert_eq!(
            cluster.recorded_methods(1),
            vec![peer_rpc::CARDINALITY_STATUS]
        );
        assert_eq!(
            cluster.recorded_methods(2).len(),
            MAX_GOVERNANCE_PAGES_PER_NODE
        );
        assert!(!cluster.attempted_status(2));
        assert_eq!(snapshots.len(), 1);
        assert_eq!(report.complete_nodes, 1);
        assert_eq!(report.failed_nodes, 1);
        assert_eq!(report.active_only_nodes, 0);
        assert!(report.partial);
        assert_eq!(
            report.failure_counts,
            BTreeMap::from([(PeerGovernanceFailureKind::OversizedResponse, 1)])
        );
        assert_eq!(coverage.coverage_status, "partial_nodes");
        assert!(!coverage.baseline_complete);
    }

    // 2. Continuation page failure does NOT fall back to STATUS even after page 0 succeeded.
    {
        let cluster = LoopbackGovernanceCluster::start(vec![
            (
                1,
                PeerMode::HealthyV2 {
                    fixtures: vec![node1_acme_fixture()],
                    tracked_schemas: 4,
                    sketch_bytes: 2048,
                },
            ),
            (
                2,
                PeerMode::ContinuationError("governance snapshot cursor expired or unknown"),
            ),
        ])
        .await;

        let (snapshots, report, _, coverage) = cluster.collect(None, None).await;
        let node2_reqs = cluster.recorded_cardinality_reqs(2);
        assert_eq!(node2_reqs.len(), 2);
        assert!(node2_reqs[0].cursor.is_none());
        assert!(node2_reqs[1].cursor.is_some());
        assert!(!cluster.attempted_status(2));
        assert_eq!(snapshots.len(), 1);
        assert_eq!(report.complete_nodes, 1);
        assert_eq!(report.failed_nodes, 1);
        assert!(report.partial);
        assert_eq!(
            report.failure_counts,
            BTreeMap::from([(PeerGovernanceFailureKind::Unknown, 1)])
        );
        assert_eq!(coverage.coverage_status, "partial_nodes");
    }

    // 3. Oversized request budget (`GOVERNANCE_RPC_MAX_REQUEST_BYTES`) fails closed locally
    //    before sending any RPC, and pre-cancelled `StreamCancel` fails closed with `Timeout`.
    {
        let cluster = LoopbackGovernanceCluster::start(vec![
            (
                1,
                PeerMode::HealthyV2 {
                    fixtures: vec![node1_acme_fixture()],
                    tracked_schemas: 4,
                    sketch_bytes: 2048,
                },
            ),
            (
                2,
                PeerMode::LegacyUnknownMethod {
                    status_active_by_scope: BTreeMap::from([("2".to_owned(), 50)]),
                },
            ),
        ])
        .await;

        let huge_filter: BTreeSet<ScopeId> = (10_000u32..22_000u32).map(ScopeId).collect();
        let (snapshots, report, exact_attr, coverage) =
            cluster.collect(Some(huge_filter), None).await;
        assert!(cluster.recorded_methods(1).is_empty());
        assert!(cluster.recorded_methods(2).is_empty());
        assert!(snapshots.is_empty());
        assert_eq!(report.total_nodes, 2);
        assert_eq!(report.failed_nodes, 2);
        assert!(report.partial);
        assert_eq!(
            report.failure_counts,
            BTreeMap::from([(PeerGovernanceFailureKind::OversizedRequest, 2)])
        );
        assert!(exact_attr.is_none());
        assert_eq!(coverage.coverage_status, "partial_nodes");

        // Cooperative cancellation budget: pre-triggered StreamCancel skips RPC fanout.
        let cancel = StreamCancel::new();
        cancel.trigger();
        let (c_snaps, c_report, c_exact, c_cov) = cluster.collect(None, Some(cancel)).await;
        assert!(cluster.recorded_methods(1).is_empty());
        assert!(cluster.recorded_methods(2).is_empty());
        assert!(c_snaps.is_empty());
        assert_eq!(c_report.failed_nodes, 2);
        assert!(c_report.partial);
        assert_eq!(
            c_report.failure_counts,
            BTreeMap::from([(PeerGovernanceFailureKind::Timeout, 2)])
        );
        assert!(c_exact.is_none());
        assert_eq!(c_cov.coverage_status, "partial_nodes");
    }

    // 4. Mixed v2 + legacy v1 RPC 34 peer (`accepted_version: None`): does not paginate even
    //    if a cursor field is present, does not fall back to STATUS, and marks coverage
    //    `baseline_incomplete` with `exact_attr == None`.
    {
        let cluster = LoopbackGovernanceCluster::start(vec![
            (
                1,
                PeerMode::HealthyV2 {
                    fixtures: vec![node1_acme_fixture()],
                    tracked_schemas: 4,
                    sketch_bytes: 2048,
                },
            ),
            (
                2,
                PeerMode::LegacyV1 {
                    fixtures: vec![ScopeMetricFixture {
                        scope_id: 2,
                        metric: "orders_created_total",
                        active_series: 60,
                        baseline_series: 0,
                        new_series: 15,
                        pod_prefix: "v1-pod",
                    }],
                    attach_spurious_cursor: true,
                },
            ),
        ])
        .await;

        let (snapshots, report, exact_attr, coverage) = cluster.collect(None, None).await;
        assert_eq!(
            cluster.recorded_methods(1),
            vec![peer_rpc::CARDINALITY_STATUS]
        );
        assert_eq!(
            cluster.recorded_methods(2),
            vec![peer_rpc::CARDINALITY_STATUS]
        );
        assert!(!cluster.attempted_status(2));
        assert_eq!(snapshots.len(), 2);
        assert_eq!(report.total_nodes, 2);
        assert_eq!(report.complete_nodes, 2);
        assert_eq!(report.active_only_nodes, 0);
        assert_eq!(report.failed_nodes, 0);
        assert!(!report.partial);
        assert!(exact_attr.is_none());
        assert!(coverage.history_complete);
        assert!(!coverage.baseline_complete);
        assert!(!coverage.window_complete);
        assert_eq!(coverage.coverage_status, "baseline_incomplete");
    }
}
