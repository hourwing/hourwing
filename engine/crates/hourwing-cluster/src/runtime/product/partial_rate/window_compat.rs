// SPDX-License-Identifier: Apache-2.0
//! Mixed-version compatibility regressions for `READ_WINDOW_NODE` (RPC 33) along the real
//! product query entry point ([`ClusterRuntime::execute_promql`]) over loopback mTLS [`PeerRpc`].
//!
//! Covers the `v0.1.0` / `v1.0` peer protocol contract (`docs/compatibility.md`, `HOURWING-PLAN.md`
//! §2.1):
//! - Both storage peers (`NodeId(1)` new, `NodeId(2)` old/fault-injected) run real
//!   [`ClusterRuntime::open_product`] engines backed by [`PersistentTabletPool`] across 4 tablets
//!   aligned to `ScopeId::DEFAULT`'s 4 shared shuffle-sharding macro segments (`T1, T2` primary on
//!   `NodeId(1)`; `T3, T4` primary on `NodeId(2)`; RF=2 cross-replicated). All read/write/verify
//!   payloads come from the real storage engine — no hand-crafted fallback data is fabricated.
//! - Old-node and fault behaviors reproduced solely at the loopback RPC wrapper on `NodeId(2)`:
//!   1. Pre-RPC-33 node accepting RPC 12 (`READ_PARTIAL_RATE`): rejects RPC 33 with
//!      `"unknown peer RPC method"` or `"unknown data-plane RPC"`, then serves real RPC 12 and
//!      `VERIFY_BATCH` (RPC 13) per tablet without retrying RPC 33 within the same query.
//!   2. Pre-window-pushdown node declining newer expressions on RPC 12: rejects RPC 33 with
//!      `"unknown peer RPC method"` / `"unknown data-plane RPC"`, answers
//!      `RateReply::UseRawEvaluator` on RPC 12, then serves real ordinary `READ` (RPC 9) and
//!      `VERIFY_BATCH` (RPC 13).
//!   3. Pre-RPC-12 node rejecting both RPC 33 and RPC 12: rejects RPC 33 with
//!      `"unknown peer RPC method"` and RPC 12 with `"unknown data-plane RPC"`, triggering full
//!      coordinator fallback to ordinary `READ` (RPC 9) and `VERIFY_BATCH` (RPC 13) on every
//!      tablet of both new and old nodes.
//!   4. Negative/fail-closed cases: normal RPC 33 errors, near-miss error strings,
//!      `Decline::Timeout`, malformed `HWNW\x01` frames, dropped or mismatched tablet receipts in
//!      `HWNW\x01`, stale receipt watermarks, normal RPC 12 errors after RPC 33 fallback, ordinary
//!      `READ` failures on a no-data (empty) shard, and `VERIFY_BATCH` failures on a no-data shard.
//! - Final PromQL labels, values, millisecond timestamps, and shard coverage are verified against
//!   both the cluster's all-ordinary-read baseline and an independent pushdown-disabled
//!   [`MemorySource`] + [`Evaluator`] oracle across multi-step range queries with sparse windows,
//!   exact open-left/inclusive-right boundaries, counter resets, stale markers, and empty shards.

use super::*;
use crate::peer_rpc::PeerBody;
use hourwing_tablet_contract::{
    encode_canonical_label_bytes, route_shared_slot, select_shared_macro_subset,
    DEFAULT_MACRO_SEGMENTS, SLOTS_PER_MACRO_SEGMENT,
};
use tokio::net::TcpListener;
use tokio::task::AbortHandle;

mod export_coverage;
mod q9_state_lag;

const HWNW_MAGIC: &[u8] = b"HWNW\x01";

#[derive(Clone, Debug)]
struct RecordedRpc {
    method: u8,
    tablets: Vec<TabletId>,
    read_minimums: Vec<(TabletId, ReadWatermark)>,
    verify_tickets: Vec<(TabletId, ReadWatermark)>,
}

type RpcLog = Arc<Mutex<BTreeMap<u64, Vec<RecordedRpc>>>>;

#[derive(Default)]
struct ReadTraceVisitor(serde_json::Map<String, serde_json::Value>);

impl tracing::field::Visit for ReadTraceVisitor {
    fn record_u64(&mut self, field: &tracing::field::Field, value: u64) {
        self.0.insert(field.name().to_owned(), value.into());
    }

    fn record_i64(&mut self, field: &tracing::field::Field, value: i64) {
        self.0.insert(field.name().to_owned(), value.into());
    }

    fn record_bool(&mut self, field: &tracing::field::Field, value: bool) {
        self.0.insert(field.name().to_owned(), value.into());
    }

    fn record_str(&mut self, field: &tracing::field::Field, value: &str) {
        self.0.insert(field.name().to_owned(), value.into());
    }

    fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
        self.0
            .insert(field.name().to_owned(), format!("{value:?}").into());
    }
}

struct ReadTraceLayer(Arc<Mutex<Vec<serde_json::Value>>>);

impl<S: tracing::Subscriber> tracing_subscriber::Layer<S> for ReadTraceLayer {
    fn on_event(&self, event: &tracing::Event<'_>, _: tracing_subscriber::layer::Context<'_, S>) {
        if event.metadata().target() == READ_TRACE {
            let mut visitor = ReadTraceVisitor::default();
            event.record(&mut visitor);
            self.0.lock().push(serde_json::Value::Object(visitor.0));
        }
    }
}

fn with_read_trace<T>(sink: &Arc<Mutex<Vec<serde_json::Value>>>, run: impl FnOnce() -> T) -> T {
    use tracing_subscriber::layer::SubscriberExt as _;
    let _off = tracing::Dispatch::new(tracing::subscriber::NoSubscriber::new());
    let subscriber = tracing_subscriber::registry()
        .with(
            tracing_subscriber::filter::Targets::new()
                .with_target(READ_TRACE, tracing::Level::DEBUG),
        )
        .with(ReadTraceLayer(Arc::clone(sink)));
    tracing::subscriber::with_default(subscriber, run)
}

#[derive(Clone, Debug)]
enum PeerBehavior {
    /// New-version storage peer forwarding every RPC verbatim to the real engine.
    NewNode,
    /// Return the real durable receipt only after the test has inspected the uncommitted prefix.
    HoldReplicaAck(tokio::sync::mpsc::Sender<tokio::sync::oneshot::Sender<()>>),
    /// Pre-RPC-33 peer returning `error` on RPC 33 and serving real RPC 12 / READ / VERIFY.
    LegacyReject33Accept12 { error: &'static str },
    /// Pre-window-pushdown peer returning `rpc33_error` on RPC 33 and `UseRawEvaluator` on RPC 12,
    /// then serving real ordinary `READ` (RPC 9) and `VERIFY_BATCH` (RPC 13).
    LegacyReject33Decline12 { rpc33_error: &'static str },
    /// Pre-RPC-12 peer returning `rpc33_error` on RPC 33 and `"unknown data-plane RPC"` on RPC 12,
    /// then serving real ordinary `READ` (RPC 9) and `VERIFY_BATCH` (RPC 13).
    LegacyReject33And12 { rpc33_error: &'static str },
    /// Normal remote error on RPC 33 (must fail closed without falling back to RPC 12 or RPC 9).
    FailRpc33(&'static str),
    /// Wire `Decline::Timeout` reply on RPC 33 (must fail with `timeout` and zero fallback).
    TimeoutRpc33,
    /// Truncated `HWNW\x01` binary frame on RPC 33 (must fail closed with zero fallback).
    MalformedRpc33,
    /// Real RPC 33 reply with the last tablet's `(receipt, batch)` stripped from `HWNW\x01`.
    DropLastReceiptInRpc33,
    /// Real RPC 33 reply with the second tablet's receipt `tablet_id` overwritten with `T3`.
    CorruptReceiptTabletInRpc33,
    /// Real RPC 33 reply with the first tablet's receipt `committed_seq` zeroed below `minimum`.
    CorruptReceiptStaleSeqInRpc33,
    /// Rejects RPC 33 as unknown method, then fails RPC 12 with a normal error (must not read raw).
    Reject33ThenFail12(&'static str),
    /// Rejects RPC 33 as unknown method, then returns `RateReply::Timeout` on RPC 12.
    Reject33ThenTimeout12,
    /// Falls back via `33 -> 12 -> 9`, then fails ordinary `READ` only for `fail_tablet`.
    Reject33And12ThenFailReadOnTablet {
        fail_tablet: TabletId,
        error: &'static str,
    },
    /// Falls back via `33 -> 12 -> 9`, then fails `VERIFY_BATCH` if it includes `fail_tablet`.
    Reject33And12ThenFailVerifyOnTablet { fail_tablet: TabletId },
    /// Falls back via `33 -> 12` (accepting RPC 12), then fails `VERIFY_BATCH` for `fail_tablet`.
    Reject33Accept12ThenFailVerifyOnTablet { fail_tablet: TabletId },
    /// Serves real RPC 33 cleanly, then fails `VERIFY_BATCH` if it includes `fail_tablet`.
    NewNodeFailVerifyOnTablet { fail_tablet: TabletId },
    /// Fails ordinary `READ` only for `fail_tablet` (leaves other tablets and RPC methods intact).
    FailReadOnTablet {
        fail_tablet: TabletId,
        error: &'static str,
    },
    /// Signals `entered` as soon as ordinary `READ` for `tablet` arrives, then forwards to the real engine.
    NotifyReadOnTablet {
        tablet: TabletId,
        entered: tokio::sync::mpsc::Sender<()>,
    },
    /// Serves `READ` cleanly, then revokes the real local `PrimaryLease` on `tablet` right before
    /// forwarding `VERIFY_BATCH` to the real engine (`receive_verify_batch`).
    RevokeRealLeaseBeforeVerify { tablet: TabletId, epoch: Epoch },
}

#[derive(Deserialize)]
struct WireNodeWindowPlan {
    tablet: TabletId,
}

#[derive(Deserialize)]
struct WireNodeWindow {
    plan: WireNodeWindowPlan,
    more: Vec<(ScopeGroupId, TabletId, ReadWatermark)>,
}

type TabletWatermarks = Vec<(TabletId, ReadWatermark)>;

fn extract_rpc_metadata(
    method: u8,
    body: &[u8],
) -> (Vec<TabletId>, TabletWatermarks, TabletWatermarks) {
    match method {
        peer_rpc::READ_WINDOW_NODE => {
            let req: WireNodeWindow =
                serde_json::from_slice(body).expect("valid READ_WINDOW_NODE payload");
            let mut out = Vec::with_capacity(1 + req.more.len());
            out.push(req.plan.tablet);
            out.extend(req.more.into_iter().map(|(_, tablet, _)| tablet));
            (out, Vec::new(), Vec::new())
        }
        peer_rpc::READ_PARTIAL_RATE => {
            let req: RateRequest =
                serde_json::from_slice(body).expect("valid READ_PARTIAL_RATE payload");
            (
                vec![req.tablet],
                vec![(req.tablet, req.minimum)],
                Vec::new(),
            )
        }
        peer_rpc::READ => {
            let req: ReadRequest = serde_json::from_slice(body).expect("valid READ payload");
            (
                vec![req.tablet],
                vec![(req.tablet, req.minimum)],
                Vec::new(),
            )
        }
        peer_rpc::READ_BATCH => {
            let req: ReadBatchRequest =
                serde_json::from_slice(body).expect("valid READ_BATCH payload");
            let read_minimums = req.target_minimums();
            let tablets = read_minimums.iter().map(|&(tablet, _)| tablet).collect();
            (tablets, read_minimums, Vec::new())
        }
        peer_rpc::VERIFY_BATCH => {
            let tickets: Vec<ProductReadTicket> =
                serde_json::from_slice(body).expect("valid VERIFY_BATCH payload");
            let tablets = tickets.iter().map(|t| t.ticket.tablet_id).collect();
            let verify_tickets = tickets
                .into_iter()
                .map(|t| (t.ticket.tablet_id, t.ticket.watermark))
                .collect();
            (tablets, Vec::new(), verify_tickets)
        }
        peer_rpc::VERIFY => {
            let ticket: ProductReadTicket =
                serde_json::from_slice(body).expect("valid VERIFY payload");
            (
                vec![ticket.ticket.tablet_id],
                Vec::new(),
                vec![(ticket.ticket.tablet_id, ticket.ticket.watermark)],
            )
        }
        _ => (Vec::new(), Vec::new(), Vec::new()),
    }
}

fn take_hwnw_chunk(buf: &mut &[u8]) -> Vec<u8> {
    let (len_bytes, after_len) = buf.split_at(4);
    let len = u32::from_le_bytes(len_bytes.try_into().unwrap()) as usize;
    let (chunk, after_chunk) = after_len.split_at(len);
    *buf = after_chunk;
    chunk.to_vec()
}

fn parse_hwnw_frame(raw: &[u8]) -> (u8, Vec<(TicketLease, Vec<u8>)>) {
    let rest = raw
        .strip_prefix(HWNW_MAGIC)
        .expect("real RPC 33 reply must start with HWNW\\x01");
    let (&merged, mut rest) = rest.split_first().expect("missing HWNW merged byte");
    let mut entries = Vec::new();
    while !rest.is_empty() {
        let lease_bytes = take_hwnw_chunk(&mut rest);
        let lease: TicketLease =
            serde_json::from_slice(&lease_bytes).expect("valid TicketLease in HWNW");
        let batch = take_hwnw_chunk(&mut rest);
        entries.push((lease, batch));
    }
    (merged, entries)
}

fn encode_hwnw_frame(merged: u8, entries: &[(TicketLease, Vec<u8>)]) -> Vec<u8> {
    let mut out = Vec::from(HWNW_MAGIC);
    out.push(merged);
    for (lease, batch) in entries {
        let lease_bytes = serde_json::to_vec(lease).expect("encode TicketLease");
        out.extend_from_slice(&(lease_bytes.len() as u32).to_le_bytes());
        out.extend_from_slice(&lease_bytes);
        out.extend_from_slice(&(batch.len() as u32).to_le_bytes());
        out.extend_from_slice(batch);
    }
    out
}

fn build_four_tablet_specs() -> (Vec<InitialTabletSpec>, Vec<u16>) {
    let subset = select_shared_macro_subset(
        ScopeId::DEFAULT,
        DEFAULT_MACRO_SEGMENTS,
        hourwing_router::DEFAULT_SHARED_SHUFFLE_K,
    )
    .expect("shared macro subset");
    assert_eq!(subset.len(), 4);
    let cut1 = subset[1] * SLOTS_PER_MACRO_SEGMENT;
    let cut2 = subset[2] * SLOTS_PER_MACRO_SEGMENT;
    let cut3 = subset[3] * SLOTS_PER_MACRO_SEGMENT;
    let ranges = [
        SlotRange::new(0, cut1 - 1).expect("tablet 1 range"),
        SlotRange::new(cut1, cut2 - 1).expect("tablet 2 range"),
        SlotRange::new(cut2, cut3 - 1).expect("tablet 3 range"),
        SlotRange::new(cut3, SLOTS_PER_GROUP - 1).expect("tablet 4 range"),
    ];
    let owners = [
        (NodeId(1), Some(NodeId(2))),
        (NodeId(1), Some(NodeId(2))),
        (NodeId(2), Some(NodeId(1))),
        (NodeId(2), Some(NodeId(1))),
    ];
    let specs = ranges
        .into_iter()
        .zip(owners)
        .enumerate()
        .map(
            |(idx, (slot_range, (primary, secondary)))| InitialTabletSpec {
                scope_group: ScopeGroupId::SHARED,
                tablet_id: TabletId(idx as u64 + 1),
                slot_range,
                epoch: Epoch(1),
                primary,
                secondary,
            },
        )
        .collect();
    (specs, subset)
}

fn route_labels_to_tablet(
    specs: &[InitialTabletSpec],
    subset: &[u16],
    labels: &[(&str, &str)],
) -> TabletId {
    let mut canonical: Vec<CanonicalLabel> = labels
        .iter()
        .map(|&(k, v)| CanonicalLabel::new(k, v).expect("canonical label"))
        .collect();
    canonical.sort_by(|a, b| a.name.cmp(&b.name));
    let packed = encode_canonical_label_bytes(&canonical);
    let slot = route_shared_slot(ScopeId::DEFAULT, &packed, subset, SLOTS_PER_MACRO_SEGMENT)
        .expect("route_shared_slot");
    specs
        .iter()
        .find(|spec| spec.slot_range.contains(slot))
        .expect("tablet covering routed slot")
        .tablet_id
}

fn find_pod_for_tablet(
    specs: &[InitialTabletSpec],
    subset: &[u16],
    target_tablet: TabletId,
    fixed_labels: &[(&str, &str)],
    pod_prefix: &str,
    used_pods: &mut BTreeSet<String>,
) -> String {
    for idx in 0u32..4096 {
        let pod = format!("{pod_prefix}-{idx}");
        if used_pods.contains(&pod) {
            continue;
        }
        let mut labels = fixed_labels.to_vec();
        labels.push(("pod", pod.as_str()));
        if route_labels_to_tablet(specs, subset, &labels) == target_tablet {
            used_pods.insert(pod.clone());
            return pod;
        }
    }
    panic!("no pod routed to {target_tablet:?} for {fixed_labels:?}");
}

fn make_product_runtime(
    cluster_name: &str,
    rpc: PeerRpc,
    generation: &str,
    config: &ClusterRuntimeConfig,
) -> ProductRuntime {
    let cardinality =
        cardinality::PrimaryCardinality::new(config.quota_limits, Default::default(), None);
    ProductRuntime {
        cluster_name: cluster_name.to_owned(),
        rpc,
        generation: generation.to_owned(),
        writes: Default::default(),
        fanout: Default::default(),
        scheduler: StorageScheduler::new(config.memory.read_slots()),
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
    }
}

struct DatasetBuilder<'a> {
    specs: &'a [InitialTabletSpec],
    subset: &'a [u16],
    used_pods: BTreeSet<String>,
    raw_write: Vec<u8>,
    oracle: MemorySource,
    counts_by_metric_tablet: BTreeMap<(String, TabletId), usize>,
}

impl<'a> DatasetBuilder<'a> {
    fn new(specs: &'a [InitialTabletSpec], subset: &'a [u16]) -> Self {
        Self {
            specs,
            subset,
            used_pods: BTreeSet::new(),
            raw_write: Vec::new(),
            oracle: MemorySource::default(),
            counts_by_metric_tablet: BTreeMap::new(),
        }
    }

    fn add_series_on_tablet(
        &mut self,
        tablet: TabletId,
        metric: &str,
        extra_labels: &[(&str, &str)],
        pod_prefix: &str,
        points: &[(i64, f64)],
    ) {
        let mut fixed = Vec::with_capacity(1 + extra_labels.len());
        fixed.push(("__name__", metric));
        fixed.extend_from_slice(extra_labels);
        let pod = find_pod_for_tablet(
            self.specs,
            self.subset,
            tablet,
            &fixed,
            pod_prefix,
            &mut self.used_pods,
        );
        let mut all_labels: Vec<(&str, &str)> = fixed;
        all_labels.push(("pod", pod.as_str()));
        all_labels.sort_by(|a, b| a.0.cmp(b.0));

        let remote_samples: Vec<RemoteSample> = points
            .iter()
            .map(|&(timestamp, value)| RemoteSample { timestamp, value })
            .collect();
        encode_series(&mut self.raw_write, &all_labels, &remote_samples);

        self.oracle.series.push(PromSeries {
            labels: all_labels
                .iter()
                .map(|&(k, v)| (k.to_owned(), v.to_owned()))
                .collect(),
            samples: points
                .iter()
                .map(|&(timestamp, value)| PromSample {
                    timestamp,
                    start_timestamp: 0,
                    value: SampleValue::Float(value),
                })
                .collect(),
        });
        *self
            .counts_by_metric_tablet
            .entry((metric.to_owned(), tablet))
            .or_default() += 1;
    }
}

struct MixedWindowCluster {
    _temp: tempfile::TempDir,
    specs: Vec<InitialTabletSpec>,
    subset: Vec<u16>,
    peers: Arc<BTreeMap<u64, SocketAddr>>,
    control: Arc<LocalControlPlane>,
    clock: Arc<SystemMonoClock>,
    node1: Arc<ClusterRuntime>,
    node2: Arc<ClusterRuntime>,
    node1_behavior: Arc<RwLock<PeerBehavior>>,
    node2_behavior: Arc<RwLock<PeerBehavior>>,
    log: RpcLog,
    read_trace: Arc<Mutex<Vec<serde_json::Value>>>,
    tasks: Vec<AbortHandle>,
}

impl Drop for MixedWindowCluster {
    fn drop(&mut self) {
        for task in &self.tasks {
            task.abort();
        }
        let _ = self.node1.close();
        let _ = self.node2.close();
    }
}

impl MixedWindowCluster {
    async fn start() -> Self {
        let temp = tempfile::tempdir().expect("tempdir");
        let (specs, subset) = build_four_tablet_specs();
        let listener1 = TcpListener::bind("127.0.0.1:0").await.expect("bind node 1");
        let listener2 = TcpListener::bind("127.0.0.1:0").await.expect("bind node 2");
        let peers = Arc::new(BTreeMap::from([
            (1u64, listener1.local_addr().unwrap()),
            (2u64, listener2.local_addr().unwrap()),
        ]));
        let clock = Arc::new(SystemMonoClock::new());
        let control = Arc::new(
            LocalControlPlane::new(
                &[NodeId(1), NodeId(2)],
                &specs,
                &[],
                LeaseTimingConfig::default(),
            )
            .expect("local control plane"),
        );

        let open_storage = |node_id: u64, subdir: &str| {
            let mut cfg = ClusterRuntimeConfig::new(temp.path().join(subdir));
            cfg.node_count = 2;
            cfg.tablet_count = 4;
            let rpc = PeerRpc::for_test(node_id, Arc::clone(&peers));
            let product =
                make_product_runtime("window-compat", rpc, &format!("gen-{node_id}"), &cfg);
            ClusterRuntime::open_product(
                cfg,
                NodeRole::All,
                Arc::clone(&control) as Arc<dyn ControlPlaneService>,
                Arc::clone(&clock),
                product,
                &specs,
                false,
            )
            .expect("open storage node")
        };

        let node1 = open_storage(1, "n1");
        let node2 = open_storage(2, "n2");
        let node1_behavior = Arc::new(RwLock::new(PeerBehavior::NewNode));
        let node2_behavior = Arc::new(RwLock::new(PeerBehavior::NewNode));
        let log: RpcLog = Arc::new(Mutex::new(BTreeMap::new()));
        let read_trace: Arc<Mutex<Vec<serde_json::Value>>> = Arc::new(Mutex::new(Vec::new()));

        let spawn_server = |node_id: u64,
                            listener: TcpListener,
                            runtime: Arc<ClusterRuntime>,
                            behavior: Arc<RwLock<PeerBehavior>>| {
            let server_rpc = PeerRpc::for_test(node_id, Arc::clone(&peers));
            let node_log = Arc::clone(&log);
            let node_trace = Arc::clone(&read_trace);
            tokio::spawn(server_rpc.serve(
                listener,
                move |peer: u64, method: u8, body: PeerBody| {
                    let runtime = Arc::clone(&runtime);
                    let behavior = Arc::clone(&behavior);
                    let node_log = Arc::clone(&node_log);
                    let node_trace = Arc::clone(&node_trace);
                    async move {
                        let (tablets, read_minimums, verify_tickets) =
                            extract_rpc_metadata(method, &body);
                        node_log
                            .lock()
                            .entry(node_id)
                            .or_default()
                            .push(RecordedRpc {
                                method,
                                tablets: tablets.clone(),
                                read_minimums,
                                verify_tickets,
                            });

                        if method == peer_rpc::PRIMARY_WRITE {
                            return runtime.receive_primary_rpc(body).await;
                        }

                        let mode = behavior.read().clone();
                        match (method, mode) {
                            (
                                peer_rpc::READ_WINDOW_NODE | peer_rpc::READ_BATCH,
                                PeerBehavior::LegacyReject33Accept12 { error }
                                | PeerBehavior::LegacyReject33Decline12 { rpc33_error: error }
                                | PeerBehavior::LegacyReject33And12 { rpc33_error: error },
                            ) => Err(error.to_owned()),
                            (
                                peer_rpc::READ_WINDOW_NODE | peer_rpc::READ_BATCH,
                                PeerBehavior::Reject33Accept12ThenFailVerifyOnTablet { .. }
                                | PeerBehavior::Reject33And12ThenFailReadOnTablet { .. }
                                | PeerBehavior::Reject33And12ThenFailVerifyOnTablet { .. }
                                | PeerBehavior::Reject33ThenFail12(_)
                                | PeerBehavior::Reject33ThenTimeout12,
                            ) => Err("unknown peer RPC method".to_owned()),
                            (peer_rpc::READ_WINDOW_NODE, PeerBehavior::FailRpc33(msg)) => {
                                Err(msg.to_owned())
                            }
                            (peer_rpc::READ_WINDOW_NODE, PeerBehavior::TimeoutRpc33) => {
                                peer_rpc::reply(Ok("Timeout")).map_err(|e| e.to_string())
                            }
                            (peer_rpc::READ_WINDOW_NODE, PeerBehavior::MalformedRpc33) => {
                                // Valid magic + merged=0 followed by a truncated 4-byte length.
                                Ok(b"HWNW\x01\x00\x10\x00\x00\x00".to_vec())
                            }
                            (peer_rpc::READ_WINDOW_NODE, PeerBehavior::DropLastReceiptInRpc33) => {
                                let cancel = body.cancel();
                                let raw = tokio::task::spawn_blocking(move || {
                                    runtime
                                        .product_rpc_response_with_cancel(
                                            peer,
                                            method,
                                            &body,
                                            cancel.as_deref(),
                                        )
                                        .map(|b| b.to_vec())
                                })
                                .await
                                .map_err(|e| format!("rpc join: {e}"))??;
                                let (_, mut entries) = parse_hwnw_frame(&raw);
                                assert!(
                                    entries.len() >= 2,
                                    "expected batched multi-tablet HWNW reply"
                                );
                                entries.pop();
                                Ok(encode_hwnw_frame(0, &entries))
                            }
                            (
                                peer_rpc::READ_WINDOW_NODE,
                                PeerBehavior::CorruptReceiptTabletInRpc33,
                            ) => {
                                let cancel = body.cancel();
                                let raw = tokio::task::spawn_blocking(move || {
                                    runtime
                                        .product_rpc_response_with_cancel(
                                            peer,
                                            method,
                                            &body,
                                            cancel.as_deref(),
                                        )
                                        .map(|b| b.to_vec())
                                })
                                .await
                                .map_err(|e| format!("rpc join: {e}"))??;
                                let (merged, mut entries) = parse_hwnw_frame(&raw);
                                assert!(
                                    entries.len() >= 2,
                                    "expected batched multi-tablet HWNW reply"
                                );
                                let first_tid = entries[0].0.ticket.ticket.tablet_id;
                                entries[1].0.ticket.ticket.tablet_id = first_tid;
                                Ok(encode_hwnw_frame(merged, &entries))
                            }
                            (
                                peer_rpc::READ_WINDOW_NODE,
                                PeerBehavior::CorruptReceiptStaleSeqInRpc33,
                            ) => {
                                let cancel = body.cancel();
                                let raw = tokio::task::spawn_blocking(move || {
                                    runtime
                                        .product_rpc_response_with_cancel(
                                            peer,
                                            method,
                                            &body,
                                            cancel.as_deref(),
                                        )
                                        .map(|b| b.to_vec())
                                })
                                .await
                                .map_err(|e| format!("rpc join: {e}"))??;
                                let (merged, mut entries) = parse_hwnw_frame(&raw);
                                assert!(
                                    entries[0].0.ticket.ticket.watermark.committed_seq
                                        > TabletSeq::ZERO,
                                    "expected non-zero committed_seq on populated tablet"
                                );
                                entries[0].0.ticket.ticket.watermark.committed_seq =
                                    TabletSeq::ZERO;
                                Ok(encode_hwnw_frame(merged, &entries))
                            }
                            (
                                peer_rpc::READ_PARTIAL_RATE,
                                PeerBehavior::LegacyReject33Decline12 { .. },
                            ) => peer_rpc::reply(Ok(RateReply::UseRawEvaluator))
                                .map_err(|e| e.to_string()),
                            (
                                peer_rpc::READ_PARTIAL_RATE,
                                PeerBehavior::LegacyReject33And12 { .. }
                                | PeerBehavior::Reject33And12ThenFailReadOnTablet { .. }
                                | PeerBehavior::Reject33And12ThenFailVerifyOnTablet { .. },
                            ) => Err("unknown data-plane RPC".to_owned()),
                            (
                                peer_rpc::READ_PARTIAL_RATE,
                                PeerBehavior::Reject33ThenFail12(msg),
                            ) => Err(msg.to_owned()),
                            (peer_rpc::READ_PARTIAL_RATE, PeerBehavior::Reject33ThenTimeout12) => {
                                peer_rpc::reply(Ok(RateReply::Timeout)).map_err(|e| e.to_string())
                            }
                            (
                                peer_rpc::READ | peer_rpc::READ_BATCH,
                                PeerBehavior::Reject33And12ThenFailReadOnTablet {
                                    fail_tablet,
                                    error,
                                }
                                | PeerBehavior::FailReadOnTablet { fail_tablet, error },
                            ) if tablets.contains(&fail_tablet) => Err(error.to_owned()),
                            (
                                peer_rpc::VERIFY_BATCH,
                                PeerBehavior::Reject33And12ThenFailVerifyOnTablet { fail_tablet }
                                | PeerBehavior::Reject33Accept12ThenFailVerifyOnTablet {
                                    fail_tablet,
                                }
                                | PeerBehavior::NewNodeFailVerifyOnTablet { fail_tablet },
                            ) if tablets.contains(&fail_tablet) => {
                                Err("primary lease expired on shard".to_owned())
                            }
                            (_, mode) => {
                                if let (
                                    peer_rpc::READ | peer_rpc::READ_BATCH,
                                    PeerBehavior::NotifyReadOnTablet { tablet, entered },
                                ) = (method, &mode)
                                {
                                    if tablets.contains(tablet) {
                                        let _ = entered.send(()).await;
                                    }
                                }
                                if let (
                                    peer_rpc::VERIFY_BATCH,
                                    PeerBehavior::RevokeRealLeaseBeforeVerify { tablet, epoch },
                                ) = (method, &mode)
                                {
                                    if tablets.contains(tablet) {
                                        let (_, node) = runtime.product_node().unwrap();
                                        node.leases
                                            .write()
                                            .get_mut(tablet)
                                            .expect("primary lease for tablet")
                                            .revoke(*epoch);
                                    }
                                }
                                let cancel = body.cancel();
                                let reply = tokio::task::spawn_blocking(move || {
                                    with_read_trace(&node_trace, || {
                                        runtime
                                            .product_rpc_response_with_cancel(
                                                peer,
                                                method,
                                                &body,
                                                cancel.as_deref(),
                                            )
                                            .map(|b| b.to_vec())
                                    })
                                })
                                .await
                                .map_err(|e| format!("rpc join: {e}"))??;
                                if let (peer_rpc::REPLICATE, PeerBehavior::HoldReplicaAck(held)) =
                                    (method, mode)
                                {
                                    let (release, resume) = tokio::sync::oneshot::channel();
                                    held.send(release).await.map_err(|e| e.to_string())?;
                                    resume.await.map_err(|e| e.to_string())?;
                                }
                                Ok(reply)
                            }
                        }
                    }
                },
            ))
            .abort_handle()
        };

        let task1 = spawn_server(
            1,
            listener1,
            Arc::clone(&node1),
            Arc::clone(&node1_behavior),
        );
        let task2 = spawn_server(
            2,
            listener2,
            Arc::clone(&node2),
            Arc::clone(&node2_behavior),
        );

        let cluster = Self {
            _temp: temp,
            specs,
            subset,
            peers,
            control,
            clock,
            node1,
            node2,
            node1_behavior,
            node2_behavior,
            log,
            read_trace,
            tasks: vec![task1, task2],
        };
        cluster.heartbeat().await;
        cluster
    }

    fn open_fresh_gateway(&self) -> Arc<ClusterRuntime> {
        self.open_gateway_with_control_plane(
            Arc::clone(&self.control) as Arc<dyn ControlPlaneService>
        )
    }

    fn open_gateway_with_control_plane(
        &self,
        control_plane: Arc<dyn ControlPlaneService>,
    ) -> Arc<ClusterRuntime> {
        let mut cfg = ClusterRuntimeConfig::new(PathBuf::new());
        cfg.node_count = 2;
        cfg.tablet_count = 4;
        cfg.auth_policy = AuthPolicy::relaxed();
        let rpc = PeerRpc::for_test(peer_rpc::GATEWAY_SENDER_ID, Arc::clone(&self.peers));
        let product = make_product_runtime("window-compat", rpc, "gw-window-compat", &cfg);
        ClusterRuntime::open_gateway(
            cfg,
            control_plane,
            Arc::clone(&self.clock),
            product,
            &self.specs,
        )
        .expect("open stateless gateway")
    }

    fn clear_read_trace(&self) {
        self.read_trace.lock().clear();
    }

    fn take_read_trace(&self) -> Vec<serde_json::Value> {
        std::mem::take(&mut *self.read_trace.lock())
    }

    async fn heartbeat(&self) {
        let n1 = Arc::clone(&self.node1);
        let n2 = Arc::clone(&self.node2);
        tokio::task::spawn_blocking(move || {
            n1.product_heartbeat();
            n2.product_heartbeat();
        })
        .await
        .expect("join heartbeat");
    }

    fn set_behaviors(&self, node1: PeerBehavior, node2: PeerBehavior) {
        *self.node1_behavior.write() = node1;
        *self.node2_behavior.write() = node2;
    }

    fn clear_log(&self) {
        self.log.lock().clear();
    }

    fn recorded(&self, node_id: u64) -> Vec<RecordedRpc> {
        self.log.lock().get(&node_id).cloned().unwrap_or_default()
    }

    fn methods_for(&self, node_id: u64) -> Vec<u8> {
        self.recorded(node_id)
            .into_iter()
            .map(|r| r.method)
            .collect()
    }

    fn tablets_for_method(&self, node_id: u64, method: u8) -> BTreeSet<TabletId> {
        self.recorded(node_id)
            .into_iter()
            .filter(|r| r.method == method)
            .flat_map(|r| r.tablets)
            .collect()
    }

    fn method_count(&self, node_id: u64, method: u8) -> usize {
        self.recorded(node_id)
            .into_iter()
            .filter(|r| r.method == method)
            .count()
    }

    fn ordinary_read_tablets(&self, node_id: u64) -> BTreeSet<TabletId> {
        self.recorded(node_id)
            .into_iter()
            .filter(|r| r.method == peer_rpc::READ || r.method == peer_rpc::READ_BATCH)
            .flat_map(|r| r.tablets)
            .collect()
    }

    fn ordinary_read_count(&self, node_id: u64) -> usize {
        self.method_count(node_id, peer_rpc::READ)
            + self.method_count(node_id, peer_rpc::READ_BATCH)
    }

    fn ordinary_read_minimums(&self, node_id: u64, tablet: TabletId) -> Vec<ReadWatermark> {
        self.recorded(node_id)
            .into_iter()
            .filter(|r| r.method == peer_rpc::READ || r.method == peer_rpc::READ_BATCH)
            .flat_map(|r| r.read_minimums)
            .filter_map(|(tid, wm)| (tid == tablet).then_some(wm))
            .collect()
    }

    async fn ingest(&self, raw_write: Vec<u8>) {
        let gw = self.open_fresh_gateway();
        let compressed = snappy_compress(&raw_write);
        tokio::task::spawn_blocking(move || {
            gw.ingest_remote_write(
                "/api/v1/write",
                &[],
                WriteProtocol::V1,
                &compressed,
                &raw_write,
            )
            .expect("ingest remote write");
            let _ = gw.close();
        })
        .await
        .expect("join ingest");
        self.heartbeat().await;
    }

    fn tablet_metric_series_count(&self, node_id: NodeId, tablet: TabletId, metric: &str) -> usize {
        let runtime = match node_id {
            NodeId(1) => &self.node1,
            NodeId(2) => &self.node2,
            other => panic!("unexpected storage node {other:?}"),
        };
        let (_, node) = runtime.product_node().expect("storage node");
        let pool = node.pool.read();
        let fence = pool.tablet_fence_state(tablet).expect("tablet fence");
        let view = pool
            .open_read_view(
                tablet,
                ScopeId::DEFAULT,
                ReadWatermark::new(fence.installed_epoch, fence.committed_seq),
            )
            .expect("open_read_view");
        view.visible_series()
            .into_iter()
            .filter(|def| {
                def.canonical_labels
                    .iter()
                    .any(|l| l.name == "__name__" && l.value == metric)
            })
            .count()
    }

    async fn query_instant_on(
        runtime: Arc<ClusterRuntime>,
        expr: &str,
        eval_ts_ms: i64,
    ) -> Result<serde_json::Value, ClusterHttpError> {
        let expr = expr.to_owned();
        let time_param = format_seconds_param(eval_ts_ms);
        tokio::task::spawn_blocking(move || {
            let now = Instant::now();
            let (bytes, _) = runtime.execute_promql(
                "/api/v1/query",
                &[],
                &[("query".into(), expr), ("time".into(), time_param)],
                false,
                false,
                now,
                now + Duration::from_secs(5),
            )?;
            Ok(serde_json::from_slice(&bytes).expect("valid PromQL instant JSON"))
        })
        .await
        .expect("join instant query")
    }

    async fn query_range_on(
        runtime: Arc<ClusterRuntime>,
        expr: &str,
        start_ms: i64,
        end_ms: i64,
        step_ms: i64,
    ) -> Result<serde_json::Value, ClusterHttpError> {
        let expr = expr.to_owned();
        let start_param = format_seconds_param(start_ms);
        let end_param = format_seconds_param(end_ms);
        let step_param = format_seconds_param(step_ms);
        tokio::task::spawn_blocking(move || {
            let now = Instant::now();
            let (bytes, _) = runtime.execute_promql(
                "/api/v1/query_range",
                &[],
                &[
                    ("query".into(), expr),
                    ("start".into(), start_param),
                    ("end".into(), end_param),
                    ("step".into(), step_param),
                ],
                true,
                false,
                now,
                now + Duration::from_secs(5),
            )?;
            Ok(serde_json::from_slice(&bytes).expect("valid PromQL range JSON"))
        })
        .await
        .expect("join range query")
    }

    fn assert_zero_query_memory(&self) {
        assert_eq!(self.node1.query_memory.used(), 0, "node1 query_memory leak");
        assert_eq!(self.node2.query_memory.used(), 0, "node2 query_memory leak");
    }
}

fn format_seconds_param(ms: i64) -> String {
    if ms % 1000 == 0 {
        (ms / 1000).to_string()
    } else {
        format!("{}.{:03}", ms / 1000, (ms % 1000).abs())
    }
}

fn parse_prom_float(raw: &str) -> f64 {
    match raw {
        "NaN" => f64::NAN,
        "+Inf" | "Inf" => f64::INFINITY,
        "-Inf" => f64::NEG_INFINITY,
        other => other.parse::<f64>().expect("valid PromQL float string"),
    }
}

fn parse_metric_labels(
    obj: &serde_json::Map<String, serde_json::Value>,
) -> BTreeMap<String, String> {
    obj.iter()
        .map(|(k, v)| {
            (
                k.clone(),
                v.as_str().expect("metric label value string").to_owned(),
            )
        })
        .collect()
}

fn labels_to_map(labels: &hourwing_promql::Labels) -> BTreeMap<String, String> {
    labels
        .into_iter()
        .map(|(k, v)| {
            (
                String::from_utf8_lossy(k.as_bytes()).into_owned(),
                v.clone(),
            )
        })
        .collect()
}

fn assert_float_close(got: f64, expected: f64, exact_bits: bool, ctx: &str) {
    if expected.is_nan() {
        assert!(got.is_nan(), "{ctx}: expected NaN, got {got}");
    } else if exact_bits {
        assert_eq!(
            got.to_bits(),
            expected.to_bits(),
            "{ctx}: bit mismatch got={got} expected={expected}"
        );
    } else if expected.is_infinite() {
        assert_eq!(got, expected, "{ctx}: infinity mismatch");
    } else {
        let tol = 1e-12 * expected.abs().max(1.0);
        assert!(
            (got - expected).abs() <= tol,
            "{ctx}: value mismatch got={got} expected={expected} (tol={tol})"
        );
    }
}

fn assert_prom_vector_matches_oracle(
    oracle: &MemorySource,
    expr: &str,
    eval_ts_ms: i64,
    got: &serde_json::Value,
    exact_bits: bool,
    context: &str,
) {
    assert_eq!(got["status"], "success", "{context}: status");
    assert_eq!(got["data"]["resultType"], "vector", "{context}: resultType");
    assert!(
        got.get("warnings").is_none(),
        "{context}: unexpected warnings"
    );
    assert!(got.get("infos").is_none(), "{context}: unexpected infos");

    let parsed = parser::parse_query(expr).expect("parse oracle instant expr");
    let mut ev = Evaluator::new(oracle).with_query_positions(&parsed);
    let expected = ev
        .instant(parsed.expr(), eval_ts_ms)
        .expect("oracle instant eval");
    let Value::Vector(exp_rows) = expected else {
        panic!("{context}: expected oracle Vector");
    };
    let mut exp_map: BTreeMap<BTreeMap<String, String>, f64> = BTreeMap::new();
    for row in exp_rows {
        let SampleValue::Float(fv) = row.value else {
            panic!("{context}: expected float instant sample");
        };
        assert!(
            exp_map.insert(labels_to_map(&row.labels), fv).is_none(),
            "{context}: duplicate oracle label set"
        );
    }

    let arr = got["data"]["result"]
        .as_array()
        .expect("vector result array");
    assert_eq!(
        arr.len(),
        exp_map.len(),
        "{context}: vector series count mismatch: got={arr:?} expected={exp_map:?}"
    );
    let mut got_map: BTreeMap<BTreeMap<String, String>, (i64, f64)> = BTreeMap::new();
    for item in arr {
        let labels = parse_metric_labels(item["metric"].as_object().expect("metric object"));
        let ts_ms = (item["value"][0].as_f64().expect("ts f64") * 1000.0).round() as i64;
        let val = parse_prom_float(item["value"][1].as_str().expect("val string"));
        assert!(
            got_map.insert(labels, (ts_ms, val)).is_none(),
            "{context}: duplicate result label set"
        );
    }

    assert_eq!(
        got_map.keys().collect::<Vec<_>>(),
        exp_map.keys().collect::<Vec<_>>(),
        "{context}: vector label sets differ"
    );
    for (labels, exp_v) in exp_map {
        let (got_ts, got_v) = got_map[&labels];
        assert_eq!(
            got_ts, eval_ts_ms,
            "{context}: instant timestamp mismatch for {labels:?}"
        );
        assert_float_close(
            got_v,
            exp_v,
            exact_bits,
            &format!("{context} instant labels={labels:?}"),
        );
    }
}

#[derive(Clone, Copy)]
struct RangeWindow {
    start_ms: i64,
    end_ms: i64,
    step_ms: i64,
}

fn assert_prom_matrix_matches_oracle(
    oracle: &MemorySource,
    expr: &str,
    window: RangeWindow,
    got: &serde_json::Value,
    exact_bits: bool,
    context: &str,
) {
    assert_eq!(got["status"], "success", "{context}: status");
    assert_eq!(got["data"]["resultType"], "matrix", "{context}: resultType");
    assert!(
        got.get("warnings").is_none(),
        "{context}: unexpected warnings"
    );
    assert!(got.get("infos").is_none(), "{context}: unexpected infos");

    let parsed = parser::parse_query(expr).expect("parse oracle range expr");
    let mut ev = Evaluator::new(oracle).with_query_positions(&parsed);
    let timing = QueryRange::from_nanos(
        i128::from(window.start_ms) * 1_000_000,
        i128::from(window.end_ms) * 1_000_000,
        i128::from(window.step_ms) * 1_000_000,
    )
    .expect("oracle QueryRange");
    let expected = ev
        .range_with_timing(parsed.expr(), timing)
        .expect("oracle range eval");
    let Value::Matrix(exp_series) = expected else {
        panic!("{context}: expected oracle Matrix");
    };

    let mut exp_map: BTreeMap<BTreeMap<String, String>, Vec<(i64, f64)>> = BTreeMap::new();
    for series in exp_series {
        let pts: Vec<(i64, f64)> = series
            .samples
            .into_iter()
            .map(|s| {
                let SampleValue::Float(fv) = s.value else {
                    panic!("{context}: expected float matrix sample");
                };
                (s.timestamp, fv)
            })
            .collect();
        assert!(
            exp_map.insert(labels_to_map(&series.labels), pts).is_none(),
            "{context}: duplicate oracle matrix label set"
        );
    }

    let arr = got["data"]["result"]
        .as_array()
        .expect("matrix result array");
    assert_eq!(
        arr.len(),
        exp_map.len(),
        "{context}: matrix series count mismatch: got={arr:?} expected={exp_map:?}"
    );
    let mut got_map: BTreeMap<BTreeMap<String, String>, Vec<(i64, f64)>> = BTreeMap::new();
    for item in arr {
        let labels = parse_metric_labels(item["metric"].as_object().expect("metric object"));
        let pts: Vec<(i64, f64)> = item["values"]
            .as_array()
            .expect("values array")
            .iter()
            .map(|pair| {
                let ts_ms = (pair[0].as_f64().expect("ts f64") * 1000.0).round() as i64;
                let val = parse_prom_float(pair[1].as_str().expect("val str"));
                (ts_ms, val)
            })
            .collect();
        assert!(
            got_map.insert(labels, pts).is_none(),
            "{context}: duplicate result matrix label set"
        );
    }

    assert_eq!(
        got_map.keys().collect::<Vec<_>>(),
        exp_map.keys().collect::<Vec<_>>(),
        "{context}: matrix label sets differ"
    );
    for (labels, exp_pts) in exp_map {
        let got_pts = &got_map[&labels];
        assert_eq!(
            got_pts.len(),
            exp_pts.len(),
            "{context}: matrix step count mismatch for {labels:?}: got={got_pts:?} expected={exp_pts:?}"
        );
        for (&(got_ts, got_v), &(exp_ts, exp_v)) in got_pts.iter().zip(&exp_pts) {
            assert_eq!(
                got_ts, exp_ts,
                "{context}: matrix timestamp mismatch for {labels:?}"
            );
            assert_float_close(
                got_v,
                exp_v,
                exact_bits,
                &format!("{context} matrix labels={labels:?} ts={exp_ts}"),
            );
        }
    }
}

/// Builds a multi-tablet dataset covering `T1, T2` (primary on New Node 1) and `T3` (primary on
/// Old Node 2), deliberately leaving `T4` (primary on Old Node 2) with zero matching series for
/// every queried metric (unless `populate_t4` is true).
///
/// Time grid for range queries: `start = 600_000 ms (600s)`, `end = 840_000 ms (840s)`,
/// `step = 60_000 ms (60s)` -> 5 steps (`600s, 660s, 720s, 780s, 840s`):
/// - Sparse windows: `service="alpha"` has a complete gap around step `720s` (vanishes and
///   reappears at `780s`); `service="gamma"` appears only at the right boundary `840s`.
/// - Exact boundaries: decoy points at `eval_ts - 120_000` (open-left excluded for `[2m]`),
///   points at exact `eval_ts` (inclusive-right included), and `eval_ts + 1` (deferred to next
///   step).
/// - Counter reset (`240 -> 60`) and `STALE_NAN` sample markers.
fn build_sparse_boundary_dataset(
    specs: &[InitialTabletSpec],
    subset: &[u16],
    populate_t4: bool,
) -> (Vec<u8>, MemorySource, BTreeMap<(String, TabletId), usize>) {
    let stale = f64::from_bits(hourwing_promql::STALE_NAN);
    let mut b = DatasetBuilder::new(specs, subset);

    // 1. Counter metric `http_requests_total`:
    // - T1 (New Node 1): service="alpha", zone="east" — active around 600s & 660s, sparse gap at 720s
    //   (no samples in (600s, 720s]), plus a decoy at exact open-left boundary 480_000 for 600s [2m].
    b.add_series_on_tablet(
        TabletId(1),
        "http_requests_total",
        &[("service", "alpha"), ("zone", "east")],
        "req-t1-a",
        &[
            (480_000, 10.0), // exact left boundary for t=600s [2m] (excluded), included for [5m]
            (510_000, 40.0),
            (540_000, 100.0),
            (570_000, 160.0),
            (600_000, 220.0), // exact right boundary for t=600s
        ],
    );
    // - T2 (New Node 1): service="beta", zone="west" — spans 600s..840s with a counter reset at 750s.
    b.add_series_on_tablet(
        TabletId(2),
        "http_requests_total",
        &[("service", "beta"), ("zone", "west")],
        "req-t2-b",
        &[
            (540_000, 60.0),
            (600_000, 120.0),
            (660_000, 180.0),
            (720_000, 240.0),
            (750_000, 60.0), // counter reset inside 780s/840s windows
            (780_000, 120.0),
            (840_000, 180.0),
        ],
    );
    // - T3 (Old Node 2): service="alpha", zone="east" — joins T1 at 660s, vanishes at 720s,
    //   reappears at 780s & 840s (exact +1ms boundary test at 720_001ms!).
    b.add_series_on_tablet(
        TabletId(3),
        "http_requests_total",
        &[("service", "alpha"), ("zone", "east")],
        "req-t3-a",
        &[
            (600_001, 20.0), // strictly after 600s (excluded at 600s, included at 660s!)
            (660_000, 80.0),
            (720_001, 140.0), // strictly after 720s (excluded at 720s -> sparse gap!, included at 780s!)
            (780_000, 200.0),
            (840_000, 260.0),
        ],
    );
    // - T3 (Old Node 2): service="beta", zone="east" — distinct zone joining same service="beta".
    b.add_series_on_tablet(
        TabletId(3),
        "http_requests_total",
        &[("service", "beta"), ("zone", "east")],
        "req-t3-b",
        &[
            (600_000, 30.0),
            (660_000, 90.0),
            (720_000, 150.0),
            (780_000, 210.0),
            (840_000, 270.0),
        ],
    );
    if populate_t4 {
        b.add_series_on_tablet(
            TabletId(4),
            "http_requests_total",
            &[("service", "alpha"), ("zone", "west")],
            "req-t4-a",
            &[
                (540_000, 50.0),
                (600_000, 110.0),
                (660_000, 170.0),
                (780_000, 230.0),
                (840_000, 290.0),
            ],
        );
    }

    // 2. Gauge metric `sensor_load` (exact dyadic floats, negative values, sparse steps, STALE_NAN):
    // - T1 (New Node 1): service="alpha", zone="east"
    b.add_series_on_tablet(
        TabletId(1),
        "sensor_load",
        &[("service", "alpha"), ("zone", "east")],
        "load-t1-a",
        &[
            (480_000, 999.0), // open-left decoy for t=600s [2m] — must NOT win max_over_time!
            (540_000, -4.5),
            (600_000, 12.25),
            (660_000, 8.0),
            (690_000, stale), // stale marker in 720s window
        ],
    );
    // - T2 (New Node 1): service="beta", zone="west" + service="gamma", zone="east" (right edge)
    b.add_series_on_tablet(
        TabletId(2),
        "sensor_load",
        &[("service", "beta"), ("zone", "west")],
        "load-t2-b",
        &[
            (570_000, -10.0),
            (660_000, 4.5),
            (780_000, 16.0),
            (840_000, 20.5),
        ],
    );
    b.add_series_on_tablet(
        TabletId(2),
        "sensor_load",
        &[("service", "gamma"), ("zone", "east")],
        "load-t2-g",
        &[(840_000, 3.25)], // only present at the final step 840s
    );
    // - T3 (Old Node 2): service="alpha", zone="east" (combines with T1 on same group key!)
    b.add_series_on_tablet(
        TabletId(3),
        "sensor_load",
        &[("service", "alpha"), ("zone", "east")],
        "load-t3-a",
        &[
            (600_001, 24.0), // excluded at 600s, wins max at 660s!
            (660_000, 18.5),
            (780_000, -2.5),
            (840_000, 30.0),
        ],
    );
    // - T3 (Old Node 2): service="beta", zone="west" (combines with T2 on same group key!)
    b.add_series_on_tablet(
        TabletId(3),
        "sensor_load",
        &[("service", "beta"), ("zone", "west")],
        "load-t3-b",
        &[
            (600_000, -6.25),
            (720_000, 11.75),
            (780_000, 14.0),
            (840_000, 22.0),
        ],
    );
    if populate_t4 {
        b.add_series_on_tablet(
            TabletId(4),
            "sensor_load",
            &[("service", "alpha"), ("zone", "east")],
            "load-t4-a",
            &[(600_000, 15.0), (780_000, 9.5), (840_000, 31.5)],
        );
    }

    // 3. Classic histogram buckets `rpc_latency_bucket` split across New (T1, T2) and Old (T3):
    for (tablet, service, le, vals) in [
        (
            TabletId(1),
            "api",
            "1",
            &[
                (540_000, 10.0),
                (600_000, 40.0),
                (660_000, 70.0),
                (780_000, 100.0),
                (840_000, 130.0),
            ][..],
        ),
        (
            TabletId(2),
            "api",
            "2",
            &[
                (540_000, 20.0),
                (600_000, 80.0),
                (660_000, 140.0),
                (780_000, 200.0),
                (840_000, 260.0),
            ][..],
        ),
        (
            TabletId(3),
            "api",
            "+Inf",
            &[
                (540_000, 30.0),
                (600_000, 120.0),
                (660_000, 210.0),
                (780_000, 300.0),
                (840_000, 390.0),
            ][..],
        ),
    ] {
        b.add_series_on_tablet(
            tablet,
            "rpc_latency_bucket",
            &[("service", service), ("le", le)],
            &format!("hist-t{}-{le}", tablet.0),
            vals,
        );
    }

    (b.raw_write, b.oracle, b.counts_by_metric_tablet)
}

#[tokio::test]
async fn mixed_version_range_fallback_to_ordinary_read_matches_ground_truth_across_sparse_windows_boundaries_and_empty_shard(
) {
    let cluster = MixedWindowCluster::start().await;
    let (raw_write, oracle, expected_counts) =
        build_sparse_boundary_dataset(&cluster.specs, &cluster.subset, false);
    cluster.ingest(raw_write).await;

    // Prove real tablet placement on disk: T1, T2 (Node 1) and T3 (Node 2) hold data while T4
    // (Node 2) genuinely has zero matching series for every queried metric.
    for metric in ["http_requests_total", "sensor_load", "rpc_latency_bucket"] {
        assert_eq!(
            cluster.tablet_metric_series_count(NodeId(2), TabletId(4), metric),
            0,
            "T4 must be a genuine no-data shard for {metric}"
        );
        for (node, tid) in [
            (NodeId(1), TabletId(1)),
            (NodeId(1), TabletId(2)),
            (NodeId(2), TabletId(3)),
        ] {
            let expected = expected_counts
                .get(&(metric.to_owned(), tid))
                .copied()
                .unwrap_or(0);
            assert_eq!(
                cluster.tablet_metric_series_count(node, tid, metric),
                expected,
                "unexpected stored series count on {node:?}/{tid:?} for {metric}"
            );
        }
    }

    let queries: &[(&str, bool, bool)] = &[
        // (expression, is_legacy_rate, exact_bits_vs_oracle)
        (
            "sum by (service) (rate(http_requests_total[5m]))",
            true,
            false,
        ),
        (
            "sum by (service, zone) (rate(http_requests_total[2m]))",
            false,
            false,
        ),
        (
            "sum by (service) (increase(http_requests_total[2m]))",
            false,
            false,
        ),
        (
            "max by (service, zone) (max_over_time(sensor_load[2m]))",
            false,
            true,
        ),
        (
            "min by (service) (min_over_time(sensor_load[2m]))",
            false,
            true,
        ),
        (
            "avg by (service) (avg_over_time(sensor_load[2m]))",
            false,
            false,
        ),
        (
            "count by (service) (last_over_time(sensor_load[2m]))",
            false,
            true,
        ),
        ("group by (service, zone) (sensor_load)", false, true),
        (
            "histogram_quantile(0.5, sum by (le, service) (rate(rpc_latency_bucket[2m])))",
            false,
            false,
        ),
    ];

    let all_n1 = BTreeSet::from([TabletId(1), TabletId(2)]);
    let all_n2 = BTreeSet::from([TabletId(3), TabletId(4)]);

    // Precompute All-New and All-Ordinary-Read baselines on fresh stateless gateways (1 gateway per
    // mode; all 9 expressions have distinct planner keys).
    cluster.set_behaviors(PeerBehavior::NewNode, PeerBehavior::NewNode);
    let gw_new = cluster.open_fresh_gateway();
    let mut new_ranges = Vec::with_capacity(queries.len());
    for &(expr, _, exact_bits) in queries {
        cluster.clear_log();
        let new_range =
            MixedWindowCluster::query_range_on(Arc::clone(&gw_new), expr, 600_000, 840_000, 60_000)
                .await
                .unwrap_or_else(|e| panic!("AllNew range failed for {expr}: {e:?}"));
        assert_eq!(
            cluster.tablets_for_method(1, peer_rpc::READ_WINDOW_NODE),
            all_n1,
            "AllNew Node 1 must batch [T1, T2] via RPC 33 for {expr}"
        );
        assert_eq!(
            cluster.tablets_for_method(2, peer_rpc::READ_WINDOW_NODE),
            all_n2,
            "AllNew Node 2 must batch [T3, T4] via RPC 33 for {expr}"
        );
        assert_eq!(cluster.method_count(1, peer_rpc::READ_PARTIAL_RATE), 0);
        assert_eq!(cluster.method_count(2, peer_rpc::READ_PARTIAL_RATE), 0);
        assert_eq!(cluster.ordinary_read_count(1), 0);
        assert_eq!(cluster.ordinary_read_count(2), 0);
        assert_eq!(
            cluster.tablets_for_method(1, peer_rpc::VERIFY_BATCH),
            all_n1
        );
        assert_eq!(
            cluster.tablets_for_method(2, peer_rpc::VERIFY_BATCH),
            all_n2
        );
        assert_prom_matrix_matches_oracle(
            &oracle,
            expr,
            RangeWindow {
                start_ms: 600_000,
                end_ms: 840_000,
                step_ms: 60_000,
            },
            &new_range,
            exact_bits,
            &format!("AllNew ({expr})"),
        );
        new_ranges.push(new_range);
    }
    assert_eq!(gw_new.query_memory.used(), 0);
    let _ = gw_new.close();

    cluster.set_behaviors(
        PeerBehavior::LegacyReject33And12 {
            rpc33_error: "unknown peer RPC method",
        },
        PeerBehavior::LegacyReject33And12 {
            rpc33_error: "unknown peer RPC method",
        },
    );
    let gw_ord = cluster.open_fresh_gateway();
    let mut ord_ranges = Vec::with_capacity(queries.len());
    for &(expr, _, _) in queries {
        cluster.clear_log();
        let ord_range =
            MixedWindowCluster::query_range_on(Arc::clone(&gw_ord), expr, 600_000, 840_000, 60_000)
                .await
                .unwrap_or_else(|e| panic!("AllOrdinary range failed for {expr}: {e:?}"));
        assert_eq!(cluster.tablets_for_method(1, peer_rpc::READ), all_n1);
        assert_eq!(cluster.tablets_for_method(2, peer_rpc::READ), all_n2);
        assert_eq!(
            cluster.tablets_for_method(1, peer_rpc::VERIFY_BATCH),
            all_n1
        );
        assert_eq!(
            cluster.tablets_for_method(2, peer_rpc::VERIFY_BATCH),
            all_n2
        );
        ord_ranges.push(ord_range);
    }
    assert_eq!(gw_ord.query_memory.used(), 0);
    let _ = gw_ord.close();

    // Mode B & Mode C: Mixed-version (Node 1 = New, Node 2 = Old falling back to ordinary READ).
    for (mode_name, node2_mode) in [
        (
            "MixedReject33And12",
            PeerBehavior::LegacyReject33And12 {
                rpc33_error: "unknown peer RPC method",
            },
        ),
        (
            "MixedReject33Decline12",
            PeerBehavior::LegacyReject33Decline12 {
                rpc33_error: "unknown data-plane RPC",
            },
        ),
    ] {
        cluster.set_behaviors(PeerBehavior::NewNode, node2_mode);
        let gw_range = cluster.open_fresh_gateway();
        for (idx, &(expr, legacy_rate, exact_bits)) in queries.iter().enumerate() {
            cluster.clear_log();
            let before = gw_range.metrics_snapshot();
            let mixed_range = MixedWindowCluster::query_range_on(
                Arc::clone(&gw_range),
                expr,
                600_000,
                840_000,
                60_000,
            )
            .await
            .unwrap_or_else(|e| panic!("{mode_name} range failed for {expr}: {e:?}"));

            // Verify exact wire sequence & complete shard coverage including empty shard T4:
            // 1) Node 1 served RPC 33 on [T1, T2], then after Node 2 declined, coordinator
            //    discarded Node 1's partials and issued ordinary READ_BATCH (RPC 39) + VERIFY_BATCH
            //    across [T1, T2].
            assert_eq!(
                cluster.tablets_for_method(1, peer_rpc::READ_WINDOW_NODE),
                all_n1,
                "{mode_name} Node 1 RPC 33 coverage for {expr}"
            );
            assert_eq!(
                cluster.method_count(1, peer_rpc::READ_PARTIAL_RATE),
                0,
                "{mode_name} Node 1 must not receive RPC 12 for {expr}"
            );
            assert_eq!(
                cluster.ordinary_read_tablets(1),
                all_n1,
                "{mode_name} Node 1 ordinary READ coverage for {expr}"
            );
            assert_eq!(
                cluster.tablets_for_method(1, peer_rpc::VERIFY_BATCH),
                all_n1,
                "{mode_name} Node 1 VERIFY_BATCH coverage for {expr}"
            );

            // 2) Node 2 received RPC 33 ONCE covering [T3, T4] -> fell back to RPC 12 on T3 ->
            //    aborted partial fanout -> tried READ_BATCH (RPC 39) once and downgraded to
            //    ordinary READ (RPC 9) covering BOTH T3 and empty shard T4 -> VERIFY_BATCH
            //    covering BOTH T3 and T4.
            assert_eq!(
                cluster.method_count(2, peer_rpc::READ_WINDOW_NODE),
                1,
                "{mode_name} Node 2 must try RPC 33 once for {expr}"
            );
            assert_eq!(
                cluster.tablets_for_method(2, peer_rpc::READ_WINDOW_NODE),
                all_n2,
                "{mode_name} Node 2 RPC 33 tablet batch for {expr}"
            );
            assert_eq!(
                cluster.method_count(2, peer_rpc::READ_PARTIAL_RATE),
                1,
                "{mode_name} Node 2 must probe RPC 12 once before returning UseRawEvaluator"
            );
            assert_eq!(
                cluster.tablets_for_method(2, peer_rpc::READ_PARTIAL_RATE),
                BTreeSet::from([TabletId(3)]),
                "{mode_name} Node 2 RPC 12 probe must target first tablet T3"
            );
            assert_eq!(
                cluster.tablets_for_method(2, peer_rpc::READ),
                all_n2,
                "{mode_name} Node 2 ordinary READ must cover T3 and empty T4 for {expr}"
            );
            assert_eq!(
                cluster.tablets_for_method(2, peer_rpc::VERIFY_BATCH),
                all_n2,
                "{mode_name} Node 2 VERIFY_BATCH must cover T3 and empty T4 for {expr}"
            );
            assert_eq!(
                cluster.methods_for(2),
                vec![
                    peer_rpc::READ_WINDOW_NODE,
                    peer_rpc::READ_PARTIAL_RATE,
                    peer_rpc::READ_BATCH,
                    peer_rpc::READ,
                    peer_rpc::READ,
                    peer_rpc::VERIFY_BATCH,
                ],
                "{mode_name} exact RPC sequence on Node 2 for {expr}"
            );

            let after = gw_range.metrics_snapshot();
            assert_eq!(after.storage_rate_queries, before.storage_rate_queries);
            assert_eq!(after.storage_window_queries, before.storage_window_queries);
            if legacy_rate {
                assert_eq!(
                    after.fallback_queries_executed,
                    before.fallback_queries_executed + 1,
                    "{mode_name} legacy rate fallback must execute raw Evaluator"
                );
            }

            // 3) Exact output parity: Mixed == AllOrdinary == AllNew (for exact ops), and matches
            //    independent pushdown-off MemorySource Evaluator oracle item by item.
            assert_eq!(
                mixed_range, ord_ranges[idx],
                "{mode_name} range JSON must match AllOrdinaryRead exactly for {expr}"
            );
            if exact_bits {
                assert_eq!(
                    mixed_range, new_ranges[idx],
                    "{mode_name} exact range JSON must match AllNew for {expr}"
                );
            }
            assert_prom_matrix_matches_oracle(
                &oracle,
                expr,
                RangeWindow {
                    start_ms: 600_000,
                    end_ms: 840_000,
                    step_ms: 60_000,
                },
                &mixed_range,
                exact_bits,
                &format!("{mode_name} ({expr})"),
            );
        }
        assert_eq!(gw_range.query_memory.used(), 0);
        let _ = gw_range.close();

        // Also verify instant queries at boundary timestamps 600s (sparse start), 720s (sparse
        // gap), and 840s (right edge with gamma appearing) under mixed fallback.
        for eval_ts_ms in [600_000, 720_000, 840_000] {
            let gw_inst = cluster.open_fresh_gateway();
            for &(expr, _, exact_bits) in queries {
                cluster.clear_log();
                let mixed_inst =
                    MixedWindowCluster::query_instant_on(Arc::clone(&gw_inst), expr, eval_ts_ms)
                        .await
                        .unwrap_or_else(|e| {
                            panic!("{mode_name} instant@{eval_ts_ms} failed for {expr}: {e:?}")
                        });
                assert_eq!(cluster.ordinary_read_tablets(1), all_n1);
                assert_eq!(cluster.tablets_for_method(2, peer_rpc::READ), all_n2);
                assert_eq!(
                    cluster.tablets_for_method(1, peer_rpc::VERIFY_BATCH),
                    all_n1
                );
                assert_eq!(
                    cluster.tablets_for_method(2, peer_rpc::VERIFY_BATCH),
                    all_n2
                );
                assert_prom_vector_matches_oracle(
                    &oracle,
                    expr,
                    eval_ts_ms,
                    &mixed_inst,
                    exact_bits,
                    &format!("{mode_name} instant@{eval_ts_ms} ({expr})"),
                );
            }
            assert_eq!(gw_inst.query_memory.used(), 0);
            let _ = gw_inst.close();
        }
    }

    cluster.assert_zero_query_memory();
}

#[tokio::test]
async fn mixed_version_rpc33_unsupported_falls_back_to_rpc12_per_tablet_without_retrying_rpc33() {
    let cluster = MixedWindowCluster::start().await;
    let (raw_write, oracle, _) =
        build_sparse_boundary_dataset(&cluster.specs, &cluster.subset, true);
    cluster.ingest(raw_write).await;

    // Confirm all 4 tablets (including T4 on Node 2) hold real data in this test.
    for (node, tid) in [
        (NodeId(1), TabletId(1)),
        (NodeId(1), TabletId(2)),
        (NodeId(2), TabletId(3)),
        (NodeId(2), TabletId(4)),
    ] {
        assert!(
            cluster.tablet_metric_series_count(node, tid, "sensor_load") >= 1,
            "expected populated sensor_load on {node:?}/{tid:?}"
        );
    }

    let all_n1 = BTreeSet::from([TabletId(1), TabletId(2)]);
    let all_n2 = BTreeSet::from([TabletId(3), TabletId(4)]);

    // Cover both single-label instant CompactExtrema (compact=true on RPC 33 vs compact=false on
    // RPC 12) and multi-step range aggregations across both documented unknown-method strings.
    let cases: &[(&str, bool)] = &[
        ("max by (service) (max_over_time(sensor_load[2m]))", true),
        (
            "max by (service, zone) (max_over_time(sensor_load[2m]))",
            true,
        ),
        ("sum by (service) (rate(http_requests_total[5m]))", false),
        (
            "sum by (service, zone) (rate(http_requests_total[2m]))",
            false,
        ),
    ];

    for unknown_err in ["unknown peer RPC method", "unknown data-plane RPC"] {
        for &(expr, exact_bits) in cases {
            cluster.set_behaviors(PeerBehavior::NewNode, PeerBehavior::NewNode);
            let gw_new = cluster.open_fresh_gateway();
            let new_range = MixedWindowCluster::query_range_on(
                Arc::clone(&gw_new),
                expr,
                600_000,
                840_000,
                60_000,
            )
            .await
            .unwrap();
            let new_inst = MixedWindowCluster::query_instant_on(Arc::clone(&gw_new), expr, 840_000)
                .await
                .unwrap();
            let _ = gw_new.close();

            cluster.set_behaviors(
                PeerBehavior::NewNode,
                PeerBehavior::LegacyReject33Accept12 { error: unknown_err },
            );

            // 1) Gateway coordinator (both Node 1 and Node 2 remote over loopback PeerRpc).
            cluster.clear_log();
            let gw = cluster.open_fresh_gateway();
            let mixed_range =
                MixedWindowCluster::query_range_on(Arc::clone(&gw), expr, 600_000, 840_000, 60_000)
                    .await
                    .unwrap();
            assert_eq!(
                cluster.methods_for(1),
                vec![peer_rpc::READ_WINDOW_NODE, peer_rpc::VERIFY_BATCH],
                "Node 1 must stay on RPC 33 for {expr}"
            );
            assert_eq!(
                cluster.tablets_for_method(1, peer_rpc::READ_WINDOW_NODE),
                all_n1
            );
            assert_eq!(
                cluster.methods_for(2),
                vec![
                    peer_rpc::READ_WINDOW_NODE,
                    peer_rpc::READ_PARTIAL_RATE,
                    peer_rpc::READ_PARTIAL_RATE,
                    peer_rpc::VERIFY_BATCH,
                ],
                "Node 2 must try RPC 33 once, fall back to RPC 12 for T3 & T4 without retrying 33"
            );
            assert_eq!(
                cluster.tablets_for_method(2, peer_rpc::READ_PARTIAL_RATE),
                all_n2
            );
            assert_eq!(cluster.ordinary_read_count(2), 0);
            assert_eq!(
                cluster.tablets_for_method(2, peer_rpc::VERIFY_BATCH),
                all_n2
            );
            assert_eq!(mixed_range, new_range);
            assert_prom_matrix_matches_oracle(
                &oracle,
                expr,
                RangeWindow {
                    start_ms: 600_000,
                    end_ms: 840_000,
                    step_ms: 60_000,
                },
                &mixed_range,
                exact_bits,
                &format!("RPC33->12 ({unknown_err}) range {expr}"),
            );

            // Instant query (exercises CompactExtrema single-label merge across RPC 33 + RPC 12).
            cluster.clear_log();
            let mixed_inst = MixedWindowCluster::query_instant_on(Arc::clone(&gw), expr, 840_000)
                .await
                .unwrap();
            assert_eq!(
                cluster.methods_for(2),
                vec![
                    peer_rpc::READ_WINDOW_NODE,
                    peer_rpc::READ_PARTIAL_RATE,
                    peer_rpc::READ_PARTIAL_RATE,
                    peer_rpc::VERIFY_BATCH,
                ]
            );
            assert_eq!(mixed_inst, new_inst);
            assert_prom_vector_matches_oracle(
                &oracle,
                expr,
                840_000,
                &mixed_inst,
                exact_bits,
                &format!("RPC33->12 ({unknown_err}) instant {expr}"),
            );
            assert_eq!(gw.query_memory.used(), 0);
            let _ = gw.close();

            // 2) Storage-node coordinator (`NodeId(1)` inline local tablets + remote old `NodeId(2)`).
            cluster.clear_log();
            let storage_coord_range = MixedWindowCluster::query_range_on(
                Arc::clone(&cluster.node1),
                expr,
                600_000,
                840_000,
                60_000,
            )
            .await
            .unwrap();
            assert_eq!(
                cluster.methods_for(1),
                Vec::<u8>::new(),
                "Node 1 executes its own tablets inline without loopback RPC"
            );
            assert_eq!(
                cluster.methods_for(2),
                vec![
                    peer_rpc::READ_WINDOW_NODE,
                    peer_rpc::READ_PARTIAL_RATE,
                    peer_rpc::READ_PARTIAL_RATE,
                    peer_rpc::VERIFY_BATCH,
                ]
            );
            assert_eq!(storage_coord_range, new_range);
        }
    }

    cluster.assert_zero_query_memory();
}

#[tokio::test]
async fn normal_rpc33_and_rpc12_errors_and_timeouts_fail_closed_without_ordinary_read_fallback() {
    let cluster = MixedWindowCluster::start().await;
    let (raw_write, _, _) = build_sparse_boundary_dataset(&cluster.specs, &cluster.subset, false);
    cluster.ingest(raw_write).await;

    let expr = "max by (service, zone) (max_over_time(sensor_load[2m]))";

    // 1. Normal errors, near-miss unknown strings, timeouts, and malformed frames on RPC 33
    //    must NEVER fall back to RPC 12 or ordinary READ (RPC 9).
    let rpc33_failures: &[(&str, PeerBehavior, &str)] = &[
        (
            "storage error",
            PeerBehavior::FailRpc33("rate partial committed coverage unavailable"),
            "unavailable",
        ),
        (
            "peer busy",
            PeerBehavior::FailRpc33("peer busy: lane is full"),
            "unavailable",
        ),
        (
            "near-miss unknown string",
            PeerBehavior::FailRpc33("unknown peer RPC method: 33"),
            "unavailable",
        ),
        ("timeout decline", PeerBehavior::TimeoutRpc33, "timeout"),
        (
            "malformed HWNW frame",
            PeerBehavior::MalformedRpc33,
            "unavailable",
        ),
    ];

    for (label, behavior, expected_err_type) in rpc33_failures {
        cluster.set_behaviors(PeerBehavior::NewNode, behavior.clone());
        cluster.clear_log();
        let gw = cluster.open_fresh_gateway();
        let err =
            MixedWindowCluster::query_range_on(Arc::clone(&gw), expr, 600_000, 840_000, 60_000)
                .await
                .expect_err(&format!("{label} must fail closed"));
        assert_eq!(
            err.error_type, *expected_err_type,
            "{label}: unexpected error_type: {err:?}"
        );
        assert_eq!(
            cluster.method_count(2, peer_rpc::READ_WINDOW_NODE),
            1,
            "{label}: Node 2 must have received RPC 33"
        );
        assert_eq!(
            cluster.method_count(2, peer_rpc::READ_PARTIAL_RATE),
            0,
            "{label}: must NOT fall back to RPC 12"
        );
        assert_eq!(
            cluster.ordinary_read_count(1),
            0,
            "{label}: Node 1 must NOT fall back to ordinary READ"
        );
        assert_eq!(
            cluster.ordinary_read_count(2),
            0,
            "{label}: Node 2 must NOT fall back to ordinary READ"
        );
        assert_eq!(gw.query_memory.used(), 0);
        let _ = gw.close();
    }

    // 2. After RPC 33 returns unsupported and falls back to RPC 12, a normal error or timeout on
    //    RPC 12 must ALSO fail closed without falling back to ordinary READ (RPC 9).
    let rpc12_failures: &[(&str, PeerBehavior, &str)] = &[
        (
            "RPC 12 storage error",
            PeerBehavior::Reject33ThenFail12("disk read I/O failure"),
            "unavailable",
        ),
        (
            "RPC 12 timeout",
            PeerBehavior::Reject33ThenTimeout12,
            "timeout",
        ),
        (
            // Documented boundary: `partial_rate.rs` only maps `"unknown data-plane RPC"` on RPC
            // 12 to `UseRawEvaluator`; `"unknown peer RPC method"` on RPC 12 fails closed rather
            // than silently masking as success.
            "RPC 12 unknown peer RPC method",
            PeerBehavior::Reject33ThenFail12("unknown peer RPC method"),
            "unavailable",
        ),
    ];

    for (label, behavior, expected_err_type) in rpc12_failures {
        cluster.set_behaviors(PeerBehavior::NewNode, behavior.clone());
        cluster.clear_log();
        let gw = cluster.open_fresh_gateway();
        let err =
            MixedWindowCluster::query_range_on(Arc::clone(&gw), expr, 600_000, 840_000, 60_000)
                .await
                .expect_err(&format!("{label} must fail closed"));
        assert_eq!(
            err.error_type, *expected_err_type,
            "{label}: unexpected error_type: {err:?}"
        );
        assert_eq!(
            cluster.methods_for(2),
            vec![peer_rpc::READ_WINDOW_NODE, peer_rpc::READ_PARTIAL_RATE],
            "{label}: Node 2 must stop after RPC 12 error"
        );
        assert_eq!(
            cluster.ordinary_read_count(1),
            0,
            "{label}: Node 1 must NOT issue ordinary READ"
        );
        assert_eq!(
            cluster.ordinary_read_count(2),
            0,
            "{label}: Node 2 must NOT issue ordinary READ"
        );
        assert_eq!(gw.query_memory.used(), 0);
        let _ = gw.close();
    }

    cluster.assert_zero_query_memory();
}

#[tokio::test]
async fn missing_or_mismatched_receipts_in_rpc33_never_masquerade_as_success() {
    let cluster = MixedWindowCluster::start().await;
    let (raw_write, _, _) = build_sparse_boundary_dataset(&cluster.specs, &cluster.subset, false);
    cluster.ingest(raw_write).await;

    // T4 has zero matching series while T1, T2, T3 hold data. Dropping or corrupting T4's receipt
    // (or downgrading T3's receipt watermark below planned minimum) MUST fail the query.
    assert_eq!(
        cluster.tablet_metric_series_count(NodeId(2), TabletId(4), "sensor_load"),
        0
    );

    let expr = "max by (service, zone) (max_over_time(sensor_load[2m]))";
    for (label, behavior, expected_msg_substr) in [
        (
            "dropped empty-shard receipt in HWNW",
            PeerBehavior::DropLastReceiptInRpc33,
            "invalid node window reply",
        ),
        (
            "duplicate tablet_id receipt hiding T4",
            PeerBehavior::CorruptReceiptTabletInRpc33,
            "rate partial does not match the planned read",
        ),
        (
            "stale committed_seq receipt on T3",
            PeerBehavior::CorruptReceiptStaleSeqInRpc33,
            "rate partial does not match the planned read",
        ),
    ] {
        cluster.set_behaviors(PeerBehavior::NewNode, behavior);
        cluster.clear_log();
        let gw = cluster.open_fresh_gateway();
        let err =
            MixedWindowCluster::query_range_on(Arc::clone(&gw), expr, 600_000, 840_000, 60_000)
                .await
                .expect_err(&format!("{label} must fail"));
        assert_eq!(err.error_type, "unavailable", "{label}: {err:?}");
        assert!(
            err.message.contains(expected_msg_substr),
            "{label}: expected {:?} in {:?}",
            expected_msg_substr,
            err.message
        );
        assert_eq!(
            cluster.method_count(2, peer_rpc::READ_PARTIAL_RATE),
            0,
            "{label}: receipt mismatch must not downgrade to RPC 12"
        );
        assert_eq!(
            cluster.ordinary_read_count(1),
            0,
            "{label}: receipt mismatch must not downgrade to ordinary READ"
        );
        assert_eq!(
            cluster.ordinary_read_count(2),
            0,
            "{label}: receipt mismatch must not downgrade to ordinary READ"
        );
        assert_eq!(gw.query_memory.used(), 0);
        let _ = gw.close();
    }

    cluster.assert_zero_query_memory();
}

#[tokio::test]
async fn empty_no_data_shard_errors_and_failed_verify_receipts_never_masquerade_as_success() {
    let cluster = MixedWindowCluster::start().await;
    let (raw_write, _, _) = build_sparse_boundary_dataset(&cluster.specs, &cluster.subset, false);
    cluster.ingest(raw_write).await;

    // Confirm T4 is genuinely empty while T1..T3 hold data.
    assert_eq!(
        cluster.tablet_metric_series_count(NodeId(2), TabletId(4), "http_requests_total"),
        0
    );
    assert!(cluster.tablet_metric_series_count(NodeId(2), TabletId(3), "http_requests_total") > 0);

    let expr = "sum by (service) (rate(http_requests_total[5m]))";

    // 1. Mixed fallback to ordinary READ: T1, T2, T3 succeed with real data, ONLY empty shard T4
    //    fails ordinary READ -> entire PromQL query MUST fail.
    cluster.set_behaviors(
        PeerBehavior::NewNode,
        PeerBehavior::Reject33And12ThenFailReadOnTablet {
            fail_tablet: TabletId(4),
            error: "empty shard disk I/O error",
        },
    );
    cluster.clear_log();
    let gw = cluster.open_fresh_gateway();
    let err = MixedWindowCluster::query_range_on(Arc::clone(&gw), expr, 600_000, 840_000, 60_000)
        .await
        .expect_err("ordinary READ failure on empty shard T4 must fail query");
    assert_eq!(err.error_type, "unavailable");
    assert!(
        cluster
            .tablets_for_method(2, peer_rpc::READ)
            .contains(&TabletId(4)),
        "ordinary READ must have targeted empty shard T4"
    );
    assert_eq!(
        cluster.method_count(2, peer_rpc::VERIFY_BATCH),
        0,
        "must not proceed to VERIFY_BATCH after ordinary READ failure"
    );
    assert_eq!(gw.query_memory.used(), 0);
    let _ = gw.close();

    // 2. Post-read receipt verification (`VERIFY_BATCH`) fails for empty shard T4 across all three
    //    serving modes (ordinary fallback, RPC 33->12 mixed, and AllNew RPC 33): every mode MUST
    //    reject the query instead of returning T1..T3 data as success.
    for (label, behavior, expect_read) in [
        (
            "ordinary fallback VERIFY_BATCH failure on empty T4",
            PeerBehavior::Reject33And12ThenFailVerifyOnTablet {
                fail_tablet: TabletId(4),
            },
            true,
        ),
        (
            "RPC 33->12 mixed VERIFY_BATCH failure on empty T4",
            PeerBehavior::Reject33Accept12ThenFailVerifyOnTablet {
                fail_tablet: TabletId(4),
            },
            false,
        ),
        (
            "AllNew RPC 33 VERIFY_BATCH failure on empty T4",
            PeerBehavior::NewNodeFailVerifyOnTablet {
                fail_tablet: TabletId(4),
            },
            false,
        ),
    ] {
        cluster.set_behaviors(PeerBehavior::NewNode, behavior);
        cluster.clear_log();
        let gw = cluster.open_fresh_gateway();
        let err =
            MixedWindowCluster::query_range_on(Arc::clone(&gw), expr, 600_000, 840_000, 60_000)
                .await
                .expect_err(&format!("{label} must fail"));
        assert_eq!(err.error_type, "unavailable", "{label}: {err:?}");
        assert_eq!(
            cluster.method_count(2, peer_rpc::READ) > 0,
            expect_read,
            "{label}: unexpected ordinary READ presence"
        );
        assert!(
            cluster
                .tablets_for_method(2, peer_rpc::VERIFY_BATCH)
                .contains(&TabletId(4)),
            "{label}: VERIFY_BATCH must include empty shard T4"
        );
        assert_eq!(gw.query_memory.used(), 0);
        let _ = gw.close();
    }

    cluster.assert_zero_query_memory();
}

#[tokio::test]
async fn live_rolling_upgrade_from_ordinary_fallback_to_rpc12_to_rpc33_keeps_promql_output_identical(
) {
    let cluster = MixedWindowCluster::start().await;
    let (raw_write, oracle, _) =
        build_sparse_boundary_dataset(&cluster.specs, &cluster.subset, false);
    cluster.ingest(raw_write).await;

    let expr = "max by (service, zone) (max_over_time(sensor_load[2m]))";
    let all_n1 = BTreeSet::from([TabletId(1), TabletId(2)]);
    let all_n2 = BTreeSet::from([TabletId(3), TabletId(4)]);

    // Stage 1: Mixed (Node 1 new, Node 2 pre-RPC-12 -> ordinary READ fallback).
    cluster.set_behaviors(
        PeerBehavior::NewNode,
        PeerBehavior::LegacyReject33And12 {
            rpc33_error: "unknown peer RPC method",
        },
    );
    cluster.clear_log();
    let gw_stage1 = cluster.open_fresh_gateway();
    let stage1_first =
        MixedWindowCluster::query_range_on(Arc::clone(&gw_stage1), expr, 600_000, 840_000, 60_000)
            .await
            .expect("stage 1 first query");
    assert_eq!(cluster.tablets_for_method(2, peer_rpc::READ), all_n2);
    // Repeated query on the same gateway (even if window_planner remembers Ordinary) must produce
    // the exact same verified output.
    cluster.clear_log();
    let stage1_repeat =
        MixedWindowCluster::query_range_on(Arc::clone(&gw_stage1), expr, 600_000, 840_000, 60_000)
            .await
            .expect("stage 1 repeat query");
    assert_eq!(stage1_repeat, stage1_first);
    assert_eq!(
        cluster.tablets_for_method(1, peer_rpc::VERIFY_BATCH),
        all_n1
    );
    assert_eq!(
        cluster.tablets_for_method(2, peer_rpc::VERIFY_BATCH),
        all_n2
    );
    let _ = gw_stage1.close();

    // Stage 2: Node 2 upgraded to support RPC 12 (still rejects RPC 33).
    cluster.set_behaviors(
        PeerBehavior::NewNode,
        PeerBehavior::LegacyReject33Accept12 {
            error: "unknown peer RPC method",
        },
    );
    cluster.clear_log();
    let gw_stage2 = cluster.open_fresh_gateway();
    let stage2 =
        MixedWindowCluster::query_range_on(Arc::clone(&gw_stage2), expr, 600_000, 840_000, 60_000)
            .await
            .expect("stage 2 query");
    assert_eq!(
        cluster.tablets_for_method(1, peer_rpc::READ_WINDOW_NODE),
        all_n1
    );
    assert_eq!(
        cluster.tablets_for_method(2, peer_rpc::READ_PARTIAL_RATE),
        all_n2
    );
    assert_eq!(cluster.ordinary_read_count(2), 0);
    let _ = gw_stage2.close();

    // Stage 3: Node 2 upgraded to full new build (both nodes serve RPC 33 batched HWNW frames).
    cluster.set_behaviors(PeerBehavior::NewNode, PeerBehavior::NewNode);
    cluster.clear_log();
    let gw_stage3 = cluster.open_fresh_gateway();
    let stage3 =
        MixedWindowCluster::query_range_on(Arc::clone(&gw_stage3), expr, 600_000, 840_000, 60_000)
            .await
            .expect("stage 3 query");
    assert_eq!(
        cluster.tablets_for_method(1, peer_rpc::READ_WINDOW_NODE),
        all_n1
    );
    assert_eq!(
        cluster.tablets_for_method(2, peer_rpc::READ_WINDOW_NODE),
        all_n2
    );
    assert_eq!(cluster.method_count(2, peer_rpc::READ_PARTIAL_RATE), 0);
    assert_eq!(cluster.ordinary_read_count(2), 0);
    let _ = gw_stage3.close();

    assert_eq!(stage1_first, stage2);
    assert_eq!(stage2, stage3);
    assert_prom_matrix_matches_oracle(
        &oracle,
        expr,
        RangeWindow {
            start_ms: 600_000,
            end_ms: 840_000,
            step_ms: 60_000,
        },
        &stage3,
        true,
        "rolling upgrade stage 3 vs oracle",
    );
    cluster.assert_zero_query_memory();
}
