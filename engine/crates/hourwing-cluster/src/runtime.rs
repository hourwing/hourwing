// SPDX-License-Identifier: Apache-2.0
//! Distributed multi-tablet PacificA + `PersistentTabletPool<RealFs>` + `StatelessRouter` runtime (M1-G6).

mod exemplars;
mod handoff_timing;
mod metadata;
pub(crate) mod product;
mod query_attempt;
mod query_memory;
mod read_selection;
mod window_cost;

use self::handoff_timing::{Phase as WritePhase, RetryStop, WriteKind, WriteTiming};
use self::product::write::{RejectBranch, RejectPhase};
use self::query_attempt::{Evaluation, QueryAttempt};
use self::query_memory::*;
use crate::memory::{QueryBusy, QueryMemory, QueryOutput, QueryReservation, QUERY_BUSY};

use self::read_selection::{MatcherEngine, ReadSelection};

use crate::metric_catalog::{Catalog as MetadataCatalog, Updates as MetadataUpdates};
#[cfg(test)]
use crate::selector::parse_selector;
use crate::selector::{parse_discovery_selector, Op, RequestError, SeriesMatcher};
use crate::types::{
    ControlPlaneError, ControlPlaneService, HeartbeatLeaseGrant, InitialTabletSpec, NodeRole,
    ReplicaWatermark, SelfMonitoringConfig, SELF_MONITORING_ROUTE_KEY,
};
use hourwing_faultfs::RealFs;
use hourwing_promql::aggregate::{format_float, format_float_with_exponent};
use hourwing_promql::eval::{Evaluator, QueryRange};
use hourwing_promql::parser::{self, Type as PromType};
use hourwing_promql::plan::{plan_reads, StoragePlan};
use hourwing_promql::pushdown::{
    analyze_pushdown, execute_tablet_partial, try_merge_tablet_partials, HistogramSplit,
    InternedSeries, InternedSeriesCursor, PushdownError, PushdownPlan as AstPushdownPlan,
    PushdownSpec, QueryGrid, QueryMemoryBudget, SeriesLocalOperand, SeriesLocalRangeFn,
    SymbolDictionary, SymbolId, TabletPartialBatch,
};
use hourwing_promql::{
    sample_weight, Error as EvalError, Labels as PromLabels, MatchOp, Matcher as PromMatcher,
    MemorySource, Sample as PromSample, SampleValue, Series as PromSeries, SeriesSource, Value,
};
use hourwing_remote::read::{
    decode_request as decode_remote_read_request, LabelMatcher, MatchType, ReadError,
    SamplesResponse,
};
use hourwing_remote::{
    encode_series, otlp, snappy_compress, snappy_decoded_len, snappy_decompress, MetricMetadata,
    ProtoError, Sample as RemoteSample, SeriesBuf,
};
use hourwing_router::{
    extract_bearer_token, extract_http_route, AuthPolicy, AuthorizedReadContext,
    AuthorizedWriteContext, ClientErrorResponse, HttpStatus, PlannedTabletRead, QueryAstSummary,
    QueryScopeRequest, QuotaEnforcer, QuotaLimits, ReplicaRouteState, RouteKey,
    RoutingTableBuilder, RoutingTableSnapshot, ScopeDirectory, ScopeGroupTopology, ScopePlacement,
    SelectedReadRole, TabletRouteEntry, ViewerPrivilege, WriteQuotaCost,
};
use hourwing_tablet_contract::{
    cmp_packed_canonical_labels, protocol_digest, CanonicalLabel, Clock, CommittedReadView,
    ContractError, CoverageCheck, CoverageGap, CoverageManifest, CoverageMilestone, Epoch,
    LeaseTimingConfig, MonoInstant, MonotonicReadLease, NodeId, NodeReplicateBatch, NodeWriteBatch,
    OriginSeq, PrimarySeriesAllocator, ReadExecutionTicket, ReadWatermark, ScopeGroupId, ScopeId,
    SeriesDef, SimStepEngine, SlotId, SlotRange, SubBatchId, TabletFenceState, TabletId,
    TabletRegistration, TabletReplicateFrame, TabletRole, TabletSeq, TabletStorageEngine,
    TabletWriteSubBatch, TimeRange, TimedExemplar, TimedSample, WriteExemplar, SLOTS_PER_GROUP,
};
use hourwing_tablet_store::{
    PersistentTabletPool, PreparedCommitAdvance, PreparedReplicateBatch, PreparedWriteBatch,
    TabletFenceSnapshot, TabletPoolConfig,
};
use parking_lot::{Mutex, RwLock};
use serde::{Deserialize, Serialize};
use serde_json::json;
use std::cell::RefCell;
use std::cmp::Reverse;
use std::collections::{BTreeMap, BTreeSet, BinaryHeap, HashMap};
use std::fmt::Write as _;
use std::io::{self, Write as _};
use std::net::SocketAddr;
use std::ops::RangeInclusive;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
#[cfg(test)]
use std::sync::mpsc;
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

/// Maximum samples accepted in one Remote Write request (matches `hourwing::MAX_SAMPLES_PER_REQUEST`).
pub const MAX_SAMPLES_PER_REQUEST: usize = 1 << 20;
const PROMQL_MAX_STEPS: usize = 11_001;
const PROMQL_MAX_POINTS: usize = 2_000_000;
const PROMQL_MAX_EVAL_WORK: usize = 10_000_000;
const PROMQL_DEFAULT_LOOKBACK_MS: i64 = 300_000;
const PROMQL_MAX_SERIES: u64 = 100_000;
const PROMQL_MAX_RAW_ROWS: usize = 2_000_000;
const PROMQL_MAX_HISTOGRAM_WEIGHT: usize = 2_000_000;
const PROMQL_MAX_SELECTIONS: usize = 64;
const PROMQL_MAX_MATCHERS: usize = 64;
const PROMQL_MAX_LABEL_BYTES: usize = 16 << 20;
const PROMQL_MAX_RESPONSE_BYTES: usize = 16 << 20;
const PROMQL_PUSHDOWN_BUDGET_BYTES: usize = 64 << 20;
/// A write renews the primary leases it needs inline when one ends sooner than this.
const LEASE_RENEW_MARGIN_NS: u64 = 1_000_000_000;
const REGEX_DFA_BYTES: usize = 256 << 10;

// Opt-in correlation only. Never put a request, retry key or error string in the trace.
pub(crate) const WRITE_TRACE: &str = "hourwing_cluster::write_attempt";

pub(crate) fn write_trace_tag(bytes: &[u8]) -> u64 {
    let mut tag = [0; 8];
    tag.copy_from_slice(&protocol_digest(b"write-observation", bytes)[..8]);
    u64::from_be_bytes(tag)
}

const MAX_LABELS: usize = 512;
const MAX_NAME_LEN: usize = 1024;
const MAX_VALUE_LEN: usize = 16 * 1024;
/// The Remote Write requests into which an OTLP request is converted.
const OTLP_CHUNK_BYTES: usize = 4 << 20;

const DISCOVERY_MAX_CANDIDATES: u64 = 2_000_000;
const DISCOVERY_MAX_SCAN_ROWS: usize = 50_000_000;
const DISCOVERY_MAX_LABEL_RESULTS: usize = 500_000;
const DISCOVERY_MAX_SELECTORS: usize = 32;
const DISCOVERY_MAX_MATCHERS: usize = 128;
const DISCOVERY_MAX_MATCHERS_PER_SELECTOR: usize = 64;
const STATUS_MAX_LIMIT: usize = 10_000;

const REMOTE_READ_MAX_DECODED: usize = 4 << 20;
const REMOTE_READ_MAX_RESPONSE: usize = 32 << 20;
const REMOTE_READ_MAX_SERIES: u64 = 100_000;
const REMOTE_READ_MAX_ROWS: usize = 2_000_000;

const CLUSTER_META_FILENAME: &str = "cluster_meta.json";
const CLUSTER_META_TMP_FILENAME: &str = "cluster_meta.json.tmp";

/// Remote Write wire protocol version (`1.0` vs `2.0`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum WriteProtocol {
    V1,
    V2,
}

/// Prometheus HTTP discovery endpoint selector.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum DiscoveryEndpoint {
    Series,
    LabelNames,
    LabelValues(String),
}

fn is_zero_usize(v: &usize) -> bool {
    *v == 0
}

#[derive(Clone, Copy, Debug, Default, Serialize, Deserialize)]
pub(crate) struct WriteCounts {
    pub floats: usize,
    pub histograms: usize,
    #[serde(default, skip_serializing_if = "is_zero_usize")]
    pub exemplars: usize,
}

/// What an acknowledged write stored: samples and exemplars durable on both replicas
/// (or on the local disk in single-node mode).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct WriteSummary {
    pub floats: usize,
    pub histograms: usize,
    pub exemplars: usize,
}

/// Structured HTTP error surfaced by [`ClusterRuntime`].
#[derive(Clone, Debug)]
pub struct ClusterHttpError {
    pub status_code: u16,
    pub error_type: &'static str,
    pub message: String,
    pub is_client_rejection: bool,
    rejected: WriteCounts,
    pub(crate) written: WriteSummary,
    // Local to the primary. The peer error and HTTP response stay unchanged.
    placement: Option<product::write::PlacementStage>,
    rejection: Option<Box<product::write::WriteRejection>>,
}

impl ClusterHttpError {
    pub fn new(
        status_code: u16,
        error_type: &'static str,
        message: impl Into<String>,
        is_client_rejection: bool,
    ) -> Self {
        Self {
            status_code,
            error_type,
            message: message.into(),
            is_client_rejection,
            rejected: WriteCounts::default(),
            written: WriteSummary::default(),
            placement: None,
            rejection: None,
        }
    }

    pub fn bad_data(message: impl Into<String>) -> Self {
        Self::new(400, "bad_data", message, true)
    }

    pub fn parameter(name: &str, error: impl std::fmt::Display) -> Self {
        Self::bad_data(format!("invalid parameter {name:?}: {error}"))
    }

    pub fn cost_limit(message: impl Into<String>) -> Self {
        Self::new(422, "cost_limit", message, true)
    }

    pub fn execution(error: EvalError) -> Self {
        if error.invalid_query {
            return Self::parameter("query", error.message);
        }
        if error.message == "query cancelled" {
            return Self::cancelled();
        }
        if error.message.ends_with("budget exceeded") {
            return Self::cost_limit(error.message);
        }
        Self::new(422, "execution", error.message, true)
    }

    pub fn timeout() -> Self {
        Self::new(503, "timeout", "query timed out", false)
    }

    pub fn cancelled() -> Self {
        Self::new(503, "cancelled", "query cancelled", true)
    }

    pub fn too_many_requests(message: impl Into<String>) -> Self {
        Self::new(429, "unavailable", message, true)
    }

    pub fn unavailable(message: impl Into<String>) -> Self {
        Self::new(503, "unavailable", message, false)
    }

    pub fn internal(message: impl Into<String>) -> Self {
        Self::new(500, "internal", message, false)
    }

    // A partial write with an uncertain receipt must remain retryable even
    // when another tablet from the same request was rejected by a quota.
    fn remember_write_error(first: &mut Option<Self>, error: Self) {
        match first {
            Some(previous) if previous.status_code == 429 && error.status_code == 429 => {
                previous.rejected.floats += error.rejected.floats;
                previous.rejected.histograms += error.rejected.histograms;
                previous.rejected.exemplars += error.rejected.exemplars;
            }
            Some(previous) if previous.status_code == 429 => *previous = error,
            Some(previous) if previous.status_code >= 500 || error.status_code < 500 => {}
            _ => *first = Some(error),
        }
    }

    pub(crate) fn from_client_error(resp: ClientErrorResponse) -> Self {
        let code = resp.status.code();
        let error_type = match resp.status {
            HttpStatus::BadRequest => "bad_data",
            HttpStatus::Unauthorized => "unauthorized",
            HttpStatus::Forbidden => "forbidden",
            HttpStatus::NotFound => "not_found",
            HttpStatus::TooManyRequests => "unavailable",
            HttpStatus::ServiceUnavailable => "unavailable",
            HttpStatus::InternalServerError => "internal",
        };
        let message = if resp.gaps.is_empty() {
            resp.message
        } else {
            let refs: Vec<&str> = resp.gaps.iter().map(|g| g.partition_ref.as_str()).collect();
            format!("{} [{}]", resp.message, refs.join(", "))
        };
        Self::new(code, error_type, message, code < 500)
    }

    fn from_request_error(err: RequestError) -> Self {
        match err {
            RequestError::Invalid(msg) => Self::bad_data(msg),
            RequestError::ReadLimit(msg) => Self::cost_limit(msg),
        }
    }
}

/// Strictly monotonic system clock implementing [`Clock`] for real-OS multi-node execution.
#[derive(Debug)]
pub struct SystemMonoClock {
    base: Instant,
    floor_ns: AtomicU64,
}

impl Default for SystemMonoClock {
    fn default() -> Self {
        Self::new()
    }
}

impl SystemMonoClock {
    pub fn new() -> Self {
        Self {
            base: Instant::now(),
            floor_ns: AtomicU64::new(1_000_000_000),
        }
    }
}

impl Clock for SystemMonoClock {
    fn now(&self) -> MonoInstant {
        let elapsed_ns = u64::try_from(self.base.elapsed().as_nanos()).unwrap_or(u64::MAX / 2);
        let raw = 1_000_000_000u64.saturating_add(elapsed_ns);
        let prev = self.floor_ns.fetch_max(raw, Ordering::SeqCst);
        MonoInstant(raw.max(prev))
    }
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub(crate) struct PersistedMetricRecord {
    kind: String,
    help: String,
    unit: String,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
struct PersistedClusterMeta {
    routes: Vec<(String, u32)>,
    metadata_by_scope: BTreeMap<u32, BTreeMap<String, Vec<PersistedMetricRecord>>>,
}

#[derive(Clone, Debug)]
struct ManagedReplicaInfo {
    node_id: NodeId,
    committed_seq: TabletSeq,
    coverage: CoverageManifest,
}

#[derive(Clone, Debug)]
struct ManagedTabletEntry {
    tablet_id: TabletId,
    slot_range: SlotRange,
    epoch: Epoch,
    primary: ManagedReplicaInfo,
    secondary: Option<ManagedReplicaInfo>,
}

#[derive(Clone, Debug)]
struct NodeRuntimeHealth {
    healthy: bool,
    lease_expires_at: Option<MonoInstant>,
    revoked_epochs: BTreeMap<TabletId, Epoch>,
}

#[derive(Debug)]
struct LocalControlPlaneState {
    leader_node: NodeId,
    raft_term: u64,
    lease_config: LeaseTimingConfig,
    catalog_version: u64,
    next_scope_id: u32,
    directory: ScopeDirectory,
    placements: BTreeMap<ScopeId, ScopePlacement>,
    quotas: BTreeMap<ScopeId, QuotaLimits>,
    groups: BTreeMap<ScopeGroupId, BTreeMap<TabletId, ManagedTabletEntry>>,
    nodes: BTreeMap<NodeId, NodeRuntimeHealth>,
}

/// Lightweight thread-safe in-process [`ControlPlaneService`] implementation backing standalone
/// and single-binary `ClusterRuntime` deployments while remaining pluggable with `OpenRaftControlPlane`.
#[derive(Debug)]
pub struct LocalControlPlane {
    state: RwLock<LocalControlPlaneState>,
    committed_mutations: AtomicU64,
    #[cfg(test)]
    pause_next_routing_reply: Mutex<Option<mpsc::Sender<mpsc::Sender<()>>>>,
}

impl LocalControlPlane {
    pub fn new(
        node_ids: &[NodeId],
        initial_tablets: &[InitialTabletSpec],
        initial_routes: &[(RouteKey, ScopeId)],
        lease_config: LeaseTimingConfig,
    ) -> Result<Self, ControlPlaneError> {
        lease_config
            .validate()
            .map_err(|e| ControlPlaneError::InvalidMutation(e.to_string()))?;
        let leader_node = node_ids.first().copied().unwrap_or(NodeId(1));

        let mut nodes = BTreeMap::new();
        for &nid in node_ids {
            nodes.insert(
                nid,
                NodeRuntimeHealth {
                    healthy: true,
                    lease_expires_at: None,
                    revoked_epochs: BTreeMap::new(),
                },
            );
        }

        let mut groups: BTreeMap<ScopeGroupId, BTreeMap<TabletId, ManagedTabletEntry>> =
            BTreeMap::new();
        for spec in initial_tablets {
            let pri_cov = CoverageManifest::new_full(
                spec.scope_group,
                spec.tablet_id,
                spec.slot_range,
                spec.epoch,
            );
            let sec_info = spec.secondary.map(|sec_node| ManagedReplicaInfo {
                node_id: sec_node,
                committed_seq: TabletSeq::ZERO,
                coverage: CoverageManifest::new_full(
                    spec.scope_group,
                    spec.tablet_id,
                    spec.slot_range,
                    spec.epoch,
                ),
            });
            groups.entry(spec.scope_group).or_default().insert(
                spec.tablet_id,
                ManagedTabletEntry {
                    tablet_id: spec.tablet_id,
                    slot_range: spec.slot_range,
                    epoch: spec.epoch,
                    primary: ManagedReplicaInfo {
                        node_id: spec.primary,
                        committed_seq: TabletSeq::ZERO,
                        coverage: pri_cov,
                    },
                    secondary: sec_info,
                },
            );
        }

        let mut directory = ScopeDirectory::new();
        let mut placements = BTreeMap::new();
        placements.insert(ScopeId::DEFAULT, ScopePlacement::shared_k4());
        placements.insert(ScopeId::PLATFORM, ScopePlacement::shared_k4());

        let mut next_scope_id = ScopeId::FIRST_ALLOCATABLE.0;
        for (rk, sid) in initial_routes {
            directory
                .register_user_scope(rk.clone(), *sid)
                .map_err(|e| ControlPlaneError::InvalidMutation(e.to_string()))?;
            placements.insert(*sid, ScopePlacement::shared_k4());
            if sid.0 >= next_scope_id {
                next_scope_id = sid.0.saturating_add(1);
            }
        }

        Ok(Self {
            state: RwLock::new(LocalControlPlaneState {
                leader_node,
                raft_term: 1,
                lease_config,
                catalog_version: 1,
                next_scope_id,
                directory,
                placements,
                quotas: BTreeMap::new(),
                groups,
                nodes,
            }),
            committed_mutations: AtomicU64::new(0),
            #[cfg(test)]
            pause_next_routing_reply: Mutex::default(),
        })
    }

    /// Synchronizes recovered or updated replica state (`epoch`, `committed_seq`, `coverage`) into the control plane.
    pub fn sync_replica_state(
        &self,
        scope_group: ScopeGroupId,
        tablet_id: TabletId,
        node_id: NodeId,
        epoch: Epoch,
        committed_seq: TabletSeq,
        coverage: CoverageManifest,
    ) {
        let mut st = self.state.write();
        let Some(group_map) = st.groups.get_mut(&scope_group) else {
            return;
        };
        let Some(entry) = group_map.get_mut(&tablet_id) else {
            return;
        };
        if epoch > entry.epoch {
            entry.epoch = epoch;
        }
        if entry.primary.node_id == node_id {
            entry.primary.committed_seq = committed_seq;
            entry.primary.coverage = coverage;
        } else if let Some(sec) = entry.secondary.as_mut() {
            if sec.node_id == node_id {
                sec.committed_seq = committed_seq;
                sec.coverage = coverage;
            }
        }
        st.catalog_version = st.catalog_version.saturating_add(1);
    }

    pub fn exported_user_routes(&self) -> Vec<(String, u32)> {
        let st = self.state.read();
        let mut out = Vec::new();
        for sid in st.directory.all_user_scopes() {
            if let Some(rk) = st.directory.resolve_route_key(sid) {
                out.push((rk.as_str().to_owned(), sid.0));
            }
        }
        out
    }
}

impl ControlPlaneService for LocalControlPlane {
    fn routing_snapshot(
        &self,
        now_mono: MonoInstant,
    ) -> Result<Arc<RoutingTableSnapshot>, ControlPlaneError> {
        let st = self.state.read();
        let mut builder = RoutingTableBuilder::new(st.catalog_version);

        for (&group_id, tablet_map) in &st.groups {
            let mut entries = Vec::with_capacity(tablet_map.len());
            for entry in tablet_map.values() {
                let pri_health = st.nodes.get(&entry.primary.node_id);
                let pri_healthy = pri_health.is_some_and(|n| n.healthy);
                let pri_revoked = pri_health
                    .and_then(|n| n.revoked_epochs.get(&entry.tablet_id))
                    .is_some_and(|&rev| rev >= entry.epoch);
                let pri_lease_live = pri_healthy
                    && !pri_revoked
                    && pri_health
                        .and_then(|n| n.lease_expires_at)
                        .is_some_and(|exp| now_mono < exp);

                let primary_route = ReplicaRouteState {
                    node_id: entry.primary.node_id,
                    healthy: pri_healthy,
                    read_lease_valid: pri_lease_live,
                    committed_seq: entry.primary.committed_seq,
                    coverage: entry.primary.coverage.clone(),
                    backfill_started: false,
                };

                let secondary_route = entry.secondary.as_ref().map(|sec| {
                    let sec_healthy = st.nodes.get(&sec.node_id).is_some_and(|n| n.healthy);
                    ReplicaRouteState {
                        node_id: sec.node_id,
                        healthy: sec_healthy,
                        read_lease_valid: false,
                        committed_seq: sec.committed_seq,
                        coverage: sec.coverage.clone(),
                        backfill_started: false,
                    }
                });

                entries.push(TabletRouteEntry {
                    scope_group: group_id,
                    tablet_id: entry.tablet_id,
                    slot_range: entry.slot_range,
                    epoch: entry.epoch,
                    primary: primary_route,
                    secondary: secondary_route,
                    retained_donors: Vec::new(),
                });
            }
            let group_topo = ScopeGroupTopology::new(group_id, entries)
                .map_err(|e| ControlPlaneError::Internal(e.to_string()))?;
            builder.add_scope_group(group_topo);
        }

        if let Some(&def_p) = st.placements.get(&ScopeId::DEFAULT) {
            builder
                .set_builtin_placement(ScopeId::DEFAULT, def_p)
                .map_err(|e| ControlPlaneError::Internal(e.to_string()))?;
        }
        if let Some(&plat_p) = st.placements.get(&ScopeId::PLATFORM) {
            builder
                .set_builtin_placement(ScopeId::PLATFORM, plat_p)
                .map_err(|e| ControlPlaneError::Internal(e.to_string()))?;
        }

        for sid in st.directory.all_user_scopes() {
            if let (Some(rk), Some(&placement)) =
                (st.directory.resolve_route_key(sid), st.placements.get(&sid))
            {
                builder
                    .register_scope(rk.clone(), sid, placement)
                    .map_err(|e| ControlPlaneError::Internal(e.to_string()))?;
            }
        }

        let snapshot = builder
            .build()
            .map_err(|e| ControlPlaneError::Internal(e.to_string()))?;
        #[cfg(test)]
        {
            drop(st);
            let pause = self.pause_next_routing_reply.lock().take();
            if let Some(entered) = pause {
                let (resume, wait) = mpsc::channel();
                entered.send(resume).unwrap();
                wait.recv_timeout(Duration::from_secs(10))
                    .map_err(|e| ControlPlaneError::QuorumUnavailable(e.to_string()))?;
            }
        }
        Ok(Arc::new(snapshot))
    }

    fn ensure_route_key(&self, route_key: &RouteKey) -> Result<ScopeId, ControlPlaneError> {
        {
            let st = self.state.read();
            if let Some(existing) = st.directory.resolve_scope_id(route_key) {
                return Ok(existing);
            }
        }
        let mut st = self.state.write();
        if let Some(existing) = st.directory.resolve_scope_id(route_key) {
            return Ok(existing);
        }
        let sid = ScopeId(st.next_scope_id);
        st.directory
            .register_user_scope(route_key.clone(), sid)
            .map_err(|e| ControlPlaneError::InvalidMutation(e.to_string()))?;
        st.placements.insert(sid, ScopePlacement::shared_k4());
        st.next_scope_id = st
            .next_scope_id
            .checked_add(1)
            .ok_or_else(|| ControlPlaneError::Internal("ScopeId exhausted".to_owned()))?;
        st.catalog_version = st.catalog_version.saturating_add(1);
        self.committed_mutations.fetch_add(1, Ordering::SeqCst);
        Ok(sid)
    }

    fn set_node_membership(
        &self,
        node_id: NodeId,
        healthy: bool,
    ) -> Result<u64, ControlPlaneError> {
        let mut st = self.state.write();
        let entry = st.nodes.entry(node_id).or_insert(NodeRuntimeHealth {
            healthy,
            lease_expires_at: None,
            revoked_epochs: BTreeMap::new(),
        });
        entry.healthy = healthy;
        if !healthy {
            entry.lease_expires_at = None;
        }
        st.catalog_version = st.catalog_version.saturating_add(1);
        self.committed_mutations.fetch_add(1, Ordering::SeqCst);
        Ok(st.catalog_version)
    }

    fn set_scope_quota(
        &self,
        scope_id: ScopeId,
        limits: QuotaLimits,
    ) -> Result<u64, ControlPlaneError> {
        let mut st = self.state.write();
        st.quotas.insert(scope_id, limits);
        st.catalog_version = st.catalog_version.saturating_add(1);
        self.committed_mutations.fetch_add(1, Ordering::SeqCst);
        Ok(st.catalog_version)
    }

    fn promote_scope_to_dedicated(
        &self,
        scope_id: ScopeId,
        dedicated_group: ScopeGroupId,
        switch_ts_ms: i64,
        dedicated_tablets: Vec<InitialTabletSpec>,
    ) -> Result<u64, ControlPlaneError> {
        if dedicated_group.is_shared() {
            return Err(ControlPlaneError::InvalidMutation(
                "dedicated_group cannot be ScopeGroupId::SHARED".to_owned(),
            ));
        }
        let mut st = self.state.write();
        let old_k = match st.placements.get(&scope_id) {
            Some(ScopePlacement::Shared { k }) => *k,
            _ => {
                return Err(ControlPlaneError::InvalidMutation(
                    "scope is not currently in Shared placement".to_owned(),
                ))
            }
        };
        let mut group_map = BTreeMap::new();
        for spec in dedicated_tablets {
            group_map.insert(
                spec.tablet_id,
                ManagedTabletEntry {
                    tablet_id: spec.tablet_id,
                    slot_range: spec.slot_range,
                    epoch: spec.epoch,
                    primary: ManagedReplicaInfo {
                        node_id: spec.primary,
                        committed_seq: TabletSeq::ZERO,
                        coverage: CoverageManifest::new_full(
                            dedicated_group,
                            spec.tablet_id,
                            spec.slot_range,
                            spec.epoch,
                        ),
                    },
                    secondary: spec.secondary.map(|sec| ManagedReplicaInfo {
                        node_id: sec,
                        committed_seq: TabletSeq::ZERO,
                        coverage: CoverageManifest::new_full(
                            dedicated_group,
                            spec.tablet_id,
                            spec.slot_range,
                            spec.epoch,
                        ),
                    }),
                },
            );
        }
        st.groups.insert(dedicated_group, group_map);
        st.placements.insert(
            scope_id,
            ScopePlacement::Promoted(hourwing_router::PromotedScopePlacement {
                old_shared_k: old_k,
                new_group: dedicated_group,
                switch_ts_ms,
            }),
        );
        st.catalog_version = st.catalog_version.saturating_add(1);
        self.committed_mutations.fetch_add(1, Ordering::SeqCst);
        Ok(st.catalog_version)
    }

    fn record_coverage_milestone(
        &self,
        milestone: CoverageMilestone,
    ) -> Result<u64, ControlPlaneError> {
        let mut st = self.state.write();
        if let Some(group_map) = st.groups.get_mut(&milestone.scope_group) {
            if let Some(entry) = group_map.get_mut(&milestone.tablet_id) {
                if milestone.fully_caught_up {
                    let mut full = CoverageManifest::new_full(
                        milestone.scope_group,
                        milestone.tablet_id,
                        entry.slot_range,
                        milestone.epoch,
                    );
                    full.committed_seq = milestone.committed_seq;
                    entry.primary.coverage = full;
                } else if entry.primary.coverage.committed_seq < milestone.committed_seq {
                    entry.primary.coverage.committed_seq = milestone.committed_seq;
                }
            }
        }
        st.catalog_version = st.catalog_version.saturating_add(1);
        self.committed_mutations.fetch_add(1, Ordering::SeqCst);
        Ok(st.catalog_version)
    }

    fn process_heartbeat_in_memory(
        &self,
        node_id: NodeId,
        sent_mono: MonoInstant,
        _received_mono: MonoInstant,
        committed_watermarks: &[ReplicaWatermark],
    ) -> Result<HeartbeatLeaseGrant, ControlPlaneError> {
        let mut st = self.state.write();
        let granted_ns = st.lease_config.effective_local_lease_ns();
        let leader_node = st.leader_node;
        let raft_term = st.raft_term;

        let node_entry = st.nodes.get_mut(&node_id).ok_or_else(|| {
            ControlPlaneError::InvalidMutation("heartbeat from an unknown storage node".into())
        })?;
        let quorum_valid = node_entry.healthy;
        if quorum_valid {
            node_entry.lease_expires_at =
                Some(MonoInstant(sent_mono.as_nanos().saturating_add(granted_ns)));
        }

        for wm in committed_watermarks {
            let (group_id, tid, seq) = (wm.group, wm.tablet, TabletSeq(wm.committed));
            if let Some(group_map) = st.groups.get_mut(&group_id) {
                if let Some(t_entry) = group_map.get_mut(&tid) {
                    if t_entry.primary.node_id == node_id && seq > t_entry.primary.committed_seq {
                        t_entry.primary.committed_seq = seq;
                        if t_entry.primary.coverage.committed_seq < seq {
                            t_entry.primary.coverage.committed_seq = seq;
                        }
                    } else if let Some(sec) = t_entry.secondary.as_mut() {
                        if sec.node_id == node_id && seq > sec.committed_seq {
                            sec.committed_seq = seq;
                            if sec.coverage.committed_seq < seq {
                                sec.coverage.committed_seq = seq;
                            }
                        }
                    }
                }
            }
        }

        let mut granted_tablets = Vec::new();
        if quorum_valid {
            let revoked = st
                .nodes
                .get(&node_id)
                .map(|n| n.revoked_epochs.clone())
                .unwrap_or_default();
            for (&group_id, group_map) in &st.groups {
                for (&tid, t_entry) in group_map {
                    if t_entry.primary.node_id == node_id {
                        let is_revoked = revoked
                            .get(&tid)
                            .is_some_and(|&rev_ep| rev_ep >= t_entry.epoch);
                        if !is_revoked {
                            granted_tablets.push((group_id, tid, t_entry.epoch));
                        }
                    }
                }
            }
        }

        Ok(HeartbeatLeaseGrant {
            leader_node,
            raft_term,
            leader_quorum_valid: quorum_valid,
            granted_local_lease_ns: if quorum_valid { granted_ns } else { 0 },
            granted_tablets,
        })
    }

    fn confirm_lease_revoked(
        &self,
        node_id: NodeId,
        tablet_id: TabletId,
        epoch: Epoch,
        _at_mono: MonoInstant,
    ) -> Result<(), ControlPlaneError> {
        let mut st = self.state.write();
        if let Some(n) = st.nodes.get_mut(&node_id) {
            let e = n.revoked_epochs.entry(tablet_id).or_insert(Epoch(0));
            if epoch > *e {
                *e = epoch;
            }
        }
        Ok(())
    }

    fn committed_raft_mutation_count(&self) -> u64 {
        self.committed_mutations.load(Ordering::SeqCst)
    }
}

/// Runtime configuration for [`ClusterRuntime`].
#[derive(Clone, Debug)]
pub struct ClusterRuntimeConfig {
    pub memory: crate::memory::MemoryBudget,
    pub cluster_dir: PathBuf,
    /// Number of independent storage nodes (`default = 3`; `RF = 2` when `node_count >= 2`, `RF = 1` when `1`).
    pub node_count: usize,
    /// Number of contiguous-slot tablets in `ScopeGroupId::SHARED` (`4096 % tablet_count == 0`, `default = 8`).
    pub tablet_count: u16,
    pub auth_policy: AuthPolicy,
    /// Serves the relaxed policy, which accepts reads and writes without credentials, on a client
    /// listener outside loopback (`--allow-anonymous`).
    pub allow_anonymous: bool,
    pub quota_limits: QuotaLimits,
    pub pool_config: TabletPoolConfig,
    pub self_monitoring: SelfMonitoringConfig,
}

impl ClusterRuntimeConfig {
    pub fn new(cluster_dir: impl Into<PathBuf>) -> Self {
        Self {
            memory: crate::memory::MemoryBudget::default(),
            cluster_dir: cluster_dir.into(),
            node_count: 3,
            tablet_count: 8,
            auth_policy: AuthPolicy::relaxed(),
            allow_anonymous: false,
            quota_limits: QuotaLimits {
                max_active_series: 2_000_000,
                max_new_series_per_hour: 10_000_000,
                new_series_burst: 2_000_000,
                max_write_samples_per_sec: 20_000_000,
                write_samples_burst: 20_000_000,
                max_write_bytes_per_sec: 512 * 1024 * 1024,
                write_bytes_burst: 512 * 1024 * 1024,
                max_concurrent_queries: 64,
                max_query_scanned_series: 200_000,
                max_query_memory_bytes: PROMQL_PUSHDOWN_BUDGET_BYTES,
            },
            pool_config: TabletPoolConfig {
                max_wal_segment_bytes: 4 * 1024 * 1024,
                ..TabletPoolConfig::default()
            },
            self_monitoring: SelfMonitoringConfig::default(),
        }
    }

    pub fn validate(&self) -> Result<(), String> {
        if self.node_count == 0 {
            return Err("node_count must be >= 1".to_owned());
        }
        if self.tablet_count == 0 || SLOTS_PER_GROUP % self.tablet_count != 0 {
            return Err(format!(
                "tablet_count ({}) must be >= 1 and divide {SLOTS_PER_GROUP}",
                self.tablet_count
            ));
        }
        self.pool_config
            .validate()
            .map_err(|e| format!("invalid TabletPoolConfig: {e}"))?;
        Ok(())
    }

    /// Refuses to serve the relaxed policy on a client listener outside loopback unless
    /// `allow_anonymous` is set.
    pub fn check_client_listener(&self, addr: SocketAddr) -> Result<(), String> {
        if self.auth_policy.require_route_key || self.allow_anonymous || addr.ip().is_loopback() {
            return Ok(());
        }
        Err(format!(
            "refusing anonymous HTTP access on {addr}: set require_route_key and auth_tokens_file in the tablet manifest, listen on a loopback address, or pass --allow-anonymous"
        ))
    }
}

#[cfg(test)]
#[test]
fn anonymous_client_listeners_need_loopback_or_an_explicit_opt_in() {
    let mut config = ClusterRuntimeConfig::new("unused");
    for addr in ["127.0.0.1:9201", "127.0.0.2:0", "[::1]:9201"] {
        config.check_client_listener(addr.parse().unwrap()).unwrap();
    }
    let exposed: [SocketAddr; 3] =
        ["0.0.0.0:9201", "10.0.1.11:9201", "[::]:9201"].map(|addr| addr.parse().unwrap());
    for addr in exposed {
        let err = config.check_client_listener(addr).unwrap_err();
        assert!(err.contains("--allow-anonymous"), "{err}");
    }
    config.allow_anonymous = true;
    for addr in exposed {
        config.check_client_listener(addr).unwrap();
    }
    config.allow_anonymous = false;
    config.auth_policy = AuthPolicy::strict();
    for addr in exposed {
        config.check_client_listener(addr).unwrap();
    }
}

/// Snapshot of runtime operational metrics exposed via `/metrics`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ClusterMetricsSnapshot {
    pub write_requests: u64,
    pub write_errors: u64,
    pub write_rejected: u64,
    pub samples_ingested: u64,
    pub query_requests: u64,
    pub query_errors: u64,
    pub query_cancelled: u64,
    pub storage_read_cancelled_pre_dispatch: u64,
    pub storage_read_cancelled_in_scan: u64,
    pub pushdown_queries_executed: u64,
    pub storage_rate_queries: u64,
    pub storage_window_queries: u64,
    pub fallback_queries_executed: u64,
}

#[derive(Default)]
struct ClusterAtomicMetrics {
    write_requests: AtomicU64,
    write_errors: AtomicU64,
    write_rejected: AtomicU64,
    samples_ingested: AtomicU64,
    query_requests: AtomicU64,
    query_errors: AtomicU64,
    query_cancelled: AtomicU64,
    storage_read_cancelled_pre_dispatch: AtomicU64,
    storage_read_cancelled_in_scan: AtomicU64,
    pushdown_queries_executed: AtomicU64,
    storage_rate_queries: AtomicU64,
    storage_window_queries: AtomicU64,
    fallback_queries_executed: AtomicU64,
}

/// Leaf condition variable notified whenever a storage node publishes a committed watermark
/// advance (`publish_wal_up_to` or `advance_committed_seq`). Lets concurrent reads that hit
/// the brief window between a secondary reporting `committed_seq = N` and the primary finishing
/// its unlocked commit `fsync` (while `durable_seq >= N`) wait for publication instead of
/// failing with a spurious transient 503. Never acquired while holding `pool`, `leases`, or
/// `renewal`.
struct CommitNotify {
    generation: Mutex<u64>,
    ready: parking_lot::Condvar,
}

impl CommitNotify {
    fn new() -> Self {
        Self {
            generation: Mutex::new(0),
            ready: parking_lot::Condvar::new(),
        }
    }

    fn current(&self) -> u64 {
        *self.generation.lock()
    }

    fn notify(&self) {
        let mut generation = self.generation.lock();
        *generation = generation.wrapping_add(1);
        self.ready.notify_all();
    }

    fn wait_until(&self, observed: u64, deadline: Instant) -> bool {
        let mut generation = self.generation.lock();
        while *generation == observed {
            if self.ready.wait_until(&mut generation, deadline).timed_out() {
                return *generation != observed;
            }
        }
        true
    }
}

/// Storage node state with strict lock hierarchy to guarantee deadlock freedom:
/// `renewal` -> `pool` (`RwLock`) -> `leases` (`RwLock`) -> `fences` (leaf snapshot).
/// Lease renewal reads `fences` and updates `leases` without ever acquiring `pool`.
struct StorageNode {
    rate_replies: product::RateReplies,
    pool: RwLock<PersistentTabletPool<RealFs, SystemMonoClock>>,
    fences: Arc<TabletFenceSnapshot>,
    poisoned: Arc<AtomicBool>,
    leases: RwLock<BTreeMap<TabletId, MonotonicReadLease>>,
    renewal: Mutex<()>,
    commit_notify: CommitNotify,
    /// Held shared by every WAL group from prepare to publish, and exclusively by role and
    /// catalog changes, which need the WAL quiet. A waiting exclusive holder stops new groups
    /// from starting, so it gets in once the groups in flight finish.
    wal_gate: RwLock<()>,
    /// Role and catalog changes waiting for the pool; online maintenance yields to them.
    exclusive_waiting: AtomicU64,
}

// A node-level heartbeat alone does not authorize every tablet installed on that node.
#[allow(clippy::too_many_arguments)]
fn active_primary_fields(
    snapshot: &RoutingTableSnapshot,
    group: ScopeGroupId,
    node_id: NodeId,
    tablet_id: TabletId,
    slot_range: SlotRange,
    role: TabletRole,
    installed_epoch: Epoch,
    fenced_epoch: Epoch,
) -> Option<&TabletRouteEntry> {
    let route = snapshot
        .group_topology(group)
        .ok()?
        .tablet_for_slot(SlotId(slot_range.start))
        .ok()?;
    (role == TabletRole::Primary
        && tablet_id == route.tablet_id
        && slot_range == route.slot_range
        && installed_epoch == route.epoch
        && fenced_epoch == route.epoch
        && route.primary.node_id == node_id
        && route.primary.healthy
        && route.primary.read_lease_valid)
        .then_some(route)
}

fn active_primary<'a>(
    snapshot: &'a RoutingTableSnapshot,
    group: ScopeGroupId,
    node_id: NodeId,
    fence: &TabletFenceState,
) -> Option<&'a TabletRouteEntry> {
    active_primary_fields(
        snapshot,
        group,
        node_id,
        fence.tablet_id,
        fence.slot_range,
        fence.role,
        fence.installed_epoch,
        fence.fenced_epoch,
    )
}

impl StorageNode {
    fn check_primary_ticket_snapshot(
        &self,
        ticket: &ReadExecutionTicket,
        clock: &dyn Clock,
        phase: RejectPhase,
    ) -> Result<hourwing_tablet_store::TabletFenceSnapshotEntry, ClusterHttpError> {
        let reject = |message, branch, installed| {
            ClusterHttpError::unavailable(message).rejected_at(
                phase,
                branch,
                ticket.tablet_id,
                ticket.watermark.epoch,
                installed,
            )
        };
        if self.poisoned.load(Ordering::Acquire) {
            return Err(
                ClusterHttpError::unavailable("local primary storage poisoned").write_rejection(
                    phase,
                    RejectBranch::Poisoned,
                    None,
                ),
            );
        }
        let fence = self
            .fences
            .get(ticket.tablet_id)
            .ok_or_else(|| reject("tablet fence unavailable", RejectBranch::FenceMissing, None))?;
        if fence.tablet_id != ticket.tablet_id
            || fence.role != TabletRole::Primary
            || fence.installed_epoch != ticket.watermark.epoch
            || fence.fenced_epoch != ticket.watermark.epoch
        {
            return Err(reject(
                "local primary fence changed",
                RejectBranch::FenceChanged,
                Some(fence.installed_epoch),
            ));
        }
        self.leases
            .read()
            .get(&ticket.tablet_id)
            .ok_or_else(|| {
                reject(
                    "primary lease missing",
                    RejectBranch::LeaseMissing,
                    Some(fence.installed_epoch),
                )
            })?
            .check_before_return(ticket, clock)
            .map_err(|e| {
                reject(
                    "primary lease unavailable",
                    RejectBranch::lease(&e),
                    Some(fence.installed_epoch),
                )
            })?;
        Ok(fence)
    }

    fn check_primary_ticket<'a>(
        &self,
        pool: &'a PersistentTabletPool<RealFs, SystemMonoClock>,
        ticket: &ReadExecutionTicket,
        clock: &dyn Clock,
    ) -> Result<&'a TabletFenceState, ClusterHttpError> {
        self.check_primary_ticket_at(pool, ticket, clock, None)
    }

    fn check_primary_ticket_at<'a>(
        &self,
        pool: &'a PersistentTabletPool<RealFs, SystemMonoClock>,
        ticket: &ReadExecutionTicket,
        clock: &dyn Clock,
        phase: Option<RejectPhase>,
    ) -> Result<&'a TabletFenceState, ClusterHttpError> {
        let reject = |message, branch, installed| {
            let error = ClusterHttpError::unavailable(message);
            match phase {
                Some(phase) => error.rejected_at(
                    phase,
                    branch,
                    ticket.tablet_id,
                    ticket.watermark.epoch,
                    installed,
                ),
                None => error,
            }
        };
        let fence = pool
            .tablet_fence_state(ticket.tablet_id)
            .map_err(|_| reject("tablet fence unavailable", RejectBranch::FenceMissing, None))?;
        if fence.tablet_id != ticket.tablet_id
            || fence.role != TabletRole::Primary
            || fence.installed_epoch != ticket.watermark.epoch
            || fence.fenced_epoch != ticket.watermark.epoch
        {
            return Err(reject(
                "local primary fence changed",
                RejectBranch::FenceChanged,
                Some(fence.installed_epoch),
            ));
        }
        self.leases
            .read()
            .get(&ticket.tablet_id)
            .ok_or_else(|| {
                reject(
                    "primary lease missing",
                    RejectBranch::LeaseMissing,
                    Some(fence.installed_epoch),
                )
            })?
            .check_before_return(ticket, clock)
            .map_err(|e| {
                reject(
                    "primary lease unavailable",
                    RejectBranch::lease(&e),
                    Some(fence.installed_epoch),
                )
            })?;
        Ok(fence)
    }

    fn renew_primary_leases(
        &self,
        control_plane: &dyn ControlPlaneService,
        node_id: NodeId,
        clock: &dyn Clock,
        report: impl FnOnce() -> Vec<ReplicaWatermark>,
        extra_tablets: impl Iterator<Item = (ScopeGroupId, TabletId)>,
    ) -> Result<Arc<RoutingTableSnapshot>, ClusterHttpError> {
        // Serialize watermark selection through grant installation. A parked sender
        // must never report an older installation after a newer epoch.
        // Never acquires `self.pool`: reads fence metadata from the leaf `self.fences` snapshot.
        let renewal = self.renewal.lock();
        let watermarks = report();
        let sent = clock.now();
        let grant = control_plane
            .process_heartbeat_in_memory(node_id, sent, sent, &watermarks)
            .map_err(|_| ClusterHttpError::unavailable("primary lease heartbeat failed"))?;
        if !grant.leader_quorum_valid || grant.granted_local_lease_ns == 0 {
            return Err(ClusterHttpError::unavailable(
                "primary lease renewal denied",
            ));
        }
        {
            let mut leases = self.leases.write();
            let mut first_revocation = None;
            let reported = watermarks.iter().map(|wm| (wm.group, wm.tablet));
            for (group, tid) in reported.chain(extra_tablets) {
                let fence = self
                    .fences
                    .get(tid)
                    .ok_or_else(|| ClusterHttpError::unavailable("tablet fence unavailable"))?;
                // The grant names this node as primary of the epoch, so only the local fence
                // needs to agree.
                let authorized = fence.scope_group == group
                    && fence.role == TabletRole::Primary
                    && fence.fenced_epoch == fence.installed_epoch
                    && grant
                        .granted_tablets
                        .contains(&(group, tid, fence.installed_epoch));
                if !authorized {
                    if let Some(lease) = leases.get_mut(&tid) {
                        lease.clear_grant();
                    }
                    continue;
                }
                let lease = match leases.entry(tid) {
                    std::collections::btree_map::Entry::Occupied(entry) => entry.into_mut(),
                    std::collections::btree_map::Entry::Vacant(entry) => entry.insert(
                        MonotonicReadLease::new(
                            tid,
                            fence.installed_epoch,
                            LeaseTimingConfig::default(),
                        )
                        .map_err(|_| ClusterHttpError::unavailable("invalid primary lease"))?,
                    ),
                };
                if let Err(error) = lease.install_heartbeat_grant(
                    fence.installed_epoch,
                    sent,
                    grant.granted_local_lease_ns,
                    clock,
                ) {
                    let failure = ClusterHttpError::unavailable("primary lease renewal failed");
                    if !matches!(error, ContractError::LeaseRevoked { .. }) {
                        return Err(failure);
                    }
                    // A handoff can revoke locally before the leader sees DEPART.
                    // Finish installing or clearing the other tablets' grants.
                    first_revocation.get_or_insert(failure);
                }
            }
            if let Some(error) = first_revocation {
                return Err(error);
            }
        }
        // Background heartbeats also refresh the routing cache and handoff hints.
        // Waiting for that lookup must not serialize the next grant.
        drop(renewal);
        control_plane
            .routing_snapshot(clock.now())
            .map_err(|_| ClusterHttpError::unavailable("primary lease routing unavailable"))
    }
}

/// Multi-node `RF=2` PacificA + `PersistentTabletPool<RealFs>` + `StatelessRouter` runtime.
pub struct ClusterRuntime {
    config: ClusterRuntimeConfig,
    node_role: NodeRole,
    started_at: Instant,
    clock: Arc<SystemMonoClock>,
    control_plane: Arc<dyn ControlPlaneService>,
    local_cp: Option<Arc<LocalControlPlane>>,
    product: Option<product::ProductRuntime>,
    quotas: Mutex<QuotaEnforcer>,
    nodes: BTreeMap<NodeId, Arc<StorageNode>>,
    metadata_by_scope: RwLock<BTreeMap<ScopeId, Arc<MetadataCatalog>>>,
    metadata_gate: metadata::MetadataFreezeGate,
    persist_lock: Mutex<()>,
    metrics: ClusterAtomicMetrics,
    window_planner: Arc<window_cost::Planner>,
    pub(crate) query_memory: Arc<QueryMemory>,
    exemplars: exemplars::Exemplars,
    // Set once readiness has seen every tablet served by a live, leased primary.
    serving_observed: AtomicBool,
}

/// Validated, storage-planned PromQL request parameters shared between
/// pre-admission HTTP validation and query execution so validation and
/// execution cannot drift.
pub(crate) struct PreparedPromqlQuery {
    limit: usize,
    bounds: PreparedPromBounds,
    lookback: i64,
    query: parser::ParsedQuery,
    subquery_step: i64,
}

/// Pure request, time-grid, AST, dynamic-duration, storage-matcher, and
/// real-evaluator `NeedsStorageSource` preflight validation run before slot
/// admission so invalid HTTP 400 and deterministic storage-independent HTTP 422
/// queries never displace valid queued sibling queries.
pub(crate) fn prepare_promql_query(
    params: &[(String, String)],
    is_range: bool,
) -> Result<PreparedPromqlQuery, ClusterHttpError> {
    let limit = parse_limit_param(params).map_err(|e| ClusterHttpError::parameter("limit", e))?;
    let bounds = parse_promql_bounds(params, is_range)?;
    let lookback = parse_duration_nanos_param(params, "lookback_delta")?
        .filter(|&d| d > 0)
        .map_or(PROMQL_DEFAULT_LOOKBACK_MS, |d| d / 1_000_000);
    let expression = first_param(params, "query").unwrap_or_default();
    let query = parser::parse_query(expression)
        .map_err(|e| ClusterHttpError::parameter("query", format_parse_error(&e)))?;
    let expr = query.expr();
    if is_range && !matches!(expr.type_of(), PromType::Scalar | PromType::Vector) {
        return Err(ClusterHttpError::parameter(
            "query",
            "range query requires a scalar or instant vector expression",
        ));
    }
    let preview_bounds = bounds.resolve();
    let (start, end, step) = match preview_bounds {
        PromBounds::Instant(t) => (t, t, 0),
        PromBounds::Range(timing) => timing.grid(),
    };
    let preflight_source = hourwing_promql::eval::NeedsStorageSource;
    let mut preflight = Evaluator::new(&preflight_source);
    let subquery_step = preflight.subquery_step;
    let storage_plan = plan_reads(expr, start, end, step, lookback, subquery_step)
        .map_err(ClusterHttpError::execution)?;
    // Validate every selector matcher and window through the same storage
    // compiler used at read time (catching e.g. regexes exceeding REGEX_DFA_BYTES).
    let _ = ReadSelection::promql(&storage_plan).compile(TimeRange {
        min_ts: i64::MIN,
        max_ts: i64::MAX,
    })?;
    for (prom_matchers, _) in &storage_plan.selectors {
        let _ = compile_prom_matchers_for_storage(prom_matchers)?;
    }
    let _ = plan_merged_selections(&storage_plan.selectors, storage_plan.info.len())?;
    preflight.lookback = lookback;
    preflight.max_points = PROMQL_MAX_POINTS;
    preflight.max_steps = PROMQL_MAX_STEPS;
    preflight.max_eval_steps = PROMQL_MAX_EVAL_WORK;
    match preview_bounds {
        PromBounds::Instant(t) => preflight.preflight_instant(expr, t),
        PromBounds::Range(timing) => preflight.preflight_range_with_timing(expr, timing),
    }
    .map_err(ClusterHttpError::execution)?;
    Ok(PreparedPromqlQuery {
        limit,
        bounds,
        lookback,
        query,
        subquery_step,
    })
}

impl ClusterRuntime {
    /// Opens or recovers a multi-node `RF=2` distributed tablet cluster at `config.cluster_dir`
    /// backed by a default [`LocalControlPlane`].
    pub fn open(config: ClusterRuntimeConfig) -> Result<Arc<Self>, String> {
        config.validate()?;
        std::fs::create_dir_all(&config.cluster_dir)
            .map_err(|e| format!("create cluster_dir {}: {e}", config.cluster_dir.display()))?;

        let persisted = load_persisted_cluster_meta(&config.cluster_dir)?;
        let mut initial_routes = Vec::with_capacity(persisted.routes.len());
        for (raw_rk, sid_raw) in &persisted.routes {
            let rk = RouteKey::parse_user_key(raw_rk)
                .map_err(|e| format!("corrupt persisted RouteKey {raw_rk:?}: {e}"))?;
            initial_routes.push((rk, ScopeId(*sid_raw)));
        }

        let node_ids: Vec<NodeId> = (1..=config.node_count).map(|i| NodeId(i as u64)).collect();
        let initial_specs = build_uniform_shared_specs(config.node_count, config.tablet_count)?;
        let local_cp = Arc::new(
            LocalControlPlane::new(
                &node_ids,
                &initial_specs,
                &initial_routes,
                LeaseTimingConfig::default(),
            )
            .map_err(|e| e.to_string())?,
        );
        let cp_dyn: Arc<dyn ControlPlaneService> = Arc::clone(&local_cp) as _;
        Self::open_internal(config, cp_dyn, Some(local_cp), persisted)
    }

    /// Opens or recovers a multi-node distributed tablet cluster wired to a caller-supplied
    /// [`ControlPlaneService`] (such as `OpenRaftControlPlane`).
    pub fn open_with_control_plane(
        config: ClusterRuntimeConfig,
        control_plane: Arc<dyn ControlPlaneService>,
    ) -> Result<Arc<Self>, String> {
        config.validate()?;
        std::fs::create_dir_all(&config.cluster_dir)
            .map_err(|e| format!("create cluster_dir {}: {e}", config.cluster_dir.display()))?;
        let persisted = load_persisted_cluster_meta(&config.cluster_dir)?;
        for (raw_rk, _) in &persisted.routes {
            if let Ok(rk) = RouteKey::parse_user_key(raw_rk) {
                let _ = control_plane.ensure_route_key(&rk);
            }
        }
        Self::open_internal(config, control_plane, None, persisted)
    }

    fn open_internal(
        config: ClusterRuntimeConfig,
        control_plane: Arc<dyn ControlPlaneService>,
        local_cp: Option<Arc<LocalControlPlane>>,
        persisted: PersistedClusterMeta,
    ) -> Result<Arc<Self>, String> {
        let clock = Arc::new(SystemMonoClock::new());
        let initial_specs = build_uniform_shared_specs(config.node_count, config.tablet_count)?;

        // Open and initialize all N storage nodes in parallel so macOS F_FULLFSYNC latency divides by N.
        let mut per_node_specs: BTreeMap<NodeId, Vec<(InitialTabletSpec, TabletRole)>> =
            BTreeMap::new();
        for idx in 1..=config.node_count {
            per_node_specs.insert(NodeId(idx as u64), Vec::new());
        }
        for spec in &initial_specs {
            if let Some(list) = per_node_specs.get_mut(&spec.primary) {
                list.push((spec.clone(), TabletRole::Primary));
            }
            if let Some(sec_node) = spec.secondary {
                if let Some(list) = per_node_specs.get_mut(&sec_node) {
                    list.push((spec.clone(), TabletRole::Secondary));
                }
            }
        }

        // Pre-check any existing control-plane committed watermarks so a wiped replacement disk is
        // never auto-enrolled as a full-coverage active Primary/Secondary at an already-advanced tablet.
        let mut known_committed_by_tablet: BTreeMap<(ScopeGroupId, TabletId), TabletSeq> =
            BTreeMap::new();
        if let Ok(existing_snap) = control_plane.routing_snapshot(clock.now()) {
            for spec in &initial_specs {
                if let Ok(group) = existing_snap.group_topology(spec.scope_group) {
                    if let Some(entry) = group
                        .tablets()
                        .iter()
                        .find(|t| t.tablet_id == spec.tablet_id)
                    {
                        let mut max_seq = entry.primary.committed_seq;
                        if let Some(sec) = &entry.secondary {
                            max_seq = max_seq.max(sec.committed_seq);
                        }
                        if max_seq > TabletSeq::ZERO {
                            known_committed_by_tablet
                                .insert((spec.scope_group, spec.tablet_id), max_seq);
                        }
                    }
                }
            }
        }

        // Stage A: Open all N storage pools in parallel without auto-registering missing tablets,
        // so we can observe committed history on surviving peer disks before registering blanks.
        type OpenedPool = (
            NodeId,
            PersistentTabletPool<RealFs, SystemMonoClock>,
            Vec<(InitialTabletSpec, TabletRole)>,
        );
        let opened_pools: Vec<Result<OpenedPool, String>> = std::thread::scope(|scope| {
            let mut handles = Vec::with_capacity(per_node_specs.len());
            for (node_id, assigned) in per_node_specs {
                let node_dir = config.cluster_dir.join(format!("node-{}", node_id.0));
                let node_clock = Arc::clone(&clock);
                let mut pool_cfg = config.pool_config;
                let pools = config.node_count.max(1);
                pool_cfg.page_cache_bytes = config.memory.page_bytes() / pools;
                pool_cfg.label_cache_bytes = Some(config.memory.label_bytes() / pools);
                handles.push(scope.spawn(move || {
                    std::fs::create_dir_all(&node_dir)
                        .map_err(|e| format!("create {}: {e}", node_dir.display()))?;
                    let pool = PersistentTabletPool::open(
                        RealFs::default(),
                        &node_dir,
                        Arc::clone(&node_clock),
                        pool_cfg,
                    )
                    .map_err(|e| format!("open pool {}: {e}", node_dir.display()))?;
                    Ok((node_id, pool, assigned))
                }));
            }
            handles
                .into_iter()
                .map(|h| {
                    h.join()
                        .unwrap_or_else(|_| Err("storage node init thread panicked".to_owned()))
                })
                .collect()
        });

        let mut pools_to_finalize = Vec::with_capacity(opened_pools.len());
        for item in opened_pools {
            let (node_id, pool, assigned) = item?;
            for (spec, _) in &assigned {
                if let Ok(fence) = pool.tablet_fence_state(spec.tablet_id) {
                    let seen = fence.committed_seq;
                    if seen > TabletSeq::ZERO {
                        let slot = known_committed_by_tablet
                            .entry((spec.scope_group, spec.tablet_id))
                            .or_insert(TabletSeq::ZERO);
                        if seen > *slot {
                            *slot = seen;
                        }
                    }
                }
            }
            pools_to_finalize.push((node_id, pool, assigned));
        }

        type OpenedNode = (
            NodeId,
            Arc<StorageNode>,
            Vec<(ScopeGroupId, TabletId, Epoch, TabletSeq, CoverageManifest)>,
        );

        let opened_results: Vec<Result<OpenedNode, String>> = std::thread::scope(|scope| {
            let mut handles = Vec::with_capacity(pools_to_finalize.len());
            let known_ref = &known_committed_by_tablet;
            for (node_id, mut pool, assigned) in pools_to_finalize {
                handles.push(scope.spawn(move || -> Result<OpenedNode, String> {
                    let mut states = Vec::with_capacity(assigned.len());

                    for (spec, role) in assigned {
                        let needs_register = matches!(
                            pool.tablet_fence_state(spec.tablet_id),
                            Err(ContractError::UnknownTablet(_))
                        );
                        if needs_register {
                            let peer_has_history = known_ref
                                .get(&(spec.scope_group, spec.tablet_id))
                                .is_some_and(|&seq| seq > TabletSeq::ZERO);
                            // A blank disk replacing a member of an already-committed tablet must
                            // stay non-serving (Learner) until explicitly re-enrolled and backfilled.
                            let effective_role = if peer_has_history {
                                TabletRole::Learner
                            } else {
                                role
                            };
                            let cov = CoverageManifest::new_full(
                                spec.scope_group,
                                spec.tablet_id,
                                spec.slot_range,
                                spec.epoch,
                            );
                            pool.register_tablet(TabletRegistration::standard(
                                spec.scope_group,
                                spec.tablet_id,
                                spec.slot_range,
                                spec.epoch,
                                effective_role,
                                cov,
                            ))
                            .map_err(|e| {
                                format!("register {:?} on {:?}: {e}", spec.tablet_id, node_id)
                            })?;
                        } else if let Ok(existing_fence) =
                            pool.tablet_fence_state(spec.tablet_id).cloned()
                        {
                            let lagging_behind_cluster = known_ref
                                .get(&(spec.scope_group, spec.tablet_id))
                                .is_some_and(|&known_seq| {
                                    existing_fence.durable_seq < known_seq
                                        || existing_fence.committed_seq < known_seq
                                });
                            if lagging_behind_cluster
                                && matches!(
                                    existing_fence.role,
                                    TabletRole::Primary | TabletRole::Secondary
                                )
                            {
                                let clamp = ReadWatermark::new(
                                    existing_fence.installed_epoch,
                                    existing_fence.committed_seq,
                                );
                                pool.mark_retained_source(spec.tablet_id, Some(clamp))
                                    .map_err(|e| {
                                        format!(
                                            "demote lagging {:?} on {:?}: {e}",
                                            spec.tablet_id, node_id
                                        )
                                    })?;
                            }
                        }

                        let fence = pool
                            .tablet_fence_state(spec.tablet_id)
                            .map_err(|e| e.to_string())?
                            .clone();
                        let cov = pool
                            .tablet_coverage(spec.tablet_id)
                            .map_err(|e| e.to_string())?
                            .clone();
                        states.push((
                            spec.scope_group,
                            spec.tablet_id,
                            fence.installed_epoch,
                            fence.committed_seq,
                            cov,
                        ));
                    }

                    let fences = pool.fence_snapshot();
                    let poisoned = pool.poisoned_handle();
                    let node = Arc::new(StorageNode {
                        rate_replies: Default::default(),
                        pool: RwLock::new(pool),
                        fences,
                        poisoned,
                        leases: RwLock::new(BTreeMap::new()),
                        renewal: Mutex::new(()),
                        commit_notify: CommitNotify::new(),
                        wal_gate: RwLock::new(()),
                        exclusive_waiting: AtomicU64::new(0),
                    });
                    Ok((node_id, node, states))
                }));
            }

            handles
                .into_iter()
                .map(|h| {
                    h.join()
                        .unwrap_or_else(|_| Err("storage node init thread panicked".to_owned()))
                })
                .collect()
        });

        let mut nodes = BTreeMap::new();
        for item in opened_results {
            let (node_id, node, states) = item?;
            let mut watermarks = Vec::with_capacity(states.len());
            for (group_id, tid, epoch, committed_seq, cov) in states {
                if let Some(lcp) = &local_cp {
                    lcp.sync_replica_state(group_id, tid, node_id, epoch, committed_seq, cov);
                }
                watermarks.push(ReplicaWatermark {
                    group: group_id,
                    tablet: tid,
                    committed: committed_seq.0,
                    epoch,
                });
            }
            let _ = node.renew_primary_leases(
                control_plane.as_ref(),
                node_id,
                clock.as_ref(),
                || watermarks,
                std::iter::empty(),
            );
            nodes.insert(node_id, node);
        }

        let initial_snapshot = control_plane
            .routing_snapshot(clock.now())
            .map_err(|e| format!("initial routing_snapshot: {e}"))?;
        Ok(Self::assemble(
            config,
            NodeRole::All,
            control_plane,
            clock,
            nodes,
            persisted,
            initial_snapshot,
            local_cp,
            None,
        ))
    }

    #[allow(clippy::too_many_arguments)]
    fn assemble(
        config: ClusterRuntimeConfig,
        node_role: NodeRole,
        control_plane: Arc<dyn ControlPlaneService>,
        clock: Arc<SystemMonoClock>,
        nodes: BTreeMap<NodeId, Arc<StorageNode>>,
        persisted: PersistedClusterMeta,
        _initial_snapshot: Arc<RoutingTableSnapshot>,
        local_cp: Option<Arc<LocalControlPlane>>,
        product: Option<product::ProductRuntime>,
    ) -> Arc<Self> {
        let quotas = QuotaEnforcer::new(config.quota_limits);

        let mut metadata_map: BTreeMap<ScopeId, Arc<MetadataCatalog>> = BTreeMap::new();
        for (scope_raw, fam_map) in persisted.metadata_by_scope {
            let mut cat = MetadataCatalog::default();
            for (family, records) in fam_map {
                for rec in records {
                    cat.insert(MetricMetadata {
                        family: &family,
                        kind: leak_or_static_metric_kind(&rec.kind),
                        help: &rec.help,
                        unit: &rec.unit,
                    });
                }
            }
            metadata_map.insert(ScopeId(scope_raw), Arc::new(cat));
        }

        Arc::new(Self {
            query_memory: QueryMemory::new(config.memory.query_bytes()),
            exemplars: exemplars::Exemplars::new(),
            config,
            node_role,
            started_at: Instant::now(),
            clock,
            control_plane,
            local_cp,
            product,
            quotas: Mutex::new(quotas),
            nodes,
            metadata_by_scope: RwLock::new(metadata_map),
            metadata_gate: metadata::MetadataFreezeGate::default(),
            persist_lock: Mutex::new(()),
            metrics: ClusterAtomicMetrics::default(),
            window_planner: Arc::default(),
            serving_observed: AtomicBool::new(false),
        })
    }

    pub(crate) fn has_local_admin_routes(&self) -> bool {
        self.product.is_none()
    }

    #[inline]
    pub const fn node_role(&self) -> NodeRole {
        self.node_role
    }

    #[inline]
    pub const fn self_monitoring_config(&self) -> SelfMonitoringConfig {
        self.config.self_monitoring
    }

    #[inline]
    pub(crate) const fn config(&self) -> &ClusterRuntimeConfig {
        &self.config
    }

    #[inline]
    pub fn uptime_seconds(&self) -> u64 {
        self.started_at.elapsed().as_secs()
    }

    #[inline]
    pub fn product_node_id(&self) -> Option<u64> {
        self.product.as_ref().map(|p| p.rpc.id)
    }

    pub fn process_resident_memory_bytes() -> Option<u64> {
        #[cfg(target_os = "linux")]
        {
            let status = std::fs::read_to_string("/proc/self/status").ok()?;
            let mut rss = status
                .lines()
                .find_map(|line| line.strip_prefix("VmRSS:"))?
                .split_ascii_whitespace();
            let kib = rss.next()?.parse::<u64>().ok()?;
            if rss.next()? != "kB" {
                return None;
            }
            kib.checked_mul(1024)
        }
        #[cfg(not(target_os = "linux"))]
        {
            None
        }
    }

    pub fn host_vcpus() -> u64 {
        std::thread::available_parallelism()
            .map(|n| n.get() as u64)
            .unwrap_or(1)
    }

    pub fn host_memory_total_bytes() -> Option<u64> {
        #[cfg(target_os = "linux")]
        {
            let meminfo = std::fs::read_to_string("/proc/meminfo").ok()?;
            let mut fields = meminfo
                .lines()
                .find_map(|line| line.strip_prefix("MemTotal:"))?
                .split_ascii_whitespace();
            let kib = fields.next()?.parse::<u64>().ok()?;
            kib.checked_mul(1024)
        }
        #[cfg(target_os = "macos")]
        {
            static TOTAL: std::sync::OnceLock<Option<u64>> = std::sync::OnceLock::new();
            *TOTAL.get_or_init(|| {
                let output = std::process::Command::new("/usr/sbin/sysctl")
                    .args(["-n", "hw.memsize"])
                    .output()
                    .ok()?;
                if !output.status.success() {
                    return None;
                }
                std::str::from_utf8(&output.stdout)
                    .ok()?
                    .trim()
                    .parse()
                    .ok()
            })
        }
        #[cfg(not(any(target_os = "linux", target_os = "macos")))]
        {
            None
        }
    }

    pub fn host_hardware_info() -> serde_json::Value {
        let vcpus = Self::host_vcpus();
        let memory_total_bytes = Self::host_memory_total_bytes();
        let (cpu_model, cpu_vendor) = {
            #[cfg(target_os = "linux")]
            {
                let cpuinfo = std::fs::read_to_string("/proc/cpuinfo").unwrap_or_default();
                let mut model: Option<String> = None;
                let mut vendor: Option<String> = None;
                for line in cpuinfo.lines() {
                    if let Some((k, val)) = line.split_once(':') {
                        let key = k.trim();
                        if model.is_none() && key == "model name" {
                            model = Some(val.trim().to_owned());
                        } else if vendor.is_none() && key == "vendor_id" {
                            vendor = Some(val.trim().to_owned());
                        }
                        if model.is_some() && vendor.is_some() {
                            break;
                        }
                    }
                }
                (model, vendor)
            }
            #[cfg(not(target_os = "linux"))]
            {
                (None::<String>, None::<String>)
            }
        };
        json!({
            "vcpus": vcpus,
            "memory_total_bytes": memory_total_bytes,
            "cpu_model": cpu_model,
            "cpu_vendor": cpu_vendor,
            "arch": std::env::consts::ARCH,
        })
    }

    #[inline]
    pub fn node_count(&self) -> usize {
        self.product
            .as_ref()
            .map_or(self.config.node_count, |product| {
                product.rpc.addresses().len()
            })
    }

    #[inline]
    pub const fn tablet_count(&self) -> u16 {
        self.config.tablet_count
    }

    /// Single-node mode keeps one replica of every tablet: one local `fdatasync` acknowledges a
    /// write, and losing that disk loses acknowledged writes.
    #[inline]
    pub const fn single_replica(&self) -> bool {
        self.config.node_count == 1
    }

    #[inline]
    pub fn cluster_dir(&self) -> &Path {
        &self.config.cluster_dir
    }

    #[inline]
    pub(crate) fn retention_period_ms(&self) -> Option<u64> {
        self.config.pool_config.retention_period_ms
    }

    #[inline]
    pub fn control_plane(&self) -> &Arc<dyn ControlPlaneService> {
        &self.control_plane
    }

    pub fn record_write_request(&self) {
        self.metrics.write_requests.fetch_add(1, Ordering::Relaxed);
    }

    pub fn record_write_rejected(&self) {
        self.metrics.write_rejected.fetch_add(1, Ordering::Relaxed);
    }

    pub fn record_write_error(&self) {
        self.metrics.write_errors.fetch_add(1, Ordering::Relaxed);
    }

    pub(crate) fn append_exemplar_metrics(&self, out: &mut String) {
        self.exemplars.append_metrics(out);
    }

    pub fn record_query_request(&self) {
        self.metrics.query_requests.fetch_add(1, Ordering::Relaxed);
    }

    pub fn record_query_error(&self) {
        self.metrics.query_errors.fetch_add(1, Ordering::Relaxed);
    }

    pub fn record_query_cancelled(&self) {
        self.metrics.query_cancelled.fetch_add(1, Ordering::Relaxed);
    }

    pub(crate) fn record_storage_read_cancelled_pre_dispatch(&self) {
        self.metrics
            .storage_read_cancelled_pre_dispatch
            .fetch_add(1, Ordering::Relaxed);
    }

    pub(crate) fn record_storage_read_cancelled_in_scan(&self) {
        self.metrics
            .storage_read_cancelled_in_scan
            .fetch_add(1, Ordering::Relaxed);
    }

    pub fn metrics_snapshot(&self) -> ClusterMetricsSnapshot {
        let rpc_pre_dispatch = self
            .product
            .as_ref()
            .map_or(0, |p| p.rpc.read_cancelled_before_dispatch());
        ClusterMetricsSnapshot {
            write_requests: self.metrics.write_requests.load(Ordering::Relaxed),
            write_errors: self.metrics.write_errors.load(Ordering::Relaxed),
            write_rejected: self.metrics.write_rejected.load(Ordering::Relaxed),
            samples_ingested: self.metrics.samples_ingested.load(Ordering::Relaxed),
            query_requests: self.metrics.query_requests.load(Ordering::Relaxed),
            query_errors: self.metrics.query_errors.load(Ordering::Relaxed),
            query_cancelled: self.metrics.query_cancelled.load(Ordering::Relaxed),
            storage_read_cancelled_pre_dispatch: self
                .metrics
                .storage_read_cancelled_pre_dispatch
                .load(Ordering::Relaxed)
                + rpc_pre_dispatch,
            storage_read_cancelled_in_scan: self
                .metrics
                .storage_read_cancelled_in_scan
                .load(Ordering::Relaxed),
            pushdown_queries_executed: self
                .metrics
                .pushdown_queries_executed
                .load(Ordering::Relaxed),
            storage_rate_queries: self.metrics.storage_rate_queries.load(Ordering::Relaxed),
            storage_window_queries: self.metrics.storage_window_queries.load(Ordering::Relaxed),
            fallback_queries_executed: self
                .metrics
                .fallback_queries_executed
                .load(Ordering::Relaxed),
        }
    }

    pub fn is_storage_poisoned(&self) -> bool {
        self.nodes
            .values()
            .any(|node| node.poisoned.load(Ordering::Acquire))
    }

    pub fn health_check(&self) -> Result<(), String> {
        for (nid, node) in &self.nodes {
            if node.pool.read().is_poisoned() {
                return Err(format!("storage node {nid:?} is fail-stop poisoned"));
            }
        }
        if self.product_maintenance_failed() {
            return Err("storage background maintenance failed".into());
        }
        Ok(())
    }

    /// Readiness check for Kubernetes / load-balancer probes (`/-/ready`).
    ///
    /// Fails closed if local storage is poisoned, maintenance has failed, or the control-plane
    /// routing catalog / Raft leader is unreachable in product mode. A product process also stays
    /// unready until it has observed every tablet served by a healthy primary holding a valid
    /// lease, which covers catalog bootstrap, first heartbeats and the post-election lease
    /// silence. That gate latches, so a later failover does not withdraw every healthy process.
    pub fn readiness_check(&self) -> Result<(), String> {
        self.health_check()?;
        if self.product.is_none() {
            return Ok(());
        }
        let snapshot = self.refresh_snapshot().map_err(|err| err.message)?;
        if self.serving_observed.load(Ordering::Acquire) {
            return Ok(());
        }
        let (mut total, mut waiting) = (0usize, 0usize);
        for group in snapshot.scope_group_ids() {
            let topology = snapshot
                .group_topology(group)
                .map_err(|err| err.to_string())?;
            for route in topology.tablets() {
                total += 1;
                if !(route.primary.healthy && route.primary.read_lease_valid) {
                    waiting += 1;
                }
            }
        }
        if total == 0 {
            return Err("waiting for the control-plane catalog bootstrap".into());
        }
        if waiting > 0 {
            return Err(format!(
                "waiting for primary leases on {waiting} of {total} tablets"
            ));
        }
        self.serving_observed.store(true, Ordering::Release);
        Ok(())
    }

    /// Cleanly flushes cluster metadata and verifies storage health on shutdown.
    pub fn close(&self) -> Result<(), String> {
        if self.node_role == NodeRole::Gateway {
            return Ok(());
        }
        self.persist_cluster_meta()?;
        self.health_check()
    }

    /// Emits one internal self-monitoring snapshot into the isolated [`SELF_MONITORING_ROUTE_KEY`]
    /// (`hourwing-internal`) scope via the cluster's own RF=2 remote-write pipeline.
    pub fn emit_self_monitoring_sample(&self, instance: &str) -> Result<usize, String> {
        let ts_ms = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_err(|e| format!("system clock before UNIX_EPOCH: {e}"))?
            .as_millis() as i64;
        let m = self.metrics_snapshot();
        let role_label = self.node_role.as_str();
        let node_label = match (&self.product, self.node_role) {
            (_, NodeRole::Gateway) => "gateway".to_owned(),
            (Some(p), _) => format!("node-{}", p.rpc.id),
            (None, _) => "local".to_owned(),
        };

        let mut samples: Vec<(&str, f64)> = vec![
            ("hourwing_self_up", 1.0),
            ("hourwing_self_uptime_seconds", self.uptime_seconds() as f64),
            (
                "hourwing_self_write_requests_total",
                m.write_requests as f64,
            ),
            ("hourwing_self_write_errors_total", m.write_errors as f64),
            (
                "hourwing_self_write_rejected_total",
                m.write_rejected as f64,
            ),
            (
                "hourwing_self_samples_ingested_total",
                m.samples_ingested as f64,
            ),
            (
                "hourwing_self_query_requests_total",
                m.query_requests as f64,
            ),
            ("hourwing_self_query_errors_total", m.query_errors as f64),
            (
                "hourwing_self_pushdown_queries_total",
                m.pushdown_queries_executed as f64,
            ),
            (
                "hourwing_self_storage_poisoned",
                f64::from(u8::from(self.is_storage_poisoned())),
            ),
        ];

        if let Some(rss) = Self::process_resident_memory_bytes() {
            samples.push(("hourwing_self_rss_bytes", rss as f64));
        }

        if let Some(product) = &self.product {
            if self.node_role.has_storage() {
                let maint = *product.maintenance.lock();
                samples.push(("hourwing_self_compactions_total", maint.compactions as f64));
                samples.push((
                    "hourwing_self_expired_parts_total",
                    maint.expired_parts as f64,
                ));
                samples.push((
                    "hourwing_self_wal_segments_unlinked_total",
                    maint.wal_segments_unlinked as f64,
                ));
                samples.push((
                    "hourwing_self_checkpoint_rows_total",
                    maint.checkpoint_rows as f64,
                ));
                let (staging_rows, closed_wals) = product.maintenance_backlog.snapshot();
                samples.push(("hourwing_self_pending_staging_rows", staging_rows as f64));
                samples.push(("hourwing_self_closed_wal_segments", closed_wals as f64));
                samples.push((
                    "hourwing_self_active_series",
                    product.maintenance_backlog.active_series() as f64,
                ));
                if let Some(disk) = &product.local_disk {
                    let (_, level, report) = disk.snapshot();
                    samples.push((
                        "hourwing_self_disk_watermark_state",
                        f64::from(level.as_u8()),
                    ));
                    if let Some(r) = report {
                        samples.push(("hourwing_self_disk_used_percent", r.used_percent()));
                    }
                }
                if let Some(draining_fn) = &product.local_draining {
                    samples.push((
                        "hourwing_self_node_draining",
                        f64::from(u8::from(draining_fn())),
                    ));
                }
            }
            if let Some(raft_fn) = &product.raft_status {
                let raft = raft_fn();
                let is_leader = raft
                    .get("leader")
                    .and_then(serde_json::Value::as_u64)
                    .is_some_and(|leader| leader == product.rpc.id);
                samples.push((
                    "hourwing_self_raft_is_leader",
                    f64::from(u8::from(is_leader)),
                ));
            }
        }

        let mut raw_pb = Vec::with_capacity(samples.len() * 96);
        for &(metric_name, value) in &samples {
            // Labels MUST be strictly sorted by name: __name__ < instance < node < role.
            let labels = [
                ("__name__", metric_name),
                ("instance", instance),
                ("node", node_label.as_str()),
                ("role", role_label),
            ];
            encode_series(
                &mut raw_pb,
                &labels,
                &[RemoteSample {
                    value,
                    timestamp: ts_ms,
                }],
            );
        }
        let compressed = snappy_compress(&raw_pb);
        let uri = format!("/r/{SELF_MONITORING_ROUTE_KEY}/api/v1/write");
        // Keep internal collection out of client handoff samples.
        let mut timing = WriteTiming::disabled();
        // Only this process-local collector may select its fixed route without an HTTP token.
        let (auth, snapshot) = self
            .authorize_write_with_policy(
                &uri,
                &[],
                &AuthPolicy::relaxed(),
                WriteProtocol::V1,
                &raw_pb,
                &mut timing,
            )
            .map_err(|err| err.message)?;
        let written = self
            .ingest_authorized_write(
                auth,
                snapshot,
                WriteProtocol::V1,
                &compressed,
                &raw_pb,
                &mut timing,
            )
            .map_err(|e| e.message)?;
        Ok(written.floats)
    }

    /// Aggregates cluster topology, Raft consensus state, per-node live telemetry,
    /// RF=2 tablet placements/watermarks, registered RouteKeys, and runtime counters
    /// for `GET /api/v1/status/cluster`, `hourwing status`, and the native `/console/` UI.
    fn execute_node_admin(
        &self,
        req: crate::control_plane::socket::NodeAdminRequest,
    ) -> Result<serde_json::Value, ClusterHttpError> {
        let Some(admin) = self.product.as_ref().and_then(|p| p.node_admin.as_ref()) else {
            return Err(ClusterHttpError::bad_data(
                "cluster node admin operations require multi-process product mode",
            ));
        };
        admin(req).map_err(|err| match err {
            ControlPlaneError::InvalidMutation(msg)
                if msg.contains("stale voter relocation precondition") =>
            {
                ClusterHttpError::new(409, "conflict", msg, true)
            }
            ControlPlaneError::InvalidMutation(msg) => ClusterHttpError::bad_data(msg),
            ControlPlaneError::NotLeader { .. }
            | ControlPlaneError::QuorumUnavailable(_)
            | ControlPlaneError::SilenceWindowActive { .. }
            | ControlPlaneError::OldPrimaryLeaseActive { .. } => {
                ClusterHttpError::unavailable(err.to_string())
            }
            ControlPlaneError::Internal(msg) => ClusterHttpError::internal(msg),
        })
    }

    pub(crate) fn set_node_drain(
        &self,
        node_id: u64,
        draining: bool,
    ) -> Result<serde_json::Value, ClusterHttpError> {
        self.execute_node_admin(crate::control_plane::socket::NodeAdminRequest::SetDrain {
            node_id,
            draining,
        })
    }

    pub(crate) fn remove_storage_node(
        &self,
        node_id: u64,
    ) -> Result<serde_json::Value, ClusterHttpError> {
        self.execute_node_admin(crate::control_plane::socket::NodeAdminRequest::RemoveNode {
            node_id,
        })
    }

    pub(crate) fn relocate_voter(
        &self,
        old_voter: u64,
        new_voter: u64,
        expected_membership_log_id: Option<crate::control_plane::CpLogId>,
        expected_voters: BTreeSet<u64>,
    ) -> Result<serde_json::Value, ClusterHttpError> {
        self.execute_node_admin(
            crate::control_plane::socket::NodeAdminRequest::RelocateVoterV2 {
                old_voter,
                new_voter,
                expected_membership_log_id,
                expected_voters,
            },
        )
    }

    fn best_raft_status_peer(
        peer_statuses: &BTreeMap<u64, Option<serde_json::Value>>,
    ) -> Option<(u64, u64, u64, &serde_json::Value)> {
        type RaftStatusRank = (u64, bool, u64);
        type BestRaftPeer<'a> = (RaftStatusRank, u64, u64, u64, &'a serde_json::Value);
        let mut best: Option<BestRaftPeer<'_>> = None;
        for (&peer_id, st_opt) in peer_statuses {
            let Some(raft) = st_opt.as_ref().and_then(|st| st.get("raft")) else {
                continue;
            };
            let Some(leader) = raft.get("leader").and_then(serde_json::Value::as_u64) else {
                continue;
            };
            let term = raft
                .get("term")
                .and_then(serde_json::Value::as_u64)
                .unwrap_or(0);
            let catalog_ver = raft
                .get("catalog_version")
                .and_then(serde_json::Value::as_u64)
                .unwrap_or(0);
            let rank = (term, leader == peer_id, catalog_ver);
            if best.is_none_or(|(prev_rank, _, _, _, _)| rank > prev_rank) {
                best = Some((rank, peer_id, leader, catalog_ver, raft));
            }
        }
        best.map(|(_, peer_id, leader, catalog_ver, raft)| (peer_id, leader, catalog_ver, raft))
    }

    fn select_plan_status_source<'a>(
        peer_statuses: &'a BTreeMap<u64, Option<serde_json::Value>>,
        atomic_source: Option<(u64, &'a serde_json::Value)>,
    ) -> Option<(u64, Option<u64>, &'a serde_json::Value)> {
        // When routing came from an atomic leader `STATUS` response, lock plan metadata strictly
        // to that exact `(peer_id, response)` so a concurrent step-down can never splice routing
        // from node A with plan fields from node B.
        if let Some((peer_id, st)) = atomic_source {
            let raft = st.get("raft")?;
            let leader = raft.get("leader").and_then(serde_json::Value::as_u64);
            return Some((peer_id, leader, raft));
        }
        Self::best_raft_status_peer(peer_statuses)
            .map(|(peer_id, leader, _, raft)| (peer_id, Some(leader), raft))
    }

    pub(crate) fn active_expansion_is_legacy_untracked(expansion: &serde_json::Value) -> bool {
        expansion.as_object().is_some_and(|obj| {
            obj.get("legacy_untracked")
                .and_then(serde_json::Value::as_bool)
                .unwrap_or(false)
                || obj
                    .get("plan_id")
                    .and_then(serde_json::Value::as_u64)
                    .is_none()
        })
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) fn compute_plan_snapshot_consistent(
        routing_source_node: Option<u64>,
        routing_catalog_version: u64,
        routing_applied_log_id: Option<&crate::control_plane::CpLogId>,
        plan_source_node: Option<u64>,
        plan_metadata_present: bool,
        plan_catalog_version: Option<u64>,
        plan_applied_log_id: Option<&crate::control_plane::CpLogId>,
        active_expansion_legacy_untracked: bool,
    ) -> bool {
        routing_catalog_version > 0
            && plan_metadata_present
            && !active_expansion_legacy_untracked
            && routing_source_node.is_some()
            && routing_source_node == plan_source_node
            && plan_catalog_version == Some(routing_catalog_version)
            && routing_applied_log_id.is_some()
            && routing_applied_log_id == plan_applied_log_id
    }

    pub fn cluster_status_json(&self) -> serde_json::Value {
        let mut peer_statuses = self
            .product
            .as_ref()
            .map(|product| self.collect_product_peer_statuses(product));
        let mut routing_applied_log_id: Option<crate::control_plane::CpLogId> = None;
        let mut routing_source_node: Option<u64> = None;
        let mut atomic_status_source: Option<(u64, serde_json::Value)> = None;
        let mut snap: Option<Arc<RoutingTableSnapshot>> = None;

        // Fetch an atomic `(routing_snapshot, routing_applied_log_id, raft_status)` pair
        // from the active leader via `STATUS` so routing tablets and placement-plan metadata
        // bind to the exact same `(source_node, catalog_version, applied_log_id)` without
        // altering `RoutingState` or `CpReplicatedCatalog` wire formats.
        if let (Some(product), Some(statuses)) = (&self.product, peer_statuses.as_mut()) {
            for _ in 0..2 {
                let Some((best_peer, _, _, _)) = Self::best_raft_status_peer(statuses) else {
                    break;
                };
                match self.fetch_single_product_peer_status_with_routing(product, best_peer) {
                    Some((updated, Some((atomic_snap, atomic_log_id)))) => {
                        atomic_status_source = Some((best_peer, updated.clone()));
                        statuses.insert(best_peer, Some(updated));
                        snap = Some(atomic_snap);
                        routing_applied_log_id = atomic_log_id;
                        routing_source_node = Some(best_peer);
                        break;
                    }
                    Some((updated, None)) => {
                        statuses.insert(best_peer, Some(updated));
                    }
                    None => break,
                }
            }
            if snap.is_none() {
                snap = self
                    .control_plane
                    .current_routing_snapshot(self.clock.now())
                    .or_else(|_| self.control_plane.routing_snapshot(self.clock.now()))
                    .ok();
            }
        } else {
            snap = self.refresh_snapshot().ok();
        }

        let self_metrics = self.metrics_snapshot();
        let self_healthy = self.health_check().is_ok();
        let self_poisoned = self.is_storage_poisoned();
        let sm_cfg = self.config.self_monitoring;

        let self_host = Self::host_hardware_info();
        let self_info = json!({
            "node_id": self.product.as_ref().map_or(0, |p| p.rpc.id),
            "role": self.node_role.as_str(),
            "pid": std::process::id(),
            "uptime_seconds": self.uptime_seconds(),
            "rss_bytes": Self::process_resident_memory_bytes(),
            "host": self_host,
            "healthy": self_healthy,
            "storage_poisoned": self_poisoned,
            "retention_period_ms": self.retention_period_ms(),
            "self_monitoring": {
                "enabled": sm_cfg.enabled,
                "route_key": SELF_MONITORING_ROUTE_KEY,
                "interval_ms": sm_cfg.interval_ms,
            },
            "metrics": {
                "write_requests": self_metrics.write_requests,
                "write_errors": self_metrics.write_errors,
                "write_rejected": self_metrics.write_rejected,
                "samples_ingested": self_metrics.samples_ingested,
                "query_requests": self_metrics.query_requests,
                "query_errors": self_metrics.query_errors,
                "pushdown_queries_executed": self_metrics.pushdown_queries_executed,
                "fallback_queries_executed": self_metrics.fallback_queries_executed,
            }
        });

        let mut tablets_json = Vec::new();
        let mut primary_counts: BTreeMap<u64, usize> = BTreeMap::new();
        let mut secondary_counts: BTreeMap<u64, usize> = BTreeMap::new();
        let mut snap_node_health: BTreeMap<u64, bool> = BTreeMap::new();
        let mut routes_json = Vec::new();
        let mut catalog_version = 0u64;

        if let Some(ref s) = snap {
            catalog_version = s.catalog_version();
            for group_id in s.scope_group_ids() {
                if let Ok(topo) = s.group_topology(group_id) {
                    for entry in topo.tablets() {
                        *primary_counts.entry(entry.primary.node_id.0).or_default() += 1;
                        snap_node_health
                            .entry(entry.primary.node_id.0)
                            .and_modify(|h| *h &= entry.primary.healthy)
                            .or_insert(entry.primary.healthy);
                        if let Some(ref sec) = entry.secondary {
                            *secondary_counts.entry(sec.node_id.0).or_default() += 1;
                            snap_node_health
                                .entry(sec.node_id.0)
                                .and_modify(|h| *h &= sec.healthy)
                                .or_insert(sec.healthy);
                        }
                        tablets_json.push(json!({
                            "scope_group": entry.scope_group.0,
                            "tablet_id": entry.tablet_id.0,
                            "slot_start": entry.slot_range.start,
                            "slot_end": entry.slot_range.end_inclusive,
                            "epoch": entry.epoch.0,
                            "primary_node": entry.primary.node_id.0,
                            "primary_healthy": entry.primary.healthy,
                            "primary_caught_up": entry.primary.coverage.is_fully_caught_up(),
                            "primary_lease_valid": entry.primary.read_lease_valid,
                            "primary_committed_seq": entry.primary.committed_seq.0,
                            "secondary_node": entry.secondary.as_ref().map(|r| r.node_id.0),
                            "secondary_healthy": entry.secondary.as_ref().map(|r| r.healthy),
                            "secondary_caught_up": entry.secondary.as_ref().map(|replica| replica.coverage.is_fully_caught_up()),
                            "secondary_backfill_started": entry.secondary.as_ref().map(|replica| replica.backfill_started),
                            "secondary_committed_seq": entry.secondary.as_ref().map(|r| r.committed_seq.0),
                        }));
                    }
                }
            }
            for sid in s.directory().all_user_scopes() {
                if let Some(rk) = s.resolve_route_key(sid) {
                    routes_json.push(json!({
                        "route_key": rk.as_str(),
                        "scope_id": sid.0,
                    }));
                }
            }
        }
        tablets_json.sort_by_key(|t| {
            (
                t["scope_group"].as_u64().unwrap_or(0),
                t["tablet_id"].as_u64().unwrap_or(0),
            )
        });

        let (cluster_name, mode, raft_json, nodes_json, summary_json) = if let Some(product) =
            &self.product
        {
            let peer_statuses = peer_statuses.unwrap_or_default();
            let mut raft_leader: Option<u64> = None;
            let mut raft_term: Option<u64> = None;
            let mut cluster_version = json!(null);
            let mut raft_members = crate::product::genesis_voters(self.config.node_count).to_vec();
            let mut raft_learners = Vec::<u64>::new();
            let mut expansion = json!(null);
            let mut last_plan_id = json!(0);
            let mut last_completed_plan = json!(null);
            let mut plan_history = json!([]);
            let mut plan_metadata_present = false;
            let mut plan_catalog_version: Option<u64> = None;
            let mut plan_applied_log_id = json!(null);
            let mut plan_applied_log_id_typed: Option<crate::control_plane::CpLogId> = None;
            let mut plan_source_node: Option<u64> = None;
            let mut storage_nodes = json!([]);
            let atomic_ref = atomic_status_source
                .as_ref()
                .map(|(peer_id, st)| (*peer_id, st));
            if let Some((source_peer, leader, raft)) =
                Self::select_plan_status_source(&peer_statuses, atomic_ref)
            {
                raft_leader = leader;
                raft_term = raft.get("term").and_then(serde_json::Value::as_u64);
                plan_source_node = Some(source_peer);
                plan_metadata_present = raft
                    .get("plan_metadata_present")
                    .and_then(serde_json::Value::as_bool)
                    .unwrap_or(false);
                // Read the real `plan_tracker` cursor fields instead of echoing `raft.applied`
                // / `raft.catalog_version`, so any tracker cursor lag surfaces immediately.
                plan_catalog_version = raft
                    .get("plan_catalog_version")
                    .and_then(serde_json::Value::as_u64);
                plan_applied_log_id = raft
                    .get("plan_applied_log_id")
                    .cloned()
                    .unwrap_or(serde_json::Value::Null);
                plan_applied_log_id_typed = raft
                    .get("plan_applied_log_id")
                    .and_then(|v| serde_json::from_value(v.clone()).ok());
                expansion = raft
                    .get("expansion")
                    .cloned()
                    .unwrap_or(serde_json::Value::Null);
                if plan_metadata_present {
                    last_plan_id = raft
                        .get("last_plan_id")
                        .cloned()
                        .unwrap_or_else(|| json!(0));
                    last_completed_plan = raft
                        .get("last_completed_plan")
                        .cloned()
                        .unwrap_or(serde_json::Value::Null);
                    plan_history = raft
                        .get("plan_history")
                        .cloned()
                        .unwrap_or_else(|| json!([]));
                }
                storage_nodes = raft["storage_nodes"].clone();
                cluster_version = raft["cluster_version"].clone();
                if let Some(arr) = raft.get("members").and_then(serde_json::Value::as_array) {
                    let parsed: Vec<u64> =
                        arr.iter().filter_map(serde_json::Value::as_u64).collect();
                    if !parsed.is_empty() {
                        raft_members = parsed;
                        raft_learners = raft["learners"]
                            .as_array()
                            .into_iter()
                            .flatten()
                            .filter_map(serde_json::Value::as_u64)
                            .collect();
                    }
                }
            }
            let active_expansion_legacy_untracked =
                Self::active_expansion_is_legacy_untracked(&expansion);
            let plan_snapshot_consistent = Self::compute_plan_snapshot_consistent(
                routing_source_node,
                catalog_version,
                routing_applied_log_id.as_ref(),
                plan_source_node,
                plan_metadata_present,
                plan_catalog_version,
                plan_applied_log_id_typed.as_ref(),
                active_expansion_legacy_untracked,
            );
            let leader_raft = atomic_status_source
                .as_ref()
                .and_then(|(_, st)| st.get("raft"))
                .or_else(|| {
                    raft_leader
                        .and_then(|leader| peer_statuses.get(&leader).and_then(Option::as_ref))
                        .or_else(|| peer_statuses.values().flatten().next())
                        .and_then(|st| st.get("raft"))
                });
            let slow_disk = leader_raft
                .and_then(|raft| raft.get("slow_disk"))
                .cloned()
                .unwrap_or(serde_json::Value::Null);
            let disk_watermarks = leader_raft
                .and_then(|raft| raft.get("disk_watermarks"))
                .cloned()
                .unwrap_or(serde_json::Value::Null);
            let blocked_reason = leader_raft
                .and_then(|raft| raft.get("blocked_reason"))
                .cloned()
                .unwrap_or(serde_json::Value::Null);
            let applied_voter_configs = leader_raft
                .and_then(|raft| raft.get("applied_voter_configs"))
                .cloned()
                .unwrap_or(serde_json::Value::Null);
            let membership_log_id = leader_raft
                .and_then(|raft| raft.get("membership_log_id"))
                .cloned()
                .unwrap_or(serde_json::Value::Null);
            let pending_removals = leader_raft
                .and_then(|raft| raft.get("pending_removals"))
                .cloned()
                .unwrap_or(serde_json::Value::Null);
            let pending_handoff = leader_raft
                .and_then(|raft| raft.get("pending_handoff"))
                .cloned()
                .unwrap_or(serde_json::Value::Null);
            let draining_nodes_vec: Vec<u64> = leader_raft
                .and_then(|raft| raft.get("draining_nodes"))
                .and_then(serde_json::Value::as_array)
                .into_iter()
                .flatten()
                .filter_map(serde_json::Value::as_u64)
                .collect();
            let draining_set: BTreeSet<u64> = draining_nodes_vec.iter().copied().collect();
            let removed_nodes_vec: Vec<u64> = leader_raft
                .and_then(|raft| raft.get("removed_nodes"))
                .and_then(serde_json::Value::as_array)
                .into_iter()
                .flatten()
                .filter_map(serde_json::Value::as_u64)
                .collect();
            let removed_set: BTreeSet<u64> = removed_nodes_vec.iter().copied().collect();

            let addresses = product.rpc.addresses();
            let mut nodes = Vec::with_capacity(addresses.len());
            let mut total_active_series = 0u64;
            let mut scope_totals: BTreeMap<u32, u64> = BTreeMap::new();
            let mut storage_host: Option<serde_json::Value> = None;
            for (&peer_id, addr) in addresses.iter() {
                if removed_set.contains(&peer_id) {
                    continue;
                }
                let live = peer_statuses.get(&peer_id).and_then(Option::as_ref);
                let storage = live.and_then(|v| v.get("storage"));
                let reachable = live.is_some();
                let poisoned = storage
                    .and_then(|s| s.get("poisoned"))
                    .and_then(serde_json::Value::as_bool)
                    .unwrap_or(false);
                let maint_failed = storage
                    .and_then(|s| s.get("maintenance"))
                    .and_then(|m| m.get("failed"))
                    .and_then(serde_json::Value::as_bool)
                    .unwrap_or(false);
                let healthy = reachable
                    && !poisoned
                    && !maint_failed
                    && snap_node_health.get(&peer_id).copied().unwrap_or(true);
                let node_active = storage
                    .and_then(|s| s.get("active_series"))
                    .and_then(serde_json::Value::as_u64)
                    .unwrap_or(0);
                total_active_series = total_active_series.saturating_add(node_active);
                if let Some(map) = storage
                    .and_then(|s| s.get("active_series_by_scope"))
                    .and_then(serde_json::Value::as_object)
                {
                    for (sid_str, val) in map {
                        if let (Ok(sid), Some(cnt)) = (sid_str.parse::<u32>(), val.as_u64()) {
                            *scope_totals.entry(sid).or_default() += cnt;
                        }
                    }
                }
                let node_host = storage
                    .and_then(|s| s.get("host"))
                    .cloned()
                    .unwrap_or(json!(null));
                if storage_host.is_none() && !node_host.is_null() {
                    storage_host = Some(node_host.clone());
                }
                nodes.push(json!({
                    "node_id": peer_id,
                    "peer_addr": addr.to_string(),
                    "role": storage
                        .and_then(|s| s.get("role"))
                        .and_then(serde_json::Value::as_str)
                        .unwrap_or("storage"),
                    "reachable": reachable,
                    "healthy": healthy,
                    "draining": draining_set.contains(&peer_id),
                    "is_raft_leader": raft_leader == Some(peer_id),
                    "poisoned": poisoned,
                    "disk": storage.and_then(|s| s.get("disk")).cloned().unwrap_or(json!(null)),
                    "pid": storage.and_then(|s| s.get("pid")).and_then(serde_json::Value::as_u64),
                    "uptime_seconds": storage.and_then(|s| s.get("uptime_seconds")).and_then(serde_json::Value::as_u64),
                    "rss_bytes": storage.and_then(|s| s.get("rss_bytes")).and_then(serde_json::Value::as_u64),
                    "active_series": node_active,
                    "host": node_host,
                    "primary_tablets": primary_counts.get(&peer_id).copied().unwrap_or(0),
                    "secondary_tablets": secondary_counts.get(&peer_id).copied().unwrap_or(0),
                    "active_wal_segment": storage.and_then(|s| s.get("active_wal_segment")).and_then(serde_json::Value::as_u64),
                    "closed_wal_segments": storage.and_then(|s| s.get("closed_wal_segments")).and_then(serde_json::Value::as_u64),
                    "retention_period_ms": storage.and_then(|s| s.get("retention_period_ms")).and_then(serde_json::Value::as_u64),
                    "maintenance": storage.and_then(|s| s.get("maintenance")).cloned().unwrap_or(json!(null)),
                    "repair": storage.and_then(|value| value.get("repair")),
                    "metrics": storage.and_then(|s| s.get("metrics")).cloned().unwrap_or(json!(null)),
                    "build": live.and_then(|v| v["raft"].get("build")).cloned().unwrap_or(json!(null)),
                }));
            }
            let mut scope_name_by_id: BTreeMap<u32, String> =
                BTreeMap::from([(0, "default".to_owned()), (1, "platform".to_owned())]);
            for r in &routes_json {
                if let (Some(sid), Some(rk)) = (
                    r.get("scope_id").and_then(serde_json::Value::as_u64),
                    r.get("route_key").and_then(serde_json::Value::as_str),
                ) {
                    scope_name_by_id.insert(sid as u32, rk.to_owned());
                }
            }
            let mut by_route: Vec<serde_json::Value> = scope_totals
                .into_iter()
                .map(|(sid, count)| {
                    let rk = scope_name_by_id
                        .get(&sid)
                        .cloned()
                        .unwrap_or_else(|| format!("scope-{sid}"));
                    json!({ "route_key": rk, "scope_id": sid, "active_series": count })
                })
                .collect();
            by_route.sort_by(|a, b| {
                let ca = a["active_series"].as_u64().unwrap_or(0);
                let cb = b["active_series"].as_u64().unwrap_or(0);
                cb.cmp(&ca)
            });
            let summary = json!({
                "total_active_series": total_active_series,
                "active_series_by_route": by_route,
                "storage_host": storage_host.unwrap_or_else(Self::host_hardware_info),
                "gateway_host": self_host,
            });
            (
                product.cluster_name.clone(),
                "product",
                json!({
                    "leader": raft_leader,
                    "term": raft_term,
                    "catalog_version": catalog_version,
                    "routing_applied_log_id": routing_applied_log_id,
                    "plan_metadata_present": plan_metadata_present,
                    "plan_catalog_version": plan_catalog_version,
                    "plan_applied_log_id": plan_applied_log_id,
                    "plan_source_node": plan_source_node,
                    "plan_snapshot_consistent": plan_snapshot_consistent,
                    "cluster_version": cluster_version,
                    "members": raft_members,
                    "learners": raft_learners,
                    "storage_nodes": storage_nodes,
                    "draining_nodes": draining_nodes_vec,
                    "removed_nodes": removed_nodes_vec,
                    "expansion": expansion,
                    "last_plan_id": last_plan_id,
                    "last_completed_plan": last_completed_plan,
                    "plan_history": plan_history,
                    "slow_disk": slow_disk,
                    "disk_watermarks": disk_watermarks,
                    "blocked_reason": blocked_reason,
                    "applied_voter_configs": applied_voter_configs,
                    "membership_log_id": membership_log_id,
                    "pending_removals": pending_removals,
                    "pending_handoff": pending_handoff,
                }),
                nodes,
                summary,
            )
        } else {
            let mut nodes = Vec::with_capacity(self.nodes.len());
            for (&nid, node) in &self.nodes {
                let (poisoned, active_wal, closed_wals) = {
                    let pool = node.pool.read();
                    (
                        pool.is_poisoned(),
                        pool.active_wal_segment_seq(),
                        pool.closed_wal_segments().len(),
                    )
                };
                nodes.push(json!({
                    "node_id": nid.0,
                    "peer_addr": "in-process",
                    "role": "all",
                    "reachable": true,
                    "healthy": !poisoned && snap_node_health.get(&nid.0).copied().unwrap_or(true),
                    "is_raft_leader": nid.0 == 1,
                    "poisoned": poisoned,
                    "pid": std::process::id(),
                    "uptime_seconds": self.uptime_seconds(),
                    "rss_bytes": Self::process_resident_memory_bytes(),
                    "active_series": 0,
                    "host": self_host,
                    "primary_tablets": primary_counts.get(&nid.0).copied().unwrap_or(0),
                    "secondary_tablets": secondary_counts.get(&nid.0).copied().unwrap_or(0),
                    "active_wal_segment": active_wal,
                    "closed_wal_segments": closed_wals,
                    "retention_period_ms": self.retention_period_ms(),
                    "maintenance": json!(null),
                    "metrics": json!(null),
                }));
            }
            let members: Vec<u64> = self.nodes.keys().map(|n| n.0).collect();
            let summary = json!({
                "total_active_series": 0,
                "active_series_by_route": [],
                "storage_host": self_host,
                "gateway_host": self_host,
            });
            (
                "local".to_owned(),
                "standalone",
                json!({
                    "leader": members.first().copied(),
                    "term": 1,
                    "catalog_version": catalog_version,
                    "routing_applied_log_id": json!(null),
                    "plan_metadata_present": false,
                    "plan_catalog_version": json!(null),
                    "plan_applied_log_id": json!(null),
                    "plan_source_node": members.first().copied(),
                    "plan_snapshot_consistent": Self::compute_plan_snapshot_consistent(
                        None,
                        catalog_version,
                        None,
                        members.first().copied(),
                        false,
                        None,
                        None,
                        false,
                    ),
                    "expansion": json!(null),
                    "last_plan_id": 0,
                    "last_completed_plan": json!(null),
                    "plan_history": json!([]),
                    "members": members,
                }),
                nodes,
                summary,
            )
        };

        let durability = match (self.product.is_some(), self.single_replica()) {
            (true, true) => "one replica: a write is acknowledged after one local fdatasync, and losing this disk loses acknowledged writes",
            (true, false) => "two replicas: a write is acknowledged after fdatasync on two storage nodes",
            (false, _) => "development cluster: every node shares one process and one data directory",
        };
        json!({
            "status": "success",
            "data": {
                "cluster": cluster_name,
                "mode": mode,
                "replication_factor": if self.single_replica() { 1 } else { 2 },
                "durability": durability,
                "allocator": crate::ALLOCATOR_NAME,
                "self": self_info,
                "summary": summary_json,
                "raft": raft_json,
                "nodes": nodes_json,
                "tablets": tablets_json,
                "routes": routes_json,
            }
        })
    }

    /// Explicitly checkpoints staging rows into `HWTBL0P1` L0 parts across all nodes.
    pub fn checkpoint_all(&self) -> Result<usize, String> {
        let mut total_parts = 0usize;
        for (nid, node) in &self.nodes {
            let metas = node
                .pool
                .write()
                .sim_step_checkpoint_l0()
                .map_err(|e| format!("checkpoint {nid:?}: {e}"))?;
            total_parts += metas.len();
        }
        Ok(total_parts)
    }

    /// Checkpoints all nodes and splits/compacts all L0 parts into `HWPART01` L1 parts.
    pub fn force_merge_all(&self) -> Result<usize, String> {
        let _ = self.checkpoint_all()?;
        let mut compacted = 0usize;
        for (nid, node) in &self.nodes {
            let mut pool = node.pool.write();
            for tid_idx in 1..=self.config.tablet_count {
                let tid = TabletId(u64::from(tid_idx));
                if let Ok(l0_ids) = pool.l0_part_ids(tid) {
                    if !l0_ids.is_empty() {
                        let out = pool
                            .compact_l0_batch_to_l1(tid, &l0_ids)
                            .map_err(|e| format!("compact {nid:?}/{tid:?}: {e}"))?;
                        compacted += out.len();
                    }
                }
            }
        }
        Ok(compacted)
    }

    /// Installs a tablet registration with a specific [`CoverageManifest`] on `node_id` and
    /// synchronizes the control plane (used in tests and recovery drills to verify fail-closed `503` on coverage gaps).
    pub fn install_tablet_coverage(
        &self,
        node_id: NodeId,
        tablet_id: TabletId,
        role: TabletRole,
        coverage: CoverageManifest,
    ) -> Result<(), String> {
        let node = self
            .nodes
            .get(&node_id)
            .ok_or_else(|| format!("unknown node {node_id:?}"))?;
        let scope_group = coverage.scope_group;
        let slot_range = coverage.slot_range;
        let epoch = coverage.epoch;
        let committed_seq = coverage.committed_seq;
        {
            let mut pool = node.pool.write();
            pool.register_tablet(TabletRegistration::standard(
                scope_group,
                tablet_id,
                slot_range,
                epoch,
                role,
                coverage.clone(),
            ))
            .map_err(|e| e.to_string())?;
        }
        if let Some(lcp) = &self.local_cp {
            lcp.sync_replica_state(
                scope_group,
                tablet_id,
                node_id,
                epoch,
                committed_seq,
                coverage,
            );
        }
        Ok(())
    }

    fn persist_cluster_meta(&self) -> Result<(), String> {
        if self.node_role == NodeRole::Gateway {
            return Ok(());
        }
        let _guard = self.persist_lock.lock();
        self.save_cluster_meta(&self.metadata_by_scope.read())
    }

    /// Caller holds persist_lock. Publish the new snapshot in memory only after sync.
    fn save_cluster_meta(
        &self,
        cats: &BTreeMap<ScopeId, Arc<MetadataCatalog>>,
    ) -> Result<(), String> {
        let routes = if let Some(lcp) = &self.local_cp {
            lcp.exported_user_routes()
        } else if self.product.is_some() {
            Vec::new()
        } else if let Ok(snap) = self.control_plane.routing_snapshot(self.clock.now()) {
            snap.directory()
                .all_user_scopes()
                .into_iter()
                .filter_map(|sid| {
                    snap.resolve_route_key(sid)
                        .map(|rk| (rk.as_str().to_owned(), sid.0))
                })
                .collect()
        } else {
            Vec::new()
        };

        let metadata_by_scope: BTreeMap<_, _> = cats
            .iter()
            .filter(|(_, cat)| !cat.families().is_empty())
            .map(|(sid, cat)| (sid.0, metadata::records(cat, None)))
            .collect();

        if routes.is_empty() && metadata_by_scope.is_empty() {
            return Ok(());
        }

        let payload = serde_json::to_vec(&PersistedClusterMeta {
            routes,
            metadata_by_scope,
        })
        .map_err(|e| format!("serialize cluster_meta: {e}"))?;
        let tmp_path = self.config.cluster_dir.join(CLUSTER_META_TMP_FILENAME);
        let final_path = self.config.cluster_dir.join(CLUSTER_META_FILENAME);
        {
            let mut f = std::fs::File::create(&tmp_path)
                .map_err(|e| format!("create {}: {e}", tmp_path.display()))?;
            f.write_all(&payload)
                .map_err(|e| format!("write {}: {e}", tmp_path.display()))?;
            f.sync_all()
                .map_err(|e| format!("sync {}: {e}", tmp_path.display()))?;
        }
        std::fs::rename(&tmp_path, &final_path)
            .map_err(|e| format!("rename {}: {e}", final_path.display()))?;
        hourwing_faultfs::Fs::sync_dir(&RealFs::default(), &self.config.cluster_dir)
            .map_err(|e| format!("sync_dir {}: {e}", self.config.cluster_dir.display()))?;
        Ok(())
    }

    fn refresh_snapshot(&self) -> Result<Arc<RoutingTableSnapshot>, ClusterHttpError> {
        let now = self.clock.now();
        self.control_plane
            .routing_snapshot(now)
            .map_err(|e| ClusterHttpError::unavailable(e.to_string()))
    }

    /// A refused write or read may come from a placement this node has not seen yet, so the
    /// next request consults the control-plane leader. Never invalidate routing cache on
    /// client cancellation or memory backpressure.
    fn after_storage_failure(&self, err: ClusterHttpError) -> ClusterHttpError {
        if err.status_code == 503
            && err.error_type != "query_memory"
            && err.error_type != "cancelled"
        {
            self.control_plane.invalidate_routing_cache();
        }
        err
    }

    fn renew_node_leases(
        &self,
        node_id: NodeId,
        node: &StorageNode,
    ) -> Result<Arc<RoutingTableSnapshot>, ClusterHttpError> {
        // Carry the locally committed watermarks: a freshly elected control-plane leader starts
        // with none, and without them it would plan strong reads at seq 0.
        // Read directly from the leaf atomic fence snapshot without acquiring `node.pool`.
        node.renew_primary_leases(
            self.control_plane.as_ref(),
            node_id,
            self.clock.as_ref(),
            || {
                node.fences
                    .installed_watermarks()
                    .into_iter()
                    .map(|(group, tablet, committed, epoch)| ReplicaWatermark {
                        group,
                        tablet,
                        committed,
                        epoch,
                    })
                    .collect()
            },
            std::iter::empty(),
        )
    }

    /// The heartbeat renews primary leases every second, so a write never waits for the control
    /// plane while its leases last, for example through a leader election. This renews inline
    /// only when a lease the write needs is missing or ends within [`LEASE_RENEW_MARGIN_NS`].
    fn ensure_node_leases(
        &self,
        node_id: NodeId,
        node: &StorageNode,
        tablets: impl IntoIterator<Item = TabletId>,
    ) -> Result<Arc<RoutingTableSnapshot>, ClusterHttpError> {
        let horizon = self.clock.now().saturating_add_ns(LEASE_RENEW_MARGIN_NS);
        let covered = {
            let leases = node.leases.read();
            tablets.into_iter().all(|tid| {
                leases
                    .get(&tid)
                    .and_then(MonotonicReadLease::expires_at)
                    .is_some_and(|end| end > horizon)
            })
        };
        if !covered {
            if let Ok(snapshot) = self.renew_node_leases(node_id, node) {
                return Ok(snapshot);
            }
        }
        // A lease that still covers the write lets it proceed; the ticket checks decide.
        self.refresh_snapshot()
    }

    fn authorize_write_with_policy(
        &self,
        raw_uri: &str,
        headers: &[(&[u8], &[u8])],
        auth_policy: &AuthPolicy,
        protocol: WriteProtocol,
        decompressed_pb: &[u8],
        timing: &mut WriteTiming,
    ) -> Result<(AuthorizedWriteContext, Arc<RoutingTableSnapshot>), ClusterHttpError> {
        let anon_viewer = ViewerPrivilege::Tenant {
            authorized_scopes: &[],
        };
        let extracted = extract_http_route(raw_uri, headers.iter().copied())
            .map_err(|e| ClusterHttpError::from_client_error(e.to_client_response(anon_viewer)))?;
        let bearer = extract_bearer_token(headers.iter().copied())
            .map_err(|e| ClusterHttpError::from_client_error(e.to_client_response(anon_viewer)))?;

        let mut snap = timing.measure(WritePhase::Lookup, |_| self.refresh_snapshot())?;
        match auth_policy.authorize_write(extracted.route_key.as_ref(), bearer.as_deref(), &snap) {
            Ok(auth) => Ok((auth, snap)),
            Err(hourwing_router::RouterError::UnknownRouteKey { .. }) => {
                // Auth and grant checks have already succeeded inside `authorize_write`.
                // Validate the protobuf payload BEFORE mutating OpenRaft via `ensure_route_key`
                // so malformed payloads on unknown RouteKeys cannot allocate permanent ScopeIds.
                // Valid empty WriteRequests are preserved so authorized clients can pre-register routes.
                validate_write_payload_before_route_alloc(protocol, decompressed_pb)?;
                let Some(rk) = extracted.route_key.as_ref() else {
                    return Err(ClusterHttpError::internal(
                        "missing RouteKey on UnknownRouteKey",
                    ));
                };
                self.control_plane
                    .ensure_route_key(rk)
                    .map_err(|e| ClusterHttpError::unavailable(e.to_string()))?;
                snap = timing.measure(WritePhase::Lookup, |_| self.refresh_snapshot())?;
                let auth = auth_policy
                    .authorize_write(Some(rk), bearer.as_deref(), &snap)
                    .map_err(|e| {
                        ClusterHttpError::from_client_error(e.to_client_response(anon_viewer))
                    })?;
                if self.product.is_none() {
                    self.persist_cluster_meta()
                        .map_err(ClusterHttpError::unavailable)?;
                }
                Ok((auth, snap))
            }
            Err(err) => Err(ClusterHttpError::from_client_error(
                err.to_client_response(anon_viewer),
            )),
        }
    }

    pub(crate) fn authorize_diagnostics(
        &self,
        headers: &hyper::HeaderMap,
    ) -> Result<(), ClusterHttpError> {
        let pairs: Vec<(&[u8], &[u8])> = headers
            .iter()
            .map(|(k, v)| (k.as_str().as_bytes(), v.as_bytes()))
            .collect();
        self.authorize_diagnostics_headers(&pairs)
    }

    pub(crate) fn authorize_diagnostics_headers(
        &self,
        headers: &[(&[u8], &[u8])],
    ) -> Result<(), ClusterHttpError> {
        if !self.config.auth_policy.require_route_key {
            return Ok(());
        }
        let viewer = ViewerPrivilege::Tenant {
            authorized_scopes: &[],
        };
        let token = extract_bearer_token(headers.iter().copied())
            .map_err(|e| ClusterHttpError::from_client_error(e.to_client_response(viewer)))?;
        self.config
            .auth_policy
            .authorize_diagnostics(token.as_deref())
            .map_err(|e| ClusterHttpError::from_client_error(e.to_client_response(viewer)))
    }

    fn authorize_read_request(
        &self,
        raw_uri: &str,
        headers: &[(&[u8], &[u8])],
    ) -> Result<(AuthorizedReadContext, Arc<RoutingTableSnapshot>), ClusterHttpError> {
        let anon_viewer = ViewerPrivilege::Tenant {
            authorized_scopes: &[],
        };
        let extracted = extract_http_route(raw_uri, headers.iter().copied())
            .map_err(|e| ClusterHttpError::from_client_error(e.to_client_response(anon_viewer)))?;
        let bearer = extract_bearer_token(headers.iter().copied())
            .map_err(|e| ClusterHttpError::from_client_error(e.to_client_response(anon_viewer)))?;

        // Renew active heartbeats so healthy primaries keep fresh leases during long idle gaps.
        if self.product.is_none() {
            for (&nid, node) in &self.nodes {
                let _ = self.renew_node_leases(nid, node);
            }
        }

        let mut snap = self.refresh_snapshot()?;
        let auth_policy = &self.config.auth_policy;
        let req = QueryScopeRequest::SingleRoute(extracted.route_key.clone());
        let mut authorized = auth_policy.authorize_read(&req, bearer.as_deref(), &snap);
        if matches!(
            authorized,
            Err(hourwing_router::RouterError::UnknownRouteKey { .. })
        ) {
            // A cached snapshot may predate the route key. Only the current catalog can tell
            // that it does not exist, which makes an empty answer complete.
            snap = self
                .control_plane
                .current_routing_snapshot(self.clock.now())
                .map_err(|e| ClusterHttpError::unavailable(e.to_string()))?;
            authorized = auth_policy.authorize_read(&req, bearer.as_deref(), &snap);
        }
        match authorized {
            Ok(auth) => Ok((auth, snap)),
            Err(hourwing_router::RouterError::UnknownRouteKey { .. }) => {
                // Authorized caller querying a valid user RouteKey before any writes: return empty scope set.
                let passthrough = extracted
                    .route_key
                    .as_ref()
                    .filter(|rk| !rk.is_reserved_system_namespace())
                    .map(|rk| rk.as_str().to_owned());
                let tenant_ns = extracted
                    .route_key
                    .as_ref()
                    .filter(|rk| !rk.is_reserved_system_namespace())
                    .map(|rk| rk.namespace().to_owned());
                Ok((
                    AuthorizedReadContext {
                        principal_id: None,
                        authorized_scopes: Vec::new(),
                        tenant_namespace: tenant_ns,
                        passthrough_scope_org_id: passthrough,
                        is_platform_admin: false,
                    },
                    snap,
                ))
            }
            Err(err) => Err(ClusterHttpError::from_client_error(
                err.to_client_response(anon_viewer),
            )),
        }
    }

    /// Full multi-node `RF=2` Remote Write (`V1` & `V2`) pipeline:
    /// 3-channel `RouteKey` extraction -> `AuthPolicy` -> RW1/RW2 decode & canonicalization ->
    /// `StatelessRouter` slot routing & primary-node coalescing -> `submit_node_write_batch_with_starts` ->
    /// Secondary `NodeReplicateBatch` -> `advance_committed_seq` on Primary & Secondary after dual-disk durability.
    pub fn ingest_remote_write(
        &self,
        raw_uri: &str,
        headers: &[(&[u8], &[u8])],
        protocol: WriteProtocol,
        request_body: &[u8],
        decompressed_pb: &[u8],
    ) -> Result<WriteSummary, ClusterHttpError> {
        WriteTiming::observe(WriteKind::Remote, |timing| {
            timing.trace_remote(request_body);
            let (auth, snapshot) = self.authorize_write_with_policy(
                raw_uri,
                headers,
                &self.config.auth_policy,
                protocol,
                decompressed_pb,
                timing,
            )?;
            self.ingest_authorized_write(
                auth,
                snapshot,
                protocol,
                request_body,
                decompressed_pb,
                timing,
            )
        })
    }

    /// OTLP metrics, converted to Remote Write 1.0 requests of at most `OTLP_CHUNK_BYTES` that
    /// each take the remote write path. A chunk that fails fails the request, so that the
    /// client retries it; chunks written before are overwritten with the same values.
    pub fn ingest_otlp(
        &self,
        raw_uri: &str,
        headers: &[(&[u8], &[u8])],
        request: &otlp::Request<'_>,
    ) -> Result<(otlp::Conversion, WriteSummary), ClusterHttpError> {
        WriteTiming::observe(WriteKind::Otlp, |timing| {
            self.ingest_otlp_chunks(raw_uri, headers, request, timing)
        })
    }

    fn ingest_otlp_chunks(
        &self,
        raw_uri: &str,
        headers: &[(&[u8], &[u8])],
        request: &otlp::Request<'_>,
        timing: &mut WriteTiming,
    ) -> Result<(otlp::Conversion, WriteSummary), ClusterHttpError> {
        // Decoding succeeded, so even an unknown route key may be registered, as an empty remote
        // write registers it.
        let (auth, snapshot) = self.authorize_write_with_policy(
            raw_uri,
            headers,
            &self.config.auth_policy,
            WriteProtocol::V1,
            &[],
            timing,
        )?;
        let limits = otlp::SeriesLimits {
            max_labels: MAX_LABELS,
            max_name_bytes: MAX_NAME_LEN,
            max_value_bytes: MAX_VALUE_LEN,
        };
        let mut first = Some(snapshot);
        let mut total = WriteSummary::default();
        let mut write_chunk = |chunk: &[u8]| -> Result<(), ClusterHttpError> {
            let snapshot = match first.take() {
                Some(snapshot) => snapshot,
                None => timing.measure(WritePhase::Lookup, |_| self.refresh_snapshot())?,
            };
            let written = self.ingest_authorized_write(
                auth.clone(),
                snapshot,
                WriteProtocol::V1,
                chunk,
                chunk,
                timing,
            )?;
            total.floats += written.floats;
            total.histograms += written.histograms;
            total.exemplars += written.exemplars;
            Ok(())
        };
        let conversion = otlp::convert(request, limits, OTLP_CHUNK_BYTES, &mut write_chunk)?;
        Ok((conversion, total))
    }

    /// Keep the caller's request and deadline across a planned epoch transition.
    /// Every attempt still needs its own verified tickets and both durable copies.
    pub(crate) fn retry_during_handoff<T>(
        &self,
        deadline: Option<Instant>,
        attempt: impl FnMut() -> Result<T, ClusterHttpError>,
    ) -> Result<T, ClusterHttpError> {
        self.retry_during_handoff_with_cancel(deadline, None, attempt)
    }

    pub(crate) fn retry_during_handoff_with_cancel<T>(
        &self,
        deadline: Option<Instant>,
        cancel: Option<&AtomicBool>,
        mut attempt: impl FnMut() -> Result<T, ClusterHttpError>,
    ) -> Result<T, ClusterHttpError> {
        // The query and discovery callers share retry policy, never write telemetry.
        self.retry_handoff(deadline, cancel, &mut WriteTiming::disabled(), |_| {
            attempt()
        })
    }

    fn retry_handoff<T>(
        &self,
        deadline: Option<Instant>,
        cancel: Option<&AtomicBool>,
        timing: &mut WriteTiming,
        mut attempt: impl FnMut(&mut WriteTiming) -> Result<T, ClusterHttpError>,
    ) -> Result<T, ClusterHttpError> {
        let limit = Instant::now() + Duration::from_secs(4);
        let until = deadline.map_or(limit, |end| end.min(limit));
        let mut pause = Duration::from_millis(20);
        let Some(product) = &self.product else {
            return timing.measure(WritePhase::Attempt, attempt);
        };
        let mut refreshed = false;
        // The hint lives for three seconds. Expiring during this operation
        // must not cut short its existing retry budget or affect later calls.
        let transitioning = || product.rpc.moving_tablets() || product.rpc.recent_reconfiguration();
        let mut moving = transitioning();
        loop {
            if cancel.is_some_and(|flag| flag.load(Ordering::Relaxed)) {
                timing.stop(RetryStop::Cancelled);
                return Err(ClusterHttpError::cancelled());
            }
            if let Some((tag, done)) = timing.trace_key().filter(|(_, done)| *done > 0) {
                tracing::trace!(target: WRITE_TRACE, parent: None,
                    tag, attempt = done + 1,
                    remaining_us = until.saturating_duration_since(Instant::now()).as_micros() as u64,
                    "handoff retry");
            }
            match timing.measure(WritePhase::Attempt, &mut attempt) {
                Err(error) if error.status_code == 503 && error.error_type == "unavailable" => {
                    if let Some((tag, attempts)) = timing.trace_key() {
                        tracing::trace!(target: WRITE_TRACE, parent: None,
                            tag, attempts, refreshed, moving, pause_ms = pause.as_millis() as u64,
                            remaining_us = until.saturating_duration_since(Instant::now()).as_micros() as u64,
                            "handoff unavailable");
                    }
                    if cancel.is_some_and(|flag| flag.load(Ordering::Relaxed)) {
                        timing.stop(RetryStop::Cancelled);
                        return Err(error);
                    }
                    if Instant::now() + pause >= until {
                        timing.stop(RetryStop::Deadline);
                        return Err(error);
                    }
                    moving |= transitioning();
                    if !moving && refreshed {
                        timing.stop(RetryStop::Stable);
                        return Err(error);
                    }
                    let _retry = crate::latency::RETRY.timer();
                    timing.measure(WritePhase::Invalidate, |_| {
                        self.control_plane.invalidate_routing_cache()
                    });
                    if !refreshed {
                        let refresh_ok = timing.measure(WritePhase::Refresh, |_| {
                            self.control_plane
                                .current_routing_snapshot(self.clock.now())
                                .is_ok()
                        });
                        refreshed = true;
                        // A fixed-size cluster may be handing tablets back to a
                        // returning replica. Check the leader before declining
                        // the first retry. A stable cluster still gets no retry.
                        moving |= transitioning();
                        if let Some((tag, attempts)) = timing.trace_key() {
                            tracing::trace!(target: WRITE_TRACE, parent: None,
                                tag, attempts, refresh_ok, moving,
                                remaining_us = until.saturating_duration_since(Instant::now()).as_micros() as u64,
                                "handoff leader refresh");
                        }
                        if !moving && !product.rpc.has_joins() {
                            timing.stop(RetryStop::Stable);
                            return Err(error);
                        }
                    }
                    if Instant::now() + pause >= until {
                        timing.stop(RetryStop::Deadline);
                        return Err(error);
                    }
                    timing.measure(WritePhase::Backoff, |_| std::thread::sleep(pause));
                    pause = (pause * 2).min(Duration::from_millis(200));
                }
                result => return result,
            }
        }
    }

    fn ingest_authorized_write(
        &self,
        auth: AuthorizedWriteContext,
        snapshot: Arc<RoutingTableSnapshot>,
        protocol: WriteProtocol,
        request_body: &[u8],
        decompressed_pb: &[u8],
        timing: &mut WriteTiming,
    ) -> Result<WriteSummary, ClusterHttpError> {
        let viewer = auth.viewer_privilege();
        let now_ms = self.clock.now_millis();
        let mut first = Some(snapshot);
        let mut charged = false;
        self.retry_handoff(None, None, timing, |timing| {
            let snapshot = match first.take() {
                Some(snapshot) => snapshot,
                None => timing.measure(WritePhase::Lookup, |_| self.refresh_snapshot())?,
            };
            let mut metadata_updates = MetadataUpdates::default();
            let decode_route = timing.decode_route();
            let decode_timer = crate::latency::DECODE.timer();
            let decoded = decode_and_route_write_with_fanout(
                protocol,
                decompressed_pb,
                request_body,
                auth.scope_id,
                auth.is_platform_admin,
                &snapshot,
                Some(WriteExtras {
                    metadata: &mut |rec| metadata_updates.push(rec),
                }),
                self.product.as_ref().map(|p| &p.fanout),
            )?;
            drop(decode_timer);
            drop(decode_route);

            if !charged {
                // Ingress still meters request bytes and samples. Only the fenced storage
                // primary knows which identities are new or returning to its active window.
                let mut quotas = self.quotas.lock();
                quotas
                    .admit_write(
                        auth.scope_id,
                        auth.tenant_namespace.as_deref(),
                        WriteQuotaCost {
                            new_series: 0,
                            samples: (decoded.floats + decoded.histograms) as u64,
                            bytes: decompressed_pb.len() as u64,
                        },
                        now_ms,
                    )
                    .map_err(|e| {
                        ClusterHttpError::from_client_error(e.to_client_response(viewer))
                    })?;
                charged = true;
            }
            self.dispatch_authorized_write_timed(&auth, decoded, &metadata_updates, timing)
        })
    }

    #[cfg(test)]
    fn dispatch_authorized_write(
        &self,
        auth: &AuthorizedWriteContext,
        decoded: DecodedWritePlan,
        metadata_updates: &MetadataUpdates,
    ) -> Result<WriteSummary, ClusterHttpError> {
        self.dispatch_authorized_write_timed(
            auth,
            decoded,
            metadata_updates,
            &mut WriteTiming::disabled(),
        )
    }

    fn dispatch_authorized_write_timed(
        &self,
        auth: &AuthorizedWriteContext,
        decoded: DecodedWritePlan,
        metadata_updates: &MetadataUpdates,
        timing: &mut WriteTiming,
    ) -> Result<WriteSummary, ClusterHttpError> {
        // Group routed tablet sub-batches by primary NodeId (D12 node-coalesced WAL group commit).
        let mut by_primary: BTreeMap<NodeId, Vec<RoutedTabletWrite>> = BTreeMap::new();
        for sub in decoded.tablet_batches {
            by_primary.entry(sub.primary_node).or_default().push(sub);
        }

        let mut final_tickets = Vec::new();
        let mut local_completion = None;
        let verify_write = |timing: &mut WriteTiming, tickets: &[PinnedReadTicket]| {
            timing.verify(tickets.len(), false, || {
                let _verify = crate::latency::WRITE_VERIFY.timer();
                self.verify_tickets_before_return(tickets)
            })
        };
        let trace = timing.trace_key();
        let dispatch = timing.primary_dispatch(by_primary.len(), self.product.is_some());
        if let Some(product) = &self.product {
            if let Some((tag, done)) = trace {
                // The same first sub-batch crosses the existing RPC unchanged, even
                // when this attempt groups tablets differently from the last one.
                tracing::trace!(target: WRITE_TRACE, parent: None,
                    tag, attempt = done + 1, primaries = by_primary.len(),
                    jobs = ?by_primary.iter().take(8).filter_map(|(node, subs)| {
                        subs.first().map(|sub| (node.0, sub.trace_tag()))
                    }).collect::<Vec<_>>(), "dispatch");
            }
            let mut first_err = None;
            let mut returned_by_primary = Vec::new();
            let mut collect = |primary: NodeId, result: product::ProductWriteResult| {
                let error = match result {
                    Ok((tickets, quota)) => {
                        if trace.is_some() && returned_by_primary.len() < 8 {
                            returned_by_primary.push((primary.0, tickets.len()));
                        }
                        final_tickets.extend(tickets);
                        quota
                    }
                    Err(error) => Some(error),
                };
                if let Some(error) = error {
                    if let Some((tag, done)) = trace {
                        tracing::trace!(target: WRITE_TRACE, parent: None,
                            tag, attempt = done + 1, primary = primary.0, status = error.status_code,
                            "primary failed");
                    }
                    ClusterHttpError::remember_write_error(&mut first_err, error);
                }
            };
            if by_primary.len() <= 1 {
                for (primary, subs) in by_primary {
                    collect(primary, self.product_write(primary, subs));
                }
            } else {
                let local_id = NodeId(product.rpc.id);
                let local = by_primary.remove(&local_id);
                let mut remote_iter = by_primary.into_iter();
                let inline_remote = if local.is_none() {
                    remote_iter.next()
                } else {
                    None
                };
                let mut tasks = Vec::new();
                for (primary, subs) in remote_iter {
                    let rpc = product.rpc.clone();
                    tasks.push(move || {
                        (
                            primary,
                            Self::send_remote_product_write(&rpc, primary, &subs),
                        )
                    });
                }
                let (inline_res, remote_res) = product
                    .fanout
                    .execute(
                        || {
                            local
                                .map(|subs| (local_id, subs))
                                .or(inline_remote)
                                .map(|(primary, subs)| (primary, self.product_write(primary, subs)))
                        },
                        tasks,
                    )
                    .map_err(|_| ClusterHttpError::internal("primary write worker panicked"))?;
                for (primary, res) in inline_res.into_iter().chain(remote_res) {
                    collect(primary, res);
                }
            }
            drop(dispatch);
            if let Some(mut error) = first_err {
                if let Some((tag, done)) = trace {
                    tracing::trace!(target: WRITE_TRACE, parent: None,
                        tag, attempt = done + 1, returned_tickets = final_tickets.len(),
                        returned_by_primary = ?returned_by_primary,
                        "dispatch failed");
                }
                if error.status_code == 429 {
                    let rejected = error.rejected;
                    if rejected.floats > decoded.floats
                        || rejected.histograms > decoded.histograms
                        || rejected.exemplars > decoded.exemplars
                        || (rejected.floats == 0
                            && rejected.histograms == 0
                            && rejected.exemplars == 0)
                    {
                        return Err(ClusterHttpError::unavailable(
                            "invalid quota rejection counts",
                        ));
                    }
                    error.written = self.confirm_write(
                        WriteCounts {
                            floats: decoded.floats - rejected.floats,
                            histograms: decoded.histograms - rejected.histograms,
                            exemplars: decoded.exemplars - rejected.exemplars,
                        },
                        decoded.invalid_exemplars,
                        decoded.limited_exemplars,
                        rejected.exemplars,
                        || verify_write(timing, &final_tickets),
                    )?;
                }
                return Err(self.after_storage_failure(error));
            }
        } else {
            local_completion = Some(self.execute_local_write(by_primary)?);
            drop(dispatch);
        }

        if !metadata_updates.is_empty() {
            let _metadata = timing.metadata_replication();
            self.replicate_metadata(auth.scope_id, metadata_updates)?;
        }

        self.confirm_write(
            WriteCounts {
                floats: decoded.floats,
                histograms: decoded.histograms,
                exemplars: decoded.exemplars,
            },
            decoded.invalid_exemplars,
            decoded.limited_exemplars,
            0,
            || match &local_completion {
                Some((durable, tickets)) => timing.verify(tickets.len(), true, || {
                    self.verify_local_write_completion(durable, tickets)
                }),
                None => verify_write(timing, &final_tickets),
            },
        )
    }

    fn confirm_write(
        &self,
        counts: WriteCounts,
        invalid_exemplars: usize,
        limited_exemplars: usize,
        rejected_exemplars: usize,
        verify: impl FnOnce() -> Result<(), ClusterHttpError>,
    ) -> Result<WriteSummary, ClusterHttpError> {
        verify()?;
        self.exemplars.note_accepted(counts.exemplars);
        self.exemplars.note_invalid(invalid_exemplars);
        self.exemplars.note_limited(limited_exemplars);
        self.exemplars.note_rejected_tablet(rejected_exemplars);
        self.metrics.samples_ingested.fetch_add(
            (counts.floats + counts.histograms) as u64,
            Ordering::Relaxed,
        );
        Ok(WriteSummary {
            floats: counts.floats,
            histograms: counts.histograms,
            exemplars: counts.exemplars,
        })
    }

    fn pin_write_tickets(
        &self,
        nid: NodeId,
        subs: &[RoutedTabletWrite],
    ) -> Result<WriteTickets, ClusterHttpError> {
        let mut write_tickets = BTreeMap::new();
        let node = self
            .nodes
            .get(&nid)
            .ok_or_else(|| ClusterHttpError::unavailable("primary node missing"))?;
        let snapshot = if self.product.is_some() {
            self.ensure_node_leases(nid, node, subs.iter().map(|s| s.tablet_id))?
        } else {
            node.renew_primary_leases(
                self.control_plane.as_ref(),
                nid,
                self.clock.as_ref(),
                Vec::new,
                subs.iter().map(|s| (s.scope_group, s.tablet_id)),
            )?
        };
        let pool = node.pool.read();
        let leases = node.leases.read();
        for sub in subs {
            let fence = pool
                .tablet_fence_state(sub.tablet_id)
                .map_err(|_| ClusterHttpError::unavailable("tablet fence unavailable"))?;
            let route = active_primary(&snapshot, sub.scope_group, nid, fence);
            if !route.is_some_and(|r| {
                r.epoch == sub.epoch
                    && r.secondary.as_ref().map(|s| s.node_id) == sub.secondary_node
            }) {
                return Err(ClusterHttpError::unavailable("write placement changed"));
            }
            let ticket = leases
                .get(&sub.tablet_id)
                .ok_or_else(|| ClusterHttpError::unavailable("primary lease missing"))?
                .check_before_read(sub.epoch, fence.committed_seq, None, self.clock.as_ref())
                .map_err(|_| ClusterHttpError::unavailable("primary lease unavailable"))?;
            write_tickets.insert((nid, sub.tablet_id), ticket);
        }
        Ok(write_tickets)
    }

    fn append_primary(
        &self,
        primary_nid: NodeId,
        planned_subs: Vec<RoutedTabletWrite>,
        write_tickets: &WriteTickets,
    ) -> Result<Vec<PrimaryDurableSub>, ClusterHttpError> {
        let empty = BTreeSet::new();
        let inputs = planned_subs
            .into_iter()
            .map(PrimaryWriteInput::measure)
            .collect();
        self.append_primary_by_sub(primary_nid, inputs, write_tickets, &empty, None, || None)?
            .into_iter()
            .collect()
    }

    fn append_primary_by_sub(
        &self,
        primary_nid: NodeId,
        planned_subs: Vec<PrimaryWriteInput>,
        write_tickets: &WriteTickets,
        caught_up_tablets: &BTreeSet<TabletId>,
        product_snapshot: Option<&RoutingTableSnapshot>,
        collect_until: impl FnOnce() -> Option<Instant>,
    ) -> Result<Vec<Result<PrimaryDurableSub, ClusterHttpError>>, ClusterHttpError> {
        let (mut durable, deferred_map) = self.append_primary_by_sub_deferred(
            primary_nid,
            planned_subs,
            write_tickets,
            caught_up_tablets,
            product_snapshot,
            collect_until,
        )?;
        // `_wal` gate is ALREADY released before resolving any deferred 429 explanation.
        if !deferred_map.is_empty() {
            for (idx, pending) in deferred_map {
                let err = self.resolve_pending_quota_explain(&pending, None, None);
                if let Some(slot) = durable.get_mut(idx) {
                    *slot = Err(err);
                }
            }
        }
        Ok(durable)
    }

    #[allow(clippy::type_complexity)]
    fn append_primary_by_sub_deferred(
        &self,
        primary_nid: NodeId,
        planned_subs: Vec<PrimaryWriteInput>,
        write_tickets: &WriteTickets,
        caught_up_tablets: &BTreeSet<TabletId>,
        product_snapshot: Option<&RoutingTableSnapshot>,
        collect_until: impl FnOnce() -> Option<Instant>,
    ) -> Result<
        (
            Vec<Result<PrimaryDurableSub, ClusterHttpError>>,
            BTreeMap<usize, product::write::PendingQuotaExplain>,
        ),
        ClusterHttpError,
    > {
        let mut primary_durable = Vec::with_capacity(planned_subs.len());
        let primary_node = self
            .nodes
            .get(&primary_nid)
            .ok_or_else(|| ClusterHttpError::unavailable("primary node missing"))?;

        let mut node_write_subs = Vec::with_capacity(planned_subs.len());
        let mut starts_per_sub: Vec<Vec<i64>> = Vec::with_capacity(planned_subs.len());
        let mut preverified_per_sub: Vec<Option<hourwing_tablet_store::PreVerifiedPrimaryFloats>> =
            Vec::with_capacity(planned_subs.len());
        let mut sub_metas = Vec::with_capacity(planned_subs.len());
        let mut prepared = Vec::with_capacity(planned_subs.len());

        let mut cardinality_group =
            self.product
                .as_ref()
                .zip(product_snapshot)
                .map(|(product, snapshot)| {
                    (
                        product,
                        snapshot,
                        product::cardinality::CardinalityGroup::default(),
                    )
                });

        let gate_wait = crate::latency::WAL_GATE.timer();
        let _wal = primary_node.wal_gate.read();
        drop(gate_wait);

        // Pre-resolve existing durable series under a shared pool read lock and flatten
        // sample batches off-lock so `pool.write()` only touches staging and WAL reservation.
        enum PreBuiltSamples {
            CompactFloats {
                dir_gen: u64,
                timestamp_ms: i64,
                rows: Vec<(hourwing_tablet_contract::SeriesId, f64)>,
            },
            Full {
                flat_samples: Vec<(hourwing_tablet_contract::SeriesId, i64, SampleValue)>,
                flat_starts: Vec<i64>,
                max_ts: i64,
            },
        }
        impl PreBuiltSamples {
            #[inline]
            fn max_ts(&self) -> i64 {
                match self {
                    Self::CompactFloats { timestamp_ms, .. } => *timestamp_ms,
                    Self::Full { max_ts, .. } => *max_ts,
                }
            }
        }
        struct PreResolvedSub {
            epoch: Epoch,
            dir_gen: u64,
            directory_len: usize,
            ids: Vec<Option<hourwing_tablet_contract::SeriesId>>,
            all_resolved: bool,
            prebuilt: Option<PreBuiltSamples>,
        }
        #[inline]
        fn for_each_series_max_ts(
            flat_samples: &[(hourwing_tablet_contract::SeriesId, i64, SampleValue)],
            mut f: impl FnMut(hourwing_tablet_contract::SeriesId, i64),
        ) {
            let mut iter = flat_samples.iter();
            let Some(&(mut cur_id, mut max_ts, _)) = iter.next() else {
                return;
            };
            for &(sid, ts, _) in iter {
                if sid == cur_id {
                    max_ts = max_ts.max(ts);
                } else {
                    f(cur_id, max_ts);
                    cur_id = sid;
                    max_ts = ts;
                }
            }
            f(cur_id, max_ts);
        }
        #[inline]
        fn any_series_max_ts(
            flat_samples: &[(hourwing_tablet_contract::SeriesId, i64, SampleValue)],
            mut pred: impl FnMut(hourwing_tablet_contract::SeriesId, i64) -> bool,
        ) -> bool {
            let mut iter = flat_samples.iter();
            let Some(&(mut cur_id, mut max_ts, _)) = iter.next() else {
                return false;
            };
            for &(sid, ts, _) in iter {
                if sid == cur_id {
                    max_ts = max_ts.max(ts);
                } else {
                    if pred(cur_id, max_ts) {
                        return true;
                    }
                    cur_id = sid;
                    max_ts = ts;
                }
            }
            pred(cur_id, max_ts)
        }
        struct ResolveSnap {
            epoch: Epoch,
            dir_gen: u64,
            omit_def: TabletSeq,
            alloc: Arc<hourwing_tablet_contract::series::PrimarySeriesAllocator>,
            directory: Arc<hourwing_tablet_contract::series::ReplicaSeriesDirectory>,
        }
        // Bounded per-process byte-budgeted scratch buffer pool for hot-write
        // ID pre-resolution vectors. Reuses small buffers across 10k-sample
        // waves and drops oversized buffers rather than retaining peak slabs.
        struct HotIdsPool {
            idle: Vec<Vec<Option<hourwing_tablet_contract::SeriesId>>>,
            idle_bytes: usize,
        }
        const HOT_IDS_POOL_MAX_BYTES: usize = 4 << 20;
        const HOT_IDS_SINGLE_MAX_BYTES: usize = 1 << 20;
        static HOT_IDS_POOL: std::sync::OnceLock<parking_lot::Mutex<HotIdsPool>> =
            std::sync::OnceLock::new();
        fn borrow_ids_buf(min_cap: usize) -> Vec<Option<hourwing_tablet_contract::SeriesId>> {
            let pool = HOT_IDS_POOL.get_or_init(|| {
                parking_lot::Mutex::new(HotIdsPool {
                    idle: Vec::new(),
                    idle_bytes: 0,
                })
            });
            let mut guard = pool.lock();
            if let Some(mut buf) = guard.idle.pop() {
                let bytes = buf.capacity()
                    * std::mem::size_of::<Option<hourwing_tablet_contract::SeriesId>>();
                guard.idle_bytes = guard.idle_bytes.saturating_sub(bytes);
                drop(guard);
                buf.clear();
                if buf.capacity() < min_cap {
                    buf.reserve(min_cap - buf.capacity());
                }
                buf
            } else {
                drop(guard);
                Vec::with_capacity(min_cap)
            }
        }
        fn return_ids_buf(mut buf: Vec<Option<hourwing_tablet_contract::SeriesId>>) {
            let bytes =
                buf.capacity() * std::mem::size_of::<Option<hourwing_tablet_contract::SeriesId>>();
            if bytes == 0 || bytes > HOT_IDS_SINGLE_MAX_BYTES {
                return;
            }
            buf.clear();
            let pool = HOT_IDS_POOL.get_or_init(|| {
                parking_lot::Mutex::new(HotIdsPool {
                    idle: Vec::new(),
                    idle_bytes: 0,
                })
            });
            let mut guard = pool.lock();
            if guard.idle_bytes.saturating_add(bytes) <= HOT_IDS_POOL_MAX_BYTES {
                guard.idle_bytes += bytes;
                guard.idle.push(buf);
            }
        }
        fn resolve_ids_only(
            input: &PrimaryWriteInput,
            snap: Option<ResolveSnap>,
            allocator_hot_budget: u64,
        ) -> PreResolvedSub {
            let mut pre = PreResolvedSub {
                epoch: Epoch::ZERO,
                dir_gen: 0,
                directory_len: 0,
                ids: Vec::new(),
                all_resolved: false,
                prebuilt: None,
            };
            let Some(snap) = snap else {
                return pre;
            };
            let sub = &input.sub;
            let mut ids = borrow_ids_buf(sub.series.len());
            let mut all_resolved = true;
            let mut failed = false;
            for series in &sub.series {
                let start = series.label_start as usize;
                let end = start + series.label_len as usize;
                let Some(packed_labels) = sub.label_arena.get(start..end) else {
                    failed = true;
                    break;
                };
                match snap.alloc.find_existing_packed_shared_with_budget(
                    sub.scope_id,
                    series.slot,
                    packed_labels,
                    Some(snap.omit_def),
                    &snap.directory,
                    allocator_hot_budget,
                ) {
                    Ok(Some((series_id, first_origin, None)))
                        if first_origin != OriginSeq::ZERO =>
                    {
                        ids.push(Some(series_id));
                    }
                    Ok(_) => {
                        all_resolved = false;
                        ids.push(None);
                    }
                    Err(_) => {
                        failed = true;
                        break;
                    }
                }
            }
            let directory_len = if !failed && all_resolved {
                snap.directory.len()
            } else {
                0
            };
            let dir_gen = if !failed && all_resolved {
                snap.dir_gen
            } else {
                0
            };
            let epoch = snap.epoch;
            drop(snap);
            if failed {
                return_ids_buf(ids);
            } else {
                pre = PreResolvedSub {
                    epoch,
                    dir_gen,
                    directory_len,
                    ids,
                    all_resolved,
                    prebuilt: None,
                };
            }
            pre
        }
        fn flatten_preresolved_one(
            mut input: PrimaryWriteInput,
            mut pre: PreResolvedSub,
        ) -> (PrimaryWriteInput, PreResolvedSub) {
            if pre.all_resolved && pre.epoch.is_nonzero() && input.sub.exemplars.is_empty() {
                let expected_samples = input.sample_count;
                let compact_eligible = pre.dir_gen != 0
                    && (hourwing_tablet_store::COMPACT_FLOAT_MIN_BATCH
                        ..=hourwing_tablet_store::COMPACT_FLOAT_MAX_BATCH)
                        .contains(&expected_samples);
                let taken_series = std::mem::take(&mut input.sub.series);
                let mut compact_rows = if compact_eligible {
                    Some((
                        None::<i64>,
                        true,
                        None::<hourwing_tablet_contract::SeriesId>,
                        Vec::with_capacity(expected_samples),
                    ))
                } else {
                    None
                };
                let mut flat_samples: Vec<(hourwing_tablet_contract::SeriesId, i64, SampleValue)> =
                    Vec::new();
                let mut flat_starts: Vec<i64> = Vec::new();
                let mut max_ts = i64::MIN;
                for (idx, series) in taken_series.into_iter().enumerate() {
                    if let Some(series_id) = pre.ids.get(idx).copied().flatten() {
                        series.samples.for_each_owned(|smp| {
                            if let Some((first_ts, strictly_sorted, prev_sid, rows)) =
                                compact_rows.as_mut()
                            {
                                let ts_ok = match *first_ts {
                                    None => {
                                        *first_ts = Some(smp.timestamp_ms);
                                        true
                                    }
                                    Some(t) => smp.timestamp_ms == t,
                                };
                                if smp.start_timestamp_ms == 0 && ts_ok {
                                    if let SampleValue::Float(v) = smp.value {
                                        if prev_sid.is_some_and(|p| p >= series_id) {
                                            *strictly_sorted = false;
                                        }
                                        *prev_sid = Some(series_id);
                                        rows.push((series_id, v));
                                        return;
                                    }
                                }
                                // Diverged from compact homogeneous float layout: materialize prefix once.
                                let prev_ts = first_ts.unwrap_or(smp.timestamp_ms);
                                flat_samples.reserve(expected_samples);
                                for (sid, v) in std::mem::take(rows) {
                                    max_ts = max_ts.max(prev_ts);
                                    flat_samples.push((sid, prev_ts, SampleValue::Float(v)));
                                }
                                compact_rows = None;
                            }
                            if !flat_starts.is_empty() {
                                flat_starts.push(smp.start_timestamp_ms);
                            } else if smp.start_timestamp_ms != 0 {
                                flat_starts = Vec::with_capacity(expected_samples);
                                flat_starts.resize(flat_samples.len(), 0);
                                flat_starts.push(smp.start_timestamp_ms);
                            }
                            max_ts = max_ts.max(smp.timestamp_ms);
                            flat_samples.push((series_id, smp.timestamp_ms, smp.value));
                        });
                    }
                }
                // Return the transient `ids` vector to the bounded pool as soon
                // as all samples are flattened, avoiding double-retaining IDs
                // alongside `prebuilt` sample arrays.
                return_ids_buf(std::mem::take(&mut pre.ids));
                pre.prebuilt = Some(match compact_rows {
                    Some((Some(timestamp_ms), strictly_sorted, _, mut rows)) => {
                        let unique_sorted = if strictly_sorted {
                            true
                        } else {
                            rows.sort_by_key(|&(sid, _)| sid);
                            rows.windows(2).all(|w| w[0].0 < w[1].0)
                        };
                        if unique_sorted
                            && (hourwing_tablet_store::COMPACT_FLOAT_MIN_BATCH
                                ..=hourwing_tablet_store::COMPACT_FLOAT_MAX_BATCH)
                                .contains(&rows.len())
                        {
                            PreBuiltSamples::CompactFloats {
                                dir_gen: pre.dir_gen,
                                timestamp_ms,
                                rows,
                            }
                        } else {
                            let mut samples = Vec::with_capacity(rows.len());
                            for (sid, v) in rows {
                                samples.push((sid, timestamp_ms, SampleValue::Float(v)));
                            }
                            PreBuiltSamples::Full {
                                flat_samples: samples,
                                flat_starts: Vec::new(),
                                max_ts: timestamp_ms,
                            }
                        }
                    }
                    _ => PreBuiltSamples::Full {
                        flat_samples,
                        flat_starts,
                        max_ts,
                    },
                });
            }
            (input, pre)
        }
        let is_product = self.product.is_some();
        let is_single = self.single_replica();
        let allocator_hot_budget = self.config.memory.allocator_hot_bytes() as u64;
        let mut planned_subs = planned_subs;
        let (preresolved, pre_clean_card_gen): (Vec<PreResolvedSub>, Option<u64>) = {
            let pre_timer = crate::latency::PRIMARY_RESOLVE.timer();
            // Snapshot immutable copy-on-write allocator/directory `Arc`s under a brief
            // read lock (~5 us), then drop `pool.read()` before running paged lookups and
            // sample flattening so concurrent `replica_prepare`/`commit_advance` writes
            // never block on `PRIMARY_RESOLVE`.
            let mut snaps: Vec<Option<ResolveSnap>> = Vec::with_capacity(planned_subs.len());
            {
                let pool_r = primary_node.pool.read();
                for input in &planned_subs {
                    let frame_size = if is_product && !is_single {
                        input.replica_frame
                    } else {
                        ReplicaFrameSize::Fits
                    };
                    let sub = &input.sub;
                    if frame_size != ReplicaFrameSize::Fits || sub.series.is_empty() {
                        snaps.push(None);
                        continue;
                    }
                    let Ok((fence, alloc, directory, dir_gen)) =
                        pool_r.primary_resolve_snapshot(sub.tablet_id)
                    else {
                        snaps.push(None);
                        continue;
                    };
                    if fence.installed_epoch != sub.epoch
                        || fence.fenced_epoch != sub.epoch
                        || fence.durable_seq > fence.committed_seq
                    {
                        snaps.push(None);
                        continue;
                    }
                    let omit_def = if !is_product {
                        Some(TabletSeq(u64::MAX))
                    } else if caught_up_tablets.contains(&sub.tablet_id) {
                        Some(fence.committed_seq)
                    } else {
                        None
                    };
                    let Some(omit_def) = omit_def else {
                        snaps.push(None);
                        continue;
                    };
                    snaps.push(Some(ResolveSnap {
                        epoch: fence.installed_epoch,
                        dir_gen,
                        omit_def,
                        alloc,
                        directory,
                    }));
                }
            }
            let total_subs = planned_subs.len();
            // Phase 1: resolve all IDs and drop every allocator/directory Arc
            // immediately before allocating or sorting any flattened sample arrays.
            let mut phase1_resolved = Vec::with_capacity(total_subs);
            for (input, snap) in planned_subs.iter().zip(snaps) {
                phase1_resolved.push(resolve_ids_only(input, snap, allocator_hot_budget));
            }
            // Phase 2: flatten samples tablet-by-tablet without holding any
            // identity snapshot Arcs, returning transient `ids` buffers to the pool.
            let mut resolved_meta = Vec::with_capacity(total_subs);
            let mut rebuilt_subs = Vec::with_capacity(total_subs);
            for (input, pre) in planned_subs.into_iter().zip(phase1_resolved) {
                let (input, pre) = flatten_preresolved_one(input, pre);
                rebuilt_subs.push(input);
                resolved_meta.push(pre);
            }
            planned_subs = rebuilt_subs;
            let all_prebuilt =
                !planned_subs.is_empty() && resolved_meta.iter().all(|pre| pre.prebuilt.is_some());
            let pre_clean_card_gen = if all_prebuilt {
                cardinality_group.as_ref().and_then(|(product, ..)| {
                    let card_r = product.cardinality.read();
                    let (card_gen, wall_ms) = card_r.unexpired_generation_and_wall()?;
                    for (input, pre) in planned_subs.iter().zip(resolved_meta.iter()) {
                        let prebuilt = pre.prebuilt.as_ref()?;
                        let view = card_r.for_tablet_at(input.sub.tablet_id, wall_ms);
                        if view.all_directory_series_covered(pre.directory_len, prebuilt.max_ts()) {
                            continue;
                        }
                        match prebuilt {
                            PreBuiltSamples::CompactFloats {
                                timestamp_ms, rows, ..
                            } => {
                                if rows.iter().any(|&(sid, _)| {
                                    view.change(sid, false, *timestamp_ms).is_some()
                                }) {
                                    return None;
                                }
                            }
                            PreBuiltSamples::Full { flat_samples, .. } => {
                                if any_series_max_ts(flat_samples, |sid, latest| {
                                    view.change(sid, false, latest).is_some()
                                }) {
                                    return None;
                                }
                            }
                        }
                    }
                    Some(card_gen)
                })
            } else {
                None
            };
            drop(pre_timer);
            (resolved_meta, pre_clean_card_gen)
        };

        let mut deferred_rejections: Vec<(
            usize,
            product::cardinality::DeferredQuotaRejection,
            WriteCounts,
        )> = Vec::new();
        let (prepared_write, collect_until) = {
            let wait = crate::latency::PRIMARY_LOCK_WAIT.timer();
            let mut pool = primary_node.pool.write();
            drop(wait);
            let _prepare = crate::latency::PRIMARY_PREPARE.timer();
            let local_pressure = product_snapshot.is_some() && pool.check_identity_pressure();
            let cardinality_fast_clean = pre_clean_card_gen.is_some_and(|card_gen| {
                cardinality_group
                    .as_ref()
                    .is_some_and(|(product, ..)| product.cardinality.read().is_clean_at(card_gen))
                    && planned_subs.iter().zip(&preresolved).all(|(input, pre)| {
                        pool.tablet_fence_state(input.sub.tablet_id)
                            .is_ok_and(|f| f.installed_epoch == pre.epoch)
                    })
            });
            let mut cardinality_guard = if cardinality_fast_clean {
                None
            } else {
                cardinality_group
                    .as_mut()
                    .map(|(product, snapshot, group)| {
                        let mut state = product.cardinality.write();
                        state.expire();
                        // Sample monotonic clock strictly inside `cardinality.write()` so
                        // concurrent groups never pre-sample stale timestamps off-lock.
                        let now = self.clock.now_millis();
                        (state, *snapshot, group, now)
                    })
            };
            let mut prepare = |pool: &mut PersistentTabletPool<RealFs, SystemMonoClock>,
                               input: PrimaryWriteInput,
                               pre: PreResolvedSub,
                               deferred_slot: &mut Option<(
                product::cardinality::DeferredQuotaRejection,
                WriteCounts,
            )>| {
                let frame_size = if self.product.is_some() && !self.single_replica() {
                    input.replica_frame
                } else {
                    ReplicaFrameSize::Fits
                };
                let expected_samples = input.sample_count;
                let mut sub = input.sub;
                let peer_paused = product_snapshot.is_some()
                    && sub.secondary_node.is_some_and(|peer| {
                        self.product
                            .as_ref()
                            .is_some_and(|product| product.writes.pressure.paused(peer))
                    });
                let paused = local_pressure || peer_paused;
                let require_proof = peer_paused && !caught_up_tablets.contains(&sub.tablet_id);
                let ticket = &write_tickets[&(primary_nid, sub.tablet_id)];
                let fence = primary_node.check_primary_ticket_at(
                    pool,
                    ticket,
                    self.clock.as_ref(),
                    Some(RejectPhase::Append),
                )?;
                let committed = fence.committed_seq;
                let pre_epoch_matches =
                    pre.epoch == fence.installed_epoch && frame_size == ReplicaFrameSize::Fits;
                if fence.durable_seq > committed {
                    return Err(ClusterHttpError::unavailable(
                        "primary has an uncommitted WAL tail; refusing to advance sequence",
                    ));
                }
                let is_retry = |pool: &mut PersistentTabletPool<RealFs, SystemMonoClock>| {
                    pool.is_durable_retry(
                        sub.tablet_id,
                        sub.scope_id,
                        sub.sub_batch_id,
                        &sub.payload_sha256,
                        sub.epoch,
                    )
                };
                // Preflight can skip frame sizing or cardinality reservation only
                // for a lookup. Even if this receipt expires or is evicted by
                // another sub in this group, storage cannot append a new frame.
                let receipt_only = |mut sub: RoutedTabletWrite| {
                    let write = sub.take_receipt_lookup();
                    (
                        write,
                        Vec::new(),
                        None,
                        (sub, committed, Vec::new(), Vec::new(), Vec::new()),
                    )
                };
                // A compact RW2 symbol table can expand far beyond one frame.
                if (paused || frame_size != ReplicaFrameSize::Fits) && is_retry(pool) {
                    return Ok(receipt_only(sub));
                }
                if frame_size == ReplicaFrameSize::TooLarge {
                    return Err(ClusterHttpError::unavailable(
                        "single secondary frame: recovery labels exceed frame limit",
                    ));
                }
                let omit_def_if_committed_le = if self.product.is_none() {
                    Some(TabletSeq(u64::MAX))
                } else if caught_up_tablets.contains(&sub.tablet_id) {
                    Some(committed)
                } else {
                    None
                };
                // Recovery after a lost reply or a change of secondary includes every
                // referenced definition, even if today's secondary already knows it.
                let resolve_limit = match frame_size {
                    ReplicaFrameSize::Measure(_) => None,
                    _ => omit_def_if_committed_le,
                };
                let mut new_defs = Vec::new();
                let mut known_defs = Vec::new();
                let mut flat_samples = Vec::new();
                let mut flat_starts: Vec<i64> = Vec::new();
                let mut preverified_floats: Option<
                    hourwing_tablet_store::PreVerifiedPrimaryFloats,
                > = None;
                let mut changes = Vec::new();
                // The RPC checked every requested label against these exact
                // indexes. Replacing either invalidates the entire proof.
                let mut needs_identity = require_proof
                    && !input.verified_replica.is_some_and(|version| {
                        pool.primary_identity_unchanged(sub.tablet_id, &version)
                    });

                let label_arena = std::mem::take(&mut sub.label_arena);
                let raw_exemplars = std::mem::take(&mut sub.exemplars);
                let mut series_ids = if raw_exemplars.is_empty() {
                    Vec::new()
                } else {
                    Vec::with_capacity(sub.series.len())
                };
                let ex_latest = if raw_exemplars.is_empty() {
                    Vec::new()
                } else {
                    let mut latest = vec![i64::MIN; sub.series.len()];
                    for ex in &raw_exemplars {
                        let Some(slot) = latest.get_mut(ex.series_idx as usize) else {
                            return Err(ClusterHttpError::bad_data(
                                "exemplar series_idx out of bounds",
                            ));
                        };
                        *slot = (*slot).max(ex.timestamp_ms);
                    }
                    latest
                };
                if pre_epoch_matches && pre.all_resolved {
                    let cardinality = cardinality_guard
                        .as_ref()
                        .map(|(state, ..)| state.for_tablet(sub.tablet_id));
                    if let Some(prebuilt) = pre.prebuilt {
                        match prebuilt {
                            PreBuiltSamples::CompactFloats {
                                dir_gen,
                                timestamp_ms,
                                rows,
                            } => {
                                if let Some(view) = &cardinality {
                                    if !view.all_directory_series_covered(
                                        pre.directory_len,
                                        timestamp_ms,
                                    ) {
                                        for &(series_id, _) in &rows {
                                            if let Some(change) =
                                                view.change(series_id, false, timestamp_ms)
                                            {
                                                changes.push(change);
                                            }
                                        }
                                    }
                                }
                                preverified_floats =
                                    Some(hourwing_tablet_store::PreVerifiedPrimaryFloats {
                                        dir_gen,
                                        timestamp_ms,
                                        rows,
                                    });
                            }
                            PreBuiltSamples::Full {
                                flat_samples: samples,
                                flat_starts: starts,
                                max_ts,
                            } => {
                                flat_samples = samples;
                                flat_starts = starts;
                                if let Some(view) = &cardinality {
                                    if !view.all_directory_series_covered(pre.directory_len, max_ts)
                                    {
                                        for_each_series_max_ts(
                                            &flat_samples,
                                            |series_id, latest| {
                                                if let Some(change) =
                                                    view.change(series_id, false, latest)
                                                {
                                                    changes.push(change);
                                                }
                                            },
                                        );
                                    }
                                }
                            }
                        }
                    } else {
                        flat_samples.reserve(expected_samples);
                        for (idx, series) in std::mem::take(&mut sub.series).into_iter().enumerate()
                        {
                            let Some(series_id) = pre.ids.get(idx).copied().flatten() else {
                                return Err(ClusterHttpError::internal(
                                    "missing pre-resolved series id",
                                ));
                            };
                            if !raw_exemplars.is_empty() {
                                series_ids.push(series_id);
                            }
                            let mut latest = if ex_latest.is_empty() {
                                i64::MIN
                            } else {
                                ex_latest[idx]
                            };
                            series.samples.for_each_owned(|smp| {
                                if !flat_starts.is_empty() {
                                    flat_starts.push(smp.start_timestamp_ms);
                                } else if smp.start_timestamp_ms != 0 {
                                    flat_starts = Vec::with_capacity(expected_samples);
                                    flat_starts.resize(flat_samples.len(), 0);
                                    flat_starts.push(smp.start_timestamp_ms);
                                }
                                latest = latest.max(smp.timestamp_ms);
                                flat_samples.push((series_id, smp.timestamp_ms, smp.value));
                            });
                            if let Some(view) = &cardinality {
                                if let Some((mut change, need_schema)) =
                                    view.change_with_schema_need(series_id, false, latest)
                                {
                                    if need_schema {
                                        change = change
                                            .with_label_span(series.label_start, series.label_len);
                                    }
                                    changes.push(change);
                                }
                            }
                        }
                    }
                } else {
                    flat_samples.reserve(expected_samples);
                    let (alloc, directory) = pool
                        .primary_allocator_and_directory_mut(sub.tablet_id)
                        .map_err(|e| ClusterHttpError::unavailable(e.to_string()))?;
                    let cardinality = cardinality_guard
                        .as_ref()
                        .map(|(state, ..)| state.for_tablet(sub.tablet_id));
                    for (idx, series) in std::mem::take(&mut sub.series).into_iter().enumerate() {
                        let (series_id, first_origin, maybe_def, newly_allocated) = if let Some(
                            series_id,
                        ) =
                            pre_epoch_matches
                                .then(|| pre.ids.get(idx).copied().flatten())
                                .flatten()
                        {
                            (
                                series_id,
                                OriginSeq::new(pre.epoch, TabletSeq::FIRST, 0),
                                None,
                                false,
                            )
                        } else {
                            let start = series.label_start as usize;
                            let end = start + series.label_len as usize;
                            let packed_labels = label_arena.get(start..end).ok_or_else(|| {
                                ClusterHttpError::bad_data("packed label span out of bounds")
                            })?;
                            PrimarySeriesAllocator::resolve_or_allocate_packed_shared_with_budget(
                                alloc,
                                sub.scope_id,
                                series.slot,
                                packed_labels,
                                OriginSeq::ZERO,
                                resolve_limit,
                                directory,
                                allocator_hot_budget,
                            )
                            .map_err(|e| ClusterHttpError::unavailable(e.to_string()))?
                        };
                        if !raw_exemplars.is_empty() {
                            series_ids.push(series_id);
                        }
                        let is_new = newly_allocated || first_origin == OriginSeq::ZERO;
                        // A reservation can exist without its durable definition.
                        // Conversely, a known ID can need a label resend.
                        if paused && !needs_identity && maybe_def.is_some() {
                            needs_identity = newly_allocated
                                || match directory.known_series_origin(sub.scope_id, series_id) {
                                    Ok(_) => false,
                                    Err(ContractError::UnknownSeriesId { .. }) => true,
                                    Err(error) => {
                                        return Err(ClusterHttpError::unavailable(
                                            error.to_string(),
                                        ))
                                    }
                                };
                        }
                        let mut latest = if ex_latest.is_empty() {
                            i64::MIN
                        } else {
                            ex_latest[idx]
                        };
                        series.samples.for_each_owned(|smp| {
                            if !flat_starts.is_empty() {
                                flat_starts.push(smp.start_timestamp_ms);
                            } else if smp.start_timestamp_ms != 0 {
                                flat_starts = Vec::with_capacity(expected_samples);
                                flat_starts.resize(flat_samples.len(), 0);
                                flat_starts.push(smp.start_timestamp_ms);
                            }
                            latest = latest.max(smp.timestamp_ms);
                            flat_samples.push((series_id, smp.timestamp_ms, smp.value));
                        });
                        if let Some(view) = &cardinality {
                            if let Some((mut change, need_schema)) =
                                view.change_with_schema_need(series_id, is_new, latest)
                            {
                                if is_new || need_schema {
                                    change = change
                                        .with_label_span(series.label_start, series.label_len);
                                }
                                changes.push(change);
                            }
                        }
                        if let Some(def) = maybe_def {
                            if is_new {
                                new_defs.push(def);
                            } else if self.product.is_some() {
                                known_defs.push(def);
                            }
                        }
                    }
                }
                let mut flat_exemplars = Vec::with_capacity(raw_exemplars.len());
                for ex in raw_exemplars {
                    let series_id = series_ids[ex.series_idx as usize];
                    flat_exemplars.push(WriteExemplar {
                        series_id,
                        timestamp_ms: ex.timestamp_ms,
                        value: ex.value,
                        labels: ex.labels,
                    });
                }

                if !changes.is_empty() && is_retry(pool) {
                    return Ok(receipt_only(sub));
                }
                if let ReplicaFrameSize::Measure(limit) = frame_size {
                    self.check_large_primary_frame(
                        &sub,
                        &new_defs,
                        &known_defs,
                        &flat_samples,
                        &flat_starts,
                        &flat_exemplars,
                        limit,
                    )?;
                }
                if let (ReplicaFrameSize::Measure(_), Some(cut)) =
                    (frame_size, omit_def_if_committed_le)
                {
                    known_defs.retain(|def| def.first_origin.tablet_seq > cut.0);
                }
                let rejected_counts = || {
                    let (floats, histograms) = if let Some(pre) = preverified_floats.as_ref() {
                        (pre.rows.len(), 0)
                    } else {
                        let h = flat_samples
                            .iter()
                            .filter(|(_, _, value)| matches!(value, SampleValue::Histogram(_)))
                            .count();
                        (flat_samples.len() - h, h)
                    };
                    WriteCounts {
                        floats,
                        histograms,
                        exemplars: flat_exemplars.len(),
                    }
                };
                let count_rejected = |mut error: ClusterHttpError| {
                    if error.status_code == 429 {
                        error.rejected = rejected_counts();
                    }
                    error
                };
                if needs_identity {
                    // Reject the entire tablet sub-batch inside the reservation
                    // rollback scope, before charging quota or appending its WAL.
                    return Err(count_rejected(ClusterHttpError::new(
                        429,
                        "unavailable",
                        "new or unverified series paused on a replica while identity paging recovers",
                        true,
                    )));
                }
                if let Some((state, snapshot, group, now)) = &mut cardinality_guard {
                    // With no changes reserve() has zero projected cost and returns
                    // before touching the enforcer. Active-window extensions still pin renewals.
                    if !changes.is_empty() {
                        group
                            .reserve_with_labels_deferred(
                                state,
                                snapshot,
                                sub.scope_id,
                                sub.scope_group,
                                sub.tablet_id,
                                &changes,
                                &label_arena,
                                *now,
                            )
                            .map_err(|err| match err {
                                Ok(deferred) => {
                                    // Each sub-batch counts even when explanations are shared.
                                    state.record_quota_rejection();
                                    let counts = rejected_counts();
                                    *deferred_slot = Some((*deferred, counts));
                                    let mut placeholder = ClusterHttpError::new(
                                        429,
                                        "quota_exceeded",
                                        "quota exceeded",
                                        true,
                                    );
                                    placeholder.rejected = counts;
                                    placeholder
                                }
                                Err(http) => count_rejected(http),
                            })?;
                    }
                }
                let settled_arena = if changes.iter().any(|c| c.has_label_span()) {
                    label_arena
                } else {
                    Vec::new()
                };
                let write = TabletWriteSubBatch {
                    tablet_id: sub.tablet_id,
                    epoch: sub.epoch,
                    scope_id: sub.scope_id,
                    sub_batch_id: sub.sub_batch_id,
                    payload_sha256: sub.payload_sha256,
                    series_defs: new_defs,
                    samples: flat_samples,
                    exemplars: flat_exemplars,
                };
                Ok((
                    write,
                    flat_starts,
                    preverified_floats,
                    (sub, committed, known_defs, changes, settled_arena),
                ))
            };
            let mut prepared_deferred: Vec<
                Option<(product::cardinality::DeferredQuotaRejection, WriteCounts)>,
            > = Vec::with_capacity(planned_subs.len());
            for (input, pre) in planned_subs.into_iter().zip(preresolved) {
                let all_resolved = pre.all_resolved;
                let mut slot = None;
                let (tablet, requested) = (input.sub.tablet_id, input.sub.epoch);
                let result = if product_snapshot.is_some() && !all_resolved {
                    pool.with_series_reservations(input.sub.tablet_id, |pool| {
                        prepare(pool, input, pre, &mut slot)
                    })
                } else {
                    prepare(&mut pool, input, pre, &mut slot)
                };
                prepared.push(result.map_err(|e| {
                    e.rejected_at(
                        RejectPhase::Append,
                        RejectBranch::Prepare,
                        tablet,
                        requested,
                        write_tickets
                            .get(&(primary_nid, tablet))
                            .map(|t| t.watermark.epoch),
                    )
                }));
                prepared_deferred.push(slot);
            }
            drop(cardinality_guard);
            for (entry, deferred_slot) in prepared.drain(..).zip(prepared_deferred) {
                let ready = entry.and_then(|(write, starts, pre, meta)| {
                    primary_node.check_primary_ticket_at(
                        &pool,
                        &write_tickets[&(primary_nid, write.tablet_id)],
                        self.clock.as_ref(),
                        Some(RejectPhase::Append),
                    )?;
                    Ok((write, starts, pre, meta))
                });
                match ready {
                    Ok((write, starts, pre, meta)) => {
                        node_write_subs.push(write);
                        starts_per_sub.push(starts);
                        preverified_per_sub.push(pre);
                        sub_metas.push(Ok(meta));
                    }
                    Err(err) if self.product.is_some() => {
                        let meta_idx = sub_metas.len();
                        if let Some((deferred, rej_counts)) = deferred_slot {
                            deferred_rejections.push((meta_idx, deferred, rej_counts));
                        }
                        sub_metas.push(Err(err));
                    }
                    Err(err) => return Err(err),
                }
            }
            let batch = pool.prepare_node_write_batch_for_replicate_preverified(
                NodeWriteBatch {
                    sub_batches: node_write_subs,
                },
                &starts_per_sub,
                preverified_per_sub,
            );
            // Freeze the hint in WAL reservation order, before a later replica
            // can reserve a successor and become a natural coalescing partner.
            (batch, collect_until())
        };
        drop(prepared);

        let (outcome, replicate_payloads, poisoned) = match prepared_write {
            PreparedWriteBatch::Immediate(outcome, payloads) => {
                let poisoned = primary_node.pool.read().is_poisoned();
                (outcome, payloads, poisoned)
            }
            PreparedWriteBatch::Pending {
                flush,
                tentative_results,
                wal_sync_ops,
            } => {
                // WAL frame encoding, write_all_at, and sync_data execute completely outside
                // `primary_node.pool` and `product.cardinality.lock()`.
                let flush_timer = crate::latency::PRIMARY_FLUSH.timer();
                let flush_result = flush
                    .collect_until(collect_until)
                    .flush_durable_for_replicate();
                drop(flush_timer);
                let _publish = crate::latency::PRIMARY_PUBLISH.timer();
                let mut pool = primary_node.pool.write();
                let (outcome, payloads) =
                    pool.finish_prepared_write_batch(tentative_results, wal_sync_ops, flush_result);
                let poisoned = pool.is_poisoned();
                (outcome, payloads, poisoned)
            }
        };
        // A same-group retry may have seen a tentative receipt in the failed
        // WAL group. No receipt can escape a poisoned pool.
        if self.product.is_some() && poisoned {
            if let Some((product, _, mut group)) = cardinality_group {
                if !group.is_empty() {
                    let mut state = product.cardinality.write();
                    let release_now = self.clock.now_millis();
                    group.release_reservations_at(&mut state, release_now);
                }
            }
            return Err(ClusterHttpError::unavailable(
                "local primary storage failed during WAL append",
            ));
        }
        if let Some(product) = &self.product {
            product.writes.record_wal_group(outcome.wal_sync_ops);
        }
        if let Some((product, snapshot, mut group)) = cardinality_group {
            let needs_settle = !group.is_empty()
                || sub_metas.iter().any(|meta| {
                    meta.as_ref()
                        .is_ok_and(|(_, _, _, changes, _)| !changes.is_empty())
                });
            if needs_settle {
                let mut state = product.cardinality.write();
                let settle_now = self.clock.now_millis();
                let accepted = sub_metas.iter_mut().filter_map(|meta| meta.as_mut().ok());
                for ((sub, _, _, changes, settled_arena), ack) in accepted.zip(&outcome.results) {
                    // An empty settlement neither marks identities nor charges new series.
                    // Keep the zip aligned and always release group reservations below.
                    if !changes.is_empty()
                        && ack.as_ref().is_ok_and(|ack| !ack.deduplicated_from_ledger)
                        && primary_node.fences.get(sub.tablet_id).is_some_and(|f| {
                            f.role == TabletRole::Primary
                                && f.installed_epoch == sub.epoch
                                && f.fenced_epoch == sub.epoch
                        })
                    {
                        let arena = std::mem::take(settled_arena);
                        group.settle_with_labels(
                            &mut state,
                            snapshot,
                            sub.scope_id,
                            sub.scope_group,
                            sub.tablet_id,
                            std::mem::take(changes),
                            &arena,
                            settle_now,
                        );
                    }
                }
                group.release_reservations_at(&mut state, settle_now);
                product
                    .maintenance_backlog
                    .update_active_series(state.active_series_total());
            }
        }

        // Capture lightweight O(blocks) D3 snapshots for deferred 429s under a microsecond
        // cardinality lock, with ZERO directory decoding or Vec<SeriesId> expansion inside
        // `append_primary_by_sub_deferred` (so `_wal` gate and replication proceed immediately).
        let mut deferred_quota_map: BTreeMap<usize, product::write::PendingQuotaExplain> =
            BTreeMap::new();
        if !deferred_rejections.is_empty() {
            if let Some(product) = &self.product {
                let mut state = product.cardinality.write();
                for (meta_idx, deferred, rej_counts) in deferred_rejections {
                    let captured = state.capture_local_429_snapshot(
                        deferred.scope,
                        deferred.wall_ms,
                        &product.local_429_cache,
                    );
                    match captured {
                        Ok((cached, fallback)) => {
                            let mut err =
                                product::cardinality::PrimaryCardinality::format_deferred_429_off_lock(
                                    &deferred,
                                    Some(primary_nid.0),
                                    &fallback,
                                    &cached,
                                );
                            err.rejected = rej_counts;
                            if let Some(slot) = sub_metas.get_mut(meta_idx) {
                                *slot = Err(err);
                            }
                        }
                        Err((capture, fallback)) => {
                            deferred_quota_map.insert(
                                meta_idx,
                                product::write::PendingQuotaExplain {
                                    primary_nid,
                                    rejection: deferred,
                                    capture,
                                    fallback,
                                    rejected: rej_counts,
                                },
                            );
                        }
                    }
                }
            }
        }

        let mut results = outcome.results.into_iter().zip(replicate_payloads);
        for meta in sub_metas {
            primary_durable.push(meta.and_then(|(sub, committed, known_defs, _, _)| {
                let receipt_error = |error: ClusterHttpError| {
                    error.rejected_at(
                        RejectPhase::Append,
                        RejectBranch::WalReceipt,
                        sub.tablet_id,
                        sub.epoch,
                        write_tickets
                            .get(&(primary_nid, sub.tablet_id))
                            .map(|t| t.watermark.epoch),
                    )
                };
                let (ack_res, extracted) = results.next().ok_or_else(|| {
                    receipt_error(ClusterHttpError::internal("missing primary WAL receipt"))
                })?;
                let ack = ack_res
                    .map_err(|e| receipt_error(ClusterHttpError::unavailable(e.to_string())))?;
                let seq = ack.receipt.tablet_seq;
                // A primary can remember a batch whose secondary write failed. Its local
                // WAL receipt is eligible for replay only after dual-disk commit covers it.
                if self.product.is_none() && ack.deduplicated_from_ledger && seq > committed {
                    return Err(ClusterHttpError::unavailable(
                        "retried batch has not reached the committed prefix",
                    ));
                }
                let (mut inline_defs, replicate_samples, replicate_exemplars) =
                    extracted.unwrap_or_default();
                inline_defs.extend(known_defs);
                Ok(PrimaryDurableSub {
                    scope_group: sub.scope_group,
                    tablet_id: sub.tablet_id,
                    epoch: sub.epoch,
                    primary_node: sub.primary_node,
                    secondary_node: sub.secondary_node,
                    scope_id: sub.scope_id,
                    sub_batch_id: sub.sub_batch_id,
                    payload_sha256: sub.payload_sha256,
                    tablet_seq: seq,
                    deduplicated: ack.deduplicated_from_ledger && seq <= committed,
                    staged_duplicate: ack.deduplicated_from_ledger && seq > committed,
                    inline_defs,
                    replicate_samples,
                    replicate_exemplars,
                })
            }));
        }
        Ok((primary_durable, deferred_quota_map))
    }

    /// Computes exact local-node 15m attribution for `capture` completely off write locks and
    /// outside `wal_gate`, cloning only referenced `Arc<ReplicaSeriesDirectory>` snapshots and
    /// verifying tablet generations before running the D4 bounded-workspace aggregator.
    pub(crate) fn compute_local_quota_429_attribution(
        &self,
        primary_nid: NodeId,
        capture: &product::cardinality::governance::Local429Capture,
        cancel: Option<&crate::peer_rpc::StreamCancel>,
        deadline: Option<Instant>,
    ) -> product::cardinality::governance::LocalScope15mAttribution {
        use product::cardinality::governance::{
            compute_local_scope_15m_attribution_bounded, LocalScope15mAttribution,
            DEFAULT_429_WORKSPACE_BYTES,
        };
        let Some(product) = &self.product else {
            return LocalScope15mAttribution {
                incomplete_reason: Some("missing_directory"),
                ..Default::default()
            };
        };
        if let Some(hit) = product.local_429_cache.lock().get(capture.cache_key) {
            return hit;
        }
        if !capture.governance_enabled {
            return LocalScope15mAttribution {
                incomplete_reason: Some("governance_disabled"),
                ..Default::default()
            };
        }
        let Some(primary_node) = self.nodes.get(&primary_nid) else {
            return LocalScope15mAttribution {
                incomplete_reason: Some("missing_directory"),
                ..Default::default()
            };
        };

        // Phase 2: brief `pool.read()` (NO cardinality lock held!) to clone directory Arcs.
        let mut tablet_dirs = BTreeMap::new();
        let mut missing_dir = false;
        if !capture.tablet_generations.is_empty() && !capture.blocks.budget_incomplete {
            let pool = primary_node.pool.read();
            for &tid in capture.tablet_generations.keys() {
                if let Ok((_, _, dir, _)) = pool.primary_resolve_snapshot(tid) {
                    tablet_dirs.insert(tid, dir);
                } else {
                    missing_dir = true;
                }
            }
        }

        // Verify no tablet was forgotten/reinstalled between Phase 1 capture and Phase 2 dir clone.
        if !missing_dir && !capture.tablet_generations.is_empty() {
            let still_same_gen = product
                .cardinality
                .read()
                .verify_capture_tablet_generations(&capture.tablet_generations);
            if !still_same_gen {
                missing_dir = true;
            }
        }

        // Phase 3: 100% lock-free bounded-workspace exact attribution (zero ID-count cutoff!).
        let mut should_abort = || {
            cancel.is_some_and(crate::peer_rpc::StreamCancel::is_cancelled)
                || deadline.is_some_and(|d| Instant::now() >= d)
        };
        let computed = match compute_local_scope_15m_attribution_bounded(
            &capture.blocks,
            &tablet_dirs,
            capture.continuous_since_ms,
            capture.window_start_ms,
            missing_dir,
            capture.governance_enabled,
            DEFAULT_429_WORKSPACE_BYTES,
            &mut should_abort,
        ) {
            Ok(attr) => attr,
            Err(_) => {
                // Cooperative deadline/cancel abort: do NOT cache partial/aborted result.
                return LocalScope15mAttribution {
                    incomplete_reason: Some("explain_deadline_exceeded"),
                    ..Default::default()
                };
            }
        };

        // Phase 4: cache under the dedicated `local_429_cache` mutex (keyed by exact version!).
        product
            .local_429_cache
            .lock()
            .insert(capture.cache_key, computed.clone());
        computed
    }

    pub(in crate::runtime) fn resolve_pending_quota_explain(
        &self,
        pending: &product::write::PendingQuotaExplain,
        cancel: Option<&crate::peer_rpc::StreamCancel>,
        deadline: Option<Instant>,
    ) -> ClusterHttpError {
        let exact = self.compute_local_quota_429_attribution(
            pending.primary_nid,
            &pending.capture,
            cancel,
            deadline,
        );
        let mut err = product::cardinality::PrimaryCardinality::format_deferred_429_off_lock(
            &pending.rejection,
            Some(pending.primary_nid.0),
            &pending.fallback,
            &exact,
        );
        err.rejected = pending.rejected;
        err
    }

    fn execute_local_write(
        &self,
        by_primary: BTreeMap<NodeId, Vec<RoutedTabletWrite>>,
    ) -> Result<(Vec<PrimaryDurableSub>, WriteTickets), ClusterHttpError> {
        let mut write_tickets = BTreeMap::new();
        for (&nid, subs) in &by_primary {
            write_tickets.extend(self.pin_write_tickets(nid, subs)?);
        }
        let mut primary_durable = Vec::new();
        for (nid, subs) in by_primary {
            primary_durable.extend(self.append_primary(nid, subs, &write_tickets)?);
        }

        // Stage 2: Replicate durably to Secondary nodes (coalesced by secondary NodeId, D12).
        let mut by_secondary: BTreeMap<NodeId, Vec<TabletReplicateFrame>> = BTreeMap::new();
        for item in &primary_durable {
            if item.deduplicated {
                continue;
            }
            if let Some(sec_nid) = item.secondary_node {
                by_secondary
                    .entry(sec_nid)
                    .or_default()
                    .push(TabletReplicateFrame {
                        tablet_id: item.tablet_id,
                        epoch: item.epoch,
                        scope_id: item.scope_id,
                        tablet_seq: item.tablet_seq,
                        sub_batch_id: item.sub_batch_id,
                        payload_sha256: item.payload_sha256,
                        piggybacked_committed_seq: TabletSeq::ZERO,
                        inline_series_defs: item.inline_defs.clone(),
                        samples: item.replicate_samples.to_timed_samples(),
                        exemplars: item.replicate_exemplars.clone(),
                    });
            }
        }

        for (sec_nid, frames) in by_secondary {
            let sec_node = self
                .nodes
                .get(&sec_nid)
                .ok_or_else(|| ClusterHttpError::unavailable("secondary node missing"))?;
            let mut pool = sec_node.pool.write();
            for frame in &frames {
                let fence = pool
                    .tablet_fence_state(frame.tablet_id)
                    .map_err(|e| ClusterHttpError::unavailable(e.to_string()))?;
                if fence.role != TabletRole::Secondary || fence.installed_epoch != frame.epoch {
                    return Err(ClusterHttpError::unavailable(
                        "secondary replica is not an active Secondary in write epoch",
                    ));
                }
            }
            let rep_outcome = pool.apply_node_replicate_batch(NodeReplicateBatch { frames });
            for res in rep_outcome.results {
                res.map_err(|e| ClusterHttpError::unavailable(e.to_string()))?;
            }
        }

        // Stage 3: Both Primary and Secondary WALs are durable on disk! Advance committed_seq on both
        // and publish updated watermarks & coverage to the control plane.
        let mut primary_watermarks: BTreeMap<NodeId, Vec<ReplicaWatermark>> = BTreeMap::new();
        let mut secondary_watermarks: BTreeMap<NodeId, Vec<ReplicaWatermark>> = BTreeMap::new();

        for item in &primary_durable {
            if let Some(pri_node) = self.nodes.get(&item.primary_node) {
                let (vis, cov) = {
                    let mut pool = pri_node.pool.write();
                    let vis = pool
                        .advance_committed_seq(item.tablet_id, item.epoch, item.tablet_seq)
                        .map_err(|e| ClusterHttpError::unavailable(e.to_string()))?;
                    let cov = pool
                        .tablet_coverage(item.tablet_id)
                        .map_err(|e| ClusterHttpError::unavailable(e.to_string()))?
                        .clone();
                    (vis, cov)
                };
                pri_node.commit_notify.notify();
                if let Some(lcp) = &self.local_cp {
                    lcp.sync_replica_state(
                        item.scope_group,
                        item.tablet_id,
                        item.primary_node,
                        item.epoch,
                        vis,
                        cov,
                    );
                }
                primary_watermarks
                    .entry(item.primary_node)
                    .or_default()
                    .push(ReplicaWatermark {
                        group: item.scope_group,
                        tablet: item.tablet_id,
                        committed: vis.0,
                        epoch: item.epoch,
                    });
            }

            if let Some(sec_nid) = item.secondary_node {
                if let Some(sec_node) = self.nodes.get(&sec_nid) {
                    let (vis, cov) = {
                        let mut pool = sec_node.pool.write();
                        let vis = pool
                            .advance_committed_seq(item.tablet_id, item.epoch, item.tablet_seq)
                            .map_err(|e| ClusterHttpError::unavailable(e.to_string()))?;
                        let cov = pool
                            .tablet_coverage(item.tablet_id)
                            .map_err(|e| ClusterHttpError::unavailable(e.to_string()))?
                            .clone();
                        (vis, cov)
                    };
                    if let Some(lcp) = &self.local_cp {
                        lcp.sync_replica_state(
                            item.scope_group,
                            item.tablet_id,
                            sec_nid,
                            item.epoch,
                            vis,
                            cov,
                        );
                    }
                    secondary_watermarks
                        .entry(sec_nid)
                        .or_default()
                        .push(ReplicaWatermark {
                            group: item.scope_group,
                            tablet: item.tablet_id,
                            committed: vis.0,
                            epoch: item.epoch,
                        });
                }
            }
        }

        let hb_now = self.clock.now();
        for (nid, wms) in primary_watermarks.into_iter().chain(secondary_watermarks) {
            let _ = self
                .control_plane
                .process_heartbeat_in_memory(nid, hb_now, hb_now, &wms);
        }

        Ok((primary_durable, write_tickets))
    }

    fn verify_local_write_completion(
        &self,
        primary_durable: &[PrimaryDurableSub],
        write_tickets: &WriteTickets,
    ) -> Result<(), ClusterHttpError> {
        if !primary_durable.is_empty() {
            let current = self
                .control_plane
                .routing_snapshot(self.clock.now())
                .map_err(|_| ClusterHttpError::unavailable("write placement unavailable"))?;
            for item in primary_durable {
                let node = &self.nodes[&item.primary_node];
                let pool = node.pool.read();
                let ticket = &write_tickets[&(item.primary_node, item.tablet_id)];
                let fence = node.check_primary_ticket(&pool, ticket, self.clock.as_ref())?;
                if active_primary(&current, item.scope_group, item.primary_node, fence)
                    .is_none_or(|r| r.secondary.as_ref().map(|s| s.node_id) != item.secondary_node)
                {
                    return Err(ClusterHttpError::unavailable("write placement changed"));
                }
            }
            // Checking other nodes can block on their pools. Keep the earliest original deadline.
            let now = self.clock.now();
            if write_tickets.values().any(|ticket| now >= ticket.deadline) {
                return Err(ClusterHttpError::unavailable(
                    "primary lease expired before acknowledgment",
                ));
            }
        }

        Ok(())
    }

    fn pin_scope_read_views(
        &self,
        auth: &AuthorizedReadContext,
        snapshot: &RoutingTableSnapshot,
        min_ts: i64,
        max_ts: i64,
        selection: &ReadSelection,
    ) -> Result<PinnedClusterRead, ClusterHttpError> {
        self.pin_scope_read_views_with_cancel(
            auth,
            snapshot,
            TimeRange { min_ts, max_ts },
            selection,
            None,
            None,
        )
    }

    fn pin_scope_read_views_with_cancel(
        &self,
        auth: &AuthorizedReadContext,
        snapshot: &RoutingTableSnapshot,
        range: TimeRange,
        selection: &ReadSelection,
        cancel: Option<&Arc<AtomicBool>>,
        attempt: Option<&mut QueryAttempt>,
    ) -> Result<PinnedClusterRead, ClusterHttpError> {
        if cancel.is_some_and(|flag| flag.load(Ordering::Relaxed)) {
            return Err(ClusterHttpError::cancelled());
        }
        if auth.authorized_scopes.is_empty() {
            return Ok(PinnedClusterRead {
                spans_promotion_switch: false,
                views: Vec::new(),
                tickets: Vec::new(),
            });
        }
        if self.product.is_some() {
            return self
                .pin_product_read_views(auth, snapshot, range, selection, cancel, attempt)
                .map_err(|err| self.after_storage_failure(err));
        }
        let TimeRange { min_ts, max_ts } = range;
        let viewer = auth.viewer_privilege();
        let fanout = hourwing_router::plan_query_fanout(
            auth,
            min_ts,
            max_ts,
            0,
            None,
            &QueryAstSummary::raw_selector(),
            PROMQL_PUSHDOWN_BUDGET_BYTES,
            snapshot,
        )
        .map_err(|e| ClusterHttpError::from_client_error(e.to_client_response(viewer)))?;

        let mut views = Vec::new();
        let mut tickets = Vec::new();
        let mut raw_storage_gaps: Vec<CoverageGap> = Vec::new();
        let mut merge_by_origin = false;

        for planned in &fanout.tablet_reads {
            if cancel.is_some_and(|flag| flag.load(Ordering::Relaxed)) {
                return Err(ClusterHttpError::cancelled());
            }
            let node = self
                .nodes
                .get(&planned.target_node)
                .ok_or_else(|| ClusterHttpError::unavailable("target read node missing"))?;

            if planned.role == SelectedReadRole::PrimaryLease {
                let ticket = {
                    let leases = node.leases.read();
                    let lease = leases.get(&planned.tablet_id).ok_or_else(|| {
                        ClusterHttpError::unavailable("primary monotonic read lease missing")
                    })?;
                    lease
                        .check_before_read(
                            planned.watermark.epoch,
                            planned.watermark.committed_seq,
                            None,
                            self.clock.as_ref(),
                        )
                        .map_err(|e| ClusterHttpError::unavailable(e.to_string()))?
                };
                tickets.push(PinnedReadTicket::Local(planned.target_node, ticket));
            }

            let required_seq = snapshot
                .group_topology(planned.scope_group)
                .ok()
                .and_then(|g| {
                    g.tablets()
                        .iter()
                        .find(|t| t.tablet_id == planned.tablet_id)
                })
                .and_then(|t| t.secondary.as_ref().map(|s| s.committed_seq))
                .map_or(planned.watermark.committed_seq, |sec_seq| {
                    planned.watermark.committed_seq.max(sec_seq)
                });
            let effective_watermark = ReadWatermark::new(planned.watermark.epoch, required_seq);

            let fallback_gap = {
                let pool = node.pool.read();
                let cov = pool
                    .tablet_coverage(planned.tablet_id)
                    .map_err(|e| ClusterHttpError::unavailable(e.to_string()))?;
                let gap = match cov.evaluate_query(required_seq, planned.effective_time_range) {
                    CoverageCheck::Complete => None,
                    CoverageCheck::WatermarkLagging { .. } => {
                        return Err(ClusterHttpError::unavailable(
                            "storage replica committed_seq lags behind required watermark",
                        ));
                    }
                    CoverageCheck::Gap(gap) => {
                        if planned.historical_fallback.is_none() {
                            raw_storage_gaps.push(gap);
                            continue;
                        }
                        Some(gap)
                    }
                };
                for &scope_id in &planned.target_scopes {
                    views.push(product::pin_local_view(
                        &self.query_memory,
                        &pool,
                        planned,
                        scope_id,
                        effective_watermark,
                        selection,
                    )?);
                }
                gap
            };

            // The planner chose a historical donor for the gap: read it too and merge by origin.
            // A donor that cannot serve the whole window fails the query closed.
            if let (Some(gap), Some(fb)) = (fallback_gap, &planned.historical_fallback) {
                match self.pin_donor_views(
                    planned,
                    effective_watermark,
                    fb.donor_node,
                    selection,
                )? {
                    Some(donor_views) => {
                        views.extend(donor_views);
                        merge_by_origin = true;
                    }
                    None => raw_storage_gaps.push(gap),
                }
            }
        }

        if !raw_storage_gaps.is_empty() {
            let sanitized = hourwing_router::DiagnosticFilter::sanitize_coverage_gaps(
                auth,
                snapshot,
                fanout.effective_time_range,
                &raw_storage_gaps,
            );
            let err = hourwing_router::RouterError::CoverageGap { gaps: sanitized };
            return Err(ClusterHttpError::from_client_error(
                err.to_client_response(viewer),
            ));
        }

        Ok(PinnedClusterRead {
            spans_promotion_switch: fanout.spans_promotion_switch || merge_by_origin,
            views,
            tickets,
        })
    }

    /// Opens read views on a historical donor when it is a serving replica whose own coverage
    /// is complete for the planned window at the required watermark. Returns `None` otherwise.
    fn pin_donor_views(
        &self,
        planned: &PlannedTabletRead,
        effective_watermark: ReadWatermark,
        donor_node: NodeId,
        selection: &ReadSelection,
    ) -> Result<Option<Vec<PinnedTabletView>>, ClusterHttpError> {
        let Some(donor) = self.nodes.get(&donor_node) else {
            return Ok(None);
        };
        let pool = donor.pool.read();
        let (Ok(fence), Ok(cov)) = (
            pool.tablet_fence_state(planned.tablet_id),
            pool.tablet_coverage(planned.tablet_id),
        ) else {
            return Ok(None);
        };
        if !matches!(fence.role, TabletRole::Primary | TabletRole::Secondary)
            || fence.committed_seq < effective_watermark.committed_seq
            || cov.evaluate_query(
                effective_watermark.committed_seq,
                planned.effective_time_range,
            ) != CoverageCheck::Complete
        {
            return Ok(None);
        }
        let mut views = Vec::with_capacity(planned.target_scopes.len());
        for &scope_id in &planned.target_scopes {
            views.push(product::pin_local_view(
                &self.query_memory,
                &pool,
                planned,
                scope_id,
                effective_watermark,
                selection,
            )?);
        }
        Ok(Some(views))
    }

    fn verify_tickets_before_return(
        &self,
        tickets: &[PinnedReadTicket],
    ) -> Result<(), ClusterHttpError> {
        self.verify_tickets_before_return_with_cancel(tickets, None, None)
    }

    fn verify_tickets_before_return_with_cancel(
        &self,
        tickets: &[PinnedReadTicket],
        cancel: Option<&Arc<AtomicBool>>,
        trace: Option<&query_attempt::Ordinary>,
    ) -> Result<(), ClusterHttpError> {
        if cancel.is_some_and(|flag| flag.load(Ordering::Relaxed)) {
            return Err(ClusterHttpError::cancelled());
        }
        if tickets.is_empty() {
            return Ok(());
        }
        if self.product.is_some() {
            return self
                .verify_product_tickets_with_cancel(tickets, cancel, trace)
                .map_err(|err| self.after_storage_failure(err));
        }
        // A control-plane revoke can occur while the engine evaluates a pinned read.
        // Fetch one directory for this group of tickets, then look up each tablet by slot.
        let current = self
            .control_plane
            .routing_snapshot(self.clock.now())
            .map_err(|_| ClusterHttpError::unavailable("read placement unavailable"))?;
        for entry in tickets {
            let PinnedReadTicket::Local(nid, ticket) = entry else {
                return Err(ClusterHttpError::internal("unexpected remote ticket"));
            };
            let node = self
                .nodes
                .get(nid)
                .ok_or_else(|| ClusterHttpError::unavailable("read node disappeared"))?;
            let pool = node.pool.read();
            let fence = node.check_primary_ticket(&pool, ticket, self.clock.as_ref())?;
            let group = pool
                .tablet_coverage(ticket.tablet_id)
                .map_err(|_| ClusterHttpError::unavailable("tablet coverage unavailable"))?
                .scope_group;
            if active_primary(&current, group, *nid, fence).is_none() {
                return Err(ClusterHttpError::unavailable("read placement changed"));
            }
        }
        let now = self.clock.now();
        if tickets.iter().any(
            |entry| matches!(entry, PinnedReadTicket::Local(_, ticket) if now >= ticket.deadline),
        ) {
            return Err(ClusterHttpError::unavailable(
                "primary lease expired during read",
            ));
        }
        Ok(())
    }

    /// Executes a PromQL instant (`/api/v1/query`) or range (`/api/v1/query_range`) query:
    /// - Runs Track-2 `u32` `SymbolId` streaming partial-aggregation pushdown across tablets when
    ///   eligible and annotation-free;
    /// - Seamlessly falls back to M4 bounded raw-series streaming + `Evaluator` for complex queries
    ///   (`quantile`, binary vector joins, `info()`, subqueries, `T_switch` crossings, or annotation-emitting series).
    #[allow(clippy::too_many_arguments)]
    pub fn execute_promql(
        &self,
        raw_uri: &str,
        headers: &[(&[u8], &[u8])],
        params: &[(String, String)],
        is_range: bool,
        use_start_timestamps: bool,
        started: Instant,
        deadline: Instant,
    ) -> Result<(Vec<u8>, Option<String>), ClusterHttpError> {
        self.promql_response(
            raw_uri,
            headers,
            params,
            is_range,
            use_start_timestamps,
            started,
            deadline,
        )
        .map(|(body, scope)| (body.bytes, scope))
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) fn promql_response(
        &self,
        raw_uri: &str,
        headers: &[(&[u8], &[u8])],
        params: &[(String, String)],
        is_range: bool,
        use_start_timestamps: bool,
        started: Instant,
        deadline: Instant,
    ) -> Result<(QueryOutput, Option<String>), ClusterHttpError> {
        let cancel = Arc::new(AtomicBool::new(false));
        self.promql_response_with_cancel(
            raw_uri,
            headers,
            params,
            is_range,
            use_start_timestamps,
            started,
            deadline,
            &cancel,
        )
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) fn promql_response_with_cancel(
        &self,
        raw_uri: &str,
        headers: &[(&[u8], &[u8])],
        params: &[(String, String)],
        is_range: bool,
        use_start_timestamps: bool,
        started: Instant,
        deadline: Instant,
        cancel: &Arc<AtomicBool>,
    ) -> Result<(QueryOutput, Option<String>), ClusterHttpError> {
        check_deadline_or_cancel(deadline, cancel)?;
        let (auth, snapshot) = self.authorize_read_request(raw_uri, headers)?;
        let prepared = prepare_promql_query(params, is_range)?;
        self.promql_response_with_auth(
            auth,
            snapshot,
            params,
            &prepared,
            use_start_timestamps,
            started,
            deadline,
            cancel,
        )
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) fn promql_response_prepared(
        &self,
        raw_uri: &str,
        headers: &[(&[u8], &[u8])],
        params: &[(String, String)],
        prepared: &PreparedPromqlQuery,
        use_start_timestamps: bool,
        started: Instant,
        deadline: Instant,
        cancel: &Arc<AtomicBool>,
    ) -> Result<(QueryOutput, Option<String>), ClusterHttpError> {
        check_deadline_or_cancel(deadline, cancel)?;
        let (auth, snapshot) = self.authorize_read_request(raw_uri, headers)?;
        self.promql_response_with_auth(
            auth,
            snapshot,
            params,
            prepared,
            use_start_timestamps,
            started,
            deadline,
            cancel,
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn promql_response_with_auth(
        &self,
        auth: AuthorizedReadContext,
        snapshot: Arc<RoutingTableSnapshot>,
        params: &[(String, String)],
        prepared: &PreparedPromqlQuery,
        use_start_timestamps: bool,
        started: Instant,
        deadline: Instant,
        cancel: &Arc<AtomicBool>,
    ) -> Result<(QueryOutput, Option<String>), ClusterHttpError> {
        let limit = prepared.limit;
        let bounds = prepared.bounds.resolve();
        let lookback = prepared.lookback;
        let expression = first_param(params, "query").unwrap_or_default();
        let query = &prepared.query;
        let expr = query.expr();

        let (start, end, step) = match bounds {
            PromBounds::Instant(t) => (t, t, 0),
            PromBounds::Range(timing) => timing.grid(),
        };
        let subquery_step = prepared.subquery_step;
        let storage_plan = plan_reads(expr, start, end, step, lookback, subquery_step)
            .map_err(ClusterHttpError::execution)?;

        let grid = QueryGrid::new(start, end, step, lookback, subquery_step)
            .with_start_timestamps(use_start_timestamps)
            .with_max_steps(PROMQL_MAX_STEPS);
        let split = HistogramSplit::find(expr);
        let split_expr = split.and_then(|plan| plan.format_aggregate(grid));
        let (partial_expr_str, partial_expr_ast, partial_split) =
            match (split, split_expr.as_deref()) {
                (Some(plan), Some(inner)) => (inner, plan.aggregate(), Some(plan)),
                _ => (expression, expr, None),
            };
        let partial_started = Instant::now();
        let mut ordinary_window = None;
        let (partial, mut attempt) = QueryAttempt::observe_partials(partial_started, || {
            self.try_product_partials(
                &auth,
                &snapshot,
                partial_expr_str,
                partial_expr_ast,
                grid,
                deadline,
                cancel,
            )
        });
        let force_raw_evaluator = match partial? {
            product::ProductPartialOutcome::Complete {
                value,
                tickets,
                rate,
                sample_next,
            } => {
                check_deadline_or_cancel(deadline, cancel).inspect_err(|e| attempt.failed(e))?;
                let memory = SeriesMemory::new(self.query_memory.reservation());
                let (result, annotations) = if let Some(plan) = partial_split {
                    let PromResult::General(pushdown_val) = value else {
                        return Err(ClusterHttpError::internal(
                            "unexpected histogram partial result type",
                        ));
                    };
                    let _held = memory.reserve_result(&pushdown_val)?;
                    let empty = MemorySource::default();
                    let mut evaluator = Evaluator::new(&empty).with_query_positions(query);
                    evaluator.max_points = PROMQL_MAX_POINTS;
                    evaluator.max_steps = PROMQL_MAX_STEPS;
                    evaluator.max_eval_steps = PROMQL_MAX_EVAL_WORK;
                    evaluator.deadline = Some(deadline);
                    evaluator.cancel = Some(Arc::clone(cancel));
                    let evaluated = match bounds {
                        PromBounds::Instant(ts) => {
                            evaluator.instant_with_histogram_sum(plan, ts, pushdown_val)
                        }
                        PromBounds::Range(timing) => {
                            evaluator.range_with_histogram_sum(plan, timing, pushdown_val)
                        }
                    }
                    .map_err(ClusterHttpError::execution)?;
                    (
                        PromResult::General(evaluated),
                        evaluator.annotations(expression),
                    )
                } else {
                    (value, (Vec::new(), Vec::new()))
                };
                let stats = first_param(params, "stats").map(|mode| WireStats {
                    mode,
                    execution: started.elapsed(),
                    evaluation: partial_started.elapsed(),
                });
                attempt.encoding(Evaluation::Product);
                let bytes = encode_promql_success(
                    &memory,
                    result,
                    start,
                    limit,
                    stats,
                    annotations,
                    deadline,
                )?;
                attempt.verify(!tickets.is_empty(), |trace| {
                    self.verify_tickets_before_return_with_cancel(&tickets, Some(cancel), trace)
                })?;
                if let Some(plan) = sample_next {
                    plan.sample_next(&self.window_planner);
                }
                let completed = if rate {
                    &self.metrics.storage_rate_queries
                } else {
                    &self.metrics.storage_window_queries
                };
                completed.fetch_add(1, Ordering::Relaxed);
                self.metrics
                    .pushdown_queries_executed
                    .fetch_add(1, Ordering::Relaxed);
                attempt.returned();
                return Ok((bytes, auth.passthrough_scope_org_id));
            }
            product::ProductPartialOutcome::UseRawEvaluator => true,
            product::ProductPartialOutcome::Ordinary(plan) => {
                ordinary_window = Some(plan);
                false
            }
            product::ProductPartialOutcome::Ineligible => false,
        };

        let pinned = if storage_plan.selectors.is_empty() && storage_plan.info.is_empty() {
            PinnedClusterRead {
                spans_promotion_switch: false,
                views: Vec::new(),
                tickets: Vec::new(),
            }
        } else {
            let mut min_ts = i64::MAX;
            let mut max_ts = i64::MIN;
            for (_, r) in &storage_plan.selectors {
                min_ts = min_ts.min(*r.start());
                max_ts = max_ts.max(*r.end());
            }
            for r in storage_plan.info.values() {
                min_ts = min_ts.min(*r.start());
                max_ts = max_ts.max(*r.end());
            }
            if min_ts > max_ts {
                min_ts = start.saturating_sub(lookback);
                max_ts = end;
            }
            self.pin_scope_read_views_with_cancel(
                &auth,
                &snapshot,
                TimeRange { min_ts, max_ts },
                &ReadSelection::promql(&storage_plan),
                Some(cancel),
                Some(&mut attempt),
            )?
        };

        check_deadline_or_cancel(deadline, cancel).inspect_err(|e| attempt.failed(e))?;

        // Attempt Track-2 `u32` `SymbolId` streaming tablet partial-aggregation pushdown first!
        let eval_started = Instant::now();
        let pinned_pushdown = if force_raw_evaluator {
            None
        } else {
            let inner = split.map_or(expr, |plan| plan.aggregate());
            analyze_pushdown(inner, grid, pinned.spans_promotion_switch).ok()
        };
        if let Some(AstPushdownPlan::PartialAgg(spec)) = pinned_pushdown {
            // Only single-scope queries preserve global group-key disjointness without scope tags;
            // multi-scope `<tenant>:*` wildcard queries fall back to central evaluation.
            if auth.authorized_scopes.len() <= 1 {
                if let Some(pushdown_val) = self.try_execute_pushdown(
                    &spec,
                    &pinned.views,
                    deadline,
                    cancel,
                    ordinary_window.as_mut(),
                )? {
                    check_deadline_or_cancel(deadline, cancel)
                        .inspect_err(|e| attempt.failed(e))?;
                    let memory = SeriesMemory::new(self.query_memory.reservation());
                    let (result, annotations) = if let Some(plan) = split {
                        let _held = memory.reserve_result(&pushdown_val)?;
                        // The only storage input has already been read. Evaluate
                        // the original suffix on exact grid points, preserving
                        // diagnostic positions and this request's deadline.
                        let empty = MemorySource::default();
                        let mut evaluator = Evaluator::new(&empty).with_query_positions(query);
                        evaluator.max_points = PROMQL_MAX_POINTS;
                        evaluator.max_steps = PROMQL_MAX_STEPS;
                        evaluator.max_eval_steps = PROMQL_MAX_EVAL_WORK;
                        evaluator.deadline = Some(deadline);
                        evaluator.cancel = Some(Arc::clone(cancel));
                        let value = match bounds {
                            PromBounds::Instant(ts) => {
                                evaluator.instant_with_histogram_sum(plan, ts, pushdown_val)
                            }
                            PromBounds::Range(timing) => {
                                evaluator.range_with_histogram_sum(plan, timing, pushdown_val)
                            }
                        }
                        .map_err(ClusterHttpError::execution)?;
                        (value, evaluator.annotations(expression))
                    } else {
                        (pushdown_val, (Vec::new(), Vec::new()))
                    };
                    self.metrics
                        .pushdown_queries_executed
                        .fetch_add(1, Ordering::Relaxed);
                    let stats = first_param(params, "stats").map(|mode| WireStats {
                        mode,
                        execution: started.elapsed(),
                        evaluation: eval_started.elapsed(),
                    });
                    attempt.encoding(Evaluation::Pinned);
                    let bytes = encode_promql_success(
                        &memory,
                        result,
                        start,
                        limit,
                        stats,
                        annotations,
                        deadline,
                    )?;
                    attempt.verify(!pinned.tickets.is_empty(), |trace| {
                        self.verify_tickets_before_return_with_cancel(
                            &pinned.tickets,
                            Some(cancel),
                            trace,
                        )
                    })?;
                    if let Some(plan) = ordinary_window {
                        plan.verified(&self.window_planner);
                    }
                    attempt.returned();
                    return Ok((bytes, auth.passthrough_scope_org_id));
                }
            }
        }

        // M4 Raw-Series Streaming Fallback Path (`Evaluator` with full Prometheus 3.16.0 annotations).
        let source = load_cluster_series_source(
            self.query_memory.reservation(),
            storage_plan,
            &pinned.views,
            pinned.spans_promotion_switch,
            deadline,
            cancel,
        )?;
        let mut evaluator = Evaluator::new(&source).with_query_positions(query);
        evaluator.use_start_timestamps = use_start_timestamps;
        evaluator.lookback = lookback;
        evaluator.max_points = PROMQL_MAX_POINTS;
        evaluator.max_steps = PROMQL_MAX_STEPS;
        evaluator.max_eval_steps = PROMQL_MAX_EVAL_WORK;
        evaluator.deadline = Some(deadline);
        evaluator.cancel = Some(Arc::clone(cancel));

        let fallback_eval_started = Instant::now();
        let raw_val = match bounds {
            PromBounds::Instant(t) => evaluator.instant(expr, t),
            PromBounds::Range(timing) => evaluator.range_with_timing(expr, timing),
        };
        check_deadline_or_cancel(deadline, cancel).inspect_err(|e| attempt.failed(e))?;
        let value = source.check_result(raw_val)?;
        self.metrics
            .fallback_queries_executed
            .fetch_add(1, Ordering::Relaxed);

        let stats = first_param(params, "stats").map(|mode| WireStats {
            mode,
            execution: started.elapsed(),
            evaluation: fallback_eval_started.elapsed(),
        });
        attempt.encoding(Evaluation::Raw);
        let bytes = encode_promql_success(
            &source.retained,
            value,
            start,
            limit,
            stats,
            evaluator.annotations(expression),
            deadline,
        )?;
        attempt.verify(!pinned.tickets.is_empty(), |trace| {
            self.verify_tickets_before_return_with_cancel(&pinned.tickets, Some(cancel), trace)
        })?;
        attempt.returned();
        Ok((bytes, auth.passthrough_scope_org_id))
    }

    /// Executes `execute_tablet_partial` per pinned view and merges the partials with
    /// `try_merge_tablet_partials` on this coordinator.
    /// Returns `Ok(None)` if any scanned series triggers a Prometheus `warning`/`info` diagnostic
    /// condition so `execute_promql` seamlessly falls back to `Evaluator` for exact annotations.
    fn try_execute_pushdown(
        &self,
        spec: &PushdownSpec,
        views: &[PinnedTabletView],
        deadline: Instant,
        cancel: &AtomicBool,
        mut ordinary_window: Option<&mut window_cost::Plan>,
    ) -> Result<Option<Value>, ClusterHttpError> {
        let engine_matchers = compile_prom_matchers_for_storage(spec.matchers())?;
        let read_tr = TimeRange::inclusive(*spec.read_window.start(), *spec.read_window.end())
            .map_err(|e| ClusterHttpError::bad_data(e.to_string()))?;

        let budget = QueryMemoryBudget::new(PROMQL_PUSHDOWN_BUDGET_BYTES);
        let mut read_budget = StreamReadBudget::new();
        let mut partials_held = self.query_memory.reservation();
        let mut partials: Vec<TabletPartialBatch> = Vec::with_capacity(views.len());

        for pv in views {
            check_deadline_or_cancel(deadline, cancel)?;
            let mut definitions = self.query_memory.reservation();
            let mut dict = SymbolDictionary::new();
            let mut matched_defs: Vec<(SeriesDef, Vec<(SymbolId, SymbolId)>)> = Vec::new();
            for def in pv.view.visible_series() {
                if !matchers_match_canonical(&engine_matchers, &def.canonical_labels) {
                    continue;
                }
                let mut sym_pairs = Vec::with_capacity(def.canonical_labels.len());
                for lbl in &def.canonical_labels {
                    let prev_len = dict.len();
                    let k_sym = dict.intern(&lbl.name);
                    if dict.len() > prev_len {
                        budget
                            .charge(lbl.name.len() + 24)
                            .map_err(map_pushdown_error)?;
                    }
                    let prev_len = dict.len();
                    let v_sym = dict.intern(&lbl.value);
                    if dict.len() > prev_len {
                        budget
                            .charge(lbl.value.len() + 24)
                            .map_err(map_pushdown_error)?;
                    }
                    sym_pairs.push((k_sym, v_sym));
                }
                reserve_one(&mut matched_defs, &mut definitions)?;
                definitions.add(label_bytes(&def.canonical_labels) + vec_bytes(&sym_pairs))?;
                matched_defs.push((def, sym_pairs));
            }

            let mut cursor = TabletViewPushdownCursor::new(
                self.query_memory.reservation(),
                pv.view.as_ref(),
                matched_defs,
                read_tr,
                spec,
                &mut read_budget,
                deadline,
                cancel,
            );
            let partial = match execute_tablet_partial(spec, &dict, &mut cursor, &budget) {
                Ok(batch) => batch,
                Err(err) => {
                    if cursor.needs_annotation_fallback {
                        return Ok(None);
                    }
                    if let Some(qerr) = cursor.aborted_error.take() {
                        return Err(qerr);
                    }
                    return Err(map_pushdown_error(err));
                }
            };
            if cursor.needs_annotation_fallback {
                return Ok(None);
            }
            if let Some(qerr) = cursor.aborted_error.take() {
                return Err(qerr);
            }
            partials_held.add(partial.heap_bytes())?;
            if let Some(plan) = ordinary_window.as_deref_mut() {
                plan.observe(&read_budget, &partial);
            }
            partials.push(partial);
        }

        let merged =
            try_merge_tablet_partials(spec, &partials, &budget).map_err(map_pushdown_error)?;
        let point_count: usize = match &merged {
            Value::Vector(v) => v.len(),
            Value::Matrix(m) => m.iter().map(|s| s.samples.len()).sum(),
            Value::Scalar(_) | Value::String(_) => 1,
        };
        if point_count > PROMQL_MAX_POINTS {
            return Err(ClusterHttpError::cost_limit("point budget exceeded"));
        }
        Ok(Some(merged))
    }

    /// Executes `/api/v1/series`, `/api/v1/labels`, and `/api/v1/label/<name>/values` isolated to the caller's scopes.
    pub fn execute_discovery(
        &self,
        raw_uri: &str,
        headers: &[(&[u8], &[u8])],
        params: &[(String, String)],
        endpoint: DiscoveryEndpoint,
    ) -> Result<(Vec<u8>, Option<String>), ClusterHttpError> {
        self.discovery_response(raw_uri, headers, params, endpoint)
            .map(|(body, scope)| (body.bytes, scope))
    }

    pub(crate) fn discovery_response(
        &self,
        raw_uri: &str,
        headers: &[(&[u8], &[u8])],
        params: &[(String, String)],
        endpoint: DiscoveryEndpoint,
    ) -> Result<(QueryOutput, Option<String>), ClusterHttpError> {
        let (auth, snapshot) = self.authorize_read_request(raw_uri, headers)?;
        let required = matches!(endpoint, DiscoveryEndpoint::Series);
        let target_label = match &endpoint {
            DiscoveryEndpoint::LabelValues(raw) => Some(
                parse_discovery_label_name(raw).map_err(ClusterHttpError::from_request_error)?,
            ),
            _ => None,
        };
        let limit_raw = parse_limit_param(params).map_err(ClusterHttpError::from_request_error)?;
        let limit = if limit_raw == 0 {
            usize::MAX
        } else {
            limit_raw
        };
        let range =
            parse_discovery_time_range(params).map_err(ClusterHttpError::from_request_error)?;
        let selectors = parse_discovery_selectors(params, required)
            .map_err(ClusterHttpError::from_request_error)?;

        let selection = ReadSelection::discovery(&selectors, *range.start(), *range.end());
        let pinned =
            self.pin_scope_read_views(&auth, &snapshot, *range.start(), *range.end(), &selection)?;
        let tr = TimeRange::inclusive(*range.start(), *range.end())
            .map_err(|e| ClusterHttpError::bad_data(e.to_string()))?;

        let mut candidate_count = 0u64;
        let mut scanned_rows = 0usize;
        let mut matched_held = self.query_memory.reservation();
        let mut matched_series: BTreeSet<Vec<CanonicalLabel>> = BTreeSet::new();

        for pv in &pinned.views {
            for def in pv.view.visible_series() {
                candidate_count += 1;
                if candidate_count > DISCOVERY_MAX_CANDIDATES {
                    return Err(ClusterHttpError::cost_limit(
                        "discovery series candidate budget exceeded",
                    ));
                }
                if !selectors_match_canonical(&selectors, &def.canonical_labels) {
                    continue;
                }
                let samples = pv
                    .view
                    .query_series_samples(def.series_id, tr)
                    .map_err(|e| ClusterHttpError::unavailable(e.to_string()))?;
                scanned_rows = scanned_rows.saturating_add(samples.len());
                if scanned_rows > DISCOVERY_MAX_SCAN_ROWS {
                    return Err(ClusterHttpError::cost_limit(
                        "discovery sample scan budget exceeded",
                    ));
                }
                if !samples.is_empty() {
                    let bytes =
                        size_of::<Vec<CanonicalLabel>>() + label_bytes(&def.canonical_labels);
                    if matched_series.insert(def.canonical_labels) {
                        matched_held.add(bytes)?;
                    }
                }
            }
        }

        let mut output = self.query_memory.reservation();
        let mut out = String::from("{\"status\":\"success\",\"data\":");
        let mut truncated = false;

        match endpoint {
            DiscoveryEndpoint::Series => {
                out.push('[');
                for (count, labels) in matched_series.into_iter().enumerate() {
                    if count == limit {
                        truncated = true;
                        break;
                    }
                    if count != 0 {
                        out.push(',');
                    }
                    out.push('{');
                    for (i, lbl) in labels.iter().enumerate() {
                        if i != 0 {
                            out.push(',');
                        }
                        write_json_str(&mut out, lbl.name.as_bytes());
                        out.push(':');
                        write_json_str(&mut out, lbl.value.as_bytes());
                        check_json_response_len(&out)?;
                        output.resize(out.capacity())?;
                    }
                    out.push('}');
                    matched_held.release(size_of::<Vec<CanonicalLabel>>() + label_bytes(&labels));
                    check_json_response_len(&out)?;
                    output.resize(out.capacity())?;
                }
                out.push(']');
            }
            DiscoveryEndpoint::LabelNames | DiscoveryEndpoint::LabelValues(_) => {
                let mut distinct_held = self.query_memory.reservation();
                let mut distinct: BTreeSet<String> = BTreeSet::new();
                let keep = limit.saturating_add(1);
                for labels in &matched_series {
                    for lbl in labels {
                        let item = match target_label.as_deref() {
                            None => lbl.name.as_str(),
                            Some(wanted) if wanted == lbl.name => lbl.value.as_str(),
                            Some(_) => continue,
                        };
                        if distinct.insert(item.to_owned()) {
                            if distinct.len() > keep {
                                if let Some(removed) = distinct.pop_last() {
                                    distinct_held.replace(removed.len(), item.len())?;
                                }
                            } else {
                                distinct_held.add(size_of::<String>() + item.len())?;
                            }
                        }
                        if distinct.len() > DISCOVERY_MAX_LABEL_RESULTS {
                            return Err(ClusterHttpError::cost_limit(
                                "too many distinct label results",
                            ));
                        }
                    }
                }
                drop(matched_series);
                drop(matched_held);
                truncated = distinct.len() > limit;
                out.push('[');
                for (i, val) in distinct.into_iter().take(limit).enumerate() {
                    if i != 0 {
                        out.push(',');
                    }
                    write_json_str(&mut out, val.as_bytes());
                    distinct_held.release(size_of::<String>() + val.len());
                    check_json_response_len(&out)?;
                    output.resize(out.capacity())?;
                }
                out.push(']');
            }
        }

        if truncated {
            out.push_str(",\"warnings\":[\"results truncated due to limit\"]");
        }
        out.push('}');
        check_json_response_len(&out)?;
        output.resize(out.capacity())?;
        self.verify_tickets_before_return(&pinned.tickets)?;
        Ok((
            QueryOutput::new(out.into_bytes(), output)?,
            auth.passthrough_scope_org_id,
        ))
    }

    /// Executes `GET /api/v1/metadata` strictly isolated to the caller's authorized `ScopeId`s.
    pub fn execute_metadata(
        &self,
        raw_uri: &str,
        headers: &[(&[u8], &[u8])],
        query_params: &[(String, String)],
    ) -> Result<(Vec<u8>, Option<String>), ClusterHttpError> {
        self.metadata_response(raw_uri, headers, query_params)
            .map(|(body, scope)| (body.bytes, scope))
    }

    pub(crate) fn metadata_response(
        &self,
        raw_uri: &str,
        headers: &[(&[u8], &[u8])],
        query_params: &[(String, String)],
    ) -> Result<(QueryOutput, Option<String>), ClusterHttpError> {
        let (auth, _snapshot) = self.authorize_read_request(raw_uri, headers)?;
        let find = |name: &str| {
            query_params
                .iter()
                .find(|(k, _)| k == name)
                .map(|(_, v)| v.as_str())
                .filter(|s| !s.is_empty())
        };
        let metric_filter = find("metric").map(str::to_owned);
        let limit = match find("limit") {
            Some(raw) => {
                let count = raw
                    .parse::<isize>()
                    .map_err(|_| ClusterHttpError::bad_data("limit must be an integer"))?;
                usize::try_from(count).unwrap_or(usize::MAX)
            }
            None => usize::MAX,
        };
        let per_metric = match find("limit_per_metric") {
            Some(raw) => {
                let count = raw.parse::<isize>().map_err(|_| {
                    ClusterHttpError::bad_data("limit_per_metric must be an integer")
                })?;
                if count > 0 {
                    count as usize
                } else {
                    usize::MAX
                }
            }
            None => usize::MAX,
        };

        let mut merged_families: BTreeMap<String, Vec<serde_json::Value>> = BTreeMap::new();
        if limit > 0 {
            for &scope in &auth.authorized_scopes {
                for (family, records) in self.read_metadata(scope, metric_filter.as_deref())? {
                    let entry = merged_families.entry(family).or_default();
                    for rec in records {
                        let value = json!({"type": rec.kind, "help": rec.help, "unit": rec.unit});
                        if entry.len() < per_metric && !entry.contains(&value) {
                            entry.push(value);
                        }
                    }
                }
            }
        }

        let limited_data: BTreeMap<String, Vec<serde_json::Value>> =
            merged_families.into_iter().take(limit).collect();
        let body = serde_json::to_vec(&json!({"status": "success", "data": limited_data}))
            .map_err(|e| ClusterHttpError::internal(e.to_string()))?;
        Ok((
            QueryOutput::new(body, self.query_memory.reservation())?,
            auth.passthrough_scope_org_id,
        ))
    }

    /// Executes `POST /api/v1/read` (Prometheus Remote Read `SAMPLES`) across target tablets.
    pub fn execute_remote_read(
        &self,
        raw_uri: &str,
        headers: &[(&[u8], &[u8])],
        compressed_body: &[u8],
    ) -> Result<(Vec<u8>, Option<String>), ClusterHttpError> {
        self.remote_read_response(raw_uri, headers, compressed_body)
            .map(|(body, scope)| (body.bytes, scope))
    }

    pub(crate) fn remote_read_response(
        &self,
        raw_uri: &str,
        headers: &[(&[u8], &[u8])],
        compressed_body: &[u8],
    ) -> Result<(QueryOutput, Option<String>), ClusterHttpError> {
        let (auth, snapshot) = self.authorize_read_request(raw_uri, headers)?;
        let decoded_len =
            snappy_decoded_len(compressed_body).map_err(|e| ClusterHttpError::bad_data(e.0))?;
        if decoded_len > REMOTE_READ_MAX_DECODED {
            return Err(ClusterHttpError::new(
                413,
                "cost_limit",
                "remote read decoded body exceeds 4 MiB",
                true,
            ));
        }
        let mut request = self.query_memory.reservation();
        request.add(decoded_len)?;
        let mut raw = Vec::new();
        snappy_decompress(compressed_body, REMOTE_READ_MAX_DECODED, &mut raw)
            .map_err(|e| ClusterHttpError::bad_data(e.0))?;
        let queries = decode_remote_read_request(&raw).map_err(map_remote_read_error)?;

        let mut protobuf = self.query_memory.reservation();
        let mut scratch = self.query_memory.reservation();
        let mut max_scratch = 0;
        let mut response = SamplesResponse::new(REMOTE_READ_MAX_RESPONSE);
        let mut series_seen = 0u64;
        let mut rows_seen = 0usize;

        let mut tickets = BTreeMap::new();
        let mut product_tickets = Vec::new();
        for query in &queries {
            let mut result_len = 0;
            let matchers = compile_remote_read_matchers(&query.matchers)?;
            if query.start_ms > query.end_ms {
                protobuf.add(2)?;
                response.finish_result().map_err(map_remote_read_error)?;
                continue;
            }
            let selection = ReadSelection::engine(
                MatcherEngine::BoundedEngine,
                std::slice::from_ref(&matchers),
                query.start_ms,
                query.end_ms,
            );
            let pinned = self.pin_scope_read_views(
                &auth,
                &snapshot,
                query.start_ms,
                query.end_ms,
                &selection,
            )?;
            let tr = TimeRange::inclusive(query.start_ms, query.end_ms)
                .map_err(|e| ClusterHttpError::bad_data(e.to_string()))?;

            // Merge by `(ScopeId, Vec<CanonicalLabel>)` across tablets so a `T_switch` promoted series is stitched cleanly.
            let mut merge_memory = SeriesMemory::new(self.query_memory.reservation());
            let mut by_series = Stitched::new();

            for pv in &pinned.views {
                for def in pv.view.visible_series() {
                    if !matchers_match_canonical(&matchers, &def.canonical_labels) {
                        continue;
                    }
                    let samples = pv
                        .view
                        .query_series_samples(def.series_id, tr)
                        .map_err(|e| ClusterHttpError::unavailable(e.to_string()))?;
                    if samples.is_empty() {
                        continue;
                    }
                    stitch(
                        &mut by_series,
                        &mut merge_memory,
                        pv.scope_id,
                        def.canonical_labels,
                        samples,
                        pv.pinned_rows,
                    )?;
                }
            }

            for entry in pinned.tickets {
                let PinnedReadTicket::Local(node, ticket) = entry else {
                    product_tickets.push(entry);
                    continue;
                };
                // Several queries may pin the same tablet. Keep the most restrictive deadline.
                let previous = tickets
                    .entry((node, ticket.tablet_id, ticket.watermark.epoch))
                    .or_insert((node, ticket));
                if ticket.deadline < previous.1.deadline {
                    previous.1 = ticket;
                }
            }

            for ((_, labels), sample_map) in by_series {
                series_seen += 1;
                if series_seen > REMOTE_READ_MAX_SERIES {
                    return Err(ClusterHttpError::new(
                        413,
                        "cost_limit",
                        "remote read series budget exceeded",
                        true,
                    ));
                }
                rows_seen = rows_seen.saturating_add(sample_map.len());
                if rows_seen > REMOTE_READ_MAX_ROWS {
                    return Err(ClusterHttpError::new(
                        413,
                        "cost_limit",
                        "remote read sample budget exceeded",
                        true,
                    ));
                }
                let consumed = stitched_bytes(&labels, sample_map.len());
                let mut staging = self.query_memory.reservation();
                staging.add(
                    labels.len() * size_of::<(&[u8], &[u8])>()
                        + sample_map.len() * size_of::<(i64, SampleValue)>(),
                )?;
                let borrowed_labels: Vec<(&[u8], &[u8])> = labels
                    .iter()
                    .map(|l| (l.name.as_bytes(), l.value.as_bytes()))
                    .collect();
                let mut times = Vec::with_capacity(sample_map.len());
                let mut values = Vec::with_capacity(sample_map.len());
                for (ts, smp) in sample_map {
                    times.push(ts);
                    values.push(smp.value);
                }
                result_len += remote_series_bytes(&borrowed_labels, &times, &values);
                if result_len > max_scratch {
                    max_scratch = result_len;
                    scratch.resize(max_scratch)?;
                }
                response
                    .push_mixed_series(&borrowed_labels, &times, &values)
                    .map_err(map_remote_read_error)?;
                merge_memory.finish_remote_series(consumed, values);
            }
            protobuf.add(message_bytes(result_len))?;
            response.finish_result().map_err(map_remote_read_error)?;
        }

        let encoded = response.into_bytes();
        drop(scratch);
        protobuf.resize(encoded.capacity())?;
        let mut output = self.query_memory.reservation();
        let bytes = snappy_compress(&encoded);
        output.add(bytes.capacity())?;
        product_tickets.extend(
            tickets
                .into_values()
                .map(|(node, ticket)| PinnedReadTicket::Local(node, ticket)),
        );
        self.verify_tickets_before_return(&product_tickets)?;
        Ok((
            QueryOutput::new(bytes, output)?,
            auth.passthrough_scope_org_id,
        ))
    }

    /// Executes `GET /api/v1/status/cardinality` (global diagnostic when unrouted, or tenant-scoped
    /// whenever a `RouteKey` is supplied via `/r/<route_key>/...`, `X-Scope-OrgID`, or `X-Hourwing-Route-Key`).
    pub fn execute_cardinality_status(
        &self,
        raw_uri: &str,
        headers: &[(&[u8], &[u8])],
        params: &[(String, String)],
    ) -> Result<Vec<u8>, ClusterHttpError> {
        self.execute_cardinality_status_with_cancel(raw_uri, headers, params, None)
    }

    pub(crate) fn execute_cardinality_status_with_cancel(
        &self,
        raw_uri: &str,
        headers: &[(&[u8], &[u8])],
        params: &[(String, String)],
        cancel: Option<&crate::peer_rpc::StreamCancel>,
    ) -> Result<Vec<u8>, ClusterHttpError> {
        use product::cardinality::governance::{
            aggregate_cluster_governance_exact_sorted, GovernanceSortOrder,
            DEFAULT_GOVERNANCE_WINDOW_SECS, MAX_GOVERNANCE_LIMIT, MAX_GOVERNANCE_WINDOW_SECS,
            MIN_GOVERNANCE_WINDOW_SECS,
        };
        let anon_viewer = ViewerPrivilege::Tenant {
            authorized_scopes: &[],
        };
        let extracted = extract_http_route(raw_uri, headers.iter().copied())
            .map_err(|e| ClusterHttpError::from_client_error(e.to_client_response(anon_viewer)))?;
        let (scope_filter, snapshot) = if extracted.route_key.is_some() {
            let (auth, snapshot) = self.authorize_read_request(raw_uri, headers)?;
            let filter: BTreeSet<ScopeId> = auth.authorized_scopes.into_iter().collect();
            (Some(filter), snapshot)
        } else {
            self.authorize_diagnostics_headers(headers)?;
            let snapshot = self.refresh_snapshot()?;
            (None, snapshot)
        };
        let is_scoped = scope_filter.is_some();

        let limit = match first_param(params, "limit") {
            None => 10usize,
            Some(raw) => {
                let parsed = raw
                    .parse::<i64>()
                    .map_err(|_| ClusterHttpError::bad_data("limit must be a positive number"))?;
                if parsed < 1 {
                    return Err(ClusterHttpError::bad_data(
                        "limit must be a positive number",
                    ));
                }
                if parsed > MAX_GOVERNANCE_LIMIT as i64 {
                    return Err(ClusterHttpError::bad_data(format!(
                        "limit must not exceed {MAX_GOVERNANCE_LIMIT}"
                    )));
                }
                parsed as usize
            }
        };

        let sort = match first_param(params, "sort") {
            None | Some("active") => GovernanceSortOrder::Active,
            Some("new_series_rate") | Some("rate") => GovernanceSortOrder::NewSeriesRate,
            Some(_) => {
                return Err(ClusterHttpError::bad_data(
                    "sort must be 'active' or 'new_series_rate'",
                ))
            }
        };

        let window_secs = match first_param(params, "window") {
            None => DEFAULT_GOVERNANCE_WINDOW_SECS,
            Some(raw) => {
                let secs = if let Ok(v) = raw.parse::<u64>() {
                    v
                } else if let Ok(Some(ns)) =
                    parse_duration_nanos_param(&[("window".to_owned(), raw.to_owned())], "window")
                {
                    if ns <= 0 {
                        return Err(ClusterHttpError::bad_data("window must be positive"));
                    }
                    (ns as u64) / 1_000_000_000
                } else {
                    return Err(ClusterHttpError::bad_data(
                        "window must be a positive duration (e.g. 5m, 15m, 60m, or seconds)",
                    ));
                };
                secs.clamp(MIN_GOVERNANCE_WINDOW_SECS, MAX_GOVERNANCE_WINDOW_SECS)
            }
        };
        let window_ms = (window_secs as i64).saturating_mul(1000);

        let mut scope_names: BTreeMap<u32, String> =
            BTreeMap::from([(0, "default".to_owned()), (1, "platform".to_owned())]);
        for sid in snapshot.directory().all_user_scopes() {
            if let Some(rk) = snapshot.resolve_route_key(sid) {
                scope_names.insert(sid.0, rk.as_str().to_owned());
            }
        }

        let value = if let Some(product) = &self.product {
            let (snapshots, report, exact_attr, coverage) = self.collect_cardinality_governance(
                product,
                window_ms,
                window_secs,
                scope_filter.as_ref(),
                cancel,
            );
            let (quota_cfg, defaults) = {
                let card = product.cardinality.read();
                (card.config().clone(), card.defaults())
            };
            aggregate_cluster_governance_exact_sorted(
                &snapshots,
                &scope_names,
                &quota_cfg,
                defaults,
                limit,
                window_secs,
                report.partial,
                is_scoped,
                Some(&report),
                exact_attr.as_ref(),
                Some(&coverage),
                sort,
            )
        } else {
            aggregate_cluster_governance_exact_sorted(
                &[],
                &scope_names,
                &product::cardinality::CardinalityConfig::default(),
                self.config.quota_limits,
                limit,
                window_secs,
                false,
                is_scoped,
                None,
                None,
                None,
                sort,
            )
        };
        serde_json::to_vec(&value)
            .map_err(|e| ClusterHttpError::internal(format!("encode cardinality status: {e}")))
    }

    /// Executes `GET /api/v1/status/tsdb` strictly isolated to the caller's authorized `ScopeId`s.
    pub fn execute_tsdb_status(
        &self,
        raw_uri: &str,
        headers: &[(&[u8], &[u8])],
        params: &[(String, String)],
    ) -> Result<(Vec<u8>, Option<String>), ClusterHttpError> {
        self.tsdb_status_response(raw_uri, headers, params)
            .map(|(body, scope)| (body.bytes, scope))
    }

    pub(crate) fn tsdb_status_response(
        &self,
        raw_uri: &str,
        headers: &[(&[u8], &[u8])],
        params: &[(String, String)],
    ) -> Result<(QueryOutput, Option<String>), ClusterHttpError> {
        let (auth, snapshot) = self.authorize_read_request(raw_uri, headers)?;
        let limit = match first_param(params, "limit") {
            None => 10usize,
            Some(raw) => {
                let parsed = raw
                    .parse::<i64>()
                    .map_err(|_| ClusterHttpError::bad_data("limit must be a positive number"))?;
                if parsed < 1 {
                    return Err(ClusterHttpError::bad_data(
                        "limit must be a positive number",
                    ));
                }
                if parsed > STATUS_MAX_LIMIT as i64 {
                    return Err(ClusterHttpError::bad_data(format!(
                        "limit must not exceed {STATUS_MAX_LIMIT}"
                    )));
                }
                parsed as usize
            }
        };

        let pinned = self.pin_scope_read_views(
            &auth,
            &snapshot,
            i64::MIN,
            i64::MAX,
            &ReadSelection::TimeBounds,
        )?;

        let mut retained = self.query_memory.reservation();
        let mut min_time = i64::MAX;
        let mut max_time = i64::MIN;
        let mut chunk_count = 0u64;

        for pv in &pinned.views {
            let stats = pv
                .peer
                .as_ref()
                .and_then(|view| view.stats)
                .ok_or_else(|| {
                    ClusterHttpError::unavailable("missing committed TSDB statistics")
                })?;
            min_time = min_time.min(stats.min_time);
            max_time = max_time.max(stats.max_time);
            chunk_count += stats.chunk_count;
        }

        let distinct_series = pinned.distinct_inspection_series(&mut retained)?;
        let num_series = distinct_series.len() as u64;
        if num_series == 0 {
            min_time = i64::MAX;
            max_time = i64::MIN;
        }

        use std::collections::btree_map::Entry;
        let mut pair_memory = self.query_memory.reservation();
        let mut pair_counts: BTreeMap<(&str, &str), u64> = BTreeMap::new();
        for (_, labels) in distinct_series {
            for lbl in labels {
                match pair_counts.entry((&lbl.name, &lbl.value)) {
                    Entry::Occupied(mut e) => *e.get_mut() += 1,
                    Entry::Vacant(e) => {
                        pair_memory.add(size_of::<(&str, &str, u64)>())?;
                        e.insert(1);
                    }
                }
            }
        }

        drop(retained);
        let mut label_memory = self.query_memory.reservation();
        let mut metrics_rank = StatusRanking::new(limit, &self.query_memory);
        let mut pairs_rank = StatusRanking::new(limit, &self.query_memory);
        let mut per_label: BTreeMap<&str, (u64, u64)> = BTreeMap::new();
        let num_label_pairs = pair_counts.len();

        for ((name, value), series_cnt) in pair_counts {
            if name == "__name__" {
                metrics_rank.push(value.as_bytes(), None, series_cnt)?;
            }
            pairs_rank.push(name.as_bytes(), Some(value.as_bytes()), series_cnt)?;
            let (cnt, footprint) = match per_label.entry(name) {
                Entry::Occupied(e) => e.into_mut(),
                Entry::Vacant(e) => {
                    label_memory.add(size_of::<(&str, u64, u64)>())?;
                    e.insert((0, 0))
                }
            };
            *cnt += 1;
            *footprint += (prom_string_bytes(name.as_bytes())
                + prom_string_bytes(value.as_bytes()))
                * series_cnt;
        }

        drop(pair_memory);
        let mut value_counts_rank = StatusRanking::new(limit, &self.query_memory);
        let mut bytes_rank = StatusRanking::new(limit, &self.query_memory);
        for (name, (cnt, footprint)) in per_label {
            value_counts_rank.push(name.as_bytes(), None, cnt)?;
            bytes_rank.push(name.as_bytes(), None, footprint)?;
        }

        let stats = json!({
            "numSeries": num_series,
            "numLabelPairs": num_label_pairs,
            "chunkCount": chunk_count,
            "minTime": min_time,
            "maxTime": max_time,
        });
        drop(label_memory);
        let output = inspection_output(&self.query_memory, |out| {
            out.write_all(br#"{"status":"success","data":"#)?;
            write!(out, "{{\"headStats\":{stats}")?;
            metrics_rank.write(out, "seriesCountByMetricName")?;
            value_counts_rank.write(out, "labelValueCountByLabelName")?;
            bytes_rank.write(out, "memoryInBytesByLabelName")?;
            pairs_rank.write(out, "seriesCountByLabelValuePair")?;
            out.write_all(b"}}")
        })?;
        self.verify_tickets_before_return(&pinned.tickets)?;
        Ok((output, auth.passthrough_scope_org_id))
    }

    /// Executes `GET /api/v1/series/count` isolated to the caller's authorized `ScopeId`s.
    pub fn execute_series_count(
        &self,
        raw_uri: &str,
        headers: &[(&[u8], &[u8])],
    ) -> Result<(Vec<u8>, Option<String>), ClusterHttpError> {
        self.series_count_response(raw_uri, headers)
            .map(|(body, scope)| (body.bytes, scope))
    }

    pub(crate) fn series_count_response(
        &self,
        raw_uri: &str,
        headers: &[(&[u8], &[u8])],
    ) -> Result<(QueryOutput, Option<String>), ClusterHttpError> {
        let (auth, snapshot) = self.authorize_read_request(raw_uri, headers)?;
        let pinned = self.pin_scope_read_views(
            &auth,
            &snapshot,
            i64::MIN,
            i64::MAX,
            &ReadSelection::Definitions,
        )?;
        let mut retained = self.query_memory.reservation();
        let count = pinned.distinct_inspection_series(&mut retained)?.len();
        drop(retained);
        let body = inspection_output(&self.query_memory, |out| {
            write!(out, "{{\"status\":\"success\",\"data\":[{count}]}}")
        })?;
        self.verify_tickets_before_return(&pinned.tickets)?;
        Ok((body, auth.passthrough_scope_org_id))
    }

    /// Executes `GET|POST /api/v1/export` (JSONL float export) isolated to the caller's authorized `ScopeId`s.
    pub fn execute_export(
        &self,
        raw_uri: &str,
        headers: &[(&[u8], &[u8])],
        params: &[(String, String)],
    ) -> Result<(Vec<u8>, Option<String>), ClusterHttpError> {
        self.export_response(raw_uri, headers, params)
            .map(|(body, scope)| (body.bytes, scope))
    }

    pub(crate) fn export_response(
        &self,
        raw_uri: &str,
        headers: &[(&[u8], &[u8])],
        params: &[(String, String)],
    ) -> Result<(QueryOutput, Option<String>), ClusterHttpError> {
        let (auth, snapshot) = self.authorize_read_request(raw_uri, headers)?;
        let mut start = i64::MIN;
        let mut end = i64::MAX;
        for (k, v) in params {
            match k.as_str() {
                "start" => {
                    let parsed: f64 = v
                        .parse()
                        .map_err(|_| ClusterHttpError::bad_data(format!("bad time {v:?}")))?;
                    if !parsed.is_finite() {
                        return Err(ClusterHttpError::bad_data("bad time"));
                    }
                    start = (parsed * 1000.0).round() as i64;
                }
                "end" => {
                    let parsed: f64 = v
                        .parse()
                        .map_err(|_| ClusterHttpError::bad_data(format!("bad time {v:?}")))?;
                    if !parsed.is_finite() {
                        return Err(ClusterHttpError::bad_data("bad time"));
                    }
                    end = (parsed * 1000.0).round() as i64;
                }
                _ => {}
            }
        }
        // Enforce selector and matcher limits incrementally during bounded parsing before regex compilation.
        let sels = parse_discovery_selectors(params, true)
            .map_err(ClusterHttpError::from_request_error)?;
        if start > end {
            return Ok((
                QueryOutput::new(Vec::new(), self.query_memory.reservation())?,
                auth.passthrough_scope_org_id,
            ));
        }

        let selection = ReadSelection::engine(MatcherEngine::Export, &sels, start, end);
        let pinned = self.pin_scope_read_views(&auth, &snapshot, start, end, &selection)?;
        let tr = TimeRange::inclusive(start, end)
            .map_err(|e| ClusterHttpError::bad_data(e.to_string()))?;

        let mut merge_memory = SeriesMemory::new(self.query_memory.reservation());
        let mut merged = Stitched::new();
        for pv in &pinned.views {
            for def in pv.view.visible_series() {
                if !selectors_match_canonical(&sels, &def.canonical_labels) {
                    continue;
                }
                let samples = pv
                    .view
                    .query_series_samples(def.series_id, tr)
                    .map_err(|e| ClusterHttpError::unavailable(e.to_string()))?;
                if samples.is_empty() {
                    continue;
                }
                stitch(
                    &mut merged,
                    &mut merge_memory,
                    pv.scope_id,
                    def.canonical_labels,
                    samples,
                    pv.pinned_rows,
                )?;
            }
        }

        let mut output = self.query_memory.reservation();
        let mut out = String::new();
        for ((_, labels), sample_map) in merged {
            let consumed = stitched_bytes(&labels, sample_map.len());
            out.push_str("{\"metric\":{");
            for (i, l) in labels.iter().enumerate() {
                if i > 0 {
                    out.push(',');
                }
                write_json_str(&mut out, l.name.as_bytes());
                out.push(':');
                write_json_str(&mut out, l.value.as_bytes());
            }
            out.push_str("},\"values\":[");
            let mut timestamps = self.query_memory.reservation();
            timestamps.add(sample_map.len() * size_of::<i64>())?;
            let mut ts_list = Vec::with_capacity(sample_map.len());
            for (i, (&ts, smp)) in sample_map.iter().enumerate() {
                if i > 0 {
                    out.push(',');
                }
                match &smp.value {
                    SampleValue::Float(v) => write_export_f64(&mut out, *v),
                    SampleValue::Histogram(_) => return Err(ClusterHttpError::bad_data(
                        "float JSON export cannot represent native histograms; use /api/v1/read",
                    )),
                }
                output.resize(out.capacity())?;
                ts_list.push(ts);
            }
            out.push_str("],\"timestamps\":[");
            for (i, t) in ts_list.iter().enumerate() {
                if i > 0 {
                    out.push(',');
                }
                let _ = write!(out, "{t}");
                output.resize(out.capacity())?;
            }
            out.push_str("]}\n");
            output.resize(out.capacity())?;
            merge_memory.held.release(consumed);
            if out.len() > REMOTE_READ_MAX_RESPONSE {
                return Err(ClusterHttpError::cost_limit(format!(
                    "export response exceeds {} MiB budget",
                    REMOTE_READ_MAX_RESPONSE >> 20
                )));
            }
        }
        self.verify_tickets_before_return(&pinned.tickets)?;
        Ok((
            QueryOutput::new(out.into_bytes(), output)?,
            auth.passthrough_scope_org_id,
        ))
    }
}

// ===========================================================================
// Internal Helpers: Topology, RW1/RW2 Decoding, Pushdown Cursor, Wire JSON
// ===========================================================================

pub(crate) fn build_uniform_shared_specs(
    node_count: usize,
    tablet_count: u16,
) -> Result<Vec<InitialTabletSpec>, String> {
    let slots_per_tablet = SLOTS_PER_GROUP / tablet_count;
    let rf = if node_count >= 2 { 2 } else { 1 };
    let mut specs = Vec::with_capacity(usize::from(tablet_count));
    for idx in 0..tablet_count {
        let start = idx * slots_per_tablet;
        let end_inclusive = start + slots_per_tablet - 1;
        let slot_range = SlotRange::new(start, end_inclusive).map_err(|e| e.to_string())?;
        let primary = NodeId((usize::from(idx) % node_count + 1) as u64);
        let secondary = (rf >= 2).then(|| NodeId(((usize::from(idx) + 1) % node_count + 1) as u64));
        specs.push(InitialTabletSpec {
            scope_group: ScopeGroupId::SHARED,
            tablet_id: TabletId(u64::from(idx) + 1),
            slot_range,
            epoch: Epoch(1),
            primary,
            secondary,
        });
    }
    Ok(specs)
}

fn load_persisted_cluster_meta(cluster_dir: &Path) -> Result<PersistedClusterMeta, String> {
    let path = cluster_dir.join(CLUSTER_META_FILENAME);
    if !path.exists() {
        return Ok(PersistedClusterMeta::default());
    }
    let bytes = std::fs::read(&path).map_err(|e| format!("read {}: {e}", path.display()))?;
    serde_json::from_slice(&bytes).map_err(|e| format!("parse {}: {e}", path.display()))
}

fn leak_or_static_metric_kind(kind: &str) -> &'static str {
    match kind {
        "counter" => "counter",
        "gauge" => "gauge",
        "histogram" => "histogram",
        "gaugehistogram" => "gaugehistogram",
        "summary" => "summary",
        "info" => "info",
        "stateset" => "stateset",
        _ => "unknown",
    }
}

type WriteTickets = BTreeMap<(NodeId, TabletId), ReadExecutionTicket>;

/// Local sizing travels with the unmodified sub-batch through grouping and retries.
/// Neither the counts nor the frame-check decision come from the peer.
struct PrimaryWriteInput {
    sub: RoutedTabletWrite,
    sample_count: usize,
    estimated_bytes: usize,
    replica_frame: ReplicaFrameSize,
    verified_replica: Option<hourwing_tablet_store::store_pool::PrimaryIdentityVersion>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum ReplicaFrameSize {
    Fits,
    Measure(usize),
    TooLarge,
}

struct PrimaryDurableSub {
    scope_group: ScopeGroupId,
    tablet_id: TabletId,
    epoch: Epoch,
    primary_node: NodeId,
    secondary_node: Option<NodeId>,
    scope_id: ScopeId,
    sub_batch_id: SubBatchId,
    payload_sha256: [u8; 32],
    tablet_seq: TabletSeq,
    deduplicated: bool,
    staged_duplicate: bool,
    inline_defs: Vec<SeriesDef>,
    replicate_samples: hourwing_tablet_store::ReplicateSamples,
    replicate_exemplars: Vec<TimedExemplar>,
}

#[derive(Clone, Serialize, Deserialize)]
struct RoutedSampleItem {
    timestamp_ms: i64,
    start_timestamp_ms: i64,
    #[serde(with = "product::sample_value")]
    value: SampleValue,
}

/// Inline storage for a series's routed samples: the common 1-sample case avoids
/// any per-series heap allocation or deallocation.
enum RoutedSamples {
    One(RoutedSampleItem),
    Many(Vec<RoutedSampleItem>),
}

impl RoutedSamples {
    #[inline]
    fn from_vec(mut items: Vec<RoutedSampleItem>) -> Self {
        if items.len() == 1 {
            if let Some(one) = items.pop() {
                return Self::One(one);
            }
        }
        Self::Many(items)
    }

    #[inline]
    fn as_slice(&self) -> &[RoutedSampleItem] {
        match self {
            Self::One(item) => std::slice::from_ref(item),
            Self::Many(items) => items.as_slice(),
        }
    }

    #[inline]
    fn len(&self) -> usize {
        self.as_slice().len()
    }

    #[inline]
    fn iter(&self) -> std::slice::Iter<'_, RoutedSampleItem> {
        self.as_slice().iter()
    }

    fn extend_from(&mut self, other: Self) {
        let existing = std::mem::replace(self, Self::Many(Vec::new()));
        let mut vec = match existing {
            Self::One(one) => {
                let mut v = Vec::with_capacity(1 + other.len());
                v.push(one);
                v
            }
            Self::Many(v) => v,
        };
        match other {
            Self::One(one) => vec.push(one),
            Self::Many(more) => vec.extend(more),
        }
        *self = Self::Many(vec);
    }

    #[inline]
    fn for_each_owned(self, mut f: impl FnMut(RoutedSampleItem)) {
        match self {
            Self::One(one) => f(one),
            Self::Many(items) => {
                for item in items {
                    f(item);
                }
            }
        }
    }
}

struct RoutedSeriesBatch {
    slot: SlotId,
    /// Byte offset and length inside `RoutedTabletWrite::label_arena` (`name \xFF value \xFF ...`).
    label_start: u32,
    label_len: u32,
    samples: RoutedSamples,
}

impl RoutedSeriesBatch {
    #[inline]
    fn label_range(&self) -> std::ops::Range<usize> {
        let start = self.label_start as usize;
        start..start + self.label_len as usize
    }
}

pub(super) struct RoutedExemplar {
    pub(super) series_idx: u32,
    pub(super) timestamp_ms: i64,
    pub(super) value: f64,
    pub(super) labels: Vec<CanonicalLabel>,
}

struct RoutedTabletWrite {
    scope_group: ScopeGroupId,
    tablet_id: TabletId,
    epoch: Epoch,
    primary_node: NodeId,
    secondary_node: Option<NodeId>,
    scope_id: ScopeId,
    sub_batch_id: SubBatchId,
    payload_sha256: [u8; 32],
    /// Contiguous packed canonical label bytes (`name \xFF value \xFF ...`) shared by all entries in `series`.
    label_arena: Vec<u8>,
    series: Vec<RoutedSeriesBatch>,
    exemplars: Vec<RoutedExemplar>,
}

impl RoutedTabletWrite {
    fn trace_tag(&self) -> u64 {
        write_trace_tag(&self.sub_batch_id.0.to_le_bytes())
    }

    fn take_receipt_lookup(&mut self) -> TabletWriteSubBatch {
        self.label_arena = Vec::new();
        self.series = Vec::new();
        self.exemplars = Vec::new();
        TabletWriteSubBatch {
            tablet_id: self.tablet_id,
            epoch: self.epoch,
            scope_id: self.scope_id,
            sub_batch_id: self.sub_batch_id,
            payload_sha256: self.payload_sha256,
            series_defs: Vec::new(),
            samples: Vec::new(),
            exemplars: Vec::new(),
        }
    }

    #[inline]
    fn sample_count(&self) -> usize {
        self.series.iter().map(|s| s.samples.len()).sum()
    }

    #[cfg(test)]
    #[inline]
    fn packed_labels(&self, s: &RoutedSeriesBatch) -> &[u8] {
        &self.label_arena[s.label_range()]
    }

    #[cfg(test)]
    fn push_canonical_series(
        &mut self,
        slot: SlotId,
        labels: &[CanonicalLabel],
        samples: Vec<RoutedSampleItem>,
    ) {
        let start = self.label_arena.len() as u32;
        hourwing_tablet_contract::encode_canonical_label_bytes_into(labels, &mut self.label_arena);
        let len = self.label_arena.len() as u32 - start;
        self.series.push(RoutedSeriesBatch {
            slot,
            label_start: start,
            label_len: len,
            samples: RoutedSamples::from_vec(samples),
        });
    }
}

struct DecodedWritePlan {
    floats: usize,
    histograms: usize,
    exemplars: usize,
    invalid_exemplars: usize,
    limited_exemplars: usize,
    tablet_batches: Vec<RoutedTabletWrite>,
}

/// Empty values have already been dropped. Sort the decoder's reusable labels in place
/// and append `name 0xFF value 0xFF ...` after any routing prefix.
#[inline]
fn validate_and_append_label(
    n_bytes: &[u8],
    v_bytes: &[u8],
    out: &mut Vec<u8>,
    utf8_verified: bool,
) -> Result<(), String> {
    if n_bytes.is_empty() || n_bytes.len() > MAX_NAME_LEN {
        return Err(format!(
            "invalid label name {:?}",
            String::from_utf8_lossy(&n_bytes[..n_bytes.len().min(64)])
        ));
    }
    if v_bytes.len() > MAX_VALUE_LEN {
        return Err(format!("label value longer than {MAX_VALUE_LEN} bytes"));
    }
    if !utf8_verified
        && ((!n_bytes.is_ascii() && std::str::from_utf8(n_bytes).is_err())
            || (!v_bytes.is_ascii() && std::str::from_utf8(v_bytes).is_err()))
    {
        return Err("label names and values must be valid UTF-8".to_owned());
    }
    out.extend_from_slice(n_bytes);
    out.push(0xff);
    out.extend_from_slice(v_bytes);
    out.push(0xff);
    Ok(())
}

fn append_canonical_labels(
    labels: &mut [hourwing_remote::Label<'_>],
    out: &mut Vec<u8>,
) -> Result<(), String> {
    if labels.is_empty() {
        return Err("series without labels".to_owned());
    }
    if labels.len() > MAX_LABELS {
        return Err(format!(
            "series has {} labels, limit {MAX_LABELS}",
            labels.len()
        ));
    }
    let start = out.len();
    let mut prev_name: Option<&[u8]> = None;
    let mut sorted = true;
    for l in labels.iter() {
        if let Some(prev) = prev_name {
            if prev >= l.name {
                sorted = false;
                break;
            }
        }
        prev_name = Some(l.name);
        validate_and_append_label(l.name, l.value, out, false)?;
    }
    if sorted {
        return Ok(());
    }
    out.truncate(start);
    labels.sort_unstable_by(|a, b| a.name.cmp(b.name));
    if let Some(w) = labels.windows(2).find(|w| w[0].name == w[1].name) {
        return Err(format!(
            "duplicate label name {:?}",
            String::from_utf8_lossy(w[0].name)
        ));
    }
    for l in labels.iter() {
        validate_and_append_label(l.name, l.value, out, false)?;
    }
    Ok(())
}

/// Fast single-pass canonical packing that handles empty-value filtering inline and skips per-label
/// UTF-8 checks when the wire prefix was already proven ASCII (or validated UTF-8 in RW2).
/// Returns `Ok(true)` when packed, `Ok(false)` when all labels had empty values.
#[inline]
fn append_canonical_labels_fast(
    labels: &mut Vec<hourwing_remote::Label<'_>>,
    out: &mut Vec<u8>,
    utf8_verified: bool,
) -> Result<bool, String> {
    if labels.is_empty() {
        return Ok(false);
    }
    let start = out.len();
    if labels.len() <= MAX_LABELS {
        let mut prev_name: Option<&[u8]> = None;
        let mut fast_ok = true;
        for l in labels.iter() {
            if l.value.is_empty() {
                fast_ok = false;
                break;
            }
            if let Some(prev) = prev_name {
                if prev >= l.name {
                    fast_ok = false;
                    break;
                }
            }
            prev_name = Some(l.name);
            validate_and_append_label(l.name, l.value, out, utf8_verified)?;
        }
        if fast_ok {
            return Ok(true);
        }
        out.truncate(start);
    }
    labels.retain(|l| !l.value.is_empty());
    if labels.is_empty() {
        return Ok(false);
    }
    if labels.len() > MAX_LABELS {
        return Err(format!(
            "series has {} labels, limit {MAX_LABELS}",
            labels.len()
        ));
    }
    labels.sort_unstable_by(|a, b| a.name.cmp(b.name));
    if let Some(w) = labels.windows(2).find(|w| w[0].name == w[1].name) {
        return Err(format!(
            "duplicate label name {:?}",
            String::from_utf8_lossy(w[0].name)
        ));
    }
    for l in labels.iter() {
        validate_and_append_label(l.name, l.value, out, utf8_verified)?;
    }
    Ok(true)
}

fn validate_write_payload_before_route_alloc(
    protocol: WriteProtocol,
    raw: &[u8],
) -> Result<(), ClusterHttpError> {
    if raw.is_empty() {
        return Ok(());
    }
    let mut packed_buf = Vec::with_capacity(256);
    let mut semantic_err = None;
    let mut on_meta = |_rec: MetricMetadata<'_>| {};
    visit_write_series(protocol, raw, Some(&mut on_meta), false, |s| {
        if semantic_err.is_none() {
            packed_buf.clear();
            semantic_err = append_canonical_labels(&mut s.labels, &mut packed_buf).err();
        }
    })?;
    if let Some(err_msg) = semantic_err {
        return Err(ClusterHttpError::bad_data(err_msg));
    }
    Ok(())
}

/// Visit the decoder's scratch buffer while its labels and samples are still hot.
/// Keep effects request-local until the entire wire message passes validation.
fn visit_write_series<'a>(
    protocol: WriteProtocol,
    raw: &'a [u8],
    metadata: Option<&mut dyn FnMut(MetricMetadata<'a>)>,
    collect_exemplars: bool,
    visit: impl FnMut(&mut SeriesBuf<'a>),
) -> Result<(WriteCounts, usize), ClusterHttpError> {
    visit_write_series_with_limit(
        protocol,
        raw,
        metadata,
        collect_exemplars,
        exemplars::MAX_SCRATCH_BYTES,
        visit,
    )
}

fn visit_write_series_with_limit<'a>(
    protocol: WriteProtocol,
    raw: &'a [u8],
    metadata: Option<&mut dyn FnMut(MetricMetadata<'a>)>,
    collect_exemplars: bool,
    scratch_limit: usize,
    mut visit: impl FnMut(&mut SeriesBuf<'a>),
) -> Result<(WriteCounts, usize), ClusterHttpError> {
    let mut counts = WriteCounts::default();
    let reserve = exemplars::scratch_budget(collect_exemplars, scratch_limit);
    let check = |s: &mut SeriesBuf<'a>| -> Result<(), ProtoError> {
        if protocol == WriteProtocol::V1
            && s.histograms.iter().any(|(_, h)| h.uses_custom_buckets())
        {
            return Err(ProtoError("custom native buckets require remote write 2.0"));
        }
        let series_rows = s.samples.len() + s.histograms.len();
        counts.floats += s.samples.len();
        counts.histograms += s.histograms.len();
        if counts.floats + counts.histograms > MAX_SAMPLES_PER_REQUEST {
            return Err(ProtoError("too many samples in one request"));
        }
        if protocol == WriteProtocol::V2
            && !s.start_timestamps.is_empty()
            && s.start_timestamps.len() != series_rows
        {
            return Err(ProtoError(
                "start timestamp count does not match sample count",
            ));
        }
        s.labels.retain(|l| !l.value.is_empty());
        visit(s);
        Ok(())
    };
    let limited = match protocol {
        WriteProtocol::V1 => {
            hourwing_remote::visit_series_with_exemplar_budget(raw, check, metadata, reserve)
        }
        WriteProtocol::V2 => {
            hourwing_remote::v2::visit_series_with_exemplar_budget(raw, check, metadata, reserve)
        }
    }
    .map_err(|e| ClusterHttpError::bad_data(e.to_string()))?;
    Ok((counts, limited))
}

/// Fast streaming visitor for `decode_and_route_write_with_fanout` that defers empty-value label
/// filtering to `append_canonical_labels_fast` and proves UTF-8 via one SIMD ASCII check per series.
fn visit_write_series_fast<'a>(
    protocol: WriteProtocol,
    raw: &'a [u8],
    metadata: Option<&mut dyn FnMut(MetricMetadata<'a>)>,
    collect_exemplars: bool,
    mut visit: impl FnMut(&mut SeriesBuf<'a>, bool),
) -> Result<(WriteCounts, usize), ClusterHttpError> {
    let mut counts = WriteCounts::default();
    let reserve = exemplars::scratch_budget(collect_exemplars, exemplars::MAX_SCRATCH_BYTES);
    let mut check = |s: &mut SeriesBuf<'a>, utf8_verified: bool| -> Result<(), ProtoError> {
        if protocol == WriteProtocol::V1
            && s.histograms.iter().any(|(_, h)| h.uses_custom_buckets())
        {
            return Err(ProtoError("custom native buckets require remote write 2.0"));
        }
        let series_rows = s.samples.len() + s.histograms.len();
        counts.floats += s.samples.len();
        counts.histograms += s.histograms.len();
        if counts.floats + counts.histograms > MAX_SAMPLES_PER_REQUEST {
            return Err(ProtoError("too many samples in one request"));
        }
        if protocol == WriteProtocol::V2
            && !s.start_timestamps.is_empty()
            && s.start_timestamps.len() != series_rows
        {
            return Err(ProtoError(
                "start timestamp count does not match sample count",
            ));
        }
        visit(s, utf8_verified);
        Ok(())
    };
    let limited = match protocol {
        WriteProtocol::V1 => hourwing_remote::visit_series_with_exemplar_budget_and_prefix(
            raw,
            |s, through_last_label| check(s, through_last_label.is_ascii()),
            metadata,
            reserve,
        ),
        WriteProtocol::V2 => hourwing_remote::v2::visit_series_with_exemplar_budget(
            raw,
            // RW2 symbols are already validated UTF-8 `&str` slices in `read_symbols`.
            |s| check(s, true),
            metadata,
            reserve,
        ),
    }
    .map_err(|e| ClusterHttpError::bad_data(e.to_string()))?;
    Ok((counts, limited))
}

/// The snapshot gives each tablet a contiguous slot range. Partition large
/// batches in place so only series in the same slot need a comparison sort.
/// Tie-breaking by `label_start` preserves arrival order across duplicate series.
fn sort_routed_series(
    series: &mut [RoutedSeriesBatch],
    arena: &[u8],
    range: SlotRange,
    buckets: &mut Vec<(usize, usize)>,
) {
    let by_labels = |a: &RoutedSeriesBatch, b: &RoutedSeriesBatch| {
        cmp_packed_canonical_labels(&arena[a.label_range()], &arena[b.label_range()])
            .then_with(|| a.label_start.cmp(&b.label_start))
    };
    let width = usize::from(range.len());
    if series.len() < 256 || series.len() < width {
        series.sort_unstable_by(|a, b| a.slot.cmp(&b.slot).then_with(|| by_labels(a, b)));
        return;
    }

    let bucket = |s: &RoutedSeriesBatch| usize::from(s.slot.0 - range.start);
    buckets.clear();
    buckets.resize(width, (0, 0));
    for s in series.iter() {
        buckets[bucket(s)].1 += 1;
    }
    // Convert counts to [next unfilled position, exclusive end) per slot.
    let mut offset = 0;
    for (next, end) in buckets.iter_mut() {
        *next = offset;
        offset += *end;
        *end = offset;
    }
    let mut start = 0;
    for i in 0..width {
        let end = buckets[i].1;
        while buckets[i].0 < end {
            let pos = buckets[i].0;
            let dest = bucket(&series[pos]);
            if dest != i {
                series.swap(pos, buckets[dest].0);
            }
            // Each step puts one item in its final slot, including self-hits.
            buckets[dest].0 += 1;
        }
        if end - start > 1 {
            series[start..end].sort_unstable_by(by_labels);
        }
        start = end;
    }
}

fn compact_label_arena_in_arrival_order(
    series: &mut [RoutedSeriesBatch],
    label_arena: &mut Vec<u8>,
) {
    let mut by_arrival: Vec<usize> = (0..series.len()).collect();
    by_arrival.sort_unstable_by_key(|&idx| series[idx].label_start);
    let mut compacted = Vec::with_capacity(label_arena.len());
    for idx in by_arrival {
        let s = &mut series[idx];
        let start = compacted.len() as u32;
        compacted.extend_from_slice(&label_arena[s.label_range()]);
        s.label_start = start;
    }
    *label_arena = compacted;
}

/// Deduplicates adjacent identical `(slot, packed_labels)` entries after `sort_routed_series`,
/// preserving sample arrival order and original `label_arena` order. Zero allocations when no
/// duplicate series appear in the batch.
fn dedup_sorted_routed_series(series: &mut Vec<RoutedSeriesBatch>, label_arena: &mut Vec<u8>) {
    if series.len() < 2 {
        return;
    }
    let mut first_dup = None;
    for i in 1..series.len() {
        let prev = &series[i - 1];
        let cur = &series[i];
        if prev.slot == cur.slot
            && prev.label_len == cur.label_len
            && label_arena[prev.label_range()] == label_arena[cur.label_range()]
        {
            first_dup = Some(i);
            break;
        }
    }
    let Some(first_dup) = first_dup else {
        return;
    };
    let mut kept = first_dup;
    let mut read = first_dup;
    while read < series.len() {
        let cur = &series[read];
        let prev = &series[kept - 1];
        if prev.slot == cur.slot
            && prev.label_len == cur.label_len
            && label_arena[prev.label_range()] == label_arena[cur.label_range()]
        {
            let cur_samples =
                std::mem::replace(&mut series[read].samples, RoutedSamples::Many(Vec::new()));
            if !cur_samples.as_slice().is_empty() {
                series[kept - 1].samples.extend_from(cur_samples);
            }
        } else {
            if kept != read {
                series.swap(kept, read);
            }
            kept += 1;
        }
        read += 1;
    }
    series.truncate(kept);
    compact_label_arena_in_arrival_order(series, label_arena);
}

struct WriteExtras<'a, 'b> {
    metadata: &'b mut dyn FnMut(MetricMetadata<'a>),
}

#[cfg(test)]
fn decode_and_route_write<'a>(
    protocol: WriteProtocol,
    raw: &'a [u8],
    request_body: &[u8],
    scope_id: ScopeId,
    is_platform_admin: bool,
    snapshot: &RoutingTableSnapshot,
    extras: Option<WriteExtras<'a, '_>>,
) -> Result<DecodedWritePlan, ClusterHttpError> {
    decode_and_route_write_with_fanout(
        protocol,
        raw,
        request_body,
        scope_id,
        is_platform_admin,
        snapshot,
        extras,
        None,
    )
}

#[allow(clippy::too_many_arguments)]
fn decode_and_route_write_with_fanout<'a>(
    protocol: WriteProtocol,
    raw: &'a [u8],
    request_body: &[u8],
    scope_id: ScopeId,
    is_platform_admin: bool,
    snapshot: &RoutingTableSnapshot,
    extras: Option<WriteExtras<'a, '_>>,
    fanout: Option<&product::FanoutPool>,
) -> Result<DecodedWritePlan, ClusterHttpError> {
    struct TabletAcc {
        epoch: Epoch,
        slot_range: SlotRange,
        primary_node: NodeId,
        secondary_node: Option<NodeId>,
        label_arena: Vec<u8>,
        series: Vec<RoutedSeriesBatch>,
        exemplars: Vec<RoutedExemplar>,
    }

    // Defer placement and per-series errors until the wire checks and the request-wide
    // missing-label check have succeeded, as in the two-pass decoder.
    let routes = snapshot.scope_write_routes(scope_id);
    let mut route_error = routes
        .as_ref()
        .err()
        .map(|e| ClusterHttpError::unavailable(e.to_string()));
    let shared_slots = routes
        .as_ref()
        .ok()
        .and_then(|plan| plan.shared_slots())
        .unwrap_or(SLOTS_PER_GROUP);
    let switch = routes.as_ref().ok().and_then(|plan| plan.switch_ts_ms());
    // The series count is unknown while streaming. Cap the size hint before taking
    // slot shares so the first few tablets don't consume the whole reserve on large writes.
    const MAX_RESERVE_PER_REQUEST: usize = 32_768;
    const MAX_RESERVE_PER_TABLET: usize = 1024;
    let series_hint = (raw.len() / 160).clamp(1, MAX_RESERVE_PER_REQUEST);
    let mut reserve_budget = MAX_RESERVE_PER_REQUEST;
    // At most 2 * 4096 dense positions. Allocate heavy accumulators only
    // for touched tablets, then restore the canonical group/tablet order once.
    let mut positions = vec![u16::MAX; routes.as_ref().map_or(0, |plan| plan.tablet_count())];
    let mut by_tablet: Vec<((ScopeGroupId, TabletId), TabletAcc)> = Vec::new();
    let scope_prefix = scope_id.0.to_le_bytes();
    let plan = || {
        routes
            .as_ref()
            .map_err(|error| ClusterHttpError::unavailable(error.to_string()))
    };

    let mut stage_part = |by_tablet: &mut Vec<((ScopeGroupId, TabletId), TabletAcc)>,
                          probe_ts: i64,
                          key: &[u8],
                          part_samples: RoutedSamples|
     -> Result<(usize, u32), ClusterHttpError> {
        let (index, target) = plan()?
            .resolve_prefixed(key, probe_ts)
            .map_err(|e| ClusterHttpError::unavailable(e.to_string()))?;
        // Only routing includes the scope. Deduplication, digests and peer
        // offsets all refer to the original canonical label bytes.
        let packed_labels = &key[scope_prefix.len()..];
        if !target.tablet.primary.healthy {
            let viewer = if is_platform_admin {
                ViewerPrivilege::PlatformAdmin
            } else {
                ViewerPrivilege::Tenant {
                    authorized_scopes: std::slice::from_ref(&scope_id),
                }
            };
            let rerr = hourwing_router::RouterError::PrimaryUnavailable {
                partition_ref: hourwing_router::format_shard_partition_ref(
                    is_platform_admin,
                    std::slice::from_ref(&scope_id),
                    target.scope_group,
                    target.tablet.tablet_id,
                ),
                admin_detail: is_platform_admin.then_some(hourwing_router::AdminShardErrorDetail {
                    scope_group: target.scope_group,
                    tablet_id: target.tablet.tablet_id,
                    epoch: Some(target.tablet.epoch),
                    node_id: Some(target.tablet.primary.node_id),
                    committed_seq: Some(target.tablet.primary.committed_seq),
                    required_seq: None,
                }),
            };
            return Err(ClusterHttpError::from_client_error(
                rerr.to_client_response(viewer),
            ));
        }
        let position = &mut positions[index];
        if *position == u16::MAX {
            *position = by_tablet.len() as u16;
            let routed_slots = if target.scope_group.is_shared() {
                shared_slots
            } else {
                SLOTS_PER_GROUP
            };
            // Use the tablet's share of the routed slots as a hint; shared subsets may overlap only part of it.
            let tablet_slots = target.tablet.slot_range.len().min(routed_slots);
            let capacity = series_hint
                .saturating_mul(usize::from(tablet_slots))
                .div_ceil(usize::from(routed_slots).max(1))
                .min(MAX_RESERVE_PER_TABLET)
                .min(reserve_budget);
            reserve_budget -= capacity;
            by_tablet.push((
                (target.scope_group, target.tablet.tablet_id),
                TabletAcc {
                    epoch: target.tablet.epoch,
                    slot_range: target.tablet.slot_range,
                    primary_node: target.tablet.primary.node_id,
                    secondary_node: target.tablet.secondary.as_ref().map(|s| s.node_id),
                    label_arena: Vec::with_capacity(capacity.saturating_mul(160)),
                    series: Vec::with_capacity(capacity),
                    exemplars: Vec::new(),
                },
            ));
        }
        let tablet_pos = usize::from(*position);
        let acc = &mut by_tablet[tablet_pos].1;
        let label_start = u32::try_from(acc.label_arena.len())
            .map_err(|_| ClusterHttpError::bad_data("label arena overflow"))?;
        let label_len = u32::try_from(packed_labels.len())
            .map_err(|_| ClusterHttpError::bad_data("packed label length overflow"))?;
        acc.label_arena.extend_from_slice(packed_labels);
        let idx = acc.series.len();
        acc.series.push(RoutedSeriesBatch {
            slot: target.slot,
            label_start,
            label_len,
            samples: part_samples,
        });
        let series_idx = u32::try_from(idx)
            .map_err(|_| ClusterHttpError::bad_data("routed series index overflow"))?;
        Ok((tablet_pos, series_idx))
    };

    let mut scratch_key = Vec::with_capacity(512);
    scratch_key.extend_from_slice(&scope_prefix);
    let metadata = extras.map(|extra| extra.metadata);
    let mut exemplar_budget = exemplars::MAX_PER_REQUEST;
    let mut accepted_exemplars = 0usize;
    let mut invalid_exemplars = 0usize;
    let mut limited_exemplars = 0usize;
    let mut route_series =
        |s: &mut SeriesBuf<'a>, utf8_verified: bool| -> Result<bool, ClusterHttpError> {
            scratch_key.truncate(scope_prefix.len());
            if !append_canonical_labels_fast(&mut s.labels, &mut scratch_key, utf8_verified)
                .map_err(ClusterHttpError::bad_data)?
            {
                return Ok(false);
            }
            let fast_target = if s.samples.len() == 1 && s.histograms.is_empty() {
                let smp = s.samples[0];
                let first = RoutedSampleItem {
                    timestamp_ms: smp.timestamp,
                    start_timestamp_ms: s.start_timestamps.first().copied().unwrap_or(0),
                    value: SampleValue::Float(smp.value),
                };
                let target = stage_part(
                    &mut by_tablet,
                    smp.timestamp,
                    &scratch_key,
                    RoutedSamples::One(first),
                )?;
                switch.is_none().then_some(target)
            } else {
                let count = s.samples.len() + s.histograms.len();
                let starts = &s.start_timestamps;
                let mut items = s
                    .samples
                    .iter()
                    .map(|smp| (smp.timestamp, SampleValue::Float(smp.value)))
                    .chain(
                        s.histograms
                            .drain(..)
                            .map(|(ts, h)| (ts, SampleValue::Histogram(Arc::new(h)))),
                    )
                    .enumerate()
                    .map(|(i, (timestamp_ms, value))| RoutedSampleItem {
                        timestamp_ms,
                        start_timestamp_ms: starts.get(i).copied().unwrap_or(0),
                        value,
                    });
                if let Some(first) = items.next() {
                    let first_ts = first.timestamp_ms;
                    if count == 1 {
                        let target = stage_part(
                            &mut by_tablet,
                            first_ts,
                            &scratch_key,
                            RoutedSamples::One(first),
                        )?;
                        switch.is_none().then_some(target)
                    } else {
                        let mut vec = Vec::with_capacity(count);
                        vec.push(first);
                        vec.extend(items);
                        if let Some(cut) = switch {
                            let first_is_before = first_ts < cut;
                            if vec[1..]
                                .iter()
                                .any(|s| (s.timestamp_ms < cut) != first_is_before)
                            {
                                let mut before = Vec::new();
                                let mut after = Vec::new();
                                for item in vec {
                                    if item.timestamp_ms < cut {
                                        before.push(item);
                                    } else {
                                        after.push(item);
                                    }
                                }
                                stage_part(
                                    &mut by_tablet,
                                    cut.saturating_sub(1),
                                    &scratch_key,
                                    RoutedSamples::from_vec(before),
                                )?;
                                stage_part(
                                    &mut by_tablet,
                                    cut,
                                    &scratch_key,
                                    RoutedSamples::from_vec(after),
                                )?;
                                None
                            } else {
                                stage_part(
                                    &mut by_tablet,
                                    first_ts,
                                    &scratch_key,
                                    RoutedSamples::Many(vec),
                                )?;
                                None
                            }
                        } else {
                            let target = stage_part(
                                &mut by_tablet,
                                first_ts,
                                &scratch_key,
                                RoutedSamples::Many(vec),
                            )?;
                            Some(target)
                        }
                    }
                } else {
                    None
                }
            };

            if !s.exemplars.is_empty() {
                for e in &s.exemplars {
                    if exemplar_budget == 0 {
                        limited_exemplars += 1;
                        continue;
                    }
                    let Some(labels) = exemplars::from_wire(s.labels_of(e)) else {
                        invalid_exemplars += 1;
                        continue;
                    };
                    exemplar_budget -= 1;
                    accepted_exemplars += 1;
                    let (tablet_pos, series_idx) = match fast_target {
                        Some(target) => target,
                        None => stage_part(
                            &mut by_tablet,
                            e.timestamp,
                            &scratch_key,
                            RoutedSamples::Many(Vec::new()),
                        )?,
                    };
                    by_tablet[tablet_pos].1.exemplars.push(RoutedExemplar {
                        series_idx,
                        timestamp_ms: e.timestamp,
                        value: e.value,
                        labels,
                    });
                }
            }
            Ok(true)
        };

    // The sub-batch IDs only need to identify a retried request. Hashing the request
    // body as received (snappy) instead of the decompressed protobuf covers every
    // byte that determines the content at a fraction of the size. A different
    // compression of the same content yields new IDs, and replaying those samples
    // overwrites identical values at the same timestamps.
    let domain: &[u8] = match protocol {
        WriteProtocol::V1 => b"remote-write-request-body-v1",
        WriteProtocol::V2 => b"remote-write-request-body-v2",
    };

    let mut missing_labels = false;
    let (counts, scratch_limited, request_sha256) =
        if fanout.is_some() && request_body.len() >= 64 * 1024 {
            std::thread::scope(|s| {
                let digest_handle = s.spawn(|| {
                    let _hash_timer = crate::latency::BODY_DIGEST.timer();
                    protocol_digest(domain, request_body)
                });
                let route_timer = crate::latency::SERIES_ROUTE.timer();
                let res = visit_write_series_fast(protocol, raw, metadata, true, |series, utf8| {
                    if missing_labels {
                        return;
                    }
                    if route_error.is_none() {
                        match route_series(series, utf8) {
                            Ok(true) => {}
                            Ok(false) => missing_labels = true,
                            Err(err) => route_error = Some(err),
                        }
                    } else if series.labels.iter().all(|l| l.value.is_empty()) {
                        missing_labels = true;
                    }
                });
                drop(route_timer);
                let sha = digest_handle
                    .join()
                    .unwrap_or_else(|_| protocol_digest(domain, request_body));
                res.map(|(counts, limited)| (counts, limited, sha))
            })?
        } else {
            let route_timer = crate::latency::SERIES_ROUTE.timer();
            let (counts, scratch_limited) =
                visit_write_series_fast(protocol, raw, metadata, true, |series, utf8| {
                    if missing_labels {
                        return;
                    }
                    if route_error.is_none() {
                        match route_series(series, utf8) {
                            Ok(true) => {}
                            Ok(false) => missing_labels = true,
                            Err(err) => route_error = Some(err),
                        }
                    } else if series.labels.iter().all(|l| l.value.is_empty()) {
                        missing_labels = true;
                    }
                })?;
            drop(route_timer);
            let hash_timer = crate::latency::BODY_DIGEST.timer();
            let sha = protocol_digest(domain, request_body);
            drop(hash_timer);
            (counts, scratch_limited, sha)
        };
    limited_exemplars += scratch_limited;
    if missing_labels {
        return Err(ClusterHttpError::bad_data("series without labels"));
    }
    if let Some(error) = route_error {
        return Err(error);
    }

    // Packing is done. Reuse its allocation for all tablet digests in this request.
    let _sort = crate::latency::SORT_DIGEST.timer();
    by_tablet.sort_unstable_by_key(|(key, _)| *key);
    let finish_tablets = |items: Vec<((ScopeGroupId, TabletId), TabletAcc)>,
                          mut digest_buf: Vec<u8>|
     -> Vec<RoutedTabletWrite> {
        let mut buckets = Vec::new();
        let mut out = Vec::with_capacity(items.len());
        for ((scope_group, tablet_id), mut acc) in items {
            if acc.series.is_empty() {
                continue;
            }
            if acc.exemplars.is_empty() {
                sort_routed_series(
                    &mut acc.series,
                    &acc.label_arena,
                    acc.slot_range,
                    &mut buckets,
                );
                dedup_sorted_routed_series(&mut acc.series, &mut acc.label_arena);
            } else {
                // Preserve the mapping from each RoutedExemplar's series_idx to the sorted & deduplicated series order.
                let n = acc.series.len();
                let mut order: Vec<usize> = (0..n).collect();
                let arena = &acc.label_arena;
                order.sort_unstable_by(|&a, &b| {
                    let sa = &acc.series[a];
                    let sb = &acc.series[b];
                    sa.slot
                        .cmp(&sb.slot)
                        .then_with(|| {
                            cmp_packed_canonical_labels(
                                &arena[sa.label_range()],
                                &arena[sb.label_range()],
                            )
                        })
                        .then_with(|| a.cmp(&b))
                });
                let mut inv = vec![0u32; n];
                let mut old_series: Vec<Option<RoutedSeriesBatch>> =
                    acc.series.into_iter().map(Some).collect();
                let mut deduped: Vec<RoutedSeriesBatch> = Vec::with_capacity(n);
                let mut had_dup = false;
                for old_idx in order {
                    let Some(cur) = old_series[old_idx].take() else {
                        continue;
                    };
                    if let Some(prev) = deduped.last_mut() {
                        if prev.slot == cur.slot
                            && prev.label_len == cur.label_len
                            && acc.label_arena[prev.label_range()]
                                == acc.label_arena[cur.label_range()]
                        {
                            had_dup = true;
                            if !cur.samples.as_slice().is_empty() {
                                prev.samples.extend_from(cur.samples);
                            }
                            inv[old_idx] = (deduped.len() - 1) as u32;
                            continue;
                        }
                    }
                    inv[old_idx] = deduped.len() as u32;
                    deduped.push(cur);
                }
                if had_dup {
                    compact_label_arena_in_arrival_order(&mut deduped, &mut acc.label_arena);
                }
                acc.series = deduped;
                for ex in &mut acc.exemplars {
                    ex.series_idx = inv[ex.series_idx as usize];
                }
                acc.exemplars.sort_unstable_by(|a, b| {
                    a.series_idx
                        .cmp(&b.series_idx)
                        .then_with(|| a.timestamp_ms.cmp(&b.timestamp_ms))
                        .then_with(|| a.value.total_cmp(&b.value))
                        .then_with(|| a.labels.cmp(&b.labels))
                });
            }
            let sub_batch_id = SubBatchId::derive(&request_sha256, scope_group, tablet_id);
            let payload_sha256 = compute_routed_sub_batch_digest(
                scope_id,
                scope_group,
                tablet_id,
                &acc.label_arena,
                &acc.series,
                &acc.exemplars,
                &mut digest_buf,
            );
            out.push(RoutedTabletWrite {
                scope_group,
                tablet_id,
                epoch: acc.epoch,
                primary_node: acc.primary_node,
                secondary_node: acc.secondary_node,
                scope_id,
                sub_batch_id,
                payload_sha256,
                label_arena: acc.label_arena,
                series: acc.series,
                exemplars: acc.exemplars,
            });
        }
        out
    };
    let tablet_batches = finish_tablets(by_tablet, scratch_key);

    Ok(DecodedWritePlan {
        floats: counts.floats,
        histograms: counts.histograms,
        exemplars: accepted_exemplars,
        invalid_exemplars,
        limited_exemplars,
        tablet_batches,
    })
}

/// Content digest of one routed sub-batch, stored as its `payload_sha256`.
///
/// The sub-batch ID is already bound to the request by SHA-256. This digest only
/// tells whether a retry with that ID carries the same series and samples, which
/// can differ when routing changed between attempts. Two independently seeded
/// XXH3-128 streams give 256 bits at a small fraction of SHA-256's cost.
struct SubBatchContentDigest {
    low: xxhash_rust::xxh3::Xxh3,
    high: xxhash_rust::xxh3::Xxh3,
}

impl SubBatchContentDigest {
    const DOMAIN: &'static [u8] = b"hourwing-cluster-tablet-sub-batch-v3\0";
    const SEEDS: (u64, u64) = (0x6877_7362_6430_3031, 0x9e37_79b9_7f4a_7c15);

    fn new() -> Self {
        let mut digest = Self {
            low: xxhash_rust::xxh3::Xxh3::with_seed(Self::SEEDS.0),
            high: xxhash_rust::xxh3::Xxh3::with_seed(Self::SEEDS.1),
        };
        digest.update(Self::DOMAIN);
        digest
    }

    fn update(&mut self, bytes: &[u8]) {
        self.low.update(bytes);
        self.high.update(bytes);
    }

    fn finalize(self) -> [u8; 32] {
        let mut out = [0u8; 32];
        out[..16].copy_from_slice(&self.low.digest128().to_le_bytes());
        out[16..].copy_from_slice(&self.high.digest128().to_le_bytes());
        out
    }
}

fn compute_routed_sub_batch_digest(
    scope_id: ScopeId,
    scope_group: ScopeGroupId,
    tablet_id: TabletId,
    label_arena: &[u8],
    series: &[RoutedSeriesBatch],
    exemplars: &[RoutedExemplar],
    buf: &mut Vec<u8>,
) -> [u8; 32] {
    const FLUSH_AT: usize = 16 << 10;
    let mut hasher = SubBatchContentDigest::new();
    buf.clear();
    buf.reserve(FLUSH_AT + 1024);
    let mut flush = |buf: &mut Vec<u8>, force: bool| {
        if force || buf.len() >= FLUSH_AT {
            hasher.update(buf);
            buf.clear();
        }
    };
    buf.extend_from_slice(&scope_id.0.to_le_bytes());
    buf.extend_from_slice(&scope_group.0.to_le_bytes());
    buf.extend_from_slice(&tablet_id.0.to_le_bytes());
    buf.extend_from_slice(&(series.len() as u64).to_le_bytes());
    for s in series {
        let packed = &label_arena[s.label_range()];
        let mut hdr = [0u8; 6];
        hdr[..2].copy_from_slice(&s.slot.0.to_le_bytes());
        hdr[2..6].copy_from_slice(&(packed.len() as u32).to_le_bytes());
        buf.extend_from_slice(&hdr);
        buf.extend_from_slice(packed);
        if let RoutedSamples::One(RoutedSampleItem {
            timestamp_ms,
            start_timestamp_ms,
            value: SampleValue::Float(v),
        }) = &s.samples
        {
            let mut row = [0u8; 33];
            row[..8].copy_from_slice(&1u64.to_le_bytes());
            row[8..16].copy_from_slice(&timestamp_ms.to_le_bytes());
            row[16..24].copy_from_slice(&start_timestamp_ms.to_le_bytes());
            row[24] = 0u8;
            row[25..33].copy_from_slice(&v.to_bits().to_le_bytes());
            buf.extend_from_slice(&row);
        } else {
            buf.extend_from_slice(&(s.samples.len() as u64).to_le_bytes());
            for smp in s.samples.iter() {
                buf.extend_from_slice(&smp.timestamp_ms.to_le_bytes());
                buf.extend_from_slice(&smp.start_timestamp_ms.to_le_bytes());
                match &smp.value {
                    SampleValue::Float(v) => {
                        buf.push(0u8);
                        buf.extend_from_slice(&v.to_bits().to_le_bytes());
                    }
                    SampleValue::Histogram(h) => {
                        buf.push(1u8);
                        buf.extend_from_slice(&h.schema.to_le_bytes());
                        buf.extend_from_slice(&h.zero_threshold.to_bits().to_le_bytes());
                        buf.extend_from_slice(&h.sum.to_bits().to_le_bytes());
                        buf.extend_from_slice(&h.count().to_bits().to_le_bytes());
                    }
                }
            }
        }
        flush(buf, false);
    }
    if !exemplars.is_empty() {
        buf.push(0xEEu8);
        buf.extend_from_slice(&(exemplars.len() as u64).to_le_bytes());
        for ex in exemplars {
            buf.extend_from_slice(&ex.series_idx.to_le_bytes());
            buf.extend_from_slice(&ex.timestamp_ms.to_le_bytes());
            buf.extend_from_slice(&ex.value.to_bits().to_le_bytes());
            buf.extend_from_slice(&(ex.labels.len() as u32).to_le_bytes());
            for lbl in &ex.labels {
                buf.extend_from_slice(&(lbl.name.len() as u32).to_le_bytes());
                buf.extend_from_slice(lbl.name.as_bytes());
                buf.extend_from_slice(&(lbl.value.len() as u32).to_le_bytes());
                buf.extend_from_slice(lbl.value.as_bytes());
            }
            flush(buf, false);
        }
    }
    flush(buf, true);
    hasher.finalize()
}

#[cfg(test)]
#[test]
fn streamed_sub_batch_digest_matches_the_materialized_encoding() {
    fn encoding(
        scope_id: ScopeId,
        scope_group: ScopeGroupId,
        tablet_id: TabletId,
        label_arena: &[u8],
        series: &[RoutedSeriesBatch],
    ) -> Vec<u8> {
        let mut buf = Vec::new();
        buf.extend_from_slice(&scope_id.0.to_le_bytes());
        buf.extend_from_slice(&scope_group.0.to_le_bytes());
        buf.extend_from_slice(&tablet_id.0.to_le_bytes());
        buf.extend_from_slice(&(series.len() as u64).to_le_bytes());
        for s in series {
            let packed = &label_arena[s.label_range()];
            buf.extend_from_slice(&s.slot.0.to_le_bytes());
            buf.extend_from_slice(&(packed.len() as u32).to_le_bytes());
            buf.extend_from_slice(packed);
            buf.extend_from_slice(&(s.samples.len() as u64).to_le_bytes());
            for smp in s.samples.iter() {
                buf.extend_from_slice(&smp.timestamp_ms.to_le_bytes());
                buf.extend_from_slice(&smp.start_timestamp_ms.to_le_bytes());
                match &smp.value {
                    SampleValue::Float(v) => {
                        buf.push(0u8);
                        buf.extend_from_slice(&v.to_bits().to_le_bytes());
                    }
                    SampleValue::Histogram(h) => {
                        buf.push(1u8);
                        buf.extend_from_slice(&h.schema.to_le_bytes());
                        buf.extend_from_slice(&h.zero_threshold.to_bits().to_le_bytes());
                        buf.extend_from_slice(&h.sum.to_bits().to_le_bytes());
                        buf.extend_from_slice(&h.count().to_bits().to_le_bytes());
                    }
                }
            }
        }
        buf
    }

    let reference =
        |scope_id, scope_group, tablet_id, arena: &[u8], series: &[RoutedSeriesBatch]| {
            let buf = encoding(scope_id, scope_group, tablet_id, arena, series);
            let mut digest = SubBatchContentDigest::new();
            digest.update(&buf);
            digest.finalize()
        };
    let mut scratch = b"previous packed labels".to_vec();
    for count in [0usize, 1, 7, 400] {
        let mut arena = Vec::new();
        let mut series = Vec::with_capacity(count);
        for i in 0..count {
            let labels = vec![
                CanonicalLabel::new("__name__", format!("metric_{}", i % 13)).unwrap(),
                CanonicalLabel::new("instance", format!("host-{i}-{}", "x".repeat(i % 97)))
                    .unwrap(),
            ];
            let start = arena.len() as u32;
            hourwing_tablet_contract::encode_canonical_label_bytes_into(&labels, &mut arena);
            let len = arena.len() as u32 - start;
            let samples: Vec<_> = (0..(i % 4) + 1)
                .map(|j| RoutedSampleItem {
                    timestamp_ms: 1_000 * j as i64 + i as i64,
                    start_timestamp_ms: if j == 2 { 7 } else { 0 },
                    value: SampleValue::Float(i as f64 / 3.0 + j as f64),
                })
                .collect();
            series.push(RoutedSeriesBatch {
                slot: SlotId::new((i % 1000) as u16).unwrap(),
                label_start: start,
                label_len: len,
                samples: RoutedSamples::from_vec(samples),
            });
        }
        assert_eq!(
            compute_routed_sub_batch_digest(
                ScopeId(9),
                ScopeGroupId(1),
                TabletId(3),
                &arena,
                &series,
                &[],
                &mut scratch,
            ),
            reference(ScopeId(9), ScopeGroupId(1), TabletId(3), &arena, &series),
            "{count} series"
        );
    }
}

#[cfg(test)]
fn write_test_snapshot() -> RoutingTableSnapshot {
    let topology = |group, tablet| {
        ScopeGroupTopology::new(
            group,
            vec![TabletRouteEntry {
                scope_group: group,
                tablet_id: tablet,
                slot_range: SlotRange::ALL,
                epoch: Epoch(1),
                primary: ReplicaRouteState::healthy_primary(
                    NodeId(1),
                    group,
                    tablet,
                    SlotRange::ALL,
                    Epoch(1),
                    TabletSeq::ZERO,
                ),
                secondary: Some(ReplicaRouteState::healthy_secondary(
                    NodeId(2),
                    group,
                    tablet,
                    SlotRange::ALL,
                    Epoch(1),
                    TabletSeq::ZERO,
                )),
                retained_donors: Vec::new(),
            }],
        )
        .unwrap()
    };
    let mut builder = RoutingTableBuilder::new(1);
    builder.add_scope_group(topology(ScopeGroupId::SHARED, TabletId(1)));
    builder
        .register_scope(
            RouteKey::parse("tenant").unwrap(),
            ScopeId::FIRST_ALLOCATABLE,
            ScopePlacement::shared_k4(),
        )
        .unwrap();
    builder
        .build()
        .unwrap()
        .promote_scope_to_dedicated(
            ScopeId::DEFAULT,
            topology(ScopeGroupId(1), TabletId(2)),
            100,
        )
        .unwrap()
}

#[cfg(test)]
#[test]
fn routed_series_sort_matches_comparison_sort_across_tablet_ranges() {
    let mut buckets = Vec::new();
    // Include holes, nonzero range starts, a single hot slot and both sides
    // of the small-batch cutoff. Reuse the same scratch across tablets.
    for (count, first, last) in [
        (255, 32, 63),
        (256, 32, 63),
        (513, 3840, 4095),
        (257, 4095, 4095),
        (300, 0, 4095),
    ] {
        let range = SlotRange::new(first, last).unwrap();
        let mut arena = Vec::new();
        let mut series = Vec::new();
        for i in (0..count).rev() {
            let label_start = arena.len() as u32;
            // "1" precedes "10" in canonical order, the reverse of raw byte order.
            arena.extend_from_slice(b"id\xff");
            arena.extend_from_slice(i.to_string().as_bytes());
            arena.push(0xff);
            series.push(RoutedSeriesBatch {
                slot: SlotId(first + (i * 37 % 11) * (last - first) / 10),
                label_start,
                label_len: arena.len() as u32 - label_start,
                samples: RoutedSamples::One(RoutedSampleItem {
                    timestamp_ms: i64::from(i),
                    start_timestamp_ms: 0,
                    value: SampleValue::Float(f64::from(i)),
                }),
            });
        }
        series.sort_unstable_by(|a, b| {
            a.slot.cmp(&b.slot).then_with(|| {
                cmp_packed_canonical_labels(&arena[a.label_range()], &arena[b.label_range()])
            })
        });
        let key = |s: &RoutedSeriesBatch| {
            (
                s.slot,
                s.label_range(),
                s.samples.as_slice()[0].timestamp_ms,
            )
        };
        let expected: Vec<_> = series.iter().map(key).collect();
        series.reverse();
        sort_routed_series(&mut series, &arena, range, &mut buckets);
        assert_eq!(series.iter().map(key).collect::<Vec<_>>(), expected);
    }
}

#[cfg(test)]
#[test]
fn routed_write_defers_errors_until_the_whole_request_is_checked() {
    let snapshot = write_test_snapshot();
    let reject = |raw: &[u8], scope| {
        decode_and_route_write(WriteProtocol::V1, raw, raw, scope, false, &snapshot, None)
            .err()
            .expect("invalid request must not produce a plan")
    };
    let mut raw = Vec::new();
    encode_series(
        &mut raw,
        &[("id", "1")],
        &[RemoteSample {
            timestamp: 10,
            value: 1.0,
        }],
    );
    // Even a series with no samples must pass canonical label validation.
    encode_series(&mut raw, &[("a", "1"), ("a", "2")], &[]);
    assert!(reject(&raw, ScopeId::DEFAULT)
        .message
        .contains("duplicate label name"));
    assert_eq!(reject(&raw, ScopeId(99)).status_code, 503);
    encode_series(&mut raw, &[("empty", "")], &[]);
    assert_eq!(
        reject(&raw, ScopeId::DEFAULT).message,
        "series without labels"
    );
    assert_eq!(reject(&raw, ScopeId(99)).message, "series without labels");
    raw.push(0);
    for error in [
        reject(&raw, ScopeId::DEFAULT),
        validate_write_payload_before_route_alloc(WriteProtocol::V1, &raw).unwrap_err(),
    ] {
        assert_eq!(error.status_code, 400);
        assert_eq!(error.error_type, "bad_data");
        assert!(error.is_client_rejection);
        assert_eq!(error.message, "remote write decode error: field number 0");
    }
}

#[cfg(test)]
#[test]
fn routed_write_preserves_tenant_and_rw2_starts_across_series() {
    // Symbols ["", "__name__", "m"]. The same series appears in two records,
    // first with two floats, then with one empty native histogram.
    let mut raw = b"\x22\x00\x22\x08__name__\x22\x01m".to_vec();
    raw.extend([
        0x2a, 14, 0x0a, 2, 1, 2, 0x12, 4, 0x10, 41, 0x18, 31, 0x12, 2, 0x10, 42,
    ]);
    raw.extend([0x2a, 11, 0x0a, 2, 1, 2, 0x1a, 5, 0x78, 43, 0x88, 1, 32]);

    let snapshot = write_test_snapshot();
    let scope = ScopeId::FIRST_ALLOCATABLE;
    let plan = decode_and_route_write(WriteProtocol::V2, &raw, &raw, scope, false, &snapshot, None)
        .unwrap();
    assert_eq!((plan.floats, plan.histograms), (2, 1));
    let [batch] = plan.tablet_batches.as_slice() else {
        panic!("expected one tablet")
    };
    assert_eq!(batch.scope_id, scope);
    assert_eq!(batch.primary_node, NodeId(1));
    assert_eq!(batch.secondary_node, Some(NodeId(2)));
    let [series] = batch.series.as_slice() else {
        panic!("expected one merged series")
    };
    let labels = b"__name__\xffm\xff";
    assert_eq!(batch.packed_labels(series), labels);
    assert_eq!(
        series.slot,
        snapshot.route_write_target(scope, labels, 41).unwrap().slot
    );
    let samples = series.samples.as_slice();
    assert_eq!(
        samples
            .iter()
            .map(|s| (s.timestamp_ms, s.start_timestamp_ms))
            .collect::<Vec<_>>(),
        [(41, 31), (42, 0), (43, 32)]
    );
    assert!(matches!(&samples[2].value, SampleValue::Histogram(_)));
}

#[cfg(test)]
#[test]
fn routing_prefix_stays_out_of_both_label_arenas_across_promotion() {
    use hourwing_remote::{encode_series, Sample};

    let snapshot = write_test_snapshot();
    let scope = ScopeId::DEFAULT;
    let decode = |raw: &[u8]| {
        decode_and_route_write(WriteProtocol::V1, raw, raw, scope, false, &snapshot, None)
    };
    let samples = [
        Sample {
            timestamp: 100,
            value: 1.0,
        },
        Sample {
            timestamp: 99,
            value: 2.0,
        },
    ];
    let long = "é".repeat(MAX_VALUE_LEN / 2);
    let mut raw = Vec::new();
    let mut arena = Vec::new();
    for value in [long.as_str(), "短"] {
        encode_series(&mut raw, &[("id", value)], &samples);
        arena.extend_from_slice(b"id\xff");
        arena.extend_from_slice(value.as_bytes());
        arena.push(0xff);
    }
    let split = MAX_VALUE_LEN + 4;
    let plan = decode(&raw).unwrap();
    assert_eq!(plan.tablet_batches.len(), 2);
    for (batch, ts) in plan.tablet_batches.iter().zip([99, 100]) {
        assert_eq!(batch.label_arena, arena);
        assert_eq!(batch.series.len(), 2);
        for range in [0..split, split..arena.len()] {
            let target = snapshot
                .route_write_target(scope, &arena[range.clone()], ts)
                .unwrap();
            assert_eq!(
                (batch.scope_group, batch.tablet_id),
                (target.scope_group, target.tablet.tablet_id)
            );
            let series = batch
                .series
                .iter()
                .find(|s| s.label_range() == range)
                .unwrap();
            assert_eq!(series.slot, target.slot);
            assert_eq!(series.samples.as_slice()[0].timestamp_ms, ts);
        }
    }
    encode_series(&mut raw, &[("id", long + "x")], &samples);
    let Err(err) = decode(&raw) else {
        panic!("accepted overlong label")
    };
    assert_eq!(err.status_code, 400);
    assert_eq!(
        err.message,
        format!("label value longer than {MAX_VALUE_LEN} bytes")
    );
}

#[cfg(test)]
#[test]
fn routed_write_label_keys_preserve_series_and_sample_order() {
    let scope = ScopeId::DEFAULT;
    let dedicated = ScopeGroupId(1);
    let snapshot = write_test_snapshot();

    // These labels share a dedicated slot and concatenate to identical bytes without separators.
    let labels_a = [("a", "é\0"), ("bc", "xÿ5420")];
    let labels_b = [("a", "é\0b"), ("c", "xÿ5420")];
    let mut raw = Vec::new();
    let mut encode = |labels: &[(&str, &str)], points: &[(i64, f64)]| {
        let samples: Vec<_> = points
            .iter()
            .map(|&(timestamp, value)| hourwing_remote::Sample { timestamp, value })
            .collect();
        hourwing_remote::encode_series(&mut raw, labels, &samples);
    };
    encode(&labels_b, &[(100, 5.0)]);
    encode(
        &[labels_a[1], labels_a[0]],
        &[(100, 1.0), (99, 2.0), (100, 3.0), (98, 4.0)],
    );
    encode(
        &[labels_a[0], labels_a[1], ("ignored", "")],
        &[(99, 6.0), (100, 7.0)],
    );

    let plan = decode_and_route_write(WriteProtocol::V1, &raw, &raw, scope, false, &snapshot, None)
        .unwrap();
    assert_eq!((plan.floats, plan.histograms), (7, 0));
    let [before, after] = plan.tablet_batches.as_slice() else {
        panic!("expected one tablet batch on each side of the promotion");
    };
    assert_eq!(before.scope_group, ScopeGroupId::SHARED);
    assert_eq!(after.scope_group, dedicated);
    let [before_a] = before.series.as_slice() else {
        panic!("expected a single series before promotion");
    };
    let [after_a, after_b] = after.series.as_slice() else {
        panic!("expected two distinct series after promotion");
    };
    assert_eq!(after_a.slot, after_b.slot);

    let assert_series = |batch: &RoutedTabletWrite,
                         series: &RoutedSeriesBatch,
                         labels: [(&str, &str); 2],
                         points: &[(i64, f64)]| {
        let expected = labels.map(|(name, value)| CanonicalLabel::new(name, value).unwrap());
        let decoded_labels =
            hourwing_tablet_contract::decode_packed_canonical_labels(batch.packed_labels(series))
                .unwrap();
        assert_eq!(decoded_labels.as_slice(), expected.as_slice());
        assert_eq!(series.samples.len(), points.len());
        for (sample, &(timestamp, value)) in series.samples.iter().zip(points) {
            assert_eq!(sample.timestamp_ms, timestamp);
            assert_eq!(sample.start_timestamp_ms, 0);
            let SampleValue::Float(actual) = &sample.value else {
                panic!("expected a float sample");
            };
            assert_eq!(actual.to_bits(), value.to_bits());
        }
    };
    assert_series(
        before,
        before_a,
        labels_a,
        &[(99, 2.0), (98, 4.0), (99, 6.0)],
    );
    assert_series(
        after,
        after_a,
        labels_a,
        &[(100, 1.0), (100, 3.0), (100, 7.0)],
    );
    assert_series(after, after_b, labels_b, &[(100, 5.0)]);
}

#[derive(Clone)]
struct PinnedTabletView {
    #[allow(dead_code)]
    planned: PlannedTabletRead,
    pinned_rows: bool,
    scope_id: ScopeId,
    // Borrow inspection labels without cloning visible_series() through the trait.
    peer: Option<Arc<product::PeerView>>,
    view: Arc<dyn CommittedReadView + Send + Sync>,
}

#[derive(Clone, Copy, Serialize, Deserialize)]
struct InspectionStats {
    chunk_count: u64,
    min_time: i64,
    max_time: i64,
}

impl InspectionStats {
    fn empty() -> Self {
        Self {
            chunk_count: 0,
            min_time: i64::MAX,
            max_time: i64::MIN,
        }
    }
}

enum PinnedReadTicket {
    Local(NodeId, ReadExecutionTicket),
    Product(NodeId, product::ProductReadTicket, Instant),
}

struct PinnedClusterRead {
    spans_promotion_switch: bool,
    views: Vec<PinnedTabletView>,
    tickets: Vec<PinnedReadTicket>,
}

impl PinnedClusterRead {
    fn distinct_inspection_series(
        &self,
        retained: &mut QueryReservation,
    ) -> Result<BTreeSet<(ScopeId, &[CanonicalLabel])>, ClusterHttpError> {
        let mut distinct = BTreeSet::new();
        for pv in &self.views {
            let peer = pv.peer.as_ref().ok_or_else(|| {
                ClusterHttpError::unavailable("missing committed inspection definitions")
            })?;
            for labels in peer.labels() {
                let key = (pv.scope_id, labels);
                if !distinct.contains(&key) {
                    retained.add(size_of_val(&key))?;
                    distinct.insert(key);
                }
            }
        }
        Ok(distinct)
    }
}

#[derive(Clone, Copy)]
struct StreamReadBudget {
    remaining_series: u64,
    remaining_rows: usize,
    remaining_label_bytes: usize,
    label_budget_bytes: usize,
    remaining_histogram_weight: usize,
    charge_histograms: bool,
}

impl StreamReadBudget {
    fn new() -> Self {
        Self {
            remaining_series: PROMQL_MAX_SERIES,
            remaining_rows: PROMQL_MAX_RAW_ROWS,
            remaining_label_bytes: PROMQL_MAX_LABEL_BYTES,
            label_budget_bytes: PROMQL_MAX_LABEL_BYTES,
            remaining_histogram_weight: PROMQL_MAX_HISTOGRAM_WEIGHT,
            charge_histograms: true,
        }
    }

    fn for_discovery() -> Self {
        const DISCOVERY_LABEL_BUDGET_BYTES: usize = 256 << 20;
        Self {
            remaining_series: DISCOVERY_MAX_CANDIDATES,
            remaining_rows: DISCOVERY_MAX_SCAN_ROWS,
            remaining_label_bytes: DISCOVERY_LABEL_BUDGET_BYTES,
            label_budget_bytes: DISCOVERY_LABEL_BUDGET_BYTES,
            remaining_histogram_weight: PROMQL_MAX_HISTOGRAM_WEIGHT,
            charge_histograms: false,
        }
    }

    fn for_selection(selection: &ReadSelection) -> Self {
        if selection.is_discovery() {
            Self::for_discovery()
        } else {
            Self::new()
        }
    }

    fn charge_series_and_labels(
        &mut self,
        labels: &[CanonicalLabel],
    ) -> Result<(), ClusterHttpError> {
        self.charge_series_and_label_bytes(
            labels.iter().map(|l| l.name.len() + l.value.len()).sum(),
        )
    }

    fn charge_series_and_label_bytes(&mut self, lbytes: usize) -> Result<(), ClusterHttpError> {
        self.charge_series_count(1)?;
        self.charge_label_bytes(lbytes)
    }

    fn charge_series_count(&mut self, count: u64) -> Result<(), ClusterHttpError> {
        self.remaining_series = self
            .remaining_series
            .checked_sub(count)
            .ok_or_else(|| ClusterHttpError::cost_limit("query selected series budget exceeded"))?;
        Ok(())
    }

    fn charge_label_bytes(&mut self, lbytes: usize) -> Result<(), ClusterHttpError> {
        self.remaining_label_bytes =
            self.remaining_label_bytes
                .checked_sub(lbytes)
                .ok_or_else(|| {
                    ClusterHttpError::cost_limit(format!(
                        "query selected labels exceed {} MiB",
                        self.label_budget_bytes >> 20
                    ))
                })?;
        Ok(())
    }

    fn charge_rows(&mut self, rows: usize) -> Result<(), ClusterHttpError> {
        self.remaining_rows = self
            .remaining_rows
            .checked_sub(rows)
            .ok_or_else(|| ClusterHttpError::cost_limit("query selected sample budget exceeded"))?;
        Ok(())
    }

    fn charge_samples(&mut self, samples: &[TimedSample]) -> Result<(), ClusterHttpError> {
        self.charge_rows(samples.len())?;
        if self.charge_histograms {
            for s in samples {
                let extra = sample_weight(&s.value).saturating_sub(1);
                self.remaining_histogram_weight = self
                    .remaining_histogram_weight
                    .checked_sub(extra)
                    .ok_or_else(|| {
                        ClusterHttpError::cost_limit("query selected histogram budget exceeded")
                    })?;
            }
        }
        Ok(())
    }
}

struct TabletViewPushdownCursor<'a> {
    view: &'a dyn CommittedReadView,
    matched_defs: Vec<(SeriesDef, Vec<(SymbolId, SymbolId)>)>,
    cursor_idx: usize,
    read_tr: TimeRange,
    check_counter_metric_suffix: bool,
    check_nonzero_start_ts: bool,
    read_budget: &'a mut StreamReadBudget,
    deadline: Instant,
    cancel: &'a AtomicBool,
    samples_buf: Vec<PromSample>,
    buffer_held: QueryReservation,
    needs_annotation_fallback: bool,
    aborted_error: Option<ClusterHttpError>,
}

impl<'a> TabletViewPushdownCursor<'a> {
    #[allow(clippy::too_many_arguments)]
    fn new(
        buffer_held: QueryReservation,
        view: &'a dyn CommittedReadView,
        matched_defs: Vec<(SeriesDef, Vec<(SymbolId, SymbolId)>)>,
        read_tr: TimeRange,
        spec: &PushdownSpec,
        read_budget: &'a mut StreamReadBudget,
        deadline: Instant,
        cancel: &'a AtomicBool,
    ) -> Self {
        let check_counter_metric_suffix = matches!(
            spec.operand,
            SeriesLocalOperand::RangeFunction {
                func: SeriesLocalRangeFn::Rate | SeriesLocalRangeFn::Increase,
                ..
            }
        );
        let check_nonzero_start_ts = spec.grid.use_start_timestamps
            && matches!(
                spec.operand,
                SeriesLocalOperand::RangeFunction {
                    func: SeriesLocalRangeFn::Rate
                        | SeriesLocalRangeFn::Increase
                        | SeriesLocalRangeFn::Delta,
                    ..
                }
            );
        Self {
            view,
            matched_defs,
            cursor_idx: 0,
            read_tr,
            check_counter_metric_suffix,
            check_nonzero_start_ts,
            read_budget,
            deadline,
            cancel,
            samples_buf: Vec::new(),
            buffer_held,
            needs_annotation_fallback: false,
            aborted_error: None,
        }
    }
}

impl InternedSeriesCursor for TabletViewPushdownCursor<'_> {
    fn next_series(&mut self) -> Result<Option<InternedSeries<'_>>, PushdownError> {
        while self.cursor_idx < self.matched_defs.len() {
            if self.cancel.load(Ordering::Relaxed) {
                self.aborted_error = Some(ClusterHttpError::cancelled());
                return Err(PushdownError::Eval(EvalError::new("query cancelled")));
            }
            if Instant::now() >= self.deadline {
                self.aborted_error = Some(ClusterHttpError::timeout());
                return Err(PushdownError::Eval(EvalError::new("query timed out")));
            }
            let idx = self.cursor_idx;
            self.cursor_idx += 1;
            let (def, sym_labels) = &self.matched_defs[idx];

            let raw_samples = match self.view.query_series_samples(def.series_id, self.read_tr) {
                Ok(s) => s,
                Err(e) => {
                    self.aborted_error = Some(ClusterHttpError::unavailable(e.to_string()));
                    return Err(PushdownError::Eval(EvalError::new(e.to_string())));
                }
            };
            if raw_samples.is_empty() {
                continue;
            }

            if let Err(err) = self
                .read_budget
                .charge_series_and_labels(&def.canonical_labels)
                .and_then(|()| self.read_budget.charge_samples(&raw_samples))
            {
                self.aborted_error = Some(err);
                return Err(PushdownError::Eval(EvalError::new("read budget exceeded")));
            }

            // Detect any series/sample condition where PromQL emits warnings/infos so we fall back
            // to `Evaluator` and guarantee 100% character-exact Prometheus 3.16.0 annotations.
            if self.check_counter_metric_suffix {
                if let Ok(pos) = def
                    .canonical_labels
                    .binary_search_by(|l| l.name.as_str().cmp("__name__"))
                {
                    let mname = def.canonical_labels[pos].value.as_str();
                    if !mname.is_empty()
                        && !["_total", "_sum", "_count", "_bucket"]
                            .iter()
                            .any(|suf| mname.ends_with(suf))
                    {
                        self.needs_annotation_fallback = true;
                        return Err(PushdownError::Eval(EvalError::new("annotation fallback")));
                    }
                }
            }

            self.samples_buf.clear();
            self.samples_buf.reserve(raw_samples.len());
            let raw_bytes = vec_bytes(&raw_samples);
            if let Err(err) = self
                .buffer_held
                .resize(vec_bytes(&self.samples_buf) + raw_bytes)
            {
                self.aborted_error = Some(err.into());
                return Err(PushdownError::Eval(EvalError::new(QUERY_BUSY)));
            }
            for s in raw_samples {
                if matches!(s.value, SampleValue::Histogram(_))
                    || (self.check_nonzero_start_ts && s.start_timestamp_ms != 0)
                {
                    self.needs_annotation_fallback = true;
                    return Err(PushdownError::Eval(EvalError::new("annotation fallback")));
                }
                self.samples_buf.push(PromSample {
                    timestamp: s.timestamp_ms,
                    start_timestamp: s.start_timestamp_ms,
                    value: s.value,
                });
            }

            self.buffer_held.release(raw_bytes);
            return Ok(Some(InternedSeries {
                labels: sym_labels,
                samples: &self.samples_buf,
            }));
        }
        Ok(None)
    }
}

fn map_pushdown_error(err: PushdownError) -> ClusterHttpError {
    match err {
        PushdownError::MemoryBudgetExceeded { .. } => ClusterHttpError::cost_limit(err.to_string()),
        PushdownError::Eval(e) => ClusterHttpError::execution(e),
        PushdownError::Codec(msg) => ClusterHttpError::internal(msg),
        PushdownError::InvalidSymbol(_) => ClusterHttpError::internal(err.to_string()),
    }
}

// ---------------------------------------------------------------------------
// M4 Raw-Series Streaming Source (`SeriesSource` for `hourwing_promql::Evaluator`)
// ---------------------------------------------------------------------------

struct ClusterSelection<'a> {
    matchers: &'a [PromMatcher],
    range: RangeInclusive<i64>,
    series: Vec<PromSeries>,
}

struct LazyClusterInfoReads {
    views: Vec<PinnedTabletView>,
    spans_promotion_switch: bool,
    windows: HashMap<usize, RangeInclusive<i64>>,
    budget: StreamReadBudget,
    error: Option<ClusterHttpError>,
}

struct ClusterSeriesSource<'a> {
    selections: Vec<ClusterSelection<'a>>,
    info: RefCell<LazyClusterInfoReads>,
    window_memory: RefCell<QueryReservation>,
    retained: SeriesMemory,
    deadline: Instant,
}

impl ClusterSeriesSource<'_> {
    fn check_result<T>(&self, value: hourwing_promql::Result<T>) -> Result<T, ClusterHttpError> {
        if let Some(err) = self.info.borrow_mut().error.take() {
            return Err(err);
        }
        value.map_err(ClusterHttpError::execution)
    }
}

fn plan_merged_selections<'a>(
    selectors: &[hourwing_promql::plan::ReadWindow<'a>],
    info_len: usize,
) -> Result<Vec<hourwing_promql::plan::ReadWindow<'a>>, ClusterHttpError> {
    let mut windows = selectors.to_vec();
    windows.sort_unstable_by_key(|(_, r)| *r.start());
    let mut merged: Vec<hourwing_promql::plan::ReadWindow<'a>> = Vec::new();
    for (matchers, range) in windows {
        if let Some(prev) = merged
            .iter_mut()
            .rev()
            .find(|(m, r)| *range.start() <= *r.end() && same_prom_matchers(m, matchers))
        {
            prev.1 = *prev.1.start()..=(*prev.1.end()).max(*range.end());
        } else {
            if merged.len() + info_len >= PROMQL_MAX_SELECTIONS
                || matchers.len() > PROMQL_MAX_MATCHERS
            {
                return Err(ClusterHttpError::cost_limit(
                    "too many selectors or matchers",
                ));
            }
            merged.push((matchers, range));
        }
    }
    if info_len > PROMQL_MAX_SELECTIONS {
        return Err(ClusterHttpError::cost_limit(
            "too many selectors or matchers",
        ));
    }
    Ok(merged)
}

fn load_cluster_series_source<'a>(
    retained: QueryReservation,
    plan: StoragePlan<'a>,
    views: &[PinnedTabletView],
    spans_promotion_switch: bool,
    deadline: Instant,
    cancel: &AtomicBool,
) -> Result<ClusterSeriesSource<'a>, ClusterHttpError> {
    check_deadline_or_cancel(deadline, cancel)?;
    let merged = plan_merged_selections(&plan.selectors, plan.info.len())?;
    let mut selections: Vec<ClusterSelection<'a>> = merged
        .into_iter()
        .map(|(matchers, range)| ClusterSelection {
            matchers,
            range,
            series: Vec::new(),
        })
        .collect();

    let mut budget = StreamReadBudget::new();
    let mut retained = SeriesMemory::new(retained);
    for sel in &mut selections {
        sel.series = read_matching_series_from_views(
            views,
            spans_promotion_switch,
            sel.matchers,
            &sel.range,
            &mut budget,
            &mut retained,
            deadline,
        )?;
    }

    Ok(ClusterSeriesSource {
        selections,
        window_memory: RefCell::new(retained.held.temporary()),
        retained,
        info: RefCell::new(LazyClusterInfoReads {
            views: if plan.info.is_empty() {
                Vec::new()
            } else {
                views.to_vec()
            },
            spans_promotion_switch,
            windows: plan.info,
            budget,
            error: None,
        }),
        deadline,
    })
}

fn read_matching_series_from_views(
    views: &[PinnedTabletView],
    spans_promotion_switch: bool,
    prom_matchers: &[PromMatcher],
    range: &RangeInclusive<i64>,
    budget: &mut StreamReadBudget,
    retained: &mut SeriesMemory,
    deadline: Instant,
) -> Result<Vec<PromSeries>, ClusterHttpError> {
    check_deadline(deadline)?;
    let matchers = compile_prom_matchers_for_storage(prom_matchers)?;
    if *range.start() > *range.end() {
        return Ok(Vec::new());
    }
    let tr = TimeRange::inclusive(*range.start(), *range.end())
        .map_err(|e| ClusterHttpError::bad_data(e.to_string()))?;

    if !spans_promotion_switch {
        let mut selected = Vec::new();
        for pv in views {
            check_deadline(deadline)?;
            for def in pv.view.visible_series() {
                if !matchers_match_canonical(&matchers, &def.canonical_labels) {
                    continue;
                }
                let raw_samples = pv
                    .view
                    .query_series_samples(def.series_id, tr)
                    .map_err(|e| ClusterHttpError::unavailable(e.to_string()))?;
                if raw_samples.is_empty() {
                    continue;
                }
                budget.charge_series_and_labels(&def.canonical_labels)?;
                budget.charge_samples(&raw_samples)?;
                reserve_one(&mut selected, &mut retained.held)?;
                retained.held.add(label_bytes(&def.canonical_labels))?;
                retained.retain_rows(&raw_samples, pv.pinned_rows)?;
                let mut labels = PromLabels::new();
                for lbl in def.canonical_labels {
                    labels.insert(lbl.name, lbl.value);
                }
                let samples = raw_samples
                    .into_iter()
                    .map(|s| PromSample {
                        timestamp: s.timestamp_ms,
                        start_timestamp: s.start_timestamp_ms,
                        value: s.value,
                    })
                    .collect();
                retained.held.add(vec_bytes(&samples))?;
                selected.push(PromSeries { labels, samples });
            }
        }
        return Ok(selected);
    }

    // Cross-`T_switch` promotion stitching: merge fragments of the same `(ScopeId, CanonicalLabel)` series.
    let mut stitched = Stitched::new();
    for pv in views {
        check_deadline(deadline)?;
        for def in pv.view.visible_series() {
            if !matchers_match_canonical(&matchers, &def.canonical_labels) {
                continue;
            }
            let raw_samples = pv
                .view
                .query_series_samples(def.series_id, tr)
                .map_err(|e| ClusterHttpError::unavailable(e.to_string()))?;
            if raw_samples.is_empty() {
                continue;
            }
            budget.charge_samples(&raw_samples)?;
            let is_new = !stitched.contains_key(&(pv.scope_id, def.canonical_labels.clone()));
            if is_new {
                budget.charge_series_and_labels(&def.canonical_labels)?;
            }
            stitch(
                &mut stitched,
                retained,
                pv.scope_id,
                def.canonical_labels,
                raw_samples,
                pv.pinned_rows,
            )?;
        }
    }

    retained
        .held
        .add(stitched.len() * size_of::<PromSeries>())?;
    let mut out = Vec::with_capacity(stitched.len());
    for ((_, canonical), sample_map) in stitched {
        // The strings and sample values move into the evaluator's series.
        let consumed = stitched_bytes(&canonical, sample_map.len()) - label_bytes(&canonical);
        let mut labels = PromLabels::new();
        for lbl in canonical {
            labels.insert(lbl.name, lbl.value);
        }
        let samples = sample_map
            .into_values()
            .map(|s| PromSample {
                timestamp: s.timestamp_ms,
                start_timestamp: s.start_timestamp_ms,
                value: s.value,
            })
            .collect();
        retained.held.release(consumed);
        retained.held.add(vec_bytes(&samples))?;
        out.push(PromSeries { labels, samples });
    }
    Ok(out)
}

impl SeriesSource for ClusterSeriesSource<'_> {
    fn reserve_window_bytes(&self, bytes: usize) -> hourwing_promql::Result<()> {
        self.window_memory
            .borrow_mut()
            .resize(bytes)
            .map_err(|err| {
                self.info.borrow_mut().error = Some(err.into());
                EvalError::new(QUERY_BUSY)
            })
    }

    fn select<'a>(
        &'a self,
        matchers: &[PromMatcher],
        start: i64,
        end: i64,
    ) -> hourwing_promql::Result<Box<dyn Iterator<Item = &'a PromSeries> + 'a>> {
        if Instant::now() >= self.deadline {
            return Err(EvalError::new("query timed out"));
        }
        let sel = self
            .selections
            .iter()
            .find(|s| {
                *s.range.start() <= start
                    && end <= *s.range.end()
                    && same_prom_matchers(s.matchers, matchers)
            })
            .ok_or_else(|| EvalError::new("selector outside planned storage bounds"))?;
        Ok(Box::new(sel.series.iter()))
    }

    fn visit_info_series(
        &self,
        node: usize,
        matchers: &[PromMatcher],
        start: i64,
        end: i64,
        checkpoint: &mut dyn FnMut(usize) -> hourwing_promql::Result<()>,
        visit: &mut dyn FnMut(&PromSeries) -> hourwing_promql::Result<()>,
    ) -> hourwing_promql::Result<()> {
        checkpoint(0)?;
        let mut info = self.info.borrow_mut();
        let valid_bounds = info
            .windows
            .get(&node)
            .is_some_and(|r| r.contains(&start) && r.contains(&end));
        if !valid_bounds {
            let qerr = ClusterHttpError::execution(EvalError::new(
                "info selector outside planned storage bounds",
            ));
            let eval_err = EvalError::new(&qerr.message);
            info.error = Some(qerr);
            return Err(eval_err);
        }
        if matchers.len() > PROMQL_MAX_MATCHERS + 3 {
            let qerr = ClusterHttpError::cost_limit("too many info matchers");
            let eval_err = EvalError::new(&qerr.message);
            info.error = Some(qerr);
            return Err(eval_err);
        }
        let views_clone = info.views.clone();
        let spans_switch = info.spans_promotion_switch;
        let mut candidates_held = SeriesMemory::new(self.retained.held.temporary());
        let candidates = match read_matching_series_from_views(
            &views_clone,
            spans_switch,
            matchers,
            &(start..=end),
            &mut info.budget,
            &mut candidates_held,
            self.deadline,
        ) {
            Ok(c) => c,
            Err(qerr) => {
                let eval_err = EvalError::new(&qerr.message);
                info.error = Some(qerr);
                return Err(eval_err);
            }
        };
        drop(info);
        for s in &candidates {
            visit(s)?;
        }
        Ok(())
    }
}

fn compile_prom_matchers_for_storage(
    prom_matchers: &[PromMatcher],
) -> Result<Vec<SeriesMatcher>, ClusterHttpError> {
    let mut compiled = Vec::with_capacity(prom_matchers.len());
    for m in prom_matchers {
        let op = match m.op {
            MatchOp::Eq => Op::Eq,
            MatchOp::Ne => Op::Ne,
            MatchOp::Re => Op::Re,
            MatchOp::Nre => Op::Nre,
        };
        let em =
            SeriesMatcher::remote_read(m.name.as_bytes(), op, m.value.as_bytes(), REGEX_DFA_BYTES)
                .map_err(ClusterHttpError::from_request_error)?;
        compiled.push(em);
    }
    if !compiled.iter().any(|m| !m.matches(b"")) {
        return Err(ClusterHttpError::parameter(
            "query",
            "selector must contain a matcher that does not match the empty string",
        ));
    }
    Ok(compiled)
}

fn matchers_match_canonical(matchers: &[SeriesMatcher], labels: &[CanonicalLabel]) -> bool {
    matchers.iter().all(|m| {
        let val = match labels.binary_search_by(|l| l.name.as_bytes().cmp(&m.name)) {
            Ok(idx) => labels[idx].value.as_bytes(),
            Err(_) => b"",
        };
        m.matches(val)
    })
}

fn selectors_match_canonical(selectors: &[Vec<SeriesMatcher>], labels: &[CanonicalLabel]) -> bool {
    if selectors.is_empty() {
        return true;
    }
    selectors
        .iter()
        .any(|sel| matchers_match_canonical(sel, labels))
}

fn same_prom_matchers(left: &[PromMatcher], right: &[PromMatcher]) -> bool {
    left.len() == right.len()
        && left
            .iter()
            .zip(right)
            .all(|(l, r)| l.name == r.name && l.op == r.op && l.value == r.value)
}

// ---------------------------------------------------------------------------
// Parameter Parsing & Prometheus Wire JSON Encoding (`wire.rs` parity)
// ---------------------------------------------------------------------------

#[derive(Clone, Copy)]
enum PromBounds {
    Instant(i64),
    Range(QueryRange),
}

#[derive(Clone, Copy)]
enum PreparedPromBounds {
    InstantNow,
    Instant(i64),
    Range(QueryRange),
}

impl PreparedPromBounds {
    fn resolve(self) -> PromBounds {
        match self {
            Self::InstantNow => PromBounds::Instant(current_unix_ms()),
            Self::Instant(ts) => PromBounds::Instant(ts),
            Self::Range(timing) => PromBounds::Range(timing),
        }
    }
}

fn current_unix_ms() -> i64 {
    match std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH) {
        Ok(elapsed) => elapsed.as_millis() as i64,
        Err(error) => (-(error.duration().as_nanos() as i128)).div_euclid(1_000_000) as i64,
    }
}

fn check_deadline(deadline: Instant) -> Result<(), ClusterHttpError> {
    if Instant::now() >= deadline {
        return Err(ClusterHttpError::timeout());
    }
    Ok(())
}

fn check_deadline_or_cancel(
    deadline: Instant,
    cancel: &AtomicBool,
) -> Result<(), ClusterHttpError> {
    if cancel.load(Ordering::Relaxed) {
        return Err(ClusterHttpError::cancelled());
    }
    check_deadline(deadline)
}

pub(crate) fn first_param<'a>(params: &'a [(String, String)], name: &str) -> Option<&'a str> {
    params
        .iter()
        .find(|(k, _)| k == name)
        .map(|(_, v)| v.as_str())
        .filter(|v| !v.is_empty())
}

pub(crate) fn parse_limit_param(params: &[(String, String)]) -> Result<usize, RequestError> {
    match first_param(params, "limit") {
        None => Ok(0),
        Some(raw) => raw
            .parse::<i64>()
            .ok()
            .and_then(|n| usize::try_from(n).ok())
            .ok_or_else(|| RequestError::invalid("limit must be a non-negative integer")),
    }
}

pub(crate) fn parse_duration_nanos_param(
    params: &[(String, String)],
    name: &str,
) -> Result<Option<i64>, ClusterHttpError> {
    let Some(value) = first_param(params, name) else {
        return Ok(None);
    };
    let nanos = match value.parse::<f64>() {
        Ok(seconds) => {
            let ns = seconds * 1e9;
            (i64::MIN as f64..i64::MAX as f64)
                .contains(&ns)
                .then_some(ns as i64)
        }
        Err(_) => parser::duration_ms(value)
            .ok()
            .and_then(|ms| ms.checked_mul(1_000_000)),
    };
    nanos
        .map(Some)
        .ok_or_else(|| ClusterHttpError::parameter(name, format!("invalid duration {value:?}")))
}

fn parse_prom_timestamp_param<T: Copy>(
    params: &[(String, String)],
    name: &str,
    default: Option<T>,
    parse_fn: impl FnOnce(&str) -> Option<T>,
) -> Result<T, ClusterHttpError> {
    let raw = match (first_param(params, name), default) {
        (Some(raw), _) => raw,
        (None, Some(def)) => return Ok(def),
        (None, None) => "",
    };
    parse_fn(raw).ok_or_else(|| {
        let quoted = parser::quote_string(raw.as_bytes());
        let error = format!("cannot parse {quoted} to a valid timestamp");
        let full = if default.is_some() {
            format!("invalid time value for '{name}': {error}")
        } else {
            error
        };
        ClusterHttpError::parameter(name, full)
    })
}

fn parse_promql_bounds(
    params: &[(String, String)],
    is_range: bool,
) -> Result<PreparedPromBounds, ClusterHttpError> {
    if !is_range {
        if first_param(params, "time").is_none() {
            return Ok(PreparedPromBounds::InstantNow);
        }
        return parse_prom_timestamp_param(params, "time", Some(0), parse_timestamp_ms)
            .map(PreparedPromBounds::Instant);
    }
    let start = parse_prom_timestamp_param(params, "start", None, parse_timestamp_nanos)?;
    let end = parse_prom_timestamp_param(params, "end", None, parse_timestamp_nanos)?;
    if end < start {
        return Err(ClusterHttpError::parameter(
            "end",
            "end timestamp must not be before start time",
        ));
    }
    let step_ns = parse_duration_nanos_param(params, "step")?.ok_or_else(|| {
        ClusterHttpError::parameter("step", r#"cannot parse "" to a valid duration"#)
    })?;
    if step_ns <= 0 {
        return Err(ClusterHttpError::parameter(
            "step",
            "zero or negative query resolution step widths are not accepted. Try a positive integer",
        ));
    }
    if step_ns < 1_000_000 {
        return Err(ClusterHttpError::parameter(
            "step",
            "query resolution must be at least 1ms",
        ));
    }
    let timing = QueryRange::from_nanos(start, end, i128::from(step_ns))
        .map_err(|e| ClusterHttpError::parameter("step", e.message))?;
    let (grid_start, grid_end, grid_step) = timing.grid();
    if (i128::from(grid_end) - i128::from(grid_start)) / i128::from(grid_step)
        >= PROMQL_MAX_STEPS as i128
    {
        return Err(ClusterHttpError::parameter(
            "step",
            "exceeded maximum resolution of 11,000 intervals per time series",
        ));
    }
    Ok(PreparedPromBounds::Range(timing))
}

fn format_parse_error(error: &EvalError) -> String {
    format!(
        "{}:{}: parse error: {}",
        error.line, error.column, error.message
    )
}

pub(crate) fn parse_timestamp_ms(value: &str) -> Option<i64> {
    i64::try_from(parse_timestamp_nanos(value)?.div_euclid(1_000_000)).ok()
}

pub(crate) fn parse_timestamp_nanos(value: &str) -> Option<i128> {
    if let Ok(seconds) = value.parse::<f64>() {
        let ms = seconds.trunc() * 1000.0 + (seconds.fract() * 1000.0).round();
        return (ms >= i64::MIN as f64 && ms < i64::MAX as f64)
            .then_some(i128::from(ms as i64) * 1_000_000);
    }
    match value.as_bytes() {
        [y1, y2, y3, y4, b'-', m1, m2, b'-', d1, d2, b'T', h1, h2, b':', i1, i2, b':', s1, s2, rest @ ..] =>
        {
            let year = parse_ascii_decimal(&[*y1, *y2, *y3, *y4])?;
            let month = parse_ascii_decimal(&[*m1, *m2])?;
            let day = parse_ascii_decimal(&[*d1, *d2])?;
            let hour = parse_ascii_decimal(&[*h1, *h2])?;
            let min = parse_ascii_decimal(&[*i1, *i2])?;
            let sec = parse_ascii_decimal(&[*s1, *s2])?;
            let days = rfc3339_calendar_days(year, month, day)?;
            if hour > 23 || min > 59 || sec > 59 {
                return None;
            }
            let (fraction_ns, tail) = match rest {
                [b'.' | b',', digits @ ..] => {
                    let n = digits.iter().take_while(|d| d.is_ascii_digit()).count();
                    if n == 0 {
                        return None;
                    }
                    let nanos = n.min(9);
                    (
                        parse_ascii_decimal(&digits[..nanos])? * 10_i64.pow(9 - nanos as u32),
                        &digits[n..],
                    )
                }
                _ => (0, rest),
            };
            let offset = match tail {
                [b'Z'] => 0,
                [sign @ (b'+' | b'-'), oh1, oh2, b':', om1, om2] => {
                    let h = parse_ascii_decimal(&[*oh1, *oh2])?;
                    let m = parse_ascii_decimal(&[*om1, *om2])?;
                    if h > 23 || m > 59 {
                        return None;
                    }
                    (h * 60 + m) * if *sign == b'+' { 60 } else { -60 }
                }
                _ => return None,
            };
            let seconds = days
                .checked_mul(86_400)?
                .checked_add(hour * 3600 + min * 60 + sec - offset)?;
            i128::from(seconds)
                .checked_mul(1_000_000_000)?
                .checked_add(i128::from(fraction_ns))
        }
        _ => None,
    }
}

fn parse_ascii_decimal(bytes: &[u8]) -> Option<i64> {
    let mut n = 0i64;
    for &b in bytes {
        if !b.is_ascii_digit() {
            return None;
        }
        n = n * 10 + i64::from(b - b'0');
    }
    Some(n)
}

fn rfc3339_calendar_days(year: i64, month: i64, day: i64) -> Option<i64> {
    let leap = (year % 4 == 0 && year % 100 != 0) || year % 400 == 0;
    let max_day = match month {
        1 | 3 | 5 | 7 | 8 | 10 | 12 => 31,
        4 | 6 | 9 | 11 => 30,
        2 if leap => 29,
        2 => 28,
        _ => return None,
    };
    if !(1..=max_day).contains(&day) {
        return None;
    }
    let y = year - i64::from(month <= 2);
    let era = y.div_euclid(400);
    let yoe = y - era * 400;
    let m = month + if month > 2 { -3 } else { 9 };
    let doy = (153 * m + 2) / 5 + day - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    Some(era * 146_097 + doe - 719_468)
}

fn parse_discovery_label_name(segment: &str) -> Result<String, RequestError> {
    if segment.contains('/') {
        return Err(RequestError::invalid(
            "expected one label name path segment",
        ));
    }
    let raw = percent_decode(segment.as_bytes(), false)?;
    let name = unescape_prom_label_name(&raw).unwrap_or(raw);
    if name.is_empty() {
        return Err(RequestError::invalid("empty label name"));
    }
    Ok(name)
}

pub(crate) fn percent_decode(input: &[u8], plus_as_space: bool) -> Result<String, RequestError> {
    let mut decoded = Vec::with_capacity(input.len());
    let mut iter = input.iter().copied();
    while let Some(b) = iter.next() {
        decoded.push(match b {
            b'%' => {
                let hi = iter.next().and_then(|c| (c as char).to_digit(16));
                let lo = iter.next().and_then(|c| (c as char).to_digit(16));
                let (Some(hi), Some(lo)) = (hi, lo) else {
                    return Err(RequestError::invalid("invalid percent escape"));
                };
                ((hi << 4) | lo) as u8
            }
            b'+' if plus_as_space => b' ',
            _ => b,
        });
    }
    String::from_utf8(decoded).map_err(|_| RequestError::invalid("invalid UTF-8 in URL or form"))
}

fn unescape_prom_label_name(name: &str) -> Option<String> {
    let mut remaining = name.strip_prefix("U__")?;
    let mut out = String::new();
    while let Some((text, escaped)) = remaining.split_once('_') {
        out.push_str(text);
        if let Some(rest) = escaped.strip_prefix('_') {
            out.push('_');
            remaining = rest;
        } else {
            let (hex, rest) = escaped.split_once('_')?;
            if hex.len() > 6 || !hex.bytes().all(|b| b.is_ascii_hexdigit()) {
                return None;
            }
            out.push(char::from_u32(u32::from_str_radix(hex, 16).ok()?)?);
            remaining = rest;
        }
    }
    out.push_str(remaining);
    Some(out)
}

fn parse_discovery_selectors(
    params: &[(String, String)],
    required: bool,
) -> Result<Vec<Vec<SeriesMatcher>>, RequestError> {
    let mut selectors = Vec::new();
    let mut remaining = DISCOVERY_MAX_MATCHERS;
    for (_, value) in params.iter().filter(|(k, _)| k == "match[]") {
        if selectors.len() == DISCOVERY_MAX_SELECTORS {
            return Err(RequestError::ReadLimit("too many match[] selectors"));
        }
        let matchers =
            parse_discovery_selector(value, remaining.min(DISCOVERY_MAX_MATCHERS_PER_SELECTOR))?;
        remaining -= matchers.len();
        selectors.push(matchers);
    }
    if required && selectors.is_empty() {
        return Err(RequestError::invalid("no match[] parameter provided"));
    }
    Ok(selectors)
}

fn parse_discovery_time_range(
    params: &[(String, String)],
) -> Result<RangeInclusive<i64>, RequestError> {
    let bound = |name: &str, default: i64| {
        first_param(params, name).map_or(Ok(default), |v| {
            parse_timestamp_ms(v)
                .ok_or_else(|| RequestError::invalid(format!("invalid {name} timestamp: {v:?}")))
        })
    };
    let start = bound("start", i64::MIN)?;
    let end = bound("end", i64::MAX)?;
    if start > end {
        return Err(RequestError::invalid("start must not be after end"));
    }
    Ok(start..=end)
}

fn map_remote_read_error(err: ReadError) -> ClusterHttpError {
    match err {
        ReadError::Proto(e) => ClusterHttpError::bad_data(format!("remote read protobuf: {}", e.0)),
        ReadError::Limit(msg) => ClusterHttpError::new(413, "cost_limit", msg, true),
        ReadError::UnsupportedResponse => ClusterHttpError::bad_data(
            "no supported remote read response type (supported: SAMPLES)",
        ),
    }
}

fn compile_remote_read_matchers(
    wire: &[LabelMatcher<'_>],
) -> Result<Vec<SeriesMatcher>, ClusterHttpError> {
    if matches!(
        wire,
        [LabelMatcher {
            kind: MatchType::Eq,
            name: "",
            value: ""
        }]
    ) {
        return Ok(Vec::new());
    }
    let mut out = Vec::with_capacity(wire.len());
    for m in wire {
        if m.name.is_empty() {
            return Err(ClusterHttpError::bad_data("empty remote read matcher name"));
        }
        if m.name.len() > MAX_NAME_LEN || m.value.len() > MAX_VALUE_LEN {
            return Err(ClusterHttpError::new(
                413,
                "cost_limit",
                "remote read matcher name or value is too long",
                true,
            ));
        }
        let op = match m.kind {
            MatchType::Eq => Op::Eq,
            MatchType::Ne => Op::Ne,
            MatchType::Re => Op::Re,
            MatchType::Nre => Op::Nre,
        };
        let compiled =
            SeriesMatcher::remote_read(m.name.as_bytes(), op, m.value.as_bytes(), REGEX_DFA_BYTES)
                .map_err(|e| match e {
                    RequestError::ReadLimit(msg) => {
                        ClusterHttpError::new(413, "cost_limit", msg, true)
                    }
                    other => ClusterHttpError::from_request_error(other),
                })?;
        out.push(compiled);
    }
    Ok(out)
}

struct WireStats<'a> {
    mode: &'a str,
    execution: Duration,
    evaluation: Duration,
}

struct BoundedResponseWriter {
    bytes: Vec<u8>,
    held: QueryReservation,
    busy: bool,
    exceeded: bool,
}

impl io::Write for BoundedResponseWriter {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        if buf.len() > PROMQL_MAX_RESPONSE_BYTES - self.bytes.len() {
            self.exceeded = true;
            return Err(io::Error::other("query response exceeds 16 MiB"));
        }
        let required = self.bytes.len() + buf.len();
        if required > self.bytes.capacity() {
            let capacity = required.max(self.bytes.capacity() * 2).max(8);
            if self.held.resize(capacity).is_err() {
                self.busy = true;
                return Err(QueryBusy.into());
            }
            self.bytes.reserve_exact(capacity - self.bytes.len());
        }
        self.bytes.extend_from_slice(buf);
        Ok(buf.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

enum PromResult {
    General(Value),
    Extrema(hourwing_promql::pushdown::CompactExtrema),
}

impl From<Value> for PromResult {
    fn from(value: Value) -> Self {
        Self::General(value)
    }
}

fn encode_promql_success(
    memory: &SeriesMemory,
    value: impl Into<PromResult>,
    time: i64,
    limit: usize,
    stats: Option<WireStats<'_>>,
    annotations: (Vec<String>, Vec<String>),
    deadline: Instant,
) -> Result<QueryOutput, ClusterHttpError> {
    let value = value.into();
    let _result = match &value {
        PromResult::General(v) => memory.reserve_result(v)?,
        PromResult::Extrema(rows) => {
            let mut held = memory.held.temporary();
            held.add(rows.result_bytes())?;
            held
        }
    };
    let mut out = BoundedResponseWriter {
        bytes: Vec::new(),
        held: memory.held.temporary(),
        busy: false,
        exceeded: false,
    };
    let res = write_promql_json(&mut out, value, time, limit, stats, annotations, deadline);
    check_deadline(deadline)?;
    if out.busy {
        return Err(QueryBusy.into());
    }
    if out.exceeded {
        return Err(ClusterHttpError::cost_limit(
            "query response exceeds 16 MiB",
        ));
    }
    res.map_err(|e| {
        if e.kind() == io::ErrorKind::TimedOut {
            ClusterHttpError::timeout()
        } else {
            ClusterHttpError::internal(e.to_string())
        }
    })?;
    Ok(QueryOutput::new(out.bytes, out.held)?)
}

fn write_promql_json(
    out: &mut BoundedResponseWriter,
    value: PromResult,
    time: i64,
    limit: usize,
    stats: Option<WireStats<'_>>,
    annotations: (Vec<String>, Vec<String>),
    deadline: Instant,
) -> io::Result<()> {
    let limit = if limit == 0 { usize::MAX } else { limit };
    let (kind, truncated) = match &value {
        PromResult::General(Value::Scalar(_)) => ("scalar", false),
        PromResult::General(Value::String(_)) => ("string", false),
        PromResult::General(Value::Vector(rows)) => ("vector", rows.len() > limit),
        PromResult::General(Value::Matrix(rows)) => ("matrix", rows.len() > limit),
        PromResult::Extrema(rows) => ("vector", rows.iter().len() > limit),
    };
    write!(
        out,
        r#"{{"status":"success","data":{{"resultType":"{kind}","result":"#
    )?;
    match value {
        PromResult::General(Value::Scalar(v)) => {
            out.write_all(b"[")?;
            write_wire_timestamp(out, time)?;
            write!(out, ",\"{}\"]", format_float(v))?;
        }
        PromResult::General(Value::String(s)) => {
            out.write_all(b"[")?;
            write_wire_timestamp(out, time)?;
            out.write_all(b",")?;
            serde_json::to_writer(&mut *out, &s)?;
            out.write_all(b"]")?;
        }
        PromResult::Extrema(rows) => {
            out.write_all(b"[")?;
            let mut stamp = [0u8; 24];
            let stamp = vector_timestamp(&mut stamp, time)?;
            for (i, (key, value)) in rows.iter().take(limit).enumerate() {
                check_io_deadline(deadline)?;
                if i > 0 {
                    out.write_all(b",")?;
                }
                out.write_all(br#"{"metric":{"#)?;
                if !key.is_empty() {
                    write_jsoniter_raw_string(out, rows.name().as_bytes())?;
                    out.write_all(b":")?;
                    write_jsoniter_raw_string(out, key.as_bytes())?;
                }
                out.write_all(b"}")?;
                write_vector_float(out, stamp, value)?;
            }
            out.write_all(b"]")?;
        }
        PromResult::General(Value::Vector(rows)) => {
            out.write_all(b"[")?;
            // An instant vector has one evaluation time. Format it once,
            // including the negative sign and the trimmed millisecond part.
            let mut stamp = [0u8; 24];
            let stamp = vector_timestamp(&mut stamp, time)?;
            for (i, row) in rows.into_iter().take(limit).enumerate() {
                check_io_deadline(deadline)?;
                if i > 0 {
                    out.write_all(b",")?;
                }
                write_wire_metric(out, &row.labels)?;
                match &row.value {
                    SampleValue::Float(value) => {
                        write_vector_float(out, stamp, *value)?;
                    }
                    SampleValue::Histogram(_) => {
                        out.write_all(br#","histogram":"#)?;
                        write_wire_sample(out, time, &row.value, deadline)?;
                        out.write_all(b"}")?;
                    }
                }
            }
            out.write_all(b"]")?;
        }
        PromResult::General(Value::Matrix(rows)) => {
            out.write_all(b"[")?;
            for (i, row) in rows.into_iter().take(limit).enumerate() {
                check_io_deadline(deadline)?;
                if i > 0 {
                    out.write_all(b",")?;
                }
                write_wire_metric(out, &row.labels)?;
                write_matrix_points(out, &row.samples, false, deadline)?;
                write_matrix_points(out, &row.samples, true, deadline)?;
                out.write_all(b"}")?;
            }
            out.write_all(b"]")?;
        }
    }

    let (mut warnings, infos) = annotations;
    if truncated {
        warnings.push("results truncated due to limit".into());
    }
    if let Some(stats) = stats {
        if !matches!(stats.mode, "true" | "all") {
            warnings.push(format!(
                "value {:?} for parameter \"stats\" is deprecated and will be rejected in the next major release, use \"true\" or \"all\"",
                stats.mode
            ));
        }
        write!(
            out,
            r#","stats":{{"timings":{{"execTotalTime":{},"evalTotalTime":{}}},"samples":{{}}}}"#,
            stats.execution.as_secs_f64(),
            stats.evaluation.as_secs_f64()
        )?;
    }
    out.write_all(b"}")?;
    if !warnings.is_empty() {
        out.write_all(br#","warnings":"#)?;
        serde_json::to_writer(&mut *out, &warnings)?;
    }
    if !infos.is_empty() {
        out.write_all(br#","infos":"#)?;
        serde_json::to_writer(&mut *out, &infos)?;
    }
    out.write_all(b"}")
}

fn write_matrix_points(
    out: &mut BoundedResponseWriter,
    points: &[PromSample],
    histograms: bool,
    deadline: Instant,
) -> io::Result<()> {
    let mut started = false;
    for (i, point) in points.iter().enumerate() {
        if i % 128 == 0 {
            check_io_deadline(deadline)?;
        }
        if matches!(&point.value, SampleValue::Histogram(_)) != histograms {
            continue;
        }
        if started {
            out.write_all(b",")?;
        } else {
            let field = if histograms {
                br#","histograms":["#.as_slice()
            } else {
                br#","values":["#
            };
            out.write_all(field)?;
            started = true;
        }
        write_wire_sample(out, point.timestamp, &point.value, deadline)?;
    }
    if started {
        out.write_all(b"]")?;
    }
    Ok(())
}

fn check_io_deadline(deadline: Instant) -> io::Result<()> {
    if Instant::now() >= deadline {
        return Err(io::Error::new(io::ErrorKind::TimedOut, "query timed out"));
    }
    Ok(())
}

fn vector_timestamp(buf: &mut [u8; 24], time: i64) -> io::Result<&[u8]> {
    let mut cursor = io::Cursor::new(&mut buf[..]);
    write_wire_timestamp(&mut cursor, time)?;
    let used = cursor.position() as usize;
    Ok(&buf[..used])
}

fn write_vector_float(out: &mut BoundedResponseWriter, stamp: &[u8], value: f64) -> io::Result<()> {
    out.write_all(br#","value":["#)?;
    out.write_all(stamp)?;
    out.write_all(b",")?;
    write_wire_number_string(out, value)?;
    out.write_all(b"]}")
}

fn write_wire_metric(out: &mut BoundedResponseWriter, labels: &PromLabels) -> io::Result<()> {
    out.write_all(br#"{"metric":{"#)?;
    for (i, (name, value)) in labels.iter().enumerate() {
        if i > 0 {
            out.write_all(b",")?;
        }
        write_jsoniter_raw_string(out, name.as_bytes())?;
        out.write_all(b":")?;
        write_jsoniter_raw_string(out, value.as_bytes())?;
    }
    out.write_all(b"}")
}

fn write_jsoniter_raw_string(out: &mut BoundedResponseWriter, bytes: &[u8]) -> io::Result<()> {
    out.write_all(b"\"")?;
    write_json_string_contents(out, bytes)?;
    out.write_all(b"\"")
}

fn write_json_string_contents(out: &mut BoundedResponseWriter, bytes: &[u8]) -> io::Result<()> {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut start = 0;
    for (i, &byte) in bytes.iter().enumerate() {
        let control;
        let escaped: &[u8] = match byte {
            b'"' => br#"\""#,
            b'\\' => br"\\",
            b'\t' => br"\t",
            b'\n' => br"\n",
            b'\r' => br"\r",
            0..=0x1f => {
                control = [
                    b'\\',
                    b'u',
                    b'0',
                    b'0',
                    HEX[(byte >> 4) as usize],
                    HEX[(byte & 0xf) as usize],
                ];
                &control
            }
            _ => continue,
        };
        out.write_all(&bytes[start..i])?;
        out.write_all(escaped)?;
        start = i + 1;
    }
    out.write_all(&bytes[start..])
}

fn write_wire_sample(
    out: &mut BoundedResponseWriter,
    time: i64,
    value: &SampleValue,
    deadline: Instant,
) -> io::Result<()> {
    out.write_all(b"[")?;
    write_wire_timestamp(out, time)?;
    out.write_all(b",")?;
    match value {
        SampleValue::Float(v) => write_wire_number_string(out, *v)?,
        SampleValue::Histogram(hist) => write_wire_histogram(out, hist, deadline)?,
    }
    out.write_all(b"]")
}

fn write_wire_number_string(out: &mut BoundedResponseWriter, value: f64) -> io::Result<()> {
    // Exactly representable integers have the same shortest spelling on
    // this interval. Preserve the sign bit of zero through the usual path.
    if value.abs() < 9_007_199_254_740_992.0
        && value.to_bits() != (-0.0f64).to_bits()
        && value == value as i64 as f64
    {
        return write!(out, "\"{}\"", value as i64);
    }
    let decimal = format_float_with_exponent(value, |_| !(1e-6..1e21).contains(&value.abs()));
    write!(out, "\"{decimal}\"")
}

fn write_wire_histogram(
    out: &mut BoundedResponseWriter,
    hist: &hourwing_remote::histogram::Histogram,
    deadline: Instant,
) -> io::Result<()> {
    out.write_all(br#"{"count":"#)?;
    write_wire_number_string(out, hist.count())?;
    out.write_all(br#","sum":"#)?;
    write_wire_number_string(out, hist.sum)?;
    let mut buckets = hist
        .buckets()
        .into_iter()
        .filter(|bucket| {
            !bucket.lower_inclusive
                || !bucket.upper_inclusive
                || hist.uses_custom_buckets()
                || bucket.count > 0.0
        })
        .peekable();
    if buckets.peek().is_some() {
        out.write_all(br#","buckets":["#)?;
        for (i, bucket) in buckets.enumerate() {
            if i % 128 == 0 {
                check_io_deadline(deadline)?;
            }
            if i > 0 {
                out.write_all(b",")?;
            }
            let boundaries = match (bucket.lower_inclusive, bucket.upper_inclusive) {
                (false, true) => 0,
                (true, false) => 1,
                (false, false) => 2,
                (true, true) => 3,
            };
            write!(out, "[{boundaries},")?;
            write_wire_number_string(out, bucket.lower)?;
            out.write_all(b",")?;
            write_wire_number_string(out, bucket.upper)?;
            out.write_all(b",")?;
            write_wire_number_string(out, bucket.count)?;
            out.write_all(b"]")?;
        }
        out.write_all(b"]")?;
    }
    out.write_all(b"}")
}

fn write_wire_timestamp(out: &mut impl io::Write, ms: i64) -> io::Result<()> {
    if ms < 0 {
        out.write_all(b"-")?;
    }
    let ms = ms.unsigned_abs();
    let (seconds, fraction) = (ms / 1000, ms % 1000);
    match fraction {
        0 => write!(out, "{seconds}"),
        n if n % 100 == 0 => write!(out, "{seconds}.{}", n / 100),
        n if n % 10 == 0 => write!(out, "{seconds}.{:02}", n / 10),
        n => write!(out, "{seconds}.{n:03}"),
    }
}

fn write_json_str(out: &mut String, b: &[u8]) {
    out.push('"');
    for c in String::from_utf8_lossy(b).chars() {
        match c {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            c if (c as u32) < 0x20 => {
                let _ = write!(out, "\\u{:04x}", c as u32);
            }
            c => out.push(c),
        }
    }
    out.push('"');
}

fn write_export_f64(out: &mut String, v: f64) {
    if v.is_finite() {
        let mut s = if v == 0.0 && v.is_sign_negative() {
            "-0".to_owned()
        } else {
            format!("{v}")
        };
        if s.starts_with('.') {
            s.insert(0, '0');
        }
        out.push_str(&s);
    } else if v.is_nan() {
        out.push_str("null");
    } else if v > 0.0 {
        out.push_str("\"Infinity\"");
    } else {
        out.push_str("\"-Infinity\"");
    }
}

fn check_json_response_len(out: &str) -> Result<(), ClusterHttpError> {
    if out.len() > PROMQL_MAX_RESPONSE_BYTES {
        return Err(ClusterHttpError::cost_limit(
            "inspection response exceeds 16 MiB",
        ));
    }
    Ok(())
}

fn prom_string_bytes(s: &[u8]) -> u64 {
    s.len() as u64 + if s.len() < 255 { 1 } else { 4 }
}

fn inspection_output(
    memory: &Arc<QueryMemory>,
    encode: impl FnOnce(&mut BoundedResponseWriter) -> io::Result<()>,
) -> Result<QueryOutput, ClusterHttpError> {
    let mut out = BoundedResponseWriter {
        bytes: Vec::new(),
        held: memory.reservation(),
        busy: false,
        exceeded: false,
    };
    let result = encode(&mut out);
    if out.busy {
        return Err(QueryBusy.into());
    }
    if out.exceeded {
        return Err(ClusterHttpError::cost_limit(
            "inspection response exceeds 16 MiB",
        ));
    }
    result.map_err(|e| ClusterHttpError::internal(e.to_string()))?;
    Ok(QueryOutput::new(out.bytes, out.held)?)
}

type StatusRankItem<'a> = (Reverse<u64>, &'a [u8], Option<&'a [u8]>);

struct StatusRanking<'a> {
    limit: usize,
    items: BinaryHeap<StatusRankItem<'a>>,
    held: QueryReservation,
}

impl<'a> StatusRanking<'a> {
    fn new(limit: usize, memory: &Arc<QueryMemory>) -> Self {
        Self {
            limit,
            items: BinaryHeap::new(),
            held: memory.reservation(),
        }
    }

    fn push(
        &mut self,
        name: &'a [u8],
        value: Option<&'a [u8]>,
        count: u64,
    ) -> Result<(), QueryBusy> {
        let item = (Reverse(count), name, value);
        if self.items.len() == self.limit {
            if let Some(mut worst) = self.items.peek_mut() {
                if item < *worst {
                    *worst = item;
                }
            }
            return Ok(());
        }
        if self.items.len() == self.items.capacity() {
            let extra = self.items.len().max(1).min(self.limit - self.items.len());
            self.held.add(extra * size_of::<StatusRankItem<'_>>())?;
            self.items.reserve_exact(extra);
        }
        self.items.push(item);
        Ok(())
    }

    fn write(self, out: &mut BoundedResponseWriter, key: &str) -> io::Result<()> {
        write!(out, ",\"{key}\":[")?;
        for (i, (Reverse(count), name, value)) in
            self.items.into_sorted_vec().into_iter().enumerate()
        {
            if i != 0 {
                out.write_all(b",")?;
            }
            out.write_all(b"{\"name\":\"")?;
            write_json_string_contents(out, name)?;
            if let Some(value) = value {
                out.write_all(b"=")?;
                write_json_string_contents(out, value)?;
            }
            write!(out, "\",\"value\":{count}}}")?;
        }
        out.write_all(b"]")
    }
}

#[cfg(test)]
mod http_write_lease_tests;

#[cfg(test)]
mod budget_tests {
    use super::*;
    use hourwing_remote::histogram::{Histogram, HistogramCounts, ResetHint, Span};

    #[test]
    fn window_compact_vector_matches_full_json_and_charges_the_result_before_limiting() {
        use hourwing_promql::pushdown::{
            merge_extrema_frames, CompactExtrema, PartialAggOp, QueryMemoryBudget,
            TabletPartialBatch,
        };
        let values = [
            ("", -0.0),
            ("zone", f64::NAN),
            ("西", f64::INFINITY),
            ("a\n\"\\", 0.012345),
        ];
        let pool = QueryMemory::new(1 << 20);
        let budget = QueryMemoryBudget::unlimited();
        for op in [PartialAggOp::Min, PartialAggOp::Max] {
            let frames = [
                TabletPartialBatch::encode_instant_extrema(op, "zone", values.into_iter(), 1 << 20)
                    .unwrap(),
                TabletPartialBatch::encode_instant_extrema(
                    op,
                    "zone",
                    [("西", -7.), ("zone", 1e-8)].into_iter(),
                    1 << 20,
                )
                .unwrap(),
            ];
            for limit in [0, 1, 4] {
                let encode = |value| {
                    encode_promql_success(
                        &SeriesMemory::new(pool.reservation()),
                        value,
                        -1207,
                        limit,
                        Some(WireStats {
                            mode: "all",
                            execution: Duration::from_millis(6),
                            evaluation: Duration::from_millis(2),
                        }),
                        (vec![], vec![]),
                        Instant::now() + Duration::from_secs(5),
                    )
                    .unwrap()
                    .bytes
                };
                let (vector, _) = merge_extrema_frames(op, "zone", &frames, &budget).unwrap();
                let (compact, _) = CompactExtrema::merge(op, "zone", &frames, &budget).unwrap();
                let held = SeriesMemory::new(pool.reservation())
                    .reserve_result(&vector)
                    .unwrap();
                assert_eq!(pool.used(), compact.result_bytes());
                drop(held);
                assert_eq!(
                    encode(PromResult::General(vector)),
                    encode(PromResult::Extrema(compact))
                );
                assert_eq!(pool.used(), 0);
            }
            let (compact, _) = CompactExtrema::merge(op, "zone", &frames, &budget).unwrap();
            let tight = QueryMemory::new(compact.result_bytes() - 1);
            assert!(encode_promql_success(
                &SeriesMemory::new(tight.reservation()),
                PromResult::Extrema(compact),
                10,
                1,
                None,
                (vec![], vec![]),
                Instant::now() + Duration::from_secs(2)
            )
            .is_err());
            assert_eq!(tight.used(), 0);
            assert_eq!(budget.used_bytes(), 0);
        }
    }

    #[test]
    fn window_vector_wire_keeps_float_spelling_and_one_exact_timestamp() {
        let values = [
            -0.0,
            0.0,
            1.0,
            -7.,
            9_007_199_254_740_991.,
            9_007_199_254_740_992.,
            f64::NAN,
            f64::INFINITY,
            f64::NEG_INFINITY,
            0.012345,
            1e-7,
            1e22,
        ];
        let pool = QueryMemory::new(1 << 20);
        for (time, stamp) in [
            (-7, "-0.007"),
            (1_200, "1.2"),
            (i64::MIN, "-9223372036854775.808"),
        ] {
            let rows = values
                .into_iter()
                .map(|v| hourwing_promql::InstantSample {
                    labels: PromLabels::new(),
                    value: SampleValue::Float(v),
                    drop_name: false,
                })
                .collect();
            let out = encode_promql_success(
                &SeriesMemory::new(pool.reservation()),
                Value::Vector(rows),
                time,
                0,
                None,
                (vec![], vec![]),
                Instant::now() + Duration::from_secs(5),
            )
            .unwrap();
            let wire = std::str::from_utf8(&out.bytes).unwrap();
            assert_eq!(wire.matches(stamp).count(), values.len());
            let doc: serde_json::Value = serde_json::from_slice(&out.bytes).unwrap();
            for (i, v) in values.iter().enumerate() {
                let decimal = format_float_with_exponent(*v, |_| !(1e-6..1e21).contains(&v.abs()));
                assert_eq!(doc["data"]["result"][i]["value"][1], decimal);
            }
        }
        assert_eq!(pool.used(), 0);
    }

    #[test]
    fn inspection_rank_reuses_its_limit_and_streams_escaped_pairs() {
        let heap = QueryMemory::new(2 * size_of::<StatusRankItem<'_>>());
        let mut rank = StatusRanking::new(2, &heap);
        rank.push(b"z", None, 5).unwrap();
        rank.push(b"b", None, 5).unwrap();
        rank.push(b"a", Some(b"\n\"\x01"), 5).unwrap();
        rank.push(b"m", Some(b"v"), 6).unwrap();
        let memory = QueryMemory::new(1024);
        let result = inspection_output(&memory, |out| {
            out.write_all(br#"{"other":0"#)?;
            rank.write(out, "pairs")?;
            out.write_all(b"}")
        })
        .unwrap();
        assert_eq!(heap.used(), 0);
        assert_eq!(
            serde_json::from_slice::<serde_json::Value>(&result.bytes).unwrap()["pairs"],
            json!([{"name": "m=v", "value": 6}, {"name": "a=\n\"\u{1}", "value": 5}])
        );
        drop(result);
        assert_eq!(memory.used(), 0);
        let tiny = QueryMemory::new(1);
        let err = inspection_output(&tiny, |out| out.write_all(b"[]"))
            .err()
            .unwrap();
        assert_eq!(err.error_type, "query_memory");
        assert_eq!(tiny.used(), 0);
    }

    #[test]
    fn discovery_budget_exempts_native_histograms_and_formats_actual_label_limit() {
        let mut discovery = StreamReadBudget::for_discovery();
        let heavy_hist = Histogram {
            schema: 0,
            zero_threshold: 0.0,
            sum: 10.0,
            reset_hint: ResetHint::Unknown,
            positive_spans: vec![Span {
                offset: 0,
                length: 64,
            }],
            negative_spans: vec![],
            custom_values: vec![],
            counts: HistogramCounts::Integer {
                count: 100,
                zero_count: 0,
                positive_deltas: vec![1; 64],
                negative_deltas: vec![],
            },
        };
        let sample = TimedSample {
            series_id: hourwing_tablet_contract::SeriesId::encode(SlotId(0), 1).unwrap(),
            timestamp_ms: 1_000,
            start_timestamp_ms: 0,
            value: SampleValue::Histogram(Arc::new(heavy_hist)),
            origin: OriginSeq::ZERO,
        };
        // Exhausting PROMQL_MAX_HISTOGRAM_WEIGHT must NOT fail discovery reads.
        for _ in 0..40_000 {
            discovery
                .charge_samples(std::slice::from_ref(&sample))
                .unwrap();
        }
        // Exceeding the 256 MiB discovery label budget must report 256 MiB (not hardcoded 16 MiB).
        discovery.remaining_label_bytes = 4;
        let lbl = vec![CanonicalLabel::new("__name__", "very_long_metric_name").unwrap()];
        let err = discovery.charge_series_and_labels(&lbl).unwrap_err();
        assert_eq!(err.status_code, 422);
        assert!(
            err.message.contains("256 MiB"),
            "expected actual discovery label limit in error, got: {}",
            err.message
        );
    }

    #[test]
    fn cancelled_error_maps_without_invalidating_routing_cache_or_retrying() {
        let root = tempfile::tempdir().unwrap();
        let runtime = ClusterRuntime::open(ClusterRuntimeConfig::new(root.path())).unwrap();
        let mapped = query_rpc_error(
            "node window RPC",
            std::io::Error::new(std::io::ErrorKind::Interrupted, "peer RPC cancelled"),
        );
        assert_eq!(mapped.status_code, 503);
        assert_eq!(mapped.error_type, "cancelled");
        let after = runtime.after_storage_failure(mapped);
        assert_eq!(after.error_type, "cancelled");

        let attempts = std::cell::Cell::new(0usize);
        let cancel = AtomicBool::new(false);
        let err = runtime
            .retry_during_handoff_with_cancel(
                Some(Instant::now() + Duration::from_secs(2)),
                Some(&cancel),
                || {
                    attempts.set(attempts.get() + 1);
                    Err::<(), _>(ClusterHttpError::cancelled())
                },
            )
            .unwrap_err();
        assert_eq!(err.error_type, "cancelled");
        assert_eq!(attempts.get(), 1);
        runtime.close().unwrap();
    }

    #[test]
    fn cluster_status_best_raft_peer_and_plan_consistency_negatives() {
        let root = tempfile::tempdir().unwrap();
        let runtime = ClusterRuntime::open(ClusterRuntimeConfig::new(root.path())).unwrap();
        let status = runtime.cluster_status_json();
        let raft = &status["data"]["raft"];
        // Standalone LocalControlPlane has no Raft LogId or plan metadata -> must NOT false-positive.
        assert_eq!(raft["plan_metadata_present"], json!(false));
        assert!(raft["routing_applied_log_id"].is_null());
        assert!(raft["plan_applied_log_id"].is_null());
        assert_eq!(raft["plan_snapshot_consistent"], json!(false));
        assert_eq!(raft["last_plan_id"], json!(0));
        assert!(raft["expansion"].is_null());
        assert!(raft["last_completed_plan"].is_null());
        assert_eq!(raft["plan_history"], json!([]));
        runtime.close().unwrap();

        let log_1_40 = crate::control_plane::CpLogId::new(
            openraft::impls::leader_id_adv::LeaderId {
                term: 1,
                node_id: 1,
            },
            40,
        );
        let log_1_41 = crate::control_plane::CpLogId::new(
            openraft::impls::leader_id_adv::LeaderId {
                term: 1,
                node_id: 1,
            },
            41,
        );
        let log_2_40 = crate::control_plane::CpLogId::new(
            openraft::impls::leader_id_adv::LeaderId {
                term: 2,
                node_id: 1,
            },
            40,
        );
        let log_1_40_node2 = crate::control_plane::CpLogId::new(
            openraft::impls::leader_id_adv::LeaderId {
                term: 1,
                node_id: 2,
            },
            40,
        );

        // Positive case: same source node, valid routing version > 0, plan_metadata_present == true,
        // matching version, identical applied LogId (term, leader node_id, index), and tracked plan.
        assert!(ClusterRuntime::compute_plan_snapshot_consistent(
            Some(1),
            121,
            Some(&log_1_40),
            Some(1),
            true,
            Some(121),
            Some(&log_1_40),
            false,
        ));

        // Negative #1: missing plan metadata (e.g. legacy cf351b4f STATUS peer).
        assert!(!ClusterRuntime::compute_plan_snapshot_consistent(
            Some(1),
            121,
            Some(&log_1_40),
            Some(1),
            false,
            Some(121),
            Some(&log_1_40),
            false,
        ));

        // Negative #2: empty routing / catalog_version == 0 (including double-0).
        assert!(!ClusterRuntime::compute_plan_snapshot_consistent(
            Some(1),
            0,
            Some(&log_1_40),
            Some(1),
            true,
            Some(0),
            Some(&log_1_40),
            false,
        ));
        assert!(!ClusterRuntime::compute_plan_snapshot_consistent(
            Some(1),
            0,
            None,
            Some(1),
            true,
            Some(0),
            None,
            false,
        ));

        // Negative #3: same catalog_version > 0 but mismatched or missing applied_log_id.
        assert!(!ClusterRuntime::compute_plan_snapshot_consistent(
            Some(1),
            121,
            Some(&log_1_40),
            Some(1),
            true,
            Some(121),
            Some(&log_1_41),
            false,
        ));
        assert!(!ClusterRuntime::compute_plan_snapshot_consistent(
            Some(1),
            121,
            Some(&log_1_40),
            Some(1),
            true,
            Some(121),
            Some(&log_2_40),
            false,
        ));
        assert!(!ClusterRuntime::compute_plan_snapshot_consistent(
            Some(1),
            121,
            Some(&log_1_40),
            Some(1),
            true,
            Some(121),
            Some(&log_1_40_node2),
            false,
        ));
        assert!(!ClusterRuntime::compute_plan_snapshot_consistent(
            Some(1),
            121,
            None,
            Some(1),
            true,
            Some(121),
            Some(&log_1_40),
            false,
        ));
        assert!(!ClusterRuntime::compute_plan_snapshot_consistent(
            Some(1),
            121,
            Some(&log_1_40),
            Some(1),
            true,
            Some(121),
            None,
            false,
        ));
        assert!(!ClusterRuntime::compute_plan_snapshot_consistent(
            Some(1),
            121,
            Some(&log_1_40),
            Some(1),
            true,
            Some(125),
            Some(&log_1_40),
            false,
        ));

        // Negative #4: cross-source mixing (routing from node A, plan from node B) or missing
        // routing source must NEVER report consistent, even with matching version and LogId.
        assert!(!ClusterRuntime::compute_plan_snapshot_consistent(
            Some(1),
            121,
            Some(&log_1_40),
            Some(2),
            true,
            Some(121),
            Some(&log_1_40),
            false,
        ));
        assert!(!ClusterRuntime::compute_plan_snapshot_consistent(
            None,
            121,
            Some(&log_1_40),
            Some(1),
            true,
            Some(121),
            Some(&log_1_40),
            false,
        ));

        // Negative #5: active expansion with `legacy_untracked == true` or null `plan_id`
        // must fail plan_snapshot_consistent.
        assert!(ClusterRuntime::active_expansion_is_legacy_untracked(
            &json!({
                "plan_id": null,
                "legacy_untracked": true,
                "kind": "rebalance",
                "node": 3
            })
        ));
        assert!(ClusterRuntime::active_expansion_is_legacy_untracked(
            &json!({
                "legacy_untracked": false,
                "kind": "rebalance",
                "node": 3
            })
        ));
        assert!(!ClusterRuntime::active_expansion_is_legacy_untracked(
            &json!(null)
        ));
        assert!(!ClusterRuntime::active_expansion_is_legacy_untracked(
            &json!({
                "plan_id": 112,
                "legacy_untracked": false,
                "kind": "rebalance",
                "node": 3
            })
        ));
        assert!(!ClusterRuntime::compute_plan_snapshot_consistent(
            Some(1),
            121,
            Some(&log_1_40),
            Some(1),
            true,
            Some(121),
            Some(&log_1_40),
            true,
        ));

        // Negative #6: step-down interleaving where node 1 returned atomic routing and then
        // reported `leader: null` in term 2 while peer 2 still holds stale term 1 `leader: 1`.
        // `select_plan_status_source` must stay locked to node 1's atomic STATUS response rather
        // than re-ranking to peer 2 and splicing node 1's routing with peer 2's plan fields.
        let mut stepdown_peers = BTreeMap::new();
        let node1_atomic = json!({
            "raft": {
                "leader": null,
                "term": 2,
                "catalog_version": 121,
                "plan_metadata_present": true,
                "plan_catalog_version": 121,
                "plan_applied_log_id": log_1_40,
                "last_plan_id": 112,
                "expansion": null,
            }
        });
        stepdown_peers.insert(1, Some(node1_atomic.clone()));
        stepdown_peers.insert(
            2,
            Some(json!({
                "raft": {
                    "leader": 1,
                    "term": 1,
                    "catalog_version": 121,
                    "plan_metadata_present": true,
                    "plan_catalog_version": 121,
                    "plan_applied_log_id": log_1_40,
                    "last_plan_id": 94,
                    "expansion": null,
                }
            })),
        );
        // Without atomic lock, best_raft_status_peer skips leaderless node 1 and picks node 2.
        let (fallback_peer, _, _, _) =
            ClusterRuntime::best_raft_status_peer(&stepdown_peers).expect("fallback peer");
        assert_eq!(fallback_peer, 2);
        // With atomic lock, select_plan_status_source stays strictly pinned to node 1's response.
        let (locked_peer, locked_leader, locked_raft) =
            ClusterRuntime::select_plan_status_source(&stepdown_peers, Some((1, &node1_atomic)))
                .expect("atomic source pinned");
        assert_eq!(locked_peer, 1);
        assert_eq!(locked_leader, None);
        assert_eq!(locked_raft["last_plan_id"], json!(112));

        let mut peers = BTreeMap::new();
        peers.insert(
            2,
            Some(json!({
                "raft": {
                    "leader": 1,
                    "term": 3,
                    "catalog_version": 125,
                    "last_plan_id": 112,
                    "expansion": null,
                }
            })),
        );
        peers.insert(
            1,
            Some(json!({
                "raft": {
                    "leader": 1,
                    "term": 3,
                    "catalog_version": 121,
                    "last_plan_id": 112,
                    "expansion": {"plan_id": 112, "kind": "rebalance", "node": 3},
                }
            })),
        );
        let (best_peer, leader, ver, best_raft) =
            ClusterRuntime::best_raft_status_peer(&peers).expect("best peer selected");
        assert_eq!(best_peer, 1, "leader must take precedence in same term");
        assert_eq!(leader, 1);
        assert_eq!(ver, 121);
        assert_eq!(best_raft["expansion"]["plan_id"], json!(112));
    }
}
