// SPDX-License-Identifier: Apache-2.0

use super::*;
use crate::peer_rpc::{self, PeerRpc};
use hourwing_encoding::varint::Reader;
use hourwing_tablet_contract::SeriesId;
use hourwing_tablet_store::codec::{
    decode_sample_value, decode_timed_exemplar, decode_timed_sample, encode_compact_float_samples,
    encode_sample_value, encode_timed_exemplar, encode_timed_sample,
};
use hourwing_tablet_store::store_pool::InspectionRead;
use hourwing_tablet_store::{
    store_pool::SelectedReadView, DiskCommittedReadView, OnlineMaintenance, ReplicateSamples,
};
use std::fmt::Write as _;

pub(crate) mod backup;
pub(crate) mod cardinality;
mod fanout;
#[cfg(test)]
mod governance_compat;
mod move_evidence;
mod partial_rate;
#[cfg(test)]
mod q5_phase1b_tests;
#[cfg(test)]
mod q5_phase2_readbatch_tests;
pub(crate) mod repair;
pub(crate) mod scheduler;
mod wire;
pub(crate) mod write;
pub(crate) use fanout::FanoutPool;
pub(super) use partial_rate::{ProductPartialOutcome, RateReplies};
pub(crate) use scheduler::StorageScheduler;
pub(crate) use write::{BackupFreezeOwner, PrimaryWrites};

pub(crate) type NodeAdminHandler = Arc<
    dyn Fn(
            crate::control_plane::socket::NodeAdminRequest,
        ) -> Result<serde_json::Value, crate::types::ControlPlaneError>
        + Send
        + Sync,
>;

pub(crate) type BackupBeginBarrierFn = Box<
    dyn Fn(&str, Duration) -> Result<(u64, crate::control_plane::CpLogId), ControlPlaneError>
        + Send
        + Sync,
>;

pub(super) type PeerRoutingSnapshot = (
    Arc<RoutingTableSnapshot>,
    Option<crate::control_plane::CpLogId>,
);
pub(crate) type BackupVerifyBarrierFn = Box<
    dyn Fn(
            &str,
            u64,
            crate::control_plane::CpLogId,
        ) -> Result<crate::control_plane::CpLogId, ControlPlaneError>
        + Send
        + Sync,
>;
pub(crate) type BackupLocalInspectionFn = Box<
    dyn Fn(
            &str,
            u16,
            &BTreeMap<u64, String>,
        ) -> Result<crate::control_plane::BackupRaftInspection, String>
        + Send
        + Sync,
>;

/// Restricted control-plane callbacks exposed to `ProductRuntime` for online backup V2 barrier
/// coordination, single-lock cut-point `K` inspection, and durable image export (§2.3).
pub(crate) struct BackupControlCallbacks {
    pub begin_barrier: BackupBeginBarrierFn,
    pub verify_barrier: BackupVerifyBarrierFn,
    pub release_barrier: Box<dyn Fn(&str) -> bool + Send + Sync>,
    pub wait_applied_log:
        Box<dyn Fn(crate::control_plane::CpLogId, Instant) -> Result<(), String> + Send + Sync>,
    pub local_inspection: BackupLocalInspectionFn,
    pub durable_raft_image: Box<dyn Fn() -> Result<Vec<u8>, String> + Send + Sync>,
    pub current_leader: Box<dyn Fn() -> Option<u64> + Send + Sync>,
}

#[derive(Default)]
struct MaintenanceGateState {
    in_step: bool,
    paused_owner: Option<(String, Instant)>,
}

/// Coordinates `product_maintenance_step` with online backup freezes (§2.3): pauses new
/// maintenance/retention publications during a freeze and drains any in-flight step before
/// returning from `pause_and_drain`.
#[derive(Default)]
pub(crate) struct BackupMaintenanceGate {
    state: Mutex<MaintenanceGateState>,
    wake: parking_lot::Condvar,
}

pub(crate) struct MaintenanceStepGuard<'a> {
    gate: &'a BackupMaintenanceGate,
}

impl Drop for MaintenanceStepGuard<'_> {
    fn drop(&mut self) {
        let mut st = self.gate.state.lock();
        st.in_step = false;
        self.gate.wake.notify_all();
    }
}

impl BackupMaintenanceGate {
    fn expire_if_needed(st: &mut MaintenanceGateState, now: Instant) {
        if st.paused_owner.as_ref().is_some_and(|(_, d)| now >= *d) {
            st.paused_owner = None;
        }
    }

    pub(crate) fn try_enter_step(&self) -> Option<MaintenanceStepGuard<'_>> {
        let mut st = self.state.lock();
        Self::expire_if_needed(&mut st, Instant::now());
        if st.paused_owner.is_some() || st.in_step {
            return None;
        }
        st.in_step = true;
        Some(MaintenanceStepGuard { gate: self })
    }

    pub(crate) fn pause_and_drain(&self, owner: &str, deadline: Instant) -> Result<(), String> {
        if owner.is_empty() {
            return Err("maintenance pause owner must be non-empty".into());
        }
        let mut st = self.state.lock();
        let now = Instant::now();
        Self::expire_if_needed(&mut st, now);
        if now >= deadline {
            return Err("maintenance pause deadline already elapsed".into());
        }
        if let Some((active, _)) = &st.paused_owner {
            if active != owner {
                return Err(format!(
                    "maintenance already paused by another backup owner ({active})"
                ));
            }
        } else {
            st.paused_owner = Some((owner.to_owned(), deadline));
        }
        while st.in_step {
            let now = Instant::now();
            if now >= deadline {
                if st.paused_owner.as_ref().is_some_and(|(o, _)| o == owner) {
                    st.paused_owner = None;
                }
                return Err(
                    "timed out waiting for in-flight maintenance step to exit before backup freeze"
                        .into(),
                );
            }
            let _ = self.wake.wait_until(&mut st, deadline);
        }
        let final_now = Instant::now();
        Self::expire_if_needed(&mut st, final_now);
        if st.paused_owner.as_ref().is_none_or(|(o, _)| o != owner) || final_now >= deadline {
            return Err("maintenance pause expired before draining completed".into());
        }
        Ok(())
    }

    pub(crate) fn resume(&self, owner: &str) -> bool {
        let mut st = self.state.lock();
        if st.paused_owner.as_ref().is_some_and(|(o, _)| o == owner) {
            st.paused_owner = None;
            true
        } else {
            false
        }
    }
}

pub(crate) struct ProductRuntime {
    pub cluster_name: String,
    pub rpc: PeerRpc,
    pub generation: String,
    pub writes: PrimaryWrites,
    pub fanout: FanoutPool,
    pub scheduler: Arc<StorageScheduler>,
    pub cardinality: RwLock<cardinality::PrimaryCardinality>,
    /// Dedicated lock for v2 RPC 34 paginated snapshot cache — decoupled from `cardinality`
    /// so continuation fetches, inserts, and evictions never block primary write locks.
    pub governance_snapshot_cache: Mutex<cardinality::governance::GovernanceSnapshotCache>,
    /// Dedicated lock for off-lock local 429 exact attribution cache (`D3–D5`) keyed by
    /// `Local429CacheKey(scope, global_epoch, scope_version, minute)` — decoupled from `cardinality`.
    pub local_429_cache: Mutex<cardinality::governance::Local429AttrCache>,
    /// Bounded single-flight off-lock executor for uncached 429 explanations (`D5`), isolating
    /// explanation work from `wal_gate`, replication, and same-group successful write replies.
    pub quota_explain: Arc<write::QuotaExplainExecutor>,
    pub maintenance: Mutex<MaintenanceStatus>,
    pub maintenance_backlog: MaintenanceBacklog,
    pub maintenance_gate: BackupMaintenanceGate,
    pub repair: repair::RepairStats,
    /// Serializes per-node online backup directory creation, finalization, and cleanup.
    pub backup_op_lock: Mutex<()>,
    /// Per-node and coordinator V2 online backup session & async Finalize state.
    pub backup_v2: Mutex<backup::BackupV2RuntimeState>,
    pub backup_control: Option<Arc<BackupControlCallbacks>>,
    pub local_disk: Option<Arc<crate::control_plane::disk_watermarks::LocalDiskState>>,
    pub local_draining: Option<Arc<dyn Fn() -> bool + Send + Sync>>,
    pub node_admin: Option<NodeAdminHandler>,
    pub raft_status: Option<Arc<dyn Fn() -> serde_json::Value + Send + Sync>>,
    // Every blocking disk user retains the process lock through its runtime Arc (`None` for stateless gateway).
    pub _dir_lock: Option<Arc<hourwing_faultfs::LockGuard>>,
}

#[derive(Deserialize)]
#[serde(untagged)]
enum PrimaryReply {
    Accepted(Vec<TicketLease>),
    Quota {
        #[serde(alias = "partial_quota")]
        quota: String,
        rejected: WriteCounts,
        #[serde(default)]
        leases: Vec<TicketLease>,
    },
}

// An old coordinator silently ignores extra fields in a quota reply.
// Reserve its original shape for full rejections. An old reader must
// reject partial success rather than acknowledge unverified leases.
impl Serialize for PrimaryReply {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        use serde::ser::SerializeMap;
        match self {
            Self::Accepted(leases) => leases.serialize(serializer),
            Self::Quota {
                quota,
                rejected,
                leases,
            } => {
                let partial = !leases.is_empty();
                let mut map = serializer.serialize_map(Some(2 + usize::from(partial)))?;
                map.serialize_entry(if partial { "partial_quota" } else { "quota" }, quota)?;
                map.serialize_entry("rejected", rejected)?;
                if partial {
                    map.serialize_entry("leases", leases)?;
                }
                map.end()
            }
        }
    }
}

pub(super) type ProductWriteResult =
    Result<(Vec<PinnedReadTicket>, Option<ClusterHttpError>), ClusterHttpError>;

impl PrimaryReply {
    // Each primary preserves request order, omitting only rejected tablets.
    // An old peer without leases can therefore only report a full rejection.
    fn check_receipts(&self, subs: &[RoutedTabletWrite]) -> Result<(), ClusterHttpError> {
        let invalid = || ClusterHttpError::unavailable("invalid primary write receipts");
        let (leases, rejected) = match self {
            Self::Accepted(leases) => (leases, WriteCounts::default()),
            Self::Quota {
                rejected, leases, ..
            } => {
                if rejected.floats == 0 && rejected.histograms == 0 && rejected.exemplars == 0 {
                    return Err(invalid());
                }
                (leases, *rejected)
            }
        };
        let mut accepted = leases.iter().peekable();
        let mut missing = WriteCounts::default();
        for sub in subs {
            let receipt = accepted.next_if(|lease| {
                let ticket = &lease.ticket;
                ticket.group == sub.scope_group
                    && ticket.ticket.tablet_id == sub.tablet_id
                    && ticket.ticket.watermark.epoch == sub.epoch
            });
            if receipt.is_some() {
                continue;
            }
            if matches!(self, Self::Accepted(_)) {
                return Err(invalid());
            }
            for sample in sub.series.iter().flat_map(|s| s.samples.iter()) {
                if matches!(sample.value, SampleValue::Histogram(_)) {
                    missing.histograms += 1;
                } else {
                    missing.floats += 1;
                }
            }
            missing.exemplars += sub.exemplars.len();
        }
        if accepted.next().is_some()
            || missing.floats != rejected.floats
            || missing.histograms != rejected.histograms
            || missing.exemplars != rejected.exemplars
        {
            return Err(invalid());
        }
        Ok(())
    }

    fn at_coordinator(
        self,
        primary: NodeId,
        sent: Instant,
    ) -> (Vec<PinnedReadTicket>, Option<ClusterHttpError>) {
        let (leases, error) = match self {
            Self::Accepted(leases) => (leases, None),
            Self::Quota {
                quota,
                rejected,
                leases,
            } => {
                let mut error = ClusterHttpError::new(429, "unavailable", quota, true);
                error.rejected = rejected;
                (leases, Some(error))
            }
        };
        let tickets = leases
            .into_iter()
            .map(|lease| lease.at_coordinator(primary, sent))
            .collect();
        (tickets, error)
    }
}

#[derive(Default)]
pub(crate) struct MaintenanceBacklog {
    staging_rows: AtomicU64,
    staging_weight: AtomicU64,
    last_checkpoint_rows: AtomicU64,
    missed_visit: AtomicBool,
    closed_wals: AtomicU64,
    active_series: AtomicU64,
}

impl MaintenanceBacklog {
    fn needs_drain(&self, target: usize) -> bool {
        self.closed_wals.load(Ordering::Relaxed) >= 24
            || self.staging_weight.load(Ordering::Relaxed) >= (target / 16) as u64
    }

    fn yield_budget(&self, target: usize) -> Duration {
        // WAL reclamation and staging drainage take priority on a busy
        // node. Never let an unbounded stream of writers starve a cut.
        if self.needs_drain(target) {
            Duration::ZERO
        } else {
            Duration::from_millis(240)
        }
    }

    fn record_checkpoint(&self, busy: bool, rows: usize) {
        self.missed_visit.store(busy, Ordering::Relaxed);
        self.last_checkpoint_rows
            .store(rows as u64, Ordering::Relaxed);
    }

    #[cfg(test)]
    fn delay(&self, target: usize, elapsed: Duration) -> Duration {
        self.delay_for(target, elapsed, false)
    }

    /// A pass can take a significant fraction of the normal one-second
    /// interval. Under staging pressure, count that work towards the next
    /// interval, but always yield time for foreground WAL and replica work.
    /// When foreground bulk writes are active and urgent draining is not needed,
    /// pace maintenance at `>= 1000 ms` instead of tight `250 ms` retries.
    fn delay_for(&self, target: usize, elapsed: Duration, foreground_busy: bool) -> Duration {
        let missed = self.missed_visit.swap(false, Ordering::Relaxed);
        if foreground_busy && !self.needs_drain(target) {
            return Duration::from_millis(1000);
        }
        // A failed try-lock made no progress and may have missed the
        // backlog sample as well. Retry after one full rest interval.
        // Consume the hint so a later planned deferral cannot renew it.
        if missed {
            return Duration::from_millis(250);
        }
        let segments = self.closed_wals.load(Ordering::Relaxed);
        let bytes = self.staging_weight.load(Ordering::Relaxed);
        // The post-cut backlog can be nearly empty even when each new
        // batch is large. Count the last bounded cut as a scheduling hint.
        // Never use it for admission, WAL reclamation or replica decisions.
        let busy = self.last_checkpoint_rows.load(Ordering::Relaxed)
            >= (target / 8192).clamp(32_768, 262_144) as u64;
        let interval = Duration::from_millis(if busy { 750 } else { 1000 });
        if busy || segments >= 24 || bytes >= (target / 32) as u64 {
            interval
                .saturating_sub(elapsed)
                .max(Duration::from_millis(250))
        } else {
            interval
        }
    }

    /// The estimate only affects scheduling. Keep the independent row limits
    /// for expansion deferral and checkpoint size.
    fn update(&self, (staging_rows, closed_wals): (u64, u64), compact: u64) {
        let compact = compact.min(staging_rows);
        // A compact batch shares one header over at least 64 samples.
        // Include an extra word per row for chunk overhead and partial cuts.
        let weight = compact
            .saturating_mul((size_of::<(SeriesId, f64)>() + size_of::<usize>()) as u64)
            .saturating_add(
                (staging_rows - compact).saturating_mul(size_of::<(ScopeId, TimedSample)>() as u64),
            );
        self.staging_weight.store(weight, Ordering::Relaxed);
        self.staging_rows.store(staging_rows, Ordering::Relaxed);
        self.closed_wals.store(closed_wals, Ordering::Relaxed);
    }

    pub(crate) fn update_active_series(&self, count: u64) {
        self.active_series.store(count, Ordering::Relaxed);
    }

    pub(crate) fn active_series(&self) -> u64 {
        self.active_series.load(Ordering::Relaxed)
    }

    pub(crate) fn snapshot(&self) -> (u64, u64) {
        (
            self.staging_rows.load(Ordering::Relaxed),
            self.closed_wals.load(Ordering::Relaxed),
        )
    }
}

#[derive(Clone, Copy, Default, Serialize)]
pub(crate) struct MaintenanceStatus {
    pub(crate) steps: u64,
    pub(crate) busy_steps: u64,
    expansion_deferrals: u64,
    #[serde(skip)]
    deferred_since: Option<Instant>,
    bulk_deferrals: u64,
    #[serde(skip)]
    last_hot_flushes: Option<u64>,
    #[serde(skip)]
    skipped_bulk_pass: bool,
    pub(crate) checkpoint_parts: u64,
    pub(crate) checkpoint_rows: u64,
    pub(crate) compactions: u64,
    pub(crate) l0_splits: u64,
    pub(crate) l1_merges: u64,
    pub(crate) expired_parts: u64,
    pub(crate) wal_segments_unlinked: u64,
    pub(crate) manifest_publications: u64,
    pub(crate) max_tablets_examined: usize,
    pub(crate) max_tablet_probes: usize,
    pub(crate) max_checkpoint_rows_per_step: usize,
    pub(crate) max_pool_lock_us: u128,
    pub(crate) max_manifest_us: u128,
    pub(crate) max_step_us: u128,
    pub(crate) failed: bool,
}

impl MaintenanceStatus {
    /// Combine at most two visits' worth of small, compact checkpoints
    /// during sustained shared-disk writes. A cold group, role change,
    /// unavailable sample or skipped visit breaks the streak.
    fn defer_bulk_checkpoint(
        &mut self,
        hot_flushes: Option<u64>,
        backlog: &MaintenanceBacklog,
        target: usize,
    ) -> bool {
        let prior = std::mem::replace(&mut self.last_hot_flushes, hot_flushes);
        let Some((current, previous)) = hot_flushes.zip(prior) else {
            return false;
        };
        let (rows, segments) = backlog.snapshot();
        if self.skipped_bulk_pass
            || current.saturating_sub(previous) < 8
            || rows == 0
            || segments >= 8
            || backlog.staging_weight.load(Ordering::Relaxed)
                >= (target / 64).min(16 * 1024 * 1024) as u64
        {
            return false;
        }
        self.bulk_deferrals += 1;
        self.skipped_bulk_pass = true;
        true
    }

    fn record_visit(&mut self, busy: bool) {
        self.steps += 1;
        self.busy_steps += u64::from(busy);
        // A busy visit cannot renew either deferral, even if the hint that
        // tablets are moving briefly lapses while we wait for the pool.
        if !busy {
            self.skipped_bulk_pass = false;
            self.deferred_since = None;
        }
    }

    /// Checkpoint publication excludes role changes. Allow a short, bounded delay
    /// for small WAL-backed queues while the new replica is being installed.
    fn defer_checkpoint(
        &mut self,
        moving: bool,
        backlog: &MaintenanceBacklog,
        target: usize,
        now: Instant,
    ) -> bool {
        if !moving {
            return false;
        }
        let since = *self.deferred_since.get_or_insert(now);
        if now.duration_since(since) >= Duration::from_secs(12)
            || backlog.staging_rows.load(Ordering::Relaxed) >= 250_000
            || backlog.needs_drain(target)
        {
            return false;
        }
        self.expansion_deferrals += 1;
        true
    }
}

#[derive(Serialize, Deserialize)]
struct ReplicateWrite {
    group: ScopeGroupId,
    tablet: TabletId,
    epoch: Epoch,
    scope: ScopeId,
    seq: TabletSeq,
    id: SubBatchId,
    digest: [u8; 32],
    definitions: Vec<SeriesDef>,
    #[serde(with = "replicate_sample_rows")]
    rows: ReplicateSamples,
    #[serde(default, with = "exemplar_rows")]
    exemplars: Vec<TimedExemplar>,
}

#[derive(Serialize, Deserialize)]
struct DurableReplica {
    tablet: TabletId,
    epoch: Epoch,
    durable: TabletSeq,
    committed: TabletSeq,
    // A hint for later allocations. The current WAL prefix is always
    // replicated, made durable and checked independently of this flag.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    identity_paused: bool,
}

const READ_TRACE: &str = "hourwing_cluster::read_coverage";
const COVERAGE_UNAVAILABLE: &str = "read committed coverage unavailable";

#[derive(Serialize, Deserialize)]
pub(crate) struct ReadRequest {
    group: ScopeGroupId,
    tablet: TabletId,
    minimum: ReadWatermark,
    scopes: Vec<ScopeId>,
    range: TimeRange,
    #[serde(default)]
    selection: ReadSelection,
    #[serde(default)]
    binary_reply: bool,
}

impl ReadRequest {
    pub(crate) fn primary_scope(&self) -> ScopeId {
        self.scopes.first().copied().unwrap_or(ScopeId::DEFAULT)
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub(crate) struct ReadBatchTarget {
    group: ScopeGroupId,
    tablet: TabletId,
    minimum: ReadWatermark,
}

#[derive(Clone, Serialize, Deserialize)]
pub(crate) struct ReadBatchRequest {
    targets: Vec<ReadBatchTarget>,
    scopes: Vec<ScopeId>,
    range: TimeRange,
    #[serde(default)]
    selection: ReadSelection,
    #[serde(default)]
    binary_reply: bool,
}

impl ReadBatchRequest {
    pub(crate) fn primary_scope(&self) -> ScopeId {
        self.scopes.first().copied().unwrap_or(ScopeId::DEFAULT)
    }

    #[cfg(test)]
    pub(crate) fn target_minimums(&self) -> Vec<(TabletId, ReadWatermark)> {
        self.targets
            .iter()
            .map(|target| (target.tablet, target.minimum))
            .collect()
    }
}

#[cfg(test)]
static TEST_READ_BATCH_SOFT_CAP: Mutex<BTreeMap<usize, usize>> =
    parking_lot::const_mutex(BTreeMap::new());

#[cfg(test)]
pub(super) struct ReadBatchSoftCapGuard(usize);

#[cfg(test)]
impl Drop for ReadBatchSoftCapGuard {
    fn drop(&mut self) {
        TEST_READ_BATCH_SOFT_CAP.lock().remove(&self.0);
    }
}

enum PrimaryDiskRead {
    Inspection(ScopeId, InspectionRead<RealFs>),
    FullDirectory(DiskCommittedReadView<RealFs>),
    Selected(ScopeId, SelectedReadView<RealFs>),
}

#[derive(Clone, Serialize, Deserialize)]
pub(super) struct ProductReadTicket {
    generation: String,
    group: ScopeGroupId,
    ticket: ReadExecutionTicket,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    rate_scope: Option<(ScopeId, TimeRange)>,
}

#[derive(Serialize, Deserialize)]
struct ReadReply {
    lease: TicketLease,
    views: Vec<PeerView>,
    #[serde(default)]
    has_label_aliases: bool,
}

#[derive(Serialize, Deserialize)]
pub(super) struct TicketLease {
    pub(super) ticket: ProductReadTicket,
    remaining_ns: u64,
    #[serde(default)]
    queued_ns: u64,
}

impl TicketLease {
    pub(super) fn at_coordinator(self, primary: NodeId, sent: Instant) -> PinnedReadTicket {
        // Time spent queued and executing at the primary already elapsed before
        // its ticket remaining_ns was measured. Both durations use the primary's clock.
        let remaining = self
            .remaining_ns
            .min(LeaseTimingConfig::default().effective_local_lease_ns());
        let queued = self
            .queued_ns
            .min(peer_rpc::PRIMARY_REPLY_WAIT.as_nanos() as u64);
        PinnedReadTicket::Product(
            primary,
            self.ticket,
            sent + Duration::from_nanos(queued.saturating_add(remaining) * 98 / 100),
        )
    }
}

#[derive(Serialize, Deserialize)]
pub(super) struct PeerView {
    scope: ScopeId,
    watermark: ReadWatermark,
    series: Vec<PeerSeries>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) stats: Option<InspectionStats>,
    // Moves through fanout, ordering and every Arc pin with the view.
    #[serde(skip)]
    _retained: Option<QueryReservation>,
}

impl PeerView {
    pub(super) fn labels(&self) -> impl Iterator<Item = &[CanonicalLabel]> {
        self.series
            .iter()
            .map(|series| series.definition.canonical_labels.as_slice())
    }

    fn pin(self, planned: &PlannedTabletRead, pinned_rows: bool) -> PinnedTabletView {
        let view = Arc::new(self);
        PinnedTabletView {
            planned: planned.clone(),
            pinned_rows,
            scope_id: view.scope,
            peer: Some(Arc::clone(&view)),
            view,
        }
    }

    fn inspect<F: hourwing_faultfs::Fs>(
        memory: &Arc<QueryMemory>,
        scope: ScopeId,
        watermark: ReadWatermark,
        pin: InspectionRead<F>,
        mut admit: impl FnMut(usize) -> Result<(), ClusterHttpError>,
    ) -> Result<Self, ClusterHttpError> {
        let mut held = memory.reservation();
        let mut stats = InspectionStats::empty();
        let mut series = Vec::new();
        pin.try_visit_definitions::<ClusterHttpError>(|count, bytes, decode| {
            admit(bytes)?;
            held.add(count * size_of::<CanonicalLabel>() + bytes)?;
            reserve_one(&mut series, &mut held)?;
            series.push(PeerSeries {
                definition: decode(),
                rows: Vec::new(),
            });
            Ok(())
        })?;
        if pin.includes_time_bounds() {
            // No time scan before admission. A visible physical ID counts once
            // across all parts and staging, even if another ID has its labels.
            let mut scratch = held.temporary();
            let bytes = series.len().div_ceil(8);
            scratch.add(bytes)?;
            let mut seen = vec![0u8; bytes];
            pin.visit_time_bounds(|id, range| {
                let Ok(i) = series.binary_search_by_key(&id, |s| s.definition.series_id) else {
                    return;
                };
                let mask = 1 << (i % 8);
                if seen[i / 8] & mask == 0 {
                    stats.chunk_count += 1;
                    seen[i / 8] |= mask;
                }
                stats.min_time = stats.min_time.min(range.min_ts);
                stats.max_time = stats.max_time.max(range.max_ts);
            })
            .map_err(|e| ClusterHttpError::unavailable(e.to_string()))?;
        }
        Ok(Self {
            scope,
            watermark,
            series,
            stats: Some(stats),
            _retained: Some(held),
        })
    }
}

pub(super) fn pin_local_view(
    memory: &Arc<QueryMemory>,
    pool: &PersistentTabletPool<RealFs, SystemMonoClock>,
    planned: &PlannedTabletRead,
    scope_id: ScopeId,
    watermark: ReadWatermark,
    selection: &ReadSelection,
) -> Result<PinnedTabletView, ClusterHttpError> {
    let pinned = if matches!(
        selection,
        ReadSelection::Definitions | ReadSelection::TimeBounds
    ) {
        let window =
            matches!(selection, ReadSelection::TimeBounds).then_some(planned.effective_time_range);
        let pin = pool
            .open_inspection_read(planned.tablet_id, scope_id, watermark, window)
            .map_err(|e| ClusterHttpError::unavailable(e.to_string()))?;
        let view = PeerView::inspect(memory, scope_id, watermark, pin, |_| Ok(()))?;
        view.pin(planned, false)
    } else {
        let view = pool
            .open_read_view(planned.tablet_id, scope_id, watermark)
            .map_err(|e| ClusterHttpError::unavailable(e.to_string()))?;
        PinnedTabletView {
            planned: planned.clone(),
            pinned_rows: false,
            scope_id,
            peer: None,
            view: Arc::new(view),
        }
    };
    Ok(pinned)
}

#[derive(Serialize, Deserialize)]
struct PeerSeries {
    definition: SeriesDef,
    #[serde(with = "sample_rows")]
    rows: Vec<TimedSample>,
}

impl CommittedReadView for PeerView {
    fn watermark(&self) -> ReadWatermark {
        self.watermark
    }

    fn scope_id(&self) -> ScopeId {
        self.scope
    }

    fn visible_series(&self) -> Vec<SeriesDef> {
        self.series.iter().map(|s| s.definition.clone()).collect()
    }

    fn query_series_samples(
        &self,
        id: SeriesId,
        range: TimeRange,
    ) -> hourwing_tablet_contract::Result<Vec<TimedSample>> {
        let Ok(index) = self
            .series
            .binary_search_by_key(&id, |s| s.definition.series_id)
        else {
            return Ok(Vec::new());
        };
        Ok(self.series[index]
            .rows
            .iter()
            .filter(|s| (range.min_ts..=range.max_ts).contains(&s.timestamp_ms))
            .cloned()
            .collect())
    }
}

pub(crate) mod sample_value {
    use super::*;

    pub fn serialize<S: serde::Serializer>(
        value: &SampleValue,
        serializer: S,
    ) -> Result<S::Ok, S::Error> {
        let mut bytes = Vec::new();
        encode_sample_value(&mut bytes, value);
        serializer.serialize_bytes(&bytes)
    }

    pub fn deserialize<'de, D: serde::Deserializer<'de>>(
        deserializer: D,
    ) -> Result<SampleValue, D::Error> {
        let bytes = Vec::<u8>::deserialize(deserializer)?;
        let mut reader = Reader::new(&bytes);
        let value = decode_sample_value(&mut reader).map_err(serde::de::Error::custom)?;
        if reader.remaining() != 0 {
            return Err(serde::de::Error::custom("trailing sample bytes"));
        }
        Ok(value)
    }
}

mod replicate_sample_rows {
    use super::*;

    pub(super) fn serialize<S: serde::Serializer>(
        rows: &ReplicateSamples,
        serializer: S,
    ) -> Result<S::Ok, S::Error> {
        let mut bytes = Vec::new();
        match rows {
            ReplicateSamples::Full(samples) => {
                for sample in samples {
                    encode_timed_sample(&mut bytes, sample);
                }
            }
            ReplicateSamples::CompactFloats(compact) => {
                if let Some((ts, start_ts, origin, pairs)) = compact.parts() {
                    encode_compact_float_samples(&mut bytes, ts, start_ts, origin, pairs);
                } else {
                    for sample in compact.to_timed_samples() {
                        encode_timed_sample(&mut bytes, &sample);
                    }
                }
            }
            ReplicateSamples::CompactFloatVec {
                timestamp_ms,
                start_timestamp_ms,
                origin,
                rows,
            } => {
                encode_compact_float_samples(
                    &mut bytes,
                    *timestamp_ms,
                    *start_timestamp_ms,
                    *origin,
                    rows,
                );
            }
        }
        serializer.serialize_bytes(&bytes)
    }

    pub(super) fn deserialize<'de, D: serde::Deserializer<'de>>(
        deserializer: D,
    ) -> Result<ReplicateSamples, D::Error> {
        sample_rows::deserialize(deserializer).map(ReplicateSamples::Full)
    }
}

mod sample_rows {
    use super::*;

    pub(super) fn serialize<S: serde::Serializer>(
        rows: &[TimedSample],
        serializer: S,
    ) -> Result<S::Ok, S::Error> {
        let mut bytes = Vec::new();
        for sample in rows {
            encode_timed_sample(&mut bytes, sample);
        }
        serializer.serialize_bytes(&bytes)
    }

    pub(super) fn deserialize<'de, D: serde::Deserializer<'de>>(
        deserializer: D,
    ) -> Result<Vec<TimedSample>, D::Error> {
        let bytes = Vec::<u8>::deserialize(deserializer)?;
        let mut reader = Reader::new(&bytes);
        let mut rows = Vec::new();
        while reader.remaining() != 0 {
            rows.push(decode_timed_sample(&mut reader).map_err(serde::de::Error::custom)?);
        }
        Ok(rows)
    }
}

mod exemplar_rows {
    use super::*;

    pub(super) fn serialize<S: serde::Serializer>(
        rows: &[TimedExemplar],
        serializer: S,
    ) -> Result<S::Ok, S::Error> {
        let mut bytes = Vec::new();
        for ex in rows {
            encode_timed_exemplar(&mut bytes, ex);
        }
        serializer.serialize_bytes(&bytes)
    }

    pub(super) fn deserialize<'de, D: serde::Deserializer<'de>>(
        deserializer: D,
    ) -> Result<Vec<TimedExemplar>, D::Error> {
        let bytes = Vec::<u8>::deserialize(deserializer)?;
        let mut reader = Reader::new(&bytes);
        let mut rows = Vec::new();
        while reader.remaining() != 0 {
            rows.push(decode_timed_exemplar(&mut reader).map_err(serde::de::Error::custom)?);
        }
        Ok(rows)
    }
}

impl ClusterRuntime {
    pub(crate) fn open_product(
        config: ClusterRuntimeConfig,
        node_role: NodeRole,
        control_plane: Arc<dyn ControlPlaneService>,
        clock: Arc<SystemMonoClock>,
        mut product: ProductRuntime,
        specs: &[InitialTabletSpec],
        enrolled: bool,
    ) -> Result<Arc<Self>, String> {
        if !node_role.has_storage() {
            return Err("open_product requires a storage-capable role (all or storage)".into());
        }
        config.validate()?;
        let node_id = NodeId(product.rpc.id);
        let dir = config.cluster_dir.join(format!("node-{}", node_id.0));
        if enrolled && !dir.join(hourwing_tablet_store::MANIFEST_FILENAME).is_file() {
            return Err(format!("missing tablet manifest in {}", dir.display()));
        }
        std::fs::create_dir_all(&dir).map_err(|e| e.to_string())?;
        let mut pool = PersistentTabletPool::open_product(
            RealFs::default(),
            &dir,
            clock.clone(),
            config.pool_config,
        )
        .map_err(|e| format!("open {}: {e}", dir.display()))?;
        pool.enable_catalog_v2();
        for spec in specs {
            let role = if spec.primary == node_id {
                TabletRole::Primary
            } else if spec.secondary == Some(node_id) {
                TabletRole::Secondary
            } else {
                continue;
            };
            match pool.tablet_fence_state(spec.tablet_id) {
                Ok(fence)
                    if fence.role == role
                        && fence.installed_epoch == spec.epoch
                        && fence.fenced_epoch == spec.epoch
                        && fence.slot_range == spec.slot_range => {}
                Ok(fence)
                    if enrolled
                        && fence.installed_epoch >= spec.epoch
                        && fence.fenced_epoch >= fence.installed_epoch
                        && fence.slot_range == spec.slot_range
                        && (fence.installed_epoch > spec.epoch
                            || fence.fenced_epoch > spec.epoch) => {}
                // A copy the cluster no longer needed was reclaimed; the catalog decides whether
                // this node holds the tablet again.
                Err(ContractError::UnknownTablet(_)) if enrolled => {}
                Err(ContractError::UnknownTablet(_)) => {
                    let coverage = CoverageManifest::new_full(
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
                        role,
                        coverage,
                    ))
                    .map_err(|e| e.to_string())?;
                }
                _ => {
                    return Err(format!(
                        "existing disk does not match placement of {:?}",
                        spec.tablet_id
                    ))
                }
            }
        }
        if !enrolled {
            pool.initialize_empty_manifest()
                .map_err(|error| format!("initialize empty tablet store: {error}"))?;
        }
        let initial_snapshot = LocalControlPlane::new(
            &product
                .rpc
                .peers
                .keys()
                .copied()
                .map(NodeId)
                .collect::<Vec<_>>(),
            specs,
            &[],
            LeaseTimingConfig::default(),
        )
        .and_then(|cp| cp.routing_snapshot(clock.now()))
        .map_err(|e| e.to_string())?;
        let persisted = load_persisted_cluster_meta(&config.cluster_dir)?;
        product.cardinality.get_mut().recover(&pool);
        product
            .maintenance_backlog
            .update_active_series(product.cardinality.get_mut().active_series_total());
        product
            .maintenance_backlog
            .update(pool.maintenance_backlog(), pool.compact_staging_rows());
        let fences = pool.fence_snapshot();
        let poisoned = pool.poisoned_handle();
        let node = StorageNode {
            rate_replies: Default::default(),
            pool: RwLock::new(pool),
            fences,
            poisoned,
            leases: RwLock::new(BTreeMap::new()),
            renewal: Mutex::new(()),
            commit_notify: CommitNotify::new(),
            wal_gate: RwLock::new(()),
            exclusive_waiting: AtomicU64::new(0),
        };
        let runtime = Self::assemble(
            config,
            node_role,
            control_plane,
            clock,
            BTreeMap::from([(node_id, Arc::new(node))]),
            persisted,
            initial_snapshot,
            None,
            Some(product),
        );
        runtime
            .product()
            .map_err(|err| err.message)?
            .writes
            .start(&runtime)?;
        Ok(runtime)
    }

    /// Opens a pure stateless `--role=gateway` runtime with zero local disk storage and zero Raft voter state.
    pub(crate) fn open_gateway(
        config: ClusterRuntimeConfig,
        control_plane: Arc<dyn ControlPlaneService>,
        clock: Arc<SystemMonoClock>,
        product: ProductRuntime,
        specs: &[InitialTabletSpec],
    ) -> Result<Arc<Self>, String> {
        config.validate()?;
        let initial_snapshot = LocalControlPlane::new(
            &product
                .rpc
                .peers
                .keys()
                .copied()
                .map(NodeId)
                .collect::<Vec<_>>(),
            specs,
            &[],
            LeaseTimingConfig::default(),
        )
        .and_then(|cp| cp.routing_snapshot(clock.now()))
        .map_err(|e| e.to_string())?;
        Ok(Self::assemble(
            config,
            NodeRole::Gateway,
            control_plane,
            clock,
            BTreeMap::new(),
            PersistedClusterMeta::default(),
            initial_snapshot,
            None,
            Some(product),
        ))
    }

    pub(super) fn product(&self) -> Result<&ProductRuntime, ClusterHttpError> {
        self.product
            .as_ref()
            .ok_or_else(|| ClusterHttpError::internal("product runtime missing"))
    }

    pub(super) fn product_node(&self) -> Result<(NodeId, &StorageNode), ClusterHttpError> {
        let id = NodeId(self.product()?.rpc.id);
        let node = self
            .nodes
            .get(&id)
            .ok_or_else(|| ClusterHttpError::internal("local storage missing"))?;
        Ok((id, node))
    }

    pub(crate) fn product_heartbeat(&self) {
        if let Ok((id, node)) = self.product_node() {
            let _ = self.renew_node_leases(id, node);
        }
    }

    pub(crate) fn product_write_active(&self) -> bool {
        self.product
            .as_ref()
            .is_some_and(|product| product.writes.write_active())
    }

    pub(crate) fn product_query_active(&self) -> bool {
        self.product
            .as_ref()
            .is_some_and(|product| product.writes.query_active())
    }

    pub(crate) fn product_page_pressure(&self) -> bool {
        use hourwing_faultfs::{PageFile, PageKind};
        let other_limit = (self.config.memory.label_bytes() / 4) as u64;
        let alloc_limit = self.config.memory.allocator_hot_bytes() as u64;
        PageFile::touched_bytes_excluding(PageKind::Allocator) > other_limit
            || PageFile::touched_bytes_by_kind(PageKind::Allocator) > alloc_limit
    }

    pub(crate) fn product_has_idle_trim_work(&self) -> bool {
        use hourwing_faultfs::{PageFile, PageKind};
        if self.product_write_active() {
            return false;
        }
        if PageFile::touched_bytes_by_kind(PageKind::Allocator) > 0 {
            return true;
        }
        !self.product_query_active()
            && (PageFile::touched_bytes_by_kind(PageKind::Directory) > 0
                || PageFile::touched_bytes_by_kind(PageKind::Label) > 0)
    }

    pub(crate) fn product_trim_pages(&self, worker: &mut OnlineMaintenance) {
        if let Ok((_, node)) = self.product_node() {
            let policy = hourwing_tablet_store::PageTrimPolicy {
                write_active: self.product_write_active(),
                query_active: self.product_query_active(),
                idle_grace: Duration::from_secs(3),
            };
            worker.trim_clean_pages_with_policy(&node.pool, policy, || {
                node.exclusive_waiting.load(Ordering::Acquire) == 0
            });
        }
    }

    pub(crate) fn product_maintenance_delay(&self, elapsed: Duration) -> Duration {
        self.product
            .as_ref()
            .map_or(Duration::from_secs(1), |product| {
                product.maintenance_backlog.delay_for(
                    self.config.memory.target,
                    elapsed,
                    product.writes.foreground_busy(),
                )
            })
    }

    /// Runs on a blocking worker with its own cadence, independently of lease renewal.
    pub(crate) fn product_maintenance_step(&self, worker: &mut OnlineMaintenance) {
        let (Ok(product), Ok((_, node))) = (self.product(), self.product_node()) else {
            return;
        };
        let Some(_maint_guard) = product.maintenance_gate.try_enter_step() else {
            return;
        };
        if node.exclusive_waiting.load(Ordering::Acquire) > 0 {
            return;
        }
        // Refresh outside all storage locks, including while no writes arrive.
        drop(product.writes.pressure.schedule(&product.rpc));
        let started = Instant::now();
        if let Some(mut cardinality) = product.cardinality.try_write() {
            cardinality.expire();
            product
                .maintenance_backlog
                .update_active_series(cardinality.active_series_total());
            if self.single_replica() {
                worker.set_local_active_series(cardinality.active_series_total());
            } else {
                worker.track_replica_activity(cardinality.active_series_total());
            }
            let by_scope = if cardinality.active_series_total() > 0 {
                cardinality.active_series_by_scope()
            } else {
                BTreeMap::new()
            };
            worker.observe_active_scopes(&by_scope);
        }
        let moving = product.rpc.moving_tablets();
        let foreground_busy = product.writes.foreground_busy();
        let mut hot_flushes = product
            .writes
            .hot_flushes()
            .filter(|&count| count > 0 && !moving);
        let backlog = &product.maintenance_backlog;
        if moving || hot_flushes.is_some() || foreground_busy {
            if let Some(pool) = node.pool.try_read() {
                let pending = pool.maintenance_backlog();
                let compact = pool.compact_staging_rows();
                backlog.update(pending, compact);
                if compact != pending.0 {
                    hot_flushes = None;
                }
            } else {
                // Keep the move timer running on the last sample. The worker
                // uses a nonblocking lock to start a visit when it's due.
                hot_flushes = None;
            }
        }
        {
            let mut status = product.maintenance.lock();
            if status.defer_bulk_checkpoint(hot_flushes, backlog, self.config.memory.target)
                || status.defer_checkpoint(moving, backlog, self.config.memory.target, started)
            {
                return;
            }
        }
        let urgent_drain = backlog.needs_drain(self.config.memory.target);
        let mode = hourwing_tablet_store::MaintenanceMode {
            foreground_busy,
            urgent_drain,
        };
        let mut budget = product
            .maintenance_backlog
            .yield_budget(self.config.memory.target);
        let result = worker.step_with_mode(&node.pool, mode, || {
            product.writes.yield_to_wal(&mut budget)
        });
        // Keep a non-blocking snapshot for self-monitoring between external scrapes.
        if let Some(pool) = node.pool.try_read() {
            product
                .maintenance_backlog
                .update(pool.maintenance_backlog(), pool.compact_staging_rows());
        }
        // S6: Bounded background schema backfill for large (>200k) recovered tablets.
        // Yields immediately to exclusive writers, tablet moves, hot flushes, and page pressure.
        if node.exclusive_waiting.load(Ordering::Acquire) == 0
            && !moving
            && !foreground_busy
            && hot_flushes.is_none()
            && !self.product_page_pressure()
        {
            self.product_schema_backfill_step(product, node);
            self.product_quota_reconcile_step(product, node);
        }
        let step = match result {
            Ok(step) => step,
            Err(error) => {
                self.record_product_maintenance_failure(&error.to_string());
                return;
            }
        };
        backlog.record_checkpoint(step.busy, step.checkpoint_rows);
        let mut status = product.maintenance.lock();
        status.record_visit(step.busy);
        status.checkpoint_parts += step.checkpoint_parts as u64;
        status.checkpoint_rows += step.checkpoint_rows as u64;
        status.compactions += step.compactions as u64;
        status.l0_splits += step.l0_splits as u64;
        status.l1_merges += step.l1_merges as u64;
        status.expired_parts += (step.expired_l0_parts + step.expired_l1_parts) as u64;
        status.wal_segments_unlinked += step.wal_segments_unlinked as u64;
        status.manifest_publications += u64::from(step.manifest_published);
        status.max_tablets_examined = status.max_tablets_examined.max(step.tablets_examined);
        status.max_tablet_probes = status.max_tablet_probes.max(step.tablet_probes);
        status.max_checkpoint_rows_per_step = status
            .max_checkpoint_rows_per_step
            .max(step.checkpoint_rows);
        status.max_pool_lock_us = status
            .max_pool_lock_us
            .max(step.max_pool_lock_time.as_micros());
        status.max_manifest_us = status.max_manifest_us.max(step.manifest_time.as_micros());
        status.max_step_us = status.max_step_us.max(started.elapsed().as_micros());
    }

    fn product_schema_backfill_step(&self, product: &ProductRuntime, node: &StorageNode) {
        const MAX_BACKFILL_BATCH: usize = 512;
        const MAX_BACKFILL_BUDGET: Duration = Duration::from_millis(1);
        let has_pending = product
            .cardinality
            .try_read()
            .is_some_and(|card| card.has_pending_schema_backfill());
        if !has_pending {
            return;
        }
        let batch = {
            let Some(mut card) = product.cardinality.try_write() else {
                return;
            };
            card.take_schema_backfill_batch(MAX_BACKFILL_BATCH)
        };
        let Some((tablet, entries)) = batch else {
            return;
        };
        // Short non-blocking pool read to grab an immutable directory snapshot & epoch/dir_gen.
        let snapshot = {
            let Some(pool) = node.pool.try_read() else {
                if let Some(mut card) = product.cardinality.try_write() {
                    card.requeue_schema_backfill(tablet, &entries);
                }
                return;
            };
            match pool.primary_resolve_snapshot(tablet) {
                Ok((fence, _alloc, dir, dir_gen)) => Some((fence.installed_epoch, dir, dir_gen)),
                Err(_) => None,
            }
        };
        let Some((snap_epoch, dir, snap_dir_gen)) = snapshot else {
            // Tablet is no longer primary (demoted/handed off); leave pending bits cleared.
            return;
        };

        // Decode metric + label names completely off-lock, bounded by <= 512 IDs or 1 ms.
        let started = Instant::now();
        let mut resolved = Vec::with_capacity(entries.len());
        let mut processed = 0usize;
        for (idx, &(series_id, scope)) in entries.iter().enumerate() {
            if idx > 0
                && idx % 64 == 0
                && (started.elapsed() >= MAX_BACKFILL_BUDGET
                    || node.exclusive_waiting.load(Ordering::Acquire) > 0)
            {
                break;
            }
            let mut metric: Option<Box<str>> = None;
            let mut label_names: Vec<Box<str>> = Vec::new();
            let found = dir.visit_labels(series_id, |k, v| {
                if k == "__name__" {
                    metric = Some(v.into());
                } else {
                    label_names.push(k.into());
                }
                true
            });
            processed = idx + 1;
            if found {
                resolved.push(cardinality::ResolvedSchemaBackfill {
                    series_id,
                    scope,
                    metric: metric.unwrap_or_else(|| "__unknown__".into()),
                    label_names,
                });
            }
        }
        // Release directory Arc before re-acquiring storage locks so compaction/cleanup is never pinned.
        drop(dir);

        // Re-validate epoch and directory generation in strict `pool -> cardinality` lock order.
        let Some(pool) = node.pool.try_read() else {
            if let Some(mut card) = product.cardinality.try_write() {
                card.requeue_schema_backfill(tablet, &entries);
            }
            return;
        };
        let still_valid =
            pool.primary_resolve_snapshot(tablet)
                .is_ok_and(|(fence, _, _, cur_gen)| {
                    fence.installed_epoch == snap_epoch && cur_gen == snap_dir_gen
                });
        if !still_valid {
            return;
        }
        if let Some(mut card) = product.cardinality.try_write() {
            card.apply_resolved_schema_backfill(tablet, &resolved);
            if processed < entries.len() {
                card.requeue_schema_backfill(tablet, &entries[processed..]);
            }
        }
    }

    /// Handles storage-node-only RPC 38 (`peer_rpc::QUOTA_SCHEDULE`) without holding `pool` or
    /// `cardinality` locks across network I/O (W8 Step 11).
    pub(crate) fn handle_quota_schedule_rpc(
        &self,
        control: &crate::control_plane::socket::SocketControlPlane,
        _peer: u64,
        body: &[u8],
    ) -> Result<Vec<u8>, String> {
        use cardinality::scheduler::{
            build_borrow_command, reply_to_schedule_response, QuotaScheduleRequest,
            QuotaScheduleResponse,
        };
        let req: QuotaScheduleRequest = crate::control_plane::socket::parse(body)?;
        let resp: QuotaScheduleResponse = match req {
            QuotaScheduleRequest::ReadLedger => match control.read_quota_ledger_linearizable() {
                Ok((cluster_version, ledger)) => QuotaScheduleResponse::LedgerSnapshot {
                    cluster_version,
                    ledger,
                },
                Err(err) => QuotaScheduleResponse::Rejected {
                    reason: err.to_string(),
                },
            },
            QuotaScheduleRequest::RequestBorrow {
                policy_version,
                key,
                to,
                owner_epoch,
                requested,
                boot_id,
            } => match control.read_quota_ledger_linearizable() {
                Ok((cluster_version, ledger)) => {
                    let reachable_donors: BTreeSet<crate::control_plane::quota_ledger::CpShardId> =
                        ledger
                            .as_ref()
                            .map(|l| l.allocations.iter().map(|a| a.shard).collect())
                            .unwrap_or_default();
                    match build_borrow_command(
                        cluster_version,
                        ledger.as_ref(),
                        policy_version,
                        key,
                        to,
                        owner_epoch,
                        requested,
                        boot_id,
                        &reachable_donors,
                    ) {
                        Ok(cmd) => match control.propose_quota_ledger(cmd) {
                            Ok(reply) => reply_to_schedule_response(reply),
                            Err(err) => QuotaScheduleResponse::Rejected {
                                reason: err.to_string(),
                            },
                        },
                        Err(reason) => QuotaScheduleResponse::Rejected { reason },
                    }
                }
                Err(err) => QuotaScheduleResponse::Rejected {
                    reason: err.to_string(),
                },
            },
            QuotaScheduleRequest::FreezeSource {
                tx_id,
                policy_version,
                key,
                shard,
                owner_epoch: _,
                expected_generation,
                requested,
            } => {
                let Ok(product) = self.product() else {
                    return peer_rpc::reply(Ok(QuotaScheduleResponse::Rejected {
                        reason: "product runtime unavailable".into(),
                    }))
                    .map_err(|e| e.to_string());
                };
                let mut card = product.cardinality.write();
                let now = self.clock.now_millis();
                card.handle_local_freeze_source(
                    tx_id,
                    policy_version,
                    &key,
                    shard,
                    expected_generation,
                    requested,
                    now,
                )
            }
            QuotaScheduleRequest::UnfreezeSource { tx_id, .. } => {
                let Ok(product) = self.product() else {
                    return peer_rpc::reply(Ok(QuotaScheduleResponse::Rejected {
                        reason: "product runtime unavailable".into(),
                    }))
                    .map_err(|e| e.to_string());
                };
                let mut card = product.cardinality.write();
                let now = self.clock.now_millis();
                card.handle_local_unfreeze_after_abort(tx_id, now)
            }
            QuotaScheduleRequest::ReturnIdle {
                policy_version,
                key,
                from,
                expected_generation,
                amount,
            } => {
                let cmd = crate::control_plane::quota_ledger::QuotaLedgerCommand::ReturnToIdle {
                    policy_version,
                    key,
                    from,
                    expected_generation,
                    amount,
                };
                match control.propose_quota_ledger(cmd) {
                    Ok(
                        crate::control_plane::quota_ledger::QuotaLedgerReply::AllocationUpdated {
                            shard,
                            issued,
                            generation,
                            quota_epoch,
                        },
                    ) => QuotaScheduleResponse::Returned {
                        shard,
                        issued,
                        generation,
                        quota_epoch,
                    },
                    Ok(other) => QuotaScheduleResponse::Rejected {
                        reason: format!("unexpected ReturnToIdle reply: {other:?}"),
                    },
                    Err(err) => QuotaScheduleResponse::Rejected {
                        reason: err.to_string(),
                    },
                }
            }
        };
        peer_rpc::reply(Ok(resp)).map_err(|e| e.to_string())
    }

    /// Bounded off-lock background A1 quota ledger reconciliation and coalesced borrow dispatch.
    /// Never holds `pool` or `cardinality` locks while performing RPC 38 I/O.
    fn product_quota_reconcile_step(&self, product: &ProductRuntime, node: &StorageNode) {
        use cardinality::scheduler::{
            to_cp_budget_key, to_cp_shard, QuotaScheduleRequest, QuotaScheduleResponse,
        };
        const MAX_BORROWS_PER_STEP: usize = 8;
        const QUOTA_RPC_TIMEOUT: Duration = Duration::from_millis(250);

        let (needs_reconcile, policy_version, boot_id, demands) = {
            let Some(mut card) = product.cardinality.try_write() else {
                return;
            };
            let needs = card.a1_state.needs_ledger_reconcile;
            let pver = card.a1_state.policy_version;
            let bid = card.a1_state.local_boot_id.clone();
            let batch = if card.a1_state.is_active() {
                card.a1_state.borrow_queue.drain_batch(MAX_BORROWS_PER_STEP)
            } else {
                Vec::new()
            };
            (needs, pver, bid, batch)
        };
        if !needs_reconcile && demands.is_empty() {
            return;
        }
        let Some(leader_id) = product
            .raft_status
            .as_ref()
            .and_then(|f| f().get("leader").and_then(serde_json::Value::as_u64))
        else {
            return;
        };
        if needs_reconcile {
            if let Ok(QuotaScheduleResponse::LedgerSnapshot {
                cluster_version,
                ledger,
            }) = product.rpc.call_with_timeout::<_, QuotaScheduleResponse>(
                leader_id,
                peer_rpc::QUOTA_SCHEDULE,
                &QuotaScheduleRequest::ReadLedger,
                QUOTA_RPC_TIMEOUT,
            ) {
                let local_primaries: BTreeSet<TabletId> = node
                    .fences
                    .watermarks()
                    .into_iter()
                    .filter_map(|(_, tid, _)| {
                        node.fences
                            .get(tid)
                            .filter(|f| f.role == TabletRole::Primary)
                            .map(|_| tid)
                    })
                    .collect();
                let mut card = product.cardinality.write();
                let now = self.clock.now_millis();
                card.reconcile_from_a1_ledger(
                    cluster_version,
                    ledger.as_ref(),
                    &local_primaries,
                    now,
                );
            }
        }
        for (bkey, target, want) in demands {
            let owner_epoch = node
                .fences
                .get(target.tablet_id)
                .filter(|f| f.role == TabletRole::Primary)
                .map_or(0, |f| f.installed_epoch.0);
            if owner_epoch == 0 {
                continue;
            }
            let req = QuotaScheduleRequest::RequestBorrow {
                policy_version,
                key: to_cp_budget_key(&bkey),
                to: to_cp_shard(target),
                owner_epoch,
                requested: want,
                boot_id: Some(boot_id.clone()),
            };
            if let Ok(QuotaScheduleResponse::BorrowGranted { issued, .. }) =
                product.rpc.call_with_timeout::<_, QuotaScheduleResponse>(
                    leader_id,
                    peer_rpc::QUOTA_SCHEDULE,
                    &req,
                    QUOTA_RPC_TIMEOUT,
                )
            {
                let mut card = product.cardinality.write();
                let now = self.clock.now_millis();
                card.apply_a1_shard_budget(
                    bkey,
                    target,
                    cardinality::scheduler::amounts_to_slice(issued),
                    now,
                );
            }
        }
    }

    pub(crate) fn product_maintenance_failed(&self) -> bool {
        self.product
            .as_ref()
            .is_some_and(|product| product.maintenance.lock().failed)
    }

    pub(crate) fn record_product_maintenance_failure(&self, error: &str) {
        if let Some(product) = &self.product {
            let first_failure = !std::mem::replace(&mut product.maintenance.lock().failed, true);
            if first_failure {
                tracing::error!(node = product.rpc.id, %error, "storage maintenance failed");
            }
        }
    }

    pub(crate) fn append_product_maintenance_metrics(&self, out: &mut String) {
        let Some(product) = &self.product else {
            return;
        };
        self.window_planner.append_metrics(out);
        let _ = writeln!(out, "# TYPE hourwing_peer_read_body_bytes_total counter");
        for (kind, bytes) in ["raw", "partial", "verify"]
            .into_iter()
            .zip(product.rpc.read_body_bytes())
        {
            let _ = writeln!(
                out,
                "hourwing_peer_read_body_bytes_total{{kind=\"{kind}\"}} {bytes}"
            );
        }
        if !self.node_role.has_storage() {
            return;
        }

        let _ = writeln!(out, "# TYPE hourwing_active_series gauge");
        if let Some(card) = product.cardinality.try_read() {
            let _ = writeln!(out, "# TYPE hourwing_cardinality_buffer_bytes gauge");
            let _ = writeln!(
                out,
                "hourwing_cardinality_buffer_bytes {}",
                card.buffer_bytes()
            );
            let (gov_enabled, gov_schemas, gov_sketch_bytes, gov_quota_rejects) =
                card.governance_metrics();
            let _ = writeln!(out, "# TYPE hourwing_governance_enabled gauge");
            let _ = writeln!(out, "hourwing_governance_enabled {}", u8::from(gov_enabled));
            let _ = writeln!(out, "# TYPE hourwing_governance_tracked_schemas gauge");
            let _ = writeln!(out, "hourwing_governance_tracked_schemas {gov_schemas}");
            let _ = writeln!(out, "# TYPE hourwing_governance_sketch_bytes gauge");
            let _ = writeln!(out, "hourwing_governance_sketch_bytes {gov_sketch_bytes}");
            let _ = writeln!(
                out,
                "# TYPE hourwing_governance_quota_rejections_total counter"
            );
            let _ = writeln!(
                out,
                "hourwing_governance_quota_rejections_total {gov_quota_rejects}"
            );
        }
        let _ = writeln!(
            out,
            "hourwing_active_series {}",
            product.maintenance_backlog.active_series()
        );
        if let Some(disk) = &product.local_disk {
            let _ = disk.refresh();
            let (_, level, report) = disk.snapshot();
            let _ = writeln!(out, "# TYPE hourwing_disk_watermark_state gauge");
            let _ = writeln!(out, "hourwing_disk_watermark_state {}", level.as_u8());
            if let Some(r) = report {
                let _ = writeln!(out, "# TYPE hourwing_disk_total_bytes gauge");
                let _ = writeln!(out, "hourwing_disk_total_bytes {}", r.total_bytes);
                let _ = writeln!(out, "# TYPE hourwing_disk_available_bytes gauge");
                let _ = writeln!(out, "hourwing_disk_available_bytes {}", r.available_bytes);
                let _ = writeln!(out, "# TYPE hourwing_disk_used_percent gauge");
                let _ = writeln!(out, "hourwing_disk_used_percent {:.2}", r.used_percent());
            }
        }
        if let Some(draining_fn) = &product.local_draining {
            let _ = writeln!(out, "# TYPE hourwing_node_draining gauge");
            let _ = writeln!(out, "hourwing_node_draining {}", u8::from(draining_fn()));
        }
        if let Ok((_, node)) = self.product_node() {
            let (
                directories,
                pages,
                cache,
                (directory_paged, allocator_paged, page_failures),
                (identity_paused, unpaged_bytes),
                (heap_buffers, overlay, dirty),
                (filter_bytes, shared_filter_bytes),
                (overlay_payload, slot_patches),
                (seal_written, seal_replaced, seal_reused),
                bounds,
                late_wal_batches,
                compact_rows,
                (l0_parts, l1_parts, receipts, ledger_charge),
                replica_receipts,
                retry_paged_receipts,
            ) = {
                let pool = node.pool.read();
                let compact = pool.compact_staging_rows();
                // A busy maintenance worker can miss every try_read. Sample staging under
                // the read guard already held for the index, even during sustained ingest.
                product
                    .maintenance_backlog
                    .update(pool.maintenance_backlog(), compact);
                (
                    pool.series_directories(),
                    pool.part_pages_stats(),
                    pool.label_cache_stats(),
                    pool.identity_page_stats(),
                    (pool.identity_paused(), pool.identity_unpaged_bytes() as u64),
                    pool.identity_buffer_stats(),
                    pool.identity_filter_bytes(),
                    pool.identity_mutation_bytes(),
                    pool.identity_seal_bytes(),
                    pool.series_time_bounds_stats(),
                    pool.late_wal_batches(),
                    compact,
                    pool.part_and_retry_counts(),
                    pool.replica_replay_count(),
                    pool.retry_ledger_paged_entries(),
                )
            };
            for (name, kind, value) in [
                (
                    "hourwing_storage_compact_staging_rows",
                    "gauge",
                    compact_rows,
                ),
                ("hourwing_storage_l0_parts", "gauge", l0_parts),
                ("hourwing_storage_l1_parts", "gauge", l1_parts),
                ("hourwing_storage_retry_ledger_entries", "gauge", receipts),
                (
                    "hourwing_storage_replica_replay_entries",
                    "gauge",
                    replica_receipts,
                ),
                (
                    "hourwing_storage_retry_ledger_charge_bytes",
                    "gauge",
                    ledger_charge,
                ),
                (
                    "hourwing_storage_retry_ledger_paged_entries",
                    "gauge",
                    retry_paged_receipts,
                ),
                (
                    "hourwing_storage_wal_late_batches_total",
                    "counter",
                    late_wal_batches,
                ),
                (
                    "hourwing_identity_directory_paged_series",
                    "gauge",
                    directory_paged,
                ),
                (
                    "hourwing_identity_allocator_paged_series",
                    "gauge",
                    allocator_paged,
                ),
                ("hourwing_identity_heap_buffer_bytes", "gauge", heap_buffers),
                ("hourwing_identity_filter_bytes", "gauge", filter_bytes),
                (
                    "hourwing_identity_shared_filter_bytes",
                    "gauge",
                    shared_filter_bytes,
                ),
                ("hourwing_identity_unpaged_bytes", "gauge", unpaged_bytes),
                (
                    "hourwing_identity_admission_paused",
                    "gauge",
                    u64::from(identity_paused),
                ),
                ("hourwing_identity_overlay_series", "gauge", overlay),
                (
                    "hourwing_identity_overlay_payload_bytes",
                    "gauge",
                    overlay_payload,
                ),
                ("hourwing_identity_slot_patch_bytes", "gauge", slot_patches),
                ("hourwing_identity_dirty_definitions", "gauge", dirty),
                (
                    "hourwing_identity_seal_written_bytes_total",
                    "counter",
                    seal_written,
                ),
                (
                    "hourwing_identity_seal_replaced_bytes_total",
                    "counter",
                    seal_replaced,
                ),
                (
                    "hourwing_identity_seal_reused_bytes_total",
                    "counter",
                    seal_reused,
                ),
                (
                    "hourwing_identity_mapped_bytes",
                    "gauge",
                    hourwing_faultfs::PageFile::mapped_bytes(),
                ),
                (
                    "hourwing_identity_touched_bytes",
                    "gauge",
                    hourwing_faultfs::PageFile::touched_bytes(),
                ),
                (
                    "hourwing_identity_released_bytes_total",
                    "counter",
                    hourwing_faultfs::PageFile::released_bytes(),
                ),
                (
                    "hourwing_identity_page_failures_total",
                    "counter",
                    page_failures,
                ),
            ] {
                let _ = writeln!(out, "# TYPE {name} {kind}\n{name} {value}");
            }
            for (name, kind, value) in [
                ("indexes", "gauge", bounds.indexes),
                ("header_bytes", "gauge", bounds.header_bytes),
                ("packed_bytes", "gauge", bounds.packed_bytes),
                ("heap_bytes", "gauge", bounds.heap_bytes),
                (
                    "recovery_peak_heap_bytes",
                    "gauge",
                    bounds.recovery_peak_heap_bytes,
                ),
                ("created_bytes_total", "counter", bounds.created_bytes),
                ("recovered_bytes_total", "counter", bounds.recovered_bytes),
                ("paged_bytes_total", "counter", bounds.paged_bytes),
                ("paged_blocks_total", "counter", bounds.paged_blocks),
                ("files_created_total", "counter", bounds.files_created),
                ("failures_total", "counter", bounds.failures),
                ("unsupported_total", "counter", bounds.unsupported),
            ] {
                let _ = writeln!(out, "# TYPE hourwing_series_bounds_{name} {kind}\nhourwing_series_bounds_{name} {value}");
            }
            if let Some(cache) = cache {
                for (name, kind, value) in [
                    ("budget_bytes", "gauge", cache.budget as u64),
                    ("eager_charge_bytes", "gauge", cache.eager_bytes as u64),
                    ("hot_charge_bytes", "gauge", cache.hot_bytes as u64),
                    (
                        "metric_filter_bytes",
                        "gauge",
                        cache.metric_filter_bytes as u64,
                    ),
                    ("metric_rejects_total", "counter", cache.metric_rejects),
                    (
                        "label_filter_bytes",
                        "gauge",
                        cache.label_filter_bytes as u64,
                    ),
                    ("label_rejects_total", "counter", cache.label_rejects),
                    (
                        "posting_definitions_inspected_total",
                        "counter",
                        cache.inspected_definitions,
                    ),
                    ("hits_total", "counter", cache.hits),
                    ("misses_total", "counter", cache.misses),
                    ("evictions_total", "counter", cache.evictions),
                    ("demotions_total", "counter", cache.demotions),
                    ("scans_total", "counter", cache.scans),
                ] {
                    let _ = writeln!(out, "# TYPE hourwing_label_cache_{name} {kind}\nhourwing_label_cache_{name} {value}");
                }
            }
            let mut definitions = 0u64;
            let mut demoted_label_indexes = 0u64;
            let mut index = hourwing_tablet_contract::LabelIndexStats::default();
            for directory in &directories {
                definitions += directory.len() as u64;
                demoted_label_indexes += u64::from(directory.label_index_demoted());
                index += directory.label_index_stats();
            }
            let _ = writeln!(out, "# TYPE hourwing_series_directory_entries gauge\nhourwing_series_directory_entries {definitions}");
            for (name, value) in [
                ("series", index.series),
                ("postings", index.postings),
                ("entries", index.entries),
                ("heap_bytes", index.heap_bytes),
                ("active_heap_bytes", index.active_heap_bytes),
                ("sealed_heap_bytes", index.sealed_heap_bytes),
                ("meta_heap_bytes", index.meta_heap_bytes),
                ("sealed_generations", index.sealed_generations),
                ("max_sealed_wait_ms", index.max_sealed_wait_ms),
                ("demoted", demoted_label_indexes),
                ("paged_series", index.paged_series),
                ("page_bytes", index.page_bytes),
                ("paged_images", index.paged_images),
            ] {
                let _ = writeln!(out, "# TYPE hourwing_label_index_{name} gauge");
                let _ = writeln!(out, "hourwing_label_index_{name} {value}");
            }
            let lb_stats = hourwing_tablet_contract::label_page_build_stats();
            for (name, kind, value) in [
                ("active", "gauge", lb_stats.active_builders),
                ("peak", "gauge", lb_stats.peak_builders),
                ("started_total", "counter", lb_stats.builds_started),
                ("published_total", "counter", lb_stats.builds_published),
                ("stale_total", "counter", lb_stats.builds_stale),
                ("failed_total", "counter", lb_stats.builds_failed),
                ("source_rows_total", "counter", lb_stats.source_rows_total),
                (
                    "merged_old_rows_total",
                    "counter",
                    lb_stats.merged_old_rows_total,
                ),
                (
                    "total_input_rows_total",
                    "counter",
                    lb_stats.total_input_rows_total,
                ),
                (
                    "max_single_input_rows",
                    "gauge",
                    lb_stats.max_single_input_rows,
                ),
                (
                    "scratch_charge_bytes_total",
                    "counter",
                    lb_stats.scratch_charge_bytes_total,
                ),
                (
                    "peak_scratch_charge_bytes",
                    "gauge",
                    lb_stats.peak_scratch_charge_bytes,
                ),
                (
                    "image_charge_bytes_total",
                    "counter",
                    lb_stats.image_charge_bytes_total,
                ),
                (
                    "output_page_bytes_total",
                    "counter",
                    lb_stats.output_page_bytes_total,
                ),
                ("merged_runs_total", "counter", lb_stats.merged_runs_total),
                ("wait_age_ms_sum", "counter", lb_stats.wait_age_ms_sum),
                ("wait_age_ms_max", "gauge", lb_stats.wait_age_ms_max),
            ] {
                let _ = writeln!(out, "# TYPE hourwing_label_page_build_{name} {kind}");
                let _ = writeln!(out, "hourwing_label_page_build_{name} {value}");
            }
            let pf_stats = hourwing_faultfs::PageFile::metrics_snapshot();
            let _ = writeln!(out, "# TYPE hourwing_pagefile_live_fds gauge");
            let _ = writeln!(out, "hourwing_pagefile_live_fds {}", pf_stats.live_fds);
            let _ = writeln!(out, "# TYPE hourwing_pagefile_fd_limit gauge");
            let _ = writeln!(out, "hourwing_pagefile_fd_limit {}", pf_stats.fd_limit);
            type PageKindMetricSpec = (
                &'static str,
                &'static str,
                fn(&hourwing_faultfs::PageKindMetrics) -> u64,
            );
            let pf_specs: &[PageKindMetricSpec] = &[
                ("mappings", "gauge", |m| m.live_mappings),
                ("peak_mappings", "gauge", |m| m.peak_mappings),
                ("mapped_bytes", "gauge", |m| m.mapped_bytes),
                ("peak_mapped_bytes", "gauge", |m| m.peak_mapped_bytes),
                ("touched_bytes", "gauge", |m| m.touched_bytes),
                ("peak_touched_bytes", "gauge", |m| m.peak_touched_bytes),
                ("released_bytes_total", "counter", |m| m.released_bytes),
                ("captured_fds", "gauge", |m| m.captured_fds),
                ("peak_captured_fds", "gauge", |m| m.peak_captured_fds),
                ("uncaptured_total", "counter", |m| m.uncaptured_total),
                ("copy_at_ok_total", "counter", |m| m.copy_at_ok_total),
                ("copy_at_short_read_total", "counter", |m| {
                    m.copy_at_short_read_total
                }),
                ("copy_at_no_fd_fallback_total", "counter", |m| {
                    m.copy_at_no_fd_fallback_total
                }),
                ("pin_as_ref_total", "counter", |m| m.pin_from_as_ref_total),
                ("pin_copy_fallback_total", "counter", |m| {
                    m.pin_from_copy_fallback_total
                }),
                ("pin_retouch_total", "counter", |m| m.pin_retouch_total),
                ("pin_since_retire_ms_sum", "counter", |m| {
                    m.pin_since_retire_ms_sum
                }),
                ("pin_since_retire_ms_min", "gauge", |m| {
                    m.pin_since_retire_ms_min
                }),
                ("pin_since_retire_ms_max", "gauge", |m| {
                    m.pin_since_retire_ms_max
                }),
                ("retire_not_last_reader_total", "counter", |m| {
                    m.retire_not_last_reader_total
                }),
                ("retire_remap_ok_total", "counter", |m| {
                    m.retire_remap_ok_total
                }),
                ("retire_remap_err_total", "counter", |m| {
                    m.retire_remap_err_total
                }),
                ("retire_hint_ok_total", "counter", |m| {
                    m.retire_hint_ok_total
                }),
                ("retire_hint_err_total", "counter", |m| {
                    m.retire_hint_err_total
                }),
                ("drop_total", "counter", |m| m.drop_total),
                ("drop_while_touched_total", "counter", |m| {
                    m.drop_while_touched_total
                }),
                ("drop_touched_bytes_total", "counter", |m| {
                    m.drop_touched_bytes_total
                }),
            ];
            for &(metric, kind_type, extract) in pf_specs {
                let _ = writeln!(out, "# TYPE hourwing_pagefile_{metric} {kind_type}");
                for pk in hourwing_faultfs::PageKind::ALL {
                    let val = extract(&pf_stats.by_kind[pk.index()]);
                    let _ = writeln!(
                        out,
                        "hourwing_pagefile_{metric}{{kind=\"{}\"}} {val}",
                        pk.as_str()
                    );
                }
            }
            let trim_stats = hourwing_tablet_store::store_pool::page_trim_stats();
            for (name, value) in [
                ("calls_total", trim_stats.calls),
                (
                    "stopped_exclusive_waiting_total",
                    trim_stats.stopped_exclusive_waiting,
                ),
                ("lock_busy_total", trim_stats.lock_busy),
                ("skipped_maintenance_total", trim_stats.skipped_maintenance),
                ("tablets_visited_total", trim_stats.tablets_visited),
                (
                    "shared_directory_skipped_total",
                    trim_stats.shared_directory_skipped,
                ),
                (
                    "shared_allocator_skipped_total",
                    trim_stats.shared_allocator_skipped,
                ),
                ("candidates_total", trim_stats.candidates_collected),
                ("unpin_attempted_total", trim_stats.unpin_attempted),
                ("unpin_succeeded_total", trim_stats.unpin_succeeded),
                ("early_exit_total", trim_stats.early_exit_below_target),
            ] {
                let _ = writeln!(out, "# TYPE hourwing_page_trim_{name} counter");
                let _ = writeln!(out, "hourwing_page_trim_{name} {value}");
            }
            let lp_stats = hourwing_tablet_contract::label_page_query_stats();
            let qw_stats = hourwing_tablet_store::query_work_stats();
            for (name, value) in [
                ("label_page_probes_total", lp_stats.probes),
                ("label_page_skipped_total", lp_stats.skipped_by_bounds),
                ("label_page_faults_total", lp_stats.faults),
                ("candidates_examined_total", qw_stats.candidates_examined),
                ("part_pages_read_total", qw_stats.part_pages_read),
            ] {
                let _ = writeln!(out, "# TYPE hourwing_query_{name} counter");
                let _ = writeln!(out, "hourwing_query_{name} {value}");
            }
            for (name, kind, value) in [
                ("entries", "gauge", pages.entries as u64),
                ("bytes", "gauge", pages.bytes as u64),
                ("budget_bytes", "gauge", pages.budget as u64),
                ("hits_total", "counter", pages.hits),
                ("misses_total", "counter", pages.misses),
                ("lookup_bytes", "gauge", pages.lookup_bytes as u64),
                ("lookup_misses_total", "counter", pages.lookup_misses),
                ("partial_bytes", "gauge", pages.partial_bytes as u64),
                ("partial_hits_total", "counter", node.rate_replies.hits()),
            ] {
                let _ = writeln!(out, "# TYPE hourwing_part_pages_cache_{name} {kind}");
                let _ = writeln!(out, "hourwing_part_pages_cache_{name} {value}");
            }
        }
        let status = *product.maintenance.lock();
        for (name, value) in [
            ("steps_total", status.steps),
            ("busy_steps_total", status.busy_steps),
            ("expansion_deferrals_total", status.expansion_deferrals),
            ("bulk_deferrals_total", status.bulk_deferrals),
            ("checkpoint_rows_total", status.checkpoint_rows),
            ("checkpoint_parts_total", status.checkpoint_parts),
            ("compactions_total", status.compactions),
            ("l0_splits_total", status.l0_splits),
            ("l1_merges_total", status.l1_merges),
            ("expired_parts_total", status.expired_parts),
            ("wal_segments_unlinked_total", status.wal_segments_unlinked),
            ("manifest_publications_total", status.manifest_publications),
        ] {
            let _ = writeln!(out, "# TYPE hourwing_tablet_maintenance_{name} counter");
            let _ = writeln!(out, "hourwing_tablet_maintenance_{name} {value}");
        }
        let retention_seconds = self
            .retention_period_ms()
            .map_or(0.0, |ms| ms as f64 / 1_000.0);
        let _ = writeln!(
            out,
            "# TYPE hourwing_storage_retention_period_seconds gauge"
        );
        let _ = writeln!(
            out,
            "hourwing_storage_retention_period_seconds {retention_seconds:.3}"
        );
        product.writes.append_metrics(out);
        product.scheduler.append_metrics(out);
        product.repair.append_metrics(out);
        let backlog = &product.maintenance_backlog;
        for (name, value) in [
            (
                "pending_durable_staging_rows",
                backlog.staging_rows.load(Ordering::Relaxed),
            ),
            (
                "closed_wal_segments",
                backlog.closed_wals.load(Ordering::Relaxed),
            ),
        ] {
            let _ = writeln!(out, "# TYPE hourwing_tablet_maintenance_{name} gauge");
            let _ = writeln!(out, "hourwing_tablet_maintenance_{name} {value}");
        }
        let _ = writeln!(out, "# TYPE hourwing_tablet_maintenance_failed gauge");
        let _ = writeln!(
            out,
            "hourwing_tablet_maintenance_failed {}",
            u8::from(status.failed)
        );
        for (name, micros) in [
            ("step_duration_seconds_max", status.max_step_us),
            ("manifest_duration_seconds_max", status.max_manifest_us),
            ("pool_lock_duration_seconds_max", status.max_pool_lock_us),
        ] {
            let _ = writeln!(out, "# TYPE hourwing_tablet_maintenance_{name} gauge");
            let _ = writeln!(
                out,
                "hourwing_tablet_maintenance_{name} {:.6}",
                micros as f64 / 1_000_000.0
            );
        }
    }

    /// Builds local v2 exact governance data (summary, baselines, created tuples, incomplete scopes)
    /// off-lock with cooperative cancellation & deadline enforcement.
    #[allow(clippy::too_many_arguments, clippy::type_complexity)]
    fn build_local_governance_v2_data(
        &self,
        product: &ProductRuntime,
        window_ms: i64,
        cut_ms: i64,
        projection: Option<cardinality::governance::GovernanceProjection>,
        filter: Option<&BTreeSet<ScopeId>>,
        cancel: Option<&crate::peer_rpc::StreamCancel>,
        deadline: Option<Instant>,
    ) -> Result<
        (
            cardinality::governance::NodeGovernanceSnapshot,
            BTreeMap<(u32, String), cardinality::governance::MetricBaselineSummary>,
            Vec<cardinality::governance::SeriesLabelTuple>,
            Vec<u32>,
            i64,
        ),
        String,
    > {
        use cardinality::governance::{
            governance_window_start_ms, GovernanceProjection, MetricBaselineSummary,
            SeriesLabelTuple,
        };
        let aborted = || {
            cancel.is_some_and(crate::peer_rpc::StreamCancel::is_cancelled)
                || deadline.is_some_and(|d| Instant::now() >= d)
        };
        if aborted() {
            return Err("peer RPC deadline exceeded".to_owned());
        }
        let now_ms = i64::try_from(
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap_or_default()
                .as_millis(),
        )
        .unwrap_or(0);
        let window_start_ms = governance_window_start_ms(cut_ms, window_ms);
        let window_end_ms = (cut_ms.div_euclid(60_000) + 1).saturating_mul(60_000);

        // Phase 1: short cardinality lock to capture summary + reconstructed baseline/created IDs.
        let (summary, id_sets, continuous_since_ms) = {
            let mut card = product.cardinality.write();
            let summary = card.governance_snapshot_at(window_ms, cut_ms, filter);
            let (sets, cont_since) =
                if summary.enabled && projection != Some(GovernanceProjection::Summary) {
                    card.reconstruct_window_identities(window_start_ms, window_end_ms, filter)
                } else {
                    (
                        cardinality::governance::WindowIdentitySets::default(),
                        now_ms,
                    )
                };
            (summary, sets, cont_since)
        };
        if aborted() {
            return Err("peer RPC deadline exceeded".to_owned());
        }

        // Phase 2: short pool read lock to clone Arc<ReplicaSeriesDirectory> per referenced tablet.
        let mut needed_tablets: BTreeSet<TabletId> = BTreeSet::new();
        for &(tid, _) in id_sets.baseline_ids.keys() {
            needed_tablets.insert(tid);
        }
        for &(tid, _) in id_sets.created_ids.keys() {
            needed_tablets.insert(tid);
        }
        let mut tablet_dirs: BTreeMap<
            TabletId,
            Arc<hourwing_tablet_contract::series::ReplicaSeriesDirectory>,
        > = BTreeMap::new();
        if !needed_tablets.is_empty() {
            if let Ok((_, node)) = self.product_node() {
                let pool = node.pool.read();
                for tid in needed_tablets {
                    if let Ok((_, _, dir, _)) = pool.primary_resolve_snapshot(tid) {
                        tablet_dirs.insert(tid, dir);
                    }
                }
            }
        }
        if aborted() {
            return Err("peer RPC deadline exceeded".to_owned());
        }

        // Phase 3: completely off-lock label decoding via `visit_labels`, checking cancel every 256 IDs.
        let mut baselines: BTreeMap<(u32, String), MetricBaselineSummary> = BTreeMap::new();
        let mut incomplete_scopes: BTreeSet<u32> = id_sets
            .budget_incomplete_scopes
            .iter()
            .map(|s| s.0)
            .collect();
        let mut decoded = 0usize;
        for ((tid, scope), sids) in &id_sets.baseline_ids {
            let Some(dir) = tablet_dirs.get(tid) else {
                incomplete_scopes.insert(scope.0);
                continue;
            };
            for &sid in sids {
                if decoded & 0xff == 0 && aborted() {
                    return Err("peer RPC deadline exceeded".to_owned());
                }
                decoded += 1;
                if let Some(tuple) = SeriesLabelTuple::from_directory(scope.0, dir, sid) {
                    baselines
                        .entry((tuple.scope_id, tuple.metric))
                        .or_default()
                        .add_series_labels(&tuple.labels);
                } else {
                    incomplete_scopes.insert(scope.0);
                }
            }
        }
        let mut created_tuples: Vec<SeriesLabelTuple> = Vec::new();
        for ((tid, scope), sids) in &id_sets.created_ids {
            let Some(dir) = tablet_dirs.get(tid) else {
                incomplete_scopes.insert(scope.0);
                continue;
            };
            for &sid in sids {
                if decoded & 0xff == 0 && aborted() {
                    return Err("peer RPC deadline exceeded".to_owned());
                }
                decoded += 1;
                if let Some(tuple) = SeriesLabelTuple::from_directory(scope.0, dir, sid) {
                    created_tuples.push(tuple);
                } else {
                    incomplete_scopes.insert(scope.0);
                }
            }
        }
        drop(tablet_dirs);
        Ok((
            summary,
            baselines,
            created_tuples,
            incomplete_scopes.into_iter().collect(),
            continuous_since_ms,
        ))
    }

    /// Builds compact local v2 exact governance data (summary, compact metric entries,
    /// lightweight block masks for optional Round-2 refinement, incomplete scopes) off-lock.
    #[allow(clippy::too_many_arguments, clippy::type_complexity)]
    fn build_local_governance_compact_data(
        &self,
        product: &ProductRuntime,
        window_ms: i64,
        cut_ms: i64,
        projection: Option<cardinality::governance::GovernanceProjection>,
        filter: Option<&BTreeSet<ScopeId>>,
        cancel: Option<&crate::peer_rpc::StreamCancel>,
        deadline: Option<Instant>,
    ) -> Result<
        (
            cardinality::governance::NodeGovernanceSnapshot,
            Vec<cardinality::governance::CompactMetricAttributionEntry>,
            BTreeMap<ScopeId, cardinality::governance::ScopeWindowBlocks>,
            Vec<u32>,
            i64,
        ),
        String,
    > {
        use cardinality::governance::{
            build_compact_metrics_for_scope_streaming, governance_window_start_ms,
            GovernanceProjection,
        };
        let aborted = || {
            cancel.is_some_and(crate::peer_rpc::StreamCancel::is_cancelled)
                || deadline.is_some_and(|d| Instant::now() >= d)
        };
        if aborted() {
            return Err("peer RPC deadline exceeded".to_owned());
        }
        let window_start_ms = governance_window_start_ms(cut_ms, window_ms);
        let window_end_ms = (cut_ms.div_euclid(60_000) + 1).saturating_mul(60_000);

        // Phase 1: prefer shared read lock (zero writer blocking!) when no expiry/prune is pending;
        // omit redundant per-metric label sketches from `churn_scopes` since `exact_compact_metrics`
        // already carries compact Base64 sketches for every `(scope, metric, label)`.
        let include_exact = projection != Some(GovernanceProjection::Summary);
        let include_metric_label_sketches = !include_exact;
        let (summary, scope_blocks, mut fast_initial, continuous_since_ms) = {
            let ro = {
                let card = product.cardinality.read();
                card.can_capture_governance_read_only().then(|| {
                    card.capture_compact_governance_read_only(
                        window_ms,
                        window_start_ms,
                        window_end_ms,
                        include_exact,
                        include_metric_label_sketches,
                        filter,
                    )
                })
            };
            match ro {
                Some(captured) => captured,
                None => {
                    let mut card = product.cardinality.write();
                    card.capture_compact_governance_mut(
                        window_ms,
                        window_start_ms,
                        window_end_ms,
                        include_exact,
                        include_metric_label_sketches,
                        filter,
                    )
                }
            }
        };
        if aborted() {
            return Err("peer RPC deadline exceeded".to_owned());
        }

        // Phase 2: short pool read lock to verify all referenced tablets and clone directories only
        // for scopes that require streaming scans.
        let mut all_tablets: BTreeSet<TabletId> = BTreeSet::new();
        let mut scan_tablets: BTreeSet<TabletId> = BTreeSet::new();
        for (scope, blocks) in &scope_blocks {
            let refs = blocks.referenced_tablets();
            if !fast_initial.contains_key(scope) {
                scan_tablets.extend(refs.iter().copied());
            }
            all_tablets.extend(refs);
        }
        let mut present_tablets: BTreeSet<TabletId> = BTreeSet::new();
        let mut tablet_dirs: BTreeMap<
            TabletId,
            Arc<hourwing_tablet_contract::series::ReplicaSeriesDirectory>,
        > = BTreeMap::new();
        if !all_tablets.is_empty() {
            if let Ok((_, node)) = self.product_node() {
                let pool = node.pool.read();
                for tid in all_tablets {
                    if let Ok((_, _, dir, _)) = pool.primary_resolve_snapshot(tid) {
                        present_tablets.insert(tid);
                        if scan_tablets.contains(&tid) {
                            tablet_dirs.insert(tid, dir);
                        }
                    }
                }
            }
        }
        if aborted() {
            return Err("peer RPC deadline exceeded".to_owned());
        }

        // Phase 3: completely off-lock compact aggregation (O(1) fast path when verified; streaming scan otherwise).
        let mut compact_metrics = Vec::new();
        let mut incomplete_scopes: BTreeSet<u32> = BTreeSet::new();
        let mut check_cancel = || aborted();
        for (scope, blocks) in &scope_blocks {
            if blocks.budget_incomplete {
                incomplete_scopes.insert(scope.0);
            }
            let all_dirs_present = blocks
                .referenced_tablets()
                .iter()
                .all(|tid| present_tablets.contains(tid));
            if all_dirs_present {
                if let Some(fast_entries) = fast_initial.remove(scope) {
                    compact_metrics.extend(fast_entries);
                    continue;
                }
            }
            let (entries, missing) = build_compact_metrics_for_scope_streaming(
                *scope,
                blocks,
                &tablet_dirs,
                &mut check_cancel,
            )?;
            if missing {
                incomplete_scopes.insert(scope.0);
            }
            compact_metrics.extend(entries);
        }
        drop(tablet_dirs);
        Ok((
            summary,
            compact_metrics,
            scope_blocks,
            incomplete_scopes.into_iter().collect(),
            continuous_since_ms,
        ))
    }

    /// Executes Round-2 compact cross-primary refinement locally against cached `ScopeWindowBlocks`.
    fn run_local_compact_refine(
        &self,
        scope_blocks: &BTreeMap<ScopeId, cardinality::governance::ScopeWindowBlocks>,
        queries: &[cardinality::governance::CompactMetricRefineQuery],
        cancel: Option<&crate::peer_rpc::StreamCancel>,
        deadline: Option<Instant>,
    ) -> Result<Vec<cardinality::governance::CompactMetricRefineResult>, String> {
        use cardinality::governance::refine_compact_metrics_from_blocks;
        let aborted = || {
            cancel.is_some_and(crate::peer_rpc::StreamCancel::is_cancelled)
                || deadline.is_some_and(|d| Instant::now() >= d)
        };
        if aborted() {
            return Err("peer RPC deadline exceeded".to_owned());
        }
        let mut needed_tablets: BTreeSet<TabletId> = BTreeSet::new();
        for q in queries {
            if let Some(blocks) = scope_blocks.get(&ScopeId(q.scope_id)) {
                for &(tid, _) in blocks.created_blocks.keys() {
                    needed_tablets.insert(tid);
                }
            }
        }
        let mut tablet_dirs: BTreeMap<
            TabletId,
            Arc<hourwing_tablet_contract::series::ReplicaSeriesDirectory>,
        > = BTreeMap::new();
        if !needed_tablets.is_empty() {
            if let Ok((_, node)) = self.product_node() {
                let pool = node.pool.read();
                for tid in needed_tablets {
                    if let Ok((_, _, dir, _)) = pool.primary_resolve_snapshot(tid) {
                        tablet_dirs.insert(tid, dir);
                    }
                }
            }
        }
        let mut check_cancel = || aborted();
        refine_compact_metrics_from_blocks(scope_blocks, &tablet_dirs, queries, &mut check_cancel)
    }

    /// Direct compact unpaginated local snapshot for coordinator self-collection.
    #[allow(clippy::type_complexity)]
    fn local_cardinality_governance_compact(
        &self,
        product: &ProductRuntime,
        window_ms: i64,
        cut_ms: i64,
        filter: Option<&BTreeSet<ScopeId>>,
        cancel: Option<&crate::peer_rpc::StreamCancel>,
        deadline: Option<Instant>,
    ) -> Result<
        (
            cardinality::governance::NodeGovernanceSnapshot,
            BTreeMap<ScopeId, cardinality::governance::ScopeWindowBlocks>,
        ),
        String,
    > {
        use cardinality::governance::{GovernanceProjection, GOVERNANCE_RPC_PROTOCOL_V2};
        let (mut summary, compact_metrics, scope_blocks, incomplete_scopes, continuous_since_ms) =
            self.build_local_governance_compact_data(
                product,
                window_ms,
                cut_ms,
                Some(GovernanceProjection::ExactAttributionPage),
                filter,
                cancel,
                deadline,
            )?;
        summary.accepted_version = Some(GOVERNANCE_RPC_PROTOCOL_V2);
        summary.cut_ms = Some(cut_ms);
        summary.continuous_since_ms = Some(continuous_since_ms);
        summary.exact_compact_metrics = Some(compact_metrics);
        if !incomplete_scopes.is_empty() {
            summary.exact_incomplete_scopes = Some(incomplete_scopes);
        }
        Ok((summary, scope_blocks))
    }

    /// Direct unpaginated local snapshot for coordinator self-collection (skips JSON pagination
    /// and snapshot cache while preserving exact cut, scope filtering, cancel, and deadline).
    #[allow(dead_code)]
    fn local_cardinality_governance_unpaginated(
        &self,
        product: &ProductRuntime,
        window_ms: i64,
        cut_ms: i64,
        filter: Option<&BTreeSet<ScopeId>>,
        cancel: Option<&crate::peer_rpc::StreamCancel>,
        deadline: Option<Instant>,
    ) -> Result<cardinality::governance::NodeGovernanceSnapshot, String> {
        use cardinality::governance::{
            GovernanceProjection, MetricBaselinePageEntry, GOVERNANCE_RPC_PROTOCOL_V2,
        };
        let (mut summary, baselines, created_tuples, incomplete_scopes, continuous_since_ms) = self
            .build_local_governance_v2_data(
                product,
                window_ms,
                cut_ms,
                Some(GovernanceProjection::ExactAttributionPage),
                filter,
                cancel,
                deadline,
            )?;
        summary.accepted_version = Some(GOVERNANCE_RPC_PROTOCOL_V2);
        summary.cut_ms = Some(cut_ms);
        summary.continuous_since_ms = Some(continuous_since_ms);
        if !baselines.is_empty() {
            summary.exact_baseline_page = Some(
                baselines
                    .into_iter()
                    .map(|((scope_id, metric), summary)| MetricBaselinePageEntry {
                        scope_id,
                        metric,
                        summary,
                    })
                    .collect(),
            );
        }
        if !created_tuples.is_empty() {
            summary.exact_created_page = Some(created_tuples);
        }
        if !incomplete_scopes.is_empty() {
            summary.exact_incomplete_scopes = Some(incomplete_scopes);
        }
        Ok(summary)
    }

    pub(crate) fn local_cardinality_governance_with_cancel(
        &self,
        req: cardinality::governance::CardinalityStatusRpcRequest,
        cancel: Option<&crate::peer_rpc::StreamCancel>,
        deadline: Option<Instant>,
    ) -> Result<cardinality::governance::NodeGovernanceSnapshot, String> {
        use cardinality::governance::{
            compute_scope_filter_hash, slice_governance_compact_pages_cancellable,
            slice_governance_v2_pages_cancellable, GovernanceProjection, NodeGovernanceSnapshot,
            GOVERNANCE_RPC_MAX_REQUEST_BYTES, GOVERNANCE_RPC_PROTOCOL_V2,
            GOVERNANCE_SNAPSHOT_TTL_MS,
        };
        let aborted = || {
            cancel.is_some_and(crate::peer_rpc::StreamCancel::is_cancelled)
                || deadline.is_some_and(|d| Instant::now() >= d)
        };
        if aborted() {
            return Err("peer RPC deadline exceeded".to_owned());
        }
        let req_bytes = serde_json::to_vec(&req)
            .map_err(|e| format!("encode governance request: {e}"))?
            .len();
        if req_bytes > GOVERNANCE_RPC_MAX_REQUEST_BYTES {
            return Err("peer request exceeds frame limit".to_owned());
        }
        let product = self.product().map_err(|e| e.message)?;
        let filter: Option<BTreeSet<ScopeId>> = req
            .scopes
            .as_ref()
            .map(|ids| ids.iter().copied().map(ScopeId).collect());

        // Legacy v1 request: return classic unpaginated summary without v2 fields.
        if req.protocol_version != Some(GOVERNANCE_RPC_PROTOCOL_V2) {
            let mut card = product.cardinality.write();
            return Ok(card.governance_snapshot(req.window_ms, filter.as_ref()));
        }

        let now_ms = i64::try_from(
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap_or_default()
                .as_millis(),
        )
        .unwrap_or(0);
        let scope_hash = compute_scope_filter_hash(req.scopes.as_deref());

        // Fast continuation page lookup (uses dedicated snapshot cache mutex, NEVER touches cardinality or pool locks!).
        if let Some(cursor) = &req.cursor {
            let mut cache = product.governance_snapshot_cache.lock();
            return cache.get_page(cursor, scope_hash, req.window_ms, req.cut_ms, now_ms);
        }

        // Batch cross-primary baseline existence lookup (dedicated cache mutex, NEVER touches cardinality lock).
        if req.projection == Some(GovernanceProjection::BaselineLookup) {
            if let Some(queries) = &req.baseline_queries {
                let mut cache = product.governance_snapshot_cache.lock();
                if let Some(snap_id) = req.snapshot_id {
                    if let Some(hits) = cache.lookup_baselines(snap_id, scope_hash, queries, now_ms)
                    {
                        return Ok(NodeGovernanceSnapshot {
                            enabled: true,
                            wall_ms: now_ms,
                            accepted_version: Some(GOVERNANCE_RPC_PROTOCOL_V2),
                            baseline_query_hits: Some(hits),
                            ..NodeGovernanceSnapshot::default()
                        });
                    }
                }
            }
        }

        // Round-2 cross-primary compact refinement (uses cached block bitmasks, never touches cardinality lock).
        if let Some(refine_queries) = &req.compact_refine_queries {
            let snap_id = req
                .snapshot_id
                .ok_or_else(|| "compact refine missing snapshot_id".to_owned())?;
            let scope_blocks = {
                let mut cache = product.governance_snapshot_cache.lock();
                cache.get_compact_blocks(snap_id, scope_hash, req.window_ms, req.cut_ms, now_ms)?
            };
            let results =
                self.run_local_compact_refine(&scope_blocks, refine_queries, cancel, deadline)?;
            return Ok(NodeGovernanceSnapshot {
                enabled: true,
                wall_ms: now_ms,
                accepted_version: Some(GOVERNANCE_RPC_PROTOCOL_V2),
                compact_refine_results: Some(results),
                ..NodeGovernanceSnapshot::default()
            });
        }

        let cut_ms = req.cut_ms.unwrap_or_else(|| (now_ms / 1000) * 1000);

        // Compact aggregated v2 mode (sub-MiB transfer, zero raw SeriesLabelTuple serialization).
        if req.compact_mode == Some(true) {
            let (summary, compact_metrics, scope_blocks, incomplete_scopes, continuous_since_ms) =
                self.build_local_governance_compact_data(
                    product,
                    req.window_ms,
                    cut_ms,
                    req.projection,
                    filter.as_ref(),
                    cancel,
                    deadline,
                )?;

            let snapshot_id = product.governance_snapshot_cache.lock().next_snapshot_id();
            let post_build_now_ms = i64::try_from(
                std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .unwrap_or_default()
                    .as_millis(),
            )
            .unwrap_or(now_ms);
            let expires_at_ms = post_build_now_ms.saturating_add(GOVERNANCE_SNAPSHOT_TTL_MS);

            let has_created = compact_metrics.iter().any(|m| m.created_series_count > 0);
            let mut check_cancel = || aborted();
            let (pages, total_wire_bytes, _) = slice_governance_compact_pages_cancellable(
                summary,
                compact_metrics,
                incomplete_scopes,
                cut_ms,
                continuous_since_ms,
                snapshot_id,
                scope_hash,
                req.window_ms,
                expires_at_ms,
                req.byte_budget,
                &mut check_cancel,
            )?;
            if aborted() {
                return Err("peer RPC deadline exceeded".to_owned());
            }
            let first_page = pages
                .first()
                .cloned()
                .ok_or_else(|| "empty governance compact page slice".to_owned())?;
            if pages.len() > 1 || has_created {
                let blocks_bytes: usize = scope_blocks.values().map(|b| b.approx_bytes()).sum();
                let blocks_arc = has_created.then(|| Arc::new(scope_blocks));
                let cache_pages = if pages.len() > 1 { pages } else { Vec::new() };
                let cache_bytes = if cache_pages.is_empty() {
                    blocks_bytes
                } else {
                    total_wire_bytes.saturating_add(blocks_bytes)
                };
                let evicted = {
                    let mut cache = product.governance_snapshot_cache.lock();
                    cache.insert_compact_with_size(
                        snapshot_id,
                        scope_hash,
                        req.window_ms,
                        cut_ms,
                        expires_at_ms,
                        cache_pages,
                        blocks_arc,
                        cache_bytes,
                        post_build_now_ms,
                    )?
                };
                drop(evicted);
            }
            return Ok(first_page);
        }

        // Legacy v2 path (preserved intact for older v2 coordinators that omit `compact_mode`).
        let (summary, baselines, created_tuples, incomplete_scopes, continuous_since_ms) = self
            .build_local_governance_v2_data(
                product,
                req.window_ms,
                cut_ms,
                req.projection,
                filter.as_ref(),
                cancel,
                deadline,
            )?;

        // Allocate snapshot_id and compute TTL AFTER build completes so build latency never consumes TTL.
        let snapshot_id = product.governance_snapshot_cache.lock().next_snapshot_id();
        let post_build_now_ms = i64::try_from(
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap_or_default()
                .as_millis(),
        )
        .unwrap_or(now_ms);
        let expires_at_ms = post_build_now_ms.saturating_add(GOVERNANCE_SNAPSHOT_TTL_MS);

        let mut check_cancel = || aborted();
        let (pages, total_wire_bytes, _) = slice_governance_v2_pages_cancellable(
            summary,
            baselines.clone(),
            created_tuples,
            incomplete_scopes,
            cut_ms,
            continuous_since_ms,
            snapshot_id,
            scope_hash,
            req.window_ms,
            expires_at_ms,
            req.byte_budget,
            &mut check_cancel,
        )?;
        if aborted() {
            return Err("peer RPC deadline exceeded".to_owned());
        }
        let first_page = pages
            .first()
            .cloned()
            .ok_or_else(|| "empty governance page slice".to_owned())?;
        if pages.len() > 1 {
            // Publish into dedicated cache BEFORE returning page 0 so we never issue an orphan cursor;
            // drop evicted snapshots OUTSIDE the mutex.
            let evicted = {
                let mut cache = product.governance_snapshot_cache.lock();
                cache.insert_with_size(
                    snapshot_id,
                    scope_hash,
                    req.window_ms,
                    cut_ms,
                    expires_at_ms,
                    pages,
                    baselines,
                    total_wire_bytes,
                    post_build_now_ms,
                )?
            };
            drop(evicted);
        }
        Ok(first_page)
    }

    pub(super) fn collect_cardinality_governance(
        &self,
        product: &ProductRuntime,
        window_ms: i64,
        window_secs: u64,
        scope_filter: Option<&BTreeSet<ScopeId>>,
        cancel: Option<&crate::peer_rpc::StreamCancel>,
    ) -> (
        Vec<cardinality::governance::NodeGovernanceSnapshot>,
        cardinality::governance::GovernanceCollectionReport,
        Option<cardinality::governance::ExactClusterAttribution>,
        cardinality::governance::GovernanceCoverage,
    ) {
        use cardinality::governance::{
            apply_compact_refine_results, build_cluster_exact_attribution_and_coverage,
            chunk_compact_refine_queries, classify_peer_governance_error,
            compact_entries_from_legacy_snapshot, filter_snapshot_scopes, plan_compact_refinement,
            refine_legacy_tuples_with_queries, CardinalityStatusRpcRequest,
            GovernanceCollectionReport, GovernanceProjection, NodeGovernanceSnapshot,
            PeerGovernanceFailureKind, PeerGovernanceOutcome, ScopeWindowBlocks,
            COMPACT_REFINE_BATCH_BUDGET_BYTES, GOVERNANCE_RPC_MAX_REQUEST_BYTES,
            GOVERNANCE_RPC_PROTOCOL_V2, GOVERNANCE_RPC_TARGET_PAGE_BYTES,
            MAX_GOVERNANCE_PAGES_PER_NODE,
        };

        let peer_ids: Vec<u64> = product.rpc.addresses().into_keys().collect();
        let timeout = Duration::from_millis(2500);
        let deadline = Instant::now() + timeout;
        let now_ms = i64::try_from(
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap_or_default()
                .as_millis(),
        )
        .unwrap_or(0);
        // Unified whole-second cut point T shared across every storage node in this request.
        let cut_ms = (now_ms / 1000) * 1000;
        let req = CardinalityStatusRpcRequest {
            window_ms,
            scopes: scope_filter.map(|set| set.iter().map(|s| s.0).collect()),
            protocol_version: Some(GOVERNANCE_RPC_PROTOCOL_V2),
            cut_ms: Some(cut_ms),
            projection: Some(GovernanceProjection::ExactAttributionPage),
            cursor: None,
            byte_budget: Some(GOVERNANCE_RPC_TARGET_PAGE_BYTES),
            snapshot_id: None,
            baseline_queries: None,
            compact_mode: Some(true),
            compact_refine_queries: None,
        };
        let req_oversized = serde_json::to_vec(&req)
            .map_or(true, |bytes| bytes.len() > GOVERNANCE_RPC_MAX_REQUEST_BYTES);

        let merge_page = |dst: &mut NodeGovernanceSnapshot, mut next: NodeGovernanceSnapshot| {
            dst.active_schemas.extend(next.active_schemas);
            dst.churn_scopes.extend(next.churn_scopes);
            if let Some(b) = next.exact_baseline_page.take() {
                dst.exact_baseline_page
                    .get_or_insert_with(Vec::new)
                    .extend(b);
            }
            if let Some(c) = next.exact_created_page.take() {
                dst.exact_created_page
                    .get_or_insert_with(Vec::new)
                    .extend(c);
            }
            if let Some(cm) = next.exact_compact_metrics.take() {
                dst.exact_compact_metrics
                    .get_or_insert_with(Vec::new)
                    .extend(cm);
            }
            if let Some(inc) = next.exact_incomplete_scopes.take() {
                dst.exact_incomplete_scopes
                    .get_or_insert_with(Vec::new)
                    .extend(inc);
            }
            dst.next_cursor = next.next_cursor;
        };

        let mut outcomes = Vec::with_capacity(peer_ids.len());
        let mut has_local = false;
        let mut remote_ids = Vec::new();
        for peer_id in peer_ids {
            if req_oversized {
                outcomes.push(PeerGovernanceOutcome::Failed {
                    cause: PeerGovernanceFailureKind::OversizedRequest,
                });
                continue;
            }
            if self.node_role.has_storage() && peer_id == product.rpc.id {
                has_local = true;
            } else {
                remote_ids.push(peer_id);
            }
        }

        // Run local self-collection and remote peer fanout CONCURRENTLY so local work never
        // starves remote peer deadlines, and local self-collection skips JSON pagination.
        enum NodeSource {
            Local,
            Remote(u64),
        }

        let (local_pair, remote_pairs) = std::thread::scope(|scope| {
            let mut handles = Vec::with_capacity(remote_ids.len());
            for peer_id in remote_ids {
                let rpc = product.rpc.clone();
                let req_clone = req.clone();
                let filter_clone = scope_filter.cloned();
                handles.push((
                    peer_id,
                    scope.spawn(move || {
                        if cancel.is_some_and(crate::peer_rpc::StreamCancel::is_cancelled) {
                            return PeerGovernanceOutcome::Failed {
                                cause: PeerGovernanceFailureKind::Timeout,
                            };
                        }
                        let remaining = deadline.saturating_duration_since(Instant::now());
                        if remaining.is_zero() {
                            return PeerGovernanceOutcome::Failed {
                                cause: PeerGovernanceFailureKind::Timeout,
                            };
                        }
                        match rpc.call_with_timeout::<_, NodeGovernanceSnapshot>(
                            peer_id,
                            peer_rpc::CARDINALITY_STATUS,
                            &req_clone,
                            remaining,
                        ) {
                            Ok(mut acc) => {
                                if let Some(filter) = filter_clone.as_ref() {
                                    filter_snapshot_scopes(&mut acc, filter);
                                }
                                // Only paginate if the peer explicitly echoed `accepted_version == Some(2)`.
                                // Legacy v1 peers omit `accepted_version`, preventing infinite v1 pagination loops.
                                let mut page_count = 1usize;
                                while acc.accepted_version == Some(GOVERNANCE_RPC_PROTOCOL_V2) {
                                    let Some(cursor) = acc.next_cursor.take() else {
                                        break;
                                    };
                                    if cancel
                                        .is_some_and(crate::peer_rpc::StreamCancel::is_cancelled)
                                    {
                                        return PeerGovernanceOutcome::Failed {
                                            cause: PeerGovernanceFailureKind::Timeout,
                                        };
                                    }
                                    if page_count >= MAX_GOVERNANCE_PAGES_PER_NODE {
                                        return PeerGovernanceOutcome::Failed {
                                            cause: PeerGovernanceFailureKind::OversizedResponse,
                                        };
                                    }
                                    let rem = deadline.saturating_duration_since(Instant::now());
                                    if rem.is_zero() {
                                        return PeerGovernanceOutcome::Failed {
                                            cause: PeerGovernanceFailureKind::Timeout,
                                        };
                                    }
                                    let mut page_req = req_clone.clone();
                                    page_req.cursor = Some(cursor);
                                    match rpc.call_with_timeout::<_, NodeGovernanceSnapshot>(
                                        peer_id,
                                        peer_rpc::CARDINALITY_STATUS,
                                        &page_req,
                                        rem,
                                    ) {
                                        Ok(mut page) => {
                                            if page.accepted_version
                                                != Some(GOVERNANCE_RPC_PROTOCOL_V2)
                                            {
                                                return PeerGovernanceOutcome::Failed {
                                                    cause: PeerGovernanceFailureKind::DecodeError,
                                                };
                                            }
                                            if let Some(filter) = filter_clone.as_ref() {
                                                filter_snapshot_scopes(&mut page, filter);
                                            }
                                            merge_page(&mut acc, page);
                                            page_count += 1;
                                        }
                                        Err(err) => {
                                            return PeerGovernanceOutcome::Failed {
                                                cause: classify_peer_governance_error(&err),
                                            };
                                        }
                                    }
                                }
                                if acc.enabled {
                                    PeerGovernanceOutcome::Complete(acc)
                                } else {
                                    PeerGovernanceOutcome::Disabled(acc)
                                }
                            }
                            Err(err) => {
                                let cause = classify_peer_governance_error(&err);
                                // Only `unknown peer RPC method` automatically falls back to legacy STATUS.
                                // Timeouts, oversized responses, busy peers, or disconnects keep their true cause.
                                if cause != PeerGovernanceFailureKind::Unsupported {
                                    return PeerGovernanceOutcome::Failed { cause };
                                }
                                let fallback_budget = deadline
                                    .saturating_duration_since(Instant::now())
                                    .min(Duration::from_millis(1500));
                                if fallback_budget.is_zero() {
                                    return PeerGovernanceOutcome::Failed { cause };
                                }
                                let Ok(status) = rpc.call_with_timeout::<_, serde_json::Value>(
                                    peer_id,
                                    peer_rpc::STATUS,
                                    &(),
                                    fallback_budget,
                                ) else {
                                    return PeerGovernanceOutcome::Failed { cause };
                                };
                                let mut active_by_scope_total = BTreeMap::new();
                                if let Some(map) = status
                                    .get("storage")
                                    .and_then(|s| s.get("active_series_by_scope"))
                                    .and_then(serde_json::Value::as_object)
                                {
                                    for (sid_str, val) in map {
                                        if let (Ok(sid), Some(cnt)) =
                                            (sid_str.parse::<u32>(), val.as_u64())
                                        {
                                            if filter_clone
                                                .as_ref()
                                                .is_none_or(|f| f.contains(&ScopeId(sid)))
                                            {
                                                active_by_scope_total.insert(sid, cnt);
                                            }
                                        }
                                    }
                                }
                                PeerGovernanceOutcome::FallbackActiveOnly {
                                    snapshot: NodeGovernanceSnapshot {
                                        enabled: false,
                                        active_by_scope_total,
                                        ..Default::default()
                                    },
                                    cause,
                                }
                            }
                        }
                    }),
                ));
            }

            let local_res: Option<(
                PeerGovernanceOutcome,
                Option<BTreeMap<ScopeId, ScopeWindowBlocks>>,
            )> = if has_local {
                Some(
                    match self.local_cardinality_governance_compact(
                        product,
                        window_ms,
                        cut_ms,
                        scope_filter,
                        cancel,
                        Some(deadline),
                    ) {
                        Ok((mut acc, blocks)) => {
                            if let Some(filter) = scope_filter {
                                filter_snapshot_scopes(&mut acc, filter);
                            }
                            let outcome = if acc.enabled {
                                PeerGovernanceOutcome::Complete(acc)
                            } else {
                                PeerGovernanceOutcome::Disabled(acc)
                            };
                            (outcome, Some(blocks))
                        }
                        Err(e) => {
                            let cause = classify_peer_governance_error(&std::io::Error::other(e));
                            (PeerGovernanceOutcome::Failed { cause }, None)
                        }
                    },
                )
            } else {
                None
            };

            let fetched: Vec<(u64, PeerGovernanceOutcome)> = handles
                .into_iter()
                .map(|(pid, h)| match h.join() {
                    Ok(outcome) => (pid, outcome),
                    Err(_) => (
                        pid,
                        PeerGovernanceOutcome::Failed {
                            cause: PeerGovernanceFailureKind::JoinError,
                        },
                    ),
                })
                .collect();
            (local_res, fetched)
        });

        let mut local_blocks: Option<BTreeMap<ScopeId, ScopeWindowBlocks>> = None;
        let mut snap_sources: Vec<NodeSource> =
            Vec::with_capacity(remote_pairs.len() + usize::from(local_pair.is_some()));
        if let Some((local_out, blocks)) = local_pair {
            local_blocks = blocks;
            if !matches!(local_out, PeerGovernanceOutcome::Failed { .. }) {
                snap_sources.push(NodeSource::Local);
            }
            outcomes.push(local_out);
        }
        for (pid, out) in remote_pairs {
            if !matches!(out, PeerGovernanceOutcome::Failed { .. }) {
                snap_sources.push(NodeSource::Remote(pid));
            }
            outcomes.push(out);
        }

        let (mut snapshots, mut report) = GovernanceCollectionReport::from_outcomes(outcomes);

        // Round-2 cross-primary compact refinement (ONLY triggered when established baselines span
        // multiple primaries and a node's local baseline is not already globally complete).
        let all_v2 = !snapshots.is_empty()
            && snapshots
                .iter()
                .all(|s| s.accepted_version == Some(GOVERNANCE_RPC_PROTOCOL_V2));
        let any_compact = all_v2 && snapshots.iter().any(|s| s.exact_compact_metrics.is_some());
        if all_v2
            && any_compact
            && !report.partial
            && report.failed_nodes == 0
            && report.active_only_nodes == 0
        {
            // Track which snapshots came from legacy v2 peers (for mixed-version cluster support).
            let mut is_legacy_v2 = vec![false; snapshots.len()];
            for (idx, snap) in snapshots.iter_mut().enumerate() {
                if snap.exact_compact_metrics.is_none() {
                    is_legacy_v2[idx] = true;
                    snap.exact_compact_metrics = Some(compact_entries_from_legacy_snapshot(snap));
                }
            }
            let refine_plan = plan_compact_refinement(&snapshots, window_secs, cut_ms);
            if !refine_plan.is_empty() {
                let mut refine_results: BTreeMap<
                    usize,
                    Result<
                        Vec<cardinality::governance::CompactMetricRefineResult>,
                        PeerGovernanceFailureKind,
                    >,
                > = BTreeMap::new();
                let mut remote_tasks = Vec::new();
                for (snap_idx, queries) in refine_plan {
                    if is_legacy_v2[snap_idx] {
                        let tuples = snapshots[snap_idx]
                            .exact_created_page
                            .as_deref()
                            .unwrap_or(&[]);
                        let res = refine_legacy_tuples_with_queries(tuples, &queries)
                            .map_err(|_| PeerGovernanceFailureKind::DecodeError);
                        refine_results.insert(snap_idx, res);
                        continue;
                    }
                    match snap_sources.get(snap_idx) {
                        Some(NodeSource::Local) => {
                            let res = match local_blocks.as_ref() {
                                Some(blocks) => self
                                    .run_local_compact_refine(
                                        blocks,
                                        &queries,
                                        cancel,
                                        Some(deadline),
                                    )
                                    .map_err(|e| {
                                        classify_peer_governance_error(&std::io::Error::other(e))
                                    }),
                                None => Err(PeerGovernanceFailureKind::Unknown),
                            };
                            refine_results.insert(snap_idx, res);
                        }
                        Some(NodeSource::Remote(pid)) => {
                            let snap_id = snapshots[snap_idx].snapshot_id;
                            remote_tasks.push((snap_idx, *pid, snap_id, queries));
                        }
                        None => {
                            refine_results
                                .insert(snap_idx, Err(PeerGovernanceFailureKind::Unknown));
                        }
                    }
                }

                if !remote_tasks.is_empty() {
                    let remote_refined: Vec<(
                        usize,
                        Result<
                            Vec<cardinality::governance::CompactMetricRefineResult>,
                            PeerGovernanceFailureKind,
                        >,
                    )> = std::thread::scope(|scope| {
                        let mut r_handles = Vec::with_capacity(remote_tasks.len());
                        for (snap_idx, peer_id, snap_id_opt, queries) in remote_tasks {
                            let rpc = product.rpc.clone();
                            let base_req = req.clone();
                            r_handles.push((
                                snap_idx,
                                scope.spawn(move || {
                                    let Some(snap_id) = snap_id_opt else {
                                        return Err(PeerGovernanceFailureKind::DecodeError);
                                    };
                                    let batches = chunk_compact_refine_queries(
                                        queries,
                                        COMPACT_REFINE_BATCH_BUDGET_BYTES,
                                    )
                                    .map_err(|_| PeerGovernanceFailureKind::OversizedRequest)?;
                                    let mut merged = Vec::new();
                                    for batch in batches {
                                        if cancel.is_some_and(
                                            crate::peer_rpc::StreamCancel::is_cancelled,
                                        ) {
                                            return Err(PeerGovernanceFailureKind::Timeout);
                                        }
                                        let rem =
                                            deadline.saturating_duration_since(Instant::now());
                                        if rem.is_zero() {
                                            return Err(PeerGovernanceFailureKind::Timeout);
                                        }
                                        let mut rreq = base_req.clone();
                                        rreq.snapshot_id = Some(snap_id);
                                        rreq.compact_refine_queries = Some(batch);
                                        let resp = rpc
                                            .call_with_timeout::<_, NodeGovernanceSnapshot>(
                                                peer_id,
                                                peer_rpc::CARDINALITY_STATUS,
                                                &rreq,
                                                rem,
                                            )
                                            .map_err(|e| classify_peer_governance_error(&e))?;
                                        if resp.accepted_version != Some(GOVERNANCE_RPC_PROTOCOL_V2)
                                        {
                                            return Err(PeerGovernanceFailureKind::DecodeError);
                                        }
                                        if let Some(items) = resp.compact_refine_results {
                                            merged.extend(items);
                                        }
                                    }
                                    Ok(merged)
                                }),
                            ));
                        }
                        r_handles
                            .into_iter()
                            .map(|(idx, h)| match h.join() {
                                Ok(res) => (idx, res),
                                Err(_) => (idx, Err(PeerGovernanceFailureKind::JoinError)),
                            })
                            .collect()
                    });
                    for (idx, res) in remote_refined {
                        refine_results.insert(idx, res);
                    }
                }

                for (snap_idx, res) in refine_results {
                    match res {
                        Ok(items) => {
                            if let Some(entries) =
                                snapshots[snap_idx].exact_compact_metrics.as_mut()
                            {
                                apply_compact_refine_results(entries, &items);
                            }
                        }
                        Err(cause) => {
                            report.partial = true;
                            report.failed_nodes = report.failed_nodes.saturating_add(1);
                            report.complete_nodes = report.complete_nodes.saturating_sub(1);
                            *report.failure_counts.entry(cause).or_default() += 1;
                        }
                    }
                }
            }
        }

        let (exact_attr, coverage) =
            build_cluster_exact_attribution_and_coverage(&snapshots, &report, window_secs, cut_ms);
        (snapshots, report, exact_attr, coverage)
    }

    pub(super) fn fetch_single_product_peer_status_with_routing(
        &self,
        product: &ProductRuntime,
        peer_id: u64,
    ) -> Option<(serde_json::Value, Option<PeerRoutingSnapshot>)> {
        if self.node_role.has_storage() && peer_id == product.rpc.id {
            if let Some((snap, applied_log_id, raft)) = self
                .control_plane
                .local_leader_status_and_routing(self.clock.now())
            {
                return Some((
                    json!({
                        "raft": raft,
                        "storage": self.product_storage_status(),
                    }),
                    Some((snap, applied_log_id)),
                ));
            }
            let raft = product
                .raft_status
                .as_ref()
                .map_or_else(|| json!(null), |f| f());
            return Some((
                json!({
                    "raft": raft,
                    "storage": self.product_storage_status(),
                }),
                None,
            ));
        }
        let mut reply = product
            .rpc
            .call_with_timeout::<_, serde_json::Value>(
                peer_id,
                peer_rpc::STATUS,
                &json!({ "include_routing_snapshot": true }),
                Duration::from_millis(1500),
            )
            .ok()?;
        let routing = reply.as_object_mut().and_then(|obj| {
            let state_val = obj.remove("routing_state")?;
            let log_id_val = obj.remove("routing_applied_log_id");
            let state: crate::control_plane::socket::RoutingState =
                serde_json::from_value(state_val).ok()?;
            let snap = Arc::new(state.snapshot().ok()?);
            let applied_log_id: Option<crate::control_plane::CpLogId> =
                log_id_val.and_then(|v| serde_json::from_value(v).ok());
            Some((snap, applied_log_id))
        });
        Some((reply, routing))
    }

    pub(super) fn collect_product_peer_statuses(
        &self,
        product: &ProductRuntime,
    ) -> BTreeMap<u64, Option<serde_json::Value>> {
        let peer_ids: Vec<u64> = product.rpc.addresses().into_keys().collect();
        let timeout = Duration::from_millis(1500);
        let mut results = BTreeMap::new();
        let mut remote_ids = Vec::new();
        for peer_id in peer_ids {
            if self.node_role.has_storage() && peer_id == product.rpc.id {
                let raft = product
                    .raft_status
                    .as_ref()
                    .map_or_else(|| json!(null), |f| f());
                results.insert(
                    peer_id,
                    Some(json!({
                        "raft": raft,
                        "storage": self.product_storage_status(),
                    })),
                );
            } else {
                remote_ids.push(peer_id);
            }
        }
        if !remote_ids.is_empty() {
            let fetched: Vec<(u64, Option<serde_json::Value>)> = std::thread::scope(|scope| {
                let mut handles = Vec::with_capacity(remote_ids.len());
                for peer_id in remote_ids {
                    let rpc = product.rpc.clone();
                    handles.push(scope.spawn(move || {
                        let reply = rpc
                            .call_with_timeout::<_, serde_json::Value>(
                                peer_id,
                                peer_rpc::STATUS,
                                &(),
                                timeout,
                            )
                            .ok();
                        (peer_id, reply)
                    }));
                }
                handles.into_iter().filter_map(|h| h.join().ok()).collect()
            });
            for (peer_id, reply) in fetched {
                results.insert(peer_id, reply);
            }
        }
        results
    }

    pub(crate) fn expansion_loads(&self) -> Result<BTreeMap<u64, u64>, String> {
        let (_, node) = self.product_node().map_err(|error| error.message)?;
        check_product_storage_health(&node.pool.read()).map_err(|error| error.message)?;
        let mut card = self
            .product()
            .map_err(|error| error.message)?
            .cardinality
            .write();
        card.expire();
        Ok(card.tablet_loads())
    }

    pub(crate) fn product_storage_status(&self) -> serde_json::Value {
        let (Ok(product), Ok((id, node))) = (self.product(), self.product_node()) else {
            return json!(null);
        };
        let (fences, poisoned, identity_paused, active_wal, closed_wals, inspection_us) = {
            let pool = node.pool.read();
            let started = Instant::now();
            let fences: Vec<_> = pool
                .tablet_fences()
                .map(|(_, fence)| {
                    (
                        fence.tablet_id.0,
                        fence.installed_epoch.0,
                        fence.role.as_str(),
                        fence.durable_seq.0,
                        fence.committed_seq.0,
                        fence.checkpoint_cut_seq.0,
                    )
                })
                .collect();
            (
                fences,
                pool.is_poisoned(),
                pool.identity_paused(),
                pool.active_wal_segment_seq(),
                pool.closed_wal_segments().len(),
                started.elapsed().as_micros(),
            )
        };
        let tablets: Vec<_> = fences
            .into_iter()
            .map(|(tablet, epoch, role, durable, committed, cut)| {
                json!({"tablet": tablet, "epoch": epoch, "role": role, "durable": durable,
                "committed": committed, "checkpoint_cut": cut})
            })
            .collect();
        let maintenance = *product.maintenance.lock();
        let (active_series, active_series_by_scope) = {
            let mut card = product.cardinality.write();
            card.expire();
            let total = card.active_series_total();
            product.maintenance_backlog.update_active_series(total);
            (total, card.active_series_by_scope())
        };
        let m = self.metrics_snapshot();
        json!({
            "node": id.0,
            "identity_paused": identity_paused,
            "role": self.node_role.as_str(),
            "pid": std::process::id(),
            "uptime_seconds": self.uptime_seconds(),
            "rss_bytes": Self::process_resident_memory_bytes(),
            "host": Self::host_hardware_info(),
            "active_series": active_series,
            "active_series_by_scope": active_series_by_scope,
            "retention_period_ms": self.retention_period_ms(),
            "self_monitoring": self.config.self_monitoring.enabled,
            "directory": self.config.cluster_dir,
            "tablets": tablets,
            "poisoned": poisoned,
            "active_wal_segment": active_wal,
            "closed_wal_segments": closed_wals,
            "disk": product.local_disk.as_ref().map(|d| d.status_json()),
            "inspect_pool_lock_us": inspection_us,
            "maintenance": maintenance,
            "repair": product.repair.status(),
            "primary_write": product.writes.status(),
            "latency": crate::latency::summary(),
            "metrics": {
                "write_requests": m.write_requests,
                "write_errors": m.write_errors,
                "write_rejected": m.write_rejected,
                "samples_ingested": m.samples_ingested,
                "query_requests": m.query_requests,
                "query_errors": m.query_errors,
                "pushdown_queries_executed": m.pushdown_queries_executed,
                "fallback_queries_executed": m.fallback_queries_executed,
            },
        })
    }

    pub(super) fn send_remote_product_write(
        rpc: &PeerRpc,
        nid: NodeId,
        subs: &[RoutedTabletWrite],
    ) -> ProductWriteResult {
        let sent = Instant::now();
        let frame = rpc
            .encode_raw_with(
                peer_rpc::PRIMARY_WRITE,
                wire::estimate_primary_writes_len(subs),
                |out, limit| wire::encode_primary_writes_into(subs, out, limit),
            )
            .map_err(|e| ClusterHttpError::unavailable(format!("primary RPC: {e}")))?;
        let reply = rpc
            .call_frame::<PrimaryReply>(nid.0, frame)
            .map_err(|e| ClusterHttpError::unavailable(format!("primary RPC: {e}")))?;
        reply.check_receipts(subs)?;
        Ok(reply.at_coordinator(nid, sent))
    }

    pub(crate) fn local_disk_critical(&self) -> bool {
        self.product
            .as_ref()
            .and_then(|p| p.local_disk.as_ref())
            .is_some_and(|d| d.is_critical())
    }

    pub(super) fn product_write(
        &self,
        nid: NodeId,
        subs: Vec<RoutedTabletWrite>,
    ) -> ProductWriteResult {
        let product = self.product()?;
        if nid.0 == product.rpc.id {
            if self.local_disk_critical() {
                return Err(ClusterHttpError::unavailable(
                    "storage node disk usage exceeded critical watermark",
                ));
            }
            let sent = Instant::now();
            Ok(product.writes.submit(subs)?.at_coordinator(nid, sent))
        } else {
            Self::send_remote_product_write(&product.rpc, nid, &subs)
        }
    }

    pub(super) fn ticket_lease(
        &self,
        group: ScopeGroupId,
        ticket: ReadExecutionTicket,
        product: &ProductRuntime,
    ) -> TicketLease {
        TicketLease {
            remaining_ns: ticket.deadline.0.saturating_sub(self.clock.now().0),
            queued_ns: 0,
            ticket: ProductReadTicket {
                generation: product.generation.clone(),
                group,
                ticket,
                rate_scope: None,
            },
        }
    }

    fn receive_replica_write(
        &self,
        from: NodeId,
        batch: Vec<ReplicateWrite>,
    ) -> Result<Vec<DurableReplica>, ClusterHttpError> {
        let (id, node) = self.product_node()?;
        // A zero-frame REPLICATE tests the authenticated Data lane only.
        // It produces no receipt and consumes no disk. A critical source
        // must still answer a reverse probe so it can be evacuated.
        if batch.is_empty() {
            return Ok(Vec::new());
        }
        if self.local_disk_critical() {
            return Err(ClusterHttpError::unavailable(
                "storage node disk usage exceeded critical watermark",
            ));
        }
        // The placement of an epoch never changes, so a cached snapshot that shows the epoch
        // can confirm it. A snapshot older than a frame's epoch is refreshed once.
        let placed = |snap: &RoutingTableSnapshot, item: &ReplicateWrite| {
            product_route(snap, item.group, item.tablet, item.epoch).is_ok_and(|route| {
                route.primary.node_id == from
                    && route.secondary.as_ref().is_some_and(|s| s.node_id == id)
            })
        };
        let behind = |snap: &RoutingTableSnapshot, item: &ReplicateWrite| {
            snap.group_topology(item.group).is_ok_and(|topology| {
                topology
                    .tablets()
                    .iter()
                    .any(|route| route.tablet_id == item.tablet && route.epoch < item.epoch)
            })
        };
        let mut snap = self.refresh_snapshot()?;
        if batch.iter().any(|item| behind(&snap, item)) {
            self.control_plane.invalidate_routing_cache();
            snap = self.refresh_snapshot()?;
        }
        let mut receipts = Vec::with_capacity(batch.len());
        let gate_wait = crate::latency::WAL_GATE.timer();
        let _wal = node.wal_gate.read();
        drop(gate_wait);
        // Check placement and verify steady-state compact float series IDs under a shared
        // pool read lock so `node.pool.write()` only touches staging and WAL reservation.
        let placed_flags: Vec<bool> = batch.iter().map(|item| placed(&snap, item)).collect();
        let preverified_gens: Vec<Option<u64>> = {
            let pool_r = node.pool.read();
            batch
                .iter()
                .zip(&placed_flags)
                .map(|(item, &is_placed)| {
                    if !is_placed || !item.definitions.is_empty() || !item.exemplars.is_empty() {
                        return None;
                    }
                    let ReplicateSamples::CompactFloatVec { origin, rows, .. } = &item.rows else {
                        return None;
                    };
                    if origin.epoch == 0
                        || origin.epoch > item.epoch.0
                        || origin.tablet_seq != item.seq.0
                    {
                        return None;
                    }
                    let fence = pool_r.tablet_fence_state(item.tablet).ok()?;
                    if fence.role != TabletRole::Secondary
                        || fence.installed_epoch != item.epoch
                        || fence.fenced_epoch != item.epoch
                    {
                        return None;
                    }
                    let (dir, dir_gen) = pool_r.tablet_directory_with_gen(item.tablet).ok()?;
                    let mut verifier = dir.known_series_verifier(item.scope);
                    if rows.iter().all(|&(sid, _)| verifier.verify(sid).is_ok()) {
                        Some(dir_gen)
                    } else {
                        None
                    }
                })
                .collect()
        };
        let mut staged_inputs = Vec::with_capacity(batch.len());
        for ((item, is_placed), verified_dir_gen) in
            batch.into_iter().zip(placed_flags).zip(preverified_gens)
        {
            if !is_placed {
                staged_inputs.push((false, item.tablet, item.epoch, item.seq, None));
                continue;
            }
            let (samples, compact) = match item.rows {
                ReplicateSamples::CompactFloatVec {
                    timestamp_ms,
                    start_timestamp_ms,
                    origin,
                    rows,
                } if item.definitions.is_empty()
                    && item.exemplars.is_empty()
                    && (hourwing_tablet_store::COMPACT_FLOAT_MIN_BATCH
                        ..=hourwing_tablet_store::COMPACT_FLOAT_MAX_BATCH)
                        .contains(&rows.len()) =>
                {
                    (
                        Vec::new(),
                        Some((timestamp_ms, start_timestamp_ms, origin, rows)),
                    )
                }
                other => (other.into_timed_samples(), None),
            };
            staged_inputs.push((
                true,
                item.tablet,
                item.epoch,
                item.seq,
                Some(hourwing_tablet_store::PreVerifiedSecondaryFrame {
                    frame: TabletReplicateFrame {
                        tablet_id: item.tablet,
                        epoch: item.epoch,
                        scope_id: item.scope,
                        tablet_seq: item.seq,
                        sub_batch_id: item.id,
                        payload_sha256: item.digest,
                        // The primary sent this only after its own durable WAL receipt.
                        piggybacked_committed_seq: item.seq,
                        inline_series_defs: item.definitions,
                        samples,
                        exemplars: item.exemplars,
                    },
                    compact,
                    verified_dir_gen,
                }),
            ));
        }
        let (prepared, reservation, identity_paused) = {
            let wait = crate::latency::REPLICA_LOCK_WAIT.timer();
            let mut pool = node.pool.write();
            drop(wait);
            let _prepare = crate::latency::REPLICA_PREPARE.timer();
            check_product_storage_health(&pool)?;
            let mut frames = Vec::with_capacity(staged_inputs.len());
            for (is_placed, tablet, epoch, seq, frame_opt) in staged_inputs {
                let placement_valid = is_placed
                    && pool.tablet_fence_state(tablet).is_ok_and(|fence| {
                        fence.role == TabletRole::Secondary
                            && fence.installed_epoch == epoch
                            && fence.fenced_epoch == epoch
                    });
                // Zero is a negative receipt for a positive tablet sequence. Keep
                // the existing reply shape and the original position of every frame.
                receipts.push((
                    is_placed,
                    placement_valid,
                    seq,
                    DurableReplica {
                        tablet,
                        epoch,
                        durable: TabletSeq::ZERO,
                        committed: TabletSeq::ZERO,
                        identity_paused: false,
                    },
                ));
                if placement_valid {
                    if let Some(frame) = frame_opt {
                        frames.push(frame);
                    }
                }
            }
            let prepared = pool.prepare_verified_primary_batch_preverified(frames);
            // Record the WAL reservation before another group can acquire the pool.
            // Only a successful flush below can train the next prediction.
            let reservation = self
                .product
                .as_ref()
                .and_then(|product| product.writes.reserve_replica(from, &prepared));
            (prepared, reservation, pool.check_identity_pressure())
        };
        let outcome = match prepared {
            PreparedReplicateBatch::Immediate(outcome) => outcome,
            PreparedReplicateBatch::Pending {
                flush,
                tentative_results,
                wal_sync_ops,
            } => {
                // WAL encoding, write_all_at, and sync_data run completely outside `node.pool`.
                let flush_timer = crate::latency::REPLICA_FLUSH.timer();
                let started = Instant::now();
                let flush_result = if let Some(product) = &self.product {
                    product
                        .writes
                        .replica_flush(flush.replica_sample_count(), || flush.flush_durable())
                } else {
                    flush.flush_durable()
                };
                drop(flush_timer);
                if flush_result.is_ok() {
                    if let (Some(product), Some(replica)) = (&self.product, reservation) {
                        product.writes.note_replica_flush(replica, started);
                    }
                }
                let mut pool = node.pool.write();
                let outcome = pool.finish_prepared_replicate_batch(
                    tentative_results,
                    wal_sync_ops,
                    flush_result,
                );
                check_product_storage_health(&pool)?;
                outcome
            }
        };
        #[derive(Clone, Copy, Debug)]
        enum Rejection {
            Placement,
            Fence,
            Sequence,
            Storage,
            MissingResult,
        }
        // Keep just the first frame per cause. Do not format storage errors
        // (which can include request data) or log while holding the WAL gate.
        const CAUSES: usize = Rejection::MissingResult as usize + 1;
        let mut rejected = [None; CAUSES];
        let mut results = outcome.results.into_iter();
        let receipts = receipts
            .into_iter()
            .enumerate()
            .map(|(index, (is_placed, applied, seq, mut receipt))| {
                // Only frames admitted to the store have a result, including
                // rejected writes. Never advance the iterator for a skipped frame.
                let (reason, expected) = if applied {
                    match results.next() {
                        Some(Ok(ack)) => {
                            receipt.durable = ack.durable_seq;
                            receipt.committed = ack.visible_committed_seq;
                            receipt.identity_paused = identity_paused;
                            return receipt;
                        }
                        Some(Err(ContractError::NonContiguousTabletSeq {
                            expected_next, ..
                        })) => (Rejection::Sequence, Some(expected_next.0)),
                        Some(Err(_)) => (Rejection::Storage, None),
                        None => (Rejection::MissingResult, None),
                    }
                } else if is_placed {
                    (Rejection::Fence, None)
                } else {
                    (Rejection::Placement, None)
                };
                rejected[reason as usize].get_or_insert((
                    reason,
                    index,
                    receipt.tablet.0,
                    receipt.epoch.0,
                    seq.0,
                    expected,
                ));
                receipt
            })
            .collect();
        drop(_wal);
        static LAST: [AtomicU64; CAUSES] = [const { AtomicU64::new(0) }; CAUSES];
        for (reason, index, tablet, epoch, seq, expected) in rejected.into_iter().flatten() {
            if tracing::enabled!(tracing::Level::WARN)
                && crate::control_plane::sample_routing_rejection(&LAST[reason as usize])
            {
                tracing::warn!(
                    parent: None,
                    reason = ?reason,
                    primary = from.0,
                    secondary = id.0,
                    tablet,
                    epoch,
                    seq,
                    index,
                    expected,
                    "RF=2 replica frame rejected"
                );
            }
        }
        Ok(receipts)
    }

    pub(super) fn pin_product_read_views(
        &self,
        auth: &AuthorizedReadContext,
        snap: &RoutingTableSnapshot,
        TimeRange { min_ts, max_ts }: TimeRange,
        selection: &ReadSelection,
        cancel: Option<&Arc<AtomicBool>>,
        attempt: Option<&mut QueryAttempt>,
    ) -> Result<PinnedClusterRead, ClusterHttpError> {
        if cancel.is_some_and(|flag| flag.load(Ordering::Relaxed)) {
            return Err(ClusterHttpError::cancelled());
        }
        let fanout = hourwing_router::plan_query_fanout(
            auth,
            min_ts,
            max_ts,
            0,
            None,
            &QueryAstSummary::raw_selector(),
            PROMQL_PUSHDOWN_BUDGET_BYTES,
            snap,
        )
        .map_err(|e| {
            ClusterHttpError::from_client_error(e.to_client_response(auth.viewer_privilege()))
        })?;
        let product = self.product()?;
        let mut by_node: BTreeMap<NodeId, Vec<(usize, PlannedTabletRead, ReadRequest)>> =
            BTreeMap::new();
        let total_reads = fanout.tablet_reads.len();
        for (idx, planned) in fanout.tablet_reads.into_iter().enumerate() {
            let route = product_route(
                snap,
                planned.scope_group,
                planned.tablet_id,
                planned.watermark.epoch,
            )?;
            let seq = route
                .secondary
                .as_ref()
                .map_or(planned.watermark.committed_seq, |s| {
                    s.committed_seq.max(planned.watermark.committed_seq)
                });
            let request = ReadRequest {
                group: planned.scope_group,
                tablet: planned.tablet_id,
                minimum: ReadWatermark::new(planned.watermark.epoch, seq),
                scopes: planned.target_scopes.clone(),
                range: planned.effective_time_range,
                selection: selection.clone(),
                binary_reply: true,
            };
            by_node
                .entry(planned.target_node)
                .or_default()
                .push((idx, planned, request));
        }

        let trace = attempt.and_then(|a| a.routed(product.rpc.id, by_node.keys().copied()));
        // One coordinator limit across tablets, scopes and fanout workers.
        // Charge only the counters under the lock, never disk I/O or decoding.
        let inspection_budget = matches!(
            selection,
            ReadSelection::Definitions | ReadSelection::TimeBounds
        )
        .then(|| Arc::new(Mutex::new(StreamReadBudget::for_selection(selection))));
        let catalog = snap.catalog_version();
        let decode_peer_read = move |rpc: &PeerRpc,
                                     memory: &Arc<QueryMemory>,
                                     planned: &PlannedTabletRead,
                                     request: &ReadRequest,
                                     raw: &bytes::Bytes,
                                     inspection: Option<&Mutex<StreamReadBudget>>|
              -> Result<ReadReply, ClusterHttpError> {
            let target = planned.target_node;
            let rpc_error = |error: std::io::Error| {
                let error = query_rpc_error("committed read RPC", error);
                if error.message.strip_prefix("committed read RPC: ") == Some(COVERAGE_UNAVAILABLE)
                {
                    tracing::debug!(target: READ_TRACE, parent: None,
                        gateway = rpc.id, node = target.0, tablet = request.tablet.0,
                        requested_epoch = request.minimum.epoch.0, minimum = request.minimum.committed_seq.0,
                        catalog, fanout = total_reads, planned = planned.watermark.committed_seq.0,
                        fallback = planned.historical_fallback.is_some(),
                        export = matches!(request.selection, ReadSelection::Matched { engine: MatcherEngine::Export, .. }),
                        full_range = request.range.min_ts == i64::MIN && request.range.max_ts == i64::MAX,
                        "committed read plan rejected");
                }
                error
            };
            if wire::is_binary_read_reply(raw) {
                wire::decode_read_reply(raw, memory, inspection).map_err(|e| match e {
                    wire::ReadReplyError::Decode(message) => {
                        query_rpc_error("committed read RPC decode", message)
                    }
                    wire::ReadReplyError::Admission(error) => error,
                })
            } else {
                let mut reply: ReadReply = peer_rpc::decode_reply(raw).map_err(rpc_error)?;
                for view in &mut reply.views {
                    let mut held = memory.reservation();
                    held.add(vec_bytes(&view.series))?;
                    for series in &view.series {
                        if let Some(budget) = inspection {
                            budget
                                .lock()
                                .charge_series_and_labels(&series.definition.canonical_labels)?;
                        }
                        held.add(
                            label_bytes(&series.definition.canonical_labels)
                                + row_bytes(&series.rows),
                        )?;
                    }
                    view._retained = Some(held);
                }
                Ok(reply)
            }
        };

        let call_remote_node_reads = move |rpc: &PeerRpc,
                                           memory: &Arc<QueryMemory>,
                                           target: NodeId,
                                           items: Vec<(usize, PlannedTabletRead, ReadRequest)>,
                                           inspection: Option<&Mutex<StreamReadBudget>>,
                                           cancel: Option<&AtomicBool>|
              -> Result<
            Vec<(usize, PlannedTabletRead, Instant, ReadReply)>,
            ClusterHttpError,
        > {
            let log_coverage_rejection = |planned: &PlannedTabletRead, request: &ReadRequest| {
                tracing::debug!(target: READ_TRACE, parent: None,
                    gateway = rpc.id, node = target.0, tablet = request.tablet.0,
                    requested_epoch = request.minimum.epoch.0, minimum = request.minimum.committed_seq.0,
                    catalog, fanout = total_reads, planned = planned.watermark.committed_seq.0,
                    fallback = planned.historical_fallback.is_some(),
                    export = matches!(request.selection, ReadSelection::Matched { engine: MatcherEngine::Export, .. }),
                    full_range = request.range.min_ts == i64::MIN && request.range.max_ts == i64::MAX,
                    "committed read plan rejected");
            };
            let run_pipelined = |slice: Vec<(usize, PlannedTabletRead, ReadRequest)>| -> Result<
                Vec<(usize, PlannedTabletRead, Instant, ReadReply)>,
                ClusterHttpError,
            > {
                let requests: Vec<&ReadRequest> = slice.iter().map(|(_, _, req)| req).collect();
                let replies = rpc
                    .call_queries_pipelined(target.0, peer_rpc::READ, &requests, memory, cancel)
                    .map_err(|(fail_idx, error)| {
                        let error = query_rpc_error("committed read RPC", error);
                        if error.message.strip_prefix("committed read RPC: ")
                            == Some(COVERAGE_UNAVAILABLE)
                        {
                            if let Some((_, planned, request)) = slice.get(fail_idx) {
                                log_coverage_rejection(planned, request);
                            }
                        }
                        error
                    })?;
                let mut out = Vec::with_capacity(slice.len());
                for ((idx, planned, request), (sent, raw)) in slice.into_iter().zip(replies) {
                    let reply =
                        decode_peer_read(rpc, memory, &planned, &request, &raw, inspection)?;
                    out.push((idx, planned, sent, reply));
                }
                Ok(out)
            };

            if items.len() <= 1 {
                return run_pipelined(items);
            }

            let mut out = Vec::with_capacity(items.len());
            let mut remaining = items;
            while !remaining.is_empty() {
                if cancel.is_some_and(|flag| flag.load(Ordering::Relaxed)) {
                    return Err(ClusterHttpError::cancelled());
                }
                let run_len = {
                    let first_req = &remaining[0].2;
                    remaining
                        .iter()
                        .take(wire::MAX_READ_BATCH_TARGETS)
                        .take_while(|(_, _, req)| {
                            req.scopes == first_req.scopes
                                && req.range == first_req.range
                                && req.binary_reply == first_req.binary_reply
                        })
                        .count()
                };
                if run_len <= 1 {
                    let tail = remaining.split_off(1);
                    out.extend(run_pipelined(remaining)?);
                    remaining = tail;
                    continue;
                }
                let batch_req = ReadBatchRequest {
                    targets: remaining[..run_len]
                        .iter()
                        .map(|(_, _, req)| ReadBatchTarget {
                            group: req.group,
                            tablet: req.tablet,
                            minimum: req.minimum,
                        })
                        .collect(),
                    scopes: remaining[0].2.scopes.clone(),
                    range: remaining[0].2.range,
                    selection: remaining[0].2.selection.clone(),
                    binary_reply: remaining[0].2.binary_reply,
                };
                let sent = Instant::now();
                match rpc.call_query_with_cancel(
                    target.0,
                    peer_rpc::READ_BATCH,
                    &batch_req,
                    memory,
                    cancel,
                ) {
                    Ok(raw) => {
                        if !wire::is_binary_read_batch_reply(&raw) {
                            let err = match peer_rpc::decode_reply::<()>(raw.as_ref()) {
                                Err(err) => err,
                                Ok(()) => std::io::Error::new(
                                    std::io::ErrorKind::InvalidData,
                                    "unexpected non-binary read batch reply",
                                ),
                            };
                            if matches!(
                                err.to_string().as_str(),
                                "unknown peer RPC method" | "unknown data-plane RPC"
                            ) {
                                out.extend(run_pipelined(remaining)?);
                                return Ok(out);
                            }
                            return Err(query_rpc_error("committed read RPC", err));
                        }
                        let decoded =
                            wire::decode_read_batch_reply(&raw, run_len, memory, inspection)
                                .map_err(|e| match e {
                                    wire::ReadReplyError::Decode(message) => {
                                        query_rpc_error("committed read RPC decode", message)
                                    }
                                    wire::ReadReplyError::Admission(error) => error,
                                })?;
                        match decoded {
                            wire::DecodedReadBatch::Replies(replies) => {
                                if replies.is_empty() {
                                    // First tablet alone exceeded batch soft cap: fall back cleanly
                                    // to per-tablet pipelined READ(9) without risking outbound cap.
                                    out.extend(run_pipelined(remaining)?);
                                    return Ok(out);
                                }
                                let completed = replies.len();
                                let tail = remaining.split_off(completed);
                                for ((idx, planned, _), reply) in remaining.into_iter().zip(replies)
                                {
                                    out.push((idx, planned, sent, reply));
                                }
                                remaining = tail;
                            }
                            wire::DecodedReadBatch::TabletError { index, message } => {
                                let error = query_rpc_error(
                                    "committed read RPC",
                                    std::io::Error::other(message),
                                );
                                if error.message.strip_prefix("committed read RPC: ")
                                    == Some(COVERAGE_UNAVAILABLE)
                                {
                                    if let Some((_, planned, request)) = remaining.get(index) {
                                        log_coverage_rejection(planned, request);
                                    }
                                }
                                return Err(error);
                            }
                        }
                    }
                    // Pre-READ_BATCH peer refuses RPC 39 before evaluating it: transparently
                    // downgrade to Phase 1B pipelined READ(9) with zero errors.
                    Err(e)
                        if matches!(
                            e.to_string().as_str(),
                            "unknown peer RPC method" | "unknown data-plane RPC"
                        ) =>
                    {
                        out.extend(run_pipelined(remaining)?);
                        return Ok(out);
                    }
                    Err(e) => return Err(query_rpc_error("committed read RPC", e)),
                }
            }
            Ok(out)
        };

        // Fan out distinct storage nodes in parallel, pipelining per-node READ(9) streams
        // over each target peer's shared Link under PeerRpc's per-link token cap.
        let run_node_reads = |target: NodeId,
                              items: Vec<(usize, PlannedTabletRead, ReadRequest)>|
         -> Result<
            Vec<(usize, PlannedTabletRead, Instant, ReadReply)>,
            ClusterHttpError,
        > {
            let timer = trace.as_deref().and_then(|t| t.node(target));
            let mut permit_time = Duration::ZERO;
            let out = if target.0 == product.rpc.id {
                let mut out = Vec::with_capacity(items.len());
                for (idx, planned, request) in items {
                    if cancel.is_some_and(|flag| flag.load(Ordering::Relaxed)) {
                        return Err(ClusterHttpError::cancelled());
                    }
                    let sent = Instant::now();
                    let scope = request.scopes.first().copied().unwrap_or(ScopeId::DEFAULT);
                    let _read_permit = product
                        .scheduler
                        .acquire_local_read_with_cancel(
                            scope,
                            Some(Instant::now() + Duration::from_secs(10)),
                            cancel.map(Arc::as_ref),
                        )
                        .map_err(|msg| {
                            if msg == "query cancelled" {
                                ClusterHttpError::cancelled()
                            } else {
                                ClusterHttpError::timeout()
                            }
                        })?;
                    if timer.is_some() {
                        // Includes uncontended acquisition overhead, not just queue wait.
                        permit_time += sent.elapsed();
                    }
                    let reply = self.receive_read_with_budget_and_cancel(
                        product.rpc.id,
                        request,
                        inspection_budget.as_deref(),
                        cancel.map(Arc::as_ref),
                    )?;
                    out.push((idx, planned, sent, reply));
                }
                out
            } else {
                call_remote_node_reads(
                    &product.rpc,
                    &self.query_memory,
                    target,
                    items,
                    inspection_budget.as_deref(),
                    cancel.map(Arc::as_ref),
                )?
            };
            if let (Some(timer), Some(first)) = (timer, out.first()) {
                timer.read(
                    first.2,
                    out.len(),
                    (target.0 == product.rpc.id).then_some(permit_time),
                );
            }
            Ok(out)
        };

        let mut ordered: Vec<Option<(PlannedTabletRead, Instant, ReadReply)>> =
            (0..total_reads).map(|_| None).collect();
        if by_node.len() <= 1 {
            for (target, items) in by_node {
                for (idx, planned, sent, reply) in run_node_reads(target, items)? {
                    ordered[idx] = Some((planned, sent, reply));
                }
            }
        } else {
            let mut local_bucket = by_node.remove(&NodeId(product.rpc.id));
            let mut remote_iter = by_node.into_iter();
            let first_remote = if local_bucket.is_none() {
                remote_iter.next()
            } else {
                None
            };
            let remote_tasks: Vec<_> = remote_iter
                .map(|(target, items)| {
                    let timer = trace.as_deref().and_then(|t| t.node(target)).cloned();
                    let rpc = product.rpc.clone();
                    let memory = self.query_memory.clone();
                    let inspection_budget = inspection_budget.clone();
                    let cancel = cancel.cloned();
                    move || -> Result<Vec<(usize, PlannedTabletRead, Instant, ReadReply)>, ClusterHttpError> {
                        let out = call_remote_node_reads(
                            &rpc,
                            &memory,
                            target,
                            items,
                            inspection_budget.as_deref(),
                            cancel.as_deref(),
                        )?;
                        if let (Some(timer), Some(first)) = (timer, out.first()) {
                            timer.read(first.2, out.len(), None);
                        }
                        Ok(out)
                    }
                })
                .collect();
            let (first_res, rest_res) = product
                .fanout
                .execute(
                    || {
                        if let Some(items) = local_bucket.take() {
                            run_node_reads(NodeId(product.rpc.id), items)
                        } else if let Some((target, items)) = first_remote {
                            run_node_reads(target, items)
                        } else {
                            Ok(Vec::new())
                        }
                    },
                    remote_tasks,
                )
                .map_err(|_| ClusterHttpError::internal("product read fanout worker panicked"))?;
            for (idx, planned, sent, reply) in first_res? {
                ordered[idx] = Some((planned, sent, reply));
            }
            for chunk in rest_res {
                for (idx, planned, sent, reply) in chunk? {
                    ordered[idx] = Some((planned, sent, reply));
                }
            }
        }

        if let Some(trace) = trace {
            trace.joined();
        }
        let mut views = Vec::new();
        let mut tickets = Vec::new();
        let mut budget = StreamReadBudget::for_selection(selection);
        let mut merge_by_origin = fanout.spans_promotion_switch;
        for (planned, sent, reply) in ordered.into_iter().flatten() {
            tickets.push(reply.lease.at_coordinator(planned.target_node, sent));
            merge_by_origin |= reply.has_label_aliases;
            for view in reply.views {
                for series in &view.series {
                    if inspection_budget.is_none() {
                        budget.charge_series_and_labels(&series.definition.canonical_labels)?;
                    }
                    budget.charge_samples(&series.rows)?;
                }
                views.push(view.pin(&planned, true));
            }
        }
        Ok(PinnedClusterRead {
            spans_promotion_switch: merge_by_origin,
            views,
            tickets,
        })
    }

    #[cfg(test)]
    fn receive_read(&self, request: ReadRequest) -> Result<ReadReply, ClusterHttpError> {
        self.receive_read_with_budget_and_cancel(self.product()?.rpc.id, request, None, None)
    }

    fn receive_read_with_budget_and_cancel(
        &self,
        gateway: u64,
        request: ReadRequest,
        inspection_budget: Option<&Mutex<StreamReadBudget>>,
        cancel: Option<&AtomicBool>,
    ) -> Result<ReadReply, ClusterHttpError> {
        if cancel.is_some_and(|flag| flag.load(Ordering::Relaxed)) {
            self.record_storage_read_cancelled_in_scan();
            return Err(ClusterHttpError::cancelled());
        }
        let (id, node) = self.product_node()?;
        let snapshot = self.refresh_snapshot()?;
        let base_budget = StreamReadBudget::for_selection(&request.selection);
        let inspect = matches!(
            request.selection,
            ReadSelection::Definitions | ReadSelection::TimeBounds
        );
        let stats_window =
            matches!(request.selection, ReadSelection::TimeBounds).then_some(request.range);
        if let Ok(product) = self.product() {
            product.writes.record_query();
        }
        let discovery = request.selection.is_discovery();
        let selection = request.selection.compile(request.range)?;
        self.read_tablet_with_shared_context(
            id,
            node,
            &snapshot,
            gateway,
            ReadBatchTarget {
                group: request.group,
                tablet: request.tablet,
                minimum: request.minimum,
            },
            &request.scopes,
            request.range,
            inspect,
            stats_window,
            discovery,
            selection.as_ref(),
            base_budget,
            inspection_budget,
            cancel,
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn read_tablet_with_shared_context(
        &self,
        id: NodeId,
        node: &StorageNode,
        snapshot: &RoutingTableSnapshot,
        gateway: u64,
        target: ReadBatchTarget,
        scopes: &[ScopeId],
        range: TimeRange,
        inspect: bool,
        stats_window: Option<TimeRange>,
        discovery: bool,
        selection: Option<&crate::runtime::read_selection::CompiledReadSelection>,
        mut budget: StreamReadBudget,
        inspection_budget: Option<&Mutex<StreamReadBudget>>,
        cancel: Option<&AtomicBool>,
    ) -> Result<ReadReply, ClusterHttpError> {
        let check_cancel = || -> Result<(), ClusterHttpError> {
            if cancel.is_some_and(|flag| flag.load(Ordering::Relaxed)) {
                self.record_storage_read_cancelled_in_scan();
                return Err(ClusterHttpError::cancelled());
            }
            Ok(())
        };
        check_cancel()?;
        const IN_FLIGHT_COMMIT_WAIT: Duration = Duration::from_millis(250);
        enum ReadPinOutcome<T> {
            Ready(T),
            WaitInFlightCommit,
        }

        let commit_wait_deadline = Instant::now() + IN_FLIGHT_COMMIT_WAIT;
        let mut waited = false;
        let (ticket, disk_views) = loop {
            check_cancel()?;
            let commit_gen = node.commit_notify.current();
            let outcome = {
                let pool = node.pool.read();
                check_product_storage_health(&pool)?;
                let fence = pool
                    .tablet_fence_state(target.tablet)
                    .map_err(|e| ClusterHttpError::unavailable(e.to_string()))?;
                let Some(route) = active_primary(snapshot, target.group, id, fence) else {
                    return Err(ClusterHttpError::unavailable(
                        "read primary placement unavailable",
                    ));
                };
                let required = route
                    .secondary
                    .as_ref()
                    .map_or(target.minimum.committed_seq, |secondary| {
                        secondary.committed_seq.max(target.minimum.committed_seq)
                    });
                let cov = pool
                    .tablet_coverage(target.tablet)
                    .map_err(|e| ClusterHttpError::unavailable(e.to_string()))?;
                let current = fence.installed_epoch == target.minimum.epoch;
                let coverage = (current && fence.committed_seq >= required)
                    .then(|| cov.evaluate_query(fence.committed_seq, range));
                if !matches!(coverage, Some(CoverageCheck::Complete)) {
                    if fence.installed_epoch == target.minimum.epoch
                        && fence.committed_seq < required
                        && fence.durable_seq >= required
                        && Instant::now() < commit_wait_deadline
                    {
                        ReadPinOutcome::WaitInFlightCommit
                    } else {
                        // Copy the rejecting state under one guard. A later heartbeat or commit
                        // may already describe a different prefix when the event is written.
                        let installed_epoch = fence.installed_epoch.0;
                        let committed = fence.committed_seq.0;
                        let durable = fence.durable_seq.0;
                        let manifest = cov.committed_seq.0;
                        let left = commit_wait_deadline.saturating_duration_since(Instant::now());
                        drop(pool);
                        let reason = if !current {
                            "epoch_mismatch"
                        } else if committed < required.0 {
                            if durable < required.0 {
                                "not_durable"
                            } else {
                                "commit_deadline"
                            }
                        } else {
                            "coverage"
                        };
                        let check = match coverage {
                            None => "not_checked",
                            Some(CoverageCheck::WatermarkLagging { .. }) => "watermark_lagging",
                            Some(CoverageCheck::Gap(_)) => "history_gap",
                            Some(CoverageCheck::Complete) => "complete",
                        };
                        tracing::debug!(target: READ_TRACE, parent: None,
                            gateway, node = id.0, tablet = target.tablet.0,
                            requested_epoch = target.minimum.epoch.0, minimum = target.minimum.committed_seq.0,
                            catalog = snapshot.catalog_version(), installed_epoch,
                            secondary = route.secondary.as_ref().map(|s| s.committed_seq.0),
                            required = required.0, committed, durable, manifest,
                            coverage = check, reason, waited,
                            budget_us = IN_FLIGHT_COMMIT_WAIT.as_micros() as u64,
                            remaining_us = left.as_micros() as u64, expired = left.is_zero(),
                            "committed read coverage rejected");
                        return Err(ClusterHttpError::unavailable(COVERAGE_UNAVAILABLE));
                    }
                } else {
                    let leases = node.leases.read();
                    let ticket = leases
                        .get(&target.tablet)
                        .ok_or_else(|| ClusterHttpError::unavailable("read lease missing"))?
                        .check_before_read(
                            target.minimum.epoch,
                            fence.committed_seq,
                            Some(required),
                            self.clock.as_ref(),
                        )
                        .map_err(|e| ClusterHttpError::unavailable(e.to_string()))?;
                    let views = scopes
                        .iter()
                        .copied()
                        .map(|scope| {
                            let view = match selection {
                                Some(selection) => pool
                                    .open_selected_read_view(
                                        target.tablet,
                                        scope,
                                        ticket.watermark,
                                        selection.windows(),
                                    )
                                    .map(|view| PrimaryDiskRead::Selected(scope, view)),
                                None if inspect => pool
                                    .open_inspection_read(
                                        target.tablet,
                                        scope,
                                        ticket.watermark,
                                        stats_window,
                                    )
                                    .map(|pin| PrimaryDiskRead::Inspection(scope, pin)),
                                None => pool
                                    .open_read_view(target.tablet, scope, ticket.watermark)
                                    .map(PrimaryDiskRead::FullDirectory),
                            };
                            view.map_err(|e| ClusterHttpError::unavailable(e.to_string()))
                        })
                        .collect::<Result<Vec<_>, _>>()?;
                    ReadPinOutcome::Ready((ticket, views))
                }
            };
            match outcome {
                ReadPinOutcome::Ready(pinned) => break pinned,
                ReadPinOutcome::WaitInFlightCommit => {
                    waited = true;
                    check_cancel()?;
                    let wait_cap = if cancel.is_some() {
                        commit_wait_deadline.min(Instant::now() + Duration::from_millis(25))
                    } else {
                        commit_wait_deadline
                    };
                    let _ = node.commit_notify.wait_until(commit_gen, wait_cap);
                }
            }
        };

        let mut views = Vec::new();
        let mut has_label_aliases = false;
        for disk in disk_views {
            check_cancel()?;
            let mut held = self.query_memory.reservation();
            let mut series = Vec::new();
            let scope = match disk {
                PrimaryDiskRead::Inspection(scope, pin) => {
                    views.push(PeerView::inspect(
                        &self.query_memory,
                        scope,
                        ticket.watermark,
                        pin,
                        |bytes| match inspection_budget {
                            Some(shared) => shared.lock().charge_series_and_label_bytes(bytes),
                            None => budget.charge_series_and_label_bytes(bytes),
                        },
                    )?);
                    continue;
                }
                PrimaryDiskRead::FullDirectory(disk) => {
                    // Keep definition-only status/count behavior.
                    for (idx, definition) in disk.visible_series().into_iter().enumerate() {
                        if idx & 255 == 0 {
                            check_cancel()?;
                        }
                        budget.charge_series_and_labels(&definition.canonical_labels)?;
                        let rows = disk
                            .query_series_samples(definition.series_id, range)
                            .map_err(|e| ClusterHttpError::unavailable(e.to_string()))?;
                        budget.charge_samples(&rows)?;
                        reserve_one(&mut series, &mut held)?;
                        held.add(label_bytes(&definition.canonical_labels) + row_bytes(&rows))?;
                        series.push(PeerSeries { definition, rows });
                    }
                    disk.scope_id()
                }
                PrimaryDiskRead::Selected(scope, disk) => {
                    has_label_aliases |= disk.has_label_aliases();
                    let selection = selection.ok_or_else(|| {
                        ClusterHttpError::internal("selected read missing its matchers")
                    })?;
                    let candidates = if discovery {
                        disk.label_candidates(&selection.label_terms())
                    } else {
                        disk.window_label_candidates(&selection.label_terms())
                    };
                    disk.visit_series_selected_with_stop(
                        selection.windows(),
                        candidates.as_deref(),
                        |def, windows| selection.matching_windows(&def.canonical_labels, windows),
                        || {
                            cancel
                                .is_some_and(|flag| flag.load(Ordering::Relaxed))
                                .then(|| {
                                    self.record_storage_read_cancelled_in_scan();
                                    ClusterHttpError::cancelled()
                                })
                        },
                        |e| ClusterHttpError::unavailable(e.to_string()),
                        |definition, rows| {
                            budget.charge_series_and_labels(&definition.canonical_labels)?;
                            budget.charge_samples(&rows)?;
                            reserve_one(&mut series, &mut held)?;
                            held.add(label_bytes(&definition.canonical_labels) + row_bytes(&rows))?;
                            series.push(PeerSeries {
                                definition: definition.clone(),
                                rows,
                            });
                            Ok(())
                        },
                    )?;
                    scope
                }
            };
            series.sort_unstable_by_key(|s| s.definition.series_id);
            views.push(PeerView {
                scope,
                watermark: ticket.watermark,
                series,
                stats: None,
                _retained: Some(held),
            });
        }
        check_cancel()?;
        let lease = self.ticket_lease(target.group, ticket, self.product()?);
        self.receive_verify(&lease.ticket)?;
        check_cancel()?;
        Ok(ReadReply {
            lease,
            views,
            has_label_aliases,
        })
    }

    #[cfg(test)]
    pub(super) fn override_read_batch_soft_cap(&self, cap: usize) -> ReadBatchSoftCapGuard {
        let key = self as *const Self as usize;
        TEST_READ_BATCH_SOFT_CAP.lock().insert(key, cap);
        ReadBatchSoftCapGuard(key)
    }

    fn read_batch_reply_soft_cap(&self) -> usize {
        #[cfg(test)]
        {
            let key = self as *const Self as usize;
            if let Some(&cap) = TEST_READ_BATCH_SOFT_CAP.lock().get(&key) {
                return cap;
            }
        }
        // PeerRpc::serve_budgeted sets conn_outbound_bytes = (query_bytes / 4).clamp(2 MiB, 32 MiB).
        // Capping each READ_BATCH reply at <= half of conn_outbound_bytes (1..8 MiB) prevents wide
        // Q2/Q3 or export batches from tripping PeerRpc's per-connection outbound cap.
        let conn_outbound = (self.config().memory.query_bytes() / 4).clamp(2 << 20, 32 << 20);
        (conn_outbound / 2).clamp(1 << 20, 8 << 20)
    }

    pub(super) fn receive_verify(
        &self,
        ticket: &ProductReadTicket,
    ) -> Result<(), ClusterHttpError> {
        self.receive_verify_batch(std::slice::from_ref(ticket))
    }

    fn receive_verify_batch(&self, tickets: &[ProductReadTicket]) -> Result<(), ClusterHttpError> {
        if tickets.is_empty() {
            return Ok(());
        }
        let (id, node) = self.product_node()?;
        let expected_gen = &self.product()?.generation;
        for ticket in tickets {
            if &ticket.generation != expected_gen {
                return Err(ClusterHttpError::unavailable("read primary restarted"));
            }
        }
        let route = crate::latency::VERIFY_ROUTING.timer();
        let snapshot = self.refresh_snapshot()?;
        drop(route);
        if tickets.iter().all(|t| t.rate_scope.is_none()) {
            if node.poisoned.load(Ordering::Acquire) {
                return Err(ClusterHttpError::unavailable(
                    "local storage is fail-stop poisoned",
                ));
            }
            let wait = crate::latency::VERIFY_LOCK_WAIT.timer();
            let leases = node.leases.read();
            drop(wait);
            for ticket in tickets {
                let fence = node
                    .fences
                    .get(ticket.ticket.tablet_id)
                    .ok_or_else(|| ClusterHttpError::unavailable("tablet fence unavailable"))?;
                if fence.tablet_id != ticket.ticket.tablet_id
                    || fence.role != TabletRole::Primary
                    || fence.installed_epoch != ticket.ticket.watermark.epoch
                    || fence.fenced_epoch != ticket.ticket.watermark.epoch
                {
                    return Err(ClusterHttpError::unavailable("local primary fence changed"));
                }
                leases
                    .get(&ticket.ticket.tablet_id)
                    .ok_or_else(|| ClusterHttpError::unavailable("primary lease missing"))?
                    .check_before_return(&ticket.ticket, self.clock.as_ref())
                    .map_err(|_| ClusterHttpError::unavailable("primary lease unavailable"))?;
                if active_primary_fields(
                    &snapshot,
                    ticket.group,
                    id,
                    fence.tablet_id,
                    fence.slot_range,
                    fence.role,
                    fence.installed_epoch,
                    fence.fenced_epoch,
                )
                .is_none()
                {
                    return Err(ClusterHttpError::unavailable(
                        "read primary placement changed",
                    ));
                }
            }
            return Ok(());
        }
        let wait = crate::latency::VERIFY_LOCK_WAIT.timer();
        let pool = node.pool.read();
        drop(wait);
        check_product_storage_health(&pool)?;
        for ticket in tickets {
            let fence = node.check_primary_ticket(&pool, &ticket.ticket, self.clock.as_ref())?;
            if active_primary(&snapshot, ticket.group, id, fence).is_none() {
                return Err(ClusterHttpError::unavailable(
                    "read primary placement changed",
                ));
            }
            if let Some((scope, range)) = ticket.rate_scope {
                self.verify_rate_scope(&snapshot, &pool, ticket, scope, range)?;
            }
        }
        Ok(())
    }

    #[cfg(test)]
    pub(super) fn verify_product_tickets(
        &self,
        tickets: &[PinnedReadTicket],
    ) -> Result<(), ClusterHttpError> {
        self.verify_product_tickets_with_cancel(tickets, None, None)
    }

    pub(super) fn verify_product_tickets_with_cancel(
        &self,
        tickets: &[PinnedReadTicket],
        cancel: Option<&Arc<AtomicBool>>,
        trace: Option<&query_attempt::Ordinary>,
    ) -> Result<(), ClusterHttpError> {
        if cancel.is_some_and(|flag| flag.load(Ordering::Relaxed)) {
            return Err(ClusterHttpError::cancelled());
        }
        let product = self.product()?;
        let mut local: Vec<&ProductReadTicket> = Vec::new();
        let mut remote: BTreeMap<NodeId, Vec<&ProductReadTicket>> = BTreeMap::new();
        for entry in tickets {
            let PinnedReadTicket::Product(node, ticket, _) = entry else {
                return Err(ClusterHttpError::internal("unexpected local read ticket"));
            };
            if node.0 == product.rpc.id {
                local.push(ticket);
            } else {
                remote.entry(*node).or_default().push(ticket);
            }
        }

        let local_timer = trace.and_then(|t| t.node(NodeId(product.rpc.id)));
        if remote.is_empty() {
            if !local.is_empty() {
                if cancel.is_some_and(|flag| flag.load(Ordering::Relaxed)) {
                    return Err(ClusterHttpError::cancelled());
                }
                let _verify = local_timer.map(|n| n.verify(local.len()));
                let owned: Vec<ProductReadTicket> = local.into_iter().cloned().collect();
                self.receive_verify_batch(&owned)?;
            }
        } else if remote.len() == 1 && local.is_empty() {
            for (node, batch) in remote {
                let _verify = trace
                    .and_then(|t| t.node(node))
                    .map(|n| n.verify(batch.len()));
                product
                    .rpc
                    .call_with_cancel::<_, ()>(
                        node.0,
                        peer_rpc::VERIFY_BATCH,
                        &batch,
                        cancel.map(Arc::as_ref),
                    )
                    .map_err(|e| query_rpc_error("read lease verification RPC", e))?;
            }
        } else {
            let mut tasks = Vec::with_capacity(remote.len());
            for (node, batch) in remote {
                let rpc = product.rpc.clone();
                let owned_batch: Vec<ProductReadTicket> = batch.into_iter().cloned().collect();
                let task_cancel = cancel.cloned();
                let timer = trace.and_then(|t| t.node(node)).cloned();
                tasks.push(move || {
                    let _verify = timer.as_ref().map(|n| n.verify(owned_batch.len()));
                    rpc.call_with_cancel::<_, ()>(
                        node.0,
                        peer_rpc::VERIFY_BATCH,
                        &owned_batch,
                        task_cancel.as_deref(),
                    )
                    .map_err(|e| query_rpc_error("read lease verification RPC", e))
                });
            }
            let (local_res, remote_res) = product
                .fanout
                .execute(
                    || {
                        if local.is_empty() {
                            Ok(())
                        } else if cancel.is_some_and(|flag| flag.load(Ordering::Relaxed)) {
                            Err(ClusterHttpError::cancelled())
                        } else {
                            let _verify = local_timer.map(|n| n.verify(local.len()));
                            let owned: Vec<ProductReadTicket> =
                                local.into_iter().cloned().collect();
                            self.receive_verify_batch(&owned)
                        }
                    },
                    tasks,
                )
                .map_err(|_| ClusterHttpError::internal("verify worker panicked"))?;
            let mut first_err = local_res.err();
            for res in remote_res {
                if first_err.is_none() {
                    first_err = res.err();
                }
            }
            if let Some(err) = first_err {
                return Err(err);
            }
        }

        let now = Instant::now();
        if tickets
            .iter()
            .any(|t| matches!(t, PinnedReadTicket::Product(_, _, deadline) if now >= *deadline))
        {
            return Err(ClusterHttpError::unavailable(
                "primary lease expired during distributed read",
            ));
        }
        Ok(())
    }

    #[cfg(test)]
    pub(crate) fn receive_product_rpc(
        &self,
        from: u64,
        method: u8,
        body: &[u8],
    ) -> Result<Vec<u8>, String> {
        self.product_rpc_response(from, method, body)
            .map(|bytes| bytes.to_vec())
    }

    pub(crate) fn product_rpc_response(
        &self,
        from: u64,
        method: u8,
        body: &[u8],
    ) -> Result<bytes::Bytes, String> {
        self.product_rpc_response_with_cancel(from, method, body, None)
    }

    pub(crate) fn product_rpc_response_with_cancel(
        &self,
        from: u64,
        method: u8,
        body: &[u8],
        cancel: Option<&peer_rpc::StreamCancel>,
    ) -> Result<bytes::Bytes, String> {
        use crate::control_plane::socket::parse;
        let cancel_flag = cancel.map(peer_rpc::StreamCancel::flag);
        let bytes = match method {
            peer_rpc::KNOWN_SERIES => {
                peer_rpc::reply(self.replica_knows_series(NodeId(from), body))
            }
            peer_rpc::REPLICATE => {
                let frames = if wire::is_binary_replicate(body) {
                    wire::decode_replicate_writes(body)?
                } else {
                    parse(body)?
                };
                peer_rpc::reply(
                    self.receive_replica_write(NodeId(from), frames)
                        .map_err(|e| e.message),
                )
            }
            peer_rpc::READ => {
                let req: ReadRequest = parse(body)?;
                return self.product_read_response_with_cancel(from, req, cancel);
            }
            peer_rpc::READ_BATCH => {
                let req: ReadBatchRequest = parse(body)?;
                return self.product_read_batch_response_with_cancel(from, req, cancel);
            }
            peer_rpc::METADATA_READ => {
                let (scope, metric): (ScopeId, Option<String>) = parse(body)?;
                peer_rpc::reply(Ok(self.local_metadata(scope, metric.as_deref())))
            }
            peer_rpc::METADATA_WRITE => {
                let (scope, updates) = parse(body)?;
                peer_rpc::reply(self.apply_local_metadata(scope, &updates))
            }
            peer_rpc::EXEMPLAR_READ => return self.reply_exemplars(parse(body)?),
            peer_rpc::READ_PARTIAL_RATE => {
                return self
                    .reply_rate_partial_with_cancel(parse(body)?, cancel_flag)
                    .map_err(|e| e.to_string())
            }
            peer_rpc::READ_WINDOW_NODE => {
                return self
                    .reply_node_window_with_cancel(parse(body)?, cancel_flag)
                    .map_err(|e| e.to_string())
            }
            peer_rpc::VERIFY => {
                peer_rpc::reply(self.receive_verify(&parse(body)?).map_err(|e| e.message))
            }
            peer_rpc::VERIFY_BATCH => {
                if cancel_flag.is_some_and(|flag| flag.load(Ordering::Relaxed)) {
                    self.record_storage_read_cancelled_pre_dispatch();
                    return Err("query cancelled".to_owned());
                }
                let tickets: Vec<ProductReadTicket> = parse(body)?;
                peer_rpc::reply(self.receive_verify_batch(&tickets).map_err(|e| e.message))
            }
            _ => return Err("unknown data-plane RPC".into()),
        };
        bytes.map(bytes::Bytes::from).map_err(|e| e.to_string())
    }

    pub(crate) fn product_read_response_with_cancel(
        &self,
        from: u64,
        req: ReadRequest,
        cancel: Option<&peer_rpc::StreamCancel>,
    ) -> Result<bytes::Bytes, String> {
        let cancel_flag = cancel.map(peer_rpc::StreamCancel::flag);
        let want_binary = req.binary_reply;
        let reply = self
            .receive_read_with_budget_and_cancel(from, req, None, cancel_flag)
            .map_err(|e| e.message)?;
        if cancel_flag.is_some_and(|flag| flag.load(Ordering::Relaxed)) {
            self.record_storage_read_cancelled_in_scan();
            return Err("query cancelled".to_owned());
        }
        let mut held = self.query_memory.reservation();
        let raw = if want_binary {
            wire::encode_read_reply(&reply, &mut held)
        } else {
            peer_rpc::reply(Ok(&reply))
        }
        .map_err(|e| e.to_string())?;
        held.bind(raw).map_err(|_| QUERY_BUSY.to_owned())
    }

    pub(crate) fn product_read_batch_response_with_cancel(
        &self,
        from: u64,
        req: ReadBatchRequest,
        cancel: Option<&peer_rpc::StreamCancel>,
    ) -> Result<bytes::Bytes, String> {
        let cancel_flag = cancel.map(peer_rpc::StreamCancel::flag);
        let check_cancel = || -> Result<(), String> {
            if cancel_flag.is_some_and(|flag| flag.load(Ordering::Relaxed)) {
                self.record_storage_read_cancelled_in_scan();
                return Err("query cancelled".to_owned());
            }
            Ok(())
        };
        check_cancel()?;
        if req.targets.is_empty() || req.targets.len() > wire::MAX_READ_BATCH_TARGETS {
            return Err("invalid read batch target count".to_owned());
        }
        if !req.binary_reply {
            return Err("read batch requires binary reply".to_owned());
        }
        let (id, node) = self.product_node().map_err(|e| e.message)?;
        let snapshot = self.refresh_snapshot().map_err(|e| e.message)?;
        let base_budget = StreamReadBudget::for_selection(&req.selection);
        let inspect = matches!(
            req.selection,
            ReadSelection::Definitions | ReadSelection::TimeBounds
        );
        let stats_window = matches!(req.selection, ReadSelection::TimeBounds).then_some(req.range);
        if let Ok(product) = self.product() {
            product.writes.record_query();
        }
        let discovery = req.selection.is_discovery();
        let compiled = req.selection.compile(req.range).map_err(|e| e.message)?;
        let soft_cap = self.read_batch_reply_soft_cap();

        let mut held = self.query_memory.reservation();
        let mut out = wire::begin_read_batch_reply(&mut held).map_err(|_| QUERY_BUSY.to_owned())?;
        let mut completed = 0usize;

        for (idx, target) in req.targets.into_iter().enumerate() {
            check_cancel()?;
            if idx > 0 && out.len() >= soft_cap {
                break;
            }
            match self.read_tablet_with_shared_context(
                id,
                node,
                &snapshot,
                from,
                target,
                &req.scopes,
                req.range,
                inspect,
                stats_window,
                discovery,
                compiled.as_ref(),
                base_budget,
                None,
                cancel_flag,
            ) {
                Ok(reply) => {
                    check_cancel()?;
                    let before_len = out.len();
                    let encode_res =
                        wire::append_read_batch_reply_entry(&mut out, &reply, &mut held);
                    drop(reply);
                    encode_res.map_err(|e| e.to_string())?;
                    if out.len() > soft_cap {
                        out.truncate(before_len);
                        if idx == 0 {
                            completed = 0;
                        }
                        break;
                    }
                    completed += 1;
                }
                Err(err) if err.error_type == "cancelled" => {
                    return Err("query cancelled".to_owned());
                }
                Err(err) if err.message == QUERY_BUSY => {
                    return Err(QUERY_BUSY.to_owned());
                }
                Err(err) => {
                    drop(out);
                    drop(held);
                    let mut err_held = self.query_memory.reservation();
                    let encoded =
                        wire::encode_read_batch_tablet_error(idx, &err.message, &mut err_held)
                            .map_err(|_| QUERY_BUSY.to_owned())?;
                    return err_held.bind(encoded).map_err(|_| QUERY_BUSY.to_owned());
                }
            }
        }
        check_cancel()?;
        wire::finish_read_batch_reply(&mut out, completed);
        held.bind(out).map_err(|_| QUERY_BUSY.to_owned())
    }

    pub(crate) fn product_scheduler(&self) -> Result<Arc<StorageScheduler>, ClusterHttpError> {
        Ok(Arc::clone(&self.product()?.scheduler))
    }

    pub(crate) async fn receive_primary_rpc(
        self: Arc<Self>,
        body: peer_rpc::PeerBody,
    ) -> Result<Vec<u8>, String> {
        if self.local_disk_critical() {
            return peer_rpc::reply::<PrimaryReply>(Err(
                "storage node disk usage exceeded critical watermark".into(),
            ))
            .map_err(|error| error.to_string());
        }
        let deadline = Instant::now() + peer_rpc::PRIMARY_REPLY_WAIT;
        let (reply, answer) = tokio::sync::oneshot::channel();
        let scheduler = self.product_scheduler().map_err(|error| error.message)?;
        let response = tokio::time::timeout_at(deadline.into(), async {
            scheduler
                .run_wal_decode(move || {
                    let subs = if wire::is_binary_primary_write(&body) {
                        wire::decode_primary_writes(&body)?
                    } else {
                        wire::decode_legacy_primary_writes_json(&body)?
                    };
                    let queued = self.product().and_then(|product| {
                        product
                            .writes
                            .enqueue(subs, write::WriteResponder::Peer(reply), deadline)
                    });
                    drop(body);
                    queued.map_err(|e| e.message)
                })
                .await??;
            answer
                .await
                .map_err(|_| write::reply_unavailable().message)?
                .map_err(|error| error.message)
        })
        .await
        .unwrap_or_else(|_| Err(write::reply_unavailable().message));
        peer_rpc::reply(response).map_err(|error| error.to_string())
    }
}

pub(super) fn product_route(
    snap: &RoutingTableSnapshot,
    group: ScopeGroupId,
    tablet: TabletId,
    epoch: Epoch,
) -> Result<&TabletRouteEntry, ClusterHttpError> {
    snap.group_topology(group)
        .ok()
        .and_then(|t| {
            t.tablets()
                .iter()
                .find(|r| r.tablet_id == tablet && r.epoch == epoch)
        })
        .ok_or_else(|| ClusterHttpError::unavailable("tablet placement unavailable"))
}

pub(super) fn check_product_storage_health(
    pool: &PersistentTabletPool<RealFs, SystemMonoClock>,
) -> Result<(), ClusterHttpError> {
    if pool.is_poisoned() {
        return Err(ClusterHttpError::unavailable(
            "local storage is fail-stop poisoned",
        ));
    }
    Ok(())
}

#[cfg(test)]
mod inspection_tests {
    use super::*;
    use hourwing_faultfs::{CrashFs, File, Fs, Open};
    use hourwing_tablet_contract::SimClock;
    use hourwing_tablet_store::{codec::MAX_SAMPLES_PER_PAGE, compaction::l0_part_filename};

    #[test]
    fn inspection_deduplicates_aliases_and_repeated_views_within_each_scope() {
        let watermark = ReadWatermark::new(Epoch(1), TabletSeq(1));
        let pin = |scope| {
            let series = [1, 2]
                .into_iter()
                .map(|id| PeerSeries {
                    definition: SeriesDef::new(
                        scope,
                        SeriesId::encode(SlotId(1), id).unwrap(),
                        vec![CanonicalLabel::new("__name__", "same").unwrap()],
                        OriginSeq::new(Epoch(1), TabletSeq(1), 0),
                    )
                    .unwrap(),
                    rows: Vec::new(),
                })
                .collect();
            PeerView {
                scope,
                watermark,
                series,
                stats: Some(InspectionStats::empty()),
                _retained: None,
            }
            .pin(
                &PlannedTabletRead {
                    scope_group: ScopeGroupId::SHARED,
                    tablet_id: TabletId(1),
                    target_node: NodeId(1),
                    role: SelectedReadRole::PrimaryLease,
                    watermark,
                    target_scopes: vec![scope],
                    effective_time_range: CoverageManifest::ALL_TIME,
                    historical_fallback: None,
                },
                false,
            )
        };
        let first = pin(ScopeId(1));
        let pinned = PinnedClusterRead {
            spans_promotion_switch: true,
            views: vec![first.clone(), first, pin(ScopeId(2))],
            tickets: Vec::new(),
        };
        let bytes = 2 * size_of::<(ScopeId, &[CanonicalLabel])>();
        let enough = QueryMemory::new(bytes);
        let mut held = enough.reservation();
        assert_eq!(
            pinned.distinct_inspection_series(&mut held).unwrap().len(),
            2
        );
        assert_eq!(enough.used(), bytes);
        let short = QueryMemory::new(bytes - 1);
        let err = pinned
            .distinct_inspection_series(&mut short.reservation())
            .unwrap_err();
        assert_eq!(err.error_type, "query_memory");
        assert_eq!(short.used(), 0);
    }

    #[test]
    fn inspection_admits_before_decoding_history_or_reading_partial_pages() {
        let fs = CrashFs::with_limits(hourwing_faultfs::CrashLimits {
            max_file_bytes: 2 << 20,
            max_total_bytes: 8 << 20,
            ..Default::default()
        });
        let root = Path::new("/inspection");
        let mut pool = PersistentTabletPool::open(
            fs.clone(),
            root,
            Arc::new(SimClock::default()),
            TabletPoolConfig::default(),
        )
        .unwrap();
        let (tablet, scope, epoch) = (TabletId(1), ScopeId(2), Epoch(1));
        let group = ScopeGroupId::SHARED;
        let slots = SlotRange::new(0, 127).unwrap();
        pool.register_tablet(TabletRegistration::standard(
            group,
            tablet,
            slots,
            epoch,
            TabletRole::Primary,
            CoverageManifest::new_full(group, tablet, slots, epoch),
        ))
        .unwrap();
        const HISTORY: usize = 4096;
        let defs: Vec<_> = (0..HISTORY)
            .map(|n| {
                pool.allocate_series(
                    tablet,
                    scope,
                    SlotId(1),
                    vec![CanonicalLabel::new("__name__", format!("m{n}")).unwrap()],
                    OriginSeq::ZERO,
                )
                .unwrap()
                .0
            })
            .collect();
        let id = defs[0].series_id;
        let boundary = MAX_SAMPLES_PER_PAGE as i64;
        // The first ID continues across a skipped page. Old singletons fall
        // outside the narrow window and the final definition has no rows.
        let mut samples: Vec<_> = (0..=boundary)
            .map(|ts| (id, ts, SampleValue::Float(1.0)))
            .collect();
        samples.extend(
            defs[1..HISTORY - 1]
                .iter()
                .map(|d| (d.series_id, 0, SampleValue::Float(2.0))),
        );
        let submit = |pool: &mut PersistentTabletPool<_, _>, seq: u8, series_defs, samples| {
            let out = pool.submit_node_write_batch(NodeWriteBatch {
                sub_batches: vec![TabletWriteSubBatch {
                    tablet_id: tablet,
                    epoch,
                    scope_id: scope,
                    sub_batch_id: SubBatchId(seq.into()),
                    payload_sha256: [seq; 32],
                    series_defs,
                    samples,
                    exemplars: Vec::new(),
                }],
            });
            out.results[0].as_ref().expect("submit inspection fixture");
        };
        submit(&mut pool, 1, defs, samples);
        pool.advance_committed_seq(tablet, epoch, TabletSeq(1))
            .unwrap();
        let part = pool.sim_step_checkpoint_l0().unwrap().pop().unwrap();
        let later = pool
            .allocate_series(
                tablet,
                scope,
                SlotId(1),
                vec![CanonicalLabel::new("__name__", "later").unwrap()],
                OriginSeq::ZERO,
            )
            .unwrap()
            .0;
        submit(
            &mut pool,
            2,
            vec![later],
            vec![(id, -1, SampleValue::Float(3.0))],
        );
        let wm = ReadWatermark::new(epoch, TabletSeq(2));
        let all = Some(CoverageManifest::ALL_TIME);
        let last = Some(TimeRange::inclusive(boundary, boundary).unwrap());
        let pin = |pool: &PersistentTabletPool<_, _>, scope, window| {
            pool.open_inspection_read(tablet, scope, wm, window)
                .unwrap()
        };
        let old = pin(&pool, scope, all);
        pool.advance_committed_seq(tablet, epoch, TabletSeq(2))
            .unwrap();
        let memory = QueryMemory::new(8 << 20);
        let inspect = |pin| PeerView::inspect(&memory, scope, wm, pin, |_| Ok(())).unwrap();
        let before = inspect(old);
        assert_eq!(before.series.len(), HISTORY);
        assert_eq!(before.stats.unwrap().min_time, 0);
        drop(before);
        let after = inspect(pin(&pool, scope, all));
        assert_eq!(after.series.len(), HISTORY + 1);
        let stats = after.stats.unwrap();
        assert_eq!(stats.chunk_count, (HISTORY - 1) as u64);
        assert_eq!((stats.min_time, stats.max_time), (-1, boundary));
        assert!(after.series.iter().all(|s| s.rows.is_empty()));
        drop(after);
        let narrow = inspect(pin(&pool, scope, last));
        assert_eq!(narrow.series.len(), HISTORY + 1);
        let stats = narrow.stats.unwrap();
        assert_eq!(
            (stats.chunk_count, stats.min_time, stats.max_time),
            (1, boundary, boundary)
        );
        drop(narrow);
        assert!(pin(&pool, ScopeId(3), all).read().unwrap().is_empty());
        assert_eq!(memory.used(), 0);

        // An admitted narrow read must see this I/O failure. Rejections must
        // stop at the first denied ID, without even opening the page reader.
        fs.open(&root.join(l0_part_filename(part.part_id)), Open::RW)
            .unwrap()
            .set_len(0)
            .unwrap();
        for window in [None, last] {
            let mut budget = StreamReadBudget::new();
            budget.remaining_series = 2;
            let mut visits = 0;
            let err = PeerView::inspect(&memory, scope, wm, pin(&pool, scope, window), |bytes| {
                visits += 1;
                budget.charge_series_and_label_bytes(bytes)
            })
            .err()
            .unwrap();
            assert_eq!(
                (err.status_code, err.error_type, visits),
                (422, "cost_limit", 3)
            );
            assert_eq!(memory.used(), 0);
            let tiny = QueryMemory::new(1);
            let mut calls = 0;
            let err = PeerView::inspect(&tiny, scope, wm, pin(&pool, scope, window), |_| {
                calls += 1;
                Ok(())
            })
            .err()
            .unwrap();
            assert_eq!(
                (err.status_code, err.error_type, calls),
                (503, "query_memory", 1)
            );
            assert_eq!(tiny.used(), 0);
        }
        let err = PeerView::inspect(&memory, scope, wm, pin(&pool, scope, last), |_| Ok(()))
            .err()
            .unwrap();
        assert_eq!(err.status_code, 503);
        assert_ne!(err.error_type, "query_memory");
        assert_eq!(memory.used(), 0);
        let count = inspect(pin(&pool, scope, None));
        assert_eq!(count.series.len(), HISTORY + 1);
        assert_eq!(count.stats.unwrap().chunk_count, 0);
    }
}

#[cfg(test)]
mod maintenance_tests {
    use super::*;

    #[test]
    fn a_busy_step_cannot_renew_bulk_deferral() {
        let mut status = MaintenanceStatus::default();
        let backlog = MaintenanceBacklog::default();
        backlog.update((64_000, 0), 64_000);
        let target = 256 * 1024 * 1024;
        assert!(!status.defer_bulk_checkpoint(Some(1), &backlog, target));
        assert!(status.defer_bulk_checkpoint(Some(9), &backlog, target));
        for count in [17, 25, 33] {
            assert!(!status.defer_bulk_checkpoint(Some(count), &backlog, target));
            status.record_visit(true);
        }
        assert_eq!(status.bulk_deferrals, 1);
        assert_eq!(status.busy_steps, 3);
        assert!(!status.defer_bulk_checkpoint(Some(41), &backlog, target));
        status.record_visit(false);
        assert!(status.defer_bulk_checkpoint(Some(49), &backlog, target));
    }

    #[test]
    fn bulk_visits_cannot_renew_or_hide_a_backlog() {
        let mut status = MaintenanceStatus::default();
        let backlog = MaintenanceBacklog::default();
        let target = 256 * 1024 * 1024;
        backlog.update((128_000, 0), 128_000);
        let mut check = |count, expected: bool| {
            assert_eq!(
                status.defer_bulk_checkpoint(count, &backlog, target),
                expected
            );
            if !expected {
                status.record_visit(false);
            }
        };
        check(Some(10), false);
        check(Some(17), false);
        check(Some(25), true);
        check(Some(40), false);
        check(Some(60), true);
        check(None, false);
        check(Some(80), false);
        backlog.update((128_000, 8), 128_000);
        check(Some(90), false);
        backlog.update((256_000, 0), 256_000);
        check(Some(100), false);
        backlog.update((0, 0), 0);
        check(Some(110), false);
        backlog.update((128_000, 0), 128_000);
        check(Some(120), true);
        check(Some(118), false);
        check(Some(117), false);
        assert_eq!(status.bulk_deferrals, 3);
        backlog.update((850_000, 2), 850_000);
        assert!(!status.defer_bulk_checkpoint(Some(140), &backlog, 8 * target));
    }

    #[test]
    fn maintenance_accounts_for_work_only_under_pressure_and_never_spins() {
        let backlog = MaintenanceBacklog::default();
        let target = 256 * 1024 * 1024;
        let elapsed = Duration::from_millis(400);
        assert_eq!(backlog.yield_budget(target), Duration::from_millis(240));
        assert_eq!(backlog.delay(target, elapsed), Duration::from_secs(1));
        backlog.update((1, 24), 1);
        assert!(backlog.yield_budget(target).is_zero());
        assert_eq!(backlog.delay(target, elapsed), Duration::from_millis(600));
        backlog.update((u64::MAX, 0), 0);
        assert!(backlog.yield_budget(target).is_zero());
        assert_eq!(
            backlog.delay(target, Duration::from_secs(4)),
            Duration::from_millis(250)
        );
        backlog.update((0, 23), 0);
        assert_eq!(backlog.delay(target, elapsed), Duration::from_secs(1));
    }

    #[test]
    fn missed_checkpoint_retries_without_a_backlog_sample_or_a_sticky_timer() {
        let backlog = MaintenanceBacklog::default();
        let target = 512 << 20;
        for elapsed in [Duration::ZERO, Duration::from_secs(1)] {
            backlog.record_checkpoint(true, 0);
            assert_eq!(backlog.delay(target, elapsed), Duration::from_millis(250));
        }
        // A deferral or an empty pass must release the faster schedule.
        assert_eq!(
            backlog.delay(target, Duration::ZERO),
            Duration::from_secs(1)
        );
        backlog.record_checkpoint(false, 0);
        assert_eq!(
            backlog.delay(target, Duration::ZERO),
            Duration::from_secs(1)
        );
        assert_eq!(backlog.snapshot(), (0, 0));
        assert!(!backlog.needs_drain(target));
    }

    #[test]
    fn a_large_completed_cut_brings_forward_only_the_next_visit() {
        let backlog = MaintenanceBacklog::default();
        let target = 512 << 20;
        let elapsed = Duration::from_millis(120);
        backlog.record_checkpoint(false, 65_536);
        assert_eq!(backlog.delay(target, elapsed), Duration::from_millis(630));
        assert_eq!(
            backlog.delay(target, Duration::from_secs(2)),
            Duration::from_millis(250)
        );
        assert_eq!(backlog.delay(2 << 30, elapsed), Duration::from_secs(1));
        assert!(!backlog.needs_drain(target));
        assert_eq!(backlog.snapshot(), (0, 0));
        backlog.record_checkpoint(false, 0);
        assert_eq!(backlog.delay(target, elapsed), Duration::from_secs(1));
    }

    #[test]
    fn maintenance_uses_compact_weight_without_disguising_rows_or_closed_segments() {
        let backlog = MaintenanceBacklog::default();
        let target = 256 * 1024 * 1024;
        let elapsed = Duration::from_millis(400);
        let rows = 200_000;
        backlog.update((rows, 0), rows);
        assert_eq!(backlog.snapshot(), (rows, 0));
        assert_eq!(backlog.delay(target, elapsed), Duration::from_secs(1));
        backlog.update((rows, 0), rows / 4);
        assert_eq!(backlog.delay(target, elapsed), Duration::from_millis(600));
        backlog.update((rows, 24), rows);
        assert_eq!(backlog.delay(target, elapsed), Duration::from_millis(600));
        backlog.update((rows * 2, 0), rows * 2);
        assert_eq!(backlog.delay(target, elapsed), Duration::from_millis(600));
        backlog.update((u64::MAX, 0), u64::MAX);
        assert_eq!(backlog.delay(target, elapsed), Duration::from_millis(600));
    }

    #[test]
    fn online_deferral_ends_on_row_or_wal_pressure_or_completed_expansion() {
        let now = Instant::now();
        let mut status = MaintenanceStatus::default();
        let backlog = MaintenanceBacklog::default();
        let target = 256 * 1024 * 1024;
        for (rows, segments, moving) in [(250_000, 1, true), (1, 24, true), (1, 1, false)] {
            backlog.update((249_999, 23), 249_999);
            assert!(status.defer_checkpoint(true, &backlog, target, now));
            backlog.update((rows, segments), rows);
            assert!(!status.defer_checkpoint(moving, &backlog, target, now));
            status.record_visit(false);
        }
        assert!(status.deferred_since.is_none());
        assert_eq!(status.expansion_deferrals, 3);
    }

    #[test]
    fn moving_tablets_cannot_defer_staging_at_the_wal_yield_limit() {
        let now = Instant::now();
        let mut status = MaintenanceStatus::default();
        let backlog = MaintenanceBacklog::default();
        let target = 64 * 1024 * 1024usize;
        let compact_bytes = size_of::<(SeriesId, f64)>() + size_of::<usize>();
        let rows = (target / 16).div_ceil(compact_bytes) as u64;
        backlog.update((rows - 1, 0), rows - 1);
        assert!(status.defer_checkpoint(true, &backlog, target, now));
        backlog.update((rows, 0), rows);
        assert!(status.defer_checkpoint(true, &backlog, 2 * target, now));
        assert!(backlog.yield_budget(target).is_zero());
        assert!(!status.defer_checkpoint(true, &backlog, target, now));
        status.record_visit(false);

        // The same row count needs an earlier visit with ordinary staging.
        backlog.update((rows, 0), 0);
        assert!(!status.defer_checkpoint(true, &backlog, 2 * target, now));
    }

    #[test]
    fn busy_visits_cannot_restart_the_move_timer() {
        let start = Instant::now();
        let mut status = MaintenanceStatus::default();
        let backlog = MaintenanceBacklog::default();
        let target = 256 * 1024 * 1024;
        let at = |seconds| start + Duration::from_secs(seconds);
        // A missed initial sample still starts the timer.
        assert!(status.defer_checkpoint(true, &backlog, target, start));
        backlog.update((1, 0), 1);
        assert!(status.defer_checkpoint(true, &backlog, target, at(11)));
        for (second, moving) in [(12, true), (13, true), (14, false), (15, true)] {
            assert!(!status.defer_checkpoint(moving, &backlog, target, at(second)));
            status.record_visit(true);
        }
        assert_eq!(status.expansion_deferrals, 2);
        assert!(!status.defer_checkpoint(true, &backlog, target, at(16)));
        status.record_visit(false);
        assert!(status.defer_checkpoint(true, &backlog, target, at(17)));
    }

    #[test]
    fn backup_maintenance_gate_drains_active_step_and_blocks_new_steps_until_resume() {
        let gate = Arc::new(BackupMaintenanceGate::default());
        let step_guard = gate.try_enter_step().expect("enter maintenance step");
        // Re-entry while active is skipped.
        assert!(gate.try_enter_step().is_none());

        let g2 = Arc::clone(&gate);
        let pauser = std::thread::spawn(move || {
            g2.pause_and_drain("bak-1", Instant::now() + Duration::from_secs(2))
        });
        std::thread::sleep(Duration::from_millis(20));
        drop(step_guard);
        pauser.join().unwrap().expect("pause drains in-flight step");

        // While paused, maintenance steps cannot enter.
        assert!(gate.try_enter_step().is_none());
        assert!(!gate.resume("other"));
        assert!(gate.try_enter_step().is_none());
        assert!(gate.resume("bak-1"));
        assert!(gate.try_enter_step().is_some());
    }

    #[test]
    fn s2_foreground_busy_paces_maintenance_delay_until_urgent_drain() {
        let backlog = MaintenanceBacklog::default();
        let target = 1024 * 1024 * 1024usize;
        backlog.record_checkpoint(false, 200_000);
        // Idle busy checkpoint uses tight 250ms retry after long elapsed time.
        assert_eq!(
            backlog.delay_for(target, Duration::from_secs(1), false),
            Duration::from_millis(250)
        );
        // Foreground busy without urgent drain backs off to >= 1000ms.
        assert_eq!(
            backlog.delay_for(target, Duration::from_secs(1), true),
            Duration::from_millis(1000)
        );
        // Once closed WALs hit urgent drain threshold (>= 24), resume fast cadence.
        backlog.update((10_000, 24), 10_000);
        assert!(backlog.needs_drain(target));
        assert_eq!(
            backlog.delay_for(target, Duration::from_secs(1), true),
            Duration::from_millis(250)
        );
    }
}
