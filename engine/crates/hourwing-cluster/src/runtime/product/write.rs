// SPDX-License-Identifier: Apache-2.0

use super::*;
use parking_lot::Condvar;
use std::collections::VecDeque;
use std::sync::atomic::{AtomicBool, AtomicUsize};
use std::sync::{mpsc, OnceLock, Weak};

mod colocated;
#[cfg(test)]
mod commit_skew_tests;
mod membership;
mod pressure;

const QUEUE_DEPTH: usize = 64;
#[cfg(test)]
const QUEUE_BYTES: usize = 192 << 20;
const GROUP_BYTES: usize = 8 << 20;
const GROUP_REQUESTS: usize = 32;
const COLD_GROUP_BYTES: usize = 2 << 20;
const COLD_GROUP_REQUESTS: usize = 8;
// Before another group may advance a tablet, the primary must recover
// its pending WAL. Keep the entire group replayable on the secondary.
const _: () = assert!(
    GROUP_REQUESTS <= hourwing_tablet_contract::retry_ledger::REPLICA_REPLAY_WINDOW
        && COLD_GROUP_REQUESTS <= GROUP_REQUESTS
);
const COLLECT_FOR: Duration = Duration::from_micros(800);
/// Coalescing window applied ONLY to a dominant multi-tenant writer (>= 4x the
/// quietest actively competing scope on the same node AND >= 1,500 recent
/// samples) before it locks shared tablets, waking immediately on any
/// quiet-scope arrival or when a batch fills.
const DOMINANT_COLLECT_FOR: Duration = Duration::from_millis(60);
const WRITE_SCOPE_TTL: Duration = Duration::from_secs(10);
const WRITE_ACTIVE_COMPETE_TTL: Duration = Duration::from_secs(3);
const WRITE_DECAY_STEP: Duration = Duration::from_secs(2);
const DOMINANT_SAMPLE_RATIO: u64 = 4;
const DOMINANT_MIN_SAMPLES: u64 = 1_500;
const READY_BATCH_BYTES: usize = 256 << 10;
const PRIMARY_WORKERS: usize = 4;
pub(super) const QUEUE_WAIT: Duration = Duration::from_secs(8);

type WriteReply = Result<PrimaryReply, ClusterHttpError>;
/// Frames by secondary. `None` holds single-node tablets, which `run_primary_group` admits only
/// in single-node mode: the primary's own `fdatasync` made them durable.
type ReplicaBatches = BTreeMap<Option<NodeId>, BTreeMap<(TabletId, TabletSeq), ReplicateWrite>>;
type TabletFailures = BTreeMap<TabletId, ClusterHttpError>;

type PrimaryTargets = BTreeMap<TabletId, (ScopeGroupId, Epoch, Option<NodeId>)>;

struct PrimaryWritePlan {
    snapshot: Arc<RoutingTableSnapshot>,
    admissions: Vec<Result<(), ClusterHttpError>>,
    tickets: WriteTickets,
    targets: PrimaryTargets,
    caught_up_tablets: BTreeSet<TabletId>,
}

#[derive(Clone, Copy, Debug)]
struct ScopeWriteStats {
    last_seen: Instant,
    decayed_at: Instant,
    window_samples: u64,
    batches: u64,
    virtual_cost: u64,
}

impl ScopeWriteStats {
    fn new(now: Instant, base_vcost: u64) -> Self {
        Self {
            last_seen: now,
            decayed_at: now,
            window_samples: 0,
            batches: 0,
            virtual_cost: base_vcost,
        }
    }

    fn decay(&mut self, now: Instant) {
        let elapsed = now.saturating_duration_since(self.decayed_at);
        let steps = (elapsed.as_nanos() / WRITE_DECAY_STEP.as_nanos()) as u32;
        if steps > 0 {
            self.window_samples = if steps >= 64 {
                0
            } else {
                self.window_samples >> steps
            };
            self.decayed_at = now;
        }
    }

    fn record(&mut self, now: Instant, samples: usize) {
        self.decay(now);
        self.last_seen = now;
        let charge = (samples as u64).max(1);
        self.window_samples = self.window_samples.saturating_add(charge);
        self.batches = self.batches.saturating_add(1);
        self.virtual_cost = self.virtual_cost.saturating_add(charge);
    }
}

/// Deferred off-lock 429 explanation payload captured during primary settlement (`D3–D5`).
/// Carried outside `wal_gate`, replication, and successful write replies so explanation work
/// never stalls healthy writes or control traffic.
pub(in crate::runtime) struct PendingQuotaExplain {
    pub primary_nid: NodeId,
    pub rejection: super::cardinality::DeferredQuotaRejection,
    pub capture: super::cardinality::governance::Local429Capture,
    pub fallback: super::cardinality::governance::Local429FallbackSummary,
    pub rejected: WriteCounts,
}

enum PrimaryGroupReply {
    Ready(WriteReply),
    DeferredQuota {
        work: Box<PendingQuotaExplain>,
        leases: Vec<TicketLease>,
    },
}

struct QuotaExplainWaiter {
    work: Box<PendingQuotaExplain>,
    leases: Vec<TicketLease>,
    reply: WriteResponder,
    _credit: WriteCredit,
    deadline: Instant,
}

struct InFlightExplain {
    runtime: Weak<ClusterRuntime>,
    primary_nid: NodeId,
    capture: super::cardinality::governance::Local429Capture,
    cancel: Arc<crate::peer_rpc::StreamCancel>,
    waiters: Vec<QuotaExplainWaiter>,
}

struct QuotaExplainState {
    in_flight: BTreeMap<super::cardinality::governance::Local429CacheKey, InFlightExplain>,
    queue: VecDeque<super::cardinality::governance::Local429CacheKey>,
    closed: bool,
}

/// Bounded lazy 2-worker single-flight executor for uncached local 429 explanations (`D5`).
/// Coalesces concurrent rejections sharing the exact same `Local429CacheKey` so 100 concurrent
/// same-version 429s run the bounded exact aggregator only once.
pub(crate) struct QuotaExplainExecutor {
    inner: Arc<(Mutex<QuotaExplainState>, Condvar)>,
    started: std::sync::OnceLock<()>,
    executed: Arc<AtomicU64>,
}

const QUOTA_EXPLAIN_WORKERS: usize = 2;
const QUOTA_EXPLAIN_MAX_IN_FLIGHT_KEYS: usize = 16;
const QUOTA_EXPLAIN_MAX_WAITERS_PER_KEY: usize = 256;

impl Default for QuotaExplainExecutor {
    fn default() -> Self {
        Self {
            inner: Arc::new((
                Mutex::new(QuotaExplainState {
                    in_flight: BTreeMap::new(),
                    queue: VecDeque::new(),
                    closed: false,
                }),
                Condvar::new(),
            )),
            started: std::sync::OnceLock::new(),
            executed: Arc::new(AtomicU64::new(0)),
        }
    }
}

impl Drop for QuotaExplainExecutor {
    fn drop(&mut self) {
        let mut st = self.inner.0.lock();
        st.closed = true;
        for entry in st.in_flight.values() {
            entry.cancel.trigger();
        }
        self.inner.1.notify_all();
    }
}

impl QuotaExplainExecutor {
    fn ensure_started(&self) {
        self.started.get_or_init(|| {
            for idx in 0..QUOTA_EXPLAIN_WORKERS {
                let inner = Arc::clone(&self.inner);
                let executed = Arc::clone(&self.executed);
                let _ = std::thread::Builder::new()
                    .name(format!("hw-quota-explain-{idx}"))
                    .spawn(move || loop {
                        let (key, runtime_weak, primary_nid, capture, cancel, max_deadline) = {
                            let mut st = inner.0.lock();
                            loop {
                                if let Some(k) = st.queue.pop_front() {
                                    let Some(entry) = st.in_flight.get_mut(&k) else {
                                        continue;
                                    };
                                    let now = Instant::now();
                                    entry
                                        .waiters
                                        .retain(|w| !w.reply.is_closed() && now < w.deadline);
                                    if entry.waiters.is_empty() {
                                        st.in_flight.remove(&k);
                                        continue;
                                    }
                                    let max_d = entry
                                        .waiters
                                        .iter()
                                        .map(|w| w.deadline)
                                        .max()
                                        .unwrap_or(now);
                                    break (
                                        k,
                                        entry.runtime.clone(),
                                        entry.primary_nid,
                                        entry.capture.clone(),
                                        Arc::clone(&entry.cancel),
                                        max_d,
                                    );
                                }
                                if st.closed {
                                    return;
                                }
                                inner.1.wait(&mut st);
                            }
                        };

                        let exact = if let Some(rt) = runtime_weak.upgrade() {
                            if let Some(cached) = rt
                                .product()
                                .ok()
                                .and_then(|p| p.local_429_cache.lock().get(key))
                            {
                                cached
                            } else {
                                executed.fetch_add(1, Ordering::Relaxed);
                                rt.compute_local_quota_429_attribution(
                                    primary_nid,
                                    &capture,
                                    Some(&cancel),
                                    Some(max_deadline),
                                )
                            }
                        } else {
                            super::cardinality::governance::LocalScope15mAttribution {
                                incomplete_reason: Some("missing_directory"),
                                ..Default::default()
                            }
                        };

                        let waiters = {
                            let mut st = inner.0.lock();
                            st.in_flight
                                .remove(&key)
                                .map(|entry| entry.waiters)
                                .unwrap_or_default()
                        };
                        let now = Instant::now();
                        for waiter in waiters {
                            if waiter.reply.is_closed() || now >= waiter.deadline {
                                continue;
                            }
                            let err =
                                super::cardinality::PrimaryCardinality::format_deferred_429_off_lock(
                                    &waiter.work.rejection,
                                    Some(waiter.work.primary_nid.0),
                                    &waiter.work.fallback,
                                    &exact,
                                );
                            waiter.reply.send(Ok(PrimaryReply::Quota {
                                quota: err.message,
                                rejected: waiter.work.rejected,
                                leases: waiter.leases,
                            }));
                        }
                    });
            }
        });
    }

    fn submit(
        &self,
        runtime: &Arc<ClusterRuntime>,
        work: Box<PendingQuotaExplain>,
        leases: Vec<TicketLease>,
        reply: WriteResponder,
        credit: WriteCredit,
        deadline: Instant,
    ) {
        if reply.is_closed() || Instant::now() >= deadline {
            return;
        }
        let key = work.capture.cache_key;
        self.ensure_started();
        let mut st = self.inner.0.lock();
        if st.closed {
            return;
        }
        if let Some(existing) = st.in_flight.get_mut(&key) {
            if existing.waiters.len() < QUOTA_EXPLAIN_MAX_WAITERS_PER_KEY {
                existing.waiters.push(QuotaExplainWaiter {
                    work,
                    leases,
                    reply,
                    _credit: credit,
                    deadline,
                });
                return;
            }
        } else if st.in_flight.len() < QUOTA_EXPLAIN_MAX_IN_FLIGHT_KEYS {
            let primary_nid = work.primary_nid;
            let capture = work.capture.clone();
            let waiter = QuotaExplainWaiter {
                work,
                leases,
                reply,
                _credit: credit,
                deadline,
            };
            st.in_flight.insert(
                key,
                InFlightExplain {
                    runtime: Arc::downgrade(runtime),
                    primary_nid,
                    capture,
                    cancel: crate::peer_rpc::StreamCancel::new(),
                    waiters: vec![waiter],
                },
            );
            st.queue.push_back(key);
            self.inner.1.notify_one();
            return;
        }
        drop(st);
        let busy_attr = super::cardinality::governance::LocalScope15mAttribution {
            incomplete_reason: Some("explain_queue_busy"),
            ..Default::default()
        };
        let err = super::cardinality::PrimaryCardinality::format_deferred_429_off_lock(
            &work.rejection,
            Some(work.primary_nid.0),
            &work.fallback,
            &busy_attr,
        );
        reply.send(Ok(PrimaryReply::Quota {
            quota: err.message,
            rejected: work.rejected,
            leases,
        }));
    }

    #[cfg(test)]
    pub(crate) fn executed_computations(&self) -> u64 {
        self.executed.load(Ordering::Relaxed)
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct BackupFreezeOwner {
    pub cut_id: String,
    pub attempt: String,
    pub nonce: String,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum BackupFreezePhase {
    Reserved,
    Frozen,
    Captured,
    Checked,
    Released,
    Expired,
}

impl BackupFreezePhase {
    fn is_live(self) -> bool {
        matches!(
            self,
            Self::Reserved | Self::Frozen | Self::Captured | Self::Checked
        )
    }

    fn blocks_writes(self) -> bool {
        matches!(self, Self::Frozen | Self::Captured | Self::Checked)
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct BackupFreezeReceipt {
    pub generation: u64,
    pub phase: BackupFreezePhase,
    pub remaining_ms: u64,
}

struct BackupFreezeSlot {
    owner: BackupFreezeOwner,
    generation: u64,
    phase: BackupFreezePhase,
    deadline: Instant,
}

const MAX_RETIRED_BACKUP_OWNERS: usize = 256;

struct WriteQueueState {
    pending: VecDeque<QueuedWrite>,
    active_tablets: BTreeSet<TabletId>,
    scope_stats: HashMap<ScopeId, ScopeWriteStats>,
    collecting: usize,
    pacing_dominant: bool,
    backup_freeze: Option<BackupFreezeSlot>,
    next_backup_generation: u64,
    retired_backup_owners: VecDeque<(String, String)>,
    closed: bool,
}

impl WriteQueueState {
    fn retire_backup_owner(&mut self, cut_id: &str, attempt: &str) {
        if self
            .retired_backup_owners
            .iter()
            .any(|(c, a)| c == cut_id && a == attempt)
        {
            return;
        }
        if self.retired_backup_owners.len() >= MAX_RETIRED_BACKUP_OWNERS {
            self.retired_backup_owners.pop_front();
        }
        self.retired_backup_owners
            .push_back((cut_id.to_owned(), attempt.to_owned()));
    }

    fn is_retired_backup_owner(&self, cut_id: &str, attempt: &str) -> bool {
        self.retired_backup_owners
            .iter()
            .any(|(c, a)| c == cut_id && a == attempt)
    }

    fn expire_backup_freeze_if_needed(&mut self, now: Instant) -> bool {
        let expired = self.backup_freeze.as_mut().and_then(|slot| {
            if slot.phase.is_live() && now >= slot.deadline {
                slot.phase = BackupFreezePhase::Expired;
                Some((slot.owner.cut_id.clone(), slot.owner.attempt.clone()))
            } else {
                None
            }
        });
        if let Some((cut_id, attempt)) = expired {
            self.retire_backup_owner(&cut_id, &attempt);
            true
        } else {
            false
        }
    }

    fn backup_freeze_blocks_writes(&mut self, now: Instant) -> Option<Instant> {
        self.expire_backup_freeze_if_needed(now);
        self.backup_freeze.as_ref().and_then(|slot| {
            (slot.phase.blocks_writes() && now < slot.deadline).then_some(slot.deadline)
        })
    }
    fn prune_scopes(&mut self, now: Instant) {
        self.scope_stats.retain(|scope, st| {
            self.pending.iter().any(|item| item.scope == *scope)
                || now.saturating_duration_since(st.last_seen) < WRITE_SCOPE_TTL
        });
        for st in self.scope_stats.values_mut() {
            st.decay(now);
        }
    }

    fn touch_scope(&mut self, scope: ScopeId, now: Instant) {
        let base = self
            .scope_stats
            .values()
            .map(|s| s.virtual_cost)
            .min()
            .unwrap_or(0);
        let entry = self
            .scope_stats
            .entry(scope)
            .or_insert_with(|| ScopeWriteStats::new(now, base));
        entry.decay(now);
        entry.last_seen = now;
    }

    fn is_dominant_scope(&self, scope: ScopeId, now: Instant) -> bool {
        if self.scope_stats.len() < 2 {
            return false;
        }
        let Some(mine) = self.scope_stats.get(&scope) else {
            return false;
        };
        if mine.window_samples < DOMINANT_MIN_SAMPLES {
            return false;
        }
        // Only pace against scopes that are actively writing right now (not
        // an idle scope left over from an earlier phase or prefill).
        let Some(min_other) = self
            .scope_stats
            .iter()
            .filter(|(&other, st)| {
                other != scope
                    && st.window_samples > 0
                    && st.batches >= 2
                    && now.saturating_duration_since(st.last_seen) < WRITE_ACTIVE_COMPETE_TTL
            })
            .map(|(_, st)| st.window_samples)
            .min()
        else {
            return false;
        };
        mine.window_samples >= min_other.saturating_mul(DOMINANT_SAMPLE_RATIO)
    }

    fn scope_vcost(&self, scope: ScopeId) -> u64 {
        self.scope_stats.get(&scope).map_or(0, |st| st.virtual_cost)
    }

    fn record_claimed(&mut self, now: Instant, scope: ScopeId, samples: usize) {
        self.touch_scope(scope, now);
        if let Some(st) = self.scope_stats.get_mut(&scope) {
            st.record(now, samples);
        }
    }
}

struct WriteQueue {
    byte_limit: usize,
    state: Mutex<WriteQueueState>,
    idle_ready: Condvar,
    collect_ready: Condvar,
    fair_grants: AtomicU64,
    dominant_paced: AtomicU64,
}

impl WriteQueue {
    fn new(byte_limit: usize) -> Self {
        Self {
            byte_limit,
            state: Mutex::new(WriteQueueState {
                pending: VecDeque::new(),
                active_tablets: BTreeSet::new(),
                scope_stats: HashMap::new(),
                collecting: 0,
                pacing_dominant: false,
                backup_freeze: None,
                next_backup_generation: 1,
                retired_backup_owners: VecDeque::new(),
                closed: false,
            }),
            idle_ready: Condvar::new(),
            collect_ready: Condvar::new(),
            fair_grants: AtomicU64::new(0),
            dominant_paced: AtomicU64::new(0),
        }
    }

    fn close(&self) {
        let mut state = self.state.lock();
        state.closed = true;
        self.idle_ready.notify_all();
        self.collect_ready.notify_all();
    }
}

struct ActiveTabletsGuard {
    queue: Arc<WriteQueue>,
    tablets: BTreeSet<TabletId>,
}

impl Drop for ActiveTabletsGuard {
    fn drop(&mut self) {
        let mut state = self.queue.state.lock();
        for tid in &self.tablets {
            state.active_tablets.remove(tid);
        }
        if state.collecting > 0 {
            self.queue.collect_ready.notify_all();
        }
        self.queue.idle_ready.notify_all();
    }
}

#[derive(Default)]
pub(crate) struct PrimaryWrites {
    queue: OnceLock<Arc<WriteQueue>>,
    bytes: Arc<AtomicUsize>,
    groups: AtomicU64,
    requests: AtomicU64,
    /// Worker groups with at least two nonexpired requests. This count
    /// does not measure whether fresh frames reached the primary WAL.
    multi_job_groups: AtomicU64,
    wal_groups: AtomicU64,
    replica_calls: AtomicU64,
    commit_groups: AtomicU64,
    traffic: colocated::Traffic,
    pub(in crate::runtime) pressure: Arc<pressure::ReplicaPressure>,
    shared_flush_hints: AtomicU64,
    foreground: colocated::Foreground,
    maintenance_yield_us: AtomicU64,
    /// Shrinks group batch limits while new series definitions are being cold-allocated.
    cold_mode: Arc<AtomicBool>,
}

impl Drop for PrimaryWrites {
    fn drop(&mut self) {
        if let Some(queue) = self.queue.get() {
            queue.close();
        }
    }
}

struct WriteCredit {
    bytes: Arc<AtomicUsize>,
    amount: usize,
}

impl Drop for WriteCredit {
    fn drop(&mut self) {
        self.bytes.fetch_sub(self.amount, Ordering::Relaxed);
    }
}

struct QueuedWrite {
    subs: Vec<PrimaryWriteInput>,
    tablets: Vec<TabletId>,
    scope: ScopeId,
    samples: usize,
    reply: WriteResponder,
    queued_at: Instant,
    start_by: Instant,
    credit: WriteCredit,
}

impl QueuedWrite {
    fn collect_until(&self) -> Instant {
        if self.credit.amount >= READY_BATCH_BYTES {
            return self.queued_at;
        }
        (self.queued_at + COLLECT_FOR).min(self.start_by)
    }

    fn record_wait(&self, now: Instant) {
        crate::latency::PRIMARY_QUEUE.observe(now.saturating_duration_since(self.queued_at));
    }

    fn reply_expired(self) {
        if let Some(first) = self.subs.first() {
            tracing::trace!(target: WRITE_TRACE, parent: None,
                job = first.sub.trace_tag(),
                primary = first.sub.primary_node.0, queue_us = self.queued_at.elapsed().as_micros() as u64,
                "primary queue expired");
        }
        self.reply.send(Err(ClusterHttpError::unavailable(
            "primary write expired in the queue",
        )));
    }
}

fn collect_sorted_tablets(subs: &[PrimaryWriteInput]) -> Vec<TabletId> {
    let mut tablets: Vec<TabletId> = subs.iter().map(|s| s.sub.tablet_id).collect();
    tablets.sort_unstable();
    tablets.dedup();
    tablets
}

fn has_overlap_set(tablets: &[TabletId], set: &BTreeSet<TabletId>) -> bool {
    tablets.iter().any(|tid| set.contains(tid))
}

fn add_to_set(tablets: &[TabletId], set: &mut BTreeSet<TabletId>) {
    for &tid in tablets {
        set.insert(tid);
    }
}

pub(super) enum WriteResponder {
    Local(mpsc::SyncSender<WriteReply>),
    Peer(tokio::sync::oneshot::Sender<WriteReply>),
}

impl WriteResponder {
    fn is_closed(&self) -> bool {
        matches!(self, Self::Peer(reply) if reply.is_closed())
    }

    fn send(self, result: WriteReply) {
        match self {
            Self::Local(reply) => {
                let _ = reply.send(result);
            }
            Self::Peer(reply) => {
                let _ = reply.send(result);
            }
        }
    }
}

pub(super) fn reply_unavailable() -> ClusterHttpError {
    ClusterHttpError::unavailable("primary write result unavailable; retry the original request")
}

impl PrimaryWriteInput {
    // Count samples during the existing queue pricing pass, before the pool and
    // cardinality locks. The queue charge can be capped, the per-tablet cost cannot.
    pub(in crate::runtime) fn measure(sub: RoutedTabletWrite) -> Self {
        Self::measure_with_limit(sub, PeerRpc::max_body_len(peer_rpc::REPLICATE))
    }

    fn measure_with_limit(sub: RoutedTabletWrite, limit: usize) -> Self {
        let mut base = 512usize.saturating_add(sub.series.len().saturating_mul(64));
        let mut packed = 0usize;
        let mut sample_count = 0;
        for series in &sub.series {
            packed = packed.saturating_add(series.label_len as usize);
            sample_count += series.samples.len();
            for sample in series.samples.iter() {
                base = base.saturating_add(64usize.saturating_mul(sample_weight(&sample.value)));
            }
        }
        for ex in &sub.exemplars {
            let ex_bytes = 64usize.saturating_add(
                ex.labels
                    .iter()
                    .map(|l| {
                        16usize
                            .saturating_add(l.name.len())
                            .saturating_add(l.value.len())
                    })
                    .sum::<usize>(),
            );
            base = base.saturating_add(ex_bytes);
        }
        // One HWRP frame fits in 512 bytes of headers plus 64 bytes per
        // definition (excluding labels) and per float row, even with maximum
        // varints. Histogram weight covers its header and >= 32 bytes per
        // pair of elements (each span, bucket or custom bound needs <= 10).
        // A label's one-byte separator becomes a varint, costing at most
        // one extra byte per 128 bytes of text. Count every referenced span.
        let upper = base.saturating_add(packed).saturating_add(packed / 128);
        let replica_frame = if upper <= limit {
            ReplicaFrameSize::Fits
        } else if packed > limit {
            ReplicaFrameSize::TooLarge
        } else {
            ReplicaFrameSize::Measure(limit)
        };
        Self {
            estimated_bytes: base.saturating_add(sub.label_arena.len()),
            sample_count,
            replica_frame,
            verified_replica: None,
            sub,
        }
    }
}

fn request_cost(subs: &[PrimaryWriteInput]) -> usize {
    subs.iter()
        .fold(0usize, |total, input| {
            total.saturating_add(input.estimated_bytes)
        })
        .max(1)
}

impl PrimaryWrites {
    /// A durable prefix might have been left by an interrupted write. Only
    /// a worker currently holding this tablet can publish the next commit.
    pub(super) fn active_on(&self, tablet: TabletId) -> bool {
        self.queue.get().is_some_and(|queue| {
            let state = queue.state.lock();
            !state.closed && state.active_tablets.contains(&tablet)
        })
    }

    #[cfg(test)]
    pub(super) fn queued_on(&self, tablet: TabletId) -> bool {
        self.queue.get().is_some_and(|queue| {
            let state = queue.state.lock();
            !state.closed
                && state
                    .pending
                    .iter()
                    .any(|job| job.tablets.contains(&tablet))
        })
    }

    // Use the same reservation and drain barrier as foreground writes. A queued
    // writer for this tablet gets first chance to recover its own prefix.
    fn try_claim_repair(&self, tablet: TabletId) -> Option<ActiveTabletsGuard> {
        let queue = self.queue.get()?;
        let mut state = queue.state.lock();
        if state.closed
            || state.backup_freeze_blocks_writes(Instant::now()).is_some()
            || state
                .pending
                .iter()
                .any(|job| job.tablets.contains(&tablet))
            || !state.active_tablets.insert(tablet)
        {
            return None;
        }
        Some(ActiveTabletsGuard {
            queue: Arc::clone(queue),
            tablets: BTreeSet::from([tablet]),
        })
    }

    /// Reserves a monotonic, non-reopenable local generation for an online backup attempt
    /// (`None -> Reserved`) without yet blocking primary writes. Replaying the exact same
    /// `(cut_id, attempt, nonce)` while still `Reserved` returns the original deadline without
    /// extending the lease.
    pub(crate) fn reserve_backup(
        &self,
        owner: &BackupFreezeOwner,
        lease: Duration,
    ) -> Result<BackupFreezeReceipt, ClusterHttpError> {
        self.reserve_backup_at(owner, lease, Instant::now)
    }

    fn reserve_backup_at(
        &self,
        owner: &BackupFreezeOwner,
        lease: Duration,
        mut clock: impl FnMut() -> Instant,
    ) -> Result<BackupFreezeReceipt, ClusterHttpError> {
        // Lock contention consumes the original lease, but a replay must be
        // checked against the slot's deadline at the time we acquire the lock.
        let started = clock();
        let Some(queue) = self.queue.get() else {
            return Err(ClusterHttpError::unavailable(
                "primary write worker unavailable",
            ));
        };
        if owner.cut_id.is_empty()
            || owner.attempt.is_empty()
            || owner.nonce.is_empty()
            || lease.is_zero()
        {
            return Err(ClusterHttpError::bad_data(
                "backup freeze owner requires non-empty cut_id, attempt, nonce, and positive lease",
            ));
        }
        let mut state = queue.state.lock();
        if state.closed {
            return Err(ClusterHttpError::unavailable(
                "primary write worker unavailable",
            ));
        }
        let now = clock();
        state.expire_backup_freeze_if_needed(now);
        if state.is_retired_backup_owner(&owner.cut_id, &owner.attempt) {
            return Err(ClusterHttpError::unavailable(format!(
                "backup attempt '{}/{}' is already released or expired and cannot be reopened",
                owner.cut_id, owner.attempt
            )));
        }
        if let Some(slot) = &state.backup_freeze {
            if slot.phase.is_live() {
                if slot.owner == *owner && slot.phase == BackupFreezePhase::Reserved {
                    let remaining_ms =
                        slot.deadline.saturating_duration_since(now).as_millis() as u64;
                    return Ok(BackupFreezeReceipt {
                        generation: slot.generation,
                        phase: slot.phase,
                        remaining_ms,
                    });
                }
                return Err(ClusterHttpError::unavailable(format!(
                    "another online backup attempt '{}/{}' (phase={:?}) is already active",
                    slot.owner.cut_id, slot.owner.attempt, slot.phase
                )));
            }
        }
        let deadline = started + lease;
        if now >= deadline {
            state.retire_backup_owner(&owner.cut_id, &owner.attempt);
            return Err(ClusterHttpError::unavailable(
                "backup reservation expired while waiting for the write queue",
            ));
        }
        let generation = state.next_backup_generation;
        state.next_backup_generation = state.next_backup_generation.saturating_add(1);
        state.backup_freeze = Some(BackupFreezeSlot {
            owner: owner.clone(),
            generation,
            phase: BackupFreezePhase::Reserved,
            deadline,
        });
        Ok(BackupFreezeReceipt {
            generation,
            phase: BackupFreezePhase::Reserved,
            // The initial receipt is anchored at admission, before the warm-up checkpoint.
            remaining_ms: lease.as_millis() as u64,
        })
    }

    /// Transitions an owned `Reserved` slot to `Frozen`, pauses new primary write group claims,
    /// drains all in-flight `active_tablets`, and re-verifies owner, generation, phase, and
    /// monotonic deadline after the wait completes. Never extends the lease.
    pub(crate) fn freeze_backup(
        &self,
        owner: &BackupFreezeOwner,
        expected_generation: u64,
    ) -> Result<BackupFreezeReceipt, ClusterHttpError> {
        self.freeze_backup_at(owner, expected_generation, Instant::now)
    }

    fn freeze_backup_at(
        &self,
        owner: &BackupFreezeOwner,
        expected_generation: u64,
        mut clock: impl FnMut() -> Instant,
    ) -> Result<BackupFreezeReceipt, ClusterHttpError> {
        let Some(queue) = self.queue.get() else {
            return Err(ClusterHttpError::unavailable(
                "primary write worker unavailable",
            ));
        };
        let mut state = queue.state.lock();
        if state.closed {
            return Err(ClusterHttpError::unavailable(
                "primary write worker unavailable",
            ));
        }
        let now = clock();
        state.expire_backup_freeze_if_needed(now);
        let no_active = state.active_tablets.is_empty();
        let deadline = {
            let Some(slot) = state.backup_freeze.as_mut() else {
                return Err(ClusterHttpError::unavailable(
                    "backup freeze reservation missing; reserve before freezing",
                ));
            };
            if slot.owner != *owner || slot.generation != expected_generation {
                return Err(ClusterHttpError::unavailable(
                    "backup freeze owner or generation mismatch",
                ));
            }
            match slot.phase {
                BackupFreezePhase::Reserved => {
                    slot.phase = BackupFreezePhase::Frozen;
                    slot.deadline
                }
                BackupFreezePhase::Frozen => {
                    if no_active && now < slot.deadline {
                        return Ok(BackupFreezeReceipt {
                            generation: slot.generation,
                            phase: slot.phase,
                            remaining_ms: slot.deadline.saturating_duration_since(now).as_millis()
                                as u64,
                        });
                    }
                    slot.deadline
                }
                other => {
                    return Err(ClusterHttpError::unavailable(format!(
                        "backup freeze cannot transition to frozen from phase {other:?}"
                    )));
                }
            }
        };
        queue.collect_ready.notify_all();
        while !state.active_tablets.is_empty() && !state.closed {
            let now = clock();
            if now >= deadline {
                state.expire_backup_freeze_if_needed(now);
                queue.idle_ready.notify_all();
                queue.collect_ready.notify_all();
                return Err(ClusterHttpError::unavailable(
                    "timed out waiting for in-flight primary writes to quiesce for backup cut",
                ));
            }
            let _ = queue.idle_ready.wait_until(&mut state, deadline);
        }
        // Final validity check under lock after draining in-flight writes (R1).
        let final_now = clock();
        state.expire_backup_freeze_if_needed(final_now);
        if state.closed {
            return Err(ClusterHttpError::unavailable(
                "primary write worker closed during backup cut",
            ));
        }
        let Some(slot) = &state.backup_freeze else {
            return Err(ClusterHttpError::unavailable(
                "backup freeze lost while waiting for in-flight writes",
            ));
        };
        if slot.owner != *owner
            || slot.generation != expected_generation
            || slot.phase != BackupFreezePhase::Frozen
            || final_now >= slot.deadline
            || !state.active_tablets.is_empty()
        {
            queue.idle_ready.notify_all();
            queue.collect_ready.notify_all();
            return Err(ClusterHttpError::unavailable(
                "backup freeze expired or was superseded before writes quiesced",
            ));
        }
        Ok(BackupFreezeReceipt {
            generation: slot.generation,
            phase: slot.phase,
            remaining_ms: slot
                .deadline
                .saturating_duration_since(final_now)
                .as_millis() as u64,
        })
    }

    /// Verifies that the owned backup freeze is continuously active (`Frozen | Captured | Checked`),
    /// non-expired, and has zero active write tablets.
    pub(crate) fn verify_backup_freeze_active(
        &self,
        owner: &BackupFreezeOwner,
        expected_generation: u64,
    ) -> Result<BackupFreezeReceipt, ClusterHttpError> {
        self.verify_backup_freeze_active_at(owner, expected_generation, Instant::now)
    }

    fn verify_backup_freeze_active_at(
        &self,
        owner: &BackupFreezeOwner,
        expected_generation: u64,
        clock: impl FnOnce() -> Instant,
    ) -> Result<BackupFreezeReceipt, ClusterHttpError> {
        let Some(queue) = self.queue.get() else {
            return Err(ClusterHttpError::unavailable(
                "primary write worker unavailable",
            ));
        };
        let mut state = queue.state.lock();
        if state.closed {
            return Err(ClusterHttpError::unavailable(
                "primary write worker unavailable",
            ));
        }
        let now = clock();
        if state.expire_backup_freeze_if_needed(now) {
            queue.idle_ready.notify_all();
            queue.collect_ready.notify_all();
        }
        let Some(slot) = &state.backup_freeze else {
            return Err(ClusterHttpError::unavailable("no active backup freeze"));
        };
        if slot.owner != *owner
            || slot.generation != expected_generation
            || !slot.phase.blocks_writes()
            || now >= slot.deadline
            || !state.active_tablets.is_empty()
        {
            return Err(ClusterHttpError::unavailable(format!(
                "backup freeze invalid or expired (phase={:?}, active_tablets={})",
                slot.phase,
                state.active_tablets.len()
            )));
        }
        Ok(BackupFreezeReceipt {
            generation: slot.generation,
            phase: slot.phase,
            remaining_ms: slot.deadline.saturating_duration_since(now).as_millis() as u64,
        })
    }

    /// Transitions an active `Frozen` slot to `Captured` after verifying continuous validity.
    pub(crate) fn mark_backup_captured(
        &self,
        owner: &BackupFreezeOwner,
        expected_generation: u64,
    ) -> Result<BackupFreezeReceipt, ClusterHttpError> {
        self.mark_backup_captured_at(owner, expected_generation, Instant::now)
    }

    fn mark_backup_captured_at(
        &self,
        owner: &BackupFreezeOwner,
        expected_generation: u64,
        clock: impl FnOnce() -> Instant,
    ) -> Result<BackupFreezeReceipt, ClusterHttpError> {
        let Some(queue) = self.queue.get() else {
            return Err(ClusterHttpError::unavailable(
                "primary write worker unavailable",
            ));
        };
        let mut state = queue.state.lock();
        if state.closed {
            return Err(ClusterHttpError::unavailable(
                "primary write worker unavailable",
            ));
        }
        let now = clock();
        if state.expire_backup_freeze_if_needed(now) {
            queue.idle_ready.notify_all();
            queue.collect_ready.notify_all();
        }
        let no_active = state.active_tablets.is_empty();
        let Some(slot) = state.backup_freeze.as_mut() else {
            return Err(ClusterHttpError::unavailable("no active backup freeze"));
        };
        if slot.owner != *owner || slot.generation != expected_generation {
            return Err(ClusterHttpError::unavailable(
                "backup capture owner or generation mismatch",
            ));
        }
        if now >= slot.deadline || !no_active {
            return Err(ClusterHttpError::unavailable(
                "backup freeze expired before capture completed",
            ));
        }
        match slot.phase {
            BackupFreezePhase::Frozen => {
                slot.phase = BackupFreezePhase::Captured;
            }
            BackupFreezePhase::Captured => {}
            other => {
                return Err(ClusterHttpError::unavailable(format!(
                    "backup capture requires frozen state, found {other:?}"
                )));
            }
        }
        Ok(BackupFreezeReceipt {
            generation: slot.generation,
            phase: slot.phase,
            remaining_ms: slot.deadline.saturating_duration_since(now).as_millis() as u64,
        })
    }

    /// Final coordinator Check proof (`Captured -> Checked`): proves this node's freeze stayed
    /// continuously valid from `Frozen` through the cluster's last `Capture` without expiring,
    /// releasing, or reopening a generation.
    pub(crate) fn check_backup_freeze(
        &self,
        owner: &BackupFreezeOwner,
        expected_generation: u64,
    ) -> Result<BackupFreezeReceipt, ClusterHttpError> {
        self.check_backup_freeze_at(owner, expected_generation, Instant::now)
    }

    fn check_backup_freeze_at(
        &self,
        owner: &BackupFreezeOwner,
        expected_generation: u64,
        clock: impl FnOnce() -> Instant,
    ) -> Result<BackupFreezeReceipt, ClusterHttpError> {
        let Some(queue) = self.queue.get() else {
            return Err(ClusterHttpError::unavailable(
                "primary write worker unavailable",
            ));
        };
        let mut state = queue.state.lock();
        if state.closed {
            return Err(ClusterHttpError::unavailable(
                "primary write worker unavailable",
            ));
        }
        let now = clock();
        if state.expire_backup_freeze_if_needed(now) {
            queue.idle_ready.notify_all();
            queue.collect_ready.notify_all();
        }
        let no_active = state.active_tablets.is_empty();
        let Some(slot) = state.backup_freeze.as_mut() else {
            return Err(ClusterHttpError::unavailable("no active backup freeze"));
        };
        if slot.owner != *owner || slot.generation != expected_generation {
            return Err(ClusterHttpError::unavailable(
                "backup check owner or generation mismatch",
            ));
        }
        if now >= slot.deadline || !no_active {
            return Err(ClusterHttpError::unavailable(
                "backup freeze expired before final check",
            ));
        }
        match slot.phase {
            BackupFreezePhase::Captured => {
                slot.phase = BackupFreezePhase::Checked;
            }
            BackupFreezePhase::Checked => {}
            other => {
                return Err(ClusterHttpError::unavailable(format!(
                    "backup check requires captured state, found {other:?}"
                )));
            }
        }
        Ok(BackupFreezeReceipt {
            generation: slot.generation,
            phase: slot.phase,
            remaining_ms: slot.deadline.saturating_duration_since(now).as_millis() as u64,
        })
    }

    /// Releases a live backup reservation or freeze ONLY when `owner` (and optional `generation`)
    /// match the active slot, retiring `(cut_id, attempt)` so it can never be reopened.
    pub(crate) fn release_backup(
        &self,
        owner: &BackupFreezeOwner,
        expected_generation: Option<u64>,
    ) -> bool {
        let Some(queue) = self.queue.get() else {
            return false;
        };
        let mut state = queue.state.lock();
        let matched = state.backup_freeze.as_mut().and_then(|slot| {
            if slot.phase.is_live()
                && slot.owner == *owner
                && expected_generation.is_none_or(|g| g == slot.generation)
            {
                slot.phase = BackupFreezePhase::Released;
                Some((slot.owner.cut_id.clone(), slot.owner.attempt.clone()))
            } else {
                None
            }
        });
        if let Some((cut_id, attempt)) = matched {
            state.retire_backup_owner(&cut_id, &attempt);
            queue.idle_ready.notify_all();
            queue.collect_ready.notify_all();
            true
        } else {
            false
        }
    }

    /// Compatibility wrapper used prior to V2 RPCs: allocates a unique per-call attempt/nonce,
    /// rejects unstarted queues and same-ID renewal, waits for active tablets, and verifies
    /// continuous validity after draining.
    #[cfg(test)]
    pub(super) fn freeze_for_backup(
        &self,
        cut_id: &str,
        lease: Duration,
    ) -> Result<(), ClusterHttpError> {
        let owner = BackupFreezeOwner {
            cut_id: cut_id.to_owned(),
            attempt: format!("legacy-{cut_id}"),
            nonce: format!("legacy-{cut_id}"),
        };
        let Some(queue) = self.queue.get() else {
            return Err(ClusterHttpError::unavailable(
                "primary write worker unavailable",
            ));
        };
        {
            let mut state = queue.state.lock();
            state.expire_backup_freeze_if_needed(Instant::now());
            if let Some(slot) = &state.backup_freeze {
                if slot.phase.is_live() {
                    return Err(ClusterHttpError::unavailable(format!(
                        "another online backup cut '{}' is already in progress",
                        slot.owner.cut_id
                    )));
                }
            }
        }
        let receipt = self.reserve_backup(&owner, lease)?;
        match self.freeze_backup(&owner, receipt.generation) {
            Ok(_) => Ok(()),
            Err(err) => {
                self.release_backup(&owner, Some(receipt.generation));
                Err(err)
            }
        }
    }

    /// Releases a legacy freeze matching `cut_id` (only for legacy non-V2 attempts).
    #[cfg(test)]
    pub(super) fn unfreeze_for_backup(&self, cut_id: &str) {
        let owner = BackupFreezeOwner {
            cut_id: cut_id.to_owned(),
            attempt: format!("legacy-{cut_id}"),
            nonce: format!("legacy-{cut_id}"),
        };
        let _ = self.release_backup(&owner, None);
    }

    pub(super) fn start(&self, runtime: &Arc<ClusterRuntime>) -> Result<(), String> {
        let queue = Arc::new(WriteQueue::new(runtime.config.memory.primary_bytes()));
        if self.queue.set(Arc::clone(&queue)).is_err() {
            return Err("primary write worker already started".into());
        }
        for idx in 0..PRIMARY_WORKERS {
            let weak = Arc::downgrade(runtime);
            let worker_queue = Arc::clone(&queue);
            let cold_mode = Arc::clone(&self.cold_mode);
            std::thread::Builder::new()
                .name(format!("hourwing-primary-write-{idx}"))
                .spawn(move || Self::work(weak, worker_queue, cold_mode))
                .map_err(|err| format!("start primary write worker {idx}: {err}"))?;
        }
        Ok(())
    }

    pub(super) fn submit(&self, subs: Vec<RoutedTabletWrite>) -> WriteReply {
        let (reply, answer) = mpsc::sync_channel(1);
        let deadline = Instant::now() + peer_rpc::PRIMARY_REPLY_WAIT;
        self.enqueue(subs, WriteResponder::Local(reply), deadline)?;
        answer
            .recv_timeout(deadline.saturating_duration_since(Instant::now()))
            .map_err(|_| reply_unavailable())?
    }

    pub(super) fn enqueue(
        &self,
        subs: Vec<RoutedTabletWrite>,
        reply: WriteResponder,
        deadline: Instant,
    ) -> Result<(), ClusterHttpError> {
        let queue = self
            .queue
            .get()
            .ok_or_else(|| ClusterHttpError::unavailable("primary write worker unavailable"))?;
        let subs: Vec<_> = subs.into_iter().map(PrimaryWriteInput::measure).collect();
        let bytes = request_cost(&subs);
        // Preserve the existing single-request limits even when its estimated
        // retained memory exceeds the normal queue budget. It runs alone.
        let amount = bytes.min(queue.byte_limit);
        self.bytes
            .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |pending| {
                (amount <= queue.byte_limit.saturating_sub(pending)).then_some(pending + amount)
            })
            .map_err(|_| ClusterHttpError::unavailable("primary write queue memory limit"))?;
        let credit = WriteCredit {
            bytes: self.bytes.clone(),
            amount,
        };
        let queued_at = Instant::now();
        if queued_at >= deadline || reply.is_closed() {
            return Err(reply_unavailable());
        }
        let tablets = collect_sorted_tablets(&subs);
        if tablets.len() != subs.len() {
            return Err(ClusterHttpError::bad_data(
                "duplicate tablet in primary request",
            ));
        }
        let scope = subs
            .first()
            .map_or(ScopeId::DEFAULT, |item| item.sub.scope_id);
        let samples = subs.iter().map(|item| item.sample_count).sum();
        let mut state = queue.state.lock();
        if state.closed {
            return Err(ClusterHttpError::unavailable(
                "primary write worker unavailable",
            ));
        }
        if state.pending.len() >= QUEUE_DEPTH {
            return Err(ClusterHttpError::unavailable("primary write queue full"));
        }
        state.touch_scope(scope, queued_at);
        let is_quiet = !state.is_dominant_scope(scope, queued_at);
        state.pending.push_back(QueuedWrite {
            subs,
            tablets,
            scope,
            samples,
            reply,
            queued_at,
            start_by: (queued_at + QUEUE_WAIT).min(deadline),
            credit,
        });
        if state.collecting > 0 {
            queue.collect_ready.notify_one();
        } else if is_quiet || state.pending.len() >= GROUP_REQUESTS.min(QUEUE_DEPTH / 2) {
            // Wake any worker waiting in dominant-writer coalescing immediately.
            queue.idle_ready.notify_all();
        } else if !state.pacing_dominant {
            queue.idle_ready.notify_one();
        }
        Ok(())
    }

    /// Claims one conflict-free group of requests whose tablets are disjoint from all currently
    /// executing workers and from any earlier blocked request in FIFO order.
    ///
    /// Uses hybrid coalescing:
    /// - Requests already queued or arriving within `COLLECT_FOR` of enqueue coalesce into one
    ///   group (even across disjoint tablets) so simultaneous multi-tenant arrivals share a
    ///   single WAL `fsync`, commit `fsync`, and parallel per-peer `REPLICATE` fanout.
    ///   A large first request only collects siblings already in the queue.
    /// - Requests arriving while an earlier group is already mid-flight immediately wake an idle
    ///   worker if their tablets are disjoint from `active_tablets`, avoiding head-of-line queue
    ///   wait behind another tenant's in-flight write.
    fn take_group(
        queue: &Arc<WriteQueue>,
        cold_mode: &AtomicBool,
    ) -> Option<(Vec<QueuedWrite>, ActiveTabletsGuard)> {
        Self::claim_group(queue, || cold_mode.load(Ordering::Relaxed))
    }

    fn claim_group(
        queue: &Arc<WriteQueue>,
        cold_mode: impl FnOnce() -> bool,
    ) -> Option<(Vec<QueuedWrite>, ActiveTabletsGuard)> {
        let mut expired = Vec::new();
        let (mut requests, mut claimed, mut amount, seed_quiet) = {
            let mut state = queue.state.lock();
            loop {
                let now = Instant::now();
                if let Some(until) = state.backup_freeze_blocks_writes(now) {
                    if state.closed {
                        return None;
                    }
                    let mut idx = 0usize;
                    while idx < state.pending.len() {
                        if state.pending[idx].reply.is_closed() {
                            state.pending[idx].record_wait(now);
                            state.pending.remove(idx);
                            continue;
                        }
                        if now >= state.pending[idx].start_by {
                            if let Some(item) = state.pending.remove(idx) {
                                item.record_wait(now);
                                expired.push(item);
                            }
                            continue;
                        }
                        idx += 1;
                    }
                    if !expired.is_empty() {
                        drop(state);
                        for item in expired.drain(..) {
                            item.reply_expired();
                        }
                        state = queue.state.lock();
                        continue;
                    }
                    let wake = state
                        .pending
                        .iter()
                        .map(|item| item.start_by)
                        .min()
                        .map_or(until, |d| d.min(until));
                    let _ = queue.idle_ready.wait_until(&mut state, wake);
                    continue;
                }
                state.prune_scopes(now);
                let mut blocked_by_scope: HashMap<ScopeId, BTreeSet<TabletId>> = HashMap::new();
                let mut runnable: Vec<(usize, ScopeId, bool, u64, Instant, Instant, usize)> =
                    Vec::new();
                let mut idx = 0usize;
                while idx < state.pending.len() {
                    if state.pending[idx].reply.is_closed() {
                        state.pending[idx].record_wait(now);
                        state.pending.remove(idx);
                        continue;
                    }
                    if now >= state.pending[idx].start_by {
                        if let Some(item) = state.pending.remove(idx) {
                            item.record_wait(now);
                            expired.push(item);
                        }
                        continue;
                    }
                    let scope = state.pending[idx].scope;
                    let tablets = &state.pending[idx].tablets;
                    let same_scope_blocked = blocked_by_scope
                        .get(&scope)
                        .is_some_and(|set| has_overlap_set(tablets, set));
                    if !has_overlap_set(tablets, &state.active_tablets) && !same_scope_blocked {
                        let dominant = state.is_dominant_scope(scope, now);
                        let vcost = state.scope_vcost(scope);
                        runnable.push((
                            idx,
                            scope,
                            dominant,
                            vcost,
                            state.pending[idx].queued_at,
                            state.pending[idx].start_by,
                            state.pending[idx].credit.amount,
                        ));
                    } else {
                        add_to_set(tablets, blocked_by_scope.entry(scope).or_default());
                    }
                    idx += 1;
                }
                if !runnable.is_empty() {
                    // When multiple scopes compete and ONLY dominant-writer requests are
                    // runnable, coalesce them briefly BEFORE locking shared tablets so a
                    // quiet tenant arriving during the window starts with 0 ms queue wait
                    // and shared disk fsync storms stay bounded.
                    let all_dominant = runnable.iter().all(|r| r.2);
                    let runnable_bytes: usize = runnable.iter().map(|r| r.6).sum();
                    if all_dominant
                        && !state.closed
                        && runnable.len() < GROUP_REQUESTS.min(QUEUE_DEPTH / 2)
                        && runnable_bytes < GROUP_BYTES
                    {
                        if let Some(pace_until) = runnable
                            .iter()
                            .map(|r| (r.4 + DOMINANT_COLLECT_FOR).min(r.5))
                            .min()
                        {
                            if now < pace_until {
                                if !expired.is_empty() {
                                    drop(state);
                                    for item in expired.drain(..) {
                                        item.reply_expired();
                                    }
                                    state = queue.state.lock();
                                    continue;
                                }
                                if !state.pacing_dominant {
                                    state.pacing_dominant = true;
                                    queue.dominant_paced.fetch_add(1, Ordering::Relaxed);
                                    queue.idle_ready.wait_until(&mut state, pace_until);
                                    state.pacing_dominant = false;
                                } else {
                                    queue.idle_ready.wait(&mut state);
                                }
                                continue;
                            }
                        }
                    }
                    let pick = runnable
                        .iter()
                        .min_by_key(|r| (r.2, r.3, r.0))
                        .map(|r| (r.0, !r.2));
                    if let Some((pick_idx, is_quiet)) = pick {
                        if pick_idx > 0 {
                            queue.fair_grants.fetch_add(1, Ordering::Relaxed);
                        }
                        if let Some(first) = state.pending.remove(pick_idx) {
                            let mut claimed = BTreeSet::new();
                            add_to_set(&first.tablets, &mut claimed);
                            add_to_set(&first.tablets, &mut state.active_tablets);
                            state.record_claimed(now, first.scope, first.samples);
                            state.collecting += 1;
                            let amount = first.credit.amount;
                            break (vec![first], claimed, amount, is_quiet);
                        }
                    }
                }
                if !expired.is_empty() {
                    drop(state);
                    for item in expired.drain(..) {
                        item.reply_expired();
                    }
                    state = queue.state.lock();
                    continue;
                }
                if state.closed {
                    return None;
                }
                if let Some(deadline) = state.pending.iter().map(|item| item.start_by).min() {
                    queue.idle_ready.wait_until(&mut state, deadline);
                } else {
                    queue.idle_ready.wait(&mut state);
                }
            }
        };

        for item in expired {
            item.reply_expired();
        }

        // Guard ensures `claimed` is always released back to `active_tablets` even on early exit.
        let mut guard = ActiveTabletsGuard {
            queue: Arc::clone(queue),
            tablets: claimed.clone(),
        };

        // A worker can sleep through an entire change in allocation pressure.
        // Use the mode at the time it claims work for this group.
        let (max_requests, max_bytes) = if cold_mode() {
            (COLD_GROUP_REQUESTS, COLD_GROUP_BYTES)
        } else {
            (GROUP_REQUESTS, GROUP_BYTES)
        };

        // Time spent behind a conflicting writer already counts toward collection.
        // Always drain runnable siblings once, even when there is no time to sleep.
        let until = requests[0].collect_until();
        let mut coalesced_expired = Vec::new();
        let mut piggybacked_dominant_bytes = 0usize;
        let dominant_piggyback_limit = (max_bytes / 4).max(READY_BATCH_BYTES);
        {
            let mut state = queue.state.lock();
            loop {
                let now = Instant::now();
                let mut blocked_by_scope: HashMap<ScopeId, BTreeSet<TabletId>> = HashMap::new();
                let mut saw_oversized_runnable = false;
                let mut idx = 0usize;
                while idx < state.pending.len()
                    && requests.len() < max_requests
                    && amount < max_bytes
                {
                    if state.pending[idx].reply.is_closed() {
                        state.pending[idx].record_wait(now);
                        state.pending.remove(idx);
                        continue;
                    }
                    if now >= state.pending[idx].start_by {
                        if let Some(item) = state.pending.remove(idx) {
                            item.record_wait(now);
                            coalesced_expired.push(item);
                        }
                        continue;
                    }
                    let scope = state.pending[idx].scope;
                    let tablets = &state.pending[idx].tablets;
                    let same_scope_blocked = blocked_by_scope
                        .get(&scope)
                        .is_some_and(|set| has_overlap_set(tablets, set));
                    let conflict = same_scope_blocked
                        || tablets.iter().any(|tid| {
                            !claimed.contains(tid) && state.active_tablets.contains(tid)
                        });
                    if conflict {
                        add_to_set(tablets, blocked_by_scope.entry(scope).or_default());
                        idx += 1;
                        continue;
                    }
                    let req_bytes = state.pending[idx].credit.amount;
                    let dominant_sibling = seed_quiet && state.is_dominant_scope(scope, now);
                    let exceeds_piggyback = dominant_sibling
                        && piggybacked_dominant_bytes.saturating_add(req_bytes)
                            > dominant_piggyback_limit;
                    if req_bytes > max_bytes.saturating_sub(amount) || exceeds_piggyback {
                        if !has_overlap_set(tablets, &claimed) {
                            saw_oversized_runnable = true;
                        }
                        add_to_set(tablets, blocked_by_scope.entry(scope).or_default());
                        idx += 1;
                        continue;
                    }
                    if let Some(write) = state.pending.remove(idx) {
                        add_to_set(&write.tablets, &mut claimed);
                        add_to_set(&write.tablets, &mut guard.tablets);
                        add_to_set(&write.tablets, &mut state.active_tablets);
                        state.record_claimed(now, write.scope, write.samples);
                        amount += write.credit.amount;
                        if dominant_sibling {
                            piggybacked_dominant_bytes += write.credit.amount;
                        }
                        requests.push(write);
                    }
                }
                if saw_oversized_runnable {
                    queue.idle_ready.notify_one();
                }
                if requests.len() >= max_requests
                    || amount >= max_bytes
                    || state.closed
                    || state.backup_freeze_blocks_writes(Instant::now()).is_some()
                    || Instant::now() >= until
                {
                    break;
                }
                if queue
                    .collect_ready
                    .wait_until(&mut state, until)
                    .timed_out()
                {
                    break;
                }
            }
            state.collecting = state.collecting.saturating_sub(1);
            if !state.pending.is_empty() && state.collecting == 0 {
                queue.idle_ready.notify_one();
            }
        }

        for item in coalesced_expired {
            item.reply_expired();
        }

        Some((requests, guard))
    }

    fn work(runtime: Weak<ClusterRuntime>, queue: Arc<WriteQueue>, cold_mode: Arc<AtomicBool>) {
        // Never hold a strong `Arc<ClusterRuntime>` while sleeping in `take_group`, otherwise
        // `ClusterRuntime` cannot drop and call `PrimaryWrites::drop` to close the queue.
        while let Some((requests, active_guard)) = Self::take_group(&queue, &cold_mode) {
            let Some(runtime_ref) = runtime.upgrade() else {
                let now = Instant::now();
                for request in requests {
                    request.record_wait(now);
                }
                return;
            };
            let mut work = Vec::with_capacity(requests.len());
            let mut responders = Vec::with_capacity(requests.len());
            for request in requests {
                let now = Instant::now();
                request.record_wait(now);
                if request.reply.is_closed() {
                    continue;
                }
                if now >= request.start_by {
                    request.reply_expired();
                } else {
                    if let Some(first) = request.subs.first() {
                        tracing::trace!(target: WRITE_TRACE, parent: None,
                            job = first.sub.trace_tag(),
                            primary = first.sub.primary_node.0,
                            queue_us = now.duration_since(request.queued_at).as_micros() as u64,
                            start_budget_left_us = request.start_by.duration_since(now).as_micros() as u64,
                            "primary started");
                    }
                    work.push(request.subs);
                    responders.push((request.reply, request.credit, request.queued_at));
                }
            }
            if work.is_empty() {
                continue;
            }
            match runtime_ref.run_primary_group_split(work) {
                Ok((results, lease_anchor, had_new_series)) => {
                    if let Some(product) = &runtime_ref.product {
                        product
                            .writes
                            .cold_mode
                            .store(had_new_series, Ordering::Relaxed);
                    }
                    let mut deferred_to_explain = Vec::new();
                    // 1. Deliver EVERY ready reply (all accepted writes & non-429 errors) FIRST!
                    for ((reply, credit, queued_at), item) in responders.into_iter().zip(results) {
                        let elapsed_ns =
                            lease_anchor.saturating_duration_since(queued_at).as_nanos() as u64;
                        match item {
                            PrimaryGroupReply::Ready(mut result) => {
                                if let Ok(response) = &mut result {
                                    let leases = match response {
                                        PrimaryReply::Accepted(leases)
                                        | PrimaryReply::Quota { leases, .. } => leases,
                                    };
                                    for lease in leases {
                                        lease.queued_ns = elapsed_ns;
                                    }
                                }
                                reply.send(result);
                                drop(credit);
                            }
                            PrimaryGroupReply::DeferredQuota { work, mut leases } => {
                                // Stamp `queued_ns` from `lease_anchor` BEFORE handing off so
                                // 429 explanation wait is NEVER added to lease queued_ns.
                                for lease in &mut leases {
                                    lease.queued_ns = elapsed_ns;
                                }
                                let deadline = queued_at + crate::peer_rpc::PRIMARY_REPLY_WAIT;
                                deferred_to_explain.push((work, leases, reply, credit, deadline));
                            }
                        }
                    }
                    // 2. Release the primary write-group active guard BEFORE offloading 429 work!
                    drop(active_guard);
                    // 3. Dispatch uncached 429 explanations to the bounded single-flight executor.
                    if !deferred_to_explain.is_empty() {
                        if let Some(product) = &runtime_ref.product {
                            for (work, leases, reply, credit, deadline) in deferred_to_explain {
                                product.quota_explain.submit(
                                    &runtime_ref,
                                    work,
                                    leases,
                                    reply,
                                    credit,
                                    deadline,
                                );
                            }
                        }
                    }
                }
                Err(error) => {
                    for (reply, _credit, _) in responders {
                        reply.send(Err(error.clone()));
                    }
                }
            }
        }
    }

    pub(super) fn reserve_replica<F: hourwing_faultfs::Fs>(
        &self,
        from: NodeId,
        prepared: &PreparedReplicateBatch<F>,
    ) -> Option<colocated::Replica> {
        match prepared {
            PreparedReplicateBatch::Pending {
                tentative_results,
                wal_sync_ops,
                ..
            } => self
                .traffic
                .reserve(from, tentative_results.len(), *wal_sync_ops),
            PreparedReplicateBatch::Immediate(_) => None,
        }
    }

    pub(super) fn note_replica_flush(&self, replica: colocated::Replica, started: Instant) {
        self.traffic.replica(replica, started, started.elapsed());
    }

    pub(super) fn replica_flush<T>(&self, rows: usize, flush: impl FnOnce() -> T) -> T {
        self.foreground.replica_flush(rows, flush)
    }

    pub(super) fn hot_flushes(&self) -> Option<u64> {
        (!self.cold_mode.load(Ordering::Relaxed))
            .then(|| self.shared_flush_hints.load(Ordering::Relaxed))
    }

    pub(super) fn foreground_busy(&self) -> bool {
        self.foreground.foreground_busy()
    }

    pub(super) fn write_active(&self) -> bool {
        self.foreground.write_active()
    }

    pub(super) fn record_query(&self) {
        self.foreground.record_query();
    }

    pub(super) fn query_active(&self) -> bool {
        self.foreground.query_active()
    }

    pub(super) fn yield_to_wal(&self, remaining: &mut Duration) {
        let waited = self.foreground.yield_to_wal(remaining);
        if !waited.is_zero() {
            self.maintenance_yield_us
                .fetch_add(waited.as_micros() as u64, Ordering::Relaxed);
        }
    }

    pub(super) fn status(&self) -> serde_json::Value {
        json!({
            "groups": self.groups.load(Ordering::Relaxed),
            "requests": self.requests.load(Ordering::Relaxed),
            "multi_job_groups": self.multi_job_groups.load(Ordering::Relaxed),
            "primary_wal_groups": self.wal_groups.load(Ordering::Relaxed),
            "replica_calls": self.replica_calls.load(Ordering::Relaxed),
            "primary_commit_groups": self.commit_groups.load(Ordering::Relaxed),
        })
    }

    pub(super) fn append_metrics(&self, out: &mut String) {
        for (name, value) in [
            ("groups_total", self.groups.load(Ordering::Relaxed)),
            ("wal_groups_total", self.wal_groups.load(Ordering::Relaxed)),
            (
                "maintenance_yield_microseconds_total",
                self.maintenance_yield_us.load(Ordering::Relaxed),
            ),
            (
                "shared_flush_hints_total",
                self.shared_flush_hints.load(Ordering::Relaxed),
            ),
            (
                "replica_calls_total",
                self.replica_calls.load(Ordering::Relaxed),
            ),
            (
                "commit_groups_total",
                self.commit_groups.load(Ordering::Relaxed),
            ),
        ] {
            let _ = writeln!(out, "# TYPE hourwing_primary_write_{name} counter");
            let _ = writeln!(out, "hourwing_primary_write_{name} {value}");
        }
        let _ = writeln!(out, "# TYPE hourwing_primary_write_queue_bytes gauge");
        let _ = writeln!(
            out,
            "hourwing_primary_write_queue_bytes {}",
            self.bytes.load(Ordering::Relaxed)
        );
        let (fair_grants, dominant_paced) = self.queue.get().map_or((0, 0), |q| {
            (
                q.fair_grants.load(Ordering::Relaxed),
                q.dominant_paced.load(Ordering::Relaxed),
            )
        });
        for (name, value) in [
            ("write_fair_grants_total", fair_grants),
            ("write_tenant_throttled_total", dominant_paced),
        ] {
            let _ = writeln!(out, "# TYPE hourwing_storage_scheduler_{name} counter");
            let _ = writeln!(out, "hourwing_storage_scheduler_{name} {value}");
        }
    }

    pub(in crate::runtime) fn record_wal_group(&self, count: u64) {
        self.wal_groups.fetch_add(count, Ordering::Relaxed);
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(in crate::runtime) enum PlacementStage {
    Admission,
    RefreshedAdmission,
    Commit,
    Reply,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(in crate::runtime) enum RejectPhase {
    Admission,
    Prefix,
    Append,
    Replication,
    Verify,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(in crate::runtime) enum RejectBranch {
    Group,
    Snapshot,
    Plan,
    Pair,
    Route,
    FenceMissing,
    FenceChanged,
    LeaseMissing,
    LeaseRevoked,
    LeaseEpoch,
    LeaseNoGrant,
    LeaseExpired,
    LeaseUnavailable,
    PendingFrames,
    Prepare,
    WalReceipt,
    ReplicaSetup,
    ReplicaEncode,
    ReplicaRpc,
    ReplicaReply,
    ReplicaFanout,
    ReceiptCount,
    ReceiptMismatch,
    ReceiptNegative,
    ReceiptWatermark,
    CommitSnapshot,
    CommitHealth,
    CommitPrefix,
    CommitPrepare,
    CommitFlush,
    CommitPublish,
    Uncommitted,
    Poisoned,
}

impl RejectBranch {
    pub(in crate::runtime) fn lease(error: &ContractError) -> Self {
        match error {
            ContractError::LeaseRevoked { .. } => Self::LeaseRevoked,
            ContractError::StaleEpoch { .. } => Self::LeaseEpoch,
            ContractError::ReadLeaseExpiredDuringExecution { .. } => Self::LeaseExpired,
            _ => Self::LeaseUnavailable,
        }
    }
}

// Keep the evidence on the error selected by remember_write_error. Neither
// the first job key nor another tablet's successful ticket identifies a failure.
#[derive(Clone, Debug)]
pub(in crate::runtime) struct WriteRejection {
    phase: RejectPhase,
    branch: RejectBranch,
    location: Option<(TabletId, Epoch, Option<Epoch>)>,
}

impl ClusterHttpError {
    pub(in crate::runtime) fn rejected_at(
        self,
        phase: RejectPhase,
        branch: RejectBranch,
        tablet: TabletId,
        requested: Epoch,
        installed: Option<Epoch>,
    ) -> Self {
        self.write_rejection(phase, branch, Some((tablet, requested, installed)))
    }

    pub(in crate::runtime) fn write_rejection(
        mut self,
        phase: RejectPhase,
        branch: RejectBranch,
        location: Option<(TabletId, Epoch, Option<Epoch>)>,
    ) -> Self {
        if self.rejection.is_none()
            && tracing::event_enabled!(target: WRITE_TRACE, tracing::Level::TRACE)
        {
            self.rejection = Some(Box::new(WriteRejection {
                phase,
                branch,
                location,
            }));
        }
        self
    }
}

struct PrimaryTrace {
    jobs: Vec<Option<u64>>,
    phase: RejectPhase,
    since: Option<Instant>,
    elapsed: [u64; 5],
}

impl PrimaryTrace {
    fn new(requests: &[Vec<PrimaryWriteInput>]) -> Self {
        let since =
            tracing::event_enabled!(target: WRITE_TRACE, tracing::Level::TRACE).then(Instant::now);
        let jobs = if since.is_some() {
            requests
                .iter()
                .map(|subs| subs.first().map(|s| s.sub.trace_tag()))
                .collect()
        } else {
            Vec::new()
        };
        Self {
            jobs,
            phase: RejectPhase::Admission,
            since,
            elapsed: [0; 5],
        }
    }

    fn enter(&mut self, phase: RejectPhase) {
        if let Some(since) = self.since.as_mut() {
            let now = Instant::now();
            self.elapsed[self.phase as usize] = now.duration_since(*since).as_micros() as u64;
            *since = now;
        }
        self.phase = phase;
    }

    fn group_error<T>(
        &self,
        id: NodeId,
        error: &ClusterHttpError,
        branch: RejectBranch,
        jobs: &[Result<T, ClusterHttpError>],
    ) {
        let appending = matches!(
            self.phase,
            RejectPhase::Append | RejectPhase::Replication | RejectPhase::Verify
        );
        for index in 0..self.jobs.len() {
            // An earlier admission or prefix rejection belongs only to this
            // job. The error returned to every caller still sets the status.
            let (cause, verified) = match jobs.get(index) {
                Some(Err(prior)) => (prior, None),
                Some(Ok(_)) if appending => (error, Some(0)),
                _ => (error, None),
            };
            self.rejected(index, id, cause, error.status_code, verified, branch);
        }
    }

    fn reject(
        &self,
        index: usize,
        id: NodeId,
        error: ClusterHttpError,
        entered_append: bool,
        verified_tablets: usize,
    ) -> PrimaryGroupReply {
        self.rejected(
            index,
            id,
            &error,
            error.status_code,
            entered_append.then_some(verified_tablets),
            RejectBranch::Group,
        );
        PrimaryGroupReply::Ready(Err(error))
    }

    fn rejected(
        &self,
        index: usize,
        id: NodeId,
        error: &ClusterHttpError,
        status: u16,
        verified: Option<usize>,
        fallback: RejectBranch,
    ) {
        let Some(Some(job)) = self.jobs.get(index) else {
            return;
        };
        let failure = error.rejection.as_deref();
        let location = failure.and_then(|r| r.location);
        let mut elapsed = self.elapsed;
        if let Some(since) = self.since {
            elapsed[self.phase as usize] = since.elapsed().as_micros() as u64;
        }
        let [admission_us, prefix_us, append_us, replication_us, verify_us] = elapsed;
        // Group timings up to this decision. A sibling or earlier attempt may have committed.
        tracing::trace!(target: WRITE_TRACE, parent: None,
            job = *job, primary = id.0, stage = ?error.placement,
            entered_append = verified.is_some(), verified_tablets = verified.unwrap_or(0), status,
            phase = ?failure.map_or(self.phase, |r| r.phase),
            branch = ?failure.map_or(fallback, |r| r.branch),
            tablet = location.map(|(tablet, _, _)| tablet.0),
            requested_epoch = location.map(|(_, requested, _)| requested.0),
            installed_epoch = location.and_then(|(_, _, installed)| installed).map(|e| e.0),
            admission_us, prefix_us, append_us, replication_us, verify_us,
            "primary rejected");
    }
}

// Copy only the first rejected fence in a group. Inspect the same immutable
// route and write to stderr after releasing the storage and lease locks.
struct RejectedPlacement {
    group: ScopeGroupId,
    tablet: TabletId,
    slots: SlotRange,
    role: TabletRole,
    installed: Epoch,
    fenced: Epoch,
    requested: Epoch,
    secondary: Option<NodeId>,
}

impl RejectedPlacement {
    fn capture(
        fence: &TabletFenceState,
        group: ScopeGroupId,
        requested: Epoch,
        secondary: Option<NodeId>,
    ) -> Self {
        Self {
            group,
            tablet: fence.tablet_id,
            slots: fence.slot_range,
            role: fence.role,
            installed: fence.installed_epoch,
            fenced: fence.fenced_epoch,
            requested,
            secondary,
        }
    }

    fn warn(self, stage: PlacementStage, id: NodeId, snapshot: &RoutingTableSnapshot) {
        static LAST: [AtomicU64; 4] = [const { AtomicU64::new(0) }; 4];
        if !crate::control_plane::sample_routing_rejection(&LAST[stage as usize]) {
            return;
        }
        let route = snapshot
            .group_topology(self.group)
            .and_then(|topology| topology.tablet_for_slot(SlotId(self.slots.start)))
            .ok();
        let secondary = route.and_then(|r| r.secondary.as_ref());
        tracing::warn!(
            parent: None,
            stage = ?stage,
            catalog_version = snapshot.catalog_version(),
            requested_epoch = self.requested.0,
            installed_epoch = self.installed.0,
            fenced_epoch = self.fenced.0,
            local_primary = self.role == TabletRole::Primary,
            route_epoch = ?route.map(|r| r.epoch.0),
            tablet_matches = route.is_some_and(|r| r.tablet_id == self.tablet && r.slot_range == self.slots),
            primary_matches = route.is_some_and(|r| r.primary.node_id == id),
            primary_healthy = route.is_some_and(|r| r.primary.healthy),
            lease_valid = route.is_some_and(|r| r.primary.read_lease_valid),
            secondary_matches = secondary.map(|r| r.node_id) == self.secondary,
            secondary_healthy = ?secondary.map(|r| r.healthy),
            "RF=2 write placement unavailable"
        );
    }
}

fn check_route_snapshot(
    id: NodeId,
    snap: &RoutingTableSnapshot,
    fence: &hourwing_tablet_store::TabletFenceSnapshotEntry,
    group: ScopeGroupId,
    epoch: Epoch,
    secondary: Option<NodeId>,
    single: bool,
) -> Result<(), ClusterHttpError> {
    let placed = active_primary_fields(
        snap,
        group,
        id,
        fence.tablet_id,
        fence.slot_range,
        fence.role,
        fence.installed_epoch,
        fence.fenced_epoch,
    )
    .is_some_and(|route| match (route.secondary.as_ref(), secondary) {
        (Some(replica), Some(secondary)) => replica.node_id == secondary && replica.healthy,
        (None, None) => single,
        _ => false,
    });
    if fence.installed_epoch != epoch || !placed {
        RejectedPlacement {
            group,
            tablet: fence.tablet_id,
            slots: fence.slot_range,
            role: fence.role,
            installed: fence.installed_epoch,
            fenced: fence.fenced_epoch,
            requested: epoch,
            secondary,
        }
        .warn(PlacementStage::Reply, id, snap);
        return Err(ClusterHttpError {
            placement: Some(PlacementStage::Reply),
            ..ClusterHttpError::unavailable("RF=2 write placement unavailable")
        });
    }
    Ok(())
}

fn check_route(
    id: NodeId,
    snap: &RoutingTableSnapshot,
    fence: &TabletFenceState,
    group: ScopeGroupId,
    epoch: Epoch,
    secondary: Option<NodeId>,
    single: bool,
) -> Result<(), ClusterHttpError> {
    let placed = active_primary(snap, group, id, fence).is_some_and(|route| {
        match (route.secondary.as_ref(), secondary) {
            (Some(replica), Some(secondary)) => replica.node_id == secondary && replica.healthy,
            // Only single-node mode places a tablet on one disk.
            (None, None) => single,
            _ => false,
        }
    });
    if fence.installed_epoch != epoch || !placed {
        return Err(ClusterHttpError::unavailable(
            "RF=2 write placement unavailable",
        ));
    }
    Ok(())
}

// A grant for the installed primary can arrive after the cached routing reply.
// A stale request, a different pair at the same epoch or an unhealthy secondary
// alone is not evidence that this primary's cache is behind.
fn primary_route_behind(
    snapshot: &RoutingTableSnapshot,
    fence: &TabletFenceState,
    sub: &RoutedTabletWrite,
) -> bool {
    if fence.role != TabletRole::Primary
        || fence.installed_epoch != sub.epoch
        || fence.fenced_epoch != sub.epoch
    {
        return false;
    }
    snapshot
        .group_topology(sub.scope_group)
        .and_then(|topology| topology.tablet_for_slot(SlotId(fence.slot_range.start)))
        .is_ok_and(|route| {
            route.tablet_id == sub.tablet_id
                && route.slot_range == fence.slot_range
                && (route.epoch < sub.epoch
                    || (route.epoch == sub.epoch
                        && route.primary.node_id == sub.primary_node
                        && route.secondary.as_ref().map(|s| s.node_id) == sub.secondary_node
                        && !route.primary.read_lease_valid))
        })
}

fn storage_error(error: ContractError) -> ClusterHttpError {
    ClusterHttpError::unavailable(error.to_string())
}

fn remember_frame(batches: &mut ReplicaBatches, secondary: Option<NodeId>, frame: ReplicateWrite) {
    // An exact retry may have found a receipt staged by another request in this
    // group. Only its first frame is forwarded, in per-tablet sequence order.
    batches
        .entry(secondary)
        .or_default()
        .entry((frame.tablet, frame.seq))
        .or_insert(frame);
}

impl ClusterRuntime {
    #[allow(clippy::too_many_arguments)]
    pub(in crate::runtime) fn check_large_primary_frame(
        &self,
        sub: &RoutedTabletWrite,
        new: &[SeriesDef],
        known: &[SeriesDef],
        rows: &[(SeriesId, i64, SampleValue)],
        starts: &[i64],
        exemplars: &[WriteExemplar],
        limit: usize,
    ) -> Result<(), ClusterHttpError> {
        if sub.secondary_node.is_none() && self.single_replica() {
            return Ok(()); // No frame leaves a single node.
        }
        sub.secondary_node
            .ok_or_else(|| ClusterHttpError::unavailable("RF=2 secondary required"))?;
        // Use the longest possible sequence encoding: the exact sequence is
        // assigned only while staging the WAL group.
        let seq = TabletSeq(u64::MAX);
        let definitions = new
            .iter()
            .cloned()
            .map(|mut def| {
                def.first_origin = OriginSeq::new(sub.epoch, seq, 0);
                def
            })
            .chain(known.iter().cloned())
            .collect();
        let rows = rows
            .iter()
            .enumerate()
            .map(|(i, (series_id, timestamp_ms, value))| {
                let start = starts.get(i).copied().unwrap_or(0);
                let ordinal = u32::try_from(i)
                    .map_err(|_| ClusterHttpError::bad_data("sample ordinal overflow"))?;
                Ok(TimedSample {
                    series_id: *series_id,
                    timestamp_ms: *timestamp_ms,
                    start_timestamp_ms: start,
                    value: value.clone(),
                    origin: OriginSeq::new(sub.epoch, seq, ordinal),
                })
            })
            .collect::<Result<_, ClusterHttpError>>()?;
        let exemplars = exemplars
            .iter()
            .enumerate()
            .map(|(i, ex)| {
                let ordinal = u32::try_from(i)
                    .map_err(|_| ClusterHttpError::bad_data("exemplar ordinal overflow"))?;
                Ok(TimedExemplar {
                    series_id: ex.series_id,
                    timestamp_ms: ex.timestamp_ms,
                    value: ex.value,
                    labels: ex.labels.clone(),
                    origin: OriginSeq::new(sub.epoch, seq, ordinal),
                })
            })
            .collect::<Result<_, ClusterHttpError>>()?;
        let frame = ReplicateWrite {
            group: sub.scope_group,
            tablet: sub.tablet_id,
            // Recovery may target a later epoch. The row origins are preserved.
            epoch: Epoch(u64::MAX),
            scope: sub.scope_id,
            seq,
            id: sub.sub_batch_id,
            digest: sub.payload_sha256,
            definitions,
            rows: ReplicateSamples::Full(rows),
            exemplars,
        };
        wire::encode_replicate_writes(&[&frame], limit).map_err(|error| {
            ClusterHttpError::unavailable(format!("single secondary frame: {error}"))
        })?;
        Ok(())
    }

    #[cfg(test)]
    fn run_primary_group(
        &self,
        requests: Vec<Vec<PrimaryWriteInput>>,
    ) -> Result<(Vec<WriteReply>, Instant, bool), ClusterHttpError> {
        let (split, lease_anchor, had_new_series) = self.run_primary_group_split(requests)?;
        let resolved = split
            .into_iter()
            .map(|item| match item {
                PrimaryGroupReply::Ready(res) => res,
                PrimaryGroupReply::DeferredQuota { work, leases } => {
                    let err = self.resolve_pending_quota_explain(&work, None, None);
                    Ok(PrimaryReply::Quota {
                        quota: err.message,
                        rejected: err.rejected,
                        leases,
                    })
                }
            })
            .collect();
        Ok((resolved, lease_anchor, had_new_series))
    }

    fn plan_primary_writes(
        &self,
        id: NodeId,
        node: &StorageNode,
        requests: &[Vec<PrimaryWriteInput>],
        snapshot: Arc<RoutingTableSnapshot>,
        current: impl FnOnce() -> Result<Arc<RoutingTableSnapshot>, ControlPlaneError>,
    ) -> Result<PrimaryWritePlan, ClusterHttpError> {
        let single = self.single_replica();
        let missing_route = |view: &RoutingTableSnapshot| {
            requests.iter().flatten().any(|input| {
                let sub = &input.sub;
                !sub.scope_id.is_reserved() && view.resolve_route_key(sub.scope_id).is_none()
            })
        };
        let plan = |snapshot: Arc<RoutingTableSnapshot>, stage| {
            let mut behind = false;
            let mut rejected = None;
            let mut tickets = WriteTickets::new();
            let mut admissions = Vec::with_capacity(requests.len());
            let mut targets = BTreeMap::new();
            let mut caught_up_tablets = BTreeSet::new();
            let pool = node.pool.read();
            check_product_storage_health(&pool)?;
            let leases = node.leases.read();
            for subs in requests {
                let mut planned = Vec::with_capacity(subs.len());
                let result: Result<(), ClusterHttpError> = subs.iter().try_for_each(|input| {
                    let sub = &input.sub;
                    let refuse = |error: ClusterHttpError, branch, installed| {
                        error.rejected_at(
                            RejectPhase::Admission,
                            branch,
                            sub.tablet_id,
                            sub.epoch,
                            installed,
                        )
                    };
                    if sub.primary_node != id || (sub.secondary_node.is_none() && !single) {
                        return Err(refuse(
                            ClusterHttpError::unavailable("RF=2 secondary required"),
                            RejectBranch::Pair,
                            None,
                        ));
                    }
                    let secondary = sub.secondary_node;
                    let fence = pool
                        .tablet_fence_state(sub.tablet_id)
                        .map_err(|e| refuse(storage_error(e), RejectBranch::FenceMissing, None))?;
                    let installed = Some(fence.installed_epoch);
                    let ticket = || {
                        let lease = leases.get(&sub.tablet_id).ok_or_else(|| {
                            refuse(
                                ClusterHttpError::unavailable("primary lease missing"),
                                RejectBranch::LeaseMissing,
                                installed,
                            )
                        })?;
                        lease
                            .check_before_read(
                                sub.epoch,
                                fence.committed_seq,
                                None,
                                self.clock.as_ref(),
                            )
                            .map_err(|e| {
                                // With no watermark, an unavailable grant at the matching
                                // epoch has either been withdrawn or reached its deadline.
                                let branch = match &e {
                                    ContractError::ReadLeaseUnavailable { .. }
                                        if lease.epoch() != sub.epoch =>
                                    {
                                        RejectBranch::LeaseEpoch
                                    }
                                    ContractError::ReadLeaseUnavailable { .. }
                                        if lease.expires_at().is_none() =>
                                    {
                                        RejectBranch::LeaseNoGrant
                                    }
                                    ContractError::ReadLeaseUnavailable { .. } => {
                                        RejectBranch::LeaseExpired
                                    }
                                    _ => RejectBranch::lease(&e),
                                };
                                refuse(storage_error(e), branch, installed)
                            })
                    };
                    if let Err(mut error) = check_route(
                        id,
                        &snapshot,
                        fence,
                        sub.scope_group,
                        sub.epoch,
                        secondary,
                        single,
                    ) {
                        error.placement = Some(stage);
                        behind |= !single
                            && primary_route_behind(&snapshot, fence, sub)
                            && ticket().is_ok();
                        rejected.get_or_insert_with(|| {
                            RejectedPlacement::capture(fence, sub.scope_group, sub.epoch, secondary)
                        });
                        return Err(refuse(error, RejectBranch::Route, installed));
                    }
                    // No secondary can miss a series definition in single-node mode.
                    let secondary_caught_up = secondary.is_none()
                        || active_primary(&snapshot, sub.scope_group, id, fence)
                            .and_then(|route| route.secondary.as_ref())
                            .is_some_and(|replica| {
                                Some(replica.node_id) == secondary
                                    && replica.healthy
                                    && replica.coverage.is_fully_caught_up()
                            });
                    planned.push((
                        sub.tablet_id,
                        sub.scope_group,
                        sub.epoch,
                        secondary,
                        secondary_caught_up,
                        ticket()?,
                    ));
                    Ok(())
                });
                admissions.push(result.map(|()| {
                    for (tablet, group, epoch, secondary, secondary_caught_up, ticket) in planned {
                        tickets.entry((id, tablet)).or_insert(ticket);
                        targets.insert(tablet, (group, epoch, secondary));
                        if secondary_caught_up {
                            caught_up_tablets.insert(tablet);
                        }
                    }
                }));
            }
            let plan = PrimaryWritePlan {
                snapshot,
                admissions,
                tickets,
                targets,
                caught_up_tablets,
            };
            Ok::<_, ClusterHttpError>((plan, behind, rejected))
        };

        if !missing_route(&snapshot) {
            let (cached, behind, rejected) = plan(snapshot, PlacementStage::Admission)?;
            if !behind {
                if let Some(rejected) = rejected {
                    rejected.warn(PlacementStage::Admission, id, &cached.snapshot);
                }
                return Ok(cached);
            }
        }
        // Refresh once for the whole group outside the storage locks. Rebuild
        // all tickets and replication targets before recovery or any new WAL work.
        let snapshot =
            current().map_err(|error| ClusterHttpError::unavailable(error.to_string()))?;
        if missing_route(&snapshot) {
            return Err(ClusterHttpError::unavailable(
                "primary quota route unavailable",
            ));
        }
        let (checked, _, rejected) = plan(snapshot, PlacementStage::RefreshedAdmission)?;
        if let Some(rejected) = rejected {
            rejected.warn(PlacementStage::RefreshedAdmission, id, &checked.snapshot);
        }
        Ok(checked)
    }

    fn recover_primary_prefix(
        &self,
        id: NodeId,
        node: &StorageNode,
        tickets: &WriteTickets,
        targets: &PrimaryTargets,
        through: Option<TabletSeq>,
        trace: &PrimaryTrace,
    ) -> Result<TabletFailures, ClusterHttpError> {
        // A lost group reply can leave several durable frames on one tablet.
        // Fetch the prefix independently of which client happens to retry first.
        let mut failed = TabletFailures::new();
        let mut recovery = ReplicaBatches::new();
        {
            let pool = node.pool.read();
            for (&tablet, &(group, epoch, secondary)) in targets {
                let ticket = &tickets[&(id, tablet)];
                let result = node
                    .check_primary_ticket_at(
                        &pool,
                        ticket,
                        self.clock.as_ref(),
                        Some(RejectPhase::Prefix),
                    )
                    .and_then(|fence| {
                        pool.pending_primary_replication(tablet, epoch)
                            .map_err(|e| {
                                storage_error(e).rejected_at(
                                    RejectPhase::Prefix,
                                    RejectBranch::PendingFrames,
                                    tablet,
                                    epoch,
                                    Some(fence.installed_epoch),
                                )
                            })
                    });
                match result {
                    Ok(frames) => {
                        for frame in frames {
                            if through.is_some_and(|cut| frame.tablet_seq > cut) {
                                break;
                            }
                            remember_frame(
                                &mut recovery,
                                secondary,
                                ReplicateWrite {
                                    group,
                                    tablet,
                                    epoch,
                                    scope: frame.scope_id,
                                    seq: frame.tablet_seq,
                                    id: frame.sub_batch_id,
                                    digest: frame.payload_sha256,
                                    definitions: frame.inline_series_defs,
                                    rows: ReplicateSamples::Full(frame.samples),
                                    exemplars: frame.exemplars,
                                },
                            );
                        }
                    }
                    Err(error) => {
                        failed.insert(tablet, error);
                    }
                }
            }
        }
        let (recovery_failed, _) = self.replicate_primary_prefix(
            id,
            node,
            tickets,
            recovery,
            colocated::Collect::Off,
            trace,
        )?;
        failed.extend(recovery_failed);
        Ok(failed)
    }

    /// A departing secondary can report a higher cut before the incumbent
    /// syncs its commit. Enrollment exports only the committed prefix, so
    /// history copying cannot supply this tail. Replay only up to the cut
    /// while unverified; on a verified, dual-covered pair without handoff,
    /// also replay any stranded uncommitted WAL tail (`durable_seq > committed_seq`).
    pub(super) fn repair_primary_prefix(
        &self,
        a: &crate::control_plane::repair::TabletAssignment,
    ) -> Result<bool, ClusterHttpError> {
        let (id, node) = self.product_node()?;
        let Some(_claim) = self.product()?.writes.try_claim_repair(a.tablet) else {
            return Ok(false);
        };
        let snapshot = self
            .control_plane
            .current_routing_snapshot(self.clock.now())
            .map_err(|e| ClusterHttpError::unavailable(e.to_string()))?;
        let recover_tail = a.verified && a.pair_covered && !a.handoff;
        let (ticket, through, target_seq) = {
            let pool = node.pool.read();
            check_product_storage_health(&pool)?;
            let fence = pool.tablet_fence_state(a.tablet).map_err(storage_error)?;
            if id != a.primary
                || a.secondary.is_none()
                || fence.durable_seq < a.required
                || pool.identity_paused()
            {
                return Err(ClusterHttpError::unavailable(
                    "primary repair prefix unavailable",
                ));
            }
            check_route(id, &snapshot, fence, a.group, a.epoch, a.secondary, false)?;
            let (through, target_seq) = if recover_tail {
                if fence.committed_seq < a.required || fence.durable_seq <= fence.committed_seq {
                    return Ok(false);
                }
                (None, fence.durable_seq)
            } else {
                if fence.committed_seq >= a.required {
                    return Ok(false);
                }
                (Some(a.required), a.required)
            };
            let ticket = node
                .leases
                .read()
                .get(&a.tablet)
                .ok_or_else(|| ClusterHttpError::unavailable("primary lease missing"))?
                .check_before_read(a.epoch, fence.committed_seq, None, self.clock.as_ref())
                .map_err(storage_error)?;
            (ticket, through, target_seq)
        };
        #[cfg(test)]
        commit_skew_tests::maybe_pause_in_prefix_repair(&self.product()?.cluster_name, a.tablet);
        let mut trace = PrimaryTrace::new(&[]);
        trace.enter(RejectPhase::Prefix);
        let mut failed = self.recover_primary_prefix(
            id,
            node,
            &WriteTickets::from([((id, a.tablet), ticket)]),
            &PrimaryTargets::from([(a.tablet, (a.group, a.epoch, a.secondary))]),
            through,
            &trace,
        )?;
        if let Some(error) = failed.remove(&a.tablet) {
            return Err(error);
        }
        let snapshot = self
            .control_plane
            .current_routing_snapshot(self.clock.now())
            .map_err(|e| ClusterHttpError::unavailable(e.to_string()))?;
        let fence =
            node.check_primary_ticket_snapshot(&ticket, self.clock.as_ref(), RejectPhase::Verify)?;
        check_route_snapshot(id, &snapshot, &fence, a.group, a.epoch, a.secondary, false)?;
        if fence.committed_seq < target_seq {
            return Err(ClusterHttpError::unavailable(
                "primary repair prefix uncommitted",
            ));
        }
        Ok(true)
    }

    fn run_primary_group_split(
        &self,
        requests: Vec<Vec<PrimaryWriteInput>>,
    ) -> Result<(Vec<PrimaryGroupReply>, Instant, bool), ClusterHttpError> {
        let _group = crate::latency::PRIMARY_GROUP.timer();
        let (id, node) = self.product_node()?;
        let product = self.product()?;
        let single = self.single_replica();
        let writes = &product.writes;
        writes.groups.fetch_add(1, Ordering::Relaxed);
        writes
            .requests
            .fetch_add(requests.len() as u64, Ordering::Relaxed);
        if requests.len() > 1 {
            writes.multi_job_groups.fetch_add(1, Ordering::Relaxed);
        }
        let mut trace = PrimaryTrace::new(&requests);
        let snapshot = self
            .ensure_node_leases(
                id,
                node,
                requests.iter().flatten().map(|input| input.sub.tablet_id),
            )
            .inspect_err(|e| trace.group_error::<()>(id, e, RejectBranch::Snapshot, &[]))?;
        let PrimaryWritePlan {
            snapshot,
            admissions,
            tickets,
            targets,
            caught_up_tablets,
        } = self
            .plan_primary_writes(id, node, &requests, snapshot, || {
                self.control_plane
                    .current_routing_snapshot(self.clock.now())
            })
            .inspect_err(|e| trace.group_error::<()>(id, e, RejectBranch::Plan, &[]))?;

        trace.enter(RejectPhase::Prefix);
        let failed = self
            .recover_primary_prefix(id, node, &tickets, &targets, None, &trace)
            .inspect_err(|e| trace.group_error(id, e, RejectBranch::Group, &admissions))?;

        let mut sizes = Vec::with_capacity(requests.len());
        let mut flattened = Vec::new();
        for (admission, subs) in admissions.into_iter().zip(requests) {
            sizes.push(admission.and_then(|()| {
                if let Some(error) = subs
                    .iter()
                    .find_map(|input| failed.get(&input.sub.tablet_id))
                {
                    return Err(error.clone());
                }
                let size = subs.len();
                // A single-request group can pass the measured buffer straight through.
                if flattened.is_empty() {
                    flattened = subs;
                } else {
                    flattened.extend(subs);
                }
                Ok(size)
            }));
        }

        // If admission or prefix recovery rejected every request, an empty
        // append would wait on the handoff's WAL gate with no tickets to issue.
        if flattened.is_empty() && sizes.iter().all(Result::is_err) {
            let replies = sizes
                .into_iter()
                .filter_map(Result::err)
                .enumerate()
                .map(|(index, error)| trace.reject(index, id, error, false, 0))
                .collect();
            return Ok((replies, Instant::now(), false));
        }

        trace.enter(RejectPhase::Append);
        writes.pressure.verify_partial_replicas(
            &product.rpc,
            node,
            &caught_up_tablets,
            &mut flattened,
        );
        let total_samples: usize = flattened.iter().map(|item| item.sample_count).sum();
        writes.foreground.record_primary_write(total_samples);
        let bulk = writes.foreground.begin_bulk(&flattened);
        let join = bulk.as_ref().map_or(colocated::Collect::Off, |group| {
            writes.traffic.begin(&product.rpc, group)
        });
        if join != colocated::Collect::Off {
            writes.shared_flush_hints.fetch_add(1, Ordering::Relaxed);
        }
        let (mut results, mut deferred_quota_map) = self
            .append_primary_by_sub_deferred(
                id,
                flattened,
                &tickets,
                &caught_up_tablets,
                Some(&snapshot),
                || writes.traffic.before_append(join),
            )
            .inspect_err(|e| trace.group_error(id, e, RejectBranch::Group, &sizes))?;
        trace.enter(RejectPhase::Replication);
        let mut replication = ReplicaBatches::new();
        let mut had_new_series = false;
        for item in results.iter_mut().filter_map(|result| result.as_mut().ok()) {
            if item.deduplicated {
                continue; // Its committed watermark predates the local append.
            }
            if item.staged_duplicate {
                continue; // The fresh item at this sequence supplies the only replica frame.
            }
            if !item.inline_defs.is_empty() {
                had_new_series = true;
            }
            remember_frame(
                &mut replication,
                item.secondary_node,
                ReplicateWrite {
                    group: item.scope_group,
                    tablet: item.tablet_id,
                    epoch: item.epoch,
                    scope: item.scope_id,
                    seq: item.tablet_seq,
                    id: item.sub_batch_id,
                    digest: item.payload_sha256,
                    definitions: std::mem::take(&mut item.inline_defs),
                    rows: std::mem::take(&mut item.replicate_samples),
                    exemplars: std::mem::take(&mut item.replicate_exemplars),
                },
            );
        }
        let (failed, commit_snapshot) = self
            .replicate_primary_prefix(id, node, &tickets, replication, join, &trace)
            .inspect_err(|e| trace.group_error(id, e, RejectBranch::Group, &sizes))?;
        trace.enter(RejectPhase::Verify);
        let snapshot = match commit_snapshot {
            Some(snapshot) => snapshot,
            None => self
                .refresh_snapshot()
                .inspect_err(|e| trace.group_error(id, e, RejectBranch::Snapshot, &sizes))?,
        };
        if node.poisoned.load(Ordering::Acquire) {
            let error = ClusterHttpError::unavailable("local primary storage poisoned");
            trace.group_error(id, &error, RejectBranch::Poisoned, &sizes);
            return Err(error);
        }
        let lease_anchor = Instant::now();
        let mut results = results.into_iter().enumerate();
        let mut replies = Vec::with_capacity(sizes.len());
        for (index, size) in sizes.into_iter().enumerate() {
            replies.push(match size {
                Err(err) => trace.reject(index, id, err, false, 0),
                Ok(size) => {
                    let mut first_err = None;
                    let mut first_deferred: Option<PendingQuotaExplain> = None;
                    let mut leases = Vec::with_capacity(size);
                    for (sub_idx, result) in results.by_ref().take(size) {
                        let mapped = result.and_then(|item| {
                            let ticket = tickets[&(id, item.tablet_id)];
                            let fence = node.check_primary_ticket_snapshot(
                                &ticket,
                                self.clock.as_ref(),
                                RejectPhase::Verify,
                            )?;
                            let refuse = |error: ClusterHttpError, branch| {
                                error.rejected_at(
                                    RejectPhase::Verify,
                                    branch,
                                    item.tablet_id,
                                    item.epoch,
                                    Some(fence.installed_epoch),
                                )
                            };
                            check_route_snapshot(
                                id,
                                &snapshot,
                                &fence,
                                item.scope_group,
                                item.epoch,
                                item.secondary_node,
                                single,
                            )
                            .map_err(|e| refuse(e, RejectBranch::Route))?;
                            if fence.committed_seq < item.tablet_seq {
                                return Err(failed.get(&item.tablet_id).cloned().unwrap_or_else(
                                    || {
                                        refuse(
                                            ClusterHttpError::unavailable(
                                                "write has no committed dual-disk receipt",
                                            ),
                                            RejectBranch::Uncommitted,
                                        )
                                    },
                                ));
                            }
                            Ok(self.ticket_lease(item.scope_group, ticket, product))
                        });
                        match mapped {
                            Ok(lease) => leases.push(lease),
                            Err(error) => {
                                if error.status_code == 429 {
                                    if let Some(pending) = deferred_quota_map.remove(&sub_idx) {
                                        if first_deferred.is_none() {
                                            first_deferred = Some(pending);
                                        }
                                    }
                                }
                                ClusterHttpError::remember_write_error(&mut first_err, error);
                            }
                        }
                    }
                    match first_err {
                        None => PrimaryGroupReply::Ready(Ok(PrimaryReply::Accepted(leases))),
                        Some(error) if error.status_code == 429 => {
                            if let Some(mut pending) = first_deferred {
                                pending.rejected = error.rejected;
                                PrimaryGroupReply::DeferredQuota {
                                    work: Box::new(pending),
                                    leases,
                                }
                            } else {
                                PrimaryGroupReply::Ready(Ok(PrimaryReply::Quota {
                                    quota: error.message,
                                    rejected: error.rejected,
                                    leases,
                                }))
                            }
                        }
                        Some(error) => trace.reject(index, id, error, true, leases.len()),
                    }
                }
            });
        }
        Ok((replies, lease_anchor, had_new_series))
    }

    // Only positions before a tablet's first unsuccessful receipt can advance
    // its prefix. Unrelated tablets can still complete on the same peer.
    fn replicate_primary_prefix(
        &self,
        id: NodeId,
        node: &StorageNode,
        tickets: &WriteTickets,
        batches: ReplicaBatches,
        join: colocated::Collect,
        trace: &PrimaryTrace,
    ) -> Result<(TabletFailures, Option<Arc<RoutingTableSnapshot>>), ClusterHttpError> {
        fn warn_rejected_receipt(
            id: NodeId,
            peer: NodeId,
            index: usize,
            frame: &ReplicateWrite,
            ack: &DurableReplica,
        ) -> RejectBranch {
            #[derive(Clone, Copy, Debug)]
            enum Rejection {
                Mismatch,
                Negative,
                Watermark,
            }
            let reason = if ack.tablet != frame.tablet || ack.epoch != frame.epoch {
                Rejection::Mismatch
            } else if ack.durable == TabletSeq::ZERO && ack.committed == TabletSeq::ZERO {
                Rejection::Negative
            } else {
                Rejection::Watermark
            };
            static LAST: [AtomicU64; 3] = [const { AtomicU64::new(0) }; 3];
            if tracing::enabled!(tracing::Level::WARN)
                && crate::control_plane::sample_routing_rejection(&LAST[reason as usize])
            {
                tracing::warn!(
                    parent: None,
                    reason = ?reason,
                    primary = id.0,
                    secondary = peer.0,
                    tablet = frame.tablet.0,
                    epoch = frame.epoch.0,
                    seq = frame.seq.0,
                    index,
                    ack_tablet = ack.tablet.0,
                    ack_epoch = ack.epoch.0,
                    durable = ack.durable.0,
                    committed = ack.committed.0,
                    "RF=2 replica receipt rejected"
                );
            }
            match reason {
                Rejection::Mismatch => RejectBranch::ReceiptMismatch,
                Rejection::Negative => RejectBranch::ReceiptNegative,
                Rejection::Watermark => RejectBranch::ReceiptWatermark,
            }
        }

        let mut failed = TabletFailures::new();
        if batches.is_empty() {
            return Ok((failed, None));
        }
        let phase = trace.phase;
        // These errors abort the whole group. A receipt for another tablet
        // cannot identify the cause, even if only one prefix can advance.
        let group_error =
            |error: ClusterHttpError, branch| error.write_rejection(phase, branch, None);
        let product = self
            .product()
            .map_err(|e| group_error(e, RejectBranch::ReplicaSetup))?;
        type DurableMap = BTreeMap<TabletId, (ScopeGroupId, Epoch, Option<NodeId>, Vec<TabletSeq>)>;
        // Capture the checked fence before fanout. A worker may not have the
        // caller's subscriber, and the installation can change during the RPC.
        type Observed = Option<BTreeMap<TabletId, Epoch>>;
        type PeerBatch = (
            Option<NodeId>,
            Vec<ReplicateWrite>,
            TabletFailures,
            Observed,
        );
        let mut per_peer = Vec::with_capacity(batches.len());
        {
            if node.poisoned.load(Ordering::Acquire) {
                return Err(group_error(
                    ClusterHttpError::unavailable("local primary storage poisoned"),
                    RejectBranch::Poisoned,
                ));
            }
            for (secondary, frames) in batches {
                let batch: Vec<_> = frames.into_values().collect();
                let mut peer_failed = TabletFailures::new();
                let mut installed = trace.since.map(|_| BTreeMap::new());
                let mut last_tid = None;
                for frame in &batch {
                    if last_tid == Some(frame.tablet) {
                        continue;
                    }
                    last_tid = Some(frame.tablet);
                    match node.check_primary_ticket_snapshot(
                        &tickets[&(id, frame.tablet)],
                        self.clock.as_ref(),
                        phase,
                    ) {
                        Ok(fence) => {
                            if let Some(epochs) = &mut installed {
                                epochs.insert(frame.tablet, fence.installed_epoch);
                            }
                        }
                        Err(error) => {
                            peer_failed.insert(frame.tablet, error);
                        }
                    }
                }
                per_peer.push((secondary, batch, peer_failed, installed));
            }
        }

        let single = self.single_replica();
        let send_peer = move |rpc: PeerRpc,
                              peer_batch: PeerBatch|
              -> (TabletFailures, DurableMap, u64, Option<NodeId>) {
            let (secondary, batch, mut peer_failed, installed) = peer_batch;
            let refuse = |mut error: ClusterHttpError, branch, frame: Option<&ReplicateWrite>| {
                if let Some(epochs) = &installed {
                    error.rejection = Some(Box::new(WriteRejection {
                        phase,
                        branch,
                        location: frame
                            .map(|f| (f.tablet, f.epoch, epochs.get(&f.tablet).copied())),
                    }));
                }
                error
            };
            let mut peer_durable = DurableMap::new();
            let Some(peer) = secondary else {
                // Only a single-node cluster may count the primary's own fdatasync as durable.
                for frame in batch {
                    if !single {
                        peer_failed.entry(frame.tablet).or_insert_with(|| {
                            refuse(
                                ClusterHttpError::unavailable("RF=2 secondary required"),
                                RejectBranch::Pair,
                                Some(&frame),
                            )
                        });
                    } else if !peer_failed.contains_key(&frame.tablet) {
                        peer_durable
                            .entry(frame.tablet)
                            .or_insert_with(|| (frame.group, frame.epoch, None, Vec::new()))
                            .3
                            .push(frame.seq);
                    }
                }
                return (peer_failed, peer_durable, 0, None);
            };
            let mut replica_calls = 0u64;
            let mut paused = None;
            let mut pending = vec![batch.as_slice()];
            while let Some(part) = pending.pop() {
                let frames: Vec<_> = part
                    .iter()
                    .filter(|frame| !peer_failed.contains_key(&frame.tablet))
                    .collect();
                if frames.is_empty() {
                    continue;
                }
                let encoded = rpc.encode_raw_with(
                    peer_rpc::REPLICATE,
                    wire::estimate_replicate_writes_len(&frames),
                    |out, limit| wire::encode_replicate_writes_into(&frames, out, limit),
                );
                if matches!(&encoded, Err(error) if error.kind() == io::ErrorKind::FileTooLarge)
                    && frames.len() > 1
                {
                    // Retry with smaller slices in the original tablet order. The
                    // rejected frame was never sent to the secondary.
                    let (first, second) = part.split_at(part.len() / 2);
                    pending.push(second);
                    pending.push(first);
                    continue;
                }
                let mut branch = RejectBranch::ReplicaEncode;
                let receipts = encoded.and_then(|frame| {
                    replica_calls += 1;
                    let _rpc = crate::latency::REPLICA_RPC.timer();
                    // Decode application errors separately. A failed DNS lookup
                    // can have ErrorKind::Other just like a remote rejection.
                    branch = RejectBranch::ReplicaRpc;
                    let bytes = rpc.call_frame_bytes(peer.0, frame).inspect_err(|_| {
                        for f in &frames {
                            rpc.failures
                                .record(f.group.0, f.tablet.0, f.epoch.0, id.0, peer.0);
                        }
                    })?;
                    branch = RejectBranch::ReplicaReply;
                    peer_rpc::decode_reply::<Vec<DurableReplica>>(&bytes)
                });
                let receipts = match receipts {
                    Ok(receipts) if receipts.len() == frames.len() => Ok(receipts),
                    Ok(_) => {
                        branch = RejectBranch::ReceiptCount;
                        Err(ClusterHttpError::unavailable(
                            "secondary durable receipt count mismatch",
                        ))
                    }
                    Err(error) => Err(ClusterHttpError::unavailable(format!(
                        "secondary durability RPC: {error}"
                    ))),
                };
                match receipts {
                    Ok(receipts) => {
                        for (index, (frame, ack)) in frames.into_iter().zip(receipts).enumerate() {
                            if peer_failed.contains_key(&frame.tablet) {
                                continue;
                            }
                            if ack.tablet != frame.tablet
                                || ack.epoch != frame.epoch
                                || ack.durable < frame.seq
                                || ack.committed < frame.seq
                                || ack.committed > ack.durable
                            {
                                let branch = warn_rejected_receipt(id, peer, index, frame, &ack);
                                peer_failed.insert(
                                    frame.tablet,
                                    refuse(ClusterHttpError::unavailable(
                                        "secondary did not confirm a contiguous dual-disk prefix",
                                    ), branch, Some(frame)),
                                );
                                continue;
                            }
                            if ack.identity_paused {
                                paused = Some(peer);
                            }
                            peer_durable
                                .entry(frame.tablet)
                                .or_insert_with(|| {
                                    (frame.group, frame.epoch, secondary, Vec::new())
                                })
                                .3
                                .push(frame.seq);
                        }
                    }
                    Err(error) => {
                        // A failed RPC only identifies a tablet when the whole
                        // call was for that tablet. Frames are ordered by tablet.
                        let tablet = frames.first().zip(frames.last()).and_then(|(first, last)| {
                            (first.tablet == last.tablet).then_some(*first)
                        });
                        let error = refuse(error, branch, tablet);
                        for frame in frames {
                            peer_failed.insert(frame.tablet, error.clone());
                        }
                    }
                }
            }
            (peer_failed, peer_durable, replica_calls, paused)
        };

        let mut durable = DurableMap::new();
        let mut total_calls = 0u64;
        let mut collect = |(errors, receipts, calls, paused): (
            TabletFailures,
            DurableMap,
            u64,
            Option<NodeId>,
        )| {
            failed.extend(errors);
            durable.extend(receipts);
            total_calls += calls;
            if let Some(peer) = paused {
                product.writes.pressure.mark(peer);
            }
        };
        if per_peer.len() <= 1 {
            for batch in per_peer {
                collect(send_peer(product.rpc.clone(), batch));
            }
        } else {
            let mut iter = per_peer.into_iter();
            let first = iter.next();
            let mut tasks = Vec::new();
            for batch in iter {
                let rpc = product.rpc.clone();
                tasks.push(move || send_peer(rpc, batch));
            }
            let (first_res, rest_res) = product
                .fanout
                .execute(
                    || first.map(|batch| send_peer(product.rpc.clone(), batch)),
                    tasks,
                )
                .map_err(|_| {
                    group_error(
                        ClusterHttpError::internal("secondary replicate worker panicked"),
                        RejectBranch::ReplicaFanout,
                    )
                })?;
            for result in first_res.into_iter().chain(rest_res) {
                collect(result);
            }
        }
        if total_calls > 0 {
            product
                .writes
                .replica_calls
                .fetch_add(total_calls, Ordering::Relaxed);
        }

        if durable.is_empty() {
            return Ok((failed, None));
        }
        #[cfg(test)]
        commit_skew_tests::maybe_pause_before_commit(
            &product.cluster_name,
            durable.keys().copied(),
        );
        let snapshot = self
            .refresh_snapshot()
            .map_err(|e| group_error(e, RejectBranch::CommitSnapshot))?;
        let mut rejected = None;
        let gate_wait = crate::latency::WAL_GATE.timer();
        let _wal = node.wal_gate.read();
        drop(gate_wait);
        let (prepared_commit, commit_group) = {
            let mut pool = node.pool.write();
            check_product_storage_health(&pool)
                .map_err(|e| group_error(e, RejectBranch::CommitHealth))?;
            let mut advances = Vec::new();
            for (tablet, (group, epoch, secondary, seqs)) in durable {
                let result = (|| {
                    let fence = node.check_primary_ticket_at(
                        &pool,
                        &tickets[&(id, tablet)],
                        self.clock.as_ref(),
                        Some(phase),
                    )?;
                    check_route(id, &snapshot, fence, group, epoch, secondary, single).map_err(
                        |mut error| {
                            error.placement = Some(PlacementStage::Commit);
                            rejected.get_or_insert_with(|| {
                                RejectedPlacement::capture(fence, group, epoch, secondary)
                            });
                            error.rejected_at(
                                phase,
                                RejectBranch::Route,
                                tablet,
                                epoch,
                                Some(fence.installed_epoch),
                            )
                        },
                    )?;
                    let mut prefix = fence.committed_seq;
                    for seq in seqs {
                        if seq <= prefix {
                            continue;
                        }
                        if prefix.checked_next().map_err(storage_error)? != seq
                            || seq > fence.durable_seq
                        {
                            return Err(ClusterHttpError::unavailable(
                                "noncontiguous secondary receipt prefix",
                            ));
                        }
                        prefix = seq;
                    }
                    if prefix > fence.committed_seq {
                        advances.push((tablet, epoch, prefix));
                    }
                    Ok(())
                })();
                if let Err(error) = result {
                    failed.insert(
                        tablet,
                        error.rejected_at(
                            phase,
                            RejectBranch::CommitPrefix,
                            tablet,
                            epoch,
                            Some(tickets[&(id, tablet)].watermark.epoch),
                        ),
                    );
                }
            }
            let prepared = if !advances.is_empty() {
                pool.prepare_advance_committed_batch(&advances)
                    .map_err(|e| group_error(storage_error(e), RejectBranch::CommitPrepare))?
            } else {
                PreparedCommitAdvance::Noop
            };
            (prepared, product.writes.traffic.commit_group(join))
        };
        if let PreparedCommitAdvance::Pending(flush) = prepared_commit {
            // WAL commit-advance sync runs outside `node.pool` and can coalesce with
            // concurrent secondary replication frames on the same node!
            let flush_timer = crate::latency::COMMIT_FLUSH.timer();
            let flush_result = flush
                .collect_until(
                    commit_group.and_then(|group| product.writes.traffic.before_commit(group)),
                )
                .flush_durable();
            drop(flush_timer);
            {
                let mut pool = node.pool.write();
                match flush_result {
                    Ok(meta) => {
                        pool.publish_wal_up_to(&meta);
                        check_product_storage_health(&pool)
                            .map_err(|e| group_error(e, RejectBranch::CommitPublish))?;
                        product.writes.commit_groups.fetch_add(1, Ordering::Relaxed);
                    }
                    Err(err) => {
                        pool.poison_on_wal_error();
                        drop(pool);
                        node.commit_notify.notify();
                        return Err(group_error(storage_error(err), RejectBranch::CommitFlush));
                    }
                }
            }
            node.commit_notify.notify();
        }
        if let Some(rejected) = rejected {
            drop(_wal);
            rejected.warn(PlacementStage::Commit, id, &snapshot);
        }
        Ok((failed, Some(snapshot)))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use hourwing_faultfs::Fs;
    use std::sync::atomic::AtomicBool;
    use tokio::net::TcpListener;

    fn open_node(
        root: &Path,
        rpc: PeerRpc,
        control: Arc<LocalControlPlane>,
        clock: Arc<SystemMonoClock>,
        specs: &[InitialTabletSpec],
        enrolled: bool,
    ) -> Arc<ClusterRuntime> {
        open_node_with_count(root, rpc, control, clock, specs, enrolled, 3)
    }

    fn open_node_with_count(
        root: &Path,
        rpc: PeerRpc,
        control: Arc<LocalControlPlane>,
        clock: Arc<SystemMonoClock>,
        specs: &[InitialTabletSpec],
        enrolled: bool,
        node_count: usize,
    ) -> Arc<ClusterRuntime> {
        std::fs::create_dir_all(root).unwrap();
        let lock = RealFs::default()
            .lock_exclusive(&root.join("test.lock"))
            .unwrap();
        let mut config = ClusterRuntimeConfig::new(root);
        config.node_count = node_count;
        config.tablet_count = specs.len() as u16;
        config.quota_limits.new_series_burst = 1;
        config.quota_limits.max_new_series_per_hour = 0;
        let cardinality = cardinality::PrimaryCardinality::new(
            config.quota_limits,
            Default::default(),
            enrolled.then(|| clock.now_millis()),
        );
        ClusterRuntime::open_product(
            config,
            NodeRole::All,
            control,
            clock,
            ProductRuntime {
                cluster_name: "test".into(),
                rpc,
                generation: if enrolled {
                    "reopened".into()
                } else {
                    "first".into()
                },
                writes: Default::default(),
                fanout: Default::default(),
                scheduler: Default::default(),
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
                _dir_lock: Some(Arc::new(lock)),
            },
            specs,
            enrolled,
        )
        .unwrap()
    }

    fn sub(id: u8, digest: u8) -> RoutedTabletWrite {
        named_sub(id, digest, "grouped")
    }

    fn named_sub(id: u8, digest: u8, name: &str) -> RoutedTabletWrite {
        let mut batch = RoutedTabletWrite {
            scope_group: ScopeGroupId::SHARED,
            tablet_id: TabletId(1),
            epoch: Epoch(1),
            primary_node: NodeId(1),
            secondary_node: Some(NodeId(2)),
            scope_id: ScopeId::DEFAULT,
            sub_batch_id: SubBatchId(u128::from(id)),
            payload_sha256: [digest; 32],
            label_arena: Vec::new(),
            series: Vec::new(),
            exemplars: Vec::new(),
        };
        batch.push_canonical_series(
            SlotId(0),
            &[CanonicalLabel::new("__name__", name).unwrap()],
            vec![RoutedSampleItem {
                timestamp_ms: i64::from(id),
                start_timestamp_ms: i64::from(id) - 1,
                value: SampleValue::Float(f64::from(id)),
            }],
        );
        batch
    }

    fn single_tablet_requests(
        subs: impl IntoIterator<Item = RoutedTabletWrite>,
    ) -> Vec<Vec<PrimaryWriteInput>> {
        subs.into_iter()
            .map(|sub| vec![PrimaryWriteInput::measure(sub)])
            .collect()
    }

    fn watermarks(runtime: &ClusterRuntime) -> (TabletSeq, TabletSeq) {
        let pool = runtime.product_node().unwrap().1.pool.read();
        let fence = pool.tablet_fence_state(TabletId(1)).unwrap();
        (fence.durable_seq, fence.committed_seq)
    }

    fn replica_warnings<T>(run: impl FnOnce() -> T) -> (T, Vec<serde_json::Value>) {
        let (result, mut events) = capture_events(tracing::level_filters::LevelFilter::WARN, run);
        events.retain(|fields| {
            fields["message"]
                .as_str()
                .is_some_and(|m| m.starts_with("RF=2 replica "))
        });
        (result, events)
    }

    fn write_events<T>(run: impl FnOnce() -> T) -> (T, Vec<serde_json::Value>) {
        // Other tests assert the sampled replica warnings. Do not consume them.
        capture_events(tracing::level_filters::LevelFilter::OFF, run)
    }

    fn capture_events<T>(
        level: tracing::level_filters::LevelFilter,
        run: impl FnOnce() -> T,
    ) -> (T, Vec<serde_json::Value>) {
        use std::io::{BufRead, Seek};
        use tracing_subscriber::layer::SubscriberExt as _;
        // Callsite interest is global. Keep the unobserved dispatcher in
        // the registry too, so parallel worker threads use their own filters.
        let _off = tracing::Dispatch::new(tracing::subscriber::NoSubscriber::new());
        let mut log = tempfile::tempfile().unwrap();
        let subscriber = tracing_subscriber::registry()
            .with(
                tracing_subscriber::filter::Targets::new()
                    .with_default(level)
                    .with_target(WRITE_TRACE, tracing::Level::TRACE),
            )
            .with(
                tracing_subscriber::fmt::layer()
                    .json()
                    .with_writer(log.try_clone().unwrap()),
            );
        let result = tracing::subscriber::with_default(subscriber, run);
        log.rewind().unwrap();
        let events = io::BufReader::new(log)
            .lines()
            .map(|line| {
                serde_json::from_str::<serde_json::Value>(&line.unwrap()).unwrap()["fields"].take()
            })
            .collect();
        (result, events)
    }

    #[test]
    fn primary_rejection_reports_the_failed_sub_and_omits_unknown_tablets() {
        let root = tempfile::tempdir().unwrap();
        let addr: SocketAddr = "127.0.0.1:9".parse().unwrap();
        let specs = build_uniform_shared_specs(3, 8).unwrap();
        let control = LocalControlPlane::new(
            &[NodeId(1), NodeId(2), NodeId(3)],
            &specs,
            &[],
            LeaseTimingConfig::default(),
        )
        .unwrap();
        let primary = open_node(
            root.path(),
            PeerRpc::for_test(
                1,
                Arc::new(BTreeMap::from([(1, addr), (2, addr), (3, addr)])),
            ),
            Arc::new(control),
            Arc::new(SystemMonoClock::new()),
            &specs,
            false,
        );
        let (id, node) = primary.product_node().unwrap();
        primary.renew_node_leases(id, node).unwrap();
        node.leases
            .write()
            .get_mut(&TabletId(4))
            .unwrap()
            .revoke(Epoch(1));
        let run = || {
            let mut other = sub(2, 2);
            other.tablet_id = TabletId(4);
            other.series[0].slot = SlotId(specs[3].slot_range.start);
            let mut stale = sub(3, 3);
            stale.epoch = Epoch(2);
            primary
                .run_primary_group(vec![vec![sub(1, 1), other, stale]
                    .into_iter()
                    .map(PrimaryWriteInput::measure)
                    .collect()])
                .unwrap()
                .0
                .remove(0)
                .err()
                .unwrap()
        };
        let plain =
            tracing::subscriber::with_default(tracing::subscriber::NoSubscriber::new(), run);
        assert!(plain.rejection.is_none());
        let (error, events) = write_events(run);
        assert_eq!(plain.status_code, 503);
        assert_eq!(
            plain.message,
            ContractError::LeaseRevoked {
                tablet_id: TabletId(4),
                revoked_epoch: Epoch(1)
            }
            .to_string()
        );
        assert_eq!(
            (error.status_code, &error.message),
            (plain.status_code, &plain.message)
        );
        assert_eq!(error.placement, None);
        assert_eq!(watermarks(&primary), (TabletSeq::ZERO, TabletSeq::ZERO));
        let event = events
            .iter()
            .find(|e| e["message"] == "primary rejected")
            .unwrap();
        assert_eq!(event["job"], sub(1, 1).trace_tag());
        assert_eq!(event["phase"], "Admission");
        assert_eq!(event["branch"], "LeaseRevoked");
        assert_eq!(event["tablet"], 4);
        assert_eq!(event["requested_epoch"], 1);
        assert_eq!(event["installed_epoch"], 1);
        assert_eq!(event["entered_append"], false);
        assert_eq!(event["stage"], "None");
        assert_eq!(event["append_us"], 0);
        assert!(!event.to_string().contains(&error.message));

        let mut ahead = sub(4, 4);
        ahead.tablet_id = TabletId(7);
        ahead.epoch = Epoch(2);
        ahead.series[0].slot = SlotId(specs[6].slot_range.start);
        let (result, events) = write_events(|| {
            primary.run_primary_group(vec![vec![
                PrimaryWriteInput::measure(sub(1, 1)),
                PrimaryWriteInput::measure(ahead),
            ]])
        });
        assert_eq!(
            result.unwrap().0[0].as_ref().err().unwrap().placement,
            Some(PlacementStage::Admission)
        );
        let event = events
            .iter()
            .find(|e| e["message"] == "primary rejected")
            .unwrap();
        assert_eq!(event["stage"], "Some(Admission)");
        assert_eq!(event["branch"], "Route");
        assert_eq!(event["tablet"], 7);
        assert_eq!(event["requested_epoch"], 2);
        assert_eq!(event["installed_epoch"], 1);

        let (result, events) = write_events(|| {
            primary.run_primary_group(vec![vec![PrimaryWriteInput::measure_with_limit(
                sub(6, 6),
                1,
            )]])
        });
        assert_eq!(
            result.unwrap().0[0].as_ref().err().unwrap().status_code,
            503
        );
        let event = events
            .iter()
            .find(|e| e["message"] == "primary rejected")
            .unwrap();
        assert_eq!(event["phase"], "Append");
        assert_eq!(event["branch"], "Prepare");
        assert_eq!(event["entered_append"], true);
        assert_eq!(event["tablet"], 1);
        assert_eq!(watermarks(&primary), (TabletSeq::ZERO, TabletSeq::ZERO));

        let mut missing = sub(5, 5);
        missing.scope_id = ScopeId(123456);
        let (result, events) =
            write_events(|| primary.run_primary_group(single_tablet_requests([missing])));
        assert_eq!(
            result.err().unwrap().message,
            "primary quota route unavailable"
        );
        let event = events
            .iter()
            .find(|e| e["message"] == "primary rejected")
            .unwrap();
        assert_eq!(event["branch"], "Plan");
        assert!(event.get("tablet").is_none());
        assert!(event.get("installed_epoch").is_none());
        assert!(event.get("requested_epoch").is_none());
    }

    #[test]
    fn replica_prefix_mixed_rejections_keep_their_wire_positions() {
        let root = tempfile::tempdir().unwrap();
        let addr: SocketAddr = "127.0.0.1:9".parse().unwrap();
        let specs = build_uniform_shared_specs(3, 8).unwrap();
        let control = LocalControlPlane::new(
            &[NodeId(1), NodeId(2), NodeId(3)],
            &specs,
            &[],
            LeaseTimingConfig::default(),
        )
        .unwrap();
        let secondary = open_node(
            root.path(),
            PeerRpc::for_test(
                2,
                Arc::new(BTreeMap::from([(1, addr), (2, addr), (3, addr)])),
            ),
            Arc::new(control),
            Arc::new(SystemMonoClock::new()),
            &specs,
            false,
        );
        // The route still assigns tablet 4 to this pair at epoch 1.
        let node = secondary.product_node().unwrap().1;
        node.pool
            .write()
            .fence_tablet(TabletId(4), Epoch(2))
            .unwrap();
        let frame = |tablet: u64, epoch: u64, seq: u64| {
            let slot = specs[tablet as usize - 1].slot_range.start;
            let series_id = SeriesId::encode(SlotId(slot), seq).unwrap();
            let origin = OriginSeq::new(Epoch(epoch), TabletSeq(seq), 0);
            let def = SeriesDef::new(
                ScopeId::DEFAULT,
                series_id,
                vec![CanonicalLabel::new("__name__", format!("private_{seq}")).unwrap()],
                origin,
            )
            .unwrap();
            ReplicateWrite {
                group: ScopeGroupId::SHARED,
                tablet: TabletId(tablet),
                epoch: Epoch(epoch),
                scope: ScopeId::DEFAULT,
                seq: TabletSeq(seq),
                id: SubBatchId(u128::from(seq)),
                digest: [seq as u8; 32],
                definitions: vec![def],
                rows: ReplicateSamples::Full(vec![TimedSample {
                    series_id,
                    timestamp_ms: 1,
                    start_timestamp_ms: 0,
                    value: SampleValue::Float(1.0),
                    origin,
                }]),
                exemplars: Vec::new(),
            }
        };
        let send = |frames: &[&ReplicateWrite]| {
            let body = wire::encode_replicate_writes(frames, 1 << 20).unwrap();
            let data = secondary
                .receive_product_rpc(1, peer_rpc::REPLICATE, &body)
                .unwrap();
            peer_rpc::decode_reply::<Vec<DurableReplica>>(&data)
                .unwrap()
                .into_iter()
                .map(|r| (r.tablet.0, r.epoch.0, r.durable.0, r.committed.0))
                .collect::<Vec<_>>()
        };
        let first = frame(1, 1, 1);
        let mut conflict = frame(1, 1, 1);
        conflict.digest = [99; 32];
        let (receipts, events) = replica_warnings(|| {
            send(&[
                &first,
                &frame(1, 2, 2),
                &frame(4, 1, 1),
                &frame(1, 1, 3),
                &conflict,
                &frame(7, 1, 1),
                &frame(1, 1, 2),
            ])
        });
        assert_eq!(
            receipts,
            [
                (1, 1, 1, 1),
                (1, 2, 0, 0),
                (4, 1, 0, 0),
                (1, 1, 0, 0),
                (1, 1, 0, 0),
                (7, 1, 1, 1),
                (1, 1, 2, 2),
            ]
        );
        let reasons = ["Placement", "Fence", "Sequence", "Storage"];
        assert_eq!(events.len(), reasons.len(), "{events:?}");
        for (index, reason) in reasons.into_iter().enumerate() {
            let event = &events[index];
            assert_eq!(event["index"], index + 1);
            assert_eq!(event["reason"], reason);
            assert!(!event.to_string().contains("private_"));
            assert!(!event.to_string().contains("digest"));
        }
        assert_eq!(events[2]["expected"], 2);
        assert_eq!(events[2]["seq"], 3);
        assert_eq!(watermarks(&secondary), (TabletSeq(2), TabletSeq(2)));
        assert_eq!(send(&[&first]), [(1, 1, 2, 2)]);
        assert_eq!(
            node.pool
                .read()
                .tablet_fence_state(TabletId(4))
                .unwrap()
                .durable_seq,
            TabletSeq::ZERO
        );
    }

    #[tokio::test]
    async fn stalled_heartbeat_routing_allows_ordered_renewal_and_fenced_writes() {
        let root = tempfile::tempdir().unwrap();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let rpc = PeerRpc::for_test(
            1,
            Arc::new(BTreeMap::from([(1, addr), (2, addr), (3, addr)])),
        );
        let specs = build_uniform_shared_specs(3, 2).unwrap();
        let clock = Arc::new(SystemMonoClock::new());
        let control = Arc::new(
            LocalControlPlane::new(
                &[NodeId(1), NodeId(2), NodeId(3)],
                &specs,
                &[],
                LeaseTimingConfig::default(),
            )
            .unwrap(),
        );
        let open = |id: u64| {
            open_node(
                &root.path().join(id.to_string()),
                rpc.with_id(id),
                control.clone(),
                clock.clone(),
                &specs,
                false,
            )
        };
        let primary = open(1);
        let secondary = open(2);
        let server = tokio::spawn(rpc.with_id(2).serve(listener, {
            let secondary = secondary.clone();
            move |peer, method, body| {
                let secondary = secondary.clone();
                async move {
                    tokio::task::spawn_blocking(move || {
                        secondary.receive_product_rpc(peer, method, &body)
                    })
                    .await
                    .unwrap()
                }
            }
        }));
        tokio::task::spawn_blocking(move || {
            let (id, node) = primary.product_node().unwrap();
            let tablet = TabletId(1);
            let pause_reply = || {
                let (entered, wait) = mpsc::channel();
                *control.pause_next_routing_reply.lock() = Some(entered);
                wait
            };
            let reported = || {
                control.state.read().groups[&ScopeGroupId::SHARED][&tablet]
                    .primary
                    .committed_seq
            };
            let expiry = || node.leases.read()[&tablet].expires_at().unwrap();
            std::thread::scope(|scope| {
                // The leader has heard the report, but the grant cannot be
                // installed until we release the local leases.
                let leases = node.leases.read();
                let paused = pause_reply();
                let heartbeat = scope.spawn(|| primary.product_heartbeat());
                let until = Instant::now() + Duration::from_secs(5);
                while control.state.read().nodes[&id].lease_expires_at.is_none() {
                    assert!(Instant::now() < until);
                    std::thread::yield_now();
                }
                assert!(node.renewal.is_locked());
                drop(leases);
                let resume = paused.recv_timeout(Duration::from_secs(5)).unwrap();
                assert!(node.renewal.try_lock().is_some());

                // Expire the first grant. A write must renew inline and commit on
                // both disks while the heartbeat's routing reply is still in flight.
                let first = expiry();
                clock.floor_ns.fetch_max(first.0, Ordering::SeqCst);
                let (tickets, quota) = primary.product_write(id, vec![sub(1, 1)]).unwrap();
                assert!(quota.is_none());
                assert_eq!(tickets.len(), 1);
                assert!(expiry() > first);
                let committed = (TabletSeq(1), TabletSeq(1));
                assert_eq!(watermarks(&primary), committed);
                assert_eq!(watermarks(&secondary), committed);
                assert_eq!(reported(), TabletSeq::ZERO);

                // The next inline renewal reports the new commit. Lose its
                // routing reply and require the fallback to see the failed peer.
                clock.floor_ns.fetch_max(expiry().0, Ordering::SeqCst);
                let paused = pause_reply();
                let write = scope.spawn(|| primary.product_write(id, vec![sub(2, 2)]));
                let lost = paused.recv_timeout(Duration::from_secs(5)).unwrap();
                assert!(node.renewal.try_lock().is_some());
                assert_eq!(reported(), TabletSeq(1));
                control.set_node_membership(NodeId(2), false).unwrap();
                drop(lost);
                let down = write.join().unwrap().err().unwrap();
                assert_eq!(down.status_code, 503);
                assert_eq!(down.placement, Some(PlacementStage::Admission));
                control.set_node_membership(NodeId(2), true).unwrap();

                // Even a covered lease requires a snapshot. Revoke locally
                // after the control plane has prepared a positive reply.
                let paused = pause_reply();
                let write = scope.spawn(|| primary.product_write(id, vec![sub(2, 2)]));
                let admit = paused.recv_timeout(Duration::from_secs(5)).unwrap();
                assert_eq!(watermarks(&primary), committed);
                node.leases
                    .write()
                    .get_mut(&tablet)
                    .unwrap()
                    .revoke(Epoch(1));
                resume.send(()).unwrap();
                heartbeat.join().unwrap();
                assert_eq!(reported(), TabletSeq(1));
                assert_eq!(node.leases.read()[&tablet].expires_at(), None);
                admit.send(()).unwrap();

                // Both the held reply and the fallback lookup after a failed
                // renewal must pass the same local ticket check before append.
                for result in [
                    write.join().unwrap(),
                    primary.product_write(id, vec![sub(2, 2)]),
                ] {
                    let error = result.err().unwrap();
                    assert_eq!(error.status_code, 503);
                    assert_eq!(
                        error.message,
                        ContractError::LeaseRevoked {
                            tablet_id: tablet,
                            revoked_epoch: Epoch(1)
                        }
                        .to_string()
                    );
                }
                assert_eq!(watermarks(&primary), committed);
                assert_eq!(watermarks(&secondary), committed);
            });
        })
        .await
        .unwrap();
        server.abort();
    }

    #[test]
    fn handoff_revocation_does_not_skip_other_primary_grants_or_withdrawals() {
        // Node 1 owns tablets 1, 4 and 7. The fence snapshot reports them in ID order.
        let mut specs = build_uniform_shared_specs(3, 8).unwrap();
        for spec in &mut specs {
            spec.epoch = Epoch(2);
        }
        let live = &specs[3];
        for (revoked, withdrawn) in [(&specs[0], &specs[6]), (&specs[6], &specs[0])] {
            let temp = tempfile::tempdir().unwrap();
            let addr: std::net::SocketAddr = "127.0.0.1:9".parse().unwrap();
            let rpc = PeerRpc::for_test(
                1,
                Arc::new(BTreeMap::from([(1, addr), (2, addr), (3, addr)])),
            );
            let clock = Arc::new(SystemMonoClock::new());
            let control = Arc::new(
                LocalControlPlane::new(
                    &[NodeId(1), NodeId(2), NodeId(3)],
                    &specs,
                    &[],
                    LeaseTimingConfig::default(),
                )
                .unwrap(),
            );
            let primary = open_node(
                temp.path(),
                rpc,
                control.clone(),
                clock.clone(),
                &specs,
                false,
            );
            let (id, node) = primary.product_node().unwrap();
            let cached = primary.renew_node_leases(id, node).unwrap();
            let old_deadline = node.leases.read()[&live.tablet_id].expires_at().unwrap();

            // The outgoing primary has revoked locally. The leader still grants
            // that epoch but has already withdrawn a different tablet's grant.
            node.leases
                .write()
                .get_mut(&revoked.tablet_id)
                .unwrap()
                .revoke(revoked.epoch);
            control
                .confirm_lease_revoked(id, withdrawn.tablet_id, withdrawn.epoch, clock.now())
                .unwrap();
            clock.floor_ns.fetch_add(1_000_000_000, Ordering::SeqCst);
            let error = primary.renew_node_leases(id, node).unwrap_err();
            assert_eq!(error.status_code, 503);
            assert_eq!(error.message, "primary lease renewal failed");

            // All three routes still look valid in the pre-handoff snapshot.
            // Admission must use the updated local authority for each request.
            let requests = single_tablet_requests([revoked, live, withdrawn].map(|spec| {
                let mut request = sub(1, 1);
                request.tablet_id = spec.tablet_id;
                request.epoch = spec.epoch;
                request.series[0].slot = SlotId(spec.slot_range.start);
                request
            }));
            let plan = primary
                .plan_primary_writes(id, node, &requests, cached, || panic!("matching routes"))
                .unwrap();
            let refusal = plan.admissions[0].as_ref().unwrap_err();
            assert_eq!(refusal.status_code, 503);
            assert_eq!(
                refusal.message,
                ContractError::LeaseRevoked {
                    tablet_id: revoked.tablet_id,
                    revoked_epoch: revoked.epoch,
                }
                .to_string()
            );
            assert!(plan.admissions[1].is_ok());
            assert_eq!(plan.tickets.len(), 1);
            assert!(plan.tickets[&(id, live.tablet_id)].deadline > old_deadline);
            assert_eq!(plan.admissions[2].as_ref().unwrap_err().status_code, 503);
            assert_eq!(node.leases.read()[&withdrawn.tablet_id].expires_at(), None);
            assert_eq!(plan.targets.len(), 1);
            assert_eq!(plan.targets[&live.tablet_id].2, live.secondary);
        }
    }

    #[test]
    fn handoff_rejected_primary_request_does_not_wait_for_the_wal_gate() {
        let temp = tempfile::tempdir().unwrap();
        let addr: SocketAddr = "127.0.0.1:9".parse().unwrap();
        let rpc = PeerRpc::for_test(
            1,
            Arc::new(BTreeMap::from([(1, addr), (2, addr), (3, addr)])),
        );
        let specs = build_uniform_shared_specs(3, 8).unwrap();
        let mut advertised = specs.clone();
        advertised[3].epoch = Epoch(2);
        let control = LocalControlPlane::new(
            &[NodeId(1), NodeId(2), NodeId(3)],
            &advertised,
            &[],
            LeaseTimingConfig::default(),
        )
        .unwrap();
        let primary = open_node(
            temp.path(),
            rpc,
            Arc::new(control),
            Arc::new(SystemMonoClock::new()),
            &specs,
            false,
        );
        let (id, node) = primary.product_node().unwrap();
        primary.renew_node_leases(id, node).unwrap();

        // Tablet 1 is current, but tablet 4 has not installed the requested epoch.
        // The worker must return the admission error while the gate is still held.
        let mut ahead = sub(2, 2);
        ahead.tablet_id = specs[3].tablet_id;
        ahead.series[0].slot = SlotId(specs[3].slot_range.start);
        ahead.epoch = advertised[3].epoch;
        let _gate = node.wal_gate.write();
        let error = primary
            .product_write(id, vec![sub(1, 1), ahead])
            .err()
            .unwrap();
        assert_eq!(error.status_code, 503);
        assert_eq!(error.placement, Some(PlacementStage::Admission));
        assert_eq!(watermarks(&primary), (TabletSeq::ZERO, TabletSeq::ZERO));
        assert_eq!(
            primary.product().unwrap().writes.status()["replica_calls"],
            0
        );
    }

    #[test]
    fn primary_write_refreshes_a_route_older_than_the_installed_grant_before_wal() {
        let temp = tempfile::tempdir().unwrap();
        let addr: std::net::SocketAddr = "127.0.0.1:9".parse().unwrap();
        let rpc = PeerRpc::for_test(
            1,
            Arc::new(BTreeMap::from([(1, addr), (2, addr), (3, addr)])),
        );
        let clock = Arc::new(SystemMonoClock::new());
        let nodes = [NodeId(1), NodeId(2), NodeId(3)];
        let mut specs = build_uniform_shared_specs(3, 2).unwrap();
        let earlier = LocalControlPlane::new(&nodes, &specs, &[], LeaseTimingConfig::default())
            .unwrap()
            .routing_snapshot(clock.now())
            .unwrap();
        specs[0].epoch = Epoch(2);
        let control = Arc::new(
            LocalControlPlane::new(&nodes, &specs, &[], LeaseTimingConfig::default()).unwrap(),
        );
        let before_grant = control.routing_snapshot(clock.now()).unwrap();
        let primary = open_node(temp.path(), rpc, control, clock, &specs, false);
        let (id, node) = primary.product_node().unwrap();
        let current = primary.renew_node_leases(id, node).unwrap();
        assert_eq!(before_grant.catalog_version(), current.catalog_version());
        let mut request = sub(1, 1);
        request.epoch = Epoch(2);
        let requests = single_tablet_requests([request, sub(2, 2)]);
        for cached in [earlier, before_grant] {
            let plan = primary
                .plan_primary_writes(id, node, &requests, cached, || {
                    assert!(node.pool.try_write().is_some());
                    assert!(node.leases.try_write().is_some());
                    Ok(current.clone())
                })
                .unwrap();
            assert!(Arc::ptr_eq(&plan.snapshot, &current));
            assert!(plan.admissions[0].is_ok());
            assert_eq!(plan.admissions[1].as_ref().unwrap_err().status_code, 503);
            assert_eq!(
                plan.admissions[1].as_ref().unwrap_err().placement,
                Some(PlacementStage::RefreshedAdmission)
            );
            assert_eq!(plan.tickets.len(), 1);
            assert_eq!(plan.tickets[&(id, TabletId(1))].watermark.epoch, Epoch(2));
            assert_eq!(plan.targets[&TabletId(1)].2, Some(NodeId(2)));
        }
        let steady = primary
            .plan_primary_writes(id, node, &requests, current, || panic!("current route"))
            .unwrap();
        assert!(steady.admissions[0].is_ok());
        let admission = steady.admissions[1].as_ref().unwrap_err();
        assert_eq!(admission.placement, Some(PlacementStage::Admission));
        let reply = check_route_snapshot(
            id,
            &steady.snapshot,
            &node.fences.get(TabletId(1)).unwrap(),
            ScopeGroupId::SHARED,
            Epoch(1),
            Some(NodeId(2)),
            false,
        )
        .unwrap_err();
        assert_eq!(reply.placement, Some(PlacementStage::Reply));
        assert_eq!(admission.message, reply.message);
        assert_eq!(watermarks(&primary), (TabletSeq::ZERO, TabletSeq::ZERO));
    }

    #[test]
    fn primary_write_refresh_requires_quorum_live_tickets_and_a_healthy_pair() {
        let temp = tempfile::tempdir().unwrap();
        let addr: std::net::SocketAddr = "127.0.0.1:9".parse().unwrap();
        let rpc = PeerRpc::for_test(
            1,
            Arc::new(BTreeMap::from([(1, addr), (2, addr), (3, addr)])),
        );
        let specs = build_uniform_shared_specs(3, 2).unwrap();
        let clock = Arc::new(SystemMonoClock::new());
        let control = Arc::new(
            LocalControlPlane::new(
                &[NodeId(1), NodeId(2), NodeId(3)],
                &specs,
                &[],
                LeaseTimingConfig::default(),
            )
            .unwrap(),
        );
        let cached = control.routing_snapshot(clock.now()).unwrap();
        let primary = open_node(
            temp.path(),
            rpc,
            control.clone(),
            clock.clone(),
            &specs,
            false,
        );
        let (id, node) = primary.product_node().unwrap();
        let leased = primary.renew_node_leases(id, node).unwrap();
        let requests = single_tablet_requests([sub(1, 1), sub(2, 2)]);
        let error = primary
            .plan_primary_writes(id, node, &requests, cached.clone(), || {
                Err(ControlPlaneError::QuorumUnavailable(
                    "routing requires a current majority".into(),
                ))
            })
            .err()
            .unwrap();
        assert_eq!(error.status_code, 503);
        assert!(error
            .message
            .contains("routing requires a current majority"));

        let rejected = |plan: PrimaryWritePlan| {
            assert_eq!(plan.admissions.len(), requests.len());
            for admission in plan.admissions {
                assert_eq!(admission.unwrap_err().status_code, 503);
            }
            assert!(plan.tickets.is_empty());
            assert!(plan.targets.is_empty());
            assert!(plan.caught_up_tablets.is_empty());
        };
        control.set_node_membership(NodeId(2), false).unwrap();
        rejected(
            primary
                .plan_primary_writes(id, node, &requests, cached.clone(), || {
                    control.current_routing_snapshot(clock.now())
                })
                .unwrap(),
        );
        let down = control.current_routing_snapshot(clock.now()).unwrap();
        rejected(
            primary
                .plan_primary_writes(id, node, &requests, down, || panic!("secondary down"))
                .unwrap(),
        );
        rejected(
            primary
                .plan_primary_writes(id, node, &requests, cached.clone(), || Ok(cached.clone()))
                .unwrap(),
        );
        // The grant expires while fetching. Even a positive reply cannot extend it.
        rejected(
            primary
                .plan_primary_writes(id, node, &requests, cached.clone(), || {
                    let deadline = node.leases.read()[&TabletId(1)].expires_at().unwrap();
                    clock.floor_ns.store(deadline.0, Ordering::SeqCst);
                    Ok(leased)
                })
                .unwrap(),
        );
        rejected(
            primary
                .plan_primary_writes(id, node, &requests, cached, || panic!("expired grant"))
                .unwrap(),
        );
        assert_eq!(watermarks(&primary), (TabletSeq::ZERO, TabletSeq::ZERO));
    }

    #[test]
    fn background_priority_tracks_only_large_replicated_groups_and_releases_on_drop() {
        let foreground = colocated::Foreground::default();
        let mut inputs = [
            PrimaryWriteInput::measure(sub(1, 1)),
            PrimaryWriteInput::measure(sub(2, 2)),
        ];
        inputs[1].sub.tablet_id = TabletId(2);
        let mut allowance = Duration::from_millis(1);
        assert!(foreground.begin_bulk(&[]).is_none());
        inputs[0].sample_count = 1022;
        assert!(foreground.begin_bulk(&inputs).is_none());
        inputs[0].sample_count = 1024;
        assert!(foreground.begin_bulk(&inputs[..1]).is_none());
        inputs[0].sample_count = 1023;
        {
            let _writing = foreground.begin_bulk(&inputs).unwrap();
            foreground.yield_to_wal(&mut allowance);
            assert!(allowance.is_zero());
        }
        allowance = Duration::from_millis(1);
        assert_eq!(foreground.yield_to_wal(&mut allowance), Duration::ZERO);
        assert_eq!(allowance, Duration::from_millis(1));
        for input in &mut inputs {
            input.sub.secondary_node = None;
        }
        assert!(foreground.begin_bulk(&inputs).is_none());
    }

    #[test]
    fn handoff_hint_is_sticky_only_for_the_current_request_and_never_overrides_deadlines() {
        let temp = tempfile::tempdir().unwrap();
        let addr: std::net::SocketAddr = "127.0.0.1:9".parse().unwrap();
        let peers = Arc::new(BTreeMap::from([(1, addr), (2, addr), (3, addr)]));
        let rpc = PeerRpc::for_test(1, peers);
        let specs = build_uniform_shared_specs(3, 2).unwrap();
        let control = LocalControlPlane::new(
            &[NodeId(1), NodeId(2), NodeId(3)],
            &specs,
            &[],
            LeaseTimingConfig::default(),
        )
        .unwrap();
        let primary = open_node(
            temp.path(),
            rpc.clone(),
            Arc::new(control),
            Arc::new(SystemMonoClock::new()),
            &specs,
            false,
        );
        rpc.note_expansion();
        let mut attempts = 0;
        let changed = || ClusterHttpError::unavailable("primary changed");
        primary
            .retry_during_handoff(None, || {
                attempts += 1;
                rpc.clear_expansion_hint();
                if attempts < 3 {
                    Err(changed())
                } else {
                    Ok(())
                }
            })
            .unwrap();
        assert_eq!(attempts, 3);

        let assert_single_attempt = |deadline, error: ClusterHttpError| {
            let mut count = 0;
            let rejected = primary
                .retry_during_handoff(deadline, || {
                    count += 1;
                    assert_eq!(count, 1);
                    Err::<(), _>(error.clone())
                })
                .unwrap_err();
            assert_eq!(rejected.error_type, error.error_type);
        };
        assert_single_attempt(None, changed());
        rpc.note_reconfiguration();
        assert!(!rpc.has_joins());
        assert!(!rpc.moving_tablets());
        let mut returns = 0;
        primary
            .retry_during_handoff(None, || {
                returns += 1;
                if returns == 1 {
                    Err(changed())
                } else {
                    Ok(())
                }
            })
            .unwrap();
        assert_eq!(returns, 2);
        rpc.note_expansion();
        assert_single_attempt(Some(Instant::now()), changed());
        assert_single_attempt(None, ClusterHttpError::timeout());
        assert_single_attempt(None, ClusterHttpError::new(429, "quota", "limit", true));
    }

    #[test]
    fn readiness_waits_for_every_primary_lease_then_latches() {
        let temp = tempfile::tempdir().unwrap();
        let addr: std::net::SocketAddr = "127.0.0.1:9".parse().unwrap();
        let peers = Arc::new(BTreeMap::from([(1, addr), (2, addr), (3, addr)]));
        let rpc = PeerRpc::for_test(1, peers);
        let specs = build_uniform_shared_specs(3, 2).unwrap();
        let clock = Arc::new(SystemMonoClock::new());
        let control = Arc::new(
            LocalControlPlane::new(
                &[NodeId(1), NodeId(2), NodeId(3)],
                &specs,
                &[],
                LeaseTimingConfig::default(),
            )
            .unwrap(),
        );
        let first = open_node(
            &temp.path().join("a"),
            rpc.clone(),
            control.clone(),
            clock.clone(),
            &specs,
            false,
        );
        let second = open_node(
            &temp.path().join("b"),
            rpc.with_id(2),
            control,
            clock.clone(),
            &specs,
            false,
        );
        let waiting = |left: usize| format!("waiting for primary leases on {left} of 2 tablets");
        assert_eq!(first.readiness_check().unwrap_err(), waiting(2));
        first.product_heartbeat();
        assert_eq!(first.readiness_check().unwrap_err(), waiting(1));
        second.product_heartbeat();
        first.readiness_check().unwrap();

        // Once serving has been observed, an expired lease no longer withdraws readiness.
        clock.floor_ns.fetch_add(60_000_000_000, Ordering::SeqCst);
        assert_eq!(second.readiness_check().unwrap_err(), waiting(2));
        first.readiness_check().unwrap();
    }

    #[test]
    fn primary_sizing_matches_previous_queue_and_frame_costs() {
        use hourwing_remote::histogram::{Histogram, HistogramCounts, ResetHint, Span};

        // The former queue calculation was also applied to each singleton sub-batch.
        fn previous_cost(subs: &[RoutedTabletWrite]) -> usize {
            let mut bytes = subs.len().saturating_mul(512);
            for sub in subs {
                bytes = bytes.saturating_add(sub.label_arena.len());
                for series in &sub.series {
                    bytes = bytes.saturating_add(64);
                    for sample in series.samples.iter() {
                        bytes = bytes
                            .saturating_add(64usize.saturating_mul(sample_weight(&sample.value)));
                    }
                }
            }
            bytes.max(1)
        }

        let mut mixed = sub(2, 2);
        let histogram = Histogram {
            schema: 0,
            zero_threshold: 0.0,
            sum: 3.0,
            reset_hint: ResetHint::Unknown,
            positive_spans: vec![Span {
                offset: 0,
                length: 2,
            }],
            negative_spans: vec![],
            custom_values: vec![],
            counts: HistogramCounts::Integer {
                count: 2,
                zero_count: 0,
                positive_deltas: vec![1, 0],
                negative_deltas: vec![],
            },
        };
        mixed.series[0]
            .samples
            .extend_from(RoutedSamples::One(RoutedSampleItem {
                timestamp_ms: 3,
                start_timestamp_ms: 1,
                value: SampleValue::Histogram(Arc::new(histogram)),
            }));
        mixed.push_canonical_series(
            SlotId(0),
            &[CanonicalLabel::new("__name__", "empty").unwrap()],
            vec![],
        );
        let subs = vec![sub(1, 1), mixed, sub(1, 1)];
        let total = previous_cost(&subs);
        let inputs: Vec<_> = subs.into_iter().map(PrimaryWriteInput::measure).collect();
        assert_eq!(request_cost(&[]), previous_cost(&[]));
        assert_eq!(request_cost(&inputs), total);
        for input in &inputs {
            assert_eq!(input.sample_count, input.sub.sample_count());
            assert_eq!(
                input.estimated_bytes,
                previous_cost(std::slice::from_ref(&input.sub))
            );
        }
    }

    #[test]
    fn primary_frame_threshold_is_per_sub_and_independent_of_queue_credit() {
        let mut batch = sub(1, 1);
        // One series, one float. Padding the arena exercises exact byte boundaries.
        batch.label_arena.resize(GROUP_BYTES - 512 - 64 - 64 + 1, 0);
        batch.label_arena.pop();
        let exact = PrimaryWriteInput::measure(batch);
        assert_eq!(exact.estimated_bytes, GROUP_BYTES);
        assert_eq!(exact.replica_frame, ReplicaFrameSize::Fits);
        let mut other = sub(2, 2);
        other.tablet_id = TabletId(2);
        let inputs = [exact, PrimaryWriteInput::measure(other)];
        assert!(request_cost(&inputs) > GROUP_BYTES);
        assert!(inputs
            .iter()
            .all(|i| i.replica_frame == ReplicaFrameSize::Fits));

        let [exact, other] = inputs;
        let mut over = exact.sub;
        over.label_arena.push(0);
        let queue = Arc::new(WriteQueue::new(128));
        let writes = PrimaryWrites::default();
        assert!(writes.queue.set(Arc::clone(&queue)).is_ok());
        let (reply, _answer) = tokio::sync::oneshot::channel();
        writes
            .enqueue(
                vec![over, other.sub],
                WriteResponder::Peer(reply),
                Instant::now() + QUEUE_WAIT,
            )
            .unwrap();
        let queued = queue.state.lock().pending.pop_front().unwrap();
        assert_eq!(queued.credit.amount, 128);
        assert_eq!(queued.subs[0].estimated_bytes, GROUP_BYTES + 1);
        // Crossing the coalescing threshold alone does not require serialization.
        assert_eq!(queued.subs[0].replica_frame, ReplicaFrameSize::Fits);
        assert_eq!(queued.subs[1].replica_frame, ReplicaFrameSize::Fits);
    }

    #[test]
    fn only_explicit_single_node_writes_can_skip_the_replica_frame() {
        for count in [1, 3] {
            let dir = tempfile::tempdir().unwrap();
            let specs = build_uniform_shared_specs(count, 1).unwrap();
            let nodes: Vec<_> = (1..=count).map(|id| NodeId(id as u64)).collect();
            let control =
                LocalControlPlane::new(&nodes, &specs, &[], LeaseTimingConfig::default()).unwrap();
            let addr: std::net::SocketAddr = "127.0.0.1:9".parse().unwrap();
            let primary = open_node_with_count(
                dir.path(),
                PeerRpc::for_test(1, Arc::new(BTreeMap::from([(1, addr)]))),
                Arc::new(control),
                Arc::new(SystemMonoClock::new()),
                &specs,
                false,
                count,
            );
            let mut batch = sub(1, 1);
            batch.secondary_node = None;
            let input = PrimaryWriteInput::measure_with_limit(batch, 1);
            assert_eq!(input.replica_frame, ReplicaFrameSize::TooLarge);
            let replies = primary.run_primary_group(vec![vec![input]]).unwrap().0;
            if count == 1 {
                assert!(matches!(
                    replies.as_slice(),
                    [Ok(PrimaryReply::Accepted(_))]
                ));
                assert_eq!(watermarks(&primary), (TabletSeq(1), TabletSeq(1)));
            } else {
                assert!(matches!(replies.as_slice(), [Err(e)] if e.status_code == 503));
                assert_eq!(watermarks(&primary), (TabletSeq::ZERO, TabletSeq::ZERO));
            }
        }
    }

    #[test]
    fn pending_replica_retry_does_not_count_as_another_wal_reservation() {
        use hourwing_faultfs::CrashFs;
        use hourwing_tablet_contract::SimClock;

        let mut pool = PersistentTabletPool::open(
            CrashFs::new(),
            "/replica-reservations",
            Arc::new(SimClock::default()),
            TabletPoolConfig::default(),
        )
        .unwrap();
        let (group, tablet, epoch) = (ScopeGroupId::SHARED, TabletId(1), Epoch(1));
        let slots = SlotRange::new(0, 63).unwrap();
        pool.register_tablet(TabletRegistration::standard(
            group,
            tablet,
            slots,
            epoch,
            TabletRole::Secondary,
            CoverageManifest::new_full(group, tablet, slots, epoch),
        ))
        .unwrap();
        let frame = |n: u64| {
            let series_id = SeriesId::encode(SlotId(0), n).unwrap();
            let origin = OriginSeq::new(epoch, TabletSeq(n), 0);
            let definition = SeriesDef::new(
                ScopeId::DEFAULT,
                series_id,
                vec![CanonicalLabel::new("__name__", format!("series_{n}")).unwrap()],
                origin,
            )
            .unwrap();
            TabletReplicateFrame {
                tablet_id: tablet,
                epoch,
                scope_id: ScopeId::DEFAULT,
                tablet_seq: TabletSeq(n),
                sub_batch_id: SubBatchId(u128::from(n)),
                payload_sha256: [n as u8; 32],
                piggybacked_committed_seq: TabletSeq(n),
                inline_series_defs: vec![definition],
                samples: vec![TimedSample {
                    series_id,
                    timestamp_ms: 1,
                    start_timestamp_ms: 0,
                    value: SampleValue::Float(1.0),
                    origin,
                }],
                exemplars: Vec::new(),
            }
        };
        let batch = NodeReplicateBatch {
            frames: vec![frame(1), frame(2)],
        };
        let writes = PrimaryWrites::default();
        let from = NodeId(1);
        let first = pool.prepare_verified_primary_batch(batch.clone());
        assert!(writes.reserve_replica(from, &first).is_some());
        // Before the first flush the retry is also Pending, but only waits
        // for the already reserved prefix. Publish in order without sleeps.
        let retry = pool.prepare_verified_primary_batch(batch.clone());
        assert!(writes.reserve_replica(from, &retry).is_none());
        for prepared in [first, retry] {
            let PreparedReplicateBatch::Pending {
                flush,
                tentative_results,
                wal_sync_ops,
            } = prepared
            else {
                panic!("expected a data flush followed by a wait-only flush");
            };
            assert!(tentative_results.iter().all(|(ack, _)| ack.is_ok()));
            let outcome = pool.finish_prepared_replicate_batch(
                tentative_results,
                wal_sync_ops,
                flush.flush_durable(),
            );
            assert!(outcome.results.iter().all(Result::is_ok));
        }
        let done = pool.prepare_verified_primary_batch(batch);
        assert!(writes.reserve_replica(from, &done).is_none());
        let PreparedReplicateBatch::Immediate(outcome) = done else {
            panic!("a published retry must not need another flush");
        };
        assert!(outcome.results.iter().all(Result::is_ok));
    }

    #[test]
    fn oversized_retry_expiring_after_admission_cannot_append_an_unreplicable_tail() {
        use hourwing_faultfs::CrashFs;
        use hourwing_tablet_contract::{SimClock, DEFAULT_RETRY_LEDGER_TTL_MS};

        let clock = Arc::new(SimClock::default());
        let mut pool = PersistentTabletPool::open(
            CrashFs::new(),
            "/retry",
            clock.clone(),
            TabletPoolConfig::default(),
        )
        .unwrap();
        let mut input = PrimaryWriteInput::measure_with_limit(sub(1, 1), 1);
        assert_eq!(input.replica_frame, ReplicaFrameSize::TooLarge);
        let request = &mut input.sub;
        let (tablet, scope, epoch) = (request.tablet_id, request.scope_id, request.epoch);
        let range = SlotRange::new(0, 127).unwrap();
        pool.register_tablet(TabletRegistration::standard(
            request.scope_group,
            tablet,
            range,
            epoch,
            TabletRole::Primary,
            CoverageManifest::new_full(request.scope_group, tablet, range, epoch),
        ))
        .unwrap();
        let (definition, _) = pool
            .allocate_series(
                tablet,
                scope,
                SlotId(0),
                vec![CanonicalLabel::new("__name__", "grouped").unwrap()],
                OriginSeq::ZERO,
            )
            .unwrap();
        let original = TabletWriteSubBatch {
            tablet_id: tablet,
            epoch,
            scope_id: scope,
            sub_batch_id: request.sub_batch_id,
            payload_sha256: request.payload_sha256,
            samples: vec![(definition.series_id, 1, SampleValue::Float(1.0))],
            series_defs: vec![definition],
            exemplars: Vec::new(),
        };
        let first = pool.submit_node_write_batch(NodeWriteBatch {
            sub_batches: vec![original],
        });
        let seq = first.results[0].as_ref().unwrap().receipt.tablet_seq;
        pool.advance_committed_seq(tablet, epoch, seq).unwrap();
        let syncs = pool.total_wal_syncs();
        assert!(pool.is_durable_retry(
            tablet,
            scope,
            request.sub_batch_id,
            &request.payload_sha256,
            epoch
        ));
        let lookup = request.take_receipt_lookup();
        let hit = pool.submit_node_write_batch(NodeWriteBatch {
            sub_batches: vec![lookup.clone()],
        });
        assert!(hit.results[0].as_ref().unwrap().deduplicated_from_ledger);
        clock.advance_ms(DEFAULT_RETRY_LEDGER_TTL_MS);
        let expired = pool.submit_node_write_batch(NodeWriteBatch {
            sub_batches: vec![lookup],
        });
        assert!(expired.results[0].is_err());
        assert_eq!(pool.total_wal_syncs(), syncs);
        assert_eq!(pool.tablet_fence_state(tablet).unwrap().durable_seq, seq);
        assert!(pool
            .pending_primary_replication(tablet, epoch)
            .unwrap()
            .is_empty());
    }

    #[test]
    fn recovery_frame_bounds_include_expanded_rw2_labels_and_length_varints() {
        let mut raw = b"\x22\x00\x22\x08__name__\x22\x01m\x22\x03job\x22\x80\x08".to_vec();
        raw.extend([b'z'; 1024]);
        raw.extend(b"\x22\x02id\x22\x01a\x22\x01b");
        for id in [6, 7] {
            raw.extend([0x2a, 12, 0x0a, 6, 1, 2, 5, id, 3, 4, 0x12, 2, 0x10, 100]);
        }
        let mut plan = decode_and_route_write(
            WriteProtocol::V2,
            &raw,
            &raw,
            ScopeId::DEFAULT,
            false,
            &write_test_snapshot(),
            None,
        )
        .unwrap();
        assert_eq!(plan.tablet_batches.len(), 1);
        let batch = plan.tablet_batches.pop().unwrap();
        let packed = batch.label_arena.len();
        assert!(raw.len() < 1500 && packed > 2048);
        let mut input = PrimaryWriteInput::measure_with_limit(batch, 1500);
        assert_eq!(input.replica_frame, ReplicaFrameSize::TooLarge);
        let upper = input.estimated_bytes + packed / 128;
        input = PrimaryWriteInput::measure_with_limit(input.sub, upper - 1);
        assert_eq!(input.replica_frame, ReplicaFrameSize::Measure(upper - 1));
        input = PrimaryWriteInput::measure_with_limit(input.sub, upper);
        assert_eq!(input.replica_frame, ReplicaFrameSize::Fits);
    }

    #[test]
    fn oversized_primary_batch_occupies_the_small_queue_alone() {
        let queue = Arc::new(WriteQueue::new(128));
        let writes = PrimaryWrites::default();
        assert!(writes.queue.set(Arc::clone(&queue)).is_ok());
        let submit = || {
            let (reply, _answer) = tokio::sync::oneshot::channel();
            writes.enqueue(
                vec![sub(1, 1)],
                WriteResponder::Peer(reply),
                Instant::now() + QUEUE_WAIT,
            )
        };
        submit().unwrap();
        assert_eq!(writes.bytes.load(Ordering::Relaxed), 128);
        assert_eq!(
            submit().unwrap_err().message,
            "primary write queue memory limit"
        );
        drop(queue.state.lock().pending.pop_front().unwrap());
        assert_eq!(writes.bytes.load(Ordering::Relaxed), 0);
        submit().unwrap();
    }

    #[test]
    fn one_primary_request_cannot_overrun_the_per_tablet_replay_window() {
        let queue = Arc::new(WriteQueue::new(QUEUE_BYTES));
        let writes = PrimaryWrites::default();
        assert!(writes.queue.set(Arc::clone(&queue)).is_ok());
        let (reply, _answer) = tokio::sync::oneshot::channel();
        let inputs = (0..=GROUP_REQUESTS).map(|_| sub(1, 1)).collect();
        let err = writes
            .enqueue(
                inputs,
                WriteResponder::Peer(reply),
                Instant::now() + QUEUE_WAIT,
            )
            .unwrap_err();
        assert_eq!(err.message, "duplicate tablet in primary request");
        assert!(queue.state.lock().pending.is_empty());
        assert_eq!(writes.bytes.load(Ordering::Relaxed), 0);
    }

    #[test]
    fn primary_queue_rejects_at_both_limits_and_releases_credit() {
        let queue = Arc::new(WriteQueue::new(QUEUE_BYTES));
        let writes = PrimaryWrites::default();
        assert!(writes.queue.set(Arc::clone(&queue)).is_ok());
        let deadline = Instant::now() + QUEUE_WAIT;
        let mut answers = Vec::new();
        for _ in 0..QUEUE_DEPTH {
            let (reply, answer) = tokio::sync::oneshot::channel();
            writes
                .enqueue(vec![sub(1, 1)], WriteResponder::Peer(reply), deadline)
                .unwrap();
            answers.push(answer);
        }
        let cost = request_cost(&[PrimaryWriteInput::measure(sub(1, 1))]);
        let pending = QUEUE_DEPTH * cost;
        let (reply, _answer) = tokio::sync::oneshot::channel();
        let err = writes
            .enqueue(vec![sub(1, 1)], WriteResponder::Peer(reply), deadline)
            .unwrap_err();
        assert_eq!(err.message, "primary write queue full");
        assert_eq!(writes.bytes.load(Ordering::Relaxed), pending);

        drop(queue.state.lock().pending.pop_front().unwrap());
        let credit = WriteCredit {
            bytes: writes.bytes.clone(),
            amount: QUEUE_BYTES - (pending - cost),
        };
        writes.bytes.fetch_add(credit.amount, Ordering::Relaxed);
        let (reply, _answer) = tokio::sync::oneshot::channel();
        let err = writes
            .enqueue(vec![sub(1, 1)], WriteResponder::Peer(reply), deadline)
            .unwrap_err();
        assert_eq!(err.message, "primary write queue memory limit");
        drop(credit);
        queue.state.lock().pending.clear();
        assert_eq!(writes.bytes.load(Ordering::Relaxed), 0);
    }

    #[test]
    fn group_limits_follow_the_mode_when_the_first_request_is_claimed() {
        for (cold, expected) in [(true, 1), (false, 2)] {
            let queue = Arc::new(WriteQueue::new(QUEUE_BYTES));
            let writes = PrimaryWrites::default();
            assert!(writes.queue.set(Arc::clone(&queue)).is_ok());
            let mut receivers = Vec::new();
            for id in [1, 2] {
                let (reply, rx) = tokio::sync::oneshot::channel();
                let mut input = sub(id, id);
                input.tablet_id = TabletId(1);
                writes
                    .enqueue(
                        vec![input],
                        WriteResponder::Peer(reply),
                        Instant::now() + QUEUE_WAIT,
                    )
                    .unwrap();
                receivers.push(rx);
            }
            {
                let mut state = queue.state.lock();
                for item in &mut state.pending {
                    item.queued_at -= COLLECT_FOR;
                    item.credit.amount = COLD_GROUP_BYTES / 2 + 1;
                }
                writes.bytes.store(COLD_GROUP_BYTES + 2, Ordering::Relaxed);
            }
            let (group, guard) = PrimaryWrites::claim_group(&queue, || {
                let state = queue.state.try_lock().expect("claim lock released");
                assert!(state.active_tablets.contains(&TabletId(1)));
                assert_eq!(state.pending.len(), 1);
                cold
            })
            .unwrap();
            assert_eq!(group.len(), expected);
            assert_eq!(queue.state.lock().pending.len(), 2 - expected);
            drop(guard);
            drop(group);
            queue.state.lock().pending.clear();
            assert_eq!(writes.bytes.load(Ordering::Relaxed), 0);
            drop(receivers);
        }
    }

    #[test]
    fn blocked_request_expires_without_another_arrival_or_tablet_release() {
        let waits = || *crate::latency::PRIMARY_QUEUE.cumulative().last().unwrap();
        let before = waits();
        let queue = Arc::new(WriteQueue::new(QUEUE_BYTES));
        let writes = PrimaryWrites::default();
        assert!(writes.queue.set(Arc::clone(&queue)).is_ok());
        let (reply, mut rx) = tokio::sync::oneshot::channel();
        let mut input = sub(1, 1);
        input.tablet_id = TabletId(1);
        writes
            .enqueue(
                vec![input],
                WriteResponder::Peer(reply),
                Instant::now() + QUEUE_WAIT,
            )
            .unwrap();
        {
            let mut state = queue.state.lock();
            state.active_tablets.insert(TabletId(1));
            state.pending[0].start_by = Instant::now() + Duration::from_millis(30);
        }
        let worker = Arc::clone(&queue);
        let handle = std::thread::spawn(move || {
            assert!(PrimaryWrites::take_group(&worker, &AtomicBool::new(false)).is_none());
        });
        let until = Instant::now() + Duration::from_secs(3);
        let result = loop {
            match rx.try_recv() {
                Err(tokio::sync::oneshot::error::TryRecvError::Empty) if Instant::now() < until => {
                    std::thread::sleep(Duration::from_millis(2));
                }
                result => break result,
            }
        };
        queue.close();
        handle.join().unwrap();
        assert!(matches!(result, Ok(Err(_))));
        assert!(waits() > before);
        assert_eq!(writes.bytes.load(Ordering::Relaxed), 0);
    }

    #[test]
    fn hybrid_coalescing_batches_simultaneous_arrivals_and_runs_midflight_disjoint_tablets() {
        let queue = Arc::new(WriteQueue::new(QUEUE_BYTES));
        let writes = PrimaryWrites::default();
        assert!(writes.queue.set(Arc::clone(&queue)).is_ok());
        let deadline = Instant::now() + QUEUE_WAIT;
        let make_sub = |tid: u64, id: u8| {
            let mut item = sub(id, id);
            item.tablet_id = TabletId(tid);
            item
        };
        let mut receivers = Vec::new();
        let mut push = |tids: &[u64], id: u8| {
            let (reply, rx) = tokio::sync::oneshot::channel();
            let subs = tids.iter().map(|&tid| make_sub(tid, id)).collect();
            writes
                .enqueue(subs, WriteResponder::Peer(reply), deadline)
                .unwrap();
            receivers.push(rx);
        };

        // 1. Simultaneous disjoint-tablet arrivals coalesce into ONE group-commit batch.
        push(&[1], 1);
        push(&[2], 2);
        let (group1, guard1) = PrimaryWrites::take_group(&queue, &writes.cold_mode).unwrap();
        assert_eq!(group1.len(), 2);
        assert_eq!(group1[0].tablets, vec![TabletId(1)]);
        assert_eq!(group1[1].tablets, vec![TabletId(2)]);
        assert_eq!(
            queue.state.lock().active_tablets,
            BTreeSet::from([TabletId(1), TabletId(2)])
        );

        // 2. While group1 is mid-flight on {1, 2}, enqueue conflicting {1, 4}, FIFO-blocked {4},
        //    and completely disjoint {3}. Worker 2 must claim ONLY {3} without jumping {4} ahead
        //    of {1, 4}.
        push(&[1, 4], 3);
        push(&[4], 4);
        push(&[3], 5);
        {
            let mut state = queue.state.lock();
            let blocked = &mut state.pending[0];
            let enqueued = blocked.queued_at;
            blocked.queued_at -= COLLECT_FOR;
            assert_eq!(blocked.collect_until(), enqueued);
            let disjoint = &mut state.pending[2];
            let original = disjoint.start_by;
            disjoint.start_by = disjoint.queued_at + COLLECT_FOR / 2;
            assert_eq!(disjoint.collect_until(), disjoint.start_by);
            disjoint.start_by = original;
            let charge = disjoint.credit.amount;
            disjoint.credit.amount = READY_BATCH_BYTES;
            assert_eq!(disjoint.collect_until(), disjoint.queued_at);
            disjoint.credit.amount = charge;
        }
        let (group2, guard2) = PrimaryWrites::take_group(&queue, &writes.cold_mode).unwrap();
        assert_eq!(group2.len(), 1);
        assert_eq!(group2[0].tablets, vec![TabletId(3)]);
        assert_eq!(queue.state.lock().pending.len(), 2);

        // 3. Once group1 releases {1, 2}, both {1, 4} and {4} become runnable and coalesce in FIFO order.
        drop(guard1);
        let (group3, guard3) = PrimaryWrites::take_group(&queue, &writes.cold_mode).unwrap();
        assert_eq!(group3.len(), 2);
        assert_eq!(group3[0].tablets, vec![TabletId(1), TabletId(4)]);
        assert_eq!(group3[1].tablets, vec![TabletId(4)]);

        drop(guard2);
        drop(guard3);
        assert!(queue.state.lock().active_tablets.is_empty());
        assert!(queue.state.lock().pending.is_empty());
        drop(receivers);
    }

    #[test]
    fn legacy_quota_without_tickets_must_reject_every_sample_on_that_primary() {
        let wire = json!({"quota": "limit", "rejected": {"floats": 1, "histograms": 0}});
        let reply: PrimaryReply = serde_json::from_value(wire.clone()).unwrap();
        assert_eq!(serde_json::to_value(&reply).unwrap(), wire);
        reply.check_receipts(&[sub(1, 1)]).unwrap();
        assert!(PrimaryReply::Accepted(Vec::new())
            .check_receipts(&[sub(1, 1)])
            .is_err());
        let other = RoutedTabletWrite {
            tablet_id: TabletId(4),
            ..sub(2, 2)
        };
        let error = reply.check_receipts(&[sub(1, 1), other]).unwrap_err();
        assert_eq!(error.status_code, 503);
    }

    #[test]
    fn quota_never_masks_other_write_failures() {
        for status in [400, 503] {
            for order in [[429, status], [status, 429]] {
                let mut first = None;
                for code in order {
                    let error = ClusterHttpError::new(code, "test", "test", code < 500);
                    ClusterHttpError::remember_write_error(&mut first, error);
                }
                assert_eq!(first.unwrap().status_code, status);
            }
        }
    }

    #[test]
    fn write_lease_discounts_only_actual_queue_time_with_old_wire_default() {
        let lease = TicketLease {
            ticket: ProductReadTicket {
                generation: "test".into(),
                group: ScopeGroupId::SHARED,
                ticket: ReadExecutionTicket {
                    tablet_id: TabletId(1),
                    watermark: ReadWatermark::new(Epoch(1), TabletSeq::FIRST),
                    deadline: MonoInstant::ZERO,
                },
                rate_scope: None,
            },
            remaining_ns: 4_000_000_000,
            queued_ns: 3_000_000_000,
        };
        let mut wire = serde_json::to_value(&lease).unwrap();
        wire.as_object_mut().unwrap().remove("queued_ns");
        let old: TicketLease = serde_json::from_value(wire).unwrap();
        assert_eq!(old.queued_ns, 0);
        let sent = Instant::now();
        for (lease, expected_ms) in [(old, 3_920), (lease, 6_860)] {
            let PinnedReadTicket::Product(_, ticket, deadline) =
                lease.at_coordinator(NodeId(1), sent)
            else {
                panic!("expected product ticket");
            };
            assert_eq!(deadline - sent, Duration::from_millis(expected_ms));
            assert_eq!(ticket.ticket.deadline, MonoInstant::ZERO);
        }
    }

    #[test]
    fn write_lease_accounts_for_long_primary_execution_without_false_expiry() {
        // Simulate a cold-write group that waited 200ms in queue and executed for 3.2s
        // while the primary lease still had 2.4s valid remaining when `ticket_lease` ran.
        let sent = Instant::now();
        let primary_elapsed = Duration::from_millis(3_400);
        let remaining = Duration::from_millis(2_400);
        let lease = TicketLease {
            ticket: ProductReadTicket {
                generation: "test".into(),
                group: ScopeGroupId::SHARED,
                ticket: ReadExecutionTicket {
                    tablet_id: TabletId(1),
                    watermark: ReadWatermark::new(Epoch(1), TabletSeq::FIRST),
                    deadline: MonoInstant::ZERO,
                },
                rate_scope: None,
            },
            remaining_ns: remaining.as_nanos() as u64,
            queued_ns: primary_elapsed.as_nanos() as u64,
        };
        let PinnedReadTicket::Product(_, _, deadline) = lease.at_coordinator(NodeId(1), sent)
        else {
            panic!("expected product ticket");
        };
        let arrived = sent + primary_elapsed + Duration::from_millis(5);
        // Must still have ~2.28s valid remaining at arrival (never falsely expired on arrival),
        // yet remain strictly bounded below `sent + primary_elapsed + remaining`.
        assert!(deadline > arrived + Duration::from_secs(2));
        assert!(deadline < sent + primary_elapsed + remaining);
    }

    #[tokio::test]
    async fn primary_rejection_keeps_request_order_and_verified_siblings() {
        let root = tempfile::tempdir().unwrap();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let rpc = PeerRpc::for_test(
            1,
            Arc::new(BTreeMap::from([(1, addr), (2, addr), (3, addr)])),
        );
        let specs = build_uniform_shared_specs(3, 8).unwrap();
        let control = Arc::new(
            LocalControlPlane::new(
                &[NodeId(1), NodeId(2), NodeId(3)],
                &specs,
                &[],
                LeaseTimingConfig::default(),
            )
            .unwrap(),
        );
        // The expansion workload uses all 32 macro-segments. The default
        // four-segment scope has no quota slice on some of these tablets.
        control
            .state
            .write()
            .placements
            .insert(ScopeId::DEFAULT, ScopePlacement::Shared { k: 32 });
        let clock = Arc::new(SystemMonoClock::new());
        let primary = open_node(
            &root.path().join("a"),
            rpc.clone(),
            control.clone(),
            clock.clone(),
            &specs,
            false,
        );
        let secondary = open_node(
            &root.path().join("b"),
            rpc.with_id(2),
            control,
            clock,
            &specs,
            false,
        );
        *primary.product().unwrap().cardinality.write() = cardinality::PrimaryCardinality::new(
            hourwing_router::QuotaLimits::default(),
            Default::default(),
            None,
        );
        let server = tokio::spawn(rpc.with_id(2).serve(listener, {
            let primary = primary.clone();
            move |peer, method, body| {
                let primary = primary.clone();
                let secondary = secondary.clone();
                async move {
                    tokio::task::spawn_blocking(move || {
                        let data = secondary.receive_product_rpc(peer, method, &body)?;
                        if method != peer_rpc::REPLICATE {
                            return Ok(data);
                        }
                        let mut receipts =
                            peer_rpc::decode_reply::<Vec<DurableReplica>>(&data).unwrap();
                        // Fail two different tablets after the real secondary sync.
                        assert_eq!(
                            receipts.iter().map(|r| r.tablet.0).collect::<Vec<_>>(),
                            [1, 4, 7]
                        );
                        let refused = receipts
                            .iter_mut()
                            .find(|r| r.tablet == TabletId(4))
                            .unwrap();
                        refused.committed = TabletSeq::ZERO;
                        refused.durable = TabletSeq::ZERO;
                        primary
                            .product_node()
                            .unwrap()
                            .1
                            .leases
                            .write()
                            .get_mut(&TabletId(7))
                            .unwrap()
                            .revoke(Epoch(1));
                        Ok(peer_rpc::reply(Ok(receipts)).unwrap())
                    })
                    .await
                    .unwrap()
                }
            }
        }));
        tokio::task::spawn_blocking(move || {
            let input = |n: u8| {
                let mut s = sub(n, n);
                let spec = &specs[usize::from(n) - 1];
                s.tablet_id = spec.tablet_id;
                s.series[0].slot = SlotId(spec.slot_range.start);
                PrimaryWriteInput::measure(s)
            };
            let (outcome, events) = write_events(|| {
                primary
                    .run_primary_group(vec![
                        vec![input(1), input(7), input(4)],
                        vec![input(4), input(1), input(7)],
                        vec![input(1)],
                    ])
                    .unwrap()
                    .0
            });
            assert_eq!(
                outcome[0]
                    .as_ref()
                    .err()
                    .expect("tablet 7 must fail final verification")
                    .message,
                "primary lease unavailable"
            );
            assert_eq!(
                outcome[1]
                    .as_ref()
                    .err()
                    .expect("tablet 4 must lack a receipt")
                    .message,
                "secondary did not confirm a contiguous dual-disk prefix"
            );
            assert!(matches!(&outcome[2], Ok(PrimaryReply::Accepted(t)) if t.len() == 1));
            assert_eq!(watermarks(&primary), (TabletSeq(1), TabletSeq(1)));
            let rejected: Vec<_> = events
                .iter()
                .filter(|e| e["message"] == "primary rejected")
                .collect();
            assert_eq!(rejected.len(), 2);
            for (event, job, tablet, phase, branch) in [
                (rejected[0], 1, 7, "Verify", "LeaseRevoked"),
                (rejected[1], 4, 4, "Replication", "ReceiptNegative"),
            ] {
                assert_eq!(event["job"], sub(job, job).trace_tag());
                assert_eq!(event["tablet"], tablet);
                assert_eq!(event["phase"], phase);
                assert_eq!(event["branch"], branch);
                assert_eq!(event["entered_append"], true);
                assert_eq!(event["verified_tablets"], 1);
                assert_eq!(event["status"], 503);
            }
        })
        .await
        .unwrap();
        server.abort();
    }

    #[tokio::test]
    async fn primary_rejection_distinguishes_receipt_and_commit_failures_in_one_group() {
        use RejectBranch::{CommitHealth, CommitSnapshot, ReceiptCount};

        for fault in [ReceiptCount, CommitSnapshot, CommitHealth] {
            let root = tempfile::tempdir().unwrap();
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = listener.local_addr().unwrap();
            let rpc = PeerRpc::for_test(
                1,
                Arc::new(BTreeMap::from([(1, addr), (2, addr), (3, addr)])),
            );
            let specs = build_uniform_shared_specs(3, 1).unwrap();
            let control = Arc::new(
                LocalControlPlane::new(
                    &[NodeId(1), NodeId(2), NodeId(3)],
                    &specs,
                    &[],
                    LeaseTimingConfig::default(),
                )
                .unwrap(),
            );
            let clock = Arc::new(SystemMonoClock::new());
            let open = |id: u64| {
                open_node(
                    &root.path().join(id.to_string()),
                    rpc.with_id(id),
                    control.clone(),
                    clock.clone(),
                    &specs,
                    false,
                )
            };
            let primary = open(1);
            let secondary = open(2);
            let server = tokio::spawn(rpc.with_id(2).serve(listener, {
                let primary = primary.clone();
                move |peer, method, body| {
                    let primary = primary.clone();
                    let secondary = secondary.clone();
                    let control = control.clone();
                    async move {
                        tokio::task::spawn_blocking(move || {
                            let data = secondary.receive_product_rpc(peer, method, &body)?;
                            if method != peer_rpc::REPLICATE {
                                return Ok(data);
                            }
                            // All three faults occur after the same secondary sync.
                            assert_eq!(watermarks(&secondary), (TabletSeq(1), TabletSeq(1)));
                            match fault {
                                ReceiptCount => {
                                    let empty = Vec::<DurableReplica>::new();
                                    return Ok(peer_rpc::reply(Ok(empty)).unwrap());
                                }
                                CommitSnapshot => control
                                    .state
                                    .write()
                                    .groups
                                    .get_mut(&ScopeGroupId::SHARED)
                                    .unwrap()
                                    .clear(),
                                CommitHealth => primary
                                    .product_node()
                                    .unwrap()
                                    .1
                                    .pool
                                    .write()
                                    .poison_on_wal_error(),
                                _ => unreachable!(),
                            }
                            Ok(data)
                        })
                        .await
                        .unwrap()
                    }
                }
            }));
            tokio::task::spawn_blocking(move || {
                let mut stale = sub(2, 2);
                stale.epoch = Epoch(2);
                let (result, events) = write_events(|| {
                    primary.run_primary_group(single_tablet_requests([sub(1, 1), stale]))
                });
                let error = match fault {
                    ReceiptCount => result.unwrap().0.remove(0).err().unwrap(),
                    _ => result.err().unwrap(),
                };
                assert_eq!(error.status_code, 503);
                assert_eq!(error.rejection.as_ref().unwrap().branch, fault);
                assert_eq!(watermarks(&primary), (TabletSeq(1), TabletSeq::ZERO));
                let rejected: Vec<_> = events
                    .iter()
                    .filter(|e| e["message"] == "primary rejected")
                    .collect();
                assert_eq!(rejected.len(), 2);
                let event = rejected[0];
                assert_eq!(event["job"], sub(1, 1).trace_tag());
                assert_eq!(event["entered_append"], true);
                assert_eq!(event["stage"], "None");
                assert_eq!(event["verified_tablets"], 0);
                assert_eq!(event["status"], 503);
                assert_eq!(event["phase"], "Replication");
                assert_eq!(event["branch"], format!("{fault:?}"));
                assert!(!event.to_string().contains(&error.message));
                if fault == ReceiptCount {
                    assert_eq!(event["tablet"], 1);
                    assert_eq!(event["requested_epoch"], 1);
                    assert_eq!(event["installed_epoch"], 1);
                } else {
                    assert_eq!(event["verify_us"], 0);
                    assert!(event.get("tablet").is_none());
                    assert!(event.get("requested_epoch").is_none());
                    assert!(event.get("installed_epoch").is_none());
                }
                let earlier = rejected[1];
                assert_eq!(earlier["job"], sub(2, 2).trace_tag());
                assert_eq!(earlier["entered_append"], false);
                assert_eq!(earlier["status"], 503);
                assert_eq!(earlier["stage"], "Some(Admission)");
                assert_eq!(earlier["phase"], "Admission");
                assert_eq!(earlier["branch"], "Route");
                assert_eq!(earlier["tablet"], 1);
                assert_eq!(earlier["requested_epoch"], 2);
                assert_eq!(earlier["installed_epoch"], 1);
            })
            .await
            .unwrap();
            server.abort();
        }
    }

    #[tokio::test]
    async fn replica_prefix_rejects_short_mismatched_and_negative_receipts() {
        let root = tempfile::tempdir().unwrap();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let rpc = PeerRpc::for_test(
            1,
            Arc::new(BTreeMap::from([(1, addr), (2, addr), (3, addr)])),
        );
        let specs = build_uniform_shared_specs(3, 1).unwrap();
        let clock = Arc::new(SystemMonoClock::new());
        let control = Arc::new(
            LocalControlPlane::new(
                &[NodeId(1), NodeId(2), NodeId(3)],
                &specs,
                &[],
                LeaseTimingConfig::default(),
            )
            .unwrap(),
        );
        let primary = open_node(
            &root.path().join("a"),
            rpc.clone(),
            control.clone(),
            clock.clone(),
            &specs,
            false,
        );
        let secondary = open_node(
            &root.path().join("b"),
            rpc.with_id(2),
            control,
            clock,
            &specs,
            false,
        );
        let server = tokio::spawn(rpc.with_id(2).serve(listener, {
            let secondary = secondary.clone();
            move |peer, method, body| {
                let secondary = secondary.clone();
                async move {
                    tokio::task::spawn_blocking(move || {
                        let data = secondary.receive_product_rpc(peer, method, &body)?;
                        if method != peer_rpc::REPLICATE {
                            return Ok(data);
                        }
                        let mut receipts =
                            peer_rpc::decode_reply::<Vec<DurableReplica>>(&data).unwrap();
                        // Perturb only replies after a real secondary sync.
                        match receipts.as_mut_slice() {
                            [_, middle, _] => {
                                assert_eq!(middle.committed, TabletSeq(2));
                                middle.committed = TabletSeq(1);
                            }
                            [ack] if ack.committed == TabletSeq(4) => ack.epoch = Epoch(2),
                            _ => {}
                        }
                        Ok(peer_rpc::reply(Ok(receipts)).unwrap())
                    })
                    .await
                    .unwrap()
                }
            }
        }));
        tokio::task::spawn_blocking(move || {
            let send = |ids: &[u8]| {
                primary
                    .run_primary_group(single_tablet_requests(ids.iter().map(|&id| sub(id, id))))
                    .unwrap()
                    .0
            };
            let refused = |reply: &WriteReply, phase, branch| {
                let err = reply.as_ref().err().unwrap();
                assert_eq!(err.status_code, 503);
                assert_eq!(
                    err.message,
                    "secondary did not confirm a contiguous dual-disk prefix"
                );
                let failure = err.rejection.as_ref().unwrap();
                assert_eq!((failure.phase, failure.branch), (phase, branch));
                assert_eq!(
                    failure.location,
                    Some((TabletId(1), Epoch(1), Some(Epoch(1))))
                );
            };
            let (_, events) = replica_warnings(|| {
                let replies = send(&[1, 2, 3]);
                assert!(matches!(&replies[0], Ok(PrimaryReply::Accepted(_))));
                refused(
                    &replies[1],
                    RejectPhase::Replication,
                    RejectBranch::ReceiptWatermark,
                );
                refused(
                    &replies[2],
                    RejectPhase::Replication,
                    RejectBranch::ReceiptWatermark,
                );
                assert_eq!(watermarks(&primary), (TabletSeq(3), TabletSeq(1)));
                assert_eq!(watermarks(&secondary), (TabletSeq(3), TabletSeq(3)));
                // A normal retry recovers both outstanding records in sequence.
                assert!(matches!(&send(&[3])[0], Ok(PrimaryReply::Accepted(_))));
                assert_eq!(watermarks(&primary), (TabletSeq(3), TabletSeq(3)));
                refused(
                    &send(&[4])[0],
                    RejectPhase::Replication,
                    RejectBranch::ReceiptMismatch,
                );
                assert_eq!(watermarks(&primary), (TabletSeq(4), TabletSeq(3)));
                // The next recovery attempt gets an actual negative receipt.
                secondary
                    .product_node()
                    .unwrap()
                    .1
                    .pool
                    .write()
                    .fence_tablet(TabletId(1), Epoch(2))
                    .unwrap();
                refused(
                    &send(&[4])[0],
                    RejectPhase::Prefix,
                    RejectBranch::ReceiptNegative,
                );
                assert_eq!(watermarks(&primary), (TabletSeq(4), TabletSeq(3)));
            });
            assert_eq!(events.len(), 3, "{events:?}");
            assert_eq!(events[0]["reason"], "Watermark");
            assert_eq!(events[0]["index"], 1);
            assert_eq!(events[0]["seq"], 2);
            assert_eq!(events[0]["durable"], 2);
            assert_eq!(events[0]["committed"], 1);
            assert_eq!(events[1]["reason"], "Mismatch");
            assert_eq!(events[1]["ack_epoch"], 2);
            assert_eq!(events[2]["reason"], "Negative");
            assert_eq!(events[2]["durable"], 0);
            assert_eq!(events[2]["committed"], 0);
        })
        .await
        .unwrap();
        server.abort();
    }

    #[tokio::test]
    async fn prefix_repair_needs_a_current_grant_and_receipt_even_after_reopen() {
        use crate::control_plane::repair::{Assignment, TabletAssignment};
        let root = tempfile::tempdir().unwrap();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let rpc = PeerRpc::for_test(
            1,
            Arc::new(BTreeMap::from([(1, addr), (2, addr), (3, addr)])),
        );
        let specs = build_uniform_shared_specs(3, 1).unwrap();
        let control = Arc::new(
            LocalControlPlane::new(
                &[NodeId(1), NodeId(2), NodeId(3)],
                &specs,
                &[],
                LeaseTimingConfig::default(),
            )
            .unwrap(),
        );
        let clock = Arc::new(SystemMonoClock::new());
        let open = |id, enrolled| {
            open_node(
                &root.path().join(format!("{id}")),
                rpc.with_id(id),
                control.clone(),
                clock.clone(),
                &specs,
                enrolled,
            )
        };
        let primary = open(1, false);
        let secondary = open(2, false);
        let a = TabletAssignment {
            group: ScopeGroupId::SHARED,
            tablet: TabletId(1),
            slot_start: 0,
            slot_end_inclusive: specs[0].slot_range.end_inclusive,
            epoch: Epoch(1),
            assignment: Assignment::Primary,
            primary: NodeId(1),
            secondary: Some(NodeId(2)),
            required: TabletSeq(1),
            verified: false,
            backfill: true,
            sources: vec![],
            pair_covered: false,
            handoff: false,
            expansion_copy: false,
        };
        let server = tokio::spawn(rpc.with_id(2).serve(listener, {
            let secondary = secondary.clone();
            let primary = Arc::downgrade(&primary);
            let calls = Arc::new(AtomicUsize::new(0));
            move |peer, method, body| {
                let secondary = secondary.clone();
                let primary = primary.clone();
                let calls = calls.clone();
                async move {
                    tokio::task::spawn_blocking(move || {
                        let data = secondary.receive_product_rpc(peer, method, &body)?;
                        assert_eq!(method, peer_rpc::REPLICATE);
                        assert_eq!(watermarks(&secondary), (TabletSeq(1), TabletSeq(1)));
                        match calls.fetch_add(1, Ordering::Relaxed) {
                            0 => return Err("reply lost after secondary sync".into()),
                            1 => {
                                let primary = primary.upgrade().unwrap();
                                let (_, node) = primary.product_node().unwrap();
                                node.leases
                                    .write()
                                    .get_mut(&TabletId(1))
                                    .unwrap()
                                    .revoke(Epoch(1));
                            }
                            _ => {}
                        }
                        Ok(data)
                    })
                    .await
                    .unwrap()
                }
            }
        }));
        let retry = a.clone();
        tokio::task::spawn_blocking(move || {
            // Only sequence 1 is required. Sequence 2 must stay pending even
            // if it is present in the same durable group.
            let items = vec![sub(1, 1), sub(2, 2)];
            let tickets = primary.pin_write_tickets(NodeId(1), &items).unwrap();
            let items = items.into_iter().map(PrimaryWriteInput::measure).collect();
            let results = primary
                .append_primary_by_sub(NodeId(1), items, &tickets, &BTreeSet::new(), None, || None)
                .unwrap();
            assert!(results.iter().all(Result::is_ok));
            let mut stale = a.clone();
            stale.epoch = Epoch(2);
            assert!(primary.repair_primary_prefix(&stale).is_err());
            assert!(primary
                .repair_primary_prefix(&TabletAssignment {
                    secondary: Some(NodeId(3)),
                    ..a.clone()
                })
                .is_err());
            assert!(primary
                .repair_primary_prefix(&TabletAssignment {
                    required: TabletSeq(3),
                    ..a.clone()
                })
                .is_err());
            assert_eq!(
                primary
                    .product()
                    .unwrap()
                    .writes
                    .replica_calls
                    .load(Ordering::Relaxed),
                0
            );
            let lost = primary.repair_primary_prefix(&a).unwrap_err();
            assert!(lost.message.contains("reply lost"), "{lost:?}");
            let revoked = primary.repair_primary_prefix(&a).unwrap_err();
            assert!(revoked.message.contains("lease"), "{revoked:?}");
            assert_eq!(watermarks(&primary), (TabletSeq(2), TabletSeq::ZERO));
        })
        .await
        .unwrap();
        let primary = open(1, true);
        tokio::task::spawn_blocking(move || {
            assert_eq!(watermarks(&primary), (TabletSeq(2), TabletSeq::ZERO));
            assert!(primary.repair_primary_prefix(&retry).is_err());
            primary.product_heartbeat();
            assert!(primary.repair_primary_prefix(&retry).unwrap());
            assert!(!primary.repair_primary_prefix(&retry).unwrap());
            let status = primary.product().unwrap().writes.status();
            assert_eq!(status["primary_wal_groups"], 0);
            assert_eq!(status["primary_commit_groups"], 1);
            assert_eq!(status["replica_calls"], 1);
        })
        .await
        .unwrap();
        let reopened = open(1, true);
        assert_eq!(watermarks(&reopened), (TabletSeq(2), TabletSeq(1)));
        assert_eq!(watermarks(&secondary), (TabletSeq(1), TabletSeq(1)));
        let pool = reopened.product_node().unwrap().1.pool.read();
        let tail = pool
            .pending_primary_replication(TabletId(1), Epoch(1))
            .unwrap();
        assert_eq!(tail.len(), 1);
        assert_eq!(tail[0].sub_batch_id, sub(2, 2).sub_batch_id);
        server.abort();
    }

    #[tokio::test]
    async fn product_group_recovers_earlier_frames_when_later_request_retries_first() {
        let temp = tempfile::tempdir().unwrap();
        let listener_a = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let listener_b = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let primary_rpc = PeerRpc::for_test(
            1,
            Arc::new(BTreeMap::from([
                (1, listener_a.local_addr().unwrap()),
                (2, listener_b.local_addr().unwrap()),
                (3, listener_b.local_addr().unwrap()),
            ])),
        );
        let secondary_rpc = primary_rpc.with_id(2);
        let specs = build_uniform_shared_specs(3, 2).unwrap();
        let clock = Arc::new(SystemMonoClock::new());
        let control = Arc::new(
            LocalControlPlane::new(
                &[NodeId(1), NodeId(2), NodeId(3)],
                &specs,
                &[],
                LeaseTimingConfig::default(),
            )
            .unwrap(),
        );
        let dir_a = temp.path().join("a");
        let dir_b = temp.path().join("b");
        let primary = open_node(
            &dir_a,
            primary_rpc.clone(),
            control.clone(),
            clock.clone(),
            &specs,
            false,
        );
        let secondary = open_node(
            &dir_b,
            secondary_rpc.clone(),
            control.clone(),
            clock.clone(),
            &specs,
            false,
        );
        let nack_middle = Arc::new(AtomicBool::new(false));
        let replica_gate = Arc::new(Mutex::new(
            None::<(
                tokio::sync::oneshot::Sender<()>,
                tokio::sync::oneshot::Receiver<()>,
            )>,
        ));
        let server_b = tokio::spawn(secondary_rpc.clone().serve(listener_b, {
            let secondary = secondary.clone();
            let lost = Arc::new(AtomicBool::new(false));
            let nack_middle = nack_middle.clone();
            let replica_gate = replica_gate.clone();
            move |peer, method, body| {
                let secondary = secondary.clone();
                let lost = lost.clone();
                let nack_middle = nack_middle.clone();
                let gate = replica_gate.lock().take();
                async move {
                    if let Some((entered, resume)) = gate {
                        assert_eq!(method, peer_rpc::REPLICATE);
                        entered.send(()).unwrap();
                        resume.await.unwrap();
                    }
                    tokio::task::spawn_blocking(move || {
                        let mut reply = secondary.receive_product_rpc(peer, method, &body);
                        if method == peer_rpc::REPLICATE && !lost.swap(true, Ordering::Relaxed) {
                            assert!(reply.is_ok());
                            reply = Err("simulated loss after secondary WAL sync".into());
                        } else if method == peer_rpc::REPLICATE
                            && nack_middle.swap(false, Ordering::Relaxed)
                        {
                            let mut receipts = serde_json::from_slice::<
                                Result<Vec<DurableReplica>, String>,
                            >(&reply.unwrap())
                            .unwrap()
                            .unwrap();
                            assert_eq!(receipts.len(), 3);
                            receipts[1].durable = TabletSeq::ZERO;
                            receipts[1].committed = TabletSeq::ZERO;
                            reply = Ok(peer_rpc::reply(Ok(receipts)).unwrap());
                        }
                        reply
                    })
                    .await
                    .unwrap()
                }
            }
        }));

        let outcomes = tokio::task::spawn_blocking({
            let primary = primary.clone();
            move || {
                let cold = named_sub(9, 9, "other");
                primary
                    .run_primary_group(single_tablet_requests([
                        sub(1, 1),
                        sub(2, 2),
                        sub(1, 1),
                        sub(1, 9),
                        cold,
                    ]))
                    .unwrap()
                    .0
            }
        })
        .await
        .unwrap();
        assert!(outcomes[..4].iter().all(Result::is_err));
        assert!(matches!(
            &outcomes[4],
            Ok(PrimaryReply::Quota { leases, .. }) if leases.is_empty()
        ));
        let status = primary.product().unwrap().writes.status();
        assert_eq!(status["multi_job_groups"], 1);
        assert_eq!(status["primary_wal_groups"], 1);
        assert_eq!(status["replica_calls"], 1);
        assert_eq!(status["primary_commit_groups"], 0);
        assert_eq!(watermarks(&primary), (TabletSeq(2), TabletSeq::ZERO));
        assert_eq!(watermarks(&secondary), (TabletSeq(2), TabletSeq(2)));
        drop(primary);

        let primary = open_node(&dir_a, primary_rpc.clone(), control, clock, &specs, true);
        let (tickets, quota) = tokio::task::spawn_blocking({
            let primary = primary.clone();
            move || primary.product_write(NodeId(1), vec![sub(2, 2)]).unwrap()
        })
        .await
        .unwrap();
        assert!(quota.is_none());
        assert_eq!(tickets.len(), 1);
        let committed = (TabletSeq(2), TabletSeq(2));
        assert_eq!(watermarks(&primary), committed);
        assert_eq!(watermarks(&secondary), committed);
        let status = primary.product().unwrap().writes.status();
        assert_eq!(status["primary_wal_groups"], 0);
        assert_eq!(status["replica_calls"], 1);
        assert_eq!(status["primary_commit_groups"], 1);
        assert_eq!(status["multi_job_groups"], 0);

        // An already committed retry is safe to look up even under a smaller
        // transport limit. An equally large fresh request still fails closed.
        let retried = tokio::task::spawn_blocking({
            let primary = primary.clone();
            move || {
                primary
                    .run_primary_group(vec![
                        vec![PrimaryWriteInput::measure_with_limit(sub(1, 1), 1)],
                        vec![PrimaryWriteInput::measure_with_limit(sub(8, 8), 1)],
                    ])
                    .unwrap()
                    .0
            }
        })
        .await
        .unwrap();
        assert!(matches!(&retried[0], Ok(PrimaryReply::Accepted(_))));
        assert!(matches!(&retried[1], Err(err) if err.status_code == 503));
        assert_eq!(watermarks(&primary), committed);
        assert_eq!(watermarks(&secondary), committed);

        let server_a = tokio::spawn(primary_rpc.serve(listener_a, {
            let primary = primary.clone();
            move |_, method, body| {
                let primary = primary.clone();
                async move {
                    assert_eq!(method, peer_rpc::PRIMARY_WRITE);
                    primary.receive_primary_rpc(body).await
                }
            }
        }));
        let tickets = tokio::task::spawn_blocking(move || {
            let legacy = super::wire::to_legacy_primary_writes(&[sub(1, 1)]);
            secondary_rpc
                .call::<_, Vec<TicketLease>>(1, peer_rpc::PRIMARY_WRITE, &legacy)
                .unwrap()
        })
        .await
        .unwrap();
        assert_eq!(tickets.len(), 1);
        assert_eq!(watermarks(&primary), committed);
        assert_eq!(watermarks(&secondary), committed);
        let status = primary.product().unwrap().writes.status();
        assert_eq!(status["primary_wal_groups"], 0);
        assert_eq!(status["replica_calls"], 1);
        assert_eq!(status["primary_commit_groups"], 1);

        let outcomes = tokio::task::spawn_blocking({
            let primary = primary.clone();
            move || {
                let stale = RoutedTabletWrite {
                    epoch: Epoch(2),
                    ..sub(8, 8)
                };
                primary
                    .run_primary_group(single_tablet_requests([
                        sub(3, 3),
                        sub(1, 9),
                        sub(4, 4),
                        sub(4, 4),
                        stale,
                    ]))
                    .unwrap()
                    .0
            }
        })
        .await
        .unwrap();
        assert_eq!(
            outcomes.iter().map(Result::is_ok).collect::<Vec<_>>(),
            [true, false, true, true, false]
        );
        let status = primary.product().unwrap().writes.status();
        assert_eq!(status["primary_wal_groups"], 1);
        assert_eq!(status["replica_calls"], 2);
        assert_eq!(status["primary_commit_groups"], 2);

        nack_middle.store(true, Ordering::Relaxed);
        let outcomes = tokio::task::spawn_blocking({
            let primary = primary.clone();
            move || {
                primary
                    .run_primary_group(single_tablet_requests([sub(5, 5), sub(6, 6), sub(7, 7)]))
                    .unwrap()
                    .0
            }
        })
        .await
        .unwrap();
        assert_eq!(
            outcomes.iter().map(Result::is_ok).collect::<Vec<_>>(),
            [true, false, false]
        );
        assert_eq!(watermarks(&primary), (TabletSeq(7), TabletSeq(5)));
        assert_eq!(watermarks(&secondary), (TabletSeq(7), TabletSeq(7)));
        tokio::task::spawn_blocking({
            let primary = primary.clone();
            move || primary.product_write(NodeId(1), vec![sub(7, 7)]).unwrap()
        })
        .await
        .unwrap();
        let status = primary.product().unwrap().writes.status();
        assert_eq!(status["primary_wal_groups"], 2);
        assert_eq!(status["replica_calls"], 4);
        assert_eq!(status["primary_commit_groups"], 4);

        for runtime in [&primary, &secondary] {
            assert_eq!(watermarks(runtime), (TabletSeq(7), TabletSeq(7)));
            let pool = runtime.product_node().unwrap().1.pool.read();
            let view = pool
                .open_read_view(
                    TabletId(1),
                    ScopeId::DEFAULT,
                    ReadWatermark::new(Epoch(1), TabletSeq(7)),
                )
                .unwrap();
            let defs = view.visible_series();
            assert_eq!(defs.len(), 1);
            assert_eq!(
                defs[0].first_origin,
                OriginSeq::new(Epoch(1), TabletSeq(1), 0)
            );
            let rows = view
                .query_series_samples(defs[0].series_id, TimeRange::inclusive(0, 10).unwrap())
                .unwrap();
            assert_eq!(
                rows.iter().map(|row| row.timestamp_ms).collect::<Vec<_>>(),
                [1, 2, 3, 4, 5, 6, 7]
            );
        }

        let (entered, held) = tokio::sync::oneshot::channel();
        let (resume, wait) = tokio::sync::oneshot::channel();
        *replica_gate.lock() = Some((entered, wait));
        let enqueue = |id, wait: Duration| {
            let (reply, answer) = tokio::sync::oneshot::channel();
            primary
                .product()
                .unwrap()
                .writes
                .enqueue(
                    vec![sub(id, id)],
                    WriteResponder::Peer(reply),
                    Instant::now() + wait,
                )
                .unwrap();
            answer
        };
        let unknown_result = enqueue(8, QUEUE_WAIT);
        tokio::time::timeout(Duration::from_secs(3), held)
            .await
            .unwrap()
            .unwrap();
        assert!(
            tokio::time::timeout(Duration::from_millis(10), unknown_result)
                .await
                .is_err()
        );
        drop(enqueue(9, QUEUE_WAIT));
        let expired = enqueue(10, Duration::from_millis(50));
        let delayed = enqueue(11, QUEUE_WAIT);
        tokio::time::sleep(Duration::from_millis(800)).await;
        resume.send(()).unwrap();
        let expired = tokio::time::timeout(Duration::from_secs(4), expired)
            .await
            .unwrap()
            .unwrap()
            .err()
            .unwrap();
        assert_eq!(expired.message, "primary write expired in the queue");
        let delayed = tokio::time::timeout(Duration::from_secs(4), delayed)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        assert!(
            matches!(delayed, PrimaryReply::Accepted(leases) if leases[0].queued_ns >= 750_000_000)
        );
        let committed = (TabletSeq(9), TabletSeq(9));
        assert_eq!(watermarks(&primary), committed);
        assert_eq!(watermarks(&secondary), committed);
        tokio::task::spawn_blocking({
            let primary = primary.clone();
            let secondary = secondary.clone();
            move || {
                let (mut tickets, quota) =
                    primary.product_write(NodeId(1), vec![sub(8, 8)]).unwrap();
                assert!(quota.is_none());
                let other = RoutedTabletWrite {
                    tablet_id: TabletId(2),
                    primary_node: NodeId(2),
                    secondary_node: Some(NodeId(3)),
                    ..sub(8, 8)
                };
                let sent = Instant::now();
                let pinned = secondary.pin_write_tickets(NodeId(2), &[other]).unwrap();
                tickets.push(
                    secondary
                        .ticket_lease(
                            ScopeGroupId::SHARED,
                            pinned[&(NodeId(2), TabletId(2))],
                            secondary.product().unwrap(),
                        )
                        .at_coordinator(NodeId(2), sent),
                );
                primary.verify_product_tickets(&tickets).unwrap();

                // Model the earlier coordinator budget expiring before the
                // later primary returned, even though both owners still verify.
                let PinnedReadTicket::Product(_, _, deadline) = &mut tickets[0] else {
                    panic!("expected product ticket");
                };
                *deadline = Instant::now();
                let err = primary.verify_product_tickets(&tickets).unwrap_err();
                assert_eq!(err.status_code, 503);
                assert_eq!(err.message, "primary lease expired during distributed read");
            }
        })
        .await
        .unwrap();
        assert_eq!(watermarks(&primary), committed);
        assert_eq!(watermarks(&secondary), committed);
        server_a.abort();
        server_b.abort();
    }

    #[tokio::test]
    async fn replica_pressure_preserves_dual_receipts_existing_series_and_retry_quota() {
        let root = tempfile::tempdir().unwrap();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let rpc = PeerRpc::for_test(
            1,
            Arc::new(BTreeMap::from([(1, addr), (2, addr), (3, addr)])),
        );
        let specs = build_uniform_shared_specs(3, 4).unwrap();
        let clock = Arc::new(SystemMonoClock::new());
        let control = Arc::new(
            LocalControlPlane::new(
                &[NodeId(1), NodeId(2), NodeId(3)],
                &specs,
                &[],
                LeaseTimingConfig::default(),
            )
            .unwrap(),
        );
        let primary = open_node(
            &root.path().join("primary"),
            rpc.clone(),
            control.clone(),
            clock.clone(),
            &specs,
            false,
        );
        let secondary = open_node(
            &root.path().join("secondary"),
            rpc.with_id(2),
            control.clone(),
            clock,
            &specs,
            false,
        );
        let proof_mode = Arc::new(AtomicUsize::new(0));
        let checks = Arc::new(AtomicUsize::new(0));
        let server = tokio::spawn(rpc.with_id(2).serve(listener, {
            let secondary = secondary.clone();
            let proof_mode = proof_mode.clone();
            let checks = checks.clone();
            move |peer, method, body| {
                let secondary = secondary.clone();
                let proof_mode = proof_mode.clone();
                let checks = checks.clone();
                async move {
                    tokio::task::spawn_blocking(move || {
                        if method == peer_rpc::STATUS {
                            return Ok(peer_rpc::reply(Ok(
                                json!({"storage":secondary.product_storage_status()}),
                            ))
                            .unwrap());
                        }
                        if method == peer_rpc::KNOWN_SERIES {
                            checks.fetch_add(1, Ordering::Relaxed);
                            match proof_mode.load(Ordering::Relaxed) {
                                1 => return Ok(peer_rpc::reply(Ok(vec![false])).unwrap()),
                                2 => return Ok(peer_rpc::reply(Ok(vec![true, true])).unwrap()),
                                3 => {
                                    return Ok(peer_rpc::reply::<Vec<bool>>(Err(
                                        "unavailable".into()
                                    ))
                                    .unwrap())
                                }
                                _ => {}
                            }
                        }
                        let data = secondary.receive_product_rpc(peer, method, &body)?;
                        if method != peer_rpc::REPLICATE {
                            return Ok(data);
                        }
                        // Inject only the pressure signal after a real durable reply.
                        assert!(!String::from_utf8_lossy(&data).contains("identity_paused"));
                        let mut replies =
                            peer_rpc::decode_reply::<Vec<DurableReplica>>(&data).unwrap();
                        for ack in &mut replies {
                            assert_eq!(ack.committed, ack.durable);
                            ack.identity_paused = true;
                        }
                        Ok(peer_rpc::reply(Ok(replies)).unwrap())
                    })
                    .await
                    .unwrap()
                }
            }
        }));
        tokio::task::spawn_blocking(move || {
            let writes = &primary.product().unwrap().writes;
            let send = |batch| primary.product_write(NodeId(1), vec![batch]).unwrap();
            let verify = |seq| {
                let cut = (TabletSeq(seq), TabletSeq(seq));
                assert_eq!(watermarks(&primary), cut);
                assert_eq!(watermarks(&secondary), cut);
            };
            // Neither a rejection nor an uncommitted reservation can consume
            // the single new-series token available in this fixture.
            writes.pressure.mark(NodeId(2));
            let label = |name| CanonicalLabel::new("__name__", name).unwrap();
            let max_local = || {
                let mut pool = primary.product_node().unwrap().1.pool.write();
                let (allocator, _) = pool
                    .primary_allocator_and_directory_mut(TabletId(1))
                    .unwrap();
                allocator.max_local_id(SlotId(0)).unwrap_or(0)
            };
            let (leases, rejection) = send(sub(1, 1));
            assert!(leases.is_empty());
            let error = rejection.unwrap();
            assert_eq!((error.status_code, error.rejected.floats), (429, 1));
            assert!(error.message.contains("identity paging"));
            assert_eq!(max_local(), 0);
            verify(0);
            let probe = writes.pressure.schedule(&rpc).unwrap();
            tokio::runtime::Handle::current().block_on(probe).unwrap();
            assert!(!writes.pressure.paused(NodeId(2)));
            assert!(send(sub(1, 1)).1.is_none());
            verify(1);
            assert!(writes.pressure.paused(NodeId(2)));
            assert!(send(sub(1, 1)).1.is_none());
            verify(1);
            assert!(send(sub(2, 2)).1.is_none());
            verify(2);
            // The whole sub-batch must be refused, including its warm row.
            let mut mixed = sub(3, 3);
            mixed.push_canonical_series(
                SlotId(0),
                &[label("fresh")],
                vec![RoutedSampleItem {
                    timestamp_ms: 3,
                    start_timestamp_ms: 0,
                    value: SampleValue::Float(3.0),
                }],
            );
            let (leases, rejected) = send(mixed);
            let error = rejected.unwrap();
            assert!(leases.is_empty());
            assert_eq!((error.status_code, error.rejected.floats), (429, 2));
            assert_eq!(max_local(), 1);
            verify(2);
            // A previous reservation can have a nonzero origin without
            // ever reaching the WAL. It is not a known durable identity.
            primary
                .product_node()
                .unwrap()
                .1
                .pool
                .write()
                .allocate_series(
                    TabletId(1),
                    ScopeId::DEFAULT,
                    SlotId(0),
                    vec![label("pending")],
                    OriginSeq::new(Epoch(1), TabletSeq(1), 0),
                )
                .unwrap();
            let (_, rejection) = send(named_sub(4, 4, "pending"));
            assert!(rejection.unwrap().message.contains("identity paging"));
            verify(2);
            assert_eq!(checks.load(Ordering::Relaxed), 0);

            // A paused, incomplete secondary is the only case that requires
            // proof. Do not assume a historical ID also lives on that peer.
            let tablet = TabletId(1);
            let group = ScopeGroupId::SHARED;
            let epoch = Epoch(1);
            let cut = TabletSeq(2);
            let coverage = CoverageManifest::new_enrolling_with_backfill(
                group,
                tablet,
                specs[0].slot_range,
                epoch,
                cut,
                None,
                NodeId(1),
            )
            .unwrap();
            control.sync_replica_state(group, tablet, NodeId(2), epoch, cut, coverage);
            let series_id = SeriesId::encode(SlotId(0), 1).unwrap();
            let existing = secondary
                .product_node()
                .unwrap()
                .1
                .pool
                .read()
                .secondary_directory(tablet, epoch)
                .unwrap()
                .known_series_origin(ScopeId::DEFAULT, series_id)
                .unwrap();
            assert_ne!(existing, OriginSeq::ZERO);
            let key = (series_id, existing);
            let request = |sender, scope, epoch, key| {
                let item = json!({
                    "group": group, "tablet": tablet, "epoch": epoch,
                    "scope": scope, "ids": [key],
                });
                let body = serde_json::to_vec(&[item]).unwrap();
                secondary.replica_knows_series(sender, &body).unwrap()
            };
            assert_eq!(request(NodeId(1), ScopeId::DEFAULT, epoch, key), [true]);
            assert_eq!(request(NodeId(3), ScopeId::DEFAULT, epoch, key), [false]);
            assert_eq!(request(NodeId(1), ScopeId(2), epoch, key), [false]);
            assert_eq!(request(NodeId(1), ScopeId::DEFAULT, Epoch(2), key), [false]);
            assert_eq!(
                request(
                    NodeId(1),
                    ScopeId::DEFAULT,
                    epoch,
                    (SeriesId::encode(SlotId(0), 2).unwrap(), existing)
                ),
                [false]
            );
            assert_eq!(
                request(
                    NodeId(1),
                    ScopeId::DEFAULT,
                    epoch,
                    (series_id, OriginSeq::ZERO)
                ),
                [false]
            );
            for mode in 1..=3 {
                proof_mode.store(mode, Ordering::Relaxed);
                let (leases, rejection) = send(sub(5, 5));
                assert!(leases.is_empty());
                let error = rejection.unwrap();
                assert_eq!((error.status_code, error.rejected.floats), (429, 1));
                assert_eq!(checks.load(Ordering::Relaxed), mode);
                verify(2);
            }
            assert!(send(sub(1, 1)).1.is_none());
            verify(2);
            assert_eq!(checks.load(Ordering::Relaxed), 3);
            proof_mode.store(0, Ordering::Relaxed);
            assert!(send(sub(5, 5)).1.is_none());
            verify(3);
            membership::check_proof_frames(
                primary.product_node().unwrap().1,
                |id| sub(id, id),
                || named_sub(6, 6, "unknown"),
            );
            verify(3);
        })
        .await
        .unwrap();
        server.abort();
    }

    #[tokio::test]
    async fn warm_writes_omit_known_defs_for_caught_up_secondary_and_batch_verify_by_node() {
        use std::sync::atomic::AtomicUsize;

        let temp = tempfile::tempdir().unwrap();
        let listener_a = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let listener_b = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let primary_rpc = PeerRpc::for_test(
            1,
            Arc::new(BTreeMap::from([
                (1, listener_a.local_addr().unwrap()),
                (2, listener_b.local_addr().unwrap()),
                (3, listener_b.local_addr().unwrap()),
            ])),
        );
        let secondary_rpc = primary_rpc.with_id(2);
        let specs = build_uniform_shared_specs(3, 4).unwrap();
        let clock = Arc::new(SystemMonoClock::new());
        let control = Arc::new(
            LocalControlPlane::new(
                &[NodeId(1), NodeId(2), NodeId(3)],
                &specs,
                &[],
                LeaseTimingConfig::default(),
            )
            .unwrap(),
        );
        let primary = open_node(
            &temp.path().join("a"),
            primary_rpc.clone(),
            control.clone(),
            clock.clone(),
            &specs,
            false,
        );
        let secondary = open_node(
            &temp.path().join("b"),
            secondary_rpc.clone(),
            control.clone(),
            clock.clone(),
            &specs,
            false,
        );

        let replicate_def_counts = Arc::new(Mutex::new(Vec::<(bool, usize)>::new()));
        let verify_batch_calls = Arc::new(AtomicUsize::new(0));
        let server_b = tokio::spawn(secondary_rpc.clone().serve(listener_b, {
            let secondary = secondary.clone();
            let replicate_def_counts = replicate_def_counts.clone();
            let verify_batch_calls = verify_batch_calls.clone();
            move |peer, method, body| {
                let secondary = secondary.clone();
                let replicate_def_counts = replicate_def_counts.clone();
                let verify_batch_calls = verify_batch_calls.clone();
                async move {
                    if method == peer_rpc::REPLICATE {
                        let is_bin = wire::is_binary_replicate(&body);
                        let frames = wire::decode_replicate_writes(&body).unwrap();
                        let total_defs: usize = frames.iter().map(|f| f.definitions.len()).sum();
                        replicate_def_counts.lock().push((is_bin, total_defs));
                    } else if method == peer_rpc::VERIFY_BATCH {
                        verify_batch_calls.fetch_add(1, Ordering::Relaxed);
                    }
                    tokio::task::spawn_blocking(move || {
                        secondary.receive_product_rpc(peer, method, &body)
                    })
                    .await
                    .unwrap()
                }
            }
        }));

        // Cold write allocates the series: must send 1 definition in binary HWRP format.
        tokio::task::spawn_blocking({
            let primary = primary.clone();
            move || primary.product_write(NodeId(1), vec![sub(1, 1)]).unwrap()
        })
        .await
        .unwrap();

        // A warm frame with just the row fits in 116 bytes, but replay must
        // carry its definition too. Use small limits to exercise both guards
        // without allocating a production-sized frame or writing a WAL tail.
        tokio::task::spawn_blocking({
            let primary = primary.clone();
            move || {
                let write = |id, limit| {
                    let input = PrimaryWriteInput::measure_with_limit(sub(id, id), limit);
                    primary
                        .run_primary_group(vec![vec![input]])
                        .unwrap()
                        .0
                        .pop()
                        .unwrap()
                };
                for limit in [1, 116] {
                    let error = write(2, limit).err().unwrap();
                    assert_eq!(error.status_code, 503);
                    assert!(error.message.contains("single secondary frame"));
                    assert_eq!(watermarks(&primary), (TabletSeq(1), TabletSeq(1)));
                    // An exact durable retry adds no new sequence or frame.
                    assert!(matches!(write(1, limit), Ok(PrimaryReply::Accepted(_))));
                }
            }
        })
        .await
        .unwrap();
        assert_eq!(*replicate_def_counts.lock(), vec![(true, 1)]);

        // A fitting warm write must still omit known_defs after full preflight.
        tokio::task::spawn_blocking({
            let primary = primary.clone();
            move || {
                let input = PrimaryWriteInput::measure_with_limit(sub(2, 2), 256);
                assert_eq!(input.replica_frame, ReplicaFrameSize::Measure(256));
                let replies = primary.run_primary_group(vec![vec![input]]).unwrap().0;
                assert!(matches!(
                    replies.as_slice(),
                    [Ok(PrimaryReply::Accepted(_))]
                ));
            }
        })
        .await
        .unwrap();

        // Simulate a backfilling secondary (coverage not fully caught up): must include known_defs.
        let backfill_cov = CoverageManifest::new_enrolling_with_backfill(
            ScopeGroupId::SHARED,
            TabletId(1),
            specs[0].slot_range,
            Epoch(1),
            TabletSeq(2),
            None,
            NodeId(1),
        )
        .unwrap();
        control.sync_replica_state(
            ScopeGroupId::SHARED,
            TabletId(1),
            NodeId(2),
            Epoch(1),
            TabletSeq(2),
            backfill_cov,
        );
        tokio::task::spawn_blocking({
            let primary = primary.clone();
            move || primary.product_write(NodeId(1), vec![sub(3, 3)]).unwrap()
        })
        .await
        .unwrap();

        assert_eq!(
            *replicate_def_counts.lock(),
            vec![(true, 1), (true, 0), (true, 1)]
        );

        // Secondary persisted and exposes all 3 samples accurately.
        {
            let pool = secondary.product_node().unwrap().1.pool.read();
            let view = pool
                .open_read_view(
                    TabletId(1),
                    ScopeId::DEFAULT,
                    ReadWatermark::new(Epoch(1), TabletSeq(3)),
                )
                .unwrap();
            let defs = view.visible_series();
            assert_eq!(defs.len(), 1);
            let rows = view
                .query_series_samples(defs[0].series_id, TimeRange::inclusive(0, 10).unwrap())
                .unwrap();
            assert_eq!(
                rows.iter().map(|r| r.timestamp_ms).collect::<Vec<_>>(),
                [1, 2, 3]
            );
        }

        // Two tickets targeting NodeId(2) must coalesce into a single VERIFY_BATCH RPC.
        let secondary_tablets: Vec<_> = specs
            .iter()
            .filter(|s| s.primary == NodeId(2))
            .map(|s| RoutedTabletWrite {
                tablet_id: s.tablet_id,
                primary_node: NodeId(2),
                secondary_node: s.secondary,
                ..sub(9, 9)
            })
            .collect();
        assert!(!secondary_tablets.is_empty());
        tokio::task::spawn_blocking({
            let primary = primary.clone();
            let secondary = secondary.clone();
            move || {
                let sent = Instant::now();
                let pinned = secondary
                    .pin_write_tickets(NodeId(2), &secondary_tablets)
                    .unwrap();
                let mut tickets: Vec<PinnedReadTicket> = pinned
                    .values()
                    .map(|ticket| {
                        secondary
                            .ticket_lease(
                                ScopeGroupId::SHARED,
                                *ticket,
                                secondary.product().unwrap(),
                            )
                            .at_coordinator(NodeId(2), sent)
                    })
                    .collect();
                // Duplicate ticket so at least 2 tickets target NodeId(2).
                let extra = secondary
                    .ticket_lease(
                        ScopeGroupId::SHARED,
                        *pinned.values().next().unwrap(),
                        secondary.product().unwrap(),
                    )
                    .at_coordinator(NodeId(2), sent);
                tickets.push(extra);
                assert!(tickets.len() >= 2);
                primary.verify_product_tickets(&tickets).unwrap();
            }
        })
        .await
        .unwrap();
        assert_eq!(verify_batch_calls.load(Ordering::Relaxed), 1);

        // The one new-series token was consumed by the cold write. The duplicate
        // and old sample have empty changes, the rejected sub has no WAL result,
        // and the last receipt must still activate the existing identity.
        let product = primary.product().unwrap();
        assert_eq!(product.cardinality.read().active_series_total(), 0);
        let outcomes = tokio::task::spawn_blocking({
            let primary = primary.clone();
            move || {
                let mut returning = sub(6, 6);
                returning.series[0].samples = RoutedSamples::One(RoutedSampleItem {
                    timestamp_ms: SystemTime::now()
                        .duration_since(UNIX_EPOCH)
                        .unwrap()
                        .as_millis() as i64,
                    start_timestamp_ms: 0,
                    value: SampleValue::Float(6.0),
                });
                primary
                    .run_primary_group(single_tablet_requests([
                        sub(3, 3),
                        sub(4, 4),
                        named_sub(5, 5, "other"),
                        returning,
                    ]))
                    .unwrap()
                    .0
            }
        })
        .await
        .unwrap();
        assert!(matches!(
            outcomes.as_slice(),
            [
                Ok(PrimaryReply::Accepted(_)),
                Ok(PrimaryReply::Accepted(_)),
                Ok(PrimaryReply::Quota { rejected, leases, .. }),
                Ok(PrimaryReply::Accepted(_)),
            ] if leases.is_empty() && (rejected.floats, rejected.histograms) == (1, 0)
        ));
        assert_eq!(product.cardinality.read().active_series_total(), 1);
        assert_eq!(watermarks(&primary), (TabletSeq(5), TabletSeq(5)));
        assert_eq!(watermarks(&secondary), (TabletSeq(5), TabletSeq(5)));

        // Tablets 1 and 4 share a primary. Only the existing series on 1 can
        // commit. A remote coordinator must still verify it before reporting 429.
        let mixed_checks = Arc::new(AtomicUsize::new(0));
        let server_a = tokio::spawn(primary_rpc.serve(listener_a, {
            let primary = primary.clone();
            let mixed_checks = mixed_checks.clone();
            move |_peer, method, body| {
                let primary = primary.clone();
                let mixed_checks = mixed_checks.clone();
                async move {
                    if method == peer_rpc::PRIMARY_WRITE {
                        let response = primary.receive_primary_rpc(body).await?;
                        let envelope: serde_json::Value =
                            serde_json::from_slice(&response).unwrap();
                        let reply = &envelope["Ok"];
                        assert!(reply["partial_quota"].is_string());
                        assert!(reply.get("quota").is_none());
                        assert_eq!(reply["leases"].as_array().unwrap().len(), 1);
                        return Ok(response);
                    }
                    assert_eq!(method, peer_rpc::VERIFY_BATCH);
                    let batch: Vec<ProductReadTicket> = serde_json::from_slice(&body).unwrap();
                    assert_eq!(batch.len(), 1);
                    assert_eq!(batch[0].ticket.tablet_id, TabletId(1));
                    mixed_checks.fetch_add(1, Ordering::Relaxed);
                    Err("simulated mixed write lease loss".into())
                }
            }
        }));
        tokio::task::spawn_blocking(move || {
            let mixed = || {
                let mut cold = named_sub(8, 8, "other");
                cold.tablet_id = specs[3].tablet_id;
                cold.series[0].slot = SlotId(specs[3].slot_range.start);
                vec![sub(7, 7), cold]
            };
            let (tickets, quota) = primary.product_write(NodeId(1), mixed()).unwrap();
            assert_eq!(quota.unwrap().status_code, 429);
            assert_eq!(tickets.len(), 1);
            primary.verify_tickets_before_return(&tickets).unwrap();
            let dispatch = |runtime: &ClusterRuntime, with_exemplar: bool| {
                let auth = AuthorizedWriteContext {
                    principal_id: None,
                    scope_id: ScopeId::DEFAULT,
                    route_key: None,
                    tenant_namespace: None,
                    passthrough_scope_org_id: None,
                    is_platform_admin: false,
                };
                let mut batches = mixed();
                let mut exemplars = 0;
                if with_exemplar {
                    // The exemplar belongs to the accepted series on shared tablet 1.
                    batches[0].sub_batch_id = SubBatchId(70);
                    batches[0].payload_sha256 = [70; 32];
                    batches[0].exemplars.push(RoutedExemplar {
                        series_idx: 0,
                        timestamp_ms: 7,
                        value: 1.0,
                        labels: vec![CanonicalLabel::new("trace_id", "t7").unwrap()],
                    });
                    exemplars = 1;
                }
                let plan = DecodedWritePlan {
                    floats: 2,
                    histograms: 0,
                    exemplars,
                    invalid_exemplars: 0,
                    limited_exemplars: 0,
                    tablet_batches: batches,
                };
                runtime
                    .dispatch_authorized_write(&auth, plan, &MetadataUpdates::default())
                    .unwrap_err()
            };
            let local = dispatch(&primary, true);
            assert_eq!((local.status_code, local.written.floats), (429, 1));
            assert_eq!(local.written.exemplars, 1);
            assert_eq!(primary.metrics_snapshot().samples_ingested, 1);
            let remote = dispatch(&secondary, false);
            assert_eq!((remote.status_code, remote.written.floats), (503, 0));
            assert!(remote.message.contains("simulated mixed write lease loss"));
            assert_eq!(mixed_checks.load(Ordering::Relaxed), 1);
            let retry = dispatch(&secondary, true);
            assert_eq!(retry.status_code, 503);
            assert!(retry.message.contains("simulated mixed write lease loss"));
            assert_eq!(mixed_checks.load(Ordering::Relaxed), 2);
            assert_eq!(retry.written, WriteSummary::default());
            assert_eq!(secondary.metrics_snapshot().samples_ingested, 0);
            for (runtime, accepted) in [(&primary, 1), (&secondary, 0)] {
                let mut metrics = String::new();
                runtime.append_exemplar_metrics(&mut metrics);
                let expected = format!("hourwing_exemplars_accepted_total {accepted}");
                assert!(metrics.lines().any(|line| line == expected));
            }
        })
        .await
        .unwrap();
        server_a.abort();
        server_b.abort();
    }

    #[tokio::test]
    async fn receive_read_waits_for_in_flight_primary_commit_and_fails_closed_when_not_durable() {
        let temp = tempfile::tempdir().unwrap();
        let listener_a = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let listener_b = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let primary_rpc = PeerRpc::for_test(
            1,
            Arc::new(BTreeMap::from([
                (1, listener_a.local_addr().unwrap()),
                (2, listener_b.local_addr().unwrap()),
                (3, listener_b.local_addr().unwrap()),
            ])),
        );
        let specs = build_uniform_shared_specs(3, 2).unwrap();
        let clock = Arc::new(SystemMonoClock::new());
        let control = Arc::new(
            LocalControlPlane::new(
                &[NodeId(1), NodeId(2), NodeId(3)],
                &specs,
                &[],
                LeaseTimingConfig::default(),
            )
            .unwrap(),
        );
        let primary = open_node(
            &temp.path().join("a"),
            primary_rpc,
            control.clone(),
            clock,
            &specs,
            false,
        );

        // Append seq 1 on Primary WAL ONLY (durable_seq = 1, committed_seq = 0), simulating
        // the exact window where Secondary already committed + heartbeated seq 1 while Primary's
        // unlocked commit fsync is still in flight.
        tokio::task::spawn_blocking({
            let primary = primary.clone();
            move || {
                let items = vec![sub(1, 1)];
                let tickets = primary.pin_write_tickets(NodeId(1), &items).unwrap();
                let items = items.into_iter().map(PrimaryWriteInput::measure).collect();
                let res = primary
                    .append_primary_by_sub(
                        NodeId(1),
                        items,
                        &tickets,
                        &BTreeSet::new(),
                        None,
                        || None,
                    )
                    .unwrap();
                assert!(res[0].is_ok());
            }
        })
        .await
        .unwrap();
        assert_eq!(watermarks(&primary), (TabletSeq(1), TabletSeq::ZERO));

        // Control plane learns Secondary committed seq 1 via heartbeat before Primary's commit finishes.
        let mut sec_cov = CoverageManifest::new_full(
            ScopeGroupId::SHARED,
            TabletId(1),
            specs[0].slot_range,
            Epoch(1),
        );
        sec_cov.committed_seq = TabletSeq(1);
        control.sync_replica_state(
            ScopeGroupId::SHARED,
            TabletId(1),
            NodeId(2),
            Epoch(1),
            TabletSeq(1),
            sec_cov,
        );

        let read_req = ReadRequest {
            group: ScopeGroupId::SHARED,
            tablet: TabletId(1),
            minimum: ReadWatermark::new(Epoch(1), TabletSeq::ZERO),
            scopes: vec![ScopeId::DEFAULT],
            range: TimeRange::inclusive(0, 10).unwrap(),
            selection: ReadSelection::default(),
            binary_reply: false,
        };

        // A pending commit may outlive a single 250 ms wait during a handoff.
        // Only a live worker holding this tablet can justify another wait.
        let queue = primary
            .product()
            .unwrap()
            .writes
            .queue
            .get()
            .unwrap()
            .clone();
        assert!(queue.state.lock().active_tablets.insert(TabletId(1)));
        let active = ActiveTabletsGuard {
            queue,
            tablets: BTreeSet::from([TabletId(1)]),
        };
        let rate_reader = tokio::task::spawn_blocking({
            let primary = primary.clone();
            move || partial_rate::read_test_counter(&primary, Epoch(1), 2_000_000_000)
        });
        tokio::time::sleep(Duration::from_millis(320)).await;
        assert!(
            !rate_reader.is_finished(),
            "a slow commit must neither return stale data nor abort an active range read"
        );
        // Start receive_read on a blocking thread; publish Primary's commit 25ms later.
        let reader = tokio::task::spawn_blocking({
            let primary = primary.clone();
            let req = ReadRequest {
                group: read_req.group,
                tablet: read_req.tablet,
                minimum: read_req.minimum,
                scopes: read_req.scopes.clone(),
                range: read_req.range,
                selection: read_req.selection.clone(),
                binary_reply: false,
            };
            move || primary.receive_read(req)
        });
        tokio::time::sleep(Duration::from_millis(25)).await;
        {
            let (_, node) = primary.product_node().unwrap();
            {
                let mut pool = node.pool.write();
                pool.advance_committed_seq(TabletId(1), Epoch(1), TabletSeq(1))
                    .unwrap();
            }
            node.commit_notify.notify();
        }
        let reply = reader.await.unwrap().unwrap();
        rate_reader.await.unwrap().unwrap();
        drop(active);
        assert_eq!(reply.views.len(), 1);
        assert_eq!(reply.views[0].series.len(), 1);
        assert_eq!(reply.views[0].series[0].rows[0].timestamp_ms, 1);

        // Both inspection requests use the same leased coverage as sample reads.
        let inspect = |selection| ReadRequest {
            group: ScopeGroupId::SHARED,
            tablet: TabletId(1),
            minimum: ReadWatermark::new(Epoch(1), TabletSeq(1)),
            scopes: vec![ScopeId::DEFAULT],
            range: TimeRange::inclusive(0, 10).unwrap(),
            selection,
            binary_reply: true,
        };
        tokio::task::spawn_blocking({
            let primary = primary.clone();
            move || {
                for (selection, chunks) in [
                    (ReadSelection::Definitions, 0),
                    (ReadSelection::TimeBounds, 1),
                ] {
                    let reply = primary.receive_read(inspect(selection.clone())).unwrap();
                    let view = &reply.views[0];
                    assert_eq!(view.series.len(), 1);
                    assert!(view.series[0].rows.is_empty());
                    assert_eq!(view.stats.unwrap().chunk_count, chunks);
                    let (_, node) = primary.product_node().unwrap();
                    let lease = node.leases.write().remove(&TabletId(1)).unwrap();
                    assert_eq!(
                        primary
                            .receive_read(inspect(selection))
                            .err()
                            .unwrap()
                            .status_code,
                        503
                    );
                    assert!(primary.receive_verify(&reply.lease.ticket).is_err());
                    node.leases.write().insert(TabletId(1), lease);
                }
            }
        })
        .await
        .unwrap();

        // Now advance Secondary to seq 2 while Primary only has durable_seq = 1 (disk lag/rollback).
        // receive_read MUST NOT wait — it must fail closed immediately with 503.
        let mut sec_cov2 = CoverageManifest::new_full(
            ScopeGroupId::SHARED,
            TabletId(1),
            specs[0].slot_range,
            Epoch(1),
        );
        sec_cov2.committed_seq = TabletSeq(2);
        control.sync_replica_state(
            ScopeGroupId::SHARED,
            TabletId(1),
            NodeId(2),
            Epoch(1),
            TabletSeq(2),
            sec_cov2,
        );
        let started = Instant::now();
        let err = tokio::task::spawn_blocking({
            let primary = primary.clone();
            move || {
                for epoch in [Epoch(1), Epoch(2)] {
                    let refused = partial_rate::read_test_counter(&primary, epoch, 2_000_000_000)
                        .unwrap_err();
                    assert_eq!(refused.status_code, 503);
                }
                for selection in [ReadSelection::Definitions, ReadSelection::TimeBounds] {
                    let err = primary.receive_read(inspect(selection)).err().unwrap();
                    assert_eq!(err.message, "read committed coverage unavailable");
                }
                primary.receive_read(read_req)
            }
        })
        .await
        .unwrap()
        .err()
        .unwrap();
        assert_eq!(err.status_code, 503);
        assert_eq!(err.message, "read committed coverage unavailable");
        assert!(
            started.elapsed() < Duration::from_millis(100),
            "stale primary (durable < required) must fail closed without waiting"
        );

        // Capture outside the latency assertion. The caller still sees only
        // the public refusal, even with per-tablet diagnostics enabled.
        let request = serde_json::to_vec(&inspect(ReadSelection::Definitions)).unwrap();
        let (reply, events) = capture_events(tracing::level_filters::LevelFilter::DEBUG, || {
            primary.receive_product_rpc(0, peer_rpc::READ, &request)
        });
        assert_eq!(reply.unwrap_err(), "read committed coverage unavailable");
        let event = events
            .iter()
            .find(|e| e["message"] == "committed read coverage rejected")
            .unwrap();
        assert_eq!(event["gateway"], 0);
        assert_eq!(event["node"], 1);
        assert_eq!(event["tablet"], 1);
        assert_eq!(event["requested_epoch"], 1);
        assert_eq!(event["installed_epoch"], 1);
        assert_eq!(event["minimum"], 1);
        assert_eq!(event["required"], 2);
        assert_eq!(event["durable"], 1);
        assert_eq!(event["committed"], 1);
        assert_eq!(event["reason"], "not_durable");
        assert_eq!(event["coverage"], "not_checked");
        assert_eq!(event["waited"], false);
    }

    #[test]
    fn quiet_scope_preempts_dominant_writer_and_dominant_coalesces_before_locking_tablets() {
        let queue = Arc::new(WriteQueue::new(QUEUE_BYTES));
        let writes = PrimaryWrites::default();
        assert!(writes.queue.set(Arc::clone(&queue)).is_ok());

        let quiet_scope = ScopeId(10);
        let noisy_scope = ScopeId(20);
        {
            let now = Instant::now();
            let mut state = queue.state.lock();
            state.record_claimed(now, quiet_scope, 50);
            state.record_claimed(now, quiet_scope, 50);
            state.record_claimed(now, noisy_scope, 5_000);
            assert!(state.is_dominant_scope(noisy_scope, now));
            assert!(!state.is_dominant_scope(quiet_scope, now));
        }

        // Enqueue a dominant-scope write first; a worker trying to claim it
        // should coalesce briefly WITHOUT locking `active_tablets`, and wake
        // immediately when a quiet-scope write arrives on the same tablet.
        let mut noisy_in = sub(1, 1);
        noisy_in.tablet_id = TabletId(1);
        noisy_in.scope_id = noisy_scope;
        let (tx_n, _rx_n) = tokio::sync::oneshot::channel();
        writes
            .enqueue(
                vec![noisy_in],
                WriteResponder::Peer(tx_n),
                Instant::now() + QUEUE_WAIT,
            )
            .unwrap();

        let q_clone = Arc::clone(&queue);
        let worker = std::thread::spawn(move || {
            let started = Instant::now();
            let (group, guard) = PrimaryWrites::claim_group(&q_clone, || false).unwrap();
            let elapsed = started.elapsed();
            let scopes: Vec<ScopeId> = group.iter().map(|w| w.scope).collect();
            drop(guard);
            (scopes, elapsed)
        });

        // Give the worker time to enter dominant coalescing wait.
        std::thread::sleep(Duration::from_millis(15));
        assert!(
            queue.state.lock().active_tablets.is_empty(),
            "dominant writer should not lock shared tablets during pre-claim coalescing"
        );

        let mut quiet_in = sub(2, 2);
        quiet_in.tablet_id = TabletId(1);
        quiet_in.scope_id = quiet_scope;
        let (tx_q, _rx_q) = tokio::sync::oneshot::channel();
        let wake_at = Instant::now();
        writes
            .enqueue(
                vec![quiet_in],
                WriteResponder::Peer(tx_q),
                Instant::now() + QUEUE_WAIT,
            )
            .unwrap();

        let (scopes, total_elapsed) = worker.join().unwrap();
        assert!(
            wake_at.elapsed() < Duration::from_millis(40),
            "quiet arrival must wake dominant coalescing immediately"
        );
        assert!(
            total_elapsed < DOMINANT_COLLECT_FOR,
            "quiet arrival should preempt remaining dominant wait ({total_elapsed:?})"
        );
        assert_eq!(
            scopes[0], quiet_scope,
            "quiet scope must lead the claimed group"
        );
        assert!(
            scopes.contains(&noisy_scope),
            "waiting noisy request should coalesce with quiet seed"
        );
        assert!(queue.fair_grants.load(Ordering::Relaxed) >= 1);
        assert!(queue.dominant_paced.load(Ordering::Relaxed) >= 1);

        // An idle scope that stopped writing (> WRITE_ACTIVE_COMPETE_TTL ago or
        // decayed to 0 samples) must NEVER make the sole active scope self-pace.
        {
            let mut state = queue.state.lock();
            let now = Instant::now();
            state.scope_stats.clear();
            state.record_claimed(now, quiet_scope, 500);
            state.record_claimed(now, noisy_scope, 500);
            // Simulate noisy_scope going idle and decaying to 0.
            let idle = state.scope_stats.get_mut(&noisy_scope).unwrap();
            idle.window_samples = 0;
            assert!(!state.is_dominant_scope(quiet_scope, now));
        }
    }

    #[test]
    fn prefix_repair_shares_foreground_ownership_and_backup_drain() {
        let writes = Arc::new(PrimaryWrites::default());
        let queue = Arc::new(WriteQueue::new(QUEUE_BYTES));
        assert!(writes.queue.set(queue.clone()).is_ok());
        let tablet = TabletId(1);
        let claim = writes.try_claim_repair(tablet).unwrap();
        assert!(writes.active_on(tablet));
        assert!(writes.try_claim_repair(tablet).is_none());
        let (tx, _rx) = tokio::sync::oneshot::channel();
        writes
            .enqueue(
                vec![sub(1, 1)],
                WriteResponder::Peer(tx),
                Instant::now() + QUEUE_WAIT,
            )
            .unwrap();
        let freeze = std::thread::spawn({
            let writes = writes.clone();
            move || writes.freeze_for_backup("repair", Duration::from_secs(5))
        });
        let deadline = Instant::now() + Duration::from_secs(3);
        while queue
            .state
            .lock()
            .backup_freeze_blocks_writes(Instant::now())
            .is_none()
        {
            assert!(Instant::now() < deadline);
            std::thread::yield_now();
        }
        assert!(!freeze.is_finished());
        drop(claim);
        freeze.join().unwrap().unwrap();
        assert!(writes.try_claim_repair(TabletId(2)).is_none());
        writes.unfreeze_for_backup("repair");
        assert!(writes.try_claim_repair(tablet).is_none());
        let (group, foreground) = PrimaryWrites::claim_group(&queue, || false).unwrap();
        assert_eq!(group.len(), 1);
        assert!(writes.try_claim_repair(tablet).is_none());
        drop(foreground);
        assert!(writes.try_claim_repair(tablet).is_some());
        queue.close();
        assert!(writes.try_claim_repair(tablet).is_none());
    }

    #[test]
    fn backup_freeze_rejects_unstarted_queue_and_same_id_renewal() {
        // R1: an unstarted (empty) PrimaryWrites queue must fail closed instead of returning Ok.
        let unstarted = PrimaryWrites::default();
        assert!(
            unstarted
                .freeze_for_backup("cut-unstarted", Duration::from_secs(1))
                .is_err(),
            "freeze_for_backup must fail when the primary write queue is not initialized"
        );

        // R1/B3: a second freeze with the same cut_id must NOT extend or renew the active lease.
        let queue = Arc::new(WriteQueue::new(QUEUE_BYTES));
        let writes = PrimaryWrites::default();
        assert!(writes.queue.set(Arc::clone(&queue)).is_ok());

        writes
            .freeze_for_backup("cut-same-id", Duration::from_millis(500))
            .expect("initial freeze should succeed");
        assert!(
            writes
                .freeze_for_backup("cut-same-id", Duration::from_secs(5))
                .is_err(),
            "same cut_id must not renew or extend an active backup freeze"
        );
        writes.unfreeze_for_backup("cut-same-id");
    }

    #[test]
    fn backup_freeze_owner_state_machine_enforces_lifecycle_monotonic_generation_and_expiry() {
        let queue = Arc::new(WriteQueue::new(QUEUE_BYTES));
        let writes = PrimaryWrites::default();
        assert!(writes.queue.set(Arc::clone(&queue)).is_ok());

        let t0 = Instant::now();
        let owner1 = BackupFreezeOwner {
            cut_id: "nightly".into(),
            attempt: "att-1".into(),
            nonce: "nonce-1".into(),
        };
        let imposter = BackupFreezeOwner {
            cut_id: "nightly".into(),
            attempt: "att-2".into(),
            nonce: "nonce-2".into(),
        };

        // Reserve -> idempotent replay does not extend deadline; other attempt rejected.
        let r1 = writes
            .reserve_backup_at(&owner1, Duration::from_millis(500), || t0)
            .expect("reserve succeeds");
        assert_eq!(r1.generation, 1);
        assert_eq!(r1.phase, BackupFreezePhase::Reserved);
        let r1_replay = writes
            .reserve_backup_at(&owner1, Duration::from_secs(60), || {
                t0 + Duration::from_millis(100)
            })
            .expect("idempotent reserve replay");
        assert_eq!(r1_replay.generation, 1);
        assert!(
            r1_replay.remaining_ms <= 400,
            "replay must not extend lease: remaining={}",
            r1_replay.remaining_ms
        );
        assert!(
            writes
                .reserve_backup_at(&imposter, Duration::from_secs(1), || {
                    t0 + Duration::from_millis(100)
                })
                .is_err(),
            "concurrent different attempt with same cut_id must be rejected"
        );
        // Reserved state must NOT block writes yet.
        assert!(queue
            .state
            .lock()
            .backup_freeze_blocks_writes(t0 + Duration::from_millis(100))
            .is_none());

        // Freeze -> Captured -> Checked -> Released.
        let f1 = writes
            .freeze_backup_at(&owner1, r1.generation, || t0 + Duration::from_millis(150))
            .expect("freeze succeeds");
        assert_eq!(f1.phase, BackupFreezePhase::Frozen);
        assert!(queue
            .state
            .lock()
            .backup_freeze_blocks_writes(t0 + Duration::from_millis(150))
            .is_some());

        // Imposter cannot unfreeze or capture or check.
        assert!(!writes.release_backup(&imposter, None));
        assert!(!writes.release_backup(&owner1, Some(999)));
        assert!(writes
            .mark_backup_captured_at(&imposter, r1.generation, || t0 + Duration::from_millis(200))
            .is_err());

        let c1 = writes
            .mark_backup_captured_at(&owner1, r1.generation, || t0 + Duration::from_millis(200))
            .expect("capture succeeds");
        assert_eq!(c1.phase, BackupFreezePhase::Captured);

        let k1 = writes
            .check_backup_freeze_at(&owner1, r1.generation, || t0 + Duration::from_millis(250))
            .expect("check succeeds");
        assert_eq!(k1.phase, BackupFreezePhase::Checked);

        assert!(writes.release_backup(&owner1, Some(r1.generation)));
        assert!(!writes.release_backup(&owner1, Some(r1.generation)));
        assert!(queue
            .state
            .lock()
            .backup_freeze_blocks_writes(t0 + Duration::from_millis(260))
            .is_none());

        // Released attempt can NEVER be reopened.
        assert!(writes
            .reserve_backup_at(&owner1, Duration::from_secs(1), || {
                t0 + Duration::from_millis(300)
            })
            .is_err());

        // New attempt gets strictly higher monotonic generation; expiry at Check fails closed.
        let r2 = writes
            .reserve_backup_at(&imposter, Duration::from_millis(400), || {
                t0 + Duration::from_millis(300)
            })
            .expect("new attempt reserves");
        assert_eq!(r2.generation, 2);
        let _ = writes
            .freeze_backup_at(&imposter, r2.generation, || t0 + Duration::from_millis(350))
            .expect("freeze 2");
        // A delayed call for the same cut ID cannot advance or release its new generation.
        let stale = || t0 + Duration::from_millis(375);
        assert!(writes
            .verify_backup_freeze_active_at(&owner1, r1.generation, stale)
            .is_err());
        assert!(writes
            .mark_backup_captured_at(&imposter, r1.generation, stale)
            .is_err());
        assert!(!writes.release_backup(&owner1, Some(r1.generation)));
        assert_eq!(
            writes
                .verify_backup_freeze_active_at(&imposter, r2.generation, stale)
                .unwrap()
                .phase,
            BackupFreezePhase::Frozen
        );
        let _ = writes
            .mark_backup_captured_at(&imposter, r2.generation, || t0 + Duration::from_millis(400))
            .expect("capture 2");
        assert!(writes
            .check_backup_freeze_at(&imposter, r1.generation, || t0 + Duration::from_millis(401))
            .is_err());
        // Clock past deadline (t0 + 700ms): Check MUST fail closed and retire attempt.
        assert!(writes
            .check_backup_freeze_at(&imposter, r2.generation, || t0 + Duration::from_millis(701))
            .is_err());
        assert!(writes
            .reserve_backup_at(&imposter, Duration::from_secs(1), || {
                t0 + Duration::from_millis(800)
            })
            .is_err());
    }

    #[test]
    fn backup_freeze_checks_expiry_under_the_queue_lock() {
        use BackupFreezePhase::{Captured, Checked, Expired, Frozen, Reserved};

        let queue = Arc::new(WriteQueue::new(QUEUE_BYTES));
        let writes = PrimaryWrites::default();
        assert!(writes.queue.set(Arc::clone(&queue)).is_ok());
        let lease = Duration::from_millis(500);
        let tick = Duration::from_nanos(1);
        // This queue has no other users. A sample before lock acquisition sees
        // the start of the wait, one inside the critical section sees its end.
        let sample = |before, locked| {
            if queue.state.is_locked() {
                locked
            } else {
                before
            }
        };
        let mut start = Instant::now();
        let late = BackupFreezeOwner {
            cut_id: "nightly".into(),
            attempt: "late".into(),
            nonce: "late".into(),
        };
        assert!(writes
            .reserve_backup_at(&late, lease, || sample(start, start + lease))
            .is_err());
        start += lease;
        assert!(writes.reserve_backup_at(&late, lease, || start).is_err());
        assert!(queue.state.lock().backup_freeze.is_none());

        for phase in [Reserved, Frozen, Captured, Checked] {
            let owner = BackupFreezeOwner {
                cut_id: "nightly".into(),
                attempt: format!("attempt-{phase:?}"),
                nonce: format!("nonce-{phase:?}"),
            };
            let deadline = start + lease;
            let before = deadline - tick;
            let generation = writes
                .reserve_backup_at(&owner, lease, || sample(start, start + tick))
                .unwrap()
                .generation;
            if phase != Reserved {
                writes
                    .freeze_backup_at(&owner, generation, || start + tick)
                    .unwrap();
                let valid = writes
                    .verify_backup_freeze_active_at(&owner, generation, || before)
                    .unwrap();
                assert_eq!(valid.remaining_ms, 0); // Sub-millisecond time is still valid.
            }
            if phase == Checked {
                writes
                    .mark_backup_captured_at(&owner, generation, || before)
                    .unwrap();
            }
            let at_deadline = || sample(before, deadline);
            let after_deadline = || sample(before, deadline + tick);
            let result = match phase {
                Reserved => writes.reserve_backup_at(&owner, lease, at_deadline),
                Frozen => writes.verify_backup_freeze_active_at(&owner, generation, after_deadline),
                Captured => writes.mark_backup_captured_at(&owner, generation, at_deadline),
                Checked => writes.check_backup_freeze_at(&owner, generation, after_deadline),
                _ => unreachable!(),
            };
            assert_eq!(result.unwrap_err().status_code, 503, "{phase:?}");
            let mut state = queue.state.lock();
            assert_eq!(state.backup_freeze.as_ref().unwrap().phase, Expired);
            assert!(state.is_retired_backup_owner(&owner.cut_id, &owner.attempt));
            assert!(state.backup_freeze_blocks_writes(deadline + tick).is_none());
            start = deadline + tick;
        }
    }

    #[test]
    fn w8_s6_maintenance_backfills_recovered_zero_schema_series_without_resurrecting_expired() {
        let temp = tempfile::tempdir().unwrap();
        let addr: std::net::SocketAddr = "127.0.0.1:9".parse().unwrap();
        let peers = Arc::new(BTreeMap::from([(1, addr), (2, addr), (3, addr)]));
        let rpc = PeerRpc::for_test(1, peers);
        let specs = build_uniform_shared_specs(3, 2).unwrap();
        let control = LocalControlPlane::new(
            &[NodeId(1), NodeId(2), NodeId(3)],
            &specs,
            &[],
            LeaseTimingConfig::default(),
        )
        .unwrap();
        let primary = open_node(
            temp.path(),
            rpc,
            Arc::new(control),
            Arc::new(SystemMonoClock::new()),
            &specs,
            false,
        );
        let spec = specs
            .iter()
            .find(|s| s.primary == NodeId(1))
            .expect("node 1 primary tablet");
        let tablet = spec.tablet_id;
        let slot = SlotId(spec.slot_range.start);
        let scope = ScopeId::DEFAULT;

        // Allocate and register 8 durable series in the primary directory (simulating post-restart disk directory).
        let now_ms = i64::try_from(
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_millis(),
        )
        .unwrap();
        let mut sids = Vec::new();
        {
            let mut pool = primary.product_node().unwrap().1.pool.write();
            let mut defs = Vec::new();
            let mut samples = Vec::new();
            for i in 0..8usize {
                let (def, _) = pool
                    .allocate_series(
                        tablet,
                        scope,
                        slot,
                        vec![
                            CanonicalLabel::new("__name__", "s6_recovered_total").unwrap(),
                            CanonicalLabel::new("env", "prod").unwrap(),
                            CanonicalLabel::new("pod", format!("p-{i}")).unwrap(),
                        ],
                        OriginSeq::ZERO,
                    )
                    .unwrap();
                sids.push(def.series_id);
                samples.push((def.series_id, now_ms, SampleValue::Float(1.0)));
                defs.push(def);
            }
            let batch = NodeWriteBatch {
                sub_batches: vec![TabletWriteSubBatch {
                    tablet_id: tablet,
                    epoch: spec.epoch,
                    scope_id: scope,
                    sub_batch_id: SubBatchId(9_001),
                    payload_sha256: [7u8; 32],
                    series_defs: defs,
                    samples,
                    exemplars: Vec::new(),
                }],
            };
            let out = pool.submit_node_write_batch(batch);
            assert!(out.results[0].is_ok(), "{:?}", out.results[0]);
        }

        // Mark those 8 series active with schema_id=None (exact state produced by >200k recovery).
        let snap = write_test_snapshot();
        {
            let product = primary.product().unwrap();
            let mut card = product.cardinality.write();
            let view = card.for_tablet_at(tablet, now_ms);
            let changes: Vec<_> = sids
                .iter()
                .map(|&sid| view.change(sid, false, now_ms).unwrap())
                .collect();
            let mut group = cardinality::CardinalityGroup::default();
            group.settle(
                &mut card,
                &snap,
                scope,
                changes,
                hourwing_tablet_contract::MonoMillis(1),
            );
            let before = card.governance_snapshot(900_000, None);
            assert_eq!(before.active_by_scope_total.get(&scope.0), Some(&8));
            assert_eq!(before.overflow_active_by_scope.get(&scope.0), Some(&8));
            assert!(before.active_schemas.is_empty());
        }

        // Running bounded maintenance must backfill all 8 schema_id==0 identities off-lock
        // without changing active count, TTL, or creating phantom churn new-series counts.
        let mut worker = OnlineMaintenance::default();
        for _ in 0..4 {
            primary.product_maintenance_step(&mut worker);
        }

        let after = {
            let product = primary.product().unwrap();
            let mut card = product.cardinality.write();
            card.governance_snapshot(900_000, None)
        };
        assert_eq!(after.active_by_scope_total.get(&scope.0), Some(&8));
        assert!(
            after.overflow_active_by_scope.is_empty(),
            "recovered schema_id==0 series must be backfilled out of overflow: {:?}",
            after.overflow_active_by_scope
        );
        assert_eq!(after.active_schemas.len(), 1);
        assert_eq!(after.active_schemas[0].metric, "s6_recovered_total");
        assert_eq!(after.active_schemas[0].active_series, 8);
        assert!(
            after.churn_scopes.is_empty(),
            "schema backfill must never fabricate churn new_series counts"
        );
    }

    #[test]
    fn w8_d5_single_flight_100_concurrent_429_and_group_isolation() {
        let temp = tempfile::tempdir().unwrap();
        let addr: std::net::SocketAddr = "127.0.0.1:9".parse().unwrap();
        let peers = Arc::new(BTreeMap::from([(1, addr), (2, addr), (3, addr)]));
        let rpc = PeerRpc::for_test(1, peers);
        let specs = build_uniform_shared_specs(3, 2).unwrap();
        let control = LocalControlPlane::new(
            &[NodeId(1), NodeId(2), NodeId(3)],
            &specs,
            &[],
            LeaseTimingConfig::default(),
        )
        .unwrap();
        let primary = open_node(
            temp.path(),
            rpc,
            Arc::new(control),
            Arc::new(SystemMonoClock::new()),
            &specs,
            false,
        );
        let spec = specs
            .iter()
            .find(|s| s.primary == NodeId(1))
            .expect("node 1 primary tablet");
        let tablet = spec.tablet_id;
        let slot = SlotId(spec.slot_range.start);
        let scope = ScopeId::DEFAULT;

        let now_ms = i64::try_from(
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_millis(),
        )
        .unwrap();
        let mut sids = Vec::new();
        {
            let mut pool = primary.product_node().unwrap().1.pool.write();
            let mut defs = Vec::new();
            let mut samples = Vec::new();
            for i in 0..8usize {
                let (def, _) = pool
                    .allocate_series(
                        tablet,
                        scope,
                        slot,
                        vec![
                            CanonicalLabel::new("__name__", "d5_single_flight_total").unwrap(),
                            CanonicalLabel::new("env", "prod").unwrap(),
                            CanonicalLabel::new("pod", format!("p-{i}")).unwrap(),
                        ],
                        OriginSeq::ZERO,
                    )
                    .unwrap();
                sids.push(def.series_id);
                samples.push((def.series_id, now_ms, SampleValue::Float(1.0)));
                defs.push(def);
            }
            let batch = NodeWriteBatch {
                sub_batches: vec![TabletWriteSubBatch {
                    tablet_id: tablet,
                    epoch: spec.epoch,
                    scope_id: scope,
                    sub_batch_id: SubBatchId(9_101),
                    payload_sha256: [9u8; 32],
                    series_defs: defs,
                    samples,
                    exemplars: Vec::new(),
                }],
            };
            let out = pool.submit_node_write_batch(batch);
            assert!(out.results[0].is_ok(), "{:?}", out.results[0]);
        }

        // Register all 8 created series in cardinality as fresh new series in current minute.
        let snap = write_test_snapshot();
        let (capture, fallback) = {
            let product = primary.product().unwrap();
            let mut card = product.cardinality.write();
            *card = cardinality::PrimaryCardinality::new(
                hourwing_router::QuotaLimits {
                    max_active_series: 100,
                    new_series_burst: 100,
                    ..hourwing_router::QuotaLimits::default()
                },
                Default::default(),
                None,
            );
            let view = card.for_tablet_at(tablet, now_ms);
            let changes: Vec<_> = sids
                .iter()
                .map(|&sid| view.change(sid, true, now_ms).unwrap())
                .collect();
            let mut group = cardinality::CardinalityGroup::default();
            group
                .reserve(
                    &mut card,
                    &snap,
                    scope,
                    &changes,
                    hourwing_tablet_contract::MonoMillis(1),
                )
                .unwrap();
            group.settle(
                &mut card,
                &snap,
                scope,
                changes,
                hourwing_tablet_contract::MonoMillis(1),
            );
            group.release_reservations_at(&mut card, hourwing_tablet_contract::MonoMillis(1));
            card.capture_local_429_snapshot(scope, now_ms, &product.local_429_cache)
                .expect_err("cold cache miss before first single-flight execution")
        };

        // Submit 100 concurrent same-version 429 requests to QuotaExplainExecutor.
        let product = primary.product().unwrap();
        let credit_bytes = Arc::new(AtomicUsize::new(0));
        let deadline = Instant::now() + Duration::from_secs(5);
        let mut receivers = Vec::with_capacity(100);
        for i in 0..100usize {
            let (tx, rx) = mpsc::sync_channel(1);
            let rejection = cardinality::DeferredQuotaRejection {
                scope,
                route_key: "default".to_owned(),
                tenant_namespace: None,
                dimension: hourwing_router::QuotaDimension::NewSeriesRate,
                limit: 8,
                observed: 9,
                cluster_limits: hourwing_router::QuotaLimits {
                    new_series_burst: 8,
                    ..hourwing_router::QuotaLimits::default()
                },
                rate_estimate: None,
                shard_ctx: None,
                wall_ms: now_ms,
                rejected_batch_labels: Vec::new(),
            };
            let work = Box::new(PendingQuotaExplain {
                primary_nid: NodeId(1),
                rejection,
                capture: capture.clone(),
                fallback: fallback.clone(),
                rejected: WriteCounts {
                    floats: i + 1,
                    histograms: 0,
                    exemplars: 0,
                },
            });
            credit_bytes.fetch_add(64, Ordering::Relaxed);
            let credit = WriteCredit {
                bytes: Arc::clone(&credit_bytes),
                amount: 64,
            };
            product.quota_explain.submit(
                &primary,
                work,
                Vec::new(),
                WriteResponder::Local(tx),
                credit,
                deadline,
            );
            receivers.push((i + 1, rx));
        }

        for (expected_samples, rx) in receivers {
            let reply = rx
                .recv_timeout(Duration::from_secs(5))
                .expect("waiter must receive reply")
                .expect("quota reply is Ok(PrimaryReply::Quota)");
            match reply {
                PrimaryReply::Quota {
                    quota, rejected, ..
                } => {
                    assert_eq!(rejected.floats, expected_samples);
                    assert!(
                        quota.contains("node-1"),
                        "missing local node tag in 429: {quota}"
                    );
                    assert!(
                        quota.contains("confirmed_15m=8"),
                        "missing exact denominator in 429: {quota}"
                    );
                    assert!(
                        quota.contains("pod(8 vals, 8/8 = 100.00% confirmed_15m)"),
                        "missing exact pod attribution in 429: {quota}"
                    );
                }
                _ => {
                    panic!("expected PrimaryReply::Quota")
                }
            }
        }
        assert_eq!(
            product.quota_explain.executed_computations(),
            1,
            "100 concurrent same-version 429s must coalesce into exactly 1 computation"
        );
        assert_eq!(
            credit_bytes.load(Ordering::Relaxed),
            0,
            "all WriteCredit bytes must be released after single-flight replies"
        );
        assert!(
            product
                .cardinality
                .write()
                .capture_local_429_snapshot(scope, now_ms, &product.local_429_cache)
                .is_ok(),
            "subsequent 429 at same scope version must hit local_429_cache immediately"
        );
    }
}
