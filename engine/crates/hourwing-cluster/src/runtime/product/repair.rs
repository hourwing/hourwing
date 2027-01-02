// SPDX-License-Identifier: Apache-2.0
//! Storage side of interim WAL replicas (`docs/design-proposals/interim-wal-replicas.md`).
//!
//! Each node installs the configuration the catalog names for it as soon as the catalog
//! changes: a new primary rolls its durable tail forward, a new secondary enrolls from its
//! primary and keeps any history it already holds, and a member that lacks history copies it
//! in bounded, resumable logical slices under a per-node byte budget. Nothing here copies a
//! whole tablet, and the source reads part files without holding its pool lock.

use super::*;
use crate::control_plane::reachability::HandoffProof;
use crate::control_plane::repair::{
    Assignment, CoverageReport, Departure, DepartureReply, TabletAssignment, HANDOFF_BATCH_WAIT,
};
use crate::control_plane::socket::{parse, SocketControlPlane};
use hourwing_encoding::varint::{put_uvarint, Reader};
use hourwing_tablet_contract::coverage::BackfillCursor;
use hourwing_tablet_contract::{
    LogicalSliceChunk, LogicalSliceHeader, LogicalSliceSelector, OriginSeq, SeqRange,
};
use hourwing_tablet_store::{
    encode_logical_slice, CatalogChange, Enrollment, Rejoin, RoleChange, SliceExport,
};
use std::collections::VecDeque;
use std::time::Instant;

/// How often the loop looks for a catalog change; a change is installed at once.
const RECONCILE_POLL: Duration = Duration::from_millis(50);
/// Every node reconciles at least this often, which also drives failure detection on the leader.
const RECONCILE_INTERVAL: Duration = Duration::from_secs(1);
/// After a failed step the loop retries sooner than the interval, backing off to it.
const RETRY_FIRST: Duration = Duration::from_millis(100);
/// Rows the source aims to put into one slice; it picks the time window that holds about this many.
const SLICE_ROWS: u64 = 500_000;
const SLICE_ROWS_HARD: usize = 4 * SLICE_ROWS as usize;
const MORE_PAGES: &[u8; 8] = b"HWNEXT01";
/// Bytes one node copies per second across all tablets.
pub(crate) const BACKFILL_BYTES_PER_SEC: u64 = 32 << 20;
/// How long a stopping node waits for the leader to move its tablets. It covers the silence
/// window of a leader elected just before.
const DEPARTURE_WAIT: Duration = Duration::from_secs(15);
/// A stopping node repeats its announcement this often, in case leadership moved.
const DEPARTURE_RESEND: Duration = Duration::from_millis(500);
/// A repeated error for the same tablet is logged at most this often.
const ERROR_LOG_INTERVAL: Duration = Duration::from_secs(10);
/// Several short races with the primary installing its role are normal.
const INSTALL_STALL_AFTER: Duration = Duration::from_secs(10);
/// How long a primary waits for its own install of an epoch when a secondary asks to enroll
/// first, which is common because both see the catalog change at about the same time.
const ENROLL_WAIT: Duration = Duration::from_secs(1);

/// Asks a primary for the enrollment of every listed tablet. `catalog_version` is the catalog
/// the asking node read its assignments from; the primary answers once it has applied it too.
#[derive(Serialize, Deserialize)]
struct EnrollRequest {
    catalog_version: u64,
    tablets: Vec<(ScopeGroupId, TabletId, Epoch)>,
}

const ENROLLMENTS_MAGIC: &[u8; 8] = b"HWENRB01";

/// One enrollment, or why the primary could not give it, per requested tablet, in order.
fn encode_enrollments(replies: &[Result<Vec<u8>, String>]) -> Vec<u8> {
    let mut out = ENROLLMENTS_MAGIC.to_vec();
    put_uvarint(&mut out, replies.len() as u64);
    for reply in replies {
        let (tag, bytes) = match reply {
            Ok(enrollment) => (0, enrollment.as_slice()),
            Err(reason) => (1, reason.as_bytes()),
        };
        out.push(tag);
        put_uvarint(&mut out, bytes.len() as u64);
        out.extend_from_slice(bytes);
    }
    out
}

fn decode_enrollments(
    bytes: &[u8],
    count: usize,
) -> Result<Vec<Result<Enrollment, String>>, String> {
    let body = bytes.strip_prefix(ENROLLMENTS_MAGIC).ok_or_else(|| {
        peer_rpc::decode_reply::<()>(bytes)
            .err()
            .map_or("invalid enrollment reply".into(), |e| e.to_string())
    })?;
    let invalid = |_| String::from("invalid enrollment reply");
    let mut r = Reader::new(body);
    if r.uvarint().map_err(invalid)? != count as u64 {
        return Err("enrollment reply does not match the request".into());
    }
    let mut replies = Vec::with_capacity(count);
    for _ in 0..count {
        let tag = r.u8().map_err(invalid)?;
        let len = r.uvarint().map_err(invalid)?;
        let len = usize::try_from(len).map_err(|_| String::from("invalid enrollment reply"))?;
        let bytes = r.bytes(len).map_err(invalid)?;
        replies.push(match tag {
            0 => Enrollment::decode(bytes).map_err(|e| e.to_string()),
            1 => Err(String::from_utf8_lossy(bytes).into_owned()),
            _ => return Err("invalid enrollment reply".into()),
        });
    }
    if r.remaining() != 0 {
        return Err("invalid enrollment reply".into());
    }
    Ok(replies)
}

/// Asks `primary` for the enrollments of `tablets`; a failed request fails every tablet.
fn fetch_enrollments<'a>(
    rpc: &PeerRpc,
    primary: NodeId,
    catalog_version: u64,
    tablets: &[&'a TabletAssignment],
) -> Vec<(&'a TabletAssignment, Result<Enrollment, String>)> {
    let request = EnrollRequest {
        catalog_version,
        tablets: tablets
            .iter()
            .map(|a| (a.group, a.tablet, a.epoch))
            .collect(),
    };
    let replies = rpc
        .call_reply_bytes(primary.0, peer_rpc::ENROLL, &request)
        .map_err(|e| e.to_string())
        .and_then(|reply| decode_enrollments(&reply, tablets.len()));
    match replies {
        Ok(replies) => tablets.iter().copied().zip(replies).collect(),
        Err(e) => tablets
            .iter()
            .map(|&a| (a, Err(format!("enrollment from node {}: {e}", primary.0))))
            .collect(),
    }
}

/// Asks a source for the rows of `[seq_start, seq_end]` from `min_ts` on. The source picks the
/// end of the window so that the slice holds about `max_rows` rows.
#[derive(Serialize, Deserialize)]
struct BackfillRequest {
    group: ScopeGroupId,
    tablet: TabletId,
    epoch: Epoch,
    seq_start: TabletSeq,
    seq_end: TabletSeq,
    min_ts: i64,
    max_ts: i64,
    max_rows: u64,
    #[serde(default)]
    cursor: Option<BackfillCursor>,
}

/// Only the contiguous, covered part of a local copy is a prefix. Keep that
/// high-water mark across a reclaim and a later fresh placement in this process.
/// None for cut denotes a reclaim, None for kept_through a fresh enrollment.
#[derive(Clone, Copy, Default, Serialize)]
struct Prefix {
    tablet: u64,
    epoch: u64,
    previous_prefix: u64,
    known_prefix: u64,
    cut: Option<u64>,
    kept_through: Option<u64>,
    kept_prefix: u64,
}

#[derive(Clone, Copy, Default, Serialize)]
struct Samples {
    rows: u64,
    bytes: u64,
}

#[derive(Clone, Copy, Default, Serialize)]
struct Page {
    tablet: u64,
    epoch: u64,
    reply_bytes: u64,
    min_seq: Option<u64>,
    max_seq: Option<u64>,
    covered: Samples,
    prior_prefix: Samples,
    rejoin_tail: Samples,
    fresh: Samples,
    other: Samples,
}

// Snapshot taken with the request. The selector spans multiple holes, so
// neither the selector nor the enrollment cut alone describes the returned rows.
struct CopyContext {
    prefix: Option<Prefix>,
    covered: Vec<SeqRange>,
    pending: Vec<SeqRange>,
}

fn contains_seq(ranges: &[SeqRange], seq: u64) -> bool {
    ranges
        .get(ranges.partition_point(|r| r.end_inclusive.0 < seq))
        .is_some_and(|r| r.start.0 <= seq)
}

impl Page {
    fn observe(&mut self, context: &CopyContext, seq: u64, bytes: usize) {
        self.min_seq = Some(self.min_seq.map_or(seq, |n| n.min(seq)));
        self.max_seq = Some(self.max_seq.map_or(seq, |n| n.max(seq)));
        let bucket = if contains_seq(&context.covered, seq) {
            // Includes covered islands between two pending ranges.
            &mut self.covered
        } else if !contains_seq(&context.pending, seq) {
            &mut self.other
        } else {
            match context.prefix {
                Some(p) if seq <= p.known_prefix => &mut self.prior_prefix,
                Some(p) if p.epoch == self.epoch && p.cut.is_some_and(|cut| seq <= cut) => {
                    match p.kept_through {
                        Some(keep) if seq > keep => &mut self.rejoin_tail,
                        None => &mut self.fresh,
                        // An inherited hole, possibly already partially paged.
                        Some(_) => &mut self.other,
                    }
                }
                _ => &mut self.other,
            }
        };
        bucket.rows += 1;
        bucket.bytes += bytes as u64;
    }
}

#[derive(Clone, Copy, Serialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
enum RepairEvent {
    Change(Prefix),
    Page(Page),
}

/// No tablet labels in Prometheus. STATUS exposes a bounded audit trail, with
/// eviction visible so a probe cannot mistake a truncated run for a complete one.
#[derive(Default)]
struct PrefixStats {
    latest: BTreeMap<u64, Prefix>,
    recent: VecDeque<RepairEvent>,
    evicted: u64,
    kept_prefix_seqs: u64,
    rejoin_tail_seqs: u64,
    covered: Samples,
    prior_prefix: Samples,
    rejoin_tail: Samples,
    fresh: Samples,
    other: Samples,
}

impl PrefixStats {
    fn record(&mut self, event: RepairEvent) {
        if self.recent.len() == 128 {
            self.recent.pop_front();
            self.evicted += 1;
        }
        self.recent.push_back(event);
    }

    fn change(&mut self, mut p: Prefix) {
        p.known_prefix = p.previous_prefix.max(p.kept_prefix);
        if let Some(previous) = self.latest.get(&p.tablet) {
            p.known_prefix = p.known_prefix.max(previous.known_prefix);
        }
        self.latest.insert(p.tablet, p);
        self.kept_prefix_seqs += p.kept_prefix;
        if let (Some(keep), Some(cut)) = (p.kept_through, p.cut) {
            self.rejoin_tail_seqs += cut - keep;
        }
        self.record(RepairEvent::Change(p));
    }

    fn installed(&mut self, page: Page) {
        for (total, samples) in [
            (&mut self.covered, page.covered),
            (&mut self.prior_prefix, page.prior_prefix),
            (&mut self.rejoin_tail, page.rejoin_tail),
            (&mut self.fresh, page.fresh),
            (&mut self.other, page.other),
        ] {
            total.rows += samples.rows;
            total.bytes += samples.bytes;
        }
        self.record(RepairEvent::Page(page));
    }
}

/// Counters for the work this node did to repair its replicas, in `/metrics` and the status.
#[derive(Default)]
pub(crate) struct RepairStats {
    primaries_installed: AtomicU64,
    enrollments_fresh: AtomicU64,
    enrollments_kept: AtomicU64,
    replicas_retained: AtomicU64,
    replicas_reclaimed: AtomicU64,
    backfill_slices: AtomicU64,
    backfill_rows: AtomicU64,
    backfill_bytes: AtomicU64,
    backfill_received_bytes: AtomicU64,
    prefix: Mutex<PrefixStats>,
    install_failures: Mutex<BTreeMap<TabletId, InstallFailure>>,
    last_backfill_success_ms: AtomicU64,
    last_backfill_failure: Mutex<Option<BackfillFailure>>,
    last_departure_ms: AtomicU64,
}

struct InstallFailure {
    epoch: Epoch,
    role: Assignment,
    since: Instant,
    attempts: u64,
}

#[derive(Serialize)]
struct BackfillFailure {
    timestamp_ms: u64,
    tablet: u64,
    sources: BTreeMap<u64, &'static str>,
}

fn unix_millis() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

impl RepairStats {
    /// Track only failed role changes and enrollments, before coverage reports.
    /// A new assignment starts a new streak. The detailed error stays in the
    /// node log because it can contain peer addresses or filesystem paths.
    fn record_installs(&self, assignments: &[TabletAssignment], pass: &Pass, now: Instant) {
        let mut failures = self.install_failures.lock();
        if pass.failed.is_empty() {
            failures.clear();
            return;
        }
        let mut current = BTreeMap::new();
        for a in assignments {
            if !matches!(a.assignment, Assignment::Primary | Assignment::Secondary)
                || !pass.failed.contains_key(&(a.tablet, a.epoch))
            {
                continue;
            }
            let mut failure = failures
                .remove(&a.tablet)
                .filter(|f| f.epoch == a.epoch && f.role == a.assignment)
                .unwrap_or(InstallFailure {
                    epoch: a.epoch,
                    role: a.assignment,
                    since: now,
                    attempts: 0,
                });
            failure.attempts += 1;
            current.insert(a.tablet, failure);
        }
        *failures = current;
    }

    fn stalled_installations(&self, now: Instant) -> Vec<serde_json::Value> {
        self.install_failures
            .lock()
            .iter()
            .filter_map(|(tablet, failure)| {
                let age = now.saturating_duration_since(failure.since);
                if failure.attempts < 2 || age < INSTALL_STALL_AFTER {
                    return None;
                }
                Some(serde_json::json!({
                    "tablet": tablet.0,
                    "epoch": failure.epoch.0,
                    "role": if failure.role == Assignment::Primary { "primary" } else { "secondary" },
                    "failed_attempts": failure.attempts,
                    "age_seconds": age.as_secs(),
                }))
            })
            .collect()
    }

    fn bump(counter: &AtomicU64, by: u64) {
        counter.fetch_add(by, Ordering::Relaxed);
    }

    fn counters(&self) -> [(&'static str, u64); 22] {
        let load = |c: &AtomicU64| c.load(Ordering::Relaxed);
        let p = self.prefix.lock();
        [
            ("primaries_installed", load(&self.primaries_installed)),
            ("enrollments_fresh", load(&self.enrollments_fresh)),
            ("enrollments_kept", load(&self.enrollments_kept)),
            ("replicas_retained", load(&self.replicas_retained)),
            ("replicas_reclaimed", load(&self.replicas_reclaimed)),
            ("backfill_slices", load(&self.backfill_slices)),
            ("backfill_rows", load(&self.backfill_rows)),
            ("backfill_bytes", load(&self.backfill_bytes)),
            (
                "backfill_received_bytes",
                load(&self.backfill_received_bytes),
            ),
            ("kept_prefix_seqs", p.kept_prefix_seqs),
            ("rejoin_tail_seqs", p.rejoin_tail_seqs),
            ("backfill_covered_rows", p.covered.rows),
            ("backfill_covered_sample_bytes", p.covered.bytes),
            ("backfill_prior_prefix_rows", p.prior_prefix.rows),
            ("backfill_prior_prefix_sample_bytes", p.prior_prefix.bytes),
            ("backfill_rejoin_tail_rows", p.rejoin_tail.rows),
            ("backfill_rejoin_tail_sample_bytes", p.rejoin_tail.bytes),
            ("backfill_fresh_rows", p.fresh.rows),
            ("backfill_fresh_sample_bytes", p.fresh.bytes),
            ("backfill_other_rows", p.other.rows),
            ("backfill_other_sample_bytes", p.other.bytes),
            ("prefix_events_evicted", p.evicted),
        ]
    }

    pub(crate) fn status(&self) -> serde_json::Value {
        let mut status: serde_json::Map<String, serde_json::Value> = self
            .counters()
            .into_iter()
            .map(|(name, value)| (name.to_owned(), value.into()))
            .collect();
        status.insert(
            "last_departure_ms".into(),
            self.last_departure_ms.load(Ordering::Relaxed).into(),
        );
        status.insert(
            "last_backfill_success_ms".into(),
            self.last_backfill_success_ms.load(Ordering::Relaxed).into(),
        );
        status.insert(
            "last_backfill_failure".into(),
            serde_json::json!(&*self.last_backfill_failure.lock()),
        );
        status.insert(
            "stalled_installations".into(),
            self.stalled_installations(Instant::now()).into(),
        );
        let events = self.prefix.lock().recent.clone();
        status.insert("prefix_events".into(), serde_json::json!(events));
        status.into()
    }

    pub(crate) fn append_metrics(&self, out: &mut String) {
        for (name, value) in self.counters() {
            let _ = writeln!(out, "# TYPE hourwing_repair_{name}_total counter");
            let _ = writeln!(out, "hourwing_repair_{name}_total {value}");
        }
    }
}

/// A token bucket and per-source retry times shared by all tablets a node copies.
struct CopyBudget {
    bytes_per_sec: u64,
    started: Instant,
    spent: u64,
    slow_syncs: u64,
    reduce_until: Option<Instant>,
    retry_source_at: BTreeMap<NodeId, Instant>,
    last_prefix: Option<TabletId>,
    retry_prefix_at: Option<Instant>,
}

impl CopyBudget {
    fn new(bytes_per_sec: u64) -> Self {
        Self {
            bytes_per_sec,
            started: Instant::now(),
            spent: 0,
            slow_syncs: crate::latency::slow_syncs(),
            reduce_until: None,
            retry_source_at: BTreeMap::new(),
            last_prefix: None,
            retry_prefix_at: None,
        }
    }

    /// A failed peer RPC would otherwise be repeated for every tablet in
    /// this pass. Bad data, selector mismatches and local errors are specific
    /// to one copy and must not block other tablets from the same source.
    fn defer_unavailable(&self, sources: &mut Vec<NodeId>, now: Instant) -> bool {
        if sources.is_empty() {
            return false;
        }
        sources.retain(|node| self.retry_source_at.get(node).is_none_or(|at| now >= *at));
        sources.is_empty()
    }

    fn source_failed(&mut self, node: NodeId, stage: &str, now: Instant) {
        if stage == "rpc" {
            self.retry_source_at.insert(node, now + RECONCILE_INTERVAL);
        }
    }

    /// Apply a bounded penalty only to new work. Repricing the entire copy
    /// after a slow flush would stop recovery for minutes on large stores.
    fn charge(&mut self, bytes: u64, now: Instant, slow_syncs: u64) -> u64 {
        if slow_syncs != self.slow_syncs {
            self.slow_syncs = slow_syncs;
            self.reduce_until = Some(now + Duration::from_secs(2));
        }
        if self.reduce_until.is_some_and(|until| now < until) {
            bytes.saturating_mul(2)
        } else {
            bytes
        }
    }

    /// Charges `bytes` and sleeps until the average rate is back under the limit. An idle
    /// period does not bank more than one second of budget.
    fn spend(&mut self, bytes: usize) {
        let elapsed = self.started.elapsed();
        let allowance = Duration::from_secs_f64(self.spent as f64 / self.bytes_per_sec as f64);
        if elapsed > allowance + Duration::from_secs(1) {
            self.started = Instant::now() - Duration::from_secs(1);
            self.spent = 0;
        }
        let charge = self.charge(bytes as u64, Instant::now(), crate::latency::slow_syncs());
        self.spent = self.spent.saturating_add(charge);
        let due = Duration::from_secs_f64(self.spent as f64 / self.bytes_per_sec as f64);
        if let Some(ahead) = due.checked_sub(self.started.elapsed()) {
            let _timer = crate::latency::THROTTLE.timer();
            std::thread::sleep(ahead);
        }
    }
}

type PoolGuard<'a> =
    parking_lot::RwLockWriteGuard<'a, PersistentTabletPool<RealFs, SystemMonoClock>>;

/// How long a role or catalog change waits for in-flight WAL groups and maintenance.
const EXCLUSIVE_WAIT: Duration = Duration::from_secs(10);

/// Counts a thread waiting for exclusive storage while it exists.
struct Waiting<'a>(&'a AtomicU64);

impl<'a> Waiting<'a> {
    fn new(counter: &'a AtomicU64) -> Self {
        counter.fetch_add(1, Ordering::AcqRel);
        Self(counter)
    }
}

impl Drop for Waiting<'_> {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::AcqRel);
    }
}

/// The pool write lock and the WAL gate, held together. The pool lock is released first.
pub(super) struct ExclusivePool<'a> {
    pool: PoolGuard<'a>,
    _gate: parking_lot::RwLockWriteGuard<'a, ()>,
    _waiting: Waiting<'a>,
}

impl std::ops::Deref for ExclusivePool<'_> {
    type Target = PersistentTabletPool<RealFs, SystemMonoClock>;

    fn deref(&self) -> &Self::Target {
        &self.pool
    }
}

impl std::ops::DerefMut for ExclusivePool<'_> {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.pool
    }
}

/// What one pass leaves behind.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum Outcome {
    Idle,
    /// A step failed; retry after a short backoff.
    Retry,
    /// A copy is under way; continue at once.
    More,
}

/// Rate-limited error log shared by the loops of one node.
#[derive(Default)]
struct ErrorLog {
    errors: BTreeMap<Option<TabletId>, (String, Instant)>,
}

impl ErrorLog {
    fn log(&mut self, tablet: Option<TabletId>, error: String) {
        let fresh = self
            .errors
            .get(&tablet)
            .is_none_or(|(last, at)| *last != error || at.elapsed() >= ERROR_LOG_INTERVAL);
        if fresh {
            match tablet {
                Some(tid) => tracing::warn!(tablet = tid.0, %error, "tablet repair failed"),
                None => tracing::warn!(%error, "repair failed"),
            }
            self.errors.insert(tablet, (error, Instant::now()));
        }
    }

    fn clear(&mut self, tablet: TabletId) {
        self.errors.remove(&Some(tablet));
    }
}

/// The tablets one pass changed, by kind, for one log line.
#[derive(Default)]
struct InstallLog(BTreeMap<&'static str, Vec<u64>>);

/// What one install pass did and what failed.
#[derive(Default)]
struct Pass {
    log: InstallLog,
    failed: BTreeMap<(TabletId, Epoch), String>,
    enrollment_pending: bool,
    retry: bool,
}

impl Pass {
    fn fail(&mut self, a: &TabletAssignment, error: impl std::fmt::Display) {
        self.failed.insert((a.tablet, a.epoch), error.to_string());
        self.retry = true;
    }
}

impl InstallLog {
    fn add(&mut self, kind: &'static str, tablet: TabletId) {
        self.0.entry(kind).or_default().push(tablet.0);
    }

    fn print(&self) {
        if self.0.is_empty() {
            return;
        }
        let parts: Vec<String> = self
            .0
            .iter()
            .map(|(kind, tablets)| {
                let mut ids: Vec<String> = tablets.iter().take(16).map(u64::to_string).collect();
                if tablets.len() > 16 {
                    ids.push(format!("and {} more", tablets.len() - 16));
                }
                format!("{kind} {}", ids.join(", "))
            })
            .collect();
        tracing::info!(tablets = %parts.join("; "), "installed tablets");
    }
}

/// Runs `pass` on a blocking thread whenever the applied catalog changes, and otherwise after
/// the wait its last outcome asks for.
async fn run_loop(
    control: Arc<SocketControlPlane>,
    mut stopping: tokio::sync::oneshot::Receiver<()>,
    idle: Duration,
    pass: impl Fn() -> Outcome + Send + Sync + 'static,
) {
    let pass = Arc::new(pass);
    let mut seen = None;
    let mut next = Instant::now();
    let mut backoff = RETRY_FIRST;
    loop {
        tokio::select! {
            biased;
            _ = &mut stopping => return,
            _ = tokio::time::sleep(RECONCILE_POLL) => {}
        }
        let version = control.applied_catalog_version();
        if seen == Some(version) && Instant::now() < next {
            continue;
        }
        seen = Some(version);
        let pass = pass.clone();
        let outcome = tokio::task::spawn_blocking(move || pass())
            .await
            .unwrap_or_else(|e| {
                tracing::error!(error = %e, "tablet repair worker failed");
                Outcome::Retry
            });
        let wait = match outcome {
            Outcome::More => Duration::ZERO,
            Outcome::Retry => {
                let wait = backoff;
                backoff = (backoff * 2).min(idle);
                wait
            }
            Outcome::Idle => {
                backoff = RETRY_FIRST;
                idle
            }
        };
        next = Instant::now() + wait;
    }
}

/// How often the control-plane leader plans reconfigurations from heartbeats.
const PLAN_INTERVAL: Duration = Duration::from_millis(250);

struct PlanSchedule {
    regular: Instant,
    batch: Option<Instant>,
}

impl PlanSchedule {
    fn new(now: Instant) -> Self {
        Self {
            regular: now + PLAN_INTERVAL,
            batch: None,
        }
    }

    fn pending(&mut self, now: Instant) {
        self.batch.get_or_insert(now + HANDOFF_BATCH_WAIT);
    }

    fn next(&self) -> Instant {
        self.batch.map_or(self.regular, |at| at.min(self.regular))
    }

    fn started(&mut self, now: Instant, ready: bool) {
        if ready || self.batch.is_some_and(|at| now >= at) {
            self.batch = None;
        }
    }
}

/// Plans tablet reconfigurations while this node leads the control plane. It runs apart from
/// the storage loops, so a slow copy on the leader's own storage never delays a failover.
pub(crate) async fn planning_loop(
    control: Arc<SocketControlPlane>,
    mut stopping: tokio::sync::oneshot::Receiver<()>,
) {
    let mut errors = ErrorLog::default();
    let mut schedule = PlanSchedule::new(Instant::now());
    loop {
        let ready = tokio::select! {
            biased;
            _ = &mut stopping => return,
            _ = control.handoff_ready.notified() => true,
            _ = control.peer_rpc().failures.ready.notified() => true,
            _ = tokio::time::sleep_until(schedule.next().into()) => false,
            _ = control.handoff_pending.notified() => {
                schedule.pending(Instant::now());
                continue;
            }
        };
        schedule.started(Instant::now(), ready);
        let control = control.clone();
        match tokio::task::spawn_blocking(move || control.plan_tablet_repairs()).await {
            Ok(Ok(())) => {}
            Ok(Err(e)) => errors.log(None, format!("planning tablet repairs: {e}")),
            Err(e) => errors.log(None, format!("planning tablet repairs: {e}")),
        }
        schedule.regular = Instant::now() + PLAN_INTERVAL;
    }
}

/// Installs the roles the catalog names for this node as soon as the catalog changes, and at
/// least every second. The first pass that reaches a leader also tells it this node is back.
pub(crate) async fn reconcile_loop(
    runtime: Arc<ClusterRuntime>,
    control: Arc<SocketControlPlane>,
    stopping: tokio::sync::oneshot::Receiver<()>,
) {
    let errors = Arc::new(Mutex::new(ErrorLog::default()));
    let returned = Arc::new(AtomicBool::new(false));
    let loop_control = control.clone();
    run_loop(loop_control, stopping, RECONCILE_INTERVAL, move || {
        if !returned.load(Ordering::Acquire) && runtime.announce_return(&control) {
            returned.store(true, Ordering::Release);
        }
        runtime.install_product_tablets(&control, &mut errors.lock())
    })
    .await;
}

/// Copies the history this node's members lack, one bounded slice at a time under the node's
/// byte budget, in its own loop so that copies never delay a role change.
pub(crate) async fn backfill_loop(
    runtime: Arc<ClusterRuntime>,
    control: Arc<SocketControlPlane>,
    stopping: tokio::sync::oneshot::Receiver<()>,
) {
    let state = Arc::new(Mutex::new((
        ErrorLog::default(),
        CopyBudget::new(BACKFILL_BYTES_PER_SEC),
    )));
    let loop_control = control.clone();
    run_loop(loop_control, stopping, RECONCILE_INTERVAL, move || {
        let (errors, budget) = &mut *state.lock();
        runtime.backfill_product_tablets(&control, errors, budget)
    })
    .await;
}

impl ClusterRuntime {
    /// Primary side of `ENROLL`, answered for each tablet this node is the primary of at the
    /// requested epoch. A secondary often asks before this node has applied or installed the
    /// epoch; the answer then waits up to [`ENROLL_WAIT`] instead of sending it into a retry.
    pub(crate) fn receive_enroll(
        &self,
        control: &SocketControlPlane,
        body: &[u8],
    ) -> Result<Vec<u8>, String> {
        let req: EnrollRequest = parse(body)?;
        let (me, node) = self.product_node().map_err(|e| e.message)?;
        let deadline = Instant::now() + ENROLL_WAIT;
        let mut replies: Vec<Option<Result<Vec<u8>, String>>> = vec![None; req.tablets.len()];
        loop {
            {
                let pool = node.pool.read();
                check_product_storage_health(&pool).map_err(|e| e.message)?;
                for (reply, &(group, tablet, epoch)) in replies.iter_mut().zip(&req.tablets) {
                    if reply.is_some() {
                        continue;
                    }
                    let installed = pool
                        .tablet_fence_state(tablet)
                        .ok()
                        .map(|f| f.installed_epoch);
                    let in_group = node
                        .fences
                        .get(tablet)
                        .is_some_and(|f| f.scope_group == group);
                    if in_group && installed == Some(epoch) {
                        *reply = Some(
                            pool.export_enrollment(tablet, epoch)
                                .map(|e| e.encode())
                                .map_err(|e| e.to_string()),
                        );
                    } else if installed.is_some_and(|installed| installed > epoch) {
                        *reply = Some(Err(format!(
                            "tablet {} moved past epoch {} here",
                            tablet.0, epoch.0
                        )));
                    }
                }
            }
            let applied = control.applied_catalog_version() >= req.catalog_version;
            let waiting =
                replies
                    .iter()
                    .zip(&req.tablets)
                    .any(|(reply, &(group, tablet, epoch))| {
                        reply.is_none()
                            && (!applied || control.names_primary(group, tablet, epoch, me))
                    });
            if !waiting || Instant::now() >= deadline {
                break;
            }
            std::thread::sleep(Duration::from_millis(5));
        }
        let replies: Vec<_> = replies
            .into_iter()
            .zip(&req.tablets)
            .map(|(reply, &(_, tablet, epoch))| {
                reply.unwrap_or_else(|| {
                    Err(format!(
                        "tablet {} is not installed at epoch {} here",
                        tablet.0, epoch.0
                    ))
                })
            })
            .collect();
        Ok(encode_enrollments(&replies))
    }

    /// Source side of `BACKFILL`. The window and the part files are chosen under the read lock;
    /// decoding and encoding run without it.
    pub(crate) fn receive_backfill(&self, body: &[u8]) -> Result<Vec<u8>, String> {
        let req: BackfillRequest = parse(body)?;
        let (_, node) = self.product_node().map_err(|e| e.message)?;
        let seqs = SeqRange::new(req.seq_start, req.seq_end).map_err(|e| e.to_string())?;
        let pending = TimeRange::inclusive(req.min_ts, req.max_ts).map_err(|e| e.to_string())?;

        let export = {
            let pool = node.pool.read();
            check_product_storage_health(&pool).map_err(|e| e.message)?;
            let fence = pool
                .tablet_fence_state(req.tablet)
                .map_err(|e| e.to_string())?;
            if fence.installed_epoch > req.epoch && fence.role != TabletRole::RetainedSource {
                return Err("source moved to a newer epoch".into());
            }
            let time_range = match req.cursor {
                Some(cursor)
                    if cursor.window.min_ts == pending.min_ts
                        && pending.contains_range(cursor.window) =>
                {
                    cursor.window
                }
                Some(_) => return Err("cursor outside backfill window".into()),
                None => pool
                    .plan_slice_window(req.tablet, seqs, pending, req.max_rows)
                    .map_err(|e| e.to_string())?,
            };

            pool.prepare_slice_export(&LogicalSliceSelector {
                scope_group: req.group,
                tablet_id: req.tablet,
                slot_range: fence.slot_range,
                scope_filter: None,
                seq_range: seqs,
                time_range,
            })
            .map_err(|e| e.to_string())?
        };
        let budget = peer_rpc::reply_limit(peer_rpc::BACKFILL) - MORE_PAGES.len();
        let (header, chunks, more) = export
            .run_page(
                SLICE_ROWS_HARD,
                budget,
                req.cursor.map(|cursor| cursor.after),
            )
            .map_err(|error| error.to_string())?;
        let mut encoded = encode_logical_slice(&header, &chunks);
        if more {
            encoded.splice(..0, MORE_PAGES.iter().copied());
        }
        Ok(encoded)
    }
    /// Installs this node's part of the catalog in one pass. Local roles go first because they
    /// restore writes. Secondaries fetch their enrollments with one request per primary and
    /// install together in a separate exclusive section.
    /// Members whose copy is complete report it in one request, which lets the leader return
    /// donors and retire them.
    fn install_product_tablets(
        &self,
        control: &SocketControlPlane,
        errors: &mut ErrorLog,
    ) -> Outcome {
        let Ok((me, node)) = self.product_node() else {
            return Outcome::Idle;
        };
        // Detect changes from before selection. ENROLL uses the version after
        // selection so that the peer waits for at least the selected placement.
        let mut selected_at = control.applied_catalog_version();
        let mut assignments = control.assignments(me);
        let mut pass = Pass::default();
        self.install_local_roles(node, &assignments, &mut pass);
        // The WAL gate and first lease renewal can both block. Catch up before
        // queuing ENROLL on unrelated peers. Never restart a completed phase.
        let mut catalog_version = control.applied_catalog_version();
        if catalog_version != selected_at {
            selected_at = catalog_version;
            assignments = control.assignments(me);
            catalog_version = control.applied_catalog_version();
            self.install_local_roles(node, &assignments, &mut pass);
        }
        self.enroll_secondaries(
            control,
            node,
            &assignments,
            selected_at,
            catalog_version,
            &mut pass,
        );
        // A new primary may need the enrollment we just installed. If its
        // placement is already applied, include both in the same heartbeat.
        // Otherwise catch changes that arrive during the enrollment heartbeat.
        let mut applied = control.applied_catalog_version();
        if applied == selected_at && pass.enrollment_pending {
            self.product_heartbeat();
            pass.enrollment_pending = false;
            applied = control.applied_catalog_version();
        }
        if applied != selected_at {
            assignments = control.assignments(me);
            self.install_local_roles(node, &assignments, &mut pass);
        }
        if pass.enrollment_pending {
            // A change unrelated to our primaries still needs the enrollment report.
            self.product_heartbeat();
        }
        if let Ok(product) = self.product() {
            product
                .repair
                .record_installs(&assignments, &pass, Instant::now());
        }
        self.report_coverage(control, me, node, &assignments, &mut pass);
        let handoffs: BTreeSet<_> = assignments
            .iter()
            .filter(|a| a.handoff)
            .map(|a| (a.tablet, a.epoch))
            .collect();
        if let Some(proof) = control.probe_handoffs(&handoffs) {
            let revoked = self.revoke_matching_leases(
                |tablet, epoch| handoffs.contains(&(tablet, epoch)),
                Some(proof),
            );
            // A replacement leader may issue another challenge in response
            // to the confirmation. Retry the exchange with a fresh request.
            if !revoked.is_empty()
                && !Self::announce(
                    control,
                    me,
                    &Departure {
                        leaving: false,
                        revoked,
                        confirmation: None,
                    },
                )
                .is_ok_and(|reply| reply.challenge.is_none())
            {
                pass.retry = true;
            }
        }
        for a in &assignments {
            match pass.failed.remove(&(a.tablet, a.epoch)) {
                Some(error) => errors.log(Some(a.tablet), format!("epoch {}: {error}", a.epoch.0)),
                None => errors.clear(a.tablet),
            }
        }
        pass.log.print();
        if pass.retry {
            Outcome::Retry
        } else {
            Outcome::Idle
        }
    }

    /// Install new primaries and fence former members (`PromoteSecondaryWith` and
    /// `ReconcileStaleReplica`). Safe removals share the secondary enrollment manifest.
    fn install_local_roles(
        &self,
        node: &StorageNode,
        assignments: &[TabletAssignment],
        pass: &mut Pass,
    ) {
        let mut primaries = Vec::new();
        let mut retain = Vec::new();
        for a in assignments {
            if pass.failed.contains_key(&(a.tablet, a.epoch)) {
                continue;
            }
            match (a.assignment, node.fences.get(a.tablet)) {
                (Assignment::Primary, None) => pass.fail(a, "no local replica to serve as primary"),
                (Assignment::Primary, Some(f)) if f.installed_epoch < a.epoch => {
                    primaries.push((a, f.role))
                }
                (Assignment::Donor | Assignment::None, Some(f))
                    if f.fenced_epoch < a.epoch
                        || matches!(f.role, TabletRole::Primary | TabletRole::Secondary) =>
                {
                    retain.push(a);
                }
                _ => {}
            }
        }
        if primaries.is_empty() && retain.is_empty() {
            return;
        }
        let Ok(product) = self.product() else {
            return;
        };
        let stats = &product.repair;
        let mut prepared = BTreeMap::new();
        primaries.retain(|(assignment, role)| {
            if *role == TabletRole::Secondary {
                let seed = node.pool.read().promotion_seed(assignment.tablet);
                if let Some(seed) = seed {
                    let _build = crate::latency::PROMOTION_BUILD.timer();
                    match seed.build() {
                        Ok(ready) => {
                            prepared.insert(assignment.tablet, ready);
                        }
                        Err(error) => {
                            // A rejected build must not immediately repeat under
                            // the exclusive WAL gate. Retry on the next pass.
                            pass.fail(assignment, error);
                            return false;
                        }
                    }
                }
            }
            true
        });
        if primaries.is_empty() && retain.is_empty() {
            return;
        }
        let mut pool = match self.exclusive_pool(node) {
            Ok(pool) => pool,
            Err(e) => {
                let all = primaries.iter().map(|(a, _)| *a).chain(retain);
                for a in all {
                    pass.fail(a, &e);
                }
                return;
            }
        };
        let mut changes = Vec::new();
        let mut members = Vec::new();
        for (a, role) in primaries {
            match role {
                TabletRole::Secondary => changes.push(RoleChange::Promote(a.tablet, a.epoch)),
                TabletRole::Primary => {
                    changes.push(RoleChange::AdvanceIncumbent(a.tablet, a.epoch))
                }
                other => {
                    pass.fail(a, format!("cannot become primary from {}", other.as_str()));
                    continue;
                }
            }
            members.push((a, role));
        }
        let mut demoted = Vec::new();
        for a in retain {
            changes.push(RoleChange::Retain(a.tablet, a.epoch));
            let role = node.fences.get(a.tablet).map(|f| f.role);
            members.push((a, role.unwrap_or(TabletRole::RetainedSource)));
        }
        let mut installed_primary = false;
        let mut promoted = BTreeSet::new();
        let install = crate::latency::ROLE_INSTALL.timer();
        match pool.apply_prepared_role_changes(&changes, prepared) {
            Ok(results) => {
                for ((change, result), (a, role)) in changes.iter().zip(results).zip(members) {
                    if let Err(e) = result {
                        pass.fail(a, e);
                        continue;
                    }
                    match change {
                        RoleChange::Retain(..) => {
                            if role == TabletRole::Primary {
                                demoted.push(a.tablet);
                            }
                            if !matches!(role, TabletRole::RetainedSource | TabletRole::Learner) {
                                RepairStats::bump(&stats.replicas_retained, 1);
                            }
                            pass.log.add("retained copies", a.tablet);
                        }
                        _ => {
                            if matches!(change, RoleChange::Promote(..)) {
                                promoted.insert(a.tablet);
                            }
                            RepairStats::bump(&stats.primaries_installed, 1);
                            installed_primary = true;
                            pass.log.add("primaries", a.tablet);
                        }
                    }
                }
            }
            Err(e) => {
                for (a, _) in members {
                    pass.fail(a, &e);
                }
            }
        }
        if !promoted.is_empty() {
            let mut card = product.cardinality.write();
            card.recover_selected(&pool, |tablet| promoted.contains(&tablet));
            card.on_tablets_promoted(&promoted, self.clock.now_millis());
            product
                .maintenance_backlog
                .update_active_series(card.active_series_total());
        }
        drop(pool);
        drop(install);
        self.forget_product_primaries(demoted);
        if installed_primary {
            self.product_heartbeat();
            pass.enrollment_pending = false;
        }
    }

    /// Enrolls this node as the secondary of every tablet that names it: one `ENROLL` request
    /// per primary, sent in parallel, then one exclusive section that installs them all. A
    /// local copy whose entries are a verified prefix of the primary's history is kept, and
    /// only the range above it is copied later.
    fn enroll_secondaries(
        &self,
        control: &SocketControlPlane,
        node: &StorageNode,
        assignments: &[TabletAssignment],
        selected_at: u64,
        catalog_version: u64,
        pass: &mut Pass,
    ) {
        let mut by_primary: BTreeMap<NodeId, Vec<&TabletAssignment>> = BTreeMap::new();
        for a in assignments.iter().filter(|a| {
            a.assignment == Assignment::Secondary
                && node
                    .fences
                    .get(a.tablet)
                    .is_none_or(|f| f.installed_epoch < a.epoch)
        }) {
            by_primary.entry(a.primary).or_default().push(a);
        }
        // Retired donors are already fenced. Wait until the planned transfer so that
        // removal and the old primary's enrollment share one manifest publication.
        let handing_off = assignments.iter().any(|a| a.handoff);
        let is_retired = |a: &TabletAssignment| a.assignment == Assignment::None && a.pair_covered;
        let mut reclaim: Vec<_> = assignments
            .iter()
            .filter(|a| {
                !handing_off
                    && is_retired(a)
                    && !pass.failed.contains_key(&(a.tablet, a.epoch))
                    && node.fences.get(a.tablet).is_some()
            })
            .collect();
        if by_primary.is_empty() && reclaim.is_empty() {
            return;
        }
        let Ok(product) = self.product() else {
            return;
        };
        // An intervening placement can retire a copy before dispatch or while
        // another primary replies. A later primary or donor may still need the
        // old enrollment, so only a covered pair without us releases the wait.
        let retirements = || {
            let latest = control.assignments(NodeId(product.rpc.id));
            let handing_off = latest.iter().any(|a| a.handoff);
            let retired: BTreeMap<_, _> = latest
                .iter()
                .filter(|a| is_retired(a))
                .map(|a| ((a.group, a.tablet), a.epoch))
                .collect();
            (handing_off, retired)
        };
        if !by_primary.is_empty() && control.applied_catalog_version() != selected_at {
            let (_, retired) = retirements();
            by_primary.retain(|_, tablets| {
                tablets.retain(|a| !retired.contains_key(&(a.group, a.tablet)));
                !tablets.is_empty()
            });
        }
        std::thread::scope(|scope| {
            let (tx, rx) = std::sync::mpsc::channel();
            let calls: Vec<_> = by_primary
                .iter()
                .map(|(&primary, tablets)| {
                    let tx = tx.clone();
                    scope.spawn(move || {
                        let replies =
                            fetch_enrollments(&product.rpc, primary, catalog_version, tablets);
                        let _ = tx.send((primary, replies));
                    })
                })
                .collect();
            drop(tx);
            // Completion order determines only when the batch is ready. Keep
            // primary and request order for the single manifest publication.
            let mut fetched = BTreeMap::new();
            let mut waiting: BTreeSet<_> = by_primary.keys().copied().collect();
            let mut checked_at = selected_at;
            let retired = loop {
                let reply = rx.recv();
                let closed = reply.is_err();
                if let Ok((primary, replies)) = reply {
                    fetched.insert(primary, replies);
                    waiting.remove(&primary);
                }
                let applied = control.applied_catalog_version();
                if !closed && !waiting.is_empty() && applied == checked_at {
                    continue;
                }
                if applied == selected_at {
                    break BTreeMap::new();
                }
                let (handing_off, retired) = retirements();
                if !closed && applied != checked_at {
                    checked_at = applied;
                    waiting = by_primary
                        .iter()
                        .filter_map(|(&id, tablets)| {
                            (!fetched.contains_key(&id)
                                && tablets
                                    .iter()
                                    .any(|a| !retired.contains_key(&(a.group, a.tablet))))
                            .then_some(id)
                        })
                        .collect();
                    if !waiting.is_empty() {
                        continue;
                    }
                }
                // Recheck handoff suppression at publication too. Remove carries
                // only a tablet id, so a reassigned copy must survive.
                reclaim.retain(|a| {
                    !handing_off && retired.get(&(a.group, a.tablet)) == Some(&a.epoch)
                });
                break retired;
            };
            drop(rx);
            let mut ready = Vec::new();
            for (a, enrollment) in fetched.into_values().flatten() {
                if retired.contains_key(&(a.group, a.tablet)) {
                    continue;
                }
                match enrollment {
                    Ok(enrollment) => ready.push((a, enrollment)),
                    Err(e) => pass.fail(a, e),
                }
            }
            self.install_enrollments(node, product, ready, reclaim, pass);
            // Drain obsolete calls outside the WAL gate and before the next pass.
            for call in calls {
                let _ = call.join();
            }
        });
    }

    fn install_enrollments(
        &self,
        node: &StorageNode,
        product: &ProductRuntime,
        ready: Vec<(&TabletAssignment, Enrollment)>,
        reclaim: Vec<&TabletAssignment>,
        pass: &mut Pass,
    ) {
        if ready.is_empty() && reclaim.is_empty() {
            return;
        }
        let mut prepared = Vec::with_capacity(ready.len());
        for (a, enrollment) in ready {
            // The committed assignment already contains the range for this epoch.
            match SlotRange::new(a.slot_start, a.slot_end_inclusive) {
                Ok(slots) => prepared.push((a, enrollment, slots)),
                Err(e) => pass.fail(a, e),
            }
        }
        let mut pool = match self.exclusive_pool(node) {
            Ok(pool) => pool,
            Err(e) => {
                for a in prepared.iter().map(|(a, _, _)| *a).chain(reclaim) {
                    pass.fail(a, &e);
                }
                return;
            }
        };
        let mut changes = Vec::with_capacity(prepared.len());
        let install = crate::latency::ENROLL_INSTALL.timer();
        let mut members = Vec::with_capacity(prepared.len());
        for (a, enrollment, slots) in prepared {
            let role = node.fences.get(a.tablet).map(|f| f.role);
            let cut = enrollment.cut;
            changes.push(Self::enrollment_change(a, role, enrollment, slots));
            members.push((a, role, cut));
        }
        changes.extend(reclaim.iter().map(|a| Ok(CatalogChange::Remove(a.tablet))));
        let mut demoted = Vec::new();
        match changes
            .into_iter()
            .collect::<Result<Vec<_>, _>>()
            .and_then(|changes| pool.apply_catalog_changes_with_report(changes))
        {
            Ok(results) => {
                let mut results = results.into_iter();
                for ((a, role, cut), result) in members.into_iter().zip(&mut results) {
                    match result {
                        Ok(report) => {
                            product.repair.prefix.lock().change(Prefix {
                                tablet: a.tablet.0,
                                epoch: a.epoch.0,
                                previous_prefix: report.previous_prefix.0,
                                cut: Some(cut.0),
                                kept_through: report.kept_through.map(|seq| seq.0),
                                kept_prefix: report.kept_prefix.0,
                                ..Default::default()
                            });
                            if role == Some(TabletRole::Primary) {
                                demoted.push(a.tablet);
                            }
                            let (counter, kind) = if report.kept_through.is_some() {
                                (
                                    &product.repair.enrollments_kept,
                                    "secondaries keeping history",
                                )
                            } else {
                                (&product.repair.enrollments_fresh, "new secondaries")
                            };
                            RepairStats::bump(counter, 1);
                            pass.enrollment_pending = true;
                            pass.log.add(kind, a.tablet);
                        }
                        Err(e) => pass.fail(a, e),
                    }
                }
                for (a, result) in reclaim.into_iter().zip(results) {
                    match result {
                        Ok(report) if report.removed => {
                            product.repair.prefix.lock().change(Prefix {
                                tablet: a.tablet.0,
                                epoch: a.epoch.0,
                                previous_prefix: report.previous_prefix.0,
                                ..Default::default()
                            });
                            RepairStats::bump(&product.repair.replicas_reclaimed, 1);
                            pass.log.add("reclaimed copies", a.tablet);
                        }
                        Ok(_) => {}
                        Err(e) => pass.fail(a, e),
                    }
                }
            }
            Err(e) => {
                for a in members.into_iter().map(|(a, _, _)| a).chain(reclaim) {
                    pass.fail(a, &e);
                }
            }
        }
        drop(pool);
        drop(install);
        self.forget_product_primaries(demoted);
    }

    /// The catalog change that enrolls this node as the secondary of `a`, keeping a local copy
    /// other than a learner when its entries are a verified prefix of the primary's history.
    fn enrollment_change(
        a: &TabletAssignment,
        local: Option<TabletRole>,
        enrollment: Enrollment,
        slot_range: SlotRange,
    ) -> Result<CatalogChange, ContractError> {
        let source = a.sources.first().copied().unwrap_or(a.primary);
        let rejoin = local.filter(|role| *role != TabletRole::Learner).map(|_| {
            Box::new(Rejoin {
                epoch: a.epoch,
                cut: enrollment.cut,
                authoritative: enrollment.lineage.clone(),
                max_local_by_slot: enrollment.max_local_by_slot.clone(),
                retry_ledger: enrollment.retry_ledger.clone(),
                source,
            })
        });
        let coverage = CoverageManifest::new_enrolling_with_backfill(
            a.group,
            a.tablet,
            slot_range,
            a.epoch,
            enrollment.cut,
            Some(CoverageManifest::ALL_TIME),
            source,
        )?;
        let fresh = TabletRegistration::backfilling_secondary(
            a.group,
            a.tablet,
            slot_range,
            a.epoch,
            enrollment.cut,
            enrollment.max_local_by_slot,
            coverage,
        )
        .with_retry_ledger(enrollment.retry_ledger);
        Ok(CatalogChange::Enroll {
            rejoin,
            fresh: Box::new(fresh),
        })
    }

    /// Reports, in one request, every member copy that is complete but not yet verified in the
    /// catalog.
    fn report_coverage(
        &self,
        control: &SocketControlPlane,
        me: NodeId,
        node: &StorageNode,
        assignments: &[TabletAssignment],
        pass: &mut Pass,
    ) {
        let mut reports: Vec<CoverageReport> = {
            let pool = node.pool.read();
            assignments
                .iter()
                .filter(|a| {
                    matches!(a.assignment, Assignment::Primary | Assignment::Secondary)
                        && !a.verified
                })
                .filter_map(|a| {
                    let fence = pool.tablet_fence_state(a.tablet).ok()?;
                    let coverage = pool.tablet_coverage(a.tablet).ok()?;
                    (fence.installed_epoch == a.epoch
                        && fence.fenced_epoch == a.epoch
                        && matches!(fence.role, TabletRole::Primary | TabletRole::Secondary)
                        && coverage.is_fully_caught_up())
                    .then_some(CoverageReport {
                        group: a.group.0,
                        tablet: a.tablet.0,
                        epoch: a.epoch.0,
                        committed: coverage.committed_seq.0,
                    })
                })
                .collect()
        };
        // A healthy joining secondary copies one tablet per page. Report its completed
        // cohort together so reclaiming the old copies costs one manifest per donor.
        let cohort: BTreeSet<_> = assignments
            .iter()
            .filter(|a| a.expansion_copy)
            .map(|a| a.tablet.0)
            .collect();
        if reports
            .iter()
            .filter(|report| cohort.contains(&report.tablet))
            .count()
            < cohort.len()
        {
            reports.retain(|report| !cohort.contains(&report.tablet));
        }
        if reports.is_empty() {
            return;
        }
        if let Err(e) = control.call_leader(peer_rpc::COVERAGE, &reports, || {
            control.leader_coverage(me, &reports)
        }) {
            for a in assignments {
                if reports.iter().any(|r| r.tablet == a.tablet.0) {
                    pass.fail(a, format!("coverage report: {e}"));
                }
            }
        }
    }

    // At most one prefix per blocking backfill pass. Rotate after every
    // attempt, even on failure, and respect backoff across catalog changes.
    fn repair_one_prefix(
        &self,
        node: &StorageNode,
        assignments: &[TabletAssignment],
        budget: &mut CopyBudget,
        errors: &mut ErrorLog,
    ) -> Outcome {
        if budget.retry_prefix_at.is_some_and(|at| Instant::now() < at) {
            return Outcome::Idle;
        }
        let candidate = {
            let pool = node.pool.read();
            assignments
                .iter()
                .filter(|a| {
                    a.assignment == Assignment::Primary
                        && a.secondary.is_some()
                        && pool.tablet_fence_state(a.tablet).is_ok_and(|f| {
                            f.role == TabletRole::Primary
                                && f.installed_epoch == a.epoch
                                && f.fenced_epoch == a.epoch
                                && ((!a.verified && f.committed_seq < a.required)
                                    || (a.verified
                                        && a.pair_covered
                                        && !a.handoff
                                        && f.committed_seq >= a.required
                                        && f.durable_seq > f.committed_seq))
                        })
                })
                .min_by_key(|a| (a.verified, Some(a.tablet) <= budget.last_prefix, a.tablet))
        };
        let Some(a) = candidate else {
            return Outcome::Idle;
        };
        budget.last_prefix = Some(a.tablet);
        match self.repair_primary_prefix(a) {
            Ok(true) => Outcome::More,
            Ok(false) => Outcome::Idle,
            Err(e) => {
                budget.retry_prefix_at = Some(Instant::now() + RECONCILE_INTERVAL);
                errors.log(
                    None,
                    format!(
                        "tablet {} epoch {} prefix: {}",
                        a.tablet.0, a.epoch.0, e.message
                    ),
                );
                Outcome::Retry
            }
        }
    }

    /// Copies one slice for each member that lacks history and may copy now. Returns `More`
    /// while copies remain.
    fn backfill_product_tablets(
        &self,
        control: &SocketControlPlane,
        errors: &mut ErrorLog,
        budget: &mut CopyBudget,
    ) -> Outcome {
        let Ok((me, node)) = self.product_node() else {
            return Outcome::Idle;
        };
        let assignments = control.assignments(me);
        let mut outcome = self.repair_one_prefix(node, &assignments, budget, errors);
        for mut a in assignments {
            let member = matches!(a.assignment, Assignment::Primary | Assignment::Secondary);
            if !member || !a.backfill || a.verified {
                continue;
            }
            if node.pool.read().identity_paused() {
                return Outcome::Retry;
            }
            let installed = node.fences.get(a.tablet).is_some_and(|f| {
                f.installed_epoch == a.epoch
                    && f.fenced_epoch == a.epoch
                    && matches!(f.role, TabletRole::Primary | TabletRole::Secondary)
            });
            if !installed {
                continue;
            }
            if budget.defer_unavailable(&mut a.sources, Instant::now()) {
                // No request was made. Preserve the last error and its timestamp.
                outcome = outcome.max(Outcome::Retry);
                continue;
            }
            match self.backfill(node, &a, budget) {
                Ok(Outcome::Retry) => return Outcome::Retry,
                Ok(progress) => {
                    errors.clear(a.tablet);
                    outcome = outcome.max(progress);
                }
                Err(e) => {
                    errors.log(Some(a.tablet), format!("epoch {}: {e}", a.epoch.0));
                    outcome = outcome.max(Outcome::Retry);
                }
            }
        }
        outcome
    }

    /// Copies one slice of the history this member lacks. Each slice installs atomically and
    /// durably shrinks the pending range, so a restart resumes where it stopped.
    fn backfill(
        &self,
        node: &StorageNode,
        a: &TabletAssignment,
        budget: &mut CopyBudget,
    ) -> Result<Outcome, String> {
        let product = self.product().map_err(|e| e.message)?;
        let Some((seqs, window, cursor, context)) = ({
            let pool = node.pool.read();
            let cov = pool.tablet_coverage(a.tablet).map_err(|e| e.to_string())?;
            let pending = cov.pending_seq_ranges();
            // Pending time windows apply to every pending range together, so ask for one span
            // that covers them all; rows this replica already holds arrive again and dedupe.
            match (pending.first(), pending.last()) {
                (Some(first), Some(last)) => Some((
                    SeqRange::new(first.start, last.end_inclusive).map_err(|e| e.to_string())?,
                    cov.pending_time_ranges()
                        .first()
                        .copied()
                        .unwrap_or(CoverageManifest::ALL_TIME),
                    cov.backfill_cursor(),
                    CopyContext {
                        prefix: product
                            .repair
                            .prefix
                            .lock()
                            .latest
                            .get(&a.tablet.0)
                            .copied(),
                        covered: cov.covered_seqs().to_vec(),
                        pending: pending.to_vec(),
                    },
                )),
                _ => None,
            }
        }) else {
            return Ok(Outcome::Idle);
        };
        let request = BackfillRequest {
            group: a.group,
            tablet: a.tablet,
            epoch: a.epoch,
            seq_start: seqs.start,
            seq_end: seqs.end_inclusive,
            min_ts: window.min_ts,
            max_ts: window.max_ts,
            max_rows: SLICE_ROWS,
            cursor,
        };
        let mut failures = Vec::new();
        let mut sources = BTreeMap::new();
        for &source in &a.sources {
            let copied = {
                let _copy = crate::latency::COPY.timer();
                self.copy_slice(product, node, source, a, &request, &context)
            };
            match copied {
                Ok((bytes, progress)) => {
                    budget.spend(bytes);
                    return Ok(progress);
                }
                Err((stage, error)) => {
                    budget.source_failed(source, stage, Instant::now());
                    sources.insert(source.0, stage);
                    failures.push(format!("backfill from node {}: {error}", source.0));
                }
            }
        }
        *product.repair.last_backfill_failure.lock() = Some(BackfillFailure {
            timestamp_ms: unix_millis(),
            tablet: a.tablet.0,
            sources,
        });
        Err(if failures.is_empty() {
            "no backfill source".into()
        } else {
            failures.join("; ")
        })
    }

    fn copy_slice(
        &self,
        product: &ProductRuntime,
        node: &StorageNode,
        source: NodeId,
        a: &TabletAssignment,
        request: &BackfillRequest,
        context: &CopyContext,
    ) -> Result<(usize, Outcome), (&'static str, String)> {
        let reply = product
            .rpc
            .call_reply_bytes(source.0, peer_rpc::BACKFILL, request)
            .map_err(|error| ("rpc", error.to_string()))?;
        let stats = &product.repair;
        let mut measured = Page {
            tablet: a.tablet.0,
            epoch: a.epoch.0,
            reply_bytes: reply.len() as u64,
            ..Default::default()
        };
        let (header, chunks, has_more) = decode_backfill_reply(stats, &reply, |origin, bytes| {
            measured.observe(context, origin.tablet_seq, bytes);
        })?;
        let got = header.selector.time_range;
        if header.selector.seq_range.start != request.seq_start
            || header.selector.seq_range.end_inclusive != request.seq_end
            || header.selector.scope_group != a.group
            || header.selector.scope_filter.is_some()
            || header.selector.tablet_id != a.tablet
            || got.min_ts != request.min_ts
            || got.max_ts > request.max_ts
            || request.cursor.is_some_and(|cursor| cursor.window != got)
        {
            return Err((
                "selector",
                "backfill reply does not match the request".into(),
            ));
        }
        // Part files are written without the pool lock; only the manifest is published under it.
        let writer = self
            .pool_between_maintenance(node)
            .map_err(|error| ("prepare", error))?
            .slice_part_writer(a.tablet, a.epoch, &chunks)
            .map_err(|error| ("prepare", error.to_string()))?;
        let staged = writer
            .write_backfill_page(&header, &chunks, request.cursor, has_more)
            .map_err(|error| ("write", error.to_string()))?;
        let mut pool = match self.exclusive_pool(node) {
            Ok(pool) => pool,
            Err(error) => {
                staged.discard(&RealFs::default());
                return Err(("publish", error));
            }
        };
        let current = pool
            .tablet_fence_state(a.tablet)
            .map(|f| f.installed_epoch == a.epoch);
        if !matches!(current, Ok(true)) {
            staged.discard(&RealFs::default());
            return Err(("epoch", "epoch changed during backfill".into()));
        }
        let _publish = crate::latency::PAGE_INSTALL.timer();
        if pool
            .try_install_backfill_page(&header, &chunks, staged, request.cursor, has_more)
            .map_err(|error| ("publish", error.to_string()))?
            .is_none()
        {
            // The page arrived before local admission closed. Charge the bytes
            // without advancing coverage or penalizing the healthy source.
            return Ok((reply.len(), Outcome::Retry));
        }
        stats.prefix.lock().installed(measured);
        drop(pool);
        RepairStats::bump(&stats.backfill_slices, 1);
        RepairStats::bump(
            &stats.backfill_rows,
            chunks.iter().map(|c| c.samples.len() as u64).sum(),
        );
        RepairStats::bump(&stats.backfill_bytes, reply.len() as u64);
        stats
            .last_backfill_success_ms
            .store(unix_millis(), Ordering::Relaxed);
        Ok((reply.len(), Outcome::More))
    }

    /// The pool write lock with no WAL group or maintenance step in flight, for role and catalog
    /// changes, which publish state the WAL path would otherwise overwrite. New WAL groups wait
    /// while it is held, and online maintenance skips its steps while it is wanted.
    pub(super) fn exclusive_pool<'a>(
        &self,
        node: &'a StorageNode,
    ) -> Result<ExclusivePool<'a>, String> {
        let _waiting_time = crate::latency::REPAIR_WAIT.timer();
        let waiting = Waiting::new(&node.exclusive_waiting);
        let deadline = Instant::now() + EXCLUSIVE_WAIT;
        loop {
            let gate = node.wal_gate.write();
            let pool = node.pool.write();
            check_product_storage_health(&pool).map_err(|e| e.message)?;
            if !pool.exclusive_busy() {
                return Ok(ExclusivePool {
                    pool,
                    _gate: gate,
                    _waiting: waiting,
                });
            }
            drop(pool);
            drop(gate);
            if Instant::now() >= deadline {
                return Err("storage stayed busy".into());
            }
            std::thread::sleep(Duration::from_millis(2));
        }
    }

    /// The pool write lock while no online maintenance step holds part ids. WAL groups continue.
    fn pool_between_maintenance<'a>(&self, node: &'a StorageNode) -> Result<PoolGuard<'a>, String> {
        let _waiting = Waiting::new(&node.exclusive_waiting);
        let deadline = Instant::now() + EXCLUSIVE_WAIT;
        loop {
            let pool = node.pool.write();
            check_product_storage_health(&pool).map_err(|e| e.message)?;
            if !pool.maintenance_running() {
                return Ok(pool);
            }
            drop(pool);
            if Instant::now() >= deadline {
                return Err("storage maintenance stayed busy".into());
            }
            std::thread::sleep(Duration::from_millis(2));
        }
    }

    fn forget_product_primaries(&self, tablets: Vec<TabletId>) {
        if tablets.is_empty() {
            return;
        }
        if let Some(product) = &self.product {
            let mut card = product.cardinality.write();
            card.forget_tablets(&tablets.into_iter().collect());
            product
                .maintenance_backlog
                .update_active_series(card.active_series_total());
        }
    }

    fn announce(
        control: &SocketControlPlane,
        me: NodeId,
        departure: &Departure,
    ) -> Result<DepartureReply, ControlPlaneError> {
        let send = |request: &Departure| {
            control.call_leader(peer_rpc::DEPART, request, || {
                control.leader_departure(me, request)
            })
        };
        let reply = send(departure)?;
        if !departure.revoked.is_empty() && reply.challenge.is_some() {
            // Only this process, in this call after irreversible local
            // revocation, may confirm. A retry starts a new exchange.
            return send(&Departure {
                confirmation: reply.challenge,
                ..departure.clone()
            });
        }
        Ok(reply)
    }

    /// Planned shutdown, TLA+ `PlannedRevokePrimaryLease` then `PlannedPrimaryHandoff`. The node
    /// announces that it is leaving and keeps serving until the leader can reconfigure; then it
    /// revokes its primary leases, lists them, and waits until the leader has moved every tablet
    /// that needs this node. Returns how long it took.
    pub(crate) async fn depart(self: &Arc<Self>, control: &Arc<SocketControlPlane>) -> Duration {
        let started = Instant::now();
        let Ok((me, _)) = self.product_node() else {
            return Duration::ZERO;
        };
        control.begin_departure();
        let call = |departure: Departure| {
            let control = control.clone();
            tokio::task::spawn_blocking(move || Self::announce(&control, me, &departure))
        };
        let needed = || {
            control
                .assignments(me)
                .iter()
                .any(|a| matches!(a.assignment, Assignment::Primary | Assignment::Secondary))
        };
        // A node whose tablets have nowhere to go, for example because the other nodes stop
        // too, keeps its leases and leaves at once; failure detection handles the rest.
        let mut movable = true;
        while started.elapsed() < DEPARTURE_WAIT {
            let reply = call(Departure {
                leaving: true,
                revoked: Vec::new(),
                confirmation: None,
            })
            .await;
            if let Ok(Ok(reply)) = reply {
                movable = reply.movable;
                if reply.ready || !movable {
                    break;
                }
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        if movable {
            let departure = Departure {
                leaving: true,
                revoked: self.revoke_primary_leases(),
                confirmation: None,
            };
            let mut sent: Option<Instant> = None;
            while movable && needed() && started.elapsed() < DEPARTURE_WAIT {
                if sent.is_none_or(|at| at.elapsed() >= DEPARTURE_RESEND) {
                    sent = Some(Instant::now());
                    if let Ok(Ok(reply)) = call(departure.clone()).await {
                        movable = reply.movable;
                    }
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        }
        let took = started.elapsed();
        if let Ok(product) = self.product() {
            product
                .repair
                .last_departure_ms
                .store(took.as_millis() as u64, Ordering::Relaxed);
        }
        took
    }

    /// Revokes every local primary lease for good: this process never serves those epochs again.
    fn revoke_primary_leases(&self) -> Vec<(u32, u64, u64)> {
        self.revoke_matching_leases(|_, _| true, None)
    }

    fn revoke_matching_leases(
        &self,
        selected: impl Fn(TabletId, Epoch) -> bool,
        handoff: Option<HandoffProof<'_>>,
    ) -> Vec<(u32, u64, u64)> {
        let Ok((_, node)) = self.product_node() else {
            return Vec::new();
        };
        let mut leases = node.leases.write();
        let candidates: Vec<_> = node
            .fences
            .watermarks()
            .into_iter()
            .filter_map(|(_, tid, _)| {
                let fence = node.fences.get(tid)?;
                (fence.role == TabletRole::Primary && selected(tid, fence.installed_epoch))
                    .then_some((fence.scope_group, tid, fence.installed_epoch))
            })
            .collect();
        // Decide once under the lease write lock, after any wait for leases
        // or fences. The catalog read ends before mutating the lease map.
        if candidates.is_empty() || handoff.is_some_and(|proof| !proof.current(&candidates)) {
            return Vec::new();
        }
        candidates
            .into_iter()
            .map(|(group, tid, epoch)| {
                leases
                    .entry(tid)
                    .or_insert_with(|| {
                        MonotonicReadLease::new(tid, epoch, LeaseTimingConfig::default())
                            .expect("valid tablet lease")
                    })
                    .revoke(epoch);
                (group.0, tid.0, epoch.0)
            })
            .collect()
    }

    /// Tells the leader this node is serving again. Returns whether a leader heard it.
    pub(crate) fn announce_return(&self, control: &SocketControlPlane) -> bool {
        if control.is_departing() {
            return false;
        }
        let Ok((me, _)) = self.product_node() else {
            return true;
        };
        Self::announce(control, me, &Departure::default()).is_ok()
    }
}

#[cfg(test)]
mod install_tests {
    use super::*;
    use crate::control_plane::disk_watermarks::LocalDiskState;
    use crate::control_plane::repair::DEFAULT_DEAD_NODE_DELAY_NS;
    use crate::control_plane::CpRetainedDonor;

    fn open(
        root: &Path,
        rpc: PeerRpc,
        control: &Arc<SocketControlPlane>,
        clock: &Arc<SystemMonoClock>,
        specs: &[InitialTabletSpec],
    ) -> Arc<ClusterRuntime> {
        let config = ClusterRuntimeConfig::new(root);
        let cardinality =
            cardinality::PrimaryCardinality::new(config.quota_limits, Default::default(), None);
        let product = ProductRuntime {
            cluster_name: "repair".into(),
            rpc,
            generation: "first".into(),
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
            _dir_lock: None,
        };
        ClusterRuntime::open_product(
            config,
            NodeRole::All,
            control.clone(),
            clock.clone(),
            product,
            specs,
            false,
        )
        .unwrap()
    }

    fn open_control(
        root: &Path,
        id: u64,
        voter: SocketAddr,
        clock: &Arc<SystemMonoClock>,
    ) -> Arc<SocketControlPlane> {
        SocketControlPlane::open(
            PeerRpc::for_test(id, Arc::new(BTreeMap::from([(1, voter)]))),
            clock.clone(),
            root.join(format!("raft-{id}.json")),
            false,
            BTreeMap::new(),
            DEFAULT_DEAD_NODE_DELAY_NS,
            LocalDiskState::new(root.to_owned(), Default::default()),
        )
        .unwrap()
    }

    async fn bootstrap(
        control: &SocketControlPlane,
        clock: &SystemMonoClock,
    ) -> Vec<InitialTabletSpec> {
        control.initialize_genesis_voter().await.unwrap();
        let specs = build_uniform_shared_specs(3, 8).unwrap();
        tokio::time::timeout(Duration::from_secs(5), async {
            while control.assignments(NodeId(1)).is_empty() {
                control.bootstrap_catalog_if_needed(&specs);
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();
        let silence = control.voter.silence_window_remaining_ns(clock.now());
        clock.floor_ns.fetch_add(silence, Ordering::SeqCst);
        specs
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn handoff_rechecks_the_proven_catalog_before_revoking_local_leases() {
        use crate::control_plane::disk_watermarks::DiskUsageReport;
        use crate::control_plane::{CpRequest, StorageExpansion};

        let root = tempfile::tempdir().unwrap();
        let source = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let target = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let a = source.local_addr().unwrap();
        let b = target.local_addr().unwrap();
        let clock = Arc::new(SystemMonoClock::new());
        let control = open_control(root.path(), 1, a, &clock);
        let peer = open_control(root.path(), 2, a, &clock);
        let specs = bootstrap(&control, &clock).await;
        control
            .voter
            .propose(CpRequest::BeginRebalance {
                version: control.applied_catalog_version(),
                plan: StorageExpansion {
                    node: 2,
                    primaries: BTreeSet::from([1, 4]),
                    secondaries: BTreeSet::new(),
                },
            })
            .unwrap();
        let rpc = PeerRpc::for_test(
            1,
            Arc::new(BTreeMap::from([
                (1, a),
                (2, b),
                (3, ([127, 0, 0, 1], 1).into()),
            ])),
        );
        let local = open(root.path(), rpc.clone(), &control, &clock, &specs);
        let remote = open(root.path(), rpc.with_id(2), &peer, &clock, &specs);
        let (me, node) = local.product_node().unwrap();
        local.renew_node_leases(me, node).unwrap();
        let before = node.leases.read().clone();
        assert!(before[&TabletId(1)].expires_at().is_some());
        assert!(before[&TabletId(4)].expires_at().is_some());

        // Both directions use the real Data lane. Change local eligibility
        // after the learner has answered the last reverse challenge.
        let replies = Arc::new(AtomicU64::new(0));
        let server = tokio::spawn(rpc.clone().serve(source, {
            let local = local.clone();
            move |from, method, body| {
                let reply = local.receive_product_rpc(from, method, &body);
                async move { reply }
            }
        }));
        let learner = tokio::spawn(rpc.with_id(2).serve(target, {
            let peer = peer.clone();
            let replies = replies.clone();
            let control = control.clone();
            let clock = clock.clone();
            move |from, method, body| {
                let peer = peer.clone();
                let remote = remote.clone();
                let replies = replies.clone();
                let control = control.clone();
                let clock = clock.clone();
                async move {
                    if peer_rpc::is_raft_method(method) {
                        return peer.receive_raft(from, method, &body).await;
                    }
                    if method != peer_rpc::STATUS {
                        return remote.receive_product_rpc(from, method, &body);
                    }
                    tokio::task::spawn_blocking(move || {
                        let reply = peer.data_status(from, &body).unwrap();
                        assert!(reply["data_proof"].is_object());
                        if replies.fetch_add(1, Ordering::SeqCst) == 1 {
                            control.voter.disk_watermarks.record(
                                NodeId(2),
                                clock.now(),
                                DiskUsageReport {
                                    total_bytes: 100,
                                    available_bytes: 1,
                                },
                            );
                        }
                        peer_rpc::reply(Ok(reply)).map_err(|e| e.to_string())
                    })
                    .await
                    .unwrap()
                }
            }
        }));
        control.add_handoff_test_learner(2, b).await;
        let sync = || {
            let log = control.voter.ensure_linearizable_leader().unwrap();
            peer.wait_applied_log(log, Instant::now() + Duration::from_secs(5))
                .unwrap();
        };
        sync();
        let version = control.applied_catalog_version();
        assert_eq!(
            local.install_product_tablets(&control, &mut ErrorLog::default()),
            Outcome::Idle
        );
        assert_eq!(replies.load(Ordering::SeqCst), 2);
        assert_eq!(control.applied_catalog_version(), version);
        assert_eq!(*node.leases.read(), before);
        control.voter.disk_watermarks.record(
            NodeId(2),
            clock.now(),
            DiskUsageReport {
                total_bytes: 100,
                available_bytes: 90,
            },
        );

        // Both challenges passed. An unrelated Raft publication leaves the
        // same handoffs, roles and installed epochs, but invalidates the pass.
        let handoffs = BTreeSet::from([1, 4].map(|id| (TabletId(id), Epoch(1))));
        let selected = |tid, epoch| handoffs.contains(&(tid, epoch));
        let stale = control.probe_handoffs(&handoffs).unwrap();
        control
            .voter
            .propose(CpRequest::EnsureRouteKey {
                route_key: "tenant-a".into(),
                shared_k: None,
            })
            .unwrap();
        assert!(control.applied_catalog_version() > version);
        assert_eq!(
            control.assignments(me).iter().filter(|a| a.handoff).count(),
            2
        );
        assert!(local
            .revoke_matching_leases(selected, Some(stale))
            .is_empty());
        assert_eq!(*node.leases.read(), before);

        // The catalog can also move one primary before storage installs
        // that epoch. Do not reuse the old batch for the remaining member.
        sync();
        let stale = control.probe_handoffs(&handoffs).unwrap();
        clock.floor_ns.fetch_add(
            LeaseTimingConfig::default().planned_switch_lease_wait_ns(),
            Ordering::SeqCst,
        );
        control
            .voter
            .failover_tablet_unplanned(
                ScopeGroupId::SHARED,
                TabletId(1),
                NodeId(2),
                Some(NodeId(3)),
                TabletSeq::ZERO,
                None,
                Some(NodeId(2)),
                None,
                clock.now(),
            )
            .unwrap();
        assert_eq!(
            node.fences.get(TabletId(1)).unwrap().role,
            TabletRole::Primary
        );
        assert!(local
            .revoke_matching_leases(selected, Some(stale))
            .is_empty());
        assert_eq!(*node.leases.read(), before);

        // A fresh pass can revoke the remaining tablet with its new proof.
        sync();
        local.renew_node_leases(me, node).unwrap();
        assert!(node.leases.read()[&TabletId(4)].expires_at().is_some());
        assert_eq!(
            local.install_product_tablets(&control, &mut ErrorLog::default()),
            Outcome::Idle
        );
        assert_eq!(replies.load(Ordering::SeqCst), 8);
        assert!(matches!(
            node.leases.read()[&TabletId(4)].check_before_read(
                Epoch(1),
                TabletSeq::ZERO,
                None,
                clock.as_ref()
            ),
            Err(ContractError::LeaseRevoked { .. })
        ));
        assert!(node.leases.read()[&TabletId(7)].expires_at().is_some());
        server.abort();
        learner.abort();
    }

    async fn enrollment_rpc(addr: SocketAddr) -> (PeerRpc, tokio::net::TcpListener) {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let peers = Arc::new(BTreeMap::from([
            (1, addr),
            (2, listener.local_addr().unwrap()),
            (3, addr),
        ]));
        (PeerRpc::for_test(1, peers), listener)
    }

    fn reconfigure(
        control: &SocketControlPlane,
        clock: &SystemMonoClock,
        tid: u64,
        primary: u64,
        secondary: u64,
        donor: Option<u64>,
    ) -> (Epoch, u64) {
        control
            .voter
            .failover_tablet_unplanned(
                ScopeGroupId::SHARED,
                TabletId(tid),
                NodeId(primary),
                Some(NodeId(secondary)),
                TabletSeq::ZERO,
                None,
                Some(NodeId(primary)),
                donor.map(|node_id| CpRetainedDonor {
                    node_id,
                    max_donatable_seq: 0,
                    covered_time_bounds: None,
                    is_migration_source: false,
                    from_seq: 1,
                }),
                clock.now(),
            )
            .unwrap()
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn epoch_applied_during_renewal_installs_before_unrelated_enrollment() {
        // One metadata voter, three storage placements, two real RF=2 stores.
        let root = tempfile::tempdir().unwrap();
        let addr: SocketAddr = ([127, 0, 0, 1], 1).into();
        let clock = Arc::new(SystemMonoClock::new());
        let control = open_control(root.path(), 1, addr, &clock);
        let mut specs = bootstrap(&control, &clock).await;
        let (rpc, listener) = enrollment_rpc(addr).await;
        let local = open(root.path(), rpc.clone(), &control, &clock, &specs);
        let (me, node) = local.product_node().unwrap();
        local.renew_node_leases(me, node).unwrap();
        let revoked = local.revoke_matching_leases(|tid, _| matches!(tid.0, 4 | 7), None);
        assert_eq!(revoked.len(), 2);
        ClusterRuntime::announce(
            &control,
            me,
            &Departure {
                revoked,
                ..Default::default()
            },
        )
        .unwrap();

        let group = ScopeGroupId::SHARED;
        reconfigure(&control, &clock, 1, 1, 2, None);
        reconfigure(&control, &clock, 2, 2, 1, Some(3));
        let observed = Arc::new(Mutex::new(Vec::new()));

        // The first durable install pins the old selection. Hold its heartbeat
        // until a revoked primary has a new epoch and another copy must retire.
        let (version, source) = std::thread::scope(|scope| {
            let renewal = node.renewal.lock();
            let pass =
                scope.spawn(|| local.install_product_tablets(&control, &mut ErrorLog::default()));
            let deadline = Instant::now() + Duration::from_secs(5);
            while node.fences.get(TabletId(1)).unwrap().installed_epoch != Epoch(2)
                || node.exclusive_waiting.load(Ordering::Acquire) != 0
            {
                assert!(Instant::now() < deadline);
                std::thread::sleep(Duration::from_millis(1));
            }
            reconfigure(&control, &clock, 3, 3, 2, Some(1));
            reconfigure(&control, &clock, 5, 2, 1, None);
            let (epoch, version) = reconfigure(&control, &clock, 4, 1, 2, None);
            assert_eq!(epoch, Epoch(2));

            // Node 2 opens the empty tablets at the newly committed placement.
            for spec in &mut specs[..4] {
                spec.epoch = epoch;
            }
            specs[1].secondary = Some(me);
            specs[2].secondary = Some(NodeId(2));
            let source = open(root.path(), rpc.with_id(2), &control, &clock, &specs);
            let server = tokio::spawn(rpc.with_id(2).serve(listener, {
                let observed = observed.clone();
                let control = control.clone();
                let local = local.clone();
                let source = source.clone();
                move |from, method, body| {
                    assert_eq!((from, method), (1, peer_rpc::ENROLL));
                    let req: EnrollRequest = parse(&body).unwrap();
                    let (_, node) = local.product_node().unwrap();
                    let fence = node.fences.get(TabletId(4)).unwrap();
                    observed
                        .lock()
                        .push((req.catalog_version, req.tablets, fence.installed_epoch));
                    let reply = source.receive_enroll(&control, &body);
                    async move { reply }
                }
            }));
            // The second selection groups 2 and 5 on the same primary. While
            // its WAL install waits, 5 leaves and no longer belongs in ENROLL.
            let wal = node.wal_gate.read();
            drop(renewal);
            while node.exclusive_waiting.load(Ordering::Acquire) == 0 {
                assert!(Instant::now() < deadline);
                std::thread::sleep(Duration::from_millis(1));
            }
            reconfigure(&control, &clock, 5, 2, 3, None);
            drop(wal);
            assert_eq!(pass.join().unwrap(), Outcome::Idle);
            server.abort();
            (version, source)
        });
        assert_eq!(
            *observed.lock(),
            [(version, vec![(group, TabletId(2), Epoch(2))], Epoch(2))]
        );
        assert!(node.fences.get(TabletId(5)).is_none());
        let leases = node.leases.read();
        assert_eq!(leases[&TabletId(4)].epoch(), Epoch(2));
        assert!(leases[&TabletId(4)].expires_at().is_some());
        assert_eq!(leases[&TabletId(7)].expires_at(), None);
        drop(leases);
        let enrolled = node.fences.get(TabletId(2)).unwrap();
        assert_eq!(
            (enrolled.role, enrolled.installed_epoch),
            (TabletRole::Secondary, Epoch(2))
        );
        let donor = node.fences.get(TabletId(3)).unwrap();
        assert_eq!(
            (donor.role, donor.fenced_epoch),
            (TabletRole::RetainedSource, Epoch(2))
        );
        let retire = |tid, donor| {
            control
                .voter
                .retire_retained_donor(group, TabletId(tid), NodeId(donor))
        };
        // Only tablet 2's new member reported coverage in this pass.
        retire(2, 3).unwrap();
        assert!(matches!(
            retire(3, 1),
            Err(ControlPlaneError::InvalidMutation(reason)) if reason.contains("dual-covered")
        ));
        let (peer, remote) = source.product_node().unwrap();
        source.report_coverage(
            &control,
            peer,
            remote,
            &control.assignments(peer),
            &mut Pass::default(),
        );
        retire(3, 1).unwrap();
        assert_eq!(
            local.install_product_tablets(&control, &mut ErrorLog::default()),
            Outcome::Idle
        );
        assert!(node.fences.get(TabletId(3)).is_none());
        assert!(node.fences.get(TabletId(2)).is_some());
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn handoff_publishes_before_a_retired_enrollment_returns() {
        use tokio::net::TcpListener;
        use tokio::sync::Notify;

        let root = tempfile::tempdir().unwrap();
        let first = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let second = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let third = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = first.local_addr().unwrap();
        let rpc = PeerRpc::for_test(
            1,
            Arc::new(BTreeMap::from([
                (1, addr),
                (2, second.local_addr().unwrap()),
                (3, third.local_addr().unwrap()),
            ])),
        );
        let clock = Arc::new(SystemMonoClock::new());
        let control = open_control(root.path(), 1, addr, &clock);
        let specs = bootstrap(&control, &clock).await;
        let local = open(root.path(), rpc.clone(), &control, &clock, &specs);
        let new = open(root.path(), rpc.with_id(2), &control, &clock, &specs);
        let other = open(root.path(), rpc.with_id(3), &control, &clock, &specs);
        let (me, node) = local.product_node().unwrap();
        local.renew_node_leases(me, node).unwrap();
        let revoked = local.revoke_primary_leases();
        assert_eq!(revoked.len(), 3);
        ClusterRuntime::announce(
            &control,
            me,
            &Departure {
                revoked,
                ..Default::default()
            },
        )
        .unwrap();
        for tid in [1, 4, 7] {
            reconfigure(&control, &clock, tid, 2, 1, None);
        }
        reconfigure(&control, &clock, 2, 3, 1, Some(2));
        reconfigure(&control, &clock, 6, 3, 2, None);
        for runtime in [&new, &other] {
            let (id, storage) = runtime.product_node().unwrap();
            let mut pass = Pass::default();
            runtime.install_local_roles(storage, &control.assignments(id), &mut pass);
            assert!(pass.failed.is_empty(), "{:?}", pass.failed);
        }

        let replica = tokio::spawn(rpc.clone().serve(first, {
            let local = Arc::downgrade(&local);
            move |from, method, body| {
                let reply = local
                    .upgrade()
                    .unwrap()
                    .receive_product_rpc(from, method, &body);
                async move { reply }
            }
        }));
        let (seen, requests) = std::sync::mpsc::channel();
        let release = Arc::new(Notify::new());
        let late = Arc::new(Notify::new());
        let primary = tokio::spawn(rpc.with_id(2).serve(second, {
            let seen = seen.clone();
            let release = release.clone();
            let new = new.clone();
            let control = control.clone();
            move |from, method, body| {
                assert_eq!((from, method), (1, peer_rpc::ENROLL));
                let req: EnrollRequest = parse(&body).unwrap();
                let wait = req.tablets[0].2 == Epoch(2);
                seen.send((2, req.tablets)).unwrap();
                let (release, new, control) = (release.clone(), new.clone(), control.clone());
                async move {
                    if wait {
                        release.notified().await;
                    }
                    new.receive_enroll(&control, &body)
                }
            }
        }));
        let former = tokio::spawn(rpc.with_id(3).serve(third, {
            let late = late.clone();
            let other = other.clone();
            let control = control.clone();
            move |from, method, body| {
                assert_eq!(method, peer_rpc::ENROLL);
                let reply = other.receive_enroll(&control, &body).unwrap();
                let req: EnrollRequest = parse(&body).unwrap();
                let wait = from == 1 && req.tablets[0].1 == TabletId(2);
                if from == 1 {
                    assert!(decode_enrollments(&reply, 1).unwrap()[0].is_ok());
                    seen.send((3, req.tablets)).unwrap();
                }
                let late = late.clone();
                async move {
                    if wait {
                        late.notified().await;
                    }
                    Ok(reply)
                }
            }
        }));
        let group = ScopeGroupId::SHARED;
        let series = |tid: u64| {
            SeriesId::encode(SlotId(specs[tid as usize - 1].slot_range.start), 1).unwrap()
        };
        let frame = |tid, epoch| {
            let series_id = series(tid);
            let origin = OriginSeq::new(Epoch(epoch), TabletSeq::FIRST, 0);
            ReplicateWrite {
                group,
                tablet: TabletId(tid),
                epoch: Epoch(epoch),
                scope: ScopeId::DEFAULT,
                seq: TabletSeq::FIRST,
                id: SubBatchId(tid.into()),
                digest: [tid as u8; 32],
                definitions: vec![SeriesDef::new(
                    ScopeId::DEFAULT,
                    series_id,
                    vec![CanonicalLabel::new("__name__", "handoff").unwrap()],
                    origin,
                )
                .unwrap()],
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
        let sender = rpc.with_id(2);
        let replicate = || {
            let body =
                wire::encode_replicate_writes(&[&frame(1, 1), &frame(1, 2), &frame(7, 3)], 1 << 20)
                    .unwrap();
            let replies: Vec<DurableReplica> =
                sender.call_raw(1, peer_rpc::REPLICATE, &body).unwrap();
            replies
                .into_iter()
                .map(|r| (r.epoch.0, r.durable.0, r.committed.0))
                .collect::<Vec<_>>()
        };
        let before = node.pool.read().manifest_seq();
        let request = |tid| (group, TabletId(tid), Epoch(2));
        std::thread::scope(|scope| {
            let deadline = Instant::now() + Duration::from_secs(3);
            let install =
                scope.spawn(|| local.install_product_tablets(&control, &mut ErrorLog::default()));
            let observed: BTreeMap<_, _> = (0..2)
                .map(|_| requests.recv_timeout(Duration::from_secs(3)).unwrap())
                .collect();
            assert_eq!(observed[&2], [1, 4, 7].map(request));
            assert_eq!(observed[&3], [request(2)]);
            assert_eq!(replicate(), [(1, 0, 0), (2, 0, 0), (3, 0, 0)]);

            // 7 advances past the request. 2 returns to its donor, which must
            // enroll and report coverage before 1 can retire from that pair.
            reconfigure(&control, &clock, 7, 2, 1, None);
            reconfigure(&control, &clock, 2, 3, 2, Some(1));
            reconfigure(&control, &clock, 3, 3, 1, None);
            for runtime in [&other, &new] {
                assert_eq!(
                    runtime.install_product_tablets(&control, &mut ErrorLog::default()),
                    Outcome::Idle
                );
            }
            control
                .voter
                .retire_retained_donor(group, TabletId(2), me)
                .unwrap();
            let wal = node.wal_gate.read();
            release.notify_one();
            while node.exclusive_waiting.load(Ordering::Acquire) == 0 {
                assert!(Instant::now() < deadline);
                std::thread::sleep(Duration::from_millis(1));
            }
            assert_eq!(node.pool.read().manifest_seq(), before);
            drop(wal);
            while node.fences.get(TabletId(1)).unwrap().installed_epoch != Epoch(2) {
                assert!(Instant::now() < deadline);
                std::thread::sleep(Duration::from_millis(1));
            }
            assert!(!install.is_finished());
            assert_eq!(replicate(), [(1, 0, 0), (2, 1, 1), (3, 0, 0)]);
            assert_eq!(node.pool.read().manifest_seq(), before + 1);
            assert!(node.fences.get(TabletId(6)).is_none());
            assert_eq!(
                node.fences.get(TabletId(7)).unwrap().installed_epoch,
                Epoch(1)
            );
            late.notify_one();
            assert_eq!(install.join().unwrap(), Outcome::Retry);
        });
        assert!(node.fences.get(TabletId(2)).is_none());
        let prefix = &local.product().unwrap().repair.prefix;
        let changes = || {
            prefix
                .lock()
                .recent
                .iter()
                .map(|event| match event {
                    RepairEvent::Change(p) => (p.tablet, p.epoch),
                    RepairEvent::Page(_) => panic!("unexpected backfill"),
                })
                .collect::<Vec<_>>()
        };
        assert_eq!(changes(), [(1, 2), (4, 2), (6, 2)]);
        for tid in [1, 4, 7] {
            assert!(matches!(
                node.leases.read()[&TabletId(tid)].check_before_read(
                    Epoch(1),
                    TabletSeq::ZERO,
                    None,
                    clock.as_ref()
                ),
                Err(ContractError::LeaseRevoked { .. })
            ));
        }
        // Two live primaries share the retry publication in primary order.
        // The following pass must issue no requests or manifest writes.
        for _ in 0..2 {
            assert_eq!(
                local.install_product_tablets(&control, &mut ErrorLog::default()),
                Outcome::Idle
            );
        }
        let mut retried: Vec<_> = requests.try_iter().collect();
        retried.sort_by_key(|(id, _)| *id);
        assert_eq!(
            retried,
            [
                (2, vec![(group, TabletId(7), Epoch(3))]),
                (3, vec![request(3)])
            ]
        );
        assert_eq!(changes(), [(1, 2), (4, 2), (6, 2), (7, 3), (3, 2)]);
        assert_eq!(replicate(), [(1, 0, 0), (2, 1, 1), (3, 1, 1)]);
        replica.abort();
        primary.abort();
        former.abort();
        drop(local);
        let recovered = PersistentTabletPool::open_product(
            RealFs::default(),
            root.path().join("node-1"),
            clock,
            ClusterRuntimeConfig::new(root.path()).pool_config,
        )
        .unwrap();
        assert_eq!(recovered.manifest_seq(), before + 2);
        for (tid, epoch) in [(1, 2), (3, 2), (4, 2), (7, 3)] {
            let fence = recovered.tablet_fence_state(TabletId(tid)).unwrap();
            assert_eq!(fence.role, TabletRole::Secondary);
            assert_eq!(fence.installed_epoch, Epoch(epoch));
            assert_eq!(fence.fenced_epoch, Epoch(epoch));
        }
        for (tid, epoch) in [(1, Epoch(2)), (7, Epoch(3))] {
            let view = recovered
                .open_read_view(
                    TabletId(tid),
                    ScopeId::DEFAULT,
                    ReadWatermark::new(epoch, TabletSeq::FIRST),
                )
                .unwrap();
            let rows = view
                .query_series_samples(series(tid), TimeRange::inclusive(1, 1).unwrap())
                .unwrap();
            assert_eq!(rows.len(), 1);
            assert_eq!(rows[0].origin, OriginSeq::new(epoch, TabletSeq::FIRST, 0));
        }
    }

    // Renewal holds its mutex from watermark selection until after the local
    // grant update. Block that update to observe the first heartbeat in a pass.
    fn install_with_paused_heartbeat(
        local: &ClusterRuntime,
        control: &SocketControlPlane,
        observe: impl FnOnce(&StorageNode),
    ) {
        let (_, node) = local.product_node().unwrap();
        std::thread::scope(|scope| {
            let leases = node.leases.read();
            let pass =
                scope.spawn(|| local.install_product_tablets(control, &mut ErrorLog::default()));
            let deadline = Instant::now() + Duration::from_secs(5);
            while !node.renewal.is_locked() {
                assert!(Instant::now() < deadline);
                std::thread::sleep(Duration::from_millis(1));
            }
            observe(node);
            drop(leases);
            assert_eq!(pass.join().unwrap(), Outcome::Idle);
        });
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn enrollment_rechecks_reclaims_and_preserves_progress_across_placement_changes() {
        let root = tempfile::tempdir().unwrap();
        let addr: SocketAddr = ([127, 0, 0, 1], 1).into();
        let clock = Arc::new(SystemMonoClock::new());
        let control = open_control(root.path(), 1, addr, &clock);
        let mut specs = bootstrap(&control, &clock).await;
        let (rpc, listener) = enrollment_rpc(addr).await;
        let local = open(root.path(), rpc.clone(), &control, &clock, &specs);
        let (_, node) = local.product_node().unwrap();

        // Node 1 can reclaim 1 and 3, and asks node 2 to enroll 2, 5 and 8.
        for (tid, primary, secondary) in [(1, 2, 3), (2, 2, 1), (3, 3, 2), (5, 2, 1), (8, 2, 1)] {
            let donor = (tid == 2).then_some(3);
            let (epoch, _) = reconfigure(&control, &clock, tid, primary, secondary, donor);
            let spec = &mut specs[tid as usize - 1];
            spec.epoch = epoch;
            spec.primary = NodeId(primary);
            spec.secondary = Some(NodeId(secondary));
        }
        let source = open(root.path(), rpc.with_id(2), &control, &clock, &specs);
        let server = tokio::spawn(rpc.with_id(2).serve(listener, {
            let control = control.clone();
            move |from, method, body| {
                assert_eq!((from, method), (1, peer_rpc::ENROLL));
                let req: EnrollRequest = parse(&body).unwrap();
                assert_eq!(
                    req.tablets,
                    [2, 5, 8].map(|tid| (ScopeGroupId::SHARED, TabletId(tid), Epoch(2)))
                );
                let reply = source.receive_enroll(&control, &body).unwrap();
                // Apply the next placements before releasing the real reply.
                // 6 is already local, while 8 needs this reply to be promoted.
                clock.floor_ns.fetch_add(
                    LeaseTimingConfig::default().planned_switch_lease_wait_ns(),
                    Ordering::SeqCst,
                );
                for (tid, primary, secondary) in [(3, 3, 1), (5, 2, 3), (6, 1, 3), (8, 1, 2)] {
                    reconfigure(&control, &clock, tid, primary, secondary, None);
                }
                async move { Ok(reply) }
            }
        }));
        install_with_paused_heartbeat(&local, &control, |node| {
            assert!(node.fences.get(TabletId(3)).is_some());
            assert!(node.fences.get(TabletId(5)).is_none());
            assert_eq!(
                node.fences.get(TabletId(6)).unwrap().installed_epoch,
                Epoch(2)
            );
            assert_eq!(
                node.fences.get(TabletId(8)).unwrap().installed_epoch,
                Epoch(3)
            );
        });
        server.abort();
        assert!(node.fences.get(TabletId(1)).is_none());
        let retained = node.fences.get(TabletId(3)).unwrap();
        assert_eq!(retained.role, TabletRole::RetainedSource);
        assert_eq!(retained.fenced_epoch, Epoch(2));
        assert!(node.fences.get(TabletId(5)).is_none());
        let enrolled = node.fences.get(TabletId(2)).unwrap();
        assert_eq!(enrolled.role, TabletRole::Secondary);
        assert_eq!(enrolled.installed_epoch, Epoch(2));
        control
            .voter
            .retire_retained_donor(ScopeGroupId::SHARED, TabletId(2), NodeId(3))
            .unwrap();
        for (tid, epoch) in [(TabletId(6), Epoch(2)), (TabletId(8), Epoch(3))] {
            assert_eq!(node.leases.read()[&tid].epoch(), epoch);
            let pool = node.pool.read();
            let fence = pool.tablet_fence_state(tid).unwrap();
            assert_eq!(fence.role, TabletRole::Primary);
            assert_eq!(fence.installed_epoch, epoch);
            assert!(matches!(
                fence.check_epoch(Epoch(epoch.0 - 1)),
                Err(ContractError::StaleEpoch { .. })
            ));
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn epoch_applied_during_enrollment_heartbeat_installs_in_same_pass() {
        let root = tempfile::tempdir().unwrap();
        let addr: SocketAddr = ([127, 0, 0, 1], 1).into();
        let clock = Arc::new(SystemMonoClock::new());
        let control = open_control(root.path(), 1, addr, &clock);
        let mut specs = bootstrap(&control, &clock).await;
        let (rpc, listener) = enrollment_rpc(addr).await;
        let local = open(root.path(), rpc.clone(), &control, &clock, &specs);
        let (_, node) = local.product_node().unwrap();
        let (epoch, _) = reconfigure(&control, &clock, 2, 2, 1, Some(3));
        specs[1].epoch = epoch;
        specs[1].secondary = Some(NodeId(1));
        let source = open(root.path(), rpc.with_id(2), &control, &clock, &specs);
        let server = tokio::spawn(rpc.with_id(2).serve(listener, {
            let control = control.clone();
            move |from, method, body| {
                assert_eq!((from, method), (1, peer_rpc::ENROLL));
                let reply = source.receive_enroll(&control, &body);
                async move { reply }
            }
        }));
        install_with_paused_heartbeat(&local, &control, |node| {
            assert_eq!(node.fences.get(TabletId(2)).unwrap().installed_epoch, epoch);
            reconfigure(&control, &clock, 4, 1, 2, None);
        });
        server.abort();
        let primary = node.fences.get(TabletId(4)).unwrap();
        assert_eq!(primary.role, TabletRole::Primary);
        assert_eq!(primary.installed_epoch, Epoch(2));
        assert_eq!(node.leases.read()[&TabletId(4)].epoch(), Epoch(2));
        control
            .voter
            .retire_retained_donor(ScopeGroupId::SHARED, TabletId(2), NodeId(3))
            .unwrap();
    }
}

#[cfg(test)]
mod prefix_tests {
    use super::*;

    #[test]
    fn partial_handoff_never_defers_regular_planning_or_its_first_deadline() {
        let start = Instant::now();
        let mut schedule = PlanSchedule::new(start);
        let regular = schedule.next();
        let notice = regular - HANDOFF_BATCH_WAIT / 2;
        schedule.pending(notice);
        schedule.pending(regular);
        assert_eq!(schedule.next(), regular);
        schedule.started(regular, false);
        schedule.regular = regular + PLAN_INTERVAL;
        let fallback = notice + HANDOFF_BATCH_WAIT;
        assert_eq!(schedule.next(), fallback);
        schedule.started(fallback, false);
        assert_eq!(schedule.next(), schedule.regular);
        schedule.pending(fallback);
        assert_eq!(schedule.next(), fallback + HANDOFF_BATCH_WAIT);
        schedule.started(fallback, true);
        assert_eq!(schedule.next(), schedule.regular);
    }

    fn range(start: u64, end: u64) -> SeqRange {
        SeqRange::new(TabletSeq(start), TabletSeq(end)).unwrap()
    }

    #[test]
    fn installation_stalls_are_local_to_one_assignment_and_clear_after_recovery() {
        let stats = RepairStats::default();
        let mut assignments = [TabletAssignment {
            group: ScopeGroupId::SHARED,
            tablet: TabletId(7),
            slot_start: 0,
            slot_end_inclusive: 1,
            epoch: Epoch(4),
            assignment: Assignment::Secondary,
            primary: NodeId(1),
            secondary: Some(NodeId(2)),
            required: TabletSeq::ZERO,
            verified: false,
            backfill: false,
            sources: vec![NodeId(1)],
            pair_covered: false,
            handoff: false,
            expansion_copy: false,
        }];
        let start = Instant::now();
        let at = start + INSTALL_STALL_AFTER;
        let mut pass = Pass::default();
        pass.fail(&assignments[0], "enrollment failed");
        stats.record_installs(&assignments, &pass, start);
        assert!(stats.stalled_installations(at).is_empty());
        stats.record_installs(&assignments, &pass, start + RETRY_FIRST);
        assert!(stats
            .stalled_installations(at - Duration::from_nanos(1))
            .is_empty());
        assert_eq!(
            stats.stalled_installations(at),
            vec![serde_json::json!({
                "tablet": 7, "epoch": 4, "role": "secondary", "failed_attempts": 2,
                "age_seconds": INSTALL_STALL_AFTER.as_secs(),
            })]
        );
        assignments[0].epoch = Epoch(5);
        stats.record_installs(&assignments, &pass, at);
        assert!(stats.install_failures.lock().is_empty());
        pass.fail(&assignments[0], "enrollment failed");
        stats.record_installs(&assignments, &pass, at);
        assert!(stats.stalled_installations(at).is_empty());
        stats.record_installs(&assignments, &pass, at + RETRY_FIRST);
        assert_eq!(
            stats.stalled_installations(at + INSTALL_STALL_AFTER)[0]["epoch"],
            5
        );
        stats.record_installs(&assignments, &Pass::default(), at + INSTALL_STALL_AFTER);
        assert!(stats
            .stalled_installations(at + INSTALL_STALL_AFTER)
            .is_empty());
    }

    #[test]
    fn failed_copy_rpc_backs_off_only_that_peer_across_tablets() {
        let mut budget = CopyBudget::new(BACKFILL_BYTES_PER_SEC);
        let now = Instant::now();
        let source = NodeId(2);
        budget.source_failed(source, "export", now);
        assert!(!budget.defer_unavailable(&mut vec![source], now));
        budget.source_failed(source, "rpc", now);
        let mut sources = vec![source, NodeId(3), NodeId(1)];
        assert!(!budget.defer_unavailable(&mut sources, now));
        assert_eq!(sources, vec![NodeId(3), NodeId(1)]);
        assert!(budget.defer_unavailable(&mut vec![source], now + RETRY_FIRST));
        assert!(!budget.defer_unavailable(&mut vec![source], now + RECONCILE_INTERVAL));
        assert!(!budget.defer_unavailable(&mut Vec::new(), now));
    }

    #[test]
    fn mixed_page_counts_covered_islands_old_holes_and_multiple_samples_per_seq() {
        let stats = RepairStats::default();
        let mut prefix = stats.prefix.lock();
        prefix.change(Prefix {
            tablet: 7,
            epoch: 3,
            previous_prefix: 2,
            kept_prefix: 2,
            cut: Some(9),
            kept_through: Some(6),
            ..Default::default()
        });
        let context = CopyContext {
            prefix: prefix.latest.get(&7).copied(),
            covered: vec![range(1, 2), range(5, 6)],
            pending: vec![range(3, 4), range(7, 9)],
        };
        let mut page = Page {
            tablet: 7,
            epoch: 3,
            ..Default::default()
        };
        for (seq, size) in [(7, 11), (6, 20), (4, 30), (7, 12), (9, 13)] {
            page.observe(&context, seq, size);
        }
        assert_eq!((page.min_seq, page.max_seq), (Some(4), Some(9)));
        // A decoded but rejected page never contributes installed bytes.
        assert_eq!(prefix.rejoin_tail.rows, 0);
        prefix.installed(page);
        drop(prefix);
        let s = stats.status();
        assert_eq!(s["kept_prefix_seqs"], 2);
        assert_eq!(s["rejoin_tail_seqs"], 3);
        assert_eq!(s["backfill_rejoin_tail_rows"], 3);
        assert_eq!(s["backfill_rejoin_tail_sample_bytes"], 36);
        assert_eq!(s["backfill_covered_sample_bytes"], 20);
        assert_eq!(s["backfill_other_sample_bytes"], 30);
        assert_eq!(s["prefix_events"][0]["kind"], "change");
        assert_eq!(s["prefix_events"][1]["rejoin_tail"]["rows"], 3);
    }

    #[test]
    fn reclaim_then_fresh_does_not_hide_recopy_even_after_event_eviction() {
        let mut stats = PrefixStats::default();
        stats.change(Prefix {
            tablet: 1,
            epoch: 2,
            previous_prefix: 5,
            ..Default::default()
        });
        for epoch in 1..=128 {
            stats.change(Prefix {
                tablet: 2,
                epoch,
                ..Default::default()
            });
        }
        stats.change(Prefix {
            tablet: 1,
            epoch: 3,
            cut: Some(9),
            ..Default::default()
        });
        assert_eq!(stats.evicted, 2);
        let context = CopyContext {
            prefix: stats.latest.get(&1).copied(),
            covered: Vec::new(),
            pending: vec![range(1, 9)],
        };
        let mut page = Page {
            tablet: 1,
            epoch: 3,
            ..Default::default()
        };
        page.observe(&context, 5, 17);
        page.observe(&context, 6, 21);
        assert_eq!(page.prior_prefix.bytes, 17);
        assert_eq!(page.fresh.bytes, 21);
        assert_eq!(page.rejoin_tail.rows, 0);
        let mut promoted = Page { epoch: 4, ..page };
        promoted.observe(&context, 9, 13);
        assert_eq!(promoted.other.bytes, 13);
    }
}

fn is_backfill_transport_error(error: &str) -> bool {
    error.contains("peer busy:")
        || error.contains("peer response exceeds outbound budget")
        || error.contains("peer RPC deadline exceeded")
        || error.contains("peer RPC handler failed")
}

fn decode_backfill_reply(
    stats: &RepairStats,
    reply: &[u8],
    observe: impl FnMut(OriginSeq, usize),
) -> Result<(LogicalSliceHeader, Vec<LogicalSliceChunk>, bool), (&'static str, String)> {
    let page = reply.strip_prefix(MORE_PAGES);
    match SliceExport::<RealFs>::decode_page(page.unwrap_or(reply), observe) {
        Ok((header, chunks)) => {
            RepairStats::bump(&stats.backfill_received_bytes, reply.len() as u64);
            Ok((header, chunks, page.is_some()))
        }
        Err(_) => {
            let error = peer_rpc::decode_reply::<()>(reply)
                .err()
                .map_or("invalid backfill reply".into(), |error| error.to_string());
            let stage = if is_backfill_transport_error(&error) {
                "rpc"
            } else {
                "export"
            };
            Err((stage, error))
        }
    }
}

#[cfg(test)]
mod budget_tests {
    use super::*;

    #[test]
    fn backfill_error_reply_does_not_bump_received_bytes_and_classifies_transport_overload() {
        let stats = RepairStats::default();
        let mut budget = CopyBudget::new(BACKFILL_BYTES_PER_SEC);
        let now = Instant::now();
        let source = NodeId(1);

        // Transport overload / outbound budget errors are classified as `"rpc"` (triggering
        // brief source backoff) and must not inflate `backfill_received_bytes`.
        for msg in [
            "peer response exceeds outbound budget",
            "peer busy: lane is full",
            "peer RPC deadline exceeded",
        ] {
            let err_bytes = peer_rpc::reply::<()>(Err(msg.into())).unwrap();
            let (stage, err) = decode_backfill_reply(&stats, &err_bytes, |_, _| {}).unwrap_err();
            assert_eq!(stage, "rpc", "expected rpc stage for {msg}");
            assert_eq!(err, msg);
            assert_eq!(stats.backfill_received_bytes.load(Ordering::Relaxed), 0);
        }

        // Source-side export error stays in `"export"` stage and still does not inflate bytes.
        let export_err =
            peer_rpc::reply::<()>(Err("source moved to a newer epoch".into())).unwrap();
        let (stage, err) = decode_backfill_reply(&stats, &export_err, |_, _| {}).unwrap_err();
        assert_eq!(stage, "export");
        assert_eq!(err, "source moved to a newer epoch");
        assert_eq!(stats.backfill_received_bytes.load(Ordering::Relaxed), 0);

        // Transport `"rpc"` error triggers CopyBudget source deferral, while `"export"` does not.
        budget.source_failed(source, "export", now);
        assert!(!budget.defer_unavailable(&mut vec![source], now));
        budget.source_failed(source, "rpc", now);
        assert!(budget.defer_unavailable(&mut vec![source], now + RETRY_FIRST));

        // Valid encoded backfill pages (with and without MORE_PAGES) bump
        // `backfill_received_bytes` by their exact wire length.
        let selector = LogicalSliceSelector {
            scope_group: ScopeGroupId(0),
            tablet_id: TabletId(1),
            slot_range: SlotRange::new(0, 63).unwrap(),
            scope_filter: None,
            seq_range: SeqRange::new(TabletSeq(1), TabletSeq(1)).unwrap(),
            time_range: TimeRange::inclusive(100, 100).unwrap(),
        };
        let header = LogicalSliceHeader {
            selector,
            source_epoch: Epoch(1),
            max_local_by_slot: BTreeMap::new(),
            retry_ledger_entries: Vec::new(),
            chunk_count: 0,
            content_sha256: [0; 32],
        };
        let single_page = encode_logical_slice(&header, &[]);
        let (decoded_h, decoded_chunks, has_more) =
            decode_backfill_reply(&stats, &single_page, |_, _| {}).unwrap();
        assert_eq!(decoded_h.selector.tablet_id, TabletId(1));
        assert!(decoded_chunks.is_empty());
        assert!(!has_more);
        assert_eq!(
            stats.backfill_received_bytes.load(Ordering::Relaxed),
            single_page.len() as u64
        );

        let mut paged = MORE_PAGES.to_vec();
        paged.extend_from_slice(&single_page);
        let (_, _, has_more_paged) = decode_backfill_reply(&stats, &paged, |_, _| {}).unwrap();
        assert!(has_more_paged);
        assert_eq!(
            stats.backfill_received_bytes.load(Ordering::Relaxed),
            (single_page.len() + paged.len()) as u64
        );
    }

    #[test]
    fn slow_disk_only_reduces_new_backfill_work_until_the_quiet_period_ends() {
        let mut budget = CopyBudget::new(BACKFILL_BYTES_PER_SEC);
        let initial = budget.slow_syncs;
        let now = Instant::now();
        assert_eq!(budget.charge(64, now, initial), 64);
        assert_eq!(budget.charge(64, now, initial + 1), 128);
        assert_eq!(
            budget.charge(64, now + Duration::from_secs(1), initial + 1),
            128
        );
        assert_eq!(
            budget.charge(64, now + Duration::from_secs(2), initial + 1),
            64
        );
        assert_eq!(
            budget.charge(64, now + Duration::from_secs(3), initial + 2),
            128
        );
    }
}

#[cfg(test)]
mod stranded_tail_tests {
    use super::*;
    use crate::runtime::LocalControlPlane;
    use hourwing_faultfs::Fs;
    use tokio::net::TcpListener;

    fn open_test_node(
        root: &Path,
        rpc: PeerRpc,
        control: Arc<LocalControlPlane>,
        clock: Arc<SystemMonoClock>,
        specs: &[InitialTabletSpec],
        enrolled: bool,
    ) -> Arc<ClusterRuntime> {
        std::fs::create_dir_all(root).unwrap();
        let lock = RealFs::default()
            .lock_exclusive(&root.join("test.lock"))
            .unwrap();
        let mut config = ClusterRuntimeConfig::new(root);
        config.node_count = 3;
        config.tablet_count = specs.len() as u16;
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
                cluster_name: "stranded-tail-test".into(),
                rpc,
                generation: if enrolled { "reopened" } else { "first" }.into(),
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

    fn sample_sub(id: u8, ts_ms: i64, value: f64) -> RoutedTabletWrite {
        let mut batch = RoutedTabletWrite {
            scope_group: ScopeGroupId::SHARED,
            tablet_id: TabletId(1),
            epoch: Epoch(1),
            primary_node: NodeId(1),
            secondary_node: Some(NodeId(2)),
            scope_id: ScopeId::DEFAULT,
            sub_batch_id: SubBatchId(u128::from(id)),
            payload_sha256: [id; 32],
            label_arena: Vec::new(),
            series: Vec::new(),
            exemplars: Vec::new(),
        };
        batch.push_canonical_series(
            SlotId(0),
            &[CanonicalLabel::new("__name__", "stranded_tail_metric").unwrap()],
            vec![RoutedSampleItem {
                timestamp_ms: ts_ms,
                start_timestamp_ms: ts_ms - 1,
                value: SampleValue::Float(value),
            }],
        );
        batch
    }

    fn watermarks(runtime: &ClusterRuntime) -> (TabletSeq, TabletSeq) {
        let pool = runtime.product_node().unwrap().1.pool.read();
        let fence = pool.tablet_fence_state(TabletId(1)).unwrap();
        (fence.durable_seq, fence.committed_seq)
    }

    fn committed_timestamps(runtime: &ClusterRuntime) -> Vec<i64> {
        let pool = runtime.product_node().unwrap().1.pool.read();
        let fence = pool.tablet_fence_state(TabletId(1)).unwrap();
        let series_id = SeriesId::encode(SlotId(0), 1).unwrap();
        let view = pool
            .open_read_view(
                TabletId(1),
                ScopeId::DEFAULT,
                ReadWatermark::new(fence.installed_epoch, fence.committed_seq),
            )
            .unwrap();
        let mut rows = view
            .query_series_samples(series_id, TimeRange::inclusive(0, 10_000).unwrap())
            .unwrap();
        rows.sort_by_key(|s| s.timestamp_ms);
        rows.into_iter().map(|s| s.timestamp_ms).collect()
    }

    fn verified_assignment(specs: &[InitialTabletSpec], required: TabletSeq) -> TabletAssignment {
        TabletAssignment {
            group: ScopeGroupId::SHARED,
            tablet: TabletId(1),
            slot_start: 0,
            slot_end_inclusive: specs[0].slot_range.end_inclusive,
            epoch: Epoch(1),
            assignment: Assignment::Primary,
            primary: NodeId(1),
            secondary: Some(NodeId(2)),
            required,
            verified: true,
            backfill: true,
            sources: vec![],
            pair_covered: true,
            handoff: false,
            expansion_copy: false,
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn repair_recovers_stranded_uncommitted_tail_without_foreground_writes() {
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
            open_test_node(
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

        // Step 1: Append seq 1 (committed through initial prefix repair) and seq 2 (durable-only
        // uncommitted tail on primary, e.g., left by simultaneous shutdown / self_monitoring write).
        let unverified_cut_1 = TabletAssignment {
            verified: false,
            pair_covered: false,
            ..verified_assignment(&specs, TabletSeq(1))
        };
        tokio::task::spawn_blocking({
            let primary = primary.clone();
            move || {
                let items = vec![sample_sub(1, 1000, 10.0), sample_sub(2, 2000, 20.0)];
                let tickets = primary.pin_write_tickets(NodeId(1), &items).unwrap();
                let measured = items.into_iter().map(PrimaryWriteInput::measure).collect();
                let results = primary
                    .append_primary_by_sub(
                        NodeId(1),
                        measured,
                        &tickets,
                        &BTreeSet::new(),
                        None,
                        || None,
                    )
                    .unwrap();
                assert!(results.iter().all(Result::is_ok));
                primary.product_heartbeat();
                assert!(primary.repair_primary_prefix(&unverified_cut_1).unwrap());
                assert_eq!(watermarks(&primary), (TabletSeq(2), TabletSeq(1)));
            }
        })
        .await
        .unwrap();
        drop(primary);

        // Step 2: Reopen primary (simulating restore/restart with durable=2 > committed=1 == required=1).
        let reopened = open(1, true);
        let verified_cut_1 = verified_assignment(&specs, TabletSeq(1));
        tokio::task::spawn_blocking({
            let reopened = reopened.clone();
            let secondary = secondary.clone();
            move || {
                assert_eq!(watermarks(&reopened), (TabletSeq(2), TabletSeq(1)));
                assert_eq!(watermarks(&secondary), (TabletSeq(1), TabletSeq(1)));
                assert_eq!(committed_timestamps(&reopened), vec![1000]);

                reopened.product_heartbeat();
                let (_, node) = reopened.product_node().unwrap();
                let mut budget = CopyBudget::new(BACKFILL_BYTES_PER_SEC);
                let mut errors = ErrorLog::default();
                // Background repair pass with ZERO foreground writes must recover the stranded tail.
                let outcome =
                    reopened.repair_one_prefix(node, &[verified_cut_1.clone()], &mut budget, &mut errors);
                assert_eq!(
                    outcome,
                    Outcome::More,
                    "repair_one_prefix must recover stranded durable>committed tail on verified primary"
                );
                assert_eq!(watermarks(&reopened), (TabletSeq(2), TabletSeq(2)));
                assert_eq!(watermarks(&secondary), (TabletSeq(2), TabletSeq(2)));
                assert_eq!(committed_timestamps(&reopened), vec![1000, 2000]);
                assert_eq!(committed_timestamps(&secondary), vec![1000, 2000]);

                // Subsequent pass is a clean no-op once converged.
                let second =
                    reopened.repair_one_prefix(node, &[verified_cut_1], &mut budget, &mut errors);
                assert_eq!(second, Outcome::Idle);
            }
        })
        .await
        .unwrap();
        server.abort();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn repair_keeps_stranded_tail_uncommitted_and_invisible_when_secondary_offline() {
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
            open_test_node(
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

        let unverified_cut_1 = TabletAssignment {
            verified: false,
            pair_covered: false,
            ..verified_assignment(&specs, TabletSeq(1))
        };
        tokio::task::spawn_blocking({
            let primary = primary.clone();
            move || {
                let items = vec![sample_sub(1, 1000, 10.0), sample_sub(2, 2000, 20.0)];
                let tickets = primary.pin_write_tickets(NodeId(1), &items).unwrap();
                let measured = items.into_iter().map(PrimaryWriteInput::measure).collect();
                let results = primary
                    .append_primary_by_sub(
                        NodeId(1),
                        measured,
                        &tickets,
                        &BTreeSet::new(),
                        None,
                        || None,
                    )
                    .unwrap();
                assert!(results.iter().all(Result::is_ok));
                primary.product_heartbeat();
                assert!(primary.repair_primary_prefix(&unverified_cut_1).unwrap());
                assert_eq!(watermarks(&primary), (TabletSeq(2), TabletSeq(1)));
            }
        })
        .await
        .unwrap();

        // Take secondary offline before background tail recovery runs.
        server.abort();
        let _ = server.await;
        let verified_cut_1 = verified_assignment(&specs, TabletSeq(1));
        tokio::task::spawn_blocking({
            let primary = primary.clone();
            let secondary = secondary.clone();
            move || {
                primary.product_heartbeat();
                let (_, node) = primary.product_node().unwrap();
                let mut budget = CopyBudget::new(BACKFILL_BYTES_PER_SEC);
                let mut errors = ErrorLog::default();
                let outcome =
                    primary.repair_one_prefix(node, &[verified_cut_1], &mut budget, &mut errors);
                assert_eq!(outcome, Outcome::Retry);
                // Stranded tail must remain uncommitted and strictly invisible without secondary ack.
                assert_eq!(watermarks(&primary), (TabletSeq(2), TabletSeq(1)));
                assert_eq!(watermarks(&secondary), (TabletSeq(1), TabletSeq(1)));
                assert_eq!(committed_timestamps(&primary), vec![1000]);
            }
        })
        .await
        .unwrap();
    }
}
