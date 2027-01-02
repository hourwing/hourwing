// SPDX-License-Identifier: Apache-2.0
//! Storage-node workload isolation and weighted fair scheduling (W5).
//!
//! Separates blocking storage work from the shared Tokio blocking pool into
//! dedicated reserved lanes so control-plane heartbeats, RF=2 replication, and
//! primary WAL ingestion never starve behind heavy scans or background
//! maintenance:
//!
//! - `Control`: dedicated reserved threads for heartbeats, presence, routing,
//!   status, and governance snapshots.
//! - `Replication`: dedicated reserved threads for `REPLICATE` and read-ticket
//!   verification.
//! - `WalDecode`: dedicated reserved threads for decoding incoming
//!   `PRIMARY_WRITE` batches into `PrimaryWrites` (which owns its own WAL
//!   writer pool).
//! - `Read`: work-conserving per-`ScopeId` weighted fair queue (mClock/2DFQ-style
//!   virtual work + quiet-scope headroom) backed by dedicated bounded read
//!   workers. Single-tenant workloads borrow 100% of read capacity; when
//!   multiple scopes compete, heavy wide-scan scopes are capped to leave fast
//!   headroom for quiet alerting scopes and queued waiters are served by least
//!   active slots and lowest virtual work.
//! - `Maintenance`: strictly bounded low-weight worker lane for backfill,
//!   enrollment, and periodic compaction/checkpoint steps.

use crate::peer_rpc::StreamCancel;
use hourwing_tablet_contract::ScopeId;
use parking_lot::{Condvar, Mutex};
use std::collections::{HashMap, VecDeque};
use std::fmt::Write as _;
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant};
use tokio::sync::oneshot;

const CANCEL_WAIT_STEP: Duration = Duration::from_millis(25);

const CONTROL_WORKERS: usize = 2;
const GOVERNANCE_WORKERS: usize = 2;
const GOVERNANCE_MAX_QUEUED: usize = 4;
const REPLICATION_WORKERS: usize = 4;
const WAL_DECODE_WORKERS: usize = 2;
const MAINTENANCE_WORKERS: usize = 2;
const BACKUP_WORKERS: usize = 4;

/// Window during which a scope counts as recently active for multi-scope
/// contention detection.
const ACTIVE_SCOPE_TTL: Duration = Duration::from_secs(10);
const ACTIVE_COMPETE_TTL: Duration = Duration::from_secs(5);
/// Halving period for decaying per-scope recent CPU work.
const WORK_DECAY_STEP: Duration = Duration::from_secs(2);
/// Average read duration above which a scope is treated as heavy when another
/// lightweight scope is competing on the same storage node.
const HEAVY_EWMA_US: u64 = 6_000;
const LIGHT_EWMA_US: u64 = 4_000;
/// Dominant recent-work ratio over the quietest competing scope.
const HEAVY_WORK_RATIO: u64 = 3;
const MIN_HEAVY_WORK_US: u64 = 12_000;
/// Maximum mClock-style proportional cooldown applied ONLY to a heavy wide-scan
/// scope while a lightweight scope is actively competing on the same node.
const MAX_HEAVY_COOLDOWN: Duration = Duration::from_millis(12);

type BoxedTask = Box<dyn FnOnce() + Send + 'static>;

struct LaneQueue {
    jobs: VecDeque<BoxedTask>,
    closed: bool,
}

struct LaneInner {
    state: Mutex<LaneQueue>,
    wake: Condvar,
}

/// Dedicated bounded OS thread pool for one reserved storage workload lane.
/// Threads are spawned lazily on first submission so unit tests that never
/// exercise product RPCs incur zero background threads.
struct LanePool {
    name: &'static str,
    workers: usize,
    inner: Arc<LaneInner>,
    started: OnceLock<()>,
    executed: AtomicU64,
}

impl LanePool {
    fn new(name: &'static str, workers: usize) -> Self {
        Self {
            name,
            workers: workers.max(1),
            inner: Arc::new(LaneInner {
                state: Mutex::new(LaneQueue {
                    jobs: VecDeque::new(),
                    closed: false,
                }),
                wake: Condvar::new(),
            }),
            started: OnceLock::new(),
            executed: AtomicU64::new(0),
        }
    }

    fn ensure_started(&self) {
        self.started.get_or_init(|| {
            for idx in 0..self.workers {
                let inner = Arc::clone(&self.inner);
                let _ = std::thread::Builder::new()
                    .name(format!("hw-sched-{}-{idx}", self.name))
                    .spawn(move || loop {
                        let task = {
                            let mut state = inner.state.lock();
                            loop {
                                if let Some(job) = state.jobs.pop_front() {
                                    break Some(job);
                                }
                                if state.closed {
                                    break None;
                                }
                                inner.wake.wait(&mut state);
                            }
                        };
                        let Some(job) = task else {
                            return;
                        };
                        let _ = catch_unwind(AssertUnwindSafe(job));
                    });
            }
        });
    }

    async fn run<T, F>(&self, work: F) -> Result<T, String>
    where
        T: Send + 'static,
        F: FnOnce() -> T + Send + 'static,
    {
        self.ensure_started();
        self.executed.fetch_add(1, Ordering::Relaxed);
        let (tx, rx) = oneshot::channel();
        let job: BoxedTask = Box::new(move || {
            let result = catch_unwind(AssertUnwindSafe(work)).map_err(|_| "storage worker panic");
            let _ = tx.send(result);
        });
        {
            let mut state = self.inner.state.lock();
            if state.closed {
                return Err("storage scheduler closed".into());
            }
            state.jobs.push_back(job);
            self.inner.wake.notify_one();
        }
        rx.await
            .map_err(|_| "storage scheduler worker cancelled".to_owned())?
            .map_err(|e| e.to_owned())
    }

    async fn run_cancellable<T, F>(
        &self,
        cancel: Option<Arc<StreamCancel>>,
        deadline: Option<Instant>,
        max_queued: usize,
        cancelled_before_run: Option<Arc<AtomicU64>>,
        work: F,
    ) -> Result<T, String>
    where
        T: Send + 'static,
        F: FnOnce() -> T + Send + 'static,
    {
        if cancel.as_ref().is_some_and(|c| c.is_cancelled())
            || deadline.is_some_and(|d| Instant::now() >= d)
        {
            if let Some(counter) = &cancelled_before_run {
                counter.fetch_add(1, Ordering::Relaxed);
            }
            return Err("peer RPC deadline exceeded".to_owned());
        }
        self.ensure_started();
        self.executed.fetch_add(1, Ordering::Relaxed);
        let (tx, rx) = oneshot::channel();
        let cancel_worker = cancel;
        let counter_worker = cancelled_before_run;
        let job: BoxedTask = Box::new(move || {
            if tx.is_closed()
                || cancel_worker.as_ref().is_some_and(|c| c.is_cancelled())
                || deadline.is_some_and(|d| Instant::now() >= d)
            {
                if let Some(counter) = counter_worker {
                    counter.fetch_add(1, Ordering::Relaxed);
                }
                let _ = tx.send(Err("peer RPC deadline exceeded"));
                return;
            }
            let result = catch_unwind(AssertUnwindSafe(work)).map_err(|_| "storage worker panic");
            let _ = tx.send(result);
        });
        {
            let mut state = self.inner.state.lock();
            if state.closed {
                return Err("storage scheduler closed".into());
            }
            if state.jobs.len() >= max_queued {
                return Err("peer busy: lane is full".into());
            }
            state.jobs.push_back(job);
            self.inner.wake.notify_one();
        }
        rx.await
            .map_err(|_| "storage scheduler worker cancelled".to_owned())?
            .map_err(|e| e.to_owned())
    }

    fn count(&self) -> u64 {
        self.executed.load(Ordering::Relaxed)
    }
}

impl Drop for LanePool {
    fn drop(&mut self) {
        let mut state = self.inner.state.lock();
        state.closed = true;
        self.inner.wake.notify_all();
    }
}

#[derive(Clone, Copy, Debug)]
struct ScopeReadStats {
    last_seen: Instant,
    decayed_at: Instant,
    ewma_us: u64,
    window_work_us: u64,
    virtual_work_us: u64,
    next_eligible_at: Instant,
}

impl ScopeReadStats {
    fn new(now: Instant, base_vtime: u64) -> Self {
        Self {
            last_seen: now,
            decayed_at: now,
            ewma_us: 0,
            window_work_us: 0,
            virtual_work_us: base_vtime,
            next_eligible_at: now,
        }
    }

    fn decay(&mut self, now: Instant) {
        let elapsed = now.saturating_duration_since(self.decayed_at);
        let steps = (elapsed.as_nanos() / WORK_DECAY_STEP.as_nanos()) as u32;
        if steps > 0 {
            self.window_work_us = if steps >= 64 {
                0
            } else {
                self.window_work_us >> steps
            };
            self.decayed_at = now;
        }
    }

    fn record(&mut self, now: Instant, elapsed_us: u64) {
        self.decay(now);
        self.last_seen = now;
        let charge = elapsed_us.max(50);
        self.ewma_us = if self.ewma_us == 0 {
            charge
        } else {
            (self.ewma_us * 3 + charge) / 4
        };
        self.window_work_us = self.window_work_us.saturating_add(charge);
        self.virtual_work_us = self.virtual_work_us.saturating_add(charge);
    }
}

struct SyncWaiter {
    abandoned: AtomicBool,
    slot: Mutex<Option<Result<StorageReadPermit, String>>>,
    wake: Condvar,
}

enum ReadWaiter {
    Async(oneshot::Sender<StorageReadPermit>),
    Sync(Arc<SyncWaiter>),
}

impl ReadWaiter {
    fn is_closed(&self) -> bool {
        match self {
            Self::Async(tx) => tx.is_closed(),
            Self::Sync(waiter) => waiter.abandoned.load(Ordering::Acquire),
        }
    }

    fn deliver(self, permit: StorageReadPermit) -> Result<(), StorageReadPermit> {
        match self {
            Self::Async(tx) => tx.send(permit),
            Self::Sync(waiter) => {
                if waiter.abandoned.load(Ordering::Acquire) {
                    return Err(permit);
                }
                let mut guard = waiter.slot.lock();
                if waiter.abandoned.load(Ordering::Acquire) || guard.is_some() {
                    // Timed out or cancelled already.
                    return Err(permit);
                }
                *guard = Some(Ok(permit));
                waiter.wake.notify_one();
                Ok(())
            }
        }
    }
}

struct ReadQueueState {
    capacity: usize,
    active_total: usize,
    active_by_scope: HashMap<ScopeId, usize>,
    stats: HashMap<ScopeId, ScopeReadStats>,
    waiting: VecDeque<(ScopeId, VecDeque<ReadWaiter>)>,
    queued_total: u64,
    fair_grants_total: u64,
    throttled_total: u64,
}

impl ReadQueueState {
    fn new(capacity: usize) -> Self {
        Self {
            capacity: capacity.max(1),
            active_total: 0,
            active_by_scope: HashMap::new(),
            stats: HashMap::new(),
            waiting: VecDeque::new(),
            queued_total: 0,
            fair_grants_total: 0,
            throttled_total: 0,
        }
    }

    fn prune(&mut self, now: Instant) {
        for (_, queue) in &mut self.waiting {
            queue.retain(|w| !w.is_closed());
        }
        self.waiting.retain(|(_, q)| !q.is_empty());
        self.stats.retain(|scope, st| {
            self.active_by_scope.contains_key(scope)
                || self.waiting.iter().any(|(s, _)| s == scope)
                || now.saturating_duration_since(st.last_seen) < ACTIVE_SCOPE_TTL
        });
        for st in self.stats.values_mut() {
            st.decay(now);
        }
    }

    fn min_vtime(&self) -> u64 {
        self.stats
            .values()
            .map(|s| s.virtual_work_us)
            .min()
            .unwrap_or(0)
    }

    fn touch_scope(&mut self, scope: ScopeId, now: Instant) {
        let base = self.min_vtime();
        let entry = self
            .stats
            .entry(scope)
            .or_insert_with(|| ScopeReadStats::new(now, base));
        entry.decay(now);
        entry.last_seen = now;
    }

    fn is_heavy_under_contention(&self, scope: ScopeId, now: Instant) -> bool {
        if self.capacity < 2 || self.stats.len() < 2 {
            return false;
        }
        let Some(mine) = self.stats.get(&scope) else {
            return false;
        };
        let mut other_waiting = false;
        for (other, q) in &self.waiting {
            if *other != scope && !q.is_empty() {
                other_waiting = true;
                break;
            }
        }
        if other_waiting {
            return true;
        }
        let mut min_other_work = None::<u64>;
        let mut has_light_other = false;
        for (&other, st) in &self.stats {
            if other == scope {
                continue;
            }
            let active_now = self.active_by_scope.contains_key(&other)
                || now.saturating_duration_since(st.last_seen) < ACTIVE_COMPETE_TTL;
            if !active_now {
                continue;
            }
            if st.window_work_us > 0 {
                min_other_work =
                    Some(min_other_work.map_or(st.window_work_us, |m| m.min(st.window_work_us)));
            }
            if st.ewma_us < LIGHT_EWMA_US {
                has_light_other = true;
            }
        }
        let work_heavy = min_other_work.is_some_and(|min_other| {
            mine.window_work_us >= MIN_HEAVY_WORK_US
                && mine.window_work_us >= min_other.saturating_mul(HEAVY_WORK_RATIO)
        });
        let latency_heavy = mine.ewma_us >= HEAVY_EWMA_US && has_light_other;
        work_heavy || latency_heavy
    }

    /// Maximum concurrent read slots allowed for `scope`.
    /// Single-tenant workloads get 100% of `capacity` (work-conserving).
    /// Under multi-scope contention, a heavy wide-scan scope is capped at
    /// `capacity / 2` (at least 1) so quiet alerting scopes retain immediate
    /// headroom without waiting behind full-width wide scans.
    fn scope_cap(&self, scope: ScopeId, now: Instant) -> usize {
        if self.is_heavy_under_contention(scope, now) {
            (self.capacity / 2).max(1)
        } else {
            self.capacity
        }
    }

    fn can_run_now(&self, scope: ScopeId, now: Instant) -> bool {
        if self.active_total >= self.capacity {
            return false;
        }
        let active = self.active_by_scope.get(&scope).copied().unwrap_or(0);
        active < self.scope_cap(scope, now)
    }

    fn has_other_runnable_waiter(&self, scope: ScopeId, now: Instant) -> bool {
        self.waiting
            .iter()
            .any(|(s, q)| *s != scope && !q.is_empty() && self.can_run_now(*s, now))
    }

    fn enqueue(&mut self, scope: ScopeId, waiter: ReadWaiter) {
        if let Some((_, q)) = self.waiting.iter_mut().find(|(s, _)| *s == scope) {
            q.push_back(waiter);
        } else {
            let mut q = VecDeque::new();
            q.push_back(waiter);
            self.waiting.push_back((scope, q));
        }
        self.queued_total += 1;
    }

    fn increment_active(&mut self, scope: ScopeId) {
        self.active_total += 1;
        *self.active_by_scope.entry(scope).or_insert(0) += 1;
    }

    fn decrement_active(&mut self, scope: ScopeId) {
        self.active_total = self.active_total.saturating_sub(1);
        if let Some(count) = self.active_by_scope.get_mut(&scope) {
            if *count <= 1 {
                self.active_by_scope.remove(&scope);
            } else {
                *count -= 1;
            }
        }
    }

    fn pop_next_runnable(
        &mut self,
        last_released: Option<ScopeId>,
        now: Instant,
    ) -> Option<(ScopeId, ReadWaiter)> {
        if self.active_total >= self.capacity || self.waiting.is_empty() {
            return None;
        }
        // Pick the runnable waiting scope with lowest (active_slots, virtual_work_us,
        // just_released) so quiet scopes preempt heavy wide-scan backlogs.
        let pick = self
            .waiting
            .iter()
            .enumerate()
            .filter(|(_, (scope, q))| !q.is_empty() && self.can_run_now(*scope, now))
            .min_by_key(|(_, (scope, _))| {
                let active = self.active_by_scope.get(scope).copied().unwrap_or(0);
                let vwork = self.stats.get(scope).map_or(0, |st| st.virtual_work_us);
                (active, vwork, usize::from(Some(*scope) == last_released))
            })
            .map(|(idx, _)| idx)?;
        if pick > 0 {
            self.fair_grants_total += 1;
        }
        let (scope, mut q) = self.waiting.remove(pick)?;
        let waiter = q.pop_front()?;
        if !q.is_empty() {
            self.waiting.push_back((scope, q));
        }
        Some((scope, waiter))
    }
}

pub(crate) struct StorageReadQueue {
    state: Mutex<ReadQueueState>,
}

pub(crate) struct StorageReadPermit {
    queue: Arc<StorageReadQueue>,
    scope: ScopeId,
    started: Instant,
    armed: bool,
}

impl StorageReadPermit {
    fn new(queue: Arc<StorageReadQueue>, scope: ScopeId) -> Self {
        Self {
            queue,
            scope,
            started: Instant::now(),
            armed: true,
        }
    }
}

impl Drop for StorageReadPermit {
    fn drop(&mut self) {
        if !self.armed {
            return;
        }
        self.armed = false;
        let now = Instant::now();
        let elapsed_us = now.saturating_duration_since(self.started).as_micros() as u64;
        self.queue.release(self.scope, now, elapsed_us);
    }
}

impl StorageReadQueue {
    fn new(capacity: usize) -> Arc<Self> {
        Arc::new(Self {
            state: Mutex::new(ReadQueueState::new(capacity)),
        })
    }

    fn try_acquire_or_enqueue_async(
        self: &Arc<Self>,
        scope: ScopeId,
    ) -> Result<StorageReadPermit, oneshot::Receiver<StorageReadPermit>> {
        let now = Instant::now();
        let mut state = self.state.lock();
        state.prune(now);
        state.touch_scope(scope, now);
        if state.can_run_now(scope, now) && !state.has_other_runnable_waiter(scope, now) {
            state.increment_active(scope);
            return Ok(StorageReadPermit::new(Arc::clone(self), scope));
        }
        if state.active_total < state.capacity {
            state.throttled_total += 1;
        }
        let (tx, rx) = oneshot::channel();
        state.enqueue(scope, ReadWaiter::Async(tx));
        Err(rx)
    }

    #[cfg(test)]
    pub(crate) async fn acquire_async(
        self: &Arc<Self>,
        scope: ScopeId,
    ) -> Result<StorageReadPermit, String> {
        self.acquire_async_with_cancel(scope, None).await
    }

    pub(crate) async fn acquire_async_with_cancel(
        self: &Arc<Self>,
        scope: ScopeId,
        cancel: Option<&StreamCancel>,
    ) -> Result<StorageReadPermit, String> {
        if cancel.is_some_and(StreamCancel::is_cancelled) {
            return Err("query cancelled".to_owned());
        }
        // Apply mClock-style proportional work-share pacing ONLY to a heavy
        // wide-scan scope while a lightweight scope is actively competing on
        // this storage node (zero delay for single-tenant or light scopes, and
        // zero worker thread held while sleeping).
        let pace_until = {
            let now = Instant::now();
            let mut state = self.state.lock();
            state.prune(now);
            state.touch_scope(scope, now);
            if state.is_heavy_under_contention(scope, now) {
                state
                    .stats
                    .get(&scope)
                    .map(|st| st.next_eligible_at)
                    .filter(|&until| until > now)
            } else {
                None
            }
        };
        if let Some(until) = pace_until {
            if let Some(c) = cancel {
                tokio::select! {
                    biased;
                    () = c.cancelled() => return Err("query cancelled".to_owned()),
                    () = tokio::time::sleep_until(until.into()) => {}
                }
            } else {
                tokio::time::sleep_until(until.into()).await;
            }
        }
        if cancel.is_some_and(StreamCancel::is_cancelled) {
            return Err("query cancelled".to_owned());
        }
        match self.try_acquire_or_enqueue_async(scope) {
            Ok(permit) => Ok(permit),
            Err(rx) => {
                if let Some(c) = cancel {
                    tokio::select! {
                        biased;
                        () = c.cancelled() => Err("query cancelled".to_owned()),
                        res = rx => res.map_err(|_| "storage read scheduler cancelled".to_owned()),
                    }
                } else {
                    rx.await
                        .map_err(|_| "storage read scheduler cancelled".to_owned())
                }
            }
        }
    }

    pub(crate) fn acquire_blocking_with_cancel(
        self: &Arc<Self>,
        scope: ScopeId,
        deadline: Option<Instant>,
        cancel: Option<&AtomicBool>,
    ) -> Result<StorageReadPermit, String> {
        if cancel.is_some_and(|flag| flag.load(Ordering::Relaxed)) {
            return Err("query cancelled".into());
        }
        let waiter = {
            let now = Instant::now();
            let mut state = self.state.lock();
            state.prune(now);
            state.touch_scope(scope, now);
            if state.can_run_now(scope, now) && !state.has_other_runnable_waiter(scope, now) {
                state.increment_active(scope);
                return Ok(StorageReadPermit::new(Arc::clone(self), scope));
            }
            if state.active_total < state.capacity {
                state.throttled_total += 1;
            }
            let waiter = Arc::new(SyncWaiter {
                abandoned: AtomicBool::new(false),
                slot: Mutex::new(None),
                wake: Condvar::new(),
            });
            state.enqueue(scope, ReadWaiter::Sync(Arc::clone(&waiter)));
            waiter
        };

        let mut guard = waiter.slot.lock();
        loop {
            if let Some(result) = guard.take() {
                if cancel.is_some_and(|flag| flag.load(Ordering::Relaxed)) {
                    // Drop any concurrently delivered permit outside the slot lock.
                    drop(guard);
                    drop(result);
                    return Err("query cancelled".into());
                }
                return result;
            }
            if cancel.is_some_and(|flag| flag.load(Ordering::Relaxed)) {
                waiter.abandoned.store(true, Ordering::Release);
                *guard = Some(Err("query cancelled".into()));
                return Err("query cancelled".into());
            }
            if let Some(flag) = cancel {
                let step = Instant::now() + CANCEL_WAIT_STEP;
                let until = deadline.map_or(step, |limit| limit.min(step));
                let timed = waiter.wake.wait_until(&mut guard, until).timed_out();
                if let Some(result) = guard.take() {
                    if flag.load(Ordering::Relaxed) {
                        drop(guard);
                        drop(result);
                        return Err("query cancelled".into());
                    }
                    return result;
                }
                if flag.load(Ordering::Relaxed) {
                    waiter.abandoned.store(true, Ordering::Release);
                    *guard = Some(Err("query cancelled".into()));
                    return Err("query cancelled".into());
                }
                if timed && deadline.is_some_and(|limit| Instant::now() >= limit) {
                    waiter.abandoned.store(true, Ordering::Release);
                    *guard = Some(Err("storage read queue deadline exceeded".into()));
                    return Err("storage read queue deadline exceeded".into());
                }
            } else if let Some(limit) = deadline {
                if waiter.wake.wait_until(&mut guard, limit).timed_out() {
                    if let Some(result) = guard.take() {
                        return result;
                    }
                    waiter.abandoned.store(true, Ordering::Release);
                    *guard = Some(Err("storage read queue deadline exceeded".into()));
                    return Err("storage read queue deadline exceeded".into());
                }
            } else {
                waiter.wake.wait(&mut guard);
            }
        }
    }

    fn release(self: &Arc<Self>, scope: ScopeId, now: Instant, elapsed_us: u64) {
        let mut to_deliver = Vec::new();
        {
            let mut state = self.state.lock();
            if let Some(st) = state.stats.get_mut(&scope) {
                st.record(now, elapsed_us);
            }
            if state.is_heavy_under_contention(scope, now) {
                let cooldown = Duration::from_micros(elapsed_us / 2).min(MAX_HEAVY_COOLDOWN);
                if let Some(st) = state.stats.get_mut(&scope) {
                    st.next_eligible_at = now + cooldown;
                }
            }
            state.decrement_active(scope);
            state.prune(now);
            while let Some((next_scope, waiter)) = state.pop_next_runnable(Some(scope), now) {
                state.increment_active(next_scope);
                to_deliver.push((next_scope, waiter));
            }
        }
        for (mut next_scope, mut waiter) in to_deliver {
            loop {
                let permit = StorageReadPermit::new(Arc::clone(self), next_scope);
                match waiter.deliver(permit) {
                    Ok(()) => break,
                    Err(mut returned) => {
                        returned.armed = false;
                        let replacement = {
                            let retry_now = Instant::now();
                            let mut state = self.state.lock();
                            state.decrement_active(next_scope);
                            state.prune(retry_now);
                            state
                                .pop_next_runnable(Some(next_scope), retry_now)
                                .map(|(s, w)| {
                                    state.increment_active(s);
                                    (s, w)
                                })
                        };
                        match replacement {
                            Some((s, w)) => {
                                next_scope = s;
                                waiter = w;
                            }
                            None => break,
                        }
                    }
                }
            }
        }
    }
}

/// Process-local storage scheduler with dedicated reserved lanes for control /
/// heartbeat, replication, WAL decode, maintenance, and weighted fair reads.
pub(crate) struct StorageScheduler {
    control: LanePool,
    governance: LanePool,
    governance_cancelled_before_run: Arc<AtomicU64>,
    replication: LanePool,
    wal_decode: LanePool,
    read_workers: LanePool,
    maintenance: LanePool,
    backup: LanePool,
    read_queue: Arc<StorageReadQueue>,
    read_capacity: usize,
}

impl StorageScheduler {
    pub(crate) fn new(read_slots: usize) -> Arc<Self> {
        let read_capacity = read_slots.clamp(1, 16);
        Arc::new(Self {
            control: LanePool::new("ctrl", CONTROL_WORKERS),
            governance: LanePool::new("gov", GOVERNANCE_WORKERS),
            governance_cancelled_before_run: Arc::new(AtomicU64::new(0)),
            replication: LanePool::new("repl", REPLICATION_WORKERS),
            wal_decode: LanePool::new("wal", WAL_DECODE_WORKERS),
            read_workers: LanePool::new("read", read_capacity.max(2)),
            maintenance: LanePool::new("maint", MAINTENANCE_WORKERS),
            backup: LanePool::new("backup", BACKUP_WORKERS),
            read_queue: StorageReadQueue::new(read_capacity),
            read_capacity,
        })
    }

    pub(crate) async fn run_control<T, F>(&self, work: F) -> Result<T, String>
    where
        T: Send + 'static,
        F: FnOnce() -> T + Send + 'static,
    {
        self.control.run(work).await
    }

    /// Runs read-only cardinality governance RPC 34 work on a dedicated bounded
    /// worker lane so heavy snapshot builds never block control-plane heartbeats,
    /// routing refreshes, or lease renewals. Cancelled or expired queued jobs are
    /// skipped before starting.
    pub(crate) async fn run_governance<T, F>(
        &self,
        cancel: Option<Arc<StreamCancel>>,
        deadline: Option<Instant>,
        work: F,
    ) -> Result<T, String>
    where
        T: Send + 'static,
        F: FnOnce() -> T + Send + 'static,
    {
        self.governance
            .run_cancellable(
                cancel,
                deadline,
                GOVERNANCE_MAX_QUEUED,
                Some(Arc::clone(&self.governance_cancelled_before_run)),
                work,
            )
            .await
    }

    #[cfg(test)]
    pub(crate) fn governance_cancelled_before_run_count(&self) -> u64 {
        self.governance_cancelled_before_run.load(Ordering::Relaxed)
    }

    pub(crate) async fn run_replication<T, F>(&self, work: F) -> Result<T, String>
    where
        T: Send + 'static,
        F: FnOnce() -> T + Send + 'static,
    {
        self.replication.run(work).await
    }

    pub(crate) async fn run_wal_decode<T, F>(&self, work: F) -> Result<T, String>
    where
        T: Send + 'static,
        F: FnOnce() -> T + Send + 'static,
    {
        self.wal_decode.run(work).await
    }

    pub(crate) async fn run_maintenance<T, F>(&self, work: F) -> Result<T, String>
    where
        T: Send + 'static,
        F: FnOnce() -> T + Send + 'static,
    {
        self.maintenance.run(work).await
    }

    /// Runs long-running disk backup RPCs on a dedicated bounded worker lane so
    /// checkpointing, copying, and hashing never starve `control` heartbeats or
    /// control-plane callbacks.
    pub(crate) async fn run_backup<T, F>(&self, work: F) -> Result<T, String>
    where
        T: Send + 'static,
        F: FnOnce() -> T + Send + 'static,
    {
        self.backup.run(work).await
    }

    /// Acquires a per-`ScopeId` weighted fair read permit asynchronously
    /// before dispatching the blocking scan onto the dedicated `Read` worker
    /// lane. Cancelled RPCs drop their queued waiter without tying up a worker.
    #[cfg(test)]
    pub(crate) async fn run_read<T, F>(&self, scope: ScopeId, work: F) -> Result<T, String>
    where
        T: Send + 'static,
        F: FnOnce() -> T + Send + 'static,
    {
        self.run_read_with_cancel(scope, None, work).await
    }

    pub(crate) async fn run_read_with_cancel<T, F>(
        &self,
        scope: ScopeId,
        cancel: Option<Arc<StreamCancel>>,
        work: F,
    ) -> Result<T, String>
    where
        T: Send + 'static,
        F: FnOnce() -> T + Send + 'static,
    {
        let permit = self
            .read_queue
            .acquire_async_with_cancel(scope, cancel.as_deref())
            .await?;
        if cancel.as_deref().is_some_and(StreamCancel::is_cancelled) {
            drop(permit);
            return Err("query cancelled".to_owned());
        }
        let check = cancel;
        self.read_workers
            .run(move || {
                let _permit = permit;
                if check.as_deref().is_some_and(StreamCancel::is_cancelled) {
                    return Err("query cancelled".to_owned());
                }
                Ok(work())
            })
            .await?
    }

    /// Acquires a per-`ScopeId` weighted fair read permit for an in-process
    /// local tablet read so local and remote scans share the same isolation
    /// boundary.
    #[cfg(test)]
    pub(crate) fn acquire_local_read(
        &self,
        scope: ScopeId,
        deadline: Option<Instant>,
    ) -> Result<StorageReadPermit, String> {
        self.acquire_local_read_with_cancel(scope, deadline, None)
    }

    pub(crate) fn acquire_local_read_with_cancel(
        &self,
        scope: ScopeId,
        deadline: Option<Instant>,
        cancel: Option<&AtomicBool>,
    ) -> Result<StorageReadPermit, String> {
        self.read_queue
            .acquire_blocking_with_cancel(scope, deadline, cancel)
    }

    pub(crate) fn append_metrics(&self, out: &mut String) {
        for (name, value) in [
            ("control_reserved_workers", CONTROL_WORKERS as u64),
            ("replication_reserved_workers", REPLICATION_WORKERS as u64),
            ("wal_decode_reserved_workers", WAL_DECODE_WORKERS as u64),
            ("read_capacity", self.read_capacity as u64),
            ("maintenance_reserved_workers", MAINTENANCE_WORKERS as u64),
            ("backup_reserved_workers", BACKUP_WORKERS as u64),
        ] {
            let _ = writeln!(out, "# TYPE hourwing_storage_scheduler_{name} gauge");
            let _ = writeln!(out, "hourwing_storage_scheduler_{name} {value}");
        }
        let (read_queued, read_fair_grants, read_throttled) = {
            let st = self.read_queue.state.lock();
            (st.queued_total, st.fair_grants_total, st.throttled_total)
        };
        for (name, value) in [
            ("control_executed_total", self.control.count()),
            ("replication_executed_total", self.replication.count()),
            ("wal_decode_executed_total", self.wal_decode.count()),
            ("read_executed_total", self.read_workers.count()),
            ("read_queued_total", read_queued),
            ("read_fair_grants_total", read_fair_grants),
            ("read_throttled_total", read_throttled),
            ("maintenance_executed_total", self.maintenance.count()),
            ("backup_executed_total", self.backup.count()),
        ] {
            let _ = writeln!(out, "# TYPE hourwing_storage_scheduler_{name} counter");
            let _ = writeln!(out, "hourwing_storage_scheduler_{name} {value}");
        }
    }
}

impl Default for StorageScheduler {
    fn default() -> Self {
        Self {
            control: LanePool::new("ctrl", CONTROL_WORKERS),
            governance: LanePool::new("gov", GOVERNANCE_WORKERS),
            governance_cancelled_before_run: Arc::new(AtomicU64::new(0)),
            replication: LanePool::new("repl", REPLICATION_WORKERS),
            wal_decode: LanePool::new("wal", WAL_DECODE_WORKERS),
            read_workers: LanePool::new("read", 4),
            maintenance: LanePool::new("maint", MAINTENANCE_WORKERS),
            backup: LanePool::new("backup", BACKUP_WORKERS),
            read_queue: StorageReadQueue::new(4),
            read_capacity: 4,
        }
    }
}

/// Lightweight scope extractor for incoming read peer RPCs so the storage node
/// can admit and fair-queue requests by `ScopeId` without changing wire format.
pub(crate) fn extract_read_scope(method: u8, body: &[u8]) -> ScopeId {
    #[derive(serde::Deserialize)]
    struct PeekRead {
        #[serde(default)]
        scopes: Vec<ScopeId>,
    }
    #[derive(serde::Deserialize)]
    struct PeekRate {
        scope: ScopeId,
    }
    #[derive(serde::Deserialize)]
    struct PeekNodeWindow {
        plan: PeekRate,
    }
    #[derive(serde::Deserialize)]
    struct PeekExemplar {
        scope_id: ScopeId,
    }

    match method {
        crate::peer_rpc::READ | crate::peer_rpc::READ_BATCH => {
            serde_json::from_slice::<PeekRead>(body)
                .ok()
                .and_then(|r| r.scopes.first().copied())
                .unwrap_or(ScopeId::DEFAULT)
        }
        crate::peer_rpc::READ_PARTIAL_RATE => serde_json::from_slice::<PeekRate>(body)
            .map(|r| r.scope)
            .unwrap_or(ScopeId::DEFAULT),
        crate::peer_rpc::READ_WINDOW_NODE => serde_json::from_slice::<PeekNodeWindow>(body)
            .map(|r| r.plan.scope)
            .unwrap_or(ScopeId::DEFAULT),
        crate::peer_rpc::METADATA_READ => {
            serde_json::from_slice::<(ScopeId, serde::de::IgnoredAny)>(body)
                .map(|(scope, _)| scope)
                .unwrap_or(ScopeId::DEFAULT)
        }
        crate::peer_rpc::EXEMPLAR_READ => serde_json::from_slice::<PeekExemplar>(body)
            .map(|r| r.scope_id)
            .unwrap_or(ScopeId::DEFAULT),
        _ => ScopeId::DEFAULT,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Barrier;

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn reserved_control_and_replication_lanes_do_not_starve_under_read_and_maintenance_saturation(
    ) {
        let sched = StorageScheduler::new(2);
        let release = Arc::new(Barrier::new(5));
        let mut holders = Vec::new();
        for _ in 0..2 {
            let s = Arc::clone(&sched);
            let b = Arc::clone(&release);
            holders.push(tokio::spawn(async move {
                s.run_read(ScopeId(10), move || {
                    b.wait();
                })
                .await
                .unwrap();
            }));
        }
        for _ in 0..2 {
            let s = Arc::clone(&sched);
            let b = Arc::clone(&release);
            holders.push(tokio::spawn(async move {
                s.run_maintenance(move || {
                    b.wait();
                })
                .await
                .unwrap();
            }));
        }
        // Let read and maintenance workers enter the barrier.
        tokio::time::sleep(Duration::from_millis(25)).await;

        let started = Instant::now();
        let (ctrl, repl, wal) = tokio::join!(
            sched.run_control(|| 42u32),
            sched.run_replication(|| 43u32),
            sched.run_wal_decode(|| 44u32),
        );
        assert_eq!(ctrl.unwrap(), 42);
        assert_eq!(repl.unwrap(), 43);
        assert_eq!(wal.unwrap(), 44);
        assert!(
            started.elapsed() < Duration::from_millis(200),
            "reserved lanes stalled behind saturated read/maintenance lanes: {:?}",
            started.elapsed()
        );

        release.wait();
        for h in holders {
            h.await.unwrap();
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn read_queue_is_work_conserving_alone_and_reserves_headroom_against_heavy_noisy_scope() {
        let queue = StorageReadQueue::new(2);
        let noisy = ScopeId(100);
        let quiet = ScopeId(200);

        // Single-scope work-conserving: noisy can hold both slots when alone.
        let p1 = queue.acquire_async(noisy).await.unwrap();
        let p2 = queue.acquire_async(noisy).await.unwrap();
        drop((p1, p2));

        // Seed realistic heavy vs light stats.
        {
            let now = Instant::now();
            let mut st = queue.state.lock();
            st.touch_scope(noisy, now);
            st.touch_scope(quiet, now);
            st.stats.get_mut(&noisy).unwrap().record(now, 30_000);
            st.stats.get_mut(&quiet).unwrap().record(now, 1_000);
        }

        // Under multi-scope contention, heavy noisy scope is capped to 1/2 slots
        // so quiet scope acquires the reserved fast-lane slot with zero wait.
        let held_noisy = queue.acquire_async(noisy).await.unwrap();
        let queued_noisy = {
            let q = Arc::clone(&queue);
            tokio::spawn(async move { q.acquire_async(noisy).await.unwrap() })
        };
        tokio::time::sleep(Duration::from_millis(15)).await;
        assert!(
            !queued_noisy.is_finished(),
            "heavy noisy scope should be capped to leave headroom under contention"
        );

        let started = Instant::now();
        let fast_quiet = queue.acquire_async(quiet).await.unwrap();
        assert!(started.elapsed() < Duration::from_millis(50));
        drop(fast_quiet);
        drop(held_noisy);

        let second_noisy = tokio::time::timeout(Duration::from_millis(200), queued_noisy)
            .await
            .expect("queued noisy scope should proceed once first finishes")
            .unwrap();
        drop(second_noisy);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn quiet_scope_preempts_noisy_backlog_and_dropped_waiter_never_leaks_permits() {
        let queue = StorageReadQueue::new(1);
        let noisy = ScopeId(1);
        let quiet = ScopeId(2);

        let held = queue.acquire_async(noisy).await.unwrap();
        let order = Arc::new(Mutex::new(Vec::new()));

        let noisy_waiter = {
            let q = Arc::clone(&queue);
            let ord = Arc::clone(&order);
            tokio::spawn(async move {
                let p = q.acquire_async(noisy).await.unwrap();
                ord.lock().push("noisy");
                drop(p);
            })
        };
        // Cancelled waiter should never leak a permit.
        let dropped = queue.try_acquire_or_enqueue_async(noisy).err().unwrap();
        drop(dropped);

        tokio::time::sleep(Duration::from_millis(10)).await;
        let quiet_waiter = {
            let q = Arc::clone(&queue);
            let ord = Arc::clone(&order);
            tokio::spawn(async move {
                let p = q.acquire_async(quiet).await.unwrap();
                ord.lock().push("quiet");
                drop(p);
            })
        };
        tokio::time::sleep(Duration::from_millis(10)).await;
        drop(held);

        quiet_waiter.await.unwrap();
        noisy_waiter.await.unwrap();
        assert_eq!(*order.lock(), vec!["quiet", "noisy"]);

        // Verify permit was cleanly returned.
        let final_permit = queue.acquire_async(quiet).await.unwrap();
        drop(final_permit);
    }

    #[test]
    fn blocking_local_read_waiter_cancels_promptly_and_hands_slot_to_next_waiter() {
        let sched = StorageScheduler::new(1);
        let held = sched
            .acquire_local_read_with_cancel(ScopeId(10), None, None)
            .unwrap();

        let cancel = Arc::new(AtomicBool::new(false));
        let s1 = Arc::clone(&sched);
        let c1 = Arc::clone(&cancel);
        let cancelled_waiter = std::thread::spawn(move || {
            let t0 = Instant::now();
            let res = s1.acquire_local_read_with_cancel(
                ScopeId(11),
                Some(Instant::now() + Duration::from_secs(10)),
                Some(c1.as_ref()),
            );
            (res.err(), t0.elapsed())
        });

        let s2 = Arc::clone(&sched);
        let next_waiter = std::thread::spawn(move || {
            let p = s2
                .acquire_local_read_with_cancel(
                    ScopeId(12),
                    Some(Instant::now() + Duration::from_secs(5)),
                    None,
                )
                .expect("subsequent waiter should receive freed slot");
            drop(p);
        });

        std::thread::sleep(Duration::from_millis(20));
        cancel.store(true, Ordering::Relaxed);
        let (err, elapsed) = cancelled_waiter.join().unwrap();
        assert_eq!(err.as_deref(), Some("query cancelled"));
        assert!(
            elapsed < Duration::from_secs(1),
            "blocking local read cancel took {elapsed:?}"
        );

        drop(held);
        next_waiter.join().unwrap();
        let final_p = sched.acquire_local_read(ScopeId(10), None).unwrap();
        drop(final_p);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn backup_lane_saturation_does_not_starve_control_or_replication_lanes() {
        let sched = StorageScheduler::new(2);
        let release = Arc::new(Barrier::new(BACKUP_WORKERS + 1));
        let mut holders = Vec::new();
        for _ in 0..BACKUP_WORKERS {
            let s = Arc::clone(&sched);
            let b = Arc::clone(&release);
            holders.push(tokio::spawn(async move {
                s.run_backup(move || {
                    b.wait();
                })
                .await
                .unwrap();
            }));
        }
        tokio::time::sleep(Duration::from_millis(25)).await;

        let started = Instant::now();
        let (ctrl, repl) = tokio::join!(sched.run_control(|| 7u32), sched.run_replication(|| 8u32));
        assert_eq!(ctrl.unwrap(), 7);
        assert_eq!(repl.unwrap(), 8);
        assert!(
            started.elapsed() < Duration::from_millis(200),
            "control/replication stalled behind saturated backup lane: {:?}",
            started.elapsed()
        );

        release.wait();
        for h in holders {
            h.await.unwrap();
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn w8_d1_governance_lane_isolation_cancel_before_run_and_bounded_queue() {
        let sched = StorageScheduler::new(2);
        let release = Arc::new(Barrier::new(GOVERNANCE_WORKERS + 1));
        let mut holders = Vec::new();
        for _ in 0..GOVERNANCE_WORKERS {
            let s = Arc::clone(&sched);
            let b = Arc::clone(&release);
            holders.push(tokio::spawn(async move {
                s.run_governance(None, None, move || {
                    b.wait();
                })
                .await
                .unwrap();
            }));
        }
        tokio::time::sleep(Duration::from_millis(25)).await;

        // 1. Control (heartbeats/routing) and replication MUST NOT stall behind saturated governance workers.
        let started = Instant::now();
        let (ctrl, repl) =
            tokio::join!(sched.run_control(|| 11u32), sched.run_replication(|| 12u32));
        assert_eq!(ctrl.unwrap(), 11);
        assert_eq!(repl.unwrap(), 12);
        assert!(
            started.elapsed() < Duration::from_millis(200),
            "control/replication stalled behind saturated governance lane: {:?}",
            started.elapsed()
        );

        // 2. A queued governance job cancelled BEFORE dequeue must never execute its closure.
        let ran_cancelled = Arc::new(AtomicBool::new(false));
        let cancel_tok = StreamCancel::new();
        let s_cancel = Arc::clone(&sched);
        let c_clone = Arc::clone(&cancel_tok);
        let ran_flag = Arc::clone(&ran_cancelled);
        let queued_cancelled = tokio::spawn(async move {
            s_cancel
                .run_governance(Some(c_clone), None, move || {
                    ran_flag.store(true, Ordering::SeqCst);
                })
                .await
        });

        // 3. Fill remaining queue slots and verify bounded queue rejects overflow with busy.
        let mut extra_handles = Vec::new();
        for _ in 1..GOVERNANCE_MAX_QUEUED {
            let s = Arc::clone(&sched);
            extra_handles.push(tokio::spawn(async move {
                s.run_governance(None, None, || 1u8).await
            }));
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
        let overflow = sched.run_governance(None, None, || 1u8).await;
        assert!(
            overflow.as_ref().is_err_and(|e| e.contains("busy")),
            "expected bounded governance queue backpressure, got {overflow:?}"
        );

        // Trigger cancellation before releasing workers.
        cancel_tok.trigger();
        release.wait();

        for h in holders {
            h.await.unwrap();
        }
        let cancelled_res = queued_cancelled.await.unwrap();
        assert!(cancelled_res.is_err(), "cancelled queued job must fail");
        assert!(
            !ran_cancelled.load(Ordering::SeqCst),
            "cancelled queued governance job must never start"
        );
        assert!(sched.governance_cancelled_before_run_count() >= 1);
        for h in extra_handles {
            assert_eq!(h.await.unwrap().unwrap(), 1u8);
        }
    }
}
