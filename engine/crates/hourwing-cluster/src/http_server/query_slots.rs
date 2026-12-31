// SPDX-License-Identifier: Apache-2.0

//! PromQL dispatch under the existing execution semaphore. Schedules across
//! tenants with least-active / round-robin fairness, bounds each tenant's
//! outstanding work so one noisy tenant cannot exhaust admission, and prefers
//! a previously short instant query over queued large replies within a tenant.
//! The HTTP admission semaphore bounds both the workers and this queue.

use parking_lot::Mutex;
use std::collections::{hash_map::RandomState, HashMap, VecDeque};
use std::fmt::Write;
use std::hash::{BuildHasher, Hash, Hasher};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::{oneshot, OwnedSemaphorePermit, Semaphore};

const HINTS: usize = 512;
const TTL: Duration = Duration::from_secs(30);
const MAX_BYPASSES: usize = 2;
pub(super) const MAX_TENANT_OUTSTANDING: usize = 16;
const SCOPE_ACTIVE_TTL: Duration = Duration::from_secs(10);
const SCOPE_COMPETE_TTL: Duration = Duration::from_secs(5);
const SCOPE_DECAY_STEP: Duration = Duration::from_secs(2);
const HEAVY_QUERY_EWMA_US: u64 = 15_000;
const LIGHT_QUERY_EWMA_US: u64 = 8_000;
const HEAVY_QUERY_WORK_RATIO: u64 = 3;
const MIN_HEAVY_QUERY_WORK_US: u64 = 30_000;

#[derive(Clone, Copy, Debug)]
struct ScopeQueryStats {
    last_seen: Instant,
    decayed_at: Instant,
    ewma_us: u64,
    window_work_us: u64,
}

impl ScopeQueryStats {
    fn new(now: Instant) -> Self {
        Self {
            last_seen: now,
            decayed_at: now,
            ewma_us: 0,
            window_work_us: 0,
        }
    }

    fn decay(&mut self, now: Instant) {
        let elapsed = now.saturating_duration_since(self.decayed_at);
        let steps = (elapsed.as_nanos() / SCOPE_DECAY_STEP.as_nanos()) as u32;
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
    }
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Class {
    Short,
    Large,
    Unknown,
}

#[derive(Clone, Copy)]
struct Hint {
    digest: u64,
    observed: Instant,
    class: Class,
}

struct Waiter {
    class: Class,
    sender: oneshot::Sender<Permit>,
}

struct TenantQueue {
    tenant: u64,
    scope: u64,
    waiting: VecDeque<Waiter>,
    bypasses: usize,
}

impl TenantQueue {
    fn new(tenant: u64, scope: u64) -> Self {
        Self {
            tenant,
            scope,
            waiting: VecDeque::new(),
            bypasses: 0,
        }
    }

    fn next(&mut self) -> Option<(Waiter, bool)> {
        // `State::next` already pruned closed waiters under the same lock.
        // Do not retain again here: if a sole waiter disconnected in between,
        // letting `Permit::drop` observe the failed send keeps the loop going
        // so other queued tenants/products never lose a wakeup.
        // Preserve order within each class. Do not leapfrog an unmeasured
        // request. After two priority grants the oldest waiter goes next.
        if self.bypasses < MAX_BYPASSES {
            if let Some(i) = self.waiting.iter().position(|w| w.class != Class::Large) {
                if i > 0 && self.waiting[i].class == Class::Short {
                    self.bypasses += 1;
                    return self.waiting.remove(i).map(|w| (w, true));
                }
            }
        }
        self.bypasses = 0;
        self.waiting.pop_front().map(|w| (w, false))
    }
}

struct State {
    capacity: usize,
    hints: Box<[Option<Hint>]>,
    tenants: VecDeque<TenantQueue>,
    reading: HashMap<(u64, u64), usize>,
    active_by_tenant: HashMap<u64, usize>,
    active_by_scope: HashMap<u64, usize>,
    scope_stats: HashMap<u64, ScopeQueryStats>,
    max_outstanding_per_tenant: usize,
    queued: u64,
    prioritized: u64,
    tenant_rejections: u64,
}

impl State {
    fn classify(&self, key: Option<u64>, now: Instant) -> Class {
        let Some(digest) = key else {
            return Class::Unknown;
        };
        self.hints[digest as usize % HINTS]
            .filter(|h| h.digest == digest && now.saturating_duration_since(h.observed) < TTL)
            .map_or(Class::Unknown, |h| h.class)
    }

    fn prune(&mut self) {
        let now = Instant::now();
        for queue in &mut self.tenants {
            queue.waiting.retain(|w| !w.sender.is_closed());
        }
        self.tenants.retain(|q| !q.waiting.is_empty());
        self.scope_stats.retain(|scope, st| {
            self.active_by_scope.contains_key(scope)
                || self.tenants.iter().any(|q| q.scope == *scope)
                || self.reading.keys().any(|&(_, s)| s == *scope)
                || now.saturating_duration_since(st.last_seen) < SCOPE_ACTIVE_TTL
        });
        for st in self.scope_stats.values_mut() {
            st.decay(now);
        }
    }

    fn touch_scope(&mut self, scope: u64, now: Instant) {
        let entry = self
            .scope_stats
            .entry(scope)
            .or_insert_with(|| ScopeQueryStats::new(now));
        entry.decay(now);
        entry.last_seen = now;
    }

    fn is_heavy_under_contention(&self, scope: u64, class: Class, now: Instant) -> bool {
        if self.capacity < 2 || self.scope_stats.len() < 2 {
            return false;
        }
        let Some(mine) = self.scope_stats.get(&scope) else {
            return false;
        };
        let mut min_other_work = None::<u64>;
        let mut has_light_other = false;
        for (&other, st) in &self.scope_stats {
            if other == scope {
                continue;
            }
            let active_now = self.active_by_scope.contains_key(&other)
                || now.saturating_duration_since(st.last_seen) < SCOPE_COMPETE_TTL;
            if !active_now {
                continue;
            }
            if st.window_work_us > 0 {
                min_other_work =
                    Some(min_other_work.map_or(st.window_work_us, |m| m.min(st.window_work_us)));
            }
            if st.ewma_us < LIGHT_QUERY_EWMA_US {
                has_light_other = true;
            }
        }
        let work_heavy = min_other_work.is_some_and(|min_other| {
            mine.window_work_us >= MIN_HEAVY_QUERY_WORK_US
                && mine.window_work_us >= min_other.saturating_mul(HEAVY_QUERY_WORK_RATIO)
        });
        let latency_heavy =
            (mine.ewma_us >= HEAVY_QUERY_EWMA_US || class == Class::Large) && has_light_other;
        work_heavy || latency_heavy
    }

    fn scope_cap(&self, scope: u64, class: Class, now: Instant) -> usize {
        if self.is_heavy_under_contention(scope, class, now) {
            // Reserve gateway CPU and JSON-serialization headroom for quiet
            // alerting tenants/products by capping a heavy wide-scan scope to 1
            // concurrent evaluation per gateway while competing; single-tenant
            // workloads still borrow 100% of `capacity`.
            1
        } else {
            self.capacity
        }
    }

    fn outstanding_scope(&self, scope: u64) -> usize {
        let active = self.active_by_scope.get(&scope).copied().unwrap_or(0);
        let queued = self
            .tenants
            .iter()
            .filter(|q| q.scope == scope)
            .map(|q| q.waiting.len())
            .sum::<usize>();
        let reading = self
            .reading
            .iter()
            .filter(|(&(_, s), _)| s == scope)
            .map(|(_, &c)| c)
            .sum::<usize>();
        active + queued + reading
    }

    fn outstanding_tenant(&self, tenant: u64) -> usize {
        let active = self.active_by_tenant.get(&tenant).copied().unwrap_or(0);
        let queued = self
            .tenants
            .iter()
            .filter(|q| q.tenant == tenant)
            .map(|q| q.waiting.len())
            .sum::<usize>();
        let reading = self
            .reading
            .iter()
            .filter(|(&(t, _), _)| t == tenant)
            .map(|(_, &c)| c)
            .sum::<usize>();
        active + queued + reading
    }

    fn increment_reading(&mut self, tenant: u64, scope: u64) {
        *self.reading.entry((tenant, scope)).or_insert(0) += 1;
    }

    fn decrement_reading(&mut self, tenant: u64, scope: u64) {
        if let Some(count) = self.reading.get_mut(&(tenant, scope)) {
            if *count <= 1 {
                self.reading.remove(&(tenant, scope));
            } else {
                *count -= 1;
            }
        }
    }

    /// When a tenant is at its total outstanding cap, allow a less-loaded sibling
    /// product (`n`) to displace the newest queued waiter of the most-loaded
    /// sibling product (`v`) when `v >= n + 2`. Never interrupts active or
    /// body-reading requests, and never ping-pongs (`v - 1 >= n + 1`).
    fn evict_for(&mut self, tenant: u64, scope: u64) -> Option<Waiter> {
        let newcomer = self.outstanding_scope(scope);
        let victim_idx = self
            .tenants
            .iter()
            .enumerate()
            .filter(|(_, q)| q.tenant == tenant && q.scope != scope && !q.waiting.is_empty())
            .map(|(idx, q)| (idx, self.outstanding_scope(q.scope), q.waiting.len()))
            .filter(|&(_, victim_total, _)| victim_total >= newcomer.saturating_add(2))
            .max_by_key(|&(_, victim_total, waiting)| (victim_total, waiting))
            .map(|(idx, _, _)| idx)?;
        let evicted = self.tenants[victim_idx].waiting.pop_back()?;
        if self.tenants[victim_idx].waiting.is_empty() {
            self.tenants.remove(victim_idx);
        }
        self.tenant_rejections += 1;
        Some(evicted)
    }

    fn increment_active(&mut self, tenant: u64, scope: u64) {
        *self.active_by_tenant.entry(tenant).or_insert(0) += 1;
        *self.active_by_scope.entry(scope).or_insert(0) += 1;
    }

    fn decrement_active(&mut self, tenant: u64, scope: u64) {
        if let Some(count) = self.active_by_tenant.get_mut(&tenant) {
            if *count <= 1 {
                self.active_by_tenant.remove(&tenant);
            } else {
                *count -= 1;
            }
        }
        if let Some(count) = self.active_by_scope.get_mut(&scope) {
            if *count <= 1 {
                self.active_by_scope.remove(&scope);
            } else {
                *count -= 1;
            }
        }
    }

    fn enqueue(&mut self, tenant: u64, scope: u64, waiter: Waiter) {
        if let Some(queue) = self
            .tenants
            .iter_mut()
            .find(|q| q.tenant == tenant && q.scope == scope)
        {
            queue.waiting.push_back(waiter);
        } else {
            let mut queue = TenantQueue::new(tenant, scope);
            queue.waiting.push_back(waiter);
            self.tenants.push_back(queue);
        }
        self.queued += 1;
    }

    fn next(
        &mut self,
        last_released_tenant: Option<u64>,
        last_released_scope: Option<u64>,
    ) -> Option<(u64, u64, Waiter)> {
        self.prune();
        if self.tenants.is_empty() {
            return None;
        }
        let now = Instant::now();
        let pick = self
            .tenants
            .iter()
            .enumerate()
            .filter(|(_, q)| {
                let class = q.waiting.front().map_or(Class::Unknown, |w| w.class);
                let active_scope = self.active_by_scope.get(&q.scope).copied().unwrap_or(0);
                active_scope < self.scope_cap(q.scope, class, now)
            })
            .min_by_key(|(_, q)| {
                let active_t = self.active_by_tenant.get(&q.tenant).copied().unwrap_or(0);
                let active_s = self.active_by_scope.get(&q.scope).copied().unwrap_or(0);
                let work_s = self
                    .scope_stats
                    .get(&q.scope)
                    .map_or(0, |st| st.window_work_us);
                (
                    active_t,
                    active_s,
                    work_s,
                    usize::from(Some(q.tenant) == last_released_tenant),
                    usize::from(Some(q.scope) == last_released_scope),
                )
            })
            .map(|(idx, _)| idx)?;
        let mut queue = self.tenants.remove(pick)?;
        let (waiter, prioritized) = queue.next()?;
        if prioritized {
            self.prioritized += 1;
        }
        let tenant = queue.tenant;
        let scope = queue.scope;
        if !queue.waiting.is_empty() {
            self.tenants.push_back(queue);
        }
        Some((tenant, scope, waiter))
    }

    #[cfg(test)]
    fn waiting_len(&self) -> usize {
        self.tenants.iter().map(|q| q.waiting.len()).sum()
    }
    #[cfg(test)]
    fn reading_len(&self) -> usize {
        self.reading.values().sum()
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct TenantLimitExceeded;

pub(super) struct Reservation {
    queue: Arc<QuerySlots>,
    tenant: u64,
    scope: u64,
    armed: bool,
}

impl Drop for Reservation {
    fn drop(&mut self) {
        if self.armed {
            self.queue
                .state
                .lock()
                .decrement_reading(self.tenant, self.scope);
        }
    }
}

pub(super) enum SlotTicket {
    Ready(Permit),
    Queued(oneshot::Receiver<Permit>),
}

pub(super) struct QuerySlots {
    permits: Arc<Semaphore>,
    hashes: RandomState,
    state: Mutex<State>,
}

pub(super) struct Permit {
    queue: Arc<QuerySlots>,
    token: Option<OwnedSemaphorePermit>,
    tenant: u64,
    scope: u64,
    started: Instant,
}

impl QuerySlots {
    pub(super) fn new(count: usize) -> Arc<Self> {
        Self::with_tenant_limit(count, MAX_TENANT_OUTSTANDING)
    }

    pub(super) fn with_tenant_limit(count: usize, max_outstanding_per_tenant: usize) -> Arc<Self> {
        let capacity = count.max(1);
        Arc::new(Self {
            permits: Arc::new(Semaphore::new(capacity)),
            hashes: RandomState::new(),
            state: Mutex::new(State {
                capacity,
                hints: vec![None; HINTS].into_boxed_slice(),
                tenants: VecDeque::new(),
                reading: HashMap::new(),
                active_by_tenant: HashMap::new(),
                active_by_scope: HashMap::new(),
                scope_stats: HashMap::new(),
                max_outstanding_per_tenant: max_outstanding_per_tenant.max(1),
                queued: 0,
                prioritized: 0,
                tenant_rejections: 0,
            }),
        })
    }

    /// Hash a tenant namespace into a private scheduler bucket without keeping
    /// raw tenant strings in scheduler memory or metric labels.
    pub(super) fn tenant_id(&self, tenant: Option<&str>) -> u64 {
        let Some(name) = tenant.filter(|s| !s.is_empty()) else {
            return 0;
        };
        self.hashes.hash_one(name).max(1)
    }

    /// Hash a full product `RouteKey` (`namespace` or `namespace:product`) for
    /// second-level product isolation inside the same tenant. Uses the same
    /// hasher as [`Self::tenant_id`] so single-level routes share one identity.
    pub(super) fn scope_id(&self, route_key: Option<&str>) -> u64 {
        self.tenant_id(route_key)
    }

    /// Only the keyed digest survives. Include the route, request headers and
    /// options. An instant evaluation may advance without changing the hint.
    pub(super) fn key(
        &self,
        uri: &str,
        headers: &[(Vec<u8>, Vec<u8>)],
        params: &[(String, String)],
        range: bool,
    ) -> Option<u64> {
        let path = uri.split('?').next()?;
        let mut left = (16_usize << 10).checked_sub(path.len())?;
        let mut hash = self.hashes.build_hasher();
        (path, range, headers.len()).hash(&mut hash);
        for pair in headers {
            left = left.checked_sub(pair.0.len() + pair.1.len() + 2)?;
            pair.hash(&mut hash);
        }
        for pair in params {
            left = left.checked_sub(pair.0.len() + pair.1.len() + 2)?;
            if range || pair.0 != "time" {
                pair.hash(&mut hash);
            }
        }
        Some(hash.finish())
    }

    pub(super) fn observe(&self, key: Option<u64>, range: bool, bytes: usize, elapsed: Duration) {
        let Some(digest) = key else { return };
        let now = Instant::now();
        let mut state = self.state.lock();
        let class = if bytes >= 64 << 10 {
            Class::Large
        } else if !range && bytes <= 4096 {
            // A congested call is not evidence of a fast path. Keep an
            // earlier short observation only until its original expiry.
            if elapsed > Duration::from_millis(10) {
                if state.classify(key, now) == Class::Short {
                    return;
                }
                Class::Unknown
            } else {
                Class::Short
            }
        } else {
            Class::Unknown
        };
        state.hints[digest as usize % HINTS] = Some(Hint {
            digest,
            observed: now,
            class,
        });
    }

    #[cfg(test)]
    pub(super) fn try_acquire_or_enqueue(
        self: &Arc<Self>,
        tenant: u64,
        key: Option<u64>,
    ) -> Result<SlotTicket, TenantLimitExceeded> {
        self.try_acquire_or_enqueue_scoped(tenant, tenant, key)
    }

    /// Reserves one slot against both the product and tenant total caps before
    /// reading a POST request body (blocking slow POST floods from exhausting
    /// global admission). Never evicts queued siblings because the request body
    /// and query parameters have not yet been validated.
    pub(super) fn reserve_reading(
        self: &Arc<Self>,
        tenant: u64,
        scope: u64,
    ) -> Result<Reservation, TenantLimitExceeded> {
        let now = Instant::now();
        let mut state = self.state.lock();
        // Cancelled waiters cannot consume a tenant/product's outstanding share.
        state.prune();
        state.touch_scope(scope, now);
        if state.outstanding_scope(scope) >= state.max_outstanding_per_tenant
            || state.outstanding_tenant(tenant) >= state.max_outstanding_per_tenant
        {
            state.tenant_rejections += 1;
            return Err(TenantLimitExceeded);
        }
        state.increment_reading(tenant, scope);
        Ok(Reservation {
            queue: self.clone(),
            tenant,
            scope,
            armed: true,
        })
    }

    fn enqueue_locked(
        self: &Arc<Self>,
        state: &mut State,
        tenant: u64,
        scope: u64,
        key: Option<u64>,
        now: Instant,
    ) -> SlotTicket {
        let class = state.classify(key, now);
        let active_scope = state.active_by_scope.get(&scope).copied().unwrap_or(0);
        let under_cap = active_scope < state.scope_cap(scope, class, now);
        let other_runnable_waiting = state.tenants.iter().any(|q| {
            if q.scope == scope || q.waiting.is_empty() {
                return false;
            }
            let other_class = q.waiting.front().map_or(Class::Unknown, |w| w.class);
            let other_active = state.active_by_scope.get(&q.scope).copied().unwrap_or(0);
            other_active < state.scope_cap(q.scope, other_class, now)
        });
        if under_cap && !other_runnable_waiting {
            if let Ok(token) = self.permits.clone().try_acquire_owned() {
                state.increment_active(tenant, scope);
                return SlotTicket::Ready(Permit {
                    queue: self.clone(),
                    token: Some(token),
                    tenant,
                    scope,
                    started: now,
                });
            }
        }
        let (sender, rx) = oneshot::channel();
        state.enqueue(tenant, scope, Waiter { class, sender });
        SlotTicket::Queued(rx)
    }

    /// Converts a validated POST body-reading [`Reservation`] into an active
    /// [`Permit`] or queued ticket under a single lock acquisition.
    pub(super) fn enqueue_reserved(
        self: &Arc<Self>,
        mut reservation: Reservation,
        key: Option<u64>,
    ) -> SlotTicket {
        let now = Instant::now();
        let tenant = reservation.tenant;
        let scope = reservation.scope;
        let mut state = self.state.lock();
        state.prune();
        state.touch_scope(scope, now);
        reservation.armed = false;
        state.decrement_reading(tenant, scope);
        self.enqueue_locked(&mut state, tenant, scope, key, now)
    }

    /// Acquires a slot or enqueues a validated query, enforcing both product
    /// and tenant total caps and allowing sibling eviction only after request
    /// parameters and PromQL syntax have been validated.
    pub(super) fn try_acquire_or_enqueue_scoped(
        self: &Arc<Self>,
        tenant: u64,
        scope: u64,
        key: Option<u64>,
    ) -> Result<SlotTicket, TenantLimitExceeded> {
        let now = Instant::now();
        let mut evicted = None;
        let result = {
            let mut state = self.state.lock();
            state.prune();
            state.touch_scope(scope, now);
            if state.outstanding_scope(scope) >= state.max_outstanding_per_tenant {
                state.tenant_rejections += 1;
                Err(TenantLimitExceeded)
            } else if state.outstanding_tenant(tenant) >= state.max_outstanding_per_tenant {
                if let Some(waiter) = state.evict_for(tenant, scope) {
                    evicted = Some(waiter);
                    Ok(self.enqueue_locked(&mut state, tenant, scope, key, now))
                } else {
                    state.tenant_rejections += 1;
                    Err(TenantLimitExceeded)
                }
            } else {
                Ok(self.enqueue_locked(&mut state, tenant, scope, key, now))
            }
        };
        drop(evicted);
        result
    }

    #[cfg(test)]
    pub(super) async fn acquire(self: &Arc<Self>, key: Option<u64>) -> Permit {
        self.acquire_for_tenant(0, key)
            .await
            .expect("default tenant limit exceeded in test")
    }

    #[cfg(test)]
    pub(super) async fn acquire_for_tenant(
        self: &Arc<Self>,
        tenant: u64,
        key: Option<u64>,
    ) -> Result<Permit, TenantLimitExceeded> {
        match self.try_acquire_or_enqueue(tenant, key)? {
            SlotTicket::Ready(permit) => Ok(permit),
            SlotTicket::Queued(rx) => Ok(rx.await.expect("query queue lost a live waiter")),
        }
    }

    pub(super) fn append_metrics(&self, out: &mut String) {
        let state = self.state.lock();
        for (name, value) in [
            ("queued", state.queued),
            ("prioritized", state.prioritized),
            ("tenant_rejections", state.tenant_rejections),
        ] {
            let _ = writeln!(
                out,
                "# TYPE hourwing_promql_{name}_total counter\nhourwing_promql_{name}_total {value}"
            );
        }
    }

    #[cfg(test)]
    pub(super) fn available_permits(&self) -> usize {
        self.permits.available_permits()
    }
}

impl Drop for Permit {
    fn drop(&mut self) {
        let Some(mut token) = self.token.take() else {
            return;
        };
        let mut release_tenant = self.tenant;
        let mut release_scope = self.scope;
        let now = Instant::now();
        let elapsed_us = now.saturating_duration_since(self.started).as_micros() as u64;
        let mut recorded = false;
        loop {
            let next = {
                let mut state = self.queue.state.lock();
                if !recorded {
                    if let Some(st) = state.scope_stats.get_mut(&release_scope) {
                        st.record(now, elapsed_us);
                    }
                    recorded = true;
                }
                state.decrement_active(release_tenant, release_scope);
                let Some((next_tenant, next_scope, waiter)) =
                    state.next(Some(release_tenant), Some(release_scope))
                else {
                    // Release under the same mutex as try-acquire and enqueue.
                    // Otherwise an arrival can miss the last release.
                    drop(token);
                    return;
                };
                state.increment_active(next_tenant, next_scope);
                (next_tenant, next_scope, waiter)
            };
            // Send outside the lock. Cancellation can race delivery. The
            // receiver either owns the same token or we pass it on here.
            match next.2.sender.send(Permit {
                queue: self.queue.clone(),
                token: Some(token),
                tenant: next.0,
                scope: next.1,
                started: Instant::now(),
            }) {
                Ok(()) => return,
                Err(mut returned) => {
                    token = returned.token.take().expect("undelivered permit");
                    release_tenant = next.0;
                    release_scope = next.1;
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use futures_util::poll;

    fn learned() -> Arc<QuerySlots> {
        let slots = QuerySlots::new(1);
        slots.observe(Some(1), false, 256, Duration::from_millis(3));
        slots.observe(Some(2), false, 128 << 10, Duration::from_millis(8));
        slots
    }

    #[tokio::test]
    async fn racing_releases_leave_no_idle_capacity_with_waiters() {
        let slots = QuerySlots::new(2);
        let mut tasks = tokio::task::JoinSet::new();
        for id in 0..16 {
            let slots = slots.clone();
            tasks.spawn(async move {
                for _ in 0..20 {
                    let _permit = slots.acquire(Some(id)).await;
                    tokio::task::yield_now().await;
                }
            });
        }
        tokio::time::timeout(Duration::from_secs(5), async {
            while let Some(task) = tasks.join_next().await {
                task.unwrap();
            }
        })
        .await
        .unwrap();
        assert_eq!(slots.available_permits(), 2);
        let state = slots.state.lock();
        assert_eq!(state.waiting_len(), 0);
        assert!(state.active_by_tenant.is_empty());
    }

    #[tokio::test]
    async fn short_queries_can_pass_twice_then_the_oldest_bulk_runs() {
        let slots = learned();
        let held = slots.acquire(None).await;
        let mut large = Box::pin(slots.acquire(Some(2)));
        assert!(poll!(&mut large).is_pending());
        let mut small: Vec<_> = (0..3).map(|_| Box::pin(slots.acquire(Some(1)))).collect();
        for q in &mut small {
            assert!(poll!(q).is_pending());
        }
        drop(held);
        for _ in 0..2 {
            assert!(poll!(&mut large).is_pending());
            assert_eq!(slots.available_permits(), 0);
            assert!(poll!(&mut small.remove(0)).is_ready());
        }
        assert!(poll!(&mut small[0]).is_pending());
        let std::task::Poll::Ready(token) = poll!(&mut large) else {
            panic!("oldest request starved")
        };
        drop(token);
        drop(small);
        assert_eq!(slots.available_permits(), 1);
        assert_eq!(slots.state.lock().prioritized, 2);
    }

    #[tokio::test]
    async fn cancellation_before_and_after_handoff_returns_the_only_slot() {
        let slots = learned();
        let held = slots.acquire(None).await;
        let mut big = Box::pin(slots.acquire(Some(2)));
        assert!(poll!(&mut big).is_pending());
        for _ in 0..100 {
            let mut cancelled = Box::pin(slots.acquire(Some(1)));
            assert!(poll!(&mut cancelled).is_pending());
        }
        let mut winner = Box::pin(slots.acquire(Some(1)));
        assert!(poll!(&mut winner).is_pending());
        assert_eq!(slots.state.lock().waiting_len(), 2);
        drop(held);
        assert!(poll!(&mut big).is_pending());
        drop(winner);
        assert!(poll!(&mut big).is_ready());
        assert_eq!(slots.available_permits(), 1);
        assert!(slots.state.lock().active_by_tenant.is_empty());
    }

    #[tokio::test]
    async fn unknown_requests_keep_their_place_and_idle_slots_are_available_to_bulk() {
        let slots = learned();
        let held = slots.acquire(Some(2)).await;
        let mut large = Box::pin(slots.acquire(Some(2)));
        let mut unknown = Box::pin(slots.acquire(None));
        let mut small = Box::pin(slots.acquire(Some(1)));
        assert!(poll!(&mut large).is_pending());
        assert!(poll!(&mut unknown).is_pending());
        assert!(poll!(&mut small).is_pending());
        drop(held);
        assert!(poll!(&mut large).is_ready());
        assert!(poll!(&mut unknown).is_ready());
        assert!(poll!(&mut small).is_ready());
        assert_eq!(slots.state.lock().prioritized, 0);
        assert_eq!(slots.available_permits(), 1);
    }

    #[tokio::test]
    async fn quiet_tenant_preempts_noisy_tenant_backlog_and_per_tenant_cap_isolates_floods() {
        let slots = QuerySlots::with_tenant_limit(2, 3);
        let noisy = slots.tenant_id(Some("noisy"));
        let quiet = slots.tenant_id(Some("quiet"));
        assert_ne!(noisy, quiet);
        assert_eq!(slots.tenant_id(None), 0);

        // Noisy tenant saturates both active slots plus 1 queued slot (total = 3).
        let a1 = slots.acquire_for_tenant(noisy, None).await.unwrap();
        let a2 = slots.acquire_for_tenant(noisy, None).await.unwrap();
        let mut a3 = Box::pin(slots.acquire_for_tenant(noisy, None));
        assert!(poll!(&mut a3).is_pending());

        // 4th concurrent query from noisy tenant is rejected immediately (429).
        assert_eq!(
            slots.try_acquire_or_enqueue(noisy, None).err(),
            Some(TenantLimitExceeded)
        );
        assert_eq!(slots.state.lock().tenant_rejections, 1);

        // Quiet tenant is unaffected by noisy tenant's cap and joins the queue.
        let mut b1 = Box::pin(slots.acquire_for_tenant(quiet, None));
        assert!(poll!(&mut b1).is_pending());

        // Dropping one of noisy's active permits gives the slot to quiet first
        // (active[quiet]=0 < active[noisy]=1), ahead of noisy's older waiter a3.
        drop(a1);
        let std::task::Poll::Ready(Ok(b1_permit)) = poll!(&mut b1) else {
            panic!("quiet tenant starved behind noisy tenant backlog");
        };
        assert!(poll!(&mut a3).is_pending());

        // Dropping a2 now releases noisy's queued waiter a3.
        drop(a2);
        let std::task::Poll::Ready(Ok(a3_permit)) = poll!(&mut a3) else {
            panic!("noisy waiter failed to resume");
        };
        drop(b1_permit);
        drop(a3_permit);
        assert_eq!(slots.available_permits(), 2);
        let state = slots.state.lock();
        assert_eq!(state.waiting_len(), 0);
        assert!(state.active_by_tenant.is_empty());
    }

    #[tokio::test]
    async fn cancelled_waiter_immediately_frees_tenant_outstanding_quota() {
        let slots = QuerySlots::with_tenant_limit(1, 2);
        let tenant = slots.tenant_id(Some("acme"));
        let active = slots.acquire_for_tenant(tenant, None).await.unwrap();
        let mut waiter = Box::pin(slots.acquire_for_tenant(tenant, None));
        assert!(poll!(&mut waiter).is_pending());
        assert_eq!(
            slots.try_acquire_or_enqueue(tenant, None).err(),
            Some(TenantLimitExceeded)
        );
        // Client disconnects while queued.
        drop(waiter);
        // Next request from the same tenant succeeds without leaking quota.
        let mut replacement = Box::pin(slots.acquire_for_tenant(tenant, None));
        assert!(poll!(&mut replacement).is_pending());
        drop(active);
        let std::task::Poll::Ready(Ok(permit)) = poll!(&mut replacement) else {
            panic!("replacement waiter did not receive freed slot");
        };
        drop(permit);
        assert_eq!(slots.available_permits(), 1);
    }

    #[test]
    fn hints_expire_and_never_cross_keys_or_classify_slow_small_scans_as_short() {
        let slots = learned();
        let now = Instant::now();
        let class = |id| slots.state.lock().classify(Some(id), now);
        assert_eq!(class(1), Class::Short);
        assert_eq!(class(2), Class::Large);
        assert_eq!(class(1 + HINTS as u64), Class::Unknown);
        assert_eq!(
            slots.state.lock().classify(Some(1), now + TTL),
            Class::Unknown
        );
        slots.observe(Some(3), false, 128, Duration::from_secs(1));
        slots.observe(Some(4), true, 128, Duration::ZERO);
        assert_eq!(class(3), Class::Unknown);
        assert_eq!(class(4), Class::Unknown);
        slots.observe(Some(1), false, 64 << 10, Duration::ZERO);
        assert_eq!(class(1), Class::Large);
        let key = |route: &str, time: &str, header: u8| {
            slots.key(
                route,
                &[(vec![7], vec![header])],
                &[("query".into(), "x".into()), ("time".into(), time.into())],
                false,
            )
        };
        assert_eq!(key("/a?time=1", "1", 1), key("/a?time=2", "2", 1));
        assert_ne!(key("/a", "1", 1), key("/b", "1", 1));
        assert_ne!(key("/a", "1", 1), key("/a", "1", 2));
        assert_eq!(
            slots.key("/a", &[], &[("query".into(), "x".repeat(16 << 10))], false),
            None
        );
    }

    #[tokio::test]
    async fn same_tenant_products_isolate_heavy_scans_from_quiet_alerts() {
        let slots = QuerySlots::with_tenant_limit(2, 4);
        let tenant = slots.tenant_id(Some("acme"));
        let scans = slots.scope_id(Some("acme:scans"));
        let alerts = slots.scope_id(Some("acme:alerts"));
        assert_ne!(scans, alerts);

        // Seed heavy scan stats vs light alert stats.
        {
            let now = Instant::now();
            let mut st = slots.state.lock();
            st.touch_scope(scans, now);
            st.touch_scope(alerts, now);
            st.scope_stats.get_mut(&scans).unwrap().record(now, 40_000);
            st.scope_stats.get_mut(&alerts).unwrap().record(now, 2_000);
        }

        // First scan acquires slot 1; second scan is capped to 1/2 slots while alerts
        // are active, leaving slot 2 immediately available for acme:alerts.
        let SlotTicket::Ready(s1) = slots
            .try_acquire_or_enqueue_scoped(tenant, scans, None)
            .unwrap()
        else {
            panic!("first scan should acquire immediately");
        };
        let SlotTicket::Queued(s2_rx) = slots
            .try_acquire_or_enqueue_scoped(tenant, scans, None)
            .unwrap()
        else {
            panic!("second heavy scan should yield headroom under multi-product contention");
        };
        let SlotTicket::Ready(a1) = slots
            .try_acquire_or_enqueue_scoped(tenant, alerts, None)
            .unwrap()
        else {
            panic!("quiet sibling product should acquire reserved headroom immediately");
        };
        drop(a1);
        drop(s1);
        let s2 = s2_rx.await.unwrap();
        drop(s2);
        assert_eq!(slots.available_permits(), 2);
    }

    #[tokio::test]
    async fn tenant_total_cap_evicts_newest_sibling_waiter_without_interrupting_active() {
        let slots = QuerySlots::with_tenant_limit(1, 4);
        let tenant = slots.tenant_id(Some("acme"));
        let prod_a = slots.scope_id(Some("acme:a"));
        let prod_b = slots.scope_id(Some("acme:b"));

        // Product a occupies 1 active + 3 queued = 4 (tenant cap).
        let SlotTicket::Ready(active_a) = slots
            .try_acquire_or_enqueue_scoped(tenant, prod_a, None)
            .unwrap()
        else {
            panic!("expected active slot");
        };
        let mut wait_a = Vec::new();
        for _ in 0..3 {
            let SlotTicket::Queued(rx) = slots
                .try_acquire_or_enqueue_scoped(tenant, prod_a, None)
                .unwrap()
            else {
                panic!("expected queued ticket");
            };
            wait_a.push(rx);
        }
        // 5th request for prod_a itself is rejected immediately.
        assert_eq!(
            slots
                .try_acquire_or_enqueue_scoped(tenant, prod_a, None)
                .err(),
            Some(TenantLimitExceeded)
        );

        // Sibling prod_b arrives (n=0, prod_a v=4 >= 2): evicts prod_a's newest waiter,
        // does not interrupt active_a, and queues prod_b within tenant cap 4.
        let SlotTicket::Queued(mut rx_b) = slots
            .try_acquire_or_enqueue_scoped(tenant, prod_b, None)
            .unwrap()
        else {
            panic!("expected prod_b to queue via sibling eviction");
        };
        assert!(wait_a.pop().unwrap().await.is_err());
        assert_eq!(slots.state.lock().outstanding_tenant(tenant), 4);
        assert_eq!(slots.state.lock().tenant_rejections, 2);

        // Dropping active_a hands the slot to prod_b first (lower active/work).
        drop(active_a);
        let permit_b = rx_b.try_recv().expect("prod_b should receive freed slot");
        drop(permit_b);
        for mut rx in wait_a {
            let p = rx.try_recv().expect("remaining prod_a waiter runs");
            drop(p);
        }
        assert_eq!(slots.available_permits(), 1);
        let st = slots.state.lock();
        assert_eq!(st.waiting_len(), 0);
        assert_eq!(st.reading_len(), 0);
        assert!(st.active_by_tenant.is_empty());
    }

    #[tokio::test]
    async fn randomized_reserve_enqueue_eviction_and_cancel_leaks_zero_permits() {
        let slots = QuerySlots::with_tenant_limit(2, 6);
        let tenants = [
            slots.tenant_id(Some("t1")),
            slots.tenant_id(Some("t2")),
            slots.tenant_id(Some("t3")),
        ];
        let scopes = [
            (tenants[0], slots.scope_id(Some("t1:a"))),
            (tenants[0], slots.scope_id(Some("t1:b"))),
            (tenants[0], slots.scope_id(Some("t1:c"))),
            (tenants[1], slots.scope_id(Some("t2:a"))),
            (tenants[1], slots.scope_id(Some("t2:b"))),
            (tenants[2], slots.scope_id(Some("t3:a"))),
        ];
        let mut tasks = tokio::task::JoinSet::new();
        for worker in 0..24usize {
            let slots = Arc::clone(&slots);
            tasks.spawn(async move {
                let mut seed = (worker as u64 + 1).wrapping_mul(0x9e37_79b9_7f4a_7c15);
                let mut next = || {
                    seed ^= seed << 13;
                    seed ^= seed >> 7;
                    seed ^= seed << 17;
                    seed
                };
                for _ in 0..60 {
                    let (t, s) = scopes[(next() as usize) % scopes.len()];
                    let ticket = if next() % 2 == 0 {
                        let Ok(res) = slots.reserve_reading(t, s) else {
                            tokio::task::yield_now().await;
                            continue;
                        };
                        assert!(slots.state.lock().outstanding_tenant(t) <= 6);
                        if next() % 7 == 0 {
                            // Simulate disconnect during POST body read.
                            drop(res);
                            continue;
                        }
                        slots.enqueue_reserved(res, Some(next() % 8))
                    } else {
                        let Ok(ticket) =
                            slots.try_acquire_or_enqueue_scoped(t, s, Some(next() % 8))
                        else {
                            tokio::task::yield_now().await;
                            continue;
                        };
                        assert!(slots.state.lock().outstanding_tenant(t) <= 6);
                        ticket
                    };
                    match ticket {
                        SlotTicket::Ready(permit) => {
                            tokio::task::yield_now().await;
                            drop(permit);
                        }
                        SlotTicket::Queued(rx) => {
                            if next() % 5 == 0 {
                                // Simulate disconnect while queued.
                                drop(rx);
                            } else if let Ok(permit) = rx.await {
                                tokio::task::yield_now().await;
                                drop(permit);
                            }
                        }
                    }
                }
            });
        }
        tokio::time::timeout(Duration::from_secs(10), async {
            while let Some(res) = tasks.join_next().await {
                res.unwrap();
            }
        })
        .await
        .unwrap();
        assert_eq!(slots.available_permits(), 2);
        let st = slots.state.lock();
        assert_eq!(st.waiting_len(), 0);
        assert_eq!(st.reading_len(), 0);
        assert!(st.active_by_tenant.is_empty());
        assert!(st.active_by_scope.is_empty());
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn queued_http_waiter_disconnect_frees_quota_before_permit_handoff() {
        use super::super::{ClusterHttpApp, MAX_INFLIGHT_QUERIES};
        use crate::memory::MemoryBudget;
        use crate::runtime::{ClusterMetricsSnapshot, ClusterRuntime, ClusterRuntimeConfig};
        use hyper::server::conn::http1;
        use hyper::service::service_fn;
        use hyper::Request;
        use hyper_util::rt::{TokioIo, TokioTimer};
        use std::convert::Infallible;
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        use tokio::net::{TcpListener, TcpStream};

        async fn send_tcp(
            app: Arc<ClusterHttpApp>,
            raw: &'static str,
        ) -> (TcpStream, tokio::task::JoinHandle<()>) {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let mut client = TcpStream::connect(listener.local_addr().unwrap())
                .await
                .unwrap();
            client.set_nodelay(true).unwrap();
            let (stream, _) = listener.accept().await.unwrap();
            let task = tokio::spawn(async move {
                let svc = service_fn(move |req: Request<hyper::body::Incoming>| {
                    let a = app.clone();
                    async move { Ok::<_, Infallible>(a.handle(req).await) }
                });
                let _ = http1::Builder::new()
                    .keep_alive(true)
                    .timer(TokioTimer::new())
                    .header_read_timeout(Duration::from_secs(30))
                    .serve_connection(TokioIo::new(stream), svc)
                    .await;
            });
            client.write_all(raw.as_bytes()).await.unwrap();
            client.flush().await.unwrap();
            (client, task)
        }

        async fn read_http_response(stream: &mut TcpStream) -> String {
            let mut buf = Vec::new();
            let mut tmp = [0u8; 1024];
            let (header_end, content_len) = loop {
                let n = stream.read(&mut tmp).await.unwrap();
                assert!(n > 0, "unexpected EOF before HTTP response headers");
                buf.extend_from_slice(&tmp[..n]);
                if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
                    let end = pos + 4;
                    let head = std::str::from_utf8(&buf[..end]).unwrap();
                    let len = head
                        .lines()
                        .find_map(|line| {
                            let (k, v) = line.split_once(':')?;
                            k.trim()
                                .eq_ignore_ascii_case("content-length")
                                .then(|| v.trim().parse::<usize>().unwrap())
                        })
                        .unwrap_or(0);
                    break (end, len);
                }
            };
            while buf.len() < header_end + content_len {
                let n = stream.read(&mut tmp).await.unwrap();
                assert!(n > 0, "unexpected EOF before HTTP response body");
                buf.extend_from_slice(&tmp[..n]);
            }
            String::from_utf8(buf).unwrap()
        }

        let executed = |snap: ClusterMetricsSnapshot| {
            snap.pushdown_queries_executed + snap.fallback_queries_executed
        };

        let root = tempfile::tempdir().unwrap();
        let mut config = ClusterRuntimeConfig::new(root.path());
        config.memory = MemoryBudget::detect(60, Some(128)).unwrap();
        let runtime = ClusterRuntime::open(config).unwrap();
        let app = ClusterHttpApp::new(runtime.clone());
        assert_eq!(app.query_slots.available_permits(), 1);
        assert_eq!(
            app.query_admission.available_permits(),
            MAX_INFLIGHT_QUERIES
        );

        let tenant = app.query_slots.tenant_id(Some("acme"));
        let scope = app.query_slots.scope_id(Some("acme:alerts"));
        let held = match app
            .query_slots
            .try_acquire_or_enqueue_scoped(tenant, scope, None)
            .expect("sole real permit for acme:alerts must succeed")
        {
            SlotTicket::Ready(permit) => permit,
            SlotTicket::Queued(_) => panic!("expected immediate permit on idle QuerySlots"),
        };
        assert_eq!(app.query_slots.available_permits(), 0);

        const WAITER_REQ: &str = "GET /api/v1/query?query=1&timeout=10s HTTP/1.1\r\nHost: localhost\r\nX-Scope-OrgID: acme:alerts\r\n\r\n";
        const VICTIM_REQ: &str = "GET /api/v1/query?query=15&timeout=10s HTTP/1.1\r\nHost: localhost\r\nX-Scope-OrgID: acme:alerts\r\n\r\n";
        const OVERCAP_REQ: &str = "GET /api/v1/query?query=16&timeout=10s HTTP/1.1\r\nHost: localhost\r\nX-Scope-OrgID: acme:alerts\r\n\r\n";
        const SUCCESSOR_REQ: &str = "GET /api/v1/query?query=17&timeout=10s HTTP/1.1\r\nHost: localhost\r\nX-Scope-OrgID: acme:alerts\r\n\r\n";

        let mut waiters = Vec::with_capacity(MAX_TENANT_OUTSTANDING - 2);
        for _ in 0..(MAX_TENANT_OUTSTANDING - 2) {
            waiters.push(send_tcp(app.clone(), WAITER_REQ).await);
        }
        let (victim_client, victim_task) = send_tcp(app.clone(), VICTIM_REQ).await;

        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                let reached = {
                    let st = app.query_slots.state.lock();
                    st.queued == (MAX_TENANT_OUTSTANDING - 1) as u64
                        && st.waiting_len() == MAX_TENANT_OUTSTANDING - 1
                        && st.outstanding_scope(scope) == MAX_TENANT_OUTSTANDING
                        && st.outstanding_tenant(tenant) == MAX_TENANT_OUTSTANDING
                };
                if reached {
                    break;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("15 same-product HTTP waiters did not reach QuerySlots cap");
        assert_eq!(
            app.query_admission.available_permits(),
            MAX_INFLIGHT_QUERIES - (MAX_TENANT_OUTSTANDING - 1)
        );
        assert_eq!(executed(runtime.metrics_snapshot()), 0);
        assert_eq!(runtime.metrics_snapshot().query_cancelled, 0);

        let (mut overcap_client, overcap_task) = send_tcp(app.clone(), OVERCAP_REQ).await;
        let overcap_resp = tokio::time::timeout(
            Duration::from_secs(5),
            read_http_response(&mut overcap_client),
        )
        .await
        .expect("over-cap 429 control did not respond");
        assert!(
            overcap_resp.starts_with("HTTP/1.1 429 "),
            "expected full-cap 429 control, got {overcap_resp:?}"
        );
        assert!(overcap_resp.contains("too many concurrent PromQL queries for tenant"));
        drop(overcap_client);
        tokio::time::timeout(Duration::from_secs(5), overcap_task)
            .await
            .unwrap()
            .unwrap();
        {
            let st = app.query_slots.state.lock();
            assert_eq!(st.tenant_rejections, 1);
            assert_eq!(st.queued, (MAX_TENANT_OUTSTANDING - 1) as u64);
            assert_eq!(st.waiting_len(), MAX_TENANT_OUTSTANDING - 1);
        }

        drop(victim_client);
        tokio::time::timeout(Duration::from_secs(5), victim_task)
            .await
            .expect("hyper connection task did not exit after queued waiter TCP disconnect")
            .unwrap();
        assert_eq!(app.query_slots.available_permits(), 0);
        assert_eq!(
            app.query_admission.available_permits(),
            MAX_INFLIGHT_QUERIES - (MAX_TENANT_OUTSTANDING - 2)
        );
        assert_eq!(executed(runtime.metrics_snapshot()), 0);
        assert_eq!(runtime.metrics_snapshot().query_cancelled, 0);

        let (mut succ_client, succ_task) = send_tcp(app.clone(), SUCCESSOR_REQ).await;
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                let settled = {
                    let st = app.query_slots.state.lock();
                    st.queued == MAX_TENANT_OUTSTANDING as u64 || st.tenant_rejections > 1
                };
                if settled {
                    break;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("successor HTTP alert did not reach QuerySlots");
        {
            let st = app.query_slots.state.lock();
            assert_eq!(
                st.tenant_rejections, 1,
                "successor must be admitted rather than rejected with 429 after queued disconnect"
            );
            assert_eq!(st.queued, MAX_TENANT_OUTSTANDING as u64);
            assert_eq!(st.waiting_len(), MAX_TENANT_OUTSTANDING - 1);
            assert_eq!(st.outstanding_scope(scope), MAX_TENANT_OUTSTANDING);
            assert_eq!(st.outstanding_tenant(tenant), MAX_TENANT_OUTSTANDING);
        }
        assert_eq!(app.query_slots.available_permits(), 0);
        assert_eq!(
            app.query_admission.available_permits(),
            MAX_INFLIGHT_QUERIES - (MAX_TENANT_OUTSTANDING - 1)
        );
        assert_eq!(executed(runtime.metrics_snapshot()), 0);
        assert_eq!(runtime.metrics_snapshot().query_cancelled, 0);

        drop(held);

        for (mut client, task) in waiters {
            let resp =
                tokio::time::timeout(Duration::from_secs(5), read_http_response(&mut client))
                    .await
                    .expect("surviving waiter did not return HTTP 200");
            assert!(
                resp.starts_with("HTTP/1.1 200 "),
                "expected 200 for surviving waiter, got {resp:?}"
            );
            assert!(resp.contains("\"status\":\"success\"") && resp.contains(",\"1\"]"));
            drop(client);
            tokio::time::timeout(Duration::from_secs(5), task)
                .await
                .unwrap()
                .unwrap();
        }

        let succ_resp =
            tokio::time::timeout(Duration::from_secs(5), read_http_response(&mut succ_client))
                .await
                .expect("admitted successor did not return HTTP 200");
        assert!(
            succ_resp.starts_with("HTTP/1.1 200 "),
            "expected 200 for admitted successor, got {succ_resp:?}"
        );
        assert!(succ_resp.contains("\"status\":\"success\"") && succ_resp.contains(",\"17\"]"));
        drop(succ_client);
        tokio::time::timeout(Duration::from_secs(5), succ_task)
            .await
            .unwrap()
            .unwrap();

        let snap = runtime.metrics_snapshot();
        assert_eq!(snap.query_requests, (MAX_TENANT_OUTSTANDING + 1) as u64);
        assert_eq!(executed(snap), (MAX_TENANT_OUTSTANDING - 1) as u64);
        assert_eq!(snap.query_cancelled, 0);
        assert_eq!(snap.query_errors, 0);
        assert_eq!(app.query_slots.available_permits(), 1);
        assert_eq!(
            app.query_admission.available_permits(),
            MAX_INFLIGHT_QUERIES
        );
        assert_eq!(runtime.query_memory.used(), 0);
        {
            let st = app.query_slots.state.lock();
            assert_eq!(st.waiting_len(), 0);
            assert_eq!(st.reading_len(), 0);
            assert!(st.active_by_tenant.is_empty());
            assert!(st.active_by_scope.is_empty());
            assert_eq!(st.queued, MAX_TENANT_OUTSTANDING as u64);
            assert_eq!(st.tenant_rejections, 1);
        }
        runtime.close().unwrap();
    }
}
