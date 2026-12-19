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
    waiting: VecDeque<Waiter>,
    bypasses: usize,
}

impl TenantQueue {
    fn new(tenant: u64) -> Self {
        Self {
            tenant,
            waiting: VecDeque::new(),
            bypasses: 0,
        }
    }

    fn next(&mut self) -> Option<(Waiter, bool)> {
        self.waiting.retain(|w| !w.sender.is_closed());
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
    hints: Box<[Option<Hint>]>,
    tenants: VecDeque<TenantQueue>,
    active_by_tenant: HashMap<u64, usize>,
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
        for queue in &mut self.tenants {
            queue.waiting.retain(|w| !w.sender.is_closed());
        }
        self.tenants.retain(|q| !q.waiting.is_empty());
    }

    fn outstanding(&self, tenant: u64) -> usize {
        let active = self.active_by_tenant.get(&tenant).copied().unwrap_or(0);
        let queued = self
            .tenants
            .iter()
            .find(|q| q.tenant == tenant)
            .map_or(0, |q| q.waiting.len());
        active + queued
    }

    fn increment_active(&mut self, tenant: u64) {
        *self.active_by_tenant.entry(tenant).or_insert(0) += 1;
    }

    fn decrement_active(&mut self, tenant: u64) {
        if let Some(count) = self.active_by_tenant.get_mut(&tenant) {
            if *count <= 1 {
                self.active_by_tenant.remove(&tenant);
            } else {
                *count -= 1;
            }
        }
    }

    fn enqueue(&mut self, tenant: u64, waiter: Waiter) {
        if let Some(queue) = self.tenants.iter_mut().find(|q| q.tenant == tenant) {
            queue.waiting.push_back(waiter);
        } else {
            let mut queue = TenantQueue::new(tenant);
            queue.waiting.push_back(waiter);
            self.tenants.push_back(queue);
        }
        self.queued += 1;
    }

    fn next(&mut self, last_released: Option<u64>) -> Option<(u64, Waiter)> {
        self.prune();
        if self.tenants.is_empty() {
            return None;
        }
        // Choose the waiting tenant with the fewest currently executing slots,
        // yielding to any other waiting tenant before granting back-to-back
        // turns to the tenant that just released a slot, and breaking remaining
        // ties by round-robin order.
        let pick = self
            .tenants
            .iter()
            .enumerate()
            .min_by_key(|(_, q)| {
                (
                    self.active_by_tenant.get(&q.tenant).copied().unwrap_or(0),
                    usize::from(Some(q.tenant) == last_released),
                )
            })
            .map(|(idx, _)| idx)?;
        let mut queue = self.tenants.remove(pick)?;
        let (waiter, prioritized) = queue.next()?;
        if prioritized {
            self.prioritized += 1;
        }
        let tenant = queue.tenant;
        if !queue.waiting.is_empty() {
            self.tenants.push_back(queue);
        }
        Some((tenant, waiter))
    }

    #[cfg(test)]
    fn waiting_len(&self) -> usize {
        self.tenants.iter().map(|q| q.waiting.len()).sum()
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct TenantLimitExceeded;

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
}

impl QuerySlots {
    pub(super) fn new(count: usize) -> Arc<Self> {
        Self::with_tenant_limit(count, MAX_TENANT_OUTSTANDING)
    }

    pub(super) fn with_tenant_limit(count: usize, max_outstanding_per_tenant: usize) -> Arc<Self> {
        Arc::new(Self {
            permits: Arc::new(Semaphore::new(count)),
            hashes: RandomState::new(),
            state: Mutex::new(State {
                hints: vec![None; HINTS].into_boxed_slice(),
                tenants: VecDeque::new(),
                active_by_tenant: HashMap::new(),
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

    pub(super) fn try_acquire_or_enqueue(
        self: &Arc<Self>,
        tenant: u64,
        key: Option<u64>,
    ) -> Result<SlotTicket, TenantLimitExceeded> {
        let mut state = self.state.lock();
        // Cancelled waiters cannot consume a tenant's outstanding share.
        state.prune();
        if state.outstanding(tenant) >= state.max_outstanding_per_tenant {
            state.tenant_rejections += 1;
            return Err(TenantLimitExceeded);
        }
        if let Ok(token) = self.permits.clone().try_acquire_owned() {
            state.increment_active(tenant);
            return Ok(SlotTicket::Ready(Permit {
                queue: self.clone(),
                token: Some(token),
                tenant,
            }));
        }
        let class = state.classify(key, Instant::now());
        let (sender, rx) = oneshot::channel();
        state.enqueue(tenant, Waiter { class, sender });
        Ok(SlotTicket::Queued(rx))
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
        loop {
            let next = {
                let mut state = self.queue.state.lock();
                state.decrement_active(release_tenant);
                let Some((next_tenant, waiter)) = state.next(Some(release_tenant)) else {
                    // Release under the same mutex as try-acquire and enqueue.
                    // Otherwise an arrival can miss the last release.
                    drop(token);
                    return;
                };
                state.increment_active(next_tenant);
                (next_tenant, waiter)
            };
            // Send outside the lock. Cancellation can race delivery. The
            // receiver either owns the same token or we pass it on here.
            match next.1.sender.send(Permit {
                queue: self.queue.clone(),
                token: Some(token),
                tenant: next.0,
            }) {
                Ok(()) => return,
                Err(mut returned) => {
                    token = returned.token.take().expect("undelivered permit");
                    release_tenant = next.0;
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
}
