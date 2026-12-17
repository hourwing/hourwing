// SPDX-License-Identifier: Apache-2.0

//! PromQL dispatch under the existing execution semaphore. Prefer a previously
//! short instant query over queued large replies, never over a running query.
//! The HTTP admission semaphore bounds both the workers and this queue.

use parking_lot::Mutex;
use std::collections::{hash_map::RandomState, VecDeque};
use std::fmt::Write;
use std::hash::{BuildHasher, Hash, Hasher};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::{oneshot, OwnedSemaphorePermit, Semaphore};

const HINTS: usize = 512;
const TTL: Duration = Duration::from_secs(30);
const MAX_BYPASSES: usize = 2;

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

struct State {
    hints: Box<[Option<Hint>]>,
    waiting: VecDeque<Waiter>,
    bypasses: usize,
    queued: u64,
    prioritized: u64,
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

    fn next(&mut self) -> Option<Waiter> {
        self.waiting.retain(|w| !w.sender.is_closed());
        // Preserve order within each class. Do not leapfrog an unmeasured
        // request. After two priority grants the oldest waiter goes next.
        if self.bypasses < MAX_BYPASSES {
            if let Some(i) = self.waiting.iter().position(|w| w.class != Class::Large) {
                if i > 0 && self.waiting[i].class == Class::Short {
                    self.bypasses += 1;
                    self.prioritized += 1;
                    return self.waiting.remove(i);
                }
            }
        }
        self.bypasses = 0;
        self.waiting.pop_front()
    }
}

pub(super) struct QuerySlots {
    permits: Arc<Semaphore>,
    hashes: RandomState,
    state: Mutex<State>,
}

pub(super) struct Permit {
    queue: Arc<QuerySlots>,
    token: Option<OwnedSemaphorePermit>,
}

impl QuerySlots {
    pub(super) fn new(count: usize) -> Arc<Self> {
        Arc::new(Self {
            permits: Arc::new(Semaphore::new(count)),
            hashes: RandomState::new(),
            state: Mutex::new(State {
                hints: vec![None; HINTS].into_boxed_slice(),
                waiting: VecDeque::new(),
                bypasses: 0,
                queued: 0,
                prioritized: 0,
            }),
        })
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

    pub(super) async fn acquire(self: &Arc<Self>, key: Option<u64>) -> Permit {
        // Tokens pass directly between waiters. A permit in the semaphore
        // therefore means no one was waiting at release. An idle lookup
        // need not contend on the hint table.
        let grant = |token| Permit {
            queue: self.clone(),
            token: Some(token),
        };
        if let Ok(token) = self.permits.clone().try_acquire_owned() {
            return grant(token);
        }
        let rx = {
            let mut state = self.state.lock();
            // A release may have raced the first try. Recheck atomically
            // with enqueueing so a free slot cannot strand this receiver.
            if let Ok(token) = self.permits.clone().try_acquire_owned() {
                return grant(token);
            }
            let class = state.classify(key, Instant::now());
            let (sender, rx) = oneshot::channel();
            // Cancelled waiters cannot grow the queue across admission cycles.
            state.waiting.retain(|w| !w.sender.is_closed());
            state.waiting.push_back(Waiter { class, sender });
            state.queued += 1;
            rx
        };
        // This future retains the queue. Only a dropped receiver can be skipped.
        rx.await.expect("query queue lost a live waiter")
    }

    pub(super) fn append_metrics(&self, out: &mut String) {
        let state = self.state.lock();
        for (name, value) in [("queued", state.queued), ("prioritized", state.prioritized)] {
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
        loop {
            let next = {
                let mut state = self.queue.state.lock();
                let Some(next) = state.next() else {
                    // Release under the same mutex as try-acquire and enqueue.
                    // Otherwise an arrival can miss the last release.
                    drop(token);
                    return;
                };
                next
            };
            // Send outside the lock. Cancellation can race delivery. The
            // receiver either owns the same token or we pass it on here.
            match next.sender.send(Permit {
                queue: self.queue.clone(),
                token: Some(token),
            }) {
                Ok(()) => return,
                Err(mut returned) => token = returned.token.take().expect("undelivered permit"),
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
        assert!(slots.state.lock().waiting.is_empty());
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
        assert_eq!(slots.state.lock().waiting.len(), 2);
        drop(held);
        assert!(poll!(&mut big).is_pending());
        drop(winner);
        assert!(poll!(&mut big).is_ready());
        assert_eq!(slots.available_permits(), 1);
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
