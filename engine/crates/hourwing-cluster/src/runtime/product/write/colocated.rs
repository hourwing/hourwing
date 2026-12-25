// SPDX-License-Identifier: Apache-2.0
//! Let bulk writes on a shared local disk join a concurrent replica flush.
//! The prediction changes scheduling only. No ticket or durability decision
//! depends on the observations here.

use super::{Condvar, Duration, Instant, Mutex, NodeId, PeerRpc, PrimaryWriteInput};
use crate::peer_addr::PeerAddr;
use crate::product::MAX_STORAGE_NODES;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::OnceLock;

const ACTIVE: Duration = Duration::from_millis(250);
const BULK_ROWS: usize = 1024;
const FOREGROUND_BUSY_WINDOW: Duration = Duration::from_millis(500);
const WRITE_ACTIVE_WINDOW: Duration = Duration::from_secs(5);
const SLOW_BARRIER: Duration = Duration::from_millis(1);
const APPEND_LIMIT: Duration = Duration::from_millis(26);
const ADVANCE_LIMIT: Duration = Duration::from_millis(14);
const SYNC_YIELD_LIMIT: Duration = Duration::from_millis(40);

static MONOTONIC_EPOCH: OnceLock<Instant> = OnceLock::new();

#[inline]
fn monotonic_ns() -> u64 {
    let origin = MONOTONIC_EPOCH.get_or_init(Instant::now);
    u64::try_from(origin.elapsed().as_nanos())
        .unwrap_or(u64::MAX)
        .max(1)
}

/// Only qualifying groups are counted. Maintenance never owns a resource
/// needed by the group while waiting for this counter to reach zero.
#[derive(Default)]
pub(super) struct Foreground {
    active: Mutex<usize>,
    idle: Condvar,
    last_write_ns: AtomicU64,
    last_bulk_write_ns: AtomicU64,
    last_query_ns: AtomicU64,
}

pub(super) struct Writing<'a>(&'a Foreground);

impl Drop for Writing<'_> {
    fn drop(&mut self) {
        let now = monotonic_ns();
        self.0.last_write_ns.store(now, Ordering::Relaxed);
        self.0.last_bulk_write_ns.store(now, Ordering::Relaxed);
        let mut active = self.0.active.lock();
        *active -= 1;
        if *active == 0 {
            self.0.idle.notify_all();
        }
    }
}

impl Foreground {
    /// Record any primary write batch for write-active page residency (5 s) and
    /// foreground-busy maintenance gating (500 ms for `>= BULK_ROWS`).
    pub(super) fn record_primary_write(&self, samples: usize) {
        if samples == 0 {
            return;
        }
        let now = monotonic_ns();
        self.last_write_ns.store(now, Ordering::Relaxed);
        if samples >= BULK_ROWS {
            self.last_bulk_write_ns.store(now, Ordering::Relaxed);
        }
    }

    /// True while a foreground bulk write happened within the last 500 ms
    /// (independent of loopback colocation or `hot_flushes`).
    pub(super) fn foreground_busy(&self) -> bool {
        let last = self.last_bulk_write_ns.load(Ordering::Relaxed);
        if last == 0 {
            return false;
        }
        monotonic_ns().saturating_sub(last) < FOREGROUND_BUSY_WINDOW.as_nanos() as u64
    }

    /// True while any primary or replica write happened within the last 5 s.
    pub(super) fn write_active(&self) -> bool {
        let last = self.last_write_ns.load(Ordering::Relaxed);
        if last == 0 {
            return false;
        }
        monotonic_ns().saturating_sub(last) < WRITE_ACTIVE_WINDOW.as_nanos() as u64
    }

    /// Record a storage-node query read so idle page trimming does not evict
    /// `Directory` / `Label` mappings during warm query bursts.
    pub(super) fn record_query(&self) {
        self.last_query_ns.store(monotonic_ns(), Ordering::Relaxed);
    }

    /// True while any storage-node read query ran within the last 5 s.
    pub(super) fn query_active(&self) -> bool {
        let last = self.last_query_ns.load(Ordering::Relaxed);
        if last == 0 {
            return false;
        }
        monotonic_ns().saturating_sub(last) < WRITE_ACTIVE_WINDOW.as_nanos() as u64
    }

    /// Even a fast device can share a CPU with catalog and part encoders.
    /// This only lets background work spend its existing bounded yield
    /// budget. Waiting to *combine* writes has stricter requirements below.
    pub(super) fn begin_bulk(&self, inputs: &[PrimaryWriteInput]) -> Option<Writing<'_>> {
        (inputs.len() >= 2
            && inputs[0].sub.secondary_node.is_some()
            && inputs.iter().map(|item| item.sample_count).sum::<usize>() >= BULK_ROWS)
            .then(|| self.enter())
    }

    pub(super) fn enter(&self) -> Writing<'_> {
        let now = monotonic_ns();
        self.last_write_ns.store(now, Ordering::Relaxed);
        self.last_bulk_write_ns.store(now, Ordering::Relaxed);
        *self.active.lock() += 1;
        Writing(self)
    }

    pub(super) fn replica_flush<T>(&self, samples: usize, flush: impl FnOnce() -> T) -> T {
        if samples > 0 {
            let now = monotonic_ns();
            self.last_write_ns.store(now, Ordering::Relaxed);
            if samples >= BULK_ROWS {
                self.last_bulk_write_ns.store(now, Ordering::Relaxed);
            }
        }
        let _active = (samples >= BULK_ROWS).then(|| self.enter());
        flush()
    }

    pub(super) fn yield_to_wal(&self, remaining: &mut Duration) -> Duration {
        if remaining.is_zero() {
            return Duration::ZERO;
        }
        let mut active = self.active.lock();
        if *active == 0 {
            return Duration::ZERO;
        }
        let start = Instant::now();
        let allowance = (*remaining).min(SYNC_YIELD_LIMIT);
        let deadline = start + allowance;
        let mut charged = Duration::ZERO;
        while *active != 0 {
            if self.idle.wait_until(&mut active, deadline).timed_out() {
                charged = allowance;
                break;
            }
        }
        let waited = start.elapsed();
        *remaining = remaining.saturating_sub(waited.max(charged));
        waited
    }
}

#[derive(Default)]
pub(super) struct Traffic {
    recent: Mutex<Recent>,
    // One counter per incoming edge. The existing pool write lock orders
    // reservations on this node, including concurrent primary workers.
    reserved: [AtomicU64; MAX_STORAGE_NODES],
}

#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub(in crate::runtime::product) struct Replica {
    from: NodeId,
    serial: u64,
}

#[derive(Default)]
struct Recent {
    primary: Option<Instant>,
    incoming: Option<(Replica, Instant)>,
    previous: Option<Replica>,
}

#[derive(Default, Copy, Clone, Debug, PartialEq, Eq)]
pub(super) enum Collect {
    #[default]
    Off,
    Append(Replica, Instant),
    Advance(Replica, Instant),
}

impl Recent {
    fn observe(&mut self, replica: Replica, started: Instant, took: Duration) {
        if self.incoming.is_some_and(|(_, prior)| started < prior) {
            return;
        }
        self.incoming = (took >= SLOW_BARRIER).then_some((replica, started));
    }

    fn start(&mut self, id: NodeId, now: Instant) -> Collect {
        // Require the same replica stream in two consecutive busy groups.
        // One missed opportunity disarms the hint until it is observed again.
        let prior = self.primary.replace(now);
        let observed = self.incoming.and_then(|(replica, arrival)| {
            let prior = prior?;
            (arrival >= prior && now.saturating_duration_since(prior) < ACTIVE).then_some(replica)
        });
        let previous = std::mem::replace(&mut self.previous, observed);
        // Two completions between starts can include this group's early
        // replica. Never train twice on one reservation either.
        let (Some(last), Some(replica)) = (previous, observed) else {
            return Collect::Off;
        };
        if last.from != replica.from || last.serial.wrapping_add(1) != replica.serial {
            return Collect::Off;
        }
        // Break each cycle at a descending edge. That primary starts now
        // and may share its later commit barrier instead of its append.
        match replica.from.cmp(&id) {
            std::cmp::Ordering::Less => Collect::Append(replica, now + APPEND_LIMIT),
            std::cmp::Ordering::Greater => Collect::Advance(replica, now),
            std::cmp::Ordering::Equal => Collect::Off,
        }
    }

    fn advance(&self, group: Instant, now: Instant) -> Option<Instant> {
        if self.primary != Some(group) {
            return None;
        }
        (now.saturating_duration_since(group) < ACTIVE).then_some(now + ADVANCE_LIMIT)
    }
}

impl Traffic {
    fn counter(&self, from: NodeId) -> Option<&AtomicU64> {
        self.reserved
            .get(usize::try_from(from.0.checked_sub(1)?).ok()?)
    }

    // Called once per multi-frame data reservation under the pool write
    // lock. A wait-only retry or a commit-only advance has no new data.
    pub(super) fn reserve(
        &self,
        from: NodeId,
        frames: usize,
        wal_sync_ops: u64,
    ) -> Option<Replica> {
        if frames < 2 || wal_sync_ops == 0 {
            return None;
        }
        let counter = self.counter(from)?;
        let serial = counter.load(Ordering::Relaxed).wrapping_add(1);
        counter.store(serial, Ordering::Relaxed);
        Some(Replica { from, serial })
    }

    fn current(&self, replica: Replica) -> bool {
        self.counter(replica.from)
            .is_some_and(|counter| counter.load(Ordering::Relaxed) == replica.serial)
    }

    pub(super) fn replica(&self, replica: Replica, started: Instant, took: Duration) {
        let mut recent = self.recent.lock();
        if self.current(replica) {
            recent.observe(replica, started, took);
        }
    }

    pub(super) fn begin(&self, rpc: &PeerRpc, _group: &Writing<'_>) -> Collect {
        if !rpc.peers.values().all(loopback)
            || rpc.has_joins()
            || rpc.moving_tablets()
            || rpc.recent_reconfiguration()
        {
            return Collect::Off;
        }
        self.recent.lock().start(NodeId(rpc.id), Instant::now())
    }

    // Sample under the same pool write lock that reserves this append or
    // commit. An earlier reservation can only be a WAL predecessor: the
    // contiguous prefix already joins it or waits for it. A successor
    // reserved after we unlock can still share our barrier.
    pub(super) fn before_append(&self, hint: Collect) -> Option<Instant> {
        match hint {
            Collect::Append(replica, deadline) if self.current(replica) => Some(deadline),
            _ => None,
        }
    }

    pub(super) fn commit_group(&self, hint: Collect) -> Option<Instant> {
        match hint {
            Collect::Advance(replica, group) if self.current(replica) => Some(group),
            _ => None,
        }
    }

    pub(super) fn before_commit(&self, group: Instant) -> Option<Instant> {
        self.recent.lock().advance(group, Instant::now())
    }
}

fn loopback(peer: &PeerAddr) -> bool {
    matches!(peer, PeerAddr::Socket(addr) if addr.ip().is_loopback())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn maintenance_never_renews_its_budget_across_busy_groups() {
        let foreground = Foreground::default();
        let allowance = Duration::from_millis(1);
        let mut left = allowance;
        assert_eq!(foreground.yield_to_wal(&mut left), Duration::ZERO);
        assert_eq!(left, allowance);
        let one = foreground.enter();
        let two = foreground.enter();
        drop(one);
        assert_eq!(*foreground.active.lock(), 1);
        foreground.yield_to_wal(&mut left);
        assert_eq!(left, Duration::ZERO);
        assert_eq!(foreground.yield_to_wal(&mut left), Duration::ZERO);
        drop(two);
        assert_eq!(*foreground.active.lock(), 0);
    }

    #[test]
    fn bulk_replication_shares_priority_and_releases_it_on_failure() {
        let foreground = Foreground::default();
        for small in [0, 1, BULK_ROWS - 1] {
            foreground.replica_flush(small, || assert_eq!(*foreground.active.lock(), 0));
        }
        let primary = foreground.enter();
        let mut left = Duration::from_millis(1);
        let failed: Result<(), &str> = foreground.replica_flush(BULK_ROWS, || {
            assert_eq!(*foreground.active.lock(), 2);
            drop(primary);
            assert_eq!(*foreground.active.lock(), 1);
            foreground.yield_to_wal(&mut left);
            assert_eq!(left, Duration::ZERO);
            Err("sync failed")
        });
        assert_eq!(failed, Err("sync failed"));
        assert_eq!(*foreground.active.lock(), 0);
        foreground.replica_flush(2 * BULK_ROWS, || {
            assert_eq!(*foreground.active.lock(), 1);
            assert_eq!(foreground.yield_to_wal(&mut left), Duration::ZERO);
        });
        assert_eq!(*foreground.active.lock(), 0);
    }

    // All times are relative to one origin. Each reserve call is one turn
    // under the pool lock, independent of the order flushes finish in.
    fn trained(id: NodeId, from: NodeId) -> (Traffic, Instant) {
        let traffic = Traffic::default();
        let mut now = Instant::now();
        for _ in 0..2 {
            assert_eq!(traffic.recent.lock().start(id, now), Collect::Off);
            let replica = traffic.reserve(from, 2, 1).unwrap();
            traffic.replica(replica, now + Duration::from_millis(4), SLOW_BARRIER);
            now += Duration::from_millis(50);
        }
        (traffic, now)
    }

    #[test]
    fn one_edge_of_a_local_replication_cycle_always_starts_immediately() {
        for (id, from) in [(1, 3), (2, 1), (3, 2)] {
            let (traffic, now) = trained(NodeId(id), NodeId(from));
            let hint = traffic.recent.lock().start(NodeId(id), now);
            if id == 1 {
                assert_eq!(traffic.before_append(hint), None);
                assert_eq!(traffic.commit_group(hint), Some(now));
                assert_eq!(
                    traffic.recent.lock().advance(now, now),
                    Some(now + ADVANCE_LIMIT)
                );
                let replica = traffic.reserve(NodeId(from), 2, 1).unwrap();
                traffic.replica(replica, now, SLOW_BARRIER);
                assert_eq!(traffic.commit_group(hint), None);
            } else {
                assert_eq!(traffic.before_append(hint), Some(now + APPEND_LIMIT));
                assert_eq!(traffic.commit_group(hint), None);
            }
        }
    }

    #[test]
    fn append_skips_a_replica_already_queued_or_flushed_before_reservation() {
        let (id, from) = (NodeId(2), NodeId(1));
        let (traffic, now) = trained(id, from);
        let hint = traffic.recent.lock().start(id, now);
        assert_eq!(traffic.before_append(hint), Some(now + APPEND_LIMIT));
        let replica = traffic.reserve(from, 2, 1).unwrap();
        // The peer won the pool lock. Its WAL is still queued.
        assert_eq!(traffic.before_append(hint), None);
        traffic.replica(
            replica,
            now + Duration::from_millis(1),
            Duration::from_millis(4),
        );
        // The same hint must stay cancelled if the peer already finished
        // at +5ms, before the primary's +26ms deadline.
        assert_eq!(traffic.before_append(hint), None);

        let (traffic, now) = trained(id, from);
        let early = traffic.reserve(from, 2, 1).unwrap();
        let hint = traffic.recent.lock().start(id, now);
        assert!(matches!(hint, Collect::Append(..)));
        assert_eq!(traffic.before_append(hint), None);
        traffic.replica(early, now, SLOW_BARRIER);
    }

    #[test]
    fn only_new_data_on_the_predicted_edge_cancels_the_wait() {
        for from in [NodeId(1), NodeId(3)] {
            let id = NodeId(2);
            let (traffic, now) = trained(id, from);
            let hint = traffic.recent.lock().start(id, now);
            let other = traffic.reserve(NodeId(4), 2, 1).unwrap();
            traffic.replica(other, now, SLOW_BARRIER);
            assert_eq!(traffic.reserve(from, 2, 0), None);
            assert_eq!(traffic.reserve(from, 1, 1), None);
            let append = traffic.before_append(hint);
            let commit = traffic.commit_group(hint);
            if from < id {
                assert_eq!(append, Some(now + APPEND_LIMIT));
            } else {
                assert_eq!(commit, Some(now));
                assert_eq!(
                    traffic.recent.lock().advance(now, now),
                    Some(now + ADVANCE_LIMIT)
                );
            }
            let matching = traffic.reserve(from, 2, 1).unwrap();
            traffic.replica(
                matching,
                now + Duration::from_millis(2),
                Duration::from_micros(10),
            );
            assert_eq!(traffic.before_append(hint), None);
            assert_eq!(traffic.commit_group(hint), None);
        }
    }

    #[test]
    fn a_replica_reserved_after_the_commit_can_still_join_it() {
        let (id, from) = (NodeId(1), NodeId(3));
        let (traffic, now) = trained(id, from);
        let hint = traffic.recent.lock().start(id, now);
        let group = traffic.commit_group(hint).unwrap();
        // The commit released the pool. The replica reserves the successor
        // before the commit thread enters the WAL coordinator.
        let _successor = traffic.reserve(from, 2, 1).unwrap();
        let ready = now + Duration::from_millis(8);
        assert_eq!(
            traffic.recent.lock().advance(group, ready),
            Some(ready + ADVANCE_LIMIT)
        );
        // An overlapping local primary still supersedes the older commit hint.
        traffic.recent.lock().start(id, ready);
        assert_eq!(traffic.recent.lock().advance(group, ready), None);
    }

    #[test]
    fn overlapping_primaries_keep_their_own_replica_prediction() {
        let (id, from) = (NodeId(2), NodeId(1));
        let (traffic, now) = trained(id, from);
        let first = traffic.recent.lock().start(id, now);
        let replica = traffic.reserve(from, 2, 1).unwrap();
        traffic.replica(replica, now + Duration::from_millis(1), SLOW_BARRIER);
        let next = now + Duration::from_millis(4);
        let second = traffic.recent.lock().start(id, next);
        assert_eq!(traffic.before_append(first), None);
        assert_eq!(traffic.before_append(second), Some(next + APPEND_LIMIT));
    }

    #[test]
    fn extra_early_completions_cannot_train_a_wait_for_a_third_batch() {
        let (id, from) = (NodeId(2), NodeId(1));
        let (traffic, now) = trained(id, from);
        let extra = traffic.reserve(from, 2, 1).unwrap();
        traffic.replica(extra, now - Duration::from_millis(5), SLOW_BARRIER);
        assert_eq!(traffic.recent.lock().start(id, now), Collect::Off);
    }

    #[test]
    fn idle_fast_missing_and_changed_replica_streams_disable_collection() {
        let now = Instant::now();
        let replica = Replica {
            from: NodeId(1),
            serial: 2,
        };
        let start = || Recent {
            primary: Some(now),
            incoming: Some((replica, now)),
            previous: Some(Replica {
                serial: 1,
                ..replica
            }),
        };
        assert_eq!(start().start(NodeId(2), now + ACTIVE), Collect::Off);
        let mut fast = start();
        fast.observe(replica, now, Duration::from_micros(20));
        assert_eq!(fast.start(NodeId(2), now), Collect::Off);
        let mut busy = start();
        let next = now + Duration::from_millis(30);
        assert_eq!(
            busy.start(NodeId(2), next),
            Collect::Append(replica, next + APPEND_LIMIT)
        );
        assert_eq!(
            busy.start(NodeId(2), next + Duration::from_millis(35)),
            Collect::Off
        );
        let mut changed = start();
        changed.observe(
            Replica {
                from: NodeId(3),
                ..replica
            },
            next,
            SLOW_BARRIER,
        );
        assert_eq!(changed.start(NodeId(2), next), Collect::Off);
        assert!(!loopback(&PeerAddr::Name("storage".to_string(), 9990)));
        assert!(!loopback(&PeerAddr::Socket(
            "10.0.0.1:9991".parse().unwrap()
        )));
        assert!(loopback(&PeerAddr::Socket("[::1]:9991".parse().unwrap())));
    }

    #[test]
    fn s2_foreground_tracks_bulk_and_write_activity_without_colocation() {
        let foreground = Foreground::default();
        assert!(!foreground.write_active());
        assert!(!foreground.foreground_busy());

        foreground.record_primary_write(BULK_ROWS - 1);
        assert!(foreground.write_active());
        assert!(!foreground.foreground_busy());

        foreground.record_primary_write(BULK_ROWS);
        assert!(foreground.write_active());
        assert!(foreground.foreground_busy());
    }
}
