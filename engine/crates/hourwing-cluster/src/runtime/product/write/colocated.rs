// SPDX-License-Identifier: Apache-2.0
//! Let bulk writes on a shared local disk join a concurrent replica flush.
//! The prediction changes scheduling only. No ticket or durability decision
//! depends on the observations here.

use super::{Condvar, Duration, Instant, Mutex, NodeId, PeerRpc, PrimaryWriteInput};
use crate::peer_addr::PeerAddr;

const ACTIVE: Duration = Duration::from_millis(250);
const BULK_ROWS: usize = 1024;
const SLOW_BARRIER: Duration = Duration::from_millis(1);
const APPEND_LIMIT: Duration = Duration::from_millis(26);
const ADVANCE_LIMIT: Duration = Duration::from_millis(14);
const SYNC_YIELD_LIMIT: Duration = Duration::from_millis(40);

/// Only qualifying groups are counted. Maintenance never owns a resource
/// needed by the group while waiting for this counter to reach zero.
#[derive(Default)]
pub(super) struct Foreground {
    active: Mutex<usize>,
    idle: Condvar,
}

pub(super) struct Writing<'a>(&'a Foreground);

impl Drop for Writing<'_> {
    fn drop(&mut self) {
        let mut active = self.0.active.lock();
        *active -= 1;
        if *active == 0 {
            self.0.idle.notify_all();
        }
    }
}

impl Foreground {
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
        *self.active.lock() += 1;
        Writing(self)
    }

    pub(super) fn replica_flush<T>(&self, samples: usize, flush: impl FnOnce() -> T) -> T {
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
pub(super) struct Traffic(Mutex<Recent>);

#[derive(Default)]
struct Recent {
    primary: Option<Instant>,
    incoming: Option<(NodeId, Instant)>,
    previous: Option<NodeId>,
}

#[derive(Default, Copy, Clone, Debug, PartialEq, Eq)]
pub(super) enum Collect {
    #[default]
    Off,
    Append(Instant),
    Advance(Instant),
}

impl Recent {
    fn observe(&mut self, from: NodeId, started: Instant, took: Duration) {
        if self.incoming.is_some_and(|(_, prior)| started < prior) {
            return;
        }
        self.incoming = (took >= SLOW_BARRIER).then_some((from, started));
    }

    fn start(&mut self, id: NodeId, now: Instant) -> Collect {
        // Require the same replica stream in two consecutive busy groups.
        // One missed opportunity disarms the hint until it is observed again.
        let prior = self.primary.replace(now);
        let peer = self.incoming.and_then(|(from, arrival)| {
            let prior = prior?;
            (arrival >= prior && now.saturating_duration_since(prior) < ACTIVE).then_some(from)
        });
        let previous = std::mem::replace(&mut self.previous, peer);
        // Break each cycle at a descending edge. That primary starts now
        // and may share its later commit barrier instead of its append.
        match peer {
            Some(from) if previous == peer && from < id => Collect::Append(now + APPEND_LIMIT),
            Some(from) if previous == peer && from > id => Collect::Advance(now),
            _ => Collect::Off,
        }
    }

    fn advance(&self, group: Instant, now: Instant) -> Option<Instant> {
        if self.primary != Some(group) || self.incoming.is_some_and(|(_, arrived)| arrived >= group)
        {
            return None;
        }
        (now.saturating_duration_since(group) < ACTIVE).then_some(now + ADVANCE_LIMIT)
    }
}

impl Traffic {
    pub(super) fn replica(&self, from: NodeId, started: Instant) {
        self.0.lock().observe(from, started, started.elapsed());
    }

    pub(super) fn begin(&self, rpc: &PeerRpc, _group: &Writing<'_>) -> Collect {
        if !rpc.peers.values().all(loopback)
            || rpc.has_joins()
            || rpc.moving_tablets()
            || rpc.recent_reconfiguration()
        {
            return Collect::Off;
        }
        self.0.lock().start(NodeId(rpc.id), Instant::now())
    }

    pub(super) fn before_commit(&self, hint: Collect) -> Option<Instant> {
        match hint {
            Collect::Advance(group) => self.0.lock().advance(group, Instant::now()),
            _ => None,
        }
    }
}

fn loopback(peer: &PeerAddr) -> bool {
    matches!(peer, PeerAddr::Socket(addr) if addr.ip().is_loopback())
}

impl Collect {
    pub(super) fn before_append(self) -> Option<Instant> {
        match self {
            Collect::Append(deadline) => Some(deadline),
            _ => None,
        }
    }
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

    #[test]
    fn one_edge_of_a_local_replication_cycle_always_starts_immediately() {
        for (id, from) in [(1, 3), (2, 1), (3, 2)] {
            let mut observed = Recent::default();
            let mut now = Instant::now();
            for _ in 0..2 {
                assert_eq!(observed.start(NodeId(id), now), Collect::Off);
                observed.observe(NodeId(from), now + Duration::from_millis(4), SLOW_BARRIER);
                now += Duration::from_millis(50);
            }
            let hint = observed.start(NodeId(id), now);
            if id == 1 {
                assert_eq!(hint, Collect::Advance(now));
                assert_eq!(observed.advance(now, now), Some(now + ADVANCE_LIMIT));
                observed.observe(NodeId(from), now, SLOW_BARRIER);
                assert_eq!(observed.advance(now, now), None);
            } else {
                assert_eq!(hint.before_append(), Some(now + APPEND_LIMIT));
            }
        }
    }

    #[test]
    fn idle_fast_missing_and_changed_replica_streams_disable_collection() {
        let now = Instant::now();
        let start = || Recent {
            primary: Some(now),
            incoming: Some((NodeId(1), now)),
            previous: Some(NodeId(1)),
        };
        assert_eq!(start().start(NodeId(2), now + ACTIVE), Collect::Off);
        let mut fast = start();
        fast.observe(NodeId(1), now, Duration::from_micros(20));
        assert_eq!(fast.start(NodeId(2), now), Collect::Off);
        let mut busy = start();
        let next = now + Duration::from_millis(30);
        assert_eq!(
            busy.start(NodeId(2), next),
            Collect::Append(next + APPEND_LIMIT)
        );
        assert_eq!(
            busy.start(NodeId(2), next + Duration::from_millis(35)),
            Collect::Off
        );
        let mut changed = start();
        changed.observe(NodeId(3), next, SLOW_BARRIER);
        assert_eq!(changed.start(NodeId(2), next), Collect::Off);
        assert!(!loopback(&PeerAddr::Name("storage".to_string(), 9990)));
        assert!(!loopback(&PeerAddr::Socket(
            "10.0.0.1:9991".parse().unwrap()
        )));
        assert!(loopback(&PeerAddr::Socket("[::1]:9991".parse().unwrap())));
    }
}
