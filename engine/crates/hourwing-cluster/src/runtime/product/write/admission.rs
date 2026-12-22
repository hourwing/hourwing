// SPDX-License-Identifier: Apache-2.0
//! Optional local service budget. Decisions precede tablet ownership and WAL
//! reservation. No replication task waits for admission or for a queue mutex.
use super::*;

const MAX_WAIT: Duration = DOMINANT_COLLECT_FOR.saturating_mul(2);
const LIVE: Duration = MAX_WAIT.saturating_mul(2);

struct Demand {
    last: Instant,
    replica_only: bool,
    period: Option<Duration>,
    service: Option<Duration>,
    first_overlap: Option<Instant>,
    active: usize,
}

impl Demand {
    fn new(now: Instant, replica_only: bool) -> Self {
        Self {
            last: now,
            replica_only,
            period: None,
            service: None,
            first_overlap: None,
            active: 0,
        }
    }

    fn arrive(&mut self, now: Instant, queued: bool) {
        let gap = now.saturating_duration_since(self.last);
        if gap > LIVE && self.active == 0 && !queued {
            self.first_overlap = None;
            self.period = None;
        } else if !gap.is_zero() {
            self.period = Some(self.period.map_or(gap, |old| (old * 3 + gap) / 4));
        }
        // Charge overlapping demand as soon as a second request arrives.
        // Keep it classified between groups even if a worker drained the queue.
        if !self.replica_only {
            if queued || self.active > 0 || self.service.is_some_and(|cost| gap < cost) {
                self.first_overlap.get_or_insert(now);
            } else if gap >= DOMINANT_COLLECT_FOR {
                self.first_overlap = None;
            }
        }
        self.last = self.last.max(now);
    }

    fn finished(&mut self, elapsed: Duration) {
        let cost = elapsed.min(MAX_WAIT);
        self.service = Some(self.service.map_or(cost, |old| (old * 3 + cost) / 4));
    }
}

#[derive(Default)]
pub(super) struct Admission {
    flows: HashMap<ScopeId, Demand>,
    credit: Option<(ScopeId, Instant)>,
    pub(super) busy: bool,
}

#[derive(Clone, Copy)]
pub(super) struct Decision {
    pub(super) reason: &'static str,
    pub(super) protect: bool,
}

impl Admission {
    pub(super) fn prune(&mut self, now: Instant) {
        self.flows
            .retain(|_, f| f.active > 0 || now.saturating_duration_since(f.last) < WRITE_SCOPE_TTL);
    }

    pub(super) fn arrive(&mut self, scope: ScopeId, now: Instant, queued: bool) {
        // Any fresh arrival from the credit-issuing light peer immediately revokes
        // the prior cycle's credit so early arrivals are never crowded.
        if self.credit.is_some_and(|(other, _)| other == scope) {
            self.credit = None;
        }
        let flow = self
            .flows
            .entry(scope)
            .or_insert_with(|| Demand::new(now, false));
        if flow.replica_only {
            *flow = Demand::new(now, false);
        }
        flow.arrive(now, queued);
    }

    // Reuse the existing bounded maintenance yield budget only under live
    // multi-scope contention (at least one overlapping heavy writer and one
    // live non-overlapping peer). Never classify a lone writer as competing.
    fn has_contention(&self, now: Instant) -> bool {
        let mut has_heavy = false;
        let mut has_light = false;
        for f in self.flows.values() {
            if !(f.active > 0 || now.saturating_duration_since(f.last) < LIVE) {
                continue;
            }
            if !f.replica_only && f.first_overlap.is_some() {
                has_heavy = true;
            } else {
                has_light = true;
            }
            if has_heavy && has_light {
                return true;
            }
        }
        false
    }

    pub(super) fn dominant(&self, scope: ScopeId, now: Instant) -> bool {
        self.flows
            .get(&scope)
            .is_some_and(|f| f.first_overlap.is_some())
            && self.flows.iter().any(|(&other, f)| {
                other != scope
                    && (f.active > 0 || now.saturating_duration_since(f.last) < LIVE)
                    && (f.replica_only || f.first_overlap.is_none())
            })
    }

    /// Return the next wakeup, or None for a grant. A replica receipt
    /// precedes the remote commit. Reserve the remainder of a primary
    /// cycle, estimated from the local service time, before spending it.
    /// Never hold a tablet while waiting for a service window.
    pub(super) fn wait_until(
        &self,
        scope: ScopeId,
        queued: Instant,
        now: Instant,
        idle: bool,
    ) -> Option<Instant> {
        let fallback = Self::retry_at(queued);
        if self.busy {
            return Some(fallback);
        }
        let cost = self
            .flows
            .get(&scope)
            .and_then(|f| f.service)
            .unwrap_or_default();
        // A live quiet operation may finish one service cycle past the
        // fallback. A stopped or saturated peer cannot stall us forever.
        let hard = fallback + cost;
        if now >= hard {
            return None;
        }
        if !idle {
            return Some(hard);
        }
        if now >= fallback {
            return None;
        }
        let Some((other, at)) = self.credit else {
            return Some(fallback);
        };
        let Some(peer) = self.flows.get(&other) else {
            return Some(fallback);
        };
        if other == scope
            || now.saturating_duration_since(at) >= MAX_WAIT
            || peer.first_overlap.is_some()
            || peer.last > at
        {
            return Some(fallback);
        }
        let open = peer.last + cost;
        if now < open {
            return Some(open.min(fallback));
        }
        // Protect every live non-overlapping peer with an observed period,
        // not only the single scope that last refreshed `credit`.
        if self.flows.iter().any(|(&id, p)| {
            id != scope
                && p.first_overlap.is_none()
                && (p.active > 0 || now.saturating_duration_since(p.last) < LIVE)
                && p.period
                    .is_some_and(|period| now.saturating_duration_since(p.last) + cost >= period)
        }) {
            return Some(fallback);
        }
        None
    }

    #[cfg(test)]
    fn eligible(&self, scope: ScopeId, queued: Instant, now: Instant, idle: bool) -> bool {
        self.wait_until(scope, queued, now, idle).is_none()
    }

    #[cfg(test)]
    pub(super) fn flow_active(&self, scope: ScopeId) -> usize {
        self.flows.get(&scope).map_or(0, |f| f.active)
    }

    #[cfg(test)]
    pub(super) fn flow_service(&self, scope: ScopeId) -> Option<Duration> {
        self.flows.get(&scope).and_then(|f| f.service)
    }

    #[cfg(test)]
    pub(super) fn flow_period(&self, scope: ScopeId) -> Option<Duration> {
        self.flows.get(&scope).and_then(|f| f.period)
    }

    #[cfg(test)]
    pub(super) fn credit_scope(&self) -> Option<ScopeId> {
        self.credit.map(|(scope, _)| scope)
    }

    pub(super) fn retry_at(queued: Instant) -> Instant {
        queued + MAX_WAIT
    }

    pub(super) fn claim(&mut self, scope: ScopeId, now: Instant, reason: &'static str) -> Decision {
        if reason != "light" {
            self.credit = None;
            self.busy = true;
        }
        // Under active multi-scope contention, protect both light writes and
        // single-credit admitted heavy groups from maintenance sync barriers so
        // maintenance runs in the idle slack between B completion and next A
        // arrival rather than slamming into B right after A finishes. Never
        // suppress maintenance on deadline fallbacks or single-tenant traffic.
        let protect = (reason == "light" || reason == "credit") && self.has_contention(now);
        let f = self
            .flows
            .entry(scope)
            .or_insert_with(|| Demand::new(now, false));
        f.active += 1;
        Decision { protect, reason }
    }

    pub(super) fn join_light(&mut self, scope: ScopeId, now: Instant) {
        let f = self
            .flows
            .entry(scope)
            .or_insert_with(|| Demand::new(now, false));
        f.active += 1;
    }

    pub(super) fn finish(
        &mut self,
        scope: ScopeId,
        start: Instant,
        now: Instant,
        dominant: bool,
        accepted: bool,
    ) {
        if dominant {
            self.busy = false;
        }
        if let Some(flow) = self.flows.get_mut(&scope) {
            flow.active -= 1;
            if accepted {
                flow.finished(now.saturating_duration_since(start));
                if !dominant && flow.first_overlap.is_none() {
                    self.credit = Some((scope, now));
                }
            }
        }
    }

    fn replica(&mut self, scope: ScopeId, start: Instant, now: Instant) {
        let f = self
            .flows
            .entry(scope)
            .or_insert_with(|| Demand::new(start, true));
        if !f.replica_only {
            if f.active > 0 || now.saturating_duration_since(f.last) < LIVE {
                return;
            }
            *f = Demand::new(start, true);
        }
        if start < f.last {
            return;
        }
        f.arrive(start, false);
        f.finished(now.saturating_duration_since(start));
        self.credit = Some((scope, now));
    }
}

pub(in crate::runtime::product) struct ReplicaActivity<'a> {
    queue: &'a WriteQueue,
    start: Instant,
    samples: Vec<(ScopeId, TabletSeq)>,
    _protected: Option<colocated::Writing<'a>>,
}

impl Drop for ReplicaActivity<'_> {
    fn drop(&mut self) {
        self.queue.replicating.fetch_sub(1, Ordering::Release);
        self.queue.idle_ready.notify_all();
    }
}

impl ReplicaActivity<'_> {
    pub(in crate::runtime::product) fn complete(self, receipts: &[DurableReplica]) {
        // No storage locks held. A missing hint can only defer admission up to
        // the timed fallback, including a notification racing a sleeping worker.
        let Some(mut state) = self.queue.state.try_lock() else {
            return;
        };
        let now = Instant::now();
        state.admission.prune(now);
        for (&(scope, seq), ack) in self.samples.iter().zip(receipts) {
            if seq != TabletSeq::ZERO && ack.durable >= seq {
                state.admission.replica(scope, self.start, now);
            }
        }
    }
}

impl PrimaryWrites {
    pub(in crate::runtime::product) fn replica_activity(
        &self,
        batch: &[ReplicateWrite],
    ) -> Option<ReplicaActivity<'_>> {
        let queue = self.queue.get().filter(|q| q.admission_enabled)?;
        let start = Instant::now();
        let samples: Vec<_> = batch.iter().map(|b| (b.scope, b.seq)).collect();
        // Best effort only. Never queue a replica for admission.
        let protect = queue
            .state
            .try_lock()
            .is_some_and(|state| state.admission.has_contention(start));
        queue.replicating.fetch_add(1, Ordering::AcqRel);
        Some(ReplicaActivity {
            queue,
            start,
            samples,
            _protected: protect.then(|| self.foreground.enter()),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    const A: ScopeId = ScopeId(2);
    const B: ScopeId = ScopeId(3);

    #[test]
    fn only_active_multi_scope_contention_protects_maintenance_window() {
        let t = Instant::now();
        let mut a = Admission::default();
        // Lone light scope never suppresses maintenance.
        a.arrive(A, t, false);
        assert!(!a.has_contention(t));
        assert!(!a.claim(A, t, "light").protect);
        a.finish(A, t, t, false, true);
        // Two non-overlapping light scopes never suppress maintenance.
        a.arrive(B, t, false);
        assert!(!a.has_contention(t));
        // Once B overlaps with live A, both light and credit-admitted groups are protected,
        // while deadline fallbacks never suppress maintenance.
        a.arrive(B, t, true);
        assert!(a.has_contention(t));
        assert!(a.claim(A, t, "light").protect);
        a.finish(A, t, t, false, true);
        assert!(a.claim(B, t, "credit").protect);
        assert!(!a.claim(B, t, "deadline").protect);
        a.finish(B, t, t + LIVE, true, true);
        a.finish(B, t, t + LIVE, true, true);
        assert!(!a.has_contention(t + LIVE));
    }

    #[test]
    fn immediately_charges_queued_and_in_flight_work_and_lends_idle_capacity() {
        for queued in [true, false] {
            let mut a = Admission::default();
            let t = Instant::now();
            a.arrive(B, t, false);
            if !queued {
                a.claim(B, t, "light");
            }
            a.arrive(B, t + Duration::from_millis(1), queued);
            assert!(!a.dominant(B, t));
            a.arrive(A, t + Duration::from_millis(2), false);
            assert!(a.dominant(B, t + Duration::from_millis(2)));
            assert!(!a.dominant(A, t + Duration::from_millis(2)));
            let later = t + LIVE + Duration::from_millis(3);
            assert!(!a.dominant(B, later));
            if !queued {
                a.finish(B, t, later, false, false);
            }
            a.prune(later + WRITE_SCOPE_TTL);
            assert!(a.flows.is_empty());
        }
    }

    #[test]
    fn one_service_window_cannot_be_reused_or_run_past_next_arrival() {
        let mut a = Admission::default();
        let t = Instant::now();
        let ms = |x| t + Duration::from_millis(x);
        a.arrive(A, t, false);
        a.arrive(B, ms(1), false);
        a.claim(B, ms(1), "light");
        a.arrive(B, ms(2), false);
        a.finish(B, ms(1), ms(31), false, true);
        a.arrive(A, ms(100), false);
        a.claim(A, ms(100), "light");
        a.finish(A, ms(100), ms(130), false, true);
        assert!(!a.eligible(B, ms(110), ms(130), false));
        assert!(!a.eligible(A, ms(110), ms(130), true));
        assert!(!a.eligible(B, ms(110), ms(180), true));
        assert!(a.eligible(B, ms(110), ms(130), true));
        a.claim(B, ms(130), "credit");
        assert!(!a.eligible(B, ms(110), ms(240), true));
        a.finish(B, ms(130), ms(155), true, false);
        assert!(!a.eligible(B, ms(110), ms(160), true));
        assert!(!a.eligible(B, ms(110), ms(240), false));
        assert!(a.eligible(B, ms(110), ms(270), false));
    }

    #[test]
    fn rejected_joined_light_never_trains_service_or_clobbers_peer_period_credit() {
        const C: ScopeId = ScopeId(4);
        let mut a = Admission::default();
        let t0 = Instant::now();
        // Base offset = +60ms so -60 / 0 / 60 map to 0 / 60 / 120ms cleanly.
        let ms = |x: u64| t0 + Duration::from_millis(x);

        // A arrives at t=0, 60, 120 (period = 60ms), first two taking 10ms each.
        a.arrive(A, ms(0), false);
        a.claim(A, ms(0), "light");
        a.finish(A, ms(0), ms(10), false, true);

        a.arrive(A, ms(60), false);
        a.claim(A, ms(60), "light");
        a.finish(A, ms(60), ms(70), false, true);

        // B runs 71..101 (cost = 30ms), second B request arrives at 73 while active (dominant).
        a.arrive(B, ms(71), false);
        a.claim(B, ms(71), "light");
        a.arrive(B, ms(73), false);
        a.finish(B, ms(71), ms(101), false, true);
        assert!(a.dominant(B, ms(120)));

        // Branch 1: At t=120, A (seed) and first-time C (joined_light) coalesce; finish at
        // t=160 with A Accepted and C Quota (rejected).
        let mut branch_a_ok = a;
        branch_a_ok.arrive(A, ms(120), false);
        branch_a_ok.arrive(C, ms(120), false);
        branch_a_ok.claim(A, ms(120), "light");
        branch_a_ok.join_light(C, ms(120));
        branch_a_ok.finish(C, ms(120), ms(160), false, false);
        branch_a_ok.finish(A, ms(120), ms(160), false, true);

        assert_eq!(branch_a_ok.flow_active(A), 0);
        assert_eq!(branch_a_ok.flow_active(C), 0);
        assert_eq!(branch_a_ok.credit_scope(), Some(A));
        assert_eq!(branch_a_ok.flow_service(C), None);
        // B queued at t=73 has fallback 73 + 120 = 193ms (relative 13 + 120 = 133ms).
        assert_eq!(
            branch_a_ok.wait_until(B, ms(73), ms(160), true),
            Some(ms(193))
        );

        // Branch 2 (from the exact same 120ms coalesced group): A gets Quota and
        // first-time C gets Accepted at t=160. C has period=None and owns credit=C,
        // yet B must STILL respect live peer A's observed 60ms period and defer to
        // fallback 193ms (would falsely return None if wait_until only checked credit.peer).
        let mut branch_c_ok = Admission::default();
        branch_c_ok.arrive(A, ms(0), false);
        branch_c_ok.claim(A, ms(0), "light");
        branch_c_ok.finish(A, ms(0), ms(10), false, true);
        branch_c_ok.arrive(A, ms(60), false);
        branch_c_ok.claim(A, ms(60), "light");
        branch_c_ok.finish(A, ms(60), ms(70), false, true);
        branch_c_ok.arrive(B, ms(71), false);
        branch_c_ok.claim(B, ms(71), "light");
        branch_c_ok.arrive(B, ms(73), false);
        branch_c_ok.finish(B, ms(71), ms(101), false, true);
        branch_c_ok.arrive(A, ms(120), false);
        branch_c_ok.arrive(C, ms(120), false);
        branch_c_ok.claim(A, ms(120), "light");
        branch_c_ok.join_light(C, ms(120));
        branch_c_ok.finish(C, ms(120), ms(160), false, true);
        branch_c_ok.finish(A, ms(120), ms(160), false, false);

        assert_eq!(branch_c_ok.flow_period(C), None);
        assert_eq!(branch_c_ok.credit_scope(), Some(C));
        assert_eq!(
            branch_c_ok.wait_until(B, ms(73), ms(160), true),
            Some(ms(193))
        );
    }

    #[test]
    fn early_peer_arrival_revokes_prior_credit_immediately() {
        let mut a = Admission::default();
        let t = Instant::now();
        let ms = |x| t + Duration::from_millis(x);
        a.arrive(A, t, false);
        a.arrive(B, ms(1), false);
        a.claim(B, ms(1), "light");
        a.arrive(B, ms(2), false);
        a.finish(B, ms(1), ms(21), false, true);
        a.arrive(A, ms(100), false);
        a.claim(A, ms(100), "light");
        a.finish(A, ms(100), ms(120), false, true);
        assert!(a.eligible(B, ms(105), ms(121), true));
        // Early A arrival before B claims immediately clears credit.
        a.arrive(A, ms(121), false);
        assert!(!a.eligible(B, ms(105), ms(121), true));
    }

    #[test]
    fn replica_completion_protects_the_rest_of_the_primary_cycle() {
        let mut a = Admission::default();
        let t = Instant::now();
        let ms = |x| t + Duration::from_millis(x);
        a.arrive(B, t, false);
        a.claim(B, t, "light");
        a.arrive(B, ms(10), false);
        a.finish(B, t, ms(36), false, true);
        a.replica(A, ms(40), ms(48));
        assert_eq!(a.wait_until(B, ms(10), ms(48), true), Some(ms(76)));
        assert!(a.eligible(B, ms(10), ms(76), true));
        assert!(!a.eligible(B, ms(10), ms(76), false));
        a.claim(B, ms(76), "credit");
        assert!(!a.eligible(B, ms(10), ms(200), true));
        a.finish(B, ms(76), ms(120), true, true);
        assert!(a.eligible(B, ms(10), ms(200), true));
    }

    #[test]
    fn replica_feedback_is_nonblocking_checked_and_released_on_all_paths() {
        let q = WriteQueue {
            admission_enabled: true,
            ..WriteQueue::new(QUEUE_BYTES)
        };
        let begin = || {
            q.replicating.fetch_add(1, Ordering::AcqRel);
            ReplicaActivity {
                queue: &q,
                start: Instant::now(),
                samples: vec![(A, TabletSeq(2))],
                _protected: None,
            }
        };
        let mut ack = DurableReplica {
            tablet: TabletId(1),
            epoch: Epoch(1),
            durable: TabletSeq(1),
            committed: TabletSeq::ZERO,
            identity_paused: false,
        };
        drop(begin());
        begin().complete(std::slice::from_ref(&ack));
        assert!(q.state.lock().admission.flows.is_empty());
        ack.durable = TabletSeq(2);
        {
            let locked = q.state.lock();
            begin().complete(std::slice::from_ref(&ack));
            assert!(locked.admission.flows.is_empty());
        }
        begin().complete(std::slice::from_ref(&ack));
        let mut state = q.state.lock();
        let a = &mut state.admission;
        let now = Instant::now();
        a.arrive(B, now, false);
        a.arrive(B, now, true);
        assert!(a.dominant(B, now));
        assert!(a.eligible(B, now, now, true));
        a.arrive(A, now, false);
        a.replica(A, now, now);
        assert!(!a.flows[&A].replica_only);
        assert_eq!(q.replicating.load(Ordering::Acquire), 0);
    }
}
