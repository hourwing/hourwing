// SPDX-License-Identifier: Apache-2.0
//! What a newly elected control-plane leader learns from its voters, so that it neither waits
//! for a silence window longer than the leases it guards nor for a failure detector restarted
//! at its election (TLA+ `CpFailoverElection` with `EnableElectionReports`).
//!
//! - **Contacts**: a leader renews tablet leases only while a majority of voters acknowledged
//!   it within the check-quorum window, so every lease of an older term ends within one window
//!   plus one lease after some voter of every majority was last counted. Each voter records when
//!   it could last have been counted, per leader term, and reports the age of that contact when
//!   it grants a vote. The new leader counts its silence from the newest contact among a
//!   majority of voters instead of from its own election.
//! - **Presence**: storage nodes announce themselves to every voter, so a new leader continues
//!   the failure detector where the previous leader left off. Each announcement carries the
//!   node's build, which the leader needs before it raises the cluster version.

use crate::version::BuildReport;
use hourwing_tablet_contract::{Clock, LeaseTimingConfig, MonoInstant, NodeId};
use parking_lot::Mutex;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

/// Contacts and reports older than this bound no lease, so they are dropped.
const FORGET_NS: u64 = 60_000_000_000;

#[derive(Default)]
struct ContactState {
    /// The newest local time at which a leader of each term could have counted this voter in a
    /// check-quorum, including this voter as leader. Term 0 stands for any term before this
    /// process started.
    by_term: BTreeMap<u64, MonoInstant>,
    /// For each term this voter campaigned in, the newest contact each granting voter reported,
    /// on this voter's clock.
    reports: BTreeMap<u64, BTreeMap<u64, MonoInstant>>,
}

/// One voter's check-quorum contacts and, while it campaigns, the contacts its voters report.
pub(crate) struct ContactLog {
    clock: Arc<dyn Clock>,
    timing: LeaseTimingConfig,
    state: Mutex<ContactState>,
}

impl ContactLog {
    /// Starts as if a leader counted this voter just now: before a restart it may have been
    /// counted at any time.
    pub(crate) fn new(clock: Arc<dyn Clock>, timing: LeaseTimingConfig) -> Self {
        let mut state = ContactState::default();
        state.by_term.insert(0, clock.now());
        Self {
            clock,
            timing,
            state: Mutex::new(state),
        }
    }

    fn record(state: &mut ContactState, term: u64, at: MonoInstant) {
        let entry = state.by_term.entry(term).or_insert(at);
        *entry = (*entry).max(at);
        let horizon = at.0.saturating_sub(FORGET_NS);
        state.by_term.retain(|_, t| t.0 >= horizon);
    }

    /// Records that a leader of `term` may count this voter from now on: called before an
    /// append of that term is handed to Raft, so any append Raft accepts is recorded first.
    pub(crate) fn touch(&self, term: u64) {
        let now = self.clock.now();
        Self::record(&mut self.state.lock(), term, now);
    }

    /// Records this voter's own lease grant as leader of `term` when `still_leader` holds,
    /// checked under the same lock as [`Self::report`]: a vote this voter grants for a newer
    /// term is durable before its report is read, so a grant either precedes the report or sees
    /// the newer vote and is refused.
    pub(crate) fn touch_if(&self, term: u64, still_leader: impl FnOnce() -> bool) -> bool {
        let mut state = self.state.lock();
        if !still_leader() {
            return false;
        }
        let now = self.clock.now();
        Self::record(&mut state, term, now);
        true
    }

    fn newest_before(state: &ContactState, term: u64) -> Option<MonoInstant> {
        state.by_term.range(..term).map(|(_, &t)| t).max()
    }

    /// The age of the newest contact by a leader of a term before `term`, read after this voter
    /// durably granted its vote for `term`: from then on no older leader can count it.
    pub(crate) fn report(&self, term: u64) -> u64 {
        let state = self.state.lock();
        let now = self.clock.now();
        Self::newest_before(&state, term).map_or(u64::MAX, |t| now.0.saturating_sub(t.0))
    }

    /// Records the report of `voter`, which granted this voter's candidacy for `term` and
    /// replied just now. The contact happened at least `age_ns` before the reply on the voter's
    /// clock, which is at least `drift_deflated(age_ns)` on this one.
    pub(crate) fn record_report(&self, term: u64, voter: u64, age_ns: u64) {
        let received = self.clock.now();
        let contact = MonoInstant(
            received
                .0
                .saturating_sub(self.timing.drift_deflated_ns(age_ns)),
        );
        let mut state = self.state.lock();
        let entry = state
            .reports
            .entry(term)
            .or_default()
            .entry(voter)
            .or_insert(contact);
        *entry = (*entry).max(contact);
        let oldest = term.saturating_sub(4);
        state.reports.retain(|&t, _| t >= oldest);
    }

    /// The newest contact among this voter and the voters that granted its candidacy for
    /// `term`, once they form a majority of the single voter configuration. Across joint
    /// consensus (`voter_configs.len() != 1`), returns `None` so the caller falls back
    /// conservatively to the election observation instant (TLA+ `MembershipRelocation`).
    pub(crate) fn newest_contact_configs(
        &self,
        term: u64,
        me: u64,
        voter_configs: &[BTreeSet<u64>],
    ) -> Option<MonoInstant> {
        let [voters] = voter_configs else {
            return None;
        };
        let state = self.state.lock();
        let reports = state.reports.get(&term);
        let reporters = voters
            .iter()
            .filter(|&&v| v == me || reports.is_some_and(|r| r.contains_key(&v)))
            .count();
        if reporters * 2 <= voters.len() {
            return None;
        }
        let others = reports.into_iter().flat_map(|r| r.values().copied());
        Some(
            others
                .chain(Self::newest_before(&state, term))
                .max()
                .unwrap_or(MonoInstant::ZERO),
        )
    }

    #[cfg(test)]
    pub(crate) fn newest_contact(&self, term: u64, me: u64, voters: &[u64]) -> Option<MonoInstant> {
        let cfg: BTreeSet<u64> = voters.iter().copied().collect();
        self.newest_contact_configs(term, me, &[cfg])
    }
}

/// When this voter last heard from each storage node, whether or not it led at the time, and
/// the build each one last announced.
#[derive(Clone, Default)]
pub(crate) struct Presence(Arc<Mutex<PresenceState>>);

#[derive(Default)]
struct PresenceState {
    seen: BTreeMap<NodeId, MonoInstant>,
    builds: BTreeMap<NodeId, (MonoInstant, BuildReport)>,
}

impl Presence {
    pub(crate) fn record(&self, node: NodeId, at: MonoInstant) {
        let mut state = self.0.lock();
        let entry = state.seen.entry(node).or_insert(at);
        *entry = (*entry).max(at);
    }

    pub(crate) fn record_build(&self, node: NodeId, at: MonoInstant, build: BuildReport) {
        self.record(node, at);
        let mut state = self.0.lock();
        if state.builds.get(&node).is_none_or(|(seen, _)| *seen <= at) {
            state.builds.insert(node, (at, build));
        }
    }

    pub(crate) fn snapshot(&self) -> BTreeMap<NodeId, MonoInstant> {
        self.0.lock().seen.clone()
    }

    /// The build each node last announced, and when.
    pub(crate) fn builds(&self) -> BTreeMap<NodeId, (MonoInstant, BuildReport)> {
        self.0.lock().builds.clone()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use hourwing_tablet_contract::SimClock;

    fn log(at_ns: u64) -> (Arc<SimClock>, ContactLog) {
        let clock = Arc::new(SimClock::new(at_ns));
        (
            clock.clone(),
            ContactLog::new(clock, LeaseTimingConfig::default()),
        )
    }

    #[test]
    fn reports_count_only_contacts_of_older_terms_and_start_at_process_start() {
        let (clock, log) = log(10_000_000_000);
        clock.advance_ns(2_000_000_000);
        assert_eq!(log.report(3), 2_000_000_000, "startup counts as a contact");
        log.touch(2);
        clock.advance_ns(1_000_000_000);
        assert!(log.touch_if(3, || true));
        assert!(!log.touch_if(4, || false));
        clock.advance_ns(500_000_000);
        assert_eq!(
            log.report(3),
            1_500_000_000,
            "own term 3 grants do not count for term 3"
        );
        assert_eq!(log.report(4), 500_000_000);
    }

    #[test]
    fn the_newest_contact_needs_a_majority_and_deflates_remote_ages() {
        let timing = LeaseTimingConfig::default();
        let (clock, log) = log(1_000_000_000);
        clock.advance_ns(9_000_000_000);
        let voters = [1, 2, 3];
        assert_eq!(log.newest_contact(5, 1, &voters), None);
        log.record_report(5, 2, 4_000_000_000);
        let expected = clock.now().0 - timing.drift_deflated_ns(4_000_000_000);
        assert_eq!(
            log.newest_contact(5, 1, &voters),
            Some(MonoInstant(expected)),
            "the remote contact is newer than this voter's startup"
        );
        assert_eq!(
            log.newest_contact(6, 1, &voters),
            None,
            "reports are per term"
        );
        log.record_report(5, 3, 0);
        assert_eq!(log.newest_contact(5, 1, &voters), Some(clock.now()));
    }
}
