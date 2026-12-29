// SPDX-License-Identifier: Apache-2.0
//! Product RF=2 repair with interim WAL replicas
//! (`docs/design-proposals/interim-wal-replicas.md`, TLA+ `PacificAInterimReplica`).
//!
//! The leader plans every reconfiguration from heartbeats and announced departures, one Raft
//! entry per pass. Storage nodes install what the catalog names: the primary of a new epoch
//! first, then its secondary, which keeps the history it already holds and copies only what it
//! lacks. No step copies a whole tablet or stops writes to wait for a copy.

use super::*;

/// How long a missing node may stay away before its interim replacement copies the history it
/// lacks. A node that returns sooner copies only the writes it missed.
pub(crate) const DEFAULT_DEAD_NODE_DELAY_NS: u64 = 300_000_000_000;

/// A storage node announces that it is leaving or back. A leaving node first asks without
/// revoking anything and keeps serving until the leader is ready to move its tablets; then it
/// revokes its primary leases and lists them. A remote notice can be delayed across restarts.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub(crate) struct Departure {
    pub leaving: bool,
    /// `(scope_group, tablet, epoch)` of every primary lease the node revoked and will not renew.
    pub revoked: Vec<(u32, u64, u64)>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub confirmation: Option<[u64; 2]>,
}

/// The leader's answer to a [`Departure`]: whether it can reconfigure tablets right now, which
/// it cannot while a recently elected leader waits out its silence window, and whether any
/// tablet that still needs the node has somewhere to go. When none has, for example while the
/// whole cluster stops, the node leaves without waiting.
#[derive(Clone, Copy, Debug, Default, Serialize, Deserialize)]
pub(crate) struct DepartureReply {
    pub ready: bool,
    #[serde(default)]
    pub movable: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub challenge: Option<[u64; 2]>,
}

/// A member reports that its local copy covers everything through `committed`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub(crate) struct CoverageReport {
    pub group: u32,
    pub tablet: u64,
    pub epoch: u64,
    pub committed: u64,
}

type CoverageResult = Result<(), ControlPlaneError>;
type CoverageKey = (NodeId, CoverageReport);
type CoverageReply = Arc<std::sync::OnceLock<CoverageResult>>;

impl CoverageReport {
    fn required_cut(self, from: NodeId, catalog: &CpReplicatedCatalog) -> Option<Self> {
        let t = catalog.tablets.get(&(self.group, self.tablet))?;
        if t.epoch != self.epoch || t.member_is_verified_through_committed(from.0)? {
            return None;
        }
        let committed = if from.0 == t.primary {
            t.committed_seq
        } else {
            t.committed_seq.max(t.secondary_backfill_cut_seq)
        };
        (self.committed >= committed).then_some(Self { committed, ..self })
    }

    fn milestone(self, from: NodeId) -> CpRequest {
        CpRequest::RecordCoverageMilestone(SerCoverageMilestone {
            replica_node: Some(from.0),
            scope_group: self.group,
            tablet_id: self.tablet,
            epoch: self.epoch,
            committed_seq: self.committed,
            remaining_pending_time_ranges: Vec::new(),
            fully_caught_up: true,
        })
    }
}

fn coverage_stopped() -> CoverageResult {
    Err(ControlPlaneError::QuorumUnavailable(
        "coverage proposer stopped".into(),
    ))
}

/// A timed-out RPC can still be queued or proposing when the member retries.
/// Share only the identical cuts, from selection through the proposal result.
struct CoverageClaims<'a> {
    batch: &'a CoverageBatch,
    keys: Vec<CoverageKey>,
    reply: CoverageReply,
}

impl CoverageClaims<'_> {
    fn complete(&mut self, result: CoverageResult) {
        let mut active = self.batch.in_flight.lock();
        for key in self.keys.drain(..) {
            active.remove(&key);
        }
        let _ = self.reply.set(result);
    }
}

impl Drop for CoverageClaims<'_> {
    fn drop(&mut self) {
        if !self.keys.is_empty() {
            self.complete(coverage_stopped());
        }
    }
}

#[derive(Default)]
struct PendingCoverage {
    milestones: Vec<CoverageKey>,
    reporters: BTreeSet<NodeId>,
    replies: Vec<std::sync::mpsc::Sender<CoverageResult>>,
}

/// One short collection window for reports from the same placement change.
/// Never hold a catalog or storage lock while waiting for peers or Raft.
#[derive(Default)]
pub(super) struct CoverageBatch {
    pending: Mutex<PendingCoverage>,
    arrived: parking_lot::Condvar,
    in_flight: Mutex<BTreeMap<CoverageKey, CoverageReply>>,
}

impl CoverageBatch {
    fn submit(
        &self,
        from: NodeId,
        expected: usize,
        milestones: &[CoverageKey],
        publish: impl FnOnce(&[CoverageKey]) -> CoverageResult,
    ) -> CoverageResult {
        let mut pending = self.pending.lock();
        if !pending.reporters.insert(from) {
            drop(pending);
            return publish(milestones);
        }
        pending.milestones.extend_from_slice(milestones);
        if pending.reporters.len() > 1 {
            let (sender, receiver) = std::sync::mpsc::channel();
            pending.replies.push(sender);
            self.arrived.notify_one();
            drop(pending);
            return receiver.recv().unwrap_or_else(|_| coverage_stopped());
        }
        let deadline = std::time::Instant::now() + std::time::Duration::from_millis(120);
        while pending.reporters.len() < expected {
            if self.arrived.wait_until(&mut pending, deadline).timed_out() {
                break;
            }
        }
        let batch = std::mem::take(&mut *pending);
        drop(pending);
        let result = publish(&batch.milestones);
        for reply in batch.replies {
            let _ = reply.send(result.clone());
        }
        result
    }
}

/// A tablet the planner cannot move yet, and why; logged when the reason changes and at most
/// every [`STUCK_LOG_INTERVAL`] otherwise.
#[derive(Default)]
pub(crate) struct PlannerLog {
    stuck: BTreeMap<u64, (String, std::time::Instant)>,
}

const STUCK_LOG_INTERVAL: std::time::Duration = std::time::Duration::from_secs(30);
pub(crate) const HANDOFF_BATCH_WAIT: std::time::Duration = std::time::Duration::from_millis(100);

impl PlannerLog {
    fn report(&mut self, stuck: Vec<(u64, String)>) {
        let now = std::time::Instant::now();
        let current: BTreeSet<u64> = stuck.iter().map(|(t, _)| *t).collect();
        self.stuck.retain(|t, _| current.contains(t));
        let mut lines: BTreeMap<String, Vec<u64>> = BTreeMap::new();
        for (tablet, reason) in stuck {
            let fresh = self.stuck.get(&tablet).is_none_or(|(last, at)| {
                *last != reason || now.duration_since(*at) >= STUCK_LOG_INTERVAL
            });
            if fresh {
                lines.entry(reason.clone()).or_default().push(tablet);
                self.stuck.insert(tablet, (reason, now));
            }
        }
        for (reason, tablets) in lines {
            tracing::warn!(tablets = %list(&tablets), %reason, "cannot reconfigure tablets");
        }
    }
}

/// At most 16 ids, then a count of the rest.
fn list(ids: &[u64]) -> String {
    let mut out: Vec<String> = ids.iter().take(16).map(u64::to_string).collect();
    if ids.len() > 16 {
        out.push(format!("and {} more", ids.len() - 16));
    }
    out.join(", ")
}

#[derive(Clone, Copy)]
enum HandoffBlock {
    TargetNotUp,
    TargetExcluded,
    Path(reachability::PathBlock),
    NotCaughtUp,
}

#[derive(Default)]
struct PlacementChecks {
    selected: Vec<u64>,
    // A blocked copy with a successful path check was missing an installed epoch.
    blocked: BTreeMap<u64, Result<(), reachability::PathBlock>>,
    renewals: Vec<((u32, u64), HandoffBlock)>,
}

impl PlacementChecks {
    // Still under the same volatile and catalog guards. Read the installed
    // epochs for context, never re-run the expiring path check.
    fn describe(&self, catalog: &CpReplicatedCatalog, vol: &LeaderVolatileMemory) -> String {
        let mut details = self.describe_copies(catalog, vol);
        let Some(plan) = catalog
            .expansion
            .as_ref()
            .filter(|_| !self.renewals.is_empty())
        else {
            return details;
        };
        let mut renewed = Vec::new();
        for (key, block) in &self.renewals {
            let t = &catalog.tablets[key];
            let gate = match block {
                HandoffBlock::TargetNotUp => "target_not_up".into(),
                HandoffBlock::TargetExcluded => "target_excluded".into(),
                HandoffBlock::Path(reason) => format!("{reason:?}"),
                HandoffBlock::NotCaughtUp => "secondary_not_caught_up".into(),
            };
            let installed = vol
                .installed
                .get(&(TabletId(t.tablet_id), NodeId(plan.node)));
            renewed.push(format!(
                "tablet={} epoch={} primary={} target_installed={:?} caught_up={} verified={:?} committed={} gate={gate}",
                t.tablet_id, t.epoch, t.primary, installed.map(|e| e.0), t.secondary_caught_up,
                t.secondary_verified_seq, t.committed_seq,
            ));
        }
        details.push_str(&format!(
            ", handoff target={} version={} term={} revoked_renewals=[{}]",
            plan.node,
            catalog.catalog_version,
            vol.observed_leader_term,
            renewed.join("; ")
        ));
        details
    }

    fn describe_copies(&self, catalog: &CpReplicatedCatalog, vol: &LeaderVolatileMemory) -> String {
        let Some(plan) = catalog
            .expansion
            .as_ref()
            .filter(|_| !self.selected.is_empty())
        else {
            return String::new();
        };
        if self.selected.len() == plan.primaries.len() + plan.secondaries.len() {
            return String::new();
        }
        let mut deferred = Vec::new();
        for t in catalog.tablets.values().filter(|t| plan.needs_copy(t)) {
            if self.selected.contains(&t.tablet_id) {
                continue;
            }
            let gate = match self.blocked.get(&t.tablet_id) {
                Some(Err(reason)) => format!("{reason:?}"),
                Some(Ok(())) => "pair_not_installed".into(),
                None => "copy_check_not_reached".into(),
            };
            let epoch = |n| {
                vol.installed
                    .get(&(TabletId(t.tablet_id), NodeId(n)))
                    .map(|e| e.0)
            };
            deferred.push(format!(
                "tablet={} epoch={} primary={} secondary={:?} installed={:?} reverse_required={} gate={gate}",
                t.tablet_id,
                t.epoch,
                t.primary,
                t.secondary,
                (epoch(t.primary), t.secondary.and_then(epoch)),
                plan.primaries.contains(&t.tablet_id),
            ));
            if deferred.len() == 16 {
                break;
            }
        }
        if deferred.is_empty() {
            return String::new();
        }
        format!(
            ", expansion target={} version={} term={} deferred=[{}]",
            plan.node,
            catalog.catalog_version,
            vol.observed_leader_term,
            deferred.join("; ")
        )
    }
}

/// One line describing a planning pass's changes by kind.
fn summarize(catalog: &CpReplicatedCatalog, changes: &[CpFailover]) -> String {
    let mut kinds: BTreeMap<&'static str, Vec<u64>> = BTreeMap::new();
    for c in changes {
        if let Some(t) = catalog.tablets.get(&(c.scope_group, c.tablet_id)) {
            kinds.entry(describe(t, c)).or_default().push(c.tablet_id);
        }
    }
    let parts: Vec<String> = kinds
        .iter()
        .map(|(kind, tablets)| format!("{} {kind} (tablets {})", tablets.len(), list(tablets)))
        .collect();
    format!("{} tablets: {}", changes.len(), parts.join("; "))
}

/// What a reconfiguration does, for the log.
fn describe(t: &CpTabletRecord, c: &CpFailover) -> &'static str {
    if c.new_primary != t.primary {
        if c.new_secondary == Some(t.primary) {
            "handoffs"
        } else {
            "promotions"
        }
    } else if c.new_secondary == t.secondary {
        "epoch renewals"
    } else if c
        .new_secondary
        .and_then(|n| t.retained_donors.get(&n))
        .is_some_and(|d| d.holds_history())
    {
        "returns"
    } else {
        "interim replicas"
    }
}

/// What the catalog asks of one node for one tablet.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Assignment {
    Primary,
    Secondary,
    /// Keep the local copy, read-only, until the active pair no longer needs it.
    Donor,
    /// No configuration needs a local copy.
    None,
}

#[derive(Clone, Debug)]
pub(crate) struct TabletAssignment {
    pub group: ScopeGroupId,
    pub tablet: TabletId,
    pub slot_start: u16,
    pub slot_end_inclusive: u16,
    pub epoch: Epoch,
    pub assignment: Assignment,
    pub primary: NodeId,
    pub secondary: Option<NodeId>,
    /// Required coverage at the last configuration change, not a local commit receipt.
    pub required: TabletSeq,
    /// The catalog counts this member's copy as complete through the last reconfiguration.
    pub verified: bool,
    /// The member may copy missing history now. A primary always may; a secondary waits for
    /// the leader, which lets an absent node return first.
    pub backfill: bool,
    /// Nodes that can serve missing history, in order of preference.
    pub sources: Vec<NodeId>,
    /// Both members are verified through the committed sequence, so no former member's copy is
    /// needed any more.
    pub pair_covered: bool,
    /// The planned successor now holds a verified, complete secondary.
    pub handoff: bool,
    pub expansion_copy: bool,
}

impl CpRetainedDonor {
    /// The donor holds every committed entry from the first sequence.
    pub fn holds_history(&self) -> bool {
        self.from_seq <= 1
    }
}

impl CpTabletRecord {
    /// What the leader may record about `node` when it leaves the active pair.
    fn departing_donor(&self, node: u64, watermark: u64, cut: u64) -> CpRetainedDonor {
        let full = if node == self.primary {
            self.primary_caught_up
        } else {
            self.secondary_caught_up
        };
        let from_seq = if full {
            1
        } else if node == self.primary {
            self.committed_seq.saturating_add(1)
        } else {
            self.secondary_backfill_cut_seq.saturating_add(1)
        };
        CpRetainedDonor {
            node_id: node,
            max_donatable_seq: watermark.max(self.committed_seq).min(cut),
            covered_time_bounds: self.covered_time_bounds,
            is_migration_source: false,
            from_seq,
        }
    }

    fn sources_for(&self, node: u64) -> Vec<NodeId> {
        let mut sources = Vec::new();
        let other = if node == self.primary {
            self.secondary
                .filter(|_| self.secondary_is_verified_through_committed())
        } else {
            Some(self.primary).filter(|_| self.primary_caught_up)
        };
        sources.extend(other.map(NodeId));
        let mut donors: Vec<&CpRetainedDonor> = self
            .retained_donors
            .values()
            .filter(|d| d.node_id != node)
            .collect();
        donors.sort_by_key(|d| (!d.holds_history(), std::cmp::Reverse(d.max_donatable_seq)));
        sources.extend(donors.into_iter().map(|d| NodeId(d.node_id)));
        if sources.is_empty() && node != self.primary {
            sources.push(NodeId(self.primary));
        }
        sources
    }
}

impl LeaderVolatileMemory {
    pub(super) fn pair_installed(&self, t: &CpTabletRecord) -> bool {
        let installed = |node| {
            self.installed.get(&(TabletId(t.tablet_id), NodeId(node))) == Some(&Epoch(t.epoch))
        };
        installed(t.primary) && t.secondary.is_some_and(installed)
    }

    pub(super) fn all_pairs_installed(&self, catalog: &CpReplicatedCatalog) -> bool {
        catalog.tablets.values().all(|t| self.pair_installed(t))
    }

    /// A returning process announces only once. Its return can overtake a
    /// delayed DEPART. Only a new, explicit current-term placement offer
    /// after a full detector interval and a newer heartbeat can repair that
    /// ordering. This never changes a tablet lease.
    pub(super) fn reconcile_departure(
        &mut self,
        node: NodeId,
        term: u64,
        at: MonoInstant,
        detect: u64,
    ) {
        if term == 0 || self.observed_leader_term != term || at <= self.elected_at {
            return;
        }
        if self.departure_seen.get(&node).is_some_and(|&left| {
            at.0.saturating_sub(left.0) > detect
                && self
                    .heartbeat_seen_mono
                    .get(&node)
                    .is_some_and(|&seen| seen > left && at.0.saturating_sub(seen.0) <= detect)
        }) {
            self.departing.remove(&node);
            self.departure_seen.remove(&node);
        }
    }

    pub(super) fn record_departure(
        &mut self,
        catalog: &CpReplicatedCatalog,
        from: NodeId,
        departure: &Departure,
        now: MonoInstant,
        local: NodeId,
    ) -> bool {
        let mut relevant = departure.revoked.is_empty();
        // Neither a prior empty DEPART nor a repeated list proves this is
        // the same process as the last grantee. Only the in-process call
        // follows a known local revoke. Remote lists still stop renewal.
        for &(group, tablet, epoch) in &departure.revoked {
            if catalog
                .tablets
                .get(&(group, tablet))
                .is_some_and(|t| t.primary == from.0 && t.epoch == epoch)
            {
                relevant = true;
                self.revoke_primary((TabletId(tablet), from, Epoch(epoch)), now, from != local);
            }
        }
        if departure.leaving && relevant {
            self.departing.insert(from);
            let seen = self.departure_seen.entry(from).or_insert(now);
            *seen = (*seen).max(now);
            self.placement_seen_mono.remove(&from);
            true
        } else {
            if !departure.leaving && departure.revoked.is_empty() {
                self.departing.remove(&from);
                self.departure_seen.remove(&from);
            }
            false
        }
    }

    /// Run only after record_departure has disabled renewals at these epochs.
    /// A delayed message from a dead process cannot answer a fresh challenge.
    /// If an answer was delayed instead, renewal has stayed disabled since
    /// that process revoked its local lease. Lost answers cost a lease wait.
    fn confirm_or_challenge(&mut self, from: NodeId, departure: &Departure) -> Option<[u64; 2]> {
        let mut challenge = None;
        for &(_, tablet, epoch) in &departure.revoked {
            let key = (TabletId(tablet), from, Epoch(epoch));
            if !self.wait_for_expiry.contains(&key) {
                continue;
            }
            if departure.confirmation.is_some_and(|token| {
                self.revoke_challenges.get(&key.0) == Some(&(from, key.2, token))
            }) {
                self.wait_for_expiry.remove(&key);
                self.revoke_challenges.remove(&key.0);
                self.generation = self.generation.wrapping_add(1);
            } else {
                let token = *challenge.get_or_insert_with(rand::random);
                self.revoke_challenges.insert(key.0, (from, key.2, token));
            }
        }
        challenge
    }

    /// Only an explicit PRESENCE can volunteer a node. Heartbeats (including
    /// lease requests during shutdown) and the election snapshot cannot.
    pub(super) fn record_placement_presence(
        &mut self,
        node: NodeId,
        term: Option<u64>,
        at: MonoInstant,
    ) {
        if term == Some(self.observed_leader_term)
            && self.observed_leader_term != 0
            && at > self.elected_at
            && !self.departing.contains(&node)
        {
            let seen = self.placement_seen_mono.entry(node).or_insert(at);
            *seen = (*seen).max(at);
        } else if term.is_none() {
            self.placement_seen_mono.remove(&node);
        }
    }

    /// Unheard nodes get the full detection interval from election. Absence
    /// of placement evidence alone never declares a node missing.
    fn missing_nodes(
        &self,
        catalog: &CpReplicatedCatalog,
        now: MonoInstant,
        t_detect_ns: u64,
    ) -> BTreeSet<u64> {
        catalog
            .storage_nodes
            .keys()
            .copied()
            .filter(|&n| {
                let seen = self
                    .heartbeat_seen_mono
                    .get(&NodeId(n))
                    .unwrap_or(&self.elected_at);
                now.0.saturating_sub(seen.0) > t_detect_ns
            })
            .collect()
    }

    fn refresh_draining(&mut self, catalog: &CpReplicatedCatalog, missing: &BTreeSet<u64>) {
        self.draining = catalog
            .tablets
            .values()
            .filter(|t| missing.contains(&t.primary))
            .map(|t| (TabletId(t.tablet_id), NodeId(t.primary), Epoch(t.epoch)))
            .collect();
    }

    fn reserve_reconfigurations(
        &mut self,
        term: u64,
        catalog: &CpReplicatedCatalog,
        changes: &[CpFailover],
    ) -> Result<Arc<()>, ControlPlaneError> {
        self.reserve_transfers(
            term,
            changes.iter().filter_map(|change| {
                let t = &catalog.tablets[&(change.scope_group, change.tablet_id)];
                (change.new_primary != t.primary).then_some((
                    ScopeGroupId(t.scope_group),
                    (TabletId(t.tablet_id), NodeId(t.primary), Epoch(t.epoch)),
                ))
            }),
        )
    }

    /// A 503 near the end of detection may survive the switch within the
    /// existing four-second retry budget. Leave a second for planning and
    /// installation. This hint never changes health, routing or lease grants.
    fn approaching_failover(
        &self,
        catalog: &CpReplicatedCatalog,
        up: &BTreeSet<u64>,
        now: MonoInstant,
        timing: LeaseTimingConfig,
        silence: u64,
    ) -> bool {
        const LOOKAHEAD_NS: u64 = 3_000_000_000;
        let recent = timing.heartbeat_interval_ns.saturating_mul(2);
        if silence > LOOKAHEAD_NS {
            return false;
        }
        self.heartbeat_seen_mono.iter().any(|(&node, seen)| {
            let age = now.0.saturating_sub(seen.0);
            if age <= recent
                || age > timing.t_detect_ns
                || timing.t_detect_ns - age > LOOKAHEAD_NS
                || self.departing.contains(&node)
                || catalog.storage_nodes.get(&node.0) != Some(&true)
            {
                return false;
            }
            // Only an actual observation can start this window. An unheard
            // node's election-time grace period is not an impending move.
            let staying: BTreeSet<_> = up
                .iter()
                .copied()
                .filter(|&id| {
                    catalog.storage_nodes.get(&id) == Some(&true)
                        && self
                            .heartbeat_seen_mono
                            .get(&NodeId(id))
                            .is_some_and(|at| now.0.saturating_sub(at.0) <= recent)
                })
                .collect();
            staying.len() >= 2 && catalog.can_move_off(node.0, &staying)
        })
    }

    /// Existing primaries still need to install their roles during a handoff,
    /// even if they have yet to volunteer for new work in this term.
    fn live_nodes(
        &self,
        catalog: &CpReplicatedCatalog,
        now: MonoInstant,
        t_detect_ns: u64,
    ) -> BTreeSet<u64> {
        catalog
            .storage_nodes
            .keys()
            .copied()
            .filter(|&n| {
                !self.departing.contains(&NodeId(n))
                    && self
                        .heartbeat_seen_mono
                        .get(&NodeId(n))
                        .is_some_and(|seen| now.0.saturating_sub(seen.0) <= t_detect_ns)
            })
            .collect()
    }

    /// Require both recent liveness and an independent current-term placement
    /// announcement for returns, interim spares and planned placement.
    pub(super) fn up_nodes(
        &self,
        catalog: &CpReplicatedCatalog,
        now: MonoInstant,
        t_detect_ns: u64,
    ) -> BTreeSet<u64> {
        let mut up = self.live_nodes(catalog, now, t_detect_ns);
        up.retain(|&n| {
            self.placement_seen_mono
                .get(&NodeId(n))
                .is_some_and(|seen| now.0.saturating_sub(seen.0) <= t_detect_ns)
        });
        up
    }
}

impl CpReplicatedCatalog {
    pub(super) fn ready_placement(&self, up: &BTreeSet<u64>) -> Option<&StorageExpansion> {
        self.expansion
            .as_ref()
            .filter(|_| self.stable_pairs() && self.storage_nodes.keys().all(|id| up.contains(id)))
    }

    /// Whether a tablet that still needs `node` can move to nodes in `up`, as the planner would
    /// move it: a full secondary that stays up takes over a primary, and a spare outside the pair
    /// replaces a secondary while the primary stays up.
    pub(crate) fn can_move_off(&self, node: u64, up: &BTreeSet<u64>) -> bool {
        self.tablets.values().any(|t| {
            if t.epoch != t.allocated_epoch || t.active_migration.is_some() {
                false
            } else if t.primary == node {
                t.secondary_caught_up && t.secondary.is_some_and(|s| up.contains(&s))
            } else if t.secondary == Some(node) {
                up.contains(&t.primary) && up.iter().any(|&n| n != t.primary && n != node)
            } else {
                false
            }
        })
    }

    /// Every tablet as seen by `node`, for the storage reconcile loop.
    pub(crate) fn assignments_for(&self, node: u64) -> Vec<TabletAssignment> {
        let expansion = self.expansion.as_ref().filter(|_| self.stable_pairs());
        self.tablets
            .values()
            .map(|t| {
                let assignment = if t.primary == node {
                    Assignment::Primary
                } else if t.secondary == Some(node) {
                    Assignment::Secondary
                } else if t.retained_donors.contains_key(&node) {
                    Assignment::Donor
                } else {
                    Assignment::None
                };
                TabletAssignment {
                    group: ScopeGroupId(t.scope_group),
                    tablet: TabletId(t.tablet_id),
                    slot_start: t.slot_start,
                    slot_end_inclusive: t.slot_end_inclusive,
                    epoch: Epoch(t.epoch),
                    assignment,
                    primary: NodeId(t.primary),
                    secondary: t.secondary.map(NodeId),
                    required: TabletSeq(t.committed_seq),
                    verified: t.member_is_verified_through_committed(node) == Some(true),
                    backfill: assignment == Assignment::Primary || t.backfill_started,
                    sources: t.sources_for(node),
                    pair_covered: t.is_dual_covered(),
                    handoff: assignment == Assignment::Primary
                        && expansion.is_some_and(|plan| plan.needs_handoff(t)),
                    expansion_copy: assignment == Assignment::Secondary
                        && self.expansion.as_ref().is_some_and(|plan| {
                            plan.node == node
                                && plan.includes(t.tablet_id)
                                && !t.retained_donors.is_empty()
                                && !t.secondary_caught_up
                                && t.primary_caught_up
                                && self.storage_nodes.values().all(|up| *up)
                        }),
                }
            })
            .collect()
    }

    /// Give concurrently revoking primaries a brief chance to share one Raft entry.
    /// A straggler cannot hold other transfers past the next periodic planning pass.
    fn handoffs_ready(&self, vol: &LeaderVolatileMemory, now: MonoInstant) -> bool {
        let Some(plan) = &self.expansion else {
            return false;
        };
        let mut pending = false;
        let mut revoked = false;
        for tablet in self
            .tablets
            .values()
            .filter(|tablet| plan.needs_handoff(tablet))
        {
            let at = vol
                .primary_leases
                .get(&TabletId(tablet.tablet_id))
                .filter(|lease| {
                    lease.holder == NodeId(tablet.primary) && lease.epoch == Epoch(tablet.epoch)
                })
                .and_then(|lease| lease.revoked_at_mono);
            if let Some(at) = at {
                if std::time::Duration::from_nanos(now.0.saturating_sub(at.0)) >= HANDOFF_BATCH_WAIT
                {
                    return true;
                }
                // The initial remote notice blocks renewal. Until the matching
                // reply arrives the planner would skip this tablet and split a
                // single handoff across multiple catalog changes.
                if vol.wait_for_expiry.contains(&(
                    TabletId(tablet.tablet_id),
                    NodeId(tablet.primary),
                    Epoch(tablet.epoch),
                )) {
                    pending = true;
                    continue;
                }
                revoked = true;
            } else {
                pending = true;
            }
        }
        revoked && !pending
    }

    /// Plans at most one reconfiguration per tablet. `up` excludes departing nodes.
    /// Defaults `eligible_new_targets` to non-draining nodes in `up`; live leader planning uses
    /// [`Self::plan_reconfigurations_with_targets`] with disk-watermark and slow-disk exclusions.
    #[cfg(test)]
    fn plan_reconfigurations(
        &self,
        up: &BTreeSet<u64>,
        missing: &BTreeSet<u64>,
        departing: &BTreeSet<u64>,
        vol: &LeaderVolatileMemory,
        now: MonoInstant,
        timing: LeaseTimingConfig,
    ) -> (Vec<CpFailover>, Vec<(u64, String)>) {
        let eligible_new_targets: BTreeSet<u64> = up
            .iter()
            .copied()
            .filter(|id| !self.draining_nodes.contains(id))
            .collect();
        self.plan_reconfigurations_with_targets(
            up,
            missing,
            departing,
            &eligible_new_targets,
            vol,
            now,
            timing,
            None,
            &mut PlacementChecks::default(),
        )
    }

    /// Plans at most one reconfiguration per tablet. `up` excludes departing nodes, while
    /// `eligible_new_targets` further excludes draining, high/critical/unknown-disk, and slow-disk
    /// nodes from receiving new spares, returning donors, or unstarted planned copies/handoffs.
    #[allow(clippy::too_many_arguments)]
    fn plan_reconfigurations_with_targets(
        &self,
        up: &BTreeSet<u64>,
        missing: &BTreeSet<u64>,
        departing: &BTreeSet<u64>,
        eligible_new_targets: &BTreeSet<u64>,
        vol: &LeaderVolatileMemory,
        now: MonoInstant,
        timing: LeaseTimingConfig,
        evidence: Option<&reachability::Checked>,
        checks: &mut PlacementChecks,
    ) -> (Vec<CpFailover>, Vec<(u64, String)>) {
        // Single-node mode: the only storage node holds the only replica of every tablet.
        if self.storage_nodes.len() < 2 {
            return (Vec::new(), Vec::new());
        }
        let absent = |n: u64| missing.contains(&n) || departing.contains(&n);
        let mut planned = Vec::new();
        let mut stuck = Vec::new();
        let expansion = self.ready_placement(up);
        let batch_wait = expansion.is_some_and(|plan| eligible_new_targets.contains(&plan.node))
            && !self.handoffs_ready(vol, now);
        let mut copies_left = 32;
        for t in self.tablets.values() {
            if t.epoch != t.allocated_epoch || t.active_migration.is_some() {
                continue;
            }
            let mut changes = Vec::new();
            let mut renewal = None;
            let (sg, tid) = (ScopeGroupId(t.scope_group), TabletId(t.tablet_id));
            let wm = |n: u64| {
                vol.watermarks
                    .get(&(sg, tid, NodeId(n)))
                    .copied()
                    .unwrap_or(0)
            };
            let cut = t
                .committed_seq
                .max(wm(t.primary))
                .max(t.secondary.map_or(0, wm));
            // Eligible live nodes outside the pair (excluding draining, high/critical/unknown
            // disk, and slow-disk nodes), preferring nodes without a retained copy.
            let mut spares: Vec<u64> = self
                .storage_nodes
                .keys()
                .copied()
                .filter(|&n| {
                    n != t.primary
                        && Some(n) != t.secondary
                        && up.contains(&n)
                        && eligible_new_targets.contains(&n)
                })
                .collect();
            spares.sort_by_key(|n| {
                (
                    self.draining_nodes.contains(n),
                    t.retained_donors.contains_key(n),
                )
            });
            let check = |target| {
                evidence.map_or(Ok(()), |proof| {
                    proof.check(vol.observed_leader_term, self, t, target)
                })
            };
            let reachable = |target| check(target).is_ok();
            let spare = spares.first().copied();
            let installed = |n: u64| vol.installed.get(&(tid, NodeId(n))) == Some(&Epoch(t.epoch));
            let change = |new_primary: u64,
                          new_secondary: Option<u64>,
                          leaving: Option<u64>,
                          donor_node: u64| CpFailover {
                scope_group: t.scope_group,
                tablet_id: t.tablet_id,
                new_epoch: t.allocated_epoch + 1,
                new_primary,
                new_secondary,
                backfill_cut_seq: cut,
                backfill_time_range: None,
                donor_node: Some(donor_node),
                retain_old_donor: leaving.map(|n| t.departing_donor(n, wm(n), cut)),
            };
            let lease = vol
                .primary_leases
                .get(&tid)
                .filter(|le| le.holder == NodeId(t.primary) && le.epoch == Epoch(t.epoch));
            // A revoked lease never renews at its epoch, so its tablet always moves to a new one.
            let revoked = lease.is_some_and(|le| le.revoked_at_mono.is_some());
            if revoked
                && vol
                    .wait_for_expiry
                    .contains(&(tid, NodeId(t.primary), Epoch(t.epoch)))
                && lease.is_some_and(|le| {
                    now.0
                        < le.last_grant_mono
                            .0
                            .saturating_add(timing.planned_switch_lease_wait_ns())
                })
            {
                // Also covers the fallback that re-epochs a returning primary.
                continue;
            }
            if revoked && batch_wait && expansion.is_some_and(|plan| plan.needs_handoff(t)) {
                continue;
            }
            if absent(t.primary) || revoked {
                let secondary = t.secondary.filter(|n| up.contains(n));
                let lease_over = revoked
                    || !lease.is_some_and(|le| {
                        now.0
                            < le.last_grant_mono
                                .0
                                .saturating_add(timing.planned_switch_lease_wait_ns())
                    });
                // If a planned expansion/rebalance handoff's target deteriorated after the plan
                // was committed, abort the unsafe promotion and re-epoch the original primary
                // instead of promoting onto an excluded node or stalling on a revoked lease.
                // Fault recovery when the primary is missing or departing still promotes the
                // existing caught-up replica.
                let handoff = self
                    .expansion
                    .as_ref()
                    .is_some_and(|plan| plan.needs_handoff(t));
                let degraded = match secondary.filter(|_| !absent(t.primary) && revoked && handoff)
                {
                    Some(sec) if !eligible_new_targets.contains(&sec) => {
                        Some(HandoffBlock::TargetExcluded)
                    }
                    Some(sec) => check(sec).err().map(HandoffBlock::Path),
                    None => None,
                };
                let promote = if degraded.is_some() {
                    false
                } else {
                    match secondary {
                        // Only a secondary that installed the epoch can take over.
                        Some(sec) if !installed(sec) => {
                            if missing.contains(&t.primary) && lease_over {
                                stuck.push((
                                    t.tablet_id,
                                    format!(
                                        "primary {} is missing and secondary {sec} has not installed epoch {}",
                                        t.primary, t.epoch
                                    ),
                                ));
                            }
                            false
                        }
                        // TLA+ `PromoteSecondaryWith`: only once the last lease has run out.
                        Some(_) if missing.contains(&t.primary) => lease_over,
                        // TLA+ `PlannedPrimaryDepart`: a full secondary, after the revocation.
                        Some(_) => revoked && t.secondary_caught_up,
                        None => {
                            if missing.contains(&t.primary) {
                                stuck.push((
                                    t.tablet_id,
                                    format!(
                                        "primary {} and its secondary are both away",
                                        t.primary
                                    ),
                                ));
                            }
                            false
                        }
                    }
                };
                if let (true, Some(sec)) = (promote, secondary) {
                    let complete = t.secondary_is_verified_through_committed();
                    // A former primary that is up keeps serving as the secondary (TLA+
                    // `InstallHandoffSecondary`); otherwise an interim replica takes its place.
                    // A new primary that still lacks history pairs with no donor it may need:
                    // it copies from the donors first and gets a secondary once complete.
                    let (new_secondary, leaving) =
                        if up.contains(&t.primary) && t.primary_is_verified_through_committed() {
                            (Some(t.primary), None)
                        } else if complete {
                            (spare, Some(t.primary))
                        } else {
                            (
                                spare.filter(|n| !t.retained_donors.contains_key(n)),
                                Some(t.primary),
                            )
                        };
                    let source = if complete {
                        sec
                    } else {
                        t.retained_donors
                            .values()
                            .find(|d| d.holds_history())
                            .map_or(t.primary, |d| d.node_id)
                    };
                    changes.push(change(sec, new_secondary, leaving, source));
                } else if revoked
                    && up.contains(&t.primary)
                    && (degraded.is_some()
                        || !(handoff && secondary.is_some_and(|id| !installed(id))))
                {
                    // The node that revoked came back before its tablets moved (or a planned
                    // handoff target deteriorated after revocation): same primary, new epoch,
                    // and a replacement for the secondary if that one is away.
                    let keep = t.secondary.filter(|&n| !absent(n));
                    if handoff && keep.is_some() {
                        renewal = Some(degraded.unwrap_or(if secondary.is_none() {
                            HandoffBlock::TargetNotUp
                        } else {
                            HandoffBlock::NotCaughtUp
                        }));
                    }
                    let (new_secondary, leaving) = match keep {
                        Some(sec) => (Some(sec), None),
                        None => (spare, t.secondary),
                    };
                    changes.push(change(t.primary, new_secondary, leaving, t.primary));
                }
            } else if t.secondary.is_none_or(absent) {
                // TLA+ `TabletReplaceFailedSecondary` / `PlannedReplaceSecondary`. The primary
                // must be installed and complete, or a donor it needs could become the member.
                let usable = spares.iter().copied().find(|n| {
                    t.primary_is_verified_through_committed() || !t.retained_donors.contains_key(n)
                });
                match usable {
                    Some(new_secondary) if installed(t.primary) => changes.push(change(
                        t.primary,
                        Some(new_secondary),
                        t.secondary,
                        t.primary,
                    )),
                    Some(_) => {}
                    None if spares.is_empty() => stuck.push((
                        t.tablet_id,
                        "no eligible healthy node outside the pair can hold an interim replica"
                            .into(),
                    )),
                    // The incomplete primary first copies from its donors.
                    None => {}
                }
            } else if evidence.is_some_and(|proof| proof.failed(t)) {
                // A transport failure is a hint, never a durability claim. Use
                // the same cut, donor and epoch validation as ordinary repair.
                if installed(t.primary) && t.primary_is_verified_through_committed() {
                    if let Some(n) = spares.into_iter().find(|&n| reachable(n)) {
                        changes.push(change(t.primary, Some(n), t.secondary, t.primary));
                    }
                }
            } else if !t.secondary_caught_up
                && !t.backfill_started
                && t.primary_is_verified_through_committed()
            {
                // TLA+ `ReturnRetainedSecondary`: a donor with full history is back and
                // replaces the interim replica, which stays a donor until the pair is covered.
                // Only an interim replica that has not started copying is replaced. A returned
                // donor copies only what it missed and is never replaced in turn, so two donors
                // that both hold the whole history cannot take turns.
                let returning = t.retained_donors.values().find(|d| {
                    d.holds_history()
                        && !d.is_migration_source
                        && !self.draining_nodes.contains(&d.node_id)
                        && up.contains(&d.node_id)
                        && eligible_new_targets.contains(&d.node_id)
                        && d.node_id != t.primary
                        && Some(d.node_id) != t.secondary
                        && reachable(d.node_id)
                });
                if let Some(d) = returning.filter(|_| installed(t.primary)) {
                    changes.push(change(t.primary, Some(d.node_id), t.secondary, t.primary));
                }
            } else if let Some(plan) = expansion.filter(|plan| {
                copies_left > 0 && eligible_new_targets.contains(&plan.node) && plan.needs_copy(t)
            }) {
                let path = check(plan.node);
                if path.is_ok() && vol.pair_installed(t) {
                    changes.push(change(t.primary, Some(plan.node), t.secondary, t.primary));
                    copies_left -= 1;
                    if !plan.is_rebalance() {
                        checks.selected.push(t.tablet_id);
                    }
                } else if !plan.is_rebalance() && checks.blocked.len() < 16 {
                    checks.blocked.insert(t.tablet_id, path);
                }
            }
            for change in changes {
                match t.validate_failover(&change) {
                    Ok(()) => {
                        planned.push(change);
                        if let Some(reason) = renewal.filter(|_| checks.renewals.len() < 16) {
                            checks.renewals.push(((t.scope_group, t.tablet_id), reason));
                        }
                    }
                    Err(reason) => stuck.push((t.tablet_id, reason)),
                }
            }
        }
        (planned, stuck)
    }
}

/// Computes `SetNodeMembership` health flips from an applied catalog snapshot, strictly excluding
/// any tombstoned node recorded in `catalog.removed_nodes`.
pub(super) fn compute_health_updates(
    catalog: &CpReplicatedCatalog,
    up: &BTreeSet<u64>,
    missing: &BTreeSet<u64>,
) -> Vec<CpRequest> {
    catalog
        .storage_nodes
        .iter()
        .filter(|(&id, _)| !catalog.removed_nodes.contains(&id))
        .filter_map(|(&id, &healthy)| {
            ((healthy && missing.contains(&id)) || (!healthy && up.contains(&id))).then_some(
                CpRequest::SetNodeMembership {
                    node_id: id,
                    healthy: !healthy,
                },
            )
        })
        .collect()
}

impl socket::SocketControlPlane {
    /// One planning pass on the leader: reconfigure tablets with an absent or returning member,
    /// let interim replicas copy history after the dead-node delay, and retire donors that the
    /// active pair no longer needs.
    pub(crate) fn plan_tablet_repairs(&self) -> Result<(), ControlPlaneError> {
        let v = &self.voter;
        let checked = self.repair_paths();
        if !v.is_raft_leader() {
            return Ok(());
        }
        let mut planner_log = self.planning.lock();
        let now = v.clock.now();
        let (majority, term, silence) = v.refresh_quorum_contact(now);
        if !majority || v.settle_transfers(term)? {
            return Ok(());
        }
        let timing = v.lease_timing;
        let (changes, attempt, backfills, retirements, summary, finished) = {
            let mut vol = v.volatile.lock();
            let state = v.store.inner.read();
            let catalog = &state.catalog;
            if vol.observed_leader_term != term || vol.epoch_gate.is_none() {
                return Ok(());
            }
            let missing = vol.missing_nodes(catalog, now, timing.t_detect_ns);
            let departing: BTreeSet<u64> = vol.departing.iter().map(|n| n.0).collect();
            let up = vol.up_nodes(catalog, now, timing.t_detect_ns);
            if vol.approaching_failover(catalog, &up, now, timing, silence) {
                self.rpc.note_reconfiguration();
            }
            // A missing primary's lease is not renewed while its tablets move. A departing node
            // keeps renewing until it revokes; a revoked lease never renews.
            vol.refresh_draining(catalog, &missing);
            // Epoch changes wait out the silence window; leases keep renewing meanwhile.
            let eligible_new_targets = super::rebalance::eligible_new_targets(
                catalog,
                &v.slow_disk,
                &v.disk_watermarks,
                &up,
                now,
            );
            let mut checks = PlacementChecks::default();
            let (changes, stuck) = if silence == 0 {
                catalog.plan_reconfigurations_with_targets(
                    &up,
                    &missing,
                    &departing,
                    &eligible_new_targets,
                    &vol,
                    now,
                    timing,
                    Some(&checked),
                    &mut checks,
                )
            } else {
                (Vec::new(), Vec::new())
            };
            planner_log.report(stuck);
            let mut summary = summarize(catalog, &changes);
            summary.push_str(&checks.describe(catalog, &vol));
            let mut backfills = Vec::new();
            let mut retirements = Vec::new();
            let mut interim = BTreeMap::new();
            for t in catalog.tablets.values() {
                let tid = TabletId(t.tablet_id);
                if t.secondary.is_some() && !t.secondary_caught_up && !t.backfill_started {
                    let since = match vol.interim_since.get(&tid) {
                        Some(&(epoch, at)) if epoch == t.epoch => at,
                        _ => now,
                    };
                    interim.insert(tid, (t.epoch, since));
                    if now.0.saturating_sub(since.0) >= self.dead_node_delay_ns {
                        backfills.push((t.scope_group, t.tablet_id, t.epoch));
                    }
                }
                if t.primary_is_verified_through_committed()
                    && t.secondary_is_verified_through_committed()
                {
                    for d in t.retained_donors.values() {
                        let required = t.committed_seq.max(d.max_donatable_seq);
                        if !d.is_migration_source
                            && t.primary_verified_seq.is_some_and(|s| s >= required)
                            && t.secondary_verified_seq.is_some_and(|s| s >= required)
                        {
                            retirements.push((t.scope_group, t.tablet_id, d.node_id));
                        }
                    }
                }
            }
            vol.interim_since = interim;
            let placed = catalog.expansion.as_ref().filter(|_| {
                changes.is_empty()
                    && catalog.expansion_complete()
                    && catalog.storage_nodes.keys().all(|id| up.contains(id))
            });
            let finished = placed
                .filter(|_| vol.all_pairs_installed(catalog))
                .map(|plan| plan.node);
            // Arm under the same lock that records installations, so the last
            // heartbeat either satisfies this pass or wakes the next one.
            let waiting = placed.is_some() && finished.is_none();
            self.install_wait_term
                .store(if waiting { term } else { 0 }, Ordering::Release);
            let attempt = vol.reserve_reconfigurations(term, catalog, &changes)?;
            (changes, attempt, backfills, retirements, summary, finished)
        };
        if let Some(node) = finished {
            v.propose(CpRequest::FinishExpansion { node })?;
            tracing::info!(node, "placement for storage node complete");
        }
        let mut check_finish = !retirements.is_empty();
        if !changes.is_empty() {
            self.rpc.note_reconfiguration();
            tracing::info!(changes = %summary, "reconfiguring tablets");
            let resp = v.propose_epoch(
                term,
                &attempt,
                CpRequest::ReconfigureTablets(changes.clone()),
            )?;
            if let CpResponse::Reconfigured { epochs, .. } = resp {
                let mut vol = v.volatile.lock();
                let state = v.store.inner.read();
                for (change, epoch) in changes.iter().zip(epochs) {
                    let Some(epoch) = epoch else { continue };
                    check_finish = true;
                    // The leader vouches for the new primary at once; storage still checks its
                    // own lease, which its first write or heartbeat requests.
                    vol.seed_primary(
                        term,
                        state
                            .catalog
                            .tablets
                            .get(&(change.scope_group, change.tablet_id)),
                        NodeId(change.new_primary),
                        Epoch(epoch),
                        now,
                    );
                }
            }
        }
        // Backfill and donor retirements share one entry; node health flips are split out onto a
        // fresh same-term conditional snapshot so a stale batch can never resurrect a tombstone.
        let rest: Vec<CpRequest> = backfills
            .into_iter()
            .map(|(scope_group, tablet_id, epoch)| CpRequest::StartBackfill {
                scope_group,
                tablet_id,
                epoch,
            })
            .chain(
                retirements
                    .into_iter()
                    .map(
                        |(scope_group, tablet_id, donor_node)| CpRequest::RetireRetainedDonor {
                            scope_group,
                            tablet_id,
                            donor_node,
                        },
                    ),
            )
            .collect();
        v.propose_all(rest)?;
        // Retiring the last donor can settle the placement. A zero-cut
        // handoff can also settle it without any coverage report.
        if check_finish && v.store.inner.read().catalog.expansion_complete() {
            self.handoff_ready.notify_one();
        }
        self.plan_node_health_updates(term)?;
        // Release `planning` before acquiring `member_ops_gate`/`version_gate` in upgrade checks.
        drop(planner_log);
        if let Some(version) = v.raise_cluster_version_if_ready()? {
            tracing::info!(
                version,
                "raised the cluster version: every storage node runs a build that supports it, and builds that cannot run it no longer start"
            );
        }
        Ok(())
    }

    /// Recomputes `SetNodeMembership` flips from a fresh same-term settled applied snapshot
    /// excluding tombstones (`catalog.removed_nodes`), and submits them conditionally against
    /// that exact `last_log_id`. On a CAS conflict (e.g. concurrent `RemoveStorageNode`),
    /// recomputes from scratch instead of replaying a stale batch.
    fn plan_node_health_updates(&self, term: u64) -> Result<(), ControlPlaneError> {
        const MAX_CAS_ATTEMPTS: usize = 3;
        let v = &self.voter;
        let timing = v.lease_timing;
        for _ in 0..MAX_CAS_ATTEMPTS {
            let (expected_log_id, health_updates) = {
                let vol = v.volatile.lock();
                if vol.observed_leader_term != term || vol.epoch_gate.is_none() {
                    return Ok(());
                }
                let state = v.store.inner.read();
                let logical_tail = state
                    .log
                    .last_key_value()
                    .map(|(_, entry)| entry.log_id)
                    .or(state.last_purged_log_id);
                let Some(applied) = state.last_applied_log else {
                    return Ok(());
                };
                if state.committed != Some(applied) || logical_tail != Some(applied) {
                    return Ok(());
                }
                let now = v.clock.now();
                let missing = vol.missing_nodes(&state.catalog, now, timing.t_detect_ns);
                let up = vol.up_nodes(&state.catalog, now, timing.t_detect_ns);
                let updates = compute_health_updates(&state.catalog, &up, &missing);
                (applied, updates)
            };
            if health_updates.is_empty() {
                return Ok(());
            }
            match v.propose_all_if(term, expected_log_id, health_updates) {
                Ok(()) => return Ok(()),
                Err(ControlPlaneError::InvalidMutation(msg))
                    if msg.contains("stale conditional write precondition") =>
                {
                    continue;
                }
                Err(err) => return Err(err),
            }
        }
        Ok(())
    }

    /// The configuration this node must install, read under the store lock without cloning
    /// the tenant catalog. Suppresses planned handoff triggers while local telemetry knows the
    /// expansion/rebalance target is draining, high/critical disk, or slow-disk suspect.
    pub(crate) fn assignments(&self, node: NodeId) -> Vec<TabletAssignment> {
        let now = self.voter.clock.now();
        let state = self.voter.store.inner.read();
        let mut assignments = state.catalog.assignments_for(node.0);
        if let Some(plan) = &state.catalog.expansion {
            let target_set = BTreeSet::from([plan.node]);
            let disk = self.voter.disk_watermarks.snapshot(&target_set, now);
            let slow = self.voter.slow_disk.evaluate(&target_set);
            let suppress_handoff = state.catalog.draining_nodes.contains(&plan.node)
                || !disk.high_or_critical.is_empty()
                || !disk.critical.is_empty()
                || slow.avoid.contains(&plan.node)
                || slow.evacuate.contains(&plan.node);
            if suppress_handoff {
                for a in &mut assignments {
                    a.handoff = false;
                }
            }
        }
        assignments
    }

    /// Stop renewing the listed leases before asking the planner to move them.
    pub(crate) fn leader_departure(
        &self,
        from: NodeId,
        departure: &Departure,
    ) -> Result<DepartureReply, ControlPlaneError> {
        if !self.voter.is_raft_leader() {
            return Err(ControlPlaneError::NotLeader {
                leader_hint: self.voter.raft_metrics().current_leader.map(NodeId),
            });
        }
        let now = self.voter.clock.now();
        let (majority, term, silence) = self.voter.refresh_quorum_contact(now);
        let (leaving, challenge) = {
            let mut vol = self.voter.volatile.lock();
            if vol.observed_leader_term != term {
                return Err(ControlPlaneError::NotLeader { leader_hint: None });
            }
            let state = self.voter.store.inner.read();
            let leaving =
                vol.record_departure(&state.catalog, from, departure, now, self.voter.voter_id);
            (leaving, vol.confirm_or_challenge(from, departure))
        };
        if leaving {
            self.rpc.note_reconfiguration();
            self.plan_tablet_repairs()?;
        }
        let movable = {
            let vol = self.voter.volatile.lock();
            let state = self.voter.store.inner.read();
            let detect = self.voter.lease_timing.t_detect_ns;
            let up = if silence > 0 {
                vol.live_nodes(&state.catalog, now, detect)
            } else {
                vol.up_nodes(&state.catalog, now, detect)
            };
            let eligible = super::rebalance::eligible_new_targets(
                &state.catalog,
                &self.voter.slow_disk,
                &self.voter.disk_watermarks,
                &up,
                now,
            );
            let mut plan_target_degraded = false;
            if !departure.leaving && !departure.revoked.is_empty() {
                if let Some(plan) = &state.catalog.expansion {
                    if !eligible.contains(&plan.node) {
                        plan_target_degraded = true;
                        // Wake the planner at once so it re-epochs the revoked primary instead
                        // of waiting on a handoff batch onto a degraded destination.
                        self.handoff_ready.notify_one();
                    } else if state.catalog.handoffs_ready(&vol, now) {
                        self.handoff_ready.notify_one();
                    } else {
                        self.handoff_pending.notify_one();
                    }
                }
            }
            if plan_target_degraded {
                false
            } else {
                state.catalog.can_move_off(from.0, &up)
            }
        };
        Ok(DepartureReply {
            ready: majority && silence == 0,
            movable,
            challenge,
        })
    }

    /// On the leader, waits until the primary of every tablet whose primary is up has reported
    /// installing the current epoch, which means it holds a lease from this leader. A stopping
    /// leader hands off only then, so a primary it just placed never waits for an election to
    /// get its first lease; the successor renews it during its silence window.
    pub(crate) async fn await_primaries_installed(&self, timeout: std::time::Duration) {
        let deadline = std::time::Instant::now() + timeout;
        while std::time::Instant::now() < deadline && !self.primaries_installed() {
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
    }

    fn primaries_installed(&self) -> bool {
        let v = &self.voter;
        if !v.is_raft_leader() {
            return true;
        }
        let now = v.clock.now();
        let vol = v.volatile.lock();
        let state = v.store.inner.read();
        let up = vol.live_nodes(&state.catalog, now, v.lease_timing.t_detect_ns);
        state.catalog.tablets.values().all(|t| {
            !up.contains(&t.primary)
                || vol
                    .installed
                    .get(&(TabletId(t.tablet_id), NodeId(t.primary)))
                    == Some(&Epoch(t.epoch))
        })
    }

    /// Whether the applied catalog names `node` the primary of `tablet` at `epoch`.
    pub(crate) fn names_primary(
        &self,
        group: ScopeGroupId,
        tablet: TabletId,
        epoch: Epoch,
        node: NodeId,
    ) -> bool {
        self.voter
            .store
            .inner
            .read()
            .catalog
            .tablets
            .get(&(group.0, tablet.0))
            .is_some_and(|t| t.epoch == epoch.0 && t.primary == node.0)
    }

    /// Leader side of `COVERAGE`: records, in one entry, that members' copies are complete
    /// through the last reconfiguration cut, which is what retiring donors and returning them
    /// require. A report about an older epoch, a member that left or a copy that does not reach
    /// the cut is skipped; the member reports again once it applies.
    pub(crate) fn leader_coverage(
        &self,
        from: NodeId,
        reports: &[CoverageReport],
    ) -> Result<(), ControlPlaneError> {
        let mut claims = CoverageClaims {
            batch: &self.coverage_batch,
            keys: Vec::new(),
            reply: Default::default(),
        };
        let mut joined = Vec::new();
        let expected = {
            let state = self.voter.store.inner.read();
            let mut active = self.coverage_batch.in_flight.lock();
            for report in reports {
                let Some(cut) = report.required_cut(from, &state.catalog) else {
                    continue;
                };
                let key = (from, cut);
                let reply = active.entry(key).or_insert_with(|| {
                    claims.keys.push(key);
                    Arc::clone(&claims.reply)
                });
                if !Arc::ptr_eq(reply, &claims.reply) {
                    joined.push(Arc::clone(reply));
                }
            }
            drop(active);
            let mut expected = BTreeSet::new();
            if !claims.keys.is_empty() && state.catalog.expansion.is_some() {
                for tablet in state.catalog.tablets.values() {
                    if !tablet.primary_is_verified_through_committed() {
                        expected.insert(tablet.primary);
                    }
                    if !tablet.secondary_is_verified_through_committed() {
                        expected.extend(tablet.secondary);
                    }
                }
            }
            expected.len()
        };
        // Publish our own cuts before waiting on any older, overlapping call.
        let mut result = Ok(());
        if !claims.keys.is_empty() {
            result = if expected <= 1 {
                self.publish_coverage(&claims.keys, expected == 1)
            } else {
                self.coverage_batch
                    .submit(from, expected, &claims.keys, |batch| {
                        self.publish_coverage(batch, true)
                    })
            };
            claims.complete(result.clone());
        }
        for reply in joined {
            reply.wait().clone()?;
        }
        result
    }

    fn publish_coverage(&self, batch: &[CoverageKey], expansion: bool) -> CoverageResult {
        let milestones: Vec<_> = {
            let state = self.voter.store.inner.read();
            batch
                .iter()
                .filter_map(|&(from, cut)| {
                    // A timed-out write may have applied while collecting.
                    // Migration also needs explicit post-cutover evidence.
                    let tablet = state.catalog.tablets.get(&(cut.group, cut.tablet));
                    if tablet.is_some_and(|t| {
                        t.epoch > cut.epoch
                            || (t.epoch == cut.epoch
                                && t.active_migration.is_none()
                                && t.committed_seq >= cut.committed
                                && t.member_is_verified_through_committed(from.0) == Some(true))
                    }) {
                        return None;
                    }
                    Some(cut.milestone(from))
                })
                .collect()
        };
        if milestones.is_empty() {
            return Ok(());
        }
        self.voter.propose_all(milestones)?;
        if !expansion {
            return Ok(());
        }
        // Check the applied catalog once per proposal. The last pair may
        // still have donors, which the planner retires before finishing.
        let state = self.voter.store.inner.read();
        let catalog = &state.catalog;
        if catalog.expansion.as_ref().is_some_and(|plan| {
            catalog
                .tablets
                .values()
                .all(|t| t.is_dual_covered() && !plan.needs_copy(t) && !plan.needs_handoff(t))
        }) {
            self.handoff_ready.notify_one();
        }
        Ok(())
    }

    /// Sends `method` to the current leader, or handles it here when this node leads.
    pub(crate) fn call_leader<Q: Serialize, R: serde::de::DeserializeOwned>(
        &self,
        method: u8,
        request: &Q,
        local: impl FnOnce() -> Result<R, ControlPlaneError>,
    ) -> Result<R, ControlPlaneError> {
        let leader = self.leader()?;
        let result = if leader == self.rpc.id {
            local()
        } else {
            self.rpc
                .call::<_, Result<R, ControlPlaneError>>(leader, method, request)
                .map_err(|e| ControlPlaneError::QuorumUnavailable(e.to_string()))?
        };
        self.invalidate_routing_cache();
        result
    }

    /// The version of the catalog this node has applied; it changes with every committed entry
    /// that changes placement, so storage nodes can react to it at once.
    pub(crate) fn applied_catalog_version(&self) -> u64 {
        self.voter.store.inner.read().catalog.catalog_version
    }
}

mod g6_planner;
#[cfg(test)]
mod tests {
    use super::*;

    fn catalog() -> CpReplicatedCatalog {
        let mut catalog = CpReplicatedCatalog::default();
        for spec in crate::runtime::build_uniform_shared_specs(3, 4).unwrap() {
            let mut spec = SerTabletSpec::from(&spec);
            spec.primary = 1;
            spec.secondary = Some(2);
            catalog.insert_tablet_spec(&spec).unwrap();
        }
        catalog.storage_nodes.insert(3, true);
        catalog
    }

    fn plan(
        catalog: &CpReplicatedCatalog,
        live: &[u64],
        departing: &[u64],
        vol: &LeaderVolatileMemory,
        now: u64,
    ) -> Vec<CpFailover> {
        let installed: Vec<(u64, u64)> = Vec::new();
        plan_installed(catalog, live, departing, vol, now, &installed)
    }

    /// Plans as [`plan`], with `vol` reporting each live member installed at the tablet's epoch
    /// unless listed in `not_installed` as `(tablet, node)`.
    fn plan_installed(
        catalog: &CpReplicatedCatalog,
        live: &[u64],
        departing: &[u64],
        vol: &LeaderVolatileMemory,
        now: u64,
        not_installed: &[(u64, u64)],
    ) -> Vec<CpFailover> {
        let mut vol = vol.clone();
        for t in catalog.tablets.values() {
            for node in [Some(t.primary), t.secondary].into_iter().flatten() {
                if !not_installed.contains(&(t.tablet_id, node)) {
                    vol.installed
                        .insert((TabletId(t.tablet_id), NodeId(node)), Epoch(t.epoch));
                }
            }
        }
        let vol = &vol;
        let live: BTreeSet<u64> = live.iter().copied().collect();
        let departing: BTreeSet<u64> = departing.iter().copied().collect();
        let missing = catalog
            .storage_nodes
            .keys()
            .copied()
            .filter(|n| !live.contains(n))
            .collect();
        let up = live.difference(&departing).copied().collect();
        let (changes, _stuck) = catalog.plan_reconfigurations(
            &up,
            &missing,
            &departing,
            vol,
            MonoInstant(now),
            LeaseTimingConfig::default(),
        );
        changes
    }

    fn apply(catalog: &mut CpReplicatedCatalog, changes: Vec<CpFailover>) -> Vec<Option<u64>> {
        match catalog.apply_request(CpRequest::ReconfigureTablets(changes)) {
            CpResponse::Reconfigured { epochs, .. } => epochs,
            other => panic!("unexpected {other:?}"),
        }
    }

    async fn coverage_control(dir: &tempfile::TempDir) -> Arc<socket::SocketControlPlane> {
        use crate::peer_rpc::PeerRpc;

        let addr: std::net::SocketAddr = ([127, 0, 0, 1], 1).into();
        let clock = Arc::new(SimClock::new(1_000_000_000));
        let control = socket::SocketControlPlane::open(
            PeerRpc::for_test(1, Arc::new(BTreeMap::from([(1, addr)]))),
            clock.clone(),
            dir.path().join("raft-state.json"),
            false,
            BTreeMap::new(),
            DEFAULT_DEAD_NODE_DELAY_NS,
            disk_watermarks::LocalDiskState::new(dir.path().to_owned(), Default::default()),
        )
        .unwrap();
        control.initialize_genesis_voter().await.unwrap();
        let voter = &control.voter;
        voter
            .raft
            .wait(Some(Duration::from_secs(5)))
            .metrics(
                |m| {
                    m.state == ServerState::Leader
                        && applied_by(m.last_applied, m.current_term, NodeId(1))
                },
                "applied leader entry",
            )
            .await
            .unwrap();
        let specs = crate::runtime::build_uniform_shared_specs(3, 1).unwrap();
        voter
            .propose(CpRequest::BootstrapCluster {
                storage_nodes: vec![1, 2, 3],
                shared_shuffle_k: 1,
                initial_tablets: specs.iter().map(SerTabletSpec::from).collect(),
            })
            .unwrap();
        voter
            .propose(CpRequest::SetNodeDrain {
                node_id: 2,
                draining: true,
            })
            .unwrap();
        voter
            .propose(CpRequest::BeginRebalance {
                version: control.applied_catalog_version(),
                plan: StorageExpansion {
                    node: 3,
                    primaries: BTreeSet::new(),
                    secondaries: BTreeSet::from([1]),
                },
            })
            .unwrap();
        let now = clock.advance_ns(voter.silence_window_remaining_ns(clock.now()) + 1);
        let term = voter.current_term();
        for id in 1..=3 {
            voter
                .volatile
                .lock()
                .record_placement_presence(NodeId(id), Some(term), now);
        }
        let donor = voter.store.catalog_snapshot().tablets[&(0, 1)].departing_donor(2, 7, 7);
        assert_eq!(reconfigure_pair(voter, Some(donor)), Epoch(2));
        control
    }

    fn reconfigure_pair(voter: &OpenRaftVoterHandle, donor: Option<CpRetainedDonor>) -> Epoch {
        voter
            .failover_tablet_unplanned(
                ScopeGroupId::SHARED,
                TabletId(1),
                NodeId(1),
                Some(NodeId(3)),
                TabletSeq(7),
                None,
                Some(NodeId(1)),
                donor,
                voter.clock.now(),
            )
            .unwrap()
            .0
    }

    #[tokio::test]
    async fn drain_final_pair_wakes_planning_only_for_applied_coverage_and_current_installations() {
        use futures_util::FutureExt;

        let dir = tempfile::tempdir().unwrap();
        let control = coverage_control(&dir).await;
        let voter = &control.voter;
        let now = voter.clock.now();
        let group = ScopeGroupId::SHARED;
        let tablet = TabletId(1);
        let watermark = |epoch| ReplicaWatermark {
            group,
            tablet,
            epoch: Epoch(epoch),
            committed: 7,
        };
        let primary = |epoch| {
            control
                .process_heartbeat_in_memory(NodeId(1), now, now, &[watermark(epoch)])
                .unwrap();
        };
        let cover = |id, epoch, committed| {
            control
                .leader_coverage(
                    NodeId(id),
                    &[CoverageReport {
                        group: group.0,
                        tablet: tablet.0,
                        epoch,
                        committed,
                    }],
                )
                .unwrap();
        };
        // Consume the same permit as planning_loop, without a timer racing the assertions.
        let ready = || control.handoff_ready.notified().now_or_never().is_some();
        let plan = || control.plan_tablet_repairs().unwrap();
        let catalog = || voter.store.catalog_snapshot();
        voter
            .process_heartbeat_in_memory(NodeId(2), now, now, &[])
            .unwrap();
        voter
            .process_heartbeat_in_memory(NodeId(3), now, now, &[watermark(2)])
            .unwrap();
        primary(1);
        cover(1, 2, 7);
        cover(3, 2, 6);
        assert!(!ready());
        plan();
        assert!(!catalog().tablets[&(0, 1)].is_dual_covered());
        assert!(catalog().tablets[&(0, 1)].retained_donors.contains_key(&2));

        cover(3, 2, 7);
        assert!(ready());
        assert!(!catalog().expansion_complete());
        plan();
        assert!(catalog().expansion_complete());
        assert!(ready());
        plan();
        assert!(catalog().expansion.is_some());
        primary(1);
        assert!(!ready());
        primary(2);
        assert!(ready());
        primary(2);
        assert!(!ready());

        // A newer epoch can apply between the wake and the serialized pass.
        assert_eq!(reconfigure_pair(voter, None), Epoch(3));
        plan();
        assert!(catalog().expansion.is_some());
        primary(3);
        voter
            .process_heartbeat_in_memory(NodeId(3), now, now, &[watermark(3)])
            .unwrap();
        cover(3, 2, 7);
        assert!(!ready());
        plan();
        assert!(catalog().expansion.is_some());
        cover(3, 3, 7);
        assert!(ready());
        let before = catalog().committed_client_mutations;
        plan();
        assert!(catalog().expansion.is_none());
        cover(3, 3, 7);
        primary(3);
        assert!(!ready());
        plan();
        assert_eq!(catalog().committed_client_mutations, before + 1);
        voter.raft.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn online_coverage_overlapping_retries_share_failure_then_commit_once() {
        let dir = tempfile::tempdir().unwrap();
        let control = coverage_control(&dir).await;
        let voter = &control.voter;
        let member = NodeId(3);
        let cut = CoverageReport {
            group: 0,
            tablet: 1,
            epoch: 2,
            committed: 7,
        };
        let counts = || {
            let c = voter.store.catalog_snapshot();
            (c.committed_client_mutations, c.catalog_version)
        };
        let overlap = || {
            std::thread::scope(|scope| {
                // Pause at real proposal admission even if the collection window expires.
                let gate = voter.backup_admission.state.lock();
                let first = scope.spawn(|| control.leader_coverage(member, &[cut]));
                let retry = scope.spawn(|| {
                    let ahead = CoverageReport {
                        committed: 11,
                        ..cut
                    };
                    control.leader_coverage(member, &[ahead])
                });
                let deadline = Instant::now() + Duration::from_secs(5);
                // The map, proposer and retry must all hold the same result.
                while control
                    .coverage_batch
                    .in_flight
                    .lock()
                    .get(&(member, cut))
                    .is_none_or(|reply| Arc::strong_count(reply) < 3)
                {
                    assert!(
                        !first.is_finished() && !retry.is_finished() && Instant::now() < deadline
                    );
                    std::thread::yield_now();
                }
                drop(gate);
                let result = first.join().unwrap();
                assert_eq!(retry.join().unwrap(), result);
                result
            })
        };
        let (entries, version) = counts();
        voter
            .backup_admission
            .close_and_drain("coverage-test", Instant::now() + Duration::from_secs(30))
            .unwrap();
        assert!(matches!(
            overlap(),
            Err(ControlPlaneError::QuorumUnavailable(msg)) if msg.contains("coverage-test")
        ));
        assert_eq!(counts(), (entries, version));
        assert!(voter.backup_admission.reopen("coverage-test"));
        overlap().unwrap();
        assert_eq!(counts(), (entries + 1, version + 1));
        let t = &voter.store.catalog_snapshot().tablets[&(0, 1)];
        assert_eq!((t.committed_seq, t.secondary_verified_seq), (7, Some(7)));
        control.leader_coverage(member, &[cut]).unwrap();
        assert_eq!(counts(), (entries + 1, version + 1));
        voter.raft.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn online_coverage_rechecks_queued_cuts_without_hiding_rejections_or_progress() {
        let dir = tempfile::tempdir().unwrap();
        let control = coverage_control(&dir).await;
        let voter = &control.voter;
        let catalog = || voter.store.catalog_snapshot();
        let secondary = NodeId(3);
        let cut = CoverageReport {
            group: 0,
            tablet: 1,
            epoch: 2,
            committed: 7,
        };
        let queued = [(secondary, cut), (NodeId(1), cut)];
        control.leader_coverage(secondary, &[cut]).unwrap();
        let before = catalog();
        control.publish_coverage(&queued, true).unwrap();
        let after = catalog();
        assert_eq!(
            after.committed_client_mutations,
            before.committed_client_mutations + 1
        );
        assert_eq!(after.catalog_version, before.catalog_version + 1);
        assert!(after.tablets[&(0, 1)].is_dual_covered());
        assert_eq!(reconfigure_pair(voter, None), Epoch(3));
        let before = catalog();
        control.publish_coverage(&queued, true).unwrap();
        assert_eq!(
            catalog().committed_client_mutations,
            before.committed_client_mutations
        );
        let current = CoverageReport { epoch: 3, ..cut };
        control
            .leader_coverage(secondary, &[cut, current, current])
            .unwrap();
        assert_eq!(catalog().catalog_version, before.catalog_version + 1);

        let higher = CoverageReport {
            committed: 9,
            ..current
        };
        voter.propose(higher.milestone(NodeId(1))).unwrap();
        let version = catalog().catalog_version;
        assert!(matches!(
            control.publish_coverage(&[(secondary, current)], true),
            Err(ControlPlaneError::InvalidMutation(msg)) if msg.contains("needs 9")
        ));
        control.leader_coverage(secondary, &[current]).unwrap();
        assert_eq!(catalog().catalog_version, version);
        control.leader_coverage(secondary, &[higher]).unwrap();
        control
            .publish_coverage(&[(secondary, current)], true)
            .unwrap();
        assert_eq!(catalog().catalog_version, version + 1);
        assert_eq!(catalog().tablets[&(0, 1)].secondary_verified_seq, Some(9));
        voter.raft.shutdown().await.unwrap();
    }

    #[test]
    fn online_coverage_callers_share_the_proposal_result_including_quorum_errors() {
        let batch = CoverageBatch::default();
        let cut = CoverageReport {
            group: 0,
            tablet: 1,
            epoch: 2,
            committed: 7,
        };
        let arrivals = std::sync::Barrier::new(3);
        let submissions = Mutex::new(Vec::new());
        for result in [
            Err(ControlPlaneError::QuorumUnavailable("no majority".into())),
            Ok(()),
        ] {
            let submit = |node| {
                arrivals.wait();
                batch.submit(NodeId(node), 3, &[(NodeId(node), cut)], |requests| {
                    submissions.lock().push(requests.to_vec());
                    result.clone()
                })
            };
            std::thread::scope(|scope| {
                let first = scope.spawn(|| submit(1));
                let second = scope.spawn(|| submit(2));
                assert_eq!(submit(3), result);
                assert_eq!(first.join().unwrap(), result);
                assert_eq!(second.join().unwrap(), result);
            });
            let mut calls = submissions.lock();
            assert_eq!(calls.len(), 1);
            let nodes = calls
                .pop()
                .unwrap()
                .into_iter()
                .map(|(node, _)| node.0)
                .collect::<BTreeSet<_>>();
            assert_eq!(nodes, BTreeSet::from([1, 2, 3]));
        }
    }

    #[test]
    fn online_handoffs_coalesce_current_lease_revocations_but_never_wait_for_a_failed_peer() {
        let mut catalog = catalog();
        catalog.expansion = Some(StorageExpansion {
            node: 2,
            primaries: BTreeSet::from([1, 2]),
            secondaries: BTreeSet::new(),
        });
        let live = &[1, 2, 3];
        let mut vol = LeaderVolatileMemory::new();
        let revoked = PrimaryLeaseEntry {
            holder: NodeId(1),
            epoch: Epoch(1),
            last_grant_mono: MonoInstant(1),
            revoked_at_mono: Some(MonoInstant(2)),
        };
        vol.primary_leases.insert(TabletId(1), revoked);
        assert!(plan(&catalog, live, &[], &vol, 3).is_empty());
        let after_wait = plan(&catalog, live, &[], &vol, 100_000_002);
        assert_eq!(after_wait.len(), 1);
        assert_eq!(after_wait[0].tablet_id, 1);
        let failed = plan(&catalog, &[1, 2], &[], &vol, 3);
        assert_eq!(failed.len(), 1);
        assert_eq!(failed[0].tablet_id, 1);
        let mut stale = revoked;
        stale.epoch = Epoch::ZERO;
        vol.primary_leases.insert(TabletId(2), stale);
        assert!(!catalog.handoffs_ready(&vol, MonoInstant(4)));
        vol.primary_leases.insert(TabletId(2), revoked);
        assert!(catalog.handoffs_ready(&vol, MonoInstant(5)));
        assert_eq!(plan(&catalog, live, &[], &vol, 5).len(), 2);
        assert_eq!(
            plan_installed(&catalog, live, &[], &vol, 5, &[(2, 2)]).len(),
            1
        );
    }

    #[test]
    fn online_handoffs_batch_confirmed_releases_without_skipping_the_lease_wait() {
        let mut catalog = catalog();
        catalog.expansion = Some(StorageExpansion {
            node: 2,
            primaries: BTreeSet::from([1, 2]),
            secondaries: BTreeSet::new(),
        });
        let live = &[1, 2, 3];
        let mut vol = LeaderVolatileMemory::new();
        let holder = NodeId(1);
        for tablet in [TabletId(1), TabletId(2)] {
            vol.primary_leases.insert(
                tablet,
                PrimaryLeaseEntry {
                    holder,
                    epoch: Epoch(1),
                    last_grant_mono: MonoInstant(1),
                    revoked_at_mono: None,
                },
            );
            vol.revoke_primary((tablet, holder, Epoch(1)), MonoInstant(2), true);
        }
        let mut first = Departure {
            revoked: vec![(ScopeGroupId::SHARED.0, 1, 1)],
            ..Departure::default()
        };
        let mut second = Departure {
            revoked: vec![(ScopeGroupId::SHARED.0, 2, 1)],
            ..Departure::default()
        };
        first.confirmation = vol.confirm_or_challenge(holder, &first);
        second.confirmation = vol.confirm_or_challenge(holder, &second);
        assert!(first.confirmation.is_some() && second.confirmation.is_some());
        assert!(vol.confirm_or_challenge(holder, &first).is_none());
        assert!(!catalog.handoffs_ready(&vol, MonoInstant(3)));
        assert!(plan(&catalog, live, &[], &vol, 3).is_empty());

        // The batch timeout only releases the already confirmed tablet.
        let after_timeout = plan(&catalog, live, &[], &vol, 100_000_002);
        assert_eq!(after_timeout.len(), 1);
        assert_eq!(after_timeout[0].tablet_id, 1);

        assert!(vol.confirm_or_challenge(holder, &second).is_none());
        assert!(catalog.handoffs_ready(&vol, MonoInstant(4)));
        assert_eq!(plan(&catalog, live, &[], &vol, 4).len(), 2);
    }

    #[test]
    fn online_expansion_requires_coverage_installed_epoch_and_explicit_revoke() {
        let mut catalog = catalog();
        let loads = BTreeMap::from([(1, 0), (2, 25), (3, 0), (4, 0)]);
        let placement = StorageExpansion::placement(&catalog, 4, &loads);
        assert_eq!(placement.primaries, BTreeSet::from([2]));
        assert!(matches!(
            catalog.start_expansion(0, placement.clone()),
            CpResponse::Rejected(_)
        ));
        assert!(matches!(
            catalog.start_expansion(catalog.catalog_version, placement.clone()),
            CpResponse::CatalogVersion(_)
        ));
        assert!(matches!(
            catalog.start_expansion(catalog.catalog_version, placement),
            CpResponse::Rejected(_)
        ));
        let live = &[1, 2, 3, 4];
        let mut vol = LeaderVolatileMemory::new();
        let changes = plan(&catalog, live, &[], &vol, 1);
        assert_eq!(changes.len(), 2);
        assert!(changes
            .iter()
            .all(|change| change.new_primary == 1 && change.new_secondary == Some(4)));
        assert_eq!(apply(&mut catalog, changes), vec![Some(2); 2]);
        let persisted = serde_json::to_vec(&catalog).unwrap();
        let mut restored: CpReplicatedCatalog = serde_json::from_slice(&persisted).unwrap();
        assert_eq!(catalog, restored);
        assert!(!restored.expansion_complete());
        assert!(restored.assignments_for(1).iter().all(|a| !a.handoff));
        assert!(plan(&restored, live, &[], &vol, 2).is_empty());
        for tablet in restored
            .tablets
            .values_mut()
            .filter(|tablet| tablet.secondary == Some(4))
        {
            assert!(tablet.backfill_started);
            assert!(tablet.retained_donors[&2].holds_history());
            tablet.secondary_caught_up = true;
            tablet.secondary_verified_seq = Some(tablet.committed_seq);
            tablet.retained_donors.clear();
        }
        assert!(matches!(
            restored.finish_expansion(4),
            CpResponse::Rejected(_)
        ));
        assert_eq!(
            restored
                .assignments_for(1)
                .iter()
                .filter(|a| a.handoff)
                .count(),
            1
        );
        assert!(plan(&restored, live, &[], &vol, 3).is_empty());
        vol.primary_leases.insert(
            TabletId(2),
            PrimaryLeaseEntry {
                holder: NodeId(1),
                epoch: Epoch(2),
                last_grant_mono: MonoInstant(1),
                revoked_at_mono: Some(MonoInstant(3)),
            },
        );
        assert!(plan_installed(&restored, live, &[], &vol, 4, &[(2, 4)]).is_empty());
        let changes = plan(&restored, live, &[], &vol, 4);
        assert_eq!(changes.len(), 1);
        assert_eq!(
            (changes[0].new_primary, changes[0].new_secondary),
            (4, Some(1))
        );
        assert_eq!(apply(&mut restored, changes), vec![Some(3)]);
        assert!(matches!(
            restored.finish_expansion(4),
            CpResponse::CatalogVersion(_)
        ));
    }

    #[test]
    fn elected_leader_keeps_the_interim_until_the_donor_volunteers_in_its_term() {
        let mut catalog = catalog();
        let mut vol = LeaderVolatileMemory::new();
        let changes = plan(&catalog, &[1, 2, 3], &[2], &vol, 1);
        assert_eq!(apply(&mut catalog, changes), vec![Some(2); 4]);

        let timing = LeaseTimingConfig::default();
        let elected = MonoInstant(10_000_000_000);
        let donor = NodeId(2);
        let last = MonoInstant(elected.0 - 500_000_000);
        let presence = election::Presence::default();
        vol.begin_leader_term(2, MonoInstant(1), &presence);
        presence.record(donor, last);
        vol.record_placement_presence(donor, Some(2), last);
        // The voter may observe two leadership terms without observing step-down.
        vol.begin_leader_term(3, elected, &presence);
        let gate =
            ControlPlaneEpochGate::after_last_contact(elected, 1_000_000_000, timing).unwrap();
        let now = gate.silence_ready_at();
        vol.epoch_gate = Some(gate);
        assert_eq!(vol.silence_remaining_ns(now), 0);
        assert!(now.0 - last.0 < timing.t_detect_ns);
        assert_eq!(vol.heartbeat_seen_mono[&donor], last);
        assert!(vol
            .live_nodes(&catalog, now, timing.t_detect_ns)
            .contains(&2));
        for node in [NodeId(1), NodeId(3)] {
            let reports: Vec<_> = catalog
                .tablets
                .values()
                .map(|t| ReplicaWatermark {
                    group: ScopeGroupId(t.scope_group),
                    tablet: TabletId(t.tablet_id),
                    committed: t.committed_seq,
                    epoch: Epoch(t.epoch),
                })
                .collect();
            vol.observe_heartbeat(node, now, &reports);
            vol.record_placement_presence(node, Some(3), now);
        }
        // Use the production detector and planner. The plan() fixture above
        // deliberately supplies its own live nodes and installed epochs.
        let repairs = |vol: &LeaderVolatileMemory| {
            let missing = vol.missing_nodes(&catalog, now, timing.t_detect_ns);
            assert!(missing.is_empty());
            let up = vol.up_nodes(&catalog, now, timing.t_detect_ns);
            let departing = vol.departing.iter().map(|id| id.0).collect();
            catalog
                .plan_reconfigurations(&up, &missing, &departing, vol, now, timing)
                .0
        };
        assert!(repairs(&vol).is_empty(), "pre-election presence");
        vol.record_placement_presence(donor, Some(3), elected);
        vol.record_placement_presence(donor, Some(2), now);
        assert!(
            repairs(&vol).is_empty(),
            "equal timestamp or delayed old term"
        );
        vol.observe_heartbeat(donor, now, &[]);
        assert!(repairs(&vol).is_empty(), "synthetic lease heartbeat");
        vol.record_placement_presence(donor, None, now);
        assert!(repairs(&vol).is_empty(), "still serving during shutdown");
        vol.departing.insert(donor);
        vol.record_placement_presence(donor, Some(3), now);
        vol.departing.remove(&donor);
        assert!(repairs(&vol).is_empty(), "return notice alone");
        vol.record_placement_presence(donor, Some(3), now);
        let returns = repairs(&vol);
        assert_eq!(returns.len(), 4);
        assert!(returns
            .iter()
            .all(|c| c.new_primary == 1 && c.new_secondary == Some(2)));
        vol.record_placement_presence(donor, None, now);
        assert!(repairs(&vol).is_empty(), "withdrawn presence");
        assert_eq!(apply(&mut catalog, returns), vec![Some(3); 4]);
    }

    #[test]
    fn election_grace_and_heartbeat_renewals_cannot_keep_a_spare_eligible() {
        let catalog = catalog();
        let detect = LeaseTimingConfig::default().t_detect_ns;
        let mut vol = LeaderVolatileMemory::new();
        let elected = MonoInstant(10);
        vol.begin_leader_term(4, elected, &election::Presence::default());
        let at_limit = MonoInstant(elected.0 + detect);
        let after = MonoInstant(at_limit.0 + 1);
        assert!(vol.up_nodes(&catalog, at_limit, detect).is_empty());
        assert!(vol.missing_nodes(&catalog, at_limit, detect).is_empty());
        assert_eq!(vol.missing_nodes(&catalog, after, detect).len(), 3);
        let spare = NodeId(3);
        vol.record_placement_presence(spare, Some(4), MonoInstant(elected.0 + 1));
        assert!(vol.up_nodes(&catalog, after, detect).is_empty());
        vol.observe_heartbeat(spare, after, &[]);
        assert!(vol.up_nodes(&catalog, after, detect).contains(&3));
        let expired = MonoInstant(after.0 + 1);
        assert!(!vol.up_nodes(&catalog, expired, detect).contains(&3));
        assert!(!vol.missing_nodes(&catalog, expired, detect).contains(&3));
        vol.reset_on_step_down();
        assert!(vol.placement_seen_mono.is_empty());
    }

    #[test]
    fn retry_hint_only_precedes_a_possible_move_and_never_advances_detection() {
        let catalog = catalog();
        let timing = LeaseTimingConfig::default();
        let detect = timing.t_detect_ns;
        let last = MonoInstant(1_000_000_000);
        let now = MonoInstant(last.0 + detect - 3_000_000_000);
        let presence = election::Presence::default();
        let hint = |vol: &LeaderVolatileMemory, now, silence| {
            let up = vol.up_nodes(&catalog, now, detect);
            vol.approaching_failover(&catalog, &up, now, timing, silence)
        };
        let before = MonoInstant(now.0 - 1);
        let elect = |presence: &election::Presence| {
            let mut vol = LeaderVolatileMemory::new();
            vol.begin_leader_term(2, MonoInstant(last.0 + 1), presence);
            for id in [1, 3] {
                vol.observe_heartbeat(NodeId(id), before, &[]);
                vol.record_placement_presence(NodeId(id), Some(2), before);
            }
            vol
        };
        assert!(
            !hint(&elect(&presence), MonoInstant(now.0 + 1), 0),
            "never heard from node 2"
        );
        presence.record(NodeId(2), last);
        let mut vol = elect(&presence);
        assert!(!hint(&vol, before, 0));
        assert!(!hint(&vol, now, 3_000_000_001));
        assert!(hint(&vol, now, 0), "failed secondary");
        assert!(vol.missing_nodes(&catalog, now, detect).is_empty());
        vol.departing.insert(NodeId(3));
        assert!(!hint(&vol, now, 0), "no spare");
        vol.departing.clear();
        vol.observe_heartbeat(NodeId(2), now, &[]);
        assert!(!hint(&vol, now, 0), "heartbeat recovered");

        let limit = MonoInstant(before.0 + detect);
        for id in [2, 3] {
            vol.observe_heartbeat(NodeId(id), limit, &[]);
            vol.record_placement_presence(NodeId(id), Some(2), limit);
        }
        assert!(hint(&vol, limit, 0), "failed primary");
        assert!(vol.missing_nodes(&catalog, limit, detect).is_empty());
        let lost = MonoInstant(limit.0 + 1);
        assert!(!hint(&vol, lost, 0));
        assert_eq!(
            vol.missing_nodes(&catalog, lost, detect),
            BTreeSet::from([1])
        );
    }

    #[test]
    fn absent_secondary_gets_an_interim_replica_and_stays_a_donor() {
        let mut catalog = catalog();
        let vol = LeaderVolatileMemory::new();
        let changes = plan(&catalog, &[1, 3], &[], &vol, 1);
        assert_eq!(changes.len(), 4);
        assert!(changes
            .iter()
            .all(|c| c.new_primary == 1 && c.new_secondary == Some(3)));
        assert_eq!(apply(&mut catalog, changes), vec![Some(2); 4]);
        let t = &catalog.tablets[&(0, 1)];
        assert_eq!((t.epoch, t.primary, t.secondary), (2, 1, Some(3)));
        assert!(!t.secondary_caught_up && !t.backfill_started);
        assert!(t.retained_donors[&2].holds_history());
        // The interim pair is stable while the donor stays away.
        assert!(plan(&catalog, &[1, 3], &[], &vol, 2).is_empty());
    }

    #[test]
    fn single_node_tablets_keep_their_only_replica_without_stuck_reports() {
        let mut catalog = CpReplicatedCatalog::default();
        for spec in crate::runtime::build_uniform_shared_specs(1, 4).unwrap() {
            catalog
                .insert_tablet_spec(&SerTabletSpec::from(&spec))
                .unwrap();
        }
        assert_eq!(
            catalog.storage_nodes.keys().copied().collect::<Vec<_>>(),
            [1]
        );
        let mut vol = LeaderVolatileMemory::new();
        for t in catalog.tablets.values() {
            assert_eq!((t.primary, t.secondary), (1, None));
            vol.installed
                .insert((TabletId(t.tablet_id), NodeId(1)), Epoch(t.epoch));
        }
        let (changes, stuck) = catalog.plan_reconfigurations(
            &BTreeSet::from([1]),
            &BTreeSet::new(),
            &BTreeSet::new(),
            &vol,
            MonoInstant(1),
            LeaseTimingConfig::default(),
        );
        assert!(changes.is_empty() && stuck.is_empty(), "{stuck:?}");
    }

    #[test]
    fn returning_donor_replaces_the_interim_replica_and_copies_at_once() {
        let mut catalog = catalog();
        let mut vol = LeaderVolatileMemory::new();
        // The primary committed five writes the catalog has not recorded yet.
        for tid in 1..=4 {
            vol.watermarks
                .insert((ScopeGroupId(0), TabletId(tid), NodeId(1)), 5);
        }
        let changes = plan(&catalog, &[1, 3], &[], &vol, 1);
        assert!(changes.iter().all(|c| c.backfill_cut_seq == 5));
        apply(&mut catalog, changes);
        // The primary has not reported coverage at the new cut yet: no return.
        assert!(plan(&catalog, &[1, 2, 3], &[], &vol, 2).is_empty());
        for t in catalog.tablets.values_mut() {
            t.primary_verified_seq = Some(t.committed_seq);
        }
        let changes = plan(&catalog, &[1, 2, 3], &[], &vol, 3);
        assert!(changes
            .iter()
            .all(|c| c.new_secondary == Some(2) && c.retain_old_donor.unwrap().node_id == 3));
        assert_eq!(apply(&mut catalog, changes), vec![Some(3); 4]);
        let t = &catalog.tablets[&(0, 1)];
        assert_eq!((t.epoch, t.secondary), (3, Some(2)));
        assert!(
            t.backfill_started,
            "a returning donor copies only what it missed"
        );
        let interim = t.retained_donors[&3];
        assert!(
            !interim.holds_history(),
            "the interim replica held only the tail"
        );
    }

    fn checked_plan(c: &CpReplicatedCatalog, proof: &reachability::Checked) -> Vec<CpFailover> {
        checked_plan_with_log(c, proof).0
    }

    fn checked_plan_with_log(
        c: &CpReplicatedCatalog,
        proof: &reachability::Checked,
    ) -> (Vec<CpFailover>, String) {
        let mut vol = LeaderVolatileMemory::new();
        for t in c.tablets.values() {
            for node in [Some(t.primary), t.secondary].into_iter().flatten() {
                vol.installed
                    .insert((TabletId(t.tablet_id), NodeId(node)), Epoch(t.epoch));
            }
        }
        let up = BTreeSet::from([1, 2, 3]);
        let mut checks = PlacementChecks::default();
        let changes = c
            .plan_reconfigurations_with_targets(
                &up,
                &BTreeSet::new(),
                &BTreeSet::new(),
                &up,
                &vol,
                MonoInstant(1),
                LeaseTimingConfig::default(),
                Some(proof),
                &mut checks,
            )
            .0;
        let log = checks.describe(c, &vol);
        (changes, log)
    }

    #[test]
    fn data_preflight_guards_return_and_post_decision_repair_never_reverts_epoch() {
        let mut c = catalog();
        let changes = plan(&c, &[1, 3], &[], &LeaderVolatileMemory::new(), 1);
        apply(&mut c, changes);
        let t = &c.tablets[&(0, 1)];
        assert_eq!((t.epoch, t.secondary), (2, Some(3)));
        assert!(t.retained_donors.contains_key(&2));
        assert!(checked_plan(&c, &Default::default()).is_empty());
        let old = reachability::Checked::test_path(&c, t, 2, false, false);
        let changes = checked_plan(&c, &old);
        assert_eq!(apply(&mut c, changes), vec![Some(3)]);
        let t = &c.tablets[&(0, 1)];
        assert_eq!(t.secondary, Some(2));
        assert!(checked_plan(&c, &old).is_empty());
        let broken = reachability::Checked::test_path(&c, t, 3, false, true);
        let changes = checked_plan(&c, &broken);
        assert_eq!(changes[0].new_secondary, Some(3));
        assert_eq!(apply(&mut c, changes), vec![Some(4)]);
        assert!(checked_plan(&c, &broken).is_empty());
    }

    #[test]
    fn data_preflight_shared_forward_defers_only_the_copy_missing_reverse_proof() {
        let mut c = catalog();
        c.expansion = Some(StorageExpansion {
            node: 3,
            primaries: BTreeSet::from([1]),
            secondaries: BTreeSet::from([2]),
        });

        // Both members share one forward probe and recheck. Only tablet 1
        // needs 3 -> 1. Exercise loss before and after the initial proof.
        for (first_missing, stage) in [(true, "first_unproven"), (false, "recheck_unproven")] {
            let (mut forward, mut reverse) = (0, 0);
            let proof = reachability::Checked::test_join_paths(&c, |back| {
                if back {
                    reverse += 1;
                    (!first_missing).then_some(reverse) // Connection changed on recheck.
                } else {
                    forward += 1;
                    Some(1)
                }
            });
            let (changes, log) = checked_plan_with_log(&c, &proof);
            assert_eq!(forward, 2);
            assert_eq!(reverse, if first_missing { 1 } else { 2 });
            assert_eq!(changes.len(), 1);
            assert_eq!(
                (changes[0].tablet_id, changes[0].new_secondary),
                (2, Some(3))
            );
            assert!(
                log.contains("tablet=1 epoch=1")
                    && log.contains("gate=Reverse")
                    && log.contains(stage),
                "{log}"
            );
        }

        let one = reachability::Checked::test_path(&c, &c.tablets[&(0, 2)], 3, false, false);
        let (changes, log) = checked_plan_with_log(&c, &one);
        assert_eq!(changes.len(), 1);
        assert!(
            log.contains("gate=Forward") && log.contains("not_included"),
            "{log}"
        );
        let both = reachability::Checked::test_join_paths(&c, |_| Some(1));
        let (changes, log) = checked_plan_with_log(&c, &both);
        assert_eq!(changes.len(), 2);
        assert!(log.is_empty());
    }

    #[test]
    fn online_handoff_renewal_reports_only_the_unproven_path_in_a_mixed_batch() {
        let mut c = CpReplicatedCatalog::default();
        let mut vol = LeaderVolatileMemory::new();
        let placement = StorageExpansion {
            node: 4,
            primaries: BTreeSet::from([1, 2, 3, 4]),
            secondaries: BTreeSet::from([12, 14, 15, 16]),
        };
        // Tablet 2 has already moved. Tablets 1 and 4 share a path, while
        // tablet 3 needs its own forward and reverse proofs for the same target.
        for spec in crate::runtime::build_uniform_shared_specs(3, 16).unwrap() {
            let mut spec = SerTabletSpec::from(&spec);
            if spec.tablet_id == 2 {
                spec.primary = 4;
                spec.secondary = Some(2);
                spec.epoch = 3;
            } else if placement.includes(spec.tablet_id) {
                spec.secondary = Some(4);
                spec.epoch = 2;
            }
            c.insert_tablet_spec(&spec).unwrap();
        }
        for t in c.tablets.values().filter(|t| placement.needs_handoff(t)) {
            let tid = TabletId(t.tablet_id);
            let lease = (tid, NodeId(t.primary), Epoch(t.epoch));
            vol.revoke_primary(lease, MonoInstant(1), false);
            vol.installed.insert((tid, NodeId(4)), Epoch(t.epoch));
        }
        c.expansion = Some(placement);
        let up = BTreeSet::from([1, 2, 3, 4]);
        // Ordered sources are 1, 2, 3 towards 4 and destinations 1, 3
        // from 4. If 3 -> 4 fails first, only 4 -> 1 needs a recheck.
        for (reverse, miss, reverse_probes, gate) in [
            (false, 3, 3, r#"Forward("first_unproven")"#),
            (true, 2, 3, r#"Reverse("first_unproven")"#),
            (true, 4, 4, r#"Reverse("recheck_unproven")"#),
        ] {
            let mut count = 0;
            let mut reverse_count = 0;
            let proof = reachability::Checked::test_join_paths(&c, |back| {
                reverse_count += usize::from(back);
                if back == reverse {
                    count += 1;
                    if count == miss {
                        return None;
                    }
                }
                Some(1)
            });
            assert_eq!(reverse_count, reverse_probes);
            let mut checks = PlacementChecks::default();
            let (changes, stuck) = c.plan_reconfigurations_with_targets(
                &up,
                &BTreeSet::new(),
                &BTreeSet::new(),
                &up,
                &vol,
                MonoInstant(2),
                LeaseTimingConfig::default(),
                Some(&proof),
                &mut checks,
            );
            assert!(stuck.is_empty(), "{stuck:?}");
            let roles: Vec<_> = changes
                .iter()
                .map(|x| (x.tablet_id, x.new_primary, x.new_secondary))
                .collect();
            assert_eq!(roles, [(1, 4, Some(1)), (3, 3, Some(4)), (4, 4, Some(1))]);
            let log = checks.describe(&c, &vol);
            assert_eq!(log.matches("tablet=").count(), 1, "{log}");
            assert!(
                log.contains("tablet=3 epoch=2 primary=3 target_installed=Some(2)"),
                "{log}"
            );
            assert!(log.contains(&format!("gate={gate}")), "{log}");
            assert_eq!(apply(&mut c.clone(), changes), vec![Some(3); 3]);
        }
    }

    #[test]
    fn data_preflight_requires_both_directions_before_planned_primary_copy() {
        let mut c = catalog();
        c.expansion = Some(StorageExpansion {
            node: 3,
            primaries: BTreeSet::from([1]),
            secondaries: BTreeSet::new(),
        });
        let t = &c.tablets[&(0, 1)];
        let one = reachability::Checked::test_path(&c, t, 3, false, false);
        assert!(checked_plan(&c, &one).is_empty());
        let both = reachability::Checked::test_path(&c, t, 3, true, false);
        assert_eq!(checked_plan(&c, &both).len(), 1);
        c.catalog_version += 1;
        assert!(checked_plan(&c, &both).is_empty());
    }

    fn applied(term: u64, node_id: u64, index: u64) -> CpLogId {
        CpLogId::new(
            openraft::impls::leader_id_adv::LeaderId { term, node_id },
            index,
        )
    }

    #[test]
    fn timed_out_transfer_fences_a_recovered_primary_until_late_apply() {
        let mut catalog = catalog();
        let timing = LeaseTimingConfig::default();
        let mut vol = LeaderVolatileMemory::new();
        vol.begin_leader_term(4, MonoInstant(1), &election::Presence::default());
        let at = MonoInstant(2 + timing.t_detect_ns);
        let primary = NodeId(1);
        for node in [NodeId(2), NodeId(3)] {
            vol.observe_heartbeat(node, at, &[]);
        }
        let missing = vol.missing_nodes(&catalog, at, timing.t_detect_ns);
        assert_eq!(missing, BTreeSet::from([1]));
        vol.refresh_draining(&catalog, &missing);
        let changes = plan(&catalog, &[2, 3], &[], &vol, at.0);
        assert_eq!(changes.len(), 4);
        let attempt = vol.reserve_reconfigurations(4, &catalog, &changes).unwrap();
        vol.record_transfer_result(
            &attempt,
            &Err(ControlPlaneError::QuorumUnavailable("timeout".into())),
        );

        // The planner recomputes missing from scratch. Even current-term
        // quorum contact at the earlier committed prefix cannot release us.
        let back = MonoInstant(at.0 + 1);
        vol.observe_heartbeat(primary, back, &[]);
        let missing = vol.missing_nodes(&catalog, back, timing.t_detect_ns);
        assert!(missing.is_empty());
        vol.refresh_draining(&catalog, &missing);
        assert!(vol.draining.is_empty());
        assert!(vol.applied_as_leader(NodeId(3), Some(applied(4, 3, 10))));
        assert_eq!(vol.uncertain_transfers(&catalog).len(), 1);
        for id in 1..=4 {
            assert!(!vol.renew_primary_lease(TabletId(id), primary, Epoch(1), back));
        }
        assert!(vol.reserve_reconfigurations(4, &catalog, &changes).is_err());
        assert_eq!(apply(&mut catalog, changes), vec![Some(2); 4]);
        assert!(vol.uncertain_transfers(&catalog).is_empty());
        assert!(vol.transfers.is_empty());
        assert_eq!(catalog.tablets[&(0, 1)].primary, 2);
        assert!(vol.renew_primary_lease(TabletId(1), NodeId(2), Epoch(2), back));
        vol.seed_primary(4, catalog.tablets.get(&(0, 1)), NodeId(2), Epoch(2), at);
        assert_eq!(vol.primary_leases[&TabletId(1)].last_grant_mono, back);
    }

    #[test]
    fn only_a_subsequent_same_leader_barrier_releases_the_exact_attempt() {
        let catalog = catalog();
        let mut vol = LeaderVolatileMemory::new();
        vol.begin_leader_term(4, MonoInstant(1), &election::Presence::default());
        let changes = plan(&catalog, &[2, 3], &[], &vol, 2);
        let first = vol
            .reserve_reconfigurations(4, &catalog, &changes[..1])
            .unwrap();
        let other = vol
            .reserve_reconfigurations(4, &catalog, &changes[1..])
            .unwrap();
        let timeout = Err(ControlPlaneError::QuorumUnavailable("timeout".into()));
        vol.record_transfer_result(&first, &timeout);
        let snapshot = vol.uncertain_transfers(&catalog);
        assert_eq!(snapshot.len(), 1);
        // The second send was still running when the barrier was queued.
        vol.record_transfer_result(&other, &timeout);
        let leader = NodeId(3);
        let blocked = |vol: &mut LeaderVolatileMemory, index: usize| {
            !vol.renew_primary_lease(
                TabletId(changes[index].tablet_id),
                NodeId(1),
                Epoch(1),
                MonoInstant(5),
            )
        };
        for log in [applied(3, 3, 11), applied(4, 2, 12), applied(5, 3, 13)] {
            vol.finish_transfer_barrier(4, leader, log, &snapshot);
            assert!(blocked(&mut vol, 0));
        }
        vol.finish_transfer_barrier(4, leader, applied(4, 3, 14), &snapshot);
        assert!(blocked(&mut vol, 1));
        assert_eq!(vol.transfers.len(), changes.len() - 1);
        let retry = vol
            .reserve_reconfigurations(4, &catalog, &changes[..1])
            .unwrap();
        vol.finish_transfer_barrier(4, leader, applied(4, 3, 15), &snapshot);
        vol.record_transfer_result(&first, &Ok(CpResponse::Rejected("late reply".into())));
        assert!(blocked(&mut vol, 0));
        vol.record_transfer_result(&retry, &Ok(CpResponse::Rejected("rejected".into())));
        assert!(!blocked(&mut vol, 0));
        assert!(blocked(&mut vol, 1));
    }

    #[test]
    fn a_new_vote_alone_cannot_discard_the_previous_leaders_pending_transfer() {
        let catalog = catalog();
        let mut vol = LeaderVolatileMemory::new();
        let presence = election::Presence::default();
        vol.begin_leader_term(4, MonoInstant(1), &presence);
        let changes = plan(&catalog, &[2, 3], &[], &vol, 2);
        let old = vol.reserve_reconfigurations(4, &catalog, &changes).unwrap();
        vol.reset_on_step_down();
        vol.begin_leader_term(6, MonoInstant(3), &presence);
        assert!(!vol.applied_as_leader(NodeId(3), Some(applied(4, 3, 10))));
        assert!(!vol.applied_as_leader(NodeId(3), Some(applied(6, 2, 11))));
        assert!(!vol.renew_primary_lease(TabletId(1), NodeId(1), Epoch(1), MonoInstant(4)));
        assert!(vol.reserve_reconfigurations(4, &catalog, &changes).is_err());
        assert!(vol.applied_as_leader(NodeId(3), Some(applied(6, 3, 12))));
        let current = vol.reserve_reconfigurations(6, &catalog, &changes).unwrap();
        vol.record_transfer_result(
            &old,
            &Err(ControlPlaneError::NotLeader { leader_hint: None }),
        );
        assert!(!vol.renew_primary_lease(TabletId(1), NodeId(1), Epoch(1), MonoInstant(5)));
        vol.record_transfer_result(
            &current,
            &Err(ControlPlaneError::NotLeader { leader_hint: None }),
        );
        assert!(vol.renew_primary_lease(TabletId(1), NodeId(1), Epoch(1), MonoInstant(6)));
    }

    #[test]
    fn revoke_confirmation_requires_this_leader_owner_epoch_and_current_challenge() {
        let catalog = catalog();
        let mut vol = LeaderVolatileMemory::new();
        let leader = NodeId(3);
        let owner = NodeId(1);
        let tablet = TabletId(1);
        let epoch = Epoch(1);
        let key = (tablet, owner, epoch);
        vol.begin_leader_term(4, MonoInstant(1), &election::Presence::default());
        assert!(vol.renew_primary_lease(tablet, owner, epoch, MonoInstant(10)));
        let mut notice = Departure {
            revoked: vec![(0, 1, 1)],
            ..Departure::default()
        };
        vol.record_departure(&catalog, owner, &notice, MonoInstant(11), leader);
        let original = vol.confirm_or_challenge(owner, &notice).unwrap();
        assert!(vol.wait_for_expiry.contains(&key));
        assert!(!vol.renew_primary_lease(tablet, owner, epoch, MonoInstant(12)));
        notice.confirmation = Some(original);
        assert!(vol.confirm_or_challenge(NodeId(2), &notice).is_none());
        notice.revoked[0].2 = 2;
        assert!(vol.confirm_or_challenge(owner, &notice).is_none());
        assert!(vol.wait_for_expiry.contains(&key));
        notice.revoked[0].2 = 1;
        vol.reset_on_step_down();
        vol.begin_leader_term(6, MonoInstant(15), &election::Presence::default());
        let replacement = vol.confirm_or_challenge(owner, &notice).unwrap();
        assert!(vol.wait_for_expiry.contains(&key));
        notice.confirmation = Some(replacement);
        assert!(vol.confirm_or_challenge(owner, &notice).is_none());
        assert!(!vol.wait_for_expiry.contains(&key));
        assert!(!vol.renew_primary_lease(tablet, owner, epoch, MonoInstant(16)));
        assert!(vol.revoke_challenges.is_empty());
    }

    #[test]
    fn remote_revoke_cannot_shortcut_a_grant_even_after_an_opening_departure() {
        let mut catalog = catalog();
        let mut vol = LeaderVolatileMemory::new();
        let leader = NodeId(3);
        let owner = NodeId(1);
        let tablet = TabletId(1);
        let epoch = Epoch(1);
        let grant = MonoInstant(10);
        vol.begin_leader_term(4, MonoInstant(1), &election::Presence::default());
        assert!(vol.renew_primary_lease(tablet, owner, epoch, grant));
        let opening = Departure {
            leaving: true,
            confirmation: None,
            revoked: vec![],
        };
        let ack = Departure {
            leaving: true,
            confirmation: None,
            revoked: vec![(0, 1, 1)],
        };
        let returned = Departure::default();
        // A pair of delayed shutdown messages can arrive in order, after
        // the new process has received a lease at the very same epoch.
        for (i, message) in [&opening, &ack, &ack, &returned].into_iter().enumerate() {
            vol.record_departure(&catalog, owner, message, MonoInstant(11 + i as u64), leader);
        }
        assert!(!vol.departing.contains(&owner));
        assert!(!vol.renew_primary_lease(tablet, owner, epoch, MonoInstant(20)));
        let end = grant.0 + LeaseTimingConfig::default().planned_switch_lease_wait_ns();
        assert!(plan(&catalog, &[1, 2, 3], &[], &vol, end - 1).is_empty());
        assert!(plan(&catalog, &[1, 3], &[], &vol, end - 1)
            .iter()
            .all(|c| c.tablet_id != tablet.0));
        let changes = plan(&catalog, &[1, 2, 3], &[], &vol, end);
        assert_eq!(changes.len(), 1);
        assert_eq!(changes[0].new_primary, 2);
        assert_eq!(apply(&mut catalog, changes), vec![Some(2)]);
        assert!(vol.renew_primary_lease(tablet, NodeId(2), Epoch(2), MonoInstant(end)));
        for stale in [
            ack,
            Departure {
                leaving: true,
                confirmation: None,
                revoked: vec![(0, 1, 2)],
            },
            Departure {
                leaving: true,
                confirmation: None,
                revoked: vec![(1, 2, 1), (0, 2, 3)],
            },
        ] {
            assert!(!vol.record_departure(&catalog, owner, &stale, MonoInstant(end + 1), leader));
        }
        assert!(!vol.departing.contains(&owner));
        assert!(vol.renew_primary_lease(tablet, NodeId(2), Epoch(2), MonoInstant(end + 2)));
        assert!(vol.renew_primary_lease(TabletId(2), owner, epoch, MonoInstant(end + 2)));
    }

    #[test]
    fn early_local_revocation_survives_a_barrier_late_seeding_and_re_election() {
        let catalog = catalog();
        let mut vol = LeaderVolatileMemory::new();
        let owner = NodeId(1);
        let tablet = TabletId(1);
        let epoch = Epoch(1);
        let presence = election::Presence::default();
        vol.begin_leader_term(4, MonoInstant(1), &presence);
        assert!(vol.renew_primary_lease(tablet, owner, epoch, MonoInstant(10)));
        let ack = Departure {
            leaving: false,
            confirmation: None,
            revoked: vec![(0, 1, 1)],
        };
        vol.record_departure(&catalog, owner, &ack, MonoInstant(11), owner);
        let changes = plan(&catalog, &[1, 2, 3], &[], &vol, 12);
        assert_eq!(changes.len(), 1);
        assert_eq!(changes[0].new_primary, 2);
        let attempt = vol.reserve_reconfigurations(4, &catalog, &changes).unwrap();
        vol.record_transfer_result(
            &attempt,
            &Err(ControlPlaneError::Internal("cancelled".into())),
        );
        let snapshot = vol.uncertain_transfers(&catalog);
        vol.finish_transfer_barrier(4, owner, applied(4, 1, 20), &snapshot);
        assert!(vol.transfers.is_empty());
        vol.seed_primary(
            4,
            catalog.tablets.get(&(0, 1)),
            owner,
            epoch,
            MonoInstant(14),
        );
        assert!(!vol.renew_primary_lease(tablet, owner, epoch, MonoInstant(15)));
        vol.reset_on_step_down();
        vol.begin_leader_term(6, MonoInstant(16), &presence);
        assert!(vol.applied_as_leader(owner, Some(applied(6, 1, 21))));
        vol.record_departure(
            &catalog,
            owner,
            &Departure::default(),
            MonoInstant(17),
            owner,
        );
        assert!(!vol.renew_primary_lease(tablet, owner, epoch, MonoInstant(18)));
        assert!(vol.wait_for_expiry.contains(&(tablet, owner, epoch)));
        assert!(vol.renew_primary_lease(tablet, owner, Epoch(2), MonoInstant(19)));
        assert!(vol.wait_for_expiry.is_empty());
        vol.seed_primary(
            4,
            catalog.tablets.get(&(0, 1)),
            owner,
            epoch,
            MonoInstant(20),
        );
        assert_eq!(vol.primary_leases[&tablet].epoch, Epoch(2));
    }

    #[test]
    fn crashed_primary_is_replaced_after_its_lease_and_departing_one_after_revocation() {
        let mut catalog = catalog();
        let mut vol = LeaderVolatileMemory::new();
        let granted = MonoInstant(1_000_000_000);
        for tid in 1..=4 {
            assert!(vol.renew_primary_lease(TabletId(tid), NodeId(1), Epoch(1), granted));
        }
        let wait = LeaseTimingConfig::default().planned_switch_lease_wait_ns();
        assert!(plan(&catalog, &[2, 3], &[], &vol, granted.0 + wait - 1).is_empty());
        let changes = plan(&catalog, &[2, 3], &[], &vol, granted.0 + wait);
        assert!(changes
            .iter()
            .all(|c| c.new_primary == 2 && c.new_secondary == Some(3)));

        // A departing primary needs the revocation acknowledgement, not the lease wait.
        assert!(plan(&catalog, &[1, 2, 3], &[1], &vol, granted.0 + 1).is_empty());
        for le in vol.primary_leases.values_mut() {
            le.revoked_at_mono = Some(granted);
        }
        let changes = plan(&catalog, &[1, 2, 3], &[1], &vol, granted.0 + 1);
        assert!(changes.iter().all(|c| c.new_primary == 2
            && c.new_secondary == Some(3)
            && c.retain_old_donor.unwrap().node_id == 1));
        apply(&mut catalog, changes);
        // Interim secondaries cannot take over from a departing primary.
        assert!(plan(&catalog, &[1, 2, 3], &[2], &vol, granted.0 + 2)
            .iter()
            .all(|c| c.new_primary != 3));
    }

    fn revoke_all(vol: &mut LeaderVolatileMemory, holder: u64, epoch: u64) {
        for tid in 1..=4 {
            vol.primary_leases.insert(
                TabletId(tid),
                PrimaryLeaseEntry {
                    holder: NodeId(holder),
                    epoch: Epoch(epoch),
                    last_grant_mono: MonoInstant(1),
                    revoked_at_mono: Some(MonoInstant(2)),
                },
            );
        }
    }

    #[test]
    fn revoked_primary_that_stays_up_hands_off_and_serves_as_the_secondary() {
        let mut catalog = catalog();
        let mut vol = LeaderVolatileMemory::new();
        revoke_all(&mut vol, 1, 1);
        let changes = plan(&catalog, &[1, 2, 3], &[], &vol, 3);
        assert_eq!(changes.len(), 4);
        assert!(changes.iter().all(|c| c.new_primary == 2
            && c.new_secondary == Some(1)
            && c.retain_old_donor.is_none()));
        apply(&mut catalog, changes);
        let t = &catalog.tablets[&(0, 1)];
        assert_eq!((t.epoch, t.primary, t.secondary), (2, 2, Some(1)));
        assert!(
            t.backfill_started,
            "the former primary copies only what it missed"
        );
        assert!(t.retained_donors.is_empty());
    }

    #[test]
    fn revoked_primary_without_a_live_secondary_moves_to_a_new_epoch_with_a_replacement() {
        let catalog = catalog();
        let mut vol = LeaderVolatileMemory::new();
        revoke_all(&mut vol, 1, 1);
        let changes = plan(&catalog, &[1, 3], &[], &vol, 3);
        assert_eq!(changes.len(), 4);
        assert!(changes.iter().all(|c| c.new_primary == 1
            && c.new_secondary == Some(3)
            && c.retain_old_donor.unwrap().node_id == 2));
    }

    #[test]
    fn only_a_secondary_that_installed_the_epoch_takes_over() {
        let catalog = catalog();
        let vol = LeaderVolatileMemory::new();
        let lease_over = LeaseTimingConfig::default().planned_switch_lease_wait_ns() + 1;
        let not_installed: Vec<(u64, u64)> = (1..=4).map(|t| (t, 2)).collect();
        assert!(
            plan_installed(&catalog, &[2, 3], &[], &vol, lease_over, &not_installed).is_empty()
        );
        assert_eq!(plan(&catalog, &[2, 3], &[], &vol, lease_over).len(), 4);
    }

    #[test]
    fn incomplete_secondary_takes_over_alone_and_pairs_with_the_donor_once_complete() {
        let mut catalog = catalog();
        let vol = LeaderVolatileMemory::new();
        // Node 2 leaves: node 3 holds an interim replica, node 2 keeps its history.
        let changes = plan(&catalog, &[1, 3], &[], &vol, 1);
        apply(&mut catalog, changes);
        // Then the primary fails while node 2 is back but not yet the secondary again.
        let lease_over = LeaseTimingConfig::default().planned_switch_lease_wait_ns() + 1;
        let changes = plan(&catalog, &[2, 3], &[], &vol, lease_over);
        assert_eq!(changes.len(), 4);
        assert!(changes.iter().all(|c| c.new_primary == 3
            && c.new_secondary.is_none()
            && c.retain_old_donor.unwrap().node_id == 1));
        assert_eq!(apply(&mut catalog, changes), vec![Some(3); 4]);
        let t = &catalog.tablets[&(0, 1)];
        assert_eq!((t.primary, t.secondary), (3, None));
        assert!(t.retained_donors[&1].holds_history() && t.retained_donors[&2].holds_history());
        let primary = catalog.assignments_for(3);
        let a = primary.iter().find(|a| a.tablet == TabletId(1)).unwrap();
        assert!(a.backfill && !a.verified);
        assert!(a.sources.contains(&NodeId(2)));
        // Not until the new primary holds the whole history does it take a donor as secondary.
        assert!(plan(&catalog, &[2, 3], &[], &vol, lease_over + 1).is_empty());
        for t in catalog.tablets.values_mut() {
            t.primary_caught_up = true;
            t.primary_verified_seq = Some(t.committed_seq);
        }
        let changes = plan(&catalog, &[2, 3], &[], &vol, lease_over + 2);
        assert!(changes
            .iter()
            .all(|c| c.new_primary == 3 && c.new_secondary == Some(2)));
        apply(&mut catalog, changes);
        let t = &catalog.tablets[&(0, 1)];
        assert!(t.backfill_started, "the donor copies only what it lacks");
    }

    #[test]
    fn a_returned_secondary_is_not_replaced_while_it_catches_up() {
        let mut catalog = catalog();
        let vol = LeaderVolatileMemory::new();
        // Node 2 leaves before any write, so the interim replica on node 3 holds the whole
        // (empty) history and is a full donor itself once node 2 takes its place back.
        let changes = plan(&catalog, &[1, 3], &[], &vol, 1);
        apply(&mut catalog, changes);
        let changes = plan(&catalog, &[1, 2, 3], &[], &vol, 2);
        assert_eq!(changes.len(), 4);
        assert!(changes.iter().all(|c| c.new_secondary == Some(2)));
        apply(&mut catalog, changes);
        let t = &catalog.tablets[&(0, 1)];
        assert!(t.retained_donors[&3].holds_history() && t.backfill_started);
        // Node 2 has not reported its coverage yet; node 3 must not take its place again.
        assert!(plan(&catalog, &[1, 2, 3], &[], &vol, 3).is_empty());
    }

    #[test]
    fn tablets_can_move_off_a_node_only_to_nodes_that_stay_up() {
        let catalog = catalog();
        let up = |nodes: &[u64]| nodes.iter().copied().collect::<BTreeSet<u64>>();
        // Node 1 is primary and node 2 secondary of every tablet.
        assert!(catalog.can_move_off(1, &up(&[2])));
        assert!(catalog.can_move_off(2, &up(&[1, 3])));
        assert!(
            !catalog.can_move_off(2, &up(&[1])),
            "no spare outside the pair"
        );
        assert!(
            !catalog.can_move_off(1, &up(&[3])),
            "the secondary is leaving too"
        );
        assert!(
            !catalog.can_move_off(3, &up(&[1, 2])),
            "node 3 holds nothing"
        );
    }

    #[test]
    fn assignments_name_roles_sources_and_when_to_copy() {
        let mut catalog = catalog();
        let vol = LeaderVolatileMemory::new();
        let changes = plan(&catalog, &[1, 3], &[], &vol, 1);
        apply(&mut catalog, changes);
        let interim = catalog.assignments_for(3);
        let a = interim.iter().find(|a| a.tablet == TabletId(1)).unwrap();
        assert_eq!(a.assignment, Assignment::Secondary);
        assert!(!a.backfill && !a.verified && !a.pair_covered);
        assert_eq!(a.sources.first(), Some(&NodeId(1)));
        let donor = catalog.assignments_for(2);
        assert!(donor.iter().all(|a| a.assignment == Assignment::Donor));
        let primary = catalog.assignments_for(1);
        assert!(primary
            .iter()
            .all(|a| a.assignment == Assignment::Primary && a.backfill));

        // After the dead-node delay the leader lets the interim replica copy history.
        let resp = catalog.apply_request(CpRequest::StartBackfill {
            scope_group: 0,
            tablet_id: 1,
            epoch: 2,
        });
        assert!(matches!(resp, CpResponse::CatalogVersion(_)), "{resp:?}");
        let a = catalog
            .assignments_for(3)
            .into_iter()
            .find(|a| a.tablet == TabletId(1))
            .unwrap();
        assert!(a.backfill);
        // A stale epoch is refused.
        let resp = catalog.apply_request(CpRequest::StartBackfill {
            scope_group: 0,
            tablet_id: 1,
            epoch: 1,
        });
        assert!(matches!(resp, CpResponse::Rejected(_)), "{resp:?}");
    }

    #[test]
    fn repair_planner_skips_unstarted_copy_and_reepochs_revoked_handoff_for_draining_target() {
        let mut catalog = CpReplicatedCatalog::default();
        for (tid, pri, sec) in [(1, 1, 2), (2, 1, 4), (3, 2, 3), (4, 3, 2)] {
            catalog
                .insert_tablet_spec(&SerTabletSpec {
                    scope_group: 0,
                    tablet_id: tid,
                    slot_start: ((tid - 1) * 1024) as u16,
                    slot_end_inclusive: (tid * 1024 - 1) as u16,
                    epoch: 1,
                    primary: pri,
                    secondary: Some(sec),
                })
                .unwrap();
        }
        for id in 1..=4 {
            catalog.storage_nodes.insert(id, true);
        }
        // Committed rebalance plan targeting node 4: tablet 1 still needs copy, tablet 2 needs handoff.
        catalog.expansion = Some(StorageExpansion {
            node: 4,
            primaries: BTreeSet::from([1, 2]),
            secondaries: BTreeSet::new(),
        });
        // Target node 4 deteriorates (marked draining) after the plan was committed.
        catalog.draining_nodes.insert(4);

        let now = MonoInstant(10_000_000_000);
        let timing = LeaseTimingConfig::default();
        let mut vol = LeaderVolatileMemory::new();
        for t in catalog.tablets.values() {
            vol.installed
                .insert((TabletId(t.tablet_id), NodeId(t.primary)), Epoch(t.epoch));
            if let Some(sec) = t.secondary {
                vol.installed
                    .insert((TabletId(t.tablet_id), NodeId(sec)), Epoch(t.epoch));
            }
        }
        // Primary 1 already revoked its lease for tablet 2's planned handoff onto node 4.
        vol.primary_leases.insert(
            TabletId(2),
            PrimaryLeaseEntry {
                holder: NodeId(1),
                epoch: Epoch(1),
                last_grant_mono: now,
                revoked_at_mono: Some(now),
            },
        );
        let up4: BTreeSet<u64> = [1, 2, 3, 4].into_iter().collect();
        let empty = BTreeSet::new();
        let (changes, stuck) =
            catalog.plan_reconfigurations(&up4, &empty, &empty, &vol, now, timing);
        assert!(stuck.is_empty(), "{stuck:?}");

        // Tablet 1 must NOT start a new copy onto ineligible target node 4.
        assert!(
            !changes.iter().any(|c| c.tablet_id == 1),
            "unstarted planned copy onto ineligible target 4 must be paused: {changes:?}"
        );
        // Tablet 2 had a revoked lease: must re-epoch primary 1 instead of promoting node 4 or stalling.
        let t2 = changes
            .iter()
            .find(|c| c.tablet_id == 2)
            .expect("revoked planned handoff must re-epoch original primary 1 instead of stalling");
        assert_eq!(t2.new_primary, 1);
        assert_eq!(t2.new_secondary, Some(4));
        assert_eq!(t2.new_epoch, 2);
    }

    #[test]
    fn repair_planner_excludes_high_critical_targets_from_spares_returns_and_copies_while_keeping_failover(
    ) {
        // 4-node cluster: tablet 1 on (1, 2), tablet 2 on (2, 3), tablet 3 on (1, 3), tablet 4 on (3, 1).
        let mut catalog = CpReplicatedCatalog::default();
        for (tid, pri, sec) in [(1, 1, 2), (2, 2, 3), (3, 1, 3), (4, 3, 1)] {
            catalog
                .insert_tablet_spec(&SerTabletSpec {
                    scope_group: 0,
                    tablet_id: tid,
                    slot_start: ((tid - 1) * 1024) as u16,
                    slot_end_inclusive: (tid * 1024 - 1) as u16,
                    epoch: 1,
                    primary: pri,
                    secondary: Some(sec),
                })
                .unwrap();
        }
        for id in 1..=4 {
            catalog.storage_nodes.insert(id, true);
        }
        let now = MonoInstant(10_000_000_000);
        let timing = LeaseTimingConfig::default();
        let mut vol = LeaderVolatileMemory::new();
        for t in catalog.tablets.values() {
            vol.installed
                .insert((TabletId(t.tablet_id), NodeId(t.primary)), Epoch(t.epoch));
            if let Some(sec) = t.secondary {
                vol.installed
                    .insert((TabletId(t.tablet_id), NodeId(sec)), Epoch(t.epoch));
            }
        }

        // 1) Secondary 2 is missing for tablet 1 (primary=1, sec=2), and spare node 4 is high-disk
        //    (excluded from eligible_new_targets); spare node 3 is healthy -> picks 3, never 4.
        let up_no2: BTreeSet<u64> = [1, 3, 4].into_iter().collect();
        let missing2 = BTreeSet::from([2u64]);
        let eligible_no4: BTreeSet<u64> = [1, 3].into_iter().collect();
        let (changes, stuck) = catalog.plan_reconfigurations_with_targets(
            &up_no2,
            &missing2,
            &BTreeSet::new(),
            &eligible_no4,
            &vol,
            now,
            timing,
            None,
            &mut PlacementChecks::default(),
        );
        assert!(stuck.is_empty(), "{stuck:?}");
        let t1_failover = changes
            .iter()
            .find(|c| c.tablet_id == 1)
            .expect("tablet 1 replaces missing secondary 2");
        assert_eq!(t1_failover.new_primary, 1);
        assert_eq!(
            t1_failover.new_secondary,
            Some(3),
            "must choose healthy spare 3, never high-disk node 4"
        );
        // Existing complete secondary 3 still promotes when primary 2 fails (fault recovery preserved)
        // even if 3 is later excluded from *new* placements.
        let eligible_only1: BTreeSet<u64> = [1].into_iter().collect();
        let (changes_t2, _) = catalog.plan_reconfigurations_with_targets(
            &up_no2,
            &missing2,
            &BTreeSet::new(),
            &eligible_only1,
            &vol,
            now,
            timing,
            None,
            &mut PlacementChecks::default(),
        );
        let t2_failover = changes_t2
            .iter()
            .find(|c| c.tablet_id == 2)
            .expect("missing primary 2 must still promote existing full secondary 3");
        assert_eq!(t2_failover.new_primary, 3);
        assert_eq!(t2_failover.new_secondary, Some(1));

        // 2) Apply tablet 1 failover to interim secondary 3 (node 2 becomes retained donor), then
        //    bring node 2 back with high disk (excluded from eligible_new_targets): donor 2 must
        //    NOT be reinstated over healthy interim secondary 3.
        let mut returning_catalog = catalog.clone();
        assert!(matches!(
            returning_catalog.apply_request(CpRequest::ReconfigureTablets(vec![*t1_failover])),
            CpResponse::Reconfigured { .. }
        ));
        vol.installed.insert((TabletId(1), NodeId(1)), Epoch(2));
        vol.installed.insert((TabletId(1), NodeId(3)), Epoch(2));
        let up_all: BTreeSet<u64> = [1, 2, 3, 4].into_iter().collect();
        let eligible_no2: BTreeSet<u64> = [1, 3, 4].into_iter().collect();
        let (ret_changes, _) = returning_catalog.plan_reconfigurations_with_targets(
            &up_all,
            &BTreeSet::new(),
            &BTreeSet::new(),
            &eligible_no2,
            &vol,
            now,
            timing,
            None,
            &mut PlacementChecks::default(),
        );
        assert!(
            !ret_changes.iter().any(|c| c.tablet_id == 1),
            "high-disk returning donor 2 must not replace healthy interim replica 3: {ret_changes:?}"
        );
        // Once node 2 is healthy again (in eligible_new_targets), donor 2 returns normally.
        let (ret_changes_ok, _) = returning_catalog.plan_reconfigurations_with_targets(
            &up_all,
            &BTreeSet::new(),
            &BTreeSet::new(),
            &up_all,
            &vol,
            now,
            timing,
            None,
            &mut PlacementChecks::default(),
        );
        let t1_return = ret_changes_ok
            .iter()
            .find(|c| c.tablet_id == 1)
            .expect("healthy returning donor 2 should be reinstated");
        assert_eq!(t1_return.new_secondary, Some(2));
    }

    #[test]
    fn compute_health_updates_strictly_excludes_tombstoned_nodes() {
        let mut catalog = catalog();
        catalog.storage_nodes.insert(4, true);
        catalog.removed_nodes.insert(4);
        let up = BTreeSet::from([1u64, 2]);
        let missing = BTreeSet::from([3u64, 4]);
        let updates = compute_health_updates(&catalog, &up, &missing);
        assert_eq!(
            updates,
            vec![CpRequest::SetNodeMembership {
                node_id: 3,
                healthy: false,
            }]
        );
    }
}
