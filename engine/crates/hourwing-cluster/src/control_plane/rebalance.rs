// SPDX-License-Identifier: Apache-2.0
//! Restore the distribution after failover. No membership or tablet identity changes.
//! Only the leader chooses a placement. Raft apply checks the replicated intent
//! against the catalog, independently of load, skew and the leader's scoring rules.
use super::*;

// Cluster version 1 wire limit. A planner can choose a smaller batch without
// changing what a follower accepts on replay.
const MAX_REBALANCE_MOVES_V1: usize = 32;
/// Bounded primary handoff batch per pass when evacuating a slow-disk primary.
const MAX_SLOW_PRIMARY_MOVES: usize = 16;
/// Bounded secondary copy batch per pass when evacuating a slow-disk secondary.
const MAX_SLOW_SECONDARY_MOVES: usize = 4;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum EvacuationReason {
    None,
    SlowDisk,
    CriticalDisk,
    Drain,
}

impl EvacuationReason {
    pub(crate) const fn is_urgent(self) -> bool {
        !matches!(self, Self::None)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct RebalanceCandidate {
    pub(crate) term: u64,
    pub(crate) catalog_version: u64,
    pub(crate) storage_nodes: usize,
    pub(crate) urgent_evacuation: bool,
}

// Keep the watch's debounce key coarse. A proposal must still match the
// specific transfer selected before probing, even if only disk reports changed.
#[derive(Debug, PartialEq, Eq)]
struct RebalanceSelection {
    candidate: RebalanceCandidate,
    transfer: Transfer,
    reason: EvacuationReason,
}

impl RebalanceSelection {
    fn new(
        term: u64,
        catalog: &CpReplicatedCatalog,
        (transfer, reason): (Transfer, EvacuationReason),
    ) -> Self {
        Self {
            candidate: RebalanceCandidate {
                term,
                catalog_version: catalog.catalog_version,
                storage_nodes: catalog.storage_nodes.len(),
                urgent_evacuation: reason.is_urgent(),
            },
            transfer,
            reason,
        }
    }

    fn confirmed_request(
        &self,
        current: Option<Self>,
        plan: StorageExpansion,
    ) -> Option<CpRequest> {
        (current.as_ref() == Some(self)).then_some(CpRequest::BeginRebalance {
            version: self.candidate.catalog_version,
            plan,
        })
    }
}

#[derive(Debug, PartialEq, Eq)]
struct Transfer {
    from: u64,
    to: u64,
    primary: bool,
    limit: usize,
}

impl Transfer {
    fn accepts(&self, tablet: &CpTabletRecord) -> bool {
        if self.primary {
            tablet.primary == self.from
        } else {
            tablet.secondary == Some(self.from) && tablet.primary != self.to
        }
    }

    #[cfg(test)]
    fn choose(catalog: &CpReplicatedCatalog) -> Option<Self> {
        Self::choose_avoiding(catalog, &BTreeSet::new())
    }

    fn choose_avoiding(
        catalog: &CpReplicatedCatalog,
        avoid_targets: &BTreeSet<u64>,
    ) -> Option<Self> {
        let mut primaries: BTreeMap<_, usize> =
            catalog.storage_nodes.keys().map(|id| (*id, 0)).collect();
        let mut secondaries = primaries.clone();
        let mut pairs = BTreeMap::<(u64, u64), usize>::new();
        for tablet in catalog.tablets.values() {
            let secondary = tablet.secondary?;
            *primaries.get_mut(&tablet.primary)? += 1;
            *secondaries.get_mut(&secondary)? += 1;
            *pairs.entry((tablet.primary, secondary)).or_default() += 1;
        }
        let eligible_targets: BTreeSet<u64> = catalog
            .storage_nodes
            .iter()
            .filter_map(|(&id, &up)| (up && !avoid_targets.contains(&id)).then_some(id))
            .collect();
        if eligible_targets.is_empty() {
            return None;
        }
        for (primary, counts) in [(true, &primaries), (false, &secondaries)] {
            let high = *counts.values().max()?;
            let low = eligible_targets
                .iter()
                .filter_map(|id| counts.get(id).copied())
                .min()?;
            if high <= low + 1 {
                continue;
            }
            // Prefer promotions of a local full copy. A backup cannot move
            // onto the same host as its primary. Never place onto an avoided node.
            let mut best = None;
            for (&from, &owned) in counts {
                if owned != high {
                    continue;
                }
                for &to in &eligible_targets {
                    let current = counts[&to];
                    if current != low || from == to {
                        continue;
                    }
                    let available = if primary {
                        pairs.get(&(from, to)).copied().unwrap_or(0)
                    } else {
                        owned - pairs.get(&(to, from)).copied().unwrap_or(0)
                    };
                    if !primary && available == 0 {
                        continue;
                    }
                    if best.is_none_or(|(copies, _, _)| available > copies) {
                        best = Some((available, from, to));
                    }
                }
            }
            if let Some((available, from, to)) = best {
                // Do not empty one donor below its fair share just because
                // more than one node needs to contribute to an empty peer.
                let limit = if avoid_targets.is_empty() {
                    let tablets = catalog.tablets.len();
                    ((high - low) / 2)
                        .min(high - tablets / counts.len())
                        .min(tablets.div_ceil(counts.len()) - low)
                        .min(MAX_REBALANCE_MOVES_V1)
                } else {
                    let eligible_sum: usize = eligible_targets.iter().map(|id| counts[id]).sum();
                    let denom =
                        eligible_targets.len() + usize::from(!eligible_targets.contains(&from));
                    let total = eligible_sum
                        + if eligible_targets.contains(&from) {
                            0
                        } else {
                            counts[&from]
                        };
                    ((high - low) / 2)
                        .min(high.saturating_sub(total / denom).max(1))
                        .min(total.div_ceil(denom).saturating_sub(low).max(1))
                        .clamp(1, MAX_REBALANCE_MOVES_V1)
                };
                return Some(Self {
                    from,
                    to,
                    primary,
                    limit: if primary { limit } else { limit.min(available) },
                });
            }
            // All surplus backups are paired with the sole lightest node.
            // Shift one backup to expose a new eligible destination for the next pass.
            let to = *eligible_targets.iter().find(|id| counts[*id] == low)?;
            let from = *counts
                .iter()
                .find(|(id, n)| {
                    **id != to
                        && **n == low + 1
                        && **n > pairs.get(&(to, **id)).copied().unwrap_or(0)
                })?
                .0;
            return Some(Self {
                from,
                to,
                primary: false,
                limit: 1,
            });
        }
        None
    }

    /// Selects either a bounded evacuation move (for draining, critical-disk, or evacuable
    /// slow-disk nodes) or ordinary placement balancing excluding `high_disk_nodes` /
    /// `draining_nodes` / `avoid_slow_nodes` from receiving new placements.
    fn choose_with_constraints(
        catalog: &CpReplicatedCatalog,
        evacuate_slow_nodes: &BTreeSet<u64>,
        avoid_slow_nodes: &BTreeSet<u64>,
        high_disk_nodes: &BTreeSet<u64>,
        critical_disk_nodes: &BTreeSet<u64>,
    ) -> Option<(Self, EvacuationReason)> {
        let live_nodes: BTreeSet<u64> = catalog
            .storage_nodes
            .iter()
            .filter_map(|(&id, &up)| up.then_some(id))
            .collect();
        if live_nodes.len() < 2 {
            return None;
        }
        // Build the evacuation set in priority order (drain > critical disk > slow disk),
        // never letting evacuations drop the surviving target pool below 2 live nodes (RF=2).
        let mut evacuate_reason = BTreeMap::<u64, EvacuationReason>::new();
        for &id in &catalog.draining_nodes {
            if live_nodes.contains(&id)
                && live_nodes.len().saturating_sub(evacuate_reason.len() + 1) >= 2
            {
                evacuate_reason.insert(id, EvacuationReason::Drain);
            }
        }
        for &id in critical_disk_nodes {
            if live_nodes.contains(&id)
                && !evacuate_reason.contains_key(&id)
                && live_nodes.len().saturating_sub(evacuate_reason.len() + 1) >= 2
            {
                evacuate_reason.insert(id, EvacuationReason::CriticalDisk);
            }
        }
        for &id in evacuate_slow_nodes {
            if live_nodes.contains(&id)
                && !evacuate_reason.contains_key(&id)
                && live_nodes.len().saturating_sub(evacuate_reason.len() + 1) >= 2
            {
                evacuate_reason.insert(id, EvacuationReason::SlowDisk);
            }
        }

        let mut avoid_targets: BTreeSet<u64> = evacuate_reason.keys().copied().collect();
        avoid_targets.extend(high_disk_nodes.iter().copied());
        avoid_targets.extend(critical_disk_nodes.iter().copied());
        avoid_targets.extend(evacuate_slow_nodes.iter().copied());
        avoid_targets.extend(avoid_slow_nodes.iter().copied());
        avoid_targets.extend(catalog.draining_nodes.iter().copied());

        if !evacuate_reason.is_empty() {
            // Only targets outside avoid_targets (not draining, not slow, not high/critical/unknown
            // disk) are eligible. Never fall back onto excluded peers when fewer than 2 healthy
            // targets remain, and never fall through to normal balancing while evacuation is
            // blocked.
            let healthy_nodes: Vec<u64> = live_nodes
                .iter()
                .copied()
                .filter(|id| !avoid_targets.contains(id))
                .collect();
            if healthy_nodes.len() < 2 {
                return None;
            }
            let mut primaries_per_node: BTreeMap<u64, usize> =
                healthy_nodes.iter().map(|&id| (id, 0)).collect();
            let mut secondaries_per_node = primaries_per_node.clone();
            for tablet in catalog.tablets.values() {
                if let Some(cnt) = primaries_per_node.get_mut(&tablet.primary) {
                    *cnt += 1;
                }
                if let Some(sec) = tablet.secondary {
                    if let Some(cnt) = secondaries_per_node.get_mut(&sec) {
                        *cnt += 1;
                    }
                }
            }

            // Priority 1a: zero-copy primary handoff from an evacuating node to an already
            // caught-up healthy secondary, picking the target with the fewest primaries.
            let mut primary_best: Option<(usize, usize, u64, u64, EvacuationReason)> = None;
            for (&evac, &reason) in &evacuate_reason {
                for &target in &healthy_nodes {
                    let paired = catalog
                        .tablets
                        .values()
                        .filter(|t| {
                            t.primary == evac
                                && t.secondary == Some(target)
                                && t.secondary_caught_up
                        })
                        .count();
                    if paired == 0 {
                        continue;
                    }
                    let target_load = primaries_per_node[&target];
                    if primary_best.is_none_or(|(best_load, best_paired, _, _, _)| {
                        target_load < best_load
                            || (target_load == best_load && paired > best_paired)
                    }) {
                        primary_best = Some((target_load, paired, evac, target, reason));
                    }
                }
            }
            if let Some((_, paired, from, to, reason)) = primary_best {
                return Some((
                    Self {
                        from,
                        to,
                        primary: true,
                        limit: paired.min(MAX_SLOW_PRIMARY_MOVES),
                    },
                    reason,
                ));
            }

            // Priority 1b: if an evacuating primary's secondary is ALSO evacuating (no
            // zero-copy target in `healthy_nodes`), copy + handoff onto the least-loaded
            // healthy target.
            let mut copy_primary_best: Option<(usize, usize, u64, u64, EvacuationReason)> = None;
            for (&evac, &reason) in &evacuate_reason {
                let stuck_primaries = catalog
                    .tablets
                    .values()
                    .filter(|t| {
                        t.primary == evac
                            && t.secondary.is_some_and(|sec| !healthy_nodes.contains(&sec))
                    })
                    .count();
                if stuck_primaries == 0 {
                    continue;
                }
                for &target in &healthy_nodes {
                    let target_load = primaries_per_node[&target];
                    if copy_primary_best.is_none_or(|(best_load, best_cnt, _, _, _)| {
                        target_load < best_load
                            || (target_load == best_load && stuck_primaries > best_cnt)
                    }) {
                        copy_primary_best =
                            Some((target_load, stuck_primaries, evac, target, reason));
                    }
                }
            }
            if let Some((_, movable, from, to, reason)) = copy_primary_best {
                return Some((
                    Self {
                        from,
                        to,
                        primary: true,
                        limit: movable.min(MAX_SLOW_SECONDARY_MOVES),
                    },
                    reason,
                ));
            }

            // Priority 2: once evacuating nodes hold zero primaries, evacuate their secondaries
            // in bounded batches onto healthy spares outside each tablet's pair.
            let mut secondary_best: Option<(usize, usize, u64, u64, EvacuationReason)> = None;
            for (&evac, &reason) in &evacuate_reason {
                for &target in &healthy_nodes {
                    let movable = catalog
                        .tablets
                        .values()
                        .filter(|t| {
                            t.secondary == Some(evac)
                                && !evacuate_reason.contains_key(&t.primary)
                                && t.primary != target
                        })
                        .count();
                    if movable == 0 {
                        continue;
                    }
                    let target_load = secondaries_per_node[&target];
                    if secondary_best.is_none_or(|(best_load, best_movable, _, _, _)| {
                        target_load < best_load
                            || (target_load == best_load && movable > best_movable)
                    }) {
                        secondary_best = Some((target_load, movable, evac, target, reason));
                    }
                }
            }
            if let Some((_, movable, from, to, reason)) = secondary_best {
                return Some((
                    Self {
                        from,
                        to,
                        primary: false,
                        limit: movable.min(MAX_SLOW_SECONDARY_MOVES),
                    },
                    reason,
                ));
            }
        }

        // Do not churn surviving peers or migrate tablets back onto suspect disks while any
        // slow-disk suspicion is active (even when evacuation itself is suppressed by the
        // RF=2 healthy-peer guard).
        if !evacuate_slow_nodes.is_empty() || !avoid_slow_nodes.is_empty() {
            return None;
        }

        // Priority 3: normal placement balancing across surviving eligible targets (never placing
        // onto draining, high-watermark, critical-disk, or slow-disk nodes).
        Self::choose_avoiding(catalog, &avoid_targets)
            .map(|transfer| (transfer, EvacuationReason::None))
    }

    #[cfg(test)]
    fn choose_with_slow(
        catalog: &CpReplicatedCatalog,
        slow_nodes: &BTreeSet<u64>,
    ) -> Option<(Self, bool)> {
        let empty = BTreeSet::new();
        Self::choose_with_constraints(catalog, slow_nodes, slow_nodes, &empty, &empty)
            .map(|(transfer, reason)| (transfer, reason.is_urgent()))
    }

    fn select(
        &self,
        catalog: &CpReplicatedCatalog,
        loads: &BTreeMap<u64, u64>,
    ) -> StorageExpansion {
        let mut candidates = Vec::new();
        let mut source = 0u64;
        let mut target = 0u64;
        for tablet in catalog.tablets.values() {
            let weight = loads.get(&tablet.tablet_id).copied().unwrap_or_default();
            if tablet.primary == self.from {
                source = source.saturating_add(weight);
            }
            if tablet.primary == self.to {
                target = target.saturating_add(weight);
            }
            if self.accepts(tablet) {
                candidates.push((tablet.tablet_id, weight, tablet.secondary == Some(self.to)));
            }
        }
        let mut remaining = source.saturating_sub(target) / 2;
        let mut plan = StorageExpansion {
            node: self.to,
            primaries: BTreeSet::new(),
            secondaries: BTreeSet::new(),
        };
        for left in (1..=self.limit).rev() {
            let ideal = remaining / left as u64;
            let Some((index, _)) =
                candidates
                    .iter()
                    .enumerate()
                    .min_by_key(|(_, (id, weight, local))| {
                        (
                            !*local,
                            if self.primary {
                                weight.abs_diff(ideal)
                            } else {
                                *weight
                            },
                            *id,
                        )
                    })
            else {
                break;
            };
            let (id, weight, _) = candidates.swap_remove(index);
            if self.primary {
                plan.primaries.insert(id);
                remaining = remaining.saturating_sub(weight);
            } else {
                plan.secondaries.insert(id);
            }
        }
        plan
    }
}

impl CpReplicatedCatalog {
    /// The plan names tablets without a scope. Each requested ID must resolve
    /// exactly once, even if two scopes happen to use the same ID.
    fn valid_rebalance_moves(&self, plan: &StorageExpansion) -> bool {
        let count = plan.primaries.len().max(plan.secondaries.len());
        if !plan.is_rebalance()
            || count > MAX_REBALANCE_MOVES_V1
            || plan.node == 0
            || !self.storage_nodes.contains_key(&plan.node)
        {
            return false;
        }
        let mut seen = BTreeSet::new();
        for tablet in self.tablets.values() {
            let Some(secondary) = tablet.secondary else {
                return false;
            };
            // Both current owners must be distinct, live storage members.
            if tablet.primary == 0
                || secondary == 0
                || tablet.primary == secondary
                || self.storage_nodes.get(&tablet.primary) != Some(&true)
                || self.storage_nodes.get(&secondary) != Some(&true)
            {
                return false;
            }
            let id = tablet.tablet_id;
            // A primary move may promote the existing secondary or first copy
            // to a spare. A secondary move can only target a spare.
            if plan.includes(id)
                && (id == 0
                    || !seen.insert(id)
                    || tablet.primary == plan.node
                    || (secondary == plan.node && plan.secondaries.contains(&id)))
            {
                return false;
            }
        }
        seen.len() == count
    }

    #[cfg(test)]
    pub(super) fn start_rebalance(&mut self, version: u64, plan: StorageExpansion) -> CpResponse {
        self.start_rebalance_tracked(version, plan, None, None)
    }

    pub(super) fn start_rebalance_tracked(
        &mut self,
        version: u64,
        plan: StorageExpansion,
        log_id: Option<CpLogId>,
        tracker: Option<&mut PlacementPlanTracker>,
    ) -> CpResponse {
        if self.catalog_version != version
            || self.expansion.is_some()
            || !self.stable_pairs()
            || !self.valid_rebalance_moves(&plan)
        {
            return CpResponse::Rejected("stale or invalid rebalance placement".into());
        }
        let source_nodes = self.plan_source_nodes(&plan);
        let reason = if !source_nodes.is_empty()
            && source_nodes
                .iter()
                .all(|id| self.draining_nodes.contains(id))
        {
            PlacementPlanReason::Drain
        } else {
            PlacementPlanReason::Rebalance
        };
        self.expansion = Some(plan);
        self.catalog_version += 1;
        if let Some(tracker) = tracker {
            tracker.record_admitted(
                self.catalog_version,
                log_id,
                PlacementPlanKind::Rebalance,
                reason,
                source_nodes,
            );
        }
        CpResponse::CatalogVersion(self.catalog_version)
    }

    /// A failed destination can be forgotten only after ordinary repair has
    /// evacuated it. Revalidating every current owner as healthy excludes the
    /// failed node from both roles. No copy, donor or handoff can depend on it.
    fn can_cancel_rebalance(&self, plan: &StorageExpansion) -> bool {
        self.storage_nodes.get(&plan.node) == Some(&false)
            && plan.is_rebalance()
            && self.settled_pairs()
            && self.valid_rebalance_moves(plan)
    }

    pub(super) fn cancel_rebalance_tracked(
        &mut self,
        version: u64,
        node: u64,
        log_id: Option<CpLogId>,
        tracker: Option<&mut PlacementPlanTracker>,
    ) -> CpResponse {
        if self.catalog_version != version
            || self
                .expansion
                .as_ref()
                .is_none_or(|plan| plan.node != node || !self.can_cancel_rebalance(plan))
        {
            return CpResponse::Rejected("stale or unsafe rebalance cancellation".into());
        }
        let plan = self
            .expansion
            .take()
            .expect("cancel_rebalance checked active plan");
        self.catalog_version += 1;
        if let Some(tracker) = tracker {
            tracker.record_settled(
                plan,
                PlacementPlanOutcome::Cancelled,
                self.catalog_version,
                log_id,
            );
        }
        CpResponse::CatalogVersion(self.catalog_version)
    }
}

fn choose_rebalance_transfer(
    slow_disk: &slow_disk::SlowDiskMonitor,
    disk_watermarks: &disk_watermarks::DiskWatermarkMonitor,
    catalog: &CpReplicatedCatalog,
    up: &BTreeSet<u64>,
    now: MonoInstant,
) -> Option<(Transfer, EvacuationReason)> {
    let slow = slow_disk.evaluate(up);
    let disk = disk_watermarks.snapshot(up, now);
    let avoid_disk = disk.avoid_targets();
    Transfer::choose_with_constraints(
        catalog,
        &slow.evacuate,
        &slow.avoid,
        &avoid_disk,
        &disk.evacuation_sources,
    )
}

/// Unified set of live nodes eligible to receive new replica placements (interim spares,
/// returning donors, and unstarted planned copies/handoffs) in this planning pass.
/// Excludes draining nodes, high/critical/unknown disk nodes, and slow-disk nodes.
pub(crate) fn eligible_new_targets(
    catalog: &CpReplicatedCatalog,
    slow_disk: &slow_disk::SlowDiskMonitor,
    disk_watermarks: &disk_watermarks::DiskWatermarkMonitor,
    up: &BTreeSet<u64>,
    now: MonoInstant,
) -> BTreeSet<u64> {
    let slow = slow_disk.evaluate(up);
    let disk = disk_watermarks.snapshot(up, now);
    let avoid_disk = disk.avoid_targets();
    up.iter()
        .copied()
        .filter(|id| {
            !catalog.draining_nodes.contains(id)
                && !slow.avoid.contains(id)
                && !slow.evacuate.contains(id)
                && !avoid_disk.contains(id)
        })
        .collect()
}

/// Validates that a prospective expansion destination `target` is safe for new placements
/// (not draining, not slow-disk suspect, and has a fresh non-high/non-critical disk report).
pub(crate) fn target_safe_for_new_placement(
    target: u64,
    catalog: &CpReplicatedCatalog,
    slow_disk: &slow_disk::SlowDiskMonitor,
    disk_watermarks: &disk_watermarks::DiskWatermarkMonitor,
    now: MonoInstant,
) -> Result<(), String> {
    if catalog.draining_nodes.contains(&target) {
        return Err(format!(
            "refusing placement onto node {target}: node is marked draining"
        ));
    }
    let target_set = BTreeSet::from([target]);
    let disk = disk_watermarks.snapshot(&target_set, now);
    if !disk.avoid_targets().is_empty() {
        return Err(format!(
            "refusing placement onto node {target}: disk watermark unsafe (critical={:?}, high_or_critical={:?}, unknown={:?})",
            disk.critical, disk.high_or_critical, disk.unknown
        ));
    }
    let slow = slow_disk.evaluate(&target_set);
    if slow.avoid.contains(&target) || slow.evacuate.contains(&target) {
        return Err(format!(
            "refusing placement onto node {target}: node is marked slow-disk suspect"
        ));
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
fn format_blocked_reason(
    action: &str,
    eligible: &BTreeSet<u64>,
    draining: &BTreeSet<u64>,
    critical_disk: &BTreeSet<u64>,
    high_disk: &BTreeSet<u64>,
    unknown_disk: &BTreeSet<u64>,
    slow_disk: &BTreeSet<u64>,
    offline: &BTreeSet<u64>,
) -> String {
    let mut exclusions = Vec::new();
    if !draining.is_empty() {
        exclusions.push(format!("draining={draining:?}"));
    }
    if !critical_disk.is_empty() {
        exclusions.push(format!("critical_disk={critical_disk:?}"));
    }
    let high_only: BTreeSet<u64> = high_disk.difference(critical_disk).copied().collect();
    if !high_only.is_empty() {
        exclusions.push(format!("high_disk={high_only:?}"));
    }
    if !unknown_disk.is_empty() {
        exclusions.push(format!("unknown_disk={unknown_disk:?}"));
    }
    if !slow_disk.is_empty() {
        exclusions.push(format!("slow_disk={slow_disk:?}"));
    }
    if !offline.is_empty() {
        exclusions.push(format!("offline={offline:?}"));
    }
    let excluded_text = if exclusions.is_empty() {
        "none".to_owned()
    } else {
        exclusions.join(", ")
    };
    format!(
        "{action}: only {} eligible healthy target(s) {eligible:?} (need >= 2 for RF=2; excluded: {excluded_text}); recovery: undrain a node, add a healthy storage node, or clear disk/slow-disk pressure",
        eligible.len()
    )
}

/// Pre-flight check for a first `SetNodeDrain { node_id, draining: true }` request.
/// Rehearses the merged exclusion sets (draining + critical/high/unknown disk + slow disk +
/// offline). Repeat drains for an already-draining node remain idempotent and return `None`.
pub(crate) fn drain_preflight_block(
    catalog: &CpReplicatedCatalog,
    node_id: u64,
    slow_disk: &slow_disk::SlowDiskMonitor,
    disk_watermarks: &disk_watermarks::DiskWatermarkMonitor,
    live_nodes: &BTreeSet<u64>,
    now: MonoInstant,
) -> Option<String> {
    if node_id == 0
        || !catalog.storage_nodes.contains_key(&node_id)
        || catalog.draining_nodes.contains(&node_id)
    {
        return None;
    }
    let mut draining_after = catalog.draining_nodes.clone();
    draining_after.insert(node_id);
    let offline: BTreeSet<u64> = catalog
        .storage_nodes
        .keys()
        .copied()
        .filter(|id| !live_nodes.contains(id))
        .collect();
    let slow = slow_disk.evaluate(live_nodes);
    let mut slow_all = slow.avoid;
    slow_all.extend(slow.evacuate);
    let disk = disk_watermarks.snapshot(live_nodes, now);
    let mut excluded = draining_after.clone();
    excluded.extend(slow_all.iter().copied());
    excluded.extend(disk.avoid_targets());
    let eligible: BTreeSet<u64> = live_nodes
        .iter()
        .copied()
        .filter(|id| !excluded.contains(id))
        .collect();
    if eligible.len() < 2 {
        Some(format_blocked_reason(
            &format!("cannot drain node {node_id}"),
            &eligible,
            &draining_after,
            &disk.critical,
            &disk.high_or_critical,
            &disk.unknown,
            &slow_all,
            &offline,
        ))
    } else {
        None
    }
}

/// Reports why active evacuation (drain, critical disk, or slow disk) is currently paused because
/// fewer than 2 healthy targets remain under the merged exclusion sets.
pub(crate) fn placement_blocked_reason(
    catalog: &CpReplicatedCatalog,
    slow_disk: &slow_disk::SlowDiskMonitor,
    disk_watermarks: &disk_watermarks::DiskWatermarkMonitor,
    live_nodes: &BTreeSet<u64>,
    now: MonoInstant,
) -> Option<String> {
    if catalog.storage_nodes.len() < 2 {
        return None;
    }
    let slow = slow_disk.evaluate(live_nodes);
    let mut slow_all = slow.avoid.clone();
    slow_all.extend(slow.evacuate.iter().copied());
    let disk = disk_watermarks.snapshot(live_nodes, now);
    let holds_tablets = |id: u64| {
        catalog
            .tablets
            .values()
            .any(|t| t.primary == id || t.secondary == Some(id))
    };
    let needs_evacuation = catalog.draining_nodes.iter().any(|&id| holds_tablets(id))
        || disk.critical.iter().any(|&id| holds_tablets(id))
        || slow.evacuate.iter().any(|&id| holds_tablets(id))
        || slow.avoid.iter().any(|&id| holds_tablets(id));
    if !needs_evacuation {
        return None;
    }
    let offline: BTreeSet<u64> = catalog
        .storage_nodes
        .keys()
        .copied()
        .filter(|id| !live_nodes.contains(id))
        .collect();
    let mut excluded = catalog.draining_nodes.clone();
    excluded.extend(slow_all.iter().copied());
    excluded.extend(disk.avoid_targets());
    let eligible: BTreeSet<u64> = live_nodes
        .iter()
        .copied()
        .filter(|id| !excluded.contains(id))
        .collect();
    if eligible.len() < 2 {
        Some(format_blocked_reason(
            "evacuation paused",
            &eligible,
            &catalog.draining_nodes,
            &disk.critical,
            &disk.high_or_critical,
            &disk.unknown,
            &slow_all,
            &offline,
        ))
    } else {
        None
    }
}

impl socket::SocketControlPlane {
    /// The placement watch runs even when a failed peer cannot answer probes.
    /// Retire a stranded intent here, before asking any peer for load data.
    pub(crate) fn rebalance_candidate(&self) -> Option<RebalanceCandidate> {
        if !self.voter.is_raft_leader() {
            return None;
        }
        let _planning = self.planning.lock();
        let state = self.voter.store.inner.read();
        if let Some(plan) = &state.catalog.expansion {
            if state.catalog.can_cancel_rebalance(plan) {
                let node = plan.node;
                let version = state.catalog.catalog_version;
                drop(state);
                match self
                    .voter
                    .propose(CpRequest::CancelRebalance { version, node })
                {
                    Ok(_) => tracing::info!(node, "cancelled rebalance to a failed node"),
                    Err(error) => tracing::warn!(node, %error, "cannot cancel rebalance"),
                }
            }
            return None;
        }
        drop(state);
        self.ready_for_rebalance().map(|choice| choice.candidate)
    }

    /// A probe is only advisory. Recheck the same version, term and installed
    /// epochs after collecting loads and before committing the plan.
    fn ready_for_rebalance(&self) -> Option<RebalanceSelection> {
        let voter = &self.voter;
        if !voter.is_raft_leader() {
            return None;
        }
        let now = voter.clock.now();
        let vol = voter.volatile.lock();
        let state = voter.store.inner.read();
        let catalog = &state.catalog;
        let up = vol.up_nodes(catalog, now, voter.lease_timing.t_detect_ns);
        if catalog.expansion.is_some()
            || state
                .last_membership
                .membership()
                .non_write_voter_ids()
                .any(|id| !catalog.storage_nodes.contains_key(&id))
            || !catalog.stable_pairs()
            || vol.epoch_gate.is_none()
            || vol.silence_remaining_ns(now) > 0
            || !vol.departing.is_empty()
            || catalog.storage_nodes.len() != up.len()
            || !catalog.tablets.values().all(|tablet| {
                let tid = TabletId(tablet.tablet_id);
                let installed =
                    |node| vol.installed.get(&(tid, NodeId(node))) == Some(&Epoch(tablet.epoch));
                installed(tablet.primary)
                    && tablet.secondary.is_some_and(installed)
                    && vol.primary_leases.get(&tid).is_some_and(|lease| {
                        lease.holder == NodeId(tablet.primary)
                            && lease.epoch == Epoch(tablet.epoch)
                            && lease.revoked_at_mono.is_none()
                    })
            })
        {
            return None;
        }
        Some(RebalanceSelection::new(
            vol.observed_leader_term,
            catalog,
            choose_rebalance_transfer(&voter.slow_disk, &voter.disk_watermarks, catalog, &up, now)?,
        ))
    }

    pub(crate) fn begin_rebalance(
        &self,
        expected: RebalanceCandidate,
        loads: &BTreeMap<u64, u64>,
    ) -> Result<(), String> {
        let now = self.voter.clock.now();
        let (majority, term, silence) = self.voter.refresh_quorum_contact(now);
        if !majority || term != expected.term || silence != 0 {
            return Ok(());
        }
        let Some(choice) = self
            .ready_for_rebalance()
            .filter(|choice| choice.candidate == expected)
        else {
            return Ok(());
        };
        let (plan, paths) = {
            let state = self.voter.store.inner.read();
            let catalog = &state.catalog;
            if catalog.catalog_version != expected.catalog_version {
                return Ok(());
            }
            let plan = choice.transfer.select(catalog, loads);
            let paths = reachability::Paths::for_plan(catalog, term, &plan);
            (plan, paths)
        };
        if !choice.reason.is_urgent() && !self.plan_reachable(paths) {
            return Ok(());
        }
        let Some(_planning) = self.planning.try_lock() else {
            return Ok(());
        };
        let description = (plan.node, plan.primaries.len(), plan.secondaries.len());
        let Some(request) = choice.confirmed_request(self.ready_for_rebalance(), plan) else {
            return Ok(());
        };
        let reply = self
            .voter
            .propose(request)
            .map_err(|error| error.to_string())?;
        if matches!(reply, CpResponse::CatalogVersion(_)) {
            match choice.reason {
                EvacuationReason::SlowDisk => {
                    self.voter.slow_disk.note_migration();
                    tracing::warn!(
                        target_node = description.0,
                        primaries = description.1,
                        secondaries = description.2,
                        "evacuating tablets off slow-disk node"
                    );
                }
                EvacuationReason::CriticalDisk => {
                    self.voter.disk_watermarks.note_evacuation();
                    tracing::warn!(
                        target_node = description.0,
                        primaries = description.1,
                        secondaries = description.2,
                        "evacuating tablets off critical-disk node"
                    );
                }
                EvacuationReason::Drain => {
                    tracing::info!(
                        target_node = description.0,
                        primaries = description.1,
                        secondaries = description.2,
                        "draining tablets off storage node"
                    );
                }
                EvacuationReason::None => {
                    tracing::info!(
                        node = description.0,
                        primaries = description.1,
                        secondaries = description.2,
                        "redistributing tablets"
                    );
                }
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn initial(nodes: u64, tablets: u16) -> CpReplicatedCatalog {
        let mut catalog = CpReplicatedCatalog::default();
        for spec in crate::runtime::build_uniform_shared_specs(nodes as usize, tablets).unwrap() {
            catalog
                .insert_tablet_spec(&SerTabletSpec::from(&spec))
                .unwrap();
        }
        catalog
    }

    fn skewed(tablets: u16) -> CpReplicatedCatalog {
        let mut state = initial(3, tablets);
        for tablet in state.tablets.values_mut() {
            tablet.primary = 1;
            tablet.secondary = Some(2);
        }
        state
    }

    fn moves(
        node: u64,
        primaries: impl IntoIterator<Item = u64>,
        secondaries: impl IntoIterator<Item = u64>,
    ) -> StorageExpansion {
        StorageExpansion {
            node,
            primaries: primaries.into_iter().collect(),
            secondaries: secondaries.into_iter().collect(),
        }
    }

    fn rejected(state: &CpReplicatedCatalog, req: CpRequest) {
        let mut copy = state.clone();
        assert!(matches!(copy.apply_one(req), CpResponse::Rejected(_)));
        assert_eq!(&copy, state);
    }

    #[test]
    fn apply_accepts_legal_moves_even_when_the_local_planner_would_do_nothing() {
        let state = initial(3, 16);
        assert!(Transfer::choose(&state).is_none());
        // On node 2, tablet 1 is already a full secondary and tablet 3
        // needs a copy first. Their primaries belong to different donors.
        for plan in [moves(2, [1, 3], []), moves(3, [], [1])] {
            let mut follower = state.clone();
            let version = state.catalog_version;
            assert_eq!(
                follower.apply_request(CpRequest::BeginRebalance {
                    version,
                    plan: plan.clone(),
                }),
                CpResponse::CatalogVersion(version + 1)
            );
            assert_eq!(follower.expansion, Some(plan));
            assert_eq!(follower.storage_nodes, state.storage_nodes);
            assert_eq!(follower.tablets, state.tablets);
        }
    }

    #[test]
    fn apply_checks_the_wire_limit_not_the_preferred_target_or_batch_size() {
        let state = skewed(128);
        let selected = Transfer::choose(&state).unwrap();
        assert_eq!(selected.to, 2, "prefer the full replica");
        let version = state.catalog_version;
        for plan in [
            moves(3, [7], []),
            moves(3, 1..=32, []),
            moves(3, [], 1..=32),
        ] {
            assert_eq!(
                state.clone().start_rebalance(version, plan),
                CpResponse::CatalogVersion(version + 1)
            );
        }
        for plan in [moves(3, 1..=33, []), moves(3, [], 1..=33)] {
            rejected(&state, CpRequest::BeginRebalance { version, plan });
        }
    }

    #[test]
    fn malformed_or_ambiguous_moves_cannot_change_the_catalog() {
        let mut state = skewed(8);
        let version = state.catalog_version;
        for plan in [
            moves(3, [], []),
            moves(3, [1], [1]),
            moves(3, [1], [2]),
            moves(0, [1], []),
            moves(4, [], [1]),
            moves(3, [1, 9], []),
            moves(1, [1], []),
            moves(1, [], [1]),
            moves(2, [], [1]),
        ] {
            rejected(&state, CpRequest::BeginRebalance { version, plan });
        }
        let mut duplicate = state.tablets.values().next().unwrap().clone();
        duplicate.scope_group += 1;
        state
            .tablets
            .insert((duplicate.scope_group, duplicate.tablet_id), duplicate);
        // Two matches for 1 must not hide the missing 9.
        for plan in [moves(3, [1], []), moves(3, [], [1, 9])] {
            rejected(&state, CpRequest::BeginRebalance { version, plan });
        }
    }

    #[test]
    fn stale_overlapping_and_unverified_plans_are_rejected() {
        let mut state = skewed(8);
        let version = state.catalog_version;
        let plan = moves(2, [1], []);
        let begin = |version| CpRequest::BeginRebalance {
            version,
            plan: plan.clone(),
        };
        rejected(&state, begin(version + 1));
        let mut bad = state.clone();
        bad.storage_nodes.remove(&1);
        rejected(&bad, begin(version));
        let mut bad = state.clone();
        bad.tablets.values_mut().next().unwrap().secondary = Some(1);
        rejected(&bad, begin(version));
        let mut bad = state.clone();
        bad.tablets
            .values_mut()
            .next_back()
            .unwrap()
            .secondary_caught_up = false;
        rejected(&bad, begin(version));
        let mut bad = state.clone();
        bad.storage_nodes.insert(2, false);
        rejected(&bad, begin(version));
        assert_eq!(
            state.apply_one(begin(version)),
            CpResponse::CatalogVersion(version + 1)
        );
        rejected(&state, begin(version + 1));
    }

    #[test]
    fn legacy_rebalance_entries_replay_with_the_same_leader_selection() {
        let mut state = skewed(8);
        let version = state.catalog_version;
        // The original leader prefers node 2's full copies and donates
        // ceil(8 / 3) tablets, breaking equal load ties by tablet ID.
        let begin = serde_json::json!({"BeginRebalance": {
            "version": version,
            "plan": {"node": 2, "primaries": [1, 2, 3], "secondaries": []}
        }});
        let request: CpRequest = serde_json::from_value(begin).unwrap();
        let plan = Transfer::choose(&state)
            .unwrap()
            .select(&state, &BTreeMap::new());
        assert_eq!(
            request,
            CpRequest::BeginRebalance {
                version,
                plan: plan.clone()
            }
        );
        assert_eq!(
            state.apply_request(request),
            CpResponse::CatalogVersion(version + 1)
        );

        let finish: CpRequest = serde_json::from_str(r#"{"FinishExpansion":{"node":2}}"#).unwrap();
        rejected(&state, finish.clone());
        // Model the verified pairs after all three handoffs.
        for tablet in state.tablets.values_mut() {
            if plan.primaries.contains(&tablet.tablet_id) {
                tablet.secondary = Some(tablet.primary);
                tablet.primary = plan.node;
            }
        }
        rejected(
            &state,
            CpRequest::CancelRebalance {
                version: state.catalog_version,
                node: 2,
            },
        );
        assert_eq!(
            state.apply_request(finish),
            CpResponse::CatalogVersion(version + 2)
        );
        assert!(state.expansion.is_none());
    }

    #[test]
    fn cancellation_has_a_distinct_tag_unknown_to_legacy_placement_readers() {
        // Model the old externally tagged placement commands. Even a reader
        // that ignores every payload field must reject the new variant.
        #[derive(Debug, Deserialize)]
        enum LegacyPlacement {
            BeginExpansion(serde::de::IgnoredAny),
            FinishExpansion(serde::de::IgnoredAny),
            BeginRebalance(serde::de::IgnoredAny),
        }

        let finish = serde_json::to_vec(&CpRequest::FinishExpansion { node: 3 }).unwrap();
        assert!(serde_json::from_slice::<LegacyPlacement>(&finish).is_ok());
        let cancel = CpRequest::CancelRebalance {
            version: 17,
            node: 3,
        };
        assert_eq!(cancel.to_string(), "CancelRebalance");
        let bytes = serde_json::to_vec(&cancel).unwrap();
        assert_eq!(
            serde_json::from_slice::<serde_json::Value>(&bytes).unwrap(),
            serde_json::json!({"CancelRebalance": {"version": 17, "node": 3}})
        );
        assert_eq!(serde_json::from_slice::<CpRequest>(&bytes).unwrap(), cancel);
        let error = serde_json::from_slice::<LegacyPlacement>(&bytes).unwrap_err();
        assert!(error
            .to_string()
            .contains("unknown variant `CancelRebalance`"));
    }

    #[test]
    fn cancellation_waits_for_evacuation_and_rechecks_health_on_apply() {
        let mut state = skewed(8);
        let plan = moves(3, [1], []);
        let old_version = state.catalog_version;
        let begin = CpRequest::BeginRebalance {
            version: old_version,
            plan,
        };
        assert_eq!(
            state.apply_one(begin.clone()),
            CpResponse::CatalogVersion(old_version + 1)
        );
        let cancel = |version| CpRequest::CancelRebalance { version, node: 3 };
        let membership = |healthy| CpRequest::SetNodeMembership {
            node_id: 3,
            healthy,
        };
        rejected(&state, cancel(state.catalog_version));
        state.apply_one(membership(false));
        let first_attempt = cancel(state.catalog_version);
        rejected(
            &state,
            CpRequest::CancelRebalance {
                version: state.catalog_version,
                node: 2,
            },
        );
        // Even an evacuated, failed destination cannot turn an old finish
        // entry into a cancellation on replay.
        let finish = serde_json::from_str(r#"{"FinishExpansion":{"node":3}}"#).unwrap();
        rejected(&state, finish);
        let blockers: [fn(&mut CpTabletRecord); 6] = [
            |t| t.secondary = Some(3),
            |t| t.primary = 3,
            |t| t.secondary_verified_seq = None,
            |t| t.allocated_epoch += 1,
            |t| {
                t.active_migration = Some(CpMigrationRecord {
                    source_node: 2,
                    target_node: 3,
                    companion_node: 1,
                    migrating_primary: false,
                    start_epoch: t.epoch,
                    phase: CpMigrationPhase::LearnerCatchingUp {
                        snapshot_cut_seq: 0,
                    },
                });
            },
            |t| {
                t.retained_donors.insert(
                    3,
                    CpRetainedDonor {
                        node_id: 3,
                        max_donatable_seq: 0,
                        covered_time_bounds: None,
                        is_migration_source: false,
                        from_seq: 1,
                    },
                );
            },
        ];
        for block in blockers {
            let mut repairing = state.clone();
            block(repairing.tablets.values_mut().next().unwrap());
            rejected(&repairing, first_attempt.clone());
        }
        state.apply_one(membership(true));
        rejected(&state, cancel(state.catalog_version));
        state.apply_one(membership(false));
        // Same target and health as before, but a different catalog version.
        rejected(&state, first_attempt);
        let retry = cancel(state.catalog_version);
        let mut expected = state.clone();
        expected.expansion = None;
        expected.catalog_version += 1;
        assert_eq!(
            state.apply_one(retry.clone()),
            CpResponse::CatalogVersion(expected.catalog_version)
        );
        assert_eq!(state, expected);
        rejected(&state, retry);
        rejected(&state, cancel(state.catalog_version));
        state.apply_one(membership(true));
        rejected(&state, begin);
    }

    #[test]
    fn a_failed_planned_join_keeps_its_intent_and_original_format() {
        let mut state = initial(3, 8);
        let plan = StorageExpansion::placement(&state, 4, &BTreeMap::new());
        let version = state.catalog_version;
        assert_eq!(
            state.start_expansion(version, plan.clone()),
            CpResponse::CatalogVersion(version + 1)
        );
        state.apply_one(CpRequest::SetNodeMembership {
            node_id: 4,
            healthy: false,
        });
        rejected(&state, CpRequest::FinishExpansion { node: 4 });
        rejected(
            &state,
            CpRequest::CancelRebalance {
                version: state.catalog_version,
                node: 4,
            },
        );
        assert_eq!(
            serde_json::to_value(&state.expansion).unwrap(),
            serde_json::json!({"node": 4, "primaries": plan.primaries, "secondaries": plan.secondaries})
        );
    }

    #[test]
    fn placement_kind_appears_only_in_status() {
        use serde_json::json;

        let status = |state: &CpReplicatedCatalog| {
            json!(state.expansion.as_ref().map(StorageExpansion::status))
        };
        assert_eq!(status(&CpReplicatedCatalog::default()), json!(null));
        for (operation, kind, mut plan) in [
            (
                "BeginExpansion",
                "expansion",
                json!({"node": 4, "primaries": [1, 2], "secondaries": [3, 4]}),
            ),
            (
                "BeginRebalance",
                "rebalance",
                json!({"node": 3, "primaries": [1], "secondaries": []}),
            ),
            (
                "BeginRebalance",
                "rebalance",
                json!({"node": 3, "primaries": [], "secondaries": [1]}),
            ),
        ] {
            let mut state = skewed(8);
            let command = json!({(operation): {"version": state.catalog_version, "plan": plan}});
            let request: CpRequest = serde_json::from_value(command.clone()).unwrap();
            assert_eq!(serde_json::to_value(&request).unwrap(), command);
            assert!(matches!(
                state.apply_one(request),
                CpResponse::CatalogVersion(_)
            ));

            let snapshot = serde_json::to_value(&state).unwrap();
            assert_eq!(snapshot["expansion"], plan);
            assert_eq!(
                serde_json::from_value::<CpReplicatedCatalog>(snapshot).unwrap(),
                state
            );

            plan["kind"] = kind.into();
            assert_eq!(status(&state), plan);
            assert!(serde_json::from_value::<StorageExpansion>(plan).is_err());
        }
    }

    #[test]
    fn recover_skewed_pairs_without_oscillation_or_same_node_replicas() {
        for nodes in 3..=6 {
            for count in [8, 16, 32, 64, 128] {
                for seed in 0..48_u64 {
                    let mut state = initial(nodes, count);
                    let mut rand = seed;
                    let mut next = || {
                        rand = rand.wrapping_mul(6364136223846793005).wrapping_add(1);
                        rand >> 32
                    };
                    let mut loads = BTreeMap::new();
                    for tablet in state.tablets.values_mut() {
                        let primary = 1 + next() % (1 + seed % nodes);
                        let backup = 1 + (primary + next() % (nodes - 1)) % nodes;
                        tablet.primary = primary;
                        tablet.secondary = Some(backup);
                        loads.insert(tablet.tablet_id, next() % 1000);
                    }
                    let mut seen = BTreeSet::new();
                    while let Some(step) = Transfer::choose(&state) {
                        assert!(seen.insert(
                            state
                                .tablets
                                .values()
                                .map(|t| (t.primary, t.secondary))
                                .collect::<Vec<_>>()
                        ));
                        let plan = step.select(&state, &loads);
                        assert!(matches!(
                            state.start_rebalance(state.catalog_version, plan.clone()),
                            CpResponse::CatalogVersion(_)
                        ));
                        // Model a completed, fully verified transfer. RPC, storage and
                        // lease revocation are exercised by the rolling restart probe.
                        for tablet in state.tablets.values_mut() {
                            if plan.primaries.contains(&tablet.tablet_id) {
                                tablet.secondary = Some(tablet.primary);
                                tablet.primary = plan.node;
                            } else if plan.secondaries.contains(&tablet.tablet_id) {
                                tablet.secondary = Some(plan.node);
                            }
                            assert_ne!(Some(tablet.primary), tablet.secondary);
                        }
                        assert!(matches!(
                            state.finish_expansion(plan.node),
                            CpResponse::CatalogVersion(_)
                        ));
                    }
                    for primary in [true, false] {
                        let counts = (1..=nodes)
                            .map(|node| {
                                state
                                    .tablets
                                    .values()
                                    .filter(|t| {
                                        if primary {
                                            t.primary == node
                                        } else {
                                            t.secondary == Some(node)
                                        }
                                    })
                                    .count()
                            })
                            .collect::<Vec<_>>();
                        assert!(
                            counts.iter().max().unwrap() - counts.iter().min().unwrap() <= 1,
                            "{counts:?} for seed {seed}"
                        );
                    }
                }
            }
        }
    }

    #[test]
    fn slow_disk_evacuates_primaries_first_then_secondaries_and_rebalances_after_recovery() {
        let mut state = initial(3, 16);
        let slow = BTreeSet::from([1u64]);
        let loads = BTreeMap::new();
        let mut saw_primary_phase = false;
        let mut saw_secondary_phase = false;

        for _ in 0..32 {
            let Some((transfer, is_slow)) = Transfer::choose_with_slow(&state, &slow) else {
                break;
            };
            assert!(is_slow);
            assert_eq!(transfer.from, 1);
            assert_ne!(transfer.to, 1);
            let plan = transfer.select(&state, &loads);
            let version = state.catalog_version;
            assert!(matches!(
                state.apply_request(CpRequest::BeginRebalance {
                    version,
                    plan: plan.clone(),
                }),
                CpResponse::CatalogVersion(_)
            ));
            if !plan.primaries.is_empty() {
                assert!(
                    !saw_secondary_phase,
                    "primaries must evacuate before secondaries"
                );
                saw_primary_phase = true;
                for tid in &plan.primaries {
                    let t = state.tablets.get_mut(&(0, *tid)).unwrap();
                    assert_eq!(t.primary, 1);
                    assert_eq!(
                        t.secondary,
                        Some(plan.node),
                        "primary handoff must be zero-copy"
                    );
                    t.secondary = Some(t.primary);
                    t.primary = plan.node;
                }
            } else {
                assert!(
                    state.tablets.values().all(|t| t.primary != 1),
                    "slow node must hold zero primaries before secondary evacuation"
                );
                saw_secondary_phase = true;
                assert!(plan.secondaries.len() <= MAX_SLOW_SECONDARY_MOVES);
                for tid in &plan.secondaries {
                    let t = state.tablets.get_mut(&(0, *tid)).unwrap();
                    assert_eq!(t.secondary, Some(1));
                    assert_ne!(t.primary, plan.node);
                    t.secondary = Some(plan.node);
                }
            }
            assert!(matches!(
                state.finish_expansion(plan.node),
                CpResponse::CatalogVersion(_)
            ));
        }

        assert!(saw_primary_phase && saw_secondary_phase);
        assert!(state
            .tablets
            .values()
            .all(|t| t.primary != 1 && t.secondary != Some(1)));
        // While node 1 remains suspect, planner does not move tablets back onto it.
        assert!(Transfer::choose_with_slow(&state, &slow).is_none());

        // Once node 1 recovers, ordinary rebalance restores balanced placement across all 3 nodes.
        let healthy = BTreeSet::new();
        for _ in 0..32 {
            let Some((transfer, is_slow)) = Transfer::choose_with_slow(&state, &healthy) else {
                break;
            };
            assert!(!is_slow);
            let plan = transfer.select(&state, &loads);
            let version = state.catalog_version;
            assert!(matches!(
                state.apply_request(CpRequest::BeginRebalance {
                    version,
                    plan: plan.clone(),
                }),
                CpResponse::CatalogVersion(_)
            ));
            for tablet in state.tablets.values_mut() {
                if plan.primaries.contains(&tablet.tablet_id) {
                    tablet.secondary = Some(tablet.primary);
                    tablet.primary = plan.node;
                } else if plan.secondaries.contains(&tablet.tablet_id) {
                    tablet.secondary = Some(plan.node);
                }
            }
            assert!(matches!(
                state.finish_expansion(plan.node),
                CpResponse::CatalogVersion(_)
            ));
        }
        for primary in [true, false] {
            let counts: Vec<usize> = (1..=3)
                .map(|node| {
                    state
                        .tablets
                        .values()
                        .filter(|t| {
                            if primary {
                                t.primary == node
                            } else {
                                t.secondary == Some(node)
                            }
                        })
                        .count()
                })
                .collect();
            assert!(counts.iter().max().unwrap() - counts.iter().min().unwrap() <= 1);
        }
    }

    fn disk_report_pct(pct: f64) -> disk_watermarks::DiskUsageReport {
        let total = 100_000_000_000u64;
        let avail = ((total as f64) * ((100.0 - pct) / 100.0)).round() as u64;
        disk_watermarks::DiskUsageReport {
            total_bytes: total,
            available_bytes: avail,
        }
    }

    #[test]
    fn drain_rechecks_selected_transfer_when_disk_excludes_the_original_target() {
        let mut state = initial(4, 4);
        assert!(matches!(
            state.apply_request(CpRequest::SetNodeDrain {
                node_id: 1,
                draining: true,
            }),
            CpResponse::CatalogVersion(_)
        ));
        let slow = slow_disk::SlowDiskMonitor::default();
        let disk = disk_watermarks::DiskWatermarkMonitor::default();
        let up = BTreeSet::from([1, 2, 3, 4]);
        let t0 = MonoInstant(1_000_000_000);
        let t1 = MonoInstant(t0.0 + 1);
        for &id in &up {
            disk.record(NodeId(id), t0, disk_report_pct(40.0));
        }
        let choose = |now| {
            let selected = choose_rebalance_transfer(&slow, &disk, &state, &up, now).unwrap();
            RebalanceSelection::new(1, &state, selected)
        };
        let original = choose(t0);
        let plan = original.transfer.select(&state, &BTreeMap::new());
        assert_eq!(plan, moves(2, [1], []));

        // The same drain is still urgent, but its zero-copy target is now
        // excluded. Committing the old intent would block the valid copy to 3.
        disk.record(NodeId(2), t1, disk_report_pct(90.0));
        let current = choose(t1);
        assert_eq!(original.candidate, current.candidate);
        assert!(!eligible_new_targets(&state, &slow, &disk, &up, t1).contains(&plan.node));
        // Followers still replay the intent, and a live target cannot be cancelled.
        let mut replay = state.clone();
        assert!(matches!(
            replay.start_rebalance(state.catalog_version, plan.clone()),
            CpResponse::CatalogVersion(_)
        ));
        assert!(!replay.can_cancel_rebalance(&plan));
        assert!(original.confirmed_request(Some(current), plan).is_none());

        let next = choose(t1);
        let plan = next.transfer.select(&state, &BTreeMap::new());
        assert_eq!(plan, moves(3, [1], []));
        let request = next.confirmed_request(Some(choose(t1)), plan).unwrap();
        assert!(matches!(
            state.apply_request(request),
            CpResponse::CatalogVersion(_)
        ));
    }

    #[test]
    fn d1_drain_never_falls_back_to_critical_high_or_slow_targets() {
        let mut state = initial(3, 16);
        assert!(matches!(
            state.apply_request(CpRequest::SetNodeDrain {
                node_id: 1,
                draining: true,
            }),
            CpResponse::CatalogVersion(_)
        ));
        let empty = BTreeSet::new();
        let node2 = BTreeSet::from([2u64]);

        // Node 2 at critical watermark leaves only node 3 healthy (< 2 targets for RF=2).
        let chosen = Transfer::choose_with_constraints(&state, &empty, &empty, &node2, &node2);
        assert!(
            chosen.is_none(),
            "drain must not fall back onto critical-disk node 2: {chosen:?}"
        );

        // Node 2 at high watermark leaves only node 3 healthy (< 2 targets for RF=2).
        let chosen = Transfer::choose_with_constraints(&state, &empty, &empty, &node2, &empty);
        assert!(
            chosen.is_none(),
            "drain must not fall back onto high-disk node 2: {chosen:?}"
        );

        // Node 2 in slow-disk avoid set leaves only node 3 healthy (< 2 targets for RF=2).
        let chosen = Transfer::choose_with_constraints(&state, &empty, &node2, &empty, &empty);
        assert!(
            chosen.is_none(),
            "drain must not fall back onto avoided slow-disk node 2: {chosen:?}"
        );
    }

    #[test]
    fn d1_double_critical_and_unknown_disk_reports_block_unsafe_evacuation() {
        let mut state = initial(3, 16);
        assert!(matches!(
            state.apply_request(CpRequest::SetNodeDrain {
                node_id: 1,
                draining: true,
            }),
            CpResponse::CatalogVersion(_)
        ));
        let slow = slow_disk::SlowDiskMonitor::default();
        let live: BTreeSet<u64> = [1, 2, 3].into_iter().collect();
        let t0 = MonoInstant(10_000_000_000);

        // Both nodes 1 and 2 are critical (so critical_nodes() alone would return empty),
        // leaving only node 3 healthy: evacuation must refuse to place onto critical node 2.
        let both_crit = disk_watermarks::DiskWatermarkMonitor::default();
        both_crit.record(NodeId(1), t0, disk_report_pct(96.0));
        both_crit.record(NodeId(2), t0, disk_report_pct(96.0));
        both_crit.record(NodeId(3), t0, disk_report_pct(40.0));
        let chosen = choose_rebalance_transfer(&slow, &both_crit, &state, &live, t0);
        assert!(
            chosen.is_none(),
            "double-critical cluster must not evacuate draining node 1 onto critical node 2: {chosen:?}"
        );

        // Node 2 has no disk report (unknown watermark): must not treat unknown as safe target.
        let missing_report = disk_watermarks::DiskWatermarkMonitor::default();
        missing_report.record(NodeId(1), t0, disk_report_pct(40.0));
        missing_report.record(NodeId(3), t0, disk_report_pct(40.0));
        let chosen = choose_rebalance_transfer(&slow, &missing_report, &state, &live, t0);
        assert!(
            chosen.is_none(),
            "missing disk report on node 2 must defer evacuation instead of assuming safe: {chosen:?}"
        );

        // Node 2 report became stale (> 15s old): must not treat stale report as safe target.
        let stale_report = disk_watermarks::DiskWatermarkMonitor::default();
        stale_report.record(NodeId(1), t0, disk_report_pct(40.0));
        stale_report.record(NodeId(2), t0, disk_report_pct(40.0));
        stale_report.record(NodeId(3), t0, disk_report_pct(40.0));
        let t_stale = MonoInstant(t0.0 + 20_000_000_000);
        stale_report.record(NodeId(1), t_stale, disk_report_pct(40.0));
        stale_report.record(NodeId(3), t_stale, disk_report_pct(40.0));
        let chosen = choose_rebalance_transfer(&slow, &stale_report, &state, &live, t_stale);
        assert!(
            chosen.is_none(),
            "stale disk report on node 2 must defer evacuation instead of assuming safe: {chosen:?}"
        );
    }

    #[test]
    fn d1_four_node_cluster_with_two_healthy_targets_and_preflight_blocked_reason() {
        let mut state3 = initial(3, 16);
        let slow = slow_disk::SlowDiskMonitor::default();
        let disk = disk_watermarks::DiskWatermarkMonitor::default();
        let live3: BTreeSet<u64> = [1, 2, 3].into_iter().collect();
        let t0 = MonoInstant(10_000_000_000);
        disk.record(NodeId(1), t0, disk_report_pct(40.0));
        disk.record(NodeId(2), t0, disk_report_pct(96.0));
        disk.record(NodeId(3), t0, disk_report_pct(40.0));

        // Node 2 is already critical -> preflight rejects draining node 1 and names exclusions.
        let reason = drain_preflight_block(&state3, 1, &slow, &disk, &live3, t0)
            .expect("first drain of node 1 must be rejected while node 2 is critical");
        assert!(reason.contains("critical_disk={2}"), "{reason}");
        assert!(reason.contains("draining={1}"), "{reason}");

        // Order reversal: node 1 drained while node 2 was healthy, then node 2 crosses critical.
        disk.record(
            NodeId(2),
            MonoInstant(t0.0 + 1_000_000_000),
            disk_report_pct(40.0),
        );
        let t1 = MonoInstant(t0.0 + 1_000_000_000);
        assert!(drain_preflight_block(&state3, 1, &slow, &disk, &live3, t1).is_none());
        assert!(matches!(
            state3.apply_request(CpRequest::SetNodeDrain {
                node_id: 1,
                draining: true,
            }),
            CpResponse::CatalogVersion(_)
        ));
        // Repeat drain of node 1 remains idempotent even after node 2 goes critical.
        let t2 = MonoInstant(t1.0 + 1_000_000_000);
        disk.record(NodeId(1), t2, disk_report_pct(40.0));
        disk.record(NodeId(2), t2, disk_report_pct(96.0));
        disk.record(NodeId(3), t2, disk_report_pct(40.0));
        assert!(drain_preflight_block(&state3, 1, &slow, &disk, &live3, t2).is_none());
        let blocked = placement_blocked_reason(&state3, &slow, &disk, &live3, t2)
            .expect("drain + critical on 3-node cluster must expose blocked_reason");
        assert!(blocked.contains("draining={1}"), "{blocked}");
        assert!(blocked.contains("critical_disk={2}"), "{blocked}");
        assert!(choose_rebalance_transfer(&slow, &disk, &state3, &live3, t2).is_none());

        // Clearing disk pressure on node 2 clears blocked_reason and resumes drain.
        let t3 = MonoInstant(t2.0 + 1_000_000_000);
        disk.record(NodeId(1), t3, disk_report_pct(40.0));
        disk.record(NodeId(2), t3, disk_report_pct(40.0));
        disk.record(NodeId(3), t3, disk_report_pct(40.0));
        assert!(placement_blocked_reason(&state3, &slow, &disk, &live3, t3).is_none());
        let (transfer, ev_reason) = choose_rebalance_transfer(&slow, &disk, &state3, &live3, t3)
            .expect("evacuation resumes once 2 healthy targets exist");
        assert_eq!(ev_reason, EvacuationReason::Drain);
        assert!(transfer.to == 2 || transfer.to == 3);

        // 4-node cluster with node 1 draining and node 2 critical still has 2 healthy targets {3, 4}.
        let mut state4 = initial(4, 16);
        assert!(matches!(
            state4.apply_request(CpRequest::SetNodeDrain {
                node_id: 1,
                draining: true,
            }),
            CpResponse::CatalogVersion(_)
        ));
        let disk4 = disk_watermarks::DiskWatermarkMonitor::default();
        disk4.record(NodeId(1), t0, disk_report_pct(40.0));
        disk4.record(NodeId(2), t0, disk_report_pct(96.0));
        disk4.record(NodeId(3), t0, disk_report_pct(40.0));
        disk4.record(NodeId(4), t0, disk_report_pct(40.0));
        let live4: BTreeSet<u64> = [1, 2, 3, 4].into_iter().collect();
        assert!(placement_blocked_reason(&state4, &slow, &disk4, &live4, t0).is_none());
        let (t4, _) = choose_rebalance_transfer(&slow, &disk4, &state4, &live4, t0)
            .expect("4-node cluster with 2 healthy targets {3, 4} must still evacuate");
        assert!(t4.to == 3 || t4.to == 4);
    }

    #[test]
    fn high_watermark_refuses_new_placements_without_evacuating_existing() {
        let mut state = initial(4, 16);
        let empty = BTreeSet::new();
        let high = BTreeSet::from([1u64]);
        // Balanced cluster with node 1 at high watermark does not churn.
        assert!(Transfer::choose_with_constraints(&state, &empty, &empty, &high, &empty).is_none());

        // Skewed cluster where node 1 is at high watermark and has fewer tablets:
        // rebalancing must NOT place new tablets onto node 1.
        for tablet in state.tablets.values_mut() {
            tablet.primary = 2;
            tablet.secondary = Some(3);
        }
        // Give node 1 two existing tablets so we confirm it isn't evacuated either.
        let tids: Vec<u64> = state
            .tablets
            .values()
            .take(2)
            .map(|t| t.tablet_id)
            .collect();
        for tid in tids {
            let t = state.tablets.get_mut(&(0, tid)).unwrap();
            t.primary = 1;
            t.secondary = Some(2);
        }
        let loads = BTreeMap::new();
        for _ in 0..32 {
            let Some((transfer, reason)) =
                Transfer::choose_with_constraints(&state, &empty, &empty, &high, &empty)
            else {
                break;
            };
            assert_eq!(reason, EvacuationReason::None);
            assert_ne!(
                transfer.to, 1,
                "high-watermark node 1 must never receive new placements"
            );
            let plan = transfer.select(&state, &loads);
            let version = state.catalog_version;
            assert!(matches!(
                state.apply_request(CpRequest::BeginRebalance {
                    version,
                    plan: plan.clone(),
                }),
                CpResponse::CatalogVersion(_)
            ));
            for tablet in state.tablets.values_mut() {
                if plan.primaries.contains(&tablet.tablet_id) {
                    tablet.secondary = Some(tablet.primary);
                    tablet.primary = plan.node;
                } else if plan.secondaries.contains(&tablet.tablet_id) {
                    tablet.secondary = Some(plan.node);
                }
            }
            assert!(matches!(
                state.finish_expansion(plan.node),
                CpResponse::CatalogVersion(_)
            ));
        }
        // Node 1 kept its 2 existing primaries and received zero additional placements.
        let n1_pri = state.tablets.values().filter(|t| t.primary == 1).count();
        let n1_sec = state
            .tablets
            .values()
            .filter(|t| t.secondary == Some(1))
            .count();
        assert_eq!(n1_pri, 2);
        assert_eq!(n1_sec, 0);
    }

    #[test]
    fn node_drain_and_critical_disk_evacuate_completely_and_guard_rf2() {
        let mut state = initial(4, 16);
        // Draining nodes 4 and 3 succeeds (leaves 2 non-draining nodes: 1 and 2).
        assert!(matches!(
            state.apply_request(CpRequest::SetNodeDrain {
                node_id: 4,
                draining: true,
            }),
            CpResponse::CatalogVersion(_)
        ));
        assert!(matches!(
            state.apply_request(CpRequest::SetNodeDrain {
                node_id: 3,
                draining: true,
            }),
            CpResponse::CatalogVersion(_)
        ));
        // Draining a 3rd node (leaving only 1 non-draining) MUST fail closed.
        rejected(
            &state,
            CpRequest::SetNodeDrain {
                node_id: 2,
                draining: true,
            },
        );
        // Undrain node 3 and evacuate node 4 cleanly onto {1, 2, 3}.
        assert!(matches!(
            state.apply_request(CpRequest::SetNodeDrain {
                node_id: 3,
                draining: false,
            }),
            CpResponse::CatalogVersion(_)
        ));

        let empty = BTreeSet::new();
        let loads = BTreeMap::new();
        for _ in 0..32 {
            let Some((transfer, reason)) =
                Transfer::choose_with_constraints(&state, &empty, &empty, &empty, &empty)
            else {
                break;
            };
            assert_ne!(transfer.to, 4, "draining node 4 must never be a target");
            if state
                .tablets
                .values()
                .any(|t| t.primary == 4 || t.secondary == Some(4))
            {
                assert_eq!(reason, EvacuationReason::Drain);
            }
            let plan = transfer.select(&state, &loads);
            let version = state.catalog_version;
            assert!(matches!(
                state.apply_request(CpRequest::BeginRebalance {
                    version,
                    plan: plan.clone(),
                }),
                CpResponse::CatalogVersion(_)
            ));
            for tablet in state.tablets.values_mut() {
                if plan.primaries.contains(&tablet.tablet_id) {
                    tablet.secondary = Some(tablet.primary);
                    tablet.primary = plan.node;
                } else if plan.secondaries.contains(&tablet.tablet_id) {
                    tablet.secondary = Some(plan.node);
                }
            }
            assert!(matches!(
                state.finish_expansion(plan.node),
                CpResponse::CatalogVersion(_)
            ));
        }
        assert!(state
            .tablets
            .values()
            .all(|t| t.primary != 4 && t.secondary != Some(4)));
        assert!(
            Transfer::choose_with_constraints(&state, &empty, &empty, &empty, &empty).is_none()
        );

        // Now mark node 1 critical disk while node 4 is still draining: {2, 3} survive (2 nodes).
        let crit = BTreeSet::from([1u64]);
        for _ in 0..32 {
            let Some((transfer, reason)) =
                Transfer::choose_with_constraints(&state, &empty, &empty, &crit, &crit)
            else {
                break;
            };
            assert!(transfer.to == 2 || transfer.to == 3);
            if state
                .tablets
                .values()
                .any(|t| t.primary == 1 || t.secondary == Some(1))
            {
                assert_eq!(reason, EvacuationReason::CriticalDisk);
            }
            let plan = transfer.select(&state, &loads);
            let version = state.catalog_version;
            assert!(matches!(
                state.apply_request(CpRequest::BeginRebalance {
                    version,
                    plan: plan.clone(),
                }),
                CpResponse::CatalogVersion(_)
            ));
            for tablet in state.tablets.values_mut() {
                if plan.primaries.contains(&tablet.tablet_id) {
                    tablet.secondary = Some(tablet.primary);
                    tablet.primary = plan.node;
                } else if plan.secondaries.contains(&tablet.tablet_id) {
                    tablet.secondary = Some(plan.node);
                }
            }
            assert!(matches!(
                state.finish_expansion(plan.node),
                CpResponse::CatalogVersion(_)
            ));
        }
        assert!(state.tablets.values().all(|t| {
            (t.primary == 2 && t.secondary == Some(3)) || (t.primary == 3 && t.secondary == Some(2))
        }));
    }

    #[test]
    fn two_suspect_nodes_never_rebalance_tablets_back_onto_evacuated_slow_node() {
        let mut state = initial(3, 32);
        // Primary distribution 0/22/10, secondary distribution 0/10/22 (post-evacuation of node 1).
        for (idx, tablet) in state.tablets.values_mut().enumerate() {
            if idx < 22 {
                tablet.primary = 2;
                tablet.secondary = Some(3);
            } else {
                tablet.primary = 3;
                tablet.secondary = Some(2);
            }
        }

        let mon = slow_disk::SlowDiskMonitor::default();
        let mut r1 = slow_disk::SyncHealthReport::default();
        let mut r2 = slow_disk::SyncHealthReport::default();
        let mut r3 = slow_disk::SyncHealthReport::default();
        let record_node =
            |id: u64, rep: &mut slow_disk::SyncHealthReport, sec: u64, avg_ms: u64| {
                rep.sync_count += 10;
                rep.sync_sum_us += 10 * avg_ms * 1_000;
                mon.record(NodeId(id), MonoInstant(sec * 1_000_000_000), *rep);
            };

        for s in 1..=2 {
            record_node(1, &mut r1, s, 4);
            record_node(2, &mut r2, s, 4);
            record_node(3, &mut r3, s, 4);
        }
        // Node 1 becomes slow for 3 windows -> flagged suspect.
        for s in 3..=5 {
            record_node(1, &mut r1, s, 85);
            record_node(2, &mut r2, s, 4);
            record_node(3, &mut r3, s, 4);
        }
        let live: BTreeSet<u64> = [1, 2, 3].into_iter().collect();
        assert_eq!(
            mon.suspect_nodes(&live, MonoInstant(5_000_000_000)),
            BTreeSet::from([1])
        );
        // Node 1 is evacuated/idle; after its window stales (>8s), node 2 becomes slow
        // relative to healthy peer node 3 -> {1, 2} are both suspect.
        for s in 14..=16 {
            record_node(3, &mut r3, s, 4);
            record_node(2, &mut r2, s, 85);
        }
        let now = MonoInstant(16_000_000_000);
        let view = mon.evaluate(&live);
        assert!(
            view.evacuate.is_empty(),
            "RF=2 guard must clear evacuate set when {{1, 2}} are both suspect"
        );
        assert_eq!(
            view.avoid,
            BTreeSet::from([1, 2]),
            "avoid set must retain both suspect nodes"
        );

        let disk_watermarks = disk_watermarks::DiskWatermarkMonitor::default();
        for id in [1u64, 2, 3] {
            disk_watermarks.record(NodeId(id), now, disk_report_pct(40.0));
        }
        let chosen = choose_rebalance_transfer(&mon, &disk_watermarks, &state, &live, now);
        assert!(
            chosen.as_ref().is_none_or(|(t, _)| t.to != 1),
            "planner must never migrate tablets back onto suspect node 1: {chosen:?}"
        );
        assert!(
            chosen.is_none(),
            "planner must not rebalance while {{1, 2}} are both suspect: {chosen:?}"
        );
    }

    #[test]
    fn two_node_offline_peer_and_all_slow_preserve_no_evacuation_and_no_rebalance_to_suspect() {
        let disk_watermarks = disk_watermarks::DiskWatermarkMonitor::default();
        let mon = slow_disk::SlowDiskMonitor::default();
        let mut r1 = slow_disk::SyncHealthReport::default();
        let mut r2 = slow_disk::SyncHealthReport::default();
        let mut r3 = slow_disk::SyncHealthReport::default();
        let record_node =
            |id: u64, rep: &mut slow_disk::SyncHealthReport, sec: u64, avg_ms: u64| {
                rep.sync_count += 10;
                rep.sync_sum_us += 10 * avg_ms * 1_000;
                mon.record(NodeId(id), MonoInstant(sec * 1_000_000_000), *rep);
            };
        for s in 1..=2 {
            record_node(1, &mut r1, s, 4);
            record_node(2, &mut r2, s, 4);
            record_node(3, &mut r3, s, 4);
        }
        for s in 3..=5 {
            record_node(1, &mut r1, s, 85);
            record_node(2, &mut r2, s, 4);
            record_node(3, &mut r3, s, 4);
        }
        let now = MonoInstant(5_000_000_000);
        for id in [1u64, 2, 3] {
            disk_watermarks.record(NodeId(id), now, disk_report_pct(40.0));
        }

        // Two-node cluster skewed toward node 2 with node 1 suspect: must not evacuate and must
        // not rebalance primaries back onto suspect node 1.
        let mut two_node = initial(2, 16);
        for tablet in two_node.tablets.values_mut() {
            tablet.primary = 2;
            tablet.secondary = Some(1);
        }
        let up2: BTreeSet<u64> = [1, 2].into_iter().collect();
        assert!(choose_rebalance_transfer(&mon, &disk_watermarks, &two_node, &up2, now).is_none());

        // Three-node cluster with node 3 offline (`up = {1, 2}`) and node 1 suspect: must not
        // evacuate or migrate onto suspect node 1.
        let mut offline_three = initial(3, 16);
        offline_three.storage_nodes.insert(3, false);
        for tablet in offline_three.tablets.values_mut() {
            tablet.primary = 2;
            tablet.secondary = Some(1);
        }
        assert!(
            choose_rebalance_transfer(&mon, &disk_watermarks, &offline_three, &up2, now).is_none()
        );

        // Three nodes simultaneously slow: balanced cluster triggers no slow-disk migrations.
        let all_slow = slow_disk::SlowDiskMonitor::default();
        let mut a1 = slow_disk::SyncHealthReport::default();
        let mut a2 = slow_disk::SyncHealthReport::default();
        let mut a3 = slow_disk::SyncHealthReport::default();
        let rec_all = |id: u64, rep: &mut slow_disk::SyncHealthReport, sec: u64, avg_ms: u64| {
            rep.sync_count += 10;
            rep.sync_sum_us += 10 * avg_ms * 1_000;
            all_slow.record(NodeId(id), MonoInstant(sec * 1_000_000_000), *rep);
        };
        for s in 1..=5 {
            rec_all(1, &mut a1, s, 75);
            rec_all(2, &mut a2, s, 72);
            rec_all(3, &mut a3, s, 78);
        }
        let balanced3 = initial(3, 16);
        let up3: BTreeSet<u64> = [1, 2, 3].into_iter().collect();
        let all_view = all_slow.evaluate(&up3);
        assert!(all_view.evacuate.is_empty());
        assert!(all_view.avoid.is_empty());
        assert!(
            choose_rebalance_transfer(&all_slow, &disk_watermarks, &balanced3, &up3, now).is_none()
        );
    }
}
