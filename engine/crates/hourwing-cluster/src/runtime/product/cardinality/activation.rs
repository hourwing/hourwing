// SPDX-License-Identifier: Apache-2.0
//! Read-only A0 -> A1 migration preflight for one product and its shared namespace.
//!
//! A0 authorizes even untouched shards, before the first local bucket exists. Publishing a
//! policy makes its entire ceiling available to RPC 38, while missing overrides still fall
//! back to A0. Quota operations cannot be batched. Even an exact final match cannot prove
//! that every old primary stopped spending, drained reservations and carried its bucket
//! across the change without a second initial burst. There is deliberately no ready result,
//! publishable policy table, grant, boot credential or mutation in this module.

use super::scheduler::{from_cp_budget_key, from_cp_shard, to_cp_budget_key, to_cp_shard};
use super::*;
use crate::control_plane::quota_ledger::{
    CpQuotaAmounts, CpQuotaLedger, CpQuotaPolicyEntry, CpShardId, CpTransferParty,
};
use crate::version::supports_a1_quota_ledger;

mod local;
pub(crate) use local::{Charges, LocalShard};

// Diagnostic work limits only. Refuse oversized inputs instead of sampling or dropping a
// sibling, a dedicated group, or a pending transfer. Never enumerate individual series.
const MAX_SCOPE_TABLET_PAIRS: usize = 16_384;
const MAX_LEDGER_ROWS: usize = 16_384;

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) enum Gap {
    ClusterVersionTooOld,
    NoAtomicStaticHandoff,
    UnverifiedPrimaryDrain,
    UnverifiedBucketContinuity,
    UnverifiedClusterConfig,
    PartialPolicyView,
    MissingMinuteFloor,
    MissingPolicy,
    PolicyMismatch,
    UnaccountedStaticSlice,
    AllocationMismatch,
    NotInitialGeneration,
    InitialBurstAlreadyBound,
    PendingTransfer,
    StaleTransferPolicy,
    StaleOwnerOrGeneration,
    StaleLocalView,
    LocalSchedulingInProgress,
    LocalOverride,
    LocalTabletRenewals,
    LocalReservations,
    LocalAccountingMismatch,
}

/// A successful inspection returns evidence *against* switching. An error means even the
/// evidence could not be collected. Neither outcome authorizes changing write admission.
#[derive(Debug, PartialEq, Eq)]
pub(crate) struct BlockedActivation {
    pub catalog_version: u64,
    pub cluster_version: u16,
    pub policy_version: u64,
    pub quota_epoch: u64,
    pub min_effective_minute: Option<i64>,
    pub gaps: BTreeSet<Gap>,
    pub budgets: Vec<BudgetCheck>,
}

#[derive(Debug, PartialEq, Eq)]
pub(crate) struct BudgetCheck {
    pub policy: CpQuotaPolicyEntry,
    pub shards: BTreeMap<CpShardId, ShardCheck>,
    pub committed_policy: Option<CpQuotaAmounts>,
    pub issued: CpQuotaAmounts,
    /// Per-dimension sum of positive (A0 - issued) differences, computed per shard. A
    /// surplus on one primary cannot cover another's missing slice. Zero proves only
    /// numerical coverage, never an ownership handoff.
    pub unaccounted_static: CpQuotaAmounts,
    pub pending_from_idle: CpQuotaAmounts,
    /// Already included in issued. Never deduct a frozen donor twice.
    pub pending_from_shards: CpQuotaAmounts,
    /// What the A1 ledger alone reports. None of it is proven safe to lend.
    pub ledger_idle: CpQuotaAmounts,
    /// Includes unsettled reservations that outlived a local tablet generation.
    pub local_totals: Charges,
    pub gaps: BTreeSet<Gap>,
}

#[derive(Debug, PartialEq, Eq)]
pub(crate) struct ShardCheck {
    pub weight: u64,
    pub primary: NodeId,
    pub epoch: Epoch,
    pub static_grant: CpQuotaAmounts,
    pub issued: Option<CpQuotaAmounts>,
    pub generation: Option<u64>,
    /// None for a remote owner. A local, unmaterialized bucket still has its full A0 grant.
    pub local: Option<LocalShard>,
}

fn amounts(slice: ShardBudgetSlice) -> CpQuotaAmounts {
    CpQuotaAmounts {
        active: slice.max_active_series,
        burst: slice.new_series_burst,
        rate_per_hour: slice.max_new_series_per_hour,
    }
}

fn add(total: &mut CpQuotaAmounts, amount: CpQuotaAmounts) -> Result<(), String> {
    *total = total.checked_add(amount).ok_or("quota total overflow")?;
    Ok(())
}

/// Match reserve_with_labels_deferred, including built-ins, omitted limits and the tenant
/// default. Resolve identity from the committed directory, never by creating a missing route.
fn limits_for(
    card: &PrimaryCardinality,
    snapshot: &RoutingTableSnapshot,
    scope: ScopeId,
) -> Result<Vec<(BudgetKey, QuotaLimits)>, String> {
    let route = snapshot.resolve_route_key(scope);
    let name = if scope == ScopeId::DEFAULT {
        "default"
    } else {
        route.ok_or("missing committed quota route")?.as_str()
    };
    let limits = |map: &BTreeMap<String, CardinalityLimits>, key: &str| {
        map.get(key)
            .copied()
            .unwrap_or_default()
            .apply(card.defaults())
    };
    let mut keys = vec![(BudgetKey::Scope(scope), limits(&card.config().scopes, name))];
    if let Some(route) = route.filter(|key| !key.is_reserved_system_namespace()) {
        let ns = route.namespace();
        keys.push((
            BudgetKey::Namespace(ns.into()),
            limits(&card.config().tenants, ns),
        ));
    }
    Ok(keys)
}

fn members<'a>(snapshot: &'a RoutingTableSnapshot, key: &'a BudgetKey) -> &'a [ScopeId] {
    match key {
        BudgetKey::Scope(scope) => std::slice::from_ref(scope),
        BudgetKey::Namespace(ns) => snapshot.scopes_in_namespace(ns),
    }
}

impl BudgetCheck {
    fn plan(
        snapshot: &RoutingTableSnapshot,
        key: &BudgetKey,
        limits: QuotaLimits,
    ) -> Result<Self, String> {
        let policy = CpQuotaPolicyEntry {
            key: to_cp_budget_key(key),
            limits: CpQuotaAmounts {
                active: limits.max_active_series,
                burst: limits.new_series_burst,
                rate_per_hour: limits.max_new_series_per_hour,
            },
        };
        if !policy.limits.rate_requires_burst_ok() {
            return Err(format!("positive rate with zero burst for {key:?}"));
        }

        // Bound the namespace expansion *before* asking the router to enumerate it.
        let scopes = members(snapshot, key);
        if scopes.is_empty() || scopes.len() > MAX_SCOPE_TABLET_PAIRS {
            return Err("missing or oversized quota scope set".into());
        }
        let mut groups = BTreeSet::new();
        if matches!(key, BudgetKey::Namespace(_))
            && snapshot.group_topology(ScopeGroupId::SHARED).is_ok()
        {
            groups.insert(ScopeGroupId::SHARED);
        }
        for &scope in scopes {
            match snapshot.scope_placement(scope).map_err(|e| e.to_string())? {
                ScopePlacement::Shared { .. } => {
                    groups.insert(ScopeGroupId::SHARED);
                }
                ScopePlacement::Dedicated { group_id } => {
                    groups.insert(group_id);
                }
                ScopePlacement::Promoted(p) => {
                    groups.insert(ScopeGroupId::SHARED);
                    if matches!(key, BudgetKey::Namespace(_)) {
                        groups.insert(p.new_group);
                    }
                }
            }
        }
        let mut routes = BTreeMap::new();
        for group in groups {
            let topology = snapshot.group_topology(group).map_err(|e| e.to_string())?;
            if routes.len() + topology.tablets().len() > MAX_SCOPE_TABLET_PAIRS / scopes.len() {
                return Err("quota scope/tablet expansion exceeds preflight bound".into());
            }
            for route in topology.tablets() {
                routes.insert((group, route.tablet_id), route);
            }
        }
        // Use exactly the A0 reachability rule, including the old group during promotion.
        let reachable = match key {
            BudgetKey::Scope(scope) => {
                snapshot.reachable_tablets_for_scope_with_promoted(*scope, false)
            }
            BudgetKey::Namespace(ns) => snapshot.reachable_tablets_for_namespace(ns),
        }
        .map_err(|e| e.to_string())?;
        let weights: Vec<_> = reachable.into_iter().map(|(g, t, w)| ((g, t), w)).collect();
        let slices = allocate_cluster_shard_budgets(limits, &weights);
        let mut total = CpQuotaAmounts::default();
        let mut shards = BTreeMap::new();
        for ((scope_group, tablet_id), weight) in weights {
            let target = (scope_group, tablet_id);
            let route = routes
                .get(&target)
                .ok_or("missing reachable quota tablet")?;
            let static_grant = amounts(*slices.get(&target).ok_or("missing A0 slice")?);
            add(&mut total, static_grant)?;
            let shard = to_cp_shard(ShardTarget {
                scope_group,
                tablet_id,
            });
            shards.insert(
                shard,
                ShardCheck {
                    weight,
                    primary: route.primary.node_id,
                    epoch: route.epoch,
                    static_grant,
                    issued: None,
                    generation: None,
                    local: None,
                },
            );
        }
        if shards.is_empty() || total != policy.limits {
            return Err(format!("A0 slices do not conserve {key:?}"));
        }
        Ok(Self {
            policy,
            shards,
            committed_policy: None,
            issued: CpQuotaAmounts::default(),
            unaccounted_static: CpQuotaAmounts::default(),
            pending_from_idle: CpQuotaAmounts::default(),
            pending_from_shards: CpQuotaAmounts::default(),
            ledger_idle: CpQuotaAmounts::default(),
            local_totals: Charges::default(),
            gaps: BTreeSet::new(),
        })
    }

    fn compare_ledger(&mut self, ledger: &CpQuotaLedger) -> Result<(), String> {
        let key = &self.policy.key;
        self.committed_policy = ledger.policy_for(key);
        if ledger.policy_version == 0 || self.committed_policy.is_none() {
            self.gaps.insert(Gap::MissingPolicy);
        } else if self.committed_policy != Some(self.policy.limits) {
            self.gaps.insert(Gap::PolicyMismatch);
        }
        for a in ledger.allocations.iter().filter(|a| &a.key == key) {
            add(&mut self.issued, a.issued)?;
            let Some(shard) = self.shards.get_mut(&a.shard) else {
                self.gaps.insert(Gap::AllocationMismatch);
                continue;
            };
            if shard.issued.replace(a.issued).is_some() {
                return Err("duplicate committed quota slice".into());
            }
            shard.generation = Some(a.generation);
            if a.issued != shard.static_grant {
                self.gaps.insert(Gap::AllocationMismatch);
            }
            if a.generation != 1 {
                self.gaps.insert(Gap::NotInitialGeneration);
            }
            if a.initial_grant_boot_id.is_some() {
                self.gaps.insert(Gap::InitialBurstAlreadyBound);
            }
        }
        for shard in self.shards.values() {
            add(
                &mut self.unaccounted_static,
                shard
                    .static_grant
                    .saturating_sub(shard.issued.unwrap_or_default()),
            )?;
        }
        if !self.unaccounted_static.is_zero() {
            self.gaps.insert(Gap::UnaccountedStaticSlice);
        }
        for tx in ledger.pending_transfers.iter().filter(|tx| &tx.key == key) {
            self.gaps.insert(Gap::PendingTransfer);
            if tx.policy_version != ledger.policy_version {
                self.gaps.insert(Gap::StaleTransferPolicy);
            }
            if !self.shards.contains_key(&tx.to) {
                self.gaps.insert(Gap::StaleOwnerOrGeneration);
            }
            match tx.from {
                CpTransferParty::IdlePool => add(&mut self.pending_from_idle, tx.amount)?,
                CpTransferParty::Shard(src) => {
                    add(&mut self.pending_from_shards, tx.amount)?;
                    let valid = self.shards.get(&src).is_some_and(|s| {
                        s.epoch.0 == tx.source_owner_epoch
                            && s.generation == Some(tx.expected_source_generation)
                            && s.issued.is_some_and(|issued| tx.amount.le_all(issued))
                    });
                    if !valid {
                        self.gaps.insert(Gap::StaleOwnerOrGeneration);
                    }
                }
            }
        }
        self.ledger_idle = ledger.idle_for(key);
        // idle_for saturates. Check the exact sums too, especially across a policy shrink.
        let mut accounted = self.issued;
        add(&mut accounted, self.pending_from_idle)?;
        add(&mut accounted, self.ledger_idle)?;
        if accounted != self.committed_policy.unwrap_or_default()
            || !accounted.le_all(self.policy.limits)
        {
            self.gaps.insert(Gap::AllocationMismatch);
        }
        Ok(())
    }
}

fn inspect(
    state: &RwLock<PrimaryCardinality>,
    snapshot: &RoutingTableSnapshot,
    scope: ScopeId,
    node: NodeId,
    cluster_version: u16,
    ledger: Option<&CpQuotaLedger>,
) -> Result<BlockedActivation, String> {
    let empty = CpQuotaLedger::default();
    let ledger = ledger.unwrap_or(&empty);
    if ledger.policies.len() + ledger.allocations.len() + ledger.pending_transfers.len()
        > MAX_LEDGER_ROWS
    {
        return Err("quota ledger exceeds preflight bound".into());
    }
    let mut gaps = BTreeSet::from([
        Gap::NoAtomicStaticHandoff,
        Gap::UnverifiedPrimaryDrain,
        Gap::UnverifiedBucketContinuity,
        Gap::UnverifiedClusterConfig,
        Gap::PartialPolicyView,
    ]);
    if !supports_a1_quota_ledger(cluster_version) {
        gaps.insert(Gap::ClusterVersionTooOld);
    }
    if ledger.min_effective_minute.is_none() {
        gaps.insert(Gap::MissingMinuteFloor);
    }
    let read = || state.try_read().ok_or("cardinality busy");
    let keys = {
        let card = read()?;
        limits_for(&card, snapshot, scope)?
    };
    let mut budgets = Vec::with_capacity(keys.len());
    for (key, limits) in &keys {
        let mut check = BudgetCheck::plan(snapshot, key, *limits)?;
        check.compare_ledger(ledger)?;
        budgets.push(check);
    }
    let card = read()?;
    if card.a1_state.policy_version != ledger.policy_version
        || card.a1_state.quota_epoch != ledger.quota_epoch
        || card.a1_state.active_cluster_version != cluster_version
        || card.a1_state.min_effective_minute != ledger.min_effective_minute
        || card.a1_state.needs_ledger_reconcile
    {
        gaps.insert(Gap::StaleLocalView);
    }
    if !card.a1_state.frozen_outgoing.is_empty() || !card.a1_state.borrow_queue.is_empty() {
        gaps.insert(Gap::LocalSchedulingInProgress);
    }
    for check in &mut budgets {
        check.observe_local(&card, snapshot, node)?;
    }
    Ok(BlockedActivation {
        catalog_version: snapshot.catalog_version(),
        cluster_version,
        policy_version: ledger.policy_version,
        quota_epoch: ledger.quota_epoch,
        min_effective_minute: ledger.min_effective_minute,
        gaps,
        budgets,
    })
}

impl ClusterRuntime {
    /// Explicit, leader-local diagnostic only. Never called by maintenance or write admission.
    /// Even a stable pair of reads cannot fence existing writers or authorize publication.
    #[allow(dead_code)]
    pub(crate) fn product_quota_activation_preflight(
        &self,
        control: &crate::control_plane::socket::SocketControlPlane,
        scope: ScopeId,
    ) -> Result<BlockedActivation, String> {
        let product = self.product().map_err(|e| e.message)?;
        let (id, node) = self.product_node().map_err(|e| e.message)?;
        if !std::ptr::addr_eq(self.control_plane.as_ref(), control)
            || control.current_leader() != Some(id.0)
        {
            return Err("quota preflight requires this storage node's Raft leader".into());
        }
        let routing = || {
            control
                .current_routing_snapshot(self.clock.now())
                .map_err(|e| e.to_string())
        };
        let committed = || {
            control
                .read_quota_ledger_linearizable()
                .map_err(|e| e.to_string())
        };
        let snapshot = routing()?;
        let (version, ledger) = committed()?;
        let mut report = inspect(
            &product.cardinality,
            &snapshot,
            scope,
            id,
            version,
            ledger.as_ref(),
        )?;
        report.check_local_fences(&snapshot, id, &node.fences);
        if routing()?.catalog_version() != snapshot.catalog_version()
            || committed()? != (version, ledger)
            || control.current_leader() != Some(id.0)
        {
            return Err("leadership, routing or quota ledger changed during preflight".into());
        }
        Ok(report)
    }
}

#[cfg(test)]
mod tests;
