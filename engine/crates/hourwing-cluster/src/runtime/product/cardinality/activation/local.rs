// SPDX-License-Identifier: Apache-2.0

use super::*;

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct Charges {
    pub active: u64,
    pub held_expiry: u64,
    pub pending_active: u64,
    pub pending_new: u64,
}

impl Charges {
    fn add(&mut self, other: Self) -> Result<(), String> {
        let sum = |a: u64, b| a.checked_add(b).ok_or("local quota charge overflow");
        self.active = sum(self.active, other.active)?;
        self.held_expiry = sum(self.held_expiry, other.held_expiry)?;
        self.pending_active = sum(self.pending_active, other.pending_active)?;
        self.pending_new = sum(self.pending_new, other.pending_new)?;
        Ok(())
    }

    fn in_flight(self) -> bool {
        self.held_expiry != 0 || self.pending_active != 0 || self.pending_new != 0
    }
}

#[derive(Debug, Default, PartialEq, Eq)]
pub(crate) struct LocalShard {
    pub charges: Charges,
    /// The next admission consults the override even when there is no bucket yet.
    pub override_slice: Option<CpQuotaAmounts>,
    pub materialized: Option<CpQuotaAmounts>,
    /// Token hold and pending_new measure the same reservations. Never add them together.
    pub held_tokens: u64,
    /// Preview at the last monotonic write timestamp, without refilling or settling.
    pub free_burst_units: Option<u128>,
}

impl BudgetCheck {
    pub(super) fn observe_local(
        &mut self,
        card: &PrimaryCardinality,
        snapshot: &RoutingTableSnapshot,
        node: NodeId,
    ) -> Result<(), String> {
        let key = from_cp_budget_key(&self.policy.key);
        let current = members(snapshot, &key);
        let mut scopes = std::borrow::Cow::Borrowed(current);
        // Match ensure_shard_ledger_entry after a cross-namespace rename. The old local
        // mapping can still hold charges even though the directory moved the product.
        if let BudgetKey::Namespace(ns) = &key {
            if card.scope_to_namespace.capacity() > MAX_SCOPE_TABLET_PAIRS {
                return Err("namespace cache exceeds preflight bound".into());
            }
            for (&scope, cached) in &card.scope_to_namespace {
                if cached == ns && current.binary_search(&scope).is_err() {
                    if scopes.len() >= MAX_SCOPE_TABLET_PAIRS / self.shards.len() {
                        return Err("cached membership exceeds preflight bound".into());
                    }
                    scopes.to_mut().push(scope);
                    self.gaps.insert(Gap::StaleLocalView);
                }
            }
        }
        // Independent totals include recovered identities and stale in-flight groups even
        // before a first reservation materializes a bucket, or after forget_tablets.
        for scope in scopes.iter() {
            let pending = card
                .in_flight_by_scope
                .get(scope)
                .copied()
                .unwrap_or_default();
            self.local_totals.add(Charges {
                active: card.active_by_scope.get(scope).copied().unwrap_or(0),
                held_expiry: card.held_expiry_by_scope.get(scope).copied().unwrap_or(0),
                pending_active: pending.active,
                pending_new: pending.new,
            })?;
            if let BudgetKey::Namespace(ns) = &key {
                if card
                    .scope_to_namespace
                    .get(scope)
                    .is_some_and(|old| old != ns)
                {
                    self.gaps.insert(Gap::StaleLocalView);
                }
            }
        }
        let mut observed = Charges::default();
        for (&shard, check) in &mut self.shards {
            let target = from_cp_shard(shard);
            let id = (key.clone(), target);
            let override_slice = card.a1_shard_overrides.get(&id).copied().map(amounts);
            if override_slice.is_some() {
                self.gaps.insert(Gap::LocalOverride);
            }
            let entry = card.shard_ledger.get(&id);
            if check.primary != node {
                if entry.is_some() || override_slice.is_some() {
                    self.gaps.insert(Gap::StaleOwnerOrGeneration);
                }
                continue;
            }
            let mut local = LocalShard {
                override_slice,
                ..Default::default()
            };
            if let Some(tablet) = card.tablets.get(&target.tablet_id) {
                if tablet.scope_group != target.scope_group {
                    self.gaps.insert(Gap::StaleOwnerOrGeneration);
                }
                if !tablet.pinned_renewals.is_empty() {
                    self.gaps.insert(Gap::LocalTabletRenewals);
                }
                for scope in scopes.iter() {
                    local.charges.add(Charges {
                        active: tablet.scopes.get(scope).copied().unwrap_or(0),
                        held_expiry: tablet.held_expiry_by_scope.get(scope).copied().unwrap_or(0),
                        ..Charges::default()
                    })?;
                }
            }
            if let Some(e) = entry {
                // A0 seeds the tablet generation. Reconciliation installs the allocation
                // generation instead. Neither generation alone is a primary epoch.
                let generation = if override_slice.is_some() {
                    check.generation
                } else {
                    Some(*card.tablet_generations.get(&target.tablet_id).unwrap_or(&0))
                };
                if generation != Some(e.generation)
                    || (e.owner_epoch != 0 && e.owner_epoch != check.epoch.0)
                {
                    self.gaps.insert(Gap::StaleOwnerOrGeneration);
                }
                let issued = CpQuotaAmounts {
                    active: e.issued_active,
                    burst: e.issued_burst,
                    rate_per_hour: e.issued_rate_per_hour,
                };
                local.materialized = Some(issued);
                local.held_tokens = e.bucket.held_tokens();
                local.free_burst_units = Some(e.bucket.preview_refilled_units(card.last_mono_now));
                local.charges.pending_active = e.pending_active;
                local.charges.pending_new = e.pending_new;
                if issued != override_slice.unwrap_or(check.static_grant)
                    || local.charges.active != e.active
                    || local.charges.held_expiry != e.held_expiry
                    || local.held_tokens != e.pending_new
                    || e.bucket.burst_capacity() != issued.burst
                    || e.bucket.rate_per_window() != issued.rate_per_hour
                {
                    self.gaps.insert(Gap::LocalAccountingMismatch);
                }
            }
            let c = local.charges;
            if u128::from(c.active) + u128::from(c.held_expiry) + u128::from(c.pending_active)
                > u128::from(check.static_grant.active)
                || local.held_tokens > check.static_grant.burst
            {
                self.gaps.insert(Gap::LocalAccountingMismatch);
            }
            observed.add(c)?;
            check.local = Some(local);
        }
        if observed != self.local_totals {
            self.gaps.insert(Gap::LocalAccountingMismatch);
        }
        if observed.in_flight() || self.local_totals.in_flight() {
            self.gaps.insert(Gap::LocalReservations);
        }
        Ok(())
    }
}

impl BlockedActivation {
    pub(super) fn check_local_fences(
        &mut self,
        snapshot: &RoutingTableSnapshot,
        node: NodeId,
        fences: &TabletFenceSnapshot,
    ) {
        for check in &mut self.budgets {
            for (&id, shard) in &check.shards {
                let target = from_cp_shard(id);
                let fence = fences.get(target.tablet_id);
                let matches = if shard.primary == node {
                    fence.is_some_and(|f| {
                        f.scope_group == target.scope_group
                            && active_primary_fields(
                                snapshot,
                                f.scope_group,
                                node,
                                f.tablet_id,
                                f.slot_range,
                                f.role,
                                f.installed_epoch,
                                f.fenced_epoch,
                            )
                            .is_some()
                    })
                } else {
                    fence.is_none_or(|f| f.role != TabletRole::Primary)
                };
                if !matches {
                    check.gaps.insert(Gap::StaleOwnerOrGeneration);
                }
            }
        }
    }
}
