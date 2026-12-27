// SPDX-License-Identifier: Apache-2.0
//! Approved A1 internal quota scheduling protocol (RPC 38, storage-node only), bounded async
//! borrow coalescing, local shrink-and-drain state machine, and restart/failover recovery
//! (W8 Step 11).
//!
//! ### Concurrency & Fault-Safety Guarantees
//! - Write threads holding `cardinality` or `pool` locks NEVER wait on network I/O; they only
//!   push bounded, coalesced demand hints into [`AsyncBorrowQueue`].
//! - Two-phase transfer safety: `BeginTransfer` -> local shrink & drain on source primary ->
//!   `FreezeAck` bound to `(tx_id, boot_id, generation, actual_frozen)` -> `CommitTransfer`.
//!   Source NEVER unfreezes until Raft explicitly commits `AbortTransfer`.
//! - Partitioned or unreachable peers never have active allocations reclaimed by lease timeout.
//! - Restart and primary takeover linearly read the committed A1 ledger, retain any pending
//!   outgoing freezes, freeze positive increments if recovered `active > spendable`, and
//!   initialize buckets EMPTY (no free restart/takeover burst; only a brand-new policy's first
//!   generation bound to `local_boot_id` starts full).

use super::{BudgetKey, PrimaryCardinality, ShardTarget, EXPIRY_BUCKET_MS, ONE_HOUR_MS};
use crate::control_plane::quota_ledger::{
    CpBudgetKey, CpQuotaAmounts, CpQuotaLedger, CpShardId, CpTransferParty, QuotaLedgerCommand,
    QuotaLedgerReply,
};
use crate::version::{supports_a1_quota_ledger, A1_QUOTA_CLUSTER_VERSION};
use hashbrown::HashMap as FastHashMap;
use hourwing_router::{HeldTokenBucket, ShardBudgetSlice};
use hourwing_tablet_contract::{MonoMillis, ScopeGroupId, ScopeId, TabletId};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};

/// Bounded capacity of coalesced background borrow demands queued from the write path.
pub(crate) const MAX_QUEUED_BORROWS: usize = 256;

/// Storage-node-only RPC 38 (`peer_rpc::QUOTA_SCHEDULE`) request payload.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) enum QuotaScheduleRequest {
    /// Linearizable read of the committed A1 quota ledger from the Raft leader.
    ReadLedger,
    /// Coalesced background borrow request from a hot primary shard to the Raft leader.
    RequestBorrow {
        policy_version: u64,
        key: CpBudgetKey,
        to: CpShardId,
        owner_epoch: u64,
        requested: CpQuotaAmounts,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        boot_id: Option<String>,
    },
    /// Leader-to-source freeze directive after `BeginTransfer` commits in Raft.
    FreezeSource {
        tx_id: u64,
        policy_version: u64,
        key: CpBudgetKey,
        shard: CpShardId,
        owner_epoch: u64,
        expected_generation: u64,
        requested: CpQuotaAmounts,
    },
    /// Leader-to-source unfreeze directive sent ONLY after Raft commits `AbortTransfer`.
    UnfreezeSource {
        tx_id: u64,
        key: CpBudgetKey,
        shard: CpShardId,
    },
    /// Storage node returns locally-frozen idle surplus back to the cluster idle reserve.
    ReturnIdle {
        policy_version: u64,
        key: CpBudgetKey,
        from: CpShardId,
        expected_generation: u64,
        amount: CpQuotaAmounts,
    },
}

/// Storage-node-only RPC 38 (`peer_rpc::QUOTA_SCHEDULE`) response payload.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) enum QuotaScheduleResponse {
    LedgerSnapshot {
        cluster_version: u16,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        ledger: Option<CpQuotaLedger>,
    },
    BorrowGranted {
        shard: CpShardId,
        issued: CpQuotaAmounts,
        generation: u64,
        quota_epoch: u64,
    },
    BorrowDeferred {
        tx_id: Option<u64>,
        reason: String,
    },
    FreezeAck {
        tx_id: u64,
        boot_id: String,
        generation: u64,
        actual_frozen: CpQuotaAmounts,
    },
    FreezeDraining {
        tx_id: u64,
        pending_active: u64,
        pending_new: u64,
    },
    Unfrozen {
        tx_id: u64,
    },
    Returned {
        shard: CpShardId,
        issued: CpQuotaAmounts,
        generation: u64,
        quota_epoch: u64,
    },
    Rejected {
        reason: String,
    },
}

/// Locally tracked frozen outgoing transfer on a donor primary.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct LocalFrozenTransfer {
    pub tx_id: u64,
    pub key: BudgetKey,
    pub target: ShardTarget,
    pub generation: u64,
    pub frozen: CpQuotaAmounts,
}

/// Bounded demand coalescer populated non-blockingly by write threads and drained by background
/// maintenance completely off `cardinality`/`pool` locks.
#[derive(Default)]
pub(crate) struct AsyncBorrowQueue {
    demands: BTreeMap<(BudgetKey, ShardTarget), CpQuotaAmounts>,
}

impl AsyncBorrowQueue {
    #[allow(dead_code)]
    #[inline]
    pub(crate) fn is_empty(&self) -> bool {
        self.demands.is_empty()
    }

    #[cfg(test)]
    #[inline]
    pub(crate) fn len(&self) -> usize {
        self.demands.len()
    }

    /// Coalesces a borrow demand for `(key, target)` in O(log N) without blocking or network I/O.
    pub(crate) fn enqueue(&mut self, key: BudgetKey, target: ShardTarget, want: CpQuotaAmounts) {
        if want.is_zero() {
            return;
        }
        let composite = (key, target);
        if let Some(existing) = self.demands.get_mut(&composite) {
            existing.active = existing.active.max(want.active);
            existing.burst = existing.burst.max(want.burst);
            existing.rate_per_hour = existing.rate_per_hour.max(want.rate_per_hour);
            return;
        }
        if self.demands.len() >= MAX_QUEUED_BORROWS {
            return;
        }
        self.demands.insert(composite, want);
    }

    /// Drains up to `max_items` coalesced borrow demands for off-lock RPC 38 dispatch.
    pub(crate) fn drain_batch(
        &mut self,
        max_items: usize,
    ) -> Vec<(BudgetKey, ShardTarget, CpQuotaAmounts)> {
        let mut out = Vec::with_capacity(max_items.min(self.demands.len()));
        while out.len() < max_items {
            let Some(((key, target), want)) = self.demands.pop_first() else {
                break;
            };
            out.push((key, target, want));
        }
        out
    }
}

/// Per-node local custody state for A1 dynamic quota scheduling.
pub(crate) struct LocalA1State {
    pub local_boot_id: String,
    pub active_cluster_version: u16,
    pub policy_version: u64,
    pub quota_epoch: u64,
    /// Committed cluster-wide monotonic minute lower bound restricting earliest quota capacity release.
    pub min_effective_minute: Option<i64>,
    /// Set on startup or tablet promotion so maintenance linearly reads the committed ledger.
    pub needs_ledger_reconcile: bool,
    /// Locally frozen outgoing transfers (retained until Raft commits or explicitly aborts `tx_id`).
    pub frozen_outgoing: FastHashMap<u64, LocalFrozenTransfer>,
    /// Bounded coalesced borrow queue fed by write threads with zero network wait.
    pub borrow_queue: AsyncBorrowQueue,
}

impl Default for LocalA1State {
    fn default() -> Self {
        Self {
            local_boot_id: format!("boot-{}", std::process::id()),
            active_cluster_version: 1,
            policy_version: 0,
            quota_epoch: 0,
            min_effective_minute: None,
            needs_ledger_reconcile: false,
            frozen_outgoing: FastHashMap::new(),
            borrow_queue: AsyncBorrowQueue::default(),
        }
    }
}

impl LocalA1State {
    #[inline]
    pub(crate) fn is_active(&self) -> bool {
        supports_a1_quota_ledger(self.active_cluster_version)
    }

    /// Effective quota-release cutoff timestamp in ms when a cluster monotonic minute lower bound
    /// is committed; prevents local fast/rolled-back clocks from releasing capacity early.
    #[inline]
    pub(crate) fn effective_release_wall_ms(&self, local_wall_ms: i64) -> i64 {
        match self.min_effective_minute {
            Some(floor_min) => local_wall_ms.min(floor_min.saturating_mul(EXPIRY_BUCKET_MS)),
            None => local_wall_ms,
        }
    }
}

#[inline]
pub(crate) fn to_cp_budget_key(key: &BudgetKey) -> CpBudgetKey {
    match key {
        BudgetKey::Scope(s) => CpBudgetKey::Scope(s.0),
        BudgetKey::Namespace(ns) => CpBudgetKey::Namespace(ns.to_string()),
    }
}

#[inline]
pub(crate) fn from_cp_budget_key(key: &CpBudgetKey) -> BudgetKey {
    match key {
        CpBudgetKey::Scope(s) => BudgetKey::Scope(ScopeId(*s)),
        CpBudgetKey::Namespace(ns) => BudgetKey::Namespace(ns.as_str().into()),
    }
}

#[inline]
pub(crate) fn to_cp_shard(target: ShardTarget) -> CpShardId {
    CpShardId {
        scope_group: target.scope_group.0,
        tablet_id: target.tablet_id.0,
    }
}

#[inline]
pub(crate) fn from_cp_shard(shard: CpShardId) -> ShardTarget {
    ShardTarget {
        scope_group: ScopeGroupId(shard.scope_group),
        tablet_id: TabletId(shard.tablet_id),
    }
}

#[inline]
pub(crate) fn amounts_to_slice(a: CpQuotaAmounts) -> ShardBudgetSlice {
    ShardBudgetSlice {
        max_active_series: a.active,
        new_series_burst: a.burst,
        max_new_series_per_hour: a.rate_per_hour,
    }
}

/// Pure donor selection helper for leader-side A1 scheduling:
/// 1. First attempts to satisfy `requested` directly from the cluster idle pool (`IdlePool`);
/// 2. Otherwise searches reachable peer shards (excluding `to` and any unreachable/partitioned
///    or already-pending-transfer shards) for the donor with largest surplus.
pub(crate) fn select_borrow_plan(
    ledger: &CpQuotaLedger,
    key: &CpBudgetKey,
    to: CpShardId,
    requested: CpQuotaAmounts,
    reachable_donors: &BTreeSet<CpShardId>,
) -> Option<(CpTransferParty, u64, CpQuotaAmounts)> {
    if requested.is_zero() {
        return None;
    }
    let idle = ledger.idle_for(key);
    let from_idle = CpQuotaAmounts {
        active: requested.active.min(idle.active),
        burst: requested.burst.min(idle.burst),
        rate_per_hour: requested.rate_per_hour.min(idle.rate_per_hour),
    };
    let from_idle = if from_idle.burst == 0 && from_idle.rate_per_hour > 0 {
        // Cannot allocate rate without burst unless target already has burst > 0.
        let target_has_burst = ledger
            .allocation_for(key, to)
            .is_some_and(|a| a.issued.burst > 0);
        if target_has_burst {
            from_idle
        } else {
            CpQuotaAmounts {
                rate_per_hour: 0,
                ..from_idle
            }
        }
    } else {
        from_idle
    };
    if !from_idle.is_zero() {
        return Some((CpTransferParty::IdlePool, 0, from_idle));
    }

    // No idle capacity left: find a reachable donor shard with surplus and no pending outgoing tx.
    // Partitioned/unreachable peers are strictly excluded (never reclaim active quota on timeout!).
    let mut best: Option<(CpShardId, u64, CpQuotaAmounts)> = None;
    for alloc in &ledger.allocations {
        if &alloc.key != key || alloc.shard == to || !reachable_donors.contains(&alloc.shard) {
            continue;
        }
        let has_pending = ledger
            .pending_transfers
            .iter()
            .any(|tx| &tx.key == key && tx.from == CpTransferParty::Shard(alloc.shard));
        if has_pending {
            continue;
        }
        let offer_active = requested.active.min(alloc.issued.active);
        let offer_burst = requested.burst.min(alloc.issued.burst);
        let rem_burst = alloc.issued.burst.saturating_sub(offer_burst);
        let offer_rate = if rem_burst == 0 {
            // If taking all donor burst, must also take all donor rate so donor satisfies b=0 => r=0.
            alloc.issued.rate_per_hour
        } else {
            requested.rate_per_hour.min(alloc.issued.rate_per_hour)
        };
        let offer = CpQuotaAmounts {
            active: offer_active,
            burst: offer_burst,
            rate_per_hour: offer_rate,
        };
        if offer.is_zero() {
            continue;
        }
        let score = offer.active.saturating_add(offer.burst);
        let better = best
            .as_ref()
            .is_none_or(|(_, _, prev)| score > prev.active.saturating_add(prev.burst));
        if better {
            best = Some((alloc.shard, alloc.generation, offer));
        }
    }
    best.map(|(shard, generation, offer)| (CpTransferParty::Shard(shard), generation, offer))
}

impl PrimaryCardinality {
    /// Sets this storage process's unique boot generation ID for one-time A1 initial burst binding.
    pub(crate) fn set_boot_id(&mut self, boot_id: String) {
        self.a1_state.local_boot_id = boot_id;
    }

    /// Called on primary tablet promotion (`repair.rs::install_primaries`): resets promoted shard
    /// token buckets to EMPTY at `now` (never granting a free takeover burst) and triggers a
    /// linearizable A1 ledger read on the next maintenance step.
    pub(crate) fn on_tablets_promoted(&mut self, promoted: &BTreeSet<TabletId>, now: MonoMillis) {
        if promoted.is_empty() {
            return;
        }
        let now = self.note_mono_now(now);
        // Product and namespace buckets are allocated lazily on the first reservation.
        for &tablet in promoted {
            self.promoted_at.insert(tablet, now);
        }
        for ((_, target), entry) in &mut self.shard_ledger {
            if promoted.contains(&target.tablet_id) {
                // Saturating consumption drains all free units, including fractional
                // credit, while existing reservations stay held until settlement.
                entry.bucket.commit_consume(entry.issued_burst, now);
            }
        }
        self.a1_state.needs_ledger_reconcile = true;
    }

    /// Reconciles local shard budgets against a linearizably-read committed A1 [`CpQuotaLedger`]:
    /// - Installs committed slices for every locally hosted primary tablet;
    /// - Preserves local freeze on every `pending_transfer` whose `from == Shard(local)`;
    /// - Starts newly-reconciled / restarted buckets EMPTY unless this is a brand-new generation-1
    ///   allocation whose `initial_grant_boot_id` matches `local_boot_id`;
    /// - Syncs the cluster-wide monotonic `min_effective_minute` lower bound.
    pub(crate) fn reconcile_from_a1_ledger(
        &mut self,
        cluster_version: u16,
        ledger: Option<&CpQuotaLedger>,
        local_primary_tablets: &BTreeSet<TabletId>,
        now: MonoMillis,
    ) {
        let now = self.note_mono_now(now);
        self.a1_state.active_cluster_version = cluster_version;
        self.a1_state.needs_ledger_reconcile = false;
        if !supports_a1_quota_ledger(cluster_version) {
            return;
        }
        let Some(ledger) = ledger else {
            return;
        };
        if ledger.quota_epoch < self.a1_state.quota_epoch
            && ledger.policy_version <= self.a1_state.policy_version
        {
            return;
        }
        self.a1_state.policy_version = ledger.policy_version;
        self.a1_state.quota_epoch = ledger.quota_epoch;
        if let Some(min_m) = ledger.min_effective_minute {
            self.a1_state.min_effective_minute = Some(
                self.a1_state
                    .min_effective_minute
                    .map_or(min_m, |cur| cur.max(min_m)),
            );
        }

        // Rebuild local pending freezes directly from committed Raft pending_transfers.
        self.a1_state.frozen_outgoing.clear();
        let mut frozen_by_key_target: FastHashMap<(BudgetKey, ShardTarget), CpQuotaAmounts> =
            FastHashMap::new();
        for tx in &ledger.pending_transfers {
            if let CpTransferParty::Shard(src) = tx.from {
                let target = from_cp_shard(src);
                if local_primary_tablets.contains(&target.tablet_id) {
                    let key = from_cp_budget_key(&tx.key);
                    self.a1_state.frozen_outgoing.insert(
                        tx.tx_id,
                        LocalFrozenTransfer {
                            tx_id: tx.tx_id,
                            key: key.clone(),
                            target,
                            generation: tx.expected_source_generation,
                            frozen: tx.amount,
                        },
                    );
                    let agg = frozen_by_key_target.entry((key, target)).or_default();
                    agg.active = agg.active.saturating_add(tx.amount.active);
                    agg.burst = agg.burst.saturating_add(tx.amount.burst);
                    agg.rate_per_hour = agg.rate_per_hour.saturating_add(tx.amount.rate_per_hour);
                }
            }
        }

        for alloc in &ledger.allocations {
            let target = from_cp_shard(alloc.shard);
            if !local_primary_tablets.contains(&target.tablet_id) {
                continue;
            }
            let key = from_cp_budget_key(&alloc.key);
            let frozen = frozen_by_key_target
                .get(&(key.clone(), target))
                .copied()
                .unwrap_or_default();
            // Spendable cap is strictly `issued - frozen_outgoing` until Raft aborts or commits!
            let spendable = alloc.issued.saturating_sub(frozen);
            let slice = amounts_to_slice(spendable);
            self.a1_shard_overrides.insert((key.clone(), target), slice);

            let allow_initial_full_burst = alloc.generation == 1
                && alloc.initial_grant_boot_id.as_deref()
                    == Some(self.a1_state.local_boot_id.as_str());

            if let Some(entry) = self.shard_ledger.get_mut(&(key.clone(), target)) {
                entry.generation = alloc.generation;
                entry.reconfigure_budget(slice, now);
            } else {
                let bucket = if allow_initial_full_burst {
                    HeldTokenBucket::new(
                        slice.max_new_series_per_hour,
                        ONE_HOUR_MS,
                        slice.new_series_burst,
                    )
                } else {
                    // Restart / failover / transferred capacity NEVER receives a free burst.
                    HeldTokenBucket::new_empty_at(
                        slice.max_new_series_per_hour,
                        ONE_HOUR_MS,
                        slice.new_series_burst,
                        now,
                    )
                };
                let init_active = self
                    .tablets
                    .get(&target.tablet_id)
                    .map_or(0, |t| match &key {
                        BudgetKey::Scope(s) => t.scopes.get(s).copied().unwrap_or(0),
                        BudgetKey::Namespace(ns) => t
                            .scopes
                            .iter()
                            .filter(|(s, _)| {
                                self.scope_to_namespace
                                    .get(*s)
                                    .is_some_and(|m| m.as_ref() == ns.as_ref())
                            })
                            .map(|(_, &c)| c)
                            .sum(),
                    });
                self.shard_ledger.insert(
                    (key, target),
                    super::ShardLedgerEntry {
                        issued_active: slice.max_active_series,
                        issued_burst: slice.new_series_burst,
                        issued_rate_per_hour: slice.max_new_series_per_hour,
                        active: init_active,
                        pending_active: 0,
                        held_expiry: 0,
                        pending_new: 0,
                        bucket,
                        generation: alloc.generation,
                        owner_epoch: 0,
                    },
                );
            }
        }
    }

    /// Executes the source side of a two-phase transfer (`BeginTransfer` -> local shrink & drain).
    ///
    /// - Lowers the spendable local cap immediately;
    /// - Never yields capacity occupied by active/pending/held_expiry series;
    /// - Trims and discards excess free tokens on burst shrink;
    /// - Returns `FreezeDraining` if in-flight reservations exceed the shrunk cap so the caller
    ///   can retry without holding any lock across I/O.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn handle_local_freeze_source(
        &mut self,
        tx_id: u64,
        policy_version: u64,
        key: &CpBudgetKey,
        shard: CpShardId,
        expected_generation: u64,
        requested: CpQuotaAmounts,
        now: MonoMillis,
    ) -> QuotaScheduleResponse {
        let now = self.note_mono_now(now);
        if !self.a1_state.is_active() {
            return QuotaScheduleResponse::Rejected {
                reason: format!(
                    "A1 quota ledger inactive on storage node (cluster_version={})",
                    self.a1_state.active_cluster_version
                ),
            };
        }
        if self.a1_state.policy_version != 0 && policy_version != self.a1_state.policy_version {
            return QuotaScheduleResponse::Rejected {
                reason: format!(
                    "stale freeze policy_version {policy_version} (local {})",
                    self.a1_state.policy_version
                ),
            };
        }
        // Idempotent replay of an already-frozen transfer returns the exact same ack.
        if let Some(existing) = self.a1_state.frozen_outgoing.get(&tx_id) {
            return QuotaScheduleResponse::FreezeAck {
                tx_id,
                boot_id: self.a1_state.local_boot_id.clone(),
                generation: existing.generation,
                actual_frozen: existing.frozen,
            };
        }
        let bkey = from_cp_budget_key(key);
        let target = from_cp_shard(shard);
        let Some(entry) = self.shard_ledger.get_mut(&(bkey.clone(), target)) else {
            return QuotaScheduleResponse::Rejected {
                reason: format!("shard ({key:?}, {shard:?}) not found in local ledger"),
            };
        };
        if entry.generation != expected_generation {
            return QuotaScheduleResponse::Rejected {
                reason: format!(
                    "stale freeze generation: expected {expected_generation}, local {}",
                    entry.generation
                ),
            };
        }
        if entry.pending_active > 0 || entry.pending_new > 0 {
            return QuotaScheduleResponse::FreezeDraining {
                tx_id,
                pending_active: entry.pending_active,
                pending_new: entry.pending_new,
            };
        }
        // Active series are NEVER reclaimed from a live shard; only idle active headroom may transfer.
        let free_active = entry.issued_active.saturating_sub(entry.occupied_active());
        let actual_active = requested.active.min(free_active);
        let free_burst_cap = entry
            .issued_burst
            .saturating_sub(entry.bucket.held_tokens());
        let actual_burst = requested.burst.min(free_burst_cap);
        let next_burst = entry.issued_burst.saturating_sub(actual_burst);
        let actual_rate = if next_burst == 0 {
            entry.issued_rate_per_hour
        } else {
            requested.rate_per_hour.min(entry.issued_rate_per_hour)
        };
        let actual_frozen = CpQuotaAmounts {
            active: actual_active,
            burst: actual_burst,
            rate_per_hour: actual_rate,
        };
        let next_slice = ShardBudgetSlice {
            max_active_series: entry.issued_active.saturating_sub(actual_frozen.active),
            new_series_burst: next_burst,
            max_new_series_per_hour: entry
                .issued_rate_per_hour
                .saturating_sub(actual_frozen.rate_per_hour),
        };
        // Immediately shrink local cap and drop excess free tokens.
        entry.reconfigure_budget(next_slice, now);
        self.a1_shard_overrides
            .insert((bkey.clone(), target), next_slice);
        self.a1_state.frozen_outgoing.insert(
            tx_id,
            LocalFrozenTransfer {
                tx_id,
                key: bkey,
                target,
                generation: expected_generation,
                frozen: actual_frozen,
            },
        );
        QuotaScheduleResponse::FreezeAck {
            tx_id,
            boot_id: self.a1_state.local_boot_id.clone(),
            generation: expected_generation,
            actual_frozen,
        }
    }

    /// Unfreezes a previously frozen outgoing transfer ONLY after Raft explicitly committed
    /// `AbortTransfer(tx_id)`.
    pub(crate) fn handle_local_unfreeze_after_abort(
        &mut self,
        tx_id: u64,
        now: MonoMillis,
    ) -> QuotaScheduleResponse {
        let now = self.note_mono_now(now);
        if let Some(frozen) = self.a1_state.frozen_outgoing.remove(&tx_id) {
            if let Some(entry) = self
                .shard_ledger
                .get_mut(&(frozen.key.clone(), frozen.target))
            {
                let restored = ShardBudgetSlice {
                    max_active_series: entry.issued_active.saturating_add(frozen.frozen.active),
                    new_series_burst: entry.issued_burst.saturating_add(frozen.frozen.burst),
                    max_new_series_per_hour: entry
                        .issued_rate_per_hour
                        .saturating_add(frozen.frozen.rate_per_hour),
                };
                entry.reconfigure_budget(restored, now);
                self.a1_shard_overrides
                    .insert((frozen.key, frozen.target), restored);
            }
        }
        QuotaScheduleResponse::Unfrozen { tx_id }
    }
}

/// Leader-side helper validating and executing an `AllocateFromIdle` or `BeginTransfer` command
/// for an incoming `QuotaScheduleRequest::RequestBorrow`.
#[allow(clippy::too_many_arguments)]
pub(crate) fn build_borrow_command(
    cluster_version: u16,
    ledger: Option<&CpQuotaLedger>,
    policy_version: u64,
    key: CpBudgetKey,
    to: CpShardId,
    owner_epoch: u64,
    requested: CpQuotaAmounts,
    boot_id: Option<String>,
    reachable_donors: &BTreeSet<CpShardId>,
) -> Result<QuotaLedgerCommand, String> {
    if !supports_a1_quota_ledger(cluster_version) {
        return Err(format!(
            "A1 quota scheduling requires cluster_version >= {A1_QUOTA_CLUSTER_VERSION} (current {cluster_version})"
        ));
    }
    let Some(ledger) = ledger else {
        return Err("A1 quota ledger has no published policy".into());
    };
    let Some((party, src_gen, amount)) =
        select_borrow_plan(ledger, &key, to, requested, reachable_donors)
    else {
        return Err("no idle or reachable donor quota available".into());
    };
    match party {
        CpTransferParty::IdlePool => Ok(QuotaLedgerCommand::AllocateFromIdle {
            policy_version,
            key,
            to,
            amount,
            boot_id,
        }),
        CpTransferParty::Shard(src) => Ok(QuotaLedgerCommand::BeginTransfer {
            policy_version,
            key,
            from: CpTransferParty::Shard(src),
            to,
            source_owner_epoch: owner_epoch,
            expected_source_generation: src_gen,
            amount,
        }),
    }
}

/// Converts a [`QuotaLedgerReply`] into the corresponding [`QuotaScheduleResponse`].
pub(crate) fn reply_to_schedule_response(reply: QuotaLedgerReply) -> QuotaScheduleResponse {
    match reply {
        QuotaLedgerReply::AllocationUpdated {
            shard,
            issued,
            generation,
            quota_epoch,
        } => QuotaScheduleResponse::BorrowGranted {
            shard,
            issued,
            generation,
            quota_epoch,
        },
        QuotaLedgerReply::TransferBegun { tx_id, .. } => QuotaScheduleResponse::BorrowDeferred {
            tx_id: Some(tx_id),
            reason: "two_phase_donor_freeze_pending".into(),
        },
        QuotaLedgerReply::TransferCommitted {
            to,
            to_issued,
            to_generation,
            quota_epoch,
            ..
        } => QuotaScheduleResponse::BorrowGranted {
            shard: to,
            issued: to_issued,
            generation: to_generation,
            quota_epoch,
        },
        QuotaLedgerReply::TransferAborted { tx_id, .. } => QuotaScheduleResponse::BorrowDeferred {
            tx_id: Some(tx_id),
            reason: "transfer_aborted".into(),
        },
        other => QuotaScheduleResponse::Rejected {
            reason: format!("unexpected quota ledger reply: {other:?}"),
        },
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::control_plane::quota_ledger::CpQuotaPolicyEntry;
    use crate::control_plane::{CpReplicatedCatalog, CpRequest, CpResponse};
    use hourwing_router::QuotaLimits;
    use hourwing_tablet_contract::SeriesId;

    #[test]
    fn w8_s11_async_borrow_queue_coalesces_demands_and_bounds_size() {
        let mut q = AsyncBorrowQueue::default();
        let key = BudgetKey::Scope(ScopeId(2));
        let target = ShardTarget {
            scope_group: ScopeGroupId::SHARED,
            tablet_id: TabletId(1),
        };
        q.enqueue(
            key.clone(),
            target,
            CpQuotaAmounts {
                active: 10,
                burst: 5,
                rate_per_hour: 100,
            },
        );
        q.enqueue(
            key.clone(),
            target,
            CpQuotaAmounts {
                active: 25,
                burst: 3,
                rate_per_hour: 500,
            },
        );
        assert_eq!(q.len(), 1, "same (key, shard) demands must coalesce");
        let drained = q.drain_batch(16);
        assert_eq!(drained.len(), 1);
        assert_eq!(
            drained[0].2,
            CpQuotaAmounts {
                active: 25,
                burst: 5,
                rate_per_hour: 500,
            }
        );

        // Exceeding MAX_QUEUED_BORROWS drops excess without unbounded growth.
        for tid in 1..=(MAX_QUEUED_BORROWS as u64 + 50) {
            q.enqueue(
                BudgetKey::Scope(ScopeId(2)),
                ShardTarget {
                    scope_group: ScopeGroupId::SHARED,
                    tablet_id: TabletId(tid),
                },
                CpQuotaAmounts {
                    active: 1,
                    burst: 0,
                    rate_per_hour: 0,
                },
            );
        }
        assert_eq!(q.len(), MAX_QUEUED_BORROWS);
    }

    #[test]
    fn w8_s11_two_phase_freeze_drain_commit_abort_restart_and_partition_invariants() {
        let members: BTreeSet<u64> = [1, 2, 3].into();
        let voters: BTreeSet<u64> = [1, 2, 3].into();
        let mut cat = CpReplicatedCatalog::default();
        cat.apply_entry(
            CpRequest::RaiseClusterVersion {
                version: A1_QUOTA_CLUSTER_VERSION,
                checked: members.clone(),
            },
            &members,
            &voters,
        );

        let key = CpBudgetKey::Scope(2);
        let s1 = CpShardId {
            scope_group: 0,
            tablet_id: 1,
        };
        let s2 = CpShardId {
            scope_group: 0,
            tablet_id: 2,
        };
        // Publish L=50, B=40, R=3600.
        cat.apply_entry(
            CpRequest::QuotaLedgerOp(QuotaLedgerCommand::PublishPolicy {
                expected_policy_version: 0,
                policies: vec![CpQuotaPolicyEntry {
                    key: key.clone(),
                    limits: CpQuotaAmounts {
                        active: 50,
                        burst: 40,
                        rate_per_hour: 3_600,
                    },
                }],
            }),
            &members,
            &voters,
        );
        // Allocate full policy to s1 with boot-A.
        cat.apply_entry(
            CpRequest::QuotaLedgerOp(QuotaLedgerCommand::AllocateFromIdle {
                policy_version: 1,
                key: key.clone(),
                to: s1,
                amount: CpQuotaAmounts {
                    active: 50,
                    burst: 40,
                    rate_per_hour: 3_600,
                },
                boot_id: Some("boot-A".into()),
            }),
            &members,
            &voters,
        );

        // 1. Primary 1 starts with boot-A (brand-new policy generation 1 -> gets initial burst=40).
        let mut node1 = PrimaryCardinality::new(QuotaLimits::default(), Default::default(), None);
        node1.set_boot_id("boot-A".into());
        let local1 = BTreeSet::from([TabletId(1)]);
        node1.reconcile_from_a1_ledger(
            A1_QUOTA_CLUSTER_VERSION,
            cat.quota_ledger.as_ref(),
            &local1,
            MonoMillis(1_000),
        );
        let t1 = from_cp_shard(s1);
        let e1 = node1
            .shard_ledger_entry(&BudgetKey::Scope(ScopeId(2)), t1)
            .unwrap();
        assert_eq!(
            e1.bucket.preview_refilled_units(MonoMillis(1_000)),
            40 * u128::from(ONE_HOUR_MS),
            "generation 1 matching boot_id receives initial burst"
        );

        // Mark 30 series active on s1 so only 20 active slots are free to transfer.
        let exp = node1.current_wall_ms() + 3_600_000;
        for sid in 1..=30u64 {
            node1.mark_active_with_schema_in_group(
                (TabletId(1), SeriesId(sid)),
                ScopeGroupId::SHARED,
                ScopeId(2),
                exp,
                None,
            );
        }

        // 2. Partitioned/unreachable donor s1 is NEVER selected when absent from reachable_donors!
        let empty_reachable = BTreeSet::new();
        assert!(
            select_borrow_plan(
                cat.quota_ledger.as_ref().unwrap(),
                &key,
                s2,
                CpQuotaAmounts {
                    active: 25,
                    burst: 15,
                    rate_per_hour: 1_200,
                },
                &empty_reachable,
            )
            .is_none(),
            "unreachable/partitioned donor must never have active quota reclaimed"
        );

        // 3. When s1 is reachable, leader begins transfer of (25, 15, 1200) -> s2.
        let reachable = BTreeSet::from([s1]);
        let cmd = build_borrow_command(
            A1_QUOTA_CLUSTER_VERSION,
            cat.quota_ledger.as_ref(),
            1,
            key.clone(),
            s2,
            1,
            CpQuotaAmounts {
                active: 25,
                burst: 15,
                rate_per_hour: 1_200,
            },
            None,
            &reachable,
        )
        .unwrap();
        let tx_id = match cat.apply_entry(CpRequest::QuotaLedgerOp(cmd), &members, &voters) {
            CpResponse::QuotaLedger(QuotaLedgerReply::TransferBegun { tx_id, .. }) => tx_id,
            other => panic!("expected TransferBegun, got {other:?}"),
        };

        // 4. Local freeze on s1 must protect all 30 active series (free_active = 50 - 30 = 20 < 25)!
        let ack = node1.handle_local_freeze_source(
            tx_id,
            1,
            &key,
            s1,
            1,
            CpQuotaAmounts {
                active: 25,
                burst: 15,
                rate_per_hour: 1_200,
            },
            MonoMillis(2_000),
        );
        let actual_frozen = match ack {
            QuotaScheduleResponse::FreezeAck {
                actual_frozen,
                generation,
                ..
            } => {
                assert_eq!(generation, 1);
                assert_eq!(actual_frozen.active, 20);
                assert_eq!(actual_frozen.burst, 15);
                assert_eq!(actual_frozen.rate_per_hour, 1_200);
                actual_frozen
            }
            other => panic!("expected FreezeAck, got {other:?}"),
        };

        // 5. Crash & restart of node1 BEFORE CommitTransfer: new process boot-B reads committed
        //    ledger linearly and MUST keep pending transfer frozen AND start with EMPTY bucket!
        let mut node1_restarted =
            PrimaryCardinality::new(QuotaLimits::default(), Default::default(), None);
        node1_restarted.set_boot_id("boot-B".into());
        node1_restarted.reconcile_from_a1_ledger(
            A1_QUOTA_CLUSTER_VERSION,
            cat.quota_ledger.as_ref(),
            &local1,
            MonoMillis(3_000),
        );
        let restarted_e1 = node1_restarted
            .shard_ledger_entry(&BudgetKey::Scope(ScopeId(2)), t1)
            .unwrap();
        assert_eq!(
            restarted_e1.issued_active, 25,
            "pending transfer (25) must stay frozen on restart until Raft commits or aborts"
        );
        assert_eq!(
            restarted_e1
                .bucket
                .preview_refilled_units(MonoMillis(3_000)),
            0,
            "restart must NEVER grant a free burst"
        );

        // 6. CommitTransfer atomically transfers actual_frozen to s2; s2 starts with EMPTY bucket!
        let committed = cat.apply_entry(
            CpRequest::QuotaLedgerOp(QuotaLedgerCommand::CommitTransfer {
                tx_id,
                policy_version: 1,
                source_owner_epoch: 1,
                expected_source_generation: 1,
                actual_amount: actual_frozen,
            }),
            &members,
            &voters,
        );
        assert!(matches!(
            committed,
            CpResponse::QuotaLedger(QuotaLedgerReply::TransferCommitted { .. })
        ));
        // Duplicate/replayed commit ack is strictly rejected!
        let dup_commit = cat.apply_entry(
            CpRequest::QuotaLedgerOp(QuotaLedgerCommand::CommitTransfer {
                tx_id,
                policy_version: 1,
                source_owner_epoch: 1,
                expected_source_generation: 1,
                actual_amount: actual_frozen,
            }),
            &members,
            &voters,
        );
        assert!(matches!(dup_commit, CpResponse::Rejected(_)));

        let mut node2 = PrimaryCardinality::new(QuotaLimits::default(), Default::default(), None);
        node2.set_boot_id("boot-C".into());
        let local2 = BTreeSet::from([TabletId(2)]);
        node2.reconcile_from_a1_ledger(
            A1_QUOTA_CLUSTER_VERSION,
            cat.quota_ledger.as_ref(),
            &local2,
            MonoMillis(4_000),
        );
        let e2 = node2
            .shard_ledger_entry(&BudgetKey::Scope(ScopeId(2)), from_cp_shard(s2))
            .unwrap();
        assert_eq!(e2.issued_active, 20);
        assert_eq!(e2.issued_burst, 15);
        assert_eq!(e2.issued_rate_per_hour, 1_200);
        assert_eq!(
            e2.bucket.preview_refilled_units(MonoMillis(4_000)),
            0,
            "transferred capacity starts empty-bucket without retroactive refill"
        );

        // 7. Mixed v1 version guard: build_borrow_command refuses v1 clusters.
        assert!(build_borrow_command(
            1,
            cat.quota_ledger.as_ref(),
            1,
            key,
            s2,
            1,
            CpQuotaAmounts {
                active: 1,
                burst: 0,
                rate_per_hour: 0,
            },
            None,
            &reachable,
        )
        .is_err());
    }
}
