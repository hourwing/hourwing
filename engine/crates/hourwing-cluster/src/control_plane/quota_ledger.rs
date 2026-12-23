// SPDX-License-Identifier: Apache-2.0
//! Approved A1 control-plane Raft state machine for cluster-wide dynamic shard quota custody,
//! two-phase transfers (`BeginTransfer` / `CommitTransfer` / `AbortTransfer`), monotonic
//! cluster-wide release minute lower bound, and invariant verification (W8 Step 10).
//!
//! ### Compatibility & Activation Barrier
//! - Stored as `#[serde(default, skip_serializing_if = "Option::is_none")]` on
//!   [`CpReplicatedCatalog`], so v1 images read cleanly and v1 clusters never emit unknown fields.
//! - Every command is a single atomic Raft entry (`CpRequest::QuotaLedgerOp`), rejected inside
//!   `CpRequest::Batch` and rejected whenever `catalog.cluster_version < A1_QUOTA_CLUSTER_VERSION`.
//! - Quota mutations bump `quota_epoch` without bumping `catalog_version`, avoiding unnecessary
//!   stateless-router table rebuilds during background quota rebalancing.

use super::*;
use crate::version::A1_QUOTA_CLUSTER_VERSION;

/// Dimension key in the control-plane A1 quota ledger (product scope or tenant namespace).
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub enum CpBudgetKey {
    Scope(u32),
    Namespace(String),
}

/// Stable logical shard identity `(scope_group, tablet_id)` in the control-plane ledger.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CpShardId {
    pub scope_group: u32,
    pub tablet_id: u64,
}

/// Conservative `(L, B, R)` budget triple.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CpQuotaAmounts {
    pub active: u64,
    pub burst: u64,
    pub rate_per_hour: u64,
}

impl CpQuotaAmounts {
    #[inline]
    pub const fn is_zero(self) -> bool {
        self.active == 0 && self.burst == 0 && self.rate_per_hour == 0
    }

    #[inline]
    pub const fn le_all(self, other: Self) -> bool {
        self.active <= other.active
            && self.burst <= other.burst
            && self.rate_per_hour <= other.rate_per_hour
    }

    #[inline]
    pub fn checked_add(self, other: Self) -> Option<Self> {
        Some(Self {
            active: self.active.checked_add(other.active)?,
            burst: self.burst.checked_add(other.burst)?,
            rate_per_hour: self.rate_per_hour.checked_add(other.rate_per_hour)?,
        })
    }

    #[inline]
    pub fn checked_sub(self, other: Self) -> Option<Self> {
        Some(Self {
            active: self.active.checked_sub(other.active)?,
            burst: self.burst.checked_sub(other.burst)?,
            rate_per_hour: self.rate_per_hour.checked_sub(other.rate_per_hour)?,
        })
    }

    #[inline]
    pub const fn saturating_sub(self, other: Self) -> Self {
        Self {
            active: self.active.saturating_sub(other.active),
            burst: self.burst.saturating_sub(other.burst),
            rate_per_hour: self.rate_per_hour.saturating_sub(other.rate_per_hour),
        }
    }

    #[inline]
    pub const fn rate_requires_burst_ok(self) -> bool {
        !(self.burst == 0 && self.rate_per_hour > 0)
    }
}

/// Cluster-wide policy ceiling for one product scope or tenant namespace.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CpQuotaPolicyEntry {
    pub key: CpBudgetKey,
    pub limits: CpQuotaAmounts,
}

/// Sparse per-`(key, shard)` committed allocation in the A1 quota ledger.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CpShardAllocation {
    pub key: CpBudgetKey,
    pub shard: CpShardId,
    pub issued: CpQuotaAmounts,
    /// Monotonic generation bumped on every committed change to this shard's slice; used as
    /// idempotency key to reject stale freeze/commit acks without storing unbounded tx history.
    pub generation: u64,
    /// Boot/seed generation bound to the one-time initial burst grant of a brand-new policy.
    /// Restarts and failovers never grant a second initial burst.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub initial_grant_boot_id: Option<String>,
}

/// Source party of a two-phase A1 budget transfer.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub enum CpTransferParty {
    /// Unallocated cluster idle pool (`policy - sum(issued) - sum(pending_from_idle)`).
    IdlePool,
    /// Concrete logical shard `(scope_group, tablet_id)` that must locally freeze & drain before commit.
    Shard(CpShardId),
}

/// In-flight two-phase quota transfer persisted in the Raft state machine.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CpPendingTransfer {
    pub tx_id: u64,
    pub policy_version: u64,
    pub key: CpBudgetKey,
    pub from: CpTransferParty,
    pub to: CpShardId,
    /// Source tablet's primary epoch at `BeginTransfer` (`0` for `IdlePool`).
    pub source_owner_epoch: u64,
    /// Expected source shard allocation generation at `BeginTransfer` (`0` for `IdlePool`).
    pub expected_source_generation: u64,
    /// Requested transfer ceiling; `CommitTransfer` may commit `actual_amount <= amount`.
    pub amount: CpQuotaAmounts,
}

/// Replicated A1 dynamic quota ledger stored optionally inside [`CpReplicatedCatalog`].
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CpQuotaLedger {
    /// Monotonic version of the cluster-wide quota policy table.
    pub policy_version: u64,
    /// Monotonic epoch bumped on every committed quota ledger mutation (independent of `catalog_version`).
    pub quota_epoch: u64,
    /// Deterministic sorted list of cluster-wide quota ceilings.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub policies: Vec<CpQuotaPolicyEntry>,
    /// Sparse sorted list of per-`(key, shard)` committed allocations.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub allocations: Vec<CpShardAllocation>,
    /// Active two-phase transfers awaiting `CommitTransfer` or `AbortTransfer`.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub pending_transfers: Vec<CpPendingTransfer>,
    /// Strictly monotonic cluster-wide minute lower bound (minutes since Unix epoch) governing
    /// earliest permitted quota capacity release (prevents cross-node clock rollback reuse).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub min_effective_minute: Option<i64>,
    /// Monotonic next transaction ID for `BeginTransfer`.
    pub next_tx_id: u64,
}

/// Single atomic Raft command for the A1 quota ledger.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub enum QuotaLedgerCommand {
    /// Atomically publishes a new cluster-wide quota policy table at `expected_policy_version + 1`.
    PublishPolicy {
        expected_policy_version: u64,
        policies: Vec<CpQuotaPolicyEntry>,
    },
    /// Atomically allocates idle cluster reserve directly to `to` (with optional one-time initial boot token).
    AllocateFromIdle {
        policy_version: u64,
        key: CpBudgetKey,
        to: CpShardId,
        amount: CpQuotaAmounts,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        boot_id: Option<String>,
    },
    /// Atomically returns previously locally-frozen capacity from `from` back to the idle reserve.
    ReturnToIdle {
        policy_version: u64,
        key: CpBudgetKey,
        from: CpShardId,
        expected_generation: u64,
        amount: CpQuotaAmounts,
    },
    /// Phase 1 of a two-phase transfer: locks source capacity in `pending_transfers`.
    BeginTransfer {
        policy_version: u64,
        key: CpBudgetKey,
        from: CpTransferParty,
        to: CpShardId,
        source_owner_epoch: u64,
        expected_source_generation: u64,
        amount: CpQuotaAmounts,
    },
    /// Phase 2 commit: after source locally shrinks, drains, and acknowledges `actual_amount`,
    /// atomically subtracts from `from` and adds to `to`.
    CommitTransfer {
        tx_id: u64,
        policy_version: u64,
        source_owner_epoch: u64,
        expected_source_generation: u64,
        actual_amount: CpQuotaAmounts,
    },
    /// Explicit abort: removes `tx_id` from `pending_transfers` so the source may safely unfreeze.
    AbortTransfer { tx_id: u64, reason: String },
    /// Strictly advances the cluster-wide monotonic minute lower bound for quota capacity release.
    AdvanceMinEffectiveMinute { minute: i64 },
}

/// Deterministic reply from applying a [`QuotaLedgerCommand`].
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub enum QuotaLedgerReply {
    PolicyPublished {
        policy_version: u64,
        quota_epoch: u64,
    },
    AllocationUpdated {
        shard: CpShardId,
        issued: CpQuotaAmounts,
        generation: u64,
        quota_epoch: u64,
    },
    TransferBegun {
        tx_id: u64,
        quota_epoch: u64,
    },
    TransferCommitted {
        tx_id: u64,
        to: CpShardId,
        to_issued: CpQuotaAmounts,
        to_generation: u64,
        quota_epoch: u64,
    },
    TransferAborted {
        tx_id: u64,
        quota_epoch: u64,
    },
    MinEffectiveMinuteAdvanced {
        min_effective_minute: i64,
        quota_epoch: u64,
    },
}

impl CpQuotaLedger {
    #[inline]
    pub fn policy_for(&self, key: &CpBudgetKey) -> Option<CpQuotaAmounts> {
        self.policies
            .iter()
            .find(|p| &p.key == key)
            .map(|p| p.limits)
    }

    #[inline]
    pub fn allocation_for(
        &self,
        key: &CpBudgetKey,
        shard: CpShardId,
    ) -> Option<&CpShardAllocation> {
        self.allocations
            .iter()
            .find(|a| &a.key == key && a.shard == shard)
    }

    /// Total committed `issued` amounts summed across all shards for `key`.
    pub fn total_issued_for(&self, key: &CpBudgetKey) -> CpQuotaAmounts {
        let mut sum = CpQuotaAmounts::default();
        for alloc in &self.allocations {
            if &alloc.key == key {
                sum.active = sum.active.saturating_add(alloc.issued.active);
                sum.burst = sum.burst.saturating_add(alloc.issued.burst);
                sum.rate_per_hour = sum.rate_per_hour.saturating_add(alloc.issued.rate_per_hour);
            }
        }
        sum
    }

    /// Total capacity currently locked in pending `IdlePool -> Shard` transfers for `key`.
    pub fn pending_from_idle_for(&self, key: &CpBudgetKey) -> CpQuotaAmounts {
        let mut sum = CpQuotaAmounts::default();
        for tx in &self.pending_transfers {
            if &tx.key == key && tx.from == CpTransferParty::IdlePool {
                sum.active = sum.active.saturating_add(tx.amount.active);
                sum.burst = sum.burst.saturating_add(tx.amount.burst);
                sum.rate_per_hour = sum.rate_per_hour.saturating_add(tx.amount.rate_per_hour);
            }
        }
        sum
    }

    /// Remaining allocatable idle cluster reserve for `key`.
    pub fn idle_for(&self, key: &CpBudgetKey) -> CpQuotaAmounts {
        let Some(policy) = self.policy_for(key) else {
            return CpQuotaAmounts::default();
        };
        policy
            .saturating_sub(self.total_issued_for(key))
            .saturating_sub(self.pending_from_idle_for(key))
    }

    /// Pending outgoing transfers frozen on `shard` (must remain frozen on restart/failover
    /// until Raft commits `CommitTransfer` or `AbortTransfer`).
    pub fn pending_outgoing_for_shard(&self, shard: CpShardId) -> Vec<&CpPendingTransfer> {
        self.pending_transfers
            .iter()
            .filter(|tx| tx.from == CpTransferParty::Shard(shard))
            .collect()
    }

    fn has_pending_outgoing(&self, key: &CpBudgetKey, party: CpTransferParty) -> bool {
        matches!(party, CpTransferParty::Shard(_))
            && self
                .pending_transfers
                .iter()
                .any(|tx| &tx.key == key && tx.from == party)
    }

    /// Verifies every structural and conservation invariant of the A1 quota ledger.
    pub fn verify_invariants(&self) -> Result<(), String> {
        let mut seen_policies: BTreeSet<&CpBudgetKey> = BTreeSet::new();
        for p in &self.policies {
            if !seen_policies.insert(&p.key) {
                return Err(format!("duplicate quota policy for {:?}", p.key));
            }
            if !p.limits.rate_requires_burst_ok() {
                return Err(format!(
                    "policy for {:?} has burst=0 with rate_per_hour={}",
                    p.key, p.limits.rate_per_hour
                ));
            }
        }

        let mut seen_allocs: BTreeSet<(&CpBudgetKey, CpShardId)> = BTreeSet::new();
        for alloc in &self.allocations {
            if !seen_allocs.insert((&alloc.key, alloc.shard)) {
                return Err(format!(
                    "duplicate shard allocation for ({:?}, {:?})",
                    alloc.key, alloc.shard
                ));
            }
            if !alloc.issued.rate_requires_burst_ok() {
                return Err(format!(
                    "allocation for ({:?}, {:?}) has burst=0 with rate_per_hour={}",
                    alloc.key, alloc.shard, alloc.issued.rate_per_hour
                ));
            }
        }

        let mut seen_tx: BTreeSet<u64> = BTreeSet::new();
        let mut active_shard_sources: BTreeSet<(&CpBudgetKey, CpShardId)> = BTreeSet::new();
        for tx in &self.pending_transfers {
            if !seen_tx.insert(tx.tx_id) {
                return Err(format!("duplicate pending transfer tx_id {}", tx.tx_id));
            }
            if tx.amount.is_zero() {
                return Err(format!("zero-amount pending transfer tx_id {}", tx.tx_id));
            }
            if let CpTransferParty::Shard(src) = tx.from {
                if src == tx.to {
                    return Err(format!("self-transfer tx_id {} on {:?}", tx.tx_id, src));
                }
                if !active_shard_sources.insert((&tx.key, src)) {
                    return Err(format!(
                        "concurrent outgoing pending transfers on ({:?}, {:?})",
                        tx.key, src
                    ));
                }
                let Some(src_alloc) = self.allocation_for(&tx.key, src) else {
                    return Err(format!(
                        "pending transfer tx_id {} references missing source ({:?}, {:?})",
                        tx.tx_id, tx.key, src
                    ));
                };
                if !tx.amount.le_all(src_alloc.issued) {
                    return Err(format!(
                        "pending transfer tx_id {} exceeds source issued allocation",
                        tx.tx_id
                    ));
                }
            }
        }

        // Any key with pending IdlePool allocations must satisfy issued + pending_from_idle <= policy.
        for p in &self.policies {
            let pending_idle = self.pending_from_idle_for(&p.key);
            if !pending_idle.is_zero() {
                let issued = self.total_issued_for(&p.key);
                let Some(total) = issued.checked_add(pending_idle) else {
                    return Err(format!("quota arithmetic overflow for {:?}", p.key));
                };
                if !total.le_all(p.limits) {
                    return Err(format!(
                        "idle reservation overflow for {:?}: total={total:?} > policy={:?}",
                        p.key, p.limits
                    ));
                }
            }
        }
        Ok(())
    }
}

/// Applies one atomic [`QuotaLedgerCommand`] to `catalog` once `cluster_version >= A1_QUOTA_CLUSTER_VERSION`.
pub(super) fn apply_quota_ledger_command(
    catalog: &mut CpReplicatedCatalog,
    cmd: QuotaLedgerCommand,
) -> CpResponse {
    if catalog.cluster_version < A1_QUOTA_CLUSTER_VERSION {
        return CpResponse::Rejected(format!(
            "A1 quota ledger requires cluster version >= {} (current {})",
            A1_QUOTA_CLUSTER_VERSION, catalog.cluster_version
        ));
    }
    let mut trial = catalog.quota_ledger.clone().unwrap_or_default();
    let reply = match apply_to_ledger(&mut trial, &catalog.tablets, cmd) {
        Ok(reply) => reply,
        Err(reason) => return CpResponse::Rejected(reason),
    };
    if let Err(inv_err) = trial.verify_invariants() {
        return CpResponse::Rejected(format!("quota ledger invariant violation: {inv_err}"));
    }
    catalog.quota_ledger = Some(trial);
    CpResponse::QuotaLedger(reply)
}

fn apply_to_ledger(
    ledger: &mut CpQuotaLedger,
    tablets: &BTreeMap<(u32, u64), CpTabletRecord>,
    cmd: QuotaLedgerCommand,
) -> Result<QuotaLedgerReply, String> {
    match cmd {
        QuotaLedgerCommand::PublishPolicy {
            expected_policy_version,
            mut policies,
        } => {
            if expected_policy_version != ledger.policy_version {
                return Err(format!(
                    "policy version mismatch: expected {}, actual {}",
                    expected_policy_version, ledger.policy_version
                ));
            }
            policies.sort_by(|a, b| a.key.cmp(&b.key));
            for window in policies.windows(2) {
                if window[0].key == window[1].key {
                    return Err(format!("duplicate policy key {:?}", window[0].key));
                }
            }
            for p in &policies {
                if !p.limits.rate_requires_burst_ok() {
                    return Err(format!(
                        "invalid policy for {:?}: burst=0 requires rate_per_hour=0",
                        p.key
                    ));
                }
            }
            ledger.policies = policies;
            ledger.policy_version = ledger.policy_version.saturating_add(1);
            ledger.quota_epoch = ledger.quota_epoch.saturating_add(1);
            Ok(QuotaLedgerReply::PolicyPublished {
                policy_version: ledger.policy_version,
                quota_epoch: ledger.quota_epoch,
            })
        }
        QuotaLedgerCommand::AllocateFromIdle {
            policy_version,
            key,
            to,
            amount,
            boot_id,
        } => {
            if policy_version != ledger.policy_version {
                return Err(format!(
                    "stale policy_version {policy_version} (current {})",
                    ledger.policy_version
                ));
            }
            if amount.is_zero() {
                return Err("AllocateFromIdle requires non-zero amount".into());
            }
            // Check idempotent replay of the exact same initial seed grant BEFORE idle capacity check,
            // so a retried initial grant still succeeds even when remaining idle is smaller than `amount`.
            if let Some(ref bid) = boot_id {
                if let Some(alloc) = ledger
                    .allocations
                    .iter()
                    .find(|a| a.key == key && a.shard == to)
                {
                    if alloc.initial_grant_boot_id.as_deref() == Some(bid.as_str()) {
                        return Ok(QuotaLedgerReply::AllocationUpdated {
                            shard: to,
                            issued: alloc.issued,
                            generation: alloc.generation,
                            quota_epoch: ledger.quota_epoch,
                        });
                    }
                    if alloc.generation > 0 {
                        return Err(format!(
                            "initial burst grant rejected for existing shard ({key:?}, {to:?}) at generation {}",
                            alloc.generation
                        ));
                    }
                }
            }
            let idle = ledger.idle_for(&key);
            if !amount.le_all(idle) {
                return Err(format!(
                    "insufficient cluster idle quota for {key:?}: requested={amount:?} > idle={idle:?}"
                ));
            }
            if let Some(alloc) = ledger
                .allocations
                .iter_mut()
                .find(|a| a.key == key && a.shard == to)
            {
                let next_issued = alloc
                    .issued
                    .checked_add(amount)
                    .ok_or_else(|| "shard allocation overflow".to_owned())?;
                if !next_issued.rate_requires_burst_ok() {
                    return Err(
                        "resulting shard allocation has burst=0 with rate_per_hour>0".into(),
                    );
                }
                alloc.issued = next_issued;
                alloc.generation = alloc.generation.saturating_add(1);
                if alloc.initial_grant_boot_id.is_none() && alloc.generation == 1 {
                    alloc.initial_grant_boot_id = boot_id;
                }
                let (issued, generation) = (alloc.issued, alloc.generation);
                ledger.quota_epoch = ledger.quota_epoch.saturating_add(1);
                Ok(QuotaLedgerReply::AllocationUpdated {
                    shard: to,
                    issued,
                    generation,
                    quota_epoch: ledger.quota_epoch,
                })
            } else {
                if !amount.rate_requires_burst_ok() {
                    return Err(
                        "resulting shard allocation has burst=0 with rate_per_hour>0".into(),
                    );
                }
                let alloc = CpShardAllocation {
                    key,
                    shard: to,
                    issued: amount,
                    generation: 1,
                    initial_grant_boot_id: boot_id,
                };
                ledger.allocations.push(alloc);
                ledger
                    .allocations
                    .sort_by(|a, b| a.key.cmp(&b.key).then_with(|| a.shard.cmp(&b.shard)));
                ledger.quota_epoch = ledger.quota_epoch.saturating_add(1);
                Ok(QuotaLedgerReply::AllocationUpdated {
                    shard: to,
                    issued: amount,
                    generation: 1,
                    quota_epoch: ledger.quota_epoch,
                })
            }
        }
        QuotaLedgerCommand::ReturnToIdle {
            policy_version,
            key,
            from,
            expected_generation,
            amount,
        } => {
            if policy_version != ledger.policy_version {
                return Err(format!(
                    "stale policy_version {policy_version} (current {})",
                    ledger.policy_version
                ));
            }
            if amount.is_zero() {
                return Err("ReturnToIdle requires non-zero amount".into());
            }
            if ledger.has_pending_outgoing(&key, CpTransferParty::Shard(from)) {
                return Err(format!(
                    "cannot return to idle while transfer is pending on ({key:?}, {from:?})"
                ));
            }
            let Some(alloc) = ledger
                .allocations
                .iter_mut()
                .find(|a| a.key == key && a.shard == from)
            else {
                return Err(format!("unknown shard allocation ({key:?}, {from:?})"));
            };
            if alloc.generation != expected_generation {
                return Err(format!(
                    "stale generation on ({key:?}, {from:?}): expected {}, actual {}",
                    expected_generation, alloc.generation
                ));
            }
            let remaining = alloc
                .issued
                .checked_sub(amount)
                .ok_or_else(|| "return exceeds issued shard allocation".to_owned())?;
            if !remaining.rate_requires_burst_ok() {
                return Err("returning burst to 0 requires returning rate_per_hour to 0".into());
            }
            alloc.issued = remaining;
            alloc.generation = alloc.generation.saturating_add(1);
            let (issued, generation) = (alloc.issued, alloc.generation);
            ledger.quota_epoch = ledger.quota_epoch.saturating_add(1);
            Ok(QuotaLedgerReply::AllocationUpdated {
                shard: from,
                issued,
                generation,
                quota_epoch: ledger.quota_epoch,
            })
        }
        QuotaLedgerCommand::BeginTransfer {
            policy_version,
            key,
            from,
            to,
            source_owner_epoch,
            expected_source_generation,
            amount,
        } => {
            if policy_version != ledger.policy_version {
                return Err(format!(
                    "stale policy_version {policy_version} (current {})",
                    ledger.policy_version
                ));
            }
            if amount.is_zero() {
                return Err("BeginTransfer requires non-zero amount".into());
            }
            if from == CpTransferParty::Shard(to) {
                return Err("cannot transfer quota from a shard to itself".into());
            }
            if ledger.has_pending_outgoing(&key, from) {
                return Err(format!(
                    "source {from:?} already has a pending outgoing transfer for {key:?}"
                ));
            }
            match from {
                CpTransferParty::IdlePool => {
                    let idle = ledger.idle_for(&key);
                    if !amount.le_all(idle) {
                        return Err(format!(
                            "insufficient idle reserve for transfer of {key:?}: requested={amount:?} > idle={idle:?}"
                        ));
                    }
                }
                CpTransferParty::Shard(src) => {
                    if let Some(tab) = tablets.get(&(src.scope_group, src.tablet_id)) {
                        if tab.epoch != source_owner_epoch {
                            return Err(format!(
                                "source tablet ({}, {}) epoch mismatch: expected {}, actual {}",
                                src.scope_group, src.tablet_id, source_owner_epoch, tab.epoch
                            ));
                        }
                    }
                    let Some(src_alloc) = ledger.allocation_for(&key, src) else {
                        return Err(format!("missing source allocation ({key:?}, {src:?})"));
                    };
                    if src_alloc.generation != expected_source_generation {
                        return Err(format!(
                            "stale source generation on ({key:?}, {src:?}): expected {}, actual {}",
                            expected_source_generation, src_alloc.generation
                        ));
                    }
                    let remaining = src_alloc
                        .issued
                        .checked_sub(amount)
                        .ok_or_else(|| "transfer exceeds source issued allocation".to_owned())?;
                    if !remaining.rate_requires_burst_ok() {
                        return Err(
                            "transferring all source burst requires transferring all source rate"
                                .into(),
                        );
                    }
                }
            }
            let tx_id = ledger.next_tx_id.saturating_add(1);
            ledger.next_tx_id = tx_id;
            ledger.pending_transfers.push(CpPendingTransfer {
                tx_id,
                policy_version,
                key,
                from,
                to,
                source_owner_epoch,
                expected_source_generation,
                amount,
            });
            ledger.quota_epoch = ledger.quota_epoch.saturating_add(1);
            Ok(QuotaLedgerReply::TransferBegun {
                tx_id,
                quota_epoch: ledger.quota_epoch,
            })
        }
        QuotaLedgerCommand::CommitTransfer {
            tx_id,
            policy_version,
            source_owner_epoch,
            expected_source_generation,
            actual_amount,
        } => {
            let Some(pos) = ledger
                .pending_transfers
                .iter()
                .position(|t| t.tx_id == tx_id)
            else {
                return Err(format!("unknown or already-settled transfer tx_id {tx_id}"));
            };
            let tx = ledger.pending_transfers[pos].clone();
            if policy_version != tx.policy_version || policy_version != ledger.policy_version {
                return Err(format!(
                    "transfer tx_id {tx_id} policy_version mismatch (tx={}, cmd={}, current={})",
                    tx.policy_version, policy_version, ledger.policy_version
                ));
            }
            if source_owner_epoch != tx.source_owner_epoch
                || expected_source_generation != tx.expected_source_generation
            {
                return Err(format!(
                    "stale transfer commit ack for tx_id {tx_id}: epoch/generation mismatch"
                ));
            }
            if !actual_amount.le_all(tx.amount) {
                return Err(format!(
                    "commit actual_amount {actual_amount:?} exceeds begun amount {:?}",
                    tx.amount
                ));
            }
            if let CpTransferParty::Shard(src) = tx.from {
                let Some(src_alloc) = ledger
                    .allocations
                    .iter_mut()
                    .find(|a| a.key == tx.key && a.shard == src)
                else {
                    return Err(format!("missing source allocation for tx_id {tx_id}"));
                };
                if src_alloc.generation != expected_source_generation {
                    return Err(format!(
                        "source generation changed before commit for tx_id {tx_id}"
                    ));
                }
                let remaining = src_alloc
                    .issued
                    .checked_sub(actual_amount)
                    .ok_or_else(|| "commit exceeds source issued allocation".to_owned())?;
                if !remaining.rate_requires_burst_ok() {
                    return Err("commit leaves source with burst=0 and rate_per_hour>0".into());
                }
                src_alloc.issued = remaining;
                src_alloc.generation = src_alloc.generation.saturating_add(1);
            }
            let (to_issued, to_generation) = if let Some(dst_alloc) = ledger
                .allocations
                .iter_mut()
                .find(|a| a.key == tx.key && a.shard == tx.to)
            {
                let next = dst_alloc
                    .issued
                    .checked_add(actual_amount)
                    .ok_or_else(|| "target allocation overflow".to_owned())?;
                if !next.rate_requires_burst_ok() {
                    return Err("commit leaves target with burst=0 and rate_per_hour>0".into());
                }
                dst_alloc.issued = next;
                dst_alloc.generation = dst_alloc.generation.saturating_add(1);
                (dst_alloc.issued, dst_alloc.generation)
            } else {
                if !actual_amount.rate_requires_burst_ok() {
                    return Err("commit leaves target with burst=0 and rate_per_hour>0".into());
                }
                ledger.allocations.push(CpShardAllocation {
                    key: tx.key.clone(),
                    shard: tx.to,
                    issued: actual_amount,
                    generation: 1,
                    initial_grant_boot_id: None,
                });
                ledger
                    .allocations
                    .sort_by(|a, b| a.key.cmp(&b.key).then_with(|| a.shard.cmp(&b.shard)));
                (actual_amount, 1)
            };
            ledger.pending_transfers.remove(pos);
            ledger.quota_epoch = ledger.quota_epoch.saturating_add(1);
            Ok(QuotaLedgerReply::TransferCommitted {
                tx_id,
                to: tx.to,
                to_issued,
                to_generation,
                quota_epoch: ledger.quota_epoch,
            })
        }
        QuotaLedgerCommand::AbortTransfer { tx_id, reason: _ } => {
            let Some(pos) = ledger
                .pending_transfers
                .iter()
                .position(|t| t.tx_id == tx_id)
            else {
                return Err(format!("unknown or already-settled transfer tx_id {tx_id}"));
            };
            ledger.pending_transfers.remove(pos);
            ledger.quota_epoch = ledger.quota_epoch.saturating_add(1);
            Ok(QuotaLedgerReply::TransferAborted {
                tx_id,
                quota_epoch: ledger.quota_epoch,
            })
        }
        QuotaLedgerCommand::AdvanceMinEffectiveMinute { minute } => {
            if let Some(cur) = ledger.min_effective_minute {
                if minute < cur {
                    return Err(format!(
                        "cannot move cluster min_effective_minute backward from {cur} to {minute}"
                    ));
                }
                if minute == cur {
                    return Ok(QuotaLedgerReply::MinEffectiveMinuteAdvanced {
                        min_effective_minute: cur,
                        quota_epoch: ledger.quota_epoch,
                    });
                }
            }
            ledger.min_effective_minute = Some(minute);
            ledger.quota_epoch = ledger.quota_epoch.saturating_add(1);
            Ok(QuotaLedgerReply::MinEffectiveMinuteAdvanced {
                min_effective_minute: minute,
                quota_epoch: ledger.quota_epoch,
            })
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn v2_catalog() -> CpReplicatedCatalog {
        let mut catalog = CpReplicatedCatalog::default();
        let resp = catalog.apply_request(CpRequest::BootstrapCluster {
            storage_nodes: vec![1, 2, 3],
            shared_shuffle_k: 4,
            initial_tablets: vec![
                SerTabletSpec {
                    scope_group: 0,
                    tablet_id: 1,
                    slot_start: 0,
                    slot_end_inclusive: 2047,
                    epoch: 1,
                    primary: 1,
                    secondary: Some(2),
                },
                SerTabletSpec {
                    scope_group: 0,
                    tablet_id: 2,
                    slot_start: 2048,
                    slot_end_inclusive: 4095,
                    epoch: 1,
                    primary: 2,
                    secondary: Some(3),
                },
            ],
        });
        assert!(matches!(resp, CpResponse::CatalogVersion(_)));
        let members: BTreeSet<u64> = [1, 2, 3].into();
        let voters: BTreeSet<u64> = [1, 2, 3].into();
        let raised = catalog.apply_entry(
            CpRequest::RaiseClusterVersion {
                version: A1_QUOTA_CLUSTER_VERSION,
                checked: members.clone(),
            },
            &members,
            &voters,
        );
        assert!(
            matches!(raised, CpResponse::CatalogVersion(_)),
            "{raised:?}"
        );
        catalog
    }

    #[test]
    fn w8_s10_quota_ledger_rejects_v1_and_batch_and_enforces_conservation_transfers() {
        let members: BTreeSet<u64> = [1, 2, 3].into();
        let voters: BTreeSet<u64> = [1, 2, 3].into();
        let s1 = CpShardId {
            scope_group: 0,
            tablet_id: 1,
        };
        let s2 = CpShardId {
            scope_group: 0,
            tablet_id: 2,
        };
        let key = CpBudgetKey::Scope(2);
        let ns_key = CpBudgetKey::Namespace("acme".into());

        // 1. V1 catalog rejects QuotaLedgerOp and omits quota_ledger on serialization.
        let mut v1 = CpReplicatedCatalog::default();
        let rej = v1.apply_entry(
            CpRequest::QuotaLedgerOp(QuotaLedgerCommand::AdvanceMinEffectiveMinute { minute: 100 }),
            &members,
            &voters,
        );
        assert!(matches!(rej, CpResponse::Rejected(_)), "{rej:?}");
        assert!(v1.quota_ledger.is_none());

        // 2. V2 catalog rejects QuotaLedgerOp wrapped inside CpRequest::Batch (must be atomic top-level).
        let mut cat = v2_catalog();
        let batch_rej = cat.apply_entry(
            CpRequest::Batch(vec![CpRequest::QuotaLedgerOp(
                QuotaLedgerCommand::AdvanceMinEffectiveMinute { minute: 100 },
            )]),
            &members,
            &voters,
        );
        assert!(
            matches!(batch_rej, CpResponse::Batch(ref r) if matches!(r[0], CpResponse::Rejected(_))),
            "{batch_rej:?}"
        );

        // 3. Publish policy for both product Scope(2) and Namespace("acme"): L=50, B=40, R=3600.
        let cat_ver_before = cat.catalog_version;
        let pub_resp = cat.apply_entry(
            CpRequest::QuotaLedgerOp(QuotaLedgerCommand::PublishPolicy {
                expected_policy_version: 0,
                policies: vec![
                    CpQuotaPolicyEntry {
                        key: key.clone(),
                        limits: CpQuotaAmounts {
                            active: 50,
                            burst: 40,
                            rate_per_hour: 3_600,
                        },
                    },
                    CpQuotaPolicyEntry {
                        key: ns_key.clone(),
                        limits: CpQuotaAmounts {
                            active: 50,
                            burst: 40,
                            rate_per_hour: 3_600,
                        },
                    },
                ],
            }),
            &members,
            &voters,
        );
        assert!(
            matches!(
                pub_resp,
                CpResponse::QuotaLedger(QuotaLedgerReply::PolicyPublished {
                    policy_version: 1,
                    ..
                })
            ),
            "{pub_resp:?}"
        );
        // Quota ledger mutations must NOT bump catalog_version (no router table thrash).
        assert_eq!(cat.catalog_version, cat_ver_before);

        // 4. Allocate initial seed from IdlePool with boot_id; replaying same boot_id is idempotent,
        //    replaying with a DIFFERENT boot_id (restart) is rejected (no free restart burst!).
        let alloc1 = cat.apply_entry(
            CpRequest::QuotaLedgerOp(QuotaLedgerCommand::AllocateFromIdle {
                policy_version: 1,
                key: key.clone(),
                to: s1,
                amount: CpQuotaAmounts {
                    active: 30,
                    burst: 25,
                    rate_per_hour: 2_000,
                },
                boot_id: Some("boot-1".into()),
            }),
            &members,
            &voters,
        );
        assert!(matches!(
            alloc1,
            CpResponse::QuotaLedger(QuotaLedgerReply::AllocationUpdated { generation: 1, .. })
        ));
        let replay_same = cat.apply_entry(
            CpRequest::QuotaLedgerOp(QuotaLedgerCommand::AllocateFromIdle {
                policy_version: 1,
                key: key.clone(),
                to: s1,
                amount: CpQuotaAmounts {
                    active: 30,
                    burst: 25,
                    rate_per_hour: 2_000,
                },
                boot_id: Some("boot-1".into()),
            }),
            &members,
            &voters,
        );
        assert!(matches!(
            replay_same,
            CpResponse::QuotaLedger(QuotaLedgerReply::AllocationUpdated {
                issued: CpQuotaAmounts {
                    active: 30,
                    burst: 25,
                    rate_per_hour: 2_000
                },
                generation: 1,
                ..
            })
        ));
        let restart_free_burst = cat.apply_entry(
            CpRequest::QuotaLedgerOp(QuotaLedgerCommand::AllocateFromIdle {
                policy_version: 1,
                key: key.clone(),
                to: s1,
                amount: CpQuotaAmounts {
                    active: 10,
                    burst: 10,
                    rate_per_hour: 1_000,
                },
                boot_id: Some("boot-2".into()),
            }),
            &members,
            &voters,
        );
        assert!(
            matches!(restart_free_burst, CpResponse::Rejected(_)),
            "restart must never obtain a second initial burst grant: {restart_free_burst:?}"
        );

        // 5. Two-phase Shard(s1) -> Shard(s2) transfer: BeginTransfer -> stale ack rejected -> CommitTransfer.
        let begun = cat.apply_entry(
            CpRequest::QuotaLedgerOp(QuotaLedgerCommand::BeginTransfer {
                policy_version: 1,
                key: key.clone(),
                from: CpTransferParty::Shard(s1),
                to: s2,
                source_owner_epoch: 1,
                expected_source_generation: 1,
                amount: CpQuotaAmounts {
                    active: 15,
                    burst: 10,
                    rate_per_hour: 1_000,
                },
            }),
            &members,
            &voters,
        );
        let tx_id = match begun {
            CpResponse::QuotaLedger(QuotaLedgerReply::TransferBegun { tx_id, .. }) => tx_id,
            other => panic!("expected TransferBegun, got {other:?}"),
        };
        // Concurrent second transfer from s1 while tx_id is pending must be rejected.
        let dup_begin = cat.apply_entry(
            CpRequest::QuotaLedgerOp(QuotaLedgerCommand::BeginTransfer {
                policy_version: 1,
                key: key.clone(),
                from: CpTransferParty::Shard(s1),
                to: s2,
                source_owner_epoch: 1,
                expected_source_generation: 1,
                amount: CpQuotaAmounts {
                    active: 5,
                    burst: 0,
                    rate_per_hour: 0,
                },
            }),
            &members,
            &voters,
        );
        assert!(matches!(dup_begin, CpResponse::Rejected(_)));

        // Stale ack with wrong generation must be rejected.
        let stale_commit = cat.apply_entry(
            CpRequest::QuotaLedgerOp(QuotaLedgerCommand::CommitTransfer {
                tx_id,
                policy_version: 1,
                source_owner_epoch: 1,
                expected_source_generation: 99,
                actual_amount: CpQuotaAmounts {
                    active: 10,
                    burst: 8,
                    rate_per_hour: 800,
                },
            }),
            &members,
            &voters,
        );
        assert!(matches!(stale_commit, CpResponse::Rejected(_)));

        // Valid CommitTransfer with actual_amount <= begun amount atomically moves budget s1 -> s2.
        let committed = cat.apply_entry(
            CpRequest::QuotaLedgerOp(QuotaLedgerCommand::CommitTransfer {
                tx_id,
                policy_version: 1,
                source_owner_epoch: 1,
                expected_source_generation: 1,
                actual_amount: CpQuotaAmounts {
                    active: 10,
                    burst: 8,
                    rate_per_hour: 800,
                },
            }),
            &members,
            &voters,
        );
        assert!(matches!(
            committed,
            CpResponse::QuotaLedger(QuotaLedgerReply::TransferCommitted {
                to_issued: CpQuotaAmounts {
                    active: 10,
                    burst: 8,
                    rate_per_hour: 800
                },
                to_generation: 1,
                ..
            })
        ));
        let ledger = cat.quota_ledger.as_ref().unwrap();
        assert_eq!(
            ledger.allocation_for(&key, s1).unwrap().issued,
            CpQuotaAmounts {
                active: 20,
                burst: 17,
                rate_per_hour: 1_200,
            }
        );
        assert_eq!(
            ledger.total_issued_for(&key),
            CpQuotaAmounts {
                active: 30,
                burst: 25,
                rate_per_hour: 2_000,
            }
        );
        assert_eq!(
            ledger.idle_for(&key),
            CpQuotaAmounts {
                active: 20,
                burst: 15,
                rate_per_hour: 1_600,
            }
        );

        // 6. Monotonic cluster min_effective_minute forbids backward clock rollback.
        let adv = cat.apply_entry(
            CpRequest::QuotaLedgerOp(QuotaLedgerCommand::AdvanceMinEffectiveMinute {
                minute: 29_965_000,
            }),
            &members,
            &voters,
        );
        assert!(matches!(
            adv,
            CpResponse::QuotaLedger(QuotaLedgerReply::MinEffectiveMinuteAdvanced {
                min_effective_minute: 29_965_000,
                ..
            })
        ));
        let rollback = cat.apply_entry(
            CpRequest::QuotaLedgerOp(QuotaLedgerCommand::AdvanceMinEffectiveMinute {
                minute: 29_964_999,
            }),
            &members,
            &voters,
        );
        assert!(matches!(rollback, CpResponse::Rejected(_)));

        // 7. Full catalog JSON roundtrip preserves every A1 quota ledger field cleanly.
        let bytes = serde_json::to_vec(&cat).unwrap();
        let roundtrip: CpReplicatedCatalog = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(roundtrip, cat);
    }
}
