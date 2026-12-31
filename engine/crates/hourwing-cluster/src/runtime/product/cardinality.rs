// SPDX-License-Identifier: Apache-2.0

use super::*;
use hashbrown::hash_map::Entry as FastEntry;
use hashbrown::{HashMap as FastHashMap, HashSet as FastHashSet};
use hourwing_router::{
    allocate_cluster_shard_budgets, CardinalityCost, HeldTokenBucket, QuotaDimension,
    ShardBudgetSlice,
};
use hourwing_tablet_contract::MonoMillis;
use std::time::{SystemTime, UNIX_EPOCH};

const ACTIVE_WINDOW_MS: i64 = 2 * 60 * 60 * 1000;
const EXPIRY_BUCKET_MS: i64 = 60 * 1000;
const ONE_HOUR_MS: u64 = 3_600_000;
pub(in crate::runtime) const MAX_INMEM_RECOVERY_DIR_SERIES: usize = 200_000;
type Identity = (TabletId, SeriesId);

/// Dimension key in the local per-shard cardinality ledger (product scope or tenant namespace).
#[derive(Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub(crate) enum BudgetKey {
    Scope(ScopeId),
    Namespace(Box<str>),
}

/// Stable logical shard identity `(scope_group, tablet_id)`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub(crate) struct ShardTarget {
    pub scope_group: ScopeGroupId,
    pub tablet_id: TabletId,
}

/// Per-`(budget_key, scope_group, tablet_id)` local accounting ledger entry (W8 Step 8/9).
#[derive(Clone, Debug)]
pub(crate) struct ShardLedgerEntry {
    pub issued_active: u64,
    pub issued_burst: u64,
    pub issued_rate_per_hour: u64,
    pub active: u64,
    pub pending_active: u64,
    pub held_expiry: u64,
    pub pending_new: u64,
    pub bucket: HeldTokenBucket,
    pub generation: u64,
    #[allow(dead_code)]
    pub owner_epoch: u64,
}

impl ShardLedgerEntry {
    pub(crate) fn new(
        issued_active: u64,
        issued_burst: u64,
        issued_rate_per_hour: u64,
        empty_at: Option<MonoMillis>,
        generation: u64,
        owner_epoch: u64,
    ) -> Self {
        let bucket = match empty_at {
            Some(boot) => {
                HeldTokenBucket::new_empty_at(issued_rate_per_hour, ONE_HOUR_MS, issued_burst, boot)
            }
            None => HeldTokenBucket::new(issued_rate_per_hour, ONE_HOUR_MS, issued_burst),
        };
        Self {
            issued_active,
            issued_burst,
            issued_rate_per_hour,
            active: 0,
            pending_active: 0,
            held_expiry: 0,
            pending_new: 0,
            bucket,
            generation,
            owner_epoch,
        }
    }

    /// Total occupied active capacity (`active + pending_active + held_expiry`).
    #[inline]
    pub(crate) fn occupied_active(&self) -> u64 {
        self.active
            .saturating_add(self.pending_active)
            .saturating_add(self.held_expiry)
    }

    /// Updates the issued shard budget slice at `now`, clamping free tokens to `new_cap - held`.
    pub(crate) fn reconfigure_budget(&mut self, slice: ShardBudgetSlice, now: MonoMillis) {
        self.issued_active = slice.max_active_series;
        if self.issued_burst != slice.new_series_burst
            || self.issued_rate_per_hour != slice.max_new_series_per_hour
        {
            self.issued_burst = slice.new_series_burst;
            self.issued_rate_per_hour = slice.max_new_series_per_hour;
            self.bucket
                .reconfigure(slice.max_new_series_per_hour, slice.new_series_burst, now);
        }
    }
}

pub(crate) mod activation;
mod blocks;
pub(crate) mod governance;
pub(crate) mod scheduler;
use blocks::{ActiveBlocks, DueBlocks, Update};

/// Compact 64-ID bitmap tracking active `schema_id == 0` identities recovered from large tablets
/// (> 200k directory series) or missing label spans, distinct from real schema-table overflow.
#[derive(Default)]
struct PendingSchemaBlocks {
    blocks: BTreeMap<u64, u64>,
    len: usize,
}

impl PendingSchemaBlocks {
    #[inline]
    fn is_empty(&self) -> bool {
        self.len == 0
    }

    #[cfg(test)]
    #[inline]
    fn len(&self) -> usize {
        self.len
    }

    fn insert(&mut self, id: SeriesId) {
        let (key, bit) = blocks::split(id);
        let mask = self.blocks.entry(key).or_default();
        if *mask & bit == 0 {
            *mask |= bit;
            self.len += 1;
        }
    }

    fn remove(&mut self, id: SeriesId) {
        let (key, bit) = blocks::split(id);
        if let Some(mask) = self.blocks.get_mut(&key) {
            if *mask & bit != 0 {
                *mask &= !bit;
                self.len = self.len.saturating_sub(1);
                if *mask == 0 {
                    self.blocks.remove(&key);
                }
            }
        }
    }

    fn clear_mask(&mut self, key: u64, expired_mask: u64) {
        if expired_mask == 0 {
            return;
        }
        if let Some(mask) = self.blocks.get_mut(&key) {
            let cleared = (*mask & expired_mask).count_ones() as usize;
            if cleared > 0 {
                *mask &= !expired_mask;
                self.len = self.len.saturating_sub(cleared);
                if *mask == 0 {
                    self.blocks.remove(&key);
                }
            }
        }
    }

    /// Pops up to `max_ids` pending `SeriesId`s in ascending ID order.
    fn take_batch(&mut self, max_ids: usize) -> Vec<SeriesId> {
        let mut out = Vec::with_capacity(max_ids.min(self.len));
        while out.len() < max_ids {
            let Some((&key, _)) = self.blocks.first_key_value() else {
                break;
            };
            let mut mask = *self.blocks.get(&key).unwrap_or(&0);
            while mask != 0 && out.len() < max_ids {
                let tz = mask.trailing_zeros();
                mask &= !(1u64 << tz);
                self.len = self.len.saturating_sub(1);
                out.push(SeriesId((key << 6) | u64::from(tz)));
            }
            if mask == 0 {
                self.blocks.remove(&key);
            } else if let Some(entry) = self.blocks.get_mut(&key) {
                *entry = mask;
            }
        }
        out
    }
}

/// Off-lock decoded metric & label names ready for safe `pool -> cardinality` schema backfill.
pub(in crate::runtime) struct ResolvedSchemaBackfill {
    pub series_id: SeriesId,
    pub scope: ScopeId,
    pub metric: Box<str>,
    pub label_names: Vec<Box<str>>,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub(crate) struct CardinalityConfig {
    pub scopes: BTreeMap<String, CardinalityLimits>,
    pub tenants: BTreeMap<String, CardinalityLimits>,
    /// Enables W8 schema active-series and windowed churn attribution tracking (defaults to `true`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub governance_enabled: Option<bool>,
}

impl CardinalityConfig {
    pub(crate) fn governance_enabled(&self) -> bool {
        self.governance_enabled.unwrap_or(true)
    }

    pub(crate) fn validate(&self) -> Result<(), String> {
        for scope in self.scopes.keys() {
            if scope != "default" && scope != "platform" {
                RouteKey::parse_user_key(scope)
                    .map_err(|e| format!("cardinality scope {scope:?}: {e}"))?;
            }
        }
        for namespace in self.tenants.keys() {
            let key = RouteKey::parse_user_key(namespace)
                .map_err(|e| format!("cardinality tenant {namespace:?}: {e}"))?;
            if key.subkey().is_some() {
                return Err(format!(
                    "cardinality tenant {namespace:?} must be a namespace"
                ));
            }
        }
        Ok(())
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub(crate) struct CardinalityLimits {
    max_active_series: Option<u64>,
    max_new_series_per_hour: Option<u64>,
    new_series_burst: Option<u64>,
}

impl CardinalityLimits {
    fn apply(self, defaults: QuotaLimits) -> QuotaLimits {
        QuotaLimits {
            max_active_series: self.max_active_series.unwrap_or(defaults.max_active_series),
            max_new_series_per_hour: self
                .max_new_series_per_hour
                .unwrap_or(defaults.max_new_series_per_hour),
            new_series_burst: self.new_series_burst.unwrap_or(defaults.new_series_burst),
            ..defaults
        }
    }
}

/// A tablet can be handed off without scanning or retaining the allocations
/// for the remaining tablets. Series IDs are unique within this shard.
#[derive(Default)]
struct ActiveTablet {
    scope_group: ScopeGroupId,
    tablet_generation: u64,
    identities: ActiveBlocks,
    expiry: BTreeMap<i64, DueBlocks>,
    expiry_buffers: usize,
    scopes: FastHashMap<ScopeId, u64>,
    schemas: FastHashMap<(ScopeId, u32), u64>,
    pending_schema_backfill: PendingSchemaBlocks,
    /// Reference count of in-flight write groups renewing an already-active `SeriesId` on this tablet.
    /// Prevents concurrent `expire()` from freeing capacity before the renewal settles (W8 Step 8 Race 1).
    pinned_renewals: FastHashMap<SeriesId, u32>,
    /// Capacity slots held across expiry while a pinned renewal WAL flush is in flight.
    /// Kept strictly separate from B1 `MinuteDeltaLog` expiration truth.
    held_expiry: FastHashMap<SeriesId, ScopeId>,
    held_expiry_by_scope: FastHashMap<ScopeId, u64>,
    /// Earliest timestamp from which this tablet has continuous minute-delta coverage (S4).
    continuous_since_ms: Option<i64>,
}

fn subtract(counts: &mut FastHashMap<ScopeId, u64>, scope: ScopeId, removed: u64) {
    if let FastEntry::Occupied(mut count) = counts.entry(scope) {
        *count.get_mut() -= removed;
        if *count.get() == 0 {
            count.remove();
        }
    }
}

fn subtract_schema(
    counts: &mut FastHashMap<(ScopeId, u32), u64>,
    key: (ScopeId, u32),
    removed: u64,
) {
    if let FastEntry::Occupied(mut count) = counts.entry(key) {
        let next = count.get().saturating_sub(removed);
        if next == 0 {
            count.remove();
        } else {
            *count.get_mut() = next;
        }
    }
}

pub(crate) struct PrimaryCardinality {
    config: CardinalityConfig,
    defaults: QuotaLimits,
    enforcer: QuotaEnforcer,
    empty_at: Option<MonoMillis>,
    /// A promoted tablet can have neither active identities nor a local bucket yet.
    /// Keep its refill origin until demotion, independent of active-series expiry.
    promoted_at: FastHashMap<TabletId, MonoMillis>,
    tablets: FastHashMap<TabletId, ActiveTablet>,
    /// Monotonically incremented per tablet on `forget_tablets` so stale in-flight group cleanups
    /// from a prior primary generation never mutate a newly installed tablet's counters.
    tablet_generations: FastHashMap<TabletId, u64>,
    next_expiry: i64,
    total: u64,
    active_by_scope: FastHashMap<ScopeId, u64>,
    /// Capacity slots held across expiry by in-flight pinned renewals, aggregated per scope.
    held_expiry_by_scope: FastHashMap<ScopeId, u64>,
    /// Cached `ScopeId -> tenant namespace` mapping so expiry/handoff update namespace ledgers in O(1).
    scope_to_namespace: FastHashMap<ScopeId, Box<str>>,
    /// Exact per-`(budget_key, scope_group, tablet_id)` local accounting ledger.
    shard_ledger: FastHashMap<(BudgetKey, ShardTarget), ShardLedgerEntry>,
    /// Optional A1 control-plane committed per-shard budget overrides (Step 10/11).
    /// When absent, static conservative A0 shard allocation is derived from `RoutingTableSnapshot`.
    a1_shard_overrides: FastHashMap<(BudgetKey, ShardTarget), ShardBudgetSlice>,
    /// Local A1 dynamic quota scheduling custody, monotonic release floor, and async borrow queue.
    pub(in crate::runtime) a1_state: scheduler::LocalA1State,
    /// In-flight reservations across concurrent disjoint-tablet primary write groups so
    /// per-scope and per-tenant quotas remain strictly enforced while WAL flushes run in parallel.
    in_flight_by_scope: FastHashMap<ScopeId, Projected>,
    /// Monotonic high-water mark observed inside the write lock for held-token settlement/refund.
    last_mono_now: MonoMillis,
    governance: governance::GovernanceState,
    wall_ms: i64,
    started_at_ms: i64,
    generation: u64,
    /// Monotonically incremented on node-wide topology/recovery/governance transitions
    /// (tablet forget/handoff, recovery, governance toggle) so 429 cache entries never cross epochs.
    global_attr_epoch: u64,
    /// Per-scope attribution version incremented on fresh `created` (including pure historical
    /// backfills with `active_until == None`), new active insertions, and scope expirations.
    /// Unrelated scopes and pure known-series renewals leave other scopes' versions untouched.
    scope_attr_versions: FastHashMap<ScopeId, u64>,
    backfill_cursor_tablet: Option<TabletId>,
}

impl PrimaryCardinality {
    pub(crate) fn new(
        defaults: QuotaLimits,
        config: CardinalityConfig,
        empty_at: Option<MonoMillis>,
    ) -> Self {
        let governance_enabled = config.governance_enabled();
        let now_ms = i64::try_from(
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap_or_default()
                .as_millis(),
        )
        .unwrap_or(0);
        Self {
            config,
            defaults,
            enforcer: QuotaEnforcer::new(defaults),
            empty_at,
            promoted_at: FastHashMap::new(),
            tablets: FastHashMap::new(),
            tablet_generations: FastHashMap::new(),
            next_expiry: i64::MAX,
            total: 0,
            active_by_scope: FastHashMap::new(),
            held_expiry_by_scope: FastHashMap::new(),
            scope_to_namespace: FastHashMap::new(),
            shard_ledger: FastHashMap::new(),
            a1_shard_overrides: FastHashMap::new(),
            a1_state: scheduler::LocalA1State::default(),
            in_flight_by_scope: FastHashMap::new(),
            last_mono_now: empty_at.unwrap_or(MonoMillis(0)),
            governance: governance::GovernanceState::new(governance_enabled),
            wall_ms: 0,
            started_at_ms: now_ms,
            generation: 0,
            global_attr_epoch: 0,
            scope_attr_versions: FastHashMap::new(),
            backfill_cursor_tablet: None,
        }
    }

    #[inline]
    fn bump_scope_attr_version(&mut self, scope: ScopeId) {
        let v = self.scope_attr_versions.entry(scope).or_default();
        *v = v.wrapping_add(1);
    }

    #[inline]
    fn bump_global_attr_epoch(&mut self) {
        self.global_attr_epoch = self.global_attr_epoch.wrapping_add(1);
    }

    #[inline]
    pub(in crate::runtime) fn scope_attr_cache_key(
        &self,
        scope: ScopeId,
        minute: i64,
    ) -> governance::Local429CacheKey {
        governance::Local429CacheKey {
            scope,
            global_epoch: self.global_attr_epoch,
            scope_version: self.scope_attr_versions.get(&scope).copied().unwrap_or(0),
            minute,
        }
    }

    /// Captures a lightweight O(blocks) snapshot for off-lock bounded 429 attribution (`D3–D5`):
    /// returns `Ok((cached, fallback))` on cache hit, or `Err((capture, fallback))` on miss.
    /// Never expands `Vec<SeriesId>` or scans unrelated scopes' minute logs under lock.
    #[allow(clippy::result_large_err)]
    pub(in crate::runtime) fn capture_local_429_snapshot(
        &mut self,
        scope: ScopeId,
        wall_ms: i64,
        cache: &Mutex<governance::Local429AttrCache>,
    ) -> Result<
        (
            governance::LocalScope15mAttribution,
            governance::Local429FallbackSummary,
        ),
        (
            governance::Local429Capture,
            governance::Local429FallbackSummary,
        ),
    > {
        self.expire();
        let cut_ms = (wall_ms / 1000) * 1000;
        let window_ms = 15 * 60 * 1000i64;
        let window_start_ms = governance::governance_window_start_ms(cut_ms, window_ms);
        let window_end_ms =
            (cut_ms.div_euclid(EXPIRY_BUCKET_MS) + 1).saturating_mul(EXPIRY_BUCKET_MS);
        let now_min = cut_ms.div_euclid(EXPIRY_BUCKET_MS);
        let cache_key = self.scope_attr_cache_key(scope, now_min);
        let fallback = self.governance.capture_fallback_summary(scope, wall_ms);
        if let Some(hit) = cache.lock().get(cache_key) {
            return Ok((hit, fallback));
        }
        if !self.governance.enabled {
            return Ok((
                governance::LocalScope15mAttribution {
                    incomplete_reason: Some("governance_disabled"),
                    ..Default::default()
                },
                fallback,
            ));
        }

        let mut current_active: BTreeMap<(TabletId, u64), u64> = BTreeMap::new();
        let mut continuous_since_ms = self.started_at_ms;
        for (&tablet_id, shard) in &self.tablets {
            if let Some(ts) = shard.continuous_since_ms {
                continuous_since_ms = continuous_since_ms.max(ts);
            }
            if shard.scopes.get(&scope).copied().unwrap_or(0) > 0 {
                shard.identities.visit_scope_blocks(|sc, block, mask| {
                    if sc == scope {
                        *current_active.entry((tablet_id, block)).or_default() |= mask;
                    }
                });
            }
        }
        let s_min = window_start_ms.div_euclid(EXPIRY_BUCKET_MS);
        let t_min = window_end_ms
            .saturating_sub(1)
            .max(window_start_ms)
            .div_euclid(EXPIRY_BUCKET_MS);
        let state_now_min = self.wall_ms.div_euclid(EXPIRY_BUCKET_MS);
        let blocks = self.governance.minute_log.reconstruct_scope_blocks(
            &current_active,
            scope,
            s_min,
            t_min,
            state_now_min,
        );
        let mut tablet_generations = BTreeMap::new();
        for tid in blocks.referenced_tablets() {
            let gen = self.tablet_generations.get(&tid).copied().unwrap_or(0);
            tablet_generations.insert(tid, gen);
        }
        Err((
            governance::Local429Capture {
                cache_key,
                blocks,
                tablet_generations,
                continuous_since_ms,
                window_start_ms,
                governance_enabled: true,
            },
            fallback,
        ))
    }

    /// Checks that every tablet referenced by `capture` still has the exact same `tablet_generation`
    /// (no forget/handoff/reinstall occurred while cloning `ReplicaSeriesDirectory` snapshots).
    pub(in crate::runtime) fn verify_capture_tablet_generations(
        &self,
        tablet_generations: &BTreeMap<TabletId, u64>,
    ) -> bool {
        tablet_generations.iter().all(|(&tid, &want_gen)| {
            self.tablet_generations.get(&tid).copied().unwrap_or(0) == want_gen
        })
    }

    pub(in crate::runtime) fn format_deferred_429_off_lock(
        rejection: &DeferredQuotaRejection,
        local_node_id: Option<u64>,
        fallback: &governance::Local429FallbackSummary,
        exact_local: &governance::LocalScope15mAttribution,
    ) -> ClusterHttpError {
        let batch_refs: Vec<&[u8]> = rejection
            .rejected_batch_labels
            .iter()
            .map(Vec::as_slice)
            .collect();
        let explained = governance::format_local_429_message(
            &rejection.route_key,
            rejection.tenant_namespace.as_deref(),
            rejection.dimension,
            rejection.limit,
            rejection.observed,
            rejection.cluster_limits,
            rejection.rate_estimate,
            rejection.shard_ctx,
            &batch_refs,
            local_node_id,
            fallback,
            exact_local,
        );
        ClusterHttpError::new(429, "quota_exceeded", explained, true)
    }

    #[cfg_attr(not(test), allow(dead_code))]
    pub(in crate::runtime) fn format_deferred_429(
        &self,
        rejection: &DeferredQuotaRejection,
        local_node_id: Option<u64>,
        exact_local: Option<&governance::LocalScope15mAttribution>,
    ) -> ClusterHttpError {
        let batch_refs: Vec<&[u8]> = rejection
            .rejected_batch_labels
            .iter()
            .map(Vec::as_slice)
            .collect();
        let explained = self.governance.explain_quota_exceeded_exact(
            rejection.scope,
            &rejection.route_key,
            rejection.tenant_namespace.as_deref(),
            rejection.dimension,
            rejection.limit,
            rejection.observed,
            rejection.cluster_limits,
            rejection.rate_estimate,
            rejection.shard_ctx,
            &batch_refs,
            rejection.wall_ms,
            local_node_id,
            exact_local,
        );
        ClusterHttpError::new(429, "quota_exceeded", explained, true)
    }

    #[inline]
    fn note_mono_now(&mut self, now: MonoMillis) -> MonoMillis {
        if now > self.last_mono_now {
            self.last_mono_now = now;
        }
        self.last_mono_now
    }

    #[cfg(test)]
    #[inline]
    pub(crate) fn held_expiry_for_scope(&self, scope: ScopeId) -> u64 {
        self.held_expiry_by_scope.get(&scope).copied().unwrap_or(0)
    }

    #[cfg(test)]
    pub(crate) fn shard_ledger_entry(
        &self,
        key: &BudgetKey,
        target: ShardTarget,
    ) -> Option<&ShardLedgerEntry> {
        self.shard_ledger.get(&(key.clone(), target))
    }

    /// Installs or updates an A1 control-plane committed shard budget slice for `(key, target)`.
    pub(crate) fn apply_a1_shard_budget(
        &mut self,
        key: BudgetKey,
        target: ShardTarget,
        slice: ShardBudgetSlice,
        now: MonoMillis,
    ) {
        let now = self.note_mono_now(now);
        self.a1_shard_overrides.insert((key.clone(), target), slice);
        if let Some(entry) = self.shard_ledger.get_mut(&(key, target)) {
            entry.reconfigure_budget(slice, now);
        }
    }

    /// Computes the conservative `(L, B, R)` slice for `(key, target)` and the total number of
    /// reachable shards for `key` under `snapshot` (or A1 control-plane overrides when present).
    fn resolve_shard_budget(
        &self,
        snapshot: &RoutingTableSnapshot,
        key: &BudgetKey,
        cluster_limits: QuotaLimits,
        target: ShardTarget,
    ) -> (ShardBudgetSlice, usize) {
        let weighted_raw = match key {
            BudgetKey::Scope(scope) => snapshot
                .reachable_tablets_for_scope_with_promoted(*scope, false)
                .unwrap_or_default(),
            BudgetKey::Namespace(ns) => snapshot
                .reachable_tablets_for_namespace(ns)
                .unwrap_or_default(),
        };
        let reachable_count = weighted_raw.len();
        if let Some(&override_slice) = self.a1_shard_overrides.get(&(key.clone(), target)) {
            return (override_slice, reachable_count.max(2));
        }
        let weighted: Vec<((ScopeGroupId, TabletId), u64)> = weighted_raw
            .into_iter()
            .map(|(g, t, w)| ((g, t), w))
            .collect();
        let alloc = allocate_cluster_shard_budgets(cluster_limits, &weighted);
        let slice = alloc
            .get(&(target.scope_group, target.tablet_id))
            .copied()
            .unwrap_or_default();
        (slice, reachable_count)
    }

    fn bucket_empty_at(&self, tablet: TabletId) -> Option<MonoMillis> {
        self.promoted_at.get(&tablet).copied().or(self.empty_at)
    }

    /// Ensures a per-shard ledger entry exists for `(key, target)`, seeding its `active` and
    /// `held_expiry` counters from any already-recovered identities on `target.tablet_id`.
    fn ensure_shard_ledger_entry(
        &mut self,
        snapshot: &RoutingTableSnapshot,
        key: &BudgetKey,
        target: ShardTarget,
        slice: ShardBudgetSlice,
        tablet_generation: u64,
        now: MonoMillis,
    ) {
        if let Some(entry) = self.shard_ledger.get_mut(&(key.clone(), target)) {
            entry.reconfigure_budget(slice, now);
            return;
        }
        let (init_active, init_held) = if let Some(shard) = self.tablets.get(&target.tablet_id) {
            match key {
                BudgetKey::Scope(scope) => (
                    shard.scopes.get(scope).copied().unwrap_or(0),
                    shard.held_expiry_by_scope.get(scope).copied().unwrap_or(0),
                ),
                BudgetKey::Namespace(ns) => {
                    let mut seen: FastHashSet<ScopeId> = FastHashSet::new();
                    let mut active = 0u64;
                    let mut held = 0u64;
                    for &s in snapshot.scopes_in_namespace(ns) {
                        if seen.insert(s) {
                            active =
                                active.saturating_add(shard.scopes.get(&s).copied().unwrap_or(0));
                            held = held.saturating_add(
                                shard.held_expiry_by_scope.get(&s).copied().unwrap_or(0),
                            );
                        }
                    }
                    for (&s, mapped_ns) in &self.scope_to_namespace {
                        if mapped_ns.as_ref() == ns.as_ref() && seen.insert(s) {
                            active =
                                active.saturating_add(shard.scopes.get(&s).copied().unwrap_or(0));
                            held = held.saturating_add(
                                shard.held_expiry_by_scope.get(&s).copied().unwrap_or(0),
                            );
                        }
                    }
                    (active, held)
                }
            }
        } else {
            (0, 0)
        };
        let mut entry = ShardLedgerEntry::new(
            slice.max_active_series,
            slice.new_series_burst,
            slice.max_new_series_per_hour,
            self.bucket_empty_at(target.tablet_id),
            tablet_generation,
            0,
        );
        entry.active = init_active;
        entry.held_expiry = init_held;
        self.shard_ledger.insert((key.clone(), target), entry);
    }

    fn adjust_shard_active(
        shard_ledger: &mut FastHashMap<(BudgetKey, ShardTarget), ShardLedgerEntry>,
        scope_to_namespace: &FastHashMap<ScopeId, Box<str>>,
        target: ShardTarget,
        scope: ScopeId,
        delta_active: i64,
        delta_held_expiry: i64,
    ) {
        let apply = |entry: &mut ShardLedgerEntry| {
            if delta_active >= 0 {
                entry.active = entry.active.saturating_add(delta_active as u64);
            } else {
                entry.active = entry.active.saturating_sub(delta_active.unsigned_abs());
            }
            if delta_held_expiry >= 0 {
                entry.held_expiry = entry.held_expiry.saturating_add(delta_held_expiry as u64);
            } else {
                entry.held_expiry = entry
                    .held_expiry
                    .saturating_sub(delta_held_expiry.unsigned_abs());
            }
        };
        if let Some(entry) = shard_ledger.get_mut(&(BudgetKey::Scope(scope), target)) {
            apply(entry);
        }
        if let Some(ns) = scope_to_namespace.get(&scope) {
            if let Some(entry) = shard_ledger.get_mut(&(BudgetKey::Namespace(ns.clone()), target)) {
                apply(entry);
            }
        }
    }

    #[inline]
    pub(crate) fn config(&self) -> &CardinalityConfig {
        &self.config
    }

    #[inline]
    pub(crate) fn defaults(&self) -> QuotaLimits {
        self.defaults
    }

    pub(in crate::runtime) fn record_quota_rejection(&mut self) {
        self.governance.quota_rejections = self.governance.quota_rejections.saturating_add(1);
    }

    pub(crate) fn governance_metrics(&self) -> (bool, usize, usize, u64) {
        (
            self.governance.enabled,
            self.governance.registry.tracked_schemas(),
            self.governance.churn.approx_bytes(),
            self.governance.quota_rejections,
        )
    }

    pub(crate) fn governance_snapshot(
        &mut self,
        window_ms: i64,
        scope_filter: Option<&BTreeSet<ScopeId>>,
    ) -> governance::NodeGovernanceSnapshot {
        self.expire();
        self.governance
            .snapshot(self.wall_ms, window_ms, &self.active_by_scope, scope_filter)
    }

    pub(super) fn governance_snapshot_at(
        &mut self,
        window_ms: i64,
        cut_ms: i64,
        scope_filter: Option<&BTreeSet<ScopeId>>,
    ) -> governance::NodeGovernanceSnapshot {
        self.prepare_governance_capture();
        self.governance.snapshot_read_only(
            self.wall_ms,
            cut_ms,
            window_ms,
            &self.active_by_scope,
            scope_filter,
            true,
        )
    }

    #[inline]
    pub(in crate::runtime) fn can_capture_governance_read_only(&self) -> bool {
        let now = self.current_wall_ms();
        let release_wall_ms = self.a1_state.effective_release_wall_ms(now);
        let now_min = now.div_euclid(EXPIRY_BUCKET_MS);
        self.next_expiry > release_wall_ms && !self.governance.churn.needs_prune(now_min)
    }

    /// Read-only compact snapshot + block capture (runs under `cardinality.read()` without blocking writers).
    #[allow(clippy::type_complexity)]
    pub(in crate::runtime) fn capture_compact_governance_read_only(
        &self,
        window_ms: i64,
        window_start_ms: i64,
        window_end_ms: i64,
        include_exact: bool,
        include_metric_label_sketches: bool,
        scope_filter: Option<&BTreeSet<ScopeId>>,
    ) -> (
        governance::NodeGovernanceSnapshot,
        BTreeMap<ScopeId, governance::ScopeWindowBlocks>,
        BTreeMap<ScopeId, Vec<governance::CompactMetricAttributionEntry>>,
        i64,
    ) {
        let wall_ms = self.current_wall_ms();
        // The exclusive end is the minute boundary after the gateway cut. Keep the
        // actual capture time for generation and for undoing later active-set deltas.
        let summary = self.governance.snapshot_read_only(
            wall_ms,
            window_end_ms.saturating_sub(1),
            window_ms,
            &self.active_by_scope,
            scope_filter,
            include_metric_label_sketches,
        );
        if !summary.enabled || !include_exact {
            return (summary, BTreeMap::new(), BTreeMap::new(), wall_ms);
        }
        let (blocks, fast, cont_since) = self.reconstruct_window_compact_capture_read_only(
            wall_ms,
            window_start_ms,
            window_end_ms,
            scope_filter,
        );
        (summary, blocks, fast, cont_since)
    }

    pub(super) fn recover(&mut self, pool: &PersistentTabletPool<RealFs, SystemMonoClock>) {
        self.recover_selected(pool, |_| true);
    }

    pub(super) fn recover_selected(
        &mut self,
        pool: &PersistentTabletPool<RealFs, SystemMonoClock>,
        include: impl FnMut(TabletId) -> bool,
    ) {
        self.recover_selected_with_threshold(pool, include, MAX_INMEM_RECOVERY_DIR_SERIES);
    }

    pub(super) fn recover_selected_with_threshold<
        F: hourwing_faultfs::Fs,
        C: hourwing_tablet_contract::Clock,
    >(
        &mut self,
        pool: &PersistentTabletPool<F, C>,
        include: impl FnMut(TabletId) -> bool,
        inmem_dir_threshold: usize,
    ) {
        self.expire();
        let mut small_tablet: FastHashMap<TabletId, bool> = FastHashMap::new();
        let gov_enabled = self.governance.enabled;
        let mut recovered_tablets: FastHashSet<TabletId> = FastHashSet::new();
        pool.visit_selected_primary_series_since(
            self.wall_ms - ACTIVE_WINDOW_MS - EXPIRY_BUCKET_MS,
            include,
            |tablet, scope, id, ts| {
                recovered_tablets.insert(tablet);
                let expiry = expiry_of(ts);
                if expiry > self.wall_ms {
                    let schema_id = if gov_enabled {
                        let is_small = *small_tablet.entry(tablet).or_insert_with(|| {
                            pool.tablet_directory_with_gen(tablet)
                                .is_ok_and(|(dir, _)| dir.len() <= inmem_dir_threshold)
                        });
                        if is_small {
                            pool.tablet_directory_with_gen(tablet)
                                .ok()
                                .and_then(|(dir, _)| dir.get(id))
                                .map(|def| {
                                    self.governance
                                        .registry
                                        .intern_from_labels(scope, &def.canonical_labels)
                                })
                        } else {
                            // Large tablet (> 200k): defer schema resolution to bounded S6 background backfill.
                            None
                        }
                    } else {
                        None
                    };
                    // Recovery loads current active state directly WITHOUT writing minute delta/created.
                    self.mark_active_internal((tablet, id), scope, expiry, schema_id, false);
                }
            },
        );
        for tid in recovered_tablets {
            if let Some(shard) = self.tablets.get_mut(&tid) {
                shard.continuous_since_ms = Some(self.wall_ms);
            }
        }
        self.bump_global_attr_epoch();
    }

    /// Returns `true` if any active tablet still has deferred `schema_id == 0` identities waiting
    /// for S6 background schema backfill.
    #[inline]
    pub(in crate::runtime) fn has_pending_schema_backfill(&self) -> bool {
        self.governance.enabled
            && self
                .tablets
                .values()
                .any(|t| !t.pending_schema_backfill.is_empty())
    }

    #[cfg(test)]
    pub(in crate::runtime) fn pending_schema_backfill_count(&self) -> usize {
        self.tablets
            .values()
            .map(|t| t.pending_schema_backfill.len())
            .sum()
    }

    /// Pops up to `max_ids` currently-active `schema_id == 0` identities from the next tablet in
    /// round-robin order for off-lock directory resolution. Expired or already-upgraded IDs are
    /// silently pruned so they are never decoded or resurrected.
    pub(in crate::runtime) fn take_schema_backfill_batch(
        &mut self,
        max_ids: usize,
    ) -> Option<(TabletId, Vec<(SeriesId, ScopeId)>)> {
        if !self.governance.enabled || max_ids == 0 {
            return None;
        }
        let mut pending_tablets: Vec<TabletId> = self
            .tablets
            .iter()
            .filter(|(_, t)| !t.pending_schema_backfill.is_empty())
            .map(|(&tid, _)| tid)
            .collect();
        if pending_tablets.is_empty() {
            self.backfill_cursor_tablet = None;
            return None;
        }
        pending_tablets.sort_unstable();
        let start_idx = self
            .backfill_cursor_tablet
            .and_then(|prev| pending_tablets.iter().position(|&t| t > prev))
            .unwrap_or(0);
        let wall_ms = self.current_wall_ms();
        for offset in 0..pending_tablets.len() {
            let tid = pending_tablets[(start_idx + offset) % pending_tablets.len()];
            self.backfill_cursor_tablet = Some(tid);
            let Some(shard) = self.tablets.get_mut(&tid) else {
                continue;
            };
            let mut active_batch = Vec::new();
            while active_batch.len() < max_ids && !shard.pending_schema_backfill.is_empty() {
                let raw_ids = shard
                    .pending_schema_backfill
                    .take_batch(max_ids - active_batch.len());
                for sid in raw_ids {
                    if let Some(stamp) = shard.identities.get(&sid) {
                        if stamp.schema_id == 0 && stamp.expiry > wall_ms {
                            active_batch.push((sid, stamp.scope));
                        }
                    }
                }
            }
            if !active_batch.is_empty() {
                return Some((tid, active_batch));
            }
        }
        None
    }

    /// Re-queues unprocessed backfill candidates (e.g. when a 1ms budget expires early), keeping
    /// only identities that are still active with `schema_id == 0`.
    pub(in crate::runtime) fn requeue_schema_backfill(
        &mut self,
        tablet: TabletId,
        entries: &[(SeriesId, ScopeId)],
    ) {
        if !self.governance.enabled {
            return;
        }
        let wall_ms = self.current_wall_ms();
        let Some(shard) = self.tablets.get_mut(&tablet) else {
            return;
        };
        for &(sid, expected_scope) in entries {
            if let Some(stamp) = shard.identities.get(&sid) {
                if stamp.scope == expected_scope && stamp.schema_id == 0 && stamp.expiry > wall_ms {
                    shard.pending_schema_backfill.insert(sid);
                }
            }
        }
    }

    /// Applies off-lock resolved schema keys for `tablet` strictly under `pool -> cardinality` lock order.
    /// Guarantees:
    /// - Never resurrects an expired or absent `SeriesId`;
    /// - Never alters active counts, churn new-series counts, or TTL (`stamp.expiry`);
    /// - Skips silently if the tablet was demoted, scope changed, or `schema_id` was already upgraded.
    pub(in crate::runtime) fn apply_resolved_schema_backfill(
        &mut self,
        tablet: TabletId,
        resolved: &[ResolvedSchemaBackfill],
    ) -> usize {
        if !self.governance.enabled || resolved.is_empty() {
            return 0;
        }
        let wall_ms = self.current_wall_ms();
        let mut upgraded = 0usize;
        for item in resolved {
            let current = self
                .tablets
                .get(&tablet)
                .and_then(|shard| shard.identities.get(&item.series_id));
            let Some(stamp) = current else {
                continue;
            };
            if stamp.scope != item.scope || stamp.schema_id != 0 || stamp.expiry <= wall_ms {
                if let Some(shard) = self.tablets.get_mut(&tablet) {
                    shard.pending_schema_backfill.remove(item.series_id);
                }
                continue;
            }
            let sid = self.governance.registry.intern_metric_and_label_names(
                stamp.scope,
                &item.metric,
                &item.label_names,
            );
            if sid != 0 {
                self.mark_active_with_schema(
                    (tablet, item.series_id),
                    stamp.scope,
                    stamp.expiry,
                    Some(sid),
                );
                upgraded += 1;
            }
        }
        upgraded
    }

    // A returning old primary may have recovered these identities from its disk.
    // Fencing or installing it as a secondary transfers accounting to the new primary.
    pub(super) fn forget_tablets(&mut self, tablets: &FastHashSet<TabletId>) {
        let mut changed = false;
        for id in tablets {
            let next_gen = self.tablet_generations.entry(*id).or_default();
            *next_gen = next_gen.wrapping_add(1);
            self.promoted_at.remove(id);
            self.shard_ledger
                .retain(|(_, target), _| target.tablet_id != *id);
            // Always forget minute_log entries for this tablet even if it only held pure
            // historical backfills (`active_until == None`) and had no entry in `self.tablets`.
            if self.governance.enabled {
                self.governance.minute_log.forget_tablet(*id);
            }
            if let Some(tablet) = self.tablets.remove(id) {
                changed = true;
                self.total -= tablet.identities.len() as u64;
                for (scope, count) in tablet.scopes {
                    subtract(&mut self.active_by_scope, scope, count);
                }
                for (scope, count) in tablet.held_expiry_by_scope {
                    subtract(&mut self.held_expiry_by_scope, scope, count);
                }
                if self.governance.enabled {
                    for ((scope, schema_id), count) in tablet.schemas {
                        self.governance.registry.sub_active(scope, schema_id, count);
                    }
                }
            }
        }
        if !tablets.is_empty() {
            self.bump_global_attr_epoch();
        }
        if changed {
            if self.governance.enabled {
                self.governance.registry.recycle_zero_ref(64);
            }
            self.generation = self.generation.wrapping_add(1);
        }
    }

    pub(crate) fn active_series_total(&self) -> u64 {
        self.total
    }

    /// Exact hash and group buffer capacities. Excludes tree nodes, quota
    /// reservations and allocator overhead. Cost is proportional to tablets.
    pub(super) fn buffer_bytes(&self) -> usize {
        self.tablets
            .values()
            .map(|shard| {
                shard.identities.buffer_bytes()
                    + shard.expiry_buffers
                    + shard.scopes.allocation_size()
            })
            .sum()
    }

    pub(super) fn tablet_loads(&self) -> BTreeMap<u64, u64> {
        self.tablets
            .iter()
            .map(|(id, tablet)| (id.0, tablet.identities.len() as u64))
            .collect()
    }

    fn active_entry(&self, id: Identity) -> Option<(ScopeId, i64)> {
        self.tablets
            .get(&id.0)?
            .identities
            .get(&id.1)
            .map(|stamp| (stamp.scope, stamp.expiry))
    }

    pub(crate) fn active_series_by_scope(&self) -> BTreeMap<u32, u64> {
        self.active_by_scope
            .iter()
            .filter(|(_, &count)| count > 0)
            .map(|(scope, &count)| (scope.0, count))
            .collect()
    }

    #[inline]
    fn current_wall_ms(&self) -> i64 {
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default();
        self.wall_ms
            .max(i64::try_from(now.as_millis()).unwrap_or(i64::MAX))
    }

    /// Returns `Some((generation, wall_ms))` when no tracked series has expired at the current wall
    /// clock, allowing read-only concurrent callers to pre-check steady-state active series off
    /// `pool.write()` with a single clock read per group.
    #[inline]
    pub(in crate::runtime) fn unexpired_generation_and_wall(&self) -> Option<(u64, i64)> {
        let now = self.current_wall_ms();
        (self.next_expiry > now).then_some((self.generation, now))
    }

    /// Returns `true` when `expected_gen` is still current and no tracked series has expired since.
    #[inline]
    pub(in crate::runtime) fn is_clean_at(&self, expected_gen: u64) -> bool {
        self.generation == expected_gen && self.next_expiry > self.current_wall_ms()
    }

    #[inline]
    pub(in crate::runtime) fn for_tablet_at(
        &self,
        tablet: TabletId,
        wall_ms: i64,
    ) -> TabletCardinality<'_> {
        TabletCardinality {
            tablet,
            active: self.tablets.get(&tablet),
            wall_ms,
            governance_enabled: self.governance.enabled,
        }
    }

    pub(in crate::runtime) fn expire(&mut self) {
        self.wall_ms = self.current_wall_ms();
        let release_wall_ms = self.a1_state.effective_release_wall_ms(self.wall_ms);
        if self.next_expiry > release_wall_ms {
            return;
        }
        let mut evicted = false;
        self.next_expiry = i64::MAX;
        let mut evicted_scopes: FastHashSet<ScopeId> = FastHashSet::new();
        let active_by_scope = &mut self.active_by_scope;
        let held_expiry_by_scope = &mut self.held_expiry_by_scope;
        let scope_to_namespace = &self.scope_to_namespace;
        let shard_ledger = &mut self.shard_ledger;
        let governance = &mut self.governance;
        let total = &mut self.total;
        let wall_ms = release_wall_ms;
        let next_expiry = &mut self.next_expiry;
        self.tablets.retain(|&tablet_id, tablet| {
            let target = ShardTarget {
                scope_group: tablet.scope_group,
                tablet_id,
            };
            while let Some((&expiry, _)) = tablet.expiry.first_key_value() {
                if expiry > wall_ms {
                    *next_expiry = (*next_expiry).min(expiry);
                    break;
                }
                let (_, due) = tablet.expiry.pop_first().expect("front bucket");
                tablet.expiry_buffers -= due.allocation_size();
                // Expiration is always recorded in its ORIGINAL deadline bucket `(deadline - 1) / 60000`,
                // never the delayed sweep time, so backward XOR reconstruction at any `S` is exact.
                let expire_bucket = expiry.saturating_sub(1).div_euclid(EXPIRY_BUCKET_MS);
                for key in due.keys() {
                    tablet
                        .identities
                        .expire(key, expiry, |scope, schema_id, mask, count| {
                            evicted = true;
                            tablet.pending_schema_backfill.clear_mask(key, mask);
                            subtract(&mut tablet.scopes, scope, count);
                            subtract(active_by_scope, scope, count);
                            evicted_scopes.insert(scope);
                            let mut held_promoted: u64 = 0;
                            if !tablet.pinned_renewals.is_empty() {
                                let mut m = mask;
                                while m != 0 {
                                    let tz = m.trailing_zeros();
                                    m &= !(1u64 << tz);
                                    let sid = SeriesId((key << 6) | u64::from(tz));
                                    if tablet.pinned_renewals.contains_key(&sid)
                                        && tablet.held_expiry.insert(sid, scope).is_none()
                                    {
                                        held_promoted += 1;
                                    }
                                }
                                if held_promoted > 0 {
                                    *tablet.held_expiry_by_scope.entry(scope).or_default() +=
                                        held_promoted;
                                    *held_expiry_by_scope.entry(scope).or_default() +=
                                        held_promoted;
                                }
                            }
                            Self::adjust_shard_active(
                                shard_ledger,
                                scope_to_namespace,
                                target,
                                scope,
                                -(count as i64),
                                held_promoted as i64,
                            );
                            if governance.enabled {
                                subtract_schema(&mut tablet.schemas, (scope, schema_id), count);
                                governance.registry.sub_active(scope, schema_id, count);
                                governance.minute_log.record_delta(
                                    tablet_id,
                                    scope,
                                    expire_bucket,
                                    key,
                                    mask,
                                );
                            }
                            *total -= count;
                        });
                }
            }
            tablet.identities.shrink();
            tablet.identities.len() > 0
                || !tablet.pinned_renewals.is_empty()
                || !tablet.held_expiry.is_empty()
        });
        if evicted {
            for scope in evicted_scopes {
                self.bump_scope_attr_version(scope);
            }
            if self.governance.enabled {
                let now_minute = self.wall_ms.div_euclid(EXPIRY_BUCKET_MS);
                self.governance.minute_log.prune(now_minute);
                self.governance.registry.recycle_zero_ref(64);
            }
            self.generation = self.generation.wrapping_add(1);
        }
    }

    #[cfg(test)]
    fn mark_active(&mut self, id: Identity, scope: ScopeId, expiry: i64) {
        self.mark_active_with_schema(id, scope, expiry, None);
    }

    fn mark_active_with_schema(
        &mut self,
        id: Identity,
        scope: ScopeId,
        expiry: i64,
        schema_id: Option<u32>,
    ) {
        self.mark_active_internal(id, scope, expiry, schema_id, true);
    }

    #[cfg_attr(not(test), allow(dead_code))]
    fn mark_active_with_schema_in_group(
        &mut self,
        id: Identity,
        scope_group: ScopeGroupId,
        scope: ScopeId,
        expiry: i64,
        schema_id: Option<u32>,
    ) {
        if let Some(shard) = self.tablets.get_mut(&id.0) {
            shard.scope_group = scope_group;
        }
        self.mark_active_internal(id, scope, expiry, schema_id, true);
        if let Some(shard) = self.tablets.get_mut(&id.0) {
            shard.scope_group = scope_group;
        }
    }

    fn mark_active_internal(
        &mut self,
        (tablet, id): Identity,
        scope: ScopeId,
        expiry: i64,
        schema_id: Option<u32>,
        record_minute_delta: bool,
    ) {
        let wall_ms = self.wall_ms;
        let started_at_ms = self.started_at_ms;
        let tablet_generation = self.tablet_generations.get(&tablet).copied().unwrap_or(0);
        let shard = self.tablets.entry(tablet).or_insert_with(|| ActiveTablet {
            tablet_generation,
            continuous_since_ms: Some(started_at_ms.min(wall_ms)),
            ..ActiveTablet::default()
        });
        let target = ShardTarget {
            scope_group: shard.scope_group,
            tablet_id: tablet,
        };
        let (key, update) = shard.identities.mark(id, scope, expiry, schema_id);
        let mut added_new = false;
        match update {
            Update::Unchanged => return,
            Update::Added {
                schema_id: stored_sid,
            } => {
                let mut released_held: i64 = 0;
                if let Some(held_scope) = shard.held_expiry.remove(&id) {
                    subtract(&mut shard.held_expiry_by_scope, held_scope, 1);
                    subtract(&mut self.held_expiry_by_scope, held_scope, 1);
                    if held_scope == scope {
                        released_held = -1;
                    } else {
                        Self::adjust_shard_active(
                            &mut self.shard_ledger,
                            &self.scope_to_namespace,
                            target,
                            held_scope,
                            0,
                            -1,
                        );
                    }
                }
                *shard.scopes.entry(scope).or_default() += 1;
                *self.active_by_scope.entry(scope).or_default() += 1;
                Self::adjust_shard_active(
                    &mut self.shard_ledger,
                    &self.scope_to_namespace,
                    target,
                    scope,
                    1,
                    released_held,
                );
                if self.governance.enabled {
                    *shard.schemas.entry((scope, stored_sid)).or_default() += 1;
                    self.governance.registry.add_active(scope, stored_sid, 1);
                    if record_minute_delta {
                        let cur_bucket = wall_ms.div_euclid(EXPIRY_BUCKET_MS);
                        let (_, bit) = blocks::split(id);
                        self.governance
                            .minute_log
                            .record_delta(tablet, scope, cur_bucket, key, bit);
                    }
                    // `None` means schema resolution was deferred (large tablet recovery / missing span),
                    // whereas `Some(0)` means resolution was attempted and hit real table overflow.
                    if schema_id.is_none() && stored_sid == 0 {
                        shard.pending_schema_backfill.insert(id);
                    } else if stored_sid != 0 && !shard.pending_schema_backfill.is_empty() {
                        shard.pending_schema_backfill.remove(id);
                    }
                }
                self.total += 1;
                added_new = true;
            }
            Update::Extended {
                remove_deadline,
                upgraded_schema,
            } => {
                if let Some(new_sid) = upgraded_schema {
                    if self.governance.enabled {
                        shard.pending_schema_backfill.remove(id);
                        subtract_schema(&mut shard.schemas, (scope, 0), 1);
                        *shard.schemas.entry((scope, new_sid)).or_default() += 1;
                        self.governance.registry.sub_active(scope, 0, 1);
                        self.governance.registry.add_active(scope, new_sid, 1);
                    }
                }
                if let Some(old) = remove_deadline {
                    if let Some(bucket) = shard.expiry.get_mut(&old) {
                        shard.expiry_buffers -= bucket.allocation_size();
                        let empty = bucket.remove(key);
                        shard.expiry_buffers += bucket.allocation_size();
                        if empty {
                            shard.expiry.remove(&old);
                        }
                    }
                }
            }
        }
        self.next_expiry = self.next_expiry.min(expiry);
        let due = shard.expiry.entry(expiry).or_default();
        shard.expiry_buffers -= due.allocation_size();
        due.insert(key);
        shard.expiry_buffers += due.allocation_size();
        if added_new {
            self.bump_scope_attr_version(scope);
        }
        self.generation = self.generation.wrapping_add(1);
    }

    /// Reconstructs the exact active-at-`S` baseline and `[S, T)` fresh-created `SeriesId` sets
    /// for all local primary tablets matching `scope_filter` via backward XOR over `MinuteDeltaLog`,
    /// along with the conservative node `continuous_since_ms` coverage watermark.
    pub(in crate::runtime) fn reconstruct_window_identities(
        &mut self,
        window_start_ms: i64,
        window_end_ms: i64,
        scope_filter: Option<&BTreeSet<ScopeId>>,
    ) -> (governance::WindowIdentitySets, i64) {
        self.expire();
        let mut current_active: BTreeMap<(TabletId, ScopeId, u64), u64> = BTreeMap::new();
        let mut continuous_since_ms = self.started_at_ms;
        for (&tablet_id, shard) in &self.tablets {
            if let Some(ts) = shard.continuous_since_ms {
                continuous_since_ms = continuous_since_ms.max(ts);
            }
            shard.identities.visit_scope_blocks(|scope, block, mask| {
                if scope_filter.is_none_or(|f| f.contains(&scope)) {
                    *current_active.entry((tablet_id, scope, block)).or_default() |= mask;
                }
            });
        }
        let s_min = window_start_ms.div_euclid(EXPIRY_BUCKET_MS);
        let t_min = window_end_ms
            .saturating_sub(1)
            .max(window_start_ms)
            .div_euclid(EXPIRY_BUCKET_MS);
        let now_min = self.wall_ms.div_euclid(EXPIRY_BUCKET_MS);
        let sets = self.governance.minute_log.reconstruct_window(
            &current_active,
            s_min,
            t_min,
            now_min,
            scope_filter,
        );
        (sets, continuous_since_ms)
    }

    /// Reconstructs compact block-level bitmasks (`ScopeWindowBlocks`) and optional O(metrics*labels)
    /// fast-path initial summaries for scopes with empty local baseline, without expanding `Vec<SeriesId>`.
    #[allow(clippy::type_complexity)]
    pub(in crate::runtime) fn reconstruct_window_compact_capture_read_only(
        &self,
        wall_ms: i64,
        window_start_ms: i64,
        window_end_ms: i64,
        scope_filter: Option<&BTreeSet<ScopeId>>,
    ) -> (
        BTreeMap<ScopeId, governance::ScopeWindowBlocks>,
        BTreeMap<ScopeId, Vec<governance::CompactMetricAttributionEntry>>,
        i64,
    ) {
        let mut current_active: BTreeMap<(TabletId, ScopeId, u64), u64> = BTreeMap::new();
        let mut continuous_since_ms = self.started_at_ms;
        for (&tablet_id, shard) in &self.tablets {
            if let Some(ts) = shard.continuous_since_ms {
                continuous_since_ms = continuous_since_ms.max(ts);
            }
            shard.identities.visit_scope_blocks(|scope, block, mask| {
                if scope_filter.is_none_or(|f| f.contains(&scope)) {
                    *current_active.entry((tablet_id, scope, block)).or_default() |= mask;
                }
            });
        }
        let s_min = window_start_ms.div_euclid(EXPIRY_BUCKET_MS);
        let t_min = window_end_ms
            .saturating_sub(1)
            .max(window_start_ms)
            .div_euclid(EXPIRY_BUCKET_MS);
        let now_min = wall_ms.div_euclid(EXPIRY_BUCKET_MS);
        let scope_blocks = self.governance.minute_log.reconstruct_window_blocks(
            &current_active,
            s_min,
            t_min,
            now_min,
            scope_filter,
        );

        let mut fast_initial = BTreeMap::new();
        for (&scope, blocks) in &scope_blocks {
            if blocks.baseline_blocks.is_empty() && !blocks.budget_incomplete {
                let expected = blocks.created_count();
                if let Some(entries) = self.governance.churn.try_extract_compact_initial_metrics(
                    &self.governance.registry,
                    scope,
                    s_min,
                    t_min,
                    expected,
                ) {
                    fast_initial.insert(scope, entries);
                }
            }
        }
        (scope_blocks, fast_initial, continuous_since_ms)
    }

    fn prepare_governance_capture(&mut self) {
        self.expire();
        let now_minute = self.wall_ms.div_euclid(EXPIRY_BUCKET_MS);
        self.governance
            .churn
            .prune(now_minute, &mut self.governance.registry);
    }

    #[allow(clippy::type_complexity)]
    pub(in crate::runtime) fn capture_compact_governance_mut(
        &mut self,
        window_ms: i64,
        window_start_ms: i64,
        window_end_ms: i64,
        include_exact: bool,
        include_metric_label_sketches: bool,
        scope_filter: Option<&BTreeSet<ScopeId>>,
    ) -> (
        governance::NodeGovernanceSnapshot,
        BTreeMap<ScopeId, governance::ScopeWindowBlocks>,
        BTreeMap<ScopeId, Vec<governance::CompactMetricAttributionEntry>>,
        i64,
    ) {
        self.prepare_governance_capture();
        self.capture_compact_governance_read_only(
            window_ms,
            window_start_ms,
            window_end_ms,
            include_exact,
            include_metric_label_sketches,
            scope_filter,
        )
    }

    pub(in crate::runtime) fn for_tablet(&self, tablet: TabletId) -> TabletCardinality<'_> {
        TabletCardinality {
            tablet,
            active: self.tablets.get(&tablet),
            wall_ms: self.wall_ms,
            governance_enabled: self.governance.enabled,
        }
    }
}

/// Borrow the active index once for all series in a primary sub-batch.
pub(in crate::runtime) struct TabletCardinality<'a> {
    tablet: TabletId,
    active: Option<&'a ActiveTablet>,
    wall_ms: i64,
    governance_enabled: bool,
}

impl TabletCardinality<'_> {
    #[allow(dead_code)]
    #[inline]
    pub(in crate::runtime) fn governance_enabled(&self) -> bool {
        self.governance_enabled
    }

    /// Returns `true` when `id` is not currently active or has unknown (`0`) schema.
    #[allow(dead_code)]
    #[inline]
    pub(in crate::runtime) fn needs_schema_lookup(&self, id: SeriesId) -> bool {
        if !self.governance_enabled {
            return false;
        }
        self.active
            .and_then(|shard| shard.identities.get(&id))
            .is_none_or(|stamp| stamp.schema_id == 0)
    }

    /// O(1) fast check when every series registered in the tablet's directory is already tracked
    /// as active until at least `expiry_of(max_ts)` (or when `expiry_of(max_ts) <= wall_ms`),
    /// guaranteeing `change(id, false, ts)` is `None` for every known directory series with
    /// `ts <= max_ts` without probing the activity blocks.
    #[inline]
    pub(in crate::runtime) fn all_directory_series_covered(
        &self,
        directory_len: usize,
        max_ts: i64,
    ) -> bool {
        if max_ts == i64::MIN {
            return true;
        }
        let expiry = expiry_of(max_ts);
        if expiry <= self.wall_ms {
            return true;
        }
        let Some(shard) = self.active else {
            return false;
        };
        shard.identities.len() == directory_len
            && shard
                .expiry
                .first_key_value()
                .is_some_and(|(&min_expiry, _)| expiry <= min_expiry)
    }

    #[inline]
    pub(in crate::runtime) fn change_with_schema_need(
        &self,
        id: SeriesId,
        new: bool,
        ts: i64,
    ) -> Option<(SeriesChange, bool)> {
        let expiry = expiry_of(ts);
        let stamp = (expiry > self.wall_ms)
            .then(|| self.active.and_then(|shard| shard.identities.get(&id)))
            .flatten();
        let active_until =
            (expiry > self.wall_ms && stamp.is_none_or(|st| expiry > st.expiry)).then_some(expiry);
        if !(new || active_until.is_some()) {
            return None;
        }
        let need_schema = self.governance_enabled && stamp.is_none_or(|st| st.schema_id == 0);
        Some((
            SeriesChange {
                id: (self.tablet, id),
                new,
                active_until,
                label_span: None,
            },
            need_schema,
        ))
    }

    #[cfg_attr(not(test), allow(dead_code))]
    pub(in crate::runtime) fn change(
        &self,
        id: SeriesId,
        new: bool,
        ts: i64,
    ) -> Option<SeriesChange> {
        self.change_with_schema_need(id, new, ts).map(|(c, _)| c)
    }
}

// A series with max sample time T is active until T + 2h, rounded up to a minute.
// This conservatively keeps an identity for up to one extra minute. Future samples
// count on admission; backfill older than the window uses only the new-series bucket.
// The unit is a storage identity (tablet and SeriesID), including any physical aliases.
#[inline]
fn expiry_of(ts: i64) -> i64 {
    let end = ts.saturating_add(ACTIVE_WINDOW_MS);
    let rem = end.rem_euclid(EXPIRY_BUCKET_MS);
    if rem == 0 {
        end
    } else {
        end.saturating_add(EXPIRY_BUCKET_MS - rem)
    }
}

pub(in crate::runtime) struct SeriesChange {
    id: Identity,
    new: bool,
    active_until: Option<i64>,
    label_span: Option<(u32, u32)>,
}

impl SeriesChange {
    #[inline]
    pub(in crate::runtime) fn with_label_span(mut self, start: u32, len: u32) -> Self {
        self.label_span = Some((start, len));
        self
    }

    #[inline]
    pub(in crate::runtime) fn has_label_span(&self) -> bool {
        self.label_span.is_some()
    }
}

#[derive(Default, Clone, Copy)]
struct Projected {
    active: u64,
    new: u64,
}

#[derive(Clone, Debug)]
struct GroupScopeReservation {
    target: ShardTarget,
    tablet_generation: u64,
    scope: ScopeId,
    namespace: Option<Box<str>>,
    reserved_active: u64,
    reserved_new: u64,
    settled_active: u64,
    settled_new: u64,
    /// True when enforced via per-shard `PrimaryCardinality::shard_ledger` budgets.
    sharded: bool,
    /// True when single-shard topology also mirrors held-token updates into `state.enforcer`.
    mirrored_enforcer: bool,
}

#[derive(Clone, Debug)]
struct GroupRenewalPin {
    target: ShardTarget,
    tablet_generation: u64,
    series_id: SeriesId,
}

/// Lightweight 429 rejection payload captured inside `cardinality.write()` so exact local-node
/// baseline-relative attribution (`MinuteDeltaLog` + `ReplicaSeriesDirectory`) can execute
/// completely off both write locks in `runtime.rs`.
#[derive(Clone, Debug)]
pub(in crate::runtime) struct DeferredQuotaRejection {
    pub scope: ScopeId,
    pub route_key: String,
    pub tenant_namespace: Option<String>,
    pub dimension: QuotaDimension,
    pub limit: u64,
    pub observed: u64,
    pub cluster_limits: QuotaLimits,
    pub shard_ctx: Option<governance::ShardQuotaExplanation>,
    pub rate_estimate: Option<hourwing_router::CardinalityRateEstimate>,
    pub wall_ms: i64,
    pub rejected_batch_labels: Vec<Vec<u8>>,
}

/// Preview the whole node WAL group against a single view of the local buckets.
/// Settlement charges only fresh, locally durable receipts. The primary still owes
/// replication for a durable tail, so an RPC failure never refunds that tail's charge.
#[derive(Default)]
pub(in crate::runtime) struct CardinalityGroup {
    new: FastHashSet<Identity>,
    active: FastHashSet<Identity>,
    pinned_set: FastHashSet<Identity>,
    pinned_renewals: Vec<GroupRenewalPin>,
    reservations: Vec<GroupScopeReservation>,
    by_scope: FastHashMap<ScopeId, Projected>,
}

impl CardinalityGroup {
    #[inline]
    pub(in crate::runtime) fn is_empty(&self) -> bool {
        self.by_scope.is_empty()
            && self.new.is_empty()
            && self.active.is_empty()
            && self.pinned_renewals.is_empty()
            && self.reservations.is_empty()
    }

    #[cfg(test)]
    pub(in crate::runtime) fn reserve(
        &mut self,
        state: &mut PrimaryCardinality,
        snapshot: &RoutingTableSnapshot,
        scope: ScopeId,
        changes: &[SeriesChange],
        now: MonoMillis,
    ) -> Result<(), ClusterHttpError> {
        let tablet = changes.first().map_or(TabletId(1), |c| c.id.0);
        self.reserve_with_labels(
            state,
            snapshot,
            scope,
            ScopeGroupId::SHARED,
            tablet,
            changes,
            &[],
            now,
        )
    }

    #[cfg(test)]
    #[allow(clippy::too_many_arguments)]
    pub(in crate::runtime) fn reserve_with_labels(
        &mut self,
        state: &mut PrimaryCardinality,
        snapshot: &RoutingTableSnapshot,
        scope: ScopeId,
        scope_group: ScopeGroupId,
        tablet: TabletId,
        changes: &[SeriesChange],
        label_arena: &[u8],
        now: MonoMillis,
    ) -> Result<(), ClusterHttpError> {
        self.reserve_with_labels_deferred(
            state,
            snapshot,
            scope,
            scope_group,
            tablet,
            changes,
            label_arena,
            now,
        )
        .map_err(|err| match err {
            Ok(deferred) => state.format_deferred_429(&deferred, None, None),
            Err(http) => http,
        })
    }

    #[allow(clippy::too_many_arguments)]
    pub(in crate::runtime) fn reserve_with_labels_deferred(
        &mut self,
        state: &mut PrimaryCardinality,
        snapshot: &RoutingTableSnapshot,
        scope: ScopeId,
        scope_group: ScopeGroupId,
        tablet: TabletId,
        changes: &[SeriesChange],
        label_arena: &[u8],
        now: MonoMillis,
    ) -> Result<(), Result<Box<DeferredQuotaRejection>, ClusterHttpError>> {
        let now = state.note_mono_now(now);
        // Deduplicate repeated SeriesIds within the same sub-batch, merging `new` and max expiry.
        let mut dedup: FastHashMap<Identity, (bool, Option<i64>)> =
            FastHashMap::with_capacity(changes.len());
        for change in changes {
            let entry = dedup.entry(change.id).or_insert((false, None));
            entry.0 |= change.new;
            if let Some(exp) = change.active_until {
                entry.1 = Some(entry.1.map_or(exp, |cur| cur.max(exp)));
            }
        }

        let mut delta = Projected::default();
        let mut to_pin: Vec<Identity> = Vec::new();
        for (&id, &(is_new, max_expiry)) in &dedup {
            if is_new && !self.new.contains(&id) {
                delta.new += 1;
            }
            if max_expiry.is_some() {
                if state.active_entry(id).is_none() {
                    if !self.active.contains(&id) {
                        delta.active += 1;
                    }
                } else if !self.active.contains(&id) && !self.pinned_set.contains(&id) {
                    to_pin.push(id);
                }
            }
        }
        if delta.new == 0 && delta.active == 0 && to_pin.is_empty() {
            return Ok(());
        }

        let route = snapshot.resolve_route_key(scope);
        if route.is_none() && !scope.is_reserved() {
            return Err(Err(ClusterHttpError::unavailable(
                "primary quota route unavailable",
            )));
        }
        let ns = route
            .filter(|key| !key.is_reserved_system_namespace())
            .map(RouteKey::namespace);
        if let Some(tenant_ns) = ns {
            state
                .governance
                .registry
                .register_scope_tenant(scope, tenant_ns);
            if state
                .scope_to_namespace
                .get(&scope)
                .is_none_or(|cur| cur.as_ref() != tenant_ns)
            {
                state.scope_to_namespace.insert(scope, tenant_ns.into());
            }
        }
        let scope_key = if scope == ScopeId::DEFAULT {
            Some("default")
        } else {
            route.map(RouteKey::as_str)
        };
        let scope_limits = scope_key
            .and_then(|key| state.config.scopes.get(key))
            .copied()
            .unwrap_or_default()
            .apply(state.defaults);
        let tenant_limits = ns.map(|ns| {
            (
                ns,
                state
                    .config
                    .tenants
                    .get(ns)
                    .copied()
                    .unwrap_or_default()
                    .apply(state.defaults),
            )
        });
        let target = ShardTarget {
            scope_group,
            tablet_id: tablet,
        };
        let tablet_generation = state.tablet_generations.get(&tablet).copied().unwrap_or(0);

        if delta.new > 0 || delta.active > 0 {
            let group_topo = snapshot.group_topology(scope_group).ok();
            let tablet_in_snapshot =
                group_topo.is_some_and(|g| g.tablets().iter().any(|t| t.tablet_id == tablet));
            let legacy_unrouted_test_tablet =
                !tablet_in_snapshot && group_topo.is_some_and(|g| g.tablets().len() == 1);

            if !legacy_unrouted_test_tablet {
                let scope_bkey = BudgetKey::Scope(scope);
                let (scope_slice, scope_reachable) =
                    state.resolve_shard_budget(snapshot, &scope_bkey, scope_limits, target);
                state.ensure_shard_ledger_entry(
                    snapshot,
                    &scope_bkey,
                    target,
                    scope_slice,
                    tablet_generation,
                    now,
                );
                let ns_info = tenant_limits.map(|(tenant_ns, t_limits)| {
                    let ns_bkey = BudgetKey::Namespace(tenant_ns.into());
                    let (ns_slice, ns_reachable) =
                        state.resolve_shard_budget(snapshot, &ns_bkey, t_limits, target);
                    state.ensure_shard_ledger_entry(
                        snapshot,
                        &ns_bkey,
                        target,
                        ns_slice,
                        tablet_generation,
                        now,
                    );
                    (tenant_ns, t_limits, ns_bkey, ns_slice, ns_reachable)
                });

                let build_deferred =
                    |state: &PrimaryCardinality,
                     tenant_ns: Option<&str>,
                     dimension: QuotaDimension,
                     limit: u64,
                     observed: u64,
                     cluster_limits: QuotaLimits,
                     slice: ShardBudgetSlice,
                     rate_estimate: Option<hourwing_router::CardinalityRateEstimate>|
                     -> DeferredQuotaRejection {
                        let wall_ms = state.current_wall_ms();
                        let rejected_batch_labels =
                            if state.governance.has_confirmed_scope_state(scope, wall_ms) {
                                Vec::new()
                            } else {
                                changes
                                    .iter()
                                    .filter_map(|c| {
                                        let (start, len) = c.label_span?;
                                        label_arena
                                            .get(start as usize..start as usize + len as usize)
                                            .map(ToOwned::to_owned)
                                    })
                                    .collect()
                            };
                        DeferredQuotaRejection {
                            scope,
                            route_key: scope_key.unwrap_or("default").to_owned(),
                            tenant_namespace: tenant_ns.map(ToOwned::to_owned),
                            dimension,
                            limit,
                            observed,
                            cluster_limits,
                            shard_ctx: Some(governance::ShardQuotaExplanation {
                                shard_limit: slice.max_active_series,
                                cluster_limit: cluster_limits.max_active_series,
                                shard_burst: slice.new_series_burst,
                                cluster_burst: cluster_limits.new_series_burst,
                                shard_refill_per_hour: slice.max_new_series_per_hour,
                                cluster_refill_per_hour: cluster_limits.max_new_series_per_hour,
                            }),
                            rate_estimate,
                            wall_ms,
                            rejected_batch_labels,
                        }
                    };

                // Phase 1: Preview BOTH product shard and namespace shard BEFORE mutating either!
                #[allow(clippy::type_complexity)]
                let mut rejected: Option<(
                    Option<&str>,
                    QuotaDimension,
                    u64,
                    u64,
                    QuotaLimits,
                    ShardBudgetSlice,
                    Option<hourwing_router::CardinalityRateEstimate>,
                )> = None;
                if let Some(scope_entry) = state.shard_ledger.get(&(scope_bkey.clone(), target)) {
                    if delta.active > 0 {
                        let projected = scope_entry.occupied_active().saturating_add(delta.active);
                        if projected > scope_entry.issued_active {
                            rejected = Some((
                                None,
                                QuotaDimension::ActiveSeries,
                                scope_slice.max_active_series,
                                projected,
                                scope_limits,
                                scope_slice,
                                None,
                            ));
                        }
                    }
                    if rejected.is_none()
                        && delta.new > 0
                        && !scope_entry.bucket.can_consume(delta.new, now)
                    {
                        let held_new = scope_entry.bucket.held_tokens();
                        let est = scope_entry
                            .bucket
                            .preview(now)
                            .estimate_with_held_for_shard(
                                delta.new,
                                held_new,
                                scope_limits.new_series_burst,
                                scope_limits.max_new_series_per_hour,
                            );
                        rejected = Some((
                            None,
                            QuotaDimension::NewSeriesRate,
                            scope_slice.new_series_burst,
                            delta.new,
                            scope_limits,
                            scope_slice,
                            Some(est),
                        ));
                    }
                }
                if rejected.is_none() {
                    if let Some((tenant_ns, t_limits, ref ns_bkey, ns_slice, _)) = ns_info {
                        if let Some(ns_entry) = state.shard_ledger.get(&(ns_bkey.clone(), target)) {
                            if delta.active > 0 {
                                let projected =
                                    ns_entry.occupied_active().saturating_add(delta.active);
                                if projected > ns_entry.issued_active {
                                    rejected = Some((
                                        Some(tenant_ns),
                                        QuotaDimension::ActiveSeries,
                                        ns_slice.max_active_series,
                                        projected,
                                        t_limits,
                                        ns_slice,
                                        None,
                                    ));
                                }
                            }
                            if rejected.is_none()
                                && delta.new > 0
                                && !ns_entry.bucket.can_consume(delta.new, now)
                            {
                                let held_new = ns_entry.bucket.held_tokens();
                                let est =
                                    ns_entry.bucket.preview(now).estimate_with_held_for_shard(
                                        delta.new,
                                        held_new,
                                        t_limits.new_series_burst,
                                        t_limits.max_new_series_per_hour,
                                    );
                                rejected = Some((
                                    Some(tenant_ns),
                                    QuotaDimension::NewSeriesRate,
                                    ns_slice.new_series_burst,
                                    delta.new,
                                    t_limits,
                                    ns_slice,
                                    Some(est),
                                ));
                            }
                        }
                    }
                }
                if let Some((
                    tenant_ns,
                    dimension,
                    limit,
                    observed,
                    cluster_limits,
                    slice,
                    rate_estimate,
                )) = rejected
                {
                    // Queue a bounded, coalesced background A1 borrow hint with zero network wait.
                    if state.a1_state.is_active() {
                        let want = crate::control_plane::quota_ledger::CpQuotaAmounts {
                            active: if dimension == QuotaDimension::ActiveSeries {
                                delta.active.max(1)
                            } else {
                                0
                            },
                            burst: if dimension == QuotaDimension::NewSeriesRate {
                                delta.new.max(1)
                            } else {
                                0
                            },
                            rate_per_hour: 0,
                        };
                        let demand_key = match tenant_ns {
                            Some(ns) => BudgetKey::Namespace(ns.into()),
                            None => BudgetKey::Scope(scope),
                        };
                        state
                            .a1_state
                            .borrow_queue
                            .enqueue(demand_key, target, want);
                    }
                    return Err(Ok(Box::new(build_deferred(
                        state,
                        tenant_ns,
                        dimension,
                        limit,
                        observed,
                        cluster_limits,
                        slice,
                        rate_estimate,
                    ))));
                }

                // Phase 2: Commit BOTH product shard and namespace shard atomically.
                let mirrored_enforcer =
                    scope_reachable == 1 && ns_info.as_ref().is_none_or(|(_, _, _, _, r)| *r <= 1);
                if let Some(scope_entry) = state.shard_ledger.get_mut(&(scope_bkey, target)) {
                    scope_entry.pending_active =
                        scope_entry.pending_active.saturating_add(delta.active);
                    scope_entry.pending_new = scope_entry.pending_new.saturating_add(delta.new);
                    let _ = scope_entry.bucket.reserve_held(delta.new, now);
                }
                if let Some((_, _, ns_bkey, _, _)) = ns_info {
                    if let Some(ns_entry) = state.shard_ledger.get_mut(&(ns_bkey, target)) {
                        ns_entry.pending_active =
                            ns_entry.pending_active.saturating_add(delta.active);
                        ns_entry.pending_new = ns_entry.pending_new.saturating_add(delta.new);
                        let _ = ns_entry.bucket.reserve_held(delta.new, now);
                    }
                }
                if mirrored_enforcer {
                    let empty_at = state.bucket_empty_at(tablet);
                    state
                        .enforcer
                        .init_cardinality(scope, scope_limits, tenant_limits, empty_at);
                    let mirror_cost = CardinalityCost {
                        projected_active: None,
                        new_series: delta.new,
                    };
                    let _ = state.enforcer.reserve_cardinality_held(
                        scope,
                        mirror_cost,
                        ns.map(|ns| (ns, mirror_cost)),
                        now,
                    );
                }

                let total = self.by_scope.entry(scope).or_default();
                total.new += delta.new;
                total.active += delta.active;
                let in_flight = state.in_flight_by_scope.entry(scope).or_default();
                in_flight.new += delta.new;
                in_flight.active += delta.active;

                self.reservations.push(GroupScopeReservation {
                    target,
                    tablet_generation,
                    scope,
                    namespace: ns.map(Box::from),
                    reserved_active: delta.active,
                    reserved_new: delta.new,
                    settled_active: 0,
                    settled_new: 0,
                    sharded: true,
                    mirrored_enforcer,
                });
            } else {
                state
                    .enforcer
                    .init_cardinality(scope, scope_limits, tenant_limits, state.empty_at);

                let cost_for = |scopes: &[ScopeId]| {
                    let mut active = delta.active;
                    for &s in scopes {
                        let pending = state
                            .in_flight_by_scope
                            .get(&s)
                            .copied()
                            .unwrap_or_default();
                        active = active
                            .saturating_add(pending.active)
                            .saturating_add(state.active_by_scope.get(&s).copied().unwrap_or(0))
                            .saturating_add(
                                state.held_expiry_by_scope.get(&s).copied().unwrap_or(0),
                            );
                    }
                    CardinalityCost {
                        projected_active: (delta.active != 0).then_some(active),
                        new_series: delta.new,
                    }
                };
                let scope_cost = cost_for(&[scope]);
                let tenant_cost = ns.map(|ns| (ns, cost_for(snapshot.scopes_in_namespace(ns))));

                state
                    .enforcer
                    .reserve_cardinality_held(scope, scope_cost, tenant_cost, now)
                    .map_err(|error| {
                        if let hourwing_router::RouterError::QuotaExceeded {
                            tenant_namespace,
                            dimension,
                            limit,
                            observed,
                            ..
                        } = &error
                        {
                            let tripped_limits = if tenant_namespace.is_some() {
                                tenant_limits.map_or(scope_limits, |(_, lim)| lim)
                            } else {
                                scope_limits
                            };
                            let rate_estimate = if *dimension == QuotaDimension::NewSeriesRate {
                                let held_new = state
                                    .enforcer
                                    .held_new_series(scope, tenant_namespace.as_deref());
                                state
                                    .enforcer
                                    .cardinality_rate_preview(
                                        scope,
                                        tenant_namespace.as_deref(),
                                        now,
                                    )
                                    .map(|preview| preview.estimate_with_held(delta.new, held_new))
                            } else {
                                None
                            };
                            let wall_ms = state.current_wall_ms();
                            let rejected_batch_labels =
                                if state.governance.has_confirmed_scope_state(scope, wall_ms) {
                                    Vec::new()
                                } else {
                                    changes
                                        .iter()
                                        .filter_map(|c| {
                                            let (start, len) = c.label_span?;
                                            label_arena
                                                .get(start as usize..start as usize + len as usize)
                                                .map(ToOwned::to_owned)
                                        })
                                        .collect()
                                };
                            Ok(Box::new(DeferredQuotaRejection {
                                scope,
                                route_key: scope_key.unwrap_or("default").to_owned(),
                                tenant_namespace: tenant_namespace.clone(),
                                dimension: *dimension,
                                limit: *limit,
                                observed: *observed,
                                cluster_limits: tripped_limits,
                                shard_ctx: None,
                                rate_estimate,
                                wall_ms,
                                rejected_batch_labels,
                            }))
                        } else {
                            Err(ClusterHttpError::from_client_error(
                                error.to_client_response(ViewerPrivilege::Tenant {
                                    authorized_scopes: &[scope],
                                }),
                            ))
                        }
                    })?;

                let total = self.by_scope.entry(scope).or_default();
                total.new += delta.new;
                total.active += delta.active;
                let in_flight = state.in_flight_by_scope.entry(scope).or_default();
                in_flight.new += delta.new;
                in_flight.active += delta.active;

                self.reservations.push(GroupScopeReservation {
                    target,
                    tablet_generation,
                    scope,
                    namespace: ns.map(Box::from),
                    reserved_active: delta.active,
                    reserved_new: delta.new,
                    settled_active: 0,
                    settled_new: 0,
                    sharded: false,
                    mirrored_enforcer: true,
                });
            }

            for (&id, &(is_new, max_expiry)) in &dedup {
                if is_new {
                    self.new.insert(id);
                }
                if max_expiry.is_some() && state.active_entry(id).is_none() {
                    self.active.insert(id);
                }
            }
        }

        // Commit renewal pins AFTER quota admission succeeds so rejected writes never leak pins.
        for (pin_tablet, sid) in to_pin {
            if let Some(shard) = state.tablets.get_mut(&pin_tablet) {
                shard.scope_group = scope_group;
                let pin_gen = shard.tablet_generation;
                *shard.pinned_renewals.entry(sid).or_default() += 1;
                self.pinned_set.insert((pin_tablet, sid));
                self.pinned_renewals.push(GroupRenewalPin {
                    target: ShardTarget {
                        scope_group,
                        tablet_id: pin_tablet,
                    },
                    tablet_generation: pin_gen,
                    series_id: sid,
                });
            }
        }
        Ok(())
    }

    #[cfg(test)]
    pub(in crate::runtime) fn release_reservations(&mut self, state: &mut PrimaryCardinality) {
        let now = state.last_mono_now;
        self.release_reservations_at(state, now);
    }

    pub(in crate::runtime) fn release_reservations_at(
        &mut self,
        state: &mut PrimaryCardinality,
        now: MonoMillis,
    ) {
        let effective_now = state.note_mono_now(now);
        for res in self.reservations.drain(..) {
            let unsettled_new = res.reserved_new.saturating_sub(res.settled_new);
            let unsettled_active = res.reserved_active.saturating_sub(res.settled_active);
            if unsettled_new > 0 && (!res.sharded || res.mirrored_enforcer) {
                state.enforcer.settle_cardinality_held(
                    res.scope,
                    res.namespace.as_deref(),
                    0,
                    unsettled_new,
                    effective_now,
                );
            }
            if unsettled_new > 0 || unsettled_active > 0 {
                if let FastEntry::Occupied(mut entry) = state.in_flight_by_scope.entry(res.scope) {
                    let cur = entry.get_mut();
                    cur.new = cur.new.saturating_sub(unsettled_new);
                    cur.active = cur.active.saturating_sub(unsettled_active);
                    if cur.new == 0 && cur.active == 0 {
                        entry.remove();
                    }
                }
                let current_gen = state
                    .tablet_generations
                    .get(&res.target.tablet_id)
                    .copied()
                    .unwrap_or(0);
                if res.sharded && current_gen == res.tablet_generation {
                    if let Some(entry) = state
                        .shard_ledger
                        .get_mut(&(BudgetKey::Scope(res.scope), res.target))
                    {
                        entry.pending_active =
                            entry.pending_active.saturating_sub(unsettled_active);
                        entry.pending_new = entry.pending_new.saturating_sub(unsettled_new);
                        if unsettled_new > 0 {
                            entry.bucket.settle_held(0, unsettled_new, effective_now);
                        }
                    }
                    if let Some(ns) = &res.namespace {
                        if let Some(entry) = state
                            .shard_ledger
                            .get_mut(&(BudgetKey::Namespace(ns.clone()), res.target))
                        {
                            entry.pending_active =
                                entry.pending_active.saturating_sub(unsettled_active);
                            entry.pending_new = entry.pending_new.saturating_sub(unsettled_new);
                            if unsettled_new > 0 {
                                entry.bucket.settle_held(0, unsettled_new, effective_now);
                            }
                        }
                    }
                }
            }
        }
        self.by_scope.clear();
        self.new.clear();
        self.active.clear();
        self.pinned_set.clear();

        for pin in self.pinned_renewals.drain(..) {
            let mut drop_empty_tablet = false;
            if let Some(shard) = state.tablets.get_mut(&pin.target.tablet_id) {
                if shard.tablet_generation == pin.tablet_generation {
                    let mut remove_pin = false;
                    if let Some(cnt) = shard.pinned_renewals.get_mut(&pin.series_id) {
                        *cnt = cnt.saturating_sub(1);
                        if *cnt == 0 {
                            remove_pin = true;
                        }
                    }
                    if remove_pin {
                        shard.pinned_renewals.remove(&pin.series_id);
                        if let Some(held_scope) = shard.held_expiry.remove(&pin.series_id) {
                            subtract(&mut shard.held_expiry_by_scope, held_scope, 1);
                            subtract(&mut state.held_expiry_by_scope, held_scope, 1);
                            PrimaryCardinality::adjust_shard_active(
                                &mut state.shard_ledger,
                                &state.scope_to_namespace,
                                pin.target,
                                held_scope,
                                0,
                                -1,
                            );
                        }
                    }
                    drop_empty_tablet = shard.identities.len() == 0
                        && shard.pinned_renewals.is_empty()
                        && shard.held_expiry.is_empty();
                }
            }
            if drop_empty_tablet {
                state.tablets.remove(&pin.target.tablet_id);
            }
        }
    }

    #[cfg(test)]
    pub(in crate::runtime) fn settle(
        &mut self,
        state: &mut PrimaryCardinality,
        snapshot: &RoutingTableSnapshot,
        scope: ScopeId,
        changes: Vec<SeriesChange>,
        now: MonoMillis,
    ) {
        let tablet = changes.first().map_or(TabletId(1), |c| c.id.0);
        self.settle_with_labels(
            state,
            snapshot,
            scope,
            ScopeGroupId::SHARED,
            tablet,
            changes,
            &[],
            now,
        );
    }

    #[allow(clippy::too_many_arguments)]
    pub(in crate::runtime) fn settle_with_labels(
        &mut self,
        state: &mut PrimaryCardinality,
        snapshot: &RoutingTableSnapshot,
        scope: ScopeId,
        scope_group: ScopeGroupId,
        tablet: TabletId,
        changes: Vec<SeriesChange>,
        label_arena: &[u8],
        now: MonoMillis,
    ) {
        let now = state.note_mono_now(now);
        // Merge duplicate IDs within the sub-batch to their maximum expiry and preserve label spans.
        type MergedChange = (Identity, bool, Option<i64>, Option<(u32, u32)>);
        let mut merged_index: FastHashMap<Identity, usize> =
            FastHashMap::with_capacity(changes.len());
        let mut merged: Vec<MergedChange> = Vec::with_capacity(changes.len());
        for change in changes {
            if let Some(&idx) = merged_index.get(&change.id) {
                let entry = &mut merged[idx];
                entry.1 |= change.new;
                if let Some(exp) = change.active_until {
                    entry.2 = Some(entry.2.map_or(exp, |cur| cur.max(exp)));
                }
                if entry.3.is_none() {
                    entry.3 = change.label_span;
                }
            } else {
                let idx = merged.len();
                merged_index.insert(change.id, idx);
                merged.push((
                    change.id,
                    change.new,
                    change.active_until,
                    change.label_span,
                ));
            }
        }

        let mut new_settled: u64 = 0;
        let mut active_settled: u64 = 0;
        let gov_enabled = state.governance.enabled;
        let wall_ms = if gov_enabled {
            let w = state.current_wall_ms();
            state.wall_ms = w;
            w
        } else {
            state.wall_ms
        };
        let tenant = snapshot
            .resolve_route_key(scope)
            .filter(|key| !key.is_reserved_system_namespace())
            .map(RouteKey::namespace);
        if let Some(tenant_ns) = tenant {
            state
                .governance
                .registry
                .register_scope_tenant(scope, tenant_ns);
            if state
                .scope_to_namespace
                .get(&scope)
                .is_none_or(|cur| cur.as_ref() != tenant_ns)
            {
                state.scope_to_namespace.insert(scope, tenant_ns.into());
            }
        }
        let cur_bucket = wall_ms.div_euclid(EXPIRY_BUCKET_MS);
        if gov_enabled {
            state.governance.minute_log.prune(cur_bucket);
            state
                .governance
                .churn
                .prune(cur_bucket, &mut state.governance.registry);
        }
        let mut bumped_attr_version = false;
        let mut batch_full_hits: u64 = 0;
        // Coalesce consecutive 64-ID minute_log updates within the same `(tablet, block)`.
        let mut pending_log: Option<(TabletId, u64, u64, u64)> = None;
        // Coalesce `shard.schemas` + `registry.add_active` increments across the sub-batch.
        const PENDING_SCHEMA_CAP: usize = 16;
        let mut pending_schemas: [(u32, u64); PENDING_SCHEMA_CAP] = [(0, 0); PENDING_SCHEMA_CAP];
        let mut pending_schemas_len: usize = 0;
        let mut pending_schema_tablet: Option<TabletId> = None;

        let has_any_fresh_new = gov_enabled
            && merged
                .iter()
                .any(|(id, is_new, _, _)| *is_new && self.new.contains(id));
        let (gov_registry, gov_hot_cache, mut gov_scope_bucket, gov_overflow_min, gov_minute_log) =
            state
                .governance
                .begin_settled_batch(scope, cur_bucket, has_any_fresh_new);

        let started_at_ms = state.started_at_ms;
        let state_wall_ms = state.wall_ms;

        for (id, is_new, active_until, label_span) in merged {
            let is_fresh_new = is_new && self.new.remove(&id);
            new_settled += u64::from(is_fresh_new);
            let was_reserved_active = active_until.is_some() && self.active.remove(&id);
            active_settled += u64::from(was_reserved_active);
            let packed = label_span.and_then(|(start, len)| {
                label_arena.get(start as usize..start as usize + len as usize)
            });

            let mut delta_bit = 0u64;
            let created_bit = if is_fresh_new && gov_enabled {
                bumped_attr_version = true;
                blocks::split(id.1).1
            } else {
                0
            };

            if let Some(expiry) = active_until.filter(|&exp| exp > state_wall_ms) {
                if pending_schema_tablet.is_some_and(|pt| pt != id.0) && pending_schemas_len > 0 {
                    if let Some(pt) = pending_schema_tablet {
                        if let Some(prev_shard) = state.tablets.get_mut(&pt) {
                            for &(sid, cnt) in &pending_schemas[..pending_schemas_len] {
                                *prev_shard.schemas.entry((scope, sid)).or_default() += cnt;
                                gov_registry.add_active(scope, sid, cnt);
                            }
                        }
                    }
                    pending_schemas_len = 0;
                }
                let tablet_generation = state.tablet_generations.get(&id.0).copied().unwrap_or(0);
                let shard = state.tablets.entry(id.0).or_insert_with(|| ActiveTablet {
                    tablet_generation,
                    continuous_since_ms: Some(started_at_ms.min(state_wall_ms)),
                    ..ActiveTablet::default()
                });
                shard.scope_group = scope_group;
                let target = ShardTarget {
                    scope_group,
                    tablet_id: id.0,
                };
                let mut resolved_schema: Option<u32> = None;
                let (key, update) =
                    shard
                        .identities
                        .mark_with_lazy_schema(id.1, scope, expiry, |existing_stamp| {
                            if !gov_enabled {
                                return None;
                            }
                            let need_schema = existing_stamp.is_none_or(|st| st.schema_id == 0);
                            if let Some(bytes) = packed {
                                let sid =
                                    governance::GovernanceState::record_settled_series_in_batch(
                                        gov_registry,
                                        gov_hot_cache,
                                        gov_scope_bucket.as_deref_mut(),
                                        gov_overflow_min,
                                        scope,
                                        cur_bucket,
                                        bytes,
                                        need_schema,
                                        is_fresh_new,
                                        &mut batch_full_hits,
                                    );
                                resolved_schema = sid;
                                sid
                            } else {
                                None
                            }
                        });
                let mut changed = true;
                match update {
                    Update::Unchanged => {
                        changed = false;
                    }
                    Update::Added {
                        schema_id: stored_sid,
                    } => {
                        let mut released_held: i64 = 0;
                        if let Some(held_scope) = shard.held_expiry.remove(&id.1) {
                            subtract(&mut shard.held_expiry_by_scope, held_scope, 1);
                            subtract(&mut state.held_expiry_by_scope, held_scope, 1);
                            if held_scope == scope {
                                released_held = -1;
                            } else {
                                PrimaryCardinality::adjust_shard_active(
                                    &mut state.shard_ledger,
                                    &state.scope_to_namespace,
                                    target,
                                    held_scope,
                                    0,
                                    -1,
                                );
                            }
                        }
                        *shard.scopes.entry(scope).or_default() += 1;
                        *state.active_by_scope.entry(scope).or_default() += 1;
                        PrimaryCardinality::adjust_shard_active(
                            &mut state.shard_ledger,
                            &state.scope_to_namespace,
                            target,
                            scope,
                            1,
                            released_held,
                        );
                        if gov_enabled {
                            pending_schema_tablet = Some(id.0);
                            let mut found = false;
                            for entry in &mut pending_schemas[..pending_schemas_len] {
                                if entry.0 == stored_sid {
                                    entry.1 += 1;
                                    found = true;
                                    break;
                                }
                            }
                            if !found {
                                if pending_schemas_len < PENDING_SCHEMA_CAP {
                                    pending_schemas[pending_schemas_len] = (stored_sid, 1);
                                    pending_schemas_len += 1;
                                } else {
                                    *shard.schemas.entry((scope, stored_sid)).or_default() += 1;
                                    gov_registry.add_active(scope, stored_sid, 1);
                                }
                            }
                            delta_bit = blocks::split(id.1).1;
                            if resolved_schema.is_none() && stored_sid == 0 {
                                shard.pending_schema_backfill.insert(id.1);
                            } else if stored_sid != 0 && !shard.pending_schema_backfill.is_empty() {
                                shard.pending_schema_backfill.remove(id.1);
                            }
                        }
                        state.total += 1;
                        bumped_attr_version = true;
                    }
                    Update::Extended {
                        remove_deadline,
                        upgraded_schema,
                    } => {
                        if let Some(new_sid) = upgraded_schema {
                            if gov_enabled {
                                if !shard.pending_schema_backfill.is_empty() {
                                    shard.pending_schema_backfill.remove(id.1);
                                }
                                subtract_schema(&mut shard.schemas, (scope, 0), 1);
                                *shard.schemas.entry((scope, new_sid)).or_default() += 1;
                                gov_registry.sub_active(scope, 0, 1);
                                gov_registry.add_active(scope, new_sid, 1);
                            }
                        }
                        if let Some(old) = remove_deadline {
                            if let Some(bucket) = shard.expiry.get_mut(&old) {
                                shard.expiry_buffers -= bucket.allocation_size();
                                let empty = bucket.remove(key);
                                shard.expiry_buffers += bucket.allocation_size();
                                if empty {
                                    shard.expiry.remove(&old);
                                }
                            }
                        }
                    }
                }
                if changed {
                    state.next_expiry = state.next_expiry.min(expiry);
                    let due = shard.expiry.entry(expiry).or_default();
                    shard.expiry_buffers -= due.allocation_size();
                    due.insert(key);
                    shard.expiry_buffers += due.allocation_size();
                    state.generation = state.generation.wrapping_add(1);
                }
            } else if gov_enabled && is_fresh_new {
                if let Some(bytes) = packed {
                    governance::GovernanceState::record_settled_series_in_batch(
                        gov_registry,
                        gov_hot_cache,
                        gov_scope_bucket.as_deref_mut(),
                        gov_overflow_min,
                        scope,
                        cur_bucket,
                        bytes,
                        false,
                        true,
                        &mut batch_full_hits,
                    );
                }
            }

            if gov_enabled && (delta_bit | created_bit) != 0 {
                let (blk, _) = blocks::split(id.1);
                match pending_log {
                    Some((pt, pblk, ref mut pd, ref mut pc)) if pt == id.0 && pblk == blk => {
                        *pd ^= delta_bit;
                        *pc |= created_bit;
                    }
                    Some((pt, pblk, pd, pc)) => {
                        gov_minute_log.record_block_masks(pt, scope, cur_bucket, pblk, pd, pc);
                        pending_log = Some((id.0, blk, delta_bit, created_bit));
                    }
                    None => {
                        pending_log = Some((id.0, blk, delta_bit, created_bit));
                    }
                }
            }
        }

        if pending_schemas_len > 0 {
            if let Some(pt) = pending_schema_tablet {
                if let Some(shard) = state.tablets.get_mut(&pt) {
                    for &(sid, cnt) in &pending_schemas[..pending_schemas_len] {
                        *shard.schemas.entry((scope, sid)).or_default() += cnt;
                        gov_registry.add_active(scope, sid, cnt);
                    }
                }
            }
        }
        if batch_full_hits > 0 {
            if let Some(sb) = gov_scope_bucket {
                governance::GovernanceState::flush_settled_batch_counts_in_bucket(
                    sb,
                    gov_hot_cache,
                    batch_full_hits,
                );
            }
        }
        if let Some((pt, pblk, pd, pc)) = pending_log {
            gov_minute_log.record_block_masks(pt, scope, cur_bucket, pblk, pd, pc);
        }
        if bumped_attr_version {
            state.bump_scope_attr_version(scope);
        }

        let target = ShardTarget {
            scope_group,
            tablet_id: tablet,
        };
        let mut rem_new = new_settled;
        let mut rem_active = active_settled;
        let mut mirror_settle_new: u64 = 0;
        let current_gen = state.tablet_generations.get(&tablet).copied().unwrap_or(0);
        for res in &mut self.reservations {
            if res.scope == scope && res.target == target {
                let take_new = rem_new.min(res.reserved_new.saturating_sub(res.settled_new));
                let take_active =
                    rem_active.min(res.reserved_active.saturating_sub(res.settled_active));
                res.settled_new += take_new;
                res.settled_active += take_active;
                rem_new -= take_new;
                rem_active -= take_active;
                if !res.sharded || res.mirrored_enforcer {
                    mirror_settle_new += take_new;
                }
                if res.sharded
                    && current_gen == res.tablet_generation
                    && (take_new > 0 || take_active > 0)
                {
                    if let Some(entry) = state
                        .shard_ledger
                        .get_mut(&(BudgetKey::Scope(scope), target))
                    {
                        entry.pending_active = entry.pending_active.saturating_sub(take_active);
                        entry.pending_new = entry.pending_new.saturating_sub(take_new);
                        if take_new > 0 {
                            entry.bucket.settle_held(take_new, 0, now);
                        }
                    }
                    if let Some(ns) = &res.namespace {
                        if let Some(entry) = state
                            .shard_ledger
                            .get_mut(&(BudgetKey::Namespace(ns.clone()), target))
                        {
                            entry.pending_active = entry.pending_active.saturating_sub(take_active);
                            entry.pending_new = entry.pending_new.saturating_sub(take_new);
                            if take_new > 0 {
                                entry.bucket.settle_held(take_new, 0, now);
                            }
                        }
                    }
                }
            }
        }
        let settled_reserved_new = new_settled.saturating_sub(rem_new);
        let settled_reserved_active = active_settled.saturating_sub(rem_active);
        if settled_reserved_new > 0 || settled_reserved_active > 0 {
            if let FastEntry::Occupied(mut entry) = self.by_scope.entry(scope) {
                let cur = entry.get_mut();
                cur.new = cur.new.saturating_sub(settled_reserved_new);
                cur.active = cur.active.saturating_sub(settled_reserved_active);
                if cur.new == 0 && cur.active == 0 {
                    entry.remove();
                }
            }
            if let FastEntry::Occupied(mut entry) = state.in_flight_by_scope.entry(scope) {
                let cur = entry.get_mut();
                cur.new = cur.new.saturating_sub(settled_reserved_new);
                cur.active = cur.active.saturating_sub(settled_reserved_active);
                if cur.new == 0 && cur.active == 0 {
                    entry.remove();
                }
            }
        }
        if mirror_settle_new > 0 {
            state
                .enforcer
                .settle_cardinality_held(scope, tenant, mirror_settle_new, 0, now);
        }
    }
}

#[cfg(test)]
mod governance_cut {
    use super::*;
    use governance::{
        aggregate_cluster_governance_exact, build_cluster_exact_attribution_and_coverage,
        CardinalityStatusRpcRequest, GovernanceCollectionReport, GovernanceProjection,
        PeerGovernanceOutcome, GOVERNANCE_RPC_PROTOCOL_V2,
    };

    const WINDOW_MS: i64 = 120_000;

    fn open_primary(root: &Path) -> Arc<ClusterRuntime> {
        let mut cfg = ClusterRuntimeConfig::new(root);
        cfg.node_count = 1;
        cfg.tablet_count = 1;
        let specs = build_uniform_shared_specs(1, 1).unwrap();
        let control =
            LocalControlPlane::new(&[NodeId(1)], &specs, &[], LeaseTimingConfig::default())
                .unwrap();
        let peers = BTreeMap::from([(1, SocketAddr::from(([127, 0, 0, 1], 0)))]);
        let card = PrimaryCardinality::new(cfg.quota_limits, Default::default(), None);
        let runtime = ClusterRuntime::open_product(
            cfg,
            NodeRole::All,
            Arc::new(control),
            Arc::new(SystemMonoClock::new()),
            ProductRuntime {
                cluster_name: "governance-cut".into(),
                rpc: PeerRpc::for_test(1, Arc::new(peers)),
                generation: "first".into(),
                writes: Default::default(),
                fanout: Default::default(),
                scheduler: Default::default(),
                cardinality: RwLock::new(card),
                governance_snapshot_cache: Mutex::default(),
                local_429_cache: Mutex::default(),
                quota_explain: Default::default(),
                maintenance: Default::default(),
                maintenance_backlog: Default::default(),
                maintenance_gate: Default::default(),
                repair: Default::default(),
                backup_op_lock: Mutex::new(()),
                backup_v2: Mutex::default(),
                backup_control: None,
                local_disk: None,
                local_draining: None,
                node_admin: None,
                raft_status: None,
                _dir_lock: None,
            },
            &specs,
            false,
        )
        .unwrap();
        runtime.product_heartbeat();
        runtime
    }

    fn populate(runtime: &ClusterRuntime) -> i64 {
        let card = &runtime.product().unwrap().cardinality;
        // Pin the monotonic wall floor ahead of SystemTime. M1 establishes the baseline,
        // M2 leaves the window at M4, and M3 remains in both windows.
        let m4 =
            (card.read().current_wall_ms().div_euclid(EXPIRY_BUCKET_MS) + 1000) * EXPIRY_BUCKET_MS;
        for (ago, count) in [(3, 3), (2, 9), (1, 3)] {
            let timestamp = m4 - ago * EXPIRY_BUCKET_MS + 15_000;
            card.write().wall_ms = timestamp;
            let mut input = Vec::new();
            for i in 0..count {
                let pod = format!("pod-{ago}-{i}");
                encode_series(
                    &mut input,
                    &[("__name__", "m_n3"), ("pod", pod.as_str())],
                    &[RemoteSample {
                        timestamp,
                        value: 1.0,
                    }],
                );
            }
            let written = runtime
                .ingest_remote_write(
                    "/api/v1/write",
                    &[],
                    WriteProtocol::V1,
                    &snappy_compress(&input),
                    &input,
                )
                .unwrap();
            assert_eq!(written.floats, count);
        }
        card.write().wall_ms = m4 + 124;
        m4
    }

    enum Capture {
        Local,
        CompactRpc,
        LegacyRpc,
    }

    fn check_v2(path: Capture) {
        let dir = tempfile::tempdir().unwrap();
        let runtime = open_primary(dir.path());
        let m4 = populate(&runtime);
        let product = runtime.product().unwrap();
        for (cut_ms, expected, covered, rate) in [(m4 - 1000, 12, 119, 0.1), (m4, 3, 60, 0.025)] {
            let snap = match path {
                Capture::Local => {
                    runtime
                        .local_cardinality_governance_compact(
                            product, WINDOW_MS, cut_ms, None, None, None,
                        )
                        .unwrap()
                        .0
                }
                Capture::CompactRpc | Capture::LegacyRpc => {
                    let mut req = json!({
                        "window_ms": WINDOW_MS,
                        "protocol_version": GOVERNANCE_RPC_PROTOCOL_V2,
                        "cut_ms": cut_ms,
                        "projection": GovernanceProjection::ExactAttributionPage,
                    });
                    if matches!(path, Capture::CompactRpc) {
                        req["compact_mode"] = json!(true);
                    }
                    runtime
                        .local_cardinality_governance_with_cancel(
                            serde_json::from_value(req).unwrap(),
                            None,
                            None,
                        )
                        .unwrap()
                }
            };
            assert_eq!(snap.cut_ms, Some(cut_ms));
            assert!(snap.next_cursor.is_none());
            let legacy = matches!(path, Capture::LegacyRpc);
            assert_eq!(snap.exact_created_page.is_some(), legacy);
            assert_eq!(snap.exact_compact_metrics.is_some(), !legacy);
            let outcome = PeerGovernanceOutcome::Complete(snap);
            let (snaps, report) = GovernanceCollectionReport::from_outcomes(vec![outcome]);
            let (exact, coverage) =
                build_cluster_exact_attribution_and_coverage(&snaps, &report, 120, cut_ms);
            let card = product.cardinality.read();
            let response = aggregate_cluster_governance_exact(
                &snaps,
                &BTreeMap::from([(ScopeId::DEFAULT.0, "default".into())]),
                card.config(),
                card.defaults(),
                50,
                120,
                report.partial,
                false,
                Some(&report),
                exact.as_ref(),
                Some(&coverage),
            );
            let data = &response["data"];
            assert_eq!(data["generated_at_ms"], m4 + 124);
            assert_eq!(data["partial"], false);
            assert_eq!(data["coverage"]["as_of_ms"], cut_ms);
            assert_eq!(data["coverage"]["covered_seconds"], covered);
            assert_eq!(data["coverage"]["baseline_complete"], true);
            assert_eq!(data["totals"]["active_series"], 15);
            assert_eq!(data["totals"]["pure_churn_attributed_new_series"], expected);
            assert_eq!(data["totals"]["new_series_in_window"], expected);
            assert_eq!(data["totals"]["new_series_per_sec"], rate);
            for key in ["top_tenants", "top_products", "top_metrics", "top_labels"] {
                assert_eq!(data[key][0]["new_series"], expected, "{key}");
                let by_rate = &data[format!("{key}_by_rate")][0];
                assert_eq!(by_rate["new_series"], expected);
                assert_eq!(by_rate["new_series_per_sec"], rate);
            }
            let pod = &data["churn_attribution"]["by_product_label"][0];
            assert_eq!(pod["label"], "pod");
            assert_eq!(pod["attributed_new_series"], expected);
            assert_eq!(pod["new_series_with_label"], expected);
        }
    }

    #[test]
    fn local_compact_uses_gateway_cut() {
        check_v2(Capture::Local);
    }

    #[test]
    fn rpc_compact_uses_gateway_cut() {
        check_v2(Capture::CompactRpc);
    }

    #[test]
    fn rpc_without_compact_mode_uses_gateway_cut() {
        check_v2(Capture::LegacyRpc);
    }

    #[test]
    fn v1_keeps_local_window_without_cut() {
        let dir = tempfile::tempdir().unwrap();
        let runtime = open_primary(dir.path());
        let m4 = populate(&runtime);
        let req = CardinalityStatusRpcRequest {
            window_ms: WINDOW_MS,
            ..Default::default()
        };
        let snap = runtime
            .local_cardinality_governance_with_cancel(req, None, None)
            .unwrap();
        assert_eq!(snap.wall_ms, m4 + 124);
        assert_eq!(snap.cut_ms, None);
        assert_eq!(snap.accepted_version, None);
        assert_eq!(snap.churn_scopes[0].new_series, 3);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn activity_blocks_match_individual_expiry_across_scopes_and_tablets() {
        let mut card = PrimaryCardinality::new(QuotaLimits::default(), Default::default(), None);
        card.expire();
        let start = card.wall_ms + ACTIVE_WINDOW_MS;
        let mut reference = BTreeMap::<Identity, (ScopeId, i64)>::new();
        let mut seed = 419_u64;
        for step in 0..96 {
            let now = start + step * EXPIRY_BUCKET_MS;
            card.wall_ms = now;
            card.expire();
            reference.retain(|_, (_, deadline)| *deadline > now);
            if step % 17 == 0 {
                let lost = TabletId(2);
                card.forget_tablets(&FastHashSet::from_iter([lost]));
                reference.retain(|(t, _), _| *t != lost);
            }
            for _ in 0..512 {
                seed = seed.wrapping_mul(6364136223846793005).wrapping_add(1);
                let key = seed >> 32;
                let n = key % 257;
                let tablet = TabletId(1 + ((key >> 10) % 3));
                let slot = (key >> 15) % 2;
                let id = SeriesId(
                    (slot << SeriesId::LOCAL_BITS)
                        | if n == 0 { SeriesId::MAX_LOCAL_ID } else { n },
                );
                let scope = ScopeId(2 + (n % 5) as u32);
                let deadline = now + (1 + (key >> 20) as i64 % 9) * EXPIRY_BUCKET_MS;
                let current = reference.entry((tablet, id)).or_insert((scope, deadline));
                current.1 = current.1.max(deadline);
                card.mark_active((tablet, id), scope, deadline);
            }
            let mut counts = BTreeMap::new();
            for (&key, value) in &reference {
                assert_eq!(card.active_entry(key), Some(*value));
                *counts.entry(value.0 .0).or_insert(0) += 1;
            }
            assert_eq!(card.active_series_total(), reference.len() as u64);
            assert_eq!(card.active_series_by_scope(), counts);
            for shard in card.tablets.values() {
                assert_eq!(
                    shard.expiry_buffers,
                    shard
                        .expiry
                        .values()
                        .map(DueBlocks::allocation_size)
                        .sum::<usize>()
                );
            }
        }
        card.wall_ms = i64::MAX;
        card.expire();
        assert_eq!(card.buffer_bytes(), 0);
        assert!(card.tablets.is_empty());
    }

    #[test]
    fn dense_expiry_uses_shared_buffers_and_preserves_every_deadline() {
        let mut card = PrimaryCardinality::new(QuotaLimits::default(), Default::default(), None);
        card.expire();
        let first = card.wall_ms + ACTIVE_WINDOW_MS;
        let tablet = TabletId(8);
        let rows = 1 << 16;
        for id in 0..rows {
            card.mark_active((tablet, SeriesId(id)), ScopeId(1), first);
        }
        assert!(card.buffer_bytes() < 4 * rows as usize);
        for i in 0..64 {
            card.mark_active((tablet, SeriesId(i)), ScopeId(1), first + 1 + i as i64);
        }
        for i in 0..=64 {
            card.wall_ms = first + i;
            card.expire();
            assert_eq!(card.active_series_total(), (64 - i) as u64);
        }
        assert_eq!(card.buffer_bytes(), 0);
    }

    #[test]
    fn tablet_view_matches_per_identity_lookup() {
        let mut state = PrimaryCardinality::new(QuotaLimits::default(), Default::default(), None);
        state.wall_ms = ACTIVE_WINDOW_MS;
        let minute = EXPIRY_BUCKET_MS;
        for (tablet, ts) in [(TabletId(1), 1), (TabletId(2), minute + 1)] {
            state.mark_active((tablet, SeriesId(1)), ScopeId::DEFAULT, expiry_of(ts));
        }

        for tablet in [TabletId(1), TabletId(2), TabletId(3)] {
            let view = state.for_tablet(tablet);
            for id in [SeriesId(1), SeriesId(2), SeriesId(1)] {
                let key = (tablet, id);
                let current = state.active_entry(key).map_or(state.wall_ms, |(_, e)| e);
                for ts in [i64::MIN, 0, 1, minute, minute + 1, i64::MAX] {
                    let expiry = expiry_of(ts);
                    let until = (expiry > current).then_some(expiry);
                    for new in [false, true] {
                        let change = view.change(id, new, ts);
                        assert_eq!(
                            change.map(|c| (c.id, c.new, c.active_until)),
                            (new || until.is_some()).then_some((key, new, until)),
                            "{key:?} at {ts}, new={new}"
                        );
                    }
                }
            }
        }
    }

    #[test]
    fn tablet_views_keep_reservations_distinct_across_retries_and_expiry() {
        let limits = QuotaLimits {
            max_active_series: 2,
            new_series_burst: 1,
            ..QuotaLimits::default()
        };
        let mut state = PrimaryCardinality::new(limits, Default::default(), None);
        let snapshot = write_test_snapshot();
        let scope = ScopeId::DEFAULT;
        let now = MonoMillis(1);
        let id = SeriesId(1);
        let ts = i64::MAX - ACTIVE_WINDOW_MS - 2 * EXPIRY_BUCKET_MS;
        state.mark_active((TabletId(1), id), scope, expiry_of(ts));
        let reserve =
            |state: &mut PrimaryCardinality, group: &mut CardinalityGroup, tablet, new, ts| {
                let view = state.for_tablet(TabletId(tablet));
                let changes = vec![view.change(id, new, ts).unwrap()];
                group
                    .reserve(state, &snapshot, scope, &changes, now)
                    .map(|()| changes)
            };

        // The second tablet takes the last slot. Its retry needs no second reservation.
        let mut group = CardinalityGroup::default();
        let fresh = reserve(&mut state, &mut group, 2, true, ts).unwrap();
        assert!(reserve(&mut state, &mut group, 2, true, ts).is_ok());
        let other = reserve(&mut state, &mut group, 3, false, ts);
        assert!(matches!(other, Err(e) if e.status_code == 429));
        let later = ts + EXPIRY_BUCKET_MS;
        let extension = reserve(&mut state, &mut group, 1, false, later).unwrap();
        let pending = state.in_flight_by_scope[&scope];
        assert_eq!((pending.active, pending.new), (1, 1));
        group.settle(&mut state, &snapshot, scope, fresh, now);
        group.settle(&mut state, &snapshot, scope, extension, now);
        group.release_reservations(&mut state);
        assert!(state.in_flight_by_scope.is_empty());
        assert_eq!(state.tablet_loads(), BTreeMap::from([(1, 1), (2, 1)]));

        // Only tablet 2 expires. Its known ID can return despite the spent new-series token.
        state.wall_ms = expiry_of(ts);
        state.expire();
        assert_eq!(state.tablet_loads(), BTreeMap::from([(1, 1)]));
        let mut next = CardinalityGroup::default();
        let new = reserve(&mut state, &mut next, 3, true, later);
        assert!(matches!(new, Err(e) if e.status_code == 429));
        let returning = reserve(&mut state, &mut next, 2, false, later).unwrap();
        next.settle(&mut state, &snapshot, scope, returning, now);
        next.release_reservations(&mut state);
        assert_eq!(state.active_series_total(), 2);
    }

    #[test]
    fn cooling_one_tablet_releases_its_index_and_preserves_late_extensions() {
        let mut state = PrimaryCardinality::new(QuotaLimits::default(), Default::default(), None);
        state.expire();
        let first = state.wall_ms + ACTIVE_WINDOW_MS;
        let second = first + EXPIRY_BUCKET_MS;
        for id in 1..=10000 {
            state.mark_active((TabletId(1), SeriesId(id)), ScopeId(1), first);
        }
        let survivor = (TabletId(1), SeriesId(1));
        state.mark_active(survivor, ScopeId(1), second);
        state.mark_active(survivor, ScopeId(1), first);
        state.mark_active((TabletId(2), SeriesId(1)), ScopeId(2), first);
        state.wall_ms = first;
        state.expire();
        assert_eq!(state.tablet_loads(), BTreeMap::from([(1, 1)]));
        assert_eq!(state.active_series_by_scope(), BTreeMap::from([(1, 1)]));
        assert!(state.tablets[&TabletId(1)].identities.capacity() < 100);
        state.wall_ms = second;
        state.expire();
        assert!(state.tablets.is_empty());
        assert_eq!(state.active_series_total(), 0);
        assert!(state.active_series_by_scope().is_empty());
    }

    #[test]
    fn a_single_cooling_id_per_minute_does_not_retain_two_hours_of_peak_sets() {
        let mut card = PrimaryCardinality::new(QuotaLimits::default(), Default::default(), None);
        card.expire();
        let start = card.wall_ms + ACTIVE_WINDOW_MS;
        let tablet = TabletId(1);
        let initial = 4096_u64;
        let scope = |id| ScopeId(2 + (id % 2) as u32);
        let mut initial_bytes = 0;
        let minutes = ACTIVE_WINDOW_MS / EXPIRY_BUCKET_MS;
        for minute in 0..=minutes {
            let expiry = start + minute * EXPIRY_BUCKET_MS;
            // One additional ID stops reporting every minute. All identities
            // are still active. The other IDs move to the newest bucket.
            for id in (minute as u64 + 1)..=initial {
                card.mark_active((tablet, SeriesId(id)), scope(id), expiry);
            }
            let sets = &card.tablets[&tablet].expiry;
            let bytes: usize = sets.values().map(DueBlocks::allocation_size).sum();
            assert_eq!(card.tablets[&tablet].expiry_buffers, bytes);
            if minute == 0 {
                initial_bytes = bytes;
            }
            assert_eq!(sets.len(), minute as usize + 1);
            assert!(
                bytes < initial_bytes * 2,
                "minute {minute}: {bytes} vs {initial_bytes}"
            );
            assert_eq!(card.active_series_total(), initial);
        }
        assert_eq!(
            card.active_series_by_scope(),
            BTreeMap::from([(2, 2048), (3, 2048)])
        );
        let first = (tablet, SeriesId(1));
        let last = start + minutes * EXPIRY_BUCKET_MS;
        card.mark_active(first, scope(1), last);
        card.mark_active(first, scope(1), start);
        assert_eq!(card.active_entry(first), Some((scope(1), last)));
        card.wall_ms = last - 1;
        card.expire();
        assert_eq!(card.active_series_total(), initial - minutes as u64 + 1);
        assert_eq!(
            card.active_series_by_scope(),
            BTreeMap::from([(2, 1988), (3, 1989)])
        );
        assert_eq!(card.tablets[&tablet].expiry.len(), 1);
        card.wall_ms = last;
        card.expire();
        assert_eq!(card.active_series_total(), 0);
        assert!(card.tablets.is_empty());
        assert!(card.active_series_by_scope().is_empty());
    }

    #[test]
    fn fencing_then_expiry_removes_each_tablet_identity_once() {
        let mut card = PrimaryCardinality::new(QuotaLimits::default(), Default::default(), None);
        card.expire();
        let expiry = card.wall_ms + ACTIVE_WINDOW_MS;
        let tid = TabletId(1);
        let scope = ScopeId(7);
        card.mark_active((tid, SeriesId(1)), scope, expiry);
        card.mark_active((tid, SeriesId(2)), ScopeId(8), expiry);
        card.mark_active((TabletId(2), SeriesId(1)), scope, expiry);
        assert_eq!(card.tablet_loads(), BTreeMap::from([(1, 2), (2, 1)]));
        let demoted = FastHashSet::from([tid]);
        card.forget_tablets(&demoted);
        card.forget_tablets(&demoted);
        assert_eq!(card.tablet_loads(), BTreeMap::from([(2, 1)]));
        assert_eq!(card.active_series_total(), 1);
        assert_eq!(
            card.active_series_by_scope(),
            BTreeMap::from([(scope.0, 1)])
        );
        // Reusing the fenced identity in another scope must not inherit its old expiry.
        card.mark_active((tid, SeriesId(1)), ScopeId(8), expiry + 60_000);
        card.wall_ms = expiry;
        card.expire();
        assert_eq!(card.active_series_total(), 1);
        assert_eq!(card.active_series_by_scope(), BTreeMap::from([(8, 1)]));
        assert_eq!(card.tablet_loads(), BTreeMap::from([(1, 1)]));
    }

    #[test]
    fn all_directory_series_covered_matches_per_series_check() {
        let mut card = PrimaryCardinality::new(QuotaLimits::default(), Default::default(), None);
        card.wall_ms = 10_000_000;
        let tid = TabletId(1);
        let base_ts = card.wall_ms - 5_000;
        let exp = expiry_of(base_ts);
        card.mark_active((tid, SeriesId(1)), ScopeId(2), exp);
        card.mark_active((tid, SeriesId(2)), ScopeId(2), exp + EXPIRY_BUCKET_MS);
        let view = card.for_tablet_at(tid, card.wall_ms);
        // All 2 directory series are active with min_expiry == exp.
        assert!(view.all_directory_series_covered(2, base_ts));
        assert!(view.change(SeriesId(1), false, base_ts).is_none());
        assert!(view.change(SeriesId(2), false, base_ts).is_none());
        // Advancing past min_expiry requires per-series check.
        assert!(!view.all_directory_series_covered(2, base_ts + EXPIRY_BUCKET_MS));
        assert!(view
            .change(SeriesId(1), false, base_ts + EXPIRY_BUCKET_MS)
            .is_some());
        // Extra unregistered-as-active series in directory prevents fast-skip.
        assert!(!view.all_directory_series_covered(3, base_ts));
        // Backfill strictly older than active window is always covered in O(1).
        let old_ts = card.wall_ms - ACTIVE_WINDOW_MS - EXPIRY_BUCKET_MS;
        assert!(view.all_directory_series_covered(99, old_ts));
        assert!(view.change(SeriesId(99), false, old_ts).is_none());
    }

    #[test]
    fn governance_schema_counts_stay_exact_across_mark_expire_and_handoff() {
        let mut card = PrimaryCardinality::new(QuotaLimits::default(), Default::default(), None);
        card.expire();
        let t1 = TabletId(1);
        let t2 = TabletId(2);
        let scope = ScopeId(5);
        let exp1 = card.wall_ms + ACTIVE_WINDOW_MS;
        let exp2 = exp1 + EXPIRY_BUCKET_MS;
        let mut packed = Vec::new();
        for (k, v) in [
            ("__name__", "http_requests_total"),
            ("env", "prod"),
            ("pod", "api-1"),
        ] {
            packed.extend_from_slice(k.as_bytes());
            packed.push(0xff);
            packed.extend_from_slice(v.as_bytes());
            packed.push(0xff);
        }
        let sid = card.governance.registry.intern_from_packed(scope, &packed);
        assert_ne!(sid, 0);
        for i in 1..=10 {
            card.mark_active_with_schema((t1, SeriesId(i)), scope, exp1, Some(sid));
        }
        for i in 11..=15 {
            card.mark_active_with_schema((t2, SeriesId(i)), scope, exp2, Some(sid));
        }
        // Extending an already active series must not double-count active schemas.
        card.mark_active_with_schema((t1, SeriesId(1)), scope, exp2, None);

        let snap = card.governance_snapshot(900_000, None);
        assert_eq!(snap.active_by_scope_total.get(&5), Some(&15));
        assert_eq!(snap.active_schemas.len(), 1);
        assert_eq!(snap.active_schemas[0].active_series, 15);

        // Expire exp1: 9 series on t1 expire (series 1 was extended to exp2).
        card.wall_ms = exp1;
        card.expire();
        let snap = card.governance_snapshot(900_000, None);
        assert_eq!(snap.active_by_scope_total.get(&5), Some(&6));
        assert_eq!(snap.active_schemas[0].active_series, 6);

        // Hand off tablet 2: remaining 5 series on t2 leave cleanly.
        card.forget_tablets(&FastHashSet::from([t2]));
        let snap = card.governance_snapshot(900_000, None);
        assert_eq!(snap.active_by_scope_total.get(&5), Some(&1));
        assert_eq!(snap.active_schemas[0].active_series, 1);

        // Expire exp2: all gone, zero drift.
        card.wall_ms = exp2;
        card.expire();
        let snap = card.governance_snapshot(900_000, None);
        assert!(snap.active_by_scope_total.is_empty());
        assert!(snap.active_schemas.is_empty());
    }

    #[test]
    fn w1b_fixed_and_rotating_ids_plateau_across_four_two_hour_active_windows() {
        let mut card = PrimaryCardinality::new(QuotaLimits::default(), Default::default(), None);
        card.expire();
        let base_wall_ms = card.wall_ms;
        let t1 = TabletId(1);
        let scope = ScopeId(1);
        let fixed_n = 512u64;
        let rotate_n = 512u64;
        let mut window_bytes = Vec::new();
        let mut next_rotate = 10_000u64;
        let first_rotated_id = SeriesId(next_rotate);

        // Run 4 full consecutive 2-hour active windows (8 hours total).
        for win in 0..4i64 {
            let now = base_wall_ms + (win + 1) * (ACTIVE_WINDOW_MS + EXPIRY_BUCKET_MS);
            card.wall_ms = now;
            card.expire();
            let exp = now + ACTIVE_WINDOW_MS;
            // Refresh fixed cohort every window.
            for id in 1..=fixed_n {
                card.mark_active_with_schema((t1, SeriesId(id)), scope, exp, None);
            }
            // Insert brand-new rotating cohort for this window.
            for _ in 0..rotate_n {
                card.mark_active_with_schema((t1, SeriesId(next_rotate)), scope, exp, None);
                next_rotate += 1;
            }
            assert_eq!(
                card.active_series_total(),
                fixed_n + rotate_n,
                "window {win}: active set must stay exactly fixed + current rotating cohort"
            );
            window_bytes.push(card.buffer_bytes());
        }
        // Buffer bytes across windows 1..=3 must stay flat (zero growth across 2h rollovers).
        assert_eq!(
            window_bytes[1], window_bytes[3],
            "ActiveBlocks buffer bytes grew across 2h active windows: {window_bytes:?}"
        );

        // Reactivate an expired rotating ID from window 0 and verify exact accounting.
        let reactivate_now = base_wall_ms + 6 * (ACTIVE_WINDOW_MS + EXPIRY_BUCKET_MS);
        card.wall_ms = reactivate_now;
        card.expire();
        assert_eq!(card.active_series_total(), 0);
        assert_eq!(card.buffer_bytes(), 0);
        card.mark_active_with_schema(
            (t1, first_rotated_id),
            scope,
            reactivate_now + ACTIVE_WINDOW_MS,
            None,
        );
        assert_eq!(card.active_series_total(), 1);
    }

    #[test]
    fn w8_s2_rate_429_reports_remaining_tokens_recovery_time_and_tenant_isolation() {
        let make_changes = |state: &PrimaryCardinality, start_id: u64, count: u64, ts: i64| {
            let view = state.for_tablet(TabletId(1));
            (start_id..start_id + count)
                .map(|id| view.change(SeriesId(id), true, ts).unwrap())
                .collect::<Vec<_>>()
        };

        let snapshot = write_test_snapshot();
        let scope = ScopeId::DEFAULT;
        let ts = i64::MAX - ACTIVE_WINDOW_MS - 2 * EXPIRY_BUCKET_MS;

        // 1. Burst=40, R=0, spend 35, request 10 -> requested=10, available=5, retry_after_ms=null.
        {
            let limits = QuotaLimits {
                max_active_series: 1000,
                new_series_burst: 40,
                max_new_series_per_hour: 0,
                ..QuotaLimits::default()
            };
            let mut state = PrimaryCardinality::new(limits, Default::default(), None);
            let now = MonoMillis(1_000);
            let mut g1 = CardinalityGroup::default();
            let c1 = make_changes(&state, 1, 35, ts);
            g1.reserve(&mut state, &snapshot, scope, &c1, now).unwrap();
            g1.settle(&mut state, &snapshot, scope, c1, now);
            g1.release_reservations(&mut state);

            let mut g2 = CardinalityGroup::default();
            let c2 = make_changes(&state, 100, 10, ts);
            let err = g2
                .reserve(&mut state, &snapshot, scope, &c2, now)
                .unwrap_err();
            assert_eq!(err.status_code, 429);
            assert!(err.message.contains("requested=10"), "{}", err.message);
            assert!(err.message.contains("available=5"), "{}", err.message);
            assert!(err.message.contains("burst=40"), "{}", err.message);
            assert!(err.message.contains("refill_per_hour=0"), "{}", err.message);
            assert!(
                err.message.contains("retry_after_ms=null"),
                "{}",
                err.message
            );
            assert!(
                !err.message.contains("observed 10 > limit 40"),
                "{}",
                err.message
            );
        }

        // 2. Burst=40, R=3600, spend 35 at t=1000, advance 500ms -> 5.5 tokens, request 10 -> retry_after_ms=4500.
        {
            let limits = QuotaLimits {
                max_active_series: 1000,
                new_series_burst: 40,
                max_new_series_per_hour: 3_600,
                ..QuotaLimits::default()
            };
            let mut state = PrimaryCardinality::new(limits, Default::default(), None);
            let t0 = MonoMillis(1_000);
            let mut g1 = CardinalityGroup::default();
            let c1 = make_changes(&state, 1, 35, ts);
            g1.reserve(&mut state, &snapshot, scope, &c1, t0).unwrap();
            g1.settle(&mut state, &snapshot, scope, c1, t0);
            g1.release_reservations(&mut state);

            let t1 = MonoMillis(1_500);
            let mut g2 = CardinalityGroup::default();
            let c2 = make_changes(&state, 100, 10, ts);
            let err = g2
                .reserve(&mut state, &snapshot, scope, &c2, t1)
                .unwrap_err();
            assert_eq!(err.status_code, 429);
            assert!(err.message.contains("requested=10"), "{}", err.message);
            assert!(err.message.contains("available=5"), "{}", err.message);
            assert!(err.message.contains("burst=40"), "{}", err.message);
            assert!(
                err.message.contains("refill_per_hour=3600"),
                "{}",
                err.message
            );
            assert!(
                err.message.contains("retry_after_ms=4500"),
                "{}",
                err.message
            );
        }

        // 3. Exceeds burst capacity (requested=41 > burst=40) even with R=3600 -> retry_after_ms=null.
        {
            let limits = QuotaLimits {
                max_active_series: 1000,
                new_series_burst: 40,
                max_new_series_per_hour: 3_600,
                ..QuotaLimits::default()
            };
            let mut state = PrimaryCardinality::new(limits, Default::default(), None);
            let mut g = CardinalityGroup::default();
            let c = make_changes(&state, 1, 41, ts);
            let err = g
                .reserve(&mut state, &snapshot, scope, &c, MonoMillis(1_000))
                .unwrap_err();
            assert_eq!(err.status_code, 429);
            assert!(err.message.contains("requested=41"), "{}", err.message);
            assert!(err.message.contains("available=40"), "{}", err.message);
            assert!(
                err.message.contains("retry_after_ms=null"),
                "{}",
                err.message
            );
            assert!(
                err.message.contains("exceeds_burst_capacity"),
                "{}",
                err.message
            );
        }

        // 4. Concurrent pending reservations: g1 holds 35 in-flight, g2 requests 10 (35+10 > 40) -> retry_after_ms=null.
        {
            let limits = QuotaLimits {
                max_active_series: 1000,
                new_series_burst: 40,
                max_new_series_per_hour: 3_600,
                ..QuotaLimits::default()
            };
            let mut state = PrimaryCardinality::new(limits, Default::default(), None);
            let now = MonoMillis(1_000);
            let mut g1 = CardinalityGroup::default();
            let c1 = make_changes(&state, 1, 35, ts);
            g1.reserve(&mut state, &snapshot, scope, &c1, now).unwrap();

            let mut g2 = CardinalityGroup::default();
            let c2 = make_changes(&state, 100, 10, ts);
            let err = g2
                .reserve(&mut state, &snapshot, scope, &c2, now)
                .unwrap_err();
            assert_eq!(err.status_code, 429);
            assert!(err.message.contains("requested=10"), "{}", err.message);
            assert!(err.message.contains("available=5"), "{}", err.message);
            assert!(
                err.message.contains("retry_after_ms=null"),
                "{}",
                err.message
            );
            assert!(
                err.message.contains("pending_inflight_reservations"),
                "{}",
                err.message
            );
            g1.release_reservations(&mut state);
        }

        // 5. Empty-bucket restart: empty_at=1000, R=3600, at t=1500 (0.5 tokens) -> available=0, retry_after_ms=500.
        {
            let limits = QuotaLimits {
                max_active_series: 1000,
                new_series_burst: 40,
                max_new_series_per_hour: 3_600,
                ..QuotaLimits::default()
            };
            let mut state =
                PrimaryCardinality::new(limits, Default::default(), Some(MonoMillis(1_000)));
            let mut g = CardinalityGroup::default();
            let c = make_changes(&state, 1, 1, ts);
            let err = g
                .reserve(&mut state, &snapshot, scope, &c, MonoMillis(1_500))
                .unwrap_err();
            assert_eq!(err.status_code, 429);
            assert!(err.message.contains("requested=1"), "{}", err.message);
            assert!(err.message.contains("available=0"), "{}", err.message);
            assert!(
                err.message.contains("retry_after_ms=500"),
                "{}",
                err.message
            );
        }

        // 6. Tenant namespace rate 429 must not disclose sibling product names.
        {
            let mut builder = RoutingTableBuilder::new(1);
            builder.add_scope_group(
                ScopeGroupTopology::new(
                    ScopeGroupId::SHARED,
                    vec![TabletRouteEntry {
                        scope_group: ScopeGroupId::SHARED,
                        tablet_id: TabletId(1),
                        slot_range: SlotRange::ALL,
                        epoch: Epoch(1),
                        primary: ReplicaRouteState::healthy_primary(
                            NodeId(1),
                            ScopeGroupId::SHARED,
                            TabletId(1),
                            SlotRange::ALL,
                            Epoch(1),
                            TabletSeq::ZERO,
                        ),
                        secondary: None,
                        retained_donors: Vec::new(),
                    }],
                )
                .unwrap(),
            );
            let s_pay = ScopeId(2);
            let s_sib = ScopeId(3);
            builder
                .register_scope(
                    RouteKey::parse("acme:payments").unwrap(),
                    s_pay,
                    ScopePlacement::shared_k4(),
                )
                .unwrap();
            builder
                .register_scope(
                    RouteKey::parse("acme:secret-sibling").unwrap(),
                    s_sib,
                    ScopePlacement::shared_k4(),
                )
                .unwrap();
            let multi_snap = builder.build().unwrap();

            let mut cfg = CardinalityConfig::default();
            cfg.tenants.insert(
                "acme".to_owned(),
                CardinalityLimits {
                    max_active_series: Some(1000),
                    new_series_burst: Some(10),
                    max_new_series_per_hour: Some(0),
                },
            );
            let mut state = PrimaryCardinality::new(QuotaLimits::default(), cfg, None);
            let now = MonoMillis(1_000);
            let mut g_sib = CardinalityGroup::default();
            let c_sib = make_changes(&state, 1, 7, ts);
            g_sib
                .reserve(&mut state, &multi_snap, s_sib, &c_sib, now)
                .unwrap();
            g_sib.settle(&mut state, &multi_snap, s_sib, c_sib, now);
            g_sib.release_reservations(&mut state);

            let mut g_pay = CardinalityGroup::default();
            let c_pay = make_changes(&state, 100, 5, ts);
            let err = g_pay
                .reserve(&mut state, &multi_snap, s_pay, &c_pay, now)
                .unwrap_err();
            assert_eq!(err.status_code, 429);
            assert!(err.message.contains("acme:payments"), "{}", err.message);
            assert!(err.message.contains("requested=5"), "{}", err.message);
            assert!(err.message.contains("available=3"), "{}", err.message);
            assert!(
                err.message.contains("retry_after_ms=null"),
                "{}",
                err.message
            );
            assert!(
                !err.message.contains("secret-sibling"),
                "sibling product leaked: {}",
                err.message
            );
        }
    }

    #[test]
    fn w8_s6_backfill_never_resurrects_expired_ids_preserves_ttl_and_separates_real_overflow() {
        assert_eq!(MAX_INMEM_RECOVERY_DIR_SERIES, 200_000);
        let mut card = PrimaryCardinality::new(QuotaLimits::default(), Default::default(), None);
        // Anchor fake clock ahead of real SystemTime so `current_wall_ms()` stays deterministic.
        card.wall_ms = card.current_wall_ms() + 10 * ACTIVE_WINDOW_MS;
        let t1 = TabletId(1);
        let t2 = TabletId(2);
        let scope = ScopeId(7);
        let exp1 = card.wall_ms + EXPIRY_BUCKET_MS;
        let exp2 = exp1 + EXPIRY_BUCKET_MS;

        // 1. Deferred recovery (`None`) queues into pending backfill; real overflow (`Some(0)`) does NOT.
        card.mark_active_with_schema((t1, SeriesId(1)), scope, exp1, None);
        card.mark_active_with_schema((t1, SeriesId(2)), scope, exp2, None);
        card.mark_active_with_schema((t1, SeriesId(3)), scope, exp2, Some(0));
        card.mark_active_with_schema((t2, SeriesId(10)), scope, exp2, None);
        assert_eq!(card.pending_schema_backfill_count(), 3);

        // Take a batch for t1 before SeriesId(1) expires.
        let (tid, batch) = card.take_schema_backfill_batch(512).unwrap();
        assert_eq!(tid, t1);
        assert_eq!(batch, vec![(SeriesId(1), scope), (SeriesId(2), scope)]);

        // Now expire SeriesId(1) BEFORE the off-lock resolved backfill is applied!
        card.wall_ms = exp1;
        card.expire();
        assert_eq!(card.active_entry((t1, SeriesId(1))), None);
        assert_eq!(card.active_entry((t1, SeriesId(2))), Some((scope, exp2)));

        let resolved = vec![
            ResolvedSchemaBackfill {
                series_id: SeriesId(1),
                scope,
                metric: "s6_metric".into(),
                label_names: vec!["pod".into()],
            },
            ResolvedSchemaBackfill {
                series_id: SeriesId(2),
                scope,
                metric: "s6_metric".into(),
                label_names: vec!["pod".into()],
            },
        ];
        let upgraded = card.apply_resolved_schema_backfill(t1, &resolved);
        assert_eq!(upgraded, 1, "only still-active SeriesId(2) may upgrade");
        assert_eq!(
            card.active_entry((t1, SeriesId(1))),
            None,
            "expired SeriesId(1) must NEVER be resurrected by late backfill"
        );
        assert_eq!(
            card.active_entry((t1, SeriesId(2))),
            Some((scope, exp2)),
            "backfill must preserve exact original expiry/TTL"
        );
        let snap = card.governance_snapshot(900_000, None);
        assert_eq!(snap.active_schemas.len(), 1);
        assert_eq!(snap.active_schemas[0].active_series, 1);
        // SeriesId(3) was real overflow (`Some(0)`) + t2 SeriesId(10) still pending = 2 in overflow.
        assert_eq!(snap.overflow_active_by_scope.get(&scope.0), Some(&2));
        assert_eq!(snap.active_by_scope_total.get(&scope.0), Some(&3));

        // 2. Demoting/forgetting t2 immediately clears its pending backfill and late apply is a no-op.
        card.forget_tablets(&FastHashSet::from([t2]));
        assert_eq!(card.pending_schema_backfill_count(), 0);
        let late = card.apply_resolved_schema_backfill(
            t2,
            &[ResolvedSchemaBackfill {
                series_id: SeriesId(10),
                scope,
                metric: "s6_demoted".into(),
                label_names: vec!["pod".into()],
            }],
        );
        assert_eq!(late, 0);
        assert_eq!(card.active_series_total(), 2);
    }

    #[test]
    fn w8_b1_minute_delta_log_reconstructs_exact_baseline_across_expiry_revival_cut_and_budget() {
        let mut card = PrimaryCardinality::new(QuotaLimits::default(), Default::default(), None);
        let t1 = TabletId(1);
        let scope = ScopeId(5);
        // Anchor fake clock strictly ahead of real SystemTime on an exact minute boundary
        // so `current_wall_ms()` stays 100% deterministic across `expire()` calls.
        let base_min = card.current_wall_ms().div_euclid(EXPIRY_BUCKET_MS) + 1000;
        let min_ms = |offset: i64| (base_min + offset) * EXPIRY_BUCKET_MS;
        card.started_at_ms = min_ms(-1);
        card.wall_ms = min_ms(0);

        // Series 1: active before S (=+10), expires at +20 (> S, still active at T=+15) -> IN baseline.
        card.mark_active_with_schema((t1, SeriesId(1)), scope, min_ms(20), None);
        // Series 2: active before S, expires at +12 (after S, inside [S, T)) -> IN baseline!
        card.mark_active_with_schema((t1, SeriesId(2)), scope, min_ms(12), None);
        // Series 3: active before S, expires AT S (+10), then reactivates at +11 -> NOT in baseline!
        card.mark_active_with_schema((t1, SeriesId(3)), scope, min_ms(10), None);

        // Advance to S (+10): Series 3 expires at exact boundary S (bucket = base_min + 9).
        card.wall_ms = min_ms(10);
        card.expire();
        assert_eq!(card.active_entry((t1, SeriesId(3))), None);

        // At minute +11: Series 3 revives (not fresh new), Series 4 is freshly created.
        card.wall_ms = min_ms(11) + 500;
        card.mark_active_with_schema((t1, SeriesId(3)), scope, min_ms(25), None);
        card.mark_active_with_schema((t1, SeriesId(4)), scope, min_ms(25), None);
        let (blk4, bit4) = blocks::split(SeriesId(4));
        card.governance
            .minute_log
            .record_created(t1, scope, base_min + 11, blk4, bit4);

        // Delayed expiry cleanup: advance directly to +16 (past T=+15 and past Series 2's +12 deadline).
        // Series 2 must still be recorded in its original deadline bucket (base_min + 11), NOT +16!
        card.wall_ms = min_ms(16);
        card.expire();
        // Also write a post-cut future Series 5 at +16 (> T=+15): must NOT leak into Baseline(S) or Created[S,T).
        card.mark_active_with_schema((t1, SeriesId(5)), scope, min_ms(30), None);
        let (blk5, bit5) = blocks::split(SeriesId(5));
        card.governance
            .minute_log
            .record_created(t1, scope, base_min + 16, blk5, bit5);

        let (sets, cont_since) = card.reconstruct_window_identities(min_ms(10), min_ms(15), None);
        assert!(cont_since <= min_ms(10));
        assert!(sets.budget_incomplete_scopes.is_empty());
        assert_eq!(
            sets.baseline_ids.get(&(t1, scope)),
            Some(&vec![SeriesId(1), SeriesId(2)]),
            "exact baseline at S must be {{1, 2}} (excluding 3 expired at S, 4 created in window, 5 post-cut)"
        );
        assert_eq!(
            sets.created_ids.get(&(t1, scope)),
            Some(&vec![SeriesId(4)]),
            "exact created in [S, T) must be {{4}} (excluding 3 revival and 5 post-cut)"
        );

        // Dual-layer 64 KiB page budget enforcement: tiny 1-page product / 2-page node ceiling
        // must reject excess blocks and mark ONLY the overflowed scope incomplete until pruned.
        let mut tiny_log = governance::MinuteDeltaLog::with_budget(
            governance::GovernancePageBudget::with_limits(2, 1),
        );
        let s_heavy = ScopeId(10);
        let s_quiet = ScopeId(11);
        // 1 page = 65536 B / 48 B ~= 1365 blocks; inserting 2000 distinct blocks overflows s_heavy.
        for blk in 0..2000u64 {
            tiny_log.record_delta(t1, s_heavy, 500, blk, 1);
        }
        assert!(tiny_log.budget.overflow_events() > 0);
        assert!(tiny_log.budget.has_overflow_in_window(s_heavy, 490));
        // Quiet product still gets its own 1 page within the 2-page node ceiling!
        tiny_log.record_delta(t1, s_quiet, 500, 1, 1);
        assert!(!tiny_log.budget.has_overflow_in_window(s_quiet, 490));
        assert!(tiny_log.budget.reserved_bytes() <= 2 * governance::GOVERNANCE_PAGE_BYTES);
        // Pruning past minute 500 releases pages and clears old overflow flag.
        tiny_log.prune(600);
        assert_eq!(tiny_log.budget.reserved_bytes(), 0);
        assert!(!tiny_log.budget.has_overflow_in_window(s_heavy, 540));
    }

    #[test]
    fn w8_s8_duplicate_ids_in_subbatch_dedup_and_merge_max_expiry() {
        let limits = QuotaLimits {
            max_active_series: 1,
            new_series_burst: 1,
            max_new_series_per_hour: 0,
            ..QuotaLimits::default()
        };
        let mut state = PrimaryCardinality::new(limits, Default::default(), None);
        let snapshot = write_test_snapshot();
        let scope = ScopeId::DEFAULT;
        let now = MonoMillis(1_000);
        let base_wall = state.current_wall_ms() + 10 * ACTIVE_WINDOW_MS;
        state.wall_ms = base_wall;
        let ts1 = base_wall - ACTIVE_WINDOW_MS + EXPIRY_BUCKET_MS;
        let ts2 = ts1 + 2 * EXPIRY_BUCKET_MS;

        let view = state.for_tablet(TabletId(1));
        let c1 = view.change(SeriesId(7), true, ts1).unwrap();
        let c2 = view.change(SeriesId(7), true, ts2).unwrap();
        let c3 = view.change(SeriesId(7), false, ts1).unwrap();
        let changes = vec![c1, c2, c3];

        let mut group = CardinalityGroup::default();
        // Repeated ID in the same sub-batch must be deduplicated to delta=(active=1, new=1), not 2 or 3.
        group
            .reserve(&mut state, &snapshot, scope, &changes, now)
            .expect("deduplicated single series must fit L=1, B=1");
        group.settle(&mut state, &snapshot, scope, changes, now);
        group.release_reservations(&mut state);

        assert_eq!(state.active_series_total(), 1);
        assert_eq!(
            state.active_entry((TabletId(1), SeriesId(7))),
            Some((scope, expiry_of(ts2))),
            "duplicate IDs in a sub-batch must merge to the maximum expiry"
        );
    }

    #[test]
    fn w8_s8_race1_active_renewal_pinned_across_expiry_never_exceeds_limit() {
        let limits = QuotaLimits {
            max_active_series: 1,
            new_series_burst: 10,
            max_new_series_per_hour: 0,
            ..QuotaLimits::default()
        };
        let mut state = PrimaryCardinality::new(limits, Default::default(), None);
        let snapshot = write_test_snapshot();
        let scope = ScopeId::DEFAULT;
        let now = MonoMillis(1_000);
        let base_wall = state.current_wall_ms() + 10 * ACTIVE_WINDOW_MS;
        state.wall_ms = base_wall;
        let ts1 = base_wall - ACTIVE_WINDOW_MS + EXPIRY_BUCKET_MS;
        let exp1 = expiry_of(ts1);
        assert!(exp1 > state.wall_ms);

        let id_a = SeriesId(1);
        let id_b = SeriesId(2);
        state.mark_active((TabletId(1), id_a), scope, exp1);
        assert_eq!(state.active_series_total(), 1);

        // G1 reserves a renewal of already-active A extending expiry by +1 minute.
        let ts2 = ts1 + EXPIRY_BUCKET_MS;
        let c_renew = vec![state
            .for_tablet(TabletId(1))
            .change(id_a, false, ts2)
            .unwrap()];
        let mut g1 = CardinalityGroup::default();
        g1.reserve(&mut state, &snapshot, scope, &c_renew, now)
            .unwrap();

        // While G1 flushes WAL off-lock, wall clock reaches exp1 and maintenance runs expire().
        state.wall_ms = exp1;
        state.expire();

        // Concurrent G2 tries to claim the L=1 slot for brand-new B while G1's renewal is in-flight.
        let c_b = vec![state
            .for_tablet(TabletId(1))
            .change(id_b, true, ts2)
            .unwrap()];
        let mut g2 = CardinalityGroup::default();
        let res_b = g2.reserve(&mut state, &snapshot, scope, &c_b, now);
        assert!(
            matches!(res_b, Err(ref e) if e.status_code == 429),
            "held_expiry pin must prevent G2 from stealing A's slot while renewal G1 is in-flight: {res_b:?}"
        );

        // G1 finishes WAL and settles A -> active returns to 1 (never exceeds L=1).
        g1.settle(&mut state, &snapshot, scope, c_renew, now);
        g1.release_reservations(&mut state);
        assert_eq!(state.active_series_total(), 1);
        assert_eq!(
            state.active_entry((TabletId(1), id_a)),
            Some((scope, expiry_of(ts2)))
        );
    }

    #[test]
    fn w8_s8_race2_held_token_pre_deduction_and_cap_minus_held_conservation() {
        let limits = QuotaLimits {
            max_active_series: 100,
            new_series_burst: 10,
            max_new_series_per_hour: 3_600, // 1 token/sec
            ..QuotaLimits::default()
        };
        let mut state = PrimaryCardinality::new(limits, Default::default(), None);
        let snapshot = write_test_snapshot();
        let scope = ScopeId::DEFAULT;
        let ts = i64::MAX - ACTIVE_WINDOW_MS - 2 * EXPIRY_BUCKET_MS;
        let w = 3_600_000_u128;

        let make_changes = |state: &PrimaryCardinality, start: u64, count: u64| {
            let view = state.for_tablet(TabletId(1));
            (start..start + count)
                .map(|id| view.change(SeriesId(id), true, ts).unwrap())
                .collect::<Vec<_>>()
        };

        // G1 reserves 6 tokens at t=1000 -> bucket must pre-deduct immediately (available=4, held=6).
        let c1 = make_changes(&state, 1, 6);
        let mut g1 = CardinalityGroup::default();
        g1.reserve(&mut state, &snapshot, scope, &c1, MonoMillis(1_000))
            .unwrap();
        let p1 = state
            .enforcer
            .cardinality_rate_preview(scope, None, MonoMillis(1_000))
            .expect("preview");
        assert_eq!(
            p1.refilled_units,
            4 * w,
            "reserve must pre-deduct 6 tokens into held state immediately"
        );

        // G2 reserves and settles 4 tokens at t=1000 -> free tokens drop to 0 while G1 still holds 6.
        let c2 = make_changes(&state, 100, 4);
        let mut g2 = CardinalityGroup::default();
        g2.reserve(&mut state, &snapshot, scope, &c2, MonoMillis(1_000))
            .unwrap();
        g2.settle(&mut state, &snapshot, scope, c2, MonoMillis(1_000));
        g2.release_reservations(&mut state);

        // Advance 10 seconds to t=11000 while G1 STILL holds 6 tokens:
        // free capacity is clamped to `cap - held = 4`, never refilling to 10!
        let p_mid = state
            .enforcer
            .cardinality_rate_preview(scope, None, MonoMillis(11_000))
            .expect("preview");
        assert_eq!(
            p_mid.refilled_units,
            4 * w,
            "refill while held=6 must clamp free units to cap - held = 4 tokens"
        );

        // If G1 fails (no settle) and releases at t=11000, the 6 held tokens return clamped to cap=10.
        g1.release_reservations(&mut state);
        let p_after_fail = state
            .enforcer
            .cardinality_rate_preview(scope, None, MonoMillis(11_000))
            .expect("preview");
        assert_eq!(p_after_fail.refilled_units, 10 * w);
    }

    #[test]
    fn w8_recovered_namespace_active_limit_at_first_refill() {
        let dir = tempfile::tempdir().unwrap();
        let open = || {
            PersistentTabletPool::open_product(
                RealFs::default(),
                dir.path(),
                Arc::new(SystemMonoClock::new()),
                TabletPoolConfig::default(),
            )
            .unwrap()
        };
        let snapshot = write_test_snapshot();
        let scope = ScopeId::FIRST_ALLOCATABLE;
        let (group, tablet, epoch) = (ScopeGroupId::SHARED, TabletId(1), Epoch(1));
        let slot = SlotId(1);
        let labels = b"__name__\xffquota_restore_probe\xff";
        let limits = QuotaLimits {
            max_active_series: 16,
            new_series_burst: 100,
            max_new_series_per_hour: 1_000,
            ..QuotaLimits::default()
        };
        let mut config = CardinalityConfig::default();
        config.tenants.insert(
            "tenant".into(),
            CardinalityLimits {
                max_active_series: Some(1),
                ..Default::default()
            },
        );
        let boot = MonoMillis(1_000);
        let mut state = PrimaryCardinality::new(limits, config, Some(boot));
        let ts = state.current_wall_ms();
        let mut pool = open();
        pool.register_tablet(TabletRegistration::standard(
            group,
            tablet,
            SlotRange::ALL,
            epoch,
            TabletRole::Primary,
            CoverageManifest::new_full(group, tablet, SlotRange::ALL, epoch),
        ))
        .unwrap();
        let (id, _, def, fresh) = pool
            .allocate_packed_series_for_write(tablet, scope, slot, labels, OriginSeq::ZERO, None)
            .unwrap();
        assert!(fresh);
        let out = pool.submit_node_write_batch(NodeWriteBatch {
            sub_batches: vec![TabletWriteSubBatch {
                tablet_id: tablet,
                epoch,
                scope_id: scope,
                sub_batch_id: SubBatchId(1),
                payload_sha256: [1; 32],
                series_defs: vec![def.unwrap()],
                samples: vec![(id, ts - EXPIRY_BUCKET_MS, SampleValue::Float(1.0))],
                exemplars: Vec::new(),
            }],
        });
        out.results[0].as_ref().unwrap();
        drop(pool);

        let mut pool = open();
        state.recover(&pool);
        assert_eq!(state.active_series_total(), 1);
        let (recovered, origin, _, fresh) = pool
            .allocate_packed_series_for_write(tablet, scope, slot, labels, OriginSeq::ZERO, None)
            .unwrap();
        assert_eq!(recovered, id);
        let is_new = fresh || origin == OriginSeq::ZERO;
        assert!(!is_new);

        // Force a new expiry minute even if the disk round trip took less than a millisecond.
        let renewal = vec![state
            .for_tablet(tablet)
            .change(recovered, is_new, ts)
            .unwrap()];
        let mut writer = CardinalityGroup::default();
        writer
            .reserve(&mut state, &snapshot, scope, &renewal, boot)
            .unwrap();
        writer.settle(&mut state, &snapshot, scope, renewal, boot);
        writer.release_reservations(&mut state);
        assert_eq!(state.active_series_total(), 1);

        let extra = SeriesId::encode(SlotId(2), 1).unwrap();
        let changes = [state.for_tablet(tablet).change(extra, true, ts).unwrap()];
        let reject = |state: &mut PrimaryCardinality, now| {
            let err = CardinalityGroup::default()
                .reserve(state, &snapshot, scope, &changes, now)
                .unwrap_err();
            assert_eq!(err.status_code, 429);
            err.message
        };
        let cold = reject(&mut state, MonoMillis(boot.0 + 2_806));
        assert!(cold.contains("new_series_rate"), "{cold}");
        assert!(
            cold.contains("on product \"tenant\": requested=1 available=0"),
            "{cold}"
        );
        assert!(cold.contains("retry_after_ms=794 "), "{cold}");
        let first_token = MonoMillis(boot.0 + 3_600);
        let ready = reject(&mut state, first_token);
        assert!(
            ready.contains("active_series (max_active_series=1)"),
            "{ready}"
        );
        assert!(
            ready.contains("on tenant \"tenant\" (product \"tenant\"): observed 2"),
            "{ready}"
        );
        let target = ShardTarget {
            scope_group: group,
            tablet_id: tablet,
        };
        for key in [
            BudgetKey::Scope(scope),
            BudgetKey::Namespace("tenant".into()),
        ] {
            let entry = state.shard_ledger_entry(&key, target).unwrap();
            assert_eq!(entry.occupied_active(), 1);
            assert_eq!(entry.pending_new, 0);
            assert_eq!(entry.bucket.held_tokens(), 0);
            assert_eq!(
                entry.bucket.preview_refilled_units(first_token),
                u128::from(ONE_HOUR_MS)
            );
        }
    }

    #[test]
    fn w8_lazy_product_and_namespace_buckets_refill_from_takeover_even_after_restart() {
        let snapshot = write_test_snapshot();
        let scope = ScopeId::FIRST_ALLOCATABLE;
        let tablet = TabletId(1);
        let limits = QuotaLimits {
            new_series_burst: 2,
            max_new_series_per_hour: 7_200,
            ..QuotaLimits::default()
        };
        let mut config = CardinalityConfig::default();
        config.tenants.insert(
            "tenant".into(),
            CardinalityLimits {
                max_new_series_per_hour: Some(3_600),
                ..Default::default()
            },
        );
        for boot in [None, Some(MonoMillis(1_000))] {
            let mut state = PrimaryCardinality::new(limits, config.clone(), boot);
            state.on_tablets_promoted(&BTreeSet::from([tablet]), MonoMillis(10_000));
            let changes = vec![state
                .for_tablet(tablet)
                .change(SeriesId(1), true, state.current_wall_ms())
                .unwrap()];

            // At first use the product has one token and the namespace has half.
            let mut group = CardinalityGroup::default();
            let err = group
                .reserve(&mut state, &snapshot, scope, &changes, MonoMillis(10_500))
                .unwrap_err();
            assert_eq!(err.status_code, 429);
            assert!(
                err.message.contains("on tenant \"tenant\""),
                "{}",
                err.message
            );
            assert!(
                err.message.contains("retry_after_ms=500"),
                "{}",
                err.message
            );

            let now = MonoMillis(11_000);
            group
                .reserve(&mut state, &snapshot, scope, &changes, now)
                .unwrap();
            group.settle(&mut state, &snapshot, scope, changes, now);
            group.release_reservations(&mut state);
            for (ns, free) in [(None, u128::from(ONE_HOUR_MS)), (Some("tenant"), 0)] {
                let preview = state
                    .enforcer
                    .cardinality_rate_preview(scope, ns, now)
                    .unwrap();
                assert_eq!(preview.refilled_units, free, "boot={boot:?} ns={ns:?}");
            }
        }
    }

    #[test]
    fn w8_takeover_drains_only_free_credit_and_preserves_reservations() {
        let snapshot = write_test_snapshot();
        let scope = ScopeId::FIRST_ALLOCATABLE;
        let target = ShardTarget {
            scope_group: ScopeGroupId::SHARED,
            tablet_id: TabletId(1),
        };
        let limits = QuotaLimits {
            new_series_burst: 2,
            max_new_series_per_hour: 3_600,
            ..QuotaLimits::default()
        };
        let mut state = PrimaryCardinality::new(limits, Default::default(), None);
        let now = MonoMillis(1_000);
        // A different tablet's takeover must leave the initial burst available here.
        state.on_tablets_promoted(&BTreeSet::from([TabletId(2)]), now);
        let changes = vec![state
            .for_tablet(target.tablet_id)
            .change(SeriesId(1), true, state.current_wall_ms())
            .unwrap()];
        let mut held = CardinalityGroup::default();
        held.reserve(&mut state, &snapshot, scope, &changes, now)
            .unwrap();
        let keys = [
            BudgetKey::Scope(scope),
            BudgetKey::Namespace("tenant".into()),
        ];
        state.on_tablets_promoted(&BTreeSet::from([target.tablet_id]), now);
        for key in &keys {
            let entry = state.shard_ledger_entry(key, target).unwrap();
            assert_eq!((entry.pending_active, entry.pending_new), (1, 1));
            assert_eq!(entry.bucket.held_tokens(), 1);
            assert_eq!(entry.bucket.preview_refilled_units(now), 0);
            assert_eq!(
                entry.bucket.preview_refilled_units(MonoMillis(10_000)),
                u128::from(ONE_HOUR_MS),
                "refill cannot use held capacity"
            );
        }
        held.settle(&mut state, &snapshot, scope, changes, now);
        held.release_reservations(&mut state);
        for key in &keys {
            let entry = state.shard_ledger_entry(key, target).unwrap();
            assert_eq!((entry.pending_active, entry.pending_new), (0, 0));
            assert_eq!(entry.bucket.held_tokens(), 0);
            assert_eq!(entry.bucket.preview_refilled_units(now), 0);
        }
    }

    #[test]
    fn w8_s8_failed_renewal_releases_held_expiry_keeps_b1_truth_and_guards_stale_generation() {
        let limits = QuotaLimits {
            max_active_series: 1,
            new_series_burst: 10,
            max_new_series_per_hour: 0,
            ..QuotaLimits::default()
        };
        let mut state = PrimaryCardinality::new(limits, Default::default(), None);
        let snapshot = write_test_snapshot();
        let scope = ScopeId::DEFAULT;
        let now = MonoMillis(1_000);
        let base_min = state.current_wall_ms().div_euclid(EXPIRY_BUCKET_MS) + 2000;
        let min_ms = |offset: i64| (base_min + offset) * EXPIRY_BUCKET_MS;
        state.started_at_ms = min_ms(-1);
        state.wall_ms = min_ms(0);

        let id_a = SeriesId(1);
        let id_b = SeriesId(2);
        let exp1 = min_ms(2);
        let exp2 = min_ms(4);
        state.mark_active((TabletId(1), id_a), scope, exp1);

        // Pin renewal of A across expiry, then fail WAL (release without settle).
        let c_renew = vec![SeriesChange {
            id: (TabletId(1), id_a),
            new: false,
            active_until: Some(exp2),
            label_span: None,
        }];
        let mut g1 = CardinalityGroup::default();
        g1.reserve_with_labels(
            &mut state,
            &snapshot,
            scope,
            ScopeGroupId::SHARED,
            TabletId(1),
            &c_renew,
            &[],
            now,
        )
        .unwrap();

        state.wall_ms = exp1;
        state.expire();
        assert_eq!(state.active_series_total(), 0);
        assert_eq!(state.held_expiry_for_scope(scope), 1);

        // B1 MinuteDeltaLog must NOT count a held_expiry slot as a newly created series.
        let (sets, _) = state.reconstruct_window_identities(min_ms(1), min_ms(3), None);
        assert!(
            sets.created_ids.is_empty(),
            "held_expiry pin must never fabricate B1 created series: {:?}",
            sets.created_ids
        );

        // Releasing the failed renewal frees held_expiry so G2 can immediately claim the slot.
        g1.release_reservations_at(&mut state, MonoMillis(1_500));
        assert_eq!(state.held_expiry_for_scope(scope), 0);
        assert!(state.tablets.is_empty());

        let c_b = vec![SeriesChange {
            id: (TabletId(1), id_b),
            new: true,
            active_until: Some(exp2),
            label_span: None,
        }];
        let mut g2 = CardinalityGroup::default();
        g2.reserve_with_labels(
            &mut state,
            &snapshot,
            scope,
            ScopeGroupId::SHARED,
            TabletId(1),
            &c_b,
            &[],
            MonoMillis(2_000),
        )
        .expect("releasing failed renewal must unblock B");
        // Forget tablet 1 (handoff) while g2 is in flight, then re-install a fresh series on tablet 1.
        state.forget_tablets(&FastHashSet::from([TabletId(1)]));
        state.mark_active((TabletId(1), SeriesId(99)), scope, exp2);
        // Stale g2 cleanup from the old tablet generation must not corrupt the new generation's ledger.
        g2.release_reservations_at(&mut state, MonoMillis(2_500));
        assert_eq!(state.active_series_total(), 1);
        assert_eq!(state.held_expiry_for_scope(scope), 0);
        assert!(state.in_flight_by_scope.is_empty());
    }

    #[test]
    fn w8_s9_three_primaries_enforce_cluster_wide_product_and_namespace_hard_ceilings() {
        // 3 primaries owning 3 tablets that partition all 4096 slots of SHARED.
        let ranges = [
            SlotRange::new(0, 1364).unwrap(),
            SlotRange::new(1365, 2729).unwrap(),
            SlotRange::new(2730, 4095).unwrap(),
        ];
        let tablets: Vec<TabletRouteEntry> = ranges
            .into_iter()
            .enumerate()
            .map(|(idx, slot_range)| {
                let tid = TabletId((idx + 1) as u64);
                let nid = NodeId((idx + 1) as u64);
                TabletRouteEntry {
                    scope_group: ScopeGroupId::SHARED,
                    tablet_id: tid,
                    slot_range,
                    epoch: Epoch(1),
                    primary: ReplicaRouteState::healthy_primary(
                        nid,
                        ScopeGroupId::SHARED,
                        tid,
                        slot_range,
                        Epoch(1),
                        TabletSeq::ZERO,
                    ),
                    secondary: None,
                    retained_donors: Vec::new(),
                }
            })
            .collect();
        let mut builder = RoutingTableBuilder::new(1);
        builder.add_scope_group(ScopeGroupTopology::new(ScopeGroupId::SHARED, tablets).unwrap());
        let s_pay = ScopeId(2);
        let s_ord = ScopeId(3);
        // k = 32 makes all 3 tablets reachable in SHARED.
        builder
            .register_scope(
                RouteKey::parse("acme:payments").unwrap(),
                s_pay,
                ScopePlacement::Shared { k: 32 },
            )
            .unwrap();
        builder
            .register_scope(
                RouteKey::parse("acme:orders").unwrap(),
                s_ord,
                ScopePlacement::Shared { k: 32 },
            )
            .unwrap();
        let snapshot = builder.build().unwrap();

        let mut cfg = CardinalityConfig::default();
        cfg.scopes.insert(
            "acme:payments".to_owned(),
            CardinalityLimits {
                max_active_series: Some(50),
                new_series_burst: Some(40),
                max_new_series_per_hour: Some(0),
            },
        );
        cfg.tenants.insert(
            "acme".to_owned(),
            CardinalityLimits {
                max_active_series: Some(50),
                new_series_burst: Some(40),
                max_new_series_per_hour: Some(0),
            },
        );

        let mut primaries = [
            PrimaryCardinality::new(QuotaLimits::default(), cfg.clone(), None),
            PrimaryCardinality::new(QuotaLimits::default(), cfg.clone(), None),
            PrimaryCardinality::new(QuotaLimits::default(), cfg, None),
        ];
        let now = MonoMillis(1_000);
        let ts = i64::MAX - ACTIVE_WINDOW_MS - 2 * EXPIRY_BUCKET_MS;

        // Each of the 3 primaries attempts to admit 40 series for acme:payments independently.
        let mut admitted_product = 0u64;
        for (idx, state) in primaries.iter_mut().enumerate() {
            let tid = TabletId((idx + 1) as u64);
            for sid in 1..=40u64 {
                let c = vec![state
                    .for_tablet(tid)
                    .change(SeriesId(sid), true, ts)
                    .unwrap()];
                let mut g = CardinalityGroup::default();
                if g.reserve_with_labels(
                    state,
                    &snapshot,
                    s_pay,
                    ScopeGroupId::SHARED,
                    tid,
                    &c,
                    &[],
                    now,
                )
                .is_ok()
                {
                    g.settle_with_labels(
                        state,
                        &snapshot,
                        s_pay,
                        ScopeGroupId::SHARED,
                        tid,
                        c,
                        &[],
                        now,
                    );
                    g.release_reservations_at(state, now);
                    admitted_product += 1;
                }
            }
        }
        assert!(
            admitted_product <= 40,
            "cluster-wide product burst B=40 must never be exceeded across 3 primaries: admitted={admitted_product}"
        );
        let total_active: u64 = primaries
            .iter()
            .map(PrimaryCardinality::active_series_total)
            .sum();
        assert!(
            total_active <= 50,
            "cluster-wide product active L=50 must never be exceeded across 3 primaries: active={total_active}"
        );

        // Now also try admitting acme:orders across all 3 primaries under the same namespace cap (L=50, B=40).
        let mut admitted_orders = 0u64;
        for (idx, state) in primaries.iter_mut().enumerate() {
            let tid = TabletId((idx + 1) as u64);
            for sid in 101..=140u64 {
                let c = vec![state
                    .for_tablet(tid)
                    .change(SeriesId(sid), true, ts)
                    .unwrap()];
                let mut g = CardinalityGroup::default();
                if g.reserve_with_labels(
                    state,
                    &snapshot,
                    s_ord,
                    ScopeGroupId::SHARED,
                    tid,
                    &c,
                    &[],
                    now,
                )
                .is_ok()
                {
                    g.settle_with_labels(
                        state,
                        &snapshot,
                        s_ord,
                        ScopeGroupId::SHARED,
                        tid,
                        c,
                        &[],
                        now,
                    );
                    g.release_reservations_at(state, now);
                    admitted_orders += 1;
                }
            }
        }
        assert!(
            admitted_product + admitted_orders <= 40,
            "cluster-wide namespace burst B=40 must bind payments + orders combined: {admitted_product} + {admitted_orders}",
        );
    }

    #[test]
    fn w8_s9_tiny_budget_skew_recovery_over_quota_freeze_and_shard_429_explanation() {
        let ranges = [
            SlotRange::new(0, 1023).unwrap(),
            SlotRange::new(1024, 2047).unwrap(),
            SlotRange::new(2048, 3071).unwrap(),
            SlotRange::new(3072, 4095).unwrap(),
        ];
        let tablets: Vec<TabletRouteEntry> = ranges
            .into_iter()
            .enumerate()
            .map(|(idx, slot_range)| {
                let tid = TabletId((idx + 1) as u64);
                let nid = NodeId((idx % 3 + 1) as u64);
                TabletRouteEntry {
                    scope_group: ScopeGroupId::SHARED,
                    tablet_id: tid,
                    slot_range,
                    epoch: Epoch(1),
                    primary: ReplicaRouteState::healthy_primary(
                        nid,
                        ScopeGroupId::SHARED,
                        tid,
                        slot_range,
                        Epoch(1),
                        TabletSeq::ZERO,
                    ),
                    secondary: None,
                    retained_donors: Vec::new(),
                }
            })
            .collect();
        let mut builder = RoutingTableBuilder::new(1);
        builder.add_scope_group(ScopeGroupTopology::new(ScopeGroupId::SHARED, tablets).unwrap());
        let s_tiny = ScopeId(2);
        let s_skew = ScopeId(3);
        let s_secret = ScopeId(4);
        builder
            .register_scope(
                RouteKey::parse("acme:tiny").unwrap(),
                s_tiny,
                ScopePlacement::Shared { k: 32 },
            )
            .unwrap();
        builder
            .register_scope(
                RouteKey::parse("acme:skew").unwrap(),
                s_skew,
                ScopePlacement::Shared { k: 32 },
            )
            .unwrap();
        builder
            .register_scope(
                RouteKey::parse("acme:secret-sib").unwrap(),
                s_secret,
                ScopePlacement::Shared { k: 32 },
            )
            .unwrap();
        let snapshot = builder.build().unwrap();

        let mut cfg = CardinalityConfig::default();
        // 1. Tiny budget: L=2, B=1, R=3600 across 4 tablets -> tablet 1 gets (1,1,3600),
        //    tablet 2 gets (1,0,0), tablets 3 & 4 get (0,0,0).
        cfg.scopes.insert(
            "acme:tiny".to_owned(),
            CardinalityLimits {
                max_active_series: Some(2),
                new_series_burst: Some(1),
                max_new_series_per_hour: Some(3_600),
            },
        );
        // 2. Skewed hot-shard budget: L=50, B=100, R=0 across 4 tablets -> tablet 1 gets L=13.
        cfg.scopes.insert(
            "acme:skew".to_owned(),
            CardinalityLimits {
                max_active_series: Some(50),
                new_series_burst: Some(100),
                max_new_series_per_hour: Some(0),
            },
        );
        let mut state = PrimaryCardinality::new(QuotaLimits::default(), cfg, None);
        let now = MonoMillis(1_000);
        let base_wall = state.current_wall_ms() + 10 * ACTIVE_WINDOW_MS;
        state.wall_ms = base_wall;
        let ts1 = base_wall - ACTIVE_WINDOW_MS + EXPIRY_BUCKET_MS;
        let exp1 = expiry_of(ts1);
        let ts2 = ts1 + EXPIRY_BUCKET_MS;

        // Tablet 2 has B=0, R=0 while cluster has B=1, R=3600 -> 429 reports waiting_for_cluster_budget.
        let c_t2 = vec![state
            .for_tablet(TabletId(2))
            .change(SeriesId(1), true, ts1)
            .unwrap()];
        let mut g_t2 = CardinalityGroup::default();
        let err = g_t2
            .reserve_with_labels(
                &mut state,
                &snapshot,
                s_tiny,
                ScopeGroupId::SHARED,
                TabletId(2),
                &c_t2,
                &[],
                now,
            )
            .unwrap_err();
        assert_eq!(err.status_code, 429);
        assert!(
            err.message.contains("waiting_for_cluster_budget"),
            "{}",
            err.message
        );
        assert!(err.message.contains("cluster_burst=1"), "{}", err.message);
        assert!(
            !err.message.contains("secret-sib"),
            "sibling leaked: {}",
            err.message
        );

        // 3. Recovery over-quota freeze of positive increments on acme:skew tablet 1 (shard_limit=13):
        //    pre-seed 20 recovered active series (> 13).
        for sid in 1..=20u64 {
            state.mark_active_with_schema_in_group(
                (TabletId(1), SeriesId(sid)),
                ScopeGroupId::SHARED,
                s_skew,
                exp1,
                None,
            );
        }
        // Positive increment (21st series) must be rejected with shard_limit=13 vs cluster_limit=50.
        let c_over = vec![state
            .for_tablet(TabletId(1))
            .change(SeriesId(21), true, ts1)
            .unwrap()];
        let mut g_over = CardinalityGroup::default();
        let err_over = g_over
            .reserve_with_labels(
                &mut state,
                &snapshot,
                s_skew,
                ScopeGroupId::SHARED,
                TabletId(1),
                &c_over,
                &[],
                now,
            )
            .unwrap_err();
        assert_eq!(err_over.status_code, 429);
        assert!(
            err_over
                .message
                .contains("shard_limit 13 (cluster_limit=50)"),
            "{}",
            err_over.message
        );

        // Renewing an ALREADY-ACTIVE series (SeriesId(1)) must STILL SUCCEED despite active=20 > 13!
        let c_renew = vec![state
            .for_tablet(TabletId(1))
            .change(SeriesId(1), false, ts2)
            .unwrap()];
        let mut g_renew = CardinalityGroup::default();
        g_renew
            .reserve_with_labels(
                &mut state,
                &snapshot,
                s_skew,
                ScopeGroupId::SHARED,
                TabletId(1),
                &c_renew,
                &[],
                now,
            )
            .expect("already-active renewal must succeed while shard is over-quota");
        g_renew.settle_with_labels(
            &mut state,
            &snapshot,
            s_skew,
            ScopeGroupId::SHARED,
            TabletId(1),
            c_renew,
            &[],
            now,
        );
        g_renew.release_reservations_at(&mut state, now);
        assert_eq!(
            state.active_entry((TabletId(1), SeriesId(1))),
            Some((s_skew, expiry_of(ts2)))
        );
    }

    #[test]
    fn w8_d3_pure_historical_backfill_and_handoff_must_invalidate_429_cache() {
        let mut state = PrimaryCardinality::new(
            QuotaLimits {
                max_active_series: 100,
                max_new_series_per_hour: 0,
                new_series_burst: 10,
                ..QuotaLimits::default()
            },
            CardinalityConfig::default(),
            None,
        );
        let scope = ScopeId(2);
        let now = MonoMillis(1_000);
        let wall_ms = state.current_wall_ms();
        state.wall_ms = wall_ms;
        let slot_range = SlotRange::new(0, 4095).unwrap();
        let tablet = TabletRouteEntry {
            scope_group: ScopeGroupId::SHARED,
            tablet_id: TabletId(1),
            slot_range,
            epoch: Epoch(1),
            primary: ReplicaRouteState::healthy_primary(
                NodeId(1),
                ScopeGroupId::SHARED,
                TabletId(1),
                slot_range,
                Epoch(1),
                TabletSeq::ZERO,
            ),
            secondary: None,
            retained_donors: Vec::new(),
        };
        let mut builder = RoutingTableBuilder::new(1);
        builder
            .add_scope_group(ScopeGroupTopology::new(ScopeGroupId::SHARED, vec![tablet]).unwrap());
        builder
            .register_scope(
                RouteKey::parse("acme:hist").unwrap(),
                scope,
                ScopePlacement::Shared { k: 1 },
            )
            .unwrap();
        let snapshot = builder.build().unwrap();

        // 1. Warm the dedicated 429 cache at `wall_ms` with confirmed_15m_total = 0.
        let cache = Mutex::new(governance::Local429AttrCache::default());
        let prep1 = state.capture_local_429_snapshot(scope, wall_ms, &cache);
        let (cap1, _) = prep1.expect_err("cold cache miss");
        cache.lock().insert(
            cap1.cache_key,
            governance::LocalScope15mAttribution {
                confirmed_15m_total: 0,
                ..Default::default()
            },
        );
        assert!(state
            .capture_local_429_snapshot(scope, wall_ms, &cache)
            .is_ok());

        // 1b. Unrelated scope write must NOT invalidate `scope`'s cache entry!
        let other_scope = ScopeId(3);
        state.mark_active_with_schema_in_group(
            (TabletId(1), SeriesId(999)),
            ScopeGroupId::SHARED,
            other_scope,
            expiry_of(wall_ms),
            None,
        );
        assert!(
            state
                .capture_local_429_snapshot(scope, wall_ms, &cache)
                .is_ok(),
            "unrelated scope write must not evict scope's per-scope attr version"
        );

        // 2. Settle a pure historical backfill series (`new=true`, `active_until=None`).
        //    Its timestamp is older than `wall_ms - active_window`, so it creates a new ID in
        //    MinuteDeltaLog without entering `active_by_scope`!
        let old_ts = wall_ms - 9_000_000;
        let ch = state
            .for_tablet(TabletId(1))
            .change(SeriesId(77), true, old_ts)
            .expect("historical new series emits change");
        assert!(ch.new && ch.active_until.is_none());
        let changes = vec![ch];
        let mut g = CardinalityGroup::default();
        g.reserve_with_labels(
            &mut state,
            &snapshot,
            scope,
            ScopeGroupId::SHARED,
            TabletId(1),
            &changes,
            &[],
            now,
        )
        .expect("reserve historical new");
        g.settle_with_labels(
            &mut state,
            &snapshot,
            scope,
            ScopeGroupId::SHARED,
            TabletId(1),
            changes,
            &[],
            now,
        );
        g.release_reservations_at(&mut state, now);

        // 3. Cache MUST now MISS (not return stale confirmed_15m_total=0) and contain SeriesId(77)!
        let prep2 = state.capture_local_429_snapshot(scope, wall_ms, &cache);
        let (cap2, _) = prep2.expect_err("pure historical backfill must invalidate 429 cache");
        assert_ne!(cap2.cache_key, cap1.cache_key);
        assert!(
            !cap2.blocks.created_blocks.is_empty(),
            "captured created_blocks must include pure historical new ID"
        );

        // 4. Warm cache with cap2, then forget TabletId(1) even when scope only has historical
        //    backfill on that tablet -> MUST clear minute_log and invalidate via global_attr_epoch!
        cache.lock().insert(
            cap2.cache_key,
            governance::LocalScope15mAttribution {
                confirmed_15m_total: 1,
                ..Default::default()
            },
        );
        let mut forgot = FastHashSet::default();
        forgot.insert(TabletId(1));
        state.forget_tablets(&forgot);
        assert!(
            !state.verify_capture_tablet_generations(&cap2.tablet_generations),
            "forgotten tablet must fail generation verification"
        );
        let prep3 = state.capture_local_429_snapshot(scope, wall_ms, &cache);
        let (cap3, _) = prep3.expect_err("forget_tablets must invalidate 429 cache");
        assert!(
            cap3.blocks.created_blocks.is_empty(),
            "forget_tablets must clear pure-backfill minute_log entries"
        );
    }
}
