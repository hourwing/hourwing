// SPDX-License-Identifier: Apache-2.0

use super::*;
use hashbrown::hash_map::Entry as FastEntry;
use hashbrown::{HashMap as FastHashMap, HashSet as FastHashSet};
use hourwing_router::CardinalityCost;
use hourwing_tablet_contract::MonoMillis;
use std::time::{SystemTime, UNIX_EPOCH};

const ACTIVE_WINDOW_MS: i64 = 2 * 60 * 60 * 1000;
const EXPIRY_BUCKET_MS: i64 = 60 * 1000;
pub(in crate::runtime) const MAX_INMEM_RECOVERY_DIR_SERIES: usize = 200_000;
type Identity = (TabletId, SeriesId);

mod blocks;
pub(crate) mod governance;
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
    identities: ActiveBlocks,
    expiry: BTreeMap<i64, DueBlocks>,
    expiry_buffers: usize,
    scopes: FastHashMap<ScopeId, u64>,
    schemas: FastHashMap<(ScopeId, u32), u64>,
    pending_schema_backfill: PendingSchemaBlocks,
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
    tablets: FastHashMap<TabletId, ActiveTablet>,
    next_expiry: i64,
    total: u64,
    active_by_scope: FastHashMap<ScopeId, u64>,
    /// In-flight reservations across concurrent disjoint-tablet primary write groups so
    /// per-scope and per-tenant quotas remain strictly enforced while WAL flushes run in parallel.
    in_flight_by_scope: FastHashMap<ScopeId, Projected>,
    governance: governance::GovernanceState,
    wall_ms: i64,
    started_at_ms: i64,
    generation: u64,
    backfill_cursor_tablet: Option<TabletId>,
    /// Lock-free ephemeral cache for v2 RPC 34 paginated snapshots and cross-primary baseline lookups.
    pub(in crate::runtime) snapshot_cache: Mutex<governance::GovernanceSnapshotCache>,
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
            tablets: FastHashMap::new(),
            next_expiry: i64::MAX,
            total: 0,
            active_by_scope: FastHashMap::new(),
            in_flight_by_scope: FastHashMap::new(),
            governance: governance::GovernanceState::new(governance_enabled),
            wall_ms: 0,
            started_at_ms: now_ms,
            generation: 0,
            backfill_cursor_tablet: None,
            snapshot_cache: Mutex::new(governance::GovernanceSnapshotCache::default()),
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

    pub(super) fn recover_selected_with_threshold<F: hourwing_faultfs::Fs, C: hourwing_tablet_contract::Clock>(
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
                .and_then(|shard| shard.identities.get(&item.series_id).copied());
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
            if let Some(tablet) = self.tablets.remove(id) {
                changed = true;
                self.total -= tablet.identities.len() as u64;
                for (scope, count) in tablet.scopes {
                    subtract(&mut self.active_by_scope, scope, count);
                }
                if self.governance.enabled {
                    for ((scope, schema_id), count) in tablet.schemas {
                        self.governance.registry.sub_active(scope, schema_id, count);
                    }
                    self.governance.minute_log.forget_tablet(*id);
                }
            }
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
        if self.next_expiry > self.wall_ms {
            return;
        }
        let mut evicted = false;
        self.next_expiry = i64::MAX;
        self.tablets.retain(|&tablet_id, tablet| {
            while let Some((&expiry, _)) = tablet.expiry.first_key_value() {
                if expiry > self.wall_ms {
                    self.next_expiry = self.next_expiry.min(expiry);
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
                            subtract(&mut self.active_by_scope, scope, count);
                            if self.governance.enabled {
                                subtract_schema(&mut tablet.schemas, (scope, schema_id), count);
                                self.governance.registry.sub_active(scope, schema_id, count);
                                self.governance.minute_log.record_delta(
                                    tablet_id,
                                    scope,
                                    expire_bucket,
                                    key,
                                    mask,
                                );
                            }
                            self.total -= count;
                        });
                }
            }
            tablet.identities.shrink();
            tablet.identities.len() > 0
        });
        if evicted {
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
        let shard = self.tablets.entry(tablet).or_insert_with(|| ActiveTablet {
            continuous_since_ms: Some(started_at_ms.min(wall_ms)),
            ..ActiveTablet::default()
        });
        let (key, update) = shard.identities.mark(id, scope, expiry, schema_id);
        match update {
            Update::Unchanged => return,
            Update::Added { schema_id: stored_sid } => {
                *shard.scopes.entry(scope).or_default() += 1;
                *self.active_by_scope.entry(scope).or_default() += 1;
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
                    } else if stored_sid != 0 {
                        shard.pending_schema_backfill.remove(id);
                    }
                }
                self.total += 1;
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
    #[inline]
    pub(in crate::runtime) fn governance_enabled(&self) -> bool {
        self.governance_enabled
    }

    /// Returns `true` when `id` is not currently active or has unknown (`0`) schema.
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

    pub(in crate::runtime) fn change(
        &self,
        id: SeriesId,
        new: bool,
        ts: i64,
    ) -> Option<SeriesChange> {
        let expiry = expiry_of(ts);
        let active_until = (expiry > self.wall_ms
            && self
                .active
                .and_then(|shard| shard.identities.get(&id))
                .is_none_or(|stamp| expiry > stamp.expiry))
        .then_some(expiry);
        (new || active_until.is_some()).then_some(SeriesChange {
            id: (self.tablet, id),
            new,
            active_until,
            label_span: None,
        })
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

/// Preview the whole node WAL group against a single view of the local buckets.
/// Settlement charges only fresh, locally durable receipts. The primary still owes
/// replication for a durable tail, so an RPC failure never refunds that tail's charge.
#[derive(Default)]
pub(in crate::runtime) struct CardinalityGroup {
    new: FastHashSet<Identity>,
    active: FastHashSet<Identity>,
    by_scope: FastHashMap<ScopeId, Projected>,
}

impl CardinalityGroup {
    #[inline]
    pub(in crate::runtime) fn is_empty(&self) -> bool {
        self.by_scope.is_empty() && self.new.is_empty() && self.active.is_empty()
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
        self.reserve_with_labels(state, snapshot, scope, changes, &[], now)
    }

    pub(in crate::runtime) fn reserve_with_labels(
        &mut self,
        state: &mut PrimaryCardinality,
        snapshot: &RoutingTableSnapshot,
        scope: ScopeId,
        changes: &[SeriesChange],
        label_arena: &[u8],
        now: MonoMillis,
    ) -> Result<(), ClusterHttpError> {
        let mut delta = Projected::default();
        for change in changes {
            delta.new += u64::from(change.new && !self.new.contains(&change.id));
            delta.active += u64::from(
                change.active_until.is_some()
                    && state.active_entry(change.id).is_none()
                    && !self.active.contains(&change.id),
            );
        }
        if delta.new == 0 && delta.active == 0 {
            return Ok(());
        }
        let route = snapshot.resolve_route_key(scope);
        if route.is_none() && !scope.is_reserved() {
            return Err(ClusterHttpError::unavailable(
                "primary quota route unavailable",
            ));
        }
        let ns = route
            .filter(|key| !key.is_reserved_system_namespace())
            .map(RouteKey::namespace);
        if let Some(tenant_ns) = ns {
            state.governance.registry.register_scope_tenant(scope, tenant_ns);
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
        state
            .enforcer
            .init_cardinality(scope, scope_limits, tenant_limits, state.empty_at);

        let cost_for = |scopes: &[ScopeId]| {
            let mut active = delta.active;
            let mut new_series = delta.new;
            for scope in scopes {
                // `state.in_flight_by_scope` already includes `self.by_scope` as well as any
                // concurrent primary write workers currently flushing WAL outside the lock.
                let pending = state
                    .in_flight_by_scope
                    .get(scope)
                    .copied()
                    .unwrap_or_default();
                active += pending.active + state.active_by_scope.get(scope).copied().unwrap_or(0);
                new_series += pending.new;
            }
            CardinalityCost {
                projected_active: (delta.active != 0).then_some(active),
                new_series,
            }
        };
        state
            .enforcer
            .check_cardinality(
                scope,
                cost_for(&[scope]),
                ns.map(|ns| (ns, cost_for(snapshot.scopes_in_namespace(ns)))),
                now,
            )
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
                    let batch_labels: Vec<&[u8]> = changes
                        .iter()
                        .filter_map(|c| {
                            let (start, len) = c.label_span?;
                            label_arena.get(start as usize..start as usize + len as usize)
                        })
                        .collect();
                    let rate_estimate = if *dimension == QuotaDimension::NewSeriesRate {
                        let pending_new: u64 = match tenant_namespace.as_deref() {
                            Some(ns) => snapshot
                                .scopes_in_namespace(ns)
                                .iter()
                                .map(|s| state.in_flight_by_scope.get(s).map_or(0, |p| p.new))
                                .sum(),
                            None => state
                                .in_flight_by_scope
                                .get(&scope)
                                .map_or(0, |p| p.new),
                        };
                        state
                            .enforcer
                            .cardinality_rate_preview(scope, tenant_namespace.as_deref(), now)
                            .map(|preview| preview.estimate(delta.new, pending_new))
                    } else {
                        None
                    };
                    let wall_ms = state.current_wall_ms();
                    let explained = state.governance.explain_quota_exceeded(
                        scope,
                        scope_key.unwrap_or("default"),
                        tenant_namespace.as_deref(),
                        *dimension,
                        *limit,
                        *observed,
                        tripped_limits,
                        rate_estimate,
                        &batch_labels,
                        wall_ms,
                    );
                    ClusterHttpError::new(429, "quota_exceeded", explained, true)
                } else {
                    ClusterHttpError::from_client_error(error.to_client_response(
                        ViewerPrivilege::Tenant {
                            authorized_scopes: &[scope],
                        },
                    ))
                }
            })?;
        let total = self.by_scope.entry(scope).or_default();
        total.new += delta.new;
        total.active += delta.active;
        let in_flight = state.in_flight_by_scope.entry(scope).or_default();
        in_flight.new += delta.new;
        in_flight.active += delta.active;
        for change in changes {
            if change.new {
                self.new.insert(change.id);
            }
            if change.active_until.is_some() && state.active_entry(change.id).is_none() {
                self.active.insert(change.id);
            }
        }
        Ok(())
    }

    pub(in crate::runtime) fn release_reservations(&mut self, state: &mut PrimaryCardinality) {
        for (scope, reserved) in self.by_scope.drain() {
            if let FastEntry::Occupied(mut entry) = state.in_flight_by_scope.entry(scope) {
                let cur = entry.get_mut();
                cur.new = cur.new.saturating_sub(reserved.new);
                cur.active = cur.active.saturating_sub(reserved.active);
                if cur.new == 0 && cur.active == 0 {
                    entry.remove();
                }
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
        self.settle_with_labels(state, snapshot, scope, changes, &[], now);
    }

    pub(in crate::runtime) fn settle_with_labels(
        &mut self,
        state: &mut PrimaryCardinality,
        snapshot: &RoutingTableSnapshot,
        scope: ScopeId,
        changes: Vec<SeriesChange>,
        label_arena: &[u8],
        now: MonoMillis,
    ) {
        let mut new = 0;
        let gov_enabled = state.governance.enabled;
        let wall_ms = if gov_enabled {
            let w = state.current_wall_ms();
            state.wall_ms = w;
            w
        } else {
            state.wall_ms
        };
        if let Some(tenant_ns) = snapshot
            .resolve_route_key(scope)
            .filter(|key| !key.is_reserved_system_namespace())
            .map(RouteKey::namespace)
        {
            state
                .governance
                .registry
                .register_scope_tenant(scope, tenant_ns);
        }
        let cur_bucket = wall_ms.div_euclid(EXPIRY_BUCKET_MS);
        if gov_enabled {
            state.governance.minute_log.prune(cur_bucket);
        }
        for change in changes {
            let is_fresh_new = change.new && self.new.remove(&change.id);
            new += u64::from(is_fresh_new);
            let packed = change.label_span.and_then(|(start, len)| {
                label_arena.get(start as usize..start as usize + len as usize)
            });
            let schema_id = if gov_enabled && change.active_until.is_some() {
                packed.map(|bytes| state.governance.registry.intern_from_packed(scope, bytes))
            } else {
                None
            };
            if is_fresh_new && gov_enabled {
                let (blk, bit) = blocks::split(change.id.1);
                state.governance.minute_log.record_created(
                    change.id.0,
                    scope,
                    cur_bucket,
                    blk,
                    bit,
                );
                if let Some(bytes) = packed {
                    state.governance.churn.record_new_series_packed(
                        &mut state.governance.registry,
                        wall_ms,
                        scope,
                        bytes,
                    );
                }
            }
            if let Some(expiry) = change.active_until {
                state.mark_active_with_schema(change.id, scope, expiry, schema_id);
            }
        }
        if new != 0 {
            let tenant = snapshot
                .resolve_route_key(scope)
                .filter(|key| !key.is_reserved_system_namespace())
                .map(RouteKey::namespace);
            state.enforcer.record_new_series(scope, tenant, new, now);
        }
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
            let err = g2.reserve(&mut state, &snapshot, scope, &c2, now).unwrap_err();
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
            let err = g2.reserve(&mut state, &snapshot, scope, &c2, t1).unwrap_err();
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
            let err = g2.reserve(&mut state, &snapshot, scope, &c2, now).unwrap_err();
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
        card.wall_ms = 10_000_000;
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
        let mut tiny_log =
            governance::MinuteDeltaLog::with_budget(governance::GovernancePageBudget::with_limits(2, 1));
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
        let c_renew = vec![state.for_tablet(TabletId(1)).change(id_a, false, ts2).unwrap()];
        let mut g1 = CardinalityGroup::default();
        g1.reserve(&mut state, &snapshot, scope, &c_renew, now).unwrap();

        // While G1 flushes WAL off-lock, wall clock reaches exp1 and maintenance runs expire().
        state.wall_ms = exp1;
        state.expire();

        // Concurrent G2 tries to claim the L=1 slot for brand-new B while G1's renewal is in-flight.
        let c_b = vec![state.for_tablet(TabletId(1)).change(id_b, true, ts2).unwrap()];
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
}
