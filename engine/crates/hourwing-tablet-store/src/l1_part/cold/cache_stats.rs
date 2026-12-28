// SPDX-License-Identifier: Apache-2.0

/// Bounded, label-free snapshot of local cold-block cache activity for one
/// [`super::ColdTier`] instance opted in via
/// [`super::ColdTier::start_with_cache_stats`].
///
/// Both [`super::ColdTier::open`] and [`super::ColdTier::open_no_admit`] count
/// hits and fetches. Archive readbacks and receipt recovery are excluded,
/// except for any evictions needed to reserve shared body bytes.
///
/// Snapshot boundary: all fields in one returned snapshot are read together
/// under the cache mutex and are mutually consistent with respect to completed
/// lookups, inserts, evictions, and completed object fetches. Because the cache
/// mutex is never held across object I/O, an in-flight GET is not reflected in
/// `object_gets`, `fetched_bytes`, or failure counters until `PartObjects::get`
/// and verification finish.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ColdCacheStats {
    /// Configured local cache capacity budget in bytes.
    pub budget_bytes: usize,
    /// Resident bytes currently held in the local cache (matches [`super::ColdTier::cached_bytes`]).
    pub resident_bytes: usize,
    /// Number of archived parts currently resident in the local cache.
    pub resident_parts: usize,
    /// Readers currently waiting for the shared fill slot after missing the fast cache lookup.
    pub waiting_for_fill: usize,
    /// Fast-path cache hits satisfied without waiting on the fill slot or calling GET.
    pub hot_hits: u64,
    /// Concurrent same-key hits that missed the fast lookup, waited on the fill slot,
    /// and reused an entry filled while waiting without issuing a GET or counting a miss.
    pub shared_fill_hits: u64,
    /// Total `PartObjects::get` calls issued on cold read misses.
    pub object_gets: u64,
    /// Total verified object bytes read back by successful cold read GETs.
    pub fetched_bytes: u64,
    /// `PartObjects::get` calls that failed with a non-`InvalidData` I/O error
    /// (`ContractError::StorageIo`).
    pub get_failures: u64,
    /// `PartObjects::get` calls rejected as corrupt or invalid (`io::ErrorKind::InvalidData`
    /// from `PartObjects::get` or `ArchivedPart::verify`, mapped to `ContractError::CorruptFormat`).
    pub verify_failures: u64,
    /// Successful fetches skipped because the part exceeded `budget_bytes`.
    /// Explicit `open_no_admit` reads never count as budget bypasses.
    pub budget_bypasses: u64,
    /// Verified object bytes from those budget bypasses.
    pub bypassed_bytes: u64,
    /// Number of cached parts evicted for cache capacity or body memory pressure.
    pub evictions: u64,
    /// Resident bytes evicted from the cache.
    pub evicted_bytes: u64,
}

impl ColdCacheStats {
    /// Total cache-served reads (`hot_hits + shared_fill_hits`), none of which issued a GET.
    pub const fn total_hits(&self) -> u64 {
        self.hot_hits.saturating_add(self.shared_fill_hits)
    }

    /// Total failed object GET attempts (`get_failures + verify_failures`).
    pub const fn total_failures(&self) -> u64 {
        self.get_failures.saturating_add(self.verify_failures)
    }

    /// Successful verified object GETs (`object_gets - get_failures - verify_failures`).
    pub const fn successful_gets(&self) -> u64 {
        self.object_gets.saturating_sub(self.total_failures())
    }
}

#[derive(Debug, Default)]
pub(super) struct CacheStatsTracker {
    waiting_for_fill: usize,
    hot_hits: u64,
    shared_fill_hits: u64,
    object_gets: u64,
    fetched_bytes: u64,
    get_failures: u64,
    verify_failures: u64,
    budget_bypasses: u64,
    bypassed_bytes: u64,
    evictions: u64,
    evicted_bytes: u64,
}

impl CacheStatsTracker {
    pub(super) fn begin_fill_wait(&mut self) {
        self.waiting_for_fill = self.waiting_for_fill.saturating_add(1);
    }

    pub(super) fn end_fill_wait(&mut self) {
        self.waiting_for_fill = self.waiting_for_fill.saturating_sub(1);
    }

    pub(super) fn record_hot_hit(&mut self) {
        self.hot_hits = self.hot_hits.saturating_add(1);
    }

    pub(super) fn record_shared_fill_hit(&mut self) {
        self.shared_fill_hits = self.shared_fill_hits.saturating_add(1);
    }

    pub(super) fn record_fetch_success(&mut self, fetched_bytes: u64) {
        self.object_gets = self.object_gets.saturating_add(1);
        self.fetched_bytes = self.fetched_bytes.saturating_add(fetched_bytes);
    }

    pub(super) fn record_get_failure(&mut self) {
        self.object_gets = self.object_gets.saturating_add(1);
        self.get_failures = self.get_failures.saturating_add(1);
    }

    pub(super) fn record_verify_failure(&mut self) {
        self.object_gets = self.object_gets.saturating_add(1);
        self.verify_failures = self.verify_failures.saturating_add(1);
    }

    pub(super) fn record_budget_bypass(&mut self, bypassed_bytes: u64) {
        self.budget_bypasses = self.budget_bypasses.saturating_add(1);
        self.bypassed_bytes = self.bypassed_bytes.saturating_add(bypassed_bytes);
    }

    pub(super) fn record_eviction(&mut self, evicted_bytes: u64) {
        self.evictions = self.evictions.saturating_add(1);
        self.evicted_bytes = self.evicted_bytes.saturating_add(evicted_bytes);
    }

    pub(super) fn snapshot(
        &self,
        budget_bytes: usize,
        resident_bytes: usize,
        resident_parts: usize,
    ) -> ColdCacheStats {
        ColdCacheStats {
            budget_bytes,
            resident_bytes,
            resident_parts,
            waiting_for_fill: self.waiting_for_fill,
            hot_hits: self.hot_hits,
            shared_fill_hits: self.shared_fill_hits,
            object_gets: self.object_gets,
            fetched_bytes: self.fetched_bytes,
            get_failures: self.get_failures,
            verify_failures: self.verify_failures,
            budget_bypasses: self.budget_bypasses,
            bypassed_bytes: self.bypassed_bytes,
            evictions: self.evictions,
            evicted_bytes: self.evicted_bytes,
        }
    }
}
