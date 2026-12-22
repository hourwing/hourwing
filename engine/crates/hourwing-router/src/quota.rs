// SPDX-License-Identifier: Apache-2.0
//! Per-`ScopeId` and `<tenant>:*` aggregate quota admission (`QuotaEnforcer`), hard per-query
//! memory accounting (`QueryMemoryTracker`), and Deficit Round Robin fair scheduling (`ScopeFairQueue`).

use crate::error::{QuotaDimension, Result, RouterError};
use hashbrown::HashMap;
use hourwing_tablet_contract::{MonoMillis, ScopeId};
use std::collections::{BTreeMap, VecDeque};

const ONE_SECOND_MS: u64 = 1_000;
const ONE_HOUR_MS: u64 = 3_600_000;

/// Exact integer-scaled token bucket driven by injected [`MonoMillis`] (zero float drift, zero `Instant::now`).
///
/// Supports pre-deducted frozen (`held`) reservations that continue to occupy bucket capacity (`cap - held`)
/// until settled (converted to spent) or explicitly released/refunded on failure.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct HeldTokenBucket {
    rate_per_window: u64,
    window_ms: u64,
    burst_capacity: u64,
    /// Available sub-units where `1 token == window_ms` sub-units.
    available_units: u128,
    /// In-flight frozen sub-units occupying bucket capacity until settled or explicitly refunded.
    held_units: u128,
    last_refill: Option<MonoMillis>,
}

impl HeldTokenBucket {
    pub fn new(rate_per_window: u64, window_ms: u64, burst_capacity: u64) -> Self {
        let effective_burst = burst_capacity.max(rate_per_window.min(1));
        let w = window_ms.max(1);
        let cap_units = u128::from(effective_burst).saturating_mul(u128::from(w));
        Self {
            rate_per_window,
            window_ms: w,
            burst_capacity,
            available_units: if burst_capacity == 0 && rate_per_window == 0 {
                0
            } else {
                cap_units
            },
            held_units: 0,
            last_refill: None,
        }
    }

    /// Creates an empty bucket that begins refilling at `boot` (used on restart/takeover so
    /// restarting never grants a free burst).
    pub fn new_empty_at(
        rate_per_window: u64,
        window_ms: u64,
        burst_capacity: u64,
        boot: MonoMillis,
    ) -> Self {
        let mut bucket = Self::new(rate_per_window, window_ms, burst_capacity);
        bucket.available_units = 0;
        bucket.last_refill = Some(boot);
        bucket
    }

    #[inline]
    pub const fn rate_per_window(&self) -> u64 {
        self.rate_per_window
    }

    #[inline]
    pub const fn window_ms(&self) -> u64 {
        self.window_ms
    }

    #[inline]
    pub const fn burst_capacity(&self) -> u64 {
        self.burst_capacity
    }

    #[inline]
    pub fn held_tokens(&self) -> u64 {
        let w = u128::from(self.window_ms.max(1));
        u64::try_from(self.held_units / w).unwrap_or(u64::MAX)
    }

    #[inline]
    pub fn preview_refilled_units(&self, now: MonoMillis) -> u128 {
        let cap_units = u128::from(self.burst_capacity).saturating_mul(u128::from(self.window_ms));
        let free_cap = cap_units.saturating_sub(self.held_units);
        let Some(prev) = self.last_refill else {
            return free_cap;
        };
        let elapsed_ms = u128::from(now.saturating_sub(prev));
        let added = elapsed_ms.saturating_mul(u128::from(self.rate_per_window));
        self.available_units.saturating_add(added).min(free_cap)
    }

    #[inline]
    pub fn preview(&self, now: MonoMillis) -> CardinalityRatePreview {
        CardinalityRatePreview {
            refilled_units: self.preview_refilled_units(now),
            window_ms: self.window_ms,
            burst: self.burst_capacity,
            refill_per_hour: self.rate_per_window,
        }
    }

    #[inline]
    pub fn can_consume(&self, tokens: u64, now: MonoMillis) -> bool {
        if tokens == 0 {
            return true;
        }
        let needed = u128::from(tokens).saturating_mul(u128::from(self.window_ms));
        self.preview_refilled_units(now) >= needed
    }

    /// Pre-deducts `tokens` into the frozen `held` pool at monotonic timestamp `now`.
    /// Returns `false` without mutating state if free tokens are insufficient.
    pub fn reserve_held(&mut self, tokens: u64, now: MonoMillis) -> bool {
        if tokens == 0 {
            return true;
        }
        let refilled = self.preview_refilled_units(now);
        let needed = u128::from(tokens).saturating_mul(u128::from(self.window_ms));
        if refilled < needed {
            return false;
        }
        self.available_units = refilled.saturating_sub(needed);
        self.held_units = self.held_units.saturating_add(needed);
        if self.last_refill.is_none_or(|prev| now > prev) {
            self.last_refill = Some(now);
        }
        true
    }

    /// Settles previously reserved held tokens: first refills up to `now` under the OLD `held_units`
    /// ceiling (`cap - held`), then releases `spent + refund` from `held_units`, returning ONLY
    /// `refund` to `available_units` clamped to the new `cap - held`.
    pub fn settle_held(&mut self, spent: u64, refund: u64, now: MonoMillis) {
        if spent == 0 && refund == 0 {
            return;
        }
        let refilled = self.preview_refilled_units(now);
        let w = u128::from(self.window_ms);
        let spent_u = u128::from(spent).saturating_mul(w);
        let refund_u = u128::from(refund).saturating_mul(w);
        let release_u = spent_u.saturating_add(refund_u).min(self.held_units);
        let actual_spent = spent_u.min(release_u);
        let actual_refund = release_u.saturating_sub(actual_spent);
        self.held_units = self.held_units.saturating_sub(release_u);
        let cap_units = u128::from(self.burst_capacity).saturating_mul(w);
        let free_cap = cap_units.saturating_sub(self.held_units);
        self.available_units = refilled.saturating_add(actual_refund).min(free_cap);
        if self.last_refill.is_none_or(|prev| now > prev) {
            self.last_refill = Some(now);
        }
    }

    pub fn commit_consume(&mut self, tokens: u64, now: MonoMillis) {
        let refilled = self.preview_refilled_units(now);
        let needed = u128::from(tokens).saturating_mul(u128::from(self.window_ms));
        self.available_units = refilled.saturating_sub(needed);
        if self.last_refill.is_none_or(|prev| now > prev) {
            self.last_refill = Some(now);
        }
    }

    /// Updates `(rate_per_window, burst_capacity)` at `now`, clamping free tokens to the new `cap - held`
    /// (excess free tokens are dropped on shrink; existing held reservations remain frozen until settled).
    pub fn reconfigure(&mut self, rate_per_window: u64, burst_capacity: u64, now: MonoMillis) {
        let refilled = self.preview_refilled_units(now);
        self.rate_per_window = rate_per_window;
        self.burst_capacity = burst_capacity;
        let new_cap = u128::from(burst_capacity).saturating_mul(u128::from(self.window_ms));
        let free_cap = new_cap.saturating_sub(self.held_units);
        self.available_units = refilled.min(free_cap);
        if self.last_refill.is_none_or(|prev| now > prev) {
            self.last_refill = Some(now);
        }
    }
}

type ScaledTokenBucket = HeldTokenBucket;

/// Multi-dimensional resource limits applicable to an individual `ScopeId` or a `<tenant>:*` namespace aggregate (Spec §4).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct QuotaLimits {
    /// Maximum active in-memory/window series count.
    pub max_active_series: u64,
    /// Maximum newly created series per hour.
    pub max_new_series_per_hour: u64,
    /// Burst allowance for newly created series.
    pub new_series_burst: u64,
    /// Maximum ingested samples (float + native histogram) per second.
    pub max_write_samples_per_sec: u64,
    /// Burst allowance for write samples.
    pub write_samples_burst: u64,
    /// Maximum ingested canonical/wire bytes per second.
    pub max_write_bytes_per_sec: u64,
    /// Burst allowance for write bytes.
    pub write_bytes_burst: u64,
    /// Maximum concurrent in-flight queries.
    pub max_concurrent_queries: u32,
    /// Maximum series touched within `[start - lookback, end]` by a single query (§5.4).
    pub max_query_scanned_series: u64,
    /// Hard memory byte ceiling for a single query (governs M4 `RawSeriesStreamFallback` and router merge).
    pub max_query_memory_bytes: usize,
}

impl Default for QuotaLimits {
    fn default() -> Self {
        Self {
            max_active_series: 200_000,
            max_new_series_per_hour: 50_000,
            new_series_burst: 10_000,
            max_write_samples_per_sec: 100_000,
            write_samples_burst: 200_000,
            max_write_bytes_per_sec: 32 * 1024 * 1024,
            write_bytes_burst: 64 * 1024 * 1024,
            max_concurrent_queries: 16,
            max_query_scanned_series: 100_000,
            max_query_memory_bytes: 64 * 1024 * 1024,
        }
    }
}

#[derive(Clone, Debug)]
struct QuotaRuntimeCounters {
    limits: QuotaLimits,
    active_series: u64,
    in_flight_queries: u32,
    new_series_bucket: ScaledTokenBucket,
    write_samples_bucket: ScaledTokenBucket,
    write_bytes_bucket: ScaledTokenBucket,
}

impl QuotaRuntimeCounters {
    fn new(limits: QuotaLimits) -> Self {
        Self {
            limits,
            active_series: 0,
            in_flight_queries: 0,
            new_series_bucket: ScaledTokenBucket::new(
                limits.max_new_series_per_hour,
                ONE_HOUR_MS,
                limits.new_series_burst,
            ),
            write_samples_bucket: ScaledTokenBucket::new(
                limits.max_write_samples_per_sec,
                ONE_SECOND_MS,
                limits.write_samples_burst,
            ),
            write_bytes_bucket: ScaledTokenBucket::new(
                limits.max_write_bytes_per_sec,
                ONE_SECOND_MS,
                limits.write_bytes_burst,
            ),
        }
    }

    fn update_limits(&mut self, limits: QuotaLimits, now: MonoMillis) {
        self.limits = limits;
        self.new_series_bucket.reconfigure(
            limits.max_new_series_per_hour,
            limits.new_series_burst,
            now,
        );
        self.write_samples_bucket.reconfigure(
            limits.max_write_samples_per_sec,
            limits.write_samples_burst,
            now,
        );
        self.write_bytes_bucket.reconfigure(
            limits.max_write_bytes_per_sec,
            limits.write_bytes_burst,
            now,
        );
    }

    fn check_cardinality(
        &self,
        scope_id: ScopeId,
        tenant_namespace: Option<&str>,
        cost: CardinalityCost,
        now: MonoMillis,
    ) -> Result<()> {
        if let Some(projected) = cost.projected_active {
            if projected > self.limits.max_active_series {
                return Err(RouterError::QuotaExceeded {
                    scope_id,
                    tenant_namespace: tenant_namespace.map(str::to_owned),
                    dimension: QuotaDimension::ActiveSeries,
                    limit: self.limits.max_active_series,
                    observed: projected,
                });
            }
        }
        if !self.new_series_bucket.can_consume(cost.new_series, now) {
            return Err(RouterError::QuotaExceeded {
                scope_id,
                tenant_namespace: tenant_namespace.map(str::to_owned),
                dimension: QuotaDimension::NewSeriesRate,
                limit: self.limits.new_series_burst,
                observed: cost.new_series,
            });
        }
        Ok(())
    }

    fn check_write(
        &self,
        scope_id: ScopeId,
        tenant_ns: Option<&str>,
        req: WriteQuotaCost,
        now: MonoMillis,
    ) -> Result<()> {
        self.check_cardinality(
            scope_id,
            tenant_ns,
            CardinalityCost {
                projected_active: Some(self.active_series.saturating_add(req.new_series)),
                new_series: req.new_series,
            },
            now,
        )?;
        if !self.write_samples_bucket.can_consume(req.samples, now) {
            return Err(RouterError::QuotaExceeded {
                scope_id,
                tenant_namespace: tenant_ns.map(str::to_owned),
                dimension: QuotaDimension::WriteSamplesRate,
                limit: self.limits.write_samples_burst,
                observed: req.samples,
            });
        }
        if !self.write_bytes_bucket.can_consume(req.bytes, now) {
            return Err(RouterError::QuotaExceeded {
                scope_id,
                tenant_namespace: tenant_ns.map(str::to_owned),
                dimension: QuotaDimension::WriteBytesRate,
                limit: self.limits.write_bytes_burst,
                observed: req.bytes,
            });
        }
        Ok(())
    }

    fn commit_write(&mut self, req: WriteQuotaCost, now: MonoMillis) {
        self.active_series = self.active_series.saturating_add(req.new_series);
        self.new_series_bucket.commit_consume(req.new_series, now);
        self.write_samples_bucket.commit_consume(req.samples, now);
        self.write_bytes_bucket.commit_consume(req.bytes, now);
    }

    fn check_query(
        &self,
        scope_id: ScopeId,
        tenant_ns: Option<&str>,
        estimated_series: u64,
        requested_memory_bytes: usize,
    ) -> Result<()> {
        let next_in_flight = self.in_flight_queries.saturating_add(1);
        if next_in_flight > self.limits.max_concurrent_queries {
            return Err(RouterError::QuotaExceeded {
                scope_id,
                tenant_namespace: tenant_ns.map(str::to_owned),
                dimension: QuotaDimension::ConcurrentQueries,
                limit: u64::from(self.limits.max_concurrent_queries),
                observed: u64::from(next_in_flight),
            });
        }
        if estimated_series > self.limits.max_query_scanned_series {
            return Err(RouterError::QuotaExceeded {
                scope_id,
                tenant_namespace: tenant_ns.map(str::to_owned),
                dimension: QuotaDimension::QueryScannedSeries,
                limit: self.limits.max_query_scanned_series,
                observed: estimated_series,
            });
        }
        if requested_memory_bytes > self.limits.max_query_memory_bytes {
            return Err(RouterError::QuotaExceeded {
                scope_id,
                tenant_namespace: tenant_ns.map(str::to_owned),
                dimension: QuotaDimension::QueryMemoryBudget,
                limit: self.limits.max_query_memory_bytes as u64,
                observed: requested_memory_bytes as u64,
            });
        }
        Ok(())
    }
}

/// Write resource cost for one incoming batch.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct WriteQuotaCost {
    pub new_series: u64,
    pub samples: u64,
    pub bytes: u64,
}

/// Hard per-query memory budget tracker enforcing fail-closed ceilings during M4 raw-series streaming
/// or router-side partial-aggregation merges.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct QueryMemoryTracker {
    hard_budget_bytes: usize,
    used_bytes: usize,
    peak_bytes: usize,
}

impl QueryMemoryTracker {
    pub fn new(hard_budget_bytes: usize) -> Result<Self> {
        if hard_budget_bytes == 0 {
            return Err(RouterError::InvalidQueryBudget {
                reason: "single-query hard_budget_bytes must be >= 1",
            });
        }
        Ok(Self {
            hard_budget_bytes,
            used_bytes: 0,
            peak_bytes: 0,
        })
    }

    #[inline]
    pub const fn hard_budget_bytes(&self) -> usize {
        self.hard_budget_bytes
    }

    #[inline]
    pub const fn used_bytes(&self) -> usize {
        self.used_bytes
    }

    #[inline]
    pub const fn peak_bytes(&self) -> usize {
        self.peak_bytes
    }

    /// Reserves `additional_bytes` before materializing series/sample state; fails closed if budget is exceeded.
    pub fn try_reserve(&mut self, additional_bytes: usize) -> Result<()> {
        let next = self.used_bytes.checked_add(additional_bytes).ok_or(
            RouterError::QueryMemoryBudgetExceeded {
                budget_bytes: self.hard_budget_bytes,
                requested_bytes: usize::MAX,
            },
        )?;
        if next > self.hard_budget_bytes {
            return Err(RouterError::QueryMemoryBudgetExceeded {
                budget_bytes: self.hard_budget_bytes,
                requested_bytes: next,
            });
        }
        self.used_bytes = next;
        if next > self.peak_bytes {
            self.peak_bytes = next;
        }
        Ok(())
    }

    /// Releases `freed_bytes` when streaming chunks complete while retaining `peak_bytes`.
    pub fn release(&mut self, freed_bytes: usize) {
        self.used_bytes = self.used_bytes.saturating_sub(freed_bytes);
    }
}

/// Active query concurrency permit issued by [`QuotaEnforcer::admit_query`] and returned to [`QuotaEnforcer::release_query`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct QueryAdmissionPermit {
    scopes: Vec<ScopeId>,
    tenant_namespace: Option<String>,
    pub memory_tracker: QueryMemoryTracker,
    pub max_scanned_series: u64,
}

/// Node-local transactional quota gate enforcing both per-`ScopeId` and `<tenant>:*` aggregate budgets (Spec §4).
#[derive(Clone, Debug)]
pub struct QuotaEnforcer {
    default_scope_limits: QuotaLimits,
    scope_states: HashMap<ScopeId, QuotaRuntimeCounters>,
    tenant_states: HashMap<String, QuotaRuntimeCounters>,
}

/// Cardinality preview against a durable write group in progress.
#[derive(Clone, Copy)]
pub struct CardinalityCost {
    /// Total active identities, including this group's reservations. `None` for a write
    /// that does not activate any identity, so existing active series can still be refreshed.
    pub projected_active: Option<u64>,
    /// New identities requested since the last durable settlement, including reservations.
    pub new_series: u64,
}

/// Reason describing whether and how a rejected `new_series_rate` batch can recover.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RateRecoveryReason {
    /// Bucket will refill enough tokens after `retry_after_ms` (assuming no competing writers).
    Refillable,
    /// `max_new_series_per_hour == 0`: bucket does not refill automatically.
    ZeroRefillRate,
    /// Single sub-batch `requested > burst`: must split batch or increase burst capacity.
    ExceedsBurstCapacity,
    /// `pending_new + requested > burst` while `requested <= burst`: wait for in-flight reservations.
    PendingInFlight,
    /// Local shard budget is exhausted or zero while cluster-wide budget still has headroom / awaits rebalance.
    WaitingForClusterBudget,
}

/// Conservative cluster-wide quota slice allocated to one logical `(scope_group, tablet_id)` shard.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ShardBudgetSlice {
    pub max_active_series: u64,
    pub new_series_burst: u64,
    pub max_new_series_per_hour: u64,
}

/// Splits `total` conservatively across `weighted_shards` using exact `u128` arithmetic and
/// largest-remainder tie-breaking by ascending key order.
///
/// Guarantees:
/// - `sum(out.values()) == total` whenever at least one shard has `weight > 0`
/// - Zero per-shard round-up (`ceil` is never used)
/// - Any shard with `weight == 0` receives `0`
pub fn distribute_u128_conservative<K: Ord + Copy>(
    total: u64,
    weighted_shards: &[(K, u64)],
) -> BTreeMap<K, u64> {
    let mut result: BTreeMap<K, u64> = weighted_shards.iter().map(|&(k, _)| (k, 0)).collect();
    if total == 0 {
        return result;
    }
    // Aggregate duplicate keys deterministically and drop zero-weight shards.
    let mut agg: BTreeMap<K, u128> = BTreeMap::new();
    for &(k, w) in weighted_shards {
        if w > 0 {
            *agg.entry(k).or_default() += u128::from(w);
        }
    }
    let w_sum: u128 = agg.values().copied().sum();
    if w_sum == 0 {
        return result;
    }
    let total_u128 = u128::from(total);
    let mut allocated: u64 = 0;
    let mut remainders: Vec<(u128, K)> = Vec::with_capacity(agg.len());
    for (k, w) in agg {
        let num = total_u128.saturating_mul(w);
        let base = u64::try_from(num / w_sum).unwrap_or(u64::MAX);
        let rem = num % w_sum;
        result.insert(k, base);
        allocated = allocated.saturating_add(base);
        remainders.push((rem, k));
    }
    let mut leftover = total.saturating_sub(allocated);
    // Largest fractional remainder first; tie-break deterministically by ascending key.
    remainders.sort_by(|a, b| b.0.cmp(&a.0).then_with(|| a.1.cmp(&b.1)));
    for (_, k) in remainders {
        if leftover == 0 {
            break;
        }
        if let Some(slot) = result.get_mut(&k) {
            *slot = slot.saturating_add(1);
            leftover -= 1;
        }
    }
    result
}

/// Allocates cluster-wide `(L, B, R)` conservatively across reachable logical shards:
/// 1. `L` (`max_active_series`) is split by reachable slot weights;
/// 2. `B` (`new_series_burst`) is split by reachable slot weights;
/// 3. `R` (`max_new_series_per_hour`) is split strictly proportional to `b_i / B`, guaranteeing
///    that any shard with `b_i == 0` receives `r_i == 0` and `sum(r_i) == R` whenever `B > 0`.
pub fn allocate_cluster_shard_budgets<K: Ord + Copy>(
    limits: QuotaLimits,
    weighted_shards: &[(K, u64)],
) -> BTreeMap<K, ShardBudgetSlice> {
    let active_map = distribute_u128_conservative(limits.max_active_series, weighted_shards);
    let burst_map = distribute_u128_conservative(limits.new_series_burst, weighted_shards);
    let rate_weights: Vec<(K, u64)> = burst_map.iter().map(|(&k, &b)| (k, b)).collect();
    let rate_map = if limits.new_series_burst == 0 {
        burst_map.keys().map(|&k| (k, 0)).collect()
    } else {
        distribute_u128_conservative(limits.max_new_series_per_hour, &rate_weights)
    };
    let mut out = BTreeMap::new();
    for (&k, &max_active_series) in &active_map {
        let new_series_burst = burst_map.get(&k).copied().unwrap_or(0);
        let max_new_series_per_hour = if new_series_burst == 0 {
            0
        } else {
            rate_map.get(&k).copied().unwrap_or(0)
        };
        out.insert(
            k,
            ShardBudgetSlice {
                max_active_series,
                new_series_burst,
                max_new_series_per_hour,
            },
        );
    }
    out
}

/// Read-only snapshot of a `new_series_rate` token bucket at a specific monotonic timestamp.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CardinalityRatePreview {
    /// Refilled sub-units in the bucket (`1 token == window_ms` sub-units) before subtracting in-flight pending writes.
    pub refilled_units: u128,
    /// Sub-units per whole token (`3_600_000` for hourly buckets).
    pub window_ms: u64,
    /// Configured burst capacity (`new_series_burst`).
    pub burst: u64,
    /// Configured sustained refill rate (`max_new_series_per_hour`).
    pub refill_per_hour: u64,
}

/// Tenant-safe, integer-exact rate-limit estimate for HTTP 429 explanations.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CardinalityRateEstimate {
    /// Deduplicated new series requested by this sub-batch (`D`).
    pub requested: u64,
    /// Whole tokens currently available after subtracting in-flight pending reservations (`floor(free_units / W)`).
    pub available: u64,
    /// Configured burst capacity (`B`).
    pub burst: u64,
    /// Configured sustained refill rate per hour (`R`).
    pub refill_per_hour: u64,
    /// Estimated milliseconds until `requested` tokens become available (under no concurrent writes),
    /// or `None` when automatic refill cannot satisfy the request (`R == 0`, `D > B`, or `P + D > B`).
    pub retry_after_ms: Option<u64>,
    /// Machine-readable recovery reason.
    pub reason: RateRecoveryReason,
}

impl CardinalityRatePreview {
    /// Computes exact remaining whole tokens and optional recovery delay from `requested_new` (`D`)
    /// and already in-flight `pending_new` (`P`) reservations on the same bucket.
    pub fn estimate(self, requested_new: u64, pending_new: u64) -> CardinalityRateEstimate {
        let w = u128::from(self.window_ms.max(1));
        let pending_units = u128::from(pending_new).saturating_mul(w);
        let free_units = self.refilled_units.saturating_sub(pending_units);
        let available = u64::try_from(free_units / w).unwrap_or(u64::MAX);

        let (retry_after_ms, reason) = if requested_new > self.burst {
            (None, RateRecoveryReason::ExceedsBurstCapacity)
        } else if pending_new.saturating_add(requested_new) > self.burst {
            (None, RateRecoveryReason::PendingInFlight)
        } else if self.refill_per_hour == 0 {
            (None, RateRecoveryReason::ZeroRefillRate)
        } else {
            let needed_units = u128::from(requested_new).saturating_mul(w);
            let deficit_units = needed_units.saturating_sub(free_units);
            let rate = u128::from(self.refill_per_hour);
            let wait_ms = if deficit_units == 0 {
                0
            } else {
                let ceil = deficit_units
                    .saturating_add(rate.saturating_sub(1))
                    / rate;
                u64::try_from(ceil).unwrap_or(u64::MAX)
            };
            (Some(wait_ms), RateRecoveryReason::Refillable)
        };

        CardinalityRateEstimate {
            requested: requested_new,
            available,
            burst: self.burst,
            refill_per_hour: self.refill_per_hour,
            retry_after_ms,
            reason,
        }
    }

    /// Computes exact remaining whole tokens and optional recovery delay when `self.refilled_units`
    /// ALREADY reflects frozen (`held`) pre-deductions.
    ///
    /// Never subtracts `held_new` a second time from `self.refilled_units`, while still classifying
    /// `held_new + requested_new > self.burst` as [`RateRecoveryReason::PendingInFlight`].
    pub fn estimate_with_held(self, requested_new: u64, held_new: u64) -> CardinalityRateEstimate {
        let w = u128::from(self.window_ms.max(1));
        let free_units = self.refilled_units;
        let available = u64::try_from(free_units / w).unwrap_or(u64::MAX);

        let (retry_after_ms, reason) = if requested_new > self.burst {
            (None, RateRecoveryReason::ExceedsBurstCapacity)
        } else if held_new.saturating_add(requested_new) > self.burst {
            (None, RateRecoveryReason::PendingInFlight)
        } else if self.refill_per_hour == 0 {
            (None, RateRecoveryReason::ZeroRefillRate)
        } else {
            let needed_units = u128::from(requested_new).saturating_mul(w);
            let deficit_units = needed_units.saturating_sub(free_units);
            let rate = u128::from(self.refill_per_hour);
            let wait_ms = if deficit_units == 0 {
                0
            } else {
                let ceil = deficit_units
                    .saturating_add(rate.saturating_sub(1))
                    / rate;
                u64::try_from(ceil).unwrap_or(u64::MAX)
            };
            (Some(wait_ms), RateRecoveryReason::Refillable)
        };

        CardinalityRateEstimate {
            requested: requested_new,
            available,
            burst: self.burst,
            refill_per_hour: self.refill_per_hour,
            retry_after_ms,
            reason,
        }
    }

    /// Shard-aware variant of [`Self::estimate_with_held`]: distinguishes a local shard budget
    /// deficit (`WaitingForClusterBudget`) from exceeding the cluster-wide burst capacity.
    pub fn estimate_with_held_for_shard(
        self,
        requested_new: u64,
        held_new: u64,
        cluster_burst: u64,
        cluster_refill_per_hour: u64,
    ) -> CardinalityRateEstimate {
        if self.burst >= cluster_burst && self.refill_per_hour >= cluster_refill_per_hour {
            return self.estimate_with_held(requested_new, held_new);
        }
        let w = u128::from(self.window_ms.max(1));
        let free_units = self.refilled_units;
        let available = u64::try_from(free_units / w).unwrap_or(u64::MAX);

        let (retry_after_ms, reason) = if requested_new > cluster_burst {
            (None, RateRecoveryReason::ExceedsBurstCapacity)
        } else if requested_new > self.burst {
            (None, RateRecoveryReason::WaitingForClusterBudget)
        } else if held_new.saturating_add(requested_new) > self.burst {
            (None, RateRecoveryReason::PendingInFlight)
        } else if self.refill_per_hour == 0 {
            if cluster_refill_per_hour > 0 || self.burst < cluster_burst {
                (None, RateRecoveryReason::WaitingForClusterBudget)
            } else {
                (None, RateRecoveryReason::ZeroRefillRate)
            }
        } else {
            let needed_units = u128::from(requested_new).saturating_mul(w);
            let deficit_units = needed_units.saturating_sub(free_units);
            let rate = u128::from(self.refill_per_hour);
            let wait_ms = if deficit_units == 0 {
                0
            } else {
                let ceil = deficit_units
                    .saturating_add(rate.saturating_sub(1))
                    / rate;
                u64::try_from(ceil).unwrap_or(u64::MAX)
            };
            (Some(wait_ms), RateRecoveryReason::Refillable)
        };

        CardinalityRateEstimate {
            requested: requested_new,
            available,
            burst: self.burst,
            refill_per_hour: self.refill_per_hour,
            retry_after_ms,
            reason,
        }
    }
}

impl QuotaEnforcer {
    pub fn new(default_scope_limits: QuotaLimits) -> Self {
        Self {
            default_scope_limits,
            scope_states: HashMap::new(),
            tenant_states: HashMap::new(),
        }
    }

    /// Initializes node-local cardinality buckets on first use. A recovering process may
    /// refill from an empty bucket at its boot time instead of granting an extra restart burst.
    pub fn init_cardinality(
        &mut self,
        scope: ScopeId,
        limits: QuotaLimits,
        tenant: Option<(&str, QuotaLimits)>,
        empty_at: Option<MonoMillis>,
    ) {
        let init = |limits| {
            let mut state = QuotaRuntimeCounters::new(limits);
            if let Some(boot) = empty_at {
                state.new_series_bucket.available_units = 0;
                state.new_series_bucket.last_refill = Some(boot);
            }
            state
        };
        self.scope_states
            .entry(scope)
            .or_insert_with(|| init(limits));
        if let Some((ns, limits)) = tenant {
            if !self.tenant_states.contains_key(ns) {
                self.tenant_states.insert(ns.to_owned(), init(limits));
            }
        }
    }

    /// Checks a storage node's cardinality reservation without spending its tokens.
    pub fn check_cardinality(
        &self,
        scope: ScopeId,
        cost: CardinalityCost,
        tenant: Option<(&str, CardinalityCost)>,
        now: MonoMillis,
    ) -> Result<()> {
        if let Some(state) = self.scope_states.get(&scope) {
            state.check_cardinality(scope, None, cost, now)?;
        }
        if let Some((ns, cost)) = tenant {
            if let Some(state) = self.tenant_states.get(ns) {
                state.check_cardinality(scope, Some(ns), cost, now)?;
            }
        }
        Ok(())
    }

    /// Transactionally previews BOTH `scope` and optional `<tenant>:*` cardinality budgets at `now`,
    /// and if both pass, atomically pre-deducts `cost.new_series` tokens into each bucket's frozen
    /// `held` pool. If either check fails, neither bucket is mutated.
    pub fn reserve_cardinality_held(
        &mut self,
        scope: ScopeId,
        cost: CardinalityCost,
        tenant: Option<(&str, CardinalityCost)>,
        now: MonoMillis,
    ) -> Result<()> {
        // Phase 1: Dry-run check on BOTH scope and tenant before mutating either bucket.
        self.check_cardinality(scope, cost, tenant, now)?;

        // Phase 2: Pre-deduct held tokens atomically into both buckets.
        if cost.new_series > 0 {
            if let Some(state) = self.scope_states.get_mut(&scope) {
                let _ = state.new_series_bucket.reserve_held(cost.new_series, now);
            }
        }
        if let Some((ns, t_cost)) = tenant {
            if t_cost.new_series > 0 {
                if let Some(state) = self.tenant_states.get_mut(ns) {
                    let _ = state.new_series_bucket.reserve_held(t_cost.new_series, now);
                }
            }
        }
        Ok(())
    }

    /// Returns currently frozen (`held`) new-series tokens for either `scope` (`tenant == None`)
    /// or `<tenant>:*` (`tenant == Some(ns)`).
    pub fn held_new_series(&self, scope: ScopeId, tenant: Option<&str>) -> u64 {
        let state = match tenant {
            Some(ns) => self.tenant_states.get(ns),
            None => self.scope_states.get(&scope),
        };
        state.map_or(0, |s| s.new_series_bucket.held_tokens())
    }

    /// Converts `spent` previously held new-series tokens to consumed and refunds `refund` tokens
    /// back into the free pool (clamped to `cap - held`) on both `scope` and optional `tenant`.
    pub fn settle_cardinality_held(
        &mut self,
        scope: ScopeId,
        tenant: Option<&str>,
        spent: u64,
        refund: u64,
        now: MonoMillis,
    ) {
        if spent == 0 && refund == 0 {
            return;
        }
        if let Some(state) = self.scope_states.get_mut(&scope) {
            state.new_series_bucket.settle_held(spent, refund, now);
        }
        if let Some(state) = tenant.and_then(|ns| self.tenant_states.get_mut(ns)) {
            state.new_series_bucket.settle_held(spent, refund, now);
        }
    }

    /// Returns a read-only snapshot of the `new_series_rate` token bucket for either a scope
    /// (`tenant == None`) or a `<tenant>:*` aggregate (`tenant == Some(ns)`) at `now`.
    pub fn cardinality_rate_preview(
        &self,
        scope: ScopeId,
        tenant: Option<&str>,
        now: MonoMillis,
    ) -> Option<CardinalityRatePreview> {
        let state = match tenant {
            Some(ns) => self.tenant_states.get(ns)?,
            None => self.scope_states.get(&scope)?,
        };
        let bucket = &state.new_series_bucket;
        Some(CardinalityRatePreview {
            refilled_units: bucket.preview_refilled_units(now),
            window_ms: bucket.window_ms,
            burst: bucket.burst_capacity,
            refill_per_hour: bucket.rate_per_window,
        })
    }

    /// Settles previously checked new identities once they are locally durable.
    pub fn record_new_series(
        &mut self,
        scope: ScopeId,
        tenant: Option<&str>,
        count: u64,
        now: MonoMillis,
    ) {
        if let Some(state) = self.scope_states.get_mut(&scope) {
            state.new_series_bucket.commit_consume(count, now);
        }
        if let Some(state) = tenant.and_then(|ns| self.tenant_states.get_mut(ns)) {
            state.new_series_bucket.commit_consume(count, now);
        }
    }

    /// Configures or updates explicit quota limits for one `ScopeId`.
    pub fn set_scope_limits(&mut self, scope_id: ScopeId, limits: QuotaLimits, now: MonoMillis) {
        match self.scope_states.get_mut(&scope_id) {
            Some(state) => state.update_limits(limits, now),
            None => {
                self.scope_states
                    .insert(scope_id, QuotaRuntimeCounters::new(limits));
            }
        }
    }

    /// Configures or updates `<tenant>:*` aggregate quota limits shared across all subkeys of `namespace`.
    pub fn set_tenant_aggregate_limits(
        &mut self,
        namespace: impl Into<String>,
        limits: QuotaLimits,
        now: MonoMillis,
    ) {
        let ns = namespace.into();
        match self.tenant_states.get_mut(&ns) {
            Some(state) => state.update_limits(limits, now),
            None => {
                self.tenant_states
                    .insert(ns, QuotaRuntimeCounters::new(limits));
            }
        }
    }

    /// Synchronizes reported active-series gauge for `scope_id` (and updates `<tenant>:*` aggregate delta).
    pub fn report_active_series(
        &mut self,
        scope_id: ScopeId,
        tenant_namespace: Option<&str>,
        active_series: u64,
    ) {
        let default_limits = self.default_scope_limits;
        let entry = self
            .scope_states
            .entry(scope_id)
            .or_insert_with(|| QuotaRuntimeCounters::new(default_limits));
        let prev = entry.active_series;
        entry.active_series = active_series;

        if let Some(ns) = tenant_namespace {
            if let Some(t_state) = self.tenant_states.get_mut(ns) {
                if active_series >= prev {
                    t_state.active_series =
                        t_state.active_series.saturating_add(active_series - prev);
                } else {
                    t_state.active_series =
                        t_state.active_series.saturating_sub(prev - active_series);
                }
            }
        }
    }

    #[inline]
    pub fn active_series(&self, scope_id: ScopeId) -> u64 {
        self.scope_states
            .get(&scope_id)
            .map_or(0, |s| s.active_series)
    }

    #[inline]
    pub fn in_flight_queries(&self, scope_id: ScopeId) -> u32 {
        self.scope_states
            .get(&scope_id)
            .map_or(0, |s| s.in_flight_queries)
    }

    /// Atomically checks and deducts write quotas on both `scope_id` and `<tenant>:*` (if configured).
    ///
    /// Transactional guarantee: if `<tenant>:*` aggregate fails, `scope_id` counters remain untouched,
    /// and unrelated scopes/tenants are completely unaffected.
    pub fn admit_write(
        &mut self,
        scope_id: ScopeId,
        tenant_namespace: Option<&str>,
        cost: WriteQuotaCost,
        now: MonoMillis,
    ) -> Result<()> {
        let default_limits = self.default_scope_limits;
        let scope_entry = self
            .scope_states
            .entry(scope_id)
            .or_insert_with(|| QuotaRuntimeCounters::new(default_limits));

        // Phase 1: Dry-run check on both ScopeId and Tenant aggregate BEFORE mutating any state.
        scope_entry.check_write(scope_id, None, cost, now)?;

        if let Some(ns) = tenant_namespace {
            if let Some(t_state) = self.tenant_states.get(ns) {
                t_state.check_write(scope_id, Some(ns), cost, now)?;
            }
        }

        // Phase 2: Commit mutations atomically.
        if let Some(scope_mut) = self.scope_states.get_mut(&scope_id) {
            scope_mut.commit_write(cost, now);
        }
        if let Some(ns) = tenant_namespace {
            if let Some(t_mut) = self.tenant_states.get_mut(ns) {
                t_mut.commit_write(cost, now);
            }
        }
        Ok(())
    }

    /// Atomically checks concurrency, series scan, and memory budgets for a single-scope or `<tenant>:*` fanout query.
    pub fn admit_query(
        &mut self,
        scopes: &[ScopeId],
        tenant_namespace: Option<&str>,
        estimated_scanned_series: u64,
        requested_memory_bytes: Option<usize>,
    ) -> Result<QueryAdmissionPermit> {
        let default_limits = self.default_scope_limits;
        let mut dedup_scopes = scopes.to_vec();
        dedup_scopes.sort_unstable();
        dedup_scopes.dedup();

        for &sid in &dedup_scopes {
            self.scope_states
                .entry(sid)
                .or_insert_with(|| QuotaRuntimeCounters::new(default_limits));
        }

        // Determine effective memory budget (tightest cap across touched scopes & tenant aggregate).
        let mut effective_mem_cap = self.default_scope_limits.max_query_memory_bytes;
        let mut effective_series_cap = self.default_scope_limits.max_query_scanned_series;
        for &sid in &dedup_scopes {
            if let Some(st) = self.scope_states.get(&sid) {
                effective_mem_cap = effective_mem_cap.min(st.limits.max_query_memory_bytes);
                effective_series_cap = effective_series_cap.min(st.limits.max_query_scanned_series);
            }
        }
        if let Some(ns) = tenant_namespace {
            if let Some(t_state) = self.tenant_states.get(ns) {
                effective_mem_cap = effective_mem_cap.min(t_state.limits.max_query_memory_bytes);
                effective_series_cap =
                    effective_series_cap.min(t_state.limits.max_query_scanned_series);
            }
        }

        let target_mem = requested_memory_bytes.unwrap_or(effective_mem_cap);
        if target_mem == 0 {
            return Err(RouterError::InvalidQueryBudget {
                reason: "requested query memory budget must be >= 1 byte",
            });
        }

        // Phase 1: Validate all scopes and tenant aggregate without mutating in_flight_queries.
        for &sid in &dedup_scopes {
            if let Some(st) = self.scope_states.get(&sid) {
                st.check_query(sid, None, estimated_scanned_series, target_mem)?;
            }
        }
        if let Some(ns) = tenant_namespace {
            if let Some(t_state) = self.tenant_states.get(ns) {
                let rep_scope = dedup_scopes.first().copied().unwrap_or(ScopeId::DEFAULT);
                t_state.check_query(rep_scope, Some(ns), estimated_scanned_series, target_mem)?;
            }
        }

        let tracker = QueryMemoryTracker::new(target_mem.min(effective_mem_cap))?;

        // Phase 2: Increment concurrency counters.
        for &sid in &dedup_scopes {
            if let Some(st) = self.scope_states.get_mut(&sid) {
                st.in_flight_queries = st.in_flight_queries.saturating_add(1);
            }
        }
        if let Some(ns) = tenant_namespace {
            if let Some(t_state) = self.tenant_states.get_mut(ns) {
                t_state.in_flight_queries = t_state.in_flight_queries.saturating_add(1);
            }
        }

        Ok(QueryAdmissionPermit {
            scopes: dedup_scopes,
            tenant_namespace: tenant_namespace.map(str::to_owned),
            memory_tracker: tracker,
            max_scanned_series: effective_series_cap,
        })
    }

    /// Releases concurrency slots held by `permit`.
    pub fn release_query(&mut self, permit: QueryAdmissionPermit) {
        for sid in permit.scopes {
            if let Some(st) = self.scope_states.get_mut(&sid) {
                st.in_flight_queries = st.in_flight_queries.saturating_sub(1);
            }
        }
        if let Some(ns) = &permit.tenant_namespace {
            if let Some(t_state) = self.tenant_states.get_mut(ns.as_str()) {
                t_state.in_flight_queries = t_state.in_flight_queries.saturating_sub(1);
            }
        }
    }
}

// ---------------------------------------------------------------------------
// Weighted Deficit Round Robin (DRR) Fair Queue per ScopeId (Spec §4, V1)
// ---------------------------------------------------------------------------

#[derive(Clone, Debug)]
struct QueuedWorkItem<T> {
    cost: u64,
    payload: T,
}

#[derive(Clone, Debug)]
struct PerScopeLane<T> {
    weight: u32,
    deficit: u64,
    active_in_ring: bool,
    items: VecDeque<QueuedWorkItem<T>>,
}

/// Weighted Deficit Round Robin (DRR) fair queue keyed by [`ScopeId`].
///
/// Guarantees work-conserving, starvation-free scheduling: a noisy `ScopeId` flooding its lane
/// (capped at `max_depth_per_scope`) cannot delay or drop items from quiet low-cardinality `ScopeId`s.
#[derive(Clone, Debug)]
pub struct ScopeFairQueue<T> {
    base_quantum: u64,
    max_depth_per_scope: usize,
    max_total_depth: usize,
    total_queued: usize,
    active_ring: VecDeque<ScopeId>,
    lanes: HashMap<ScopeId, PerScopeLane<T>>,
}

impl<T> ScopeFairQueue<T> {
    pub fn new(
        base_quantum: u64,
        max_depth_per_scope: usize,
        max_total_depth: usize,
    ) -> Result<Self> {
        if base_quantum == 0 || max_depth_per_scope == 0 || max_total_depth == 0 {
            return Err(RouterError::InvalidQueryBudget {
                reason: "ScopeFairQueue base_quantum and max depths must be >= 1",
            });
        }
        Ok(Self {
            base_quantum,
            max_depth_per_scope,
            max_total_depth,
            total_queued: 0,
            active_ring: VecDeque::new(),
            lanes: HashMap::new(),
        })
    }

    /// Sets the relative weight (`>= 1`, default `1`) of `scope_id` (`quantum = base_quantum * weight`).
    pub fn set_scope_weight(&mut self, scope_id: ScopeId, weight: u32) -> Result<()> {
        if weight == 0 {
            return Err(RouterError::InvalidQueryBudget {
                reason: "scope fair-queue weight must be >= 1",
            });
        }
        let lane = self.lanes.entry(scope_id).or_insert_with(|| PerScopeLane {
            weight: 1,
            deficit: 0,
            active_in_ring: false,
            items: VecDeque::new(),
        });
        lane.weight = weight;
        Ok(())
    }

    #[inline]
    pub const fn len(&self) -> usize {
        self.total_queued
    }

    #[inline]
    pub const fn is_empty(&self) -> bool {
        self.total_queued == 0
    }

    #[inline]
    pub fn active_scope_count(&self) -> usize {
        self.active_ring.len()
    }

    #[inline]
    pub fn scope_queue_len(&self, scope_id: ScopeId) -> usize {
        self.lanes.get(&scope_id).map_or(0, |l| l.items.len())
    }

    #[inline]
    fn quantum_for(base_quantum: u64, weight: u32) -> u64 {
        base_quantum.saturating_mul(u64::from(weight.max(1)))
    }

    /// Enqueues `payload` with `cost` (`>= 1`) into `scope_id`'s isolated lane.
    ///
    /// If `scope_id` exceeds `max_depth_per_scope`, rejects ONLY `scope_id` with [`RouterError::FairQueueFull`].
    pub fn enqueue(&mut self, scope_id: ScopeId, cost: u64, payload: T) -> Result<()> {
        if self.total_queued >= self.max_total_depth {
            return Err(RouterError::FairQueueFull {
                scope_id,
                max_depth: self.max_total_depth,
            });
        }
        let base_q = self.base_quantum;
        let max_per_scope = self.max_depth_per_scope;
        let lane = self.lanes.entry(scope_id).or_insert_with(|| PerScopeLane {
            weight: 1,
            deficit: 0,
            active_in_ring: false,
            items: VecDeque::new(),
        });
        if lane.items.len() >= max_per_scope {
            return Err(RouterError::FairQueueFull {
                scope_id,
                max_depth: max_per_scope,
            });
        }

        let normalized_cost = cost.max(1);
        lane.items.push_back(QueuedWorkItem {
            cost: normalized_cost,
            payload,
        });
        self.total_queued += 1;

        if !lane.active_in_ring {
            lane.active_in_ring = true;
            lane.deficit = Self::quantum_for(base_q, lane.weight);
            self.active_ring.push_back(scope_id);
        }
        Ok(())
    }

    /// Pops the next work item `(ScopeId, payload, cost)` in weighted Deficit Round Robin order.
    pub fn dequeue(&mut self) -> Option<(ScopeId, T, u64)> {
        if self.total_queued == 0 {
            return None;
        }

        loop {
            let ring_len = self.active_ring.len();
            if ring_len == 0 {
                return None;
            }

            // Try one full pass over the active ring.
            for _ in 0..ring_len {
                let scope_id = self.active_ring.pop_front()?;
                let Some(lane) = self.lanes.get_mut(&scope_id) else {
                    continue;
                };
                let Some(front_cost) = lane.items.front().map(|it| it.cost) else {
                    lane.deficit = 0;
                    lane.active_in_ring = false;
                    continue;
                };

                if front_cost <= lane.deficit {
                    let item = lane.items.pop_front()?;
                    self.total_queued -= 1;
                    lane.deficit -= item.cost;

                    if lane.items.is_empty() {
                        lane.deficit = 0;
                        lane.active_in_ring = false;
                    } else if lane
                        .items
                        .front()
                        .is_some_and(|next| next.cost <= lane.deficit)
                    {
                        // Remaining deficit still suffices inside the current weighted quantum: keep at front.
                        self.active_ring.push_front(scope_id);
                    } else {
                        // Quantum exhausted for this round: grant next round's quantum and rotate to back!
                        lane.deficit = lane
                            .deficit
                            .saturating_add(Self::quantum_for(self.base_quantum, lane.weight));
                        self.active_ring.push_back(scope_id);
                    }
                    return Some((scope_id, item.payload, item.cost));
                }

                // Insufficient deficit on this visit: add one quantum and rotate to back.
                lane.deficit = lane
                    .deficit
                    .saturating_add(Self::quantum_for(self.base_quantum, lane.weight));
                self.active_ring.push_back(scope_id);
            }

            // O(active_scopes) fast-forward when every active front item exceeds 1 quantum (oversized batch):
            // computes exact minimum full rounds required so `dequeue` never loops O(cost / quantum) times.
            let mut min_extra_rounds: Option<u64> = None;
            for &sid in &self.active_ring {
                if let Some(lane) = self.lanes.get(&sid) {
                    if let Some(front) = lane.items.front() {
                        if front.cost <= lane.deficit {
                            min_extra_rounds = Some(0);
                            break;
                        }
                        let shortfall = front.cost - lane.deficit;
                        let q = Self::quantum_for(self.base_quantum, lane.weight);
                        let rounds = shortfall.div_ceil(q);
                        min_extra_rounds =
                            Some(min_extra_rounds.map_or(rounds, |cur| cur.min(rounds)));
                    }
                }
            }
            if let Some(extra) = min_extra_rounds.filter(|&r| r > 0) {
                for &sid in &self.active_ring {
                    if let Some(lane) = self.lanes.get_mut(&sid) {
                        let add =
                            Self::quantum_for(self.base_quantum, lane.weight).saturating_mul(extra);
                        lane.deficit = lane.deficit.saturating_add(add);
                    }
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn query_memory_tracker_tracks_peak_and_blocks_overflow() {
        let mut tracker = QueryMemoryTracker::new(1024).expect("tracker");
        tracker.try_reserve(600).expect("600");
        tracker.try_reserve(400).expect("1000");
        assert_eq!(tracker.used_bytes(), 1000);
        assert_eq!(tracker.peak_bytes(), 1000);

        tracker.release(700);
        assert_eq!(tracker.used_bytes(), 300);
        assert_eq!(tracker.peak_bytes(), 1000);

        assert!(tracker.try_reserve(725).is_err());
        assert!(tracker.try_reserve(usize::MAX).is_err());
        tracker.try_reserve(724).expect("exact 1024");
        assert_eq!(tracker.peak_bytes(), 1024);
    }

    #[test]
    fn report_active_series_synchronizes_tenant_aggregate_up_and_down() {
        let mut enforcer = QuotaEnforcer::new(QuotaLimits::default());
        let cap = QuotaLimits {
            max_active_series: 500,
            ..QuotaLimits::default()
        };
        enforcer.set_tenant_aggregate_limits("acme", cap, MonoMillis(0));

        enforcer.report_active_series(ScopeId(10), Some("acme"), 300);
        enforcer.report_active_series(ScopeId(11), Some("acme"), 180);
        // Total = 480 -> adding 30 new series fails 500 cap
        assert!(enforcer
            .admit_write(
                ScopeId(10),
                Some("acme"),
                WriteQuotaCost {
                    new_series: 30,
                    samples: 1,
                    bytes: 10,
                },
                MonoMillis(100),
            )
            .is_err());

        // Head generational eviction drops ScopeId(10) from 300 down to 100 -> total = 280 -> 30 new series succeeds!
        enforcer.report_active_series(ScopeId(10), Some("acme"), 100);
        enforcer
            .admit_write(
                ScopeId(10),
                Some("acme"),
                WriteQuotaCost {
                    new_series: 30,
                    samples: 1,
                    bytes: 10,
                },
                MonoMillis(100),
            )
            .expect("eviction freed quota");
    }

    #[test]
    fn drr_fair_queue_serves_small_cost_tenant_ahead_of_heavy_cost_batches() {
        let mut fq: ScopeFairQueue<&'static str> = ScopeFairQueue::new(100, 16, 64).expect("fq");
        let heavy = ScopeId(50);
        let light = ScopeId(51);

        // Heavy enqueues two 300-cost batches; Light enqueues three 50-cost batches
        fq.enqueue(heavy, 300, "heavy-1").expect("h1");
        fq.enqueue(heavy, 300, "heavy-2").expect("h2");
        fq.enqueue(light, 50, "light-1").expect("l1");
        fq.enqueue(light, 50, "light-2").expect("l2");
        fq.enqueue(light, 50, "light-3").expect("l3");

        // Light's 50-cost items fit within the initial 100 quantum immediately without waiting for Heavy!
        let first = fq.dequeue().expect("1");
        let second = fq.dequeue().expect("2");
        assert_eq!(first.0, light);
        assert_eq!(second.0, light);

        let mut remaining = 2;
        while fq.dequeue().is_some() {
            remaining += 1;
        }
        assert_eq!(remaining, 5);
    }

    #[test]
    fn cardinality_rate_preview_computes_exact_available_and_retry_after_ms() {
        let limits = QuotaLimits {
            max_active_series: 1000,
            new_series_burst: 40,
            max_new_series_per_hour: 3_600,
            ..QuotaLimits::default()
        };
        let mut enforcer = QuotaEnforcer::new(limits);
        let scope = ScopeId(10);
        enforcer.init_cardinality(scope, limits, None, None);
        enforcer.record_new_series(scope, None, 35, MonoMillis(1_000));

        // After 500ms at R=3600/h (1 token/s), 0.5 tokens refilled -> 5.5 tokens.
        let preview = enforcer
            .cardinality_rate_preview(scope, None, MonoMillis(1_500))
            .expect("preview");
        let est = preview.estimate(10, 0);
        assert_eq!(est.requested, 10);
        assert_eq!(est.available, 5);
        assert_eq!(est.burst, 40);
        assert_eq!(est.refill_per_hour, 3_600);
        assert_eq!(est.retry_after_ms, Some(4_500));
        assert_eq!(est.reason, RateRecoveryReason::Refillable);

        // Exceeds burst capacity -> None.
        let over = preview.estimate(41, 0);
        assert_eq!(over.retry_after_ms, None);
        assert_eq!(over.reason, RateRecoveryReason::ExceedsBurstCapacity);

        // Concurrent pending + requested > burst -> None (PendingInFlight).
        let pending_block = preview.estimate(10, 31);
        assert_eq!(pending_block.available, 0);
        assert_eq!(pending_block.retry_after_ms, None);
        assert_eq!(pending_block.reason, RateRecoveryReason::PendingInFlight);

        // R = 0 -> None (ZeroRefillRate).
        let zero_rate = QuotaLimits {
            max_new_series_per_hour: 0,
            ..limits
        };
        let mut zero_enforcer = QuotaEnforcer::new(zero_rate);
        zero_enforcer.init_cardinality(scope, zero_rate, None, None);
        zero_enforcer.record_new_series(scope, None, 35, MonoMillis(1_000));
        let zp = zero_enforcer
            .cardinality_rate_preview(scope, None, MonoMillis(1_000))
            .expect("zero preview")
            .estimate(10, 0);
        assert_eq!(zp.available, 5);
        assert_eq!(zp.retry_after_ms, None);
        assert_eq!(zp.reason, RateRecoveryReason::ZeroRefillRate);
    }

    #[test]
    fn held_token_bucket_enforces_cap_minus_held_and_no_double_deduction() {
        let mut bucket = HeldTokenBucket::new(3_600, ONE_HOUR_MS, 10);
        let w = u128::from(ONE_HOUR_MS);
        // Reserve 6 at t=1000 -> available=4, held=6.
        assert!(bucket.reserve_held(6, MonoMillis(1_000)));
        assert_eq!(bucket.held_tokens(), 6);
        assert_eq!(bucket.preview_refilled_units(MonoMillis(1_000)), 4 * w);

        // Estimate with held=6 must NOT double-subtract 6 from available=4:
        // requested=5 -> available=4 (not 0!), held+requested=11 > 10 -> PendingInFlight.
        let est = bucket.preview(MonoMillis(1_000)).estimate_with_held(5, 6);
        assert_eq!(est.available, 4);
        assert_eq!(est.retry_after_ms, None);
        assert_eq!(est.reason, RateRecoveryReason::PendingInFlight);

        // Consume remaining 4 and settle them as spent.
        assert!(bucket.reserve_held(4, MonoMillis(1_000)));
        bucket.settle_held(4, 0, MonoMillis(1_000));
        assert_eq!(bucket.held_tokens(), 6);
        assert_eq!(bucket.preview_refilled_units(MonoMillis(1_000)), 0);

        // Advance 20 seconds while 6 are still held: free_cap = cap - held = 4.
        assert_eq!(bucket.preview_refilled_units(MonoMillis(21_000)), 4 * w);

        // Settle 2 spent + 4 refunded at t=21000: refills to 4 under old held=6, drops held to 0,
        // refunds 4 -> available = 8 (clamped to cap=10).
        bucket.settle_held(2, 4, MonoMillis(21_000));
        assert_eq!(bucket.held_tokens(), 0);
        assert_eq!(bucket.preview_refilled_units(MonoMillis(21_000)), 8 * w);

        // Out-of-order earlier timestamp must never rewind or fabricate tokens.
        assert_eq!(bucket.preview_refilled_units(MonoMillis(5_000)), 8 * w);
    }

    #[test]
    fn reserve_cardinality_held_is_transactional_across_scope_and_tenant() {
        let scope_limits = QuotaLimits {
            max_active_series: 100,
            new_series_burst: 10,
            max_new_series_per_hour: 0,
            ..QuotaLimits::default()
        };
        let tenant_limits = QuotaLimits {
            max_active_series: 100,
            new_series_burst: 3,
            max_new_series_per_hour: 0,
            ..QuotaLimits::default()
        };
        let mut enforcer = QuotaEnforcer::new(scope_limits);
        let scope = ScopeId(10);
        enforcer.init_cardinality(scope, scope_limits, Some(("acme", tenant_limits)), None);

        // Scope allows 5 <= 10, tenant rejects 5 > 3 -> scope bucket MUST remain untouched (0 held).
        let cost = CardinalityCost {
            projected_active: Some(5),
            new_series: 5,
        };
        let err = enforcer
            .reserve_cardinality_held(scope, cost, Some(("acme", cost)), MonoMillis(1_000))
            .unwrap_err();
        assert!(matches!(err, RouterError::QuotaExceeded { .. }));
        assert_eq!(enforcer.held_new_series(scope, None), 0);
        assert_eq!(enforcer.held_new_series(scope, Some("acme")), 0);
        let preview = enforcer
            .cardinality_rate_preview(scope, None, MonoMillis(1_000))
            .expect("preview");
        assert_eq!(preview.refilled_units, 10 * u128::from(ONE_HOUR_MS));
    }

    #[test]
    fn allocate_cluster_shard_budgets_conserves_l_b_r_and_binds_r_to_nonzero_b() {
        // 1. L=50, B=40, R=10 across 3 equal shards -> [17,17,16], [14,13,13], [4,3,3].
        let limits = QuotaLimits {
            max_active_series: 50,
            new_series_burst: 40,
            max_new_series_per_hour: 10,
            ..QuotaLimits::default()
        };
        let shards = [(1u64, 128u64), (2, 128), (3, 128)];
        let alloc = allocate_cluster_shard_budgets(limits, &shards);
        assert_eq!(alloc[&1].max_active_series, 17);
        assert_eq!(alloc[&2].max_active_series, 17);
        assert_eq!(alloc[&3].max_active_series, 16);
        assert_eq!(alloc[&1].new_series_burst, 14);
        assert_eq!(alloc[&2].new_series_burst, 13);
        assert_eq!(alloc[&3].new_series_burst, 13);
        assert_eq!(alloc[&1].max_new_series_per_hour, 4);
        assert_eq!(alloc[&2].max_new_series_per_hour, 3);
        assert_eq!(alloc[&3].max_new_series_per_hour, 3);
        assert_eq!(alloc.values().map(|s| s.max_active_series).sum::<u64>(), 50);
        assert_eq!(alloc.values().map(|s| s.new_series_burst).sum::<u64>(), 40);
        assert_eq!(
            alloc.values().map(|s| s.max_new_series_per_hour).sum::<u64>(),
            10
        );

        // 2. Tiny budget: L=2, B=1, R=3600 across 4 shards -> b_i==0 shards MUST get r_i==0!
        let tiny = QuotaLimits {
            max_active_series: 2,
            new_series_burst: 1,
            max_new_series_per_hour: 3_600,
            ..QuotaLimits::default()
        };
        let four = [(1u64, 128u64), (2, 128), (3, 128), (4, 128)];
        let tiny_alloc = allocate_cluster_shard_budgets(tiny, &four);
        assert_eq!(
            tiny_alloc.values().map(|s| s.max_active_series).sum::<u64>(),
            2
        );
        assert_eq!(
            tiny_alloc.values().map(|s| s.new_series_burst).sum::<u64>(),
            1
        );
        assert_eq!(
            tiny_alloc
                .values()
                .map(|s| s.max_new_series_per_hour)
                .sum::<u64>(),
            3_600
        );
        for slice in tiny_alloc.values() {
            if slice.new_series_burst == 0 {
                assert_eq!(slice.max_new_series_per_hour, 0);
            }
        }

        // 3. B=0, R=3600 -> all shards get b_i=0, r_i=0 (matching Q:41-56).
        let zero_b = QuotaLimits {
            max_active_series: 10,
            new_series_burst: 0,
            max_new_series_per_hour: 3_600,
            ..QuotaLimits::default()
        };
        let zb = allocate_cluster_shard_budgets(zero_b, &four);
        for slice in zb.values() {
            assert_eq!(slice.new_series_burst, 0);
            assert_eq!(slice.max_new_series_per_hour, 0);
        }

        // 4. WaitingForClusterBudget when shard burst=0 but cluster burst=10.
        let shard_bucket = HeldTokenBucket::new(0, ONE_HOUR_MS, 0);
        let est = shard_bucket
            .preview(MonoMillis(1_000))
            .estimate_with_held_for_shard(1, 0, 10, 3_600);
        assert_eq!(est.available, 0);
        assert_eq!(est.retry_after_ms, None);
        assert_eq!(est.reason, RateRecoveryReason::WaitingForClusterBudget);
    }
}
