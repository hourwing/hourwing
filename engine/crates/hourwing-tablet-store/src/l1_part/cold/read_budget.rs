// SPDX-License-Identifier: Apache-2.0

use super::{Cache, ColdTier, PartObjects, ReadOnlyPart};
use hourwing_tablet_contract::{ContractError, Result};
use parking_lot::Mutex;
use std::sync::Arc;

/// One tier's encoded-body accounting, independent of cache residency.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ColdReadBudgetStats {
    /// Ceiling for cold reads and any opted-in recovery and archive operations.
    pub budget_bytes: usize,
    /// Reserved or live bytes, including in-flight, bypassed and evicted bodies.
    pub used_bytes: usize,
    /// Body-budget refusals before allocation and object I/O, once per operation.
    pub rejections: u64,
}

impl ColdReadBudgetStats {
    fn reject(&mut self) -> ContractError {
        self.rejections = self.rejections.saturating_add(1);
        ContractError::StorageIo("cold read byte budget exhausted".into())
    }
}

impl<S: PartObjects> ColdTier<S> {
    /// Enable cache statistics and a total encoded-body limit for [`ColdTier::open`]
    /// and [`ColdTier::open_no_admit`].
    /// Each miss reserves [`super::ArchivedPart::bytes`] before buffer allocation
    /// and GET. The fetched body must match that length and digest. A cache entry
    /// and all readers sharing its buffer hold one reservation until the last
    /// owner drops it. Refetching an evicted part creates a separate buffer.
    ///
    /// Under pressure, idle entries can be evicted in LRU order before GET.
    /// These evictions count in [`ColdTier::cache_stats`]. Insufficient space
    /// returns [`ContractError::StorageIo`] without waiting for readers to drop.
    /// A zero limit refuses all cold read downloads.
    ///
    /// This is a payload limit only. Spare vector capacity, allocator overhead,
    /// object-store internals, indexes, metadata and decoding buffers are outside
    /// it, as are archive and recovery buffers. It does not bound process RSS.
    pub fn start_with_read_budget(
        objects: S,
        max_part_bytes: usize,
        cache_bytes: usize,
        read_budget_bytes: usize,
    ) -> Result<Self> {
        Self::start_with_budget(
            objects,
            max_part_bytes,
            cache_bytes,
            read_budget_bytes,
            false,
        )
    }

    /// Share the [`ColdTier::start_with_read_budget`] limit with explicit
    /// [`ColdTier::recover_receipt`] and [`super::ArchiveScheduler::resume_part`].
    /// Each recovery reserves the admitted local file length before reading its
    /// body. The uncached GET reuses that reservation after the local body drops.
    /// A zero limit refuses both cold reads and recovery of nonempty parts.
    ///
    /// As on a cold miss, pressure can evict idle cache entries. Actual evictions
    /// count in [`ColdTier::cache_stats`], but recovery never populates the cache
    /// or contributes hits, GETs or failures there. [`ColdTier::read_budget_stats`]
    /// includes both kinds of reservations and rejections.
    ///
    /// Only encoded body lengths count. Archive uploads and their readbacks,
    /// decoding scratch, spare capacity and object-store internals are excluded.
    /// This does not bound process RSS.
    pub fn start_with_shared_read_budget(
        objects: S,
        max_part_bytes: usize,
        cache_bytes: usize,
        read_budget_bytes: usize,
    ) -> Result<Self> {
        Self::start_with_budget(
            objects,
            max_part_bytes,
            cache_bytes,
            read_budget_bytes,
            true,
        )
    }

    fn start_with_budget(
        objects: S,
        max_part_bytes: usize,
        cache_bytes: usize,
        read_budget_bytes: usize,
        include_recovery: bool,
    ) -> Result<Self> {
        let mut tier = Self::start_with_cache_stats(objects, max_part_bytes, cache_bytes)?;
        let budget = ReadBudget::new(read_budget_bytes, include_recovery);
        tier.read_budget = Some(Arc::new(budget));
        Ok(tier)
    }

    /// Extend [`ColdTier::start_with_shared_read_budget`] to include archive
    /// uploads and verification on this tier, including scheduler submissions.
    /// The worker reserves twice the pinned file length before reading its body.
    /// It retains the verified source for conditional PUT retries alongside at
    /// most one uncached readback. The reservation ends before sending the reply.
    /// Queued descriptors and uncollected receipts hold no body bytes.
    ///
    /// Like cold misses and recovery, the worker can evict idle entries but never
    /// waits for space. Insufficient space (including a zero budget for nonempty
    /// parts) returns [`ContractError::StorageIo`] through the job's reply. Retry
    /// after other owners release their bytes. A part larger than half the limit
    /// cannot be archived. See [`ColdTier::read_budget_stats`] for all charges and
    /// refusals. Only actual evictions contribute to [`ColdTier::cache_stats`]
    /// during archiving.
    ///
    /// This bounds encoded payloads only. Spare capacity, allocator overhead,
    /// decoding scratch, indexes, metadata and object-store internals are outside
    /// the limit. It does not bound process RSS.
    pub fn start_with_shared_body_budget(
        objects: S,
        max_part_bytes: usize,
        cache_bytes: usize,
        body_budget_bytes: usize,
    ) -> Result<Self> {
        Self::start_inner(
            objects,
            max_part_bytes,
            cache_bytes,
            true,
            Some(Arc::new(ReadBudget::new(body_budget_bytes, true))),
        )
    }

    /// A label-free snapshot, or `None` for tiers without a read budget.
    /// This never takes the fill slot or cache mutex.
    pub fn read_budget_stats(&self) -> Option<ColdReadBudgetStats> {
        self.read_budget.as_ref().map(|budget| *budget.stats.lock())
    }
}

pub(super) struct ReadBudget {
    pub(super) include_recovery: bool,
    stats: Mutex<ColdReadBudgetStats>,
}

pub(super) struct ReadReservation {
    budget: Arc<ReadBudget>,
    bytes: usize,
}

impl Drop for ReadReservation {
    fn drop(&mut self) {
        self.budget.stats.lock().used_bytes -= self.bytes;
    }
}

impl ReadBudget {
    fn new(budget_bytes: usize, include_recovery: bool) -> Self {
        Self {
            include_recovery,
            stats: Mutex::new(ColdReadBudgetStats {
                budget_bytes,
                ..Default::default()
            }),
        }
    }

    // Admissions serialize under the cache mutex, including during reclamation.
    // Reader drops can release bytes at any time.
    pub(super) fn reserve(
        self: &Arc<Self>,
        cache: &mut Cache,
        bytes: usize,
    ) -> Result<ReadReservation> {
        let mut stats = self.stats.lock();
        let available = stats.budget_bytes - stats.used_bytes;
        if bytes > available && bytes <= stats.budget_bytes {
            // Eviction may drop the last reference and take this same mutex.
            drop(stats);
            cache.reclaim_idle(bytes - available);
            stats = self.stats.lock();
        }
        if bytes > stats.budget_bytes - stats.used_bytes {
            return Err(stats.reject());
        }
        stats.used_bytes += bytes;
        Ok(ReadReservation {
            budget: self.clone(),
            bytes,
        })
    }
}

// Only the opted-in worker shares the cache. Never acquire the fill slot here.
// A download or recovery may be stalled in object I/O while we decide admission.
pub(super) struct ArchiveAdmission {
    pub(super) budget: Arc<ReadBudget>,
    pub(super) cache: Arc<Mutex<Cache>>,
}

impl ArchiveAdmission {
    pub(super) fn reserve(&self, len: usize) -> Result<ReadReservation> {
        // An unrepresentable pair exceeds every configurable byte limit.
        let bytes = len
            .checked_mul(2)
            .ok_or_else(|| self.budget.stats.lock().reject())?;
        self.budget.reserve(&mut self.cache.lock(), bytes)
    }
}

impl Cache {
    fn reclaim_idle(&mut self, mut needed: usize) {
        // The cache mutex prevents new hits. Use ownership only to choose
        // victims: the reservation's Drop is the sole authority for refunds.
        let idle = |data: &ReadOnlyPart| Arc::strong_count(&data.0) == 1;
        let reclaimable: usize = self
            .entries
            .iter()
            .filter(|(_, data)| idle(data))
            .map(|(_, data)| data.0.bytes.len())
            .sum();
        if reclaimable < needed {
            return;
        }
        self.entries.retain(|(_, data)| {
            if needed == 0 || !idle(data) {
                return true;
            }
            needed = needed.saturating_sub(data.0.bytes.len());
            let capacity = data.0.bytes.capacity();
            self.used -= capacity;
            if let Some(stats) = &mut self.stats {
                stats.record_eviction(capacity as u64);
            }
            false
        });
    }
}
