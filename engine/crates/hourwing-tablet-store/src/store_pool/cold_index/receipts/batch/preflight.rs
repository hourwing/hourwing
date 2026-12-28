// SPDX-License-Identifier: Apache-2.0

use super::{
    BatchReceiptLimits, BatchReceiptWork, Clock, ColdIndexError, ColdWindowIndex, L1Window,
    ObjectReads, PersistentTabletPool, RealFs, Result, SeriesId, WindowRead,
};
use crate::store_pool::cold_index::window::batch::ColdBatchEstimate;
use std::collections::BTreeMap;

/// Upper bounds for the current snapshot and retained file lengths.
#[derive(Debug, PartialEq, Eq)]
pub struct BatchReceiptEstimate {
    /// One selection, including shared references and exemplar-only parts.
    pub window: ColdBatchEstimate,
    /// Conservative planner and snapshot charges for the complete read.
    pub work: BatchReceiptWork,
    /// One uncached GET per unique part to recover receipts.
    pub recovery: ObjectReads,
    /// One further uncached GET per unique part for the reader.
    pub query: ObjectReads,
    /// GETs and encoded bytes across both phases. No cross-phase deduplication.
    pub total: ObjectReads,
}

impl ColdWindowIndex {
    /// Preview [`Self::query_batch_with_receipts`] with the same independent
    /// grants, live pool, request order and limits. Like [`Self::estimate_batch`],
    /// this only checks local metadata for the selected originals. It opens no
    /// bodies, recovers no receipts and makes no object requests.
    ///
    /// [`BatchReceiptLimits::total`] bounds planning work. The two object
    /// budgets are enforced separately, without assuming any cache hits.
    /// This estimate grants no access and reserves nothing. The reader still
    /// revalidates the snapshot, grants, projection, tier, bindings and data,
    /// and enforces decoded payload and visible-series limits.
    pub fn estimate_batch_with_receipts<C: Clock>(
        &self,
        pool: &PersistentTabletPool<RealFs, C>,
        grants: &BTreeMap<SeriesId, L1Window>,
        series: &[SeriesId],
        request: L1Window,
        limits: BatchReceiptLimits,
    ) -> Result<BatchReceiptEstimate> {
        self.with_exemplars()
            .estimate_batch_with_receipts(pool, grants, series, request, limits)
    }
}

impl WindowRead<'_> {
    pub(in crate::store_pool::cold_index) fn estimate_batch_with_receipts<C: Clock>(
        &self,
        pool: &PersistentTabletPool<RealFs, C>,
        grants: &BTreeMap<SeriesId, L1Window>,
        series: &[SeriesId],
        request: L1Window,
        limits: BatchReceiptLimits,
    ) -> Result<BatchReceiptEstimate> {
        let batch = limits.selection_limits();
        let window = self.estimate_batch(pool, grants, series, request, batch)?;
        limits.check_probes(batch, window.access)?;
        let unique = window.parts.len();
        let (work, _) = limits.charge(
            window.access,
            window.candidates,
            unique,
            pool.part_and_retry_counts().1,
        )?;
        // estimate_batch already charged the reader's backfill limit. The
        // same encoded union must independently fit recovery's byte budget.
        if window.unique_bytes > limits.recovery.bytes {
            return Err(ColdIndexError::QueryBudget.into());
        }
        let (phase, total) = phase_and_total(unique, window.unique_bytes)?;
        Ok(BatchReceiptEstimate {
            window,
            work,
            recovery: phase,
            query: phase,
            total,
        })
    }
}

pub(super) fn phase_and_total(unique: usize, bytes: usize) -> Result<(ObjectReads, ObjectReads)> {
    let phase = ObjectReads {
        gets: u64::try_from(unique).map_err(|_| ColdIndexError::QueryBudget)?,
        bytes: u64::try_from(bytes).map_err(|_| ColdIndexError::QueryBudget)?,
    };
    Ok((phase, both_phases(phase)?))
}

fn both_phases(phase: ObjectReads) -> Result<ObjectReads> {
    let twice = |n: u64| n.checked_mul(2).ok_or(ColdIndexError::QueryBudget);
    Ok(ObjectReads {
        gets: twice(phase.gets)?,
        bytes: twice(phase.bytes)?,
    })
}

#[test]
fn combined_reads_reject_overflow_in_either_counter() {
    let half = u64::MAX / 2;
    let phase = ObjectReads {
        gets: half,
        bytes: half,
    };
    assert_eq!(
        both_phases(phase).unwrap(),
        ObjectReads {
            gets: half * 2,
            bytes: half * 2,
        }
    );
    for excess in [
        ObjectReads {
            gets: half + 1,
            ..phase
        },
        ObjectReads {
            bytes: half + 1,
            ..phase
        },
    ] {
        assert_eq!(both_phases(excess), Err(ColdIndexError::QueryBudget.into()));
    }
}
