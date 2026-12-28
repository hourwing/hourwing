// SPDX-License-Identifier: Apache-2.0

use super::super::super::ColdPodMetricsEstimate;
use super::super::{ColdPodMetricsSegmentsEstimate, ColdPodMetricsTieredEstimate, TimeRange};
use super::{
    check_time, Clock, ColdIndexError, ColdPodError, ColdPodMetricsSegmentRead, ColdWindowError,
    ContractError, ObjectReads, RealFs, Remaining, Result, SharedPoolLock,
};
use crate::store_pool::cold_index::estimate::ColdL1EstimateBudget;
use crate::WindowQueryError;

impl ColdPodMetricsSegmentRead<'_> {
    /// Preview [`Self::read_tiered`] using retained file metadata only. Pass
    /// `source.receipts.len()` for the same admission rule as the read. No
    /// receipt, object, hot row or part body is opened, and the plan is reusable.
    ///
    /// `samples` uses the sample index before hot work spends any probes.
    /// [`Self::read_tiered_samples_only`] can therefore fetch more objects
    /// than this preview suggests. For the `archive` ceiling, assume
    /// hot work can consume all index probes and include the extra parts the
    /// shared batch reader may fetch for exemplars. The two selections share
    /// the planner budget and may conservatively refuse a tight request.
    ///
    /// Neither staging nor L0 costs a GET. Only the read checks hot work,
    /// receipts, projection, object contents, decoded limits and final winners.
    /// A preview grants no access and reserves no resources.
    pub fn estimate_tiered<C: Clock>(
        &self,
        pool: &impl SharedPoolLock<RealFs, C>,
        receipt_count: usize,
    ) -> Result<ColdPodMetricsTieredEstimate> {
        check_time(self.clock, self.deadline)?;
        let mut left = Remaining::new(self.limits, self.bindings.len());
        let mut bytes = self.estimate_bytes;
        let mut samples = ColdPodMetricsSegmentsEstimate::new(self, &mut bytes)?;
        let mut archive = ColdPodMetricsSegmentsEstimate::new(self, &mut bytes)?;
        for binding in &self.bindings {
            check_time(self.clock, self.deadline)?;
            self.snapshot
                .check_snapshot(pool, std::slice::from_ref(binding))?;
            let (window, grants) = self.snapshot.binding_grants(binding);
            let mut limits = left.admit(receipt_count);
            limits.window.max_parts = limits.window.max_parts.min(left.gets);
            check_time(self.clock, self.deadline)?;
            let guard = pool.lock_exclusive();
            // A directory fork need not move the manifest or committed cut.
            self.snapshot.live_directory::<C>(&guard)?;
            let index = &self.snapshot.index;
            let selected = index
                .samples
                .estimate_batch::<RealFs, C>(
                    &guard,
                    &grants,
                    &binding.ids,
                    window,
                    ColdL1EstimateBudget {
                        max_series: limits.max_series,
                        query: limits.query,
                        max_unique_parts: limits.window.max_parts,
                        max_unique_bytes: limits.window.max_backfill_bytes,
                    },
                )
                .map_err(ColdWindowError::from)
                .map_err(metadata_error)?;
            // Header-only selection is a superset even when the hot pin
            // leaves no probes. Charge both passes but only one GET union.
            limits.query.max_index_blocks = 0;
            limits.query.max_examined_parts -= selected.examined_parts;
            limits.query.max_candidates = limits
                .query
                .max_candidates
                .min(left.batch.query.max_candidates - selected.candidates);
            let union = index
                .estimate_batch::<C>(&guard, &grants, &binding.ids, window, limits)
                .map_err(metadata_error)?;
            drop(guard);
            check_time(self.clock, self.deadline)?;
            if selected.parts.len() > union.parts.len()
                || selected.unique_bytes > union.unique_bytes
            {
                return Err(ColdPodError::StaleSnapshot.into());
            }
            left.charge(0, union.parts.len(), union.unique_bytes)?;
            samples.push(cost(
                binding.range,
                selected.parts.len(),
                selected.unique_bytes,
            ));
            archive.push(cost(binding.range, union.parts.len(), union.unique_bytes));
        }
        self.snapshot.check_snapshot(pool, &self.bindings)?;
        check_time(self.clock, self.deadline)?;
        Ok(ColdPodMetricsTieredEstimate { samples, archive })
    }
}

fn cost(covered_l1: TimeRange, parts: usize, bytes: usize) -> ColdPodMetricsEstimate {
    let query = ObjectReads {
        gets: parts as u64,
        bytes: bytes as u64,
    };
    ColdPodMetricsEstimate {
        covered_l1,
        recovery: ObjectReads::default(),
        query,
        total: query,
    }
}

fn metadata_error(error: ColdWindowError) -> ColdPodError {
    match error {
        ColdWindowError::Read(WindowQueryError::Contract(ContractError::StorageIo(_)))
        | ColdWindowError::Index(ColdIndexError::Storage(ContractError::StorageIo(_))) => {
            ContractError::StorageIo("cold Pod metadata unavailable".into()).into()
        }
        other => ColdPodError::Cold(other),
    }
}
