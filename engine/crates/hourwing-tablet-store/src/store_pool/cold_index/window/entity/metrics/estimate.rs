// SPDX-License-Identifier: Apache-2.0

use super::{
    BatchReceiptLimits, Clock, ColdPodError, ColdPodMetricsRead, ContractError, MetricBinding,
    MetricSnapshot, ObjectReads, RealFs, RestartCandidates, Result, SharedPoolLock, TimeRange,
};
use crate::store_pool::cold_index::{
    receipts::batch::BatchReceiptEstimate, window::ColdWindowError, ColdIndexError,
};
use crate::WindowQueryError;

/// Uncached GET and encoded byte ceilings for one confirmed interval.
/// A shared part contributes once per phase, even when no sample wins.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ColdPodMetricsEstimate {
    pub covered_l1: TimeRange,
    pub recovery: ObjectReads,
    pub query: ObjectReads,
    pub total: ObjectReads,
}

impl ColdPodMetricsEstimate {
    pub(super) fn from_batch(covered_l1: TimeRange, batch: BatchReceiptEstimate) -> Self {
        Self {
            covered_l1,
            recovery: batch.recovery,
            query: batch.query,
            total: batch.total,
        }
    }
}

impl ColdPodMetricsRead<'_> {
    /// Preview [`Self::read`] from retained file metadata alone. No receipts
    /// or object requests are needed. The estimate grants no access and
    /// reserves nothing. The read still checks the snapshot, object contents
    /// and decoded payload and series limits.
    pub fn estimate<C: Clock>(
        &self,
        pool: &impl SharedPoolLock<RealFs, C>,
    ) -> Result<ColdPodMetricsEstimate> {
        self.estimate_with(pool, RestartCandidates::WithExemplars)
    }

    /// Preview [`Self::read_samples_only`] with the metadata checks and limits
    /// of [`Self::estimate`]. Skip only the exemplar supplement. Mixed parts
    /// selected for samples and unverified candidates still cost their full
    /// encoded length in both phases. The plan remains available for reading.
    pub fn estimate_samples_only<C: Clock>(
        &self,
        pool: &impl SharedPoolLock<RealFs, C>,
    ) -> Result<ColdPodMetricsEstimate> {
        self.estimate_with(pool, RestartCandidates::SamplesOnly)
    }

    fn estimate_with<C: Clock>(
        &self,
        pool: &impl SharedPoolLock<RealFs, C>,
        candidates: RestartCandidates,
    ) -> Result<ColdPodMetricsEstimate> {
        let batch = self
            .snapshot
            .estimate_binding(pool, &self.binding, self.limits, candidates)?;
        self.snapshot
            .check_snapshot(pool, std::slice::from_ref(&self.binding))?;
        Ok(ColdPodMetricsEstimate::from_batch(
            self.binding.range,
            batch,
        ))
    }
}

impl MetricSnapshot<'_> {
    pub(super) fn estimate_binding<C: Clock>(
        &self,
        pool: &impl SharedPoolLock<RealFs, C>,
        binding: &MetricBinding<'_>,
        limits: BatchReceiptLimits,
        candidates: RestartCandidates,
    ) -> Result<BatchReceiptEstimate> {
        self.check_snapshot(pool, std::slice::from_ref(binding))?;
        let (window, grants) = self.binding_grants(binding);
        let guard = pool.lock_exclusive();
        // A directory fork need not move the committed cut or manifest.
        // Verify its identity inside the planner's own critical section.
        self.live_directory::<C>(&guard)?;
        let read = match candidates {
            RestartCandidates::WithExemplars => self.index.with_exemplars(),
            RestartCandidates::SamplesOnly => self.index.samples_only(),
        };
        read.estimate_batch_with_receipts::<C>(&guard, &grants, &binding.ids, window, limits)
            .map_err(|error| match error {
                // The underlying stat error identifies a physical part.
                ColdWindowError::Read(WindowQueryError::Contract(ContractError::StorageIo(_)))
                | ColdWindowError::Index(ColdIndexError::Storage(ContractError::StorageIo(_))) => {
                    ContractError::StorageIo("cold Pod metadata unavailable".into()).into()
                }
                other => ColdPodError::Cold(other),
            })
    }
}
