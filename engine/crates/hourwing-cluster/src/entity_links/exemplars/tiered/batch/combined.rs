// SPDX-License-Identifier: Apache-2.0
//! Explicit sample and trace evidence for one Pod at one committed cut.

use super::{
    BTreeMap, Clock, ColdBatchSeries, ColdPodRequest, ColdWindowAccess, ColdWindowSource,
    DataLinkBinding, DirectoryObjects, ExemplarGrant, ExemplarLink, ExemplarLinks, L1Window,
    LinkError, PartObjects, RealFs, Result, SeriesId, SharedPoolLock, TieredExemplarBatch,
    TieredExemplarBudget, TimedSample,
};

#[derive(Debug, PartialEq)]
pub struct TieredCombinedBatch<'g> {
    exemplars: TieredExemplarBatch<'g>,
    // Reuse the native allocation. Only the authorized links survive the
    // projection, never the original exemplar values or arbitrary labels.
    series: Vec<ColdBatchSeries>,
    pub l1: ColdWindowAccess,
}

impl<'g> TieredCombinedBatch<'g> {
    pub fn exemplars(&self) -> &TieredExemplarBatch<'g> {
        &self.exemplars
    }

    /// In request order. Each column keeps its own timestamps, origins and
    /// empty results. The binding is the registered target for links only.
    pub fn sources(
        &self,
    ) -> impl ExactSizeIterator<
        Item = (
            SeriesId,
            DataLinkBinding,
            &[TimedSample],
            &[ExemplarLink<'g>],
        ),
    > {
        self.exemplars
            .sources()
            .zip(&self.series)
            .map(|((id, binding, links), item)| (id, binding, item.samples.as_slice(), links))
    }
}

// Check the host's sample policy by registered ID, even on an empty read.
// Only the sample issuer supplies windows for the first native policy map.
pub(super) fn authorize(
    requests: &[(&ExemplarLinks<'_>, ExemplarGrant<'_>)],
    policy: &BTreeMap<SeriesId, ColdPodRequest<'_>>,
    window: L1Window,
) -> Result<BTreeMap<SeriesId, L1Window>> {
    let mut windows = BTreeMap::new();
    for &(bound, grant) in requests {
        let id = bound.series.series_id;
        let sample = policy.get(&id).ok_or(LinkError::Forbidden)?;
        if sample.owner != bound.owner
            || sample.pod_uid != grant.pod_uid
            || sample.metric != bound.metric
            || sample.window.tablet_id != window.tablet_id
            || sample.window.scope_id != window.scope_id
            || sample.window.range != window.range
            || sample.window.watermark != window.watermark
        {
            return Err(LinkError::Forbidden);
        }
        windows.insert(id, sample.window);
    }
    Ok(windows)
}

impl ExemplarLinks<'_> {
    /// As in [Self::read_tiered_batch], plus independent trusted sample
    /// grants keyed by series ID for this exact owner, UID, metric, window
    /// and cut. A trace grant may cover a wider interval. Both columns use
    /// one native read, scan budget, deadline and archive union. Samples
    /// retain their native payload budget, links their output budget.
    pub fn read_tiered_batch_combined<'g, C: Clock>(
        requests: &[(&Self, ExemplarGrant<'g>)],
        sample_grants: &BTreeMap<SeriesId, ColdPodRequest<'_>>,
        pool: &impl SharedPoolLock<RealFs, C>,
        window: L1Window,
        source: ColdWindowSource<'_, DirectoryObjects>,
        budget: TieredExemplarBudget,
    ) -> Result<TieredCombinedBatch<'g>> {
        Self::read_tiered_batch_combined_with_objects(
            requests,
            sample_grants,
            pool,
            window,
            source,
            budget,
        )
    }

    /// Like [Self::read_tiered_batch_combined] with a host-selected archive.
    /// The host binds the backend, namespace and receipts to the authenticated
    /// route. Never select them from query fields. Use a separate empty
    /// projection and retain the originals for receipt verification.
    ///
    /// Supply an exclusive stats-enabled tier with zero cache bytes, e.g.
    /// `ColdTier::start_with_cache_stats(objects, max_part_bytes, 0)` with
    /// [`S3Objects`](hourwing_tablet_store::cold_s3::S3Objects).
    ///
    /// The native reader releases the pool lock before synchronous object
    /// I/O and revalidates the cut afterwards. A late or failed read rejects
    /// the entire batch.
    pub fn read_tiered_batch_combined_with_objects<'g, C: Clock, S: PartObjects>(
        requests: &[(&Self, ExemplarGrant<'g>)],
        sample_grants: &BTreeMap<SeriesId, ColdPodRequest<'_>>,
        pool: &impl SharedPoolLock<RealFs, C>,
        window: L1Window,
        source: ColdWindowSource<'_, S>,
        budget: TieredExemplarBudget,
    ) -> Result<TieredCombinedBatch<'g>> {
        let (exemplars, series, l1) =
            Self::read_batch(requests, Some(sample_grants), pool, window, source, budget)?;
        Ok(TieredCombinedBatch {
            exemplars,
            series,
            l1,
        })
    }

    pub(super) fn check_samples(
        &self,
        rows: &[TimedSample],
        window: L1Window,
        confirmed: impl Fn(SeriesId, i64) -> Result<bool>,
    ) -> Result<()> {
        let mut prev = None;
        for row in rows {
            let ts = row.timestamp_ms;
            if row.series_id != self.series.series_id
                || !(window.range.min_ts..=window.range.max_ts).contains(&ts)
                || prev.is_some_and(|last| ts <= last)
                || row.origin < self.series.first_origin
                || !row.origin.is_visible_at(window.watermark)
                || !confirmed(row.series_id, ts)?
            {
                return Err(LinkError::Unavailable);
            }
            prev = Some(ts);
        }
        Ok(())
    }
}
