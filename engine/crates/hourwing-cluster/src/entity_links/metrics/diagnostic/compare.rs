// SPDX-License-Identifier: Apache-2.0
//! Adjacent closed windows on one authorized Pod snapshot.

use super::super::OriginSeq;
use super::{
    Clock, DiagnosticLinks, DiagnosticView, Fs, LinkError, MetricBudget, PersistentTabletPool,
    PodMetrics, Result, SeriesId, SourceGrant, TimeRange,
};

/// The last reading of `before` is the baseline of `after`. Counter
/// increments ending at that instant belong to `before` only. Each side
/// retains its own placement bounds, missing evidence and continuity verdict.
#[derive(Debug, PartialEq)]
pub struct DiagnosticComparison<'a> {
    pub before: DiagnosticView<'a>,
    pub after: DiagnosticView<'a>,
}

impl<'a> DiagnosticLinks<'a> {
    /// Compare `[start_ms, split_ms]` and `[split_ms, end_ms]` in request order.
    /// Require strictly increasing times and the same six current grants per
    /// container as [Self::read_batch], each covering the entire closed range.
    ///
    /// One watermark, deadline and budget cover both windows and all groups.
    /// Series, placement matches and samples count once over the union. Each
    /// window gets half the projection bytes, including its copy of the shared
    /// endpoint. A missing endpoint stays missing on both sides.
    pub fn compare_batch<'q, F: Fs, C: Clock>(
        &self,
        groups: &[&[SourceGrant<'q>]],
        pool: &PersistentTabletPool<F, C>,
        start_ms: i64,
        split_ms: i64,
        end_ms: i64,
        budget: MetricBudget,
    ) -> Result<Vec<DiagnosticComparison<'q>>>
    where
        'a: 'q,
    {
        if start_ms >= split_ms || split_ms >= end_ms {
            return Err(LinkError::InvalidInput);
        }
        let full = TimeRange {
            min_ts: start_ms,
            max_ts: end_ms,
        };
        let left = TimeRange {
            max_ts: split_ms,
            ..full
        };
        let right = TimeRange {
            min_ts: split_ms,
            ..full
        };
        self.read_groups(groups, pool, full, budget, |grant, cut| {
            let series = self.preflight(grant, cut)?;
            // The typed readers check CFS pairing, memory replicas and runtime
            // identity over their entire read window. Keep those checks local.
            let before = self.read_window(grant, left, series, cut)?;
            // The first view already paid for these exact rows. Restore only
            // their slots for the second view and verify every reused witness
            // before the balance can be used by another container.
            cut.remaining.max_samples += endpoint(before.cpu(), split_ms).count()
                + endpoint(before.container(), split_ms).count();
            let after = self.read_window(grant, right, series, cut)?;
            if !endpoint(before.cpu(), split_ms).eq(endpoint(after.cpu(), split_ms))
                || !endpoint(before.container(), split_ms).eq(endpoint(after.container(), split_ms))
            {
                return Err(LinkError::Unavailable);
            }
            Ok(DiagnosticComparison { before, after })
        })
    }
}

// Placement ranges are clipped to each window. Compare the ordered committed
// readings themselves, including all HA replicas, stale markers and invalids.
fn endpoint<'m, R, V>(
    metrics: &'m PodMetrics<'m, R, V>,
    ts: i64,
) -> impl Iterator<Item = (SeriesId, OriginSeq, &'m V)> {
    metrics.sources.iter().flat_map(move |source| {
        let rows = &source.samples;
        let start = rows.partition_point(|r| r.timestamp_ms < ts);
        rows[start..]
            .iter()
            .take_while(move |r| r.timestamp_ms == ts)
            .map(|r| (r.series_id, r.origin, &r.value))
    })
}
