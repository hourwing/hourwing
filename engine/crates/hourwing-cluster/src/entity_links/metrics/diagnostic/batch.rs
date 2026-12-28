// SPDX-License-Identifier: Apache-2.0
//! All-or-nothing diagnosis of an explicit list of containers in one Pod.

use super::super::grow;
use super::{
    Clock, DiagnosticLinks, DiagnosticView, Fs, LinkError, MetricBudget, PersistentTabletPool,
    PodGrant, ReadCut, Result, SourceGrant, TimeRange,
};
use std::mem::size_of;
use std::time::Instant;

impl<'a> DiagnosticLinks<'a> {
    /// Hard limit on the number of independently authorized containers per read.
    pub const MAX_CONTAINERS: usize = 16;

    /// Supply one to [Self::MAX_CONTAINERS] groups of six current source grants.
    /// All must name distinct containers on the same owner, tablet and Pod UID.
    /// Validate the entire list before accessing the pool. Return one original
    /// [DiagnosticView] per group in request order, or discard the whole batch.
    ///
    /// One committed watermark, deadline, series, sample and placement budget
    /// cover all groups. After reserving the grant list and result vector, split
    /// the remaining bytes equally among containers, then between projections
    /// as in [Self::read]. Unused bytes cannot be borrowed by a larger container.
    pub fn read_batch<'q, F: Fs, C: Clock>(
        &self,
        groups: &[&[SourceGrant<'q>]],
        pool: &PersistentTabletPool<F, C>,
        window: TimeRange,
        budget: MetricBudget,
    ) -> Result<Vec<DiagnosticView<'q>>>
    where
        'a: 'q,
    {
        self.read_groups(groups, pool, window, budget, |grant, cut| {
            self.read_one(grant, cut)
        })
    }

    pub(super) fn read_groups<'q, F: Fs, C: Clock, V>(
        &self,
        groups: &[&[SourceGrant<'q>]],
        pool: &PersistentTabletPool<F, C>,
        window: TimeRange,
        mut budget: MetricBudget,
        read: impl Fn(PodGrant<'q>, &mut ReadCut<'_, F, C>) -> Result<V>,
    ) -> Result<Vec<V>>
    where
        'a: 'q,
    {
        let start = Instant::now();
        let (first, rest) = groups.split_first().ok_or(LinkError::InvalidInput)?;
        if groups.len() > Self::MAX_CONTAINERS {
            return Err(LinkError::Budget);
        }
        let first = self.authorize(first, window)?;
        budget.max_bytes = budget
            .max_bytes
            .min(MetricBudget::MAX.max_bytes)
            .checked_sub(size_of::<Vec<V>>())
            .ok_or(LinkError::Budget)?;
        let mut subjects = Vec::new();
        grow(&mut subjects, groups.len(), &mut budget.max_bytes)?;
        subjects.push(first);
        for group in rest {
            let grant = self.authorize(group, window)?;
            if grant.tablet != first.tablet || grant.pod_uid != first.pod_uid {
                return Err(LinkError::Forbidden);
            }
            if subjects.iter().any(|s| s.container == grant.container) {
                return Err(LinkError::InvalidInput);
            }
            subjects.push(grant);
        }

        let mut views = Vec::new();
        grow(&mut views, groups.len(), &mut budget.max_bytes)?;
        budget.max_bytes /= groups.len();
        let mut cut = ReadCut::open(pool, first, start, budget)?;
        for grant in subjects {
            views.push(read(grant, &mut cut)?);
        }
        cut.check()?;
        Ok(views)
    }
}
