// SPDX-License-Identifier: Apache-2.0
//! Exact series across disjoint placements of the granted Pod.
//! No lookup of external targets and no inference from the observed points.

pub mod combined;
pub mod revalidate;

use super::{
    consistent_uids, read_error, AuthorizedPool, AuthorizedWindow, ColdL1Scope, ColdWindowSource,
    DirectoryObjects, EntitySelection, ExemplarBudget, ExemplarGrant, ExemplarLink, ExemplarLinks,
    ExemplarPlan, L1Window, LinkError, Result, TieredExemplarBudget,
};
use crate::entity_links::DataLinkBinding;
use hourwing_faultfs::RealFs;
use hourwing_tablet_contract::series::entity::EntityScope;
use hourwing_tablet_contract::{Clock, SeriesId, TimeRange};
use hourwing_tablet_store::{PersistentTabletPool, SharedPoolLock};
use std::cell::Cell;
use std::mem::size_of;

const MAX_PLACEMENTS: usize = 1024;

/// One source, series and committed cut, even if every confirmed interval is
/// empty. Only the requested intersection of each path is disclosed.
#[derive(Debug, Eq, PartialEq)]
pub struct TieredExemplarSegments<'g> {
    pub owner: EntityScope<'g>,
    pub pod_uid: &'g str,
    pub series_id: SeriesId,
    pub binding: DataLinkBinding,
    pub window: TimeRange,
    pub manifest_seq: u64,
    pub directory_reset_gen: u64,
    pub plan: ExemplarPlan<'g>,
    covered: Vec<TimeRange>,
}

impl<'g> TieredExemplarSegments<'g> {
    /// Ordered, disjoint placements. An empty slice means that the identity
    /// was confirmed but there was no eligible committed trace/span pair.
    pub fn segments(&self) -> impl Iterator<Item = (TimeRange, &[ExemplarLink<'g>])> {
        let mut remaining = self.plan.links.as_slice();
        self.covered.iter().map(move |&range| {
            let end =
                remaining.partition_point(|r| r.link.confirmed_by.timestamp_ms <= range.max_ts);
            let (links, rest) = remaining.split_at(end);
            remaining = rest;
            (range, links)
        })
    }

    /// Prefix, interior holes and suffix without evidence for this UID. Do
    /// not disclose which gaps were occupied by a different Pod.
    pub fn unconfirmed_ranges(&self) -> impl Iterator<Item = TimeRange> + use<'g, '_> {
        gaps(self.window, self.covered.iter().copied())
    }
}

fn gaps(
    window: TimeRange,
    covered: impl Iterator<Item = TimeRange>,
) -> impl Iterator<Item = TimeRange> {
    let mut next = Some(window.min_ts);
    covered
        .map(Some)
        .chain(std::iter::once(None))
        .filter_map(move |range| {
            let start = next?;
            if let Some(range) = range {
                next = range.max_ts.checked_add(1);
                TimeRange::half_open(start, range.min_ts).ok()
            } else {
                TimeRange::inclusive(start, window.max_ts).ok()
            }
        })
}

impl TieredExemplarBudget {
    // Reserve disjoint shares for costs the native reader cannot return
    // before filtering or deduplication. max_part_bytes is per file.
    fn split_scans(&mut self, count: usize) -> Result<()> {
        if count == 0 {
            return Err(LinkError::Unknown);
        }
        self.query.max_examined_parts /= count;
        self.query.max_index_blocks /= count;
        self.query.max_candidates /= count;
        self.limits.max_parts /= count;
        self.limits.max_selected_rows /= count as u64;
        self.limits.max_payload_bytes /= count;
        self.limits.max_series_quota /= count;
        if self.limits.max_selected_rows == 0 {
            return Err(LinkError::Budget);
        }
        Ok(())
    }
}

impl ExemplarLinks<'_> {
    /// Opt in to all confirmed placements within one authenticated grant.
    /// As in [Self::read_tiered], use a serving pool, an empty projection
    /// outside the pool and a zero-cache DirectoryObjects tier. The complete
    /// request must be covered by the grant at the current committed cut.
    /// No matching placement anywhere is [LinkError::Unknown].
    ///
    /// One selection (1 MiB), at most 1024 placements, one index and one
    /// deadline. Query and window limits are shared equally across actual
    /// placements, so skew may cause conservative rejection. The registration
    /// limit, link count and output bytes apply to the entire result. Any
    /// error, including a synchronous read finishing late, discards it all.
    pub fn read_tiered_segments<'g, C: Clock>(
        &self,
        grant: ExemplarGrant<'g>,
        pool: &impl SharedPoolLock<RealFs, C>,
        window: L1Window,
        source: ColdWindowSource<'_, DirectoryObjects>,
        mut budget: TieredExemplarBudget,
    ) -> Result<TieredExemplarSegments<'g>> {
        let (limit, check) = self.start_tiered(grant, window, &source, &mut budget)?;
        let (before, directory) = {
            let guard = pool.lock_exclusive();
            check()?;
            if guard.root() == source.local_root {
                return Err(LinkError::InvalidInput);
            }
            self.snapshot(&guard, window)?
        };
        // Resolve the full registered definition once, outside the lock.
        // A weak identity in 'before' detects replacement without retaining
        // the directory across storage I/O. History is immutably borrowed.
        check()?;
        let selected = self.select(&directory, window.watermark, grant.pod_uid, window.range)?;
        drop(directory);
        check()?;
        let bytes = budget
            .links
            .max_output_bytes
            .min(ExemplarBudget::MAX.max_output_bytes)
            .checked_sub(
                size_of::<TieredExemplarSegments<'_>>()
                    + grant.owner.namespace.len()
                    + grant.owner.cluster.map_or(0, str::len)
                    + grant.pod_uid.len(),
            )
            .ok_or(LinkError::Budget)?;
        let covered = self.placements(&selected, grant, window.range, bytes, check)?;
        budget.split_scans(covered.len())?;
        budget.limits.max_backfill_bytes /= covered.len();
        let remaining = bytes - covered.capacity() * size_of::<TimeRange>();
        let capacity = limit.min(remaining / TieredExemplarBudget::link_bytes(grant));
        let mut plan = ExemplarPlan {
            tablet: self.tablet,
            watermark: window.watermark,
            links: Vec::new(),
        };

        // Check the projection off-lock even if no L1 overlaps. The native
        // result must also attest zero local hits on every individual read.
        check()?;
        if std::fs::read_dir(source.local_root)
            .map_err(|_| LinkError::Unavailable)?
            .next()
            .is_some()
        {
            return Err(LinkError::InvalidInput);
        }
        let recheck = |live: &PersistentTabletPool<RealFs, C>| {
            check()?;
            let (current, _) = self.snapshot(live, window)?;
            if !before.unchanged(&current) || live.is_poisoned() {
                return Err(LinkError::Unavailable);
            }
            check()
        };
        check()?;
        let mut guard = pool.lock_exclusive();
        recheck(&guard)?;
        let index = guard
            .build_cold_window_index(
                ColdL1Scope {
                    tablet_id: self.tablet,
                    scope_id: self.owner.scope,
                    watermark: window.watermark,
                },
                budget.index,
            )
            .map_err(|e| read_error(e.into()))?;
        for &range in &covered {
            check()?;
            let placement = selected
                .placement_at(grant.series_id, range.min_ts)
                .ok_or(LinkError::Unknown)?;
            // Hand the checked guard to the native pin. It drops the lock
            // before file/object I/O and revalidates its own pin afterwards.
            self.append_tiered(
                AuthorizedWindow {
                    grant,
                    window: L1Window { range, ..window },
                    placement,
                    selected: &selected,
                    budget,
                    capacity,
                },
                &AuthorizedPool::<C, _> {
                    pool,
                    first: Cell::new(Some(guard)),
                },
                &index,
                ColdWindowSource {
                    local_root: source.local_root,
                    tier: source.tier,
                    receipts: source.receipts,
                },
                &mut plan,
                check,
            )?;
            check()?;
            guard = pool.lock_exclusive();
            // Also covers the last (possibly empty) interval, after the
            // native recheck. Keep this guard until the next pin or return.
            recheck(&guard)?;
        }
        Ok(TieredExemplarSegments {
            owner: grant.owner,
            pod_uid: grant.pod_uid,
            series_id: grant.series_id,
            binding: self.binding,
            window: window.range,
            manifest_seq: before.manifest,
            directory_reset_gen: before.reset,
            plan,
            covered,
        })
    }

    fn placements(
        &self,
        selected: &EntitySelection<'_>,
        grant: ExemplarGrant<'_>,
        requested: TimeRange,
        bytes: usize,
        check: impl Fn() -> Result<()>,
    ) -> Result<Vec<TimeRange>> {
        let max = (bytes / size_of::<TimeRange>()).min(MAX_PLACEMENTS);
        let mut covered = Vec::<TimeRange>::new();
        let id = grant.series_id;
        for range in selected.windows(id) {
            check()?;
            let path = selected
                .placement_at(id, range.min_ts)
                .ok_or(LinkError::Unknown)?;
            if path.owner != grant.owner {
                return Err(LinkError::Forbidden);
            }
            if path.pod_uid != grant.pod_uid || !consistent_uids(self.series, path) {
                continue;
            }
            let validity = match path.until_ms {
                Some(end) => TimeRange::half_open(path.from_ms, end),
                None => TimeRange::inclusive(path.from_ms, i64::MAX),
            }
            .map_err(|_| LinkError::Unknown)?;
            if validity.intersect(requested) != Some(range)
                || selected.placement_at(id, range.max_ts) != Some(path)
                || covered
                    .last()
                    .is_some_and(|last| last.max_ts >= range.min_ts)
            {
                return Err(LinkError::Unknown);
            }
            let n = covered.len();
            if n == max {
                return Err(LinkError::Budget);
            }
            if n == covered.capacity() {
                covered
                    .try_reserve_exact(n.max(1).min(max - n))
                    .map_err(|_| LinkError::Budget)?;
                if covered.capacity() > max {
                    return Err(LinkError::Budget);
                }
            }
            covered.push(range);
        }
        Ok(covered)
    }
}
