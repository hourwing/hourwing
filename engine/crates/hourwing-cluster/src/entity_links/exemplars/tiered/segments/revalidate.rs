// SPDX-License-Identifier: Apache-2.0
//! Recheck a local batch before use. Only the trusted Pod history and the
//! authenticated grant can change. Neither operation contacts a trace store.

use super::super::Evidence;
use super::{
    AuthorizedPool, Clock, ColdWindowSource, DirectoryObjects, ExemplarBudget, ExemplarGrant,
    ExemplarLink, ExemplarLinks, L1Window, LinkError, RealFs, Result, SharedPoolLock,
    TieredExemplarBudget, TieredExemplarSegments, TimeRange,
};
use hourwing_tablet_contract::SeriesDef;
use std::cell::Cell;
use std::mem::size_of;
use std::time::Instant;

/// Keep one instance per trusted issuer, serving pool, archive, projection,
/// receipt set and complete registered series. Replace it on any change of
/// provenance, including a change of what a trace source ID denotes. A new
/// instance cannot take over pending references, even with identical paths,
/// labels, numeric IDs and manifest numbers.
pub struct TieredExemplarHost<'s, L> {
    pool: &'s L,
    source: ColdWindowSource<'s, DirectoryObjects>,
    series: &'s SeriesDef,
}

/// An in-process original, with no constructor from a mutable public plan.
/// Consumed on every recheck, including denial or read failure. No history,
/// old grant, directory pin or file handle is copied into the batch.
pub struct TieredExemplarCandidates<'h, 'g, L> {
    host: &'h TieredExemplarHost<'h, L>,
    evidence: Evidence,
    original: TieredExemplarSegments<'g>,
}

impl<'g, L> TieredExemplarCandidates<'_, 'g, L> {
    /// Inspect what was issued. This view cannot authorize a later lookup.
    ///
    /// ```compile_fail
    /// use hourwing_cluster::entity_links::exemplars::tiered::segments::revalidate::TieredExemplarCandidates;
    /// fn forge<L>(batch: TieredExemplarCandidates<'_, '_, L>) {
    ///     batch.original().plan.links[0].origin.ordinal += 1;
    /// }
    /// ```
    pub fn original(&self) -> &TieredExemplarSegments<'g> {
        &self.original
    }

    // The issuing read bounded the capacities, count and identity strings.
    // Use its conservative cost per allocated slot, including both raw IDs.
    fn reserve(&self, grant: ExemplarGrant<'_>, budget: &mut TieredExemplarBudget) -> Result<()> {
        let old = &self.original;
        let n = old.plan.links.len();
        let bytes = size_of::<Self>()
            + old.owner.namespace.len()
            + old.owner.cluster.map_or(0, str::len)
            + old.pod_uid.len()
            + old.covered.capacity() * size_of::<TimeRange>()
            + old.plan.links.capacity() * TieredExemplarBudget::link_bytes(grant);
        let links = &mut budget.links;
        links.max_output_bytes = links
            .max_output_bytes
            .min(ExemplarBudget::MAX.max_output_bytes)
            .checked_sub(bytes)
            .ok_or(LinkError::Budget)?;
        links.max_links = links
            .max_links
            .min(ExemplarBudget::MAX.max_links)
            .checked_sub(n)
            .ok_or(LinkError::Budget)?;
        // start_tiered already took the minimum of both scan caps.
        budget.limits.max_selected_rows = budget
            .limits
            .max_selected_rows
            .checked_sub(n as u64)
            .ok_or(LinkError::Budget)?;
        Ok(())
    }
}

impl<'s, L> TieredExemplarHost<'s, L> {
    pub fn new(
        pool: &'s L,
        source: ColdWindowSource<'s, DirectoryObjects>,
        series: &'s SeriesDef,
    ) -> Self {
        Self {
            pool,
            source,
            series,
        }
    }

    /// Opt in at the original read. A detached [TieredExemplarSegments]
    /// lacks proof of its storage instance, definition and original contents.
    pub fn read_candidates<'g, C: Clock>(
        &self,
        registration: &ExemplarLinks<'_>,
        grant: ExemplarGrant<'g>,
        window: L1Window,
        budget: TieredExemplarBudget,
    ) -> Result<TieredExemplarCandidates<'_, 'g, L>>
    where
        L: SharedPoolLock<RealFs, C>,
    {
        let (evidence, original) =
            self.read_batch::<C>(registration, grant, window, None, budget)?;
        Ok(TieredExemplarCandidates {
            host: self,
            evidence,
            original,
        })
    }

    /// Supply a fresh registration and current authorization for the entire
    /// original request. A revoked grant (`None`) is [LinkError::Forbidden].
    /// Only a successful read establishes which references were withdrawn.
    /// Its links are the exact survivors, possibly none, with current ranges.
    /// [LinkError::Unknown] includes absent or conflicting evidence. On **any**
    /// error discard the entire batch, without falling back to old links.
    ///
    /// Candidate links and all newly read links before intersection share the
    /// scan, count, output byte and time caps. Native I/O limits are for the
    /// single reread across all current placements.
    pub fn revalidate<'g, C: Clock>(
        &self,
        registration: &ExemplarLinks<'_>,
        grant: Option<ExemplarGrant<'g>>,
        window: L1Window,
        candidates: TieredExemplarCandidates<'_, '_, L>,
        budget: TieredExemplarBudget,
    ) -> Result<TieredExemplarSegments<'g>>
    where
        L: SharedPoolLock<RealFs, C>,
    {
        let grant = grant.ok_or(LinkError::Forbidden)?;
        self.read_batch::<C>(registration, grant, window, Some(candidates), budget)
            .map(|(_, current)| current)
    }

    fn read_batch<'g, C: Clock>(
        &self,
        registration: &ExemplarLinks<'_>,
        grant: ExemplarGrant<'g>,
        window: L1Window,
        candidates: Option<TieredExemplarCandidates<'_, '_, L>>,
        mut budget: TieredExemplarBudget,
    ) -> Result<(Evidence, TieredExemplarSegments<'g>)>
    where
        L: SharedPoolLock<RealFs, C>,
    {
        let start = Instant::now();
        let (_, check) = registration.start_tiered(grant, window, &self.source, &mut budget)?;
        if registration.series != self.series {
            return Err(LinkError::Forbidden);
        }
        if let Some(batch) = &candidates {
            let old = batch.original();
            if !std::ptr::eq(self, batch.host)
                || old.owner != grant.owner
                || old.pod_uid != grant.pod_uid
                || old.series_id != grant.series_id
                || old.plan.tablet != grant.tablet
                || old.binding != registration.binding
                || old.window != window.range
            {
                return Err(LinkError::Forbidden);
            }
            if old.plan.watermark != window.watermark {
                return Err(LinkError::Unavailable);
            }
            batch.reserve(grant, &mut budget)?;
        } else {
            let overhead = size_of::<TieredExemplarCandidates<'_, '_, L>>()
                - size_of::<TieredExemplarSegments<'_>>();
            budget.links.max_output_bytes = budget
                .links
                .max_output_bytes
                .min(ExemplarBudget::MAX.max_output_bytes)
                .checked_sub(overhead)
                .ok_or(LinkError::Budget)?;
        }

        // A host's lock can be repointed at a different live pool. Match the
        // actual pool and directory, then pass this very guard to the read.
        check()?;
        let guard = self.pool.lock_exclusive();
        check()?;
        let (evidence, _) = registration.snapshot(&guard, window)?;
        if candidates
            .as_ref()
            .is_some_and(|batch| !batch.evidence.unchanged(&evidence))
        {
            return Err(LinkError::Unavailable);
        }
        budget.links.timeout = budget
            .links
            .timeout
            .min(ExemplarBudget::MAX.timeout)
            .checked_sub(start.elapsed())
            .ok_or(LinkError::Budget)?;
        let mut current = registration.read_tiered_segments(
            grant,
            &AuthorizedPool::<C, _> {
                pool: self.pool,
                first: Cell::new(Some(guard)),
            },
            window,
            ColdWindowSource {
                local_root: self.source.local_root,
                tier: self.source.tier,
                receipts: self.source.receipts,
            },
            budget,
        )?;
        check()?;
        if let Some(batch) = candidates {
            intersect(&mut current.plan.links, &batch.original.plan.links);
            drop(batch);
            check()?;
            let guard = self.pool.lock_exclusive();
            check()?;
            let (after, _) = registration.snapshot(&guard, window)?;
            if !evidence.unchanged(&after) {
                return Err(LinkError::Unavailable);
            }
            check()?;
        }
        Ok((evidence, current))
    }
}

// Both plans are native, ordered and unambiguous at each millisecond. The
// grant and binding already match. Ignore old ranges, preserve fresh coverage
// (including empty placements) and never copy a link from the old result.
fn intersect(current: &mut Vec<ExemplarLink<'_>>, original: &[ExemplarLink<'_>]) {
    let mut old = original.iter().peekable();
    current.retain(|new| {
        let point = new.link.confirmed_by;
        while old.peek().is_some_and(|r| r.link.confirmed_by < point) {
            old.next();
        }
        old.next_if(|r| r.link.confirmed_by == point)
            .is_some_and(|r| {
                let mut corrected = r.link;
                corrected.window = new.link.window;
                corrected == new.link
                    && r.origin == new.origin
                    && r.trace_id == new.trace_id
                    && r.span_id == new.span_id
            })
    });
}

// Safe callers cannot mutate the captured batch. Exercise the intersection
// itself with forged copies, including the ordinal within the same commit.
#[test]
fn matching_ids_alone_do_not_identify_an_observation() {
    use super::{DataLinkBinding, EntityScope, SeriesId};
    use crate::entity_links::{DataLink, MetricPoint};
    use hourwing_tablet_contract::{Epoch, OriginSeq, ScopeId, TabletSeq};

    let witness = |timestamp_ms| ExemplarLink {
        link: DataLink {
            owner: EntityScope {
                scope: ScopeId(2),
                cluster: Some("east"),
                namespace: "prod",
            },
            pod_uid: "old",
            binding: DataLinkBinding::Traces {
                source_id: 7,
                error_only: false,
                limit: 20,
            },
            window: TimeRange::inclusive(10, 19).unwrap(),
            confirmed_by: MetricPoint {
                timestamp_ms,
                series_id: SeriesId(1),
            },
        },
        origin: OriginSeq::new(Epoch::FIRST, TabletSeq(2), 0),
        trace_id: "0123456789abcdef0123456789abcdef".into(),
        span_id: "0123456789abcdef".into(),
    };
    let mut old: Vec<_> = (10..=17).map(witness).collect();
    old[0].origin.ordinal += 1;
    old[1].origin.tablet_seq -= 1;
    old[2].trace_id.make_ascii_uppercase();
    old[3].span_id.make_ascii_uppercase();
    old[4].link.pod_uid = "other";
    old[5].link.confirmed_by.series_id = SeriesId(2);
    old[6].link.window = TimeRange::inclusive(0, 99).unwrap();
    old[7].link.confirmed_by.timestamp_ms = 18;
    let mut current: Vec<_> = (10..=17).map(witness).collect();
    intersect(&mut current, &old);
    assert_eq!(current, [witness(16)]);
}
