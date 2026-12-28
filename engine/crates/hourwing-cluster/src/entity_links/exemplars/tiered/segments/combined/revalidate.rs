// SPDX-License-Identifier: Apache-2.0
//! Deferred delivery of a joint read. A corrected placement can withdraw
//! either kind of observation, but cannot add one that was never issued.

use super::super::{DirectoryObjects, ExemplarLink};
use super::{
    BTreeMap, Clock, ColdWindowSource, CombinedRead, CombinedSegmentGrants, DataLinkBinding,
    EntityScope, Evidence, ExemplarBudget, ExemplarLinks, Instant, L1Window, LinkError,
    PartObjects, RealFs, Result, SeriesId, SharedPoolLock, TieredCombinedBatch,
    TieredCombinedSegments, TieredExemplarBudget, TimeRange, MAX_BATCH_SERIES,
};
use hourwing_tablet_contract::{SampleValue, SeriesDef, TimedSample};
use hourwing_tablet_store::store_pool::cold_index::window::ColdWindowAccess;
use std::iter::{Peekable, Zip};
use std::mem::size_of;
use std::slice::Iter;

/// Keep one instance for the authenticated issuer, pool, archive, projection,
/// receipts and ordered series definitions. As with the single-series host,
/// replace it whenever provenance or the meaning of a trace target changes.
pub struct TieredCombinedHost<'s, L, S = DirectoryObjects> {
    pool: &'s L,
    source: ColdWindowSource<'s, S>,
    series: &'s [&'s SeriesDef],
}

/// No constructor from a public result. The original registration and its
/// history can be dropped immediately. A recheck consumes this handle even
/// on denial, timeout or read failure.
pub struct TieredCombinedCandidates<'h, 'g, L, S = DirectoryObjects> {
    host: &'h TieredCombinedHost<'h, L, S>,
    evidence: Evidence,
    original: TieredCombinedSegments<'g>,
    output_bytes: usize,
    payload_bytes: usize,
}

impl<'g, L, S> TieredCombinedCandidates<'_, 'g, L, S> {
    /// Inspection only. Deliver observations only from a successful recheck.
    pub fn original(&self) -> &TieredCombinedSegments<'g> {
        &self.original
    }

    fn reserve(&self, budget: &mut TieredExemplarBudget) -> Result<usize> {
        let max = ExemplarBudget::MAX;
        let links = &mut budget.links;
        let limits = &mut budget.limits;
        let mut rows = limits
            .max_selected_rows
            .min(links.max_scanned.min(max.max_scanned) as u64);
        links.max_links = links.max_links.min(max.max_links);
        for batch in &self.original.batches {
            rows = rows
                .checked_sub(observations(batch) as u64)
                .ok_or(LinkError::Budget)?;
            links.max_links = links
                .max_links
                .checked_sub(batch.exemplars().plan().links.len())
                .ok_or(LinkError::Budget)?;
        }
        limits.max_selected_rows = rows;
        // The scan cap bounds both columns together before deduplication.
        // Also cap visibility flags by how many samples and links can fit,
        // so a generous scan limit cannot by itself exhaust a small payload.
        links.max_output_bytes = links
            .max_output_bytes
            .min(max.max_output_bytes)
            .checked_sub(self.output_bytes + size_of::<Vec<bool>>())
            .ok_or(LinkError::Budget)?;
        let payload = limits
            .max_payload_bytes
            .checked_sub(self.payload_bytes)
            .ok_or(LinkError::Budget)?;
        let slots = (rows as usize).min(payload / size_of::<TimedSample>() + links.max_links);
        limits.max_payload_bytes = payload.checked_sub(slots).ok_or(LinkError::Budget)?;
        Ok(slots)
    }
}

impl<'s, L, S: PartObjects> TieredCombinedHost<'s, L, S> {
    pub fn new(pool: &'s L, source: ColdWindowSource<'s, S>, series: &'s [&'s SeriesDef]) -> Self {
        Self {
            pool,
            source,
            series,
        }
    }

    fn reader<'a>(
        &'a self,
        registrations: &[&ExemplarLinks<'_>],
        issued: Option<&'a Evidence>,
    ) -> Result<CombinedRead<'a, L, S>> {
        let start = Instant::now();
        if registrations.len() > MAX_BATCH_SERIES {
            return Err(LinkError::Budget);
        }
        if registrations
            .iter()
            .map(|r| r.series)
            .ne(self.series.iter().copied())
        {
            return Err(LinkError::Forbidden);
        }
        Ok(CombinedRead {
            pool: self.pool,
            source: ColdWindowSource {
                local_root: self.source.local_root,
                tier: self.source.tier,
                receipts: self.source.receipts,
            },
            issued,
            start,
        })
    }

    /// Opt in at issue time. Reserve half the output and native payload
    /// allowances for the pending batch, including its proof and private
    /// buffers. Charging these reservations on recheck also covers retained
    /// histograms and spare capacity without copying or estimating them.
    pub fn read_candidates<'g, C: Clock>(
        &self,
        registrations: &[&ExemplarLinks<'_>],
        pod_uid: &str,
        grants: &BTreeMap<SeriesId, CombinedSegmentGrants<'g>>,
        window: L1Window,
        mut budget: TieredExemplarBudget,
    ) -> Result<TieredCombinedCandidates<'_, 'g, L, S>>
    where
        L: SharedPoolLock<RealFs, C>,
    {
        let reader = self.reader(registrations, None)?;
        let output_bytes = budget
            .links
            .max_output_bytes
            .min(ExemplarBudget::MAX.max_output_bytes)
            / 2;
        let payload_bytes = budget.limits.max_payload_bytes / 2;
        let proof = size_of::<TieredCombinedCandidates<'_, '_, L, S>>()
            - size_of::<TieredCombinedSegments<'_>>();
        budget.links.max_output_bytes = output_bytes.checked_sub(proof).ok_or(LinkError::Budget)?;
        budget.limits.max_payload_bytes = payload_bytes;
        let (evidence, original) =
            reader.read::<C, _>(registrations, pod_uid, grants, window, budget, Ok)?;
        Ok(TieredCombinedCandidates {
            host: self,
            evidence,
            original,
            output_bytes,
            payload_bytes,
        })
    }

    /// Rebind every series to the latest trusted history in the same order.
    /// Supply both current policies per ID, including for empty placements.
    /// The sealed request fixes the UID, route, full window and committed cut.
    /// Missing grants, a changed host or a failed read invalidate everything.
    ///
    /// Candidate rows and links share the scan and link caps with the entire
    /// reread before intersection. Index and I/O limits apply to the reread.
    pub fn revalidate<'g, C: Clock>(
        &self,
        registrations: &[&ExemplarLinks<'_>],
        grants: &BTreeMap<SeriesId, CombinedSegmentGrants<'g>>,
        candidates: TieredCombinedCandidates<'_, '_, L, S>,
        mut budget: TieredExemplarBudget,
    ) -> Result<RevalidatedCombinedSegments<'g>>
    where
        L: SharedPoolLock<RealFs, C>,
    {
        let reader = self.reader(registrations, Some(&candidates.evidence))?;
        let old = &candidates.original;
        let first = old.batches.first().ok_or(LinkError::Unknown)?;
        if !std::ptr::eq(self, candidates.host)
            || registrations.iter().any(|r| r.owner != old.owner)
            || first
                .sources()
                .map(|(id, binding, ..)| (id, binding))
                .ne(registrations
                    .iter()
                    .map(|r| (r.series.series_id, r.binding)))
        {
            return Err(LinkError::Forbidden);
        }
        let slots = candidates.reserve(&mut budget)?;
        let uid = old.pod_uid;
        let window = old.request();
        let original = candidates.original;
        reader
            .read::<C, _>(registrations, uid, grants, window, budget, |current| {
                intersect(original, current, slots)
            })
            .map(|(_, delivery)| delivery)
    }
}

impl TieredCombinedSegments<'_> {
    fn request(&self) -> L1Window {
        L1Window {
            tablet_id: self.tablet,
            scope_id: self.owner.scope,
            range: self.window,
            watermark: self.watermark,
        }
    }
}

// Keep the native buffers private. There is deliberately no raw plan, Debug
// dump or unfiltered access to observations admitted only by the correction.
/// Current coverage with the exact survivors of the original joint read.
pub struct RevalidatedCombinedSegments<'g> {
    current: TieredCombinedSegments<'g>,
    keep: Vec<bool>,
}

impl<'g> RevalidatedCombinedSegments<'g> {
    pub fn owner(&self) -> EntityScope<'g> {
        self.current.owner
    }

    pub fn pod_uid(&self) -> &'g str {
        self.current.pod_uid
    }

    pub fn window(&self) -> L1Window {
        self.current.request()
    }

    pub fn manifest_seq(&self) -> u64 {
        self.current.manifest_seq
    }

    pub fn directory_reset_gen(&self) -> u64 {
        self.current.directory_reset_gen
    }

    pub fn unconfirmed_ranges(&self) -> impl Iterator<Item = TimeRange> + use<'g, '_> {
        self.current.unconfirmed_ranges()
    }

    /// Includes currently confirmed placements with no surviving rows.
    pub fn segments(&self) -> impl ExactSizeIterator<Item = (TimeRange, RevalidatedBatch<'_, 'g>)> {
        let mut flags = self.keep.as_slice();
        self.current.segments().map(move |(range, batch)| {
            let (keep, rest) = flags.split_at(observations(batch));
            flags = rest;
            (range, RevalidatedBatch { batch, keep })
        })
    }
}

pub struct RevalidatedBatch<'a, 'g> {
    batch: &'a TieredCombinedBatch<'g>,
    keep: &'a [bool],
}

impl<'a, 'g> RevalidatedBatch<'a, 'g> {
    pub fn l1(&self) -> ColdWindowAccess {
        self.batch.l1
    }

    /// Same registration order as the original. Sample and link timestamps
    /// are independent. Both iterators borrow exclusively from the reread.
    pub fn sources(
        &self,
    ) -> impl ExactSizeIterator<
        Item = (
            SeriesId,
            DataLinkBinding,
            Survivors<'a, TimedSample>,
            Survivors<'a, ExemplarLink<'g>>,
        ),
    > {
        let mut flags = self.keep;
        self.batch
            .sources()
            .map(move |(id, binding, samples, links)| {
                let (rows, rest) = flags.split_at(samples.len());
                let (refs, rest) = rest.split_at(links.len());
                flags = rest;
                (
                    id,
                    binding,
                    Survivors(samples.iter().zip(rows)),
                    Survivors(links.iter().zip(refs)),
                )
            })
    }
}

pub struct Survivors<'a, T>(Zip<Iter<'a, T>, Iter<'a, bool>>);

impl<'a, T> Iterator for Survivors<'a, T> {
    type Item = &'a T;

    fn next(&mut self) -> Option<Self::Item> {
        self.0.find_map(|(item, &keep)| keep.then_some(item))
    }
}

fn observations(batch: &TieredCombinedBatch<'_>) -> usize {
    batch
        .sources()
        .map(|(_, _, rows, links)| rows.len() + links.len())
        .sum()
}

fn take_at<'a, T: 'a>(
    old: &mut Peekable<impl Iterator<Item = &'a T>>,
    ts: i64,
    timestamp: impl Fn(&T) -> i64,
) -> Option<&'a T> {
    while old.next_if(|item| timestamp(item) < ts).is_some() {}
    old.next_if(|item| timestamp(item) == ts)
}

fn same_sample(old: &TimedSample, new: &TimedSample) -> bool {
    old.series_id == new.series_id
        && old.timestamp_ms == new.timestamp_ms
        && old.start_timestamp_ms == new.start_timestamp_ms
        && old.origin == new.origin
        && match (&old.value, &new.value) {
            // Preserve stale markers, NaN payloads and signed zero. Native
            // histogram equality already compares all floating-point bits.
            (SampleValue::Float(x), SampleValue::Float(y)) => x.to_bits() == y.to_bits(),
            _ => old.value == new.value,
        }
}

fn intersect<'g>(
    original: TieredCombinedSegments<'_>,
    current: TieredCombinedSegments<'g>,
    slots: usize,
) -> Result<RevalidatedCombinedSegments<'g>> {
    let n = current.batches.iter().map(observations).sum::<usize>();
    let mut keep = Vec::new();
    if n > slots || keep.try_reserve_exact(n).is_err() || keep.capacity() > slots {
        return Err(LinkError::Budget);
    }
    // A correction can split or merge placements. Advance two ordered
    // streams per registration across all old windows, never by batch index.
    let mut prior: [_; MAX_BATCH_SERIES] = std::array::from_fn(|i| {
        let sources = || {
            original
                .batches
                .iter()
                .filter_map(move |b| b.sources().nth(i))
        };
        (
            sources().flat_map(|(_, _, rows, _)| rows).peekable(),
            sources().flat_map(|(_, _, _, refs)| refs).peekable(),
        )
    });
    for batch in &current.batches {
        for ((_, _, rows, links), (samples, refs)) in batch.sources().zip(&mut prior) {
            for row in rows {
                keep.push(
                    take_at(samples, row.timestamp_ms, |s| s.timestamp_ms)
                        .is_some_and(|old| same_sample(old, row)),
                );
            }
            for link in links {
                let ts = link.link.confirmed_by.timestamp_ms;
                keep.push(
                    take_at(refs, ts, |r| r.link.confirmed_by.timestamp_ms).is_some_and(|old| {
                        let mut corrected = old.link;
                        corrected.window = link.link.window;
                        corrected == link.link
                            && old.origin == link.origin
                            && old.trace_id == link.trace_id
                            && old.span_id == link.span_id
                    }),
                );
            }
        }
    }
    Ok(RevalidatedCombinedSegments { current, keep })
}
