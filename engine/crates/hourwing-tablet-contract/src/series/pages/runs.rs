// SPDX-License-Identifier: Apache-2.0
//! Consecutive immutable runs. A seal may copy just the small suffix. Each
//! retained run keeps its labels, columns and fingerprint buckets together.
//! This is scratch storage. Neither the durable format nor IDs depend on cuts.
use super::*;

// Bound descriptor use and the number of Bloom checks on a cold miss. A
// seventh run always folds at least the two newest generations together.
const MAX_RUNS: usize = 6;

#[derive(Clone, Debug)]
pub(super) struct Run {
    pub(super) absent_filter: FingerprintFilter,
    pub(super) data: Slab,
    pub(super) offsets: Slab,
    pub(super) shift: u32,
    // These are cumulative, including all earlier runs.
    pub(super) sealed: usize,
    pub(super) sealed_slabs: usize,
    pub(super) sealed_slab_bytes: usize,
}

impl Run {
    pub(super) fn file_size(&self) -> usize {
        match &self.offsets {
            Slab::File(_, range) => range.end,
            Slab::Heap(_) => unreachable!("an installed run is always file-backed"),
        }
    }

    pub(super) fn filter_bytes(&self) -> usize {
        size_of_val(&*self.absent_filter.0)
    }
}

#[derive(Clone, Copy)]
pub(super) struct Cut<'a> {
    pub(super) kept: &'a [Run],
    pub(super) merged: &'a [Run],
    pub(super) filter_budget: usize,
}

impl<'a> Cut<'a> {
    pub(super) fn plan(
        slots: &DenseSlotTable,
        old: &'a Option<BucketPages>,
        budget: usize,
    ) -> Self {
        let runs = old.as_ref().map_or(&[][..], |index| index.runs.as_slice());
        // Replacements can cross any previous cut. Always collapse changes,
        // sparse rows and higher aliases through the original full merge.
        let append_only = old.as_ref().is_some_and(|index| !index.shadowed)
            && slots.len > sealed(old)
            && slots.overflow.is_empty()
            && slots.by_slot.iter().all(|column| column.changes.is_empty());
        let mut count = if append_only { runs.len() } else { 0 };
        while count > 0 {
            let preceding = &runs[..count - 1];
            let previous = runs[count - 1].sealed;
            let head = preceding.last().map_or(0, |run| run.sealed);
            // A stable first generation keeps repeated lookups from pulling
            // a growing suffix of newer IDs into the same working set. Only
            // reserve it when it has a filter and leaves at least half the
            // allowance for that suffix. Empty filters cannot skip misses.
            if count == 1 && (1..=budget / 2).contains(&runs[0].filter_bytes()) {
                break;
            }
            // Remaining runs differ geometrically. Fold a small older run
            // into this cut, but leave a much larger one completely cold.
            if count < MAX_RUNS && previous - head > (slots.len - previous).saturating_mul(2) {
                break;
            }
            count -= 1;
        }
        let mut used: usize = runs[..count].iter().map(Run::filter_bytes).sum();
        if used > budget {
            count = 0;
            used = 0;
        }
        let (kept, merged) = runs.split_at(count);
        let left = budget - used;
        Self {
            kept,
            merged,
            // Share the same allowance across all runs. A missing filter
            // degrades to an exact probe, never an absent identity.
            filter_budget: if count + 1 == MAX_RUNS {
                left
            } else {
                left - left / 4
            },
        }
    }

    pub(super) fn slabs(self) -> usize {
        self.kept.last().map_or(0, |run| run.sealed_slabs)
    }

    pub(super) fn slab_bytes(self) -> usize {
        self.kept.last().map_or(0, |run| run.sealed_slab_bytes)
    }

    pub(super) fn rows(self, total: usize) -> usize {
        total - self.kept.last().map_or(0, |run| run.sealed)
    }
}

/// Each input is already sorted. Keep one head per run, including every
/// colliding key. Most cuts fold at most one input.
pub(super) fn ordered<T, I: Iterator<Item = T>>(
    inputs: impl Iterator<Item = I>,
    key: impl Fn(&T) -> u64,
) -> impl Iterator<Item = T> {
    let mut streams: Vec<_> = inputs.map(Iterator::peekable).collect();
    std::iter::from_fn(move || {
        if let [single] = streams.as_mut_slice() {
            return single.next();
        }
        let (_, index) = streams
            .iter_mut()
            .enumerate()
            .filter_map(|(index, stream)| Some((key(stream.peek()?), index)))
            .min()?;
        streams[index].next()
    })
}
