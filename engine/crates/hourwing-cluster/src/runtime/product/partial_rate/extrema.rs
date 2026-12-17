// SPDX-License-Identifier: Apache-2.0

//! Single-label instant extrema. Borrow keys from the pinned dictionary. A
//! page owns winners, never samples. Links are one-based and span pages.

use super::*;
use hourwing_promql::pushdown::InstantWindow;
use std::hash::{BuildHasher, RandomState};

const PAGE: usize = 256;
const BUCKETS: usize = 4096;

struct Winner<'a> {
    key: &'a str,
    value: f64,
    previous: u32,
}

struct Pages<'a> {
    hashes: RandomState,
    heads: Vec<u32>,
    pages: Vec<Vec<Winner<'a>>>,
    count: usize,
    wire_bound: usize,
}

const PAGE_BYTES: usize = PAGE * size_of::<Winner<'static>>();
const MAX_PAGES: usize = MAX_PARTIAL_BYTES / PAGE_BYTES;
const INDEX_BYTES: usize =
    BUCKETS * size_of::<u32>() + MAX_PAGES * size_of::<Vec<Winner<'static>>>();

impl<'a> Pages<'a> {
    fn new(label: &str, held: &mut QueryReservation) -> Result<Self, QueryBusy> {
        held.resize(INDEX_BYTES)?;
        Ok(Self {
            hashes: RandomState::new(),
            heads: vec![0; BUCKETS],
            pages: Vec::with_capacity(MAX_PAGES),
            count: 0,
            wire_bound: 27 + label.len(),
        })
    }

    fn push(
        &mut self,
        op: PartialAggOp,
        key: &'a str,
        value: f64,
        held: &mut QueryReservation,
    ) -> Result<bool, QueryBusy> {
        let slot = self.hashes.hash_one(key) as usize % BUCKETS;
        let mut link = self.heads[slot];
        while link != 0 {
            let index = (link - 1) as usize;
            let entry = &mut self.pages[index / PAGE][index % PAGE];
            if entry.key == key {
                // Preserve the first signed zero on ties and replace a leading NaN.
                if entry.value.is_nan()
                    || match op {
                        PartialAggOp::Min => value < entry.value,
                        _ => value > entry.value,
                    }
                {
                    entry.value = value;
                }
                return Ok(true);
            }
            link = entry.previous;
        }
        // One dictionary string plus the key, step and float. Missing labels
        // and values equal to the label name need less than this upper bound.
        let bytes = self.wire_bound.saturating_add(33 + key.len());
        let resident = INDEX_BYTES + (self.count / PAGE + 1) * PAGE_BYTES;
        if bytes.saturating_add(resident) > MAX_PARTIAL_BYTES {
            return Ok(false);
        }
        if self.count % PAGE == 0 {
            held.resize(resident)?;
            self.pages.push(Vec::with_capacity(PAGE));
        }
        self.pages[self.count / PAGE].push(Winner {
            key,
            value,
            previous: self.heads[slot],
        });
        self.count += 1;
        self.heads[slot] = self.count as u32;
        self.wire_bound = bytes;
        Ok(true)
    }

    fn encode(
        self,
        op: PartialAggOp,
        name: &str,
        held: &mut QueryReservation,
    ) -> Result<Option<Vec<u8>>, QueryBusy> {
        held.add(self.wire_bound)?;
        let bytes = TabletPartialBatch::encode_instant_extrema(
            op,
            name,
            self.pages.iter().flatten().map(|e| (e.key, e.value)),
            self.wire_bound,
        );
        drop(self);
        if let Some(batch) = &bytes {
            held.resize(batch.capacity())?;
        }
        Ok(bytes)
    }
}

pub(super) fn scan<'a>(
    cursor: &mut RateCursor<'a, impl Fn() -> bool>,
    mut eval: InstantWindow<'_>,
    op: PartialAggOp,
    label: &str,
    held: &mut QueryReservation,
) -> Result<Option<(usize, Vec<u8>)>, ClusterHttpError> {
    let mut pages = Pages::new(label, held)?;
    let mut scratch = held.temporary();
    let mut key = "";
    let direct = eval.float_extremum();
    while cursor.select(Some(&mut key)).map_err(map_pushdown_error)? {
        let value = if let Some(window) = &direct {
            window.evaluate(&cursor.points)
        } else {
            cursor.materialize_samples().map_err(map_pushdown_error)?;
            let value = eval.evaluate(&cursor.samples).map_err(map_pushdown_error)?;
            scratch.resize(eval.scratch_bytes())?;
            value
        };
        if let Some(value) = value {
            if !pages.push(op, key, value, held)? {
                return Ok(None);
            }
        }
    }
    if (cursor.expired)() {
        return Err(ClusterHttpError::timeout());
    }
    let count = pages.count;
    Ok(pages.encode(op, label, held)?.map(|batch| (count, batch)))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn window_pages_merge_late_keys_and_bound_the_full_frame() {
        let keys: Vec<_> = (0..14_000).map(|i| i.to_string()).collect();
        for (op, sign) in [(PartialAggOp::Max, 1.0), (PartialAggOp::Min, -1.0)] {
            let pool = QueryMemory::new(MAX_PARTIAL_BYTES);
            let mut held = pool.reservation();
            let mut state = Pages::new("id", &mut held).unwrap();
            for key in &keys {
                assert!(state.push(op, key, 0.0, &mut held).unwrap());
            }
            for (i, key) in keys.iter().enumerate().rev() {
                assert!(state.push(op, key, sign * i as f64, &mut held).unwrap());
                assert!(state.push(op, key, -sign * 2.0, &mut held).unwrap());
            }
            assert_eq!(state.count, keys.len());
            assert!(state.pages.len() > 50);
            let bytes = state.encode(op, "id", &mut held).unwrap().unwrap();
            assert_eq!(pool.used(), bytes.capacity());
            let batch = TabletPartialBatch::decode_bytes(&bytes).unwrap();
            assert_eq!(batch.groups.len(), keys.len());
            assert!(batch.heap_bytes() > MAX_PARTIAL_BYTES);
            for (i, g) in batch.groups.iter().enumerate() {
                assert_eq!(batch.exported_symbols[g.key_labels[0].1 as usize], keys[i]);
                let [(0, PartialStepState::Extrema(value))] = g.steps.as_slice() else {
                    panic!()
                };
                assert_eq!(*value, sign * i as f64);
            }
            drop(held);
            assert_eq!(pool.used(), 0);
        }
    }

    #[test]
    fn window_pages_decline_before_exceeding_cap_and_release_on_pressure() {
        let pool = QueryMemory::new(MAX_PARTIAL_BYTES);
        let keys: Vec<_> = (0..18_000).map(|i| i.to_string()).collect();
        {
            let mut held = pool.reservation();
            let mut state = Pages::new("id", &mut held).unwrap();
            for key in &keys {
                if !state.push(PartialAggOp::Max, key, 1., &mut held).unwrap() {
                    break;
                }
            }
            assert!((14_000..keys.len()).contains(&state.count));
            assert!(state.wire_bound + pool.used() <= MAX_PARTIAL_BYTES);
        }
        assert_eq!(pool.used(), 0);
        let small = QueryMemory::new(INDEX_BYTES + PAGE_BYTES - 1);
        {
            let mut held = small.reservation();
            let mut state = Pages::new("id", &mut held).unwrap();
            assert!(state.push(PartialAggOp::Max, "id", 1., &mut held).is_err());
            assert_eq!(state.count, 0);
        }
        assert_eq!(small.used(), 0);
    }
}
