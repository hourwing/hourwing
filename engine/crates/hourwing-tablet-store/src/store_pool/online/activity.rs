// SPDX-License-Identifier: Apache-2.0
//! Approximate local working set for scratch scheduling only. Both replica
//! roles checkpoint committed samples. No series IDs survive in this sketch.
use super::{SeriesId, TabletId};
use xxhash_rust::xxh3::xxh3_64_with_seed;

const PERIOD: i64 = 15 * 60 * 1000;
const WINDOW: i64 = 8 * PERIOD;
const SLICES: usize = 9; // eight full periods plus the partial one
const BITS: u32 = 10;
const M: usize = 1 << BITS;

struct Slice {
    period: i64,
    registers: [u8; M],
}

/// Mergeable HyperLogLog registers. A retry or an overlapping checkpoint
/// sets the same registers. Old slices expire even on an idle replica.
pub(super) struct Activity {
    slices: Box<[Slice]>,
    pub(super) primary_floor: u64,
}

impl Default for Activity {
    fn default() -> Self {
        Self {
            slices: (0..SLICES)
                .map(|_| Slice {
                    period: i64::MIN,
                    registers: [0; M],
                })
                .collect(),
            primary_floor: 0,
        }
    }
}

impl Activity {
    pub(super) fn observe(&mut self, tablet: TabletId, id: SeriesId, ts: i64, now: i64) {
        if ts <= now.saturating_sub(WINDOW) {
            return;
        }
        // A future sample cannot evict a live period or keep it alive forever.
        let period = ts.min(now).div_euclid(PERIOD);
        let slice = &mut self.slices[period.rem_euclid(SLICES as i64) as usize];
        if slice.period != period {
            slice.period = period;
            slice.registers.fill(0);
        }
        let hash = xxh3_64_with_seed(&id.0.to_le_bytes(), tablet.0);
        let index = hash as usize & (M - 1);
        let rank = ((hash >> BITS).leading_zeros() - BITS + 1) as u8;
        slice.registers[index] = slice.registers[index].max(rank);
    }

    pub(super) fn estimate(&self, now: i64) -> u64 {
        let current = now.div_euclid(PERIOD);
        let mut merged = [0u8; M];
        for slice in &self.slices {
            if (current - (SLICES as i64 - 1)..=current).contains(&slice.period) {
                for (a, b) in merged.iter_mut().zip(&slice.registers) {
                    *a = (*a).max(*b);
                }
            }
        }
        let empty = merged.iter().filter(|&&v| v == 0).count();
        let m = M as f64;
        let sum: f64 = merged.iter().map(|&v| 1.0 / (1u64 << v) as f64).sum();
        let raw = (0.7213 / (1.0 + 1.079 / m)) * m * m / sum;
        let count = if raw <= 2.5 * m && empty > 0 {
            m * (m / empty as f64).ln()
        } else {
            raw
        };
        self.primary_floor.max(count.round() as u64)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn repeated_ids_across_roles_age_out_and_backfill_does_not_repopulate() {
        let mut activity = Activity::default();
        let now = 100 * PERIOD;
        for i in 1..=100_000 {
            activity.observe(TabletId(1), SeriesId(i), now - WINDOW, now);
        }
        assert_eq!(activity.estimate(now), 0);
        for node in 1..=2 {
            for i in 1..=100_000 {
                activity.observe(TabletId(node), SeriesId(i), now - PERIOD, now);
                activity.observe(TabletId(node), SeriesId(i), now, now);
            }
        }
        let estimate = activity.estimate(now);
        assert!((175_000..225_000).contains(&estimate), "{estimate}");
        assert_eq!(activity.estimate(now + WINDOW), estimate);
        assert_eq!(activity.estimate(now + WINDOW + PERIOD), 0);
        for n in 1..=32 {
            let at = now + (n + 1) * WINDOW;
            activity.observe(TabletId(1), SeriesId(42), i64::MAX, at);
            assert_eq!(activity.estimate(at), 1);
            assert_eq!(activity.estimate(at + WINDOW + PERIOD), 0);
        }
        activity.primary_floor = 500_000;
        assert_eq!(activity.estimate(now + 100 * WINDOW), 500_000);
    }
}
