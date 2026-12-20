// SPDX-License-Identifier: Apache-2.0
//! Bounded process counters. Each operation updates one non-cumulative bucket.
//! Exporters take cumulative snapshots without allocating in the write path.
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::time::{Duration, Instant};

pub const BOUNDS_US: [u64; 17] = [
    100, 250, 500, 1_000, 2_000, 5_000, 10_000, 20_000, 50_000, 100_000, 200_000, 500_000,
    1_000_000, 2_000_000, 5_000_000, 10_000_000, 30_000_000,
];
pub const SLOW_SYNC: Duration = Duration::from_millis(100);
pub static DATA_SYNC: Histogram = Histogram::new();
pub static FULL_SYNC: Histogram = Histogram::new();
/// RealFs shared session gate acquisition for file and namespace mutations.
pub static SESSION_WRITE_WAIT: Histogram = Histogram::new();
/// RealFs exclusive session gate acquisition before a file or directory barrier.
pub static SESSION_SYNC_WAIT: Histogram = Histogram::new();

pub struct Histogram {
    buckets: [AtomicU64; BOUNDS_US.len() + 1],
    sum_ns: AtomicU64,
    max_ns: AtomicU64,
}

pub struct Timer<'a>(&'a Histogram, Instant);

impl Drop for Timer<'_> {
    fn drop(&mut self) {
        self.0.observe(self.1.elapsed());
    }
}

impl Default for Histogram {
    fn default() -> Self {
        Self::new()
    }
}

impl Histogram {
    pub const fn new() -> Self {
        Self {
            buckets: [const { AtomicU64::new(0) }; BOUNDS_US.len() + 1],
            sum_ns: AtomicU64::new(0),
            max_ns: AtomicU64::new(0),
        }
    }

    #[must_use]
    pub fn timer(&self) -> Timer<'_> {
        Timer(self, Instant::now())
    }

    pub fn observe(&self, elapsed: Duration) {
        let ns = elapsed.as_nanos().min(u128::from(u64::MAX)) as u64;
        let index = BOUNDS_US.partition_point(|bound| *bound * 1000 < ns);
        self.sum_ns.fetch_add(ns, Relaxed);
        self.max_ns.fetch_max(ns, Relaxed);
        self.buckets[index].fetch_add(1, Relaxed);
    }

    pub fn cumulative(&self) -> [u64; BOUNDS_US.len() + 1] {
        let mut count = 0;
        std::array::from_fn(|index| {
            count += self.buckets[index].load(Relaxed);
            count
        })
    }

    pub fn sum_seconds(&self) -> f64 {
        self.sum_ns.load(Relaxed) as f64 / 1e9
    }
    pub fn sum_us(&self) -> u64 {
        self.sum_ns.load(Relaxed) / 1_000
    }
    pub fn count(&self) -> u64 {
        self.buckets.iter().map(|n| n.load(Relaxed)).sum()
    }
    pub fn max_seconds(&self) -> f64 {
        self.max_ns.load(Relaxed) as f64 / 1e9
    }

    pub fn slow_syncs(&self) -> u64 {
        let slow = BOUNDS_US.partition_point(|limit| Duration::from_micros(*limit) <= SLOW_SYNC);
        self.buckets[slow..].iter().map(|n| n.load(Relaxed)).sum()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn boundaries_are_inclusive_and_the_last_bucket_counts_every_sample() {
        let bins = Histogram::new();
        for elapsed in [
            Duration::ZERO,
            Duration::from_micros(100),
            SLOW_SYNC,
            SLOW_SYNC + Duration::from_nanos(1),
            Duration::from_secs(45),
        ] {
            bins.observe(elapsed);
        }
        let cumulative = bins.cumulative();
        assert_eq!(cumulative[0], 2);
        assert_eq!(cumulative[9], 3);
        assert_eq!(cumulative[BOUNDS_US.len()], 5);
        assert_eq!(bins.slow_syncs(), 2);
        assert_eq!(bins.max_seconds(), 45.0);
        assert!((bins.sum_seconds() - 45.200100001).abs() < 1e-9);
    }
}
