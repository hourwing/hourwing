// SPDX-License-Identifier: Apache-2.0
//! Sparse power-of-two time partitions. A part of inclusive length L is
//! assigned to the first bucket of width 2^ceil(log2(L)) that it touches.
//! It fits in that bucket and at most its successor. A query therefore only
//! needs the buckets it touches plus one predecessor at each occupied level.
//! Neither building nor reading enumerates empty time buckets.

use super::{Result, TimeRange};

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(super) struct Entry {
    level: u32,
    bucket: u64,
    part_id: u64,
}

impl Entry {
    pub(super) fn new(part_id: u64, window: TimeRange) -> Self {
        // Compute the bit length of L - 1 so even the whole i64 domain fits.
        let level = u64::BITS - window.max_ts.abs_diff(window.min_ts).leading_zeros();
        Self {
            level,
            bucket: bucket(window.min_ts, level),
            part_id,
        }
    }
}

fn bucket(timestamp: i64, level: u32) -> u64 {
    // Map signed times monotonically to [0, 2^64). Level 64 has one bucket.
    timestamp.abs_diff(i64::MIN).checked_shr(level).unwrap_or(0)
}

pub(super) fn visit(
    mut entries: &[Entry],
    window: TimeRange,
    mut include: impl FnMut(u64) -> Result<()>,
) -> Result<()> {
    // At most 65 levels. Find the end of each run by binary search, even if
    // all historical parts have the same duration.
    while let Some(first) = entries.first() {
        let level = first.level;
        let end = entries.partition_point(|entry| entry.level == level);
        let (run, rest) = entries.split_at(end);
        let low = bucket(window.min_ts, level).saturating_sub(u64::from(level != 0));
        let high = bucket(window.max_ts, level);
        let start = run.partition_point(|entry| entry.bucket < low);
        let stop = run.partition_point(|entry| entry.bucket <= high);
        for entry in &run[start..stop] {
            include(entry.part_id)?;
        }
        entries = rest;
    }
    Ok(())
}
