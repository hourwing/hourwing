use crate::{Error, Result};

const NANOS_PER_MILLISECOND: i128 = 1_000_000;
const NANOS_PER_SECOND: i128 = 1_000_000_000;

/// The millisecond sampling grid and the original range metadata used by PromQL.
#[derive(Clone, Copy, Debug)]
pub struct QueryRange {
    grid: (i64, i64, i64),
    step_seconds: f64,
    range_seconds: f64,
}

impl QueryRange {
    pub fn from_millis(start: i64, end: i64, step: i64) -> Result<Self> {
        Self::from_nanos(
            i128::from(start) * NANOS_PER_MILLISECOND,
            i128::from(end) * NANOS_PER_MILLISECOND,
            i128::from(step) * NANOS_PER_MILLISECOND,
        )
    }

    pub fn from_nanos(start: i128, end: i128, step: i128) -> Result<Self> {
        let invalid = || Error::new("invalid range query bounds or step");
        if end < start || step < NANOS_PER_MILLISECOND {
            return Err(invalid());
        }
        let millis = |value: i128| {
            i64::try_from(value.div_euclid(NANOS_PER_MILLISECOND)).map_err(|_| invalid())
        };
        let grid = (millis(start)?, millis(end)?, millis(step)?);
        // Valid grid endpoints also ensure that their difference fits in i128.
        // Go's time.Time.Sub saturates at the largest signed time.Duration.
        let duration = (end - start).min(i128::from(i64::MAX));
        Ok(Self {
            grid,
            step_seconds: if start == end { 0.0 } else { seconds(step) },
            range_seconds: seconds(duration),
        })
    }

    /// Return the start, end, and step on the millisecond sampling grid.
    pub fn grid(self) -> (i64, i64, i64) {
        self.grid
    }

    pub(super) fn step_seconds(self) -> f64 {
        self.step_seconds
    }

    pub(super) fn range_seconds(self) -> f64 {
        self.range_seconds
    }
}

fn seconds(nanos: i128) -> f64 {
    // Match Go's time.Duration.Seconds, including its rounding for long intervals.
    (nanos / NANOS_PER_SECOND) as f64 + (nanos % NANOS_PER_SECOND) as f64 / NANOS_PER_SECOND as f64
}
