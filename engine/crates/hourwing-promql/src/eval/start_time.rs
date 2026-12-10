use crate::Sample;

/// A changed, valid start after the preceding sample is a reset. An interval
/// starting exactly at the previous sample represents a delta only if the
/// previous interval had a known start.
pub(super) fn reset_between(previous_start: i64, previous: i64, start: i64, time: i64) -> bool {
    start != 0
        && start != previous_start
        && start < time
        && (start > previous
            || start == previous && previous_start != 0 && previous_start < previous)
}

pub(super) fn is_reset(previous: &Sample, current: &Sample) -> bool {
    reset_between(
        previous.start_timestamp,
        previous.timestamp,
        current.start_timestamp,
        current.timestamp,
    )
}

/// Ignore the sentinel and invalid intervals, even when query times predate
/// the Unix epoch.
pub(super) fn inside_window(sample: &Sample, window_start: i64) -> bool {
    sample.start_timestamp != 0
        && sample.start_timestamp > window_start
        && sample.start_timestamp < sample.timestamp
}

pub(super) fn overlaps(previous: &Sample, current: &Sample) -> bool {
    current.start_timestamp != 0
        && current.start_timestamp < previous.timestamp
        && current.start_timestamp != previous.start_timestamp
}
