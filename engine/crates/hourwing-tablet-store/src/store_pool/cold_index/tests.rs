// SPDX-License-Identifier: Apache-2.0

use super::*;
use crate::{encode_l1_part_bytes, L1PartBuildParams};
use hourwing_tablet_contract::{Epoch, OriginSeq, SampleValue, TabletSeq, TimedSample};

#[test]
fn sparse_partitions_cover_every_overlap_once_even_at_signed_extremes() {
    let endpoints = [
        i64::MIN,
        i64::MIN + 1,
        -257,
        -256,
        -255,
        -2,
        -1,
        0,
        1,
        2,
        255,
        256,
        257,
        i64::MAX - 1,
        i64::MAX,
    ];
    let mut windows = Vec::new();
    for (i, &start) in endpoints.iter().enumerate() {
        for &end in &endpoints[i..] {
            windows.push(TimeRange::inclusive(start, end).unwrap());
        }
    }
    // Exercise every possible bucket width, including 2^64 above.
    for power in 0..63 {
        let last = (1_i64 << power) - 1;
        windows.push(TimeRange::inclusive(-1, last).unwrap());
    }
    let mut entries: Vec<_> = windows
        .iter()
        .enumerate()
        .map(|(i, &range)| Entry::new(i as u64, range))
        .collect();
    entries.sort_unstable();
    for &window in &windows {
        let mut seen = vec![false; windows.len()];
        partitions::visit(&entries, window, |id| {
            assert!(!std::mem::replace(&mut seen[id as usize], true));
            Ok(())
        })
        .unwrap();
        for (&part, found) in windows.iter().zip(seen) {
            assert!(
                part.intersect(window).is_none() || found,
                "{part:?} {window:?}"
            );
        }
    }
}

fn mixed_part() -> SingleScopePartMeta {
    let samples = [(1, 99), (2, 1)]
        .into_iter()
        .map(|(epoch, seq)| TimedSample {
            series_id: SeriesId(epoch),
            timestamp_ms: epoch as i64,
            start_timestamp_ms: 0,
            value: SampleValue::Float(1.0),
            origin: OriginSeq::new(Epoch(epoch), TabletSeq(seq), 0),
        })
        .collect();
    encode_l1_part_bytes(
        L1PartBuildParams {
            part_id: 1,
            level: 1,
            tablet_id: TabletId(1),
            scope_id: ScopeId(2),
            hash_shard: (0, 0),
            zstd_level: 1,
        },
        samples,
    )
    .unwrap()
    .1
}

#[test]
fn a_mixed_epoch_minimum_sequence_cannot_prune_a_visible_row() {
    let part = mixed_part();
    let cut = ReadWatermark::new(Epoch(2), TabletSeq(1));
    assert!(!part.min_origin.is_visible_at(cut));
    assert!(part.max_origin.is_visible_at(cut));
    assert!(!entirely_newer(&part, cut));
}

#[test]
fn missing_or_inconsistent_series_metadata_never_proves_absence() {
    let mut part = mixed_part();
    let probe = |part: &SingleScopePartMeta, id, max_index_blocks| {
        let mut blocks = 0;
        let hit = series_overlap(
            part,
            SeriesId(id),
            part.time_window,
            &mut blocks,
            max_index_blocks,
        );
        (hit, blocks)
    };
    assert_eq!(probe(&part, 2, 1), (Some(true), 1));
    assert_eq!(probe(&part, 3, 1), (Some(false), 1));
    assert_eq!(probe(&part, 2, 0), (None, 0));
    let mut stale = part.clone();
    stale.time_window = TimeRange::inclusive(1, 1).unwrap();
    assert_eq!(probe(&stale, 2, 1), (None, 1));
    // Detach the bitmap. A disagreement about either presence or absence
    // must retain the candidate, even with enough budget to probe both.
    part.series_bitmap = Default::default();
    assert_eq!(probe(&part, 2, 2), (None, 0));
    part.series_bitmap.insert(SeriesId(3));
    assert_eq!(probe(&part, 2, 1), (None, 0));
    assert_eq!(probe(&part, 2, 2), (None, 2));
    assert_eq!(probe(&part, 3, 2), (None, 2));
    part.series_time_bounds = Default::default();
    assert_eq!(probe(&part, 3, 2), (None, 0));
}
