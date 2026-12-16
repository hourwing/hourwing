// SPDX-License-Identifier: Apache-2.0
//! cargo run --release --locked -p hourwing-tablet-contract --example label_churn -- rotate
//! Use "generations" to cross two 65,536-row boundaries with eight series per pod.
//! Use "history" to vary retained IDs at a fixed 4,096-row time-index estimate.
//! Use "retain" or "retire" to compare a growing history with a fixed working set.
//! One in-memory tablet. Times definition replay and label lookup, without WAL or transport.

use hourwing_tablet_contract::{
    label_cache::LabelCache, CanonicalLabel, Epoch, LabelTerm, OriginSeq, ReplicaSeriesDirectory,
    ScopeId, SeriesDef, SeriesId, SlotId, SlotRange, TabletId, TabletSeq, ValueSelector,
};
use std::sync::Arc;
use std::time::Instant;

#[path = "label_churn/retention.rs"]
mod retention;

const SCOPE: ScopeId = ScopeId(1);
const ROUNDS: usize = 16;
const COHORT: usize = 2048;
const BATCH: usize = 128;

fn p99(samples: &mut [u128]) -> u128 {
    samples.sort_unstable();
    samples[(samples.len() * 99).div_ceil(100) - 1]
}

fn run(
    rotate: bool,
    width: usize,
    rounds: usize,
    plan: bool,
) -> hourwing_tablet_contract::Result<()> {
    let cache = Arc::new(LabelCache::new(16 << 20));
    let mut directory = ReplicaSeriesDirectory::with_label_cache(
        TabletId(1),
        SlotRange::new(1, 1)?,
        Some(cache.clone()),
    );
    let mut batches = Vec::new();
    for round in 0..rounds {
        // One recurring cohort and one either recurring or fresh cohort.
        for cohort in [0, if rotate { round + 1 } else { 1 }] {
            for start in (0..COHORT).step_by(BATCH) {
                let timer = Instant::now();
                for n in start..start + BATCH {
                    let i = cohort * COHORT + n;
                    let labels = vec![
                        CanonicalLabel::new("__name__", "requests")?,
                        CanonicalLabel::new("id", i.to_string())?,
                        CanonicalLabel::new("pod", (i / width).to_string())?,
                    ];
                    directory.apply_series_def(SeriesDef::new(
                        SCOPE,
                        SeriesId::encode(SlotId(1), i as u64 + 1)?,
                        labels,
                        OriginSeq::new(Epoch(1), TabletSeq(1), i as u32),
                    )?)?;
                }
                batches.push(timer.elapsed().as_nanos());
            }
        }
    }
    let unique = if rotate { rounds + 1 } else { 2 } * COHORT;
    let stats = directory.label_index_stats();
    assert_eq!(stats.series, unique as u64);
    assert_eq!(cache.stats().demotions, 0);
    // Visit all cohorts, including the oldest, and check every returned ID.
    let pods = unique.div_ceil(width);
    let mut queries = Vec::new();
    let mut intersections = Vec::new();
    for i in 0..pods.max(4096) {
        let pod = i % pods;
        let key = pod.to_string();
        let mut terms = [vec![LabelTerm::Require {
            name: b"pod",
            values: ValueSelector::Exact(key.as_bytes()),
        }]];
        let timer = Instant::now();
        let ids = directory
            .label_candidates_with_scan_check(SCOPE, &terms, || false)
            .expect("expected an eager posting");
        queries.push(timer.elapsed().as_nanos());
        let expected = pod * width..((pod + 1) * width).min(unique);
        assert!(ids
            .iter()
            .copied()
            .eq(expected.map(|n| SeriesId((1 << SeriesId::LOCAL_BITS) | (n as u64 + 1)))));
        terms[0].push(LabelTerm::Require {
            name: b"__name__",
            values: ValueSelector::Exact(b"requests"),
        });
        let timer = Instant::now();
        let both = directory
            .label_candidates_with_scan_check(SCOPE, &terms, || false)
            .expect("expected an eager intersection");
        intersections.push(timer.elapsed().as_nanos());
        assert_eq!(ids, both);
    }
    let elapsed_ns: u128 = batches.iter().sum();
    if plan {
        let terms = [vec![LabelTerm::Require {
            name: b"__name__",
            values: ValueSelector::Exact(b"requests"),
        }]];
        let mut plans = Vec::new();
        for _ in 0..100 {
            let timer = Instant::now();
            let ids = directory.label_candidates_with_scan_check(SCOPE, &terms, || false);
            plans.push(timer.elapsed().as_nanos());
            assert_eq!(ids.as_ref().map(Vec::len), Some(unique));
        }
        let mut windows = Vec::new();
        for _ in 0..100 {
            let timer = Instant::now();
            let ids = directory.label_candidates_for_window(SCOPE, &terms, || COHORT * 2);
            windows.push(timer.elapsed().as_nanos());
            assert_eq!(ids, None, "use the time index, never a candidate prefix");
        }
        println!(
            "{{\"rounds\":{rounds},\"metric_ids\":{unique},\"metric_p99_ns\":{},\
             \"window_rows\":{},\"window_plan_p99_ns\":{}}}",
            p99(&mut plans),
            COHORT * 2,
            p99(&mut windows)
        );
    }
    println!(
        "{{\"rotate\":{rotate},\"width\":{width},\"unique\":{unique},\"index_bytes\":{},\
         \"definitions\":{},\"batch_ns\":{elapsed_ns},\"batch_p99_ns\":{},\
         \"queries_per_kind\":{},\"query_p99_ns\":{},\"intersection_p99_ns\":{}}}",
        stats.heap_bytes,
        batches.len() * BATCH,
        p99(&mut batches),
        queries.len(),
        p99(&mut queries),
        p99(&mut intersections),
    );
    Ok(())
}

fn main() -> hourwing_tablet_contract::Result<()> {
    let rotate = match std::env::args().nth(1).as_deref() {
        Some(mode @ ("retain" | "retire")) => {
            retention::run(mode == "retire").expect("retention comparison");
            return Ok(());
        }
        Some("generations") => return run(true, 8, 64, true),
        Some("history") => {
            for rounds in [16, 32, 64] {
                run(true, 8, rounds, true)?;
            }
            return Ok(());
        }
        Some("rotate") => true,
        Some("fixed") => false,
        _ => panic!("expected fixed, rotate, generations, history, retain or retire"),
    };
    for width in [4, 5, 8, 16, 32, 128, 256] {
        run(rotate, width, ROUNDS, false)?;
    }
    Ok(())
}
