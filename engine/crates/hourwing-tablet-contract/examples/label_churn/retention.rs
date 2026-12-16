// SPDX-License-Identifier: Apache-2.0
//! Both modes page the directory. Only the second one pages the label index.
use super::*;
use hourwing_faultfs::{Fs, PageFile, RealFs};
use std::error::Error;

type Result<T> = std::result::Result<T, Box<dyn Error>>;

fn rss_kib() -> Result<usize> {
    let output = std::process::Command::new("ps")
        .args(["-o", "rss=", "-p", &std::process::id().to_string()])
        .output()?;
    if !output.status.success() {
        return Err("ps failed to measure RSS".into());
    }
    Ok(std::str::from_utf8(&output.stdout)?.trim().parse()?)
}

fn maintenance(directory: &mut Arc<ReplicaSeriesDirectory>, retire: bool) -> Result<()> {
    let writer = || RealFs::default().page_writer(&std::env::temp_dir());
    if let Some(plan) = directory.page_plan(65536) {
        let prepared = plan.prepare(writer()?.ok_or("missing directory page writer")?)?;
        assert!(prepared.install(directory, None));
    }
    if let Some(mut image) = Arc::get_mut(directory).unwrap().unpin_identity_pages() {
        image.unpin();
    }
    if retire {
        if let Some(plan) = directory.label_page_plan() {
            assert!(plan.publish(writer()?.ok_or("missing label page writer")?)?);
        }
        if let Some(mut image) = directory.label_page_to_trim() {
            image.unpin();
        }
    }
    Ok(())
}

fn sample(directory: &ReplicaSeriesDirectory, start: usize, count: usize) -> u128 {
    let mut samples = Vec::new();
    for i in 0..4096 {
        let pod = (start + (i * 7919) % count) / 8;
        let key = pod.to_string();
        let terms = [vec![LabelTerm::Require {
            name: b"pod",
            values: ValueSelector::Exact(key.as_bytes()),
        }]];
        let timer = Instant::now();
        let ids = directory
            .label_candidates_with_scan_check(SCOPE, &terms, || panic!("directory scan"))
            .expect("complete indexed lookup");
        samples.push(timer.elapsed().as_nanos());
        assert!(
            ids.iter()
                .copied()
                .eq((pod * 8..pod * 8 + 8)
                    .map(|n| SeriesId::encode(SlotId(1), n as u64 + 1).unwrap()))
        );
    }
    p99(&mut samples)
}

pub(super) fn run(retire: bool) -> Result<()> {
    let cache = Arc::new(LabelCache::new(64 << 20));
    let mut directory = Arc::new(ReplicaSeriesDirectory::with_label_cache(
        TabletId(1),
        SlotRange::new(1, 1)?,
        Some(cache.clone()),
    ));
    let mut write_ns = 0;
    let mut maintenance_ns = 0;
    let mut last_cycle_peak = 0;
    let mut last_cycle_sum = 0;
    for round in 1..=256 {
        let timer = Instant::now();
        for cohort in [0, round] {
            for i in cohort * COHORT..(cohort + 1) * COHORT {
                Arc::get_mut(&mut directory)
                    .unwrap()
                    .apply_series_def(SeriesDef::new(
                        SCOPE,
                        SeriesId::encode(SlotId(1), i as u64 + 1)?,
                        vec![
                            CanonicalLabel::new("__name__", "requests")?,
                            CanonicalLabel::new("id", i.to_string())?,
                            CanonicalLabel::new("pod", (i / 8).to_string())?,
                        ],
                        OriginSeq::new(Epoch(1), TabletSeq(1), i as u32),
                    )?)?;
            }
        }
        write_ns += timer.elapsed().as_nanos();
        if round % 32 == 1 {
            last_cycle_peak = 0;
            last_cycle_sum = 0;
        }
        last_cycle_peak = last_cycle_peak.max(directory.label_index_stats().heap_bytes);
        let timer = Instant::now();
        maintenance(&mut directory, retire)?;
        maintenance_ns += timer.elapsed().as_nanos();
        let unique = (round + 1) * COHORT;
        let stats = directory.label_index_stats();
        last_cycle_sum += stats.heap_bytes;
        assert_eq!(stats.series as usize, unique);
        assert_eq!(
            stats.paged_series as usize,
            if retire {
                (unique - 1) / 65536 * 65536
            } else {
                0
            }
        );
        assert_eq!(cache.stats().demotions, 0);
        // Include a half-full and a completely full last generation.
        if ![16, 32, 64, 128, 240, 255, 256].contains(&round) {
            continue;
        }
        let cycle_mean = last_cycle_sum / ((round - 1) % 32 + 1) as u64;
        let rss_before = rss_kib()?;
        let recent = sample(&directory, round * COHORT, COHORT);
        let recurring = sample(&directory, 0, COHORT);
        let rss_active = rss_kib()?;
        let history = sample(&directory, 0, unique);
        let rss_after = rss_kib()?;
        let metric = [vec![LabelTerm::Require {
            name: b"__name__",
            values: ValueSelector::Exact(b"requests"),
        }]];
        assert!(directory
            .label_candidates_for_window(SCOPE, &metric, || COHORT * 2)
            .is_none());
        let ids = directory
            .label_candidates_with_scan_check(SCOPE, &metric, || panic!("cold scan"))
            .unwrap();
        assert!(ids
            .into_iter()
            .eq((1..=unique).map(|n| SeriesId::encode(SlotId(1), n as u64).unwrap())));
        assert_eq!(cache.stats().inspected_definitions, 0);
        println!("{{\"retire\":{retire},\"round\":{round},\"unique\":{unique},\"index_bytes\":{},\
            \"cycle_mean_bytes\":{cycle_mean},\"cycle_peak_before_maintenance_bytes\":{last_cycle_peak},\
            \"mapped_bytes\":{},\"label_page_bytes\":{},\"paged_series\":{},\
            \"rss_before_kib\":{rss_before},\"rss_active_kib\":{rss_active},\"rss_after_kib\":{rss_after},\
            \"recent_p99_ns\":{recent},\"recurring_p99_ns\":{recurring},\"history_p99_ns\":{history},\
            \"write_ns\":{write_ns},\"maintenance_ns\":{maintenance_ns}}}",
            stats.heap_bytes, PageFile::mapped_bytes(), stats.page_bytes, stats.paged_series);
    }
    Ok(())
}
