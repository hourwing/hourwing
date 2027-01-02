// SPDX-License-Identifier: Apache-2.0

use super::*;
use hourwing_faultfs::RealFs;
use hourwing_tablet_contract::{
    label_page_query_stats, LabelTerm, SampleValue, SimClock, SubBatchId, ValueSelector,
};
use parking_lot::RwLock;
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;

fn exact_term<'a>(name: &'a str, value: &'a str) -> LabelTerm<'a> {
    LabelTerm::Require {
        name: name.as_bytes(),
        values: ValueSelector::Exact(value.as_bytes()),
    }
}

fn drain_maintenance(
    shared: &RwLock<PersistentTabletPool<RealFs, SimClock>>,
    worker: &mut OnlineMaintenance,
    wall_ms: i64,
) {
    let mut idle = 0;
    for _ in 0..512 {
        let step = worker.step_at_wall_ms(shared, wall_ms).unwrap();
        let sealed: u64 = shared
            .read()
            .series_directories()
            .iter()
            .map(|d| d.label_index_stats().sealed_generations)
            .sum();
        let work = step.checkpoint_parts + step.compactions + step.l0_splits + step.l1_merges;
        if work == 0 && sealed == 0 && !step.busy {
            idle += 1;
            if idle >= 2 {
                break;
            }
        } else {
            idle = 0;
        }
    }
}

#[test]
fn q5_phase1a_cold_reopen_origin_order_skips_cold_images_and_preserves_returning_series() {
    const TABLET: TabletId = TabletId(1);
    const EPOCH: Epoch = Epoch(1);
    const SCOPE: ScopeId = ScopeId(1);
    const WAVE_SERIES: usize = 8_192;
    const RETIRED_WAVES: usize = 9;
    const SLOTS: u16 = 16;
    const DAY_MS: i64 = 86_400_000;
    const BASE_TS: i64 = 1_797_000_000_000;
    const ACTIVE_TS: i64 = BASE_TS + 12 * DAY_MS;
    const MIXED_TS: i64 = BASE_TS + 14 * DAY_MS;

    let dir = tempfile::tempdir().unwrap();
    let clock = Arc::new(SimClock::new(1_000));
    // 2 MiB single-tablet budget -> tune_label_generation_for_tablet selects 8,192 rows/gen.
    let config = TabletPoolConfig {
        label_cache_bytes: Some(2 << 20),
        max_wal_segment_bytes: 32 << 20,
        ..TabletPoolConfig::default()
    };

    let mut pool =
        PersistentTabletPool::open(RealFs::default(), dir.path(), clock.clone(), config).unwrap();
    pool.enable_catalog_v2();
    let slot_range = SlotRange::new(0, SLOTS - 1).unwrap();
    pool.register_tablet(TabletRegistration::standard(
        ScopeGroupId::SHARED,
        TABLET,
        slot_range,
        EPOCH,
        TabletRole::Primary,
        CoverageManifest::new_full(ScopeGroupId::SHARED, TABLET, slot_range, EPOCH),
    ))
    .unwrap();
    for d in pool.series_directories() {
        d.tune_label_generation_for_tablet(2 << 20, TABLET);
    }

    let shared = RwLock::new(pool);
    let mut worker = OnlineMaintenance::default();
    let mut sub_batch_id = 0u128;
    let mut last_seq = TabletSeq::ZERO;

    let mut returning_defs: Vec<SeriesDef> = Vec::new();
    let mut active_expected: BTreeMap<SeriesId, f64> = BTreeMap::new();
    let mut mixed_expected: BTreeMap<SeriesId, f64> = BTreeMap::new();

    let total_waves = RETIRED_WAVES + 1;
    for wave in 0..total_waves {
        let is_active = wave == RETIRED_WAVES;
        let ts = if is_active {
            ACTIVE_TS
        } else {
            BASE_TS + (wave as i64) * DAY_MS
        };
        let mut wave_defs = Vec::with_capacity(WAVE_SERIES);
        {
            let mut p = shared.write();
            for i in 0..WAVE_SERIES {
                let slot = SlotId((i as u16) % SLOTS);
                let metric = if i % 64 == 0 {
                    "q5_cold_probe_metric"
                } else {
                    "q5_bg_metric"
                };
                let labels = vec![
                    CanonicalLabel::new("__name__", metric).unwrap(),
                    CanonicalLabel::new("cycle", format!("w{wave}")).unwrap(),
                    CanonicalLabel::new("series_id", format!("s{i}")).unwrap(),
                ];
                let (def, _) = p
                    .allocate_series(TABLET, SCOPE, slot, labels, OriginSeq::ZERO)
                    .unwrap();
                wave_defs.push((i, def));
            }
        }
        // Write in chunks so first_origin increases monotonically across waves.
        for chunk in wave_defs.chunks(2_048) {
            sub_batch_id += 1;
            let mut p = shared.write();
            let samples: Vec<(SeriesId, i64, SampleValue)> = chunk
                .iter()
                .map(|(i, def)| {
                    let val = (wave * 100_000 + *i) as f64;
                    if is_active && *i % 64 == 0 {
                        active_expected.insert(def.series_id, val);
                    }
                    (def.series_id, ts, SampleValue::Float(val))
                })
                .collect();
            let out = p.submit_node_write_batch(NodeWriteBatch {
                sub_batches: vec![TabletWriteSubBatch {
                    tablet_id: TABLET,
                    epoch: EPOCH,
                    scope_id: SCOPE,
                    sub_batch_id: SubBatchId(sub_batch_id),
                    payload_sha256: Sha256::digest(format!("q5-p1a/{sub_batch_id}").as_bytes())
                        .into(),
                    series_defs: chunk.iter().map(|(_, d)| d.clone()).collect(),
                    samples,
                    exemplars: Vec::new(),
                }],
            });
            for ack in out.results {
                last_seq = ack.unwrap().receipt.tablet_seq;
            }
            p.advance_committed_seq(TABLET, EPOCH, last_seq).unwrap();
        }
        if wave == 0 {
            for (i, def) in &wave_defs {
                if *i % 64 == 0 && returning_defs.len() < 4 {
                    returning_defs.push(def.clone());
                }
            }
        }
        if is_active {
            // Also write a separate mixed window (MIXED_TS) containing both active wave series
            // and 4 long-lived returning series originally created in wave 0.
            sub_batch_id += 1;
            let mut samples = Vec::new();
            for (idx, def) in returning_defs.iter().enumerate() {
                let val = 9_000_000.0 + idx as f64;
                mixed_expected.insert(def.series_id, val);
                samples.push((def.series_id, MIXED_TS, SampleValue::Float(val)));
            }
            for (i, def) in wave_defs.iter().filter(|(i, _)| *i % 64 == 0).take(8) {
                let val = 8_000_000.0 + *i as f64;
                mixed_expected.insert(def.series_id, val);
                samples.push((def.series_id, MIXED_TS, SampleValue::Float(val)));
            }
            let mut p = shared.write();
            let out = p.submit_node_write_batch(NodeWriteBatch {
                sub_batches: vec![TabletWriteSubBatch {
                    tablet_id: TABLET,
                    epoch: EPOCH,
                    scope_id: SCOPE,
                    sub_batch_id: SubBatchId(sub_batch_id),
                    payload_sha256: Sha256::digest(format!("q5-p1a/{sub_batch_id}").as_bytes())
                        .into(),
                    series_defs: Vec::new(),
                    samples,
                    exemplars: Vec::new(),
                }],
            });
            for ack in out.results {
                last_seq = ack.unwrap().receipt.tablet_seq;
            }
            p.advance_committed_seq(TABLET, EPOCH, last_seq).unwrap();
        }
        clock.advance_ms(60_000);
        for _ in 0..2 {
            worker.step_at_wall_ms(&shared, MIXED_TS + 120_000).unwrap();
        }
    }
    drain_maintenance(&shared, &mut worker, MIXED_TS + 120_000);
    drop(shared.into_inner());

    // Cold reopen WITHOUT running OnlineMaintenance afterwards.
    let reopened =
        PersistentTabletPool::open(RealFs::default(), dir.path(), clock, config).unwrap();
    let dir_snap = reopened.series_directories().into_iter().next().unwrap();
    let st = dir_snap.label_index_stats();
    assert!(
        !dir_snap.label_index_demoted(),
        "cold reopen must not demote label index"
    );
    assert_eq!(
        st.sealed_generations, 0,
        "A-Zero-1 must pre-page sealed generations during cold reopen (got sealed={})",
        st.sealed_generations
    );
    assert!(
        st.paged_images >= 4,
        "A-Zero-1 must produce pre-paged origin-ordered images during cold reopen (got {})",
        st.paged_images
    );

    let wm = ReadWatermark::new(EPOCH, last_seq);

    // 1. Active-only window: cold retired images must be skipped >= 75% and results exact.
    let active_window = TimeRange::inclusive(ACTIVE_TS - 1_000, ACTIVE_TS + 1_000).unwrap();
    let view = reopened
        .open_selected_read_view(TABLET, SCOPE, wm, &[active_window])
        .unwrap();
    let clauses = vec![vec![exact_term("__name__", "q5_cold_probe_metric")]];
    let before = label_page_query_stats();
    let candidates = view
        .window_label_candidates(&clauses)
        .expect("window_label_candidates must use label index");
    let after = label_page_query_stats();
    let skipped = after.skipped_by_bounds - before.skipped_by_bounds;
    let probed = after.probes - before.probes;
    let visited = skipped + probed;
    assert!(
        visited >= 4 && skipped * 4 >= visited * 3,
        "cold reopen must skip >=75% of cold paged images on active window: skipped={skipped}, probed={probed}, visited={visited}"
    );

    let collect_window = |win: TimeRange, cands: Option<&[SeriesId]>| -> BTreeMap<SeriesId, f64> {
        let v = reopened
            .open_selected_read_view(TABLET, SCOPE, wm, &[win])
            .unwrap();
        let mut out = BTreeMap::new();
        v.visit_series_selected(
            &[win],
            cands,
            |def, windows| {
                if def
                    .canonical_labels
                    .iter()
                    .any(|l| l.name == "__name__" && l.value == "q5_cold_probe_metric")
                {
                    windows.push(win);
                }
                true
            },
            |e| e,
            |def, rows| {
                assert_eq!(rows.len(), 1);
                let SampleValue::Float(val) = rows[0].value else {
                    panic!("expected float sample");
                };
                out.insert(def.series_id, val);
                Ok(())
            },
        )
        .unwrap();
        out
    };

    drop(view);
    let got_active_indexed = collect_window(active_window, Some(&candidates));
    let got_active_full = collect_window(active_window, None);
    assert_eq!(got_active_indexed, active_expected);
    assert_eq!(got_active_full, active_expected);

    // 2. Mixed window (active wave + returning wave-0 series): zero missed reads, zero wrong values.
    let mixed_window = TimeRange::inclusive(MIXED_TS - 1_000, MIXED_TS + 1_000).unwrap();
    let mixed_view = reopened
        .open_selected_read_view(TABLET, SCOPE, wm, &[mixed_window])
        .unwrap();
    let mixed_candidates = mixed_view.window_label_candidates(&clauses);
    // Selective query targeting s0 (only 10 series total across all 10 waves) must stay
    // strictly inside the label index and return BOTH the returning wave-0 s0 and active s0.
    let returning_s0_clauses = vec![vec![
        exact_term("__name__", "q5_cold_probe_metric"),
        exact_term("series_id", "s0"),
    ]];
    let returning_s0_candidates = mixed_view
        .window_label_candidates(&returning_s0_clauses)
        .expect("selective mixed-window query must stay on label index");
    assert!(
        returning_s0_candidates.contains(&returning_defs[0].series_id),
        "label index must return returning wave-0 series_id=s0 from cold archive"
    );
    drop(mixed_view);
    let got_mixed_indexed = collect_window(mixed_window, mixed_candidates.as_deref());
    let got_mixed_full = collect_window(mixed_window, None);
    assert_eq!(got_mixed_indexed, mixed_expected);
    assert_eq!(got_mixed_full, mixed_expected);
    for def in &returning_defs {
        assert!(
            got_mixed_indexed.contains_key(&def.series_id),
            "returning wave-0 series {:?} must be present in mixed window",
            def.series_id
        );
    }

    // 3. Rate-read bounded metric path must also match mixed_expected exactly.
    let rate_view = reopened
        .pin_rate_read(TABLET, SCOPE, wm, mixed_window)
        .unwrap();
    let never = || false;
    let mut scan = rate_view
        .prepare_with_equalities("q5_cold_probe_metric".to_owned(), &[], false, &never)
        .unwrap();
    let mut rate_got = BTreeMap::new();
    let mut buf = Vec::new();
    while let Some(sid) = scan.next_series(&mut buf, &never).unwrap() {
        assert_eq!(buf.len(), 1);
        rate_got.insert(sid, buf[0].1);
    }
    assert_eq!(rate_got, mixed_expected);
}
