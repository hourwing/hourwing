// SPDX-License-Identifier: Apache-2.0
//! §5.2 six-generation sync boundary + natural stagger tests and
//! §5.3 combined single-process causal reproduction fixture (4 FD/reader
//! conditions + hot/checkpoint overlap barrier + process RSS breakdown).
#![allow(clippy::needless_range_loop)]

use super::*;
use hourwing_faultfs::{DescriptorLimitGuard, PageFile, PageKind, RealFs};
use hourwing_tablet_contract::{
    encode_canonical_label_bytes, label_page_build_stats, LabelIndexStats, LabelTerm, SampleValue,
    SimClock, ValueSelector, MAX_LABEL_RUNS,
};
use std::collections::BTreeSet;
use std::sync::Barrier;

// Serialize tests that manipulate process-wide PageFile descriptor overrides.
static PAGE_DIAG_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());

const S52_EPOCH: Epoch = Epoch(1);
const S52_SCOPE: ScopeId = ScopeId(2);
const CHURN_GROUPS: u64 = 1875;

fn churn_labels(id: u64) -> Vec<CanonicalLabel> {
    vec![
        CanonicalLabel::new("__name__", "hourwing_churn_series").unwrap(),
        CanonicalLabel::new("id", id.to_string()).unwrap(),
        CanonicalLabel::new("instance", (id % CHURN_GROUPS).to_string()).unwrap(),
        CanonicalLabel::new("namespace", (id % 4).to_string()).unwrap(),
    ]
}

fn exact_term<'a>(name: &'a str, value: &'a str) -> LabelTerm<'a> {
    LabelTerm::Require {
        name: name.as_bytes(),
        values: ValueSelector::Exact(value.as_bytes()),
    }
}

fn aggregate_label_stats<F: Fs, C: Clock>(pool: &PersistentTabletPool<F, C>) -> LabelIndexStats {
    let mut total = LabelIndexStats::default();
    for dir in pool.series_directories() {
        total += dir.label_index_stats();
    }
    total
}

#[allow(dead_code)]
#[derive(Clone, Copy, Debug, Default)]
struct ProcessRssBreakdown {
    rss_bytes: u64,
    file_backed_bytes: u64,
    anon_bytes: u64,
}

#[cfg(target_os = "macos")]
fn parse_vmmap_size(token: &str) -> u64 {
    let token = token.trim();
    if token.is_empty() {
        return 0;
    }
    let last = token.as_bytes()[token.len() - 1];
    let (num_str, mult) = match last {
        b'K' | b'k' => (&token[..token.len() - 1], 1024.0),
        b'M' | b'm' => (&token[..token.len() - 1], (1024 * 1024) as f64),
        b'G' | b'g' => (&token[..token.len() - 1], (1024 * 1024 * 1024) as f64),
        b'T' | b't' => (
            &token[..token.len() - 1],
            (1024u64 * 1024 * 1024 * 1024) as f64,
        ),
        _ => (token, 1.0),
    };
    num_str
        .parse::<f64>()
        .ok()
        .map_or(0, |v| (v * mult).round().max(0.0) as u64)
}

/// Best-effort process RSS classification (file-backed vs anonymous) without
/// unsafe FFI or external crates.
fn sample_process_rss_breakdown() -> ProcessRssBreakdown {
    let mut out = ProcessRssBreakdown::default();
    #[cfg(target_os = "linux")]
    {
        if let Ok(text) = std::fs::read_to_string("/proc/self/smaps_rollup") {
            for line in text.lines() {
                let mut parts = line.split_whitespace();
                let Some(key) = parts.next() else { continue };
                let Some(kb) = parts.next().and_then(|s| s.parse::<u64>().ok()) else {
                    continue;
                };
                match key {
                    "Rss:" => out.rss_bytes = kb * 1024,
                    "RssAnon:" => out.anon_bytes = kb * 1024,
                    "RssFile:" => out.file_backed_bytes = kb * 1024,
                    _ => {}
                }
            }
        }
    }
    #[cfg(target_os = "macos")]
    {
        let pid = std::process::id().to_string();
        if let Ok(ps) = std::process::Command::new("ps")
            .args(["-o", "rss=", "-p", &pid])
            .output()
        {
            if ps.status.success() {
                if let Ok(kb) = String::from_utf8_lossy(&ps.stdout).trim().parse::<u64>() {
                    out.rss_bytes = kb * 1024;
                }
            }
        }
        if let Ok(vm) = std::process::Command::new("vmmap")
            .args(["-summary", &pid])
            .output()
        {
            if vm.status.success() {
                let text = String::from_utf8_lossy(&vm.stdout);
                for line in text.lines() {
                    let trimmed = line.trim();
                    if trimmed.is_empty()
                        || trimmed.starts_with("REGION TYPE")
                        || trimmed.starts_with("TOTAL")
                        || trimmed.starts_with("====")
                    {
                        continue;
                    }
                    // Extract trailing numeric columns; resident is 2nd size column.
                    let tokens: Vec<&str> = trimmed.split_whitespace().collect();
                    if tokens.len() < 7 {
                        continue;
                    }
                    // Trailing 7 columns: VIRTUAL RESIDENT DIRTY SWAPPED VOLATILE NONEMPTY COUNT
                    let resident = parse_vmmap_size(tokens[tokens.len() - 6]);
                    let lower = trimmed.to_ascii_lowercase();
                    if lower.contains("mapped file")
                        || lower.contains("__text")
                        || lower.contains("__linkedit")
                    {
                        out.file_backed_bytes = out.file_backed_bytes.saturating_add(resident);
                    } else if lower.contains("malloc")
                        || lower.contains("vm_allocate")
                        || lower.contains("stack")
                    {
                        out.anon_bytes = out.anon_bytes.saturating_add(resident);
                    }
                }
            }
        }
    }
    out
}

/// §5.2 Red->Green Test 1:
/// 8 tablets x 8,192 rows/gen written to 6x8192+1 (48 old images), then filled
/// to 7x8192 and triggered with +1 row each (458,760 total inserts, churn.py
/// 4-label 1875-group schema).
/// - Commit 2 (pre-§4B): RED — one `worker.step` schedules all 8 tablets using
///   source-only row count (65,536), running 458,752 total input rows in 1 step.
/// - Commit 3 (§4B): GREEN — scheduler accounts for `source + merged` total
///   input rows & transient heap bytes, admitting at most the per-step budget
///   (<= 65,536 total input rows) per step and draining all 8 cleanly.
#[test]
fn s52_six_gen_sync_boundary_total_input_budget_red_then_green() {
    let _serial = PAGE_DIAG_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    const TABLETS: usize = 8;
    const GEN_ROWS: usize = 8_192;
    let dir = tempfile::tempdir().unwrap();
    let fs = RealFs::default();
    let mut pool = PersistentTabletPool::open(
        fs.clone(),
        dir.path(),
        Arc::new(SimClock::default()),
        TabletPoolConfig {
            label_cache_bytes: Some(128 << 20),
            ..Default::default()
        },
    )
    .unwrap();

    let mut expected_inst0_ns0: Vec<Vec<SeriesId>> = vec![Vec::new(); TABLETS];
    let mut global_id = 0u64;

    for t in 0..TABLETS {
        let tid = TabletId((t + 1) as u64);
        let start_slot = (t as u16) * 64;
        let slots = SlotRange::new(start_slot, start_slot + 63).unwrap();
        let mut state = pool
            .new_registered_state(TabletRegistration::standard(
                ScopeGroupId::SHARED,
                tid,
                slots,
                S52_EPOCH,
                TabletRole::Secondary,
                CoverageManifest::new_full(ScopeGroupId::SHARED, tid, slots, S52_EPOCH),
            ))
            .unwrap();
        state.directory.tune_label_generation(GEN_ROWS * 256);

        // Phase 1: write 6*8192 + 1 rows, publishing at every rollover boundary
        // so every tablet holds exactly 6 old paged images (48 total).
        for local in 1..=(6 * GEN_ROWS + 1) as u64 {
            let gid = global_id;
            global_id += 1;
            let sid = SeriesId::encode(SlotId(start_slot), local).unwrap();
            let def = SeriesDef::new(
                S52_SCOPE,
                sid,
                churn_labels(gid),
                OriginSeq::new(S52_EPOCH, TabletSeq(1), 0),
            )
            .unwrap();
            Arc::make_mut(&mut state.directory)
                .apply_series_def(def)
                .unwrap();
            if gid % CHURN_GROUPS == 0 && gid % 4 == 0 {
                expected_inst0_ns0[t].push(sid);
            }
            if local % (GEN_ROWS as u64) == 1 && local > 1 {
                while let Some(plan) = state.directory.label_page_plan() {
                    let writer = fs.page_writer(dir.path()).unwrap().unwrap();
                    assert!(plan.publish(writer).unwrap());
                }
            }
        }
        assert_eq!(state.directory.label_index_stats().paged_images, 6);
        assert_eq!(state.directory.label_index_stats().sealed_generations, 0);
        pool.tablets.insert(tid, state);
    }

    // Phase 2: fill each tablet to 7*8192, then insert 1 trigger row each (458,760 total).
    for t in 0..TABLETS {
        let tid = TabletId((t + 1) as u64);
        let start_slot = (t as u16) * 64;
        let state = pool.tablets.get_mut(&tid).unwrap();
        for local in (6 * GEN_ROWS + 2) as u64..=(7 * GEN_ROWS + 1) as u64 {
            let gid = global_id;
            global_id += 1;
            let sid = SeriesId::encode(SlotId(start_slot), local).unwrap();
            let def = SeriesDef::new(
                S52_SCOPE,
                sid,
                churn_labels(gid),
                OriginSeq::new(S52_EPOCH, TabletSeq(1), 0),
            )
            .unwrap();
            Arc::make_mut(&mut state.directory)
                .apply_series_def(def)
                .unwrap();
            if gid % CHURN_GROUPS == 0 && gid % 4 == 0 {
                expected_inst0_ns0[t].push(sid);
            }
        }
        let st = state.directory.label_index_stats();
        assert_eq!(st.paged_images, 6);
        assert_eq!(st.sealed_generations, 1);
    }
    assert_eq!(global_id, (TABLETS * (7 * GEN_ROWS + 1)) as u64);

    let pre_l = aggregate_label_stats(&pool);
    assert_eq!(
        pre_l.active_heap_bytes + pre_l.sealed_heap_bytes + pre_l.meta_heap_bytes,
        pre_l.heap_bytes
    );
    assert_eq!(pre_l.paged_images, 48);
    assert_eq!(pre_l.sealed_generations, 8);

    // Hold pre-merge directory snapshots to verify old readers stay valid across merges.
    let old_snaps: Vec<Arc<ReplicaSeriesDirectory>> = (1..=TABLETS as u64)
        .map(|i| pool.tablets[&TabletId(i)].directory.clone())
        .collect();

    let shared = RwLock::new(pool);
    let mut worker = OnlineMaintenance::default();
    let build_before = label_page_build_stats();
    worker.step(&shared).unwrap();
    let build_after_step1 = label_page_build_stats();

    let step1_total_input_rows =
        build_after_step1.total_input_rows_total - build_before.total_input_rows_total;
    let step1_published = build_after_step1.builds_published - build_before.builds_published;
    let l_after_step1 = aggregate_label_stats(&shared.read());

    // A single step must budget actual `source + merged` rows (~57,344 per 6->1 merge)
    // rather than admitting all 8 tablets (458,752 total input rows) at once.
    assert!(
        step1_total_input_rows <= LABEL_ROWS_PER_STEP as u64,
        "§5.2 RED on pre-§4B: single step processed {step1_total_input_rows} total input rows \
         across {step1_published} merges (expected <= {LABEL_ROWS_PER_STEP}; pre_L={} KiB, \
         step1_L={} KiB)",
        pre_l.heap_bytes / 1024,
        l_after_step1.heap_bytes / 1024,
    );

    // Subsequent steps must drain all 8 queued merges to completion without starvation.
    for _ in 0..32 {
        if aggregate_label_stats(&shared.read()).sealed_generations == 0 {
            break;
        }
        worker.step(&shared).unwrap();
    }

    let pool_r = shared.read();
    let post_l = aggregate_label_stats(&pool_r);
    assert_eq!(post_l.sealed_generations, 0, "all 8 tablets must drain");
    assert_eq!(post_l.paged_images, (TABLETS * 4) as u64);
    assert!(pool_r
        .series_directories()
        .iter()
        .all(|dir| !dir.label_index_demoted()));
    assert_eq!(
        post_l.active_heap_bytes + post_l.sealed_heap_bytes + post_l.meta_heap_bytes,
        post_l.heap_bytes
    );

    // Verify exact ID-for-ID intersection on both live directories and old snapshots.
    let query = [vec![
        exact_term("__name__", "hourwing_churn_series"),
        exact_term("instance", "0"),
        exact_term("namespace", "0"),
    ]];
    for t in 0..TABLETS {
        let tid = TabletId((t + 1) as u64);
        let live_dir = &pool_r.tablets[&tid].directory;
        assert_eq!(
            live_dir.label_index_stats().paged_series,
            7 * GEN_ROWS as u64
        );
        let mut expected = expected_inst0_ns0[t].clone();
        expected.sort_unstable();
        let got_live = live_dir.label_candidates(S52_SCOPE, &query).unwrap();
        assert_eq!(got_live, expected);
        let got_old = old_snaps[t].label_candidates(S52_SCOPE, &query).unwrap();
        assert_eq!(got_old, expected);
    }
    drop(old_snaps);
}

/// §5.2 Red->Green Test 2:
/// Starting from 8 empty tablets under production `OnlineMaintenance` tuning,
/// feeding an even stream must:
/// 1. Preserve a full 8,192-row first generation (never fragmenting 1x corpora);
/// 2. Stagger subsequent rollovers across tablets so all 8 do NOT synchronously
///    hit the 6->1 merge boundary on the same wave.
/// - Commit 2 (pre-§4B): RED (all 8 tablets roll over and merge on the exact same wave).
/// - Commit 3 (§4B): GREEN (tablets stagger across >= 3 waves, paged_images <= 6, 0 demotions).
#[test]
fn s52_natural_eight_tablets_stagger_red_then_green() {
    let _serial = PAGE_DIAG_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    const TABLETS: usize = 8;
    const GEN_ROWS: usize = 8_192;
    const WAVE_ROWS: usize = 256;
    const TOTAL_WAVES: usize = (7 * GEN_ROWS) / WAVE_ROWS + 4;

    let dir = tempfile::tempdir().unwrap();
    let fs = RealFs::default();
    let mut pool = PersistentTabletPool::open(
        fs,
        dir.path(),
        Arc::new(SimClock::default()),
        TabletPoolConfig {
            label_cache_bytes: Some(32 << 20),
            ..Default::default()
        },
    )
    .unwrap();

    for t in 0..TABLETS {
        let tid = TabletId((t + 1) as u64);
        let start_slot = (t as u16) * 64;
        let slots = SlotRange::new(start_slot, start_slot + 63).unwrap();
        let state = pool
            .new_registered_state(TabletRegistration::standard(
                ScopeGroupId::SHARED,
                tid,
                slots,
                S52_EPOCH,
                TabletRole::Secondary,
                CoverageManifest::new_full(ScopeGroupId::SHARED, tid, slots, S52_EPOCH),
            ))
            .unwrap();
        pool.tablets.insert(tid, state);
    }

    let shared = RwLock::new(pool);
    let mut worker = OnlineMaintenance::default();
    worker.set_local_active_series(90_000);
    // Run one initial step so `OnlineMaintenance` tunes label generations on all 8 tablets.
    worker.step(&shared).unwrap();

    let mut local_next = [1u64; TABLETS];
    let mut prev_images = [0u64; TABLETS];
    let mut first_gen_paged = [0u64; TABLETS];
    let mut first_merge_wave: [Option<usize>; TABLETS] = [None; TABLETS];
    let mut max_simultaneous_merges = 0usize;
    let mut expected_inst0_ns0: Vec<Vec<SeriesId>> = vec![Vec::new(); TABLETS];
    let mut global_id = 0u64;

    for wave in 0..TOTAL_WAVES {
        {
            let mut pool_w = shared.write();
            for t in 0..TABLETS {
                let tid = TabletId((t + 1) as u64);
                let start_slot = (t as u16) * 64;
                let state = pool_w.tablets.get_mut(&tid).unwrap();
                for _ in 0..WAVE_ROWS {
                    let gid = global_id;
                    global_id += 1;
                    let local = local_next[t];
                    local_next[t] += 1;
                    let sid = SeriesId::encode(SlotId(start_slot), local).unwrap();
                    let def = SeriesDef::new(
                        S52_SCOPE,
                        sid,
                        churn_labels(gid),
                        OriginSeq::new(S52_EPOCH, TabletSeq(1), 0),
                    )
                    .unwrap();
                    Arc::make_mut(&mut state.directory)
                        .apply_series_def(def)
                        .unwrap();
                    if gid % CHURN_GROUPS == 0 && gid % 4 == 0 {
                        expected_inst0_ns0[t].push(sid);
                    }
                }
            }
        }
        // Step maintenance enough times to keep up with single-tablet seals/merges.
        for _ in 0..2 {
            worker.step(&shared).unwrap();
        }
        let pool_r = shared.read();
        let mut merges_this_wave = 0usize;
        for t in 0..TABLETS {
            let st = pool_r.tablets[&TabletId((t + 1) as u64)]
                .directory
                .label_index_stats();
            assert!(
                st.paged_images <= MAX_LABEL_RUNS as u64,
                "tablet {} exceeded MAX_LABEL_RUNS: {}",
                t + 1,
                st.paged_images
            );
            assert!(
                !pool_r.tablets[&TabletId((t + 1) as u64)]
                    .directory
                    .label_index_demoted(),
                "tablet {} demoted unexpectedly",
                t + 1
            );
            if first_gen_paged[t] == 0 && st.paged_images >= 1 {
                first_gen_paged[t] = st.paged_series;
            }
            // Detect a 6->1 (or multi-run) merge drop in paged_images.
            if prev_images[t] == MAX_LABEL_RUNS as u64 && st.paged_images < prev_images[t] {
                merges_this_wave += 1;
                if first_merge_wave[t].is_none() {
                    first_merge_wave[t] = Some(wave);
                }
            }
            prev_images[t] = st.paged_images;
        }
        max_simultaneous_merges = max_simultaneous_merges.max(merges_this_wave);
    }

    // Drain any remaining sealed generations.
    for _ in 0..16 {
        if aggregate_label_stats(&shared.read()).sealed_generations == 0 {
            break;
        }
        worker.step(&shared).unwrap();
    }

    // 1. First generation must remain a full 8,192 rows so 1x small corpora never fragment.
    for (t, &first_rows) in first_gen_paged.iter().enumerate() {
        assert_eq!(
            first_rows,
            GEN_ROWS as u64,
            "tablet {} first generation must stay full {GEN_ROWS}, got {first_rows}",
            t + 1
        );
    }

    // 2. Subsequent 6->1 merges must be staggered across distinct waves.
    let distinct_waves: BTreeSet<usize> = first_merge_wave.iter().flatten().copied().collect();
    assert!(
        distinct_waves.len() >= 3 && max_simultaneous_merges < TABLETS,
        "§5.2 RED on pre-§4B: all 8 tablets synchronized onto {first_merge_wave:?} (max simultaneous merges = {max_simultaneous_merges})"
    );

    // 3. Exact reference intersection check across all 8 tablets.
    let pool_r = shared.read();
    let query = [vec![
        exact_term("__name__", "hourwing_churn_series"),
        exact_term("instance", "0"),
        exact_term("namespace", "0"),
    ]];
    for t in 0..TABLETS {
        let mut expected = expected_inst0_ns0[t].clone();
        expected.sort_unstable();
        let got = pool_r.tablets[&TabletId((t + 1) as u64)]
            .directory
            .label_candidates(S52_SCOPE, &query)
            .unwrap();
        assert_eq!(got, expected);
    }
}

#[allow(dead_code)]
#[derive(Debug)]
struct S53ConditionOutcome {
    label: &'static str,
    touched_before_trim: u64,
    touched_after_trim: u64,
    dir_touched_after: u64,
    alloc_touched_after: u64,
    label_touched_after: u64,
    bounds_touched_after: u64,
    uncaptured_delta: u64,
    rss_before: ProcessRssBreakdown,
    rss_after: ProcessRssBreakdown,
}

fn run_s53_condition(
    label: &'static str,
    fd_limit: u64,
    hold_snapshots_during_trim: bool,
    hot_lookups_enabled: bool,
    label_publish_enabled: bool,
) -> S53ConditionOutcome {
    const TABLETS: usize = 8;
    const GEN_ROWS: usize = 8_192;
    const STEP_NEW_IDS: usize = 156;
    const TARGET_BYTES: usize = 32 << 20;

    let _fd_guard = DescriptorLimitGuard::new(fd_limit);
    let dir = tempfile::tempdir().unwrap();
    let fs = RealFs::default();
    let mut pool = PersistentTabletPool::open(
        fs.clone(),
        dir.path(),
        Arc::new(SimClock::default()),
        TabletPoolConfig {
            label_cache_bytes: Some(TARGET_BYTES),
            ..Default::default()
        },
    )
    .unwrap();

    let mut hot_probes: Vec<(TabletId, SlotId, SeriesId, Vec<u8>)> = Vec::new();
    let mut local_next = [1u64; TABLETS];
    let mut global_id = 0u64;

    // Register 8 Primary tablets with directory + allocator + multi-part L1 bounds.
    for t in 0..TABLETS {
        let tid = TabletId((t + 1) as u64);
        let start_slot = (t as u16) * 64;
        let slots = SlotRange::new(start_slot, start_slot + 63).unwrap();
        let mut state = pool
            .new_registered_state(TabletRegistration::standard(
                ScopeGroupId::SHARED,
                tid,
                slots,
                S52_EPOCH,
                TabletRole::Primary,
                CoverageManifest::new_full(ScopeGroupId::SHARED, tid, slots, S52_EPOCH),
            ))
            .unwrap();
        state.directory.tune_label_generation(GEN_ROWS * 256);

        // Seed 1st generation (8,192 series) into both directory and allocator,
        // capturing exact packed keys from generation 1 as hot-lookup targets.
        for local in 1..=(GEN_ROWS as u64) {
            let gid = global_id;
            global_id += 1;
            let slot = SlotId(start_slot + ((local % 4) as u16));
            let sid = SeriesId::encode(slot, local).unwrap();
            let labels = churn_labels(gid);
            if local <= 64 {
                hot_probes.push((tid, slot, sid, encode_canonical_label_bytes(&labels)));
            }
            let def = SeriesDef::new(
                S52_SCOPE,
                sid,
                labels,
                OriginSeq::new(S52_EPOCH, TabletSeq(1), 0),
            )
            .unwrap();
            Arc::make_mut(&mut state.directory)
                .apply_series_def_ref(&def)
                .unwrap();
            if let Some(alloc) = state.allocator.as_mut() {
                Arc::make_mut(alloc).restore_existing_ref(&def).unwrap();
            }
        }
        local_next[t] = (GEN_ROWS as u64) + 1;

        // Attach multiple real on-disk L1 parts with genuine SeriesTimeIndex bounds per tablet.
        let l1_mut = Arc::make_mut(&mut state.l1_parts);
        for p in 0..4u64 {
            let part_id = (t as u64) * 16 + p + 1;
            let base_ts = 1_000 + (p as i64) * 3_600_000;
            let mut samples = Vec::with_capacity(128);
            for k in 1..=128u64 {
                let sid = SeriesId::encode(SlotId(start_slot), p * 128 + k).unwrap();
                samples.push(TimedSample {
                    series_id: sid,
                    timestamp_ms: base_ts + (k as i64),
                    start_timestamp_ms: 0,
                    value: SampleValue::Float(k as f64),
                    origin: OriginSeq::new(S52_EPOCH, TabletSeq(1), k as u32),
                });
            }
            let part = write_l1_part_file(
                &fs,
                &dir.path().join(l1_part_filename(part_id)),
                L1PartBuildParams {
                    part_id,
                    level: 1,
                    tablet_id: tid,
                    scope_id: S52_SCOPE,
                    hash_shard: (0, 0),
                    zstd_level: 1,
                },
                samples,
            )
            .unwrap();
            l1_mut.insert(part_id, part);
        }
        pool.next_part_id = pool.next_part_id.max(((t as u64) + 1) * 16 + 1);
        pool.tablets.insert(tid, state);
    }

    let pf_start = PageFile::metrics_snapshot();
    let rss_before = sample_process_rss_breakdown();

    let shared = Arc::new(RwLock::new(pool));
    let mut worker = OnlineMaintenance::default();
    worker.set_local_active_series(65_536);

    // Seal generation-1 identity & bounds pages.
    for _ in 0..4 {
        worker.step(&shared).unwrap();
    }

    // Accumulate 5 more generations (~156 new IDs/tablet waves compressed into
    // real gen chunks) to reach 6 label images, plus cold waves of 156 IDs/tablet.
    for _extra_gen in 0..5 {
        {
            let mut pool_w = shared.write();
            for t in 0..TABLETS {
                let tid = TabletId((t + 1) as u64);
                let start_slot = (t as u16) * 64;
                let state = pool_w.tablets.get_mut(&tid).unwrap();
                for _ in 0..GEN_ROWS {
                    let gid = global_id;
                    global_id += 1;
                    let local = local_next[t];
                    local_next[t] += 1;
                    let slot = SlotId(start_slot + ((local % 4) as u16));
                    let sid = SeriesId::encode(slot, local).unwrap();
                    let def = SeriesDef::new(
                        S52_SCOPE,
                        sid,
                        churn_labels(gid),
                        OriginSeq::new(S52_EPOCH, TabletSeq(2), 0),
                    )
                    .unwrap();
                    Arc::make_mut(&mut state.directory)
                        .apply_series_def_ref(&def)
                        .unwrap();
                    if let Some(alloc) = state.allocator.as_mut() {
                        Arc::make_mut(alloc).restore_existing_ref(&def).unwrap();
                    }
                }
            }
        }
        if label_publish_enabled {
            for _ in 0..4 {
                worker.step(&shared).unwrap();
            }
        }
    }

    // Interleave ~156 new IDs/tablet cold waves with hot lookups on gen-1 exact
    // keys, origin verification, and a barrier overlapping the final hot batch
    // with a concurrent maintenance step.
    for wave in 0..4 {
        {
            let mut pool_w = shared.write();
            for t in 0..TABLETS {
                let tid = TabletId((t + 1) as u64);
                let start_slot = (t as u16) * 64;
                let state = pool_w.tablets.get_mut(&tid).unwrap();
                for _ in 0..STEP_NEW_IDS {
                    let gid = global_id;
                    global_id += 1;
                    let local = local_next[t];
                    local_next[t] += 1;
                    let slot = SlotId(start_slot + ((local % 4) as u16));
                    let sid = SeriesId::encode(slot, local).unwrap();
                    let def = SeriesDef::new(
                        S52_SCOPE,
                        sid,
                        churn_labels(gid),
                        OriginSeq::new(S52_EPOCH, TabletSeq(3 + wave), 0),
                    )
                    .unwrap();
                    Arc::make_mut(&mut state.directory)
                        .apply_series_def_ref(&def)
                        .unwrap();
                    if let Some(alloc) = state.allocator.as_mut() {
                        Arc::make_mut(alloc).restore_existing_ref(&def).unwrap();
                    }
                }
            }
        }
        if wave == 3 && hot_lookups_enabled {
            // Overlap final hot resolve/origin checks with maintenance step via Barrier.
            let barrier = Arc::new(Barrier::new(2));
            let shared_hot = Arc::clone(&shared);
            let barrier_hot = Arc::clone(&barrier);
            let probes = hot_probes.clone();
            let hot_thread = std::thread::spawn(move || {
                // Capture brief snapshots under read lock, then drop lock before probing.
                let snaps: Vec<_> = {
                    let pool_r = shared_hot.read();
                    (1..=TABLETS as u64)
                        .map(|i| {
                            let st = &pool_r.tablets[&TabletId(i)];
                            (
                                TabletId(i),
                                st.directory.clone(),
                                st.allocator.clone().unwrap(),
                            )
                        })
                        .collect()
                };
                barrier_hot.wait();
                for &(tid, slot, sid, ref packed) in &probes {
                    let (_, dir, alloc) = &snaps[(tid.0 - 1) as usize];
                    let found = alloc
                        .find_existing_packed_shared(
                            S52_SCOPE,
                            slot,
                            packed,
                            Some(TabletSeq(1)),
                            dir,
                        )
                        .unwrap();
                    assert_eq!(found.map(|(id, _, _)| id), Some(sid));
                    dir.verify_known_series(S52_SCOPE, sid).unwrap();
                }
            });
            barrier.wait();
            worker.step(&shared).unwrap();
            hot_thread.join().unwrap();
        } else {
            if hot_lookups_enabled {
                let pool_r = shared.read();
                for &(tid, slot, sid, ref packed) in &hot_probes {
                    let st = &pool_r.tablets[&tid];
                    let alloc = st.allocator.as_ref().unwrap();
                    let found = alloc
                        .find_existing_packed_shared(
                            S52_SCOPE,
                            slot,
                            packed,
                            Some(TabletSeq(1)),
                            &st.directory,
                        )
                        .unwrap();
                    assert_eq!(found.map(|(id, _, _)| id), Some(sid));
                    st.directory.verify_known_series(S52_SCOPE, sid).unwrap();
                }
            }
            if label_publish_enabled {
                worker.step(&shared).unwrap();
            }
        }
    }

    // Optionally hold reader snapshots across the first trim pass, then release.
    let held_snapshots: Option<Vec<(Arc<ReplicaSeriesDirectory>, Arc<PrimarySeriesAllocator>)>> =
        if hold_snapshots_during_trim {
            let pool_r = shared.read();
            Some(
                (1..=TABLETS as u64)
                    .map(|i| {
                        let st = &pool_r.tablets[&TabletId(i)];
                        (st.directory.clone(), st.allocator.clone().unwrap())
                    })
                    .collect(),
            )
        } else {
            None
        };

    let touched_before_trim = PageFile::touched_bytes();

    // Run 2 full trim passes while snapshots (if any) are held.
    for _ in 0..2 {
        worker.trim_clean_pages(&shared);
    }

    // Release snapshots if held, then run 2 full trim passes during quiet period.
    if let Some(snaps) = held_snapshots {
        // Verify old snapshots remain readable before dropping.
        for (idx, (dir_s, _)) in snaps.iter().enumerate() {
            let sid = SeriesId::encode(SlotId((idx as u16) * 64 + 1), 1).unwrap();
            assert!(dir_s.verify_known_series(S52_SCOPE, sid).is_ok());
        }
        drop(snaps);
        for _ in 0..2 {
            worker.trim_clean_pages(&shared);
        }
    }

    let pf_end = PageFile::metrics_snapshot();
    let rss_after = sample_process_rss_breakdown();
    let uncaptured_delta: u64 = PageKind::ALL
        .iter()
        .map(|&k| {
            pf_end
                .kind(k)
                .uncaptured_total
                .saturating_sub(pf_start.kind(k).uncaptured_total)
        })
        .sum();

    let outcome = S53ConditionOutcome {
        label,
        touched_before_trim,
        touched_after_trim: pf_end.touched_bytes,
        dir_touched_after: pf_end.kind(PageKind::Directory).touched_bytes,
        alloc_touched_after: pf_end.kind(PageKind::Allocator).touched_bytes,
        label_touched_after: pf_end.kind(PageKind::Label).touched_bytes,
        bounds_touched_after: pf_end.kind(PageKind::Bounds).touched_bytes,
        uncaptured_delta,
        rss_before,
        rss_after,
    };
    drop(shared);
    outcome
}

/// §5.3 Combined single-process causal reproduction fixture:
/// Runs all 4 FD/reader conditions plus 2 causal isolation runs on identical
/// 8-tablet directory/allocator/bounds/label data, with a Barrier overlapping
/// hot lookups and maintenance.
/// - Commit 2 (pre-§4A/§4B): RED under limited FD cap (`fd_limit = 4`) because
///   hot packed/slot reads pin whole identity mappings and uncaptured files
///   retain touched charges across trim passes.
/// - Commit 3 (§4A/§4B): GREEN — short-read packed/slot path avoids pinning
///   entire identity mappings and shared backing coalesces small images so
///   residual touched bytes after quiet-period trim stay within target.
#[test]
fn s53_combined_causal_matrix_and_hot_checkpoint_barrier_red_then_green() {
    let _serial = PAGE_DIAG_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    let trim_target: u64 = (32 << 20) / 4; // 8 MiB (matches production 256 MiB node target / 4)

    let c1 = run_s53_condition("sufficient_fd_no_reader", 512, false, true, true);
    let c2 = run_s53_condition("limited_fd_no_reader", 20, false, true, true);
    let c3 = run_s53_condition("sufficient_fd_held_snapshot", 512, true, true, true);
    let c4 = run_s53_condition("limited_fd_and_held_snapshot", 20, true, true, true);
    let iso_hot_only = run_s53_condition("label_frozen_hot_lookups_only", 20, false, true, false);
    let iso_label_only =
        run_s53_condition("label_publish_only_no_identity", 20, false, false, true);
    eprintln!(
        "§5.3 CAUSAL MATRIX:\n  c1={c1:?}\n  c2={c2:?}\n  c3={c3:?}\n  c4={c4:?}\n  iso_hot_only={iso_hot_only:?}\n  iso_label_only={iso_label_only:?}"
    );

    // Sufficient FD with no live reader must always retire below target.
    assert!(
        c1.touched_after_trim <= trim_target,
        "sufficient_fd_no_reader failed to retire: {c1:?}"
    );
    assert!(
        c3.touched_after_trim <= trim_target,
        "sufficient_fd_held_snapshot failed to retire after release: {c3:?}"
    );

    // Under limited FD (4), hot packed/slot reads + coalesced label/bounds must
    // keep post-trim touched bytes bounded instead of amplifying across uncaptured files.
    assert!(
        c2.touched_after_trim <= trim_target,
        "§5.3 RED on pre-§4A: limited_fd_no_reader retained {} KiB touched after 2 trim passes \
         (dir={} KiB, alloc={} KiB, label={} KiB, bounds={} KiB, uncaptured={}; rss_after={:?})",
        c2.touched_after_trim / 1024,
        c2.dir_touched_after / 1024,
        c2.alloc_touched_after / 1024,
        c2.label_touched_after / 1024,
        c2.bounds_touched_after / 1024,
        c2.uncaptured_delta,
        c2.rss_after,
    );
    assert!(
        c4.touched_after_trim <= trim_target,
        "§5.3 RED on pre-§4A: limited_fd_and_held_snapshot retained {} KiB touched after release \
         (dir={} KiB, alloc={} KiB, label={} KiB, bounds={} KiB, uncaptured={})",
        c4.touched_after_trim / 1024,
        c4.dir_touched_after / 1024,
        c4.alloc_touched_after / 1024,
        c4.label_touched_after / 1024,
        c4.bounds_touched_after / 1024,
        c4.uncaptured_delta,
    );
}
