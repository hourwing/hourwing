// SPDX-License-Identifier: Apache-2.0

use hourwing_faultfs::{DirEntry, Fs, Metadata, Open, RealFs};
use hourwing_tablet_contract::{
    CanonicalLabel, CommittedReadView, CoverageManifest, Epoch, LabelTerm, NodeReplicateBatch,
    OriginSeq, ReadWatermark, SampleValue, ScopeGroupId, ScopeId, SeriesDef, SeriesId, SimClock,
    SlotId, SlotRange, SubBatchId, TabletId, TabletRegistration, TabletReplicateFrame, TabletRole,
    TabletSeq, TabletStorageEngine, TimeRange, TimedSample, ValueSelector,
};
use hourwing_tablet_store::{
    parse_retention_duration_ms, OnlineMaintenance, PersistentTabletPool, TabletPoolConfig,
};
use parking_lot::Mutex;
use std::{collections::BTreeSet, fs, path::Path, sync::Arc};

const TABLET: TabletId = TabletId(1);
const EPOCH: Epoch = Epoch(1);
const SCOPE: ScopeId = ScopeId(2);

fn sample_at(series: u64, seq: TabletSeq, ts_ms: i64, val: f64) -> TimedSample {
    TimedSample {
        series_id: SeriesId::encode(SlotId(0), series).unwrap(),
        timestamp_ms: ts_ms,
        start_timestamp_ms: 0,
        value: SampleValue::Float(val),
        origin: OriginSeq::new(EPOCH, seq, 0),
    }
}

fn def_for(series: u64, seq: TabletSeq) -> SeriesDef {
    let sid = SeriesId::encode(SlotId(0), series).unwrap();
    let labels = vec![
        CanonicalLabel::new("__name__", "retention_metric").unwrap(),
        CanonicalLabel::new("id", format!("s{series}")).unwrap(),
    ];
    SeriesDef::new(SCOPE, sid, labels, OriginSeq::new(EPOCH, seq, 0)).unwrap()
}

fn replicate_frame(
    seq: TabletSeq,
    committed: TabletSeq,
    defs: Vec<SeriesDef>,
    samples: Vec<TimedSample>,
) -> TabletReplicateFrame {
    TabletReplicateFrame {
        tablet_id: TABLET,
        epoch: EPOCH,
        tablet_seq: seq,
        scope_id: SCOPE,
        sub_batch_id: SubBatchId(u128::from(seq.0)),
        payload_sha256: [seq.0 as u8; 32],
        piggybacked_committed_seq: committed,
        inline_series_defs: defs,
        samples,
        exemplars: Vec::new(),
    }
}

fn part_files(dir: &Path, prefix: &str) -> BTreeSet<String> {
    fs::read_dir(dir)
        .unwrap()
        .map(|entry| entry.unwrap().file_name().into_string().unwrap())
        .filter(|name| name.starts_with(prefix) && name.ends_with(".part"))
        .collect()
}

fn query_all(
    pool: &PersistentTabletPool<RealFs, SimClock>,
    seq: TabletSeq,
    series: u64,
    lo: i64,
    hi: i64,
) -> Vec<TimedSample> {
    let sid = SeriesId::encode(SlotId(0), series).unwrap();
    let view = pool
        .open_read_view(TABLET, SCOPE, ReadWatermark::new(EPOCH, seq))
        .unwrap();
    view.query_series_samples(sid, TimeRange::inclusive(lo, hi).unwrap())
        .unwrap()
}

fn open_pool(dir: &Path, retention_ms: Option<u64>) -> PersistentTabletPool<RealFs, SimClock> {
    let clock = Arc::new(SimClock::new(1_000_000));
    let config = TabletPoolConfig {
        retention_period_ms: retention_ms,
        ..TabletPoolConfig::default()
    };
    PersistentTabletPool::open(RealFs::default(), dir, clock, config).unwrap()
}

#[test]
fn parses_valid_and_rejects_invalid_retention_durations() {
    assert_eq!(parse_retention_duration_ms("500ms").unwrap(), 500);
    assert_eq!(parse_retention_duration_ms("90s").unwrap(), 90_000);
    assert_eq!(parse_retention_duration_ms("15m").unwrap(), 900_000);
    assert_eq!(parse_retention_duration_ms("24h").unwrap(), 86_400_000);
    assert_eq!(parse_retention_duration_ms("30d").unwrap(), 30 * 86_400_000);
    assert_eq!(
        parse_retention_duration_ms(" 2w ").unwrap(),
        14 * 86_400_000
    );

    for bad in [
        "",
        "0s",
        "0d",
        "-5m",
        "10",
        "10x",
        "1.5h",
        "9999999999999999999d",
    ] {
        assert!(
            parse_retention_duration_ms(bad).is_err(),
            "expected '{bad}' to be rejected"
        );
    }

    let zero_cfg = TabletPoolConfig {
        retention_period_ms: Some(0),
        ..TabletPoolConfig::default()
    };
    assert!(zero_cfg.validate().is_err());
}

#[test]
fn expires_old_l1_parts_unlinks_files_persists_across_reopen_and_preserves_boundary_parts() {
    let temp = tempfile::tempdir().unwrap();
    let dir = temp.path();
    let retention_ms = 600_000u64; // 10m -> max_merged_part_span_ms = 2.5m (150_000ms)
    let mut pool = open_pool(dir, Some(retention_ms));
    let slots = SlotRange::new(0, 127).unwrap();
    pool.register_tablet(TabletRegistration::standard(
        ScopeGroupId::SHARED,
        TABLET,
        slots,
        EPOCH,
        TabletRole::Secondary,
        CoverageManifest::new_full(ScopeGroupId::SHARED, TABLET, slots, EPOCH),
    ))
    .unwrap();

    let base_ts: i64 = 1_700_000_000_000;
    // Batch 1 (old): [base_ts, base_ts + 10_000]
    let s1 = TabletSeq(1);
    let ack = pool.apply_node_replicate_batch(NodeReplicateBatch {
        frames: vec![replicate_frame(
            s1,
            s1,
            vec![def_for(1, s1)],
            vec![
                sample_at(1, s1, base_ts, 10.0),
                sample_at(1, s1, base_ts + 10_000, 11.0),
            ],
        )],
    });
    assert!(ack.results[0].is_ok());

    let shared = Mutex::new(pool);
    let mut worker = OnlineMaintenance::default();
    // Checkpoint Batch 1 -> L0, then split L0 -> L1 while still within retention window.
    let st1 = worker.step_at_wall_ms(&shared, base_ts + 60_000).unwrap();
    assert_eq!(st1.checkpoint_parts, 1);
    assert_eq!(st1.expired_l0_parts, 0);
    assert_eq!(st1.expired_l1_parts, 0);
    let st2 = worker.step_at_wall_ms(&shared, base_ts + 60_000).unwrap();
    assert_eq!(st2.l0_splits, 1);
    let old_l1_files = part_files(dir, "l1-");
    assert_eq!(old_l1_files.len(), 1);

    // Batch 2 (straddling future cutoff): [base_ts + 350_000, base_ts + 450_000]
    let s2 = TabletSeq(2);
    {
        let mut p = shared.lock();
        let ack = p.apply_node_replicate_batch(NodeReplicateBatch {
            frames: vec![replicate_frame(
                s2,
                s2,
                vec![],
                vec![
                    sample_at(1, s2, base_ts + 350_000, 20.0),
                    sample_at(1, s2, base_ts + 450_000, 21.0),
                ],
            )],
        });
        assert!(ack.results[0].is_ok());
    }
    worker.step_at_wall_ms(&shared, base_ts + 460_000).unwrap(); // checkpoint -> L0
    worker.step_at_wall_ms(&shared, base_ts + 460_000).unwrap(); // split -> L1

    // Batch 3 (fresh): [base_ts + 900_000, base_ts + 910_000]
    let s3 = TabletSeq(3);
    {
        let mut p = shared.lock();
        let ack = p.apply_node_replicate_batch(NodeReplicateBatch {
            frames: vec![replicate_frame(
                s3,
                s3,
                vec![],
                vec![
                    sample_at(1, s3, base_ts + 900_000, 30.0),
                    sample_at(1, s3, base_ts + 910_000, 31.0),
                ],
            )],
        });
        assert!(ack.results[0].is_ok());
    }
    // Before advancing wall clock past retention for Batch 1, run maintenance at base_ts + 500_000:
    // Because max_part_span_ms = retention / 4 = 150_000ms, Batch 1 / 2 / 3 MUST NOT coalesce into
    // a single multi-window L1 part!
    worker.step_at_wall_ms(&shared, base_ts + 500_000).unwrap();
    worker.step_at_wall_ms(&shared, base_ts + 500_000).unwrap();
    worker.step_at_wall_ms(&shared, base_ts + 500_000).unwrap();
    assert_eq!(
        query_all(&shared.lock(), s3, 1, base_ts, base_ts + 1_000_000).len(),
        6
    );
    assert_eq!(part_files(dir, "l1-").len(), 3);

    // Advance wall time to base_ts + 1_000_000 -> cutoff = base_ts + 400_000.
    // - Batch 1 max_ts = base_ts + 10_000 < cutoff -> MUST expire & unlink!
    // - Batch 2 [base_ts + 350_000, base_ts + 450_000] straddles cutoff -> MUST be preserved!
    // - Batch 3 [base_ts + 900_000, base_ts + 910_000] fresh -> MUST be preserved!
    let expire_step = worker
        .step_at_wall_ms(&shared, base_ts + 1_000_000)
        .unwrap();
    assert_eq!(expire_step.expired_l1_parts, 1);
    assert!(expire_step.manifest_published);

    let remaining_l1 = part_files(dir, "l1-");
    assert_eq!(remaining_l1.len(), 2);
    for old in &old_l1_files {
        assert!(
            !remaining_l1.contains(old),
            "expired L1 file {old} must be unlinked from disk"
        );
    }

    let got = query_all(&shared.lock(), s3, 1, base_ts, base_ts + 1_000_000);
    let ts_list: Vec<i64> = got.iter().map(|s| s.timestamp_ms).collect();
    assert_eq!(
        ts_list,
        vec![
            base_ts + 350_000,
            base_ts + 450_000,
            base_ts + 900_000,
            base_ts + 910_000,
        ]
    );

    // Reopen from disk and confirm expired part never resurrects.
    drop(shared);
    let reopened = open_pool(dir, Some(retention_ms));
    let got_after_reopen = query_all(&reopened, s3, 1, base_ts, base_ts + 1_000_000);
    let ts_after_reopen: Vec<i64> = got_after_reopen.iter().map(|s| s.timestamp_ms).collect();
    assert_eq!(ts_after_reopen, ts_list);
}

#[test]
fn expires_fully_committed_old_l0_parts_directly_without_splitting() {
    let temp = tempfile::tempdir().unwrap();
    let dir = temp.path();
    let retention_ms = 60_000u64;
    let mut pool = open_pool(dir, Some(retention_ms));
    let slots = SlotRange::new(0, 127).unwrap();
    pool.register_tablet(TabletRegistration::standard(
        ScopeGroupId::SHARED,
        TABLET,
        slots,
        EPOCH,
        TabletRole::Secondary,
        CoverageManifest::new_full(ScopeGroupId::SHARED, TABLET, slots, EPOCH),
    ))
    .unwrap();

    let base_ts: i64 = 1_700_000_000_000;
    let s1 = TabletSeq(1);
    let ack = pool.apply_node_replicate_batch(NodeReplicateBatch {
        frames: vec![replicate_frame(
            s1,
            s1,
            vec![def_for(1, s1)],
            vec![sample_at(1, s1, base_ts, 42.0)],
        )],
    });
    assert!(ack.results[0].is_ok());

    let shared = Mutex::new(pool);
    let mut worker = OnlineMaintenance::default();
    // Step 1: checkpoint into L0 while still inside retention window.
    let st1 = worker.step_at_wall_ms(&shared, base_ts + 10_000).unwrap();
    assert_eq!(st1.checkpoint_parts, 1);
    assert_eq!(part_files(dir, "l0-").len(), 1);

    // Step 2: wall time jumps far past retention -> L0 part expires directly without creating L1.
    let st2 = worker.step_at_wall_ms(&shared, base_ts + 200_000).unwrap();
    assert_eq!(st2.expired_l0_parts, 1);
    assert_eq!(st2.l0_splits, 0);
    assert!(part_files(dir, "l0-").is_empty());
    assert!(part_files(dir, "l1-").is_empty());
    assert!(query_all(&shared.lock(), s1, 1, base_ts, base_ts + 200_000).is_empty());
}

#[test]
fn repeated_expiry_pages_unique_ids_and_reuses_old_labels_after_restart() {
    const ROWS: u64 = 2048;
    const ROUNDS: u64 = 24;
    const LABEL_BYTES: usize = 512 << 10;
    let root = tempfile::tempdir().unwrap();
    let open = |label_bytes| {
        let mut pool = PersistentTabletPool::open(
            RealFs::default(),
            root.path(),
            Arc::new(SimClock::default()),
            TabletPoolConfig {
                label_cache_bytes: Some(label_bytes),
                retention_period_ms: Some(60_000),
                ..TabletPoolConfig::default()
            },
        )
        .unwrap();
        pool.enable_catalog_v2();
        pool
    };
    let mut pool = open(LABEL_BYTES);
    let slots = SlotRange::new(0, 127).unwrap();
    pool.register_tablet(TabletRegistration::standard(
        ScopeGroupId::SHARED,
        TABLET,
        slots,
        EPOCH,
        TabletRole::Secondary,
        CoverageManifest::new_full(ScopeGroupId::SHARED, TABLET, slots, EPOCH),
    ))
    .unwrap();
    let shared = Mutex::new(pool);
    let mut worker = OnlineMaintenance::default();
    let base = 1_700_000_000_000i64;
    for round in 1..=ROUNDS {
        let now = base + round as i64 * 120_000;
        let seq = TabletSeq(round);
        let ids = ((round - 1) * ROWS + 1)..=round * ROWS;
        let definitions = ids.clone().map(|id| def_for(id, seq)).collect();
        let samples = ids.map(|id| sample_at(id, seq, now, id as f64)).collect();
        let ack = shared
            .lock()
            .apply_node_replicate_batch(NodeReplicateBatch {
                frames: vec![replicate_frame(seq, seq, definitions, samples)],
            });
        assert!(ack.results[0].is_ok(), "{ack:?}");
        worker.step_at_wall_ms(&shared, now).unwrap();
        worker.step_at_wall_ms(&shared, now + 60_001).unwrap();
        let pool = shared.lock();
        assert!(pool.l0_parts(TABLET).unwrap().is_empty());
        assert!(pool.l1_parts(TABLET).unwrap().is_empty());
        // Retention releases samples. A late write must still resolve the
        // original ID. Its labels need no per-ID entry in the heap tail.
        assert_eq!(pool.identity_page_stats(), (round * ROWS, 0, 0));
        let (bytes, overlay, dirty) = pool.identity_buffer_stats();
        assert!(bytes <= LABEL_BYTES as u64, "round {round}: {bytes}");
        assert_eq!((overlay, dirty), (0, 0));
        assert_eq!(pool.identity_mutation_bytes(), (0, 0), "round {round}");
        let cache = pool.label_cache_stats().unwrap();
        assert!(
            cache.eager_bytes
                + cache.hot_bytes
                + cache.metric_filter_bytes
                + cache.label_filter_bytes
                <= LABEL_BYTES
        );
    }
    drop(shared);
    let mut pool = open(1 << 20);
    assert_eq!(pool.identity_page_stats(), (ROUNDS * ROWS, 0, 0));
    assert_eq!(pool.identity_mutation_bytes(), (0, 0));
    let now = base + (ROUNDS + 1) as i64 * 120_000;
    assert!(query_all(&pool, TabletSeq(ROUNDS), 1, base, now).is_empty());
    let seq = TabletSeq(ROUNDS + 1);
    let row = sample_at(1, seq, now, 42.0);
    let ack = pool.apply_node_replicate_batch(NodeReplicateBatch {
        frames: vec![replicate_frame(seq, seq, vec![], vec![row.clone()])],
    });
    assert!(ack.results[0].is_ok(), "{ack:?}");
    drop(pool);
    let reopened = open(1 << 20);
    let original_id = row.series_id;
    assert_eq!(query_all(&reopened, seq, 1, base, now), [row.clone()]);
    let window = TimeRange::inclusive(base, now).unwrap();
    let view = reopened
        .open_selected_read_view(TABLET, SCOPE, ReadWatermark::new(EPOCH, seq), &[window])
        .unwrap();
    let stats = reopened.label_cache_stats().unwrap();
    assert_eq!(stats.label_filter_bytes, 1 << 15);
    assert_eq!(stats.demotions, 0, "{stats:?}");
    let filter = [vec![LabelTerm::Require {
        name: b"id",
        values: ValueSelector::Exact(b"s1"),
    }]];
    assert_eq!(view.label_candidates(&filter), Some(vec![original_id]));
    assert_eq!(
        reopened.label_cache_stats().unwrap().label_rejects,
        stats.label_rejects
    );
    drop(view);
    drop(reopened);

    // Also verify the demoted Bloom-filter fallback when scratch paging is unavailable.
    #[derive(Clone, Default)]
    struct NoPageWriterFs(RealFs);
    impl Fs for NoPageWriterFs {
        type File = <RealFs as Fs>::File;
        fn open(&self, p: &std::path::Path, flags: Open) -> std::io::Result<Self::File> {
            self.0.open(p, flags)
        }
        fn rename(&self, from: &std::path::Path, to: &std::path::Path) -> std::io::Result<()> {
            self.0.rename(from, to)
        }
        fn unlink(&self, p: &std::path::Path) -> std::io::Result<()> {
            self.0.unlink(p)
        }
        fn mkdir(&self, p: &std::path::Path) -> std::io::Result<()> {
            self.0.mkdir(p)
        }
        fn read_dir(&self, p: &std::path::Path) -> std::io::Result<Vec<DirEntry>> {
            self.0.read_dir(p)
        }
        fn sync_dir(&self, p: &std::path::Path) -> std::io::Result<()> {
            self.0.sync_dir(p)
        }
        fn metadata(&self, p: &std::path::Path) -> std::io::Result<Metadata> {
            self.0.metadata(p)
        }
    }
    let reopened_demoted = PersistentTabletPool::open(
        NoPageWriterFs::default(),
        root.path(),
        Arc::new(SimClock::default()),
        TabletPoolConfig {
            label_cache_bytes: Some(1 << 20),
            retention_period_ms: Some(60_000),
            ..TabletPoolConfig::default()
        },
    )
    .unwrap();
    let demoted_view = reopened_demoted
        .open_selected_read_view(TABLET, SCOPE, ReadWatermark::new(EPOCH, seq), &[window])
        .unwrap();
    let demoted_stats = reopened_demoted.label_cache_stats().unwrap();
    assert_eq!(demoted_stats.label_filter_bytes, 1 << 15);
    assert!(demoted_stats.demotions > 0, "{demoted_stats:?}");
    assert_eq!(
        demoted_view.label_candidates(&filter),
        Some(vec![original_id])
    );
    assert_eq!(
        reopened_demoted.label_cache_stats().unwrap().label_rejects,
        demoted_stats.label_rejects
    );
}

#[test]
fn disabled_retention_never_expires_historical_data() {
    let temp = tempfile::tempdir().unwrap();
    let dir = temp.path();
    let mut pool = open_pool(dir, None);
    let slots = SlotRange::new(0, 127).unwrap();
    pool.register_tablet(TabletRegistration::standard(
        ScopeGroupId::SHARED,
        TABLET,
        slots,
        EPOCH,
        TabletRole::Secondary,
        CoverageManifest::new_full(ScopeGroupId::SHARED, TABLET, slots, EPOCH),
    ))
    .unwrap();

    let s1 = TabletSeq(1);
    let ack = pool.apply_node_replicate_batch(NodeReplicateBatch {
        frames: vec![replicate_frame(
            s1,
            s1,
            vec![def_for(1, s1)],
            vec![sample_at(1, s1, 1_000, 7.0)],
        )],
    });
    assert!(ack.results[0].is_ok());

    let shared = Mutex::new(pool);
    let mut worker = OnlineMaintenance::default();
    worker.step_at_wall_ms(&shared, 1_900_000_000_000).unwrap();
    let st2 = worker.step_at_wall_ms(&shared, 1_900_000_000_000).unwrap();
    assert_eq!(st2.expired_l0_parts, 0);
    assert_eq!(st2.expired_l1_parts, 0);
    assert_eq!(part_files(dir, "l1-").len(), 1);
    assert_eq!(query_all(&shared.lock(), s1, 1, 0, 10_000).len(), 1);
}
