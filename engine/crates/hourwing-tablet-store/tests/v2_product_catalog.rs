// SPDX-License-Identifier: Apache-2.0

use hourwing_faultfs::RealFs;
use hourwing_tablet_contract::{
    CanonicalLabel, CommittedReadView, CoverageManifest, Epoch, NodeReplicateBatch, OriginSeq,
    ReadWatermark, SampleValue, ScopeGroupId, ScopeId, SeriesDef, SeriesId, SimClock, SlotId,
    SlotRange, SubBatchId, TabletId, TabletRegistration, TabletReplicateFrame, TabletRole,
    TabletSeq, TabletStorageEngine, TimeRange, TimedSample,
};
use hourwing_tablet_store::{
    wal_segment_filename, OnlineMaintenance, PersistentTabletPool, TabletPoolConfig,
    MANIFEST_FILENAME,
};
use parking_lot::Mutex;
use std::{collections::BTreeSet, fs, path::Path, sync::Arc};

const TABLET: TabletId = TabletId(1);
const EPOCH: Epoch = Epoch(1);
const SCOPE: ScopeId = ScopeId(2);
const BACKGROUND: u64 = 564;
const LABEL_BYTES: usize = 15_000;
const LABEL_COUNT: usize = 8;

fn value(series: u64, seq: TabletSeq) -> TimedSample {
    TimedSample {
        series_id: SeriesId::encode(SlotId(0), series).unwrap(),
        timestamp_ms: seq.0 as i64,
        start_timestamp_ms: 0,
        value: SampleValue::Float(series as f64),
        origin: OriginSeq::new(EPOCH, seq, 0),
    }
}

fn frame(
    seq: TabletSeq,
    definitions: Vec<SeriesDef>,
    samples: Vec<TimedSample>,
) -> TabletReplicateFrame {
    TabletReplicateFrame {
        tablet_id: TABLET,
        epoch: EPOCH,
        tablet_seq: seq,
        scope_id: SCOPE,
        sub_batch_id: SubBatchId(u128::from(seq.0)),
        payload_sha256: [seq.0 as u8; 32],
        piggybacked_committed_seq: seq,
        inline_series_defs: definitions,
        samples,
        exemplars: Vec::new(),
    }
}

fn packs(dir: &Path) -> BTreeSet<String> {
    fs::read_dir(dir)
        .unwrap()
        .map(|entry| entry.unwrap().file_name().into_string().unwrap())
        .filter(|name| name.starts_with("catalog-") && name.ends_with(".hwc"))
        .collect()
}

fn assert_point(pool: &PersistentTabletPool<RealFs, SimClock>, series: u64, seq: TabletSeq) {
    let expected = value(series, seq);
    let view = pool
        .open_read_view(TABLET, SCOPE, ReadWatermark::new(EPOCH, seq))
        .unwrap();
    let time = TimeRange::inclusive(expected.timestamp_ms, expected.timestamp_ms).unwrap();
    assert_eq!(
        view.query_series_samples(expected.series_id, time).unwrap(),
        vec![expected]
    );
}

#[test]
fn converts_a_v1_wal_catalog_over_64_mib_and_reclaims_old_packs_and_wal() {
    assert!((BACKGROUND as usize) * LABEL_COUNT * LABEL_BYTES > 64 << 20);
    let temp = tempfile::tempdir().unwrap();
    let dir = temp.path();
    let clock = Arc::new(SimClock::new(1_000_000));
    let config = TabletPoolConfig {
        max_wal_segment_bytes: 4 << 20,
        ..TabletPoolConfig::default()
    };
    let open =
        || PersistentTabletPool::open(RealFs::default(), dir, clock.clone(), config).unwrap();
    let mut pool = open();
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
    let original_wal = dir.join(wal_segment_filename(pool.active_wal_segment_seq()));
    assert_eq!(
        &fs::read(dir.join(MANIFEST_FILENAME)).unwrap()[..8],
        b"HWTBMAN1"
    );

    let mut seq = TabletSeq::ZERO;
    for start in (1..=BACKGROUND).step_by(64) {
        seq = seq.checked_next().unwrap();
        let mut definitions = Vec::new();
        let mut samples = Vec::new();
        for id in start..=(start + 63).min(BACKGROUND) {
            let sample = value(id, seq);
            let mut labels = vec![CanonicalLabel::new("__name__", format!("v2_{id}")).unwrap()];
            labels.extend((0..LABEL_COUNT).map(|i| {
                CanonicalLabel::new(format!("pad_{i}"), "a".repeat(LABEL_BYTES)).unwrap()
            }));
            definitions
                .push(SeriesDef::new(SCOPE, sample.series_id, labels, sample.origin).unwrap());
            samples.push(sample);
        }
        let ack = pool.apply_node_replicate_batch(NodeReplicateBatch {
            frames: vec![frame(seq, definitions, samples)],
        });
        assert!(ack.results[0].is_ok(), "{:?}", ack.results[0]);
    }
    assert!(original_wal.is_file());
    drop(pool);

    let mut pool = open();
    let fence = pool.tablet_fence_state(TABLET).unwrap();
    assert_eq!(fence.committed_seq, seq);
    assert_eq!(fence.checkpoint_cut_seq, TabletSeq::ZERO);
    pool.enable_catalog_v2();
    let pool = Mutex::new(pool);
    let mut worker = OnlineMaintenance::default();
    let first = worker.step(&pool).unwrap();
    assert_eq!(first.checkpoint_rows, BACKGROUND as usize);
    assert!(first.wal_segments_unlinked > 0);
    assert!(!original_wal.try_exists().unwrap());
    assert_eq!(
        &fs::read(dir.join(MANIFEST_FILENAME)).unwrap()[..8],
        b"HWTBMAN2"
    );
    let original_packs = packs(dir);
    assert!(original_packs.len() >= 2);
    drop(pool);

    let mut pool = open();
    assert_point(&pool, BACKGROUND, seq);
    let next = seq.checked_next().unwrap();
    let ack = pool.apply_node_replicate_batch(NodeReplicateBatch {
        frames: vec![frame(next, Vec::new(), vec![value(BACKGROUND, next)])],
    });
    assert!(ack.results[0].is_ok(), "{:?}", ack.results[0]);
    let pool = Mutex::new(pool);
    let second = worker.step(&pool).unwrap();
    assert!(second.manifest_published);
    assert_eq!(second.checkpoint_rows, 1);
    // The two small checkpoints may batch while new rows are arriving.
    // Verify pack reuse at this cut and force the split on the idle turn.
    assert_eq!(second.l0_splits, 0);
    assert_eq!(pool.lock().l0_parts(TABLET).unwrap().len(), 2);
    let updated_packs = packs(dir);
    assert!(
        original_packs.intersection(&updated_packs).next().is_some(),
        "sample-only maintenance must reuse its definition packs"
    );
    assert_eq!(
        original_packs.difference(&updated_packs).count(),
        1,
        "sample-only maintenance must reclaim the previous metadata pack"
    );
    assert_eq!(updated_packs.difference(&original_packs).count(), 1);
    let idle = worker.step(&pool).unwrap();
    assert_eq!(idle.l0_splits, 1);
    assert!(idle.manifest_published);
    assert!(pool.lock().l0_parts(TABLET).unwrap().is_empty());
    assert!(!pool.lock().l1_parts(TABLET).unwrap().is_empty());
    assert_eq!(updated_packs.difference(&packs(dir)).count(), 1);
    drop(pool);
    let reopened = open();
    assert_point(&reopened, BACKGROUND, next);
}
