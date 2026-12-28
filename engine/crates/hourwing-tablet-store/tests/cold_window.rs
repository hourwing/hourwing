// SPDX-License-Identifier: Apache-2.0

#[path = "cold_window/no_admit.rs"]
mod no_admit;

use hourwing_faultfs::{Fs, Open, RealFs};
use hourwing_tablet_contract::{
    CanonicalLabel, ContractError, Epoch, OriginSeq, ReadWatermark, SampleValue, ScopeId, SeriesId,
    SingleScopePartMeta, SlotId, TabletId, TabletSeq, TimeRange, TimedExemplar, TimedSample,
};
use hourwing_tablet_store::{
    dedup_samples_lww,
    l1_part::{
        cold::{ArchivedPart, ColdTier, DirectoryObjects, PartObjects},
        tiered_read::{L1Window, L1WindowReader, WindowLimits},
    },
    l1_part_filename, write_l1_part_file_with_exemplars, L1PartBuildParams, L1PartReader,
    WindowQueryError,
};
use parking_lot::Mutex;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;
use std::{fs, io};
use tempfile::{tempdir, TempDir};

const TABLET: TabletId = TabletId(1);
const SCOPE: ScopeId = ScopeId(2);
const LIMITS: WindowLimits = WindowLimits {
    max_parts: 16,
    max_part_bytes: 1 << 20,
    max_backfill_bytes: 1 << 20,
    max_selected_rows: 1 << 16,
    max_payload_bytes: 1 << 20,
    max_series_quota: 2,
};

fn window(lo: i64, hi: i64, epoch: u64, seq: u64) -> L1Window {
    L1Window {
        tablet_id: TABLET,
        scope_id: SCOPE,
        range: TimeRange::inclusive(lo, hi).unwrap(),
        watermark: ReadWatermark::new(Epoch(epoch), TabletSeq(seq)),
    }
}

fn sid(id: u64) -> SeriesId {
    SeriesId::encode(SlotId(1), id).unwrap()
}

fn sample(id: u64, ts: i64, epoch: u64, seq: u64, value: f64) -> TimedSample {
    TimedSample {
        series_id: sid(id),
        timestamp_ms: ts,
        start_timestamp_ms: 0,
        value: SampleValue::Float(value),
        origin: OriginSeq::new(Epoch(epoch), TabletSeq(seq), 0),
    }
}

fn exemplar(id: u64, ts: i64, epoch: u64, seq: u64, trace: &str) -> TimedExemplar {
    TimedExemplar {
        series_id: sid(id),
        timestamp_ms: ts,
        origin: OriginSeq::new(Epoch(epoch), TabletSeq(seq), 0),
        value: 1.0,
        labels: vec![CanonicalLabel::new("trace_id", trace).unwrap()],
    }
}

fn seal(
    root: &Path,
    id: u64,
    rows: Vec<TimedSample>,
    exemplars: Vec<TimedExemplar>,
) -> SingleScopePartMeta {
    write_l1_part_file_with_exemplars(
        &RealFs::default(),
        &root.join(l1_part_filename(id)),
        L1PartBuildParams {
            part_id: id,
            tablet_id: TABLET,
            scope_id: SCOPE,
            level: 1,
            hash_shard: (0, 0),
            zstd_level: 1,
        },
        rows,
        exemplars,
    )
    .unwrap()
}

type GetLog = Arc<Mutex<Vec<(String, usize)>>>;

struct ReadOnly {
    dir: DirectoryObjects,
    gets: GetLog,
}

impl PartObjects for ReadOnly {
    fn put_if_absent(&self, _: &ArchivedPart, _: &[u8]) -> io::Result<()> {
        panic!("a window read attempted to publish an object")
    }

    fn get(&self, part: &ArchivedPart, dst: &mut [u8]) -> io::Result<()> {
        self.gets.lock().push((part.object_name(), dst.len()));
        self.dir.get(part, dst)
    }
}

// Keep the entire source store intact. The read root models a separate
// projection with only selected local files. No source unlink is needed.
struct Store {
    source: TempDir,
    local: TempDir,
    objects: TempDir,
    publisher: ColdTier<DirectoryObjects>,
    cold: ColdTier<ReadOnly>,
    gets: GetLog,
}

impl Store {
    fn new() -> Self {
        let objects = tempdir().unwrap();
        let dir = DirectoryObjects::open(objects.path()).unwrap();
        let gets = GetLog::default();
        let backend = ReadOnly {
            dir: dir.clone(),
            gets: gets.clone(),
        };
        Self {
            source: tempdir().unwrap(),
            local: tempdir().unwrap(),
            objects,
            publisher: ColdTier::start(dir, LIMITS.max_part_bytes, 0).unwrap(),
            cold: ColdTier::start(backend, LIMITS.max_part_bytes, 0).unwrap(),
            gets,
        }
    }

    fn publish(&self, root: &Path, meta: &SingleScopePartMeta) -> ArchivedPart {
        self.publisher
            .try_archive(root, meta.clone())
            .unwrap()
            .recv_timeout(Duration::from_secs(10))
            .unwrap()
            .unwrap()
    }

    fn reads(&self) -> usize {
        self.gets.lock().len()
    }

    fn reader<'a>(
        &'a self,
        catalog: &'a [SingleScopePartMeta],
        grant: L1Window,
        limits: WindowLimits,
    ) -> L1WindowReader<'a, ReadOnly> {
        L1WindowReader::new(self.local.path(), &self.cold, catalog, grant, limits).unwrap()
    }
}

#[test]
fn mixed_window_matches_local_l1_across_late_writes_epoch_cuts_and_exemplars() {
    let store = Store::new();
    let root = store.source.path();
    let first = seal(
        root,
        1,
        vec![
            sample(1, 10, 1, 1, 10.0),
            sample(1, 20, 1, 2, 20.0),
            sample(1, 40, 1, 2, 40.0),
            sample(2, 21, 1, 2, 21.0),
            sample(3, 29, 1, 8, 29.0),
        ],
        vec![exemplar(1, 20, 1, 2, "a"), exemplar(1, 28, 1, 8, "hidden")],
    );
    // The first origin (1, 9) is invisible at (2, 3), but the later epoch
    // contains a late row, an overwrite and a point on the upper boundary.
    let late = seal(
        root,
        2,
        vec![
            sample(1, 20, 1, 9, 90.0),
            sample(1, 20, 2, 2, 220.0),
            sample(1, 16, 2, 1, 216.0),
            sample(1, 30, 2, 3, 230.0),
            sample(2, 21, 2, 4, 221.0),
            sample(5, 24, 3, 1, 301.0),
        ],
        vec![exemplar(1, 20, 2, 2, "a"), exemplar(1, 20, 2, 3, "b")],
    );
    let traces = seal(
        root,
        3,
        vec![],
        vec![
            exemplar(9, 15, 1, 1, "lo"),
            exemplar(9, 30, 2, 3, "hi"),
            exemplar(9, 31, 2, 3, "outside"),
        ],
    );
    let local_name = l1_part_filename(first.part_id);
    fs::copy(root.join(&local_name), store.local.path().join(&local_name)).unwrap();
    let catalog = [traces, late, first];
    let grant = window(10, 40, 2, 5);
    let mut local = L1WindowReader::new(root, &store.cold, &catalog, grant, LIMITS).unwrap();
    let mut mixed = store.reader(&catalog, grant, LIMITS);
    let mut cold_bytes = 0;
    for meta in &catalog {
        let receipt = store.publish(root, meta);
        mixed.allow_archive(root, meta.part_id, &receipt).unwrap();
        if meta.part_id != 1 {
            cold_bytes += receipt.bytes();
        } else {
            // A local hit must not even consult the unavailable object.
            fs::rename(
                store.objects.path().join(receipt.object_name()),
                store.objects.path().join("offline"),
            )
            .unwrap();
        }
    }

    for (epoch, seq) in [(1, 2), (2, 1), (2, 3), (2, 5)] {
        let request = window(15, 30, epoch, seq);
        let before = store.reads();
        let all_local = local.query_window(request).unwrap();
        assert_eq!(store.reads(), before);
        let result = mixed.query_window(request).unwrap();
        assert_eq!(result.samples, all_local.samples);
        assert_eq!(result.exemplars, all_local.exemplars);
        assert_eq!(result.local_parts, 1);
        assert_eq!(result.archived_parts, if epoch == 1 { 1 } else { 2 });
        assert_eq!(store.reads() - before, result.archived_parts);

        // Independent comparison with the public single-part window reader.
        let mut rows = Vec::new();
        for meta in &catalog {
            let path = root.join(l1_part_filename(meta.part_id));
            let file = RealFs::default().open(&path, Open::READ).unwrap();
            let sub = L1PartReader::open(file)
                .unwrap()
                .query_window(request.watermark, request.range, LIMITS.max_series_quota)
                .unwrap();
            rows.extend(sub.series_samples.into_values().flatten());
        }
        assert_eq!(
            result
                .samples
                .series_samples
                .values()
                .flatten()
                .cloned()
                .collect::<Vec<_>>(),
            dedup_samples_lww(rows, None)
        );
        if (epoch, seq) == (2, 3) {
            assert_eq!(result.backfill_bytes, cold_bytes);
            assert_eq!(result.samples.active_series_in_window, 2);
            assert_eq!(
                result.samples.series_samples[&sid(1)],
                vec![
                    sample(1, 16, 2, 1, 216.0),
                    sample(1, 20, 2, 2, 220.0),
                    sample(1, 30, 2, 3, 230.0),
                ]
            );
            assert_eq!(
                result.samples.series_samples[&sid(2)],
                vec![sample(2, 21, 1, 2, 21.0)]
            );
            assert_eq!(
                result.exemplars[&sid(1)],
                vec![exemplar(1, 20, 1, 2, "a"), exemplar(1, 20, 2, 3, "b")]
            );
            assert_eq!(
                result.exemplars[&sid(9)],
                vec![exemplar(9, 15, 1, 1, "lo"), exemplar(9, 30, 2, 3, "hi")]
            );
        }
    }
    assert_eq!(fs::read_dir(store.local.path()).unwrap().count(), 1);
    assert_eq!(
        fs::read(root.join(&local_name)).unwrap(),
        fs::read(store.local.path().join(&local_name)).unwrap()
    );
}

#[test]
fn grant_and_window_pruning_precede_storage_and_budget_charges() {
    let store = Store::new();
    let root = store.source.path();
    let early = seal(root, 1, vec![sample(1, 10, 1, 1, 1.0)], vec![]);
    let pending = seal(root, 2, vec![sample(1, 20, 1, 8, 2.0)], vec![]);
    let future = seal(root, 3, vec![sample(1, 20, 3, 1, 3.0)], vec![]);
    let mut other_tablet = early.clone();
    other_tablet.tablet_id = TabletId(2);
    let mut other_scope = pending.clone();
    other_scope.scope_id = ScopeId(3);
    let grant = window(10, 30, 3, 8);
    let catalog = [early, pending, future, other_tablet, other_scope];
    let limits = WindowLimits {
        max_parts: 3,
        max_selected_rows: 0,
        max_backfill_bytes: 0,
        ..LIMITS
    };
    let mut reader = store.reader(&catalog, grant, limits);
    for meta in &catalog[..3] {
        let key = store.publish(root, meta);
        reader.allow_archive(root, meta.part_id, &key).unwrap();
    }
    let query = window(20, 20, 2, 3);
    let empty = reader.query_window(query).unwrap();
    assert_eq!(empty.samples.touched_parts, 0);
    assert!(empty.exemplars.is_empty());
    for denied in [
        L1Window {
            tablet_id: TabletId(2),
            ..query
        },
        L1Window {
            scope_id: ScopeId(3),
            ..query
        },
        window(9, 20, 2, 3),
        window(20, 31, 2, 3),
        window(20, 20, 4, 1),
        window(20, 20, 1, 9),
        L1Window {
            range: TimeRange {
                min_ts: 21,
                max_ts: 20,
            },
            ..query
        },
    ] {
        assert!(matches!(
            reader.query_window(denied),
            Err(WindowQueryError::Contract(
                ContractError::InvalidArgument(_) | ContractError::CrossScopePartViolation(_)
            ))
        ));
    }
    assert_eq!(store.reads(), 0);
}

#[test]
fn narrow_archived_window_decodes_only_the_intersecting_page() {
    let store = Store::new();
    let root = store.source.path();
    let end = hourwing_tablet_store::MAX_SAMPLES_PER_PAGE as i64;
    let rows = (0..=end).map(|ts| sample(1, ts, 1, 1, ts as f64)).collect();
    let catalog = [seal(root, 1, rows, vec![])];
    let key = store.publish(root, &catalog[0]);
    let limits = WindowLimits {
        max_payload_bytes: std::mem::size_of::<TimedSample>(),
        ..LIMITS
    };
    let mut reader = store.reader(&catalog, window(0, end, 1, 1), limits);
    reader.allow_archive(root, 1, &key).unwrap();
    let result = reader.query_window(window(end, end, 1, 1)).unwrap();
    assert_eq!(result.samples.decoded_pages, 1);
    assert_eq!(
        result.samples.series_samples[&sid(1)],
        vec![sample(1, end, 1, 1, end as f64)]
    );
    assert_eq!(store.reads(), 1);
}

#[test]
fn receipts_require_a_catalog_entry_and_matching_retained_bytes() {
    let store = Store::new();
    let source = store.source.path();
    let local = store.local.path();
    let meta = seal(source, 1, vec![sample(1, 10, 1, 1, 1.0)], vec![]);
    let different = seal(local, 1, vec![sample(1, 10, 1, 1, 2.0)], vec![]);
    assert_eq!(different, meta);
    let wrong = store.publish(local, &different);
    let right = store.publish(source, &meta);
    let query = window(10, 10, 1, 1);
    let catalog = [meta];
    let mut reader = store.reader(&catalog, query, LIMITS);
    assert!(reader.allow_archive(source, 99, &right).is_err());
    assert!(matches!(
        reader.allow_archive(source, 1, &wrong),
        Err(ContractError::CorruptFormat(_))
    ));
    reader.allow_archive(source, 1, &right).unwrap();
    assert!(reader.allow_archive(source, 1, &right).is_err());
    // Even a checksum-valid local replacement with the same index must fail.
    assert!(matches!(
        reader.query_window(query),
        Err(WindowQueryError::Contract(ContractError::CorruptFormat(_)))
    ));

    let mut stale = catalog.clone();
    stale[0].level += 1;
    let mut stale_reader = store.reader(&stale, query, LIMITS);
    assert!(matches!(
        stale_reader.allow_archive(source, 1, &right),
        Err(ContractError::CorruptFormat(_))
    ));
    assert!(matches!(
        stale_reader.query_window(query),
        Err(WindowQueryError::Contract(ContractError::CorruptFormat(_)))
    ));
    let duplicate = [catalog[0].clone(), catalog[0].clone()];
    assert!(L1WindowReader::new(local, &store.cold, &duplicate, query, LIMITS).is_err());
    assert_eq!(store.reads(), 0);
}

#[test]
fn only_an_authorized_missing_file_allows_backfill() {
    let store = Store::new();
    let root = store.source.path();
    let catalog = [seal(root, 1, vec![sample(1, 10, 1, 1, 1.0)], vec![])];
    let key = store.publish(root, &catalog[0]);
    let query = window(10, 10, 1, 1);
    let mut reader = store.reader(&catalog, query, LIMITS);
    assert!(matches!(
        reader.allow_archive(store.local.path(), 1, &key),
        Err(ContractError::StorageIo(_))
    ));
    assert!(matches!(
        reader.query_window(query),
        Err(WindowQueryError::Contract(ContractError::StorageIo(_)))
    ));
    let missing_root = store.local.path().join("gone");
    let mut unmounted =
        L1WindowReader::new(&missing_root, &store.cold, &catalog, query, LIMITS).unwrap();
    unmounted.allow_archive(root, 1, &key).unwrap();
    assert!(matches!(
        unmounted.query_window(query),
        Err(WindowQueryError::Contract(ContractError::StorageIo(_)))
    ));

    reader.allow_archive(root, 1, &key).unwrap();
    let path = store.local.path().join(l1_part_filename(1));
    let original = fs::read(root.join(l1_part_filename(1))).unwrap();
    let mut damaged = original.clone();
    damaged[0] ^= 1;
    fs::write(&path, &damaged).unwrap();
    assert!(matches!(
        reader.query_window(query),
        Err(WindowQueryError::Contract(ContractError::CorruptFormat(_)))
    ));
    // The local-only route must also propagate the ordinary page checksum failure.
    let mut local_only = store.reader(&catalog, query, LIMITS);
    assert!(matches!(
        local_only.query_window(query),
        Err(WindowQueryError::Contract(ContractError::CorruptFormat(_)))
    ));
    assert_eq!(fs::read(&path).unwrap(), damaged);
    assert_eq!(fs::read(root.join(l1_part_filename(1))).unwrap(), original);
    assert_eq!(store.reads(), 0);

    let links = tempdir().unwrap();
    std::os::unix::fs::symlink(&missing_root, links.path().join(l1_part_filename(1))).unwrap();
    let mut linked =
        L1WindowReader::new(links.path(), &store.cold, &catalog, query, LIMITS).unwrap();
    linked.allow_archive(root, 1, &key).unwrap();
    assert!(linked.query_window(query).is_err());
    assert_eq!(store.reads(), 0);
}

#[test]
fn unavailable_or_invalid_later_object_never_returns_partial_rows_or_repairs_files() {
    let store = Store::new();
    let root = store.source.path();
    let catalog = [
        seal(root, 1, vec![sample(1, 10, 1, 1, 1.0)], vec![]),
        seal(root, 2, vec![], vec![exemplar(9, 11, 1, 2, "trace")]),
    ];
    let query = window(10, 11, 1, 2);
    let first = store.publish(root, &catalog[0]);
    let last = store.publish(root, &catalog[1]);
    let mut reader = store.reader(&catalog, query, LIMITS);
    reader.allow_archive(root, 1, &first).unwrap();
    reader.allow_archive(root, 2, &last).unwrap();
    let path = store.objects.path().join(last.object_name());
    let offline = store.objects.path().join("offline");
    fs::rename(&path, &offline).unwrap();
    assert!(matches!(
        reader.query_window(query),
        Err(WindowQueryError::Contract(ContractError::StorageIo(_)))
    ));
    assert_eq!(store.reads(), 2);

    let original = fs::read(&offline).unwrap();
    let mut flipped = original.clone();
    flipped[0] ^= 1;
    for damaged in [
        flipped,
        original[1..].to_vec(),
        [original.as_slice(), &[0]].concat(),
    ] {
        fs::write(&path, &damaged).unwrap();
        assert!(matches!(
            reader.query_window(query),
            Err(WindowQueryError::Contract(ContractError::CorruptFormat(_)))
        ));
        assert_eq!(fs::read(&path).unwrap(), damaged);
        assert_eq!(store.cold.cached_bytes(), 0);
    }
    fs::write(&path, &original).unwrap();
    let recovered = reader.query_window(query).unwrap();
    assert_eq!(recovered.samples.active_series_in_window, 1);
    assert_eq!(
        recovered.exemplars[&sid(9)],
        vec![exemplar(9, 11, 1, 2, "trace")]
    );
    assert_eq!(fs::read_dir(store.local.path()).unwrap().count(), 0);
    assert_eq!(fs::read(root.join(l1_part_filename(2))).unwrap(), original);
}

#[test]
fn aggregate_limits_and_cross_part_series_quota_fail_closed() {
    let store = Store::new();
    let root = store.source.path();
    let catalog = [
        seal(root, 1, vec![sample(1, 10, 1, 1, 1.0)], vec![]),
        seal(
            root,
            2,
            vec![sample(2, 20, 1, 2, 2.0)],
            vec![exemplar(9, 20, 1, 2, "trace")],
        ),
    ];
    let a = store.publish(root, &catalog[0]);
    let b = store.publish(root, &catalog[1]);
    let total = a.bytes() + b.bytes();
    let grant = window(10, 20, 1, 2);
    let limits = WindowLimits {
        max_parts: 1,
        ..LIMITS
    };
    assert!(L1WindowReader::new(root, &store.cold, &catalog, grant, limits).is_err());
    let limits = WindowLimits {
        max_part_bytes: a.bytes() - 1,
        ..LIMITS
    };
    let mut small = store.reader(&catalog, grant, limits);
    assert!(small.allow_archive(root, 1, &a).is_err());
    let mut small_local = L1WindowReader::new(root, &store.cold, &catalog, grant, limits).unwrap();
    assert!(small_local.query_window(grant).is_err());

    let read = |limits: WindowLimits, request: L1Window| {
        let mut reader = store.reader(&catalog, grant, limits);
        reader.allow_archive(root, 1, &a).unwrap();
        reader.allow_archive(root, 2, &b).unwrap();
        reader.query_window(request)
    };
    for limits in [
        WindowLimits {
            max_backfill_bytes: total - 1,
            ..LIMITS
        },
        WindowLimits {
            max_selected_rows: 2,
            ..LIMITS
        },
    ] {
        assert!(matches!(
            read(limits, grant),
            Err(WindowQueryError::Contract(ContractError::InvalidArgument(
                _
            )))
        ));
        assert_eq!(store.reads(), 0);
    }
    let single = read(
        WindowLimits {
            max_backfill_bytes: a.bytes(),
            max_selected_rows: 1,
            ..LIMITS
        },
        window(10, 10, 1, 1),
    )
    .unwrap();
    assert_eq!(single.archived_parts, 1);
    assert_eq!(store.reads(), 1);
    assert!(matches!(
        read(
            WindowLimits {
                max_series_quota: 1,
                ..LIMITS
            },
            grant
        ),
        Err(WindowQueryError::SeriesQuotaExceeded {
            active_series: 2,
            max_series_quota: 1,
            ..
        })
    ));
    let payload = 2 * std::mem::size_of::<TimedSample>() + std::mem::size_of::<TimedExemplar>();
    assert!(matches!(
        read(
            WindowLimits {
                max_payload_bytes: payload,
                ..LIMITS
            },
            grant
        ),
        Err(WindowQueryError::Contract(ContractError::InvalidArgument(
            "L1 window payload limit"
        )))
    ));
    let complete = read(
        WindowLimits {
            max_backfill_bytes: total,
            max_selected_rows: 3,
            ..LIMITS
        },
        grant,
    )
    .unwrap();
    assert_eq!(complete.backfill_bytes, total);
    assert_eq!(complete.samples.active_series_in_window, 2);
    assert_eq!(complete.exemplars.len(), 1);
}

#[test]
fn histogram_payload_and_start_time_are_preserved_and_budgeted() {
    use hourwing_tablet_contract::{Histogram, HistogramCounts, ResetHint};

    let store = Store::new();
    let root = store.source.path();
    let mut row = sample(1, 10, 1, 1, 0.0);
    row.start_timestamp_ms = 2;
    row.value = SampleValue::Histogram(Arc::new(Histogram {
        schema: -53,
        zero_threshold: 0.0,
        sum: 0.0,
        reset_hint: ResetHint::Unknown,
        positive_spans: vec![],
        negative_spans: vec![],
        custom_values: vec![1.0, 2.0],
        counts: HistogramCounts::Integer {
            count: 0,
            zero_count: 0,
            positive_deltas: vec![],
            negative_deltas: vec![],
        },
    }));
    let catalog = [seal(root, 1, vec![row.clone()], vec![])];
    let key = store.publish(root, &catalog[0]);
    let grant = window(10, 10, 1, 1);
    let limits = WindowLimits {
        max_payload_bytes: std::mem::size_of::<TimedSample>() + std::mem::size_of::<Histogram>(),
        ..LIMITS
    };
    let mut small = store.reader(&catalog, grant, limits);
    small.allow_archive(root, 1, &key).unwrap();
    assert!(matches!(
        small.query_window(grant),
        Err(WindowQueryError::Contract(ContractError::InvalidArgument(
            "L1 window payload limit"
        )))
    ));
    let mut reader = store.reader(&catalog, grant, LIMITS);
    reader.allow_archive(root, 1, &key).unwrap();
    let result = reader.query_window(grant).unwrap();
    assert_eq!(result.samples.series_samples[&sid(1)], vec![row]);
}

#[test]
fn sealed_pool_snapshot_matches_the_hot_view_and_object_failure_stays_isolated() {
    use hourwing_tablet_contract::{
        CommittedReadView, CoverageManifest, NodeWriteBatch, ScopeGroupId, SimClock, SimStepEngine,
        SlotRange, SubBatchId, TabletRegistration, TabletRole, TabletStorageEngine,
        TabletWriteSubBatch, WriteExemplar,
    };
    use hourwing_tablet_store::{PersistentTabletPool, TabletPoolConfig};

    let store = Store::new();
    let root = store.source.path();
    let mut pool = PersistentTabletPool::open(
        RealFs::default(),
        root,
        Arc::new(SimClock::new(1_000_000)),
        TabletPoolConfig::default(),
    )
    .unwrap();
    let slots = SlotRange::new(0, 127).unwrap();
    pool.register_tablet(TabletRegistration::standard(
        ScopeGroupId::SHARED,
        TABLET,
        slots,
        Epoch(1),
        TabletRole::Primary,
        CoverageManifest::new_full(ScopeGroupId::SHARED, TABLET, slots, Epoch(1)),
    ))
    .unwrap();
    let (def, _) = pool
        .allocate_series(
            TABLET,
            SCOPE,
            SlotId(1),
            vec![CanonicalLabel::new("__name__", "cold_window").unwrap()],
            OriginSeq::ZERO,
        )
        .unwrap();
    let id = def.series_id;
    let write = |pool: &mut PersistentTabletPool<RealFs, SimClock>, seq: u8| {
        let ack = pool.submit_node_write_batch(NodeWriteBatch {
            sub_batches: vec![TabletWriteSubBatch {
                tablet_id: TABLET,
                epoch: Epoch(1),
                scope_id: SCOPE,
                sub_batch_id: SubBatchId(seq.into()),
                payload_sha256: [seq; 32],
                series_defs: if seq == 1 { vec![def.clone()] } else { vec![] },
                samples: vec![(id, i64::from(seq), SampleValue::Float(f64::from(seq)))],
                exemplars: vec![WriteExemplar {
                    series_id: id,
                    timestamp_ms: i64::from(seq),
                    value: f64::from(seq),
                    labels: vec![CanonicalLabel::new("trace_id", "example").unwrap()],
                }],
            }],
        });
        assert_eq!(ack.wal_sync_ops, 1);
        assert!(ack.results[0].is_ok());
        pool.advance_committed_seq(TABLET, Epoch(1), TabletSeq(seq.into()))
            .unwrap();
    };
    write(&mut pool, 1);
    let checkpoint = pool.sim_step_checkpoint_l0().unwrap().pop().unwrap();
    pool.sim_step_compact_l0_to_l1(checkpoint.part_id).unwrap();
    let catalog = pool.l1_parts(TABLET).unwrap();
    assert_eq!(catalog.len(), 1);
    let meta = &catalog[0];
    let source = root.join(l1_part_filename(meta.part_id));
    let original = fs::read(&source).unwrap();
    let key = store.publish(root, meta);
    let request = window(1, 2, 1, 1);
    let mut reader = store.reader(&catalog, request, LIMITS);
    reader.allow_archive(root, meta.part_id, &key).unwrap();
    let archived = reader.query_window(request).unwrap();
    let hot = pool
        .open_read_view(TABLET, SCOPE, request.watermark)
        .unwrap();
    assert_eq!(
        archived.samples.series_samples[&id],
        hot.query_series_samples(id, request.range).unwrap()
    );
    assert_eq!(
        archived.exemplars[&id],
        hot.query_series_exemplars(id, request.range).unwrap()
    );
    drop(hot);

    fs::rename(
        store.objects.path().join(key.object_name()),
        store.objects.path().join("offline"),
    )
    .unwrap();
    assert!(reader.query_window(request).is_err());
    let calls = store.reads();
    write(&mut pool, 2);
    let hot = pool
        .open_read_view(TABLET, SCOPE, ReadWatermark::new(Epoch(1), TabletSeq(2)))
        .unwrap();
    assert_eq!(
        hot.query_series_samples(id, request.range).unwrap().len(),
        2
    );
    assert_eq!(
        hot.query_series_exemplars(id, request.range).unwrap().len(),
        2
    );
    assert_eq!(store.reads(), calls);
    assert_eq!(fs::read(source).unwrap(), original);
}
