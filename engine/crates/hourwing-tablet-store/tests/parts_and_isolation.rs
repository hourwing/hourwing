// SPDX-License-Identifier: Apache-2.0
//! Unit & integration tests for `HWTBL0P1` zero-cross-tenant byte isolation, `HWPART01` O(1)
//! visibility fast path, V2 churn compaction + narrow-window `max_series_quota` pruning,
//! V3 bounded parts touched, `ScopeTierClassifier` `1.2x`/`0.5x` hysteresis, and `HWTBMAN1` roundtrips.

use hourwing_faultfs::{CrashFs, DirEntry, File, Fs, LockGuard, Metadata, Open};
use hourwing_tablet_contract::{
    BackfillSourceState, CanonicalLabel, CommittedReadView, CompactionPolicy, ContractError,
    CoverageManifest, Epoch, Histogram, HistogramCounts, L0PartMeta, NodeId, NodeWriteBatch,
    OriginSeq, ReadWatermark, ResetHint, SampleValue, ScopeGroupId, ScopeId, ScopeTier, SeqRange,
    SeriesId, SimClock, SimStepEngine, SlotId, SlotRange, Span, SubBatchId, TabletId,
    TabletRegistration, TabletRole, TabletSeq, TabletStorageEngine, TabletWriteSubBatch, TimeRange,
    TimedSample, L0_PART_MAGIC, PART_MAGIC,
};
use hourwing_tablet_store::{
    hash_shard_for_series, l0_part_filename, l1_part_filename, write_l0_part_file,
    write_l1_part_file, CompactionExecution, CompactionPlannerConfig, L0PartReader,
    L1PartBuildParams, L1PartReader, NodeManifestSnapshot, PersistentTabletPool,
    ScopeTierClassifier, ScopeTierConfig, TabletManifestEntry, TabletPoolConfig, WindowQueryError,
};
use parking_lot::Mutex;
use std::collections::BTreeMap;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::Arc;

// ---------------------------------------------------------------------------
// Byte-range metering `Fs` wrapper proving 0 cross-scope bytes read
// ---------------------------------------------------------------------------

#[derive(Clone, Debug)]
struct ReadSpanRecord {
    path: PathBuf,
    offset: u64,
    len: u64,
}

#[derive(Clone)]
struct MeteredFs<F> {
    inner: F,
    reads: Arc<Mutex<Vec<ReadSpanRecord>>>,
    fail_pages: bool,
}

struct MeteredFile<Fl> {
    inner: Fl,
    path: PathBuf,
    reads: Arc<Mutex<Vec<ReadSpanRecord>>>,
}

impl<F: Fs> MeteredFs<F> {
    fn new(inner: F) -> Self {
        Self {
            inner,
            reads: Arc::new(Mutex::new(Vec::new())),
            fail_pages: false,
        }
    }

    fn clear_reads(&self) {
        self.reads.lock().clear();
    }

    /// Computes exact total bytes read overlapping `[span_start, span_end)` on `target_path`.
    fn bytes_read_in_span(&self, target_path: &Path, span_start: u64, span_end: u64) -> u64 {
        let norm_target = hourwing_faultfs::normalize(target_path).expect("norm");
        let guard = self.reads.lock();
        let mut total = 0u64;
        for r in guard.iter() {
            if r.path != norm_target {
                continue;
            }
            let r_end = r.offset.saturating_add(r.len);
            let lo = r.offset.max(span_start);
            let hi = r_end.min(span_end);
            if lo < hi {
                total += hi - lo;
            }
        }
        total
    }
}

impl<F: Fs> Fs for MeteredFs<F> {
    type File = MeteredFile<F::File>;

    fn page_writer(&self, path: &Path) -> io::Result<Option<hourwing_faultfs::PageWriter>> {
        if self.fail_pages {
            return Err(io::Error::other("simulated scratch write failure"));
        }
        self.inner.page_writer(path)
    }

    fn open(&self, path: &Path, flags: Open) -> io::Result<Self::File> {
        let norm = hourwing_faultfs::normalize(path)?;
        let inner = self.inner.open(path, flags)?;
        Ok(MeteredFile {
            inner,
            path: norm,
            reads: Arc::clone(&self.reads),
        })
    }

    fn rename(&self, from: &Path, to: &Path) -> io::Result<()> {
        self.inner.rename(from, to)
    }

    fn unlink(&self, path: &Path) -> io::Result<()> {
        self.inner.unlink(path)
    }

    fn mkdir(&self, path: &Path) -> io::Result<()> {
        self.inner.mkdir(path)
    }

    fn read_dir(&self, path: &Path) -> io::Result<Vec<DirEntry>> {
        self.inner.read_dir(path)
    }

    fn sync_dir(&self, path: &Path) -> io::Result<()> {
        self.inner.sync_dir(path)
    }

    fn metadata(&self, path: &Path) -> io::Result<Metadata> {
        self.inner.metadata(path)
    }

    fn lock_exclusive(&self, path: &Path) -> io::Result<LockGuard> {
        self.inner.lock_exclusive(path)
    }
}

impl<Fl: File> File for MeteredFile<Fl> {
    fn read_at(&self, buf: &mut [u8], offset: u64) -> io::Result<usize> {
        let n = self.inner.read_at(buf, offset)?;
        if n > 0 {
            self.reads.lock().push(ReadSpanRecord {
                path: self.path.clone(),
                offset,
                len: n as u64,
            });
        }
        Ok(n)
    }

    fn write_at(&self, buf: &[u8], offset: u64) -> io::Result<usize> {
        self.inner.write_at(buf, offset)
    }

    fn append(&self, buf: &[u8]) -> io::Result<usize> {
        self.inner.append(buf)
    }

    fn set_len(&self, len: u64) -> io::Result<()> {
        self.inner.set_len(len)
    }

    fn fallocate(&self, offset: u64, len: u64) -> io::Result<()> {
        self.inner.fallocate(offset, len)
    }

    fn sync_data(&self) -> io::Result<()> {
        self.inner.sync_data()
    }

    fn sync_all(&self) -> io::Result<()> {
        self.inner.sync_all()
    }

    fn metadata(&self) -> io::Result<Metadata> {
        self.inner.metadata()
    }

    fn persist_torn(&self, prefix: &[u8], offset: Option<u64>) -> io::Result<()> {
        self.inner.persist_torn(prefix, offset)
    }
}

fn make_int_histogram(count: u64, sum: f64) -> SampleValue {
    SampleValue::Histogram(Arc::new(Histogram {
        schema: 2,
        zero_threshold: 0.001,
        sum,
        reset_hint: ResetHint::No,
        positive_spans: vec![Span {
            offset: 1,
            length: 2,
        }],
        negative_spans: vec![Span {
            offset: 0,
            length: 1,
        }],
        custom_values: Vec::new(),
        counts: HistogramCounts::Integer {
            count,
            zero_count: 1,
            positive_deltas: vec![3, -1],
            negative_deltas: vec![(count - 6) as i64],
        },
    }))
}

fn make_float_histogram(sum: f64) -> SampleValue {
    SampleValue::Histogram(Arc::new(Histogram {
        schema: -53, // custom buckets
        zero_threshold: 0.0,
        sum,
        reset_hint: ResetHint::Gauge,
        positive_spans: vec![Span {
            offset: 0,
            length: 2,
        }],
        negative_spans: Vec::new(),
        custom_values: vec![10.0, 50.0],
        counts: HistogramCounts::Float {
            count: 4.5,
            zero_count: 0.0,
            positive_counts: vec![1.5, 3.0],
            negative_counts: Vec::new(),
        },
    }))
}

#[test]
fn l0_part_enforces_zero_cross_scope_bytes_read_and_preserves_typed_samples() {
    let fs = MeteredFs::new(CrashFs::new());
    let path = Path::new("/l0-0000000000000001.part");

    let sid_a = SeriesId::encode(SlotId(1), 1).expect("sid_a");
    let sid_b1 = SeriesId::encode(SlotId(2), 10).expect("sid_b1");
    let sid_b2 = SeriesId::encode(SlotId(2), 11).expect("sid_b2");
    let sid_c = SeriesId::encode(SlotId(3), 99).expect("sid_c");
    let sid_d = SeriesId::encode(SlotId(4), 7).expect("sid_d");

    let neg_zero = -0.0_f64;
    let payload_nan = f64::from_bits(0x7ff8_0000_1234_5678);

    let mut scopes: BTreeMap<ScopeId, Vec<TimedSample>> = BTreeMap::new();
    scopes.insert(
        ScopeId(0),
        vec![TimedSample {
            series_id: sid_a,
            timestamp_ms: 1_000,
            start_timestamp_ms: 500,
            value: SampleValue::Float(1.25),
            origin: OriginSeq::new(Epoch(1), TabletSeq(1), 0),
        }],
    );
    scopes.insert(
        ScopeId(2),
        vec![TimedSample {
            series_id: sid_c,
            timestamp_ms: 2_000,
            start_timestamp_ms: 0,
            value: make_int_histogram(10, 42.0),
            origin: OriginSeq::new(Epoch(1), TabletSeq(2), 0),
        }],
    );
    scopes.insert(
        ScopeId(7),
        vec![
            TimedSample {
                series_id: sid_b1,
                timestamp_ms: 1_500,
                start_timestamp_ms: 1_000,
                value: SampleValue::Float(neg_zero),
                origin: OriginSeq::new(Epoch(1), TabletSeq(3), 0),
            },
            TimedSample {
                series_id: sid_b1,
                timestamp_ms: 1_600,
                start_timestamp_ms: 0,
                value: SampleValue::Float(payload_nan),
                origin: OriginSeq::new(Epoch(1), TabletSeq(4), 0),
            },
            TimedSample {
                series_id: sid_b2,
                timestamp_ms: 1_700,
                start_timestamp_ms: 1_200,
                value: make_float_histogram(88.5),
                origin: OriginSeq::new(Epoch(1), TabletSeq(5), 0),
            },
        ],
    );
    scopes.insert(
        ScopeId(42),
        vec![TimedSample {
            series_id: sid_d,
            timestamp_ms: 3_000,
            start_timestamp_ms: 0,
            value: SampleValue::Float(999.0),
            origin: OriginSeq::new(Epoch(1), TabletSeq(6), 0),
        }],
    );

    let meta: L0PartMeta =
        write_l0_part_file(&fs, path, 1, TabletId(1), scopes, 1).expect("write L0");
    assert_eq!(&meta.magic, L0_PART_MAGIC);
    assert_eq!(meta.sections.len(), 4);
    assert_eq!(
        meta.sections.iter().map(|s| s.scope_id).collect::<Vec<_>>(),
        vec![ScopeId(0), ScopeId(2), ScopeId(7), ScopeId(42)]
    );

    // Clear all write-time operations and open + query ONLY ScopeId(7).
    fs.clear_reads();
    let f = fs.open(path, Open::READ).expect("open read");
    let reader = L0PartReader::open(f).expect("open L0PartReader");

    let wm = ReadWatermark::new(Epoch(1), TabletSeq(10));
    let q_win = TimeRange::inclusive(1_400, 1_800).expect("win");
    let out = reader
        .query_scope_window(ScopeId(7), wm, q_win, 10)
        .expect("query ScopeId(7)");
    assert_eq!(out.active_series_in_window, 2);
    assert_eq!(out.touched_parts, 1);

    // Verify bit-exact roundtrip of -0.0, custom NaN payload, start_timestamp_ms, and Float Histogram!
    let b1_rows = &out.series_samples[&sid_b1];
    assert_eq!(b1_rows.len(), 2);
    assert_eq!(b1_rows[0].start_timestamp_ms, 1_000);
    match b1_rows[0].value {
        SampleValue::Float(v) => assert_eq!(v.to_bits(), neg_zero.to_bits()),
        _ => panic!("expected float"),
    }
    match b1_rows[1].value {
        SampleValue::Float(v) => assert_eq!(v.to_bits(), payload_nan.to_bits()),
        _ => panic!("expected float"),
    }
    assert_eq!(
        out.series_samples[&sid_b2][0].value,
        make_float_histogram(88.5)
    );

    // CRITICAL ISOLATION PROOF:
    // Bytes read from ScopeId(0), ScopeId(2), and ScopeId(42)'s data pages AND index blocks MUST be strictly 0!
    for sec in &meta.sections {
        let page_read =
            fs.bytes_read_in_span(path, sec.page_offset, sec.page_offset + sec.page_len);
        let idx_read =
            fs.bytes_read_in_span(path, sec.index_offset, sec.index_offset + sec.index_len);
        if sec.scope_id == ScopeId(7) {
            assert!(page_read > 0, "target scope pages should be read");
            assert!(idx_read > 0, "target scope index should be read");
        } else {
            assert_eq!(
                page_read, 0,
                "cross-tenant data page leak on scope {:?}",
                sec.scope_id
            );
            assert_eq!(
                idx_read, 0,
                "cross-tenant index leak on scope {:?}",
                sec.scope_id
            );
        }
    }

    // Querying a missing ScopeId(99) reads 0 bytes from ALL scope sections!
    fs.clear_reads();
    let f2 = fs.open(path, Open::READ).expect("open read 2");
    let reader2 = L0PartReader::open(f2).expect("reader2");
    let miss = reader2
        .query_scope_window(ScopeId(99), wm, q_win, 10)
        .expect("miss");
    assert_eq!(miss.touched_parts, 0);
    for sec in &meta.sections {
        assert_eq!(
            fs.bytes_read_in_span(path, sec.page_offset, sec.page_offset + sec.page_len),
            0
        );
        assert_eq!(
            fs.bytes_read_in_span(path, sec.index_offset, sec.index_offset + sec.index_len),
            0
        );
    }
}

#[test]
fn l1_part_visibility_fast_path_straddling_filter_and_crc_verification() {
    let fs = CrashFs::new();
    let path = Path::new("/l1-0000000000000001.part");
    let sid1 = SeriesId::encode(SlotId(5), 1).expect("sid1");
    let sid2 = SeriesId::encode(SlotId(5), 2).expect("sid2");

    let samples = vec![
        TimedSample {
            series_id: sid1,
            timestamp_ms: 10_000,
            start_timestamp_ms: 0,
            value: SampleValue::Float(10.0),
            origin: OriginSeq::new(Epoch(1), TabletSeq(3), 0),
        },
        // Uncommitted overwrite at seq = 8 on the exact same timestamp!
        TimedSample {
            series_id: sid1,
            timestamp_ms: 10_000,
            start_timestamp_ms: 0,
            value: SampleValue::Float(99.0),
            origin: OriginSeq::new(Epoch(1), TabletSeq(8), 0),
        },
        TimedSample {
            series_id: sid2,
            timestamp_ms: 10_500,
            start_timestamp_ms: 0,
            value: make_int_histogram(7, 14.0),
            origin: OriginSeq::new(Epoch(1), TabletSeq(9), 0),
        },
    ];

    let meta = write_l1_part_file(
        &fs,
        path,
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
    .expect("write L1");
    assert_eq!(&meta.magic, PART_MAGIC);

    let reader = L1PartReader::open(fs.open(path, Open::READ).expect("open")).expect("reader");
    let tr = TimeRange::inclusive(9_000, 11_000).expect("tr");

    // 1) Straddling watermark (seq = 5 < max_origin 9): hides seq 8 & 9, exposes committed seq 3 (10.0)!
    let wm_straddle = ReadWatermark::new(Epoch(1), TabletSeq(5));
    assert!(!reader.meta().is_fully_visible_at(wm_straddle));
    let s1_at_5 = reader
        .query_series(sid1, wm_straddle, tr)
        .expect("query at 5");
    assert_eq!(s1_at_5.len(), 1);
    assert_eq!(s1_at_5[0].value, SampleValue::Float(10.0));
    assert!(reader
        .query_series(sid2, wm_straddle, tr)
        .expect("sid2 at 5")
        .is_empty());

    // 2) Cross-epoch watermark (Epoch 2, seq = 5): component-wise check STILL hides Epoch 1 seq 8 & 9!
    let wm_cross_epoch = ReadWatermark::new(Epoch(2), TabletSeq(5));
    assert!(!reader.meta().is_fully_visible_at(wm_cross_epoch));
    let s1_cross = reader
        .query_series(sid1, wm_cross_epoch, tr)
        .expect("cross epoch");
    assert_eq!(s1_cross.len(), 1);
    assert_eq!(s1_cross[0].value, SampleValue::Float(10.0));

    // 3) Fully committed watermark (Epoch 2, seq = 9): O(1) whole-part fast path (`is_fully_visible_at == true`)!
    let wm_full = ReadWatermark::new(Epoch(2), TabletSeq(9));
    assert!(reader.meta().is_fully_visible_at(wm_full));
    let s1_full = reader.query_series(sid1, wm_full, tr).expect("full");
    assert_eq!(s1_full.len(), 1);
    assert_eq!(s1_full[0].value, SampleValue::Float(99.0));
    let s2_full = reader.query_series(sid2, wm_full, tr).expect("sid2 full");
    assert_eq!(s2_full.len(), 1);
    assert_eq!(s2_full[0].value, make_int_histogram(7, 14.0));

    // 4) Corrupting a byte in the data page is caught by per-page CRC32C!
    let rw = fs.open(path, Open::RW).expect("rw");
    let mut byte = [0u8; 1];
    rw.read_at(&mut byte, 6).expect("read byte");
    byte[0] ^= 0xff;
    rw.write_at(&byte, 6).expect("corrupt byte");
    let corrupt_reader = L1PartReader::open(fs.open(path, Open::READ).expect("open")).expect("idx");
    assert!(matches!(
        corrupt_reader.query_series(sid1, wm_full, tr),
        Err(ContractError::CorruptFormat(_))
    ));
}

#[test]
fn a_recovered_replica_reports_pressure_before_the_next_write() {
    use hourwing_faultfs::RealFs;
    use hourwing_tablet_contract::{NodeReplicateBatch, SeriesDef, TabletReplicateFrame};

    let root = tempfile::tempdir().unwrap();
    let open = |fail_pages| {
        let mut fs = MeteredFs::new(RealFs::default());
        fs.fail_pages = fail_pages;
        PersistentTabletPool::open(
            fs,
            root.path(),
            Arc::new(SimClock::default()),
            TabletPoolConfig {
                label_cache_bytes: Some(1 << 18),
                ..TabletPoolConfig::default()
            },
        )
    };
    let (tablet, epoch, scope) = (TabletId(1), Epoch(1), ScopeId(1));
    let slots = SlotRange::new(1, 1).unwrap();
    let append = |pool: &mut PersistentTabletPool<MeteredFs<RealFs>, SimClock>, seq| {
        let origin = OriginSeq::new(epoch, TabletSeq(seq), 0);
        let first = 1 + (seq - 1) * 288;
        let defs: Vec<_> = (first..first + 288)
            .map(|local| {
                SeriesDef::new(
                    scope,
                    SeriesId::encode(SlotId(1), local).unwrap(),
                    vec![CanonicalLabel::new("id", format!("{local:016000}")).unwrap()],
                    origin,
                )
                .unwrap()
            })
            .collect();
        let first_id = defs[0].series_id;
        let outcome = pool.apply_node_replicate_batch(NodeReplicateBatch {
            frames: vec![TabletReplicateFrame {
                tablet_id: tablet,
                epoch,
                tablet_seq: TabletSeq(seq),
                scope_id: scope,
                sub_batch_id: SubBatchId(u128::from(seq)),
                payload_sha256: [seq as u8; 32],
                piggybacked_committed_seq: TabletSeq(seq),
                inline_series_defs: defs,
                samples: vec![TimedSample {
                    series_id: first_id,
                    timestamp_ms: seq as i64,
                    start_timestamp_ms: 0,
                    value: SampleValue::Float(seq as f64),
                    origin,
                }],
                exemplars: Vec::new(),
            }],
        });
        outcome.results[0].as_ref().unwrap();
    };
    let mut pool = open(false).unwrap();
    let group = ScopeGroupId::SHARED;
    pool.register_tablet(TabletRegistration::standard(
        group,
        tablet,
        slots,
        epoch,
        TabletRole::Secondary,
        CoverageManifest::new_full(group, tablet, slots, epoch),
    ))
    .unwrap();
    for seq in 1..=4 {
        append(&mut pool, seq);
    }
    drop(pool);
    let mut pool = open(true).unwrap();
    assert!(pool.identity_page_stats().2 >= 2);
    assert!(pool.identity_unpaged_bytes() > 16 << 20);
    assert!(pool.identity_paused());
    assert_eq!(
        pool.tablet_fence_state(tablet).unwrap().committed_seq,
        TabletSeq(4)
    );
    // A primary may already have these frames in its WAL when it learns
    // about replica pressure. Durability still takes precedence.
    for seq in 5..=9 {
        append(&mut pool, seq);
    }
    drop(pool);
    let segments = || {
        let mut files = std::fs::read_dir(root.path())
            .unwrap()
            .map(|item| item.unwrap())
            .filter(|item| {
                item.path()
                    .extension()
                    .is_some_and(|suffix| suffix == "log")
            })
            .map(|item| (item.file_name(), item.metadata().unwrap().len()))
            .collect::<Vec<_>>();
        files.sort();
        files
    };
    let before = segments();
    assert!(!before.is_empty());
    assert!(matches!(open(true), Err(ContractError::StorageIo(message))
            if message.contains("identity recovery") && message.contains("scratch")));
    assert_eq!(before, segments());
    let pool = open(false).unwrap();
    assert!(!pool.identity_paused());
    assert!(pool.identity_page_stats().0 >= 2400);
    assert_eq!(
        pool.tablet_fence_state(tablet).unwrap().durable_seq,
        TabletSeq(9)
    );
}

#[test]
fn inspection_counts_definitions_and_reads_only_ambiguous_sample_pages() {
    let fs = MeteredFs::new(CrashFs::new());
    let clock = Arc::new(SimClock::new(1_000_000_000));
    let root = Path::new("/inspection");
    let open = || {
        PersistentTabletPool::open(fs.clone(), root, clock.clone(), TabletPoolConfig::default())
            .unwrap()
    };
    let mut pool = open();
    let (tablet, scope, epoch) = (TabletId(1), ScopeId(2), Epoch(1));
    let slots = SlotRange::new(0, 127).unwrap();
    pool.register_tablet(TabletRegistration::standard(
        ScopeGroupId::SHARED,
        tablet,
        slots,
        epoch,
        TabletRole::Primary,
        CoverageManifest::new_full(ScopeGroupId::SHARED, tablet, slots, epoch),
    ))
    .unwrap();
    let [sampled, empty, later] = ["sampled", "empty", "later"].map(|metric| {
        pool.allocate_series(
            tablet,
            scope,
            SlotId(1),
            vec![CanonicalLabel::new("__name__", metric).unwrap()],
            OriginSeq::ZERO,
        )
        .unwrap()
        .0
    });
    let sid = sampled.series_id;
    let submit = |pool: &mut PersistentTabletPool<_, _>, seq: u8, defs, times: &[i64]| {
        let out = pool.submit_node_write_batch(NodeWriteBatch {
            sub_batches: vec![TabletWriteSubBatch {
                tablet_id: tablet,
                epoch,
                scope_id: scope,
                sub_batch_id: SubBatchId(seq.into()),
                payload_sha256: [seq; 32],
                series_defs: defs,
                samples: times
                    .iter()
                    .map(|&ts| (sid, ts, SampleValue::Float(1.0)))
                    .collect(),
                exemplars: Vec::new(),
            }],
        });
        assert!(out.results[0].is_ok());
    };
    submit(
        &mut pool,
        1,
        vec![sampled.clone(), empty.clone()],
        &[10, 40, 100],
    );
    submit(&mut pool, 2, vec![later.clone()], &[5, 105]);
    pool.advance_committed_seq(tablet, epoch, TabletSeq(2))
        .unwrap();
    let part = pool.sim_step_checkpoint_l0().unwrap().pop().unwrap();
    let window = |min_ts, max_ts| TimeRange { min_ts, max_ts };
    let full = Some(window(i64::MIN, i64::MAX));
    let inspect = |pool: &PersistentTabletPool<_, _>, seq, range| {
        pool.open_inspection_read(
            tablet,
            scope,
            ReadWatermark::new(epoch, TabletSeq(seq)),
            range,
        )
        .unwrap()
        .read()
        .unwrap()
        .into_iter()
        .map(|(def, range)| (def.series_id, range))
        .collect::<BTreeMap<_, _>>()
    };

    // Repeat on the original checkpoint and the reopened disk after L0 -> L1.
    for level in 0..=1 {
        let (path, first, end) = if level == 0 {
            let section = &part.sections[0];
            (
                root.join(l0_part_filename(part.part_id)),
                section.page_offset,
                section.page_offset + section.page_len,
            )
        } else {
            let compacted = pool.sim_step_compact_l0_to_l1(part.part_id).unwrap();
            drop(pool);
            pool = open();
            let path = root.join(l1_part_filename(compacted[0].part_id));
            let reader = L1PartReader::open(fs.open(&path, Open::READ).unwrap()).unwrap();
            let page = reader.pages()[0];
            (
                path,
                page.rel_offset,
                page.rel_offset + u64::from(page.byte_len),
            )
        };
        fs.clear_reads();
        let defs = inspect(&pool, 1, None);
        assert_eq!(defs, BTreeMap::from([(sid, None), (empty.series_id, None)]));
        assert!(fs.reads.lock().is_empty(), "count read a part");
        let all = inspect(&pool, 2, full);
        assert_eq!(all[&sid], Some(window(5, 105)));
        assert_eq!(all[&later.series_id], None);
        assert!(
            fs.reads.lock().is_empty(),
            "status reread an already resident time index"
        );
        assert_eq!(
            fs.bytes_read_in_span(&path, first, end),
            0,
            "status read a fully indexed page"
        );

        assert_eq!(inspect(&pool, 1, full)[&sid], Some(window(10, 100)));
        assert_eq!(
            inspect(&pool, 2, Some(window(11, 99)))[&sid],
            Some(window(40, 40))
        );
        assert_eq!(inspect(&pool, 2, Some(window(41, 99)))[&sid], None);
        assert!(
            fs.bytes_read_in_span(&path, first, end) > 0,
            "ambiguous page was skipped"
        );
    }

    submit(&mut pool, 3, vec![], &[1, 110]);
    assert_eq!(inspect(&pool, 3, full)[&sid], Some(window(5, 105)));
    pool.advance_committed_seq(tablet, epoch, TabletSeq(3))
        .unwrap();
    assert_eq!(inspect(&pool, 3, full)[&sid], Some(window(1, 110)));
}

#[test]
fn v2_churn_compaction_narrow_window_quota_pruning_and_v3_bounded_parts_touched() {
    use hourwing_faultfs::RealFs;
    use hourwing_tablet_contract::parts::SeriesTimeBatch;

    let clock = Arc::new(SimClock::new(1_000_000_000));
    let fs = MeteredFs::new(CrashFs::new());
    let cfg = TabletPoolConfig {
        planner_config: CompactionPlannerConfig {
            max_l0_batch: 4,
            max_parts_per_scope: 6,
            min_merge_width: 2,
            max_merge_width: 4,
        },
        ..TabletPoolConfig::default()
    };
    let mut pool = PersistentTabletPool::open(fs.clone(), "/store", Arc::clone(&clock), cfg)
        .expect("open pool");

    let range = SlotRange::new(0, 127).expect("slot range");
    pool.register_tablet(TabletRegistration::standard(
        ScopeGroupId::SHARED,
        TabletId(1),
        range,
        Epoch(1),
        TabletRole::Primary,
        CoverageManifest::new_full(ScopeGroupId::SHARED, TabletId(1), range, Epoch(1)),
    ))
    .expect("register tablet");

    // Ingest 6 two-hour windows:
    // - ScopeId(2): 15 stable series across all 6 windows.
    // - ScopeId(3): 40 series per window (10 persistent + 30 churning retired after each window)
    //   => across 4 merged windows, total union U = 10 + 4 * 30 = 130 series, while ANY narrow 10m
    //      query inside one window only has 40 active series!
    let two_hours_ms = 2 * 3_600_000_i64;
    let mut next_sub_batch = 1u128;

    for win in 0..6u64 {
        let base_ts = 1_700_000_000_000_i64 + (win as i64) * two_hours_ms;
        let mut s2_defs = Vec::new();
        let mut s2_samples = Vec::new();
        for i in 1..=15u64 {
            let (def, is_new) = pool
                .allocate_series(
                    TabletId(1),
                    ScopeId(2),
                    SlotId(1),
                    vec![
                        CanonicalLabel::new("__name__", "stable_metric").expect("l"),
                        CanonicalLabel::new("idx", format!("{i}")).expect("l"),
                    ],
                    OriginSeq::ZERO,
                )
                .expect("alloc s2");
            if is_new {
                s2_defs.push(def.clone());
            }
            s2_samples.push((
                def.series_id,
                base_ts + 60_000,
                SampleValue::Float(i as f64),
            ));
            s2_samples.push((
                def.series_id,
                base_ts + 300_000,
                SampleValue::Float((i * 2) as f64),
            ));
        }

        let mut s3_defs = Vec::new();
        let mut s3_samples = Vec::new();
        // 10 persistent series + 30 window-local churn series
        for p in 1..=10u64 {
            let (def, is_new) = pool
                .allocate_series(
                    TabletId(1),
                    ScopeId(3),
                    SlotId(2),
                    vec![
                        CanonicalLabel::new("__name__", "churn_metric").expect("l"),
                        CanonicalLabel::new("pod", format!("steady-{p}")).expect("l"),
                    ],
                    OriginSeq::ZERO,
                )
                .expect("alloc steady");
            if is_new {
                s3_defs.push(def.clone());
            }
            s3_samples.push((
                def.series_id,
                base_ts + 120_000,
                SampleValue::Float((win * 100 + p) as f64),
            ));
        }
        for c in 1..=30u64 {
            let (def, is_new) = pool
                .allocate_series(
                    TabletId(1),
                    ScopeId(3),
                    SlotId(3),
                    vec![
                        CanonicalLabel::new("__name__", "churn_metric").expect("l"),
                        CanonicalLabel::new("pod", format!("ephemeral-w{win}-{c}")).expect("l"),
                    ],
                    OriginSeq::ZERO,
                )
                .expect("alloc churn");
            if is_new {
                s3_defs.push(def.clone());
            }
            s3_samples.push((
                def.series_id,
                base_ts + 120_000,
                SampleValue::Float(c as f64),
            ));
        }

        let out = pool.submit_node_write_batch(NodeWriteBatch {
            sub_batches: vec![
                TabletWriteSubBatch {
                    tablet_id: TabletId(1),
                    epoch: Epoch(1),
                    scope_id: ScopeId(2),
                    sub_batch_id: SubBatchId(next_sub_batch),
                    payload_sha256: [win as u8 + 1; 32],
                    series_defs: s2_defs,
                    samples: s2_samples,
                    exemplars: Vec::new(),
                },
                TabletWriteSubBatch {
                    tablet_id: TabletId(1),
                    epoch: Epoch(1),
                    scope_id: ScopeId(3),
                    sub_batch_id: SubBatchId(next_sub_batch + 1),
                    payload_sha256: [win as u8 + 101; 32],
                    series_defs: s3_defs,
                    samples: s3_samples,
                    exemplars: Vec::new(),
                },
            ],
        });
        next_sub_batch += 2;
        assert_eq!(out.wal_sync_ops, 1);
        let latest_seq = pool
            .tablet_fence_state(TabletId(1))
            .expect("fence")
            .durable_seq;
        pool.advance_committed_seq(TabletId(1), Epoch(1), latest_seq)
            .expect("commit");

        // Flush each 2h window to its own L0 multi-scope part and split into L1 single-scope parts!
        let l0s = pool.sim_step_checkpoint_l0().expect("checkpoint l0");
        assert_eq!(l0s.len(), 1);
        let l1s = pool
            .sim_step_compact_l0_to_l1(l0s[0].part_id)
            .expect("split l0->l1");
        assert_eq!(l1s.len(), 2);
    }

    let wm = ReadWatermark::new(Epoch(1), TabletSeq(100));
    let narrow_w2_start = 1_700_000_000_000_i64 + 2 * two_hours_ms;
    let narrow_query =
        TimeRange::inclusive(narrow_w2_start + 60_000, narrow_w2_start + 240_000).expect("narrow");

    // Baseline query BEFORE merging L1 parts, with `max_series_quota = 60` (active is 40 <= 60).
    let before_merge = pool
        .query_scope_window_with_quota(TabletId(1), ScopeId(3), wm, narrow_query, 60)
        .expect("baseline narrow query");
    assert_eq!(before_merge.active_series_in_window, 40);
    // V3 check before merge: out of 6 windows (12 total L1 parts across 2 scopes), ONLY 1 part touched!
    assert_eq!(before_merge.touched_parts, 1);

    // Merge the first 4 L1 parts of ScopeId(3) into ONE big merged part holding U = 130 series (> quota 60!).
    let s3_part_ids: Vec<u64> = pool
        .l1_parts(TabletId(1))
        .expect("l1")
        .into_iter()
        .filter(|m| m.scope_id == ScopeId(3))
        .map(|m| m.part_id)
        .collect();
    assert_eq!(s3_part_ids.len(), 6);

    // Page the actual catalog indexes through their snapshot handles before
    // planning the overlapping union. The metered part files stay on CrashFs.
    let scratch = tempfile::tempdir().unwrap();
    let page_inputs = |ids: &[u64], parts: &[hourwing_tablet_contract::SingleScopePartMeta]| {
        let mut batch = SeriesTimeBatch::default();
        for part in parts.iter().filter(|m| ids.contains(&m.part_id)) {
            assert!(part.series_bitmap.shares_index(&part.series_time_bounds));
            for block in 0..part.series_time_bounds.block_count() {
                batch.push(&part.series_time_bounds, block);
            }
        }
        assert!(batch.bytes() > 0);
        let fs = RealFs::default();
        batch
            .seal(fs.page_writer(scratch.path()).unwrap().unwrap())
            .unwrap();
    };
    page_inputs(&s3_part_ids[..4], &pool.l1_parts(TabletId(1)).unwrap());

    let merge_policy = CompactionPolicy {
        tier: ScopeTier::Small,
        s_max: 200,
        a_max_bps: 40_000, // allow 4.0x so 4 windows merge into 1 big 130-series part
        samples_max: 100_000,
        t_max_ms: 7 * 86_400_000,
    };
    let merge_exec = pool
        .compact_l1_parts(TabletId(1), &s3_part_ids[0..4], 40, merge_policy)
        .expect("merge 4 churn parts");
    let merged_part_id = match merge_exec {
        CompactionExecution::Merged { output, .. } => {
            assert_eq!(output.1.series_bitmap.len(), 130);
            page_inputs(&[output.1.part_id], std::slice::from_ref(&output.1));
            output.1.part_id
        }
        other => panic!("expected Merged, got {other:?}"),
    };

    // V2 CRITICAL ASSERTION:
    // Even though the merged part contains 130 series (> max_series_quota = 60), `query_scope_window_with_quota`
    // prunes the 90 retired series via intra-part `[min_ts, max_ts]` bounds, counts ONLY the 40 active series,
    // SUCCEEDS without false-positive quota failure, and returns bit-identical samples!
    let after_merge = pool
        .query_scope_window_with_quota(TabletId(1), ScopeId(3), wm, narrow_query, 60)
        .expect("post-merge narrow query must NOT fail max_series_quota");
    assert_eq!(after_merge.active_series_in_window, 40);
    assert_eq!(after_merge.series_samples, before_merge.series_samples);
    assert_eq!(after_merge.touched_parts, 1);

    // Setting quota = 35 (< 40 actual active series) MUST still fail with exact active count!
    assert!(matches!(
        pool.query_scope_window_with_quota(TabletId(1), ScopeId(3), wm, narrow_query, 35),
        Err(WindowQueryError::SeriesQuotaExceeded {
            scope_id: ScopeId(3),
            max_series_quota: 35,
            ..
        })
    ));

    // Now force a `2^k` HashSplit (`S_max = 40`, `U = 130` -> `ceil(130/40) = 4` -> `2^2 = 4` shards)!
    let split_policy = CompactionPolicy {
        tier: ScopeTier::Large,
        s_max: 40,
        a_max_bps: 20_000,
        samples_max: 100_000,
        t_max_ms: two_hours_ms * 4,
    };
    let split_exec = pool
        .compact_l1_parts(
            TabletId(1),
            &[merged_part_ids_helper(merged_part_id)],
            40,
            split_policy,
        )
        .expect("hash split into 4 shards");
    let shard_metas = match split_exec {
        CompactionExecution::HashSplit {
            fanout_pow2,
            union_series,
            outputs,
        } => {
            assert_eq!(fanout_pow2, 2);
            assert_eq!(union_series, 130);
            assert_eq!(outputs.len(), 4);
            outputs.into_iter().map(|(_, m)| m).collect::<Vec<_>>()
        }
        other => panic!("expected HashSplit, got {other:?}"),
    };
    for m in &shard_metas {
        assert_eq!(m.hash_shard.1, 2);
        let expected_idx = m.hash_shard.0;
        for raw_sid in m.series_bitmap.iter() {
            assert_eq!(hash_shard_for_series(SeriesId(raw_sid), 2), expected_idx);
        }
    }

    // Query after 2^2 HashSplit STILL returns bit-identical results AND touches bounded `<= 4` shard files!
    let after_split = pool
        .query_scope_window_with_quota(TabletId(1), ScopeId(3), wm, narrow_query, 60)
        .expect("post-hash-split narrow query");
    assert_eq!(after_split.active_series_in_window, 40);
    assert_eq!(after_split.series_samples, before_merge.series_samples);
    assert!(after_split.touched_parts <= 4);

    // Point-series lookup via `open_read_view` skips the other 3 shards in O(1)!
    let target_sid = *before_merge.series_samples.keys().next().expect("any sid");
    fs.clear_reads();
    let view = pool
        .open_read_view(TabletId(1), ScopeId(3), wm)
        .expect("read view");
    fs.clear_reads();
    let series_pts = view
        .query_series_samples(target_sid, narrow_query)
        .expect("query single series");
    assert_eq!(series_pts, before_merge.series_samples[&target_sid]);
    let target_shard = hash_shard_for_series(target_sid, 2);
    for sm in &shard_metas {
        let p = Path::new("/store").join(l1_part_filename(sm.part_id));
        let bytes_read = fs.bytes_read_in_span(&p, 0, u64::MAX);
        if sm.hash_shard.0 != target_shard {
            assert_eq!(
                bytes_read, 0,
                "non-matching hash shard must read 0 page bytes"
            );
        }
    }
}

#[inline]
const fn merged_part_ids_helper(id: u64) -> u64 {
    id
}

#[test]
fn scope_tier_classifier_enforces_1_2x_upgrade_and_0_5x_downgrade_hysteresis() {
    let cfg = ScopeTierConfig {
        small_to_medium_series: 200_000,
        medium_to_large_series: 2_000_000,
        history_windows: 20,
    };
    let mut clf = ScopeTierClassifier::new(cfg).expect("classifier");
    let s = ScopeId(10);

    // Initial below 200k -> Small
    assert_eq!(clf.update_from_p95(s, 150_000), ScopeTier::Small);
    // At 230k (between 1.0x=200k and 1.2x=240k) -> stays Small (no premature upgrade!)
    assert_eq!(clf.update_from_p95(s, 240_000), ScopeTier::Small);
    // Strictly above 1.2x (240_001) -> upgrades to Medium!
    assert_eq!(clf.update_from_p95(s, 240_001), ScopeTier::Medium);

    // Drop to 120k (below 200k, but >= 0.5x=100k) -> stays Medium (anti-flap!)
    assert_eq!(clf.update_from_p95(s, 100_000), ScopeTier::Medium);
    // Drop strictly below 0.5x (99_999) -> downgrades back to Small!
    assert_eq!(clf.update_from_p95(s, 99_999), ScopeTier::Small);

    // Spike above 1.2x of Large (2_400_001) -> jumps to Large!
    assert_eq!(clf.update_from_p95(s, 2_400_001), ScopeTier::Large);
    // Drop to 1_100_000 (>= 0.5x of 2M = 1_000_000) -> stays Large!
    assert_eq!(clf.update_from_p95(s, 1_000_000), ScopeTier::Large);
    // Drop to 999_999 (< 0.5x of 2M) -> downgrades to Medium!
    assert_eq!(clf.update_from_p95(s, 999_999), ScopeTier::Medium);
}

#[test]
fn hwtbman1_manifest_roundtrips_complex_coverage_backfill_and_loss_states() {
    let slot_range = SlotRange::new(0, 127).expect("sr");

    // 1) Enrolling backfill with middle hole [2000, 2999] + PeerTemporarilyOffline
    let mut cm_hole = CoverageManifest::new_enrolling_with_backfill(
        ScopeGroupId::SHARED,
        TabletId(7),
        slot_range,
        Epoch(3),
        TabletSeq(100),
        Some(TimeRange::half_open(1_000, 4_000).expect("hist")),
        NodeId(2),
    )
    .expect("cm_hole");
    cm_hole
        .record_committed_write(
            SeqRange::new(TabletSeq(101), TabletSeq(120)).expect("fg"),
            Some(TimeRange::inclusive(4_000, 5_000).expect("fg_tr")),
        )
        .expect("rec fg");
    cm_hole
        .install_backfill_slice(None, TimeRange::half_open(1_000, 2_000).expect("s1"))
        .expect("s1");
    cm_hole
        .install_backfill_slice(None, TimeRange::half_open(3_000, 4_000).expect("s3"))
        .expect("s3");
    cm_hole.set_backfill_source_state(BackfillSourceState::PeerTemporarilyOffline {
        source_node: NodeId(2),
    });

    // 2) Unknown historical time bounds + PermanentDataLossConfirmed
    let mut cm_unknown = CoverageManifest::new_enrolling_with_backfill(
        ScopeGroupId(1),
        TabletId(8),
        slot_range,
        Epoch(4),
        TabletSeq(50),
        None,
        NodeId(5),
    )
    .expect("cm_unknown");
    cm_unknown.set_backfill_source_state(BackfillSourceState::PermanentDataLossConfirmed {
        source_node: NodeId(5),
        lost_epoch: Epoch(3),
    });

    let f7 = hourwing_tablet_contract::TabletFenceState::new(
        TabletId(7),
        slot_range,
        Epoch(3),
        TabletRole::Secondary,
    )
    .expect("f7");
    let f8 = hourwing_tablet_contract::TabletFenceState::new(
        TabletId(8),
        slot_range,
        Epoch(4),
        TabletRole::Secondary,
    )
    .expect("f8");

    let snap = NodeManifestSnapshot {
        manifest_seq: 9,
        manifest_node_lsn: 42,
        next_part_id: 17,
        active_wal_segment_seq: 3,
        saved_at_millis: 50_000,
        closed_wal_segments: Vec::new(),
        tablets: vec![
            TabletManifestEntry {
                scope_group: ScopeGroupId::SHARED,
                fence: f7,
                coverage: cm_hole,
                series_defs: Vec::new(),
                retry_ledger_entries: Vec::new(),
                l0_parts: Vec::new(),
                l1_parts: Vec::new(),
            },
            TabletManifestEntry {
                scope_group: ScopeGroupId(1),
                fence: f8,
                coverage: cm_unknown,
                series_defs: Vec::new(),
                retry_ledger_entries: Vec::new(),
                l0_parts: Vec::new(),
                l1_parts: Vec::new(),
            },
        ],
    };

    let bytes = snap.encode(1).expect("encode HWTBMAN1");
    assert_eq!(&bytes[0..8], b"HWTBMAN1");
    let decoded = NodeManifestSnapshot::decode(&bytes).expect("decode HWTBMAN1");
    assert_eq!(decoded, snap);

    let _ = l0_part_filename(1);
}
