// SPDX-License-Identifier: Apache-2.0
//! Verify native histograms, non-zero counter start timestamps, signed zero, and
//! stale NaN markers across paged archived repair, installation, and clean reopen.

use super::*;
use hourwing_tablet_contract::hourwing_remote::histogram::{
    Bucket, CUSTOM_BUCKETS_SCHEMA, STALE_NAN_BITS,
};
use hourwing_tablet_contract::{Histogram, HistogramCounts, ResetHint, SeriesId, Span};

#[path = "values/resume.rs"]
mod resume;

const TOTAL_ARCHIVE: ArchiveBudget = ArchiveBudget {
    parts: 2,
    bytes: BYTES,
};

fn exp_histogram() -> Histogram {
    let h = Histogram {
        schema: 0,
        zero_threshold: 0.125,
        sum: 3.5,
        reset_hint: ResetHint::No,
        positive_spans: vec![Span {
            offset: 0,
            length: 2,
        }],
        negative_spans: vec![Span {
            offset: 1,
            length: 1,
        }],
        custom_values: Vec::new(),
        counts: HistogramCounts::Integer {
            count: 5,
            zero_count: 1,
            positive_deltas: vec![2, -1],
            negative_deltas: vec![1],
        },
    };
    h.validate().unwrap();
    h
}

fn exp_buckets() -> Vec<Bucket> {
    vec![
        Bucket {
            lower: -2.0,
            upper: -1.0,
            count: 1.0,
            lower_inclusive: true,
            upper_inclusive: false,
        },
        Bucket {
            lower: -0.125,
            upper: 0.125,
            count: 1.0,
            lower_inclusive: true,
            upper_inclusive: true,
        },
        Bucket {
            lower: 0.5,
            upper: 1.0,
            count: 2.0,
            lower_inclusive: false,
            upper_inclusive: true,
        },
        Bucket {
            lower: 1.0,
            upper: 2.0,
            count: 1.0,
            lower_inclusive: false,
            upper_inclusive: true,
        },
    ]
}

fn custom_histogram() -> Histogram {
    let h = Histogram {
        schema: CUSTOM_BUCKETS_SCHEMA,
        zero_threshold: 0.0,
        sum: 9.25,
        reset_hint: ResetHint::Yes,
        positive_spans: vec![Span {
            offset: 0,
            length: 3,
        }],
        negative_spans: Vec::new(),
        custom_values: vec![0.25, 1.0, 5.0],
        counts: HistogramCounts::Float {
            count: 3.5,
            zero_count: 0.0,
            positive_counts: vec![1.0, 2.0, 0.5],
            negative_counts: Vec::new(),
        },
    };
    h.validate().unwrap();
    h
}

fn custom_buckets() -> Vec<Bucket> {
    vec![
        Bucket {
            lower: f64::NEG_INFINITY,
            upper: 0.25,
            count: 1.0,
            lower_inclusive: true,
            upper_inclusive: true,
        },
        Bucket {
            lower: 0.25,
            upper: 1.0,
            count: 2.0,
            lower_inclusive: false,
            upper_inclusive: true,
        },
        Bucket {
            lower: 1.0,
            upper: 5.0,
            count: 0.5,
            lower_inclusive: false,
            upper_inclusive: true,
        },
    ]
}

fn stale_histogram() -> Histogram {
    let h = Histogram {
        schema: 0,
        zero_threshold: 0.0,
        sum: f64::from_bits(STALE_NAN_BITS),
        reset_hint: ResetHint::Unknown,
        positive_spans: Vec::new(),
        negative_spans: Vec::new(),
        custom_values: Vec::new(),
        counts: HistogramCounts::Integer {
            count: 0,
            zero_count: 0,
            positive_deltas: Vec::new(),
            negative_deltas: Vec::new(),
        },
    };
    h.validate().unwrap();
    h
}

fn write_with_starts(
    pool: &mut Pool,
    id: u8,
    samples: Vec<(i64, i64, SampleValue)>,
) -> (SeriesId, SubBatchReceipt) {
    let (def, fresh) = pool
        .allocate_series(
            T,
            S,
            SlotId(1),
            vec![CanonicalLabel::new("__name__", "repair_values").unwrap()],
            OriginSeq::ZERO,
        )
        .unwrap();
    let series_id = def.series_id;
    let starts: Vec<i64> = samples
        .iter()
        .map(|(ts, start, _)| {
            assert_ne!(*start, 0);
            assert_ne!(*start, *ts);
            *start
        })
        .collect();
    let rows: Vec<(SeriesId, i64, SampleValue)> = samples
        .into_iter()
        .map(|(ts, _, value)| (series_id, ts, value))
        .collect();
    let payload = format!("values-write-{id}");
    let request = TabletWriteSubBatch {
        tablet_id: T,
        scope_id: S,
        epoch: E,
        sub_batch_id: SubBatchId(id.into()),
        payload_sha256: protocol_digest(b"test-write", payload.as_bytes()),
        series_defs: if fresh { vec![def] } else { Vec::new() },
        samples: rows,
        exemplars: Vec::new(),
    };
    let out = pool.submit_node_write_batch_with_starts(
        NodeWriteBatch {
            sub_batches: vec![request],
        },
        &[starts],
    );
    let ack = out.results[0].as_ref().unwrap();
    assert!(!ack.deduplicated_from_ledger);
    assert_eq!(ack.receipt.tablet_seq, TabletSeq(id.into()));
    (series_id, ack.receipt)
}

fn archive_one(
    pool: &mut Pool,
    root: &TempDir,
    objects: &TempDir,
    receipts: &mut BTreeMap<u64, ArchivedPart>,
) -> (u64, ArchivedPart) {
    let l0 = pool.sim_step_checkpoint_l0().unwrap();
    assert_eq!(l0.len(), 1);
    let mut parts = pool.sim_step_compact_l0_to_l1(l0[0].part_id).unwrap();
    assert_eq!(parts.len(), 1);
    let meta = parts.pop().unwrap();
    let id = meta.part_id;
    let publisher =
        ColdTier::start(DirectoryObjects::open(objects.path()).unwrap(), BYTES, 0).unwrap();
    let receipt = publisher
        .try_archive(root.path(), meta)
        .unwrap()
        .recv_timeout(Duration::from_secs(10))
        .unwrap()
        .unwrap();
    assert!(receipts.insert(id, receipt.clone()).is_none());
    (id, receipt)
}

struct ValueDonor {
    pool: Pool,
    _root: TempDir,
    objects: TempDir,
    receipts: BTreeMap<u64, ArchivedPart>,
    hist_part_id: u64,
    hist_receipt: ArchivedPart,
    stale_part_id: u64,
    stale_receipt: ArchivedPart,
    series_id: SeriesId,
    enrollment: Enrollment,
}

impl ValueDonor {
    fn new() -> Self {
        let root = tempdir().unwrap();
        let objects = tempdir().unwrap();
        let mut pool = open(&root);
        let slots = slots();
        pool.register_tablet(TabletRegistration::standard(
            G,
            T,
            slots,
            E,
            TabletRole::Primary,
            CoverageManifest::new_full(G, T, slots, E),
        ))
        .unwrap();

        let mut receipts = BTreeMap::new();

        // Page 2 (archived L1 #1): exponential integer histogram + custom-bucket float histogram.
        let (series_id, first) = write_with_starts(
            &mut pool,
            1,
            vec![
                (200, 50, SampleValue::Histogram(Arc::new(exp_histogram()))),
                (
                    300,
                    -75,
                    SampleValue::Histogram(Arc::new(custom_histogram())),
                ),
            ],
        );
        pool.advance_committed_seq(T, E, first.tablet_seq).unwrap();
        let (hist_part_id, hist_receipt) = archive_one(&mut pool, &root, &objects, &mut receipts);

        // Page 3 (archived L1 #2): stale histogram overwriting ts=300 + stale NaN float at ts=400.
        let (s2, second) = write_with_starts(
            &mut pool,
            2,
            vec![
                (
                    300,
                    120,
                    SampleValue::Histogram(Arc::new(stale_histogram())),
                ),
                (400, 250, SampleValue::Float(f64::from_bits(STALE_NAN_BITS))),
            ],
        );
        assert_eq!(s2, series_id);
        pool.advance_committed_seq(T, E, second.tablet_seq).unwrap();
        let (stale_part_id, stale_receipt) = archive_one(&mut pool, &root, &objects, &mut receipts);

        // Page 1 (hot staging): scalar counter with non-zero start + signed zero float.
        let (s3, third) = write_with_starts(
            &mut pool,
            3,
            vec![
                (100, 25, SampleValue::Float(42.5)),
                (150, -10, SampleValue::Float(-0.0)),
            ],
        );
        assert_eq!(s3, series_id);
        pool.advance_committed_seq(T, E, third.tablet_seq).unwrap();

        // Uncommitted write above the enrollment cut; must never be exported or visible.
        let (s4, tail) =
            write_with_starts(&mut pool, 4, vec![(400, 300, SampleValue::Float(999.0))]);
        assert_eq!(s4, series_id);

        let enrollment = pool.export_enrollment(T, E).unwrap();
        assert_eq!(enrollment.cut, third.tablet_seq);
        assert!(tail.tablet_seq > enrollment.cut);
        assert_eq!(enrollment.retry_ledger.len(), 3);
        assert_eq!(receipts.len(), 2);

        Self {
            pool,
            _root: root,
            objects,
            receipts,
            hist_part_id,
            hist_receipt,
            stale_part_id,
            stale_receipt,
            series_id,
            enrollment,
        }
    }

    fn enroll(&self, root: &TempDir) -> Pool {
        let mut pool = open(root);
        let cut = self.enrollment.cut;
        let slots = slots();
        let coverage = CoverageManifest::new_enrolling_with_backfill(
            G,
            T,
            slots,
            E,
            cut,
            Some(ALL),
            NodeId(1),
        )
        .unwrap();
        pool.register_tablet(
            TabletRegistration::backfilling_secondary(
                G,
                T,
                slots,
                E,
                cut,
                self.enrollment.max_local_by_slot.clone(),
                coverage.clone(),
            )
            .with_retry_ledger(self.enrollment.retry_ledger.clone()),
        )
        .unwrap();
        assert_eq!(pool.tablet_coverage(T).unwrap(), &coverage);
        pool
    }

    fn reader(&self) -> Reader {
        Reader {
            objects: DirectoryObjects::open(self.objects.path()).unwrap(),
            gets: Arc::default(),
        }
    }
}

fn check_value_progress(pool: &Pool, donor: &ValueDonor, installed: usize) {
    let cut = donor.enrollment.cut;
    let full = selector(cut);
    let fence = pool.tablet_fence_state(T).unwrap();
    assert_eq!(fence.role, TabletRole::Secondary);
    assert_eq!(fence.installed_epoch, E);
    assert_eq!(fence.fenced_epoch, E);
    assert_eq!(fence.durable_seq, cut);
    assert_eq!(fence.committed_seq, cut);
    assert_eq!(fence.checkpoint_cut_seq, cut);
    assert_eq!(fence.max_local_by_slot, donor.enrollment.max_local_by_slot);
    assert_eq!(
        pool.export_portable_retry_ledger(T).unwrap(),
        donor.enrollment.retry_ledger
    );
    assert_eq!(pool.l1_parts(T).unwrap().len(), installed);

    let coverage = pool.tablet_coverage(T).unwrap();
    assert_eq!(coverage.epoch, E);
    assert_eq!(coverage.committed_seq, cut);
    assert_eq!(coverage.is_fully_caught_up(), installed == 3);
    if installed == 3 {
        assert_eq!(cursor(pool), None);
        assert!(coverage.pending_seq_ranges().is_empty());
        assert!(coverage.pending_time_ranges().is_empty());
        assert_eq!(coverage.covered_seqs(), &[full.seq_range]);
        assert_eq!(coverage.covered_time_ranges(), &[ALL]);
        pool.prepare_slice_export(&full).unwrap();
    } else {
        let (ts, seq) = match installed {
            1 => (150, 3),
            2 => (300, 1),
            _ => unreachable!(),
        };
        assert_eq!(
            cursor(pool),
            Some(BackfillCursor {
                window: ALL,
                after: (S, donor.series_id, ts, E.0, seq),
            })
        );
        assert_eq!(coverage.pending_seq_ranges(), &[full.seq_range]);
        assert_eq!(coverage.pending_time_ranges(), &[ALL]);
        assert!(coverage.covered_seqs().is_empty());
        assert!(coverage.covered_time_ranges().is_empty());
        assert!(matches!(
            pool.prepare_slice_export(&full),
            Err(ContractError::CoverageGap(_))
        ));
    }
}

fn assert_value_bit_exact(actual: &SampleValue, expected: &SampleValue) {
    match (actual, expected) {
        (SampleValue::Float(a), SampleValue::Float(b)) => {
            assert_eq!(a.to_bits(), b.to_bits());
        }
        (SampleValue::Histogram(a), SampleValue::Histogram(b)) => {
            assert_eq!(a, b);
            assert_eq!(a.sum.to_bits(), b.sum.to_bits());
            assert_eq!(a.zero_threshold.to_bits(), b.zero_threshold.to_bits());
            assert_eq!(a.is_stale(), b.is_stale());
            assert_eq!(a.buckets(), b.buckets());
        }
        _ => panic!("sample value kind mismatch: actual={actual:?}, expected={expected:?}"),
    }
}

fn assert_sample_bit_exact(actual: &TimedSample, expected: &TimedSample) {
    assert_eq!(actual.series_id, expected.series_id);
    assert_eq!(actual.timestamp_ms, expected.timestamp_ms);
    assert_eq!(actual.start_timestamp_ms, expected.start_timestamp_ms);
    assert_eq!(actual.origin, expected.origin);
    assert_value_bit_exact(&actual.value, &expected.value);
}

fn assert_rows_bit_exact(actual: &Rows, expected: &Rows) {
    assert_eq!(actual.def, expected.def);
    assert_eq!(actual.exemplars, expected.exemplars);
    assert_eq!(actual.samples.len(), expected.samples.len());
    for (a, b) in actual.samples.iter().zip(&expected.samples) {
        assert_sample_bit_exact(a, b);
    }
}

fn assert_exp_sample(sample: &TimedSample, series_id: SeriesId) {
    assert_eq!(sample.series_id, series_id);
    assert_eq!(sample.timestamp_ms, 200);
    assert_eq!(sample.start_timestamp_ms, 50);
    assert_eq!(sample.origin, OriginSeq::new(E, TabletSeq(1), 0));
    let SampleValue::Histogram(h) = &sample.value else {
        panic!("expected exponential histogram, got {:?}", sample.value);
    };
    assert_eq!(h.as_ref(), &exp_histogram());
    assert!(!h.is_stale());
    assert_eq!(h.schema, 0);
    assert_eq!(h.zero_threshold.to_bits(), 0.125_f64.to_bits());
    assert_eq!(h.sum.to_bits(), 3.5_f64.to_bits());
    assert_eq!(h.reset_hint, ResetHint::No);
    assert_eq!(h.count(), 5.0);
    assert_eq!(h.zero_count(), 1.0);
    assert_eq!(h.buckets(), exp_buckets());
}

fn assert_custom_sample(sample: &TimedSample, series_id: SeriesId) {
    assert_eq!(sample.series_id, series_id);
    assert_eq!(sample.timestamp_ms, 300);
    assert_eq!(sample.start_timestamp_ms, -75);
    assert_eq!(sample.origin, OriginSeq::new(E, TabletSeq(1), 0));
    let SampleValue::Histogram(h) = &sample.value else {
        panic!("expected custom-bucket histogram, got {:?}", sample.value);
    };
    assert_eq!(h.as_ref(), &custom_histogram());
    assert!(!h.is_stale());
    assert_eq!(h.schema, CUSTOM_BUCKETS_SCHEMA);
    assert_eq!(h.zero_threshold.to_bits(), 0.0_f64.to_bits());
    assert_eq!(h.sum.to_bits(), 9.25_f64.to_bits());
    assert_eq!(h.reset_hint, ResetHint::Yes);
    assert_eq!(h.count(), 3.5);
    assert_eq!(h.zero_count(), 0.0);
    assert_eq!(h.buckets(), custom_buckets());
}

fn assert_stale_hist_sample(sample: &TimedSample, series_id: SeriesId) {
    assert_eq!(sample.series_id, series_id);
    assert_eq!(sample.timestamp_ms, 300);
    assert_eq!(sample.start_timestamp_ms, 120);
    assert_eq!(sample.origin, OriginSeq::new(E, TabletSeq(2), 0));
    let SampleValue::Histogram(h) = &sample.value else {
        panic!("expected stale histogram, got {:?}", sample.value);
    };
    assert_eq!(h.as_ref(), &stale_histogram());
    assert!(h.is_stale());
    assert_eq!(h.sum.to_bits(), STALE_NAN_BITS);
    assert!(h.buckets().is_empty());
}

fn assert_stale_float_sample(sample: &TimedSample, series_id: SeriesId) {
    assert_eq!(sample.series_id, series_id);
    assert_eq!(sample.timestamp_ms, 400);
    assert_eq!(sample.start_timestamp_ms, 250);
    assert_eq!(sample.origin, OriginSeq::new(E, TabletSeq(2), 0));
    let &SampleValue::Float(v) = &sample.value else {
        panic!("expected stale float, got {:?}", sample.value);
    };
    assert!(v.is_nan());
    assert_eq!(v.to_bits(), STALE_NAN_BITS);
}

fn assert_all_watermarks(pool: &Pool, series_id: SeriesId, w1: &Rows, w2: &Rows, w3: &Rows) {
    let at_seq1 = read(pool, ReadWatermark::new(E, TabletSeq(1)));
    assert_rows_bit_exact(&at_seq1, w1);
    assert!(at_seq1.exemplars.is_empty());
    assert_eq!(at_seq1.samples.len(), 2);
    assert_exp_sample(&at_seq1.samples[0], series_id);
    assert_custom_sample(&at_seq1.samples[1], series_id);

    let at_seq2 = read(pool, ReadWatermark::new(E, TabletSeq(2)));
    assert_rows_bit_exact(&at_seq2, w2);
    assert!(at_seq2.exemplars.is_empty());
    assert_eq!(at_seq2.samples.len(), 3);
    assert_exp_sample(&at_seq2.samples[0], series_id);
    assert_stale_hist_sample(&at_seq2.samples[1], series_id);
    assert_stale_float_sample(&at_seq2.samples[2], series_id);

    let at_cut = read(pool, ReadWatermark::new(E, TabletSeq(3)));
    assert_rows_bit_exact(&at_cut, w3);
    assert!(at_cut.exemplars.is_empty());
    assert_eq!(at_cut.samples.len(), 5);
    assert_eq!(at_cut.samples[0].series_id, series_id);
    assert_eq!(at_cut.samples[0].timestamp_ms, 100);
    assert_eq!(at_cut.samples[0].start_timestamp_ms, 25);
    assert_eq!(at_cut.samples[0].origin, OriginSeq::new(E, TabletSeq(3), 0));
    assert_value_bit_exact(&at_cut.samples[0].value, &SampleValue::Float(42.5));

    assert_eq!(at_cut.samples[1].series_id, series_id);
    assert_eq!(at_cut.samples[1].timestamp_ms, 150);
    assert_eq!(at_cut.samples[1].start_timestamp_ms, -10);
    assert_eq!(at_cut.samples[1].origin, OriginSeq::new(E, TabletSeq(3), 0));
    let &SampleValue::Float(neg_zero) = &at_cut.samples[1].value else {
        panic!(
            "expected signed-zero float, got {:?}",
            at_cut.samples[1].value
        );
    };
    assert_eq!(neg_zero.to_bits(), (-0.0_f64).to_bits());
    assert_ne!(neg_zero.to_bits(), 0.0_f64.to_bits());

    assert_exp_sample(&at_cut.samples[2], series_id);
    assert_stale_hist_sample(&at_cut.samples[3], series_id);
    assert_stale_float_sample(&at_cut.samples[4], series_id);
}

#[test]
fn archived_histograms_starts_and_stale_samples_match_native_after_reopen() {
    let donor = ValueDonor::new();
    let full = selector(donor.enrollment.cut);
    let native_root = tempdir().unwrap();
    let repair_root = tempdir().unwrap();
    let mut native = donor.enroll(&native_root);
    let mut repaired = donor.enroll(&repair_root);
    let reader = donor.reader();
    let mut pages = donor
        .pool
        .prepare_archived_slice_export(&full)
        .unwrap()
        .paged(3, 2, BYTES, BUDGET, BYTES)
        .start(
            &donor.receipts,
            reader.clone(),
            6,
            BYTES,
            TOTAL_ARCHIVE,
            BYTES,
        );

    for number in 1..=3 {
        let after = cursor(&native);
        let previous = cursor(&repaired);
        assert_eq!(after, previous);
        let (header, chunks, more) = donor
            .pool
            .prepare_slice_export(&full)
            .unwrap()
            .run_page(2, BYTES, after.map(|c| c.after))
            .unwrap();
        let bytes = encode_logical_slice(&header, &chunks);
        let (header, chunks) = decode_logical_slice(&bytes).unwrap();
        assert_eq!(header.selector, full);
        assert_eq!(header.retry_ledger_entries, donor.enrollment.retry_ledger);

        let page = pages.next_page(previous).unwrap();
        assert_eq!(page.previous, previous);
        assert_eq!(page.more, more);
        assert_eq!(more, number < 3);
        assert_eq!(pages.is_complete(), !more);
        assert_eq!(page.rows, 2);

        let repair = page.repair;
        assert_eq!(encode_logical_slice(&repair.header, &repair.chunks), bytes);
        assert_eq!(repair.full_bytes, bytes.len());
        match number {
            1 => {
                assert_eq!(reader.gets.load(Ordering::Relaxed), 0);
                assert!(repair.reused_part_ids.is_empty());
                assert_eq!(repair.archive_bytes, 0);
                assert_eq!(repair.saved_bytes, 0);
                assert_eq!(repair.hot_bytes, bytes.len());
            }
            2 => {
                assert_eq!(reader.gets.load(Ordering::Relaxed), 1);
                assert_eq!(repair.reused_part_ids, [donor.hist_part_id]);
                assert_eq!(repair.archive_bytes, donor.hist_receipt.bytes());
                assert!(repair.saved_bytes > 0);
                assert_eq!(repair.hot_bytes + repair.saved_bytes, repair.full_bytes);
            }
            3 => {
                assert_eq!(reader.gets.load(Ordering::Relaxed), 2);
                assert_eq!(repair.reused_part_ids, [donor.stale_part_id]);
                assert_eq!(repair.archive_bytes, donor.stale_receipt.bytes());
                assert!(repair.saved_bytes > 0);
                assert_eq!(repair.hot_bytes + repair.saved_bytes, repair.full_bytes);
            }
            _ => unreachable!(),
        }

        let milestone = publish(&mut native, &header, &chunks, after, more).unwrap();
        assert_eq!(milestone.fully_caught_up, !more);
        assert_eq!(milestone.committed_seq, donor.enrollment.cut);
        assert_eq!(
            publish(
                &mut repaired,
                &repair.header,
                &repair.chunks,
                previous,
                page.more,
            )
            .unwrap(),
            milestone
        );
        native = reopen(native, &native_root);
        repaired = reopen(repaired, &repair_root);
        check_value_progress(&native, &donor, number);
        check_value_progress(&repaired, &donor, number);
        assert_eq!(cursor(&repaired), page.next);
        let coverage = repaired.tablet_coverage(T).unwrap();
        assert_eq!(native.tablet_coverage(T).unwrap(), coverage);
        assert_eq!(
            milestone.remaining_pending_time_ranges,
            coverage.pending_time_ranges()
        );
    }
    drop(pages);

    let export = |pool: &Pool| {
        let (header, chunks) = pool.export_logical_slice(&full).unwrap();
        encode_logical_slice(&header, &chunks)
    };
    let donor_slice = export(&donor.pool);
    assert_eq!(export(&native), donor_slice);
    assert_eq!(export(&repaired), donor_slice);

    let series_id = donor.series_id;
    let w1 = read(&donor.pool, ReadWatermark::new(E, TabletSeq(1)));
    let w2 = read(&donor.pool, ReadWatermark::new(E, TabletSeq(2)));
    let w3 = read(&donor.pool, ReadWatermark::new(E, TabletSeq(3)));
    assert_all_watermarks(&donor.pool, series_id, &w1, &w2, &w3);

    drop(donor);
    native = reopen(native, &native_root);
    repaired = reopen(repaired, &repair_root);
    assert_eq!(
        native.tablet_coverage(T).unwrap(),
        repaired.tablet_coverage(T).unwrap()
    );
    assert_eq!(
        native.tablet_fence_state(T).unwrap(),
        repaired.tablet_fence_state(T).unwrap()
    );
    assert_eq!(export(&native), donor_slice);
    assert_eq!(export(&repaired), donor_slice);
    assert_all_watermarks(&native, series_id, &w1, &w2, &w3);
    assert_all_watermarks(&repaired, series_id, &w1, &w2, &w3);
}

#[test]
fn corrupt_missing_or_tampered_archived_histogram_page_never_advances_cursor() {
    let donor = ValueDonor::new();
    let root = tempdir().unwrap();
    let mut target = donor.enroll(&root);
    let start = |reader: Reader| {
        donor
            .pool
            .prepare_archived_slice_export(&selector(donor.enrollment.cut))
            .unwrap()
            .paged(3, 2, BYTES, BUDGET, BYTES)
            .start(&donor.receipts, reader, 6, BYTES, TOTAL_ARCHIVE, BYTES)
    };

    // Install page 1 (hot floats) and persist its prefix cursor across reopen.
    let reader = donor.reader();
    let mut pages = start(reader.clone());
    let first = pages.next_page(cursor(&target)).unwrap();
    assert_eq!(reader.gets.load(Ordering::Relaxed), 0);
    assert!(first.more);
    let milestone = publish(
        &mut target,
        &first.repair.header,
        &first.repair.chunks,
        first.previous,
        first.more,
    )
    .unwrap();
    assert!(!milestone.fully_caught_up);
    drop(pages);
    target = reopen(target, &root);
    check_value_progress(&target, &donor, 1);
    let before = state(&target);
    let previous = cursor(&target);
    assert_eq!(first.next, previous);

    // Corrupt archived histogram object (same length, bad digest) must fail
    // without advancing the installed prefix, and cannot be revived in place.
    let hist_object = donor.objects.path().join(donor.hist_receipt.object_name());
    let hist_original = fs::read(&hist_object).unwrap();
    let mut hist_corrupt = hist_original.clone();
    *hist_corrupt.last_mut().unwrap() ^= 0xff;
    fs::write(&hist_object, &hist_corrupt).unwrap();
    let reader = donor.reader();
    let mut pages = start(reader.clone());
    assert_eq!(pages.next_page(None).unwrap().next, previous);
    assert_eq!(reader.gets.load(Ordering::Relaxed), 0);
    assert!(matches!(
        pages.next_page(previous),
        Err(ContractError::CorruptFormat(_))
    ));
    assert_eq!(reader.gets.load(Ordering::Relaxed), 1);
    assert!(!pages.is_complete());
    fs::write(&hist_object, &hist_original).unwrap();
    assert!(matches!(
        pages.next_page(previous),
        Err(ContractError::InvalidArgument(_))
    ));
    drop(pages);
    assert_eq!(state(&target), before);
    assert_eq!(cursor(&target), previous);

    // Missing archived histogram object must also leave the prefix intact.
    let moved = donor.objects.path().join("missing-histogram");
    fs::rename(&hist_object, &moved).unwrap();
    let reader = donor.reader();
    let mut pages = start(reader.clone());
    assert_eq!(pages.next_page(None).unwrap().next, previous);
    assert!(matches!(
        pages.next_page(previous),
        Err(ContractError::StorageIo(_))
    ));
    assert_eq!(reader.gets.load(Ordering::Relaxed), 0);
    assert!(!pages.is_complete());
    drop(pages);
    fs::rename(moved, &hist_object).unwrap();
    assert_eq!(state(&target), before);
    assert_eq!(cursor(&target), previous);

    // Tampering with start_timestamp_ms, histogram bucket/sum or custom bounds
    // on a reconstructed page must fail verification and preserve the prefix.
    let reader = donor.reader();
    let mut pages = start(reader.clone());
    assert_eq!(pages.next_page(None).unwrap().next, previous);
    let second = pages.next_page(previous).unwrap();
    assert_eq!(reader.gets.load(Ordering::Relaxed), 1);
    assert_eq!(second.repair.reused_part_ids, [donor.hist_part_id]);
    assert!(second.more);

    let mut bad_start = second.repair.chunks.clone();
    bad_start[0].samples[0].start_timestamp_ms += 1;

    let mut bad_exp = second.repair.chunks.clone();
    let SampleValue::Histogram(h) = &mut bad_exp[0].samples[0].value else {
        panic!("expected exponential histogram");
    };
    let exp = Arc::make_mut(h);
    exp.sum += 1.0;
    let HistogramCounts::Integer {
        positive_deltas, ..
    } = &mut exp.counts
    else {
        panic!("expected integer histogram counts");
    };
    positive_deltas[0] += 1;

    let mut bad_custom = second.repair.chunks.clone();
    let SampleValue::Histogram(h) = &mut bad_custom[0].samples[1].value else {
        panic!("expected custom-bucket histogram");
    };
    Arc::make_mut(h).custom_values[0] += 0.125;

    for tampered in [bad_start, bad_exp, bad_custom] {
        let writer = target.slice_part_writer(T, E, &tampered).unwrap();
        assert!(matches!(
            writer.write_backfill_page(&second.repair.header, &tampered, previous, second.more),
            Err(ContractError::SliceIntegrityMismatch(_))
        ));
        assert_eq!(state(&target), before);
        assert_eq!(cursor(&target), previous);
    }

    target = reopen(target, &root);
    assert_eq!(state(&target), before);
    check_value_progress(&target, &donor, 1);

    // Install authentic page 2, then verify corrupting the stale-sample object
    // or altering a single NaN bit on page 3 cannot complete coverage.
    let milestone = publish(
        &mut target,
        &second.repair.header,
        &second.repair.chunks,
        second.previous,
        second.more,
    )
    .unwrap();
    assert!(!milestone.fully_caught_up);
    target = reopen(target, &root);
    check_value_progress(&target, &donor, 2);
    let after_second = state(&target);
    let cursor_after_second = cursor(&target);
    assert_eq!(second.next, cursor_after_second);

    let stale_object = donor.objects.path().join(donor.stale_receipt.object_name());
    let stale_original = fs::read(&stale_object).unwrap();
    let mut stale_corrupt = stale_original.clone();
    *stale_corrupt.last_mut().unwrap() ^= 0xff;
    fs::write(&stale_object, &stale_corrupt).unwrap();
    assert!(matches!(
        pages.next_page(cursor_after_second),
        Err(ContractError::CorruptFormat(_))
    ));
    assert_eq!(reader.gets.load(Ordering::Relaxed), 2);
    drop(pages);
    fs::write(&stale_object, &stale_original).unwrap();
    assert_eq!(state(&target), after_second);
    assert_eq!(cursor(&target), cursor_after_second);

    let reader = donor.reader();
    let mut pages = start(reader.clone());
    assert_eq!(pages.next_page(None).unwrap().next, previous);
    assert_eq!(pages.next_page(previous).unwrap().next, cursor_after_second);
    let third = pages.next_page(cursor_after_second).unwrap();
    assert_eq!(reader.gets.load(Ordering::Relaxed), 2);
    assert_eq!(third.repair.reused_part_ids, [donor.stale_part_id]);
    assert!(!third.more);
    drop(pages);

    let alt_nan = f64::from_bits(STALE_NAN_BITS ^ 1);
    assert!(alt_nan.is_nan());
    assert_ne!(alt_nan.to_bits(), STALE_NAN_BITS);

    let mut bad_stale_hist = third.repair.chunks.clone();
    let SampleValue::Histogram(h) = &mut bad_stale_hist[0].samples[0].value else {
        panic!("expected stale histogram");
    };
    Arc::make_mut(h).sum = alt_nan;

    let mut bad_stale_float = third.repair.chunks.clone();
    bad_stale_float[0].samples[1].value = SampleValue::Float(alt_nan);

    for tampered in [bad_stale_hist, bad_stale_float] {
        let writer = target.slice_part_writer(T, E, &tampered).unwrap();
        assert!(matches!(
            writer.write_backfill_page(
                &third.repair.header,
                &tampered,
                cursor_after_second,
                third.more,
            ),
            Err(ContractError::SliceIntegrityMismatch(_))
        ));
        assert_eq!(state(&target), after_second);
        assert_eq!(cursor(&target), cursor_after_second);
    }

    target = reopen(target, &root);
    assert_eq!(state(&target), after_second);
    check_value_progress(&target, &donor, 2);
}
