// SPDX-License-Identifier: Apache-2.0
//! Close both stores after installing the hot scalar and archived histogram
//! prefix pages, discard every exporter, receipt, cursor and handle, and resume
//! the final archived stale-sample page from retained native bytes and the two
//! real archived objects.

use super::*;
use hourwing_tablet_contract::SingleScopePartMeta;
use hourwing_tablet_store::{
    encode_l1_part_bytes_with_exemplars, l1_part_filename, L1PartBuildParams,
};
use std::sync::Mutex;

#[path = "resume/omitted_object.rs"]
mod omitted_object;

const CUT: TabletSeq = TabletSeq(3);
const FROM: NodeId = NodeId(1);
const RESUME_ARCHIVE: ArchiveBudget = ArchiveBudget {
    parts: 4,
    bytes: BYTES,
};

#[derive(Clone, Debug, PartialEq, Eq)]
struct ObjectGet {
    object_name: String,
    bytes: usize,
    ok: bool,
}

#[derive(Clone)]
struct TrackedObjects {
    objects: DirectoryObjects,
    gets: Arc<Mutex<Vec<ObjectGet>>>,
    on_get_count: Option<(usize, Arc<dyn Fn() + Send + Sync>)>,
}

impl TrackedObjects {
    fn open(objects: &TempDir) -> Self {
        Self {
            objects: DirectoryObjects::open(objects.path()).unwrap(),
            gets: Arc::default(),
            on_get_count: None,
        }
    }

    fn after_nth_get(mut self, count: usize, hook: impl Fn() + Send + Sync + 'static) -> Self {
        self.on_get_count = Some((count, Arc::new(hook)));
        self
    }

    fn clear(&self) {
        self.gets.lock().unwrap().clear();
    }

    fn snapshot(&self) -> Vec<ObjectGet> {
        self.gets.lock().unwrap().clone()
    }
}

impl PartObjects for TrackedObjects {
    fn put_if_absent(&self, _: &ArchivedPart, _: &[u8]) -> io::Result<()> {
        panic!("archived page resume attempted to publish an object")
    }

    fn get(&self, part: &ArchivedPart, dst: &mut [u8]) -> io::Result<()> {
        let result = self.objects.get(part, dst);
        let len = {
            let mut gets = self.gets.lock().unwrap();
            gets.push(ObjectGet {
                object_name: part.object_name(),
                bytes: part.bytes(),
                ok: result.is_ok(),
            });
            gets.len()
        };
        if let Some((trigger, hook)) = &self.on_get_count {
            if len == *trigger {
                hook();
            }
        }
        result
    }
}

struct InterruptedValues {
    source: TempDir,
    target: TempDir,
    objects: TempDir,
    confirmed: Vec<Vec<u8>>,
}

impl InterruptedValues {
    fn stop(donor: ValueDonor) -> Self {
        let target_root = tempdir().unwrap();
        let mut target = donor.enroll(&target_root);
        let mut pages = donor
            .pool
            .prepare_archived_slice_export(&selector(CUT))
            .unwrap()
            .paged(3, 2, BYTES, BUDGET, BYTES)
            .start(
                &donor.receipts,
                DirectoryObjects::open(donor.objects.path()).unwrap(),
                6,
                BYTES,
                TOTAL_ARCHIVE,
                BYTES,
            );
        let mut confirmed = Vec::new();
        for number in 1..=2 {
            let page = pages.next_page(cursor(&target)).unwrap();
            assert!(page.more);
            assert_eq!(page.rows, 2);
            let repair = page.repair;
            if number == 1 {
                assert!(repair.reused_part_ids.is_empty());
                assert_eq!(repair.archive_bytes, 0);
                assert_eq!(repair.saved_bytes, 0);
                assert_eq!(repair.hot_bytes, repair.full_bytes);
            } else {
                assert_eq!(repair.reused_part_ids, [donor.hist_part_id]);
                assert_eq!(repair.archive_bytes, donor.hist_receipt.bytes());
                assert!(repair.saved_bytes > 0);
                assert_eq!(repair.hot_bytes + repair.saved_bytes, repair.full_bytes);
            }
            let milestone = publish(
                &mut target,
                &repair.header,
                &repair.chunks,
                page.previous,
                page.more,
            )
            .unwrap();
            assert!(!milestone.fully_caught_up);
            assert_eq!(milestone.committed_seq, CUT);
            assert_eq!(cursor(&target), page.next);
            check_value_progress(&target, &donor, number);
            confirmed.push(encode_logical_slice(&repair.header, &repair.chunks));
        }
        drop(pages);
        // Close both pools and discard every receipt, enrollment, and handle.
        drop((
            donor.pool,
            donor.receipts,
            donor.hist_receipt,
            donor.stale_receipt,
            donor.enrollment,
            target,
        ));
        Self {
            source: donor._root,
            target: target_root,
            objects: donor.objects,
            confirmed,
        }
    }

    fn open_both(&self) -> (Pool, Pool, TrackedObjects) {
        (
            open(&self.source),
            open(&self.target),
            TrackedObjects::open(&self.objects),
        )
    }
}

fn part_size(pool: &Pool, id: u64) -> usize {
    fs::metadata(pool.root().join(l1_part_filename(id)))
        .unwrap()
        .len() as usize
}

fn reopened_parts(source: &Pool) -> (SingleScopePartMeta, SingleScopePartMeta) {
    let mut parts = source.l1_parts(T).unwrap();
    assert_eq!(parts.len(), 2);
    let stale = parts.pop().unwrap();
    let hist = parts.pop().unwrap();
    assert_eq!(hist.min_origin, OriginSeq::new(E, TabletSeq(1), 0));
    assert_eq!(hist.max_origin, OriginSeq::new(E, TabletSeq(1), 0));
    assert_eq!(hist.sample_count, 2);
    assert_eq!(hist.exemplar_count, 0);
    assert_eq!(stale.min_origin, OriginSeq::new(E, TabletSeq(2), 0));
    assert_eq!(stale.max_origin, OriginSeq::new(E, TabletSeq(2), 0));
    assert_eq!(stale.sample_count, 2);
    assert_eq!(stale.exemplar_count, 0);
    (hist, stale)
}

fn recover_object_identities(
    source: &Pool,
    objects: &TempDir,
    hist: &SingleScopePartMeta,
    stale: &SingleScopePartMeta,
) -> (String, usize, String, usize) {
    let tier =
        ColdTier::start_with_cache_stats(DirectoryObjects::open(objects.path()).unwrap(), BYTES, 0)
            .unwrap()
            .with_object_stats();
    let hist_receipt = tier.recover_receipt(source.root(), hist).unwrap();
    let stale_receipt = tier.recover_receipt(source.root(), stale).unwrap();
    let hist_size = part_size(source, hist.part_id);
    let stale_size = part_size(source, stale.part_id);
    assert_eq!(hist_receipt.bytes(), hist_size);
    assert_eq!(stale_receipt.bytes(), stale_size);

    let obj_stats = tier.object_stats().unwrap();
    assert_eq!(obj_stats.recovery_receipts, 2);
    assert_eq!(obj_stats.recovery_gets.attempts, 2);
    assert_eq!(obj_stats.recovery_gets.successes, 2);
    assert_eq!(obj_stats.recovery_gets.io_failures, 0);
    assert_eq!(obj_stats.recovery_gets.verify_failures, 0);
    assert_eq!(
        obj_stats.recovery_verified_bytes,
        (hist_size + stale_size) as u64
    );
    assert_eq!(obj_stats.archive_puts.attempts, 0);
    assert_eq!(obj_stats.archive_gets.attempts, 0);

    let cache_stats = tier.cache_stats().unwrap();
    assert_eq!(cache_stats.object_gets, 0);
    assert_eq!(cache_stats.fetched_bytes, 0);

    let identities = (
        hist_receipt.object_name(),
        hist_size,
        stale_receipt.object_name(),
        stale_size,
    );
    // Drop the tier and both recovered receipts so resume cannot reuse them.
    drop((hist_receipt, stale_receipt, tier));
    identities
}

fn assert_recovery_gets(
    gets: &[ObjectGet],
    hist_name: &str,
    hist_size: usize,
    stale_name: &str,
    stale_size: usize,
) {
    assert_eq!(gets.len(), 2);
    let hist = ObjectGet {
        object_name: hist_name.to_owned(),
        bytes: hist_size,
        ok: true,
    };
    let stale = ObjectGet {
        object_name: stale_name.to_owned(),
        bytes: stale_size,
        ok: true,
    };
    match hist_size.cmp(&stale_size) {
        std::cmp::Ordering::Less => assert_eq!(gets, [hist, stale]),
        std::cmp::Ordering::Greater => assert_eq!(gets, [stale, hist]),
        std::cmp::Ordering::Equal => {
            assert!(gets == [hist.clone(), stale.clone()] || gets == [stale, hist]);
        }
    }
}

fn assert_recovery_stopped_on_stale(
    gets: &[ObjectGet],
    hist_name: &str,
    hist_size: usize,
    stale_name: &str,
    stale_size: usize,
    stale_get_ok: bool,
) {
    let hist = ObjectGet {
        object_name: hist_name.to_owned(),
        bytes: hist_size,
        ok: true,
    };
    let stale = ObjectGet {
        object_name: stale_name.to_owned(),
        bytes: stale_size,
        ok: stale_get_ok,
    };
    match hist_size.cmp(&stale_size) {
        std::cmp::Ordering::Less => assert_eq!(gets, [hist, stale]),
        std::cmp::Ordering::Greater => assert_eq!(gets, [stale]),
        std::cmp::Ordering::Equal => {
            assert!(gets == [stale.clone()] || gets == [hist, stale]);
        }
    }
}

fn check_reopened_progress(
    pool: &Pool,
    enrollment: &Enrollment,
    series_id: SeriesId,
    installed: usize,
) {
    let full = selector(enrollment.cut);
    let fence = pool.tablet_fence_state(T).unwrap();
    assert_eq!(fence.role, TabletRole::Secondary);
    assert_eq!(fence.installed_epoch, E);
    assert_eq!(fence.fenced_epoch, E);
    assert_eq!(fence.durable_seq, enrollment.cut);
    assert_eq!(fence.committed_seq, enrollment.cut);
    assert_eq!(fence.checkpoint_cut_seq, enrollment.cut);
    assert_eq!(fence.max_local_by_slot, enrollment.max_local_by_slot);
    assert_eq!(
        pool.export_portable_retry_ledger(T).unwrap(),
        enrollment.retry_ledger
    );
    assert_eq!(pool.l1_parts(T).unwrap().len(), installed);

    let coverage = pool.tablet_coverage(T).unwrap();
    assert_eq!(coverage.epoch, E);
    assert_eq!(coverage.committed_seq, enrollment.cut);
    assert_eq!(coverage.is_fully_caught_up(), installed == 3);
    if installed == 3 {
        assert_eq!(cursor(pool), None);
        assert!(coverage.pending_seq_ranges().is_empty());
        assert!(coverage.pending_time_ranges().is_empty());
        assert_eq!(coverage.covered_seqs(), &[full.seq_range]);
        assert_eq!(coverage.covered_time_ranges(), &[ALL]);
        pool.prepare_slice_export(&full).unwrap();
    } else {
        assert_eq!(installed, 2);
        assert_eq!(
            cursor(pool),
            Some(BackfillCursor {
                window: ALL,
                after: (S, series_id, 300, E.0, 1),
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

fn assert_uncommitted_tail_hidden(pool: &Pool, series_id: SeriesId, w3: &Rows) {
    let view = pool
        .open_read_view(T, S, ReadWatermark::new(E, TabletSeq(4)))
        .unwrap();
    assert_eq!(view.watermark(), ReadWatermark::new(E, CUT));
    let [def]: [SeriesDef; 1] = view.visible_series().try_into().unwrap();
    assert_eq!(def.series_id, series_id);
    let rows = Rows {
        def,
        samples: view.query_series_samples(series_id, ALL).unwrap(),
        exemplars: view.query_series_exemplars(series_id, ALL).unwrap(),
    };
    assert_rows_bit_exact(&rows, w3);
}

#[test]
fn reopen_both_after_histogram_prefix_and_resume_stale_page() {
    let case = InterruptedValues::stop(ValueDonor::new());
    let full = selector(CUT);

    let (source, mut target, tracked) = case.open_both();
    let (hist, stale) = reopened_parts(&source);
    let (hist_name, hist_size, stale_name, stale_size) =
        recover_object_identities(&source, &case.objects, &hist, &stale);

    let source_fence = source.tablet_fence_state(T).unwrap();
    assert_eq!(source_fence.durable_seq, TabletSeq(4));
    assert_eq!(source_fence.committed_seq, CUT);
    let enrollment = source.export_enrollment(T, E).unwrap();
    assert_eq!(enrollment.cut, CUT);
    assert_eq!(enrollment.retry_ledger.len(), 3);

    let w1 = read(&source, ReadWatermark::new(E, TabletSeq(1)));
    let w2 = read(&source, ReadWatermark::new(E, TabletSeq(2)));
    let w3 = read(&source, ReadWatermark::new(E, CUT));
    let series_id = w3.def.series_id;
    assert_all_watermarks(&source, series_id, &w1, &w2, &w3);
    assert_uncommitted_tail_hidden(&source, series_id, &w3);
    check_reopened_progress(&target, &enrollment, series_id, 2);

    let previous = cursor(&target).unwrap();
    let before = state(&target);
    let resume = source
        .prepare_archived_page_resume(&full, FROM, &target, &case.confirmed)
        .unwrap();
    assert!(tracked.snapshot().is_empty());

    let page = resume
        .paged(3, 2, BYTES, BUDGET, BYTES)
        .next_page(
            &[hist.part_id, stale.part_id],
            tracked.clone(),
            8,
            BYTES,
            RESUME_ARCHIVE,
            BYTES,
        )
        .unwrap();
    assert_eq!(state(&target), before);

    // Two uncached recovery GETs precede two uncached reconstruction GETs:
    // page 1 replay is hot (0 GETs), page 2 replay fetches hist, page 3 fetches stale.
    let gets = tracked.snapshot();
    assert_eq!(gets.len(), 4);
    assert_recovery_gets(&gets[..2], &hist_name, hist_size, &stale_name, stale_size);
    assert_eq!(
        gets[2..],
        [
            ObjectGet {
                object_name: hist_name,
                bytes: hist_size,
                ok: true,
            },
            ObjectGet {
                object_name: stale_name,
                bytes: stale_size,
                ok: true,
            },
        ]
    );

    assert_eq!(page.previous, Some(previous));
    assert_eq!(page.next, None);
    assert!(!page.more);
    assert_eq!(page.rows, 2);
    let repair = page.repair;
    assert_eq!(repair.reused_part_ids, [stale.part_id]);
    assert_eq!(repair.archive_bytes, stale_size);
    assert!(repair.saved_bytes > 0);
    assert_eq!(repair.hot_bytes + repair.saved_bytes, repair.full_bytes);

    let (native_header, native_chunks, native_more) = source
        .prepare_slice_export(&full)
        .unwrap()
        .run_page(2, BYTES, Some(previous.after))
        .unwrap();
    assert!(!native_more);
    assert_eq!(
        encode_logical_slice(&repair.header, &repair.chunks),
        encode_logical_slice(&native_header, &native_chunks)
    );

    let milestone = publish(
        &mut target,
        &repair.header,
        &repair.chunks,
        page.previous,
        page.more,
    )
    .unwrap();
    assert_eq!(milestone.committed_seq, CUT);
    assert!(milestone.fully_caught_up);
    assert!(milestone.remaining_pending_time_ranges.is_empty());
    check_reopened_progress(&target, &enrollment, series_id, 3);
    drop((source, target));

    // Close and reopen both pools again; compare every committed watermark,
    // registration, and full logical slice against the same reopened source.
    let (source, target, _) = case.open_both();
    let reopened_enrollment = source.export_enrollment(T, E).unwrap();
    assert_eq!(reopened_enrollment.cut, CUT);
    assert_eq!(reopened_enrollment.retry_ledger, enrollment.retry_ledger);
    assert_eq!(
        reopened_enrollment.max_local_by_slot,
        enrollment.max_local_by_slot
    );
    assert_eq!(
        source.tablet_fence_state(T).unwrap().durable_seq,
        TabletSeq(4)
    );
    check_reopened_progress(&target, &reopened_enrollment, series_id, 3);
    assert!(source
        .prepare_archived_page_resume(&full, FROM, &target, &case.confirmed)
        .is_err());

    let export = |pool: &Pool| {
        let (header, chunks) = pool.export_logical_slice(&full).unwrap();
        encode_logical_slice(&header, &chunks)
    };
    assert_eq!(export(&target), export(&source));

    let sw1 = read(&source, ReadWatermark::new(E, TabletSeq(1)));
    let sw2 = read(&source, ReadWatermark::new(E, TabletSeq(2)));
    let sw3 = read(&source, ReadWatermark::new(E, CUT));
    assert_all_watermarks(&source, series_id, &sw1, &sw2, &sw3);
    assert_all_watermarks(&target, series_id, &sw1, &sw2, &sw3);
    assert_uncommitted_tail_hidden(&source, series_id, &sw3);
    assert_uncommitted_tail_hidden(&target, series_id, &sw3);
}

#[derive(Clone, Copy)]
enum InstalledTamper {
    HotStart,
    HotSignedZero,
    HistStart,
    ExpBuckets,
    CustomBounds,
}

impl InstalledTamper {
    fn part_index(self) -> usize {
        match self {
            Self::HotStart | Self::HotSignedZero => 0,
            Self::HistStart | Self::ExpBuckets | Self::CustomBounds => 1,
        }
    }

    fn apply(self, chunk: &mut LogicalSliceChunk) {
        match self {
            Self::HotStart | Self::HistStart => {
                chunk.samples[0].start_timestamp_ms += 1;
            }
            Self::HotSignedZero => {
                chunk.samples[1].value = SampleValue::Float(0.0);
            }
            Self::ExpBuckets => {
                let SampleValue::Histogram(h) = &mut chunk.samples[0].value else {
                    panic!("expected exponential histogram");
                };
                let exp = Arc::make_mut(h);
                exp.sum += 1.0;
                let HistogramCounts::Integer {
                    count,
                    positive_deltas,
                    ..
                } = &mut exp.counts
                else {
                    panic!("expected integer histogram counts");
                };
                positive_deltas[0] += 1;
                *count += 2;
                exp.validate().unwrap();
            }
            Self::CustomBounds => {
                let SampleValue::Histogram(h) = &mut chunk.samples[1].value else {
                    panic!("expected custom-bucket histogram");
                };
                let custom = Arc::make_mut(h);
                custom.custom_values[0] += 0.125;
                custom.validate().unwrap();
            }
        }
    }
}

#[test]
fn tampered_installed_start_or_histogram_buckets_reject_resume_without_advancing_cursor() {
    for tamper in [
        InstalledTamper::HotStart,
        InstalledTamper::HotSignedZero,
        InstalledTamper::HistStart,
        InstalledTamper::ExpBuckets,
        InstalledTamper::CustomBounds,
    ] {
        let case = InterruptedValues::stop(ValueDonor::new());
        let part_index = tamper.part_index();
        let (before, previous) = {
            let target = open(&case.target);
            let before = state(&target);
            let previous = cursor(&target);
            let meta = target.l1_parts(T).unwrap().remove(part_index);
            let (_, mut chunks) = decode_logical_slice(&case.confirmed[part_index]).unwrap();
            let mut chunk = chunks.remove(0);
            tamper.apply(&mut chunk);
            let (bytes, changed) = encode_l1_part_bytes_with_exemplars(
                L1PartBuildParams {
                    part_id: meta.part_id,
                    level: meta.level,
                    tablet_id: T,
                    scope_id: meta.scope_id,
                    hash_shard: meta.hash_shard,
                    zstd_level: target.config().zstd_level,
                },
                chunk.samples,
                chunk.exemplars,
            )
            .unwrap();
            assert_eq!(changed, meta);
            drop(target);
            fs::write(
                case.target.path().join(l1_part_filename(meta.part_id)),
                bytes,
            )
            .unwrap();
            (before, previous)
        };

        let (source, target, tracked) = case.open_both();
        let (hist, stale) = reopened_parts(&source);
        let (hist_name, hist_size, stale_name, stale_size) =
            recover_object_identities(&source, &case.objects, &hist, &stale);
        assert_eq!(state(&target), before);
        assert_eq!(cursor(&target), previous);

        let result = source
            .prepare_archived_page_resume(&selector(CUT), FROM, &target, &case.confirmed)
            .unwrap()
            .paged(3, 2, BYTES, BUDGET, BYTES)
            .next_page(
                &[hist.part_id, stale.part_id],
                tracked.clone(),
                8,
                BYTES,
                RESUME_ARCHIVE,
                BYTES,
            );
        assert!(matches!(
            result,
            Err(ContractError::InvalidArgument(
                "archived backfill prefix mismatch"
            ))
        ));

        let gets = tracked.snapshot();
        if part_index == 0 {
            // Both recovery GETs succeeded; tampered hot page 1 stopped replay
            // before page 2 or page 3 could issue any reconstruction GET.
            assert_recovery_gets(&gets, &hist_name, hist_size, &stale_name, stale_size);
        } else {
            // Both recovery GETs and page 2's reconstruction GET ran; tampered
            // installed histogram page 2 stopped replay before page 3.
            assert_eq!(gets.len(), 3);
            assert_recovery_gets(&gets[..2], &hist_name, hist_size, &stale_name, stale_size);
            assert_eq!(
                gets[2],
                ObjectGet {
                    object_name: hist_name,
                    bytes: hist_size,
                    ok: true,
                }
            );
        }
        assert_eq!(state(&target), before);
        assert_eq!(cursor(&target), previous);
        let target = reopen(target, &case.target);
        assert_eq!(state(&target), before);
        assert_eq!(cursor(&target), previous);
    }
}

#[test]
fn missing_or_corrupt_later_archive_object_rejects_resume_without_advancing_cursor() {
    let case = InterruptedValues::stop(ValueDonor::new());
    let full = selector(CUT);
    let (source, mut target, tracked) = case.open_both();
    let (hist, stale) = reopened_parts(&source);
    let (hist_name, hist_size, stale_name, stale_size) =
        recover_object_identities(&source, &case.objects, &hist, &stale);
    let before = state(&target);
    let previous = cursor(&target);
    let stale_object = case.objects.path().join(&stale_name);
    let stale_original = fs::read(&stale_object).unwrap();

    // Missing/unknown or duplicate part_ids must fail before any object GET.
    for bad_ids in [
        vec![hist.part_id, stale.part_id + 1],
        vec![hist.part_id, hist.part_id],
    ] {
        tracked.clear();
        assert!(matches!(
            source
                .prepare_archived_page_resume(&full, FROM, &target, &case.confirmed)
                .unwrap()
                .paged(3, 2, BYTES, BUDGET, BYTES)
                .next_page(&bad_ids, tracked.clone(), 8, BYTES, RESUME_ARCHIVE, BYTES),
            Err(ContractError::CorruptFormat(_))
        ));
        assert!(tracked.snapshot().is_empty());
        assert_eq!(state(&target), before);
        assert_eq!(cursor(&target), previous);
    }

    // Missing later archive object fails during receipt recovery with zero
    // reconstruction GETs and preserves the installed prefix.
    let moved = case.objects.path().join("missing-stale");
    fs::rename(&stale_object, &moved).unwrap();
    tracked.clear();
    assert!(matches!(
        source
            .prepare_archived_page_resume(&full, FROM, &target, &case.confirmed)
            .unwrap()
            .paged(3, 2, BYTES, BUDGET, BYTES)
            .next_page(
                &[hist.part_id, stale.part_id],
                tracked.clone(),
                8,
                BYTES,
                RESUME_ARCHIVE,
                BYTES,
            ),
        Err(ContractError::StorageIo(_))
    ));
    assert_recovery_stopped_on_stale(
        &tracked.snapshot(),
        &hist_name,
        hist_size,
        &stale_name,
        stale_size,
        false,
    );
    fs::rename(moved, &stale_object).unwrap();
    assert_eq!(state(&target), before);
    assert_eq!(cursor(&target), previous);

    // Same-length corrupted later archive object fails verification during
    // receipt recovery with zero reconstruction GETs.
    let mut stale_corrupt = stale_original.clone();
    *stale_corrupt.last_mut().unwrap() ^= 0xff;
    fs::write(&stale_object, &stale_corrupt).unwrap();
    tracked.clear();
    assert!(matches!(
        source
            .prepare_archived_page_resume(&full, FROM, &target, &case.confirmed)
            .unwrap()
            .paged(3, 2, BYTES, BUDGET, BYTES)
            .next_page(
                &[hist.part_id, stale.part_id],
                tracked.clone(),
                8,
                BYTES,
                RESUME_ARCHIVE,
                BYTES,
            ),
        Err(ContractError::CorruptFormat(_))
    ));
    assert_recovery_stopped_on_stale(
        &tracked.snapshot(),
        &hist_name,
        hist_size,
        &stale_name,
        stale_size,
        true,
    );
    fs::write(&stale_object, &stale_original).unwrap();
    assert_eq!(state(&target), before);
    assert_eq!(cursor(&target), previous);

    // If the later archive object corrupts after receipt recovery succeeds,
    // page 2 replays normally and page 3 reconstruction rejects the bad body
    // without moving the receiver cursor.
    let corrupt_path = stale_object.clone();
    let corrupt_body = stale_corrupt.clone();
    let corrupt_after_recovery = TrackedObjects::open(&case.objects).after_nth_get(2, move || {
        fs::write(&corrupt_path, &corrupt_body).unwrap();
    });
    assert!(matches!(
        source
            .prepare_archived_page_resume(&full, FROM, &target, &case.confirmed)
            .unwrap()
            .paged(3, 2, BYTES, BUDGET, BYTES)
            .next_page(
                &[hist.part_id, stale.part_id],
                corrupt_after_recovery.clone(),
                8,
                BYTES,
                RESUME_ARCHIVE,
                BYTES,
            ),
        Err(ContractError::CorruptFormat(_))
    ));
    let gets = corrupt_after_recovery.snapshot();
    assert_eq!(gets.len(), 4);
    assert_recovery_gets(&gets[..2], &hist_name, hist_size, &stale_name, stale_size);
    assert_eq!(
        gets[2..],
        [
            ObjectGet {
                object_name: hist_name,
                bytes: hist_size,
                ok: true,
            },
            ObjectGet {
                object_name: stale_name,
                bytes: stale_size,
                ok: true,
            },
        ]
    );
    fs::write(&stale_object, &stale_original).unwrap();
    assert_eq!(state(&target), before);
    assert_eq!(cursor(&target), previous);

    // Reopen receiver to confirm none of the rejected resumes persisted state,
    // then confirm the authentic object still allows clean completion.
    target = reopen(target, &case.target);
    assert_eq!(state(&target), before);
    assert_eq!(cursor(&target), previous);

    tracked.clear();
    let page = source
        .prepare_archived_page_resume(&full, FROM, &target, &case.confirmed)
        .unwrap()
        .paged(3, 2, BYTES, BUDGET, BYTES)
        .next_page(
            &[hist.part_id, stale.part_id],
            tracked.clone(),
            8,
            BYTES,
            RESUME_ARCHIVE,
            BYTES,
        )
        .unwrap();
    assert!(!page.more);
    assert_eq!(tracked.snapshot().len(), 4);
    let milestone = publish(
        &mut target,
        &page.repair.header,
        &page.repair.chunks,
        page.previous,
        page.more,
    )
    .unwrap();
    assert!(milestone.fully_caught_up);
}

// Measure the two-archive native paged path on freshly reopened stores, then
// drop every handle. Resume shares cumulative ceilings across both recovery
// reads, installed prefix verification, page 2 replay, and page 3 suffix.
fn exact_totals(case: &InterruptedValues) -> (usize, usize, ArchiveBudget, usize) {
    let (source, target, tracked) = case.open_both();
    let (hist, stale) = reopened_parts(&source);
    let tier = ColdTier::start(tracked.objects.clone(), BYTES, 0).unwrap();
    let hist_receipt = tier.recover_receipt(source.root(), &hist).unwrap();
    let stale_receipt = tier.recover_receipt(source.root(), &stale).unwrap();
    let recovered_bytes = hist_receipt.bytes() + stale_receipt.bytes();
    let receipts = BTreeMap::from([(hist.part_id, hist_receipt), (stale.part_id, stale_receipt)]);
    let mut baseline = source
        .prepare_archived_slice_export(&selector(CUT))
        .unwrap()
        .paged(3, 2, BYTES, BUDGET, BYTES)
        .start(&receipts, tracked, 6, BYTES, TOTAL_ARCHIVE, BYTES);
    let mut logical = 0usize;
    let mut scan = 2 * recovered_bytes;
    for meta in target.l1_parts(T).unwrap() {
        scan += part_size(&target, meta.part_id);
    }
    let mut previous = None;
    for _ in 0..3 {
        let page = baseline.next_page(previous).unwrap();
        logical += page.repair.full_bytes;
        scan += page.source_l0_bytes + page.source_l1_bytes + page.proof_bytes;
        previous = page.next;
    }
    assert!(baseline.is_complete());
    (
        logical,
        scan,
        ArchiveBudget {
            parts: 4,
            bytes: 2 * recovered_bytes,
        },
        recovered_bytes,
    )
}

#[test]
fn two_archive_resume_enforces_every_cumulative_limit() {
    let case = InterruptedValues::stop(ValueDonor::new());
    let (logical, scan, gets, recovered_bytes) = exact_totals(&case);
    let (source, target, tracked) = case.open_both();
    let (hist, stale) = reopened_parts(&source);
    let (hist_name, hist_size, stale_name, stale_size) =
        recover_object_identities(&source, &case.objects, &hist, &stale);
    let before = state(&target);
    let previous = cursor(&target);
    let resume = |pages, rows, bytes, archive, reads| {
        source
            .prepare_archived_page_resume(&selector(CUT), FROM, &target, &case.confirmed)
            .unwrap()
            .paged(pages, 2, BYTES, BUDGET, BYTES)
            .next_page(
                &[hist.part_id, stale.part_id],
                tracked.clone(),
                rows,
                bytes,
                archive,
                reads,
            )
    };

    for (pages, rows, bytes, archive, reads, expected_recovery, expected_recon) in [
        (2, 8, logical, gets, scan, 0, 0),
        (3, 3, logical, gets, scan, 0, 0),
        (3, 7, logical, gets, scan, 2, 1),
        (3, 8, logical - 1, gets, scan, 2, 1),
        (
            3,
            8,
            logical,
            ArchiveBudget { parts: 1, ..gets },
            scan,
            0,
            0,
        ),
        (
            3,
            8,
            logical,
            ArchiveBudget { parts: 2, ..gets },
            scan,
            2,
            0,
        ),
        (
            3,
            8,
            logical,
            ArchiveBudget { parts: 3, ..gets },
            scan,
            2,
            1,
        ),
        (
            3,
            8,
            logical,
            ArchiveBudget {
                bytes: recovered_bytes - 1,
                ..gets
            },
            scan,
            0,
            0,
        ),
        (
            3,
            8,
            logical,
            ArchiveBudget {
                bytes: gets.bytes - 1,
                ..gets
            },
            scan,
            2,
            1,
        ),
        (3, 8, logical, gets, 2 * recovered_bytes - 1, 0, 0),
        (3, 8, logical, gets, scan - 1, 2, 1),
    ] {
        tracked.clear();
        assert!(matches!(
            resume(pages, rows, bytes, archive, reads),
            Err(ContractError::InvalidArgument(
                "archived repair budget exceeded"
            ))
        ));
        let recorded = tracked.snapshot();
        assert_eq!(recorded.len(), expected_recovery + expected_recon);
        if expected_recovery == 2 {
            assert_recovery_gets(
                &recorded[..2],
                &hist_name,
                hist_size,
                &stale_name,
                stale_size,
            );
        }
        if expected_recon == 1 {
            assert_eq!(
                recorded[2],
                ObjectGet {
                    object_name: hist_name.clone(),
                    bytes: hist_size,
                    ok: true,
                }
            );
        }
        assert_eq!(state(&target), before);
        assert_eq!(cursor(&target), previous);
    }

    tracked.clear();
    let last = resume(3, 8, logical, gets, scan).unwrap();
    assert!(!last.more);
    assert_eq!(last.previous, previous);
    assert_eq!(last.next, None);
    assert_eq!(last.rows, 2);
    assert_eq!(last.repair.reused_part_ids, [stale.part_id]);
    assert_eq!(last.repair.archive_bytes, stale_size);
    let recorded = tracked.snapshot();
    assert_eq!(recorded.len(), 4);
    assert_recovery_gets(
        &recorded[..2],
        &hist_name,
        hist_size,
        &stale_name,
        stale_size,
    );
    assert_eq!(
        recorded[2..],
        [
            ObjectGet {
                object_name: hist_name,
                bytes: hist_size,
                ok: true,
            },
            ObjectGet {
                object_name: stale_name,
                bytes: stale_size,
                ok: true,
            },
        ]
    );
    assert_eq!(state(&target), before);
    let target = reopen(target, &case.target);
    assert_eq!(state(&target), before);
    assert_eq!(cursor(&target), previous);
}
