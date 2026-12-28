// SPDX-License-Identifier: Apache-2.0
//! Close both stores and discard every receipt, page generator and open
//! handle. Only the caller's independently acknowledged native bytes survive.

use super::*;
use hourwing_tablet_store::{
    encode_l1_part_bytes_with_exemplars, l1_part_filename, L1PartBuildParams,
};

const CUT: TabletSeq = TabletSeq(3);
const FROM: NodeId = NodeId(1);
const TOTAL: ArchiveBudget = ArchiveBudget {
    parts: 2,
    bytes: BYTES,
};

struct Interrupted {
    source: TempDir,
    target: TempDir,
    objects: TempDir,
    confirmed: Vec<Vec<u8>>,
}

impl Interrupted {
    fn stop(donor: Donor, count: usize) -> Self {
        let root = tempdir().unwrap();
        let mut target = donor.enroll(&root);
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
                BUDGET,
                BYTES,
            );
        let mut confirmed = Vec::new();
        for _ in 0..count {
            let page = pages.next_page(cursor(&target)).unwrap();
            assert!(page.more);
            let repair = page.repair;
            publish(
                &mut target,
                &repair.header,
                &repair.chunks,
                page.previous,
                page.more,
            )
            .unwrap();
            assert_eq!(cursor(&target), page.next);
            confirmed.push(encode_logical_slice(&repair.header, &repair.chunks));
        }
        drop(pages);
        drop((donor.pool, donor.receipts, target));
        Self {
            source: donor._root,
            target: root,
            objects: donor.objects,
            confirmed,
        }
    }

    fn open_both(&self) -> (Pool, Pool, Reader) {
        let reader = Reader {
            objects: DirectoryObjects::open(self.objects.path()).unwrap(),
            gets: Arc::default(),
        };
        (open(&self.source), open(&self.target), reader)
    }
}

fn part_size(pool: &Pool, id: u64) -> usize {
    fs::metadata(pool.root().join(l1_part_filename(id)))
        .unwrap()
        .len() as usize
}

fn cold_id(pool: &Pool) -> u64 {
    let parts = pool.l1_parts(T).unwrap();
    assert_eq!(parts.len(), 1);
    parts[0].part_id
}

#[test]
fn reopen_both_after_every_page_and_compare_with_a_full_native_install() {
    let donor = Donor::new();
    let full = selector(CUT);
    let baseline = tempdir().unwrap();
    {
        let mut native = donor.enroll(&baseline);
        let (header, chunks) = donor.pool.export_logical_slice(&full).unwrap();
        assert!(
            native
                .install_logical_slice(&header, &chunks)
                .unwrap()
                .fully_caught_up
        );
    }

    let mut case = Interrupted::stop(donor, 1);
    for number in 2..=3 {
        let (source, mut target, reader) = case.open_both();
        let id = cold_id(&source);
        let previous = cursor(&target).unwrap();
        let before = state(&target);
        let enrollment = source.export_enrollment(T, E).unwrap();
        assert_eq!(enrollment.cut, CUT);
        assert_eq!(enrollment.retry_ledger.len(), 3);
        assert_eq!(
            source.tablet_fence_state(T).unwrap().durable_seq,
            TabletSeq(4)
        );
        assert_eq!(
            target.export_portable_retry_ledger(T).unwrap(),
            enrollment.retry_ledger
        );
        assert!(matches!(
            target.prepare_slice_export(&full),
            Err(ContractError::CoverageGap(_))
        ));

        let resume = source
            .prepare_archived_page_resume(&full, FROM, &target, &case.confirmed)
            .unwrap();
        assert_eq!(reader.gets.load(Ordering::Relaxed), 0);
        let page = resume
            .paged(number, 2, BYTES, BUDGET, BYTES)
            .next_page(&[id], reader.clone(), 2 * number, BYTES, TOTAL, BYTES)
            .unwrap();
        assert_eq!(state(&target), before);
        // One uncached receipt GET on each restart, then a second GET for
        // page two, even when that page is already installed and replayed.
        assert_eq!(reader.gets.load(Ordering::Relaxed), 2);
        assert_eq!(page.previous, Some(previous));
        assert_eq!(page.more, number == 2);
        let repair = page.repair;
        if number == 2 {
            assert_eq!(repair.reused_part_ids, [id]);
            assert_eq!(repair.archive_bytes, part_size(&source, id));
        } else {
            assert!(repair.reused_part_ids.is_empty());
            assert_eq!(repair.archive_bytes, 0);
        }
        let (header, chunks, more) = source
            .prepare_slice_export(&full)
            .unwrap()
            .run_page(2, BYTES, Some(previous.after))
            .unwrap();
        let bytes = encode_logical_slice(&repair.header, &repair.chunks);
        assert_eq!(bytes, encode_logical_slice(&header, &chunks));
        assert_eq!(page.more, more);
        let milestone = publish(
            &mut target,
            &repair.header,
            &repair.chunks,
            page.previous,
            more,
        )
        .unwrap();
        assert_eq!(milestone.committed_seq, CUT);
        assert_eq!(milestone.fully_caught_up, !more);
        assert_eq!(cursor(&target), page.next);
        if more {
            case.confirmed.push(bytes);
        }
        // No receipt, export, cursor or decoded page crosses this iteration.
    }

    let (source, target, _) = case.open_both();
    let native = open(&baseline);
    assert!(target.tablet_coverage(T).unwrap().is_fully_caught_up());
    assert_eq!(
        target.tablet_coverage(T).unwrap(),
        native.tablet_coverage(T).unwrap()
    );
    assert_eq!(
        target.tablet_fence_state(T).unwrap(),
        native.tablet_fence_state(T).unwrap()
    );
    assert_eq!(
        target.export_portable_retry_ledger(T).unwrap(),
        native.export_portable_retry_ledger(T).unwrap()
    );
    assert!(source
        .prepare_archived_page_resume(&full, FROM, &target, &case.confirmed)
        .is_err());
    for seq in [TabletSeq(2), CUT] {
        let wm = ReadWatermark::new(E, seq);
        let expected = read(&native, wm);
        assert_eq!(expected, read(&source, wm));
        assert_eq!(expected, read(&target, wm));
        assert_eq!(expected.exemplars.len(), seq.0 as usize);
        assert_eq!(
            expected.samples[1].value,
            SampleValue::Float(if seq == CUT { 3.0 } else { 1.0 })
        );
    }
    let export = |pool: &Pool| {
        let (header, chunks) = pool.export_logical_slice(&full).unwrap();
        encode_logical_slice(&header, &chunks)
    };
    assert_eq!(export(&target), export(&native));
    assert_eq!(export(&target), export(&source));
}

#[test]
fn same_cursor_and_registration_do_not_prove_installed_samples_or_exemplars() {
    for change_sample in [true, false] {
        let case = Interrupted::stop(Donor::new(), 2);
        // A structurally valid replacement for the first part. Preserve every
        // catalog field, including the origin and key. Leave the cursor on
        // the second, completely unchanged page.
        let target = open(&case.target);
        let before = state(&target);
        let meta = target.l1_parts(T).unwrap().remove(0);
        let (_, mut chunks) = decode_logical_slice(&case.confirmed[0]).unwrap();
        let mut chunk = chunks.remove(0);
        if change_sample {
            chunk.samples[0].value = SampleValue::Float(-2.0);
        } else {
            chunk.exemplars[0].labels[0] = CanonicalLabel::new("trace_id", "other").unwrap();
        }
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

        let (source, target, reader) = case.open_both();
        assert_eq!(state(&target), before);
        let result = source
            .prepare_archived_page_resume(&selector(CUT), FROM, &target, &case.confirmed)
            .unwrap()
            .paged(3, 2, BYTES, BUDGET, BYTES)
            .next_page(&[cold_id(&source)], reader.clone(), 6, BYTES, TOTAL, BYTES);
        assert!(matches!(
            result,
            Err(ContractError::InvalidArgument(
                "archived backfill prefix mismatch"
            ))
        ));
        // Receipt recovery succeeded. The bad first installed page stopped
        // replay before even the cold second page could be fetched.
        assert_eq!(reader.gets.load(Ordering::Relaxed), 1);
        assert_eq!(state(&target), before);
    }
}

#[test]
fn changed_cut_route_or_epoch_and_incomplete_evidence_never_resume() {
    let case = Interrupted::stop(Donor::new(), 2);
    let full = selector(CUT);
    {
        let (mut source, mut target, reader) = case.open_both();
        let id = cold_id(&source);
        let before = state(&target);
        let prepare = |selector: &LogicalSliceSelector, node| {
            source.prepare_archived_page_resume(selector, node, &target, &case.confirmed)
        };
        assert!(prepare(&selector(TabletSeq(2)), FROM).is_err());
        assert!(prepare(&full, NodeId(2)).is_err());
        assert!(prepare(
            &LogicalSliceSelector {
                scope_filter: Some(S),
                ..full.clone()
            },
            FROM
        )
        .is_err());
        assert!(prepare(
            &LogicalSliceSelector {
                slot_range: SlotRange::new(0, 126).unwrap(),
                ..full.clone()
            },
            FROM
        )
        .is_err());
        assert!(prepare(
            &LogicalSliceSelector {
                time_range: TimeRange::inclusive(99, 100).unwrap(),
                ..full.clone()
            },
            FROM
        )
        .is_err());
        assert!(source
            .prepare_archived_page_resume(&full, FROM, &target, &[])
            .is_err());
        let resume = |evidence: &[Vec<u8>], ids: &[u64], rows| {
            source
                .prepare_archived_page_resume(&full, FROM, &target, evidence)?
                .paged(3, rows, BYTES, BUDGET, BYTES)
                .next_page(ids, reader.clone(), 6, BYTES, TOTAL, BYTES)
        };
        assert!(resume(&case.confirmed, &[], 2).is_err());
        assert!(resume(&case.confirmed, &[id, id], 2).is_err());
        assert!(resume(&case.confirmed, &[id + 1], 2).is_err());
        assert_eq!(reader.gets.load(Ordering::Relaxed), 0);

        let object = fs::read_dir(case.objects.path())
            .unwrap()
            .next()
            .unwrap()
            .unwrap()
            .path();
        let moved = case.objects.path().join("unavailable");
        fs::rename(&object, &moved).unwrap();
        assert!(matches!(
            resume(&case.confirmed, &[id], 2),
            Err(ContractError::StorageIo(_))
        ));
        assert_eq!(reader.gets.load(Ordering::Relaxed), 0);
        fs::rename(moved, object).unwrap();

        assert!(resume(&case.confirmed[..1], &[id], 2).is_err());
        assert!(resume(&case.confirmed[1..], &[id], 2).is_err());
        assert!(resume(&case.confirmed, &[id], 4).is_err());
        assert_eq!(state(&target), before);
        source.advance_incumbent_epoch(T, Epoch(2)).unwrap();
        assert!(source
            .prepare_archived_page_resume(&full, FROM, &target, &case.confirmed)
            .is_err());
        target.advance_incumbent_epoch(T, Epoch(2)).unwrap();
    }

    // Even both current fences agreeing on a new epoch must not rebind
    // old acknowledged bytes to an otherwise identical new native page.
    let (mut source, target, reader) = case.open_both();
    let before = state(&target);
    let result = source
        .prepare_archived_page_resume(&full, FROM, &target, &case.confirmed)
        .unwrap()
        .paged(3, 2, BYTES, BUDGET, BYTES)
        .next_page(&[cold_id(&source)], reader, 6, BYTES, TOTAL, BYTES);
    assert!(matches!(
        result,
        Err(ContractError::InvalidArgument(
            "archived backfill prefix mismatch"
        ))
    ));
    source
        .advance_committed_seq(T, Epoch(2), TabletSeq(4))
        .unwrap();
    assert!(source
        .prepare_archived_page_resume(&full, FROM, &target, &case.confirmed)
        .is_err());
    assert_eq!(state(&target), before);
}

#[test]
fn merged_registration_and_a_correct_cursor_cannot_recover_an_original_page_header() {
    let mut case = Interrupted::stop(Donor::new(), 0);
    let full = selector(CUT);
    {
        let clock = Arc::new(SimClock::new(1_000_000_000));
        let source = Pool::open(
            RealFs::default(),
            case.source.path(),
            clock.clone(),
            TabletPoolConfig::default(),
        )
        .unwrap();
        let mut target = open(&case.target);
        let original = target.export_portable_retry_ledger(T).unwrap();
        clock.advance_ms(1);
        let (header, chunks, more) = source
            .prepare_slice_export(&full)
            .unwrap()
            .run_page(2, BYTES, None)
            .unwrap();
        assert!(more);
        // A real native page, with a valid digest at a different ledger age.
        // Installing the same receipts leaves the existing entries in place.
        assert_ne!(header.retry_ledger_entries, original);
        publish(&mut target, &header, &chunks, None, more).unwrap();
        assert_eq!(target.export_portable_retry_ledger(T).unwrap(), original);
        case.confirmed.push(encode_logical_slice(&header, &chunks));
    }
    let (source, target, reader) = case.open_both();
    let before = state(&target);
    let result = source
        .prepare_archived_page_resume(&full, FROM, &target, &case.confirmed)
        .unwrap()
        .paged(3, 2, BYTES, BUDGET, BYTES)
        .next_page(&[cold_id(&source)], reader, 6, BYTES, TOTAL, BYTES);
    assert!(matches!(
        result,
        Err(ContractError::InvalidArgument(
            "archived backfill prefix mismatch"
        ))
    ));
    assert_eq!(state(&target), before);
}

#[test]
fn a_new_allocation_above_the_cut_changes_the_slot_maxima() {
    let case = Interrupted::stop(Donor::new(), 1);
    {
        let mut source = open(&case.source);
        let (def, fresh) = source
            .allocate_series(
                T,
                S,
                SlotId(2),
                vec![CanonicalLabel::new("__name__", "another").unwrap()],
                OriginSeq::ZERO,
            )
            .unwrap();
        assert!(fresh);
        let series = def.series_id;
        let written = source.submit_node_write_batch(NodeWriteBatch {
            sub_batches: vec![TabletWriteSubBatch {
                tablet_id: T,
                scope_id: S,
                epoch: E,
                sub_batch_id: SubBatchId(5),
                payload_sha256: protocol_digest(b"test-write", b"another/5"),
                series_defs: vec![def],
                samples: vec![(series, 101, SampleValue::Float(5.0))],
                exemplars: Vec::new(),
            }],
        });
        assert_eq!(
            written.results[0].as_ref().unwrap().receipt.tablet_seq,
            TabletSeq(5)
        );
    }
    let (source, target, _) = case.open_both();
    let enrollment = source.export_enrollment(T, E).unwrap();
    assert_eq!(enrollment.cut, CUT);
    assert_eq!(
        enrollment.retry_ledger,
        target.export_portable_retry_ledger(T).unwrap()
    );
    assert_ne!(
        enrollment.max_local_by_slot,
        target.tablet_fence_state(T).unwrap().max_local_by_slot
    );
    let before = state(&target);
    assert!(matches!(
        source.prepare_archived_page_resume(&selector(CUT), FROM, &target, &case.confirmed),
        Err(ContractError::InvalidArgument(
            "archived backfill enrollment changed"
        ))
    ));
    assert_eq!(state(&target), before);
}

#[test]
fn changed_receiver_ledger_age_is_not_the_acknowledged_enrollment() {
    let case = Interrupted::stop(Donor::new(), 1);
    let source = open(&case.source);
    let clock = Arc::new(SimClock::new(1_000_000_000));
    let target = Pool::open(
        RealFs::default(),
        case.target.path(),
        clock.clone(),
        TabletPoolConfig::default(),
    )
    .unwrap();
    let full = selector(CUT);
    assert!(source
        .prepare_archived_page_resume(&full, FROM, &target, &case.confirmed)
        .is_ok());
    clock.advance_ms(1);
    let before = state(&target);
    assert!(matches!(
        source.prepare_archived_page_resume(&full, FROM, &target, &case.confirmed),
        Err(ContractError::InvalidArgument(
            "archived backfill enrollment changed"
        ))
    ));
    assert_eq!(state(&target), before);
}

// Measure the native paged path separately, then close every handle again.
// The resume budget includes the two full recovery reads and the installed
// chunks on top of the page generator's counter for both replay and suffix.
fn exact_totals(case: &Interrupted) -> (usize, usize, ArchiveBudget) {
    let (source, target, reader) = case.open_both();
    let part = source.l1_parts(T).unwrap().remove(0);
    let tier = ColdTier::start(reader.objects.clone(), BYTES, 0).unwrap();
    let receipt = tier.recover_receipt(source.root(), &part).unwrap();
    let size = receipt.bytes();
    let receipts = BTreeMap::from([(part.part_id, receipt)]);
    let mut baseline = source
        .prepare_archived_slice_export(&selector(CUT))
        .unwrap()
        .paged(3, 2, BYTES, BUDGET, BYTES)
        .start(&receipts, reader, 6, BYTES, BUDGET, BYTES);
    let mut logical = 0;
    let mut scan = 2 * size;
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
            parts: 2,
            bytes: 2 * size,
        },
    )
}

#[test]
fn recovery_replay_and_next_page_share_every_cumulative_limit() {
    let case = Interrupted::stop(Donor::new(), 2);
    let (logical, scan, gets) = exact_totals(&case);
    let (source, target, reader) = case.open_both();
    let before = state(&target);
    let id = cold_id(&source);
    let resume = |pages, rows, bytes, archive, reads| {
        source
            .prepare_archived_page_resume(&selector(CUT), FROM, &target, &case.confirmed)
            .unwrap()
            .paged(pages, 2, BYTES, BUDGET, BYTES)
            .next_page(&[id], reader.clone(), rows, bytes, archive, reads)
    };
    let fewer_parts = ArchiveBudget { parts: 1, ..gets };
    let fewer_bytes = ArchiveBudget {
        bytes: gets.bytes - 1,
        ..gets
    };
    for (pages, rows, bytes, archive, reads, expected_gets) in [
        (2, 6, logical, gets, scan, 0),
        (3, 5, logical, gets, scan, 2),
        (3, 6, logical - 1, gets, scan, 2),
        (3, 6, logical, fewer_parts, scan, 1),
        (3, 6, logical, fewer_bytes, scan, 1),
        (3, 6, logical, gets, scan - 1, 2),
        (3, 6, logical, gets, gets.bytes - 1, 0),
    ] {
        reader.gets.store(0, Ordering::Relaxed);
        assert!(matches!(
            resume(pages, rows, bytes, archive, reads),
            Err(ContractError::InvalidArgument(
                "archived repair budget exceeded"
            ))
        ));
        assert_eq!(reader.gets.load(Ordering::Relaxed), expected_gets);
        assert_eq!(state(&target), before);
    }
    reader.gets.store(0, Ordering::Relaxed);
    let last = resume(3, 6, logical, gets, scan).unwrap();
    assert!(!last.more);
    assert_eq!(last.previous, cursor(&target));
    assert_eq!(reader.gets.load(Ordering::Relaxed), 2);
    assert_eq!(state(&target), before);
}
