// SPDX-License-Identifier: Apache-2.0
//! Restart a stopped export from page one against the same enrolled secondary.

use super::*;
use hourwing_faultfs::{Fs, Open};
use hourwing_tablet_store::{inspect_store_readonly, l1_part_filename, L1PartReader};

// A committed read hides the older sample at 100 and can hide duplicates.
// Compare each installed part with its key in the donor's full native slice.
fn check_receiver(
    pool: &Pool,
    donor: &Donor,
    native: &LogicalSliceChunk,
    installed: usize,
    stage: &str,
) {
    check_progress(pool, donor, installed);
    let disk = inspect_store_readonly(pool.root()).unwrap();
    assert_eq!(disk.manifest_seq, pool.manifest_seq());
    assert!(!disk.extra_files.iter().any(|name| name.ends_with(".part")));
    assert!(pool.l0_parts(T).unwrap().is_empty());
    let fs = RealFs::default();
    let mut samples = Vec::new();
    let mut exemplars = Vec::new();
    for meta in pool.l1_parts(T).unwrap() {
        assert_eq!(meta.scope_id, native.scope_id);
        assert_eq!((meta.sample_count, meta.exemplar_count), (1, 1));
        let name = l1_part_filename(meta.part_id);
        assert!(disk.referenced_files.contains(&name));
        let file = fs.open(&pool.root().join(name), Open::READ).unwrap();
        let reader = L1PartReader::open(file).unwrap();
        assert_eq!(reader.meta(), &meta);
        samples.extend(reader.read_all_samples().unwrap());
        exemplars.extend(reader.read_all_exemplars().unwrap());
    }
    assert_eq!(samples.as_slice(), &native.samples[..installed]);
    assert_eq!(exemplars.as_slice(), &native.exemplars[..installed]);
    eprintln!(
        "receiver {stage} manifest={} cursor={:?} sample_rows={} exemplar_rows={} complete={}",
        disk.manifest_seq,
        cursor(pool),
        samples.len(),
        exemplars.len(),
        pool.tablet_coverage(T).unwrap().is_fully_caught_up()
    );
}

#[derive(Clone, Copy, Debug)]
enum Fault {
    Missing,
    Corrupt,
}

#[test]
fn missing_second_page_object() {
    restart(Fault::Missing);
}

#[test]
fn corrupt_second_page_object() {
    restart(Fault::Corrupt);
}

fn restart(fault: Fault) {
    let donor = Donor::new();
    let full = selector(donor.enrollment.cut);
    let (_, chunks) = donor.pool.export_logical_slice(&full).unwrap();
    let [native]: [LogicalSliceChunk; 1] = chunks.try_into().unwrap();
    assert_eq!((native.samples.len(), native.exemplars.len()), (3, 3));
    let root = tempdir().unwrap();
    let mut target = donor.enroll(&root);
    let start = || {
        let reader = Reader {
            objects: DirectoryObjects::open(donor.objects.path()).unwrap(),
            gets: Arc::default(),
        };
        let pages = donor
            .pool
            .prepare_archived_slice_export(&full)
            .unwrap()
            .paged(3, 2, BYTES, BUDGET, BYTES)
            .start(&donor.receipts, reader.clone(), 6, BYTES, BUDGET, BYTES);
        (pages, reader.gets)
    };

    let (mut pages, gets) = start();
    let initial = pages.progress();
    let first = pages.next_page(None).unwrap();
    let head = first.repair;
    let confirmed = encode_logical_slice(&head.header, &head.chunks);
    let reply = publish(
        &mut target,
        &head.header,
        &head.chunks,
        first.previous,
        first.more,
    )
    .unwrap();
    assert!(!reply.fully_caught_up);
    check_progress(&target, &donor, 1);
    let before = state(&target);
    let previous = cursor(&target);
    let prefix = pages.progress();
    assert_eq!(first.next, previous);
    assert_eq!(prefix.exported.last.unwrap().next, previous);
    assert_eq!((prefix.exported.pages, prefix.exported.rows), (1, 2));
    assert_eq!(prefix.exported.verified_gets, ArchiveBudget::default());
    assert_eq!(gets.load(Ordering::Relaxed), 0);

    let (&id, receipt) = donor.receipts.first_key_value().unwrap();
    let object = donor.objects.path().join(receipt.object_name());
    let original = fs::read(&object).unwrap();
    match fault {
        Fault::Missing => fs::remove_file(&object).unwrap(),
        Fault::Corrupt => {
            let mut bad = original.clone();
            bad[0] ^= 1;
            fs::write(&object, bad).unwrap();
        }
    }
    let error = pages.next_page(previous).unwrap_err();
    let stopped = pages.progress();
    let reads = gets.load(Ordering::Relaxed);
    eprintln!("failed_export fault={fault:?} error={error:?} bodies_read={reads} {stopped:?}");
    match fault {
        Fault::Missing => {
            assert!(matches!(error, ContractError::StorageIo(_)));
            assert_eq!(reads, 0);
        }
        Fault::Corrupt => {
            assert!(matches!(error, ContractError::CorruptFormat(_)));
            assert_eq!(reads, 1);
        }
    }
    let failure = stopped.failure.unwrap();
    assert_eq!(failure.previous, previous);
    assert_eq!(failure.before, prefix.remaining);
    assert!(failure.cost_unknown && !failure.budget_exceeded);
    assert!(!stopped.complete);
    assert_eq!(stopped.exported, prefix.exported);
    assert_eq!(stopped.remaining.candidates.parts, 0);
    assert_eq!(state(&target), before);
    target = reopen(target, &root);
    check_receiver(&target, &donor, &native, 1, "interrupted_reopen");

    fs::write(&object, original).unwrap();
    assert!(matches!(
        pages.next_page(previous),
        Err(ContractError::InvalidArgument(
            "unexpected archived page cursor"
        ))
    ));
    assert_eq!(pages.progress(), stopped);
    assert_eq!(gets.load(Ordering::Relaxed), reads);
    drop(pages);

    let (mut fresh, gets) = start();
    assert_eq!(fresh.progress(), initial);
    let mut request = None;
    for number in 1..=3 {
        let page = fresh.next_page(request).unwrap();
        let progress = fresh.progress();
        eprintln!("fresh_export fault={fault:?} page={number} {progress:?}");
        assert_eq!(page.previous, request);
        assert_eq!(page.more, number < 3);
        assert_eq!(progress.complete, !page.more);
        assert!(progress.failure.is_none());
        let done = progress.exported;
        assert_eq!((done.pages, done.rows), (number, 2 * number));
        let last = done.last.unwrap();
        assert_eq!((last.previous, last.next), (request, page.next));
        let sample = &native.samples[number - 1];
        assert_eq!(
            last.through,
            Some((
                S,
                sample.series_id,
                sample.timestamp_ms,
                sample.origin.epoch,
                sample.origin.tablet_seq,
            ))
        );
        let verified = usize::from(number >= 2);
        assert_eq!(done.verified_gets.parts, verified);
        assert_eq!(done.verified_gets.bytes, verified * receipt.bytes());
        assert_eq!(gets.load(Ordering::Relaxed), verified);

        let repair = &page.repair;
        let deliver = |pool: &mut Pool| {
            publish(
                pool,
                &repair.header,
                &repair.chunks,
                page.previous,
                page.more,
            )
        };
        if number == 1 {
            assert_eq!(progress, prefix);
            assert_eq!(
                encode_logical_slice(&repair.header, &repair.chunks),
                confirmed
            );
            assert_eq!(page.next, cursor(&target));
            assert_eq!(state(&target), before);
        } else {
            // Even a complete export has not installed the terminal page yet.
            check_progress(&target, &donor, number - 1);
            assert_eq!(request, cursor(&target));
            if number == 2 {
                assert_eq!(repair.reused_part_ids, [id]);
                assert_eq!(repair.archive_bytes, receipt.bytes());
            }
            let reply = deliver(&mut target).unwrap();
            eprintln!("receiver page={number} installed={reply:?}");
            assert_eq!(reply.committed_seq, donor.enrollment.cut);
            assert_eq!(reply.fully_caught_up, !page.more);
        }

        // The fresh first page is already a duplicate. Redeliver the cold
        // and terminal pages too, each with its authentic old request cursor.
        let installed = state(&target);
        let duplicate = deliver(&mut target).unwrap_err();
        eprintln!("receiver page={number} duplicate={duplicate:?}");
        assert_eq!(
            duplicate,
            ContractError::InvalidArgument("backfill page no longer current")
        );
        assert_eq!(state(&target), installed);
        assert_eq!(fresh.progress(), progress);
        check_receiver(&target, &donor, &native, number, "after_duplicate");
        target = reopen(target, &root);
        check_receiver(&target, &donor, &native, number, "reopened");
        request = cursor(&target);
        assert_eq!(request, page.next);
    }

    for (seq, value) in [(TabletSeq(2), 1.0), (donor.enrollment.cut, 3.0)] {
        let wm = ReadWatermark::new(E, seq);
        let rows = read(&target, wm);
        assert_eq!(rows, read(&donor.pool, wm));
        assert_eq!(rows.samples.len(), 2);
        assert_eq!(rows.samples[1].value, SampleValue::Float(value));
        assert_eq!(
            rows.exemplars.as_slice(),
            &native.exemplars[..seq.0 as usize]
        );
        eprintln!(
            "receiver reopened watermark={wm:?} samples={} value_at_100={value} exemplars={}",
            rows.samples.len(),
            rows.exemplars.len()
        );
    }
}
