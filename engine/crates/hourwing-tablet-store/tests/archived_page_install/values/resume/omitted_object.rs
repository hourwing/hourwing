// SPDX-License-Identifier: Apache-2.0
//! Resume one prefix with and without a request for the missing stale object.

use super::*;

fn report_gets(requested: &[u64], recovery: &[ObjectGet], reconstruction: &[ObjectGet]) {
    for (phase, gets) in [("recovery", recovery), ("reconstruction", reconstruction)] {
        // ObjectGet records the requested size. DirectoryObjects fails before
        // reading a missing file and reads the entire body on success.
        let successful = gets.iter().filter(|get| get.ok);
        let bytes: usize = successful.clone().map(|get| get.bytes).sum();
        eprintln!(
            "requested={requested:?} phase={phase} attempts={} successes={} bytes={bytes}",
            gets.len(),
            successful.count()
        );
    }
}

#[test]
fn missing_stale_object_rejects_explicit_request_but_omission_sends_native_page_hot() {
    let donor = ValueDonor::new();
    // Retain names only for fault injection and GET checks, never receipts.
    let hist_name = donor.hist_receipt.object_name();
    let stale_name = donor.stale_receipt.object_name();
    let case = InterruptedValues::stop(donor);
    let missing = case.objects.path().join(&stale_name);
    fs::rename(&missing, case.objects.path().join("missing-stale")).unwrap();

    let full = selector(CUT);
    let (source, target, tracked) = case.open_both();
    let (hist, stale) = reopened_parts(&source);
    let hist_size = part_size(&source, hist.part_id);
    let stale_size = part_size(&source, stale.part_id);
    let both = [hist.part_id, stale.part_id];
    let enrollment = source.export_enrollment(T, E).unwrap();
    assert_eq!(enrollment.cut, CUT);
    assert_eq!(enrollment.retry_ledger.len(), 3);
    let w1 = read(&source, ReadWatermark::new(E, TabletSeq(1)));
    let w2 = read(&source, ReadWatermark::new(E, TabletSeq(2)));
    let w3 = read(&source, ReadWatermark::new(E, CUT));
    let series_id = w3.def.series_id;
    let check_source = |pool: &Pool| {
        assert!(!missing.try_exists().unwrap());
        assert_eq!(pool.export_enrollment(T, E).unwrap(), enrollment);
        let fence = pool.tablet_fence_state(T).unwrap();
        assert_eq!(fence.durable_seq, TabletSeq(4));
        assert_eq!(fence.committed_seq, CUT);
        assert_all_watermarks(pool, series_id, &w1, &w2, &w3);
        assert_uncommitted_tail_hidden(pool, series_id, &w3);
    };
    check_source(&source);
    check_reopened_progress(&target, &enrollment, series_id, 2);
    let before = state(&target);
    let previous = cursor(&target).unwrap();
    let (header, chunks, more) = source
        .prepare_slice_export(&full)
        .unwrap()
        .run_page(2, BYTES, Some(previous.after))
        .unwrap();
    assert!(!more);
    let native = encode_logical_slice(&header, &chunks);
    let resume = |source: &Pool, target: &Pool, tracked: &TrackedObjects, ids: &[u64]| {
        source
            .prepare_archived_page_resume(&full, FROM, target, &case.confirmed)
            .unwrap()
            .paged(3, 2, BYTES, BUDGET, BYTES)
            .next_page(ids, tracked.clone(), 8, BYTES, RESUME_ARCHIVE, BYTES)
    };

    // Recovery orders objects by size and must stop at the first missing body.
    assert!(matches!(
        resume(&source, &target, &tracked, &both),
        Err(ContractError::StorageIo(_))
    ));
    let gets = tracked.snapshot();
    let failed = gets.iter().position(|get| !get.ok).unwrap();
    let (recovery, reconstruction) = gets.split_at(failed + 1);
    assert_recovery_stopped_on_stale(
        recovery,
        &hist_name,
        hist_size,
        &stale_name,
        stale_size,
        false,
    );
    assert!(reconstruction.is_empty());
    report_gets(&both, recovery, reconstruction);
    eprintln!(
        "requested={both:?} native_bytes={} result=StorageIo",
        native.len()
    );
    assert_eq!(state(&target), before);
    assert_eq!(cursor(&target), Some(previous));
    drop((source, target, tracked));

    // Only the request list changes. The missing archive body stays absent.
    let (source, mut target, tracked) = case.open_both();
    check_source(&source);
    assert_eq!(state(&target), before);
    check_reopened_progress(&target, &enrollment, series_id, 2);
    let first = &both[..1];
    let page = resume(&source, &target, &tracked, first).unwrap();
    assert_eq!(state(&target), before);
    assert_eq!(cursor(&target), Some(previous));
    let gets = tracked.snapshot();
    let hist_get = ObjectGet {
        object_name: hist_name,
        bytes: hist_size,
        ok: true,
    };
    // One recovery and one prefix replay. Neither GET belongs to the final page.
    let (recovery, reconstruction) = gets.split_at(first.len());
    assert_eq!(recovery, std::slice::from_ref(&hist_get));
    assert_eq!(reconstruction, [hist_get]);
    report_gets(first, recovery, reconstruction);
    assert_eq!(page.previous, Some(previous));
    assert_eq!(page.next, None);
    assert!(!page.more);
    assert_eq!(page.rows, 2);
    assert_eq!(page.candidates, ArchiveBudget::default());
    assert_eq!(page.candidate_rows, 0);
    let repair = page.repair;
    assert_eq!(encode_logical_slice(&repair.header, &repair.chunks), native);
    assert_eq!(repair.full_bytes, native.len());
    assert_eq!(repair.hot_bytes, native.len());
    assert_eq!(repair.saved_bytes, 0);
    assert!(repair.reused_part_ids.is_empty());
    assert_eq!(repair.archive_bytes, 0);
    assert_eq!(
        repair.unconfirmed_l1,
        ArchiveBudget {
            parts: 2,
            bytes: hist_size + stale_size,
        }
    );
    eprintln!(
        "requested={first:?} result=hot native_bytes={} hot_bytes={} saved_bytes={} \
         archive_bytes={} reused={:?}",
        native.len(),
        repair.hot_bytes,
        repair.saved_bytes,
        repair.archive_bytes,
        repair.reused_part_ids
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
    drop((source, target, tracked));

    let (source, target, _) = case.open_both();
    check_source(&source);
    check_reopened_progress(&target, &enrollment, series_id, 3);
    assert!(source
        .prepare_archived_page_resume(&full, FROM, &target, &case.confirmed)
        .is_err());
    let export = |pool: &Pool| {
        let (header, chunks) = pool.export_logical_slice(&full).unwrap();
        encode_logical_slice(&header, &chunks)
    };
    assert_eq!(export(&target), export(&source));
    assert_all_watermarks(&target, series_id, &w1, &w2, &w3);
    assert_uncommitted_tail_hidden(&target, series_id, &w3);
}
