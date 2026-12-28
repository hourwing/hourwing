// SPDX-License-Identifier: Apache-2.0

use super::*;

#[test]
fn shared_sample_and_exemplar_only_parts_each_cost_one_get_per_phase() {
    let mut store = restarted();
    let req = L1Window {
        range: TimeRange::inclusive(0, 0).unwrap(),
        ..request(8)
    };
    // Both IDs select the mixed part at origin 2 and the exemplar-only
    // part at origin 6. Only A needs the sample part at origin 7.
    let read = store.compare_batch(&[B, A], req, &[2, 6, 7], BATCH);
    assert_eq!(read.window.candidates, 5);
    assert_eq!(read.window.access.exemplar_additions, 2);
    assert_eq!(store.catalog[5].sample_count, 0);
    for row in read.window.series {
        assert!(row.exemplars.iter().any(|e| e.origin.tablet_seq == 6));
    }
}

#[test]
fn empty_preview_requires_live_grants_and_expires_on_directory_reset() {
    let mut store = restarted();
    let req = L1Window {
        range: TimeRange::inclusive(300, 400).unwrap(),
        ..request(8)
    };
    let index = store.batch_index(8);
    let ids = &[A, B];
    let mut policy = grants(8);
    let empty = store.preview(&index, &policy, ids, req, BATCH).unwrap();
    assert_eq!(empty.total, ObjectReads::default());
    assert_eq!(empty.work.selections, 3);
    policy.remove(&B);
    assert!(store.preview(&index, &policy, ids, req, BATCH).is_err());
    assert!(store.batch(&index, &policy, ids, req, BATCH).is_err());
    store.expect_gets(&[]);

    policy.insert(B, req);
    let generation = store.batch_generation();
    reopen_in_place(&mut store.pool.lock());
    assert_ne!(store.batch_generation().1, generation.1);
    let stale = ColdWindowError::Index(ColdIndexError::StaleIndex);
    assert_eq!(
        store.preview(&index, &policy, ids, req, BATCH).unwrap_err(),
        stale
    );
    assert_eq!(
        store.batch(&index, &policy, ids, req, BATCH).unwrap_err(),
        stale
    );
    store.expect_gets(&[]);
    let current = store.batch_index(8);
    seal(&mut store.pool.lock(), TENANT, &[], &[], &[(A, 0, "new")]);
    assert_eq!(
        store
            .preview(&current, &policy, ids, req, BATCH)
            .unwrap_err(),
        stale
    );
}

#[test]
fn preview_needs_lengths_but_cannot_guarantee_recovery() {
    let mut store = restarted();
    let index = store.batch_index(8);
    let policy = grants(8);
    let ids = &[A, B];
    let req = request(8);
    let estimate = |store: &Store| store.preview(&index, &policy, ids, req, BATCH);
    let expected = estimate(&store).unwrap();
    store.offline(6);
    assert_eq!(estimate(&store).unwrap(), expected);
    assert!(store.batch(&index, &policy, ids, req, BATCH).is_err());
    store.expect_gets(&[2, 3, 4, 5, 6]);

    let original = store.source(6);
    fs::rename(&original, original.with_extension("saved")).unwrap();
    assert!(estimate(&store).is_err());
    // Even an unreadable encoding has the same estimate at the same length.
    fs::write(&original, vec![0; store.expected[5].1]).unwrap();
    assert_eq!(estimate(&store).unwrap(), expected);
}

fn limited_batch(
    store: &mut Store,
    index: &ColdWindowIndex,
    policy: &BTreeMap<SeriesId, L1Window>,
    ids: &[SeriesId],
    req: L1Window,
    limits: BatchReceiptLimits,
    total: ObjectReads,
) -> Result<RecoveredBatchWindow, ColdWindowError> {
    index.query_batch_with_receipts_and_total_limit(
        &store.pool,
        policy,
        ids,
        req,
        ReceiptSource {
            local_root: store.local.path(),
            tier: &mut store.tier,
        },
        limits,
        Some(total),
    )
}

#[test]
fn total_limit_charges_the_physical_union_twice_before_any_get() {
    let mut store = restarted();
    let index = store.batch_index(8);
    let policy = grants(8);
    let ids = &[B, A];
    let req = L1Window {
        range: TimeRange::inclusive(0, 0).unwrap(),
        ..request(8)
    };
    // Shared samples, shared exemplar-only part, and A's last visible sample.
    let parts = [2, 6, 7];
    let baseline = store.compare_batch(ids, req, &parts, BATCH);
    let phase = store.reads(&parts);
    let both = parts.repeat(2);
    let total = store.reads(&both);
    let mut exact = BATCH;
    exact.recovery.parts = parts.len();
    exact.recovery.bytes = phase.bytes as usize;
    exact.batch.window.max_parts = parts.len();
    exact.batch.window.max_backfill_bytes = phase.bytes as usize;
    let read = |store: &mut Store, limits, cap| {
        limited_batch(store, &index, &policy, ids, req, limits, cap)
    };
    for case in 0..6 {
        let mut limits = exact;
        let mut cap = total;
        match case {
            0 => cap.gets -= 1,
            1 => cap.bytes -= 1,
            2 => limits.recovery.parts -= 1,
            3 => limits.recovery.bytes -= 1,
            4 => limits.batch.window.max_parts -= 1,
            _ => limits.batch.window.max_backfill_bytes -= 1,
        }
        let error = read(&mut store, limits, cap).expect_err("one short must reject the batch");
        if case < 2 {
            assert_eq!(error, ColdWindowError::Index(ColdIndexError::QueryBudget));
        }
        store.expect_gets(&[]);
    }
    let result = read(&mut store, exact, total).unwrap();
    store.expect_gets(&both);
    assert_eq!(result, baseline);
    assert_eq!(result.window.series[1].samples[0].origin.tablet_seq, 7);
}

#[test]
fn total_limit_rechecks_grants_generation_and_lengths_after_preview() {
    let mut store = restarted();
    let index = store.batch_index(8);
    let mut policy = grants(8);
    let ids = &[B, A];
    let req = request(8);
    let total = store
        .preview(&index, &policy, ids, req, BATCH)
        .unwrap()
        .total;
    let read = |store: &mut Store, index: &ColdWindowIndex, policy: &BTreeMap<_, _>| {
        limited_batch(store, index, policy, ids, req, BATCH, total)
    };
    policy.remove(&A);
    assert_eq!(
        read(&mut store, &index, &policy),
        Err(ContractError::InvalidArgument("cold batch outside series grant").into())
    );
    policy.insert(A, req);
    reopen_in_place(&mut store.pool.lock());
    assert_eq!(
        read(&mut store, &index, &policy),
        Err(ColdWindowError::Index(ColdIndexError::StaleIndex))
    );
    store.expect_gets(&[]);

    // The same physical IDs now need two extra bytes across the two phases.
    let current = store.batch_index(8);
    fs::OpenOptions::new()
        .write(true)
        .open(store.source(7))
        .unwrap()
        .set_len(store.expected[6].1 as u64 + 1)
        .unwrap();
    assert_eq!(
        read(&mut store, &current, &policy),
        Err(ColdWindowError::Index(ColdIndexError::QueryBudget))
    );
    store.expect_gets(&[]);
}
