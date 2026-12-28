// SPDX-License-Identifier: Apache-2.0

use super::*;
use hourwing_tablet_contract::CommittedReadView;

const IDS: &[SeriesId] = &[B, A];
// Origin 2 is shared, 5 has B's sample and A's exemplar, 6 has no samples.
const SAMPLES: &[usize] = &[2, 3, 4, 5, 7];

fn read(
    store: &mut Store,
    index: &ColdWindowIndex,
    policy: &BTreeMap<SeriesId, L1Window>,
    ids: &[SeriesId],
    limits: BatchReceiptLimits,
    total: Option<ObjectReads>,
) -> Result<RecoveredBatchWindow, ColdWindowError> {
    index.query_batch_samples_only_with_receipts(
        &store.pool,
        policy,
        ids,
        request(8),
        ReceiptSource {
            local_root: store.local.path(),
            tier: &mut store.tier,
        },
        limits,
        total,
    )
}

fn measured(store: &Store, entry: &str, result: &RecoveredBatchWindow, parts: &[usize]) {
    let calls = store.calls.lock();
    let (recovery, query) = calls.gets.split_at(parts.len());
    for (phase, gets, reported) in [
        ("recovery", recovery, result.recovery),
        ("query", query, result.query),
    ] {
        let observed = ObjectReads {
            gets: gets.len() as u64,
            bytes: gets.iter().map(|(_, len)| *len as u64).sum(),
        };
        println!(
            "{entry} {phase} gets={} encoded_bytes={} key_bytes={gets:?}",
            observed.gets, observed.bytes
        );
        assert_eq!(reported, observed);
    }
    drop(calls);
    store.expect_gets(&parts.repeat(2));
}

#[test]
fn restart_skips_only_the_exemplar_supplement_in_both_phases() {
    let mut store = restarted();
    let index = store.batch_index(8);
    let policy = grants(8);
    let req = request(8);
    let view = store
        .pool
        .lock()
        .open_read_view(TABLET, TENANT, req.watermark)
        .unwrap();
    assert_eq!(view.watermark(), req.watermark);
    println!("cut={:?} ids={IDS:?} range={:?}", req.watermark, req.range);
    let full = store.batch(&index, &policy, IDS, req, BATCH).unwrap();
    measured(&store, "query_batch_with_receipts", &full, UNION);
    assert_eq!(store.catalog[5].sample_count, 0);
    store.offline(6);
    let total = store.reads(&SAMPLES.repeat(2));
    let only = read(&mut store, &index, &policy, IDS, BATCH, Some(total)).unwrap();
    measured(
        &store,
        "query_batch_samples_only_with_receipts",
        &only,
        SAMPLES,
    );
    for (old, new) in [(full.recovery, only.recovery), (full.query, only.query)] {
        assert_eq!(old.gets - new.gets, 1);
        assert_eq!(old.bytes - new.bytes, store.reads(&[6]).bytes);
    }
    assert_eq!(only.window.candidates, 6);
    assert_eq!(only.window.access.exemplar_additions, 0);
    assert_eq!(only.window.access.archive_bindings, SAMPLES.len());
    assert_eq!(full.window.series.len(), IDS.len());
    assert_eq!(only.window.series.len(), IDS.len());
    for ((before, after), &id) in full.window.series.iter().zip(&only.window.series).zip(IDS) {
        assert_eq!((before.series_id, after.series_id), (id, id));
        assert_eq!(before.samples, after.samples);
        assert_eq!(
            after.samples,
            view.query_series_samples(id, req.range).unwrap()
        );
        assert!(before.exemplars.iter().any(|e| e.origin.tablet_seq == 6));
        assert!(after.exemplars.is_empty());
    }
}

#[test]
fn grants_and_whole_part_limits_apply_before_recovery() {
    let mut store = restarted();
    let index = store.batch_index(8);
    let policy = grants(8);
    let total = store.reads(&SAMPLES.repeat(2));
    let mut check = |policy: &BTreeMap<_, _>, limits, cap| {
        let err = read(&mut store, &index, policy, IDS, limits, Some(cap)).unwrap_err();
        store.expect_gets(&[]);
        err
    };
    let mut missing = policy.clone();
    missing.remove(&A);
    assert_eq!(
        check(&missing, BATCH, total),
        ColdWindowError::from(ContractError::InvalidArgument(
            "cold batch outside series grant"
        ))
    );
    for cap in [
        ObjectReads {
            gets: total.gets - 1,
            ..total
        },
        ObjectReads {
            bytes: total.bytes - 1,
            ..total
        },
    ] {
        assert_eq!(
            check(&policy, BATCH, cap),
            ColdWindowError::Index(ColdIndexError::QueryBudget)
        );
    }
    // Seven sample rows plus both exemplars in the selected mixed parts.
    let mut short = BATCH;
    short.batch.window.max_selected_rows = 8;
    assert_eq!(
        check(&policy, short, total),
        ColdWindowError::from(ContractError::InvalidArgument("L1 window row limit"))
    );
}

#[test]
fn no_probes_keeps_even_unverified_mixed_parts() {
    let mut store = restarted();
    let index = store.batch_index(8);
    let query = |store: &mut Store, limits| read(store, &index, &grants(8), &[A], limits, None);
    let mut hard = BATCH;
    hard.total.max_index_blocks = 0;
    assert_eq!(
        query(&mut store, hard),
        Err(ColdWindowError::Index(ColdIndexError::QueryBudget))
    );
    store.expect_gets(&[]);
    let precise = query(&mut store, BATCH).unwrap();
    store.expect_gets(&[2, 7, 2, 7]);
    let mut coarse = BATCH;
    coarse.batch.query.max_index_blocks = 0;
    let all = query(&mut store, coarse).unwrap();
    assert_eq!(all.window.access.unverified_parts, SAMPLES.len());
    assert_eq!(all.window.series, precise.window.series);
    assert!(all.window.series[0].exemplars.is_empty());
    store.expect_gets(&SAMPLES.repeat(2));
}

#[test]
fn corrupt_mixed_part_fails_the_reader_and_subsequent_recovery() {
    let mut store = restarted();
    let index = store.batch_index(8);
    let path = store.object(5);
    let mut bad = fs::read(&path).unwrap();
    bad[0] ^= 1;
    store.during(SAMPLES.len(), move |_| fs::write(path, bad).unwrap());
    for expected in [&[2, 3, 4, 5, 7, 2, 3, 4, 5][..], &[2, 3, 4, 5]] {
        assert!(matches!(
            read(&mut store, &index, &grants(8), IDS, BATCH, None),
            Err(ColdWindowError::Read(WindowQueryError::Contract(
                ContractError::CorruptFormat(_)
            )))
        ));
        store.expect_gets(expected);
    }
}

#[test]
fn directory_reset_on_last_sample_get_discards_the_batch() {
    let mut store = restarted();
    let index = store.batch_index(8);
    let before = store.batch_generation();
    store.during(2 * SAMPLES.len(), reopen_in_place);
    assert_eq!(
        read(&mut store, &index, &grants(8), IDS, BATCH, None),
        Err(ColdWindowError::Index(ColdIndexError::StaleIndex))
    );
    store.expect_gets(&SAMPLES.repeat(2));
    assert_ne!(store.batch_generation().1, before.1);
}
