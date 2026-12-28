// SPDX-License-Identifier: Apache-2.0

use super::*;
use hourwing_tablet_contract::{SeriesId, TimedSample};
use hourwing_tablet_store::{
    l1_part::cold::{ColdCacheStats, ReadOnlyPart},
    L1PartReader,
};

// restarted seals one commit per part. Check the complete row against that write.
fn assert_committed(reader: &L1PartReader<ReadOnlyPart>, part: &Part, seq: u8) {
    assert_eq!(reader.meta(), &part.meta);
    assert_eq!(
        reader.read_all_samples().unwrap(),
        [TimedSample {
            series_id: SeriesId(part.meta.series_bitmap.iter().next().unwrap()),
            timestamp_ms: i64::from(seq),
            start_timestamp_ms: 0,
            value: SampleValue::Float(f64::from(seq)),
            origin: OriginSeq::new(EPOCH, TabletSeq(seq.into()), 0),
        }]
    );
}

#[test]
fn last_reader_frees_exactly_one_body_while_archive_readback_is_paused() {
    let (store, [part]) = restarted::<1>();
    let len = part.receipt.bytes();
    let budget = 3 * len;
    let tier = store.unified(len, budget);
    let first = tier.open(&part.receipt, &part.meta).unwrap();
    let last = tier.open(&part.receipt, &part.meta).unwrap();
    usage(&tier, budget, len, 0);

    let archived = store.calls.during_get(
        || store.archive(&tier, &part.meta),
        || {
            usage(&tier, budget, budget, 0);
            tier.set_cache_budget(0);
            let empty = ColdCacheStats {
                hot_hits: 1,
                object_gets: 1,
                fetched_bytes: len as u64,
                evictions: 1,
                evicted_bytes: len as u64,
                ..Default::default()
            };
            assert_eq!(tier.cache_stats(), Some(empty));
            usage(&tier, budget, budget, 0);
            exhausted(tier.open(&part.receipt, &part.meta));
            drop(first);

            tier.set_cache_budget(len);
            exhausted(tier.recover_receipt(store.local.path(), &part.meta));
            usage(&tier, budget, budget, 2);
            store.calls.check(2, 1);
            assert_committed(&last, &part, 1);
            drop(last);
            usage(&tier, budget, 2 * len, 2);

            // Reuse the single free slot twice before the worker can refund its pair.
            let recovered = tier
                .recover_receipt(store.local.path(), &part.meta)
                .unwrap();
            assert_eq!(recovered, part.receipt);
            usage(&tier, budget, 2 * len, 2);
            let fresh = tier.open(&recovered, &part.meta).unwrap();
            assert_committed(&fresh, &part, 1);
            assert_eq!(tier.cached_bytes(), len);
            usage(&tier, budget, budget, 2);
            store.calls.check(4, 1);
        },
    );
    assert_eq!(archived.unwrap(), part.receipt);
    usage(&tier, budget, len, 2);
    tier.set_cache_budget(0);
    usage(&tier, budget, 0, 2);
    store.calls.check(4, 1);
}

#[test]
fn failed_readback_refunds_only_the_archive_pair_and_refill_blocks_retry_by_one_byte() {
    let (store, [a, b]) = restarted::<2>();
    let len = a.receipt.bytes();
    let pair = 2 * b.receipt.bytes();
    let budget = 2 * len + pair - 1;
    let (tier, puts) = pause_puts(&store, budget);
    tier.set_cache_budget(len);
    let old = tier.open(&a.receipt, &a.meta).unwrap();
    let failed = store.submit(&tier, &b.meta);
    let put = puts.recv_timeout(TIMEOUT).unwrap();
    usage(&tier, budget, len + pair, 0);

    tier.set_cache_budget(0);
    assert_eq!(tier.cached_bytes(), 0);
    usage(&tier, budget, len + pair, 0);
    tier.set_cache_budget(len);
    exhausted(tier.open(&a.receipt, &a.meta));
    exhausted(tier.recover_receipt(store.local.path(), &a.meta));
    usage(&tier, budget, len + pair, 2);
    store.calls.check(1, 1);

    // Damage B after the conditional PUT, before the worker verifies the winner.
    let object = store.objects.path().join(b.receipt.object_name());
    let mut damaged = fs::read(&object).unwrap();
    damaged[0] ^= 1;
    fs::write(&object, damaged).unwrap();
    put.send(Ok(())).unwrap();
    assert!(matches!(
        failed.recv_timeout(TIMEOUT).unwrap(),
        Err(ContractError::CorruptFormat(_))
    ));
    usage(&tier, budget, len, 2);
    store.calls.check(2, 1);

    // The old and refetched copies of A now pin distinct bodies. Neither is idle.
    let fresh = tier.open(&a.receipt, &a.meta).unwrap();
    fs::remove_file(&object).unwrap();
    exhausted(store.submit(&tier, &b.meta).recv_timeout(TIMEOUT).unwrap());
    usage(&tier, budget, 2 * len, 3);
    store.calls.check(3, 1);
    assert_committed(&old, &a, 1);
    drop(old);
    usage(&tier, budget, len, 3);

    let retry = store.submit(&tier, &b.meta);
    let put = puts.recv_timeout(TIMEOUT).unwrap();
    usage(&tier, budget, len + pair, 3);
    put.send(Ok(())).unwrap();
    let receipt = retry.recv_timeout(TIMEOUT).unwrap().unwrap();
    assert_eq!(receipt, b.receipt);
    usage(&tier, budget, len, 3);
    assert_committed(&fresh, &a, 1);
    drop(fresh);
    tier.set_cache_budget(0);
    usage(&tier, budget, 0, 3);
    assert_committed(&tier.open(&receipt, &b.meta).unwrap(), &b, 2);
    usage(&tier, budget, 0, 3);
    store.calls.check(5, 2);
}
