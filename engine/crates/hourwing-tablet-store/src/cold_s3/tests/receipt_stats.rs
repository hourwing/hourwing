// SPDX-License-Identifier: Apache-2.0

use super::*;
use crate::l1_part::cold::ColdCacheStats;

#[test]
fn failed_winner_get_counts_as_conditional_put_io_failure() {
    for (status, message) in [(Some(503), "HTTP status 503"), (None, "S3 transfer failed")] {
        let mut f = Fixture::new(WAIT);
        f.tier = f.tier.with_object_stats();
        let len = f.bytes.len() as u64;
        let receipt = f.archive();
        for attempt in 1..=2 {
            f.reply(PutIfAbsent, 412, &[]);
            let winner = f.receive(Get);
            // The backend is still inside put_if_absent, even on the retry.
            let puts = [attempt, 0, attempt - 1, 0];
            f.assert_archive(0, puts, [attempt * len, 0], [0; 4], 0);
            match status {
                Some(code) => f.send_reply(winner, code, MARKER.as_bytes()),
                None => drop(winner),
            }
        }
        let error = receipt.recv_timeout(WAIT).unwrap().unwrap_err();
        assert!(matches!(error, ContractError::StorageIo(_)));
        assert!(error.to_string().contains(message));
        assert!(!format!("{error:?}").contains(MARKER));
        assert_eq!(f.take_wire(), [PutIfAbsent, Get, PutIfAbsent, Get]);
        f.assert_archive(0, [2, 0, 2, 0], [2 * len, 0], [0; 4], 0);
        f.idle();
    }
}

fn recover(f: &Fixture, body: &[u8]) -> Result<ArchivedPart, ContractError> {
    thread::scope(|scope| {
        let receipt = scope.spawn(|| f.tier.recover_receipt(f.store.path(), &f.meta));
        f.reply(Get, 200, body);
        let result = receipt.join().unwrap();
        assert_eq!(f.take_wire(), [Get]);
        f.idle();
        result
    })
}

#[test]
fn reopened_receipt_gets_bypass_and_do_not_fill_the_read_cache() {
    let mut f = Fixture::new(WAIT);
    let receipt = f.archive();
    f.reply(PutIfAbsent, 200, &[]);
    f.reply(Get, 200, &f.bytes);
    let part = receipt.recv_timeout(WAIT).unwrap().unwrap();
    assert_eq!(f.take_wire(), [PutIfAbsent, Get]);
    assert_eq!(f.tier.object_stats(), None);
    drop(f.tier);

    f.tier = ColdTier::start_with_cache_stats(f.objects.clone(), f.bytes.len(), 1 << 20).unwrap();
    let empty = f.tier.cache_stats().unwrap();
    assert_eq!(recover(&f, &f.bytes).unwrap(), part);
    assert_eq!(f.tier.object_stats(), None);
    f.tier = f.tier.with_object_stats();
    let recovered = recover(&f, &f.bytes).unwrap();
    assert_eq!(recovered, part);
    let len = f.bytes.len() as u64;
    let mut expected = ColdObjectStats {
        recovery_receipts: 1,
        recovery_gets: ColdObjectRequests {
            attempts: 1,
            successes: 1,
            ..Default::default()
        },
        recovery_verified_bytes: len,
        ..Default::default()
    };
    assert_eq!(f.tier.object_stats(), Some(expected));
    assert_eq!(f.tier.cache_stats(), Some(empty));

    thread::scope(|scope| {
        let miss = scope.spawn(|| f.tier.open(&recovered, &f.meta));
        f.reply(Get, 200, &f.bytes);
        miss.join().unwrap().unwrap();
    });
    f.tier.open(&recovered, &f.meta).unwrap();
    assert_eq!(f.take_wire(), [Get]);
    f.idle();
    let hot = ColdCacheStats {
        resident_bytes: f.bytes.len(),
        resident_parts: 1,
        object_gets: 1,
        fetched_bytes: len,
        hot_hits: 1,
        ..empty
    };
    assert_eq!(f.tier.cache_stats(), Some(hot));
    assert_eq!(f.tier.object_stats(), Some(expected));

    // Recovery must check the actual object even when a good copy is hot.
    let mut wrong = f.bytes.clone();
    wrong[0] ^= 1;
    assert!(matches!(
        recover(&f, &wrong),
        Err(ContractError::CorruptFormat(_))
    ));
    expected.recovery_gets.attempts += 1;
    expected.recovery_gets.verify_failures += 1;
    assert_eq!(f.tier.object_stats(), Some(expected));
    assert_eq!(f.tier.cache_stats(), Some(hot));
}
