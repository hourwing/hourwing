// SPDX-License-Identifier: Apache-2.0

use super::*;
use hourwing_tablet_store::l1_part::cold::{ColdObjectRequests, ColdObjectStats};

// Compare against the independent counters on the real directory adapter.
// Sample after completion or while the backend is explicitly paused.
fn checked(tier: &ColdTier<impl PartObjects>, calls: &ObjectCounts) -> ColdObjectStats {
    let stats = tier.object_stats().unwrap();
    let reads = tier.cache_stats().unwrap_or_default().object_gets;
    assert_eq!(stats.archive_puts.attempts, calls.puts() as u64);
    assert_eq!(
        stats.archive_gets.attempts + stats.recovery_gets.attempts + reads,
        calls.gets() as u64
    );
    stats
}

fn successes(n: u64) -> ColdObjectRequests {
    ColdObjectRequests {
        attempts: n,
        successes: n,
        ..Default::default()
    }
}

fn failed_archive(
    tier: &ColdTier<impl PartObjects>,
    root: &Path,
    meta: &SingleScopePartMeta,
) -> ContractError {
    tier.try_archive(root, meta.clone())
        .unwrap()
        .recv_timeout(TIMEOUT)
        .unwrap()
        .unwrap_err()
}

#[test]
fn opt_in_separates_reopened_receipts_and_cache_reads() {
    let store = tempdir().unwrap();
    let objects = tempdir().unwrap();
    let mut pool = open_pool(store.path());
    write_committed(&mut pool, 1);
    let meta = seal_pool_l1(&mut pool);
    let (backend, calls) = ObservedObjects::new(objects.path());
    let publisher = ColdTier::start(backend, LIMIT, LIMIT).unwrap();
    let part = archive_part(&publisher, store.path(), &meta);
    assert_eq!((calls.puts(), calls.gets()), (1, 1));
    assert_eq!(publisher.object_stats(), None);
    drop(publisher);

    let (backend, calls) = ObservedObjects::new(objects.path());
    let tier = ColdTier::start_with_cache_stats(backend, LIMIT, LIMIT).unwrap();
    assert_eq!(tier.object_stats(), None);
    let tier = tier.with_object_stats();
    let empty = tier.cache_stats().unwrap();
    assert_eq!(checked(&tier, &calls), ColdObjectStats::default());
    assert_eq!(tier.recover_receipt(store.path(), &meta).unwrap(), part);
    assert_eq!(tier.cache_stats(), Some(empty));
    let len = part.bytes() as u64;
    assert_eq!(
        checked(&tier, &calls),
        ColdObjectStats {
            recovery_receipts: 1,
            recovery_gets: successes(1),
            recovery_verified_bytes: len,
            ..Default::default()
        }
    );

    let tier = tier.with_object_stats();
    for _ in 0..2 {
        assert_matches_local(store.path(), &meta, &tier.open(&part, &meta).unwrap());
    }
    let cache = ColdCacheStats {
        resident_bytes: part.bytes(),
        resident_parts: 1,
        hot_hits: 1,
        object_gets: 1,
        fetched_bytes: len,
        ..empty
    };
    assert_eq!(tier.cache_stats(), Some(cache));
    // Even a hot entry must not satisfy the scheduler's restart probe.
    let pool = Mutex::new(pool);
    let mut scheduler = ArchiveScheduler::new(
        &tier,
        &pool,
        TABLET,
        SCOPE,
        ArchiveBudget {
            parts: 1,
            bytes: LIMIT,
        },
    );
    assert_eq!(
        scheduler.resume_part(meta.part_id, i64::MAX).unwrap().1,
        part
    );
    let stats = checked(&tier, &calls);
    assert_eq!(
        stats,
        ColdObjectStats {
            recovery_receipts: 2,
            recovery_gets: successes(2),
            recovery_verified_bytes: 2 * len,
            ..Default::default()
        }
    );
    assert_eq!(tier.cache_stats(), Some(cache));
    assert_eq!((calls.puts(), calls.gets()), (0, 3));
    let rendered = format!("{stats:?}");
    assert!(!rendered.contains(&part.object_name()));
    assert!(!rendered.contains("trace_id"));
    assert!(!rendered.contains("cold_cache_stats"));
    assert!(!rendered.contains(store.path().to_str().unwrap()));
}

// Return control only after the directory has actually accepted the PUT.
type PutReply = mpsc::Sender<io::Result<()>>;

struct PausedPuts {
    backend: ObservedObjects,
    attempts: mpsc::Sender<(usize, PutReply)>,
}

impl PartObjects for PausedPuts {
    fn put_if_absent(&self, part: &ArchivedPart, bytes: &[u8]) -> io::Result<()> {
        self.backend.put_if_absent(part, bytes)?;
        let (reply, result) = mpsc::channel();
        self.attempts.send((bytes.len(), reply)).unwrap();
        result.recv_timeout(TIMEOUT).unwrap()
    }

    fn get(&self, part: &ArchivedPart, dst: &mut [u8]) -> io::Result<()> {
        self.backend.get(part, dst)
    }
}

#[test]
fn lost_put_response_and_abandoned_receipt_count_two_puts_and_one_readback() {
    let store = tempdir().unwrap();
    let objects = tempdir().unwrap();
    let meta = seal_sized_l1(store.path(), 1, 7);
    let (backend, calls) = ObservedObjects::new(objects.path());
    let (attempts, puts) = mpsc::channel();
    let backend = PausedPuts { backend, attempts };
    let tier = ColdTier::start_with_shared_body_budget(backend, LIMIT, LIMIT, LIMIT).unwrap();
    assert_eq!(tier.object_stats(), None);
    let tier = tier.with_object_stats();
    let cache = tier.cache_stats();
    let abandoned = tier.try_archive(store.path(), meta.clone()).unwrap();
    let (len, first) = puts.recv_timeout(TIMEOUT).unwrap();
    drop(abandoned);
    // A rejected source behind the first job gives us a worker completion barrier.
    let mut stale = meta.clone();
    stale.sample_count += 1;
    let queued = tier.try_archive(store.path(), stale).unwrap();
    assert!(matches!(
        tier.try_archive(store.path(), meta.clone()),
        Err(ContractError::StorageIo(msg)) if msg == "cold archive queue full"
    ));
    let in_flight = checked(&tier, &calls);
    assert_eq!(in_flight.archive_puts.attempts, 1);
    assert_eq!(in_flight.archive_puts.successes, 0);
    assert_eq!(in_flight.put_request_bytes, len as u64);
    assert_eq!(tier.read_budget_stats().unwrap().used_bytes, 2 * len);
    first.send(Err(io::ErrorKind::TimedOut.into())).unwrap();
    let (second_len, retry) = puts.recv_timeout(TIMEOUT).unwrap();
    assert_eq!(second_len, len);
    assert_eq!(checked(&tier, &calls).archive_puts.io_failures, 1);
    retry.send(Ok(())).unwrap();
    assert!(queued.recv_timeout(TIMEOUT).unwrap().is_err());
    let stats = checked(&tier, &calls);
    assert_eq!(
        stats,
        ColdObjectStats {
            archive_receipts: 1,
            archive_puts: ColdObjectRequests {
                attempts: 2,
                successes: 1,
                io_failures: 1,
                verify_failures: 0,
            },
            put_request_bytes: (len + second_len) as u64,
            acknowledged_put_bytes: second_len as u64,
            archive_gets: successes(1),
            archive_verified_bytes: len as u64,
            ..Default::default()
        }
    );
    assert_eq!(fs::read_dir(objects.path()).unwrap().count(), 1);
    assert_eq!(tier.read_budget_stats().unwrap().used_bytes, 0);
    assert_eq!(tier.cache_stats(), cache);

    // A backend InvalidData response is terminal and must not trigger a GET.
    let failed = tier.try_archive(store.path(), meta).unwrap();
    let (_, reply) = puts.recv_timeout(TIMEOUT).unwrap();
    reply.send(Err(io::ErrorKind::InvalidData.into())).unwrap();
    assert!(matches!(
        failed.recv_timeout(TIMEOUT).unwrap(),
        Err(ContractError::CorruptFormat(_))
    ));
    assert_eq!(
        checked(&tier, &calls),
        ColdObjectStats {
            archive_puts: ColdObjectRequests {
                attempts: 3,
                verify_failures: 1,
                ..stats.archive_puts
            },
            put_request_bytes: 3 * len as u64,
            ..stats
        }
    );
}

#[test]
fn retried_readback_and_corrupt_winner_count_only_verified_bytes() {
    let store = tempdir().unwrap();
    let objects = tempdir().unwrap();
    let meta = seal_sized_l1(store.path(), 1, 3);
    let (backend, calls, next_error) = ObservedObjects::with_error_slot(objects.path());
    let tier = ColdTier::start_with_cache_stats(backend, LIMIT, LIMIT)
        .unwrap()
        .with_object_stats();
    let cache = tier.cache_stats().unwrap();
    *next_error.lock() = Some(io::ErrorKind::TimedOut);
    let part = archive_part(&tier, store.path(), &meta);
    let path = objects.path().join(part.object_name());
    let mut bytes = fs::read(&path).unwrap();
    let len = bytes.len() as u64;
    let retried = checked(&tier, &calls);
    assert_eq!(
        retried,
        ColdObjectStats {
            archive_receipts: 1,
            archive_puts: successes(2),
            put_request_bytes: 2 * len,
            acknowledged_put_bytes: 2 * len,
            archive_gets: ColdObjectRequests {
                attempts: 2,
                io_failures: 1,
                ..successes(1)
            },
            archive_verified_bytes: len,
            ..Default::default()
        }
    );
    // The conditional PUT acknowledges an existing object. Only the uncached
    // readback can reveal that the winner has the wrong digest or length.
    bytes[0] ^= 1;
    for damaged in [bytes.as_slice(), &bytes[1..]] {
        fs::write(&path, damaged).unwrap();
        assert!(matches!(
            failed_archive(&tier, store.path(), &meta),
            ContractError::CorruptFormat(_)
        ));
        assert_eq!(fs::read(&path).unwrap(), damaged);
        assert!(matches!(
            tier.recover_receipt(store.path(), &meta),
            Err(ContractError::CorruptFormat(_))
        ));
    }
    fs::remove_file(&path).unwrap();
    assert!(matches!(
        tier.recover_receipt(store.path(), &meta),
        Err(ContractError::StorageIo(_))
    ));
    let failures = checked(&tier, &calls);
    assert_eq!(
        failures,
        ColdObjectStats {
            archive_puts: successes(4),
            put_request_bytes: 4 * len,
            acknowledged_put_bytes: 4 * len,
            archive_gets: ColdObjectRequests {
                attempts: 4,
                verify_failures: 2,
                ..retried.archive_gets
            },
            recovery_gets: ColdObjectRequests {
                attempts: 3,
                successes: 0,
                io_failures: 1,
                verify_failures: 2,
            },
            ..retried
        }
    );
    assert_eq!(tier.cache_stats(), Some(cache));
    assert!(matches!(
        tier.open(&part, &meta),
        Err(ContractError::StorageIo(_))
    ));
    assert_eq!(checked(&tier, &calls), failures);
    assert_eq!(
        tier.cache_stats(),
        Some(ColdCacheStats {
            object_gets: 1,
            get_failures: 1,
            ..cache
        })
    );
}

#[test]
fn body_budget_and_local_preflight_rejections_issue_no_requests() {
    let store = tempdir().unwrap();
    let objects = tempdir().unwrap();
    let meta = seal_sized_l1(store.path(), 1, 5);
    let source = store.path().join(l1_part_filename(meta.part_id));
    let len = fs::metadata(&source).unwrap().len() as usize;
    for budget in [0, len - 1] {
        let (backend, calls) = ObservedObjects::new(objects.path());
        let tier = ColdTier::start_with_shared_body_budget(backend, LIMIT, LIMIT, budget)
            .unwrap()
            .with_object_stats();
        let cache = tier.cache_stats();
        assert!(matches!(
            failed_archive(&tier, store.path(), &meta),
            ContractError::StorageIo(_)
        ));
        assert!(matches!(
            tier.recover_receipt(store.path(), &meta),
            Err(ContractError::StorageIo(_))
        ));
        assert_eq!(tier.read_budget_stats().unwrap().rejections, 2);
        assert_eq!(tier.read_budget_stats().unwrap().used_bytes, 0);
        assert_eq!(checked(&tier, &calls), ColdObjectStats::default());
        assert_eq!(tier.cache_stats(), cache);
    }

    let (backend, calls) = ObservedObjects::new(objects.path());
    let tier = ColdTier::start_with_shared_body_budget(backend, LIMIT, LIMIT, 2 * len)
        .unwrap()
        .with_object_stats();
    let mut damaged = fs::read(&source).unwrap();
    damaged[0] ^= 1;
    fs::write(&source, damaged).unwrap();
    assert!(matches!(
        failed_archive(&tier, store.path(), &meta),
        ContractError::CorruptFormat(_)
    ));
    assert!(matches!(
        tier.recover_receipt(store.path(), &meta),
        Err(ContractError::CorruptFormat(_))
    ));
    assert_eq!(tier.read_budget_stats().unwrap().rejections, 0);
    assert_eq!(tier.read_budget_stats().unwrap().used_bytes, 0);
    assert_eq!(checked(&tier, &calls), ColdObjectStats::default());
}

#[test]
fn verified_recovery_get_survives_failed_final_source_check() {
    let store = tempdir().unwrap();
    let objects = tempdir().unwrap();
    let meta = seal_sized_l1(store.path(), 1, 3);
    let dir = DirectoryObjects::open(objects.path()).unwrap();
    let publisher = ColdTier::start(dir.clone(), LIMIT, 0).unwrap();
    let part = archive_part(&publisher, store.path(), &meta);
    drop(publisher);

    let calls = Arc::new(ObjectCounts::default());
    let (entered, waiting) = mpsc::channel();
    let (release, gate) = mpsc::channel();
    let backend = StalledGetObjects {
        dir,
        counts: calls.clone(),
        stall_key: part.clone(),
        gate: Mutex::new(Some((entered, gate))),
    };
    let tier = ColdTier::start(backend, LIMIT, LIMIT)
        .unwrap()
        .with_object_stats();
    thread::scope(|scope| {
        let receipt = scope.spawn(|| tier.recover_receipt(store.path(), &meta));
        waiting.recv_timeout(TIMEOUT).unwrap();
        assert_eq!(
            checked(&tier, &calls),
            ColdObjectStats {
                recovery_gets: ColdObjectRequests {
                    attempts: 1,
                    ..Default::default()
                },
                ..Default::default()
            }
        );
        // Same contents, different inode while the original descriptor is pinned.
        let source = store.path().join(l1_part_filename(meta.part_id));
        let replacement = source.with_extension("replacement");
        fs::copy(&source, &replacement).unwrap();
        fs::rename(replacement, source).unwrap();
        release.send(()).unwrap();
        assert!(matches!(
            receipt.join().unwrap(),
            Err(ContractError::CorruptFormat(_))
        ));
    });
    assert_eq!(
        checked(&tier, &calls),
        ColdObjectStats {
            recovery_gets: successes(1),
            recovery_verified_bytes: part.bytes() as u64,
            ..Default::default()
        }
    );
    assert_eq!(tier.cache_stats(), None);
}
