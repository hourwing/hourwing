// SPDX-License-Identifier: Apache-2.0

use super::*;

fn reopen(f: Fixture) -> Fixture {
    let Fixture {
        pool,
        store,
        objects,
    } = f;
    drop(pool);
    let pool = Pool::open(
        RealFs::default(),
        store.path(),
        Arc::new(SimClock::new(1_000_000)),
        TabletPoolConfig::default(),
    )
    .unwrap();
    Fixture {
        pool: Mutex::new(pool),
        store,
        objects,
    }
}

fn publish<const N: usize>(f: &Fixture, parts: [&SingleScopePartMeta; N]) -> [ArchivedPart; N] {
    let tier = ColdTier::start(f.directory(), LIMIT, 0).unwrap();
    parts.map(|meta| {
        tier.try_archive(f.store.path(), meta.clone())
            .unwrap()
            .recv_timeout(TIMEOUT)
            .unwrap()
            .unwrap()
    })
}

fn receipt(item: &ArchiveCompletion) -> &ArchivedPart {
    match &item.outcome {
        ArchiveOutcome::Archived(key) => key,
        other => panic!("expected verified receipt, got {other:?}"),
    }
}

// GET buffer lengths at the object boundary, including unsuccessful calls.
fn traffic(calls: &Calls) -> ArchiveBudget {
    ArchiveBudget {
        parts: calls.gets.load(Ordering::SeqCst),
        bytes: calls.get_bytes.load(Ordering::SeqCst),
    }
}

#[test]
fn interleaved_single_row_pages_after_reopen_need_no_ids_or_reuploads() {
    let f = Fixture::new();
    {
        let (tier, calls) = counted(f.directory(), LIMIT);
        let mut d = session(&f, &tier, [A, B], ONE, [TWO; 2]);
        for ts in [20, 10] {
            for route in [A, B] {
                let meta = f.seal(route, ts, route == B);
                f.enqueue(&mut d, &meta);
                complete(&mut d, &meta);
            }
            if ts == 20 {
                // One out-of-scope catalog row between each route's originals.
                f.seal(C, 5, false);
                f.seal(OTHER, 5, false);
            }
        }
        calls.check(4, 4);
    }

    // Only the directories survive. No saved IDs, keys or metadata drive the walk.
    let f = reopen(f);
    let (tier, calls) = counted(f.directory(), LIMIT);
    let tier = tier.with_object_stats();
    let mut d = session(&f, &tier, [A, B], ONE, [TWO; 2]);
    let (mut a, mut b) = (None, None);
    for (i, ts) in [Some(20), None, Some(10)].into_iter().enumerate() {
        for (route, cursor) in [(A, &mut a), (B, &mut b)] {
            let before = traffic(&calls);
            let stats = tier.object_stats().unwrap();
            let p = d
                .recheck_page(route.0, route.1, 20, ONE, cursor.as_ref())
                .unwrap();
            let after = traffic(&calls);
            let gets = after.parts - before.parts;
            let bytes = after.bytes - before.bytes;
            let verified = tier.object_stats().unwrap().recovery_verified_bytes
                - stats.recovery_verified_bytes;
            eprintln!(
                "route={route:?} page={} examined={} GET={gets} bytes={bytes} verified={verified}",
                i + 1,
                p.examined
            );
            assert_eq!(p.examined, 1);
            assert_eq!(gets, usize::from(ts.is_some()));
            assert_eq!(p.items.len(), gets);
            assert_eq!(p.charged_bytes, bytes);
            assert_eq!(verified, bytes as u64);
            if let Some(ts) = ts {
                let item = &p.items[0];
                let meta = &item.meta;
                assert_eq!((meta.tablet_id, meta.scope_id), route);
                assert_eq!(meta.time_window.max_ts, ts);
                let key = receipt(item);
                let file = f.store.path().join(l1_part_filename(meta.part_id));
                let source = fs::read(file).unwrap();
                key.verify(&source).unwrap();
                assert_eq!(bytes, source.len());
                assert_eq!(
                    fs::read(f.objects.path().join(key.object_name())).unwrap(),
                    source
                );
            }
            *cursor = p.next.unwrap();
            assert_eq!(cursor.is_some(), i < 2);
            assert_eq!(d.in_flight().unwrap(), ArchiveBudget::default());
            assert_eq!(tier.read_budget_stats().unwrap().used_bytes, 0);
        }
    }
    assert_eq!(d.recorded_parts(), 4);
    let recovered = tier.object_stats().unwrap();
    calls.check(0, 4);
    for route in [A, B, A, B] {
        page(&mut d, route, false);
    }
    assert_eq!(tier.object_stats().unwrap(), recovered);
    calls.check(0, 4);
    eprintln!(
        "two ordinary rescans PUT=0 GET=0 bytes=0 records={}",
        d.recorded_parts()
    );
}

#[test]
fn failed_get_spends_its_bytes_and_the_end_can_still_have_missing_objects() {
    let f = Fixture::new();
    let bad = f.seal(A, 10, false);
    let good = f.seal(A, 20, true);
    let missing = f.seal(A, 30, false);
    f.seal(A, 31, false);
    let [first, second] = publish(&f, [&bad, &good]);
    let (tier, calls) = counted(f.directory(), LIMIT);
    let tier = tier.with_object_stats();
    let four = ArchiveBudget { parts: 4, ..TWO };
    let mut d = session(&f, &tier, [A], ONE, [four]);
    let warm = d.recheck_page(A.0, A.1, 10, four, None).unwrap();
    assert_eq!(warm.items.len(), 1);
    assert_eq!(receipt(&warm.items[0]), &first);
    let path = f.objects.path().join(first.object_name());
    let mut wrong = fs::read(&path).unwrap();
    wrong[0] ^= 1;
    fs::write(&path, &wrong).unwrap();

    // The second original fits a fresh page, but misses this one by one byte.
    let limit = ArchiveBudget {
        bytes: first.bytes() + second.bytes() - 1,
        ..four
    };
    let p = d.recheck_page(A.0, A.1, 30, limit, None).unwrap();
    assert_eq!(p.examined, 4);
    assert_eq!(p.charged_bytes, first.bytes());
    assert_eq!(p.items.len(), 1);
    assert_eq!(p.items[0].meta, bad);
    assert!(matches!(
        p.items[0].outcome,
        ArchiveOutcome::Failed(ContractError::CorruptFormat(_))
    ));
    assert_eq!(d.recorded_parts(), 0);
    calls.check(0, 2);
    assert_eq!(traffic(&calls).bytes, 2 * first.bytes());
    let next = p.next.unwrap().unwrap();
    let p = d.recheck_page(A.0, A.1, 30, four, Some(&next)).unwrap();
    assert_eq!(p.examined, 3);
    assert!(p.next.unwrap().is_none());
    assert_eq!(p.items.len(), 2);
    assert_eq!(p.items[0].meta, good);
    assert_eq!(receipt(&p.items[0]), &second);
    assert_eq!(p.items[1].meta, missing);
    assert!(matches!(
        p.items[1].outcome,
        ArchiveOutcome::Failed(ContractError::StorageIo(_))
    ));
    assert_eq!(p.charged_bytes, second.bytes() + f.len(&missing));
    assert_eq!(traffic(&calls).bytes, 2 * first.bytes() + p.charged_bytes);
    assert_eq!(d.recorded_parts(), 1);
    assert_eq!(
        tier.object_stats().unwrap().recovery_gets.verify_failures,
        1
    );
    assert_eq!(fs::read(path).unwrap(), wrong);
    let original = fs::read(f.store.path().join(l1_part_filename(bad.part_id))).unwrap();
    first.verify(&original).unwrap();
    calls.check(0, 4);

    // Even an individually oversized part yields a diagnostic and no GET.
    let tiny = ArchiveBudget { bytes: 1, ..four };
    let p = d.recheck_page(A.0, A.1, 20, tiny, None).unwrap();
    assert_eq!(p.items.len(), 2);
    assert!(p.items.iter().all(|item| matches!(
        item.outcome,
        ArchiveOutcome::Failed(ContractError::InvalidArgument(_))
    )));
    assert_eq!(p.charged_bytes, 0);
    assert!(p.next.unwrap().is_none());
    assert_eq!(d.recorded_parts(), 0);
    calls.check(0, 4);
}

#[test]
fn cursor_rejects_cross_route_cutoff_reopen_and_late_seal_before_get() {
    let f = Fixture::new();
    let [a, b] = [20, 30].map(|ts| f.seal(A, ts, false));
    publish(&f, [&a, &b]);
    let three = ArchiveBudget { parts: 3, ..TWO };
    let (tier, calls) = counted(f.directory(), LIMIT);
    let mut d = session(&f, &tier, [A, B, C], ONE, [three; 3]);
    let p = d.recheck_page(A.0, A.1, 30, ONE, None).unwrap();
    let cursor = p.next.unwrap().unwrap();
    {
        let _guard = f.pool.lock();
        for (route, cut) in [(B, 30), (C, 30), (A, 31), (OTHER, 30)] {
            assert!(matches!(
                d.recheck_page(route.0, route.1, cut, ONE, Some(&cursor)),
                Err(ContractError::InvalidArgument(_))
            ));
        }
        for limit in [
            ArchiveBudget { parts: 0, ..ONE },
            ArchiveBudget { bytes: 0, ..ONE },
        ] {
            assert!(matches!(
                d.recheck_page(A.0, A.1, 30, limit, None),
                Err(ContractError::InvalidArgument(_))
            ));
        }
        assert!(matches!(
            d.recheck_page(A.0, A.1, 30, ONE, Some(&cursor)),
            Err(ContractError::StorageIo(_))
        ));
    }
    calls.check(0, 1);
    assert_eq!(d.recorded_parts(), 1);
    drop(d);

    // Identical IDs, metadata and watermark in a different catalog allocation.
    let f = reopen(f);
    let mut d = session(&f, &tier, [A], ONE, [three]);
    assert!(d.recheck_page(A.0, A.1, 30, ONE, Some(&cursor)).is_err());
    calls.check(0, 1);
    let p = d.recheck_page(A.0, A.1, 30, ONE, None).unwrap();
    let next = p.next.unwrap().unwrap();
    let late = f.seal(A, 5, false);
    let [key] = publish(&f, [&late]);
    assert!(d.recheck_page(A.0, A.1, 30, ONE, Some(&next)).is_err());
    calls.check(0, 2);
    let p = d.recheck_page(A.0, A.1, 30, three, None).unwrap();
    assert!(p.next.unwrap().is_none());
    assert_eq!(p.items.len(), 3);
    assert_eq!(p.items[2].meta, late);
    assert_eq!(receipt(&p.items[2]), &key);
    assert_eq!(d.recorded_parts(), 3);
    calls.check(0, 5);
    page(&mut d, A, false);
    calls.check(0, 5);
}

struct SealDuringGet(Arc<Fixture>);

impl PartObjects for SealDuringGet {
    fn put_if_absent(&self, _: &ArchivedPart, _: &[u8]) -> io::Result<()> {
        panic!("unexpected upload during recovery")
    }

    fn get(&self, key: &ArchivedPart, dst: &mut [u8]) -> io::Result<()> {
        self.0.directory().get(key, dst)?;
        // seal starts with try_lock. The original remains valid, but the
        // formerly terminal page can no longer end this walk.
        self.0.seal(A, 5, false);
        Ok(())
    }
}

#[test]
fn new_publication_during_the_last_get_invalidates_the_page_outside_the_lock() {
    let f = Arc::new(Fixture::new());
    let first = f.seal(A, 10, false);
    publish(&f, [&first]);
    let (tier, calls) = counted(SealDuringGet(f.clone()), LIMIT);
    let tier = tier.with_object_stats();
    let mut d = session(&f, &tier, [A], ONE, [TWO]);
    let empty = d.record_usage();
    let p = d.recheck_page(A.0, A.1, 10, ONE, None).unwrap();
    assert_eq!(p.items.len(), 1);
    assert_eq!(p.items[0].meta, first);
    assert!(matches!(p.items[0].outcome, ArchiveOutcome::Stale));
    assert!(p.next.is_err());
    assert_eq!(tier.object_stats().unwrap().recovery_receipts, 1);
    assert_eq!(d.recorded_parts(), 0);
    assert_eq!(d.record_usage(), empty);
    assert_eq!(tier.read_budget_stats().unwrap().used_bytes, 0);
    calls.check(0, 1);
}

#[test]
fn pending_upload_global_loans_record_shares_and_body_refusals_stay_charged() {
    let f = Fixture::new();
    let a = f.seal(A, 10, false);
    let b = f.seal(B, 10, false);
    let extra = f.seal(B, 20, true);
    let [key, _] = publish(&f, [&b, &extra]);
    let (objects, gate) = Gate::paused(&f);
    let (tier, calls) = counted(objects, LIMIT);
    let bytes = f.len(&a) + f.len(&b);
    let short = ArchiveBudget {
        bytes: bytes - 1,
        ..TWO
    };
    let exact = ArchiveBudget { bytes, ..TWO };
    for (i, work) in [ONE, short, exact].into_iter().enumerate() {
        let mut d = session(&f, &tier, [A, B], work, [TWO, ONE]);
        f.enqueue(&mut d, &a);
        gate.started();
        let pending = d.in_flight().unwrap();
        let same = d.recheck_page(A.0, A.1, 20, TWO, None).unwrap();
        assert!(matches!(
            same.items[0].outcome,
            ArchiveOutcome::Failed(ContractError::InvalidArgument("cold archive part pending"))
        ));
        let p = d.recheck_page(B.0, B.1, 20, TWO, None).unwrap();
        assert!(p.next.unwrap().is_none());
        assert_eq!(p.items.len(), 2);
        let accepted = usize::from(work == exact);
        if work == exact {
            assert_eq!(receipt(&p.items[0]), &key);
            assert!(matches!(
                p.items[1].outcome,
                ArchiveOutcome::Failed(ContractError::InvalidArgument(
                    "cold incremental record count exhausted"
                ))
            ));
        } else {
            assert!(p.items.iter().all(|item| matches!(
                item.outcome,
                ArchiveOutcome::Failed(ContractError::InvalidArgument(_))
            )));
        }
        assert_eq!(d.recorded_parts(), accepted);
        assert_eq!(d.record_usage().parts, 1 + accepted);
        assert_eq!(d.in_flight().unwrap(), pending);
        calls.check(i + 1, i + accepted);
        gate.finish();
        complete(&mut d, &a);
        calls.check(i + 1, i + 1 + accepted);
        // The normal turn still belongs to B. Its two files cannot borrow A's share.
        assert!(turn(&mut d, B).result.is_err());
    }

    let (tier, calls) = counted(f.directory(), 0);
    let mut d = session(&f, &tier, [B], ONE, [TWO]);
    let p = d.recheck_page(B.0, B.1, 20, TWO, None).unwrap();
    assert_eq!(p.items.len(), 2);
    assert!(p.items.iter().all(|item| matches!(
        item.outcome,
        ArchiveOutcome::Failed(ContractError::StorageIo(_))
    )));
    assert_eq!(tier.read_budget_stats().unwrap().rejections, 2);
    assert_eq!(d.recorded_parts(), 0);
    calls.check(0, 0);
}

#[test]
fn a_mixed_epoch_original_without_committed_visibility_is_reported_without_get() {
    let f = Fixture::new();
    let old = f.seal(A, 10, false);
    f.pool
        .lock()
        .advance_incumbent_epoch(A.0, Epoch(2))
        .unwrap();
    let new = f.seal(A, 20, false);
    let policy = ScopeTierConfig::default().default_policy_for_tier(ScopeTier::Small);
    let merged = f
        .pool
        .lock()
        .compact_l1_parts(A.0, &[old.part_id, new.part_id], 1, policy)
        .unwrap();
    let CompactionExecution::Merged { output: (_, m), .. } = merged else {
        panic!("expected mixed-epoch merge");
    };
    assert_ne!(m.min_origin.epoch, m.max_origin.epoch);
    let [key] = publish(&f, [&m]);
    let (tier, calls) = counted(f.directory(), LIMIT);
    let mut d = session(&f, &tier, [A], ONE, [ONE]);
    let p = d.recheck_page(A.0, A.1, 20, ONE, None).unwrap();
    assert_eq!(receipt(&p.items[0]), &key);
    f.write_with_commit(A, 30, false, false);
    let blocked = d.recheck_page(A.0, A.1, 20, ONE, None).unwrap();
    assert_eq!(blocked.items[0].meta, m);
    assert!(matches!(
        blocked.items[0].outcome,
        ArchiveOutcome::Failed(ContractError::InvalidArgument(
            "cold recovery part awaiting committed visibility"
        ))
    ));
    assert!(blocked.next.unwrap().is_none());
    assert_eq!(blocked.charged_bytes, 0);
    assert_eq!(d.recorded_parts(), 0);
    calls.check(0, 1);
    {
        let mut pool = f.pool.lock();
        let seq = pool.tablet_fence_state(A.0).unwrap().durable_seq;
        pool.advance_committed_seq(A.0, Epoch(2), seq).unwrap();
    }
    let p = d.recheck_page(A.0, A.1, 20, ONE, None).unwrap();
    assert_eq!(receipt(&p.items[0]), &key);
    assert_eq!(d.recorded_parts(), 1);
    calls.check(0, 2);
}
