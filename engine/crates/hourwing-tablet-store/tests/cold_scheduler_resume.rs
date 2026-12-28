// SPDX-License-Identifier: Apache-2.0

// The scheduler fixture and its WAL, compaction and collection helpers are
// private to that integration test. Filter on resume:: to run just these cases.
include!("cold_scheduler.rs");

mod resume {
    use super::*;
    use std::path::Path;

    fn open_pool(root: &Path) -> Pool {
        Pool::open(
            RealFs::default(),
            root,
            Arc::new(SimClock::new(1_000_000)),
            TabletPoolConfig::default(),
        )
        .unwrap()
    }

    fn publish(f: &Fixture, meta: SingleScopePartMeta) -> ArchivedPart {
        f.tier()
            .try_archive(f.store.path(), meta)
            .unwrap()
            .recv_timeout(TIMEOUT)
            .unwrap()
            .unwrap()
    }

    fn restarted() -> (Fixture, SingleScopePartMeta, ArchivedPart) {
        let f = Fixture::new();
        let receipt = publish(&f, f.seal(10));
        let Fixture {
            pool,
            store,
            objects,
        } = f;
        drop(pool);
        let pool = open_pool(store.path());
        let meta = pool.l1_parts(TABLET).unwrap().pop().unwrap();
        let f = Fixture {
            pool: Mutex::new(pool),
            store,
            objects,
        };
        (f, meta, receipt)
    }

    #[derive(Default)]
    struct Calls {
        gets: AtomicUsize,
        puts: AtomicUsize,
        pause: Mutex<Option<(mpsc::Sender<()>, mpsc::Receiver<()>)>>,
    }

    impl Calls {
        fn check(&self, gets: usize, puts: usize) {
            assert_eq!(self.gets.load(Ordering::SeqCst), gets);
            assert_eq!(self.puts.load(Ordering::SeqCst), puts);
        }

        // Stop after reading real object bytes but before returning them. The
        // caller can exercise the pool without sleeps or a second scheduler.
        fn during_get(
            &self,
            scheduler: &mut Scheduler<'_, Observed>,
            id: u64,
            change: impl FnOnce(),
        ) -> hourwing_tablet_contract::Result<(SingleScopePartMeta, ArchivedPart)> {
            let (entered, started) = mpsc::channel();
            let (release, wait) = mpsc::channel();
            *self.pause.lock() = Some((entered, wait));
            thread::scope(|scope| {
                let job = scope.spawn(|| scheduler.resume_part(id, 10));
                started.recv_timeout(TIMEOUT).unwrap();
                change();
                release.send(()).unwrap();
                job.join().unwrap()
            })
        }
    }

    struct Observed {
        dir: DirectoryObjects,
        calls: Arc<Calls>,
    }

    impl PartObjects for Observed {
        fn put_if_absent(&self, part: &ArchivedPart, bytes: &[u8]) -> io::Result<()> {
            self.calls.puts.fetch_add(1, Ordering::SeqCst);
            self.dir.put_if_absent(part, bytes)
        }

        fn get(&self, part: &ArchivedPart, dst: &mut [u8]) -> io::Result<()> {
            self.calls.gets.fetch_add(1, Ordering::SeqCst);
            self.dir.get(part, dst)?;
            let pause = self.calls.pause.lock().take();
            if let Some((entered, wait)) = pause {
                entered.send(()).unwrap();
                wait.recv_timeout(TIMEOUT).unwrap();
            }
            Ok(())
        }
    }

    fn observe(f: &Fixture, limit: usize) -> (ColdTier<Observed>, Arc<Calls>) {
        let calls = Arc::new(Calls::default());
        let backend = Observed {
            dir: DirectoryObjects::open(f.objects.path()).unwrap(),
            calls: calls.clone(),
        };
        (ColdTier::start(backend, limit, 0).unwrap(), calls)
    }

    #[test]
    fn restart_skips_only_the_verified_file_and_get_does_not_block_wal_commit() {
        let (f, old, receipt) = restarted();
        let original = fs::read(f.path(&old)).unwrap();
        let (tier, calls) = observe(&f, LIMIT);
        let mut s = f.schedule(&tier, TWO);
        let hit = calls
            .during_get(&mut s, old.part_id, || {
                // Fixture::write takes a try-lock and checks the WAL sync and ack.
                f.write(TABLET, SCOPE, 20, None, true);
                let pool = f.pool.try_lock().unwrap();
                let fence = pool.tablet_fence_state(TABLET).unwrap();
                assert_eq!(fence.committed_seq, TabletSeq(2));
            })
            .unwrap();
        assert_eq!(hit, (old.clone(), receipt));
        assert_eq!(s.in_flight(), ArchiveBudget::default());
        let round = s.try_schedule(i64::MAX).unwrap();
        assert!(!round.busy && !round.more);
        assert_eq!(
            (round.queued.parts, round.failed, round.too_large),
            (0, 0, 0)
        );
        calls.check(1, 0);

        let new = f.flush();
        assert_eq!(s.try_schedule(20).unwrap().queued.parts, 1);
        f.verify(&tier, one(&mut s), &new);
        assert_eq!(s.try_schedule(20).unwrap().queued.parts, 0);
        calls.check(3, 1); // Recovery, worker readback and verify's cold open.
        assert_eq!(fs::read(f.path(&old)).unwrap(), original);
        // No startup hook, persistent skip list or tier-wide suppression.
        let mut fresh = f.schedule(&tier, TWO);
        assert_eq!(fresh.try_schedule(10).unwrap().queued.parts, 1);
        assert!(matches!(
            one(&mut fresh).outcome,
            ArchiveOutcome::Archived(_)
        ));
        calls.check(4, 2);
    }

    #[test]
    fn missing_and_corrupt_objects_never_mask_a_later_explicit_upload() {
        for missing in [false, true] {
            let (f, old, receipt) = restarted();
            let path = f.objects.path().join(receipt.object_name());
            let original = fs::read(&path).unwrap();
            let (tier, calls) = observe(&f, LIMIT);
            let mut s = f.schedule(&tier, TWO);
            s.resume_part(old.part_id, 10).unwrap();
            let mut damaged = original.clone();
            damaged[0] ^= 1;
            if missing {
                fs::remove_file(&path).unwrap();
                assert!(matches!(
                    s.resume_part(old.part_id, 10),
                    Err(ContractError::StorageIo(_))
                ));
                assert!(!path.exists());
            } else {
                fs::write(&path, &damaged).unwrap();
                assert!(matches!(
                    s.resume_part(old.part_id, 10),
                    Err(ContractError::CorruptFormat(_))
                ));
                assert_eq!(fs::read(&path).unwrap(), damaged);
            }
            calls.check(2, 0);
            assert_eq!(fs::read(f.path(&old)).unwrap(), original);
            assert_eq!(s.try_schedule(10).unwrap().queued.parts, 1);
            let done = one(&mut s);
            if missing {
                assert!(matches!(done.outcome, ArchiveOutcome::Archived(_)));
                assert_eq!(fs::read(&path).unwrap(), original);
            } else {
                assert!(matches!(
                    done.outcome,
                    ArchiveOutcome::Failed(ContractError::CorruptFormat(_))
                ));
                assert_eq!(fs::read(&path).unwrap(), damaged);
            }
            calls.check(3, 1);
        }
    }

    #[test]
    fn only_committed_catalog_candidates_with_a_valid_local_file_reach_get() {
        let (f, old, _) = restarted();
        f.write(OTHER, SCOPE, 2, None, true);
        let other_tablet = f.flush();
        f.write(TABLET, ScopeId(8), 3, None, true);
        let other_scope = f.flush();
        f.write(TABLET, SCOPE, 4, None, false);
        let uncommitted = f.flush();
        let (tier, calls) = observe(&f, LIMIT);
        let mut s = f.schedule(&tier, TWO);
        for (id, through) in [
            (old.part_id, 9),
            (other_tablet.part_id, 10),
            (other_scope.part_id, 10),
            (uncommitted.part_id, 10),
            (u64::MAX, i64::MAX),
        ] {
            assert!(matches!(
                s.resume_part(id, through),
                Err(ContractError::InvalidArgument(_))
            ));
        }
        {
            let _guard = f.pool.lock();
            assert!(matches!(
                s.resume_part(old.part_id, 10),
                Err(ContractError::StorageIo(_))
            ));
        }
        let source = f.path(&old);
        let mut bytes = fs::read(&source).unwrap();
        fs::remove_file(&source).unwrap();
        assert!(matches!(
            s.resume_part(old.part_id, 10),
            Err(ContractError::StorageIo(_))
        ));
        bytes[0] ^= 1;
        fs::write(&source, &bytes).unwrap();
        assert!(s.resume_part(old.part_id, 10).is_err());
        assert_eq!(fs::read(source).unwrap(), bytes);
        calls.check(0, 0);
    }

    #[test]
    fn admission_counts_uncollected_uploads_and_does_not_consume_them() {
        let (f, first, receipt) = restarted();
        let second = f.seal(20);
        let x = receipt.bytes();
        let y = publish(&f, second.clone()).bytes();
        for (limit, budget) in [
            (LIMIT, ArchiveBudget { parts: 0, ..TWO }),
            (LIMIT, ArchiveBudget { bytes: 0, ..TWO }),
            (
                LIMIT,
                ArchiveBudget {
                    bytes: x - 1,
                    ..TWO
                },
            ),
            (x - 1, TWO),
        ] {
            let (tier, calls) = observe(&f, limit);
            let mut s = f.schedule(&tier, budget);
            assert!(matches!(
                s.resume_part(first.part_id, 10),
                Err(ContractError::InvalidArgument(_))
            ));
            calls.check(0, 0);
        }
        for (parts, bytes, fits) in [(1, x + y, false), (2, x + y - 1, false), (2, x + y, true)] {
            let (tier, calls) = observe(&f, LIMIT);
            let mut s = f.schedule(&tier, ArchiveBudget { parts, bytes });
            let queued = s.try_schedule(10).unwrap().queued;
            assert_eq!(queued, ArchiveBudget { parts: 1, bytes: x });
            assert!(matches!(
                s.resume_part(first.part_id, 10),
                Err(ContractError::InvalidArgument(_))
            ));
            let result = s.resume_part(second.part_id, 20);
            if fits {
                assert_eq!(result.unwrap().0, second);
            } else {
                assert!(matches!(result, Err(ContractError::InvalidArgument(_))));
            }
            assert_eq!(s.in_flight(), queued);
            assert_eq!(one(&mut s).meta, first);
            calls.check(if fits { 2 } else { 1 }, 1);
            let round = s.try_schedule(20).unwrap();
            if fits {
                assert_eq!(round.queued.parts, 0);
            } else {
                assert_eq!(round.queued.parts, 1);
                assert_eq!(one(&mut s).meta, second);
            }
        }
    }

    #[test]
    fn growth_during_get_never_marks_the_source_or_retries_the_get() {
        let (f, old, receipt) = restarted();
        let path = f.path(&old);
        let reserved = receipt.bytes();
        let (tier, calls) = observe(&f, reserved + 1);
        let mut s = f.schedule(
            &tier,
            ArchiveBudget {
                parts: 1,
                bytes: reserved,
            },
        );
        let file = fs::OpenOptions::new().write(true).open(&path).unwrap();
        let result = calls.during_get(&mut s, old.part_id, || {
            file.set_len((reserved + 1) as u64).unwrap();
        });
        assert!(matches!(result, Err(ContractError::CorruptFormat(_))));
        assert_eq!(s.in_flight(), ArchiveBudget::default());
        let round = s.try_schedule(10).unwrap();
        assert_eq!((round.queued.parts, round.too_large), (0, 1));
        calls.check(1, 0);
        file.set_len(reserved as u64).unwrap();
        assert_eq!(s.try_schedule(10).unwrap().queued.parts, 1);
        assert!(matches!(
            one(&mut s).outcome,
            ArchiveOutcome::Archived(part) if part == receipt
        ));
        calls.check(2, 1);
    }

    #[test]
    fn identical_catalog_in_a_reopened_pool_is_a_new_generation() {
        let (f, old, _) = restarted();
        let (tier, calls) = observe(&f, LIMIT);
        let mut s = f.schedule(&tier, TWO);
        let result = calls.during_get(&mut s, old.part_id, || {
            // Close the old pool before reopening the very same directory.
            // The filename, inode, full metadata and encoded bytes all survive.
            let spare = tempdir().unwrap();
            let mut guard = f.pool.try_lock().unwrap();
            drop(std::mem::replace(&mut *guard, open_pool(spare.path())));
            *guard = open_pool(f.store.path());
            assert_eq!(guard.l1_parts(TABLET).unwrap(), vec![old.clone()]);
        });
        assert!(matches!(result, Err(ContractError::StorageIo(_))));
        calls.check(1, 0);
        assert_eq!(s.try_schedule(10).unwrap().queued.parts, 1);
        assert!(matches!(one(&mut s).outcome, ArchiveOutcome::Archived(_)));
        calls.check(2, 1);
    }

    #[test]
    fn same_id_cannot_inherit_a_hit_after_an_inode_or_sample_change() {
        let (f, old, receipt) = restarted();
        let path = f.path(&old);
        let (tier, calls) = observe(&f, LIMIT);
        let mut s = f.schedule(&tier, TWO);
        let result = calls.during_get(&mut s, old.part_id, || {
            let replacement = path.with_extension("replacement");
            fs::copy(&path, &replacement).unwrap();
            fs::rename(replacement, &path).unwrap();
        });
        assert!(matches!(result, Err(ContractError::CorruptFormat(_))));
        calls.check(1, 0);
        assert_eq!(s.try_schedule(10).unwrap().queued.parts, 1);
        assert!(matches!(one(&mut s).outcome, ArchiveOutcome::Archived(_)));

        let file = RealFs::default().open(&path, Open::READ).unwrap();
        let mut rows = L1PartReader::open(file)
            .unwrap()
            .read_all_samples()
            .unwrap();
        rows[0].value = SampleValue::Float(99.0);
        let (bytes, meta) = encode_l1_part_bytes(
            L1PartBuildParams {
                part_id: old.part_id,
                tablet_id: TABLET,
                scope_id: SCOPE,
                level: old.level,
                hash_shard: old.hash_shard,
                zstd_level: 1,
            },
            rows,
        )
        .unwrap();
        assert_eq!(meta, old);
        fs::write(&path, &bytes).unwrap();
        assert!(matches!(
            s.resume_part(old.part_id, 10),
            Err(ContractError::StorageIo(_))
        ));
        calls.check(3, 1);
        assert_eq!(s.try_schedule(10).unwrap().queued.parts, 1);
        assert_ne!(f.verify(&tier, one(&mut s), &meta), receipt);
        calls.check(5, 2);
    }

    #[test]
    fn a_busy_pool_or_changed_epoch_at_recheck_cannot_seed_a_hit() {
        for busy in [true, false] {
            let (f, old, _) = restarted();
            let (tier, calls) = observe(&f, LIMIT);
            let mut s = f.schedule(&tier, TWO);
            let mut held = None;
            let result = calls.during_get(&mut s, old.part_id, || {
                let mut guard = f.pool.try_lock().unwrap();
                if busy {
                    held = Some(guard);
                } else {
                    guard.advance_incumbent_epoch(TABLET, Epoch(2)).unwrap();
                }
            });
            drop(held);
            assert!(matches!(result, Err(ContractError::StorageIo(_))));
            calls.check(1, 0);
            assert_eq!(s.try_schedule(10).unwrap().queued.parts, 1);
            assert!(matches!(one(&mut s).outcome, ArchiveOutcome::Archived(_)));
            calls.check(2, 1);
        }
    }

    #[test]
    fn losing_visibility_during_get_rejects_even_an_unchanged_file() {
        let (f, old, _) = restarted();
        let original = fs::read(f.path(&old)).unwrap();
        let (tier, calls) = observe(&f, LIMIT);
        let mut s = f.schedule(&tier, TWO);
        let result = calls.during_get(&mut s, old.part_id, || {
            f.pool
                .try_lock()
                .unwrap()
                .fence_tablet(TABLET, Epoch(2))
                .unwrap();
        });
        assert!(matches!(result, Err(ContractError::InvalidArgument(_))));
        assert!(s.resume_part(old.part_id, 10).is_err());
        assert_eq!(s.try_schedule(10).unwrap().queued.parts, 0);
        assert_eq!(fs::read(f.path(&old)).unwrap(), original);
        calls.check(1, 0);
    }

    #[test]
    fn compaction_retires_the_candidate_but_the_merge_still_uploads() {
        let (f, first, _) = restarted();
        let second = f.seal(20);
        let (tier, calls) = observe(&f, LIMIT);
        let mut s = f.schedule(&tier, TWO);
        let result = calls.during_get(&mut s, first.part_id, || {
            let policy = ScopeTierConfig::default().default_policy_for_tier(ScopeTier::Small);
            let merged = f
                .pool
                .try_lock()
                .unwrap()
                .compact_l1_parts(TABLET, &[first.part_id, second.part_id], 1, policy)
                .unwrap();
            assert!(matches!(merged, CompactionExecution::Merged { .. }));
        });
        assert!(result.is_err());
        assert!(matches!(
            s.resume_part(first.part_id, 20),
            Err(ContractError::InvalidArgument(_))
        ));
        calls.check(1, 0);
        let live = f.pool.lock().l1_parts(TABLET).unwrap();
        assert_eq!(live.len(), 1);
        assert_eq!(s.try_schedule(20).unwrap().queued.parts, 1);
        f.verify(&tier, one(&mut s), &live[0]);
        calls.check(3, 1);
    }

    #[test]
    fn recovered_and_uploaded_stamps_share_the_last_128_successes() {
        let (f, old, _) = restarted();
        let (tier, calls) = observe(&f, LIMIT);
        let mut s = f.schedule(&tier, TWO);
        s.resume_part(old.part_id, 10).unwrap();
        for ts in 11..=137 {
            let next = f.seal(ts);
            assert_eq!(s.try_schedule(ts).unwrap().queued.parts, 1);
            let done = one(&mut s);
            assert_eq!(done.meta, next);
            assert!(matches!(done.outcome, ArchiveOutcome::Archived(_)));
            if ts == 11 {
                // Rechecking an upload cannot take a second slot and evict old early.
                s.resume_part(next.part_id, ts).unwrap();
            }
        }
        assert_eq!(s.try_schedule(10).unwrap().queued.parts, 0);
        calls.check(129, 127);
        let last = f.seal(138);
        publish(&f, last.clone());
        // Pause the ordinary pass after 128 probes. Recovery of the 129th
        // stamp evicts old without resetting the cursor to the start.
        let page = s.try_schedule(138).unwrap();
        assert!(page.more);
        assert_eq!(page.queued.parts, 0);
        s.resume_part(last.part_id, 138).unwrap();
        let end = s.try_schedule(138).unwrap();
        assert!(!end.more);
        assert_eq!(end.queued.parts, 0);
        assert_eq!(s.try_schedule(10).unwrap().queued.parts, 1);
        assert_eq!(one(&mut s).meta, old);
        calls.check(131, 128);
    }
}
