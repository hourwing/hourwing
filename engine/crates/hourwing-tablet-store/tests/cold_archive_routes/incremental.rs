// SPDX-License-Identifier: Apache-2.0

#[path = "incremental/recovery.rs"]
mod recovery;
mod recovery_limit {
    // Keep the directory fixtures and traffic assertions private to these tests.
    include!("incremental/recovery_limit.rs");

    mod recovery_round {
        include!("incremental/recovery_round.rs");
    }
}
#[path = "incremental/recovery_page.rs"]
mod recovery_page;

use super::*;
use hourwing_faultfs::{Fs, Open};
use hourwing_tablet_store::{
    encode_l1_part_bytes, l1_part::cold::ArchiveScheduler, L1PartBuildParams, L1PartReader,
};
use std::sync::atomic::{AtomicUsize, Ordering};

type Session<'a, S> = Driver<'a, S, true>;
const ONE: ArchiveBudget = ArchiveBudget { parts: 1, ..TWO };

#[derive(Default)]
struct Calls {
    puts: AtomicUsize,
    gets: AtomicUsize,
    get_bytes: AtomicUsize,
}

impl Calls {
    fn check(&self, puts: usize, gets: usize) {
        assert_eq!(self.puts.load(Ordering::SeqCst), puts);
        assert_eq!(self.gets.load(Ordering::SeqCst), gets);
    }
}

struct Counted<S> {
    inner: S,
    calls: Arc<Calls>,
}

impl<S: PartObjects> PartObjects for Counted<S> {
    fn put_if_absent(&self, part: &ArchivedPart, bytes: &[u8]) -> io::Result<()> {
        self.calls.puts.fetch_add(1, Ordering::SeqCst);
        self.inner.put_if_absent(part, bytes)
    }

    fn get(&self, part: &ArchivedPart, dst: &mut [u8]) -> io::Result<()> {
        self.calls.gets.fetch_add(1, Ordering::SeqCst);
        self.calls.get_bytes.fetch_add(dst.len(), Ordering::SeqCst);
        self.inner.get(part, dst)
    }
}

fn counted<S: PartObjects>(inner: S, body: usize) -> (ColdTier<Counted<S>>, Arc<Calls>) {
    let calls = Arc::new(Calls::default());
    let objects = Counted {
        inner,
        calls: calls.clone(),
    };
    let tier = ColdTier::start_with_shared_body_budget(objects, LIMIT, 0, body).unwrap();
    (tier, calls)
}

fn session<'a, S: PartObjects, const N: usize>(
    f: &'a Fixture,
    tier: &'a ColdTier<S>,
    routes: [Route; N],
    limit: ArchiveBudget,
    shares: [ArchiveBudget; N],
) -> Session<'a, S> {
    let records = ArchiveBudget {
        parts: shares.iter().map(|s| s.parts).sum(),
        bytes: shares.iter().map(|s| s.bytes).sum(),
    };
    Driver::new_incremental(tier, &f.pool, &routes, limit, records, &shares).unwrap()
}

fn weak_bytes(meta: &SingleScopePartMeta) -> usize {
    meta.series_bitmap
        .index_stamp(&meta.series_time_bounds)
        .retained_bytes()
}

fn slot_bytes(f: &Fixture, tier: &ColdTier<impl PartObjects>, parts: usize) -> usize {
    let share = ArchiveBudget { parts, ..TWO };
    ArchiveScheduler::new_incremental(tier, &f.pool, A.0, A.1, ONE, share)
        .unwrap()
        .record_usage()
        .bytes
}

fn complete(d: &mut Session<'_, impl PartObjects>, meta: &SingleScopePartMeta) -> ArchivedPart {
    let records = d.record_usage();
    let successes = d.recorded_parts();
    assert_eq!(records.parts, successes + d.in_flight().unwrap().parts);
    let done = collect_one(d);
    assert_eq!(&done.meta, meta);
    assert_eq!(d.recorded_parts(), successes + 1);
    assert_eq!(d.record_usage(), records);
    match done.outcome {
        ArchiveOutcome::Archived(key) => key,
        other => panic!("unexpected outcome {other:?}"),
    }
}

fn page(d: &mut Session<'_, impl PartObjects>, route: Route, more: bool) {
    let step = turn(d, route);
    assert_eq!(step.deferred, 0);
    let round = step.result.unwrap();
    assert_eq!(round.queued, ArchiveBudget::default());
    assert_eq!((round.too_large, round.failed), (0, 0));
    assert!(!round.busy && round.more == more, "{round:?}");
}

// Replace the inode and data while preserving the catalog entry and part ID.
fn replace(f: &Fixture, meta: &SingleScopePartMeta) {
    let path = f.store.path().join(l1_part_filename(meta.part_id));
    let file = RealFs::default().open(&path, Open::READ).unwrap();
    let mut rows = L1PartReader::open(file)
        .unwrap()
        .read_all_samples()
        .unwrap();
    rows[0].value = SampleValue::Float(999.0);
    let (bytes, replacement) = encode_l1_part_bytes(
        L1PartBuildParams {
            part_id: meta.part_id,
            tablet_id: meta.tablet_id,
            scope_id: meta.scope_id,
            level: meta.level,
            hash_shard: meta.hash_shard,
            zstd_level: 1,
        },
        rows,
    )
    .unwrap();
    assert_eq!(&replacement, meta);
    let tmp = path.with_extension("replacement");
    fs::write(&tmp, bytes).unwrap();
    fs::rename(tmp, path).unwrap();
}

#[test]
fn registration_checks_the_whole_partition_before_lending_work() {
    let f = Fixture::new();
    let (tier, calls) = counted(f.directory(), LIMIT);
    let half = ArchiveBudget {
        bytes: LIMIT / 2,
        ..ONE
    };
    let max = ArchiveBudget {
        parts: usize::MAX,
        bytes: usize::MAX,
    };
    let reject = |routes: &[Route], limit, records, shares: &[ArchiveBudget]| {
        assert!(matches!(
            Driver::new_incremental(&tier, &f.pool, routes, limit, records, shares),
            Err(ContractError::InvalidArgument(_))
        ));
    };
    reject(&[], TWO, TWO, &[]);
    reject(&[A, A], TWO, TWO, &[half, half]);
    reject(&[A, (TabletId::INVALID, B.1)], TWO, TWO, &[half, half]);
    reject(&[A, B], TWO, TWO, &[half]);
    reject(&[A], TWO, TWO, &[half, half]);
    for empty in [
        ArchiveBudget { parts: 0, ..half },
        ArchiveBudget { bytes: 0, ..half },
    ] {
        reject(&[A, B], empty, TWO, &[half, half]);
        reject(&[A, B], TWO, TWO, &[half, empty]);
    }
    let too_small = ArchiveBudget { bytes: 1, ..half };
    reject(&[A, B], TWO, TWO, &[half, too_small]);
    reject(&[A, B], TWO, ONE, &[half, half]);
    let short = ArchiveBudget {
        bytes: LIMIT - 1,
        ..TWO
    };
    reject(&[A, B], TWO, short, &[half, half]);
    reject(&[A, B], TWO, max, &[half, max]);
    let huge = ArchiveBudget {
        bytes: usize::MAX,
        ..half
    };
    reject(&[A, B], TWO, max, &[half, huge]);

    let _guard = f.pool.lock();
    let d = Driver::new_incremental(&tier, &f.pool, &[A, C], TWO, TWO, &[half, half]).unwrap();
    assert_eq!(d.in_flight().unwrap(), ArchiveBudget::default());
    assert_eq!(d.recorded_parts(), 0);
    assert_eq!(d.record_usage().parts, 0);
    assert_eq!(d.record_usage().bytes, 2 * slot_bytes(&f, &tier, 1));
    assert!(d.record_usage().bytes > 0 && d.record_usage().bytes <= TWO.bytes);
    calls.check(0, 0);
}

#[test]
fn alternating_129_part_route_rescans_without_io_and_only_puts_changed_sources() {
    let f = Fixture::new();
    let parts: Vec<_> = (10..=138).map(|ts| f.seal(A, ts, false)).collect();
    let b = f.seal(B, 10, false);
    f.seal(C, 1, false); // Same tablet as A, outside the authorization list.
    let (tier, calls) = counted(f.directory(), LIMIT);
    let big = ArchiveBudget { parts: 130, ..TWO };
    let mut d = session(&f, &tier, [A, B], ONE, [big, TWO]);
    let base = slot_bytes(&f, &tier, 130) + slot_bytes(&f, &tier, 2);
    assert_eq!(d.record_usage().bytes, base);

    f.enqueue(&mut d, &parts[0]);
    busy(&mut d, B); // The single shared slot stays charged until collection.
    let first = complete(&mut d, &parts[0]);
    f.enqueue(&mut d, &b);
    complete(&mut d, &b);
    for part in &parts[1..] {
        f.enqueue(&mut d, part);
        complete(&mut d, part);
        page(&mut d, B, false);
    }
    let full = d.record_usage();
    assert_eq!(d.recorded_parts(), 130);
    assert_eq!(full.parts, 130);
    assert_eq!(
        full.bytes,
        base + weak_bytes(&b) + parts.iter().map(weak_bytes).sum::<usize>()
    );
    calls.check(130, 130);
    for more in [true, false] {
        page(&mut d, A, more);
        page(&mut d, B, false);
    }
    assert_eq!(d.record_usage(), full);
    calls.check(130, 130);

    // A's cursor is past the late head. B can publish a new seal between pages.
    page(&mut d, A, true);
    let late = f.seal(A, 5, false);
    let next = f.seal(B, 20, false);
    f.enqueue(&mut d, &next);
    complete(&mut d, &next);
    page(&mut d, A, true);
    page(&mut d, B, false);
    f.enqueue(&mut d, &late);
    complete(&mut d, &late);
    page(&mut d, B, false);
    for more in [true, false] {
        page(&mut d, A, more);
        page(&mut d, B, false);
    }
    let all = d.record_usage();
    assert_eq!(all.parts, 132);
    assert_eq!(
        all.bytes,
        full.bytes + weak_bytes(&late) + weak_bytes(&next)
    );
    assert!(all.bytes <= big.bytes + TWO.bytes);
    calls.check(132, 132);

    replace(&f, &parts[0]);
    f.enqueue(&mut d, &parts[0]);
    assert_eq!(d.recorded_parts(), 131);
    let changed = complete(&mut d, &parts[0]);
    assert_ne!(changed, first);
    assert_eq!(
        fs::read(f.objects.path().join(changed.object_name())).unwrap(),
        fs::read(f.store.path().join(l1_part_filename(parts[0].part_id))).unwrap()
    );
    page(&mut d, B, false);
    page(&mut d, A, false);
    page(&mut d, B, false);
    assert_eq!(d.record_usage(), all);
    calls.check(133, 133);
}

#[test]
fn a_short_share_cannot_spend_another_routes_spare_bytes_or_slots() {
    let f = Fixture::new();
    let [a, extra] = [10, 20].map(|ts| f.seal(A, ts, false));
    let [b, next] = [10, 20].map(|ts| f.seal(B, ts, false));
    let (tier, calls) = counted(f.directory(), LIMIT);
    let needed = slot_bytes(&f, &tier, 2) + weak_bytes(&a) + weak_bytes(&extra);
    let short = ArchiveBudget {
        bytes: needed - 1,
        ..TWO
    };
    let spare = ArchiveBudget { parts: 3, ..TWO };
    for share in [ONE, short] {
        let mut d = session(&f, &tier, [A, B], TWO, [share, spare]);
        let early = d.try_schedule(10);
        assert_eq!((early.tablet_id, early.scope_id), A);
        assert_eq!(early.result.unwrap().queued.parts, 1);
        complete(&mut d, &a);
        for part in [&b, &next] {
            f.enqueue(&mut d, part);
            let pending = d.record_usage();
            let used = d.in_flight().unwrap();
            assert!(matches!(
                turn(&mut d, A).result,
                Err(ContractError::InvalidArgument(_))
            ));
            assert_eq!(d.record_usage(), pending);
            assert_eq!(d.in_flight().unwrap(), used);
            complete(&mut d, part);
        }
        page(&mut d, B, false);
        let narrow = d.try_schedule(10).result.unwrap();
        assert!(!narrow.busy && !narrow.more);
        assert_eq!(narrow.queued.parts, 0);
        assert_eq!(d.recorded_parts(), 3);
    }
    calls.check(6, 6);
}

#[test]
fn slow_and_failed_puts_keep_separate_source_record_and_body_reservations() {
    let f = Fixture::new();
    let a = f.seal(A, 10, false);
    let b = f.seal(B, 20, true);
    let c = f.seal(C, 30, false);
    let bytes = (f.len(&a) + f.len(&c)).max(f.len(&b));
    assert!(bytes < f.len(&a) + f.len(&b));
    let (objects, gate) = Gate::paused(&f);
    let (tier, calls) = counted(objects, 2 * bytes);
    let slot = slot_bytes(&f, &tier, 1);
    let shares = [&a, &b, &c].map(|meta| ArchiveBudget {
        parts: 1,
        bytes: slot + weak_bytes(meta),
    });
    let mut d = session(&f, &tier, [A, B, C], ArchiveBudget { bytes, ..TWO }, shares);
    let base = d.record_usage();
    assert_eq!(base.bytes, 3 * slot);
    f.enqueue(&mut d, &a);
    let first = gate.started();
    let running = d.record_usage();
    assert_eq!(running.bytes, base.bytes + weak_bytes(&a));
    let step = turn(&mut d, B);
    assert_eq!(step.deferred, 1);
    let deferred = step.result.unwrap();
    assert!(deferred.more && deferred.queued.parts == 0 && deferred.too_large == 0);
    assert_eq!(d.record_usage(), running);
    f.enqueue(&mut d, &c);
    let two = d.record_usage();
    assert_eq!(two.parts, 2);
    assert_eq!(two.bytes, running.bytes + weak_bytes(&c));
    let sources = ArchiveBudget {
        parts: 2,
        bytes: f.len(&a) + f.len(&c),
    };
    assert_eq!(d.in_flight().unwrap(), sources);
    assert!(sources.bytes <= bytes);
    assert_eq!(tier.read_budget_stats().unwrap().used_bytes, 2 * f.len(&a));
    f.write(A, 40, false); // Hot WAL continues while the worker is stalled.
    busy(&mut d, A);
    gate.lose_reply();
    assert_eq!(gate.started(), first);
    gate.lose_reply();
    let queued = gate.started();
    {
        let _guard = f.pool.lock();
        assert!(d.try_collect().is_empty());
        assert_eq!(d.in_flight().unwrap(), sources);
        assert_eq!(d.record_usage(), two);
        assert_eq!(d.recorded_parts(), 0);
        assert_eq!(tier.read_budget_stats().unwrap().used_bytes, 2 * f.len(&c));
        calls.check(3, 0);
    }
    let failed = collect_one(&mut d);
    assert_eq!(failed.meta, a);
    assert!(matches!(failed.outcome, ArchiveOutcome::Failed(_)));
    assert_eq!(d.record_usage().bytes, base.bytes + weak_bytes(&c));
    assert_eq!(d.in_flight().unwrap().bytes, f.len(&c));
    assert_eq!(d.recorded_parts(), 0);
    busy(&mut d, B); // Save the full allowance for the deferred large part.
    gate.finish();
    assert_eq!(complete(&mut d, &c), queued);
    f.enqueue(&mut d, &b);
    let large = gate.started();
    gate.finish();
    assert_eq!(complete(&mut d, &b), large);
    page(&mut d, C, false);
    f.enqueue(&mut d, &a);
    assert_eq!(gate.started(), first);
    // B finished its full pass even though its queued upload set `more`.
    // A partial allowance is enough for the next scan of B's known file.
    page(&mut d, B, false);
    gate.finish();
    assert_eq!(complete(&mut d, &a), first);
    assert_eq!(d.recorded_parts(), 3);
    assert_eq!(
        d.record_usage().bytes,
        shares.iter().map(|s| s.bytes).sum::<usize>()
    );
    assert_eq!(d.in_flight().unwrap(), ArchiveBudget::default());
    assert_eq!(tier.read_budget_stats().unwrap().used_bytes, 0);
    calls.check(5, 3);
}

#[test]
fn a_busy_first_probe_keeps_its_turn_and_a_replaced_pending_source_is_stale() {
    let f = Fixture::new();
    let a = f.seal(A, 10, false);
    let b = f.seal(B, 10, false);
    let outside = f.seal(OTHER, 5, false);
    let (objects, gate) = Gate::paused(&f);
    let (tier, calls) = counted(objects, LIMIT);
    let mut d = session(&f, &tier, [B, A], TWO, [TWO, ONE]);
    f.enqueue(&mut d, &b);
    gate.started();
    gate.finish();
    complete(&mut d, &b);
    let next = f.seal(B, 5, false); // First probe on B, before its existing hit.
    f.enqueue(&mut d, &a);
    let old = gate.started();
    let external = tier.try_archive(f.store.path(), outside).unwrap();
    let before = d.record_usage();
    busy(&mut d, B);
    assert_eq!(d.record_usage(), before);
    assert_eq!(d.recorded_parts(), 1);
    assert_eq!(d.in_flight().unwrap().bytes, f.len(&a));
    replace(&f, &a);
    gate.finish();
    let outside_key = gate.started();
    f.enqueue(&mut d, &next);
    let stale = collect_one(&mut d);
    assert_eq!(stale.meta, a);
    assert!(matches!(stale.outcome, ArchiveOutcome::Stale));
    assert_eq!(d.recorded_parts(), 1);
    assert_eq!(d.record_usage().parts, 2);
    assert_eq!(d.in_flight().unwrap().bytes, f.len(&next));
    gate.finish();
    assert_eq!(
        external.recv_timeout(TIMEOUT).unwrap().unwrap(),
        outside_key
    );
    gate.started();
    f.enqueue(&mut d, &a);
    gate.finish();
    let new = gate.started();
    complete(&mut d, &next);
    gate.finish();
    assert_eq!(complete(&mut d, &a), new);
    assert_ne!(old, new);
    page(&mut d, B, false);
    page(&mut d, A, false);
    assert_eq!(d.recorded_parts(), 3);
    calls.check(5, 5);
}

#[test]
fn temporary_loss_of_visibility_yields_and_retires_even_a_fully_charged_job() {
    let f = Fixture::new();
    let old = f.seal(A, 10, false);
    f.pool
        .lock()
        .advance_incumbent_epoch(A.0, Epoch(2))
        .unwrap();
    let newer = f.seal(A, 20, false);
    let policy = ScopeTierConfig::default().default_policy_for_tier(ScopeTier::Small);
    let merged = f
        .pool
        .lock()
        .compact_l1_parts(A.0, &[old.part_id, newer.part_id], 1, policy)
        .unwrap();
    let CompactionExecution::Merged { output: (_, a), .. } = merged else {
        panic!("expected a mixed-epoch merge");
    };
    assert_ne!(a.min_origin.epoch, a.max_origin.epoch);
    let [b, next, last] = [10, 20, 30].map(|ts| f.seal(B, ts, false));
    let (objects, gate) = Gate::paused(&f);
    let (tier, calls) = counted(objects, LIMIT);
    let three = ArchiveBudget { parts: 3, ..TWO };
    let mut d = session(&f, &tier, [A, B], TWO, [ONE, three]);
    let restore = || {
        let mut pool = f.pool.lock();
        let seq = pool.tablet_fence_state(A.0).unwrap().durable_seq;
        pool.advance_committed_seq(A.0, Epoch(2), seq).unwrap();
    };
    for part in [&a, &b] {
        f.enqueue(&mut d, part);
        gate.started();
        gate.finish();
        complete(&mut d, part);
    }
    let both = d.record_usage();
    // While durable > committed, the merged file has no visibility proof.
    f.write_with_commit(A, 30, false, false);
    let blocked = turn(&mut d, A).result.unwrap();
    assert!(blocked.busy && blocked.more && blocked.queued.parts == 0);
    assert_eq!(d.recorded_parts(), 1);
    assert_eq!(d.record_usage().bytes, both.bytes - weak_bytes(&a));
    f.enqueue(&mut d, &next);
    gate.started();
    gate.finish();
    complete(&mut d, &next);
    calls.check(3, 3);
    restore();

    f.enqueue(&mut d, &a);
    let receipt = gate.started();
    f.enqueue(&mut d, &last);
    let pending = d.record_usage();
    assert_eq!(pending.parts, 4);
    assert_eq!(d.in_flight().unwrap().parts, 2);
    f.write_with_commit(A, 40, false, false);
    busy(&mut d, A);
    assert_eq!(d.record_usage(), pending);
    restore(); // Too late for the upload that observed the loss.
    gate.finish();
    gate.started();
    let stale = collect_one(&mut d);
    assert_eq!(stale.meta, a);
    assert!(matches!(stale.outcome, ArchiveOutcome::Stale));
    assert_eq!(d.record_usage().bytes, pending.bytes - weak_bytes(&a));
    gate.finish();
    complete(&mut d, &last);
    page(&mut d, B, false);
    f.enqueue(&mut d, &a);
    assert_eq!(gate.started(), receipt);
    gate.finish();
    complete(&mut d, &a);
    page(&mut d, B, false);
    page(&mut d, A, false);
    assert_eq!(d.recorded_parts(), 4);
    assert_eq!(d.record_usage(), pending);
    calls.check(6, 6);
}

#[test]
fn source_and_worker_body_refusals_do_not_create_hits_or_starve_the_next_route() {
    let f = Fixture::new();
    let large = f.seal(A, 10, true);
    let small = f.seal(B, 20, false);
    let cap = f.len(&small);
    assert!(f.len(&large) > cap);
    for source_limit in [cap, LIMIT] {
        let (tier, calls) = counted(f.directory(), 2 * cap);
        let work = ArchiveBudget {
            bytes: source_limit,
            ..TWO
        };
        let mut d = session(&f, &tier, [A, B], work, [ONE, ONE]);
        for pass in 0..2 {
            let before = d.record_usage();
            let round = turn(&mut d, A).result.unwrap();
            assert!(round.more);
            if source_limit == cap {
                assert_eq!((round.too_large, round.queued.parts), (1, 0));
            } else {
                assert_eq!(round.queued.parts, 1);
                let failed = collect_one(&mut d);
                assert_eq!(failed.meta, large);
                assert!(matches!(
                    failed.outcome,
                    ArchiveOutcome::Failed(ContractError::StorageIo(_))
                ));
            }
            assert_eq!(d.record_usage(), before);
            assert_eq!(d.in_flight().unwrap(), ArchiveBudget::default());
            if pass == 0 {
                f.enqueue(&mut d, &small);
                complete(&mut d, &small);
            } else {
                page(&mut d, B, false);
            }
            assert_eq!(d.recorded_parts(), 1);
            calls.check(1, 1);
        }
        let stats = tier.read_budget_stats().unwrap();
        assert_eq!(stats.used_bytes, 0);
        assert_eq!(stats.rejections, if source_limit == cap { 0 } else { 2 });
    }
}
