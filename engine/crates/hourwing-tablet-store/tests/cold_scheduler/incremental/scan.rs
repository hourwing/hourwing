// SPDX-License-Identifier: Apache-2.0

use super::*;

const END: i64 = 500;

// The first two IDs have the latest end time, one via an exemplar. After
// sealing 10 they straddle the page boundary in ascending ID order.
fn shuffled_128(f: &Fixture) -> Vec<SingleScopePartMeta> {
    f.write(TABLET, SCOPE, 4, Some(END), true);
    let mut parts = vec![f.flush(), f.seal(END)];
    assert_eq!(parts[0].time_window.max_ts, END);
    assert!(parts[0].part_id < parts[1].part_id);
    parts.extend((1..127).map(|i| f.seal(10 + (43 * i) % 127)));
    parts
}

#[test]
fn fifo_exact_page_then_a_failed_tie_and_a_short_tail_without_wrap() {
    let f = Fixture::new();
    let parts = shuffled_128(&f);
    let (tier, calls) = counted(&f);
    let mut s = f.schedule(&tier, ArchiveBudget { parts: 1, bytes: 1 });
    let exact = s.try_schedule(END).unwrap();
    assert_eq!((exact.too_large, exact.failed), (128, 0));
    assert!(!exact.busy && !exact.more);

    f.seal(10);
    let saved = f.store.path().join("saved");
    fs::rename(f.path(&parts[0]), &saved).unwrap();
    let first = s.try_schedule(END).unwrap();
    assert!(first.more && !first.busy);
    assert_eq!((first.too_large, first.failed), (127, 1));
    assert_eq!(first.first_error.unwrap().0, parts[0].part_id);
    fs::rename(&saved, f.path(&parts[0])).unwrap();

    // Neither the repaired ID nor a new earlier seal may fill this tail.
    f.seal(1);
    fs::rename(f.path(&parts[1]), &saved).unwrap();
    let tail = s.try_schedule(END).unwrap();
    assert!(!tail.more && !tail.busy);
    assert_eq!((tail.too_large, tail.failed), (0, 1));
    assert_eq!(tail.first_error.unwrap().0, parts[1].part_id);
    fs::rename(&saved, f.path(&parts[1])).unwrap();
    assert_eq!(s.in_flight(), ArchiveBudget::default());
    calls.check(0, 0);
}

#[test]
fn busy_retries_the_same_part_then_an_empty_suffix_restarts_immediately() {
    let f = Fixture::new();
    let a = f.seal(10);
    let b = f.seal(20);
    let c = f.seal(30);
    let running = f.seal(40);
    let queued = f.seal(50);
    let (tier, gate) = gated(&f, 0);
    let mut s = f.schedule(&tier, ONE);
    let saved = f.store.path().join("saved");
    fs::rename(f.path(&a), &saved).unwrap();
    let first = tier.try_archive(f.store.path(), running).unwrap();
    gate.started.recv_timeout(TIMEOUT).unwrap();
    let second = tier.try_archive(f.store.path(), queued).unwrap();
    let busy = s.try_schedule(30).unwrap();
    assert!(busy.busy && busy.more && busy.queued.parts == 0);
    assert_eq!(busy.failed, 1);
    assert_eq!(busy.first_error.unwrap().0, a.part_id);
    fs::rename(saved, f.path(&a)).unwrap();
    gate.release.send(()).unwrap();
    first.recv_timeout(TIMEOUT).unwrap().unwrap();
    second.recv_timeout(TIMEOUT).unwrap().unwrap();

    // Failure advanced past a. Rejected admission did not advance past b.
    let retry = s.try_schedule(30).unwrap();
    assert!(retry.more && !retry.busy && retry.queued.parts == 1);
    f.verify(&tier, one(&mut s), &b);
    let narrow = s.try_schedule(10).unwrap();
    assert!(!narrow.more && !narrow.busy && narrow.queued.parts == 1);
    f.verify(&tier, one(&mut s), &a);
    let last = s.try_schedule(30).unwrap();
    assert!(!last.more && !last.busy && last.queued.parts == 1);
    f.verify(&tier, one(&mut s), &c);
    assert_eq!(gate.puts.load(Ordering::SeqCst), 5);
}

#[test]
fn incremental_preflights_the_tail_and_sees_late_and_uncommitted_heads() {
    let f = Fixture::new();
    let mut parts = shuffled_128(&f);
    parts.push(f.seal(10));
    parts.sort_unstable_by_key(|p| (p.time_window.max_ts, p.part_id));
    let (tier, calls) = counted(&f);
    let records = ArchiveBudget { parts: 129, ..TWO };
    let base = session(&f, &tier, records).record_usage().bytes;
    let needed = base + parts.iter().map(weak_bytes).sum::<usize>();
    for (limit, reason) in [
        (
            ArchiveBudget { parts: 128, ..TWO },
            "cold incremental record count exhausted",
        ),
        (
            ArchiveBudget {
                bytes: needed - 1,
                ..records
            },
            "cold incremental record bytes exhausted",
        ),
    ] {
        let mut s = session(&f, &tier, limit);
        let empty = s.record_usage();
        assert_eq!(
            s.try_schedule(END).unwrap_err(),
            ContractError::InvalidArgument(reason)
        );
        assert_eq!(s.record_usage(), empty);
        assert_eq!(s.in_flight(), ArchiveBudget::default());
        calls.check(0, 0);
    }

    let mut s = session(&f, &tier, ArchiveBudget { parts: 131, ..TWO });
    for part in &parts[..128] {
        uploaded(&mut s, END, part);
    }
    let tail = &parts[128];
    let original = uploaded(&mut s, END, tail);
    calls.check(129, 129);
    page(&mut s, END, true);
    let late = f.seal(1);
    page(&mut s, END, true); // Only a known tail, but the head is missing.
    uploaded(&mut s, END, &late);
    calls.check(130, 130);

    page(&mut s, END, true);
    f.write(TABLET, SCOPE, 3, None, false);
    let uncommitted = f.flush();
    let waiting = s.try_schedule(END).unwrap();
    assert!(waiting.busy && waiting.more && waiting.queued.parts == 0);
    assert_eq!(s.recorded_parts(), 130);
    calls.check(130, 130);
    {
        let mut pool = f.pool.lock();
        let seq = pool.tablet_fence_state(TABLET).unwrap().durable_seq;
        pool.advance_committed_seq(TABLET, EPOCH, seq).unwrap();
    }
    uploaded(&mut s, END, &uncommitted);
    page(&mut s, END, true);

    // Widening the window exceeds the record limit. The earlier window must
    // still resume at the second tie, even when its source has been replaced.
    let full = s.record_usage();
    f.seal(END + 1);
    assert_eq!(
        s.try_schedule(END + 1).unwrap_err(),
        ContractError::InvalidArgument("cold incremental record count exhausted")
    );
    assert_eq!(s.record_usage(), full);
    assert_eq!(s.in_flight(), ArchiveBudget::default());
    calls.check(131, 131);
    replace(&f, tail);
    let changed = uploaded(&mut s, END, tail);
    assert_ne!(changed, original);
    assert_eq!(s.recorded_parts(), 131);
    page(&mut s, END, true);
    page(&mut s, END, false);
    calls.check(132, 132);
}
