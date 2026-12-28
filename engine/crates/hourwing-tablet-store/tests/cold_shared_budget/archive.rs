// SPDX-License-Identifier: Apache-2.0

#[path = "archive/resize.rs"]
mod resize;

use super::*;
use hourwing_tablet_contract::Result;
use hourwing_tablet_store::l1_part::cold::ArchiveOutcome;
use std::time::Instant;

impl Store {
    fn unified(&self, cache: usize, budget: usize) -> Tier {
        ColdTier::start_with_shared_body_budget(self.observed(), LIMIT, cache, budget).unwrap()
    }

    fn submit(
        &self,
        tier: &ColdTier<impl PartObjects>,
        meta: &SingleScopePartMeta,
    ) -> mpsc::Receiver<Result<ArchivedPart>> {
        tier.try_archive(self.local.path(), meta.clone()).unwrap()
    }

    fn archive(&self, tier: &Tier, meta: &SingleScopePartMeta) -> Result<ArchivedPart> {
        self.submit(tier, meta).recv_timeout(TIMEOUT).unwrap()
    }
}

fn usage(tier: &ColdTier<impl PartObjects>, budget: usize, used: usize, rejections: u64) {
    assert_eq!(
        tier.read_budget_stats(),
        Some(ColdReadBudgetStats {
            budget_bytes: budget,
            used_bytes: used,
            rejections,
        })
    );
}

// Pause after the real conditional create, before the caller sees its result.
// The test can lose the response or remove the winner before readback.
type PutReply = mpsc::Sender<io::Result<()>>;

struct PausedPuts {
    objects: Observed,
    attempts: mpsc::Sender<PutReply>,
}

impl PartObjects for PausedPuts {
    fn put_if_absent(&self, part: &ArchivedPart, bytes: &[u8]) -> io::Result<()> {
        self.objects.put_if_absent(part, bytes)?;
        let (reply, result) = mpsc::channel();
        self.attempts.send(reply).unwrap();
        result.recv_timeout(TIMEOUT).unwrap()
    }

    fn get(&self, part: &ArchivedPart, dst: &mut [u8]) -> io::Result<()> {
        self.objects.get(part, dst)
    }
}

fn pause_puts(store: &Store, budget: usize) -> (ColdTier<PausedPuts>, mpsc::Receiver<PutReply>) {
    let (attempts, rx) = mpsc::channel();
    let objects = PausedPuts {
        objects: store.observed(),
        attempts,
    };
    let tier = ColdTier::start_with_shared_body_budget(objects, LIMIT, 0, budget).unwrap();
    (tier, rx)
}

#[test]
fn zero_and_one_byte_short_refuse_before_validation_and_any_object_request() {
    let (store, [part]) = restarted::<1>();
    let len = part.receipt.bytes();
    let mut stale = part.meta.clone();
    stale.sample_count += 1;
    for budget in [0, 2 * len - 1] {
        let tier = store.unified(LIMIT, budget);
        let before = tier.cache_stats();
        exhausted(store.archive(&tier, &part.meta));
        exhausted(store.archive(&tier, &stale));
        usage(&tier, budget, 0, 2);
        if budget == 0 {
            exhausted(tier.open(&part.receipt, &part.meta));
            exhausted(tier.recover_receipt(store.local.path(), &part.meta));
            usage(&tier, 0, 0, 4);
        }
        assert_eq!(tier.cache_stats(), before);
    }
    let small = ColdTier::start_with_shared_body_budget(store.observed(), len - 1, 0, 0).unwrap();
    assert!(matches!(
        store.archive(&small, &part.meta),
        Err(ContractError::InvalidArgument(
            "cold part exceeds byte limit"
        ))
    ));
    usage(&small, 0, 0, 0);
    store.calls.check(0, 0);
}

#[test]
fn lost_create_response_keeps_both_slots_through_retry_and_readback() {
    let (store, [part]) = restarted::<1>();
    let budget = 2 * part.receipt.bytes();
    let object = store.objects.path().join(part.receipt.object_name());
    fs::remove_file(&object).unwrap();
    let (tier, puts) = pause_puts(&store, budget);
    let before = tier.cache_stats();
    let receipt = store.submit(&tier, &part.meta);
    let first = puts.recv_timeout(TIMEOUT).unwrap();
    usage(&tier, budget, budget, 0);
    store.calls.check(0, 1);
    part.receipt.verify(&fs::read(&object).unwrap()).unwrap();
    exhausted(tier.open(&part.receipt, &part.meta));
    exhausted(tier.recover_receipt(store.local.path(), &part.meta));
    commit(&mut store.pool.try_lock().expect("pool held during PUT"), 2);
    first.send(Err(io::ErrorKind::TimedOut.into())).unwrap();
    let retry = puts.recv_timeout(TIMEOUT).unwrap();
    usage(&tier, budget, budget, 2);
    store.calls.check(0, 2);

    let result = store.calls.during_get(
        move || {
            retry.send(Ok(())).unwrap();
            receipt.recv_timeout(TIMEOUT).unwrap()
        },
        || {
            usage(&tier, budget, budget, 2);
            exhausted(tier.open(&part.receipt, &part.meta));
            exhausted(tier.recover_receipt(store.local.path(), &part.meta));
            store.calls.check(1, 2);
        },
    );
    assert_eq!(result.unwrap(), part.receipt);
    usage(&tier, budget, 0, 4);
    assert_eq!(tier.cache_stats(), before);
    store.calls.check(1, 2);
}

#[test]
fn held_reader_archive_and_recovery_fit_exactly_during_two_gets() {
    let (store, [part]) = restarted::<1>();
    let len = part.receipt.bytes();
    let budget = 4 * len;
    let tier = store.unified(LIMIT, budget);
    let held = tier.open(&part.receipt, &part.meta).unwrap();
    let mut scheduler = store.scheduler(&tier, len);
    let result = store.calls.during_get(
        || store.archive(&tier, &part.meta),
        || {
            usage(&tier, budget, 3 * len, 0);
            let recovered = store.calls.during_get(
                || scheduler.resume_part(part.meta.part_id, 1),
                || {
                    usage(&tier, budget, budget, 0);
                    let hit = tier.open(&part.receipt, &part.meta).unwrap();
                    assert_eq!(
                        hit.read_all_samples().unwrap(),
                        held.read_all_samples().unwrap()
                    );
                    store.calls.check(3, 1);
                    commit(&mut store.pool.try_lock().expect("pool held during GET"), 2);
                },
            );
            assert_eq!(
                recovered.unwrap(),
                (part.meta.clone(), part.receipt.clone())
            );
            usage(&tier, budget, 3 * len, 0);
        },
    );
    assert_eq!(result.unwrap(), part.receipt);
    usage(&tier, budget, len, 0);
    store.calls.check(3, 1);
    let stats = tier.cache_stats().unwrap();
    assert_eq!(
        (stats.hot_hits, stats.object_gets, stats.evictions),
        (1, 1, 0)
    );
}

#[test]
fn worker_refuses_without_waiting_for_a_cold_fill_or_recovery_to_finish() {
    let (store, [part]) = restarted::<1>();
    let len = part.receipt.bytes();
    let budget = 3 * len - 1;
    let tier = store.unified(0, budget);
    let held = store
        .calls
        .during_get(
            || tier.open(&part.receipt, &part.meta),
            || {
                exhausted(store.archive(&tier, &part.meta));
                usage(&tier, budget, len, 1);
                store.calls.check(1, 0);
            },
        )
        .unwrap();
    exhausted(store.archive(&tier, &part.meta));
    usage(&tier, budget, len, 2);
    drop(held);
    usage(&tier, budget, 0, 2);

    let recovered = store.calls.during_get(
        || tier.recover_receipt(store.local.path(), &part.meta),
        || {
            exhausted(store.archive(&tier, &part.meta));
            usage(&tier, budget, len, 3);
            store.calls.check(2, 0);
        },
    );
    assert_eq!(recovered.unwrap(), part.receipt);
    assert_eq!(store.archive(&tier, &part.meta).unwrap(), part.receipt);
    usage(&tier, budget, 0, 3);
    store.calls.check(3, 1);
}

#[test]
fn scheduler_retries_after_last_reader_releases_cache_entry() {
    let (store, [part]) = restarted::<1>();
    let len = part.receipt.bytes();
    let tier = store.unified(LIMIT, 2 * len);
    let first = tier.open(&part.receipt, &part.meta).unwrap();
    let last = tier.open(&part.receipt, &part.meta).unwrap();
    let mut scheduler = store.scheduler(&tier, len);
    let mut schedule = || {
        let queued = scheduler.try_schedule(1).unwrap().queued;
        assert_eq!(
            queued,
            ArchiveBudget {
                parts: 1,
                bytes: len
            }
        );
        let deadline = Instant::now() + TIMEOUT;
        loop {
            if let Some(done) = scheduler.try_collect().pop() {
                assert_eq!(scheduler.in_flight(), ArchiveBudget::default());
                assert_eq!(done.meta, part.meta);
                return done.outcome;
            }
            assert!(Instant::now() < deadline, "archive did not finish");
            thread::sleep(Duration::from_millis(1));
        }
    };
    assert!(matches!(
        schedule(),
        ArchiveOutcome::Failed(ContractError::StorageIo(msg)) if msg == "cold read byte budget exhausted"
    ));
    drop(first);
    exhausted(store.archive(&tier, &part.meta));
    usage(&tier, 2 * len, len, 2);
    let before = tier.cache_stats().unwrap();
    assert_eq!(before.evictions, 0);
    store.calls.check(1, 0);
    assert_eq!(last.read_all_samples().unwrap()[0].timestamp_ms, 1);
    drop(last);
    usage(&tier, 2 * len, len, 2);
    assert!(matches!(schedule(), ArchiveOutcome::Archived(p) if p == part.receipt));
    usage(&tier, 2 * len, 0, 2);
    store.calls.check(2, 1);
    let stats = tier.cache_stats().unwrap();
    assert_eq!((stats.evictions, stats.resident_bytes), (1, 0));
    assert_eq!(stats.evicted_bytes, before.resident_bytes as u64);
    assert_eq!((stats.object_gets, stats.hot_hits), (1, 1));
}

#[test]
fn dropped_reply_frees_both_slots_and_queued_job_charges_current_descriptor_length() {
    let (store, [part]) = restarted::<1>();
    let len = part.receipt.bytes();
    let budget = 2 * len;
    let (tier, puts) = pause_puts(&store, budget);
    let abandoned = store.submit(&tier, &part.meta);
    let first = puts.recv_timeout(TIMEOUT).unwrap();
    drop(abandoned);
    let queued = store.submit(&tier, &part.meta);
    assert!(matches!(
        tier.try_archive(store.local.path(), part.meta.clone()),
        Err(ContractError::StorageIo(msg)) if msg == "cold archive queue full"
    ));
    usage(&tier, budget, budget, 0);
    let path = store.local.path().join(l1_part_filename(part.meta.part_id));
    let file = fs::OpenOptions::new().write(true).open(path).unwrap();
    file.set_len((len + 1) as u64).unwrap();
    first.send(Ok(())).unwrap();
    exhausted(queued.recv_timeout(TIMEOUT).unwrap());
    usage(&tier, budget, 0, 1);
    store.calls.check(1, 1);

    file.set_len(len as u64).unwrap();
    let retry = store.submit(&tier, &part.meta);
    puts.recv_timeout(TIMEOUT).unwrap().send(Ok(())).unwrap();
    assert_eq!(retry.recv_timeout(TIMEOUT).unwrap().unwrap(), part.receipt);
    usage(&tier, budget, 0, 1);
    store.calls.check(2, 2);
}

#[test]
fn failed_readbacks_retry_once_and_refund_before_the_next_job() {
    let (store, [part]) = restarted::<1>();
    let budget = 2 * part.receipt.bytes();
    let (tier, puts) = pause_puts(&store, budget);
    let before = tier.cache_stats();
    let object = store.objects.path().join(part.receipt.object_name());
    let failed = store.submit(&tier, &part.meta);
    for attempt in 1..=2 {
        let put = puts.recv_timeout(TIMEOUT).unwrap();
        store.calls.check(attempt - 1, attempt);
        usage(&tier, budget, budget, 0);
        fs::remove_file(&object).unwrap();
        put.send(Ok(())).unwrap();
    }
    assert!(matches!(
        failed.recv_timeout(TIMEOUT).unwrap(),
        Err(ContractError::StorageIo(_))
    ));
    usage(&tier, budget, 0, 0);
    store.calls.check(2, 2);
    let retry = store.submit(&tier, &part.meta);
    puts.recv_timeout(TIMEOUT).unwrap().send(Ok(())).unwrap();
    assert_eq!(retry.recv_timeout(TIMEOUT).unwrap().unwrap(), part.receipt);
    usage(&tier, budget, 0, 0);
    assert_eq!(tier.cache_stats(), before);
    store.calls.check(3, 3);
}

#[test]
fn invalid_source_or_corrupt_winner_refunds_without_overwriting_or_retrying() {
    let (store, [part]) = restarted::<1>();
    let budget = 2 * part.receipt.bytes();
    let tier = store.unified(0, budget);
    let before = tier.cache_stats();
    let source = store.local.path().join(l1_part_filename(part.meta.part_id));
    let object = store.objects.path().join(part.receipt.object_name());
    let original = fs::read(&source).unwrap();
    let mut damaged = original.clone();
    damaged[0] ^= 1;
    fs::write(&source, &damaged).unwrap();
    assert!(store.archive(&tier, &part.meta).is_err());
    usage(&tier, budget, 0, 0);
    store.calls.check(0, 0);

    fs::write(&source, &original).unwrap();
    fs::write(&object, &damaged).unwrap();
    assert!(matches!(
        store.archive(&tier, &part.meta),
        Err(ContractError::CorruptFormat(_))
    ));
    usage(&tier, budget, 0, 0);
    assert_eq!(fs::read(&object).unwrap(), damaged);
    store.calls.check(1, 1);
    fs::remove_file(&object).unwrap();
    assert_eq!(store.archive(&tier, &part.meta).unwrap(), part.receipt);
    assert_eq!(fs::read(&object).unwrap(), original);
    usage(&tier, budget, 0, 0);
    assert_eq!(tier.cache_stats(), before);
    store.calls.check(2, 2);
}
