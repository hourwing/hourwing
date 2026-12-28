// SPDX-License-Identifier: Apache-2.0
//! Exercise paged archive repair across clean receiver reopens and fresh donor exports.

use hourwing_faultfs::RealFs;
use hourwing_tablet_contract::{
    coverage::BackfillCursor, protocol_digest, CanonicalLabel, CommittedReadView, ContractError,
    CoverageManifest, CoverageMilestone, Epoch, LogicalSliceChunk, LogicalSliceHeader,
    LogicalSliceSelector, NodeId, NodeWriteBatch, OriginSeq, ReadWatermark, Result, SampleValue,
    ScopeGroupId, ScopeId, SeqRange, SeriesDef, SimClock, SimStepEngine, SlotId, SlotRange,
    SubBatchId, SubBatchReceipt, TabletId, TabletRegistration, TabletRole, TabletSeq,
    TabletStorageEngine, TabletWriteSubBatch, TimeRange, TimedExemplar, TimedSample, WriteExemplar,
};
use hourwing_tablet_store::{
    decode_logical_slice, encode_logical_slice,
    l1_part::cold::{ArchiveBudget, ArchivedPart, ColdTier, DirectoryObjects, PartObjects},
    Enrollment, PersistentTabletPool, TabletPoolConfig,
};
use std::collections::BTreeMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;
use std::{fs, io};
use tempfile::{tempdir, TempDir};

#[path = "archived_page_install/export_restart.rs"]
mod export_restart;
#[path = "archived_page_install/reopen.rs"]
mod reopen;
#[path = "archived_page_install/values.rs"]
mod values;

type Pool = PersistentTabletPool<RealFs, SimClock>;
const T: TabletId = TabletId(1);
const G: ScopeGroupId = ScopeGroupId::SHARED;
const S: ScopeId = ScopeId(2);
const E: Epoch = Epoch(1);
const ALL: TimeRange = CoverageManifest::ALL_TIME;
const BYTES: usize = 1 << 20;
const BUDGET: ArchiveBudget = ArchiveBudget {
    parts: 1,
    bytes: BYTES,
};

fn slots() -> SlotRange {
    SlotRange::new(0, 127).unwrap()
}

fn selector(cut: TabletSeq) -> LogicalSliceSelector {
    LogicalSliceSelector {
        scope_group: G,
        tablet_id: T,
        slot_range: slots(),
        scope_filter: None,
        seq_range: SeqRange::new(TabletSeq::FIRST, cut).unwrap(),
        time_range: ALL,
    }
}

fn open(root: &TempDir) -> Pool {
    Pool::open(
        RealFs::default(),
        root.path(),
        Arc::new(SimClock::new(1_000_000_000)),
        TabletPoolConfig::default(),
    )
    .unwrap()
}

#[derive(Clone)]
struct Write {
    request: TabletWriteSubBatch,
    receipt: SubBatchReceipt,
}

fn write(pool: &mut Pool, id: u8, timestamp_ms: i64, trace: &str) -> Write {
    let (def, fresh) = pool
        .allocate_series(
            T,
            S,
            SlotId(1),
            vec![CanonicalLabel::new("__name__", "repair").unwrap()],
            OriginSeq::ZERO,
        )
        .unwrap();
    let series_id = def.series_id;
    let value = f64::from(id);
    let payload = format!("{timestamp_ms}/{value}/{trace}");
    let request = TabletWriteSubBatch {
        tablet_id: T,
        scope_id: S,
        epoch: E,
        sub_batch_id: SubBatchId(id.into()),
        payload_sha256: protocol_digest(b"test-write", payload.as_bytes()),
        series_defs: if fresh { vec![def] } else { vec![] },
        samples: vec![(series_id, timestamp_ms, SampleValue::Float(value))],
        exemplars: vec![WriteExemplar {
            series_id,
            timestamp_ms,
            value,
            labels: vec![CanonicalLabel::new("trace_id", trace).unwrap()],
        }],
    };
    let out = pool.submit_node_write_batch(NodeWriteBatch {
        sub_batches: vec![request.clone()],
    });
    let ack = out.results[0].as_ref().unwrap();
    assert!(!ack.deduplicated_from_ledger);
    assert_eq!(ack.receipt.tablet_seq, TabletSeq(id.into()));
    Write {
        request,
        receipt: ack.receipt,
    }
}

struct Donor {
    pool: Pool,
    _root: TempDir,
    objects: TempDir,
    receipts: BTreeMap<u64, ArchivedPart>,
    enrollment: Enrollment,
    writes: [Write; 3],
}

impl Donor {
    fn new() -> Self {
        let root = tempdir().unwrap();
        let objects = tempdir().unwrap();
        let mut pool = open(&root);
        let slots = slots();
        pool.register_tablet(TabletRegistration::standard(
            G,
            T,
            slots,
            E,
            TabletRole::Primary,
            CoverageManifest::new_full(G, T, slots, E),
        ))
        .unwrap();

        let cold = write(&mut pool, 1, 100, "cold");
        pool.advance_committed_seq(T, E, cold.receipt.tablet_seq)
            .unwrap();
        let l0 = pool.sim_step_checkpoint_l0().unwrap();
        assert_eq!(l0.len(), 1);
        let mut parts = pool.sim_step_compact_l0_to_l1(l0[0].part_id).unwrap();
        assert_eq!(parts.len(), 1);
        let meta = parts.pop().unwrap();
        let id = meta.part_id;
        let publisher =
            ColdTier::start(DirectoryObjects::open(objects.path()).unwrap(), BYTES, 0).unwrap();
        let receipt = publisher
            .try_archive(root.path(), meta)
            .unwrap()
            .recv_timeout(Duration::from_secs(10))
            .unwrap()
            .unwrap();

        // Each sample and its exemplar share one page key. Order by (time, seq)
        // is (99, 2), (100, 1), (100, 3). The last page overwrites the cold point.
        let early = write(&mut pool, 2, 99, "early");
        let late = write(&mut pool, 3, 100, "late");
        pool.advance_committed_seq(T, E, late.receipt.tablet_seq)
            .unwrap();
        let tail = write(&mut pool, 4, 100, "uncommitted");
        let enrollment = pool.export_enrollment(T, E).unwrap();
        assert_eq!(enrollment.cut, late.receipt.tablet_seq);
        assert!(tail.receipt.tablet_seq > enrollment.cut);
        assert_eq!(enrollment.retry_ledger.len(), 3);
        Self {
            pool,
            _root: root,
            objects,
            receipts: BTreeMap::from([(id, receipt)]),
            enrollment,
            writes: [cold, early, late],
        }
    }

    fn enroll(&self, root: &TempDir) -> Pool {
        let mut pool = open(root);
        let cut = self.enrollment.cut;
        let slots = slots();
        let coverage = CoverageManifest::new_enrolling_with_backfill(
            G,
            T,
            slots,
            E,
            cut,
            Some(ALL),
            NodeId(1),
        )
        .unwrap();
        pool.register_tablet(
            TabletRegistration::backfilling_secondary(
                G,
                T,
                slots,
                E,
                cut,
                self.enrollment.max_local_by_slot.clone(),
                coverage.clone(),
            )
            .with_retry_ledger(self.enrollment.retry_ledger.clone()),
        )
        .unwrap();
        assert_eq!(pool.tablet_coverage(T).unwrap(), &coverage);
        pool
    }
}

// Count successful reads independently of the repair's own byte accounting.
#[derive(Clone)]
struct Reader {
    objects: DirectoryObjects,
    gets: Arc<AtomicUsize>,
}

impl PartObjects for Reader {
    fn put_if_absent(&self, _: &ArchivedPart, _: &[u8]) -> io::Result<()> {
        panic!("repair attempted to publish an object")
    }

    fn get(&self, part: &ArchivedPart, dst: &mut [u8]) -> io::Result<()> {
        self.objects.get(part, dst)?;
        self.gets.fetch_add(1, Ordering::Relaxed);
        Ok(())
    }
}

fn state(pool: &Pool) -> impl std::fmt::Debug + PartialEq {
    (
        pool.manifest_seq(),
        pool.tablet_fence_state(T).unwrap().clone(),
        pool.tablet_coverage(T).unwrap().clone(),
        pool.l1_parts(T).unwrap(),
        pool.export_portable_retry_ledger(T).unwrap(),
    )
}

fn reopen(pool: Pool, root: &TempDir) -> Pool {
    let before = state(&pool);
    drop(pool);
    let pool = open(root);
    assert_eq!(state(&pool), before);
    pool
}

fn cursor(pool: &Pool) -> Option<BackfillCursor> {
    pool.tablet_coverage(T).unwrap().backfill_cursor()
}

// Even the stale-cut case must pass page verification and reach publication.
fn publish(
    pool: &mut Pool,
    header: &LogicalSliceHeader,
    chunks: &[LogicalSliceChunk],
    previous: Option<BackfillCursor>,
    more: bool,
) -> Result<CoverageMilestone> {
    let epoch = pool.tablet_fence_state(T).unwrap().installed_epoch;
    let staged = pool
        .slice_part_writer(T, epoch, chunks)
        .unwrap()
        .write_backfill_page(header, chunks, previous, more)
        .unwrap();
    pool.install_backfill_page(header, chunks, staged, previous, more)
}

fn check_progress(pool: &Pool, donor: &Donor, installed: usize) {
    let cut = donor.enrollment.cut;
    let full = selector(cut);
    let fence = pool.tablet_fence_state(T).unwrap();
    assert_eq!(fence.role, TabletRole::Secondary);
    assert_eq!(fence.installed_epoch, E);
    assert_eq!(fence.fenced_epoch, E);
    assert_eq!(fence.durable_seq, cut);
    assert_eq!(fence.committed_seq, cut);
    assert_eq!(fence.checkpoint_cut_seq, cut);
    assert_eq!(fence.max_local_by_slot, donor.enrollment.max_local_by_slot);
    assert_eq!(
        pool.export_portable_retry_ledger(T).unwrap(),
        donor.enrollment.retry_ledger
    );
    assert_eq!(pool.l1_parts(T).unwrap().len(), installed);

    let coverage = pool.tablet_coverage(T).unwrap();
    assert_eq!(coverage.epoch, E);
    assert_eq!(coverage.committed_seq, cut);
    assert_eq!(coverage.is_fully_caught_up(), installed == 3);
    if installed == 3 {
        assert_eq!(cursor(pool), None);
        assert!(coverage.pending_seq_ranges().is_empty());
        assert!(coverage.pending_time_ranges().is_empty());
        assert_eq!(coverage.covered_seqs(), &[full.seq_range]);
        assert_eq!(coverage.covered_time_ranges(), &[ALL]);
        pool.prepare_slice_export(&full).unwrap();
    } else {
        let (ts, seq) = match installed {
            1 => (99, 2),
            2 => (100, 1),
            _ => unreachable!(),
        };
        let series = donor.writes[0].request.samples[0].0;
        assert_eq!(
            cursor(pool),
            Some(BackfillCursor {
                window: ALL,
                after: (S, series, ts, E.0, seq),
            })
        );
        assert_eq!(coverage.pending_seq_ranges(), &[full.seq_range]);
        assert_eq!(coverage.pending_time_ranges(), &[ALL]);
        assert!(coverage.covered_seqs().is_empty());
        assert!(coverage.covered_time_ranges().is_empty());
        assert!(matches!(
            pool.prepare_slice_export(&full),
            Err(ContractError::CoverageGap(_))
        ));
    }
}

#[derive(Debug, PartialEq)]
struct Rows {
    def: SeriesDef,
    samples: Vec<TimedSample>,
    exemplars: Vec<TimedExemplar>,
}

fn read(pool: &Pool, wm: ReadWatermark) -> Rows {
    let view = pool.open_read_view(T, S, wm).unwrap();
    assert_eq!(view.watermark(), wm);
    let [def]: [SeriesDef; 1] = view.visible_series().try_into().unwrap();
    let id = def.series_id;
    Rows {
        def,
        samples: view.query_series_samples(id, ALL).unwrap(),
        exemplars: view.query_series_exemplars(id, ALL).unwrap(),
    }
}

fn check_retries(pool: &mut Pool, writes: &[Write; 3]) {
    let epoch = Epoch(2);
    assert_eq!(
        pool.promote_to_primary(T, epoch).unwrap(),
        writes[2].receipt.tablet_seq
    );
    let before = state(pool);
    for write in writes {
        let mut retry = write.request.clone();
        retry.epoch = epoch;
        let out = pool.submit_node_write_batch(NodeWriteBatch {
            sub_batches: vec![retry],
        });
        let ack = out.results[0].as_ref().unwrap();
        assert!(ack.deduplicated_from_ledger);
        assert_eq!(ack.receipt, write.receipt);
        assert_eq!(out.wal_sync_ops, 0);
    }
    let mut conflict = writes[0].request.clone();
    conflict.epoch = epoch;
    conflict.sub_batch_id = writes[2].request.sub_batch_id;
    let out = pool.submit_node_write_batch(NodeWriteBatch {
        sub_batches: vec![conflict],
    });
    assert!(matches!(
        out.results.as_slice(),
        [Err(ContractError::PayloadDigestMismatch(_))]
    ));
    assert_eq!(out.wal_sync_ops, 0);
    assert_eq!(state(pool), before);
}

#[test]
fn native_and_rebuilt_pages_resume_from_each_reopened_secondary() {
    let donor = Donor::new();
    let full = selector(donor.enrollment.cut);
    let native_root = tempdir().unwrap();
    let repair_root = tempdir().unwrap();
    let mut native = donor.enroll(&native_root);
    let mut repaired = donor.enroll(&repair_root);
    let reader = Reader {
        objects: DirectoryObjects::open(donor.objects.path()).unwrap(),
        gets: Arc::default(),
    };
    let (&id, receipt) = donor.receipts.first_key_value().unwrap();
    let mut pages = donor
        .pool
        .prepare_archived_slice_export(&full)
        .unwrap()
        .paged(3, 2, BYTES, BUDGET, BYTES)
        .start(&donor.receipts, reader.clone(), 6, BYTES, BUDGET, BYTES);

    for number in 1..=3 {
        // Neither receiver uses the generator's last in-memory position.
        let after = cursor(&native);
        let previous = cursor(&repaired);
        assert_eq!(after, previous);
        let (header, chunks, more) = donor
            .pool
            .prepare_slice_export(&full)
            .unwrap()
            .run_page(2, BYTES, after.map(|c| c.after))
            .unwrap();
        let bytes = encode_logical_slice(&header, &chunks);
        let (header, chunks) = decode_logical_slice(&bytes).unwrap();
        assert_eq!(header.selector, full);
        assert_eq!(header.retry_ledger_entries, donor.enrollment.retry_ledger);
        let page = pages.next_page(previous).unwrap();
        assert_eq!(page.previous, previous);
        assert_eq!(page.more, more);
        assert_eq!(more, number < 3);
        assert_eq!(pages.is_complete(), !more);
        assert_eq!(page.rows, 2);
        let repair = page.repair;
        assert_eq!(encode_logical_slice(&repair.header, &repair.chunks), bytes);
        assert_eq!(
            reader.gets.load(Ordering::Relaxed),
            usize::from(number >= 2)
        );
        if number == 2 {
            assert_eq!(repair.reused_part_ids, [id]);
            assert_eq!(repair.archive_bytes, receipt.bytes());
            assert!(repair.saved_bytes > 0);
        } else {
            assert!(repair.reused_part_ids.is_empty());
            assert_eq!(repair.archive_bytes, 0);
            assert_eq!(repair.hot_bytes, bytes.len());
        }

        let milestone = publish(&mut native, &header, &chunks, after, more).unwrap();
        assert_eq!(milestone.fully_caught_up, !more);
        assert_eq!(milestone.committed_seq, donor.enrollment.cut);
        assert_eq!(
            publish(
                &mut repaired,
                &repair.header,
                &repair.chunks,
                previous,
                page.more
            )
            .unwrap(),
            milestone
        );
        native = reopen(native, &native_root);
        repaired = reopen(repaired, &repair_root);
        check_progress(&native, &donor, number);
        check_progress(&repaired, &donor, number);
        assert_eq!(cursor(&repaired), page.next);
        let coverage = repaired.tablet_coverage(T).unwrap();
        assert_eq!(native.tablet_coverage(T).unwrap(), coverage);
        assert_eq!(
            milestone.remaining_pending_time_ranges,
            coverage.pending_time_ranges()
        );
    }
    drop(pages);

    let old = ReadWatermark::new(E, TabletSeq(2));
    let current = ReadWatermark::new(E, donor.enrollment.cut);
    let history = read(&donor.pool, old);
    let expected = read(&donor.pool, current);
    assert_eq!(history.samples[1].value, SampleValue::Float(1.0));
    assert_eq!(history.exemplars.len(), 2);
    assert_eq!(
        expected
            .samples
            .iter()
            .map(|s| (s.timestamp_ms, s.value.clone()))
            .collect::<Vec<_>>(),
        [
            (99, SampleValue::Float(2.0)),
            (100, SampleValue::Float(3.0))
        ]
    );
    assert_eq!(
        expected
            .exemplars
            .iter()
            .map(|ex| (ex.timestamp_ms, ex.labels[0].value.as_str()))
            .collect::<Vec<_>>(),
        [(99, "early"), (100, "cold"), (100, "late")]
    );
    let writes = donor.writes.clone();
    drop(donor);
    for pool in [&mut native, &mut repaired] {
        assert_eq!(read(pool, old), history);
        assert_eq!(read(pool, current), expected);
        check_retries(pool, &writes);
        assert_eq!(
            read(pool, ReadWatermark::new(Epoch(2), current.committed_seq)),
            expected
        );
    }
}

#[test]
fn missing_object_wrong_cursor_and_stale_cut_preserve_the_installed_prefix() {
    let donor = Donor::new();
    let root = tempdir().unwrap();
    let mut target = donor.enroll(&root);
    let start = |cut| {
        donor
            .pool
            .prepare_archived_slice_export(&selector(cut))
            .unwrap()
            .paged(3, 2, BYTES, BUDGET, BYTES)
            .start(
                &donor.receipts,
                DirectoryObjects::open(donor.objects.path()).unwrap(),
                6,
                BYTES,
                BUDGET,
                BYTES,
            )
    };
    let mut pages = start(donor.enrollment.cut);
    let first = pages.next_page(cursor(&target)).unwrap();
    let head = first.repair;
    let milestone = publish(
        &mut target,
        &head.header,
        &head.chunks,
        first.previous,
        first.more,
    )
    .unwrap();
    assert!(!milestone.fully_caught_up);
    target = reopen(target, &root);
    check_progress(&target, &donor, 1);
    let before = state(&target);
    let previous = cursor(&target);
    assert_eq!(first.next, previous);

    // This is a valid, fully staged page, but its request cursor is now stale.
    assert!(matches!(
        publish(
            &mut target,
            &head.header,
            &head.chunks,
            first.previous,
            first.more
        ),
        Err(ContractError::InvalidArgument(
            "backfill page no longer current"
        ))
    ));
    assert_eq!(state(&target), before);

    // A real older export shares the first key but finishes a page too early.
    let mut older = start(TabletSeq(2));
    assert_eq!(older.next_page(None).unwrap().next, previous);
    let last = older.next_page(previous).unwrap();
    assert!(older.is_complete());
    assert!(!last.more);
    let stale = last.repair;
    assert_eq!(stale.header.selector.seq_range.end_inclusive, TabletSeq(2));
    assert!(stale.archive_bytes > 0);

    // Changing just the sequence in the request invalidates the page digest.
    let mut wrong = previous.unwrap();
    wrong.after.4 -= 1;
    let writer = target.slice_part_writer(T, E, &stale.chunks).unwrap();
    assert!(matches!(
        writer.write_backfill_page(&stale.header, &stale.chunks, Some(wrong), last.more),
        Err(ContractError::SliceIntegrityMismatch(_))
    ));
    assert_eq!(state(&target), before);

    // With its authentic cursor this page stages, but cannot cover sequence 3.
    assert!(matches!(
        publish(
            &mut target,
            &stale.header,
            &stale.chunks,
            previous,
            last.more
        ),
        Err(ContractError::InvalidArgument(_))
    ));
    assert_eq!(state(&target), before);

    let receipt = donor.receipts.values().next().unwrap();
    let object = donor.objects.path().join(receipt.object_name());
    let moved = donor.objects.path().join("unavailable");
    fs::rename(&object, &moved).unwrap();
    assert!(matches!(
        pages.next_page(previous),
        Err(ContractError::StorageIo(_))
    ));
    assert_eq!(state(&target), before);
    // Restoring the object cannot revive a failed source-side generator.
    fs::rename(moved, object).unwrap();
    assert!(!pages.is_complete());
    assert!(matches!(
        pages.next_page(previous),
        Err(ContractError::InvalidArgument(_))
    ));
    assert_eq!(state(&target), before);
    target = reopen(target, &root);
    assert_eq!(state(&target), before);
    check_progress(&target, &donor, 1);
}
