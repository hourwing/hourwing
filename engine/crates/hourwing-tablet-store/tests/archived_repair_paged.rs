// SPDX-License-Identifier: Apache-2.0
//! Native pages and an independent, cacheless reader of real directory objects.

use hourwing_faultfs::RealFs;
use hourwing_tablet_contract::{
    coverage::BackfillCursor, CanonicalLabel, ContractError, CoverageManifest, Epoch, LedgerLookup,
    LogicalSliceChunk, LogicalSliceHeader, LogicalSliceSelector, MonoMillis, NodeWriteBatch,
    OriginSeq, ReadWatermark, RetryLedger, RetryLedgerConfig, SampleValue, ScopeGroupId, ScopeId,
    SeqRange, SimClock, SimStepEngine, SlotId, SlotRange, SubBatchId, TabletId, TabletRegistration,
    TabletRole, TabletSeq, TabletStorageEngine, TabletWriteSubBatch, TimeRange, WriteExemplar,
};
use hourwing_tablet_store::{
    encode_logical_slice, l0_part_filename,
    l1_part::cold::{ArchiveBudget, ArchivedPart, ColdTier, DirectoryObjects, PartObjects},
    l1_part_filename, PersistentTabletPool, TabletPoolConfig,
};
use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use std::{fs, io};
use tempfile::{tempdir, TempDir};

const G: ScopeGroupId = ScopeGroupId::SHARED;
const T: TabletId = TabletId(1);
const E: Epoch = Epoch(1);
const A: ScopeId = ScopeId(2);
const B: ScopeId = ScopeId(3);
const BYTES: usize = 1 << 20;
const BUDGET: ArchiveBudget = ArchiveBudget {
    parts: 32,
    bytes: BYTES,
};

fn selector(end: u64) -> LogicalSliceSelector {
    LogicalSliceSelector {
        tablet_id: T,
        scope_group: G,
        slot_range: SlotRange::new(0, 127).unwrap(),
        scope_filter: None,
        seq_range: SeqRange::new(TabletSeq::FIRST, TabletSeq(end)).unwrap(),
        time_range: CoverageManifest::ALL_TIME,
    }
}

#[derive(Clone)]
struct Reader {
    objects: DirectoryObjects,
    gets: Arc<Mutex<Vec<(String, usize)>>>,
}

impl PartObjects for Reader {
    fn put_if_absent(&self, _: &ArchivedPart, _: &[u8]) -> io::Result<()> {
        panic!("a repair must not publish an object")
    }

    fn get(&self, part: &ArchivedPart, dst: &mut [u8]) -> io::Result<()> {
        self.gets
            .lock()
            .unwrap()
            .push((part.object_name(), dst.len()));
        self.objects.get(part, dst)
    }
}

#[derive(Debug)]
struct Expected {
    bytes: Vec<u8>,
    next: Option<BackfillCursor>,
}

fn expected(header: &LogicalSliceHeader, chunks: &[LogicalSliceChunk], more: bool) -> Expected {
    // Compute the maximum over *all* rows independently of the product's
    // last-chunk shortcut, including exemplar-only groups.
    let next = more.then(|| {
        let after = chunks
            .iter()
            .flat_map(|c| {
                c.samples
                    .iter()
                    .map(move |s| {
                        (
                            c.scope_id,
                            s.series_id,
                            s.timestamp_ms,
                            s.origin.epoch,
                            s.origin.tablet_seq,
                        )
                    })
                    .chain(c.exemplars.iter().map(move |e| {
                        (
                            c.scope_id,
                            e.series_id,
                            e.timestamp_ms,
                            e.origin.epoch,
                            e.origin.tablet_seq,
                        )
                    }))
            })
            .max()
            .unwrap();
        BackfillCursor {
            window: header.selector.time_range,
            after,
        }
    });
    Expected {
        bytes: encode_logical_slice(header, chunks),
        next,
    }
}

struct Case {
    pool: PersistentTabletPool<RealFs, SimClock>,
    clock: Arc<SimClock>,
    source: TempDir,
    objects: TempDir,
    reader: Reader,
    receipts: BTreeMap<u64, ArchivedPart>,
}

impl Case {
    fn new() -> Self {
        let source = tempdir().unwrap();
        let objects = tempdir().unwrap();
        let clock = Arc::new(SimClock::new(1_000_000_000));
        let mut pool = PersistentTabletPool::open(
            RealFs::default(),
            source.path(),
            clock.clone(),
            TabletPoolConfig::default(),
        )
        .unwrap();
        let slots = selector(1).slot_range;
        pool.register_tablet(TabletRegistration::standard(
            G,
            T,
            slots,
            E,
            TabletRole::Primary,
            CoverageManifest::new_full(G, T, slots, E),
        ))
        .unwrap();
        let reader = Reader {
            objects: DirectoryObjects::open(objects.path()).unwrap(),
            gets: Arc::default(),
        };
        Self {
            pool,
            clock,
            source,
            objects,
            reader,
            receipts: BTreeMap::new(),
        }
    }

    fn write(
        &mut self,
        scope: ScopeId,
        slot: u16,
        points: &[(i64, f64)],
        traces: &[(i64, &str)],
        commit: bool,
    ) {
        let seq = self.pool.tablet_fence_state(T).unwrap().durable_seq.0 + 1;
        let (def, fresh) = self
            .pool
            .allocate_series(
                T,
                scope,
                SlotId(slot),
                vec![CanonicalLabel::new("__name__", format!("repair_{slot}")).unwrap()],
                OriginSeq::ZERO,
            )
            .unwrap();
        let series_id = def.series_id;
        let out = self.pool.submit_node_write_batch(NodeWriteBatch {
            sub_batches: vec![TabletWriteSubBatch {
                tablet_id: T,
                scope_id: scope,
                epoch: E,
                sub_batch_id: SubBatchId(seq.into()),
                payload_sha256: [seq as u8; 32],
                series_defs: if fresh { vec![def] } else { vec![] },
                samples: points
                    .iter()
                    .map(|&(ts, v)| (series_id, ts, SampleValue::Float(v)))
                    .collect(),
                exemplars: traces
                    .iter()
                    .map(|&(timestamp_ms, trace)| WriteExemplar {
                        series_id,
                        timestamp_ms,
                        value: 1.0,
                        labels: vec![CanonicalLabel::new("trace_id", trace).unwrap()],
                    })
                    .collect(),
            }],
        });
        assert!(matches!(out.results.as_slice(), [Ok(_)]), "{out:?}");
        if commit {
            self.pool
                .advance_committed_seq(T, E, TabletSeq(seq))
                .unwrap();
        }
    }

    fn seal(&mut self, archive_scope: ScopeId) {
        let l0 = self.pool.sim_step_checkpoint_l0().unwrap();
        assert_eq!(l0.len(), 1);
        let parts = self.pool.sim_step_compact_l0_to_l1(l0[0].part_id).unwrap();
        let publisher = ColdTier::start(
            DirectoryObjects::open(self.objects.path()).unwrap(),
            BYTES,
            0,
        )
        .unwrap();
        for meta in parts.into_iter().filter(|m| m.scope_id == archive_scope) {
            let id = meta.part_id;
            let receipt = publisher
                .try_archive(self.source.path(), meta)
                .unwrap()
                .recv_timeout(Duration::from_secs(10))
                .unwrap()
                .unwrap();
            assert!(self.receipts.insert(id, receipt).is_none());
        }
    }

    fn mixed() -> Self {
        let mut c = Self::new();
        // A single archived L1 with four rows. A later sequence at 100
        // divides it across two pages, ending the second with only a trace.
        c.write(
            A,
            1,
            &[(100, 9.0), (100, -0.0)],
            &[(100, "b"), (100, "a"), (104, "last")],
            true,
        );
        c.seal(A);
        c.write(A, 1, &[(100, 4.0)], &[(100, "new")], true);
        c.write(B, 3, &[], &[(1, "other")], true);
        c.seal(B); // No receipt for A's second L1.
        c.write(A, 2, &[(90, 5.0)], &[(90, "l0")], true);
        assert_eq!(c.pool.sim_step_checkpoint_l0().unwrap().len(), 1);
        c.write(A, 2, &[(91, 6.0)], &[], true);
        c.write(A, 2, &[(92, 7.0)], &[(92, "pending")], false);
        c.clock.advance_ms(37);
        assert_eq!(c.receipts.len(), 2);
        c
    }
}

#[test]
fn pinned_mixed_pages_match_native_bytes_ledger_and_full_keys() {
    let c = Case::mixed();
    let cut = selector(5);
    let manifest = c.pool.manifest_seq();
    let fence = c.pool.tablet_fence_state(T).unwrap().clone();
    let coverage = c.pool.tablet_coverage(T).unwrap().clone();
    let (&id, first) = c.receipts.first_key_value().unwrap();
    let (&other_id, other) = c.receipts.last_key_value().unwrap();
    let l1_bytes = c
        .pool
        .l1_parts(T)
        .unwrap()
        .iter()
        .map(|meta| {
            fs::metadata(c.source.path().join(l1_part_filename(meta.part_id)))
                .unwrap()
                .len() as usize
        })
        .sum::<usize>();
    let l0_bytes = fs::metadata(
        c.source
            .path()
            .join(l0_part_filename(c.pool.l0_part_ids(T).unwrap()[0])),
    )
    .unwrap()
    .len() as usize;
    let get_bytes = 2 * first.bytes() + other.bytes();
    let native = (0..3)
        .map(|_| c.pool.prepare_slice_export(&cut).unwrap())
        .collect::<Vec<_>>();
    let mut pages = c
        .pool
        .prepare_archived_slice_export(&cut)
        .unwrap()
        .paged(
            3,
            4,
            BYTES,
            ArchiveBudget {
                parts: 1,
                bytes: BYTES,
            },
            BYTES,
        )
        .start(
            &c.receipts,
            c.reader.clone(),
            10,
            BYTES,
            ArchiveBudget {
                parts: 3,
                bytes: get_bytes,
            },
            BYTES,
        );

    // The original path goes away after capture. Every page must use the
    // pinned inode and repeat the original ledger ages, not take a fresh cut.
    let name = c.source.path().join(l1_part_filename(id));
    let moved = c.source.path().join("pinned");
    fs::rename(&name, &moved).unwrap();
    c.clock.advance_ms(500);
    let mut previous: Option<BackfillCursor> = None;
    let mut ledger = RetryLedger::new(RetryLedgerConfig::default()).unwrap();
    let mut total_get = 0;
    let (mut full, mut hot, mut proof) = (0, 0, 0);
    let initial = pages.progress();
    assert!(!initial.complete && initial.failure.is_none());
    assert_eq!(initial.exported.pages, 0);
    assert!(initial.exported.last.is_none());
    assert_eq!(initial.remaining.pages, 3);
    for (i, export) in native.into_iter().enumerate() {
        let (header, mut chunks, more) = export
            .run_page(4, BYTES, previous.map(|p| p.after))
            .unwrap();
        let baseline = expected(&header, &chunks, more);
        let page = pages.next_page(previous).unwrap();
        assert_eq!(page.previous, previous);
        assert_eq!(page.next, baseline.next);
        assert_eq!(page.more, more);
        assert_eq!(more, i < 2);
        assert_eq!(pages.is_complete(), !more);
        assert_eq!(page.rows, [3, 3, 4][i]);
        assert_eq!(page.source_l0_bytes, l0_bytes);
        assert_eq!(page.source_l1_bytes, l1_bytes);
        let (part, receipt) = if i < 2 {
            (id, first)
        } else {
            (other_id, other)
        };
        assert!(page.proof_bytes >= 2 * receipt.bytes());
        assert_eq!(
            page.candidates,
            ArchiveBudget {
                parts: 1,
                bytes: receipt.bytes()
            }
        );
        assert_eq!(page.candidate_rows, [4, 4, 1][i]);
        let repair = page.repair;
        assert_eq!(repair.header.content_sha256, header.content_sha256);
        assert_eq!(repair.header, header);
        assert_eq!(
            encode_logical_slice(&repair.header, &repair.chunks),
            baseline.bytes
        );
        assert_eq!(repair.reused_part_ids, [part]);
        assert_eq!(repair.archive_bytes, receipt.bytes());
        assert_eq!(
            repair.unconfirmed_l1,
            ArchiveBudget {
                parts: 2,
                bytes: l1_bytes - receipt.bytes()
            }
        );
        total_get += repair.archive_bytes;
        assert_eq!(repair.full_bytes, baseline.bytes.len());
        for chunk in &mut chunks {
            chunk
                .samples
                .retain(|s| !matches!(s.origin.tablet_seq, 1 | 3));
            chunk
                .exemplars
                .retain(|ex| !matches!(ex.origin.tablet_seq, 1 | 3));
        }
        assert_eq!(
            repair.hot_bytes,
            encode_logical_slice(&header, &chunks).len()
        );
        assert!(repair.saved_bytes > 0);
        assert_eq!(repair.hot_bytes + repair.saved_bytes, repair.full_bytes);

        full += baseline.bytes.len();
        hot += repair.hot_bytes;
        proof += page.proof_bytes;
        let progress = pages.progress();
        assert_eq!(pages.progress(), progress);
        assert_eq!(progress.complete, !more);
        assert!(progress.failure.is_none());
        let done = progress.exported;
        assert_eq!(done.pages, i + 1);
        let last = done.last.unwrap();
        assert_eq!(last.previous, previous);
        assert_eq!(last.next, baseline.next);
        if let Some(next) = baseline.next {
            assert_eq!(last.through, Some(next.after));
        } else {
            assert_eq!(last.through.unwrap().0, B);
        }
        assert_eq!(done.rows, [3, 6, 10][i]);
        assert_eq!(done.full_bytes, full);
        assert_eq!(done.hot_bytes, hot);
        assert_eq!(done.saved_bytes, full - hot);
        assert_eq!(done.source_l0_bytes, (i + 1) * l0_bytes);
        assert_eq!(done.source_l1_bytes, (i + 1) * l1_bytes);
        assert_eq!(done.proof_bytes, proof);
        assert_eq!(done.candidate_rows, [4, 8, 9][i]);
        assert_eq!(done.candidates.parts, i + 1);
        assert_eq!(done.candidates.bytes, total_get);
        assert_eq!(done.verified_gets, done.candidates);
        let left = progress.remaining;
        assert_eq!(left.pages, 3 - done.pages);
        assert_eq!(left.rows, 10 - done.rows);
        assert_eq!(left.full_bytes, BYTES - full);
        assert_eq!(left.candidate_rows, 10 - done.candidate_rows);
        assert_eq!(left.candidates.parts, 3 - done.candidates.parts);
        assert_eq!(left.candidates.bytes, get_bytes - total_get);
        assert_eq!(
            left.source_bytes,
            BYTES - (i + 1) * (l0_bytes + l1_bytes) - proof
        );
        eprintln!(
            "page={i} full={} hot={} saved={} get={} l0={} l1={} proof={} unconfirmed_l1={}",
            repair.full_bytes,
            repair.hot_bytes,
            repair.saved_bytes,
            repair.archive_bytes,
            page.source_l0_bytes,
            page.source_l1_bytes,
            page.proof_bytes,
            repair.unconfirmed_l1.bytes
        );

        let entries = &repair.header.retry_ledger_entries;
        assert_eq!(entries.len(), 5);
        let now = MonoMillis(10_000);
        ledger
            .install_committed_entries(
                entries,
                now,
                ReadWatermark::new(E, TabletSeq(5)),
                &fence.lineage,
            )
            .unwrap();
        for e in entries {
            assert_eq!(e.age_ms, 37);
            assert_eq!(
                ledger.check(e.key, &e.payload_sha256, now).unwrap(),
                LedgerLookup::DuplicateHit(e.receipt)
            );
        }
        if i == 0 {
            let first_key = page.next.unwrap().after;
            assert_eq!((first_key.2, first_key.3, first_key.4), (100, 1, 1));
            assert_eq!(repair.chunks[0].exemplars.len(), 2);
        } else if i == 1 {
            let start = &repair.chunks[0].samples[0];
            assert_eq!((start.timestamp_ms, start.origin.tablet_seq), (100, 2));
            assert_eq!(page.next.unwrap().after.2, 104);
        }
        previous = page.next;
    }
    fs::rename(moved, name).unwrap();
    assert_eq!(total_get, get_bytes);
    assert_eq!(
        *c.reader.gets.lock().unwrap(),
        [
            (first.object_name(), first.bytes()),
            (first.object_name(), first.bytes()),
            (other.object_name(), other.bytes())
        ]
    );
    assert_eq!(c.pool.manifest_seq(), manifest);
    assert_eq!(c.pool.tablet_fence_state(T).unwrap(), &fence);
    assert_eq!(c.pool.tablet_coverage(T).unwrap(), &coverage);
    assert!(pages.next_page(None).is_err());
}

#[test]
fn byte_pages_reopen_one_object_and_charge_every_read() {
    let mut c = Case::new();
    let points = (0..32).map(|n| (n, n as f64)).collect::<Vec<_>>();
    c.write(A, 1, &points, &[], true);
    c.seal(A);
    let cut = selector(1);
    let size = c.receipts.first_key_value().unwrap().1.bytes();
    let per_page = ArchiveBudget {
        parts: 1,
        bytes: size,
    };
    let mut pages = c
        .pool
        .prepare_archived_slice_export(&cut)
        .unwrap()
        .paged(32, 64, 512, per_page, 3 * size)
        .start(&c.receipts, c.reader.clone(), 1024, BYTES, BUDGET, BYTES);
    let mut cursor: Option<BackfillCursor> = None;
    let (mut count, mut rows, mut logical) = (0, 0, 0);
    loop {
        let (header, chunks, more) = c
            .pool
            .prepare_slice_export(&cut)
            .unwrap()
            .run_page(64, 512, cursor.map(|p| p.after))
            .unwrap();
        let native = expected(&header, &chunks, more);
        let page = pages.next_page(cursor).unwrap();
        assert_eq!(page.previous, cursor);
        assert_eq!(page.next, native.next);
        assert_eq!(page.more, more);
        assert_eq!(page.repair.header, header);
        assert_eq!(
            encode_logical_slice(&page.repair.header, &page.repair.chunks),
            native.bytes
        );
        assert!(page.repair.full_bytes <= 512);
        assert!(page.repair.saved_bytes > 0);
        assert_eq!(page.repair.archive_bytes, size);
        assert_eq!(page.source_l1_bytes, size);
        assert_eq!(page.source_l0_bytes, 0);
        assert_eq!(page.proof_bytes, 2 * size);
        assert_eq!(page.candidate_rows, 32);
        assert_eq!(page.candidates, per_page);
        count += 1;
        rows += page.rows;
        logical += page.repair.full_bytes;
        cursor = native.next;
        if !more {
            break;
        }
    }
    assert!(pages.is_complete());
    assert!(count >= 2);
    assert_eq!(rows, 32);
    assert_eq!(c.reader.gets.lock().unwrap().len(), count);
    let total = ArchiveBudget {
        parts: count,
        bytes: count * size,
    };
    let work = 32 * count;
    let source = 3 * count * size;
    // Each run must stop before the last GET if any cumulative ceiling
    // is short. The physical row budget includes repeated full decodes.
    for (max_pages, max_rows, max_bytes, budget, max_source) in [
        (count - 1, work, logical, total, source),
        (count, work - 1, logical, total, source),
        (count, work, logical - 1, total, source),
        (
            count,
            work,
            logical,
            ArchiveBudget {
                parts: count - 1,
                ..total
            },
            source,
        ),
        (
            count,
            work,
            logical,
            ArchiveBudget {
                bytes: count * size - 1,
                ..total
            },
            source,
        ),
        (count, work, logical, total, source - 1),
    ] {
        let before = c.reader.gets.lock().unwrap().len();
        let mut limited = c
            .pool
            .prepare_archived_slice_export(&cut)
            .unwrap()
            .paged(max_pages, 64, 512, per_page, 3 * size)
            .start(
                &c.receipts,
                c.reader.clone(),
                max_rows,
                max_bytes,
                budget,
                max_source,
            );
        let mut after = None;
        for _ in 1..count {
            after = limited.next_page(after).unwrap().next;
        }
        let prefix = limited.progress();
        assert!(matches!(
            limited.next_page(after),
            Err(ContractError::InvalidArgument(
                "archived repair budget exceeded"
            ))
        ));
        assert!(!limited.is_complete());
        let stopped = limited.progress();
        let failure = stopped.failure.unwrap();
        assert!(!stopped.complete && failure.budget_exceeded);
        assert_eq!(stopped.exported, prefix.exported);
        assert_eq!(stopped.exported.pages, count - 1);
        assert_eq!(stopped.exported.last.unwrap().next, after);
        assert_eq!(stopped.exported.verified_gets.bytes, (count - 1) * size);
        assert_eq!(failure.previous, after);
        assert_eq!(failure.before, prefix.remaining);
        assert_eq!(stopped.remaining.pages, 0);
        // A page-count rejection happens before the scan. Other limits
        // can fail after real work even though the last GET never starts.
        assert_eq!(failure.cost_unknown, max_pages == count);
        if max_pages < count {
            assert_eq!(stopped.remaining, prefix.remaining);
        }
        assert!(limited.next_page(after).is_err());
        assert_eq!(limited.progress(), stopped);
        assert_eq!(c.reader.gets.lock().unwrap().len() - before, count - 1);
    }
}

#[test]
fn no_proof_partial_time_and_parts_larger_than_the_row_ceiling_stay_hot() {
    let c = Case::mixed();
    let mut partial = selector(5);
    partial.scope_filter = Some(A);
    partial.time_range = TimeRange::inclusive(90, 100).unwrap(); // excludes trace 104
    let oversized = LogicalSliceSelector {
        scope_filter: Some(A),
        ..selector(5)
    };
    let none = BTreeMap::new();
    for (cut, hints, max_rows) in [
        (selector(5), &none, 4),
        (partial, &c.receipts, 4),
        (oversized, &c.receipts, 3),
    ] {
        let mut pages = c
            .pool
            .prepare_archived_slice_export(&cut)
            .unwrap()
            .paged(8, max_rows, BYTES, ArchiveBudget::default(), BYTES)
            .start(
                hints,
                c.reader.clone(),
                16,
                BYTES,
                ArchiveBudget::default(),
                BYTES,
            );
        let mut cursor: Option<BackfillCursor> = None;
        loop {
            let (header, chunks, more) = c
                .pool
                .prepare_slice_export(&cut)
                .unwrap()
                .run_page(max_rows, BYTES, cursor.map(|p| p.after))
                .unwrap();
            let native = expected(&header, &chunks, more);
            let page = pages.next_page(cursor).unwrap();
            assert_eq!(page.next, native.next);
            assert_eq!(page.more, more);
            assert_eq!(page.repair.header, header);
            assert_eq!(
                encode_logical_slice(&page.repair.header, &page.repair.chunks),
                native.bytes
            );
            assert_eq!(page.repair.hot_bytes, native.bytes.len());
            assert_eq!(page.repair.saved_bytes, 0);
            assert!(page.repair.reused_part_ids.is_empty());
            assert_eq!(page.repair.archive_bytes, 0);
            assert_eq!(page.candidates, ArchiveBudget::default());
            assert_eq!(pages.is_complete(), !more);
            let done = pages.progress().exported;
            assert_eq!(done.hot_bytes, done.full_bytes);
            assert_eq!(done.verified_gets, ArchiveBudget::default());
            if !more {
                break;
            }
            cursor = native.next;
        }
    }
    assert!(c.reader.gets.lock().unwrap().is_empty());
}

#[test]
fn replay_skip_wrong_window_and_extra_terminal_calls_fail_closed() {
    let c = Case::mixed();
    let cut = selector(5);
    let start = || {
        c.pool
            .prepare_archived_slice_export(&cut)
            .unwrap()
            .paged(3, 4, BYTES, BUDGET, BYTES)
            .start(&c.receipts, c.reader.clone(), 10, BYTES, BUDGET, BYTES)
    };
    let mut valid = start();
    let first = valid.next_page(None).unwrap().next.unwrap();
    let second = valid.next_page(Some(first)).unwrap().next.unwrap();
    let wrong = BackfillCursor {
        window: TimeRange::inclusive(1, 104).unwrap(),
        ..first
    };
    for unexpected in [None, Some(second), Some(wrong)] {
        let mut pages = start();
        assert_eq!(pages.next_page(None).unwrap().next, Some(first));
        let prefix = pages.progress();
        let before = c.reader.gets.lock().unwrap().len();
        assert!(pages.next_page(unexpected).is_err());
        let stopped = pages.progress();
        let failure = stopped.failure.unwrap();
        assert_eq!(failure.previous, unexpected);
        assert!(!failure.budget_exceeded && !failure.cost_unknown);
        assert_eq!(stopped.exported, prefix.exported);
        assert_eq!(stopped.remaining, prefix.remaining);
        assert!(pages.next_page(Some(first)).is_err());
        assert_eq!(pages.progress(), stopped);
        assert!(!pages.is_complete());
        assert_eq!(c.reader.gets.lock().unwrap().len(), before);
    }
    let mut skipped = start();
    assert!(skipped.next_page(Some(first)).is_err());
    assert!(!skipped.is_complete());
    assert!(!valid.next_page(Some(second)).unwrap().more);
    assert!(valid.is_complete());
    let complete = valid.progress();
    assert!(complete.complete && complete.failure.is_none());
    assert!(valid.next_page(Some(second)).is_err());
    assert!(!valid.is_complete());
    let extra = valid.progress();
    assert!(!extra.complete && extra.failure.is_some());
    assert_eq!(extra.exported, complete.exported);
    assert_eq!(extra.remaining, complete.remaining);
}

#[test]
fn missing_or_changed_object_after_first_page_cannot_be_masked_by_prior_get() {
    let c = Case::mixed();
    let cut = selector(5);
    let (id, first) = c.receipts.first_key_value().unwrap();
    let path = c.objects.path().join(first.object_name());
    let original = fs::read(&path).unwrap();
    for missing in [true, false] {
        let mut pages = c
            .pool
            .prepare_archived_slice_export(&cut)
            .unwrap()
            .paged(3, 4, BYTES, BUDGET, BYTES)
            .start(&c.receipts, c.reader.clone(), 10, BYTES, BUDGET, BYTES);
        let cursor = pages.next_page(None).unwrap().next;
        assert!(cursor.is_some());
        let prefix = pages.progress();
        assert_eq!(prefix.exported.pages, 1);
        assert_eq!(prefix.exported.last.unwrap().next, cursor);
        assert_eq!(prefix.exported.verified_gets.parts, 1);
        assert_eq!(prefix.exported.verified_gets.bytes, first.bytes());
        if missing {
            fs::remove_file(&path).unwrap();
        } else {
            let mut bad = original.clone();
            bad[0] ^= 1;
            fs::write(&path, bad).unwrap();
        }
        let err = pages.next_page(cursor).unwrap_err();
        if missing {
            assert!(matches!(err, ContractError::StorageIo(_)));
        } else {
            assert!(matches!(err, ContractError::CorruptFormat(_)));
        }
        // The second GET was attempted and candidate budgets were debited.
        // Neither implies a second verified body or a second exported page.
        let stopped = pages.progress();
        let failure = stopped.failure.unwrap();
        assert_eq!(failure.previous, cursor);
        assert!(failure.cost_unknown && !failure.budget_exceeded);
        assert_eq!(failure.before, prefix.remaining);
        assert!(!stopped.complete);
        assert_eq!(stopped.exported, prefix.exported);
        assert_eq!(stopped.remaining.pages, 1);
        assert_eq!(stopped.remaining.rows, 4);
        assert_eq!(stopped.remaining.candidate_rows, 2);
        assert_eq!(stopped.remaining.candidates.parts, BUDGET.parts - 2);
        assert_eq!(
            stopped.remaining.candidates.bytes,
            BYTES - 2 * first.bytes()
        );
        assert!(stopped.remaining.source_bytes < prefix.remaining.source_bytes);
        assert!(stopped.remaining.full_bytes < prefix.remaining.full_bytes);
        fs::write(&path, &original).unwrap();
        assert!(matches!(
            pages.next_page(cursor),
            Err(ContractError::InvalidArgument(
                "unexpected archived page cursor"
            ))
        ));
        assert_eq!(pages.progress(), stopped);
        assert!(!pages.is_complete());
    }
    let mut wrong = c.receipts.clone();
    wrong.insert(*id, c.receipts.last_key_value().unwrap().1.clone());
    let mut pages = c
        .pool
        .prepare_archived_slice_export(&cut)
        .unwrap()
        .paged(3, 4, BYTES, BUDGET, BYTES)
        .start(&wrong, c.reader.clone(), 10, BYTES, BUDGET, BYTES);
    assert!(matches!(
        pages.next_page(None),
        Err(ContractError::CorruptFormat(_))
    ));
    assert!(!pages.is_complete());
    let failed = pages.progress();
    assert!(failed.failure.unwrap().cost_unknown);
    assert_eq!(failed.exported.pages, 0);
    assert!(failed.exported.last.is_none());
    assert_eq!(c.reader.gets.lock().unwrap().len(), 4);
}

#[test]
fn page_ceilings_reject_oversized_keys_metadata_and_physical_work_before_get() {
    let c = Case::mixed();
    let cut = selector(5);
    let size = c.receipts.first_key_value().unwrap().1.bytes();
    let (_, chunks, _) = c
        .pool
        .prepare_slice_export(&cut)
        .unwrap()
        .run_page(2, BYTES, None)
        .unwrap();
    assert_eq!(chunks[0].samples.len() + chunks[0].exemplars.len(), 3);
    for (rows, bytes, archive, source) in [
        (2, BYTES, BUDGET, BYTES),
        (4, 1, BUDGET, BYTES),
        (
            4,
            BYTES,
            ArchiveBudget {
                parts: 0,
                bytes: BYTES,
            },
            BYTES,
        ),
        (
            4,
            BYTES,
            ArchiveBudget {
                parts: 1,
                bytes: size - 1,
            },
            BYTES,
        ),
        (4, BYTES, BUDGET, 1),
    ] {
        let mut pages = c
            .pool
            .prepare_archived_slice_export(&cut)
            .unwrap()
            .paged(3, rows, bytes, archive, source)
            .start(&c.receipts, c.reader.clone(), 10, BYTES, BUDGET, BYTES);
        assert!(pages.next_page(None).is_err());
        assert!(!pages.is_complete());
    }
    assert!(c.reader.gets.lock().unwrap().is_empty());

    let mut pages = c
        .pool
        .prepare_archived_slice_export(&cut)
        .unwrap()
        .paged(3, 4, BYTES, BUDGET, BYTES)
        .start(&c.receipts, c.reader.clone(), 9, BYTES, BUDGET, BYTES);
    let first = pages.next_page(None).unwrap();
    let second = pages.next_page(first.next).unwrap();
    assert!(pages.next_page(second.next).is_err()); // total native rows = 10
    assert!(!pages.is_complete());
    assert_eq!(c.reader.gets.lock().unwrap().len(), 2);
}

#[test]
fn single_page_parity_and_empty_selection_preserve_the_portable_prefix() {
    let c = Case::mixed();
    let cut = selector(5);
    let capture = || c.pool.prepare_archived_slice_export(&cut).unwrap();
    // Keep the original API's one-page rejection even when the caller has receipts.
    assert!(capture()
        .run(&c.receipts, c.reader.clone(), 4, BYTES, BUDGET)
        .is_err());
    let old = capture()
        .run(&c.receipts, c.reader.clone(), 16, BYTES, BUDGET)
        .unwrap();
    let mut single = capture().paged(1, 16, BYTES, BUDGET, BYTES).start(
        &c.receipts,
        c.reader.clone(),
        16,
        BYTES,
        BUDGET,
        BYTES,
    );
    let page = single.next_page(None).unwrap();
    assert!(!page.more && page.next.is_none() && single.is_complete());
    assert_eq!(page.repair.header, old.header);
    assert_eq!(
        encode_logical_slice(&page.repair.header, &page.repair.chunks),
        encode_logical_slice(&old.header, &old.chunks)
    );
    assert_eq!(page.repair.hot_bytes, old.hot_bytes);
    assert_eq!(page.repair.archive_bytes, old.archive_bytes);

    let mut empty = cut.clone();
    empty.scope_filter = Some(ScopeId(99));
    let before = c.reader.gets.lock().unwrap().len();
    let mut pages = c
        .pool
        .prepare_archived_slice_export(&empty)
        .unwrap()
        .paged(1, 4, BYTES, ArchiveBudget::default(), 0)
        .start(
            &c.receipts,
            c.reader.clone(),
            0,
            BYTES,
            ArchiveBudget::default(),
            0,
        );
    let end = pages.next_page(None).unwrap();
    assert!(!end.more && end.next.is_none() && pages.is_complete());
    assert!(end.repair.chunks.is_empty());
    let progress = pages.progress();
    assert!(progress.complete && progress.failure.is_none());
    assert_eq!(progress.exported.pages, 1);
    let last = progress.exported.last.unwrap();
    assert!(last.previous.is_none() && last.next.is_none() && last.through.is_none());
    assert_eq!(progress.exported.rows, 0);
    assert_eq!(progress.exported.full_bytes, end.repair.full_bytes);
    assert_eq!(progress.exported.verified_gets, ArchiveBudget::default());
    assert_eq!(progress.remaining.pages, 0);
    assert_eq!(progress.remaining.full_bytes, BYTES - end.repair.full_bytes);
    assert_eq!(
        end.repair.header.retry_ledger_entries,
        old.header.retry_ledger_entries
    );
    assert_eq!(end.repair.hot_bytes, end.repair.full_bytes);
    assert_eq!(c.reader.gets.lock().unwrap().len(), before);
}
