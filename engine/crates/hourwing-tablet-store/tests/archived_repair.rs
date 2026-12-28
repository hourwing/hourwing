// SPDX-License-Identifier: Apache-2.0
//! Real local pool, separately opened object reader, no replica installation.

use hourwing_faultfs::RealFs;
use hourwing_tablet_contract::{
    CanonicalLabel, ContractError, CoverageManifest, Epoch, LedgerLookup, LogicalSliceSelector,
    MonoMillis, NodeId, NodeWriteBatch, OriginSeq, ReadWatermark, RetryLedger, RetryLedgerConfig,
    RetryLedgerKey, SampleValue, ScopeGroupId, ScopeId, SeqRange, SimClock, SimStepEngine,
    SingleScopePartMeta, SlotId, SlotRange, SubBatchId, TabletId, TabletRegistration, TabletRole,
    TabletSeq, TabletStorageEngine, TabletWriteSubBatch, TimeRange, WriteExemplar,
};
use hourwing_tablet_store::{
    encode_logical_slice,
    l1_part::cold::{ArchiveBudget, ArchivedPart, ColdTier, DirectoryObjects, PartObjects},
    l1_part_filename, PersistentTabletPool, RoleChange, TabletPoolConfig,
};
use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;
use std::{fs, io};
use tempfile::{tempdir, TempDir};

const T: TabletId = TabletId(1);
const G: ScopeGroupId = ScopeGroupId::SHARED;
const A: ScopeId = ScopeId(2);
const B: ScopeId = ScopeId(3);
const BYTES: usize = 1 << 20;
const BUDGET: ArchiveBudget = ArchiveBudget {
    parts: 8,
    bytes: BYTES,
};

type Receipts = BTreeMap<u64, ArchivedPart>;

fn selector(start: u64, end: u64) -> LogicalSliceSelector {
    LogicalSliceSelector {
        scope_group: G,
        tablet_id: T,
        slot_range: SlotRange::new(0, 127).unwrap(),
        scope_filter: None,
        seq_range: SeqRange::new(TabletSeq(start), TabletSeq(end)).unwrap(),
        time_range: CoverageManifest::ALL_TIME,
    }
}

#[derive(Clone)]
struct Receiver {
    objects: DirectoryObjects,
    offline: Arc<AtomicBool>,
    gets: Arc<AtomicUsize>,
}

impl PartObjects for Receiver {
    fn put_if_absent(&self, _: &ArchivedPart, _: &[u8]) -> io::Result<()> {
        panic!("repair attempted to publish an object")
    }

    fn get(&self, part: &ArchivedPart, dst: &mut [u8]) -> io::Result<()> {
        self.gets.fetch_add(1, Ordering::SeqCst);
        if self.offline.load(Ordering::SeqCst) {
            return Err(io::ErrorKind::TimedOut.into());
        }
        self.objects.get(part, dst)
    }
}

struct Case {
    pool: PersistentTabletPool<RealFs, SimClock>,
    clock: Arc<SimClock>,
    publisher: ColdTier<DirectoryObjects>,
    receiver: Receiver,
    source: TempDir,
    objects: TempDir,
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
        let slots = selector(1, 1).slot_range;
        pool.register_tablet(TabletRegistration::standard(
            G,
            T,
            slots,
            Epoch(1),
            TabletRole::Primary,
            CoverageManifest::new_full(G, T, slots, Epoch(1)),
        ))
        .unwrap();
        let dir = DirectoryObjects::open(objects.path()).unwrap();
        Self {
            pool,
            clock,
            source,
            objects,
            receiver: Receiver {
                objects: dir.clone(),
                offline: Arc::new(AtomicBool::new(false)),
                gets: Arc::new(AtomicUsize::new(0)),
            },
            publisher: ColdTier::start(dir, BYTES, 0).unwrap(),
        }
    }

    fn write(
        &mut self,
        scope: ScopeId,
        points: &[(i64, f64)],
        traces: &[(i64, &str)],
        commit: bool,
    ) {
        let fence = self.pool.tablet_fence_state(T).unwrap();
        let epoch = fence.installed_epoch;
        let seq = fence.durable_seq.0 + 1;
        let (def, fresh) = self
            .pool
            .allocate_series(
                T,
                scope,
                SlotId(if scope == A { 1 } else { 2 }),
                vec![CanonicalLabel::new("__name__", "repair").unwrap()],
                OriginSeq::ZERO,
            )
            .unwrap();
        let id = def.series_id;
        let out = self.pool.submit_node_write_batch(NodeWriteBatch {
            sub_batches: vec![TabletWriteSubBatch {
                tablet_id: T,
                scope_id: scope,
                epoch,
                sub_batch_id: SubBatchId(seq.into()),
                payload_sha256: [seq as u8; 32],
                series_defs: if fresh { vec![def] } else { vec![] },
                samples: points
                    .iter()
                    .map(|&(t, v)| (id, t, SampleValue::Float(v)))
                    .collect(),
                exemplars: traces
                    .iter()
                    .map(|&(t, trace)| WriteExemplar {
                        series_id: id,
                        timestamp_ms: t,
                        value: 1.0,
                        labels: vec![CanonicalLabel::new("trace_id", trace).unwrap()],
                    })
                    .collect(),
            }],
        });
        assert!(matches!(out.results.as_slice(), [Ok(_)]), "{out:?}");
        if commit {
            self.pool
                .advance_committed_seq(T, epoch, TabletSeq(seq))
                .unwrap();
        }
    }

    fn seal(&mut self) -> Vec<SingleScopePartMeta> {
        let l0 = self.pool.sim_step_checkpoint_l0().unwrap();
        assert_eq!(l0.len(), 1);
        self.pool.sim_step_compact_l0_to_l1(l0[0].part_id).unwrap()
    }

    fn archive(&self) -> Receipts {
        self.pool
            .l1_parts(T)
            .unwrap()
            .into_iter()
            .map(|meta| {
                let id = meta.part_id;
                let receipt = self
                    .publisher
                    .try_archive(self.source.path(), meta)
                    .unwrap()
                    .recv_timeout(Duration::from_secs(10))
                    .unwrap()
                    .unwrap();
                (id, receipt)
            })
            .collect()
    }

    fn originals(&self) -> Vec<Vec<u8>> {
        self.pool
            .l1_parts(T)
            .unwrap()
            .iter()
            .map(|m| fs::read(self.source.path().join(l1_part_filename(m.part_id))).unwrap())
            .collect()
    }

    fn baseline(&self, cut: &LogicalSliceSelector) -> Vec<u8> {
        let (header, chunks) = self.pool.export_logical_slice(cut).unwrap();
        encode_logical_slice(&header, &chunks)
    }
}

#[test]
fn receiver_rebuilds_the_full_slice_with_only_the_hot_residual_and_portable_retries() {
    let mut c = Case::new();
    c.write(
        A,
        &[(100, 1.0), (100, 2.0), (102, -0.0)],
        &[(100, "b"), (100, "a"), (100, "a")],
        true,
    );
    c.write(B, &[], &[(101, "exemplar-only")], true);
    assert_eq!(c.seal().len(), 2);
    let receipts = c.archive();
    c.write(A, &[(99, 3.0)], &[(99, "unconfirmed")], true);
    let unconfirmed = c.seal().pop().unwrap();
    let unknown = fs::metadata(c.source.path().join(l1_part_filename(unconfirmed.part_id)))
        .unwrap()
        .len();
    c.write(A, &[(100, 4.0)], &[(100, "late")], true);
    assert_eq!(c.pool.sim_step_checkpoint_l0().unwrap().len(), 1);
    c.write(A, &[(98, 5.0), (98, 6.0)], &[(98, "hot")], true);
    c.write(A, &[(97, 7.0)], &[(97, "uncommitted")], false);
    c.clock.advance_ms(37);
    let cut = selector(1, 5);
    let (header, mut expected) = c.pool.export_logical_slice(&cut).unwrap();
    let full = encode_logical_slice(&header, &expected);
    let fence = c.pool.tablet_fence_state(T).unwrap().clone();
    let coverage = c.pool.tablet_coverage(T).unwrap().clone();
    let originals = c.originals();
    let manifest = c.pool.manifest_seq();
    let prepared = c.pool.prepare_archived_slice_export(&cut).unwrap();
    c.clock.advance_ms(500);
    assert_eq!(c.receiver.gets.load(Ordering::SeqCst), 0);
    let result = prepared
        .run(&receipts, c.receiver.clone(), 64, BYTES, BUDGET)
        .unwrap();
    assert_eq!(result.header, header);
    assert_eq!(encode_logical_slice(&result.header, &result.chunks), full);
    assert_eq!(
        result.reused_part_ids,
        receipts.keys().copied().collect::<Vec<_>>()
    );
    assert_eq!(
        result.archive_bytes,
        receipts.values().map(ArchivedPart::bytes).sum::<usize>()
    );
    assert_eq!(
        result.unconfirmed_l1,
        ArchiveBudget {
            parts: 1,
            bytes: unknown as usize
        }
    );
    assert_eq!(c.receiver.gets.load(Ordering::SeqCst), 2);
    assert_eq!(result.full_bytes, full.len());
    for chunk in &mut expected {
        chunk.samples.retain(|s| s.origin.tablet_seq > 2);
        chunk.exemplars.retain(|e| e.origin.tablet_seq > 2);
    }
    assert_eq!(
        result.hot_bytes,
        encode_logical_slice(&header, &expected).len()
    );
    assert!(result.saved_bytes > 0);
    assert_eq!(result.full_bytes, result.saved_bytes + result.hot_bytes);
    eprintln!(
        "archived_repair full_bytes={} saved_bytes={} hot_bytes={} archive_bytes={} unconfirmed_l1_bytes={}",
        result.full_bytes, result.saved_bytes, result.hot_bytes, result.archive_bytes,
        result.unconfirmed_l1.bytes
    );
    assert_eq!(c.pool.manifest_seq(), manifest);
    assert_eq!(c.pool.tablet_fence_state(T).unwrap(), &fence);
    assert_eq!(c.pool.tablet_coverage(T).unwrap(), &coverage);
    assert_eq!(c.originals(), originals);

    // Exercise the receiver's retry semantics at a different monotonic origin.
    let config = RetryLedgerConfig::default();
    let mut target = RetryLedger::new(config).unwrap();
    let now = MonoMillis(10_000);
    let entries = &result.header.retry_ledger_entries;
    assert_eq!(entries.len(), 5);
    target
        .install_committed_entries(
            entries,
            now,
            ReadWatermark::new(Epoch(1), TabletSeq(5)),
            &fence.lineage,
        )
        .unwrap();
    for e in entries {
        assert_eq!(e.age_ms, 37);
        assert_eq!(
            target.check(e.key, &e.payload_sha256, now).unwrap(),
            LedgerLookup::DuplicateHit(e.receipt)
        );
        assert!(matches!(
            target.check(e.key, &[0; 32], now),
            Err(ContractError::PayloadDigestMismatch(_))
        ));
    }
    assert_eq!(
        target
            .check(RetryLedgerKey::new(A, SubBatchId(6)), &[6; 32], now)
            .unwrap(),
        LedgerLookup::Fresh
    );
    let first = entries[0];
    let expires = MonoMillis(now.0 + config.ttl_ms - first.age_ms);
    assert_eq!(
        target
            .check(first.key, &first.payload_sha256, expires)
            .unwrap(),
        LedgerLookup::Fresh
    );
}

#[test]
fn mixed_epoch_parts_require_whole_time_and_sequence_coverage_at_the_donor_cut() {
    let mut c = Case::new();
    c.write(A, &[(50, 1.0)], &[(51, "old")], true);
    c.pool
        .apply_role_changes(&[RoleChange::AdvanceIncumbent(T, Epoch(2))])
        .unwrap()
        .remove(0)
        .unwrap();
    c.write(A, &[(20, 2.0)], &[(21, "late")], true);
    let mixed = c.seal().pop().unwrap();
    assert_ne!(mixed.min_origin.epoch, mixed.max_origin.epoch);
    c.write(B, &[(20, 3.0)], &[], true);
    assert_eq!(c.seal().len(), 1);
    let receipts = c.archive();
    c.write(A, &[(19, 4.0)], &[], false);
    c.pool
        .apply_role_changes(&[RoleChange::Retain(T, Epoch(3))])
        .unwrap()
        .remove(0)
        .unwrap();
    let mut whole = selector(1, 3);
    whole.scope_filter = Some(A);
    for mut partial in [selector(1, 1), selector(2, 2), selector(1, 2)] {
        partial.scope_filter = Some(A);
        if partial.seq_range == selector(1, 2).seq_range {
            // All samples but not the last exemplar.
            partial.time_range = TimeRange::inclusive(20, 50).unwrap();
        }
        let result = c
            .pool
            .prepare_archived_slice_export(&partial)
            .unwrap()
            .run(
                &receipts,
                c.receiver.clone(),
                64,
                BYTES,
                ArchiveBudget::default(),
            )
            .unwrap();
        assert_eq!(
            encode_logical_slice(&result.header, &result.chunks),
            c.baseline(&partial)
        );
        assert_eq!(result.hot_bytes, result.full_bytes);
        assert_eq!(result.saved_bytes, 0);
        assert_eq!(
            result.unconfirmed_l1.bytes,
            receipts[&mixed.part_id].bytes()
        );
        assert!(result.reused_part_ids.is_empty());
    }
    assert_eq!(c.receiver.gets.load(Ordering::SeqCst), 0);
    let result = c
        .pool
        .prepare_archived_slice_export(&whole)
        .unwrap()
        .run(&receipts, c.receiver.clone(), 64, BYTES, BUDGET)
        .unwrap();
    assert_eq!(result.reused_part_ids, vec![mixed.part_id]);
    assert_eq!(c.receiver.gets.load(Ordering::SeqCst), 1);
    assert_eq!(result.header.source_epoch, Epoch(2));
    assert_eq!(result.chunks.len(), 1);
    assert_eq!(result.chunks[0].scope_id, A);
    assert_eq!(result.chunks[0].exemplars.len(), 2);
    assert!(result.saved_bytes > 0);
    assert_eq!(
        encode_logical_slice(&result.header, &result.chunks),
        c.baseline(&whole)
    );
    for bad in [
        selector(1, 4),
        LogicalSliceSelector {
            scope_group: ScopeGroupId(42),
            ..whole.clone()
        },
        LogicalSliceSelector {
            tablet_id: TabletId(2),
            ..whole.clone()
        },
        LogicalSliceSelector {
            slot_range: SlotRange::new(0, 1).unwrap(),
            ..whole
        },
    ] {
        assert!(c.pool.prepare_archived_slice_export(&bad).is_err());
    }
    assert_eq!(c.receiver.gets.load(Ordering::SeqCst), 1);
}

#[test]
fn a_receipt_with_matching_metadata_but_different_values_cannot_replace_the_pinned_file() {
    let mut c = Case::new();
    let mut other = Case::new();
    c.write(A, &[(10, 1.0)], &[], true);
    other.write(A, &[(10, 2.0)], &[], true);
    assert_eq!(c.seal(), other.seal());
    let receipts = c.archive();
    let wrong = other.archive();
    let cut = selector(1, 1);
    let full = c.baseline(&cut);
    let originals = c.originals();
    let prepared = c.pool.prepare_archived_slice_export(&cut).unwrap();
    assert!(matches!(
        prepared.run(&wrong, c.receiver.clone(), 64, BYTES, BUDGET),
        Err(ContractError::CorruptFormat(_))
    ));
    assert_eq!(c.receiver.gets.load(Ordering::SeqCst), 0);

    // Replace the name after capture, keeping the pinned original intact.
    let prepared = c.pool.prepare_archived_slice_export(&cut).unwrap();
    let name = l1_part_filename(*receipts.keys().next().unwrap());
    let live = c.source.path().join(&name);
    let pinned = c.source.path().join("pinned");
    fs::rename(&live, &pinned).unwrap();
    fs::copy(other.source.path().join(name), &live).unwrap();
    let result = prepared
        .run(&receipts, c.receiver.clone(), 64, BYTES, BUDGET)
        .unwrap();
    assert_eq!(encode_logical_slice(&result.header, &result.chunks), full);
    assert!(c
        .pool
        .prepare_archived_slice_export(&cut)
        .unwrap()
        .run(&receipts, c.receiver.clone(), 64, BYTES, BUDGET)
        .is_err());
    fs::rename(pinned, live).unwrap();
    assert_eq!(c.originals(), originals);
}

#[test]
fn budgets_corruption_missing_and_offline_never_publish_a_partial_result() {
    let mut c = Case::new();
    for i in 1..=2 {
        c.write(A, &[(i, 1.0)], &[(i, "point")], true);
        assert_eq!(c.seal().len(), 1);
    }
    let receipts = c.archive();
    let cut = selector(1, 2);
    let originals = c.originals();
    let manifest = c.pool.manifest_seq();
    let fence = c.pool.tablet_fence_state(T).unwrap().clone();
    let coverage = c.pool.tablet_coverage(T).unwrap().clone();
    let full = c.baseline(&cut);
    let run = |rows, bytes, limit| {
        c.pool.prepare_archived_slice_export(&cut).unwrap().run(
            &receipts,
            c.receiver.clone(),
            rows,
            bytes,
            limit,
        )
    };
    let total = receipts.values().map(ArchivedPart::bytes).sum::<usize>();
    assert!(run(3, BYTES, BUDGET).is_err());
    // Without receipts, the ordinary export must also fit in one page.
    assert!(c
        .pool
        .prepare_archived_slice_export(&cut)
        .unwrap()
        .run(
            &Receipts::new(),
            c.receiver.clone(),
            3,
            BYTES,
            ArchiveBudget::default()
        )
        .is_err());
    assert!(run(64, 1, BUDGET).is_err());
    assert!(run(
        64,
        BYTES,
        ArchiveBudget {
            parts: 1,
            bytes: total
        }
    )
    .is_err());
    assert!(run(
        64,
        BYTES,
        ArchiveBudget {
            parts: 2,
            bytes: total - 1
        }
    )
    .is_err());
    assert_eq!(c.receiver.gets.load(Ordering::SeqCst), 0);
    let exact = ArchiveBudget {
        parts: 2,
        bytes: total,
    };
    assert_eq!(run(4, BYTES, exact).unwrap().archive_bytes, total);
    c.receiver.offline.store(true, Ordering::SeqCst);
    assert!(matches!(
        run(4, BYTES, exact),
        Err(ContractError::StorageIo(_))
    ));
    c.receiver.offline.store(false, Ordering::SeqCst);
    let object = c
        .objects
        .path()
        .join(receipts.values().next_back().unwrap().object_name());
    let mut bad = fs::read(&object).unwrap();
    bad[0] ^= 1;
    fs::write(&object, bad).unwrap();
    assert!(matches!(
        run(4, BYTES, exact),
        Err(ContractError::CorruptFormat(_))
    ));
    fs::rename(object, c.objects.path().join("unavailable")).unwrap();
    assert!(matches!(
        run(4, BYTES, exact),
        Err(ContractError::StorageIo(_))
    ));
    let attempts = c.receiver.gets.load(Ordering::SeqCst);
    let fallback = c
        .pool
        .prepare_archived_slice_export(&cut)
        .unwrap()
        .run(
            &Receipts::new(),
            c.receiver.clone(),
            4,
            BYTES,
            ArchiveBudget::default(),
        )
        .unwrap();
    assert_eq!(fallback.hot_bytes, full.len());
    assert_eq!(c.receiver.gets.load(Ordering::SeqCst), attempts);
    assert_eq!(fallback.saved_bytes, 0);
    assert_eq!(fallback.unconfirmed_l1, exact);
    assert_eq!(
        encode_logical_slice(&fallback.header, &fallback.chunks),
        full
    );
    assert_eq!(c.pool.tablet_fence_state(T).unwrap(), &fence);
    assert_eq!(c.pool.tablet_coverage(T).unwrap(), &coverage);
    assert_eq!(c.originals(), originals);
    assert_eq!(c.baseline(&cut), full);
    assert_eq!(c.pool.manifest_seq(), manifest);
}

#[test]
fn an_enrolled_secondary_cannot_export_pending_history_at_its_committed_cut() {
    let mut c = Case::new();
    let mut cut = selector(1, 2);
    cut.tablet_id = TabletId(2);
    cut.slot_range = SlotRange::new(128, 255).unwrap();
    let coverage = CoverageManifest::new_enrolling_with_backfill(
        G,
        cut.tablet_id,
        cut.slot_range,
        Epoch(2),
        TabletSeq(2),
        Some(cut.time_range),
        NodeId(1),
    )
    .unwrap();
    c.pool
        .register_tablet(TabletRegistration::backfilling_secondary(
            G,
            cut.tablet_id,
            cut.slot_range,
            Epoch(2),
            TabletSeq(2),
            BTreeMap::new(),
            coverage.clone(),
        ))
        .unwrap();
    assert!(matches!(
        c.pool.prepare_archived_slice_export(&cut),
        Err(ContractError::CoverageGap(_))
    ));
    assert_eq!(c.pool.tablet_coverage(cut.tablet_id).unwrap(), &coverage);
}
