// SPDX-License-Identifier: Apache-2.0
//! Install a quiescent donor's native and archive-reconstructed slices in separate RealFs pools.

use hourwing_faultfs::RealFs;
use hourwing_tablet_contract::{
    protocol_digest, CanonicalLabel, CommittedReadView, ContractError, CoverageManifest, Epoch,
    LogicalSliceChunk, LogicalSliceHeader, LogicalSliceSelector, NodeId, NodeWriteBatch, OriginSeq,
    ReadWatermark, Result, SampleValue, ScopeGroupId, ScopeId, SeqRange, SeriesDef, SimClock,
    SimStepEngine, SlotId, SlotRange, SubBatchId, SubBatchReceipt, TabletFenceState, TabletId,
    TabletRegistration, TabletRole, TabletSeq, TabletStorageEngine, TabletWriteSubBatch, TimeRange,
    TimedExemplar, TimedSample, WriteExemplar,
};
use hourwing_tablet_store::{
    l1_part::cold::{ArchiveBudget, ArchivedPart, ColdTier, DirectoryObjects},
    Enrollment, PersistentTabletPool, TabletPoolConfig,
};
use std::collections::BTreeMap;
use std::fs;
use std::sync::Arc;
use std::time::Duration;
use tempfile::{tempdir, TempDir};

#[path = "archived_slice_install/redelivery.rs"]
mod redelivery;

type Pool = PersistentTabletPool<RealFs, SimClock>;
const G: ScopeGroupId = ScopeGroupId::SHARED;
const T: TabletId = TabletId(1);
const E: Epoch = Epoch(1);
const A: ScopeId = ScopeId(2);
const B: ScopeId = ScopeId(3);
const ALL: TimeRange = CoverageManifest::ALL_TIME;
const BYTES: usize = 1 << 20;
const AGE_MS: u64 = 37;

fn slots() -> SlotRange {
    SlotRange::new(0, 127).unwrap()
}

fn open(root: &TempDir, clock: Arc<SimClock>) -> Pool {
    Pool::open(
        RealFs::default(),
        root.path(),
        clock,
        TabletPoolConfig::default(),
    )
    .unwrap()
}

#[derive(Clone)]
struct Write {
    request: TabletWriteSubBatch,
    receipt: SubBatchReceipt,
}

fn write(
    pool: &mut Pool,
    scope: ScopeId,
    id: u8,
    points: &[(i64, f64)],
    traces: &[(i64, &str)],
) -> Write {
    let (def, fresh) = pool
        .allocate_series(
            T,
            scope,
            SlotId(if scope == A { 1 } else { 2 }),
            vec![CanonicalLabel::new("__name__", "repair").unwrap()],
            OriginSeq::ZERO,
        )
        .unwrap();
    let series_id = def.series_id;
    let payload = format!("{scope:?}{points:?}{traces:?}");
    let request = TabletWriteSubBatch {
        tablet_id: T,
        epoch: E,
        scope_id: scope,
        sub_batch_id: SubBatchId(id.into()),
        payload_sha256: protocol_digest(b"test-write", payload.as_bytes()),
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
                value: f64::from(id),
                labels: vec![CanonicalLabel::new("trace_id", trace).unwrap()],
            })
            .collect(),
    };
    let out = pool.submit_node_write_batch(NodeWriteBatch {
        sub_batches: vec![request.clone()],
    });
    let ack = out.results[0].as_ref().unwrap();
    assert!(!ack.deduplicated_from_ledger);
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
    committed: [Write; 3],
}

impl Donor {
    fn new() -> Self {
        let root = tempdir().unwrap();
        let objects = tempdir().unwrap();
        let clock = Arc::new(SimClock::new(1_000_000_000));
        let mut pool = open(&root, clock.clone());
        pool.register_tablet(TabletRegistration::standard(
            G,
            T,
            slots(),
            E,
            TabletRole::Primary,
            CoverageManifest::new_full(G, T, slots(), E),
        ))
        .unwrap();

        // Identical metric labels and retry IDs in two scopes with different payloads.
        let a = write(
            &mut pool,
            A,
            1,
            &[(100, 1.0), (102, 2.0)],
            &[(100, "cold"), (100, "cold"), (102, "only-cold")],
        );
        let b = write(&mut pool, B, 1, &[(100, 8.0)], &[(100, "other")]);
        pool.advance_committed_seq(T, E, b.receipt.tablet_seq)
            .unwrap();
        let l0 = pool.sim_step_checkpoint_l0().unwrap();
        assert_eq!(l0.len(), 1);
        let parts = pool.sim_step_compact_l0_to_l1(l0[0].part_id).unwrap();
        assert_eq!(parts.len(), 2);
        let publisher =
            ColdTier::start(DirectoryObjects::open(objects.path()).unwrap(), BYTES, 0).unwrap();
        let mut receipts = BTreeMap::new();
        for meta in parts {
            let id = meta.part_id;
            let receipt = publisher
                .try_archive(root.path(), meta)
                .unwrap()
                .recv_timeout(Duration::from_secs(10))
                .unwrap()
                .unwrap();
            assert!(receipts.insert(id, receipt).is_none());
        }

        // The last ordinal wins at 99, the hot row supersedes 100, and 102 stays cold.
        let late = write(
            &mut pool,
            A,
            2,
            &[(99, 3.0), (100, 4.0), (99, 5.0)],
            &[(99, "late"), (100, "hot")],
        );
        pool.advance_committed_seq(T, E, late.receipt.tablet_seq)
            .unwrap();
        let tail = write(&mut pool, A, 3, &[(102, 9.0)], &[(102, "pending")]);
        clock.advance_ms(AGE_MS);
        let enrollment = pool.export_enrollment(T, E).unwrap();
        assert_eq!(enrollment.cut, late.receipt.tablet_seq);
        assert!(tail.receipt.tablet_seq > enrollment.cut);
        assert_eq!(enrollment.retry_ledger.len(), 3);
        assert!(enrollment.retry_ledger.iter().all(|e| e.age_ms == AGE_MS));
        Self {
            pool,
            _root: root,
            objects,
            receipts,
            enrollment,
            committed: [a, b, late],
        }
    }

    fn selector(&self) -> LogicalSliceSelector {
        LogicalSliceSelector {
            scope_group: G,
            tablet_id: T,
            slot_range: slots(),
            scope_filter: None,
            seq_range: SeqRange::new(TabletSeq::FIRST, self.enrollment.cut).unwrap(),
            time_range: ALL,
        }
    }

    fn rebuild(
        &self,
        selector: &LogicalSliceSelector,
        objects: &TempDir,
    ) -> Result<(LogicalSliceHeader, Vec<LogicalSliceChunk>)> {
        let repair = self.pool.prepare_archived_slice_export(selector)?.run(
            &self.receipts,
            DirectoryObjects::open(objects.path()).unwrap(),
            64,
            BYTES,
            ArchiveBudget {
                parts: 2,
                bytes: BYTES,
            },
        )?;
        assert!(repair.saved_bytes > 0);
        assert_eq!(repair.header.selector, *selector);
        if selector == &self.selector() {
            assert_eq!(
                repair.reused_part_ids,
                self.receipts.keys().copied().collect::<Vec<_>>()
            );
        }
        Ok((repair.header, repair.chunks))
    }

    fn enroll(&self, root: &TempDir) -> Pool {
        let mut target = open(root, Arc::new(SimClock::new(5_000_000_000)));
        let coverage = CoverageManifest::new_enrolling_with_backfill(
            G,
            T,
            slots(),
            E,
            self.enrollment.cut,
            Some(ALL),
            NodeId(1),
        )
        .unwrap();
        // Deliberately leave the optional ledger empty to exercise import from the slice.
        target
            .register_tablet(TabletRegistration::backfilling_secondary(
                G,
                T,
                slots(),
                E,
                self.enrollment.cut,
                self.enrollment.max_local_by_slot.clone(),
                coverage.clone(),
            ))
            .unwrap();
        let (_, fence, actual) = empty_replica(&target);
        assert_eq!(fence.role, TabletRole::Secondary);
        assert_eq!(fence.installed_epoch, E);
        assert_eq!(fence.fenced_epoch, E);
        assert_eq!(fence.slot_range, slots());
        assert_eq!(fence.durable_seq, self.enrollment.cut);
        assert_eq!(fence.committed_seq, self.enrollment.cut);
        assert_eq!(fence.max_local_by_slot, self.enrollment.max_local_by_slot);
        assert_eq!(actual, coverage);
        assert_eq!(actual.pending_seq_ranges(), &[self.selector().seq_range]);
        assert_eq!(actual.pending_time_ranges(), &[ALL]);
        assert!(matches!(
            target.prepare_slice_export(&self.selector()),
            Err(ContractError::CoverageGap(_))
        ));
        target
    }
}

fn empty_replica(pool: &Pool) -> (u64, TabletFenceState, CoverageManifest) {
    let fence = pool.tablet_fence_state(T).unwrap();
    assert!(pool.l0_parts(T).unwrap().is_empty());
    assert!(pool.l1_parts(T).unwrap().is_empty());
    assert!(pool.export_portable_retry_ledger(T).unwrap().is_empty());
    for scope in [A, B] {
        let wm = ReadWatermark::new(fence.installed_epoch, fence.committed_seq);
        assert!(pool
            .open_read_view(T, scope, wm)
            .unwrap()
            .visible_series()
            .is_empty());
    }
    (
        pool.manifest_seq(),
        fence.clone(),
        pool.tablet_coverage(T).unwrap().clone(),
    )
}

#[derive(Debug, PartialEq)]
struct Rows {
    def: SeriesDef,
    samples: Vec<TimedSample>,
    exemplars: Vec<TimedExemplar>,
}

fn read(pool: &Pool, wm: ReadWatermark) -> [Rows; 2] {
    [A, B].map(|scope| {
        let view = pool.open_read_view(T, scope, wm).unwrap();
        assert_eq!(view.watermark(), wm);
        let [def]: [SeriesDef; 1] = view.visible_series().try_into().unwrap();
        assert_eq!(def.scope_id, scope);
        let id = def.series_id;
        let other = pool
            .open_read_view(T, if scope == A { B } else { A }, wm)
            .unwrap();
        assert!(other.query_series_samples(id, ALL).unwrap().is_empty());
        assert!(other.query_series_exemplars(id, ALL).unwrap().is_empty());
        Rows {
            def,
            samples: view.query_series_samples(id, ALL).unwrap(),
            exemplars: view.query_series_exemplars(id, ALL).unwrap(),
        }
    })
}

fn check_retries(pool: &mut Pool, clock: &SimClock, writes: &[Write; 3]) {
    let epoch = Epoch(2);
    let [cold, _, late] = writes;
    assert_eq!(
        pool.promote_to_primary(T, epoch).unwrap(),
        late.receipt.tablet_seq
    );
    let before = pool.tablet_fence_state(T).unwrap().clone();
    for Write { request, receipt } in writes {
        let mut retry = request.clone();
        retry.epoch = epoch;
        let out = pool.submit_node_write_batch(NodeWriteBatch {
            sub_batches: vec![retry],
        });
        let ack = out.results[0].as_ref().unwrap();
        assert!(ack.deduplicated_from_ledger);
        assert_eq!(ack.receipt, *receipt);
        assert_eq!(out.wal_sync_ops, 0);
    }

    // Reuse the late write's ID with the original cold payload in the same scope.
    let mut conflict = cold.request.clone();
    conflict.epoch = epoch;
    conflict.sub_batch_id = late.request.sub_batch_id;
    let out = pool.submit_node_write_batch(NodeWriteBatch {
        sub_batches: vec![conflict],
    });
    assert!(matches!(
        out.results.as_slice(),
        [Err(ContractError::PayloadDigestMismatch(_))]
    ));
    assert_eq!(out.wal_sync_ops, 0);
    assert_eq!(pool.tablet_fence_state(T).unwrap(), &before);

    let ttl = TabletPoolConfig::default().ledger_config.ttl_ms;
    for (elapsed, active) in [(ttl - AGE_MS - 1, true), (1, false)] {
        clock.advance_ms(elapsed);
        for write in writes {
            let req = &write.request;
            assert_eq!(
                pool.is_durable_retry(
                    T,
                    req.scope_id,
                    req.sub_batch_id,
                    &req.payload_sha256,
                    epoch
                ),
                active
            );
        }
    }
    assert!(pool.export_portable_retry_ledger(T).unwrap().is_empty());
}

#[test]
fn native_and_rebuilt_slices_survive_reopen_and_retry_at_the_same_cut() {
    let donor = Donor::new();
    let selector = donor.selector();
    let (header, chunks) = donor.pool.export_logical_slice(&selector).unwrap();
    let (rebuilt, rows) = donor.rebuild(&selector, &donor.objects).unwrap();
    assert_eq!(rebuilt, header);
    assert_eq!(header.source_epoch, E);
    let enrollment = donor.enrollment.clone();
    assert_eq!(header.retry_ledger_entries, enrollment.retry_ledger);
    assert_eq!(header.max_local_by_slot, enrollment.max_local_by_slot);
    let cold_wm = ReadWatermark::new(E, donor.committed[1].receipt.tablet_seq);
    let cold = read(&donor.pool, cold_wm);
    assert_eq!(cold[0].samples[0].timestamp_ms, 100);
    assert_eq!(cold[0].samples[0].value, SampleValue::Float(1.0));
    let wm = ReadWatermark::new(E, enrollment.cut);
    let expected = read(&donor.pool, wm);
    let [a, b] = &expected;
    assert_eq!(
        a.samples
            .iter()
            .map(|s| (s.timestamp_ms, s.value.clone()))
            .collect::<Vec<_>>(),
        [
            (99, SampleValue::Float(5.0)),
            (100, SampleValue::Float(4.0)),
            (102, SampleValue::Float(2.0))
        ]
    );
    assert_eq!(a.samples[0].origin, OriginSeq::new(E, enrollment.cut, 1));
    assert_eq!(
        a.exemplars
            .iter()
            .map(|ex| (ex.timestamp_ms, ex.labels[0].value.as_str()))
            .collect::<Vec<_>>(),
        [
            (99, "late"),
            (100, "cold"),
            (100, "hot"),
            (102, "only-cold")
        ]
    );
    assert_eq!(b.samples.len(), 1);
    assert_eq!(b.samples[0].value, SampleValue::Float(8.0));
    assert_eq!(b.exemplars.len(), 1);
    assert_eq!(b.exemplars[0].labels[0].value, "other");

    let native_root = tempdir().unwrap();
    let repair_root = tempdir().unwrap();
    let mut native = donor.enroll(&native_root);
    let mut repaired = donor.enroll(&repair_root);
    let milestone = native.install_logical_slice(&header, &chunks).unwrap();
    assert!(milestone.fully_caught_up);
    assert_eq!(milestone.committed_seq, enrollment.cut);
    assert_eq!(
        repaired.install_logical_slice(&rebuilt, &rows).unwrap(),
        milestone
    );
    let coverage = native.tablet_coverage(T).unwrap().clone();
    assert!(coverage.is_fully_caught_up());
    assert_eq!(coverage.committed_seq, enrollment.cut);
    assert_eq!(coverage.epoch, E);
    assert_eq!(coverage.covered_seqs(), &[selector.seq_range]);
    assert!(coverage.pending_seq_ranges().is_empty());
    assert!(coverage.pending_time_ranges().is_empty());
    let check = |pool: &Pool| {
        let fence = pool.tablet_fence_state(T).unwrap();
        assert_eq!(fence.role, TabletRole::Secondary);
        assert_eq!(fence.installed_epoch, E);
        assert_eq!(fence.fenced_epoch, E);
        assert_eq!(fence.durable_seq, enrollment.cut);
        assert_eq!(fence.committed_seq, enrollment.cut);
        assert_eq!(fence.max_local_by_slot, enrollment.max_local_by_slot);
        assert_eq!(pool.tablet_coverage(T).unwrap(), &coverage);
        assert_eq!(
            pool.export_portable_retry_ledger(T).unwrap(),
            enrollment.retry_ledger
        );
        assert_eq!(read(pool, cold_wm), cold);
        assert_eq!(read(pool, wm), expected);
        assert_eq!(pool.export_logical_slice(&selector).unwrap().0, header);
    };
    check(&native);
    check(&repaired);
    let writes = donor.committed.clone();
    drop((native, repaired, donor));

    // New filesystem handles, no donor or object directory, and a reset monotonic clock.
    for root in [&native_root, &repair_root] {
        let clock = Arc::new(SimClock::new(0));
        let mut reopened = open(root, clock.clone());
        check(&reopened);
        check_retries(&mut reopened, &clock, &writes);
        assert_eq!(
            read(&reopened, ReadWatermark::new(Epoch(2), enrollment.cut)),
            expected
        );
    }
}

#[test]
fn missing_or_misplaced_second_object_cannot_publish_the_first_scope() {
    let donor = Donor::new();
    let root = tempdir().unwrap();
    let mut target = donor.enroll(&root);
    let before = empty_replica(&target);
    let partial = tempdir().unwrap();
    let mut names = donor.receipts.values().map(ArchivedPart::object_name);
    let first = names.next().unwrap();
    let second = names.next().unwrap();
    let original = donor.objects.path().join(&first);
    fs::copy(&original, partial.path().join(first)).unwrap();
    let receive = |pool: &mut Pool| {
        donor
            .rebuild(&donor.selector(), &partial)
            .and_then(|(header, chunks)| pool.install_logical_slice(&header, &chunks))
    };
    assert!(matches!(
        receive(&mut target),
        Err(ContractError::StorageIo(_))
    ));
    assert_eq!(empty_replica(&target), before);
    fs::copy(original, partial.path().join(second)).unwrap();
    assert!(matches!(
        receive(&mut target),
        Err(ContractError::CorruptFormat(_))
    ));
    assert_eq!(empty_replica(&target), before);
    drop(target);
    let mut reopened = open(&root, Arc::new(SimClock::new(0)));
    assert_eq!(empty_replica(&reopened), before);
    let (header, chunks) = donor.rebuild(&donor.selector(), &donor.objects).unwrap();
    assert!(
        reopened
            .install_logical_slice(&header, &chunks)
            .unwrap()
            .fully_caught_up
    );
    let wm = ReadWatermark::new(E, donor.enrollment.cut);
    assert_eq!(read(&reopened, wm), read(&donor.pool, wm));
}

#[test]
fn installation_requires_the_right_cut_scope_and_generation() {
    let donor = Donor::new();
    let full = donor.selector();
    let (header, chunks) = donor.rebuild(&full, &donor.objects).unwrap();
    let prefix = LogicalSliceSelector {
        seq_range: SeqRange::new(TabletSeq::FIRST, donor.committed[1].receipt.tablet_seq).unwrap(),
        time_range: TimeRange::inclusive(100, 102).unwrap(),
        ..full.clone()
    };
    let (bounded, older) = donor.rebuild(&prefix, &donor.objects).unwrap();
    assert_eq!(older.len(), chunks.len());

    // A finite window cannot establish an initial watermark without enrollment.
    let fresh = tempdir().unwrap();
    let mut learner = open(&fresh, Arc::new(SimClock::new(0)));
    learner
        .register_tablet(TabletRegistration::standard(
            G,
            T,
            slots(),
            E,
            TabletRole::Learner,
            CoverageManifest::new_full(G, T, slots(), E),
        ))
        .unwrap();
    let zero = empty_replica(&learner);
    assert_eq!(zero.1.committed_seq, TabletSeq::ZERO);
    assert!(matches!(
        learner.install_logical_slice(&bounded, &older),
        Err(ContractError::InvalidArgument(_))
    ));
    assert_eq!(empty_replica(&learner), zero);
    drop(learner);
    assert_eq!(
        empty_replica(&open(&fresh, Arc::new(SimClock::new(0)))),
        zero
    );

    let root = tempdir().unwrap();
    let mut target = donor.enroll(&root);
    let before = empty_replica(&target);
    assert!(matches!(
        target.install_logical_slice(&header, &older),
        Err(ContractError::SliceIntegrityMismatch(_))
    ));
    assert_eq!(empty_replica(&target), before);
    // Valid bounded slice, but it omits a pending sequence of the enrolled cut.
    assert!(matches!(
        target.install_logical_slice(&bounded, &older),
        Err(ContractError::InvalidArgument(_))
    ));
    assert_eq!(empty_replica(&target), before);
    let filtered = LogicalSliceSelector {
        scope_filter: Some(A),
        ..full
    };
    let (one, only_a) = donor.rebuild(&filtered, &donor.objects).unwrap();
    assert!(matches!(
        target.install_logical_slice(&one, &only_a),
        Err(ContractError::InvalidArgument(_))
    ));
    assert_eq!(empty_replica(&target), before);

    let staged = target
        .slice_part_writer(T, E, &chunks)
        .unwrap()
        .write(&header, &chunks)
        .unwrap();
    target.advance_incumbent_epoch(T, Epoch(2)).unwrap();
    let advanced = empty_replica(&target);
    assert_eq!(advanced.1.installed_epoch, Epoch(2));
    assert!(matches!(
        target.install_staged_slice(&header, &chunks, staged),
        Err(ContractError::StaleEpoch { .. })
    ));
    assert_eq!(empty_replica(&target), advanced);
    drop(target);
    let mut target = open(&root, Arc::new(SimClock::new(0)));
    assert_eq!(empty_replica(&target), advanced);
    let restaged = target
        .slice_part_writer(T, Epoch(2), &chunks)
        .unwrap()
        .write(&header, &chunks)
        .unwrap();
    assert!(
        target
            .install_staged_slice(&header, &chunks, restaged)
            .unwrap()
            .fully_caught_up
    );
    drop(target);
    let target = open(&root, Arc::new(SimClock::new(0)));
    assert!(target.tablet_coverage(T).unwrap().is_fully_caught_up());
    assert_eq!(
        read(&target, ReadWatermark::new(Epoch(2), donor.enrollment.cut)),
        read(&donor.pool, ReadWatermark::new(E, donor.enrollment.cut))
    );
}
