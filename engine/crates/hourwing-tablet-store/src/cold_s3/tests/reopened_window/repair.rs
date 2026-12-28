// SPDX-License-Identifier: Apache-2.0
//! End-to-end M2 product regression wiring [`S3Objects`] into native archived
//! paged repair (`ArchivedSliceExport::paged`, `next_page`, and
//! `prepare_archived_page_resume`), receiver page installation, and persistent
//! backfill cursor checks.
//!
//! Loopback HTTP verifies [`S3Objects`] wire requests and local product
//! behavior only; it does NOT verify cloud-side IAM policy, SigV4 signature
//! authentication, signing-time enforcement, or TLS.

use super::super::super::S3Method::{Get, PutIfAbsent};
use super::super::{MARKER, PREFIX, WAIT};
use super::{
    object_key, open_pool, seal, GetReply, LoopbackS3, Pool, SetDone, WireExchange, EPOCH,
    SERIES_A, TABLET, TENANT,
};
use crate::l1_part::cold::{ArchiveBudget, ArchivedPart, ColdTier};
use crate::{decode_logical_slice, encode_logical_slice, l1_part_filename, Enrollment};
use hourwing_tablet_contract::coverage::BackfillCursor;
use hourwing_tablet_contract::{
    CommittedReadView, ContractError, CoverageManifest, CoverageMilestone, Epoch,
    LogicalSliceChunk, LogicalSliceHeader, LogicalSliceSelector, NodeId, ReadWatermark,
    SampleValue, ScopeGroupId, SeqRange, SeriesDef, SlotRange, TabletRegistration, TabletRole,
    TabletSeq, TabletStorageEngine, TimeRange, TimedExemplar, TimedSample,
};
use std::collections::BTreeMap;
use std::fs;
use std::path::Path;
use std::sync::atomic::AtomicBool;
use std::thread;
use tempfile::{tempdir, TempDir};

const REPAIR_EPOCH: Epoch = Epoch(2);
const CUT: TabletSeq = TabletSeq(3);
const SOURCE_NODE: NodeId = NodeId(1);
const ALL_TIME: TimeRange = CoverageManifest::ALL_TIME;
const REPAIR_BYTES: usize = 1 << 20;
const PAGE_ARCHIVE_BUDGET: ArchiveBudget = ArchiveBudget {
    parts: 1,
    bytes: REPAIR_BYTES,
};
const RESUME_ARCHIVE_BUDGET: ArchiveBudget = ArchiveBudget {
    parts: 2,
    bytes: REPAIR_BYTES,
};

fn slots() -> SlotRange {
    SlotRange::new(0, 127).unwrap()
}

fn full_selector() -> LogicalSliceSelector {
    LogicalSliceSelector {
        scope_group: ScopeGroupId::SHARED,
        tablet_id: TABLET,
        slot_range: slots(),
        scope_filter: None,
        seq_range: SeqRange::new(TabletSeq::FIRST, CUT).unwrap(),
        time_range: ALL_TIME,
    }
}

fn run_with_gets<T>(
    peer: &mut LoopbackS3,
    script: &[(&str, GetReply<'_>)],
    f: impl FnOnce() -> T,
) -> T {
    let done = AtomicBool::new(false);
    thread::scope(|scope| {
        let server = scope.spawn(|| {
            for &(key, reply) in script {
                peer.handle_get(key, reply, Some(&done));
            }
        });
        let result = {
            let _guard = SetDone(&done);
            f()
        };
        server.join().unwrap();
        result
    })
}

fn pool_state(pool: &Pool) -> impl std::fmt::Debug + PartialEq {
    (
        pool.manifest_seq(),
        pool.tablet_fence_state(TABLET).unwrap().clone(),
        pool.tablet_coverage(TABLET).unwrap().clone(),
        pool.l1_parts(TABLET).unwrap(),
        pool.export_portable_retry_ledger(TABLET).unwrap(),
    )
}

fn reopen_checked(pool: Pool, root: &Path) -> Pool {
    let before = pool_state(&pool);
    drop(pool);
    let reopened = open_pool(root);
    assert_eq!(pool_state(&reopened), before);
    reopened
}

fn cursor(pool: &Pool) -> Option<BackfillCursor> {
    pool.tablet_coverage(TABLET).unwrap().backfill_cursor()
}

fn publish(
    pool: &mut Pool,
    header: &LogicalSliceHeader,
    chunks: &[LogicalSliceChunk],
    previous: Option<BackfillCursor>,
    more: bool,
) -> Result<CoverageMilestone, ContractError> {
    let epoch = pool.tablet_fence_state(TABLET).unwrap().installed_epoch;
    let staged = pool
        .slice_part_writer(TABLET, epoch, chunks)
        .unwrap()
        .write_backfill_page(header, chunks, previous, more)
        .unwrap();
    pool.install_backfill_page(header, chunks, staged, previous, more)
}

fn enroll_receiver(root: &Path, enrollment: &Enrollment) -> Pool {
    let mut pool = open_pool(root);
    let group = ScopeGroupId::SHARED;
    let slot_range = slots();
    let coverage = CoverageManifest::new_enrolling_with_backfill(
        group,
        TABLET,
        slot_range,
        REPAIR_EPOCH,
        enrollment.cut,
        Some(ALL_TIME),
        SOURCE_NODE,
    )
    .unwrap();
    pool.register_tablet(
        TabletRegistration::backfilling_secondary(
            group,
            TABLET,
            slot_range,
            REPAIR_EPOCH,
            enrollment.cut,
            enrollment.max_local_by_slot.clone(),
            coverage.clone(),
        )
        .with_retry_ledger(enrollment.retry_ledger.clone()),
    )
    .unwrap();
    assert_eq!(pool.tablet_coverage(TABLET).unwrap(), &coverage);
    pool
}

fn assert_progress(pool: &Pool, enrollment: &Enrollment, installed: usize) {
    let full = full_selector();
    let fence = pool.tablet_fence_state(TABLET).unwrap();
    assert_eq!(fence.role, TabletRole::Secondary);
    assert_eq!(fence.installed_epoch, REPAIR_EPOCH);
    assert_eq!(fence.fenced_epoch, REPAIR_EPOCH);
    assert_eq!(fence.durable_seq, CUT);
    assert_eq!(fence.committed_seq, CUT);
    assert_eq!(fence.checkpoint_cut_seq, CUT);
    assert_eq!(fence.max_local_by_slot, enrollment.max_local_by_slot);
    assert_eq!(
        pool.export_portable_retry_ledger(TABLET).unwrap(),
        enrollment.retry_ledger
    );
    assert_eq!(pool.l1_parts(TABLET).unwrap().len(), installed);

    let coverage = pool.tablet_coverage(TABLET).unwrap();
    assert_eq!(coverage.epoch, REPAIR_EPOCH);
    assert_eq!(coverage.committed_seq, CUT);
    assert_eq!(coverage.is_fully_caught_up(), installed == 3);
    if installed == 3 {
        assert_eq!(cursor(pool), None);
        assert!(coverage.pending_seq_ranges().is_empty());
        assert!(coverage.pending_time_ranges().is_empty());
        assert_eq!(coverage.covered_seqs(), &[full.seq_range]);
        assert_eq!(coverage.covered_time_ranges(), &[ALL_TIME]);
        pool.prepare_slice_export(&full).unwrap();
    } else {
        let (ts, seq) = match installed {
            1 => (99, 2),
            2 => (100, 1),
            _ => unreachable!(),
        };
        assert_eq!(
            cursor(pool),
            Some(BackfillCursor {
                window: ALL_TIME,
                after: (TENANT, SERIES_A, ts, EPOCH.0, seq),
            })
        );
        assert_eq!(coverage.pending_seq_ranges(), &[full.seq_range]);
        assert_eq!(coverage.pending_time_ranges(), &[ALL_TIME]);
        assert!(coverage.covered_seqs().is_empty());
        assert!(coverage.covered_time_ranges().is_empty());
        assert!(matches!(
            pool.prepare_slice_export(&full),
            Err(ContractError::CoverageGap(_))
        ));
    }
}

#[derive(Debug, PartialEq)]
struct VisibleRows {
    def: SeriesDef,
    samples: Vec<TimedSample>,
    exemplars: Vec<TimedExemplar>,
}

fn read_rows(pool: &Pool, watermark: ReadWatermark) -> VisibleRows {
    let view = pool.open_read_view(TABLET, TENANT, watermark).unwrap();
    assert_eq!(view.watermark(), watermark);
    let [def]: [SeriesDef; 1] = view.visible_series().try_into().unwrap();
    let id = def.series_id;
    VisibleRows {
        def,
        samples: view.query_series_samples(id, ALL_TIME).unwrap(),
        exemplars: view.query_series_exemplars(id, ALL_TIME).unwrap(),
    }
}

fn assert_watermarks_match(source: &Pool, target: &Pool) {
    let history_wm = ReadWatermark::new(REPAIR_EPOCH, TabletSeq(2));
    let final_wm = ReadWatermark::new(REPAIR_EPOCH, CUT);
    let history = read_rows(source, history_wm);
    let expected = read_rows(source, final_wm);
    assert_eq!(
        history
            .samples
            .iter()
            .map(|s| (s.timestamp_ms, s.value.clone()))
            .collect::<Vec<_>>(),
        [
            (99, SampleValue::Float(2.0)),
            (100, SampleValue::Float(1.0))
        ]
    );
    assert_eq!(
        history
            .exemplars
            .iter()
            .map(|ex| (ex.timestamp_ms, ex.labels[0].value.as_str()))
            .collect::<Vec<_>>(),
        [(99, "early"), (100, "cold")]
    );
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
    assert_eq!(read_rows(target, history_wm), history);
    assert_eq!(read_rows(target, final_wm), expected);
}

struct RepairFixture {
    source_root: TempDir,
    source: Pool,
    peer: LoopbackS3,
    cold_part_id: u64,
    cold_bytes: Vec<u8>,
    cold_key: String,
    receipts: BTreeMap<u64, ArchivedPart>,
    enrollment: Enrollment,
    archive_exchanges: Vec<WireExchange>,
}

impl RepairFixture {
    /// Seal three minimal adjacent L1 parts in a real `RealFs` pool:
    /// - seq 1 (`ts=100`, archived over `S3Objects` conditional PUT + verify GET),
    /// - seq 2 (`ts=99`, unarchived hot page preceding the cold page),
    /// - seq 3 (`ts=100`, unarchived hot page overwriting the cold sample at `CUT`).
    fn setup() -> Self {
        let source_root = tempdir().unwrap();
        let mut peer = LoopbackS3::bind();
        let mut source = open_pool(source_root.path());
        let group = ScopeGroupId::SHARED;
        let slot_range = slots();
        source
            .register_tablet(TabletRegistration::standard(
                group,
                TABLET,
                slot_range,
                EPOCH,
                TabletRole::Secondary,
                CoverageManifest::new_full(group, TABLET, slot_range, EPOCH),
            ))
            .unwrap();

        seal(
            &mut source,
            TENANT,
            &[SERIES_A],
            &[(SERIES_A, 100, 1.0)],
            &[(SERIES_A, 100, "cold")],
        );
        seal(
            &mut source,
            TENANT,
            &[],
            &[(SERIES_A, 99, 2.0)],
            &[(SERIES_A, 99, "early")],
        );
        seal(
            &mut source,
            TENANT,
            &[],
            &[(SERIES_A, 100, 3.0)],
            &[(SERIES_A, 100, "late")],
        );
        assert_eq!(
            source.promote_to_primary(TABLET, REPAIR_EPOCH).unwrap(),
            CUT
        );

        let enrollment = source.export_enrollment(TABLET, REPAIR_EPOCH).unwrap();
        assert_eq!(enrollment.cut, CUT);
        assert_eq!(enrollment.retry_ledger.len(), 3);

        let catalog = source.l1_parts(TABLET).unwrap();
        assert_eq!(catalog.len(), 3);
        assert!(catalog.windows(2).all(|w| w[0].part_id < w[1].part_id));
        for (i, meta) in catalog.iter().enumerate() {
            assert_eq!(meta.min_origin.tablet_seq, i as u64 + 1);
        }
        let cold_meta = catalog[0].clone();
        let cold_part_id = cold_meta.part_id;
        let cold_bytes = fs::read(source_root.path().join(l1_part_filename(cold_part_id))).unwrap();
        let cold_key = object_key(&cold_meta, &cold_bytes);

        let receipt = {
            let archive_tier = ColdTier::start(peer.client(WAIT), REPAIR_BYTES, 0).unwrap();
            let rx = archive_tier
                .try_archive(source_root.path(), cold_meta)
                .unwrap();
            peer.handle_put(&cold_key, &cold_bytes);
            peer.handle_get(&cold_key, GetReply::Stored, None);
            let receipt = rx.recv_timeout(WAIT).unwrap().unwrap();
            assert_eq!(format!("{PREFIX}/{}", receipt.object_name()), cold_key);
            assert_eq!(receipt.bytes(), cold_bytes.len());
            peer.idle();
            assert_eq!(archive_tier.cached_bytes(), 0);
            receipt
        };
        let archive_exchanges = peer.exchanges().to_vec();
        peer.clear_exchanges();

        Self {
            source_root,
            source,
            peer,
            cold_part_id,
            cold_bytes,
            cold_key,
            receipts: BTreeMap::from([(cold_part_id, receipt)]),
            enrollment,
            archive_exchanges,
        }
    }
}

fn assert_archive_phase(exchanges: &[WireExchange], key: &str, len: usize) {
    assert_eq!(
        exchanges,
        &[
            WireExchange {
                method: PutIfAbsent,
                key: key.to_owned(),
                status: 200,
                body_bytes: len,
            },
            WireExchange {
                method: Get,
                key: key.to_owned(),
                status: 200,
                body_bytes: len,
            },
        ]
    );
}

fn assert_source_cold_intact(root: &Path, part_id: u64, expected: &[u8]) {
    assert_eq!(
        fs::read(root.join(l1_part_filename(part_id))).unwrap(),
        expected
    );
}

#[test]
fn s3_paged_repair_installs_and_reopens_across_adjacent_hot_and_cold_pages() {
    let mut f = RepairFixture::setup();
    let cold_len = f.cold_bytes.len();
    assert_archive_phase(&f.archive_exchanges, &f.cold_key, cold_len);

    let full = full_selector();
    let native_root = tempdir().unwrap();
    let repaired_root = tempdir().unwrap();
    let mut native = enroll_receiver(native_root.path(), &f.enrollment);
    let mut repaired = enroll_receiver(repaired_root.path(), &f.enrollment);

    let mut pages = f
        .source
        .prepare_archived_slice_export(&full)
        .unwrap()
        .paged(3, 2, REPAIR_BYTES, PAGE_ARCHIVE_BUDGET, REPAIR_BYTES)
        .start(
            &f.receipts,
            f.peer.client(WAIT),
            6,
            REPAIR_BYTES,
            PAGE_ARCHIVE_BUDGET,
            REPAIR_BYTES,
        );

    for number in 1..=3 {
        let after = cursor(&native);
        let previous = cursor(&repaired);
        assert_eq!(after, previous);

        let (native_header, native_chunks, native_more) = f
            .source
            .prepare_slice_export(&full)
            .unwrap()
            .run_page(2, REPAIR_BYTES, after.map(|c| c.after))
            .unwrap();
        let native_bytes = encode_logical_slice(&native_header, &native_chunks);
        let (native_header, native_chunks) = decode_logical_slice(&native_bytes).unwrap();
        assert_eq!(native_header.selector, full);
        assert_eq!(
            native_header.retry_ledger_entries,
            f.enrollment.retry_ledger
        );

        f.peer.clear_exchanges();
        let page = if number == 2 {
            let key = f.cold_key.as_str();
            run_with_gets(&mut f.peer, &[(key, GetReply::Stored)], || {
                pages.next_page(previous)
            })
            .unwrap()
        } else {
            pages.next_page(previous).unwrap()
        };
        f.peer.idle();

        assert_eq!(page.previous, previous);
        assert_eq!(page.more, native_more);
        assert_eq!(native_more, number < 3);
        assert_eq!(pages.is_complete(), !native_more);
        assert_eq!(page.rows, 2);

        let repair = page.repair;
        assert_eq!(
            encode_logical_slice(&repair.header, &repair.chunks),
            native_bytes
        );
        if number == 2 {
            assert_eq!(
                f.peer.exchanges(),
                &[WireExchange {
                    method: Get,
                    key: f.cold_key.clone(),
                    status: 200,
                    body_bytes: cold_len,
                }]
            );
            assert_eq!(repair.reused_part_ids, [f.cold_part_id]);
            assert_eq!(repair.archive_bytes, cold_len);
            assert!(repair.saved_bytes > 0);
        } else {
            assert!(f.peer.exchanges().is_empty());
            assert!(repair.reused_part_ids.is_empty());
            assert_eq!(repair.archive_bytes, 0);
            assert_eq!(repair.hot_bytes, native_bytes.len());
            assert_eq!(repair.saved_bytes, 0);
        }

        let native_milestone = publish(
            &mut native,
            &native_header,
            &native_chunks,
            after,
            native_more,
        )
        .unwrap();
        let repaired_milestone = publish(
            &mut repaired,
            &repair.header,
            &repair.chunks,
            previous,
            page.more,
        )
        .unwrap();
        assert_eq!(repaired_milestone, native_milestone);
        assert_eq!(repaired_milestone.fully_caught_up, !native_more);
        assert_eq!(repaired_milestone.committed_seq, CUT);

        native = reopen_checked(native, native_root.path());
        repaired = reopen_checked(repaired, repaired_root.path());
        assert_progress(&native, &f.enrollment, number);
        assert_progress(&repaired, &f.enrollment, number);
        assert_eq!(cursor(&repaired), page.next);
        let coverage = repaired.tablet_coverage(TABLET).unwrap();
        assert_eq!(native.tablet_coverage(TABLET).unwrap(), coverage);
        assert_eq!(
            repaired_milestone.remaining_pending_time_ranges,
            coverage.pending_time_ranges()
        );
    }
    drop(pages);

    assert_watermarks_match(&f.source, &native);
    assert_watermarks_match(&f.source, &repaired);
    let export = |pool: &Pool| {
        let (header, chunks) = pool.export_logical_slice(&full).unwrap();
        encode_logical_slice(&header, &chunks)
    };
    assert_eq!(export(&repaired), export(&native));
    assert_eq!(export(&repaired), export(&f.source));
    assert_source_cold_intact(f.source_root.path(), f.cold_part_id, &f.cold_bytes);
}

#[test]
fn reopened_s3_resume_recovers_receipt_and_reconstructs_cold_page() {
    let RepairFixture {
        source_root,
        source,
        mut peer,
        cold_part_id,
        cold_bytes,
        cold_key,
        receipts,
        enrollment,
        archive_exchanges,
    } = RepairFixture::setup();
    let cold_len = cold_bytes.len();
    assert_archive_phase(&archive_exchanges, &cold_key, cold_len);

    let full = full_selector();
    let target_root = tempdir().unwrap();
    let mut confirmed = Vec::new();
    {
        let mut target = enroll_receiver(target_root.path(), &enrollment);
        let mut pages = source
            .prepare_archived_slice_export(&full)
            .unwrap()
            .paged(3, 2, REPAIR_BYTES, PAGE_ARCHIVE_BUDGET, REPAIR_BYTES)
            .start(
                &receipts,
                peer.client(WAIT),
                6,
                REPAIR_BYTES,
                PAGE_ARCHIVE_BUDGET,
                REPAIR_BYTES,
            );
        let first = pages.next_page(cursor(&target)).unwrap();
        peer.idle();
        assert!(peer.exchanges().is_empty());
        assert!(first.more);
        assert!(first.repair.reused_part_ids.is_empty());
        assert_eq!(first.repair.archive_bytes, 0);
        publish(
            &mut target,
            &first.repair.header,
            &first.repair.chunks,
            first.previous,
            first.more,
        )
        .unwrap();
        assert_eq!(cursor(&target), first.next);
        confirmed.push(encode_logical_slice(
            &first.repair.header,
            &first.repair.chunks,
        ));
    }
    // Drop source, receipts, pages, and receiver so nothing crosses reopen.
    drop((source, receipts));

    for number in 2..=3 {
        let source = open_pool(source_root.path());
        let mut target = open_pool(target_root.path());
        assert_progress(&target, &enrollment, number - 1);
        let previous = cursor(&target);
        let before = pool_state(&target);

        peer.clear_exchanges();
        let resume = source
            .prepare_archived_page_resume(&full, SOURCE_NODE, &target, &confirmed)
            .unwrap();
        peer.idle();
        assert!(peer.exchanges().is_empty());

        let client = peer.client(WAIT);
        // Each restart performs one uncached recovery GET plus one uncached
        // reconstruction GET for page 2 (either as the new page or replayed).
        // Pure hot pages (page 1 replay and page 3) issue zero GETs.
        let page = run_with_gets(
            &mut peer,
            &[
                (cold_key.as_str(), GetReply::Stored),
                (cold_key.as_str(), GetReply::Stored),
            ],
            || {
                resume
                    .paged(number, 2, REPAIR_BYTES, PAGE_ARCHIVE_BUDGET, REPAIR_BYTES)
                    .next_page(
                        &[cold_part_id],
                        client,
                        2 * number,
                        REPAIR_BYTES,
                        RESUME_ARCHIVE_BUDGET,
                        REPAIR_BYTES,
                    )
            },
        )
        .unwrap();
        peer.idle();
        assert_eq!(pool_state(&target), before);
        assert_eq!(
            peer.exchanges(),
            &[
                WireExchange {
                    method: Get,
                    key: cold_key.clone(),
                    status: 200,
                    body_bytes: cold_len,
                },
                WireExchange {
                    method: Get,
                    key: cold_key.clone(),
                    status: 200,
                    body_bytes: cold_len,
                },
            ]
        );
        assert_eq!(page.previous, previous);
        assert_eq!(page.more, number == 2);

        let (native_header, native_chunks, native_more) = source
            .prepare_slice_export(&full)
            .unwrap()
            .run_page(2, REPAIR_BYTES, previous.map(|c| c.after))
            .unwrap();
        let bytes = encode_logical_slice(&page.repair.header, &page.repair.chunks);
        assert_eq!(bytes, encode_logical_slice(&native_header, &native_chunks));
        assert_eq!(page.more, native_more);
        if number == 2 {
            assert_eq!(page.repair.reused_part_ids, [cold_part_id]);
            assert_eq!(page.repair.archive_bytes, cold_len);
            assert!(page.repair.saved_bytes > 0);
        } else {
            assert!(page.repair.reused_part_ids.is_empty());
            assert_eq!(page.repair.archive_bytes, 0);
            assert_eq!(page.repair.saved_bytes, 0);
        }

        let milestone = publish(
            &mut target,
            &page.repair.header,
            &page.repair.chunks,
            page.previous,
            page.more,
        )
        .unwrap();
        assert_eq!(milestone.committed_seq, CUT);
        assert_eq!(milestone.fully_caught_up, !page.more);
        assert_eq!(cursor(&target), page.next);
        if page.more {
            confirmed.push(bytes);
        }
    }

    let source = open_pool(source_root.path());
    let target = open_pool(target_root.path());
    assert_progress(&target, &enrollment, 3);
    assert_watermarks_match(&source, &target);
    let (sh, sc) = source.export_logical_slice(&full).unwrap();
    let (th, tc) = target.export_logical_slice(&full).unwrap();
    assert_eq!(
        encode_logical_slice(&th, &tc),
        encode_logical_slice(&sh, &sc)
    );
    assert_source_cold_intact(source_root.path(), cold_part_id, &cold_bytes);
}

fn expect_resume_err(
    source: &Pool,
    target: &Pool,
    full: &LogicalSliceSelector,
    confirmed: &[Vec<u8>],
    cold_part_id: u64,
    peer: &mut LoopbackS3,
    script: &[(&str, GetReply<'_>)],
) -> ContractError {
    peer.clear_exchanges();
    let client = peer.client(WAIT);
    let resume = source
        .prepare_archived_page_resume(full, SOURCE_NODE, target, confirmed)
        .unwrap();
    let err = run_with_gets(peer, script, || {
        resume
            .paged(2, 2, REPAIR_BYTES, PAGE_ARCHIVE_BUDGET, REPAIR_BYTES)
            .next_page(
                &[cold_part_id],
                client,
                4,
                REPAIR_BYTES,
                RESUME_ARCHIVE_BUDGET,
                REPAIR_BYTES,
            )
    })
    .unwrap_err();
    peer.idle();
    err
}

#[test]
fn missing_or_corrupt_cold_object_preserves_installed_prefix_and_cursor() {
    let RepairFixture {
        source_root,
        source,
        mut peer,
        cold_part_id,
        cold_bytes,
        cold_key,
        receipts,
        enrollment,
        archive_exchanges,
    } = RepairFixture::setup();
    let cold_len = cold_bytes.len();
    assert_archive_phase(&archive_exchanges, &cold_key, cold_len);

    let full = full_selector();
    let target_root = tempdir().unwrap();
    let mut target = enroll_receiver(target_root.path(), &enrollment);

    // Install page 1 (pure hot, zero S3 GETs) and reopen the receiver.
    let mut pages = source
        .prepare_archived_slice_export(&full)
        .unwrap()
        .paged(3, 2, REPAIR_BYTES, PAGE_ARCHIVE_BUDGET, REPAIR_BYTES)
        .start(
            &receipts,
            peer.client(WAIT),
            6,
            REPAIR_BYTES,
            PAGE_ARCHIVE_BUDGET,
            REPAIR_BYTES,
        );
    let first = pages.next_page(cursor(&target)).unwrap();
    peer.idle();
    assert!(peer.exchanges().is_empty());
    assert!(first.more);
    assert!(first.repair.reused_part_ids.is_empty());
    let confirmed = vec![encode_logical_slice(
        &first.repair.header,
        &first.repair.chunks,
    )];
    let milestone = publish(
        &mut target,
        &first.repair.header,
        &first.repair.chunks,
        first.previous,
        first.more,
    )
    .unwrap();
    assert!(!milestone.fully_caught_up);
    target = reopen_checked(target, target_root.path());
    assert_progress(&target, &enrollment, 1);
    let before = pool_state(&target);
    let previous = cursor(&target);
    assert_eq!(previous, first.next);

    // 1) Active paged generator hits HTTP 404 on the cold page: must fail with
    // status 404 without leaking response body markers, stop the generator, and
    // leave the installed prefix and cursor untouched.
    peer.clear_exchanges();
    let err = run_with_gets(
        &mut peer,
        &[(cold_key.as_str(), GetReply::Status(404, MARKER.as_bytes()))],
        || pages.next_page(previous),
    )
    .unwrap_err();
    peer.idle();
    match err {
        ContractError::StorageIo(msg) => {
            assert!(msg.contains("HTTP status 404"), "unexpected error: {msg}");
            assert!(!msg.contains(MARKER), "error leaked response marker: {msg}");
        }
        other => panic!("expected StorageIo HTTP 404, got {other:?}"),
    }
    assert_eq!(
        peer.exchanges(),
        &[WireExchange {
            method: Get,
            key: cold_key.clone(),
            status: 404,
            body_bytes: MARKER.len(),
        }]
    );
    assert!(!pages.is_complete());
    peer.clear_exchanges();
    assert!(matches!(
        pages.next_page(previous),
        Err(ContractError::InvalidArgument(_))
    ));
    peer.idle();
    assert!(peer.exchanges().is_empty());
    assert_eq!(pool_state(&target), before);
    drop(pages);

    // 2) Active paged generator receives a corrupted cold object body on page 2:
    // digest verification rejects it with CorruptFormat and leaves the receiver
    // unchanged even though the source's local hot L1 file is intact.
    let mut corrupt = cold_bytes.clone();
    corrupt[0] ^= 1;
    let mut pages = source
        .prepare_archived_slice_export(&full)
        .unwrap()
        .paged(3, 2, REPAIR_BYTES, PAGE_ARCHIVE_BUDGET, REPAIR_BYTES)
        .start(
            &receipts,
            peer.client(WAIT),
            6,
            REPAIR_BYTES,
            PAGE_ARCHIVE_BUDGET,
            REPAIR_BYTES,
        );
    peer.clear_exchanges();
    assert_eq!(pages.next_page(None).unwrap().next, previous);
    peer.idle();
    assert!(peer.exchanges().is_empty());
    let err = run_with_gets(
        &mut peer,
        &[(cold_key.as_str(), GetReply::Raw200(&corrupt))],
        || pages.next_page(previous),
    )
    .unwrap_err();
    peer.idle();
    assert!(matches!(err, ContractError::CorruptFormat(_)));
    assert_eq!(
        peer.exchanges(),
        &[WireExchange {
            method: Get,
            key: cold_key.clone(),
            status: 200,
            body_bytes: cold_len,
        }]
    );
    assert!(!pages.is_complete());
    assert!(matches!(
        pages.next_page(previous),
        Err(ContractError::InvalidArgument(_))
    ));
    peer.idle();
    assert_eq!(pool_state(&target), before);

    // 3) Reopen both pools and verify 404, truncated body, and post-recovery
    // corruption/404 cannot be masked by the intact local L1 file or by the
    // immediately preceding recovery GET.
    drop(pages);
    drop((source, receipts, target));
    let source = open_pool(source_root.path());
    let target = open_pool(target_root.path());
    assert_eq!(pool_state(&target), before);

    // 3a) 404 during recovery GET.
    let err = expect_resume_err(
        &source,
        &target,
        &full,
        &confirmed,
        cold_part_id,
        &mut peer,
        &[(cold_key.as_str(), GetReply::Status(404, MARKER.as_bytes()))],
    );
    assert!(matches!(
        err,
        ContractError::StorageIo(ref msg)
            if msg.contains("HTTP status 404") && !msg.contains(MARKER)
    ));
    assert_eq!(peer.exchanges().len(), 1);
    assert_eq!(pool_state(&target), before);

    // 3b) Truncated body during recovery GET.
    let short = &cold_bytes[1..];
    let err = expect_resume_err(
        &source,
        &target,
        &full,
        &confirmed,
        cold_part_id,
        &mut peer,
        &[(cold_key.as_str(), GetReply::Raw200(short))],
    );
    assert!(matches!(err, ContractError::CorruptFormat(_)));
    assert_eq!(
        peer.exchanges(),
        &[WireExchange {
            method: Get,
            key: cold_key.clone(),
            status: 200,
            body_bytes: short.len(),
        }]
    );
    assert_eq!(pool_state(&target), before);

    // 3c) Recovery GET succeeds, then reconstruction GET returns corrupted bytes.
    let err = expect_resume_err(
        &source,
        &target,
        &full,
        &confirmed,
        cold_part_id,
        &mut peer,
        &[
            (cold_key.as_str(), GetReply::Stored),
            (cold_key.as_str(), GetReply::Raw200(&corrupt)),
        ],
    );
    assert!(matches!(err, ContractError::CorruptFormat(_)));
    assert_eq!(
        peer.exchanges(),
        &[
            WireExchange {
                method: Get,
                key: cold_key.clone(),
                status: 200,
                body_bytes: cold_len,
            },
            WireExchange {
                method: Get,
                key: cold_key.clone(),
                status: 200,
                body_bytes: cold_len,
            },
        ]
    );
    assert_eq!(pool_state(&target), before);

    // 3d) Recovery GET succeeds, then reconstruction GET returns HTTP 404.
    let err = expect_resume_err(
        &source,
        &target,
        &full,
        &confirmed,
        cold_part_id,
        &mut peer,
        &[
            (cold_key.as_str(), GetReply::Stored),
            (cold_key.as_str(), GetReply::Status(404, MARKER.as_bytes())),
        ],
    );
    assert!(matches!(
        err,
        ContractError::StorageIo(ref msg)
            if msg.contains("HTTP status 404") && !msg.contains(MARKER)
    ));
    assert_eq!(
        peer.exchanges(),
        &[
            WireExchange {
                method: Get,
                key: cold_key.clone(),
                status: 200,
                body_bytes: cold_len,
            },
            WireExchange {
                method: Get,
                key: cold_key.clone(),
                status: 404,
                body_bytes: MARKER.len(),
            },
        ]
    );
    assert_eq!(pool_state(&target), before);

    // Final reopen confirms the installed prefix and cursor remain unchanged.
    let target = reopen_checked(target, target_root.path());
    assert_eq!(pool_state(&target), before);
    assert_progress(&target, &enrollment, 1);
    assert_source_cold_intact(source_root.path(), cold_part_id, &cold_bytes);
}
