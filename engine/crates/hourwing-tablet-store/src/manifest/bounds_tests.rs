// SPDX-License-Identifier: Apache-2.0
//! Crate-internal V1/V2 manifest pre-publish symmetry and 64 MiB frame budget tests.

use super::*;
use hourwing_faultfs::{CrashFs, CrashLimits};
use hourwing_tablet_contract::{CanonicalLabel, OriginSeq, SeriesTimeBounds};

const BOUNDS_TABLET: TabletId = TabletId(1);
const READER_RANGE_LIMIT: usize = 1 << 20;

fn large_dir() -> (CrashFs, &'static Path) {
    let fs = CrashFs::new();
    fs.set_limits(CrashLimits {
        max_file_bytes: 128 << 20,
        max_total_bytes: 512 << 20,
        max_nodes: 1024,
    });
    let dir = Path::new("/pool");
    fs.mkdir(dir).unwrap();
    fs.sync_dir(Path::new("/")).unwrap();
    (fs, dir)
}

fn base_snapshot(
    generation: u64,
    fence: TabletFenceState,
    coverage: CoverageManifest,
) -> NodeManifestSnapshot {
    let mut snap = NodeManifestSnapshot::empty();
    snap.manifest_seq = generation;
    snap.manifest_node_lsn = generation * 10;
    snap.tablets.push(TabletManifestEntry {
        scope_group: ScopeGroupId::SHARED,
        fence,
        coverage,
        series_defs: Vec::new(),
        retry_ledger_entries: Vec::new(),
        l0_parts: Vec::new(),
        l1_parts: Vec::new(),
    });
    snap
}

fn base_fence(committed: TabletSeq, epoch: Epoch) -> TabletFenceState {
    let mut fence = TabletFenceState::new(
        BOUNDS_TABLET,
        SlotRange::new(0, 127).unwrap(),
        epoch,
        TabletRole::Primary,
    )
    .unwrap();
    fence.durable_seq = committed;
    fence.committed_seq = committed;
    fence.checkpoint_cut_seq = committed;
    fence.lineage = LineageHistory::starting_after(committed);
    fence
}

#[test]
fn v2_publish_rejects_pending_time_seq_and_lineage_overflow_preserving_prior_root() {
    let (fs, dir) = large_dir();
    let slots = SlotRange::new(0, 127).unwrap();

    let gen1 = base_snapshot(
        1,
        base_fence(TabletSeq(1), Epoch(1)),
        CoverageManifest::new_full(ScopeGroupId::SHARED, BOUNDS_TABLET, slots, Epoch(1)),
    );
    let first = publish_manifest_v2(
        &fs,
        dir,
        &gen1,
        None,
        [(
            BOUNDS_TABLET,
            CatalogEdit::Replace(Box::new(std::iter::empty())),
        )],
        &[],
        1,
    )
    .unwrap();

    let assert_v2_rejected_and_gen1_intact = |label: &str, bad: &NodeManifestSnapshot| {
        let res = publish_manifest_v2(&fs, dir, bad, Some(&first.catalog), [], &[], 1);
        if res.is_ok() {
            let reopen_err = read_manifest_generation(&fs, dir).err().unwrap();
            panic!(
                "write/read asymmetry ({label}): V2 published out-of-bounds snapshot but reopen failed with {reopen_err:?}"
            );
        }
        assert!(
            matches!(res, Err(ContractError::InvalidArgument(_))),
            "{label}: expected InvalidArgument, got {:?}",
            res.err()
        );
        let recovered = read_manifest_generation(&fs, dir).unwrap().unwrap();
        assert_eq!(
            recovered.snapshot, gen1,
            "{label}: gen 1 root must remain intact"
        );
    };

    // 1. pending_time_ranges > 2^20
    let mut cov_time = CoverageManifest::new_enrolling_with_backfill(
        ScopeGroupId::SHARED,
        BOUNDS_TABLET,
        slots,
        Epoch(1),
        TabletSeq(1),
        Some(TimeRange::inclusive(1, (2 * READER_RANGE_LIMIT + 1) as i64).unwrap()),
        NodeId(2),
    )
    .unwrap();
    for k in 1..READER_RANGE_LIMIT {
        let ts = (2 * k) as i64;
        cov_time
            .install_backfill_window(TimeRange::inclusive(ts, ts).unwrap())
            .unwrap();
    }
    let overflow_ts = (2 * READER_RANGE_LIMIT) as i64;
    if cov_time
        .install_backfill_window(TimeRange::inclusive(overflow_ts, overflow_ts).unwrap())
        .is_ok()
    {
        let bad = base_snapshot(2, base_fence(TabletSeq(1), Epoch(1)), cov_time);
        assert_v2_rejected_and_gen1_intact("V2 pending_time_ranges > 2^20", &bad);
    }

    // 2. pending_seq_ranges > 2^20
    let cut = TabletSeq((2 * READER_RANGE_LIMIT + 1) as u64);
    let mut cov_seq = CoverageManifest::new_enrolling_with_backfill(
        ScopeGroupId::SHARED,
        BOUNDS_TABLET,
        slots,
        Epoch(1),
        cut,
        Some(TimeRange::inclusive(1, 100).unwrap()),
        NodeId(2),
    )
    .unwrap();
    for k in 1..READER_RANGE_LIMIT {
        cov_seq
            .record_committed_write(SeqRange::single(TabletSeq((2 * k) as u64)).unwrap(), None)
            .unwrap();
    }
    if cov_seq
        .record_committed_write(
            SeqRange::single(TabletSeq((2 * READER_RANGE_LIMIT) as u64)).unwrap(),
            None,
        )
        .is_ok()
    {
        let bad = base_snapshot(2, base_fence(cut, Epoch(1)), cov_seq);
        assert_v2_rejected_and_gen1_intact("V2 pending_seq_ranges > 2^20", &bad);
    }

    // 3. fence.lineage spans > 2^20
    let spans: Vec<EpochSeqSpan> = (1..=(READER_RANGE_LIMIT + 1) as u64)
        .map(|i| EpochSeqSpan::new(Epoch(i), TabletSeq(i), TabletSeq(i)).unwrap())
        .collect();
    if let Ok(lineage) = LineageHistory::from_spans(TabletSeq::ZERO, spans) {
        let mut fence = base_fence(
            TabletSeq((READER_RANGE_LIMIT + 1) as u64),
            Epoch((READER_RANGE_LIMIT + 1) as u64),
        );
        fence.lineage = lineage;
        let bad = base_snapshot(
            2,
            fence,
            CoverageManifest::new_full(
                ScopeGroupId::SHARED,
                BOUNDS_TABLET,
                slots,
                Epoch((READER_RANGE_LIMIT + 1) as u64),
            ),
        );
        assert_v2_rejected_and_gen1_intact("V2 fence.lineage spans > 2^20", &bad);
    }
}

#[test]
fn v2_publish_rejects_tablet_frame_over_64_mib_before_writing_packs_or_replacing_root() {
    let (fs, dir) = large_dir();
    let slots = SlotRange::new(0, 127).unwrap();

    let gen1 = base_snapshot(
        1,
        base_fence(TabletSeq(1), Epoch(1)),
        CoverageManifest::new_full(ScopeGroupId::SHARED, BOUNDS_TABLET, slots, Epoch(1)),
    );
    let first = publish_manifest_v2(
        &fs,
        dir,
        &gen1,
        None,
        [(
            BOUNDS_TABLET,
            CatalogEdit::Replace(Box::new(std::iter::empty())),
        )],
        &[],
        1,
    )
    .unwrap();

    // Every individual interval list is at or below 2^20, yet their combined V2 tablet
    // header frame exceeds 64 MiB (~82 MiB raw):
    // - 2^20 lineage spans with large u64 values (9B per varint * 3 = 27B/span -> ~28.3 MiB)
    // - 2^20 pending_time_ranges with large i64 timestamps (9B per varint * 2 = 18B -> ~18.9 MiB)
    // - 2^20 pending_seq_ranges + (2^20 - 1) covered_seqs with large u64 values (~37.7 MiB)
    let large_base: u64 = 1u64 << 56;
    let spans: Vec<EpochSeqSpan> = (1..=READER_RANGE_LIMIT as u64)
        .map(|i| {
            let seq = TabletSeq(large_base + i);
            EpochSeqSpan::new(Epoch(large_base + i), seq, seq).unwrap()
        })
        .collect();
    let lineage = LineageHistory::from_spans(TabletSeq(large_base), spans).unwrap();

    let large_ts_base: i64 = 1i64 << 56;
    let max_seq = TabletSeq(large_base + (2 * READER_RANGE_LIMIT + 1) as u64);
    let mut cov = CoverageManifest::new_enrolling_with_backfill(
        ScopeGroupId::SHARED,
        BOUNDS_TABLET,
        slots,
        Epoch(large_base + READER_RANGE_LIMIT as u64),
        max_seq,
        Some(
            TimeRange::inclusive(
                large_ts_base + 1,
                large_ts_base + (2 * READER_RANGE_LIMIT + 1) as i64,
            )
            .unwrap(),
        ),
        NodeId(2),
    )
    .unwrap();
    for k in 1..READER_RANGE_LIMIT {
        let ts = large_ts_base + (2 * k) as i64;
        cov.install_backfill_window(TimeRange::inclusive(ts, ts).unwrap())
            .unwrap();
        cov.record_committed_write(
            SeqRange::single(TabletSeq(large_base + (2 * k) as u64)).unwrap(),
            None,
        )
        .unwrap();
    }
    assert_eq!(cov.pending_time_ranges().len(), READER_RANGE_LIMIT);
    assert_eq!(cov.pending_seq_ranges().len(), READER_RANGE_LIMIT);
    assert_eq!(cov.covered_seqs().len(), READER_RANGE_LIMIT - 1);

    let mut fence = base_fence(
        TabletSeq(large_base + READER_RANGE_LIMIT as u64),
        Epoch(large_base + READER_RANGE_LIMIT as u64),
    );
    fence.lineage = lineage;
    let oversize = base_snapshot(2, fence, cov);

    let new_def = SeriesDef::new(
        ScopeId(1),
        SeriesId::encode(SlotId(0), 1).unwrap(),
        vec![CanonicalLabel::new("__name__", "oversize_check").unwrap()],
        OriginSeq::new(Epoch(1), TabletSeq(1), 0),
    )
    .unwrap();

    let res = publish_manifest_v2(
        &fs,
        dir,
        &oversize,
        Some(&first.catalog),
        [(
            BOUNDS_TABLET,
            CatalogEdit::Upsert(Box::new(std::iter::once(new_def))),
        )],
        &[],
        1,
    );
    assert!(
        matches!(res, Err(ContractError::InvalidArgument(_))),
        "V2 publish must reject > 64 MiB tablet metadata frame, got {:?}",
        res.err()
    );

    // Pre-publish validation must reject BEFORE creating any generation-2 catalog pack on disk.
    let gen2_packs: Vec<_> = fs
        .read_dir(dir)
        .unwrap()
        .into_iter()
        .filter(|entry| {
            entry
                .path
                .file_name()
                .and_then(|n| n.to_str())
                .is_some_and(|name| name.starts_with("catalog-0000000000000002-"))
        })
        .collect();
    assert!(
        gen2_packs.is_empty(),
        "pre-publish validation must reject > 64 MiB tablet frame before creating gen-2 packs: {gen2_packs:?}"
    );

    let recovered = read_manifest_generation(&fs, dir).unwrap().unwrap();
    assert_eq!(recovered.snapshot, gen1);
}

#[test]
fn v1_encode_with_tablets_rejects_all_decoder_count_overflows() {
    let slots = SlotRange::new(0, 127).unwrap();
    let fence = base_fence(TabletSeq::ZERO, Epoch(1));
    let coverage = CoverageManifest::new_full(ScopeGroupId::SHARED, BOUNDS_TABLET, slots, Epoch(1));

    // 1. tablet_count > 2^16
    let snap = NodeManifestSnapshot::empty();
    let res = snap.encode_with_tablets((1 << 16) + 1, 1, |_| Ok(()));
    assert!(
        matches!(res, Err(ContractError::InvalidArgument(_))),
        "tablet_count > 2^16 must be rejected before encoding, got {res:?}"
    );

    // 2. series_defs count > 2^22
    let mut raw = Vec::new();
    let res = encode_tablet_fields(
        &mut raw,
        (ScopeGroupId::SHARED, &fence, &coverage),
        ((1 << 22) + 1, std::iter::empty::<&SeriesDef>()),
        &[],
        std::iter::empty::<&L0PartMeta>(),
        std::iter::empty::<&SingleScopePartMeta>(),
    );
    assert!(
        matches!(res, Err(ContractError::InvalidArgument(_))),
        "series_defs > 2^22 must be rejected, got {res:?}"
    );

    // 3. retry_ledger_entries > 2^20
    let dummy_retry = PersistedRetryLedgerEntry {
        key: RetryLedgerKey::new(ScopeId(1), SubBatchId(1)),
        payload_sha256: [0u8; 32],
        receipt: SubBatchReceipt {
            epoch: Epoch(1),
            tablet_seq: TabletSeq(1),
        },
        recorded_at: MonoMillis(1),
        age_ms: 0,
    };
    let too_many_retries = vec![dummy_retry; (1 << 20) + 1];
    raw.clear();
    let res = encode_tablet_fields(
        &mut raw,
        (ScopeGroupId::SHARED, &fence, &coverage),
        (0, std::iter::empty::<&SeriesDef>()),
        &too_many_retries,
        std::iter::empty::<&L0PartMeta>(),
        std::iter::empty::<&SingleScopePartMeta>(),
    );
    assert!(
        matches!(res, Err(ContractError::InvalidArgument(_))),
        "retry_ledger_entries > 2^20 must be rejected, got {res:?}"
    );
    drop(too_many_retries);

    // 4. l0_parts > 2^16 and l1_parts > 2^18
    let sid = SeriesId::encode(SlotId(0), 1).unwrap();
    let mut bitmap = SeriesIdBitmap::new();
    bitmap.insert(sid);
    let tr = TimeRange::inclusive(10, 10).unwrap();
    let bounds = SeriesTimeIndex::from(vec![SeriesTimeBounds {
        series_id: sid,
        time_range: tr,
    }]);
    let origin = OriginSeq::new(Epoch(1), TabletSeq(1), 0);
    let dummy_l0 = L0PartMeta {
        part_id: 1,
        tablet_id: BOUNDS_TABLET,
        magic: *L0_PART_MAGIC,
        sections: vec![L0ScopeSection {
            scope_id: ScopeId(1),
            page_offset: 0,
            page_len: 16,
            index_offset: 16,
            index_len: 16,
            exemplar_offset: 32,
            exemplar_len: 0,
            exemplar_count: 0,
            series_bitmap: bitmap.clone(),
            series_time_bounds: bounds.clone(),
            section_time_range: tr,
            sample_count: 1,
            min_origin: origin,
            max_origin: origin,
        }],
    };
    let dummy_l1 = SingleScopePartMeta {
        part_id: 1,
        level: 1,
        tablet_id: BOUNDS_TABLET,
        scope_id: ScopeId(1),
        magic: *PART_MAGIC,
        time_window: tr,
        hash_shard: (0, 0),
        series_bitmap: bitmap,
        series_time_bounds: bounds,
        sample_count: 1,
        exemplar_count: 0,
        min_origin: origin,
        max_origin: origin,
    };

    raw.clear();
    let res = encode_tablet_fields(
        &mut raw,
        (ScopeGroupId::SHARED, &fence, &coverage),
        (0, std::iter::empty::<&SeriesDef>()),
        &[],
        (0..((1usize << 16) + 1)).map(|_| &dummy_l0),
        std::iter::empty::<&SingleScopePartMeta>(),
    );
    assert!(
        matches!(res, Err(ContractError::InvalidArgument(_))),
        "l0_parts > 2^16 must be rejected, got {res:?}"
    );

    raw.clear();
    let res = encode_tablet_fields(
        &mut raw,
        (ScopeGroupId::SHARED, &fence, &coverage),
        (0, std::iter::empty::<&SeriesDef>()),
        &[],
        std::iter::empty::<&L0PartMeta>(),
        (0..((1usize << 18) + 1)).map(|_| &dummy_l1),
    );
    assert!(
        matches!(res, Err(ContractError::InvalidArgument(_))),
        "l1_parts > 2^18 must be rejected, got {res:?}"
    );
}
