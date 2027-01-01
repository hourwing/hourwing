// SPDX-License-Identifier: Apache-2.0
//! Crate-internal V1/V2 manifest pre-publish symmetry and 64 MiB frame budget tests.

use super::*;
use crate::codec::{compress_framed_block, decompress_framed_block, MAX_DECOMPRESSED_META_BYTES};
use crate::{PersistentTabletPool, TabletPoolConfig};
use hourwing_encoding::varint::{put_uvarint, put_varint, Reader};
use hourwing_faultfs::{read_exact_at, write_all_at, CrashFs, CrashLimits, File, Fs, Open};
use hourwing_tablet_contract::{
    CanonicalLabel, CommittedReadView, NodeReplicateBatch, NodeWriteBatch, OriginSeq,
    ReadWatermark, SampleValue, SeriesTimeBounds, SimClock, SimStepEngine, SubBatchId,
    TabletRegistration, TabletReplicateFrame, TabletStorageEngine, TabletWriteSubBatch,
    TimedSample,
};
use std::sync::Arc;

const BOUNDS_TABLET: TabletId = TabletId(1);
const BOUNDS_SCOPE: ScopeId = ScopeId(2);
const READER_RANGE_LIMIT: usize = 1 << 20;
const CAT_HEADER_LEN: usize = 53;

fn dir_file_snapshot(fs: &CrashFs, dir: &Path) -> BTreeMap<String, Vec<u8>> {
    let mut out = BTreeMap::new();
    for entry in fs.read_dir(dir).unwrap() {
        let name = entry
            .path
            .file_name()
            .and_then(|n| n.to_str())
            .unwrap()
            .to_string();
        let file = fs.open(&entry.path, Open::READ).unwrap();
        let len = file.metadata().unwrap().len as usize;
        let mut bytes = vec![0u8; len];
        read_exact_at(&file, &mut bytes, 0).unwrap();
        out.insert(name, bytes);
    }
    out
}

fn clone_crash_dir(src_fs: &CrashFs, dir: &Path) -> CrashFs {
    let dst = CrashFs::new();
    dst.set_limits(CrashLimits {
        max_file_bytes: 128 << 20,
        max_total_bytes: 512 << 20,
        max_nodes: 2048,
    });
    dst.mkdir(dir).unwrap();
    for (name, bytes) in dir_file_snapshot(src_fs, dir) {
        let path = dir.join(name);
        let file = dst.open(&path, Open::NEW).unwrap();
        write_all_at(&file, &bytes, 0).unwrap();
        file.sync_all().unwrap();
    }
    dst.sync_dir(dir).unwrap();
    dst.sync_dir(Path::new("/")).unwrap();
    dst
}

struct RealV2PoolFixture {
    fs: CrashFs,
    dir: &'static Path,
    clock: Arc<SimClock>,
    series_id: SeriesId,
    expected_samples: Vec<TimedSample>,
    expected_committed: TabletSeq,
}

fn build_real_v2_pool_fixture(backfilling_secondary: bool) -> RealV2PoolFixture {
    let fs = CrashFs::new();
    fs.set_limits(CrashLimits {
        max_file_bytes: 128 << 20,
        max_total_bytes: 512 << 20,
        max_nodes: 2048,
    });
    let dir = Path::new("/pool");
    let clock = Arc::new(SimClock::new(1_000_000));
    let mut pool = PersistentTabletPool::open(
        fs.clone(),
        dir,
        Arc::clone(&clock),
        TabletPoolConfig::default(),
    )
    .unwrap();
    pool.enable_catalog_v2();
    let slots = SlotRange::new(0, 127).unwrap();

    let (series_id, expected_samples, expected_committed) = if !backfilling_secondary {
        pool.register_tablet(TabletRegistration::standard(
            ScopeGroupId::SHARED,
            BOUNDS_TABLET,
            slots,
            Epoch(1),
            TabletRole::Primary,
            CoverageManifest::new_full(ScopeGroupId::SHARED, BOUNDS_TABLET, slots, Epoch(1)),
        ))
        .unwrap();
        let (def, fresh) = pool
            .allocate_series(
                BOUNDS_TABLET,
                BOUNDS_SCOPE,
                SlotId(1),
                vec![CanonicalLabel::new("__name__", "w2_bounds_metric").unwrap()],
                OriginSeq::ZERO,
            )
            .unwrap();
        assert!(fresh);
        let sid = def.series_id;

        let submit = |p: &mut PersistentTabletPool<CrashFs, SimClock>,
                      n: u64,
                      ts: i64,
                      defs: Vec<SeriesDef>| {
            let out = p.submit_node_write_batch(NodeWriteBatch {
                sub_batches: vec![TabletWriteSubBatch {
                    tablet_id: BOUNDS_TABLET,
                    epoch: Epoch(1),
                    scope_id: BOUNDS_SCOPE,
                    sub_batch_id: SubBatchId(n.into()),
                    payload_sha256: [n as u8; 32],
                    series_defs: defs,
                    samples: vec![(sid, ts, SampleValue::Float(n as f64 * 10.0))],
                    exemplars: Vec::new(),
                }],
            });
            assert!(matches!(out.results.as_slice(), [Ok(_)]), "{out:?}");
        };

        submit(&mut pool, 1, 10_000, vec![def]);
        submit(&mut pool, 2, 10_010, Vec::new());
        pool.advance_committed_seq(BOUNDS_TABLET, Epoch(1), TabletSeq(2))
            .unwrap();
        assert_eq!(pool.sim_step_checkpoint_l0().unwrap().len(), 1);
        assert_eq!(&read_manifest_raw(&fs, dir)[..8], b"HWTBMAN2");

        // Cross-cut WAL sample committed AFTER the HWTBMAN2 cut.
        submit(&mut pool, 3, 10_020, Vec::new());
        pool.advance_committed_seq(BOUNDS_TABLET, Epoch(1), TabletSeq(3))
            .unwrap();
        let samples = vec![
            TimedSample {
                series_id: sid,
                timestamp_ms: 10_000,
                start_timestamp_ms: 0,
                value: SampleValue::Float(10.0),
                origin: OriginSeq::new(Epoch(1), TabletSeq(1), 0),
            },
            TimedSample {
                series_id: sid,
                timestamp_ms: 10_010,
                start_timestamp_ms: 0,
                value: SampleValue::Float(20.0),
                origin: OriginSeq::new(Epoch(1), TabletSeq(2), 0),
            },
            TimedSample {
                series_id: sid,
                timestamp_ms: 10_020,
                start_timestamp_ms: 0,
                value: SampleValue::Float(30.0),
                origin: OriginSeq::new(Epoch(1), TabletSeq(3), 0),
            },
        ];
        (sid, samples, TabletSeq(3))
    } else {
        let coverage = CoverageManifest::new_enrolling_with_backfill(
            ScopeGroupId::SHARED,
            BOUNDS_TABLET,
            slots,
            Epoch(1),
            TabletSeq(2),
            Some(TimeRange::inclusive(1, 500).unwrap()),
            NodeId(2),
        )
        .unwrap();
        pool.register_tablet(TabletRegistration::backfilling_secondary(
            ScopeGroupId::SHARED,
            BOUNDS_TABLET,
            slots,
            Epoch(1),
            TabletSeq(2),
            BTreeMap::new(),
            coverage,
        ))
        .unwrap();
        let sid = SeriesId::encode(SlotId(1), 1).unwrap();
        let s1 = TimedSample {
            series_id: sid,
            timestamp_ms: 50_000,
            start_timestamp_ms: 0,
            value: SampleValue::Float(3.0),
            origin: OriginSeq::new(Epoch(1), TabletSeq(3), 0),
        };
        let def = SeriesDef::new(
            BOUNDS_SCOPE,
            sid,
            vec![CanonicalLabel::new("__name__", "w2_backfill_metric").unwrap()],
            s1.origin,
        )
        .unwrap();
        let ack1 = pool.apply_node_replicate_batch(NodeReplicateBatch {
            frames: vec![TabletReplicateFrame {
                tablet_id: BOUNDS_TABLET,
                epoch: Epoch(1),
                tablet_seq: TabletSeq(3),
                scope_id: BOUNDS_SCOPE,
                sub_batch_id: SubBatchId(3),
                payload_sha256: [3u8; 32],
                piggybacked_committed_seq: TabletSeq(3),
                inline_series_defs: vec![def],
                samples: vec![s1.clone()],
                exemplars: Vec::new(),
            }],
        });
        assert!(matches!(ack1.results.as_slice(), [Ok(_)]), "{ack1:?}");
        assert_eq!(pool.sim_step_checkpoint_l0().unwrap().len(), 1);
        assert_eq!(&read_manifest_raw(&fs, dir)[..8], b"HWTBMAN2");

        let s2 = TimedSample {
            series_id: sid,
            timestamp_ms: 60_000,
            start_timestamp_ms: 0,
            value: SampleValue::Float(4.0),
            origin: OriginSeq::new(Epoch(1), TabletSeq(4), 0),
        };
        let ack2 = pool.apply_node_replicate_batch(NodeReplicateBatch {
            frames: vec![TabletReplicateFrame {
                tablet_id: BOUNDS_TABLET,
                epoch: Epoch(1),
                tablet_seq: TabletSeq(4),
                scope_id: BOUNDS_SCOPE,
                sub_batch_id: SubBatchId(4),
                payload_sha256: [4u8; 32],
                piggybacked_committed_seq: TabletSeq(4),
                inline_series_defs: Vec::new(),
                samples: vec![s2.clone()],
                exemplars: Vec::new(),
            }],
        });
        assert!(matches!(ack2.results.as_slice(), [Ok(_)]), "{ack2:?}");
        (sid, vec![s1, s2], TabletSeq(4))
    };

    drop(pool);
    RealV2PoolFixture {
        fs,
        dir,
        clock,
        series_id,
        expected_samples,
        expected_committed,
    }
}

fn assert_pool_reopens_pointwise(fixture: &RealV2PoolFixture, fs: &CrashFs) {
    let pool = PersistentTabletPool::open(
        fs.clone(),
        fixture.dir,
        Arc::clone(&fixture.clock),
        TabletPoolConfig::default(),
    )
    .unwrap();
    let view = pool
        .open_read_view(
            BOUNDS_TABLET,
            BOUNDS_SCOPE,
            ReadWatermark::new(Epoch(1), fixture.expected_committed),
        )
        .unwrap();
    let lo = fixture.expected_samples.first().unwrap().timestamp_ms;
    let hi = fixture.expected_samples.last().unwrap().timestamp_ms;
    let got = view
        .query_series_samples(fixture.series_id, TimeRange::inclusive(lo, hi).unwrap())
        .unwrap();
    assert_eq!(got, fixture.expected_samples);
}

fn rewrite_v2_first_tablet_header_valid_crcs(
    fs: &CrashFs,
    dir: &Path,
    transform_raw: impl FnOnce(&[u8]) -> Vec<u8>,
) {
    let manifest_path = dir.join(MANIFEST_FILENAME);
    let mut manifest = read_manifest_raw(fs, dir);
    assert!(manifest.len() >= 68);
    assert_eq!(&manifest[..8], b"HWTBMAN2");
    let tablet_roots = u32::from_le_bytes(manifest[24..28].try_into().unwrap()) as usize;
    let pack_count = u32::from_le_bytes(manifest[28..32].try_into().unwrap()) as usize;
    let generation = u64::from_le_bytes(manifest[32..40].try_into().unwrap());
    let ord = u64::from_le_bytes(manifest[40..48].try_into().unwrap());
    let meta_len = u64::from_le_bytes(manifest[56..64].try_into().unwrap());

    let pack_path = dir.join(format!("catalog-{generation:016x}-{ord:016x}.hwc"));
    let pack_file = fs.open(&pack_path, Open::READ).unwrap();
    let mut pack = vec![0u8; pack_file.metadata().unwrap().len as usize];
    read_exact_at(&pack_file, &mut pack, 0).unwrap();
    assert_eq!(pack.len() as u64, meta_len);
    assert_eq!(&pack[..8], b"HWMCAT02");

    let mut frames: Vec<&[u8]> = Vec::new();
    let mut pos = CAT_HEADER_LEN;
    while pos < pack.len() {
        let len = u32::from_le_bytes(pack[pos..pos + 4].try_into().unwrap()) as usize;
        pos += 4;
        frames.push(&pack[pos..pos + len]);
        pos += len;
    }
    assert_eq!(pos, pack.len());

    let node_raw = decompress_framed_block(frames[0]).unwrap();
    let mut r = Reader::new(&node_raw);
    let _next_part = r.uvarint().unwrap();
    let _active_wal = r.uvarint().unwrap();
    let _saved_at = r.uvarint().unwrap();
    let closed_wal_count = r.uvarint().unwrap() as usize;
    let tablet_count = r.uvarint().unwrap() as usize;
    assert_eq!(tablet_count, 1);

    let tablet_frame_idx = 1 + closed_wal_count;
    let tablet_raw = decompress_framed_block(frames[tablet_frame_idx]).unwrap();
    let new_raw = transform_raw(&tablet_raw);
    assert!(
        new_raw.len() <= MAX_DECOMPRESSED_META_BYTES,
        "rewritten tablet header raw length {} must stay <= 64 MiB to test count bounds without frame-size masking",
        new_raw.len()
    );
    let new_framed = compress_framed_block(&new_raw, 1).unwrap();

    let mut rebuilt = Vec::with_capacity(pack.len().max(new_framed.len() + 256));
    rebuilt.extend_from_slice(&pack[..CAT_HEADER_LEN]);
    for (idx, frame) in frames.iter().enumerate() {
        let body = if idx == tablet_frame_idx {
            new_framed.as_slice()
        } else {
            *frame
        };
        rebuilt.extend_from_slice(&(body.len() as u32).to_le_bytes());
        rebuilt.extend_from_slice(body);
    }
    let new_len = rebuilt.len() as u64;
    let wf = fs.open(&pack_path, Open::RW).unwrap();
    wf.set_len(0).unwrap();
    write_all_at(&wf, &rebuilt, 0).unwrap();
    wf.sync_all().unwrap();

    manifest[56..64].copy_from_slice(&new_len.to_le_bytes());
    let packs_base = 64 + tablet_roots * 40;
    let mut updated = false;
    for idx in 0..pack_count {
        let entry = packs_base + idx * 32;
        let pgen = u64::from_le_bytes(manifest[entry..entry + 8].try_into().unwrap());
        let pord = u64::from_le_bytes(manifest[entry + 8..entry + 16].try_into().unwrap());
        if pgen == generation && pord == ord {
            manifest[entry + 16..entry + 24].copy_from_slice(&new_len.to_le_bytes());
            updated = true;
            break;
        }
    }
    assert!(updated, "metadata pack entry not found in HWTBMAN2 root");
    let content_end = manifest.len() - 4;
    let crc = crc32c::crc32c(&manifest[..content_end]);
    manifest[content_end..].copy_from_slice(&crc.to_le_bytes());
    let mf = fs.open(&manifest_path, Open::RW).unwrap();
    mf.set_len(0).unwrap();
    write_all_at(&mf, &manifest, 0).unwrap();
    mf.sync_all().unwrap();
}

struct TabletHeaderFieldSpans {
    lineage_base_seq: u64,
    lineage_spans: (usize, usize),
    covered_seqs: (usize, usize),
    covered_times: (usize, usize),
    pending_seqs: (usize, usize),
    pending_times: (usize, usize),
}

fn locate_tablet_header_field_spans(raw: &[u8]) -> TabletHeaderFieldSpans {
    let mut r = Reader::new(raw);
    let _scope_group = r.uvarint().unwrap();

    // Fence header up to lineage spans
    let _tid = r.uvarint().unwrap();
    let _slots = r.bytes(4).unwrap();
    let _fenced = r.uvarint().unwrap();
    let _installed = r.uvarint().unwrap();
    let role_tag = r.u8().unwrap();
    if role_tag & 0x80 != 0 {
        let _cut = r.uvarint().unwrap();
        let _digest = r.bytes(32).unwrap();
    }
    let _durable = r.uvarint().unwrap();
    let _committed = r.uvarint().unwrap();
    let _cut = r.uvarint().unwrap();
    if r.u8().unwrap() == 1 {
        let _ep = r.uvarint().unwrap();
        let _sq = r.uvarint().unwrap();
    }
    let slot_count = r.uvarint().unwrap() as usize;
    for _ in 0..slot_count {
        let _s = r.bytes(2).unwrap();
        let _m = r.uvarint().unwrap();
    }
    let lineage_base_seq = r.uvarint().unwrap();
    let lineage_start = r.pos();
    let span_count = r.uvarint().unwrap() as usize;
    for _ in 0..span_count {
        let _ep = r.uvarint().unwrap();
        let _st = r.uvarint().unwrap();
        let _en = r.uvarint().unwrap();
    }
    let lineage_end = r.pos();
    if r.u8().unwrap() == 1 {
        let _digest = r.bytes(32).unwrap();
    }

    // CoverageManifest fields
    let _cov_sg = r.uvarint().unwrap();
    let _cov_tid = r.uvarint().unwrap();
    let _cov_slots = r.bytes(4).unwrap();
    let _cov_ep = r.uvarint().unwrap();
    let _cov_committed = r.uvarint().unwrap();

    let covered_seqs_start = r.pos();
    let cov_seq_n = r.uvarint().unwrap() as usize;
    for _ in 0..cov_seq_n {
        let _s = r.uvarint().unwrap();
        let _e = r.uvarint().unwrap();
    }
    let covered_seqs_end = r.pos();

    let covered_times_start = r.pos();
    let cov_time_n = r.uvarint().unwrap() as usize;
    for _ in 0..cov_time_n {
        let _lo = r.varint().unwrap();
        let _hi = r.varint().unwrap();
    }
    let covered_times_end = r.pos();

    let pending_seqs_start = r.pos();
    let pend_seq_n = r.uvarint().unwrap() as usize;
    for _ in 0..pend_seq_n {
        let _s = r.uvarint().unwrap();
        let _e = r.uvarint().unwrap();
    }
    let pending_seqs_end = r.pos();

    let pending_times_start = r.pos();
    let pend_time_n = r.uvarint().unwrap() as usize;
    for _ in 0..pend_time_n {
        let _lo = r.varint().unwrap();
        let _hi = r.varint().unwrap();
    }
    let pending_times_end = r.pos();

    TabletHeaderFieldSpans {
        lineage_base_seq,
        lineage_spans: (lineage_start, lineage_end),
        covered_seqs: (covered_seqs_start, covered_seqs_end),
        covered_times: (covered_times_start, covered_times_end),
        pending_seqs: (pending_seqs_start, pending_seqs_end),
        pending_times: (pending_times_start, pending_times_end),
    }
}

fn splice_slice(raw: &[u8], span: (usize, usize), replacement: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(span.0 + replacement.len() + (raw.len() - span.1));
    out.extend_from_slice(&raw[..span.0]);
    out.extend_from_slice(replacement);
    out.extend_from_slice(&raw[span.1..]);
    out
}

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

fn read_manifest_raw(fs: &CrashFs, dir: &Path) -> Vec<u8> {
    let file = fs.open(&dir.join(MANIFEST_FILENAME), Open::READ).unwrap();
    let len = file.metadata().unwrap().len as usize;
    let mut bytes = vec![0u8; len];
    read_exact_at(&file, &mut bytes, 0).unwrap();
    bytes
}

#[test]
fn v2_publish_rejects_pending_time_seq_and_lineage_overflow_preserving_prior_root() {
    let (fs, dir) = large_dir();
    let slots = SlotRange::new(0, 127).unwrap();

    let mut gen1 = base_snapshot(
        1,
        base_fence(TabletSeq(1), Epoch(1)),
        CoverageManifest::new_full(ScopeGroupId::SHARED, BOUNDS_TABLET, slots, Epoch(1)),
    );
    gen1.active_wal_segment_seq = 2;
    gen1.closed_wal_segments = vec![ClosedWalSegmentMeta {
        span: WalSegmentSpan {
            segment_seq: 1,
            per_tablet_max_seq: BTreeMap::from([(BOUNDS_TABLET, TabletSeq(1))]),
        },
        max_node_lsn: 10,
    }];
    let pub1 = publish_manifest_v2(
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

    let assert_v2_rejected_if_reached =
        |label: &str,
         prior: &CatalogRoot,
         expected_snap: &NodeManifestSnapshot,
         bad: &NodeManifestSnapshot| {
            let res = publish_manifest_v2(&fs, dir, bad, Some(prior), [], &[], 1);
            if res.is_ok() {
                let reopen_err = read_manifest_generation(&fs, dir).err().unwrap();
                panic!(
                "write/read asymmetry ({label}): V2 published out-of-bounds snapshot but reopen failed with {reopen_err:?}"
            );
            }
            assert!(
                matches!(res, Err(ContractError::InvalidArgument(_))),
                "{label}: expected InvalidArgument from V2 publish, got {:?}",
                res.err()
            );
            let recovered = read_manifest_generation(&fs, dir).unwrap().unwrap();
            assert_eq!(
                recovered.snapshot, *expected_snap,
                "{label}: prior V2 root must remain intact"
            );
        };

    // Stage 1 (early type-contract interception): CoverageManifest and LineageHistory
    // enforce <= 2^20 on private fields in every public constructor/mutator, so > 2^20
    // cannot legally reach publish_manifest_v2. Verify exact 2^20 publishes and reopens
    // cleanly under HWTBMAN2, and that 2^20 + 1 is rejected early with InvalidArgument
    // without mutating in-memory state, on-disk MANIFEST bytes, or catalog packs.

    // 1. pending_time_ranges: exact 2^20 succeeds under V2; 2^20 + 1 rejected early.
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
    assert_eq!(cov_time.pending_time_ranges().len(), READER_RANGE_LIMIT);

    let mut gen2 = base_snapshot(2, base_fence(TabletSeq(1), Epoch(1)), cov_time.clone());
    gen2.active_wal_segment_seq = 2;
    gen2.closed_wal_segments = gen1.closed_wal_segments.clone();
    let pub2 = publish_manifest_v2(&fs, dir, &gen2, Some(&pub1.catalog), [], &[], 1).unwrap();
    assert_eq!(&read_manifest_raw(&fs, dir)[..8], b"HWTBMAN2");
    let reopened2 = read_manifest_generation(&fs, dir).unwrap().unwrap();
    assert!(reopened2.catalog.is_some());
    assert_eq!(reopened2.snapshot, gen2);
    assert_eq!(
        reopened2.snapshot.tablets[0]
            .coverage
            .pending_time_ranges()
            .len(),
        READER_RANGE_LIMIT
    );

    let dir_before_time = dir_file_snapshot(&fs, dir);
    let cov_time_before = cov_time.clone();
    let overflow_ts = (2 * READER_RANGE_LIMIT) as i64;
    match cov_time.install_backfill_window(TimeRange::inclusive(overflow_ts, overflow_ts).unwrap())
    {
        Err(err) => {
            assert_eq!(
                err,
                ContractError::InvalidArgument(
                    "CoverageManifest pending_time_ranges count exceeds manifest limit"
                ),
                "pending_time_ranges > 2^20: expected exact early InvalidArgument"
            );
            assert_eq!(
                cov_time, cov_time_before,
                "rejected pending_time_ranges split must not mutate or coarsen CoverageManifest"
            );
        }
        Ok(()) => {
            let bad = base_snapshot(3, base_fence(TabletSeq(1), Epoch(1)), cov_time);
            assert_v2_rejected_if_reached(
                "V2 pending_time_ranges > 2^20",
                &pub2.catalog,
                &gen2,
                &bad,
            );
            panic!(
                "type-contract regression: install_backfill_window permitted > 2^20 pending_time_ranges"
            );
        }
    }
    assert_eq!(dir_file_snapshot(&fs, dir), dir_before_time);
    assert_eq!(
        read_manifest_generation(&fs, dir)
            .unwrap()
            .unwrap()
            .snapshot,
        gen2
    );

    // 2. pending_seq_ranges: exact 2^20 succeeds under V2; 2^20 + 1 rejected early.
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
    assert_eq!(cov_seq.pending_seq_ranges().len(), READER_RANGE_LIMIT);
    assert_eq!(cov_seq.covered_seqs().len(), READER_RANGE_LIMIT - 1);

    let mut gen3 = base_snapshot(3, base_fence(cut, Epoch(1)), cov_seq.clone());
    gen3.active_wal_segment_seq = 2;
    gen3.closed_wal_segments = gen1.closed_wal_segments.clone();
    let pub3 = publish_manifest_v2(&fs, dir, &gen3, Some(&pub2.catalog), [], &[], 1).unwrap();
    assert_eq!(&read_manifest_raw(&fs, dir)[..8], b"HWTBMAN2");
    let reopened3 = read_manifest_generation(&fs, dir).unwrap().unwrap();
    assert!(reopened3.catalog.is_some());
    assert_eq!(reopened3.snapshot, gen3);
    assert_eq!(
        reopened3.snapshot.tablets[0]
            .coverage
            .pending_seq_ranges()
            .len(),
        READER_RANGE_LIMIT
    );

    let dir_before_seq = dir_file_snapshot(&fs, dir);
    let cov_seq_before = cov_seq.clone();
    match cov_seq.record_committed_write(
        SeqRange::single(TabletSeq((2 * READER_RANGE_LIMIT) as u64)).unwrap(),
        None,
    ) {
        Err(err) => {
            assert_eq!(
                err,
                ContractError::InvalidArgument(
                    "CoverageManifest SeqRange count exceeds manifest limit"
                ),
                "pending_seq_ranges > 2^20: expected exact early InvalidArgument"
            );
            assert_eq!(
                cov_seq, cov_seq_before,
                "rejected pending_seq_ranges split must not mutate CoverageManifest"
            );
        }
        Ok(()) => {
            let bad = base_snapshot(4, base_fence(cut, Epoch(1)), cov_seq);
            assert_v2_rejected_if_reached(
                "V2 pending_seq_ranges > 2^20",
                &pub3.catalog,
                &gen3,
                &bad,
            );
            panic!(
                "type-contract regression: record_committed_write permitted > 2^20 pending_seq_ranges"
            );
        }
    }
    assert_eq!(dir_file_snapshot(&fs, dir), dir_before_seq);
    assert_eq!(
        read_manifest_generation(&fs, dir)
            .unwrap()
            .unwrap()
            .snapshot,
        gen3
    );

    // 3. fence.lineage spans: exact 2^20 succeeds under V2; 2^20 + 1 rejected early via
    //    both LineageHistory::from_spans and LineageHistory::record_seq.
    let exact_spans: Vec<EpochSeqSpan> = (1..=READER_RANGE_LIMIT as u64)
        .map(|i| EpochSeqSpan::new(Epoch(i), TabletSeq(i), TabletSeq(i)).unwrap())
        .collect();
    let mut lineage_exact = LineageHistory::from_spans(TabletSeq::ZERO, exact_spans).unwrap();
    assert_eq!(lineage_exact.spans().len(), READER_RANGE_LIMIT);

    let mut fence4 = base_fence(
        TabletSeq(READER_RANGE_LIMIT as u64),
        Epoch(READER_RANGE_LIMIT as u64),
    );
    fence4.lineage = lineage_exact.clone();
    let mut gen4 = base_snapshot(
        4,
        fence4,
        CoverageManifest::new_full(
            ScopeGroupId::SHARED,
            BOUNDS_TABLET,
            slots,
            Epoch(READER_RANGE_LIMIT as u64),
        ),
    );
    gen4.active_wal_segment_seq = 2;
    gen4.closed_wal_segments = gen1.closed_wal_segments.clone();
    let pub4 = publish_manifest_v2(&fs, dir, &gen4, Some(&pub3.catalog), [], &[], 1).unwrap();
    assert_eq!(&read_manifest_raw(&fs, dir)[..8], b"HWTBMAN2");
    let reopened4 = read_manifest_generation(&fs, dir).unwrap().unwrap();
    assert!(reopened4.catalog.is_some());
    assert_eq!(reopened4.snapshot, gen4);
    assert_eq!(
        reopened4.snapshot.tablets[0].fence.lineage.spans().len(),
        READER_RANGE_LIMIT
    );

    let dir_before_lineage = dir_file_snapshot(&fs, dir);

    let overflow_spans: Vec<EpochSeqSpan> = (1..=(READER_RANGE_LIMIT + 1) as u64)
        .map(|i| EpochSeqSpan::new(Epoch(i), TabletSeq(i), TabletSeq(i)).unwrap())
        .collect();
    match LineageHistory::from_spans(TabletSeq::ZERO, overflow_spans) {
        Err(err) => {
            assert_eq!(
                err,
                ContractError::InvalidArgument("LineageHistory span count exceeds manifest limit"),
                "LineageHistory::from_spans > 2^20: expected exact early InvalidArgument"
            );
        }
        Ok(lineage) => {
            let mut fence = base_fence(
                TabletSeq((READER_RANGE_LIMIT + 1) as u64),
                Epoch((READER_RANGE_LIMIT + 1) as u64),
            );
            fence.lineage = lineage;
            let bad = base_snapshot(
                5,
                fence,
                CoverageManifest::new_full(
                    ScopeGroupId::SHARED,
                    BOUNDS_TABLET,
                    slots,
                    Epoch((READER_RANGE_LIMIT + 1) as u64),
                ),
            );
            assert_v2_rejected_if_reached(
                "V2 fence.lineage spans > 2^20",
                &pub4.catalog,
                &gen4,
                &bad,
            );
            panic!("type-contract regression: LineageHistory::from_spans permitted > 2^20 spans");
        }
    }

    let lineage_before_record = lineage_exact.clone();
    match lineage_exact.record_seq(
        Epoch((READER_RANGE_LIMIT + 1) as u64),
        TabletSeq((READER_RANGE_LIMIT + 1) as u64),
    ) {
        Err(err) => {
            assert_eq!(
                err,
                ContractError::InvalidArgument("LineageHistory span count exceeds manifest limit"),
                "LineageHistory::record_seq > 2^20: expected exact early InvalidArgument"
            );
            assert_eq!(
                lineage_exact, lineage_before_record,
                "rejected record_seq must not mutate LineageHistory"
            );
        }
        Ok(()) => {
            panic!("type-contract regression: LineageHistory::record_seq permitted > 2^20 spans");
        }
    }

    assert_eq!(dir_file_snapshot(&fs, dir), dir_before_lineage);
    assert_eq!(
        read_manifest_generation(&fs, dir)
            .unwrap()
            .unwrap()
            .snapshot,
        gen4
    );
}

#[test]
fn v2_publish_propagated_bounds_rejections_preserve_prior_root_and_packs() {
    // Stage 2 (real propagation to publish_manifest_v2 on a real populated HWTBMAN2 pool):
    // Build a real PersistentTabletPool with HWTBMAN2 root, data/metadata packs, L0 part,
    // and cross-cut WAL sample. Every propagated bounds rejection must return the EXACT
    // expected InvalidArgument reason (no error masking), leave EVERY file in /pool
    // (MANIFEST, old packs, L0 part, WAL) byte-for-byte unchanged, and preserve pointwise
    // sample readback on reopen.
    let fixture = build_real_v2_pool_fixture(false);
    let fs = &fixture.fs;
    let dir = fixture.dir;
    let slots = SlotRange::new(0, 127).unwrap();

    let loaded = read_manifest_generation(fs, dir).unwrap().unwrap();
    assert_eq!(&read_manifest_raw(fs, dir)[..8], b"HWTBMAN2");
    let prior_catalog = loaded.catalog.expect("fixture must use V2 catalog");
    let base_snap = loaded.snapshot;
    assert_eq!(base_snap.tablets.len(), 1);
    assert!(!base_snap.tablets[0].l0_parts.is_empty());
    let next_gen = base_snap.manifest_seq + 1;
    let next_lsn = base_snap.manifest_node_lsn;

    let dir_before = dir_file_snapshot(fs, dir);
    assert!(
        dir_before
            .keys()
            .any(|k| k.starts_with("catalog-") && k.ends_with(".hwc")),
        "fixture must contain real catalog packs"
    );
    assert!(
        dir_before.keys().any(|k| k.starts_with("wal-")),
        "fixture must contain real WAL file"
    );

    let mut propagated_rejections = 0usize;
    let mut assert_publish_rejected_exact =
        |label: &str,
         bad: &NodeManifestSnapshot,
         updates: Vec<(TabletId, CatalogEdit<'_>)>,
         expected_msg: &'static str| {
            let res = publish_manifest_v2(fs, dir, bad, Some(&prior_catalog), updates, &[], 1);
            assert_eq!(
                res.err(),
                Some(ContractError::InvalidArgument(expected_msg)),
                "{label}: unexpected error from publish_manifest_v2"
            );
            propagated_rejections += 1;
            assert_eq!(
                dir_file_snapshot(fs, dir),
                dir_before,
                "{label}: MANIFEST, old packs, L0 parts, and WAL must remain byte-for-byte unchanged"
            );
            let recovered = read_manifest_generation(fs, dir).unwrap().unwrap();
            assert_eq!(recovered.snapshot, base_snap);
            assert_pool_reopens_pointwise(&fixture, fs);
        };

    // 1. fence committed_seq > durable_seq
    let mut bad_committed = base_snap.clone();
    bad_committed.manifest_seq = next_gen;
    bad_committed.manifest_node_lsn = next_lsn;
    bad_committed.tablets[0].fence.committed_seq =
        TabletSeq(bad_committed.tablets[0].fence.durable_seq.0 + 5);
    assert_publish_rejected_exact(
        "V2 fence committed_seq > durable_seq",
        &bad_committed,
        Vec::new(),
        "manifest fence committed_seq or checkpoint_cut_seq exceeds durable_seq",
    );

    // 2. fence max_local_by_slot count > 4096 (MAX_FENCE_SLOTS)
    let mut bad_slots = base_snap.clone();
    bad_slots.manifest_seq = next_gen;
    bad_slots.manifest_node_lsn = next_lsn;
    bad_slots.tablets[0].fence.max_local_by_slot = (0..=4096u16).map(|s| (SlotId(s), 1)).collect();
    assert_publish_rejected_exact(
        "V2 fence max_local_by_slot > 4096",
        &bad_slots,
        Vec::new(),
        "manifest fence max_local_by_slot exceeds decoder limit",
    );

    // 3. closed WAL per_tablet_max_seq > 2^16 (MAX_WAL_TABLETS)
    let mut bad_wal_tablets = base_snap.clone();
    bad_wal_tablets.manifest_seq = next_gen;
    bad_wal_tablets.manifest_node_lsn = next_lsn;
    bad_wal_tablets.active_wal_segment_seq = 2;
    bad_wal_tablets.closed_wal_segments = vec![ClosedWalSegmentMeta {
        span: WalSegmentSpan {
            segment_seq: 1,
            per_tablet_max_seq: (1..=((1u64 << 16) + 1))
                .map(|id| (TabletId(id), TabletSeq(1)))
                .collect(),
        },
        max_node_lsn: 10,
    }];
    assert_publish_rejected_exact(
        "V2 closed WAL per_tablet_max_seq > 2^16",
        &bad_wal_tablets,
        Vec::new(),
        "invalid closed WAL span for V2",
    );

    let build_multi_tablet_snap = |count: u64| -> NodeManifestSnapshot {
        let mut s = base_snap.clone();
        s.manifest_seq = next_gen;
        s.manifest_node_lsn = next_lsn;
        s.tablets.reserve((count - 1) as usize);
        for id in 2..=count {
            let tid = TabletId(id);
            s.tablets.push(TabletManifestEntry {
                scope_group: ScopeGroupId::SHARED,
                fence: TabletFenceState::new(tid, slots, Epoch(1), TabletRole::Primary).unwrap(),
                coverage: CoverageManifest::new_full(ScopeGroupId::SHARED, tid, slots, Epoch(1)),
                series_defs: Vec::new(),
                retry_ledger_entries: Vec::new(),
                l0_parts: Vec::new(),
                l1_parts: Vec::new(),
            });
        }
        s
    };

    // Control A: 2 tablets (<= 65536) WITHOUT Replace hits the distinct replacement error,
    // demonstrating why tablet-count overflow tests must supply Replace + assert exact reason.
    let snap2_no_replace = build_multi_tablet_snap(2);
    assert_eq!(
        publish_manifest_v2(
            fs,
            dir,
            &snap2_no_replace,
            Some(&prior_catalog),
            Vec::new(),
            &[],
            1
        )
        .err(),
        Some(ContractError::InvalidArgument(
            "V2 new tablet requires explicit replacement"
        ))
    );
    assert_eq!(dir_file_snapshot(fs, dir), dir_before);

    // 4. tablet count == 65,537 (> MAX_TABLETS = 2^16) WITH explicit Replace for all 2..=65537:
    //    cannot be masked by missing-Replace; must hit MAX_TABLETS header check directly.
    let over_count = (1u64 << 16) + 1;
    let bad_tablets = build_multi_tablet_snap(over_count);
    let replace_over: Vec<(TabletId, CatalogEdit<'_>)> = (2..=over_count)
        .map(|id| {
            (
                TabletId(id),
                CatalogEdit::Replace(Box::new(std::iter::empty())),
            )
        })
        .collect();
    assert_publish_rejected_exact(
        "V2 tablet count > 2^16 (with Replace supplied)",
        &bad_tablets,
        replace_over,
        "invalid catalog snapshot header",
    );

    assert_eq!(propagated_rejections, 4);

    // Control B (exact boundary MAX_TABLETS = 65,536 WITH Replace) on an isolated copy:
    // confirms all other preconditions are valid, so removing MAX_TABLETS would allow 65,537.
    let exact_fs = clone_crash_dir(fs, dir);
    let exact_count = 1u64 << 16;
    let exact_tablets = build_multi_tablet_snap(exact_count);
    let replace_exact: Vec<(TabletId, CatalogEdit<'_>)> = (2..=exact_count)
        .map(|id| {
            (
                TabletId(id),
                CatalogEdit::Replace(Box::new(std::iter::empty())),
            )
        })
        .collect();
    publish_manifest_v2(
        &exact_fs,
        dir,
        &exact_tablets,
        Some(&prior_catalog),
        replace_exact,
        &[],
        1,
    )
    .expect("exact MAX_TABLETS=65536 with Replace must publish cleanly");
    let reopened_exact = read_manifest_generation(&exact_fs, dir).unwrap().unwrap();
    assert_eq!(reopened_exact.snapshot.tablets.len(), exact_count as usize);
    assert_pool_reopens_pointwise(&fixture, &exact_fs);
}

#[test]
fn v2_decode_accepts_exact_2p20_and_rejects_2p20_plus_1_pending_time_seq_and_lineage() {
    // Verify the REAL HWTBMAN2 on-disk decode path for all three 2^20 / 2^20 + 1 bounds
    // on independent temporary copies of genuine HWTBMAN2 pools, keeping root/frame CRCs
    // valid, raw frame <= 64 MiB, and encoding ALL N or N+1 entries (no truncation).
    let encode_lineage_spans = |base_seq: u64, count: usize| -> Vec<u8> {
        let mut out = Vec::with_capacity(count * 12 + 16);
        put_uvarint(&mut out, count as u64);
        for i in 1..=count as u64 {
            let seq = base_seq + i;
            put_uvarint(&mut out, i); // strictly increasing non-zero epoch
            put_uvarint(&mut out, seq); // contiguous start_seq = base_seq + i
            put_uvarint(&mut out, seq); // end_seq
        }
        out
    };
    let encode_disjoint_seq_ranges = |count: usize, start_seq: u64| -> Vec<u8> {
        let mut out = Vec::with_capacity(count * 8 + 16);
        put_uvarint(&mut out, count as u64);
        for k in 0..count as u64 {
            let s = start_seq + k * 2;
            put_uvarint(&mut out, s);
            put_uvarint(&mut out, s);
        }
        out
    };
    let encode_disjoint_time_ranges = |count: usize| -> Vec<u8> {
        let mut out = Vec::with_capacity(count * 8 + 16);
        put_uvarint(&mut out, count as u64);
        for k in 0..count as i64 {
            let ts = 1 + k * 2;
            put_varint(&mut out, ts);
            put_varint(&mut out, ts);
        }
        out
    };
    let encode_single_time_range = |lo: i64, hi: i64| -> Vec<u8> {
        let mut out = Vec::with_capacity(32);
        put_uvarint(&mut out, 1);
        put_varint(&mut out, lo);
        put_varint(&mut out, hi);
        out
    };

    // 1. fence.lineage spans: exact 2^20 decodes Ok; 2^20 + 1 fails with exact bounds error.
    {
        let fixture = build_real_v2_pool_fixture(false);
        let base_dir_bytes = dir_file_snapshot(&fixture.fs, fixture.dir);

        // Exact N = 2^20 control
        let ok_fs = clone_crash_dir(&fixture.fs, fixture.dir);
        rewrite_v2_first_tablet_header_valid_crcs(&ok_fs, fixture.dir, |raw| {
            let spans = locate_tablet_header_field_spans(raw);
            let encoded = encode_lineage_spans(spans.lineage_base_seq, READER_RANGE_LIMIT);
            splice_slice(raw, spans.lineage_spans, &encoded)
        });
        let decoded = read_manifest_generation(&ok_fs, fixture.dir)
            .unwrap()
            .unwrap();
        assert!(decoded.catalog.is_some());
        assert_eq!(
            decoded.snapshot.tablets[0].fence.lineage.spans().len(),
            READER_RANGE_LIMIT
        );

        // Overflow N + 1 = 2^20 + 1 (valid CRCs, full payload, < 64 MiB)
        let bad_fs = clone_crash_dir(&fixture.fs, fixture.dir);
        rewrite_v2_first_tablet_header_valid_crcs(&bad_fs, fixture.dir, |raw| {
            let spans = locate_tablet_header_field_spans(raw);
            let encoded = encode_lineage_spans(spans.lineage_base_seq, READER_RANGE_LIMIT + 1);
            splice_slice(raw, spans.lineage_spans, &encoded)
        });
        assert_eq!(
            read_manifest_generation(&bad_fs, fixture.dir).err(),
            Some(ContractError::CorruptFormat(
                "lineage span_count out of bounds"
            ))
        );
        assert_eq!(
            PersistentTabletPool::open(
                bad_fs,
                fixture.dir,
                Arc::clone(&fixture.clock),
                TabletPoolConfig::default(),
            )
            .err(),
            Some(ContractError::CorruptFormat(
                "lineage span_count out of bounds"
            ))
        );

        assert_eq!(dir_file_snapshot(&fixture.fs, fixture.dir), base_dir_bytes);
        assert_pool_reopens_pointwise(&fixture, &fixture.fs);
    }

    // 2 & 3. pending_seq_ranges and pending_time_ranges on backfilling secondary HWTBMAN2 fixture.
    {
        let fixture = build_real_v2_pool_fixture(true);
        let base_dir_bytes = dir_file_snapshot(&fixture.fs, fixture.dir);

        // 2a. pending_seq_ranges exact N = 2^20 control (covered_seqs = N-1 even seqs)
        let ok_seq_fs = clone_crash_dir(&fixture.fs, fixture.dir);
        rewrite_v2_first_tablet_header_valid_crcs(&ok_seq_fs, fixture.dir, |raw| {
            let spans = locate_tablet_header_field_spans(raw);
            let cov_enc = encode_disjoint_seq_ranges(READER_RANGE_LIMIT - 1, 2);
            let pend_enc = encode_disjoint_seq_ranges(READER_RANGE_LIMIT, 1);
            // Splice right-to-left so earlier offsets stay valid.
            let step1 = splice_slice(raw, spans.pending_seqs, &pend_enc);
            splice_slice(&step1, spans.covered_seqs, &cov_enc)
        });
        let decoded_seq = read_manifest_generation(&ok_seq_fs, fixture.dir)
            .unwrap()
            .unwrap();
        assert!(decoded_seq.catalog.is_some());
        assert_eq!(
            decoded_seq.snapshot.tablets[0]
                .coverage
                .pending_seq_ranges()
                .len(),
            READER_RANGE_LIMIT
        );

        // 2b. pending_seq_ranges overflow N + 1 = 2^20 + 1
        let bad_seq_fs = clone_crash_dir(&fixture.fs, fixture.dir);
        rewrite_v2_first_tablet_header_valid_crcs(&bad_seq_fs, fixture.dir, |raw| {
            let spans = locate_tablet_header_field_spans(raw);
            let pend_enc = encode_disjoint_seq_ranges(READER_RANGE_LIMIT + 1, 1);
            splice_slice(raw, spans.pending_seqs, &pend_enc)
        });
        assert_eq!(
            read_manifest_generation(&bad_seq_fs, fixture.dir).err(),
            Some(ContractError::CorruptFormat("SeqRange count out of bounds"))
        );
        assert_eq!(
            PersistentTabletPool::open(
                bad_seq_fs,
                fixture.dir,
                Arc::clone(&fixture.clock),
                TabletPoolConfig::default(),
            )
            .err(),
            Some(ContractError::CorruptFormat("SeqRange count out of bounds"))
        );

        // 3a. pending_time_ranges exact N = 2^20 control (covered_time_ranges covers all interior holes)
        let ok_time_fs = clone_crash_dir(&fixture.fs, fixture.dir);
        rewrite_v2_first_tablet_header_valid_crcs(&ok_time_fs, fixture.dir, |raw| {
            let spans = locate_tablet_header_field_spans(raw);
            let pend_enc = encode_disjoint_time_ranges(READER_RANGE_LIMIT);
            let cov_time_enc = encode_single_time_range(1, (2 * READER_RANGE_LIMIT - 1) as i64);
            // Splice right-to-left so earlier offsets stay valid.
            let step1 = splice_slice(raw, spans.pending_times, &pend_enc);
            splice_slice(&step1, spans.covered_times, &cov_time_enc)
        });
        let decoded_time = read_manifest_generation(&ok_time_fs, fixture.dir)
            .unwrap()
            .unwrap();
        assert!(decoded_time.catalog.is_some());
        assert_eq!(
            decoded_time.snapshot.tablets[0]
                .coverage
                .pending_time_ranges()
                .len(),
            READER_RANGE_LIMIT
        );

        // 3b. pending_time_ranges overflow N + 1 = 2^20 + 1 (ALL N+1 varint pairs encoded;
        //     excludes "truncated TimeRange list" and root/frame CRC mismatch false positives)
        let bad_time_fs = clone_crash_dir(&fixture.fs, fixture.dir);
        rewrite_v2_first_tablet_header_valid_crcs(&bad_time_fs, fixture.dir, |raw| {
            let spans = locate_tablet_header_field_spans(raw);
            let pend_enc = encode_disjoint_time_ranges(READER_RANGE_LIMIT + 1);
            splice_slice(raw, spans.pending_times, &pend_enc)
        });
        assert_eq!(
            read_manifest_generation(&bad_time_fs, fixture.dir).err(),
            Some(ContractError::CorruptFormat(
                "TimeRange count out of bounds"
            ))
        );
        assert_eq!(
            PersistentTabletPool::open(
                bad_time_fs,
                fixture.dir,
                Arc::clone(&fixture.clock),
                TabletPoolConfig::default(),
            )
            .err(),
            Some(ContractError::CorruptFormat(
                "TimeRange count out of bounds"
            ))
        );

        assert_eq!(dir_file_snapshot(&fixture.fs, fixture.dir), base_dir_bytes);
        assert_pool_reopens_pointwise(&fixture, &fixture.fs);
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

    let dir_before_64m = dir_file_snapshot(&fs, dir);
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
    assert_eq!(
        res.err(),
        Some(ContractError::InvalidArgument(
            "V2 tablet metadata frame exceeds 64 MiB limit"
        )),
        "V2 publish must reject > 64 MiB tablet metadata frame with exact reason"
    );
    assert_eq!(
        dir_file_snapshot(&fs, dir),
        dir_before_64m,
        "pre-publish validation must reject > 64 MiB tablet frame before creating gen-2 packs or modifying MANIFEST"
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
