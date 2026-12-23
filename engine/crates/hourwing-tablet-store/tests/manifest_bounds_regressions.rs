// SPDX-License-Identifier: Apache-2.0
//! Regression tests for HWTBMAN1/HWTBMAN2 manifest count and frame bounds:
//! 1. Real HWTBMAN2 metadata pack compatibility for legacy covered_time_ranges > 2^20
//!    (2^20 - 1, 2^20, 2^20 + 1, 2,099,983, and 5,483,989) with valid roots, CRCs,
//!    L0 parts, and cross-cut WAL records.
//! 2. Write/read asymmetry red-first counterexamples for fragmented pending_time_ranges,
//!    SeqRange lists, fence lineage spans, V1 inline counts, and backfill slice installs.
//! 3. Fail-closed corruption controls (truncation, reverse order, adjacency, forged
//!    counts, root/frame CRC mismatches, and > 64 MiB raw frames).

use hourwing_encoding::varint::{put_uvarint, put_varint, Reader};
use hourwing_faultfs::{read_exact_at, write_all_at, CrashFs, CrashLimits, File, Fs, Open};
use hourwing_tablet_contract::{
    CanonicalLabel, CommittedReadView, ContractError, CoverageCheck, CoverageManifest, Epoch,
    EpochSeqSpan, L0PartMeta, L0ScopeSection, LineageHistory, LogicalSliceSelector, NodeId,
    NodeReplicateBatch, NodeWriteBatch, OriginSeq, ReadWatermark, SampleValue, ScopeGroupId,
    ScopeId, SeqRange, SeriesDef, SeriesId, SeriesIdBitmap, SeriesTimeBounds, SeriesTimeIndex,
    SimClock, SimStepEngine, SlotId, SlotRange, SubBatchId, TabletFenceState, TabletId,
    TabletRegistration, TabletReplicateFrame, TabletRole, TabletSeq, TabletStorageEngine,
    TabletWriteSubBatch, TimeRange, TimedSample, WalSegmentSpan, L0_PART_MAGIC,
};
use hourwing_tablet_store::codec::{
    compress_framed_block, decompress_framed_block, MAX_DECOMPRESSED_META_BYTES,
};
use hourwing_tablet_store::manifest::decode_coverage_manifest;
use hourwing_tablet_store::{
    publish_manifest_ordered, read_manifest_if_present, ClosedWalSegmentMeta, NodeManifestSnapshot,
    PersistentTabletPool, TabletManifestEntry, TabletPoolConfig, MANIFEST_FILENAME,
};
use std::collections::BTreeMap;
use std::path::Path;
use std::sync::Arc;

type Pool = PersistentTabletPool<CrashFs, SimClock>;

const ROOT: &str = "/pool";
const TABLET: TabletId = TabletId(1);
const GROUP: ScopeGroupId = ScopeGroupId::SHARED;
const EPOCH: Epoch = Epoch(1);
const SCOPE: ScopeId = ScopeId(2);
const READER_RANGE_LIMIT: usize = 1 << 20;
const V1_SMALL_COUNT_LIMIT: usize = 1 << 16;
const CAT_HEADER_LEN: usize = 53;

fn slots() -> SlotRange {
    SlotRange::new(0, 127).unwrap()
}

fn large_crash_fs() -> CrashFs {
    let fs = CrashFs::new();
    fs.set_limits(CrashLimits {
        max_file_bytes: 128 << 20,
        max_total_bytes: 512 << 20,
        max_nodes: 2048,
    });
    fs
}

fn open_pool(fs: &CrashFs, clock: Arc<SimClock>) -> Result<Pool, ContractError> {
    PersistentTabletPool::open(fs.clone(), ROOT, clock, TabletPoolConfig::default())
}

fn read_all(fs: &CrashFs, path: &Path) -> Vec<u8> {
    let file = fs.open(path, Open::READ).unwrap();
    let len = file.metadata().unwrap().len as usize;
    let mut bytes = vec![0u8; len];
    read_exact_at(&file, &mut bytes, 0).unwrap();
    bytes
}

fn overwrite_synced(fs: &CrashFs, path: &Path, bytes: &[u8]) {
    let file = fs.open(path, Open::RW).unwrap();
    file.set_len(0).unwrap();
    write_all_at(&file, bytes, 0).unwrap();
    file.sync_all().unwrap();
}

fn metadata_pack_info(manifest: &[u8]) -> (u64, u64, u64, usize, usize) {
    assert!(manifest.len() >= 68, "HWTBMAN2 manifest too short");
    assert_eq!(&manifest[..8], b"HWTBMAN2");
    let tablet_roots = u32::from_le_bytes(manifest[24..28].try_into().unwrap()) as usize;
    let pack_count = u32::from_le_bytes(manifest[28..32].try_into().unwrap()) as usize;
    let generation = u64::from_le_bytes(manifest[32..40].try_into().unwrap());
    let ord = u64::from_le_bytes(manifest[40..48].try_into().unwrap());
    let offset = u64::from_le_bytes(manifest[48..56].try_into().unwrap());
    let len = u64::from_le_bytes(manifest[56..64].try_into().unwrap());
    assert_eq!(offset, 0);
    (generation, ord, len, tablet_roots, pack_count)
}

fn pack_filename(generation: u64, ord: u64) -> String {
    format!("catalog-{generation:016x}-{ord:016x}.hwc")
}

/// Replaces the first tablet metadata header frame inside a real HWTBMAN2 metadata pack
/// and updates both the dedicated pack length and root CRC32C in MANIFEST.
fn rewrite_v2_first_tablet_frame(
    fs: &CrashFs,
    dir: &Path,
    reencode_frame: impl FnOnce(&[u8]) -> Vec<u8>,
) {
    let manifest_path = dir.join(MANIFEST_FILENAME);
    let mut manifest = read_all(fs, &manifest_path);
    let (generation, ord, meta_len, tablet_roots, pack_count) = metadata_pack_info(&manifest);
    let pack_path = dir.join(pack_filename(generation, ord));
    let pack = read_all(fs, &pack_path);
    assert_eq!(pack.len() as u64, meta_len);
    assert_eq!(&pack[..8], b"HWMCAT02");

    // Split length-prefixed frames starting right after the 53-byte HWMCAT02 object header.
    let mut frames: Vec<&[u8]> = Vec::new();
    let mut pos = CAT_HEADER_LEN;
    while pos < pack.len() {
        let len = u32::from_le_bytes(pack[pos..pos + 4].try_into().unwrap()) as usize;
        pos += 4;
        frames.push(&pack[pos..pos + len]);
        pos += len;
    }
    assert_eq!(pos, pack.len());
    assert!(frames.len() >= 2);

    // Frame 0 is the node header: next_part_id, active_wal, saved_at, closed_wal_count, tablet_count.
    let node_raw = decompress_framed_block(frames[0]).unwrap();
    let mut r = Reader::new(&node_raw);
    let _next_part_id = r.uvarint().unwrap();
    let _active_wal = r.uvarint().unwrap();
    let _saved_at = r.uvarint().unwrap();
    let closed_wal_count = r.uvarint().unwrap() as usize;
    let tablet_count = r.uvarint().unwrap() as usize;
    assert_eq!(tablet_count, 1);
    assert!(r.is_empty());

    let tablet_frame_idx = 1 + closed_wal_count;
    let tablet_raw = decompress_framed_block(frames[tablet_frame_idx]).unwrap();
    let replacement_framed = reencode_frame(&tablet_raw);

    let mut rebuilt = Vec::with_capacity(pack.len().max(replacement_framed.len() + 256));
    rebuilt.extend_from_slice(&pack[..CAT_HEADER_LEN]);
    for (idx, frame) in frames.iter().enumerate() {
        let body = if idx == tablet_frame_idx {
            replacement_framed.as_slice()
        } else {
            *frame
        };
        rebuilt.extend_from_slice(&(body.len() as u32).to_le_bytes());
        rebuilt.extend_from_slice(body);
    }
    let new_len = rebuilt.len() as u64;
    overwrite_synced(fs, &pack_path, &rebuilt);

    // Update metadata.len and the matching pack descriptor length, then recompute root CRC.
    manifest[56..64].copy_from_slice(&new_len.to_le_bytes());
    let packs_base = 64 + tablet_roots * 40;
    let mut updated_pack = false;
    for idx in 0..pack_count {
        let entry = packs_base + idx * 32;
        let pgen = u64::from_le_bytes(manifest[entry..entry + 8].try_into().unwrap());
        let pord = u64::from_le_bytes(manifest[entry + 8..entry + 16].try_into().unwrap());
        if pgen == generation && pord == ord {
            manifest[entry + 16..entry + 24].copy_from_slice(&new_len.to_le_bytes());
            updated_pack = true;
            break;
        }
    }
    assert!(
        updated_pack,
        "metadata pack entry not found in HWTBMAN2 root"
    );
    let content_end = manifest.len() - 4;
    let crc = crc32c::crc32c(&manifest[..content_end]);
    manifest[content_end..].copy_from_slice(&crc.to_le_bytes());
    overwrite_synced(fs, &manifest_path, &manifest);
}

fn skip_fence_state(r: &mut Reader<'_>) {
    let _tablet_id = r.uvarint().unwrap();
    let _slot_range = r.bytes(4).unwrap();
    let _fenced_epoch = r.uvarint().unwrap();
    let _installed_epoch = r.uvarint().unwrap();
    let role_tag = r.u8().unwrap();
    if role_tag & 0x80 != 0 {
        let _cut = r.uvarint().unwrap();
        let _digest = r.bytes(32).unwrap();
    }
    let _durable_seq = r.uvarint().unwrap();
    let _committed_seq = r.uvarint().unwrap();
    let _checkpoint_cut_seq = r.uvarint().unwrap();
    match r.u8().unwrap() {
        0 => {}
        1 => {
            let _ep = r.uvarint().unwrap();
            let _sq = r.uvarint().unwrap();
        }
        other => panic!("unexpected donor_clamp tag {other}"),
    }
    let slot_count = r.uvarint().unwrap() as usize;
    for _ in 0..slot_count {
        let _slot = r.bytes(2).unwrap();
        let _max_local = r.uvarint().unwrap();
    }
    let _base_seq = r.uvarint().unwrap();
    let span_count = r.uvarint().unwrap() as usize;
    for _ in 0..span_count {
        let _ep = r.uvarint().unwrap();
        let _st = r.uvarint().unwrap();
        let _en = r.uvarint().unwrap();
    }
    match r.u8().unwrap() {
        0 => {}
        1 => {
            let _digest = r.bytes(32).unwrap();
        }
        other => panic!("unexpected prefix_digest tag {other}"),
    }
}

/// Locates `[start, end)` of the encoded `covered_time_ranges` slice inside a V2 tablet header raw payload.
fn covered_time_ranges_span_in_tablet_raw(raw: &[u8]) -> (usize, usize) {
    let mut r = Reader::new(raw);
    let _scope_group = r.uvarint().unwrap();
    skip_fence_state(&mut r);

    // CoverageManifest header + covered_seqs
    let _cov_sg = r.uvarint().unwrap();
    let _cov_tid = r.uvarint().unwrap();
    let _cov_slots = r.bytes(4).unwrap();
    let _cov_epoch = r.uvarint().unwrap();
    let _cov_committed = r.uvarint().unwrap();
    let covered_seq_count = r.uvarint().unwrap() as usize;
    for _ in 0..covered_seq_count {
        let _s = r.uvarint().unwrap();
        let _e = r.uvarint().unwrap();
    }

    let start = r.pos();
    let existing_time_count = r.uvarint().unwrap() as usize;
    for _ in 0..existing_time_count {
        let _lo = r.varint().unwrap();
        let _hi = r.varint().unwrap();
    }
    let end = r.pos();
    (start, end)
}

fn splice_covered_times(raw: &[u8], replacement_encoded_times: &[u8]) -> Vec<u8> {
    let (start, end) = covered_time_ranges_span_in_tablet_raw(raw);
    let mut out = Vec::with_capacity(start + replacement_encoded_times.len() + (raw.len() - end));
    out.extend_from_slice(&raw[..start]);
    out.extend_from_slice(replacement_encoded_times);
    out.extend_from_slice(&raw[end..]);
    out
}

fn encode_disjoint_single_point_times(base_ts: i64, count: usize, step: i64) -> Vec<u8> {
    // Estimate capacity tightly to avoid doubling a ~64 MiB buffer during 5.48M tests.
    let bytes_per_entry = if base_ts >= 1_000_000_000_000 { 12 } else { 8 };
    let mut out = Vec::with_capacity(count.saturating_mul(bytes_per_entry) + 16);
    put_uvarint(&mut out, count as u64);
    for idx in 0..count {
        let ts = base_ts + (idx as i64) * step;
        put_varint(&mut out, ts);
        put_varint(&mut out, ts);
    }
    out
}

fn build_oversized_valid_zstd_frame(raw: &[u8]) -> Vec<u8> {
    let compressed = zstd::bulk::compress(raw, 1).unwrap();
    let mut frame = Vec::with_capacity(8 + compressed.len());
    frame.extend_from_slice(&(raw.len() as u32).to_le_bytes());
    frame.extend_from_slice(&compressed);
    let crc = crc32c::crc32c(&frame);
    frame.extend_from_slice(&crc.to_le_bytes());
    frame
}

struct LegacyV2Fixture {
    fs: CrashFs,
    clock: Arc<SimClock>,
    series_id: SeriesId,
    expected_samples: Vec<TimedSample>,
    expected_committed_seq: TabletSeq,
    expected_pending_times: Vec<TimeRange>,
    expected_pending_seqs: Vec<SeqRange>,
}

/// Builds a genuine HWTBMAN2 pool containing:
/// - a durable L0 part created by `sim_step_checkpoint_l0`,
/// - a live HWTBMAN2 root + catalog data/metadata packs,
/// - a committed cross-cut WAL record written AFTER the manifest cut,
///   and optionally exact pending backfill time/seq ranges.
fn create_v2_fixture(base_ts: i64, with_pending_gaps: bool) -> LegacyV2Fixture {
    let fs = large_crash_fs();
    let clock = Arc::new(SimClock::new(1_000_000));
    let mut pool = open_pool(&fs, Arc::clone(&clock)).unwrap();
    pool.enable_catalog_v2();

    let (
        series_id,
        expected_samples,
        expected_committed_seq,
        expected_pending_times,
        expected_pending_seqs,
    ) = if !with_pending_gaps {
        pool.register_tablet(TabletRegistration::standard(
            GROUP,
            TABLET,
            slots(),
            EPOCH,
            TabletRole::Primary,
            CoverageManifest::new_full(GROUP, TABLET, slots(), EPOCH),
        ))
        .unwrap();
        let (def, fresh) = pool
            .allocate_series(
                TABLET,
                SCOPE,
                SlotId(1),
                vec![CanonicalLabel::new("__name__", "legacy_covered_metric").unwrap()],
                OriginSeq::ZERO,
            )
            .unwrap();
        assert!(fresh);
        let sid = def.series_id;

        let write_one = |p: &mut Pool, n: u64, ts: i64, defs: Vec<SeriesDef>| {
            let out = p.submit_node_write_batch(NodeWriteBatch {
                sub_batches: vec![TabletWriteSubBatch {
                    tablet_id: TABLET,
                    epoch: EPOCH,
                    scope_id: SCOPE,
                    sub_batch_id: SubBatchId(n.into()),
                    payload_sha256: [n as u8; 32],
                    series_defs: defs,
                    samples: vec![(sid, ts, SampleValue::Float(n as f64))],
                    exemplars: Vec::new(),
                }],
            });
            assert!(matches!(out.results.as_slice(), [Ok(_)]), "{out:?}");
        };

        write_one(&mut pool, 1, base_ts, vec![def]);
        write_one(&mut pool, 2, base_ts + 2, Vec::new());
        pool.advance_committed_seq(TABLET, EPOCH, TabletSeq(2))
            .unwrap();
        let parts = pool.sim_step_checkpoint_l0().unwrap();
        assert_eq!(parts.len(), 1);
        assert_eq!(
            &read_all(&fs, &Path::new(ROOT).join(MANIFEST_FILENAME))[..8],
            b"HWTBMAN2"
        );

        // Cross-cut WAL write committed AFTER the HWTBMAN2 cut.
        write_one(&mut pool, 3, base_ts + 4, Vec::new());
        pool.advance_committed_seq(TABLET, EPOCH, TabletSeq(3))
            .unwrap();

        let expected = vec![
            TimedSample {
                series_id: sid,
                timestamp_ms: base_ts,
                start_timestamp_ms: 0,
                value: SampleValue::Float(1.0),
                origin: OriginSeq::new(EPOCH, TabletSeq(1), 0),
            },
            TimedSample {
                series_id: sid,
                timestamp_ms: base_ts + 2,
                start_timestamp_ms: 0,
                value: SampleValue::Float(2.0),
                origin: OriginSeq::new(EPOCH, TabletSeq(2), 0),
            },
            TimedSample {
                series_id: sid,
                timestamp_ms: base_ts + 4,
                start_timestamp_ms: 0,
                value: SampleValue::Float(3.0),
                origin: OriginSeq::new(EPOCH, TabletSeq(3), 0),
            },
        ];
        (sid, expected, TabletSeq(3), Vec::new(), Vec::new())
    } else {
        // Backfilling secondary with two exact pending windows flanking `[base_ts, base_ts]`,
        // which is covered by the first legacy hint `[base_ts, base_ts]`.
        let mut coverage = CoverageManifest::new_enrolling_with_backfill(
            GROUP,
            TABLET,
            slots(),
            EPOCH,
            TabletSeq(2),
            Some(TimeRange::inclusive(base_ts - 20_000, base_ts + 20_000).unwrap()),
            NodeId(2),
        )
        .unwrap();
        coverage
            .install_backfill_window(TimeRange::inclusive(base_ts, base_ts).unwrap())
            .unwrap();
        let expected_pending_times = coverage.pending_time_ranges().to_vec();
        let expected_pending_seqs = coverage.pending_seq_ranges().to_vec();
        assert_eq!(expected_pending_times.len(), 2);

        pool.register_tablet(TabletRegistration::backfilling_secondary(
            GROUP,
            TABLET,
            slots(),
            EPOCH,
            TabletSeq(2),
            BTreeMap::new(),
            coverage,
        ))
        .unwrap();
        let sid = SeriesId::encode(SlotId(1), 1).unwrap();
        let s1 = TimedSample {
            series_id: sid,
            timestamp_ms: base_ts + 50_000,
            start_timestamp_ms: 0,
            value: SampleValue::Float(3.0),
            origin: OriginSeq::new(EPOCH, TabletSeq(3), 0),
        };
        let def = SeriesDef::new(
            SCOPE,
            sid,
            vec![CanonicalLabel::new("__name__", "legacy_pending_metric").unwrap()],
            s1.origin,
        )
        .unwrap();
        let ack = pool.apply_node_replicate_batch(NodeReplicateBatch {
            frames: vec![TabletReplicateFrame {
                tablet_id: TABLET,
                epoch: EPOCH,
                tablet_seq: TabletSeq(3),
                scope_id: SCOPE,
                sub_batch_id: SubBatchId(3),
                payload_sha256: [3u8; 32],
                piggybacked_committed_seq: TabletSeq(3),
                inline_series_defs: vec![def],
                samples: vec![s1.clone()],
                exemplars: Vec::new(),
            }],
        });
        assert!(matches!(ack.results.as_slice(), [Ok(_)]), "{ack:?}");
        let parts = pool.sim_step_checkpoint_l0().unwrap();
        assert_eq!(parts.len(), 1);
        assert_eq!(
            &read_all(&fs, &Path::new(ROOT).join(MANIFEST_FILENAME))[..8],
            b"HWTBMAN2"
        );

        // Cross-cut WAL replicate AFTER the HWTBMAN2 cut, outside pending windows.
        let s2 = TimedSample {
            series_id: sid,
            timestamp_ms: base_ts + 60_000,
            start_timestamp_ms: 0,
            value: SampleValue::Float(4.0),
            origin: OriginSeq::new(EPOCH, TabletSeq(4), 0),
        };
        let ack2 = pool.apply_node_replicate_batch(NodeReplicateBatch {
            frames: vec![TabletReplicateFrame {
                tablet_id: TABLET,
                epoch: EPOCH,
                tablet_seq: TabletSeq(4),
                scope_id: SCOPE,
                sub_batch_id: SubBatchId(4),
                payload_sha256: [4u8; 32],
                piggybacked_committed_seq: TabletSeq(4),
                inline_series_defs: Vec::new(),
                samples: vec![s2.clone()],
                exemplars: Vec::new(),
            }],
        });
        assert!(matches!(ack2.results.as_slice(), [Ok(_)]), "{ack2:?}");
        (
            sid,
            vec![s1, s2],
            TabletSeq(4),
            expected_pending_times,
            expected_pending_seqs,
        )
    };

    drop(pool);
    LegacyV2Fixture {
        fs,
        clock,
        series_id,
        expected_samples,
        expected_committed_seq,
        expected_pending_times,
        expected_pending_seqs,
    }
}

fn assert_legacy_hwtbman2_roundtrip(base_ts: i64, count: usize, with_pending_gaps: bool) {
    let fixture = create_v2_fixture(base_ts, with_pending_gaps);
    let step = 2i64;
    let last_legacy_ts = base_ts + (count as i64 - 1) * step;

    rewrite_v2_first_tablet_frame(&fixture.fs, Path::new(ROOT), |raw| {
        let replacement = encode_disjoint_single_point_times(base_ts, count, step);
        let spliced = splice_covered_times(raw, &replacement);
        drop(replacement);
        compress_framed_block(&spliced, 1).unwrap()
    });

    // 1. First reopen on the rewritten legacy HWTBMAN2 pack + L0 part + cross-cut WAL.
    let mut reopened = open_pool(&fixture.fs, Arc::clone(&fixture.clock))
        .unwrap_or_else(|e| panic!("failed to reopen legacy HWTBMAN2 count={count}: {e:?}"));
    reopened.enable_catalog_v2();

    let assert_state = |pool: &Pool, phase: &str| {
        let cov = pool.tablet_coverage(TABLET).unwrap();
        assert!(
            cov.covered_time_ranges().len() <= CoverageManifest::MAX_COVERED_TIME_RANGES,
            "{phase}: covered_time_ranges len {} exceeded 16",
            cov.covered_time_ranges().len()
        );
        let bounds = cov.covered_time_bounds().expect("covered bounds");
        assert_eq!(bounds.min_ts, base_ts, "{phase}: earliest endpoint lost");
        assert_eq!(
            bounds.max_ts, last_legacy_ts,
            "{phase}: latest endpoint lost"
        );
        assert_eq!(
            cov.pending_time_ranges(),
            fixture.expected_pending_times.as_slice(),
            "{phase}: pending_time_ranges drifted"
        );
        assert_eq!(
            cov.pending_seq_ranges(),
            fixture.expected_pending_seqs.as_slice(),
            "{phase}: pending_seq_ranges drifted"
        );
        if let Some(&gap) = fixture.expected_pending_times.first() {
            assert!(matches!(
                cov.evaluate_query(fixture.expected_committed_seq, gap),
                CoverageCheck::Gap(_)
            ));
        }

        let fence = pool.tablet_fence_state(TABLET).unwrap();
        assert_eq!(
            fence.committed_seq, fixture.expected_committed_seq,
            "{phase}: committed_seq mismatch"
        );
        assert!(!pool.l0_parts(TABLET).unwrap().is_empty());

        let view = pool
            .open_read_view(
                TABLET,
                SCOPE,
                ReadWatermark::new(EPOCH, fixture.expected_committed_seq),
            )
            .unwrap();
        let query_range = TimeRange::inclusive(
            fixture.expected_samples.first().unwrap().timestamp_ms,
            fixture.expected_samples.last().unwrap().timestamp_ms,
        )
        .unwrap();
        let actual = view
            .query_series_samples(fixture.series_id, query_range)
            .unwrap();
        assert_eq!(
            actual, fixture.expected_samples,
            "{phase}: visible points mismatch"
        );
    };

    assert_state(&reopened, "first-open");

    // 2. Re-publish a new HWTBMAN2 generation (checkpointing the cross-cut WAL).
    let prev_seq = reopened.manifest_seq();
    let new_l0 = reopened.sim_step_checkpoint_l0().unwrap();
    assert_eq!(new_l0.len(), 1);
    assert!(reopened.manifest_seq() > prev_seq);
    assert_state(&reopened, "post-republish");

    let new_manifest = read_all(&fixture.fs, &Path::new(ROOT).join(MANIFEST_FILENAME));
    let (_, _, new_meta_len, _, _) = metadata_pack_info(&new_manifest);
    assert!(
        new_meta_len < 64 * 1024,
        "re-published HWTBMAN2 metadata pack must compact hints (got {new_meta_len} B)"
    );
    drop(reopened);

    // 3. Second reopen after re-publication.
    let second = open_pool(&fixture.fs, Arc::clone(&fixture.clock)).unwrap();
    assert_state(&second, "second-open");
}

#[test]
fn hwtbman2_legacy_covered_time_ranges_boundary_counts_reopen_republish_and_reopen() {
    let base_ts = 1_796_985_055_714_i64;
    for count in [
        READER_RANGE_LIMIT - 1,
        READER_RANGE_LIMIT,
        READER_RANGE_LIMIT + 1,
        2_099_983,
    ] {
        assert_legacy_hwtbman2_roundtrip(base_ts, count, false);
    }
    // Also verify exact pending gap preservation across legacy hint compaction > 2^20.
    assert_legacy_hwtbman2_roundtrip(base_ts, READER_RANGE_LIMIT + 1, true);
    assert_legacy_hwtbman2_roundtrip(base_ts, 2_099_983, true);
}

#[test]
fn hwtbman2_legacy_covered_time_ranges_node3_t11_5483989_real_epoch_ms_roundtrip() {
    // Exact node-3 T11 legacy count (5,483,989 intervals, ~65.8 MiB raw frame < 64 MiB).
    assert_legacy_hwtbman2_roundtrip(1_796_985_055_714_i64, 5_483_989, false);
}

fn minimal_snapshot(
    manifest_seq: u64,
    fence: TabletFenceState,
    coverage: CoverageManifest,
) -> NodeManifestSnapshot {
    let mut snapshot = NodeManifestSnapshot::empty();
    snapshot.manifest_seq = manifest_seq;
    snapshot.manifest_node_lsn = manifest_seq * 10;
    snapshot.tablets.push(TabletManifestEntry {
        scope_group: GROUP,
        fence,
        coverage,
        series_defs: Vec::new(),
        retry_ledger_entries: Vec::new(),
        l0_parts: Vec::new(),
        l1_parts: Vec::new(),
    });
    snapshot
}

fn valid_fence(committed: TabletSeq) -> TabletFenceState {
    let mut fence = TabletFenceState::new(TABLET, slots(), EPOCH, TabletRole::Primary).unwrap();
    fence.durable_seq = committed;
    fence.committed_seq = committed;
    fence.checkpoint_cut_seq = committed;
    fence.lineage = LineageHistory::starting_after(committed);
    fence
}

#[test]
fn v1_pending_time_ranges_odd_gap_fragmentation_cannot_publish_unopenable_manifest() {
    let fs = large_crash_fs();
    let dir = Path::new(ROOT);
    fs.mkdir(dir).unwrap();
    fs.sync_dir(Path::new("/")).unwrap();

    // Odd-gap counterexample (REPORT.md §3): start with [1, 2N + 1] where N = 2^20,
    // install even single points 2, 4, ..., 2*(N-1) to reach exact reader limit 2^20.
    let mut coverage = CoverageManifest::new_enrolling_with_backfill(
        GROUP,
        TABLET,
        slots(),
        EPOCH,
        TabletSeq(1),
        Some(TimeRange::inclusive(1, (2 * READER_RANGE_LIMIT + 1) as i64).unwrap()),
        NodeId(2),
    )
    .unwrap();
    for k in 1..READER_RANGE_LIMIT {
        let ts = (2 * k) as i64;
        coverage
            .install_backfill_window(TimeRange::inclusive(ts, ts).unwrap())
            .unwrap();
    }
    assert_eq!(coverage.pending_time_ranges().len(), READER_RANGE_LIMIT);

    // Exact boundary (2^20) MUST publish and reopen cleanly.
    let gen1 = minimal_snapshot(1, valid_fence(TabletSeq(1)), coverage.clone());
    publish_manifest_ordered(&fs, dir, &gen1, &[], &[], 1).unwrap();
    let reopened1 = read_manifest_if_present(&fs, dir).unwrap().unwrap();
    assert_eq!(reopened1.manifest_seq, 1);
    assert_eq!(
        reopened1.tablets[0].coverage.pending_time_ranges().len(),
        READER_RANGE_LIMIT
    );

    // Attempting the N-th split would yield 2^20 + 1 exact odd gaps (unreadable by decoder).
    let overflow_ts = (2 * READER_RANGE_LIMIT) as i64;
    let split_res =
        coverage.install_backfill_window(TimeRange::inclusive(overflow_ts, overflow_ts).unwrap());
    match split_res {
        Err(err) => {
            assert!(
                matches!(err, ContractError::InvalidArgument(_)),
                "expected InvalidArgument rejecting 2^20 + 1 pending_time_ranges, got {err:?}"
            );
            assert_eq!(
                coverage.pending_time_ranges().len(),
                READER_RANGE_LIMIT,
                "rejected split must not coarsen or truncate pending gaps"
            );
            assert_eq!(coverage.committed_seq, TabletSeq(1));
        }
        Ok(()) => {
            assert_eq!(coverage.pending_time_ranges().len(), READER_RANGE_LIMIT + 1);
            let gen2 = minimal_snapshot(2, valid_fence(TabletSeq(1)), coverage);
            let pub_res = publish_manifest_ordered(&fs, dir, &gen2, &[], &[], 1);
            if pub_res.is_ok() {
                let reopen_err = read_manifest_if_present(&fs, dir).unwrap_err();
                panic!(
                    "write/read asymmetry: V1 published {} pending_time_ranges but reopen failed with {reopen_err:?}",
                    READER_RANGE_LIMIT + 1
                );
            }
            assert!(matches!(pub_res, Err(ContractError::InvalidArgument(_))));
        }
    }

    // Prior valid MANIFEST generation MUST remain completely recoverable.
    let still_open = read_manifest_if_present(&fs, dir).unwrap().unwrap();
    assert_eq!(still_open.manifest_seq, 1);
    assert_eq!(
        still_open.tablets[0].coverage.pending_time_ranges().len(),
        READER_RANGE_LIMIT
    );
}

#[test]
fn v1_fragmented_seq_ranges_cannot_publish_unopenable_manifest() {
    let fs = large_crash_fs();
    let dir = Path::new(ROOT);
    fs.mkdir(dir).unwrap();
    fs.sync_dir(Path::new("/")).unwrap();

    let cut = TabletSeq((2 * READER_RANGE_LIMIT + 1) as u64);
    let mut coverage = CoverageManifest::new_enrolling_with_backfill(
        GROUP,
        TABLET,
        slots(),
        EPOCH,
        cut,
        Some(TimeRange::inclusive(1, 100).unwrap()),
        NodeId(2),
    )
    .unwrap();
    for k in 1..READER_RANGE_LIMIT {
        coverage
            .record_committed_write(SeqRange::single(TabletSeq((2 * k) as u64)).unwrap(), None)
            .unwrap();
    }
    assert_eq!(coverage.pending_seq_ranges().len(), READER_RANGE_LIMIT);
    assert_eq!(coverage.covered_seqs().len(), READER_RANGE_LIMIT - 1);

    let gen1 = minimal_snapshot(1, valid_fence(cut), coverage.clone());
    publish_manifest_ordered(&fs, dir, &gen1, &[], &[], 1).unwrap();
    assert_eq!(
        read_manifest_if_present(&fs, dir)
            .unwrap()
            .unwrap()
            .manifest_seq,
        1
    );

    // One more non-adjacent even sequence splits pending_seq_ranges to 2^20 + 1.
    let split_res = coverage.record_committed_write(
        SeqRange::single(TabletSeq((2 * READER_RANGE_LIMIT) as u64)).unwrap(),
        None,
    );
    match split_res {
        Err(err) => {
            assert!(matches!(err, ContractError::InvalidArgument(_)));
            assert_eq!(coverage.pending_seq_ranges().len(), READER_RANGE_LIMIT);
            assert_eq!(coverage.covered_seqs().len(), READER_RANGE_LIMIT - 1);
            assert_eq!(coverage.committed_seq, cut);
        }
        Ok(()) => {
            assert_eq!(coverage.pending_seq_ranges().len(), READER_RANGE_LIMIT + 1);
            let gen2 = minimal_snapshot(2, valid_fence(cut), coverage);
            let pub_res = publish_manifest_ordered(&fs, dir, &gen2, &[], &[], 1);
            if pub_res.is_ok() {
                let reopen_err = read_manifest_if_present(&fs, dir).unwrap_err();
                panic!(
                    "write/read asymmetry: V1 published {} pending_seq_ranges but reopen failed with {reopen_err:?}",
                    READER_RANGE_LIMIT + 1
                );
            }
            assert!(matches!(pub_res, Err(ContractError::InvalidArgument(_))));
        }
    }

    let still_open = read_manifest_if_present(&fs, dir).unwrap().unwrap();
    assert_eq!(still_open.manifest_seq, 1);
}

#[test]
fn v1_fragmented_lineage_spans_cannot_publish_unopenable_manifest() {
    let fs = large_crash_fs();
    let dir = Path::new(ROOT);
    fs.mkdir(dir).unwrap();
    fs.sync_dir(Path::new("/")).unwrap();

    let build_spans = |count: usize| -> Vec<EpochSeqSpan> {
        (1..=count as u64)
            .map(|i| EpochSeqSpan::new(Epoch(i), TabletSeq(i), TabletSeq(i)).unwrap())
            .collect()
    };

    // Exact boundary 2^20 spans MUST publish and reopen cleanly.
    let mut fence1 = TabletFenceState::new(
        TABLET,
        slots(),
        Epoch(READER_RANGE_LIMIT as u64),
        TabletRole::Primary,
    )
    .unwrap();
    fence1.durable_seq = TabletSeq(READER_RANGE_LIMIT as u64);
    fence1.committed_seq = fence1.durable_seq;
    fence1.checkpoint_cut_seq = fence1.durable_seq;
    fence1.lineage =
        LineageHistory::from_spans(TabletSeq::ZERO, build_spans(READER_RANGE_LIMIT)).unwrap();
    let gen1 = minimal_snapshot(
        1,
        fence1,
        CoverageManifest::new_full(GROUP, TABLET, slots(), Epoch(READER_RANGE_LIMIT as u64)),
    );
    publish_manifest_ordered(&fs, dir, &gen1, &[], &[], 1).unwrap();
    let opened1 = read_manifest_if_present(&fs, dir).unwrap().unwrap();
    assert_eq!(
        opened1.tablets[0].fence.lineage.spans().len(),
        READER_RANGE_LIMIT
    );

    // 2^20 + 1 lineage spans MUST be rejected before replacing MANIFEST.
    let overflow_lineage =
        LineageHistory::from_spans(TabletSeq::ZERO, build_spans(READER_RANGE_LIMIT + 1));
    match overflow_lineage {
        Err(err) => {
            assert!(matches!(err, ContractError::InvalidArgument(_)));
        }
        Ok(lineage) => {
            let mut fence2 = TabletFenceState::new(
                TABLET,
                slots(),
                Epoch((READER_RANGE_LIMIT + 1) as u64),
                TabletRole::Primary,
            )
            .unwrap();
            fence2.durable_seq = TabletSeq((READER_RANGE_LIMIT + 1) as u64);
            fence2.committed_seq = fence2.durable_seq;
            fence2.checkpoint_cut_seq = fence2.durable_seq;
            fence2.lineage = lineage;
            let gen2 = minimal_snapshot(
                2,
                fence2,
                CoverageManifest::new_full(
                    GROUP,
                    TABLET,
                    slots(),
                    Epoch((READER_RANGE_LIMIT + 1) as u64),
                ),
            );
            let pub_res = publish_manifest_ordered(&fs, dir, &gen2, &[], &[], 1);
            if pub_res.is_ok() {
                let reopen_err = read_manifest_if_present(&fs, dir).unwrap_err();
                panic!(
                    "write/read asymmetry: V1 published {} lineage spans but reopen failed with {reopen_err:?}",
                    READER_RANGE_LIMIT + 1
                );
            }
            assert!(matches!(pub_res, Err(ContractError::InvalidArgument(_))));
        }
    }

    let still_open = read_manifest_if_present(&fs, dir).unwrap().unwrap();
    assert_eq!(still_open.manifest_seq, 1);
}

#[test]
fn v1_inline_count_bounds_reject_before_replacing_manifest() {
    let fs = large_crash_fs();
    let dir = Path::new(ROOT);
    fs.mkdir(dir).unwrap();
    fs.sync_dir(Path::new("/")).unwrap();

    let gen1 = minimal_snapshot(
        1,
        valid_fence(TabletSeq::ZERO),
        CoverageManifest::new_full(GROUP, TABLET, slots(), EPOCH),
    );
    publish_manifest_ordered(&fs, dir, &gen1, &[], &[], 1).unwrap();

    let assert_rejected = |label: &str, bad: NodeManifestSnapshot| {
        let pub_res = publish_manifest_ordered(&fs, dir, &bad, &[], &[], 1);
        if pub_res.is_ok() {
            let reopen_err = read_manifest_if_present(&fs, dir).unwrap_err();
            panic!(
                "write/read asymmetry ({label}): V1 published out-of-bounds snapshot but reopen failed with {reopen_err:?}"
            );
        }
        assert!(
            matches!(pub_res, Err(ContractError::InvalidArgument(_))),
            "{label}: expected InvalidArgument, got {pub_res:?}"
        );
        let recovered = read_manifest_if_present(&fs, dir).unwrap().unwrap();
        assert_eq!(
            recovered.manifest_seq, 1,
            "{label}: prior MANIFEST must remain intact"
        );
    };

    // 1. next_part_id == 0
    let mut zero_part_id = gen1.clone();
    zero_part_id.manifest_seq = 2;
    zero_part_id.next_part_id = 0;
    assert_rejected("next_part_id == 0", zero_part_id);

    // 2. active_wal_segment_seq == 0
    let mut zero_wal = gen1.clone();
    zero_wal.manifest_seq = 2;
    zero_wal.active_wal_segment_seq = 0;
    assert_rejected("active_wal_segment_seq == 0", zero_wal);

    // 3. closed_wal_segments > 2^16
    let mut too_many_wals = gen1.clone();
    too_many_wals.manifest_seq = 2;
    too_many_wals.active_wal_segment_seq = (V1_SMALL_COUNT_LIMIT + 2) as u64;
    too_many_wals.closed_wal_segments = (1..=(V1_SMALL_COUNT_LIMIT + 1) as u64)
        .map(|seg| ClosedWalSegmentMeta {
            span: WalSegmentSpan {
                segment_seq: seg,
                per_tablet_max_seq: BTreeMap::new(),
            },
            max_node_lsn: seg,
        })
        .collect();
    assert_rejected("closed_wal_segments > 2^16", too_many_wals);

    // 4. closed WAL per_tablet_max_seq > 2^16
    let mut too_many_wal_tablets = gen1.clone();
    too_many_wal_tablets.manifest_seq = 2;
    too_many_wal_tablets.active_wal_segment_seq = 2;
    let map: BTreeMap<TabletId, TabletSeq> = (1..=(V1_SMALL_COUNT_LIMIT + 1) as u64)
        .map(|id| (TabletId(id), TabletSeq(1)))
        .collect();
    too_many_wal_tablets.closed_wal_segments = vec![ClosedWalSegmentMeta {
        span: WalSegmentSpan {
            segment_seq: 1,
            per_tablet_max_seq: map,
        },
        max_node_lsn: 1,
    }];
    assert_rejected("closed WAL per_tablet_max_seq > 2^16", too_many_wal_tablets);

    // 5. tablets > 2^16
    let mut too_many_tablets = NodeManifestSnapshot::empty();
    too_many_tablets.manifest_seq = 2;
    too_many_tablets.tablets = (1..=(V1_SMALL_COUNT_LIMIT + 1) as u64)
        .map(|id| {
            let tid = TabletId(id);
            TabletManifestEntry {
                scope_group: GROUP,
                fence: TabletFenceState::new(tid, slots(), EPOCH, TabletRole::Primary).unwrap(),
                coverage: CoverageManifest::new_full(GROUP, tid, slots(), EPOCH),
                series_defs: Vec::new(),
                retry_ledger_entries: Vec::new(),
                l0_parts: Vec::new(),
                l1_parts: Vec::new(),
            }
        })
        .collect();
    assert_rejected("tablets > 2^16", too_many_tablets);

    // 6. fence committed_seq > durable_seq
    let mut bad_fence = gen1.clone();
    bad_fence.manifest_seq = 2;
    bad_fence.tablets[0].fence.committed_seq = TabletSeq(5);
    assert_rejected("fence committed_seq > durable_seq", bad_fence);

    // 7. L0 sections > 2^16
    let sid = SeriesId::encode(SlotId(0), 1).unwrap();
    let mut bitmap = SeriesIdBitmap::new();
    bitmap.insert(sid);
    let tr = TimeRange::inclusive(10, 10).unwrap();
    let bounds = SeriesTimeIndex::from(vec![SeriesTimeBounds {
        series_id: sid,
        time_range: tr,
    }]);
    let origin = OriginSeq::new(EPOCH, TabletSeq(1), 0);
    let sections: Vec<L0ScopeSection> = (0..=V1_SMALL_COUNT_LIMIT)
        .map(|i| L0ScopeSection {
            scope_id: ScopeId(i as u32 + 1),
            page_offset: (i as u64) * 32,
            page_len: 16,
            index_offset: (i as u64) * 32 + 16,
            index_len: 16,
            exemplar_offset: (i as u64) * 32 + 32,
            exemplar_len: 0,
            exemplar_count: 0,
            series_bitmap: bitmap.clone(),
            series_time_bounds: bounds.clone(),
            section_time_range: tr,
            sample_count: 1,
            min_origin: origin,
            max_origin: origin,
        })
        .collect();
    let mut too_many_l0_sections = gen1;
    too_many_l0_sections.manifest_seq = 2;
    too_many_l0_sections.tablets[0].l0_parts.push(L0PartMeta {
        part_id: 1,
        tablet_id: TABLET,
        magic: *L0_PART_MAGIC,
        sections,
    });
    assert_rejected("L0 sections > 2^16", too_many_l0_sections);
}

#[test]
fn pool_backfill_slice_install_rejects_pending_time_overflow_preserving_manifest_and_wal() {
    // Source primary with committed seq 1..=2 so we can export a valid empty window slice.
    let src_fs = large_crash_fs();
    let clock = Arc::new(SimClock::new(1_000_000));
    let mut src = open_pool(&src_fs, Arc::clone(&clock)).unwrap();
    src.register_tablet(TabletRegistration::standard(
        GROUP,
        TABLET,
        slots(),
        EPOCH,
        TabletRole::Primary,
        CoverageManifest::new_full(GROUP, TABLET, slots(), EPOCH),
    ))
    .unwrap();
    let (def, _) = src
        .allocate_series(
            TABLET,
            SCOPE,
            SlotId(1),
            vec![CanonicalLabel::new("__name__", "bf_metric").unwrap()],
            OriginSeq::ZERO,
        )
        .unwrap();
    let sid = def.series_id;
    for (n, ts, defs) in [(1u64, 1i64, vec![def.clone()]), (2u64, 3i64, Vec::new())] {
        let out = src.submit_node_write_batch(NodeWriteBatch {
            sub_batches: vec![TabletWriteSubBatch {
                tablet_id: TABLET,
                epoch: EPOCH,
                scope_id: SCOPE,
                sub_batch_id: SubBatchId(n.into()),
                payload_sha256: [n as u8; 32],
                series_defs: defs,
                samples: vec![(sid, ts, SampleValue::Float(n as f64))],
                exemplars: Vec::new(),
            }],
        });
        assert!(matches!(out.results.as_slice(), [Ok(_)]));
    }
    src.advance_committed_seq(TABLET, EPOCH, TabletSeq(2))
        .unwrap();

    // Target backfilling secondary already at exact 2^20 pending_time_ranges boundary:
    // [1,1], [3,3], ..., [2N-3, 2N-3], [2N-1, 2N+1].
    let mut coverage = CoverageManifest::new_enrolling_with_backfill(
        GROUP,
        TABLET,
        slots(),
        EPOCH,
        TabletSeq(2),
        Some(TimeRange::inclusive(1, (2 * READER_RANGE_LIMIT + 1) as i64).unwrap()),
        NodeId(2),
    )
    .unwrap();
    for k in 1..READER_RANGE_LIMIT {
        let ts = (2 * k) as i64;
        coverage
            .install_backfill_window(TimeRange::inclusive(ts, ts).unwrap())
            .unwrap();
    }
    assert_eq!(coverage.pending_time_ranges().len(), READER_RANGE_LIMIT);

    let target_fs = large_crash_fs();
    let mut target = open_pool(&target_fs, Arc::clone(&clock)).unwrap();
    target.enable_catalog_v2();
    target
        .register_tablet(TabletRegistration::backfilling_secondary(
            GROUP,
            TABLET,
            slots(),
            EPOCH,
            TabletSeq(2),
            BTreeMap::new(),
            coverage,
        ))
        .unwrap();
    assert_eq!(
        &read_all(&target_fs, &Path::new(ROOT).join(MANIFEST_FILENAME))[..8],
        b"HWTBMAN2"
    );

    // Add a committed foreground WAL write after the HWTBMAN2 cut.
    let wal_ts = (2 * READER_RANGE_LIMIT + 100) as i64;
    let wal_sample = TimedSample {
        series_id: sid,
        timestamp_ms: wal_ts,
        start_timestamp_ms: 0,
        value: SampleValue::Float(3.0),
        origin: OriginSeq::new(EPOCH, TabletSeq(3), 0),
    };
    let mut wal_def = def;
    wal_def.first_origin = wal_sample.origin;
    let ack = target.apply_node_replicate_batch(NodeReplicateBatch {
        frames: vec![TabletReplicateFrame {
            tablet_id: TABLET,
            epoch: EPOCH,
            tablet_seq: TabletSeq(3),
            scope_id: SCOPE,
            sub_batch_id: SubBatchId(3),
            payload_sha256: [3u8; 32],
            piggybacked_committed_seq: TabletSeq(3),
            inline_series_defs: vec![wal_def],
            samples: vec![wal_sample.clone()],
            exemplars: Vec::new(),
        }],
    });
    assert!(matches!(ack.results.as_slice(), [Ok(_)]), "{ack:?}");
    let seq_before = target.manifest_seq();

    // Export a valid slice for `[2N, 2N]`, which would split the tail `[2N-1, 2N+1]` into 2^20 + 1 pending gaps.
    let overflow_ts = (2 * READER_RANGE_LIMIT) as i64;
    let (header, chunks) = src
        .export_logical_slice(&LogicalSliceSelector {
            scope_group: GROUP,
            tablet_id: TABLET,
            slot_range: slots(),
            scope_filter: None,
            seq_range: SeqRange::new(TabletSeq(1), TabletSeq(2)).unwrap(),
            time_range: TimeRange::inclusive(overflow_ts, overflow_ts).unwrap(),
        })
        .unwrap();

    let install_res = target.install_logical_slice(&header, &chunks);
    if install_res.is_ok() {
        drop(target);
        let reopen_err = open_pool(&target_fs, Arc::clone(&clock)).err().unwrap();
        panic!(
            "write/read asymmetry: install_logical_slice published {} pending_time_ranges but reopen failed with {reopen_err:?}",
            READER_RANGE_LIMIT + 1
        );
    }
    assert!(
        matches!(install_res, Err(ContractError::InvalidArgument(_))),
        "expected InvalidArgument rejecting over-fragmented backfill slice, got {install_res:?}"
    );
    assert_eq!(target.manifest_seq(), seq_before);
    assert_eq!(
        target
            .tablet_coverage(TABLET)
            .unwrap()
            .pending_time_ranges()
            .len(),
        READER_RANGE_LIMIT,
        "exact pending gaps must not be coarsened or dropped on rejection"
    );
    assert_eq!(
        target.tablet_fence_state(TABLET).unwrap().committed_seq,
        TabletSeq(3),
        "committed watermark must remain unchanged on rejection"
    );
    drop(target);

    // Reopening must recover both the prior HWTBMAN2 manifest and the cross-cut WAL sample.
    let reopened = open_pool(&target_fs, Arc::clone(&clock)).unwrap();
    assert_eq!(reopened.manifest_seq(), seq_before);
    assert_eq!(
        reopened
            .tablet_coverage(TABLET)
            .unwrap()
            .pending_time_ranges()
            .len(),
        READER_RANGE_LIMIT
    );
    assert_eq!(
        reopened.tablet_fence_state(TABLET).unwrap().committed_seq,
        TabletSeq(3)
    );
    let view = reopened
        .open_read_view(TABLET, SCOPE, ReadWatermark::new(EPOCH, TabletSeq(3)))
        .unwrap();
    assert_eq!(
        view.query_series_samples(sid, TimeRange::inclusive(wal_ts, wal_ts).unwrap())
            .unwrap(),
        vec![wal_sample]
    );
}

#[test]
fn hwtbman2_and_coverage_corruptions_fail_closed() {
    let base_ts = 1_796_985_055_714_i64;

    // 1. Truncated covered_time_ranges list (declared count exceeds remaining bytes / 2).
    {
        let fixture = create_v2_fixture(base_ts, false);
        rewrite_v2_first_tablet_frame(&fixture.fs, Path::new(ROOT), |raw| {
            let mut bad = Vec::new();
            put_uvarint(&mut bad, 50);
            put_varint(&mut bad, base_ts);
            put_varint(&mut bad, base_ts);
            let spliced = splice_covered_times(raw, &bad);
            compress_framed_block(&spliced, 1).unwrap()
        });
        assert!(matches!(
            open_pool(&fixture.fs, Arc::clone(&fixture.clock)),
            Err(ContractError::CorruptFormat(_))
        ));
    }

    // 2. Unordered (reverse) covered_time_ranges.
    {
        let fixture = create_v2_fixture(base_ts, false);
        rewrite_v2_first_tablet_frame(&fixture.fs, Path::new(ROOT), |raw| {
            let mut bad = Vec::new();
            put_uvarint(&mut bad, 2);
            put_varint(&mut bad, base_ts + 10);
            put_varint(&mut bad, base_ts + 10);
            put_varint(&mut bad, base_ts);
            put_varint(&mut bad, base_ts);
            let spliced = splice_covered_times(raw, &bad);
            compress_framed_block(&spliced, 1).unwrap()
        });
        assert!(matches!(
            open_pool(&fixture.fs, Arc::clone(&fixture.clock)),
            Err(ContractError::CorruptFormat("noncanonical covered times"))
        ));
    }

    // 3. Adjacent and overlapping covered_time_ranges.
    for pair in [
        [(base_ts, base_ts), (base_ts + 1, base_ts + 1)],
        [(base_ts, base_ts + 2), (base_ts + 2, base_ts + 4)],
    ] {
        let fixture = create_v2_fixture(base_ts, false);
        rewrite_v2_first_tablet_frame(&fixture.fs, Path::new(ROOT), |raw| {
            let mut bad = Vec::new();
            put_uvarint(&mut bad, 2);
            for (lo, hi) in pair {
                put_varint(&mut bad, lo);
                put_varint(&mut bad, hi);
            }
            let spliced = splice_covered_times(raw, &bad);
            compress_framed_block(&spliced, 1).unwrap()
        });
        assert!(matches!(
            open_pool(&fixture.fs, Arc::clone(&fixture.clock)),
            Err(ContractError::CorruptFormat("noncanonical covered times"))
        ));
    }

    // 4. Forged huge count (u64::MAX) in direct coverage decoder.
    {
        let mut forged = Vec::new();
        put_uvarint(&mut forged, u64::from(GROUP.0));
        put_uvarint(&mut forged, TABLET.0);
        for b in 0u16.to_le_bytes().into_iter().chain(127u16.to_le_bytes()) {
            forged.push(b);
        }
        put_uvarint(&mut forged, EPOCH.0);
        put_uvarint(&mut forged, 1);
        put_uvarint(&mut forged, 0); // covered_seqs
        put_uvarint(&mut forged, u64::MAX); // forged covered_time_ranges count
        assert!(matches!(
            decode_coverage_manifest(&mut Reader::new(&forged)),
            Err(ContractError::CorruptFormat(_))
        ));
    }

    // 5. Bad HWTBMAN2 root CRC32C.
    {
        let fixture = create_v2_fixture(base_ts, false);
        let manifest_path = Path::new(ROOT).join(MANIFEST_FILENAME);
        let mut bytes = read_all(&fixture.fs, &manifest_path);
        let last = bytes.len() - 1;
        bytes[last] ^= 0x01;
        overwrite_synced(&fixture.fs, &manifest_path, &bytes);
        assert!(matches!(
            open_pool(&fixture.fs, Arc::clone(&fixture.clock)),
            Err(ContractError::CorruptFormat("V2 root checksum mismatch"))
        ));
    }

    // 6. Bad metadata pack frame CRC32C (with intact HWTBMAN2 root CRC and pack length).
    {
        let fixture = create_v2_fixture(base_ts, false);
        let manifest = read_all(&fixture.fs, &Path::new(ROOT).join(MANIFEST_FILENAME));
        let (generation, ord, _, _, _) = metadata_pack_info(&manifest);
        let pack_path = Path::new(ROOT).join(pack_filename(generation, ord));
        let mut pack = read_all(&fixture.fs, &pack_path);
        let last = pack.len() - 1;
        pack[last] ^= 0x80;
        overwrite_synced(&fixture.fs, &pack_path, &pack);
        assert!(matches!(
            open_pool(&fixture.fs, Arc::clone(&fixture.clock)),
            Err(ContractError::CorruptFormat(_))
        ));
    }

    // 7. Raw tablet metadata frame strictly exceeding 64 MiB (valid zstd + valid frame/root CRCs).
    {
        let fixture = create_v2_fixture(base_ts, false);
        rewrite_v2_first_tablet_frame(&fixture.fs, Path::new(ROOT), |raw| {
            // 5,592,406 * 12 B = 67,108,872 B > 64 MiB (67,108,864 B).
            let count = (MAX_DECOMPRESSED_META_BYTES / 12) + 2;
            let replacement = encode_disjoint_single_point_times(base_ts, count, 2);
            let spliced = splice_covered_times(raw, &replacement);
            drop(replacement);
            assert!(spliced.len() > MAX_DECOMPRESSED_META_BYTES);
            build_oversized_valid_zstd_frame(&spliced)
        });
        assert!(matches!(
            open_pool(&fixture.fs, Arc::clone(&fixture.clock)),
            Err(ContractError::CorruptFormat(
                "catalog frame raw length out of bounds"
            ))
        ));
    }
}

#[test]
fn v1_manifest_64_mib_boundary_rejects_pre_io_without_poisoning_pool() {
    let fs = large_crash_fs();
    let clock = Arc::new(SimClock::new(1_000_000));
    let mut pool = open_pool(&fs, Arc::clone(&clock)).unwrap();
    let base = 1i64 << 50;

    for i in 1..=4u64 {
        let id = TabletId(i);
        let slot = SlotRange::new(i as u16, i as u16).unwrap();
        let n = (1i64 << 20) - if i == 4 { 14 } else { 0 };
        let mut cm = CoverageManifest::new_enrolling_with_backfill(
            GROUP,
            id,
            slot,
            EPOCH,
            TabletSeq(1),
            Some(TimeRange::inclusive(base + 1, base + 2 * n - 1).unwrap()),
            NodeId(2),
        )
        .unwrap();
        for k in 1..n {
            let t = base + 2 * k;
            cm.install_backfill_window(TimeRange::inclusive(t, t).unwrap())
                .unwrap();
        }
        for k in 1..=16 {
            if cm.covered_time_ranges().len() == 1 {
                break;
            }
            let t = base + 2 * n + 2 * k;
            cm.record_committed_time_range(TimeRange::inclusive(t, t).unwrap());
        }
        let before_seq = pool.manifest_seq();
        let res = pool.register_tablet(TabletRegistration::backfilling_secondary(
            GROUP,
            id,
            slot,
            EPOCH,
            TabletSeq(1),
            Default::default(),
            cm,
        ));
        if i < 4 {
            res.unwrap();
            assert_eq!(pool.manifest_seq(), before_seq + 1);
            assert!(!pool.is_poisoned());
        } else {
            assert!(
                matches!(res, Err(ContractError::InvalidArgument(msg)) if msg.contains("64 MiB")),
                "expected 64 MiB InvalidArgument refusal on 4th tablet, got {res:?}"
            );
            assert_eq!(pool.manifest_seq(), 3);
            assert!(
                !pool.is_poisoned(),
                "pre-I/O V1 64 MiB refusal must not poison the pool"
            );
        }
    }

    // Pool must remain fully operational for subsequent valid registrations, writes, and reopen.
    let valid_id = TabletId(5);
    let valid_slot = SlotRange::new(5, 5).unwrap();
    pool.register_tablet(TabletRegistration::standard(
        GROUP,
        valid_id,
        valid_slot,
        EPOCH,
        TabletRole::Primary,
        CoverageManifest::new_full(GROUP, valid_id, valid_slot, EPOCH),
    ))
    .unwrap();
    assert_eq!(pool.manifest_seq(), 4);
    assert!(!pool.is_poisoned());

    let sid = SeriesId::encode(SlotId(5), 1).unwrap();
    let def = SeriesDef::new(
        SCOPE,
        sid,
        vec![CanonicalLabel::new("__name__", "after_v1_refusal").unwrap()],
        OriginSeq::new(EPOCH, TabletSeq(1), 0),
    )
    .unwrap();
    let out = pool.submit_node_write_batch(NodeWriteBatch {
        sub_batches: vec![TabletWriteSubBatch {
            tablet_id: valid_id,
            epoch: EPOCH,
            scope_id: SCOPE,
            sub_batch_id: SubBatchId(501),
            payload_sha256: [0x55; 32],
            series_defs: vec![def],
            samples: vec![(sid, 10_000, SampleValue::Float(42.0))],
            exemplars: Vec::new(),
        }],
    });
    assert!(out.results[0].is_ok());
    pool.advance_committed_seq(valid_id, EPOCH, TabletSeq(1))
        .unwrap();
    drop(pool);

    let reopened = open_pool(&fs, Arc::clone(&clock)).unwrap();
    assert!(!reopened.is_poisoned());
    assert_eq!(reopened.manifest_seq(), 4);
    assert_eq!(
        reopened.tablet_fence_state(valid_id).unwrap().committed_seq,
        TabletSeq(1)
    );
}
