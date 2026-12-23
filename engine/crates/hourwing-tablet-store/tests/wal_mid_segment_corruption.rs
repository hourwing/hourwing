// SPDX-License-Identifier: Apache-2.0
//! Counterexample A reproduction and control-group tests for mid-active-segment WAL corruption.
//!
//! Verifies that a bit-flip inside an earlier frame `X` in the active WAL segment (after
//! `MANIFEST M`) when subsequent confirmed frames (`commit(X)`, `Y`, `commit(Y)`) follow it
//! fails closed on reopen and preserves the WAL file length and raw `Y` suffix intact rather
//! than silently truncating `Y` as a torn tail.
//!
//! Control groups retained alongside Counterexample A:
//! 1. Closed non-tail segment corruption -> fails closed and preserves bytes.
//! 2. Genuine torn tail (short header or truncated final payload at EOF) -> truncates only the
//!    torn tail and recovers all prior committed writes.
//! 3. `MANIFEST` already covers `Y` -> fails closed and preserves bytes.

use hourwing_faultfs::{read_exact_at, write_all_at, CrashFs, File, Fs, Open};
use hourwing_tablet_contract::{
    CanonicalLabel, CommittedReadView, ContractError, CoverageManifest, Epoch, NodeWriteBatch,
    OriginSeq, ReadWatermark, SampleValue, ScopeGroupId, ScopeId, SeriesDef, SimClock,
    SimStepEngine, SlotId, SlotRange, SubBatchId, TabletId, TabletRegistration, TabletRole,
    TabletSeq, TabletStorageEngine, TabletWalHeader, TabletWriteSubBatch, WalFrameKind,
    TABLET_WAL_HEADER_LEN,
};
use hourwing_tablet_store::{wal_segment_filename, PersistentTabletPool, TabletPoolConfig};
use std::path::{Path, PathBuf};
use std::sync::Arc;

const ROOT: &str = "/wal-mid-corrupt";
const TABLET: TabletId = TabletId(1);
const EPOCH: Epoch = Epoch(1);
const SCOPE: ScopeId = ScopeId(2);

fn wal_path(seq: u64) -> PathBuf {
    Path::new(ROOT).join(wal_segment_filename(seq))
}

fn read_all_bytes(fs: &CrashFs, path: &Path) -> Vec<u8> {
    let file = fs.open(path, Open::READ).expect("open read");
    let len = usize::try_from(file.metadata().expect("metadata").len).expect("len fits usize");
    let mut out = vec![0u8; len];
    read_exact_at(&file, &mut out, 0).expect("read exact");
    out
}

fn flip_single_bit_and_sync(fs: &CrashFs, path: &Path, offset: u64, mask: u8) {
    let file = fs.open(path, Open::RW).expect("open rw");
    let mut byte = [0u8; 1];
    read_exact_at(&file, &mut byte, offset).expect("read byte");
    byte[0] ^= mask;
    write_all_at(&file, &byte, offset).expect("write flipped byte");
    file.sync_all().expect("sync flipped file");
    drop(file);
    fs.sync_dir(Path::new(ROOT)).expect("sync dir");
}

struct PostManifestXYFixture {
    fs: CrashFs,
    clock: Arc<SimClock>,
    cfg: TabletPoolConfig,
    def: SeriesDef,
    active_seg: u64,
    x_offset: usize,
    x_payload_len: usize,
    y_offset: usize,
    final_len: usize,
    orig_y_suffix: Vec<u8>,
}

/// Builds a `CrashFs` pool with a large active WAL segment (`1 MiB`), checkpoints baseline write 1
/// to publish `MANIFEST M`, and then appends and commits two post-manifest writes `X` (`seq=2`,
/// value `111.0`) and `Y` (`seq=3`, value `222.0`) plus their `AdvanceCommitted` frames in the
/// same active segment without rotating or updating `MANIFEST`.
fn build_post_manifest_x_y_fixture(also_cover_y_in_manifest: bool) -> PostManifestXYFixture {
    let fs = CrashFs::new();
    let clock = Arc::new(SimClock::new(1_000_000_000));
    let cfg = TabletPoolConfig {
        max_wal_segment_bytes: 1024 * 1024,
        ..TabletPoolConfig::default()
    };

    let mut pool = PersistentTabletPool::open(fs.clone(), ROOT, Arc::clone(&clock), cfg)
        .expect("open fresh pool");
    let slots = SlotRange::new(0, 63).expect("slots");
    pool.register_tablet(TabletRegistration::standard(
        ScopeGroupId::SHARED,
        TABLET,
        slots,
        EPOCH,
        TabletRole::Primary,
        CoverageManifest::new_full(ScopeGroupId::SHARED, TABLET, slots, EPOCH),
    ))
    .expect("register tablet 1");

    let (def, is_new) = pool
        .allocate_series(
            TABLET,
            SCOPE,
            SlotId(0),
            vec![CanonicalLabel::new("__name__", "counterexample_a").expect("label")],
            OriginSeq::ZERO,
        )
        .expect("allocate series");
    assert!(is_new);

    // Baseline write seq=1 + commit + checkpoint to establish MANIFEST M.
    let base_out = pool.submit_node_write_batch(NodeWriteBatch {
        sub_batches: vec![TabletWriteSubBatch {
            tablet_id: TABLET,
            epoch: EPOCH,
            scope_id: SCOPE,
            sub_batch_id: SubBatchId(1),
            payload_sha256: [0x11; 32],
            series_defs: vec![def.clone()],
            samples: vec![(def.series_id, 1_000, SampleValue::Float(100.0))],
            exemplars: Vec::new(),
        }],
    });
    assert_eq!(
        base_out.results[0]
            .as_ref()
            .expect("base write")
            .receipt
            .tablet_seq,
        TabletSeq(1)
    );
    pool.advance_committed_seq(TABLET, EPOCH, TabletSeq(1))
        .expect("commit base");
    pool.sim_step_checkpoint_l0().expect("publish MANIFEST M");

    let active_seg = pool.active_wal_segment_seq();
    let active_path = wal_path(active_seg);
    let x_offset =
        usize::try_from(fs.metadata(&active_path).expect("meta before X").len).expect("usize");

    // Post-MANIFEST write X (seq=2) + commit(X).
    let x_out = pool.submit_node_write_batch(NodeWriteBatch {
        sub_batches: vec![TabletWriteSubBatch {
            tablet_id: TABLET,
            epoch: EPOCH,
            scope_id: SCOPE,
            sub_batch_id: SubBatchId(2),
            payload_sha256: [0x22; 32],
            series_defs: Vec::new(),
            samples: vec![(def.series_id, 2_000, SampleValue::Float(111.0))],
            exemplars: Vec::new(),
        }],
    });
    assert_eq!(
        x_out.results[0]
            .as_ref()
            .expect("write X")
            .receipt
            .tablet_seq,
        TabletSeq(2)
    );
    pool.advance_committed_seq(TABLET, EPOCH, TabletSeq(2))
        .expect("commit X");
    assert_eq!(
        pool.active_wal_segment_seq(),
        active_seg,
        "X must stay in active segment"
    );

    let y_offset =
        usize::try_from(fs.metadata(&active_path).expect("meta before Y").len).expect("usize");

    // Post-MANIFEST write Y (seq=3) + commit(Y).
    let y_out = pool.submit_node_write_batch(NodeWriteBatch {
        sub_batches: vec![TabletWriteSubBatch {
            tablet_id: TABLET,
            epoch: EPOCH,
            scope_id: SCOPE,
            sub_batch_id: SubBatchId(3),
            payload_sha256: [0x33; 32],
            series_defs: Vec::new(),
            samples: vec![(def.series_id, 3_000, SampleValue::Float(222.0))],
            exemplars: Vec::new(),
        }],
    });
    assert_eq!(
        y_out.results[0]
            .as_ref()
            .expect("write Y")
            .receipt
            .tablet_seq,
        TabletSeq(3)
    );
    pool.advance_committed_seq(TABLET, EPOCH, TabletSeq(3))
        .expect("commit Y");
    assert_eq!(
        pool.active_wal_segment_seq(),
        active_seg,
        "Y must stay in active segment"
    );

    if also_cover_y_in_manifest {
        // Registering a second tablet publishes an updated MANIFEST whose `manifest_node_lsn`
        // covers X, commit(X), Y, and commit(Y) while leaving all four frames in the active WAL.
        let t2_slots = SlotRange::new(64, 127).expect("t2 slots");
        pool.register_tablet(TabletRegistration::standard(
            ScopeGroupId::SHARED,
            TabletId(2),
            t2_slots,
            EPOCH,
            TabletRole::Primary,
            CoverageManifest::new_full(ScopeGroupId::SHARED, TabletId(2), t2_slots, EPOCH),
        ))
        .expect("register tablet 2 to advance MANIFEST past Y");
        assert_eq!(pool.active_wal_segment_seq(), active_seg);
    }

    drop(pool);

    let full_bytes = read_all_bytes(&fs, &active_path);
    let final_len = full_bytes.len();
    let (x_hdr, _x_payload, x_consumed) =
        TabletWalHeader::decode_frame(&full_bytes[x_offset..]).expect("decode X frame");
    assert_eq!(x_hdr.tablet_seq, TabletSeq(2));
    assert!(x_offset + x_consumed < y_offset);

    // Sanity-check that `orig_y_suffix` begins with intact frame Y followed by commit(Y).
    let (y_hdr, _y_payload, y_consumed) =
        TabletWalHeader::decode_frame(&full_bytes[y_offset..]).expect("decode Y frame");
    assert_eq!(y_hdr.tablet_seq, TabletSeq(3));
    let (cy_hdr, _cy_payload, cy_consumed) =
        TabletWalHeader::decode_frame(&full_bytes[y_offset + y_consumed..])
            .expect("decode commit(Y) frame");
    assert_eq!(cy_hdr.kind, WalFrameKind::CommittedWatermark);
    assert_eq!(y_offset + y_consumed + cy_consumed, final_len);

    PostManifestXYFixture {
        fs,
        clock,
        cfg,
        def,
        active_seg,
        x_offset,
        x_payload_len: x_hdr.payload_len as usize,
        y_offset,
        final_len,
        orig_y_suffix: full_bytes[y_offset..].to_vec(),
    }
}

#[test]
fn counterexample_a_mid_active_segment_payload_bit_flip_fails_closed_and_preserves_y() {
    let fix = build_post_manifest_x_y_fixture(false);
    let seg_path = wal_path(fix.active_seg);

    // Flip exactly 1 bit inside X's payload while keeping X's 48-byte header, length,
    // commit(X), Y, and commit(Y) completely intact.
    let corrupted_fs = fix.fs.crash_image().recover();
    let payload_flip_pos = (fix.x_offset + TABLET_WAL_HEADER_LEN + fix.x_payload_len / 2) as u64;
    flip_single_bit_and_sync(&corrupted_fs, &seg_path, payload_flip_pos, 0x01);

    let cold = corrupted_fs.crash_image().recover();
    let before_open = read_all_bytes(&cold, &seg_path);
    assert_eq!(before_open.len(), fix.final_len);
    assert_eq!(&before_open[fix.y_offset..], fix.orig_y_suffix.as_slice());

    let err = match PersistentTabletPool::open(cold.clone(), ROOT, Arc::clone(&fix.clock), fix.cfg)
    {
        Ok(_) => panic!(
            "Counterexample A: open MUST fail closed instead of truncating confirmed suffix Y"
        ),
        Err(err) => err,
    };
    assert!(
        matches!(err, ContractError::CorruptFormat(_)),
        "expected CorruptFormat on mid-segment payload corruption, got {err:?}"
    );

    // File length and Y's raw frames MUST remain completely preserved on disk.
    let after_open = read_all_bytes(&cold, &seg_path);
    assert_eq!(
        after_open.len(),
        fix.final_len,
        "WAL file must not be truncated on fail-closed open"
    );
    assert_eq!(after_open, before_open);
    assert_eq!(&after_open[fix.y_offset..], fix.orig_y_suffix.as_slice());
}

#[test]
fn counterexample_a_mid_active_segment_header_bit_flip_with_valid_y_fails_closed_and_preserves_y() {
    let fix = build_post_manifest_x_y_fixture(false);
    let seg_path = wal_path(fix.active_seg);

    // Flip 1 bit inside X's 48-byte header (breaking header CRC32C) while leaving commit(X),
    // Y, and commit(Y) intact after X.
    let corrupted_fs = fix.fs.crash_image().recover();
    let header_flip_pos = (fix.x_offset + 8) as u64;
    flip_single_bit_and_sync(&corrupted_fs, &seg_path, header_flip_pos, 0x01);

    let cold = corrupted_fs.crash_image().recover();
    let before_open = read_all_bytes(&cold, &seg_path);
    assert_eq!(before_open.len(), fix.final_len);

    let err = match PersistentTabletPool::open(cold.clone(), ROOT, Arc::clone(&fix.clock), fix.cfg)
    {
        Ok(_) => {
            panic!("mid-segment header corruption with valid successor frames MUST fail closed")
        }
        Err(err) => err,
    };
    assert!(
        matches!(err, ContractError::CorruptFormat(_)),
        "expected CorruptFormat on mid-segment header corruption, got {err:?}"
    );

    let after_open = read_all_bytes(&cold, &seg_path);
    assert_eq!(after_open.len(), fix.final_len);
    assert_eq!(after_open, before_open);
    assert_eq!(&after_open[fix.y_offset..], fix.orig_y_suffix.as_slice());
}

#[test]
fn counterexample_a_control_groups_closed_segment_genuine_torn_tail_and_manifest_covered_y() {
    // Control 1: Closed non-tail segment corruption -> fails closed and preserves bytes.
    {
        let fs = CrashFs::new();
        let clock = Arc::new(SimClock::new(1_000_000_000));
        let cfg = TabletPoolConfig {
            max_wal_segment_bytes: 4096,
            ..TabletPoolConfig::default()
        };
        let mut pool =
            PersistentTabletPool::open(fs.clone(), ROOT, Arc::clone(&clock), cfg).expect("open");
        let slots = SlotRange::new(0, 63).expect("slots");
        pool.register_tablet(TabletRegistration::standard(
            ScopeGroupId::SHARED,
            TABLET,
            slots,
            EPOCH,
            TabletRole::Primary,
            CoverageManifest::new_full(ScopeGroupId::SHARED, TABLET, slots, EPOCH),
        ))
        .expect("register");

        for seq in 1..=2u64 {
            let (def, _) = pool
                .allocate_series(
                    TABLET,
                    SCOPE,
                    SlotId(0),
                    vec![
                        CanonicalLabel::new("__name__", format!("closed_seg_{seq}")).expect("l"),
                        CanonicalLabel::new("pad", "p".repeat(5000)).expect("pad"),
                    ],
                    OriginSeq::ZERO,
                )
                .expect("alloc");
            let out = pool.submit_node_write_batch(NodeWriteBatch {
                sub_batches: vec![TabletWriteSubBatch {
                    tablet_id: TABLET,
                    epoch: EPOCH,
                    scope_id: SCOPE,
                    sub_batch_id: SubBatchId(u128::from(seq)),
                    payload_sha256: [seq as u8; 32],
                    series_defs: vec![def.clone()],
                    samples: vec![(
                        def.series_id,
                        (seq * 1_000) as i64,
                        SampleValue::Float(seq as f64),
                    )],
                    exemplars: Vec::new(),
                }],
            });
            assert!(out.results[0].is_ok());
            pool.advance_committed_seq(TABLET, EPOCH, TabletSeq(seq))
                .expect("commit");
        }
        assert!(
            pool.active_wal_segment_seq() >= 2,
            "expected rotation so wal-1 is a closed non-tail segment"
        );
        drop(pool);

        let closed_path = wal_path(1);
        let closed_fs = fs.crash_image().recover();
        let closed_len = closed_fs.metadata(&closed_path).expect("meta").len;
        flip_single_bit_and_sync(
            &closed_fs,
            &closed_path,
            (hourwing_tablet_contract::WAL_SEGMENT_HEADER_LEN + TABLET_WAL_HEADER_LEN + 4) as u64,
            0x01,
        );
        let cold = closed_fs.crash_image().recover();
        let before = read_all_bytes(&cold, &closed_path);
        assert_eq!(before.len() as u64, closed_len);

        let err = match PersistentTabletPool::open(cold.clone(), ROOT, Arc::clone(&clock), cfg) {
            Ok(_) => panic!("closed non-tail WAL corruption must fail closed"),
            Err(err) => err,
        };
        assert!(
            matches!(err, ContractError::CorruptFormat(_)),
            "expected CorruptFormat on closed segment corruption, got {err:?}"
        );
        assert_eq!(read_all_bytes(&cold, &closed_path), before);
    }

    // Control 2: Genuine torn tail at EOF (both short header and truncated payload) -> truncates
    // only the torn tail and recovers both X (111.0) and Y (222.0) cleanly.
    {
        let fix = build_post_manifest_x_y_fixture(false);
        let seg_path = wal_path(fix.active_seg);

        // Build a synthetic valid frame and slice it halfway through its payload for sub-case 2b.
        let mut fake_body = 999u64.to_le_bytes().to_vec();
        fake_body.extend_from_slice(&[4u8; 64]);
        let fake_hdr = TabletWalHeader::for_payload(
            TABLET,
            EPOCH,
            TabletSeq::ZERO,
            ScopeId::DEFAULT,
            WalFrameKind::CommittedWatermark,
            0,
            0,
            &fake_body,
        )
        .expect("fake header");
        let mut full_fake_frame = Vec::new();
        fake_hdr
            .encode_frame(&fake_body, &mut full_fake_frame)
            .expect("encode fake frame");
        let truncated_payload_tail =
            full_fake_frame[..TABLET_WAL_HEADER_LEN + fake_body.len() / 2].to_vec();

        for torn_bytes in [vec![0xDE, 0xAD, 0xBE, 0xEF, 0x01], truncated_payload_tail] {
            let torn_fs = fix.fs.crash_image().recover();
            let rw = torn_fs.open(&seg_path, Open::RW).expect("open rw");
            write_all_at(&rw, &torn_bytes, fix.final_len as u64).expect("append torn tail");
            rw.sync_all().expect("sync torn tail");
            drop(rw);

            let cold = torn_fs.crash_image().recover();
            let recovered =
                PersistentTabletPool::open(cold.clone(), ROOT, Arc::clone(&fix.clock), fix.cfg)
                    .expect("genuine torn tail at EOF must heal cleanly");

            // Torn tail must have been truncated back to exact `final_len`.
            assert_eq!(
                cold.metadata(&seg_path).expect("meta after heal").len as usize,
                fix.final_len
            );
            let fence = recovered.tablet_fence_state(TABLET).expect("fence");
            assert_eq!(fence.durable_seq, TabletSeq(3));
            assert_eq!(fence.committed_seq, TabletSeq(3));

            let view = recovered
                .open_read_view(TABLET, SCOPE, ReadWatermark::new(EPOCH, TabletSeq(3)))
                .expect("read view");
            let samples = view
                .query_series_samples(fix.def.series_id, CoverageManifest::ALL_TIME)
                .expect("query samples");
            let vals: Vec<(i64, f64)> = samples
                .into_iter()
                .map(|s| match s.value {
                    SampleValue::Float(v) => (s.timestamp_ms, v),
                    other => panic!("unexpected sample value: {other:?}"),
                })
                .collect();
            assert_eq!(vals, vec![(1_000, 100.0), (2_000, 111.0), (3_000, 222.0)]);
        }
    }

    // Control 3: MANIFEST already covers Y -> flipping X's payload fails closed and preserves bytes.
    {
        let fix = build_post_manifest_x_y_fixture(true);
        let seg_path = wal_path(fix.active_seg);

        let corrupted_fs = fix.fs.crash_image().recover();
        let payload_flip_pos =
            (fix.x_offset + TABLET_WAL_HEADER_LEN + fix.x_payload_len / 2) as u64;
        flip_single_bit_and_sync(&corrupted_fs, &seg_path, payload_flip_pos, 0x01);

        let cold = corrupted_fs.crash_image().recover();
        let before_open = read_all_bytes(&cold, &seg_path);
        assert_eq!(before_open.len(), fix.final_len);

        let err =
            match PersistentTabletPool::open(cold.clone(), ROOT, Arc::clone(&fix.clock), fix.cfg) {
                Ok(_) => panic!("MANIFEST-covered Y corruption must fail closed"),
                Err(err) => err,
            };
        assert!(
            matches!(err, ContractError::CorruptFormat(_)),
            "expected CorruptFormat when MANIFEST covers Y, got {err:?}"
        );
        let after_open = read_all_bytes(&cold, &seg_path);
        assert_eq!(after_open.len(), fix.final_len);
        assert_eq!(after_open, before_open);
        assert_eq!(&after_open[fix.y_offset..], fix.orig_y_suffix.as_slice());
    }
}
