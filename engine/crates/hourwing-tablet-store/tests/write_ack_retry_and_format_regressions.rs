// SPDX-License-Identifier: Apache-2.0
//! Regression tests for:
//! 1. Unknown WAL segment format versions and unknown `WalFrameKind` diagnostics reporting the
//!    actual numeric value found without truncating or unlinking the WAL file (`docs/compatibility.md`).
//! 2. Counterexample B: bounded `RetryLedger` deduplication boundaries across a primary/secondary
//!    dual-pool pair (in-window exact bytes, exact TTL expiry, capacity eviction with `max_entries=2`,
//!    and recompressed raw request bytes), verified both live and after L0 checkpoint + crash reopen.

use hourwing_faultfs::{read_exact_at, write_all_at, CrashFs, File, Fs, Open};
use hourwing_tablet_contract::{
    protocol_digest, CanonicalLabel, CommittedReadView, ContractError, CoverageManifest, Epoch,
    NodeReplicateBatch, NodeWriteBatch, OriginSeq, ReadWatermark, RetryLedgerConfig, SampleValue,
    ScopeGroupId, ScopeId, SeriesDef, SeriesId, SimClock, SimStepEngine, SlotId, SlotRange,
    SubBatchId, TabletId, TabletRegistration, TabletReplicateFrame, TabletRole, TabletSeq,
    TabletStorageEngine, TabletWalHeader, TabletWalSegmentHeader, TabletWriteSubBatch, TimedSample,
    WalFrameKind, TABLET_WAL_HEADER_LEN,
};
use hourwing_tablet_store::{
    wal_segment_filename, PersistentTabletPool, TabletPoolConfig, WalRecordPayload,
};
use std::path::{Path, PathBuf};
use std::sync::Arc;

const TABLET: TabletId = TabletId(1);
const EPOCH: Epoch = Epoch(1);
const SCOPE: ScopeId = ScopeId(2);
const TS_TARGET: i64 = 10_000;
const TS_OTHER: i64 = 20_000;

fn wal_path(root: &str, seq: u64) -> PathBuf {
    Path::new(root).join(wal_segment_filename(seq))
}

fn read_all_bytes(fs: &CrashFs, path: &Path) -> Vec<u8> {
    let file = fs.open(path, Open::READ).expect("open read");
    let len = usize::try_from(file.metadata().expect("metadata").len).expect("len fits usize");
    let mut out = vec![0u8; len];
    read_exact_at(&file, &mut out, 0).expect("read exact");
    out
}

fn derive_request_identity(raw_request_bytes: &[u8]) -> (SubBatchId, [u8; 32]) {
    let req_sha = protocol_digest(b"remote-write-request-body-v1", raw_request_bytes);
    let sub_id = SubBatchId::derive(&req_sha, ScopeGroupId::SHARED, TABLET);
    (sub_id, req_sha)
}

#[test]
fn unknown_wal_segment_versions_and_frame_kinds_report_numbers_and_preserve_files() {
    let slots = SlotRange::new(0, 63).expect("slots");

    // Part 1: Two distinct unknown WAL segment format_version values on disk.
    for unknown_ver in [TabletWalSegmentHeader::CURRENT_VERSION + 1, 42u32] {
        let root = "/unknown-seg-ver";
        let fs = CrashFs::new();
        let clock = Arc::new(SimClock::new(1_000_000));
        let cfg = TabletPoolConfig::default();
        let mut pool = PersistentTabletPool::open(fs.clone(), root, Arc::clone(&clock), cfg)
            .expect("open baseline");
        pool.register_tablet(TabletRegistration::standard(
            ScopeGroupId::SHARED,
            TABLET,
            slots,
            EPOCH,
            TabletRole::Secondary,
            CoverageManifest::new_full(ScopeGroupId::SHARED, TABLET, slots, EPOCH),
        ))
        .expect("register tablet");
        drop(pool);

        let header = TabletWalSegmentHeader {
            segment_seq: 2,
            first_node_lsn: 1,
            format_version: unknown_ver,
        };
        let seg2_path = wal_path(root, 2);
        let file = fs.open(&seg2_path, Open::NEW).expect("create wal-2");
        header.write_durable(&file).expect("write unknown header");
        fs.sync_dir(Path::new(root)).expect("sync dir");
        drop(file);

        let before = read_all_bytes(&fs, &seg2_path);
        let cold = fs.crash_image().recover();
        let err = match PersistentTabletPool::open(cold.clone(), root, Arc::clone(&clock), cfg) {
            Ok(_) => panic!("expected UnsupportedFormat for segment version {unknown_ver}"),
            Err(err) => err,
        };
        assert_eq!(
            err,
            ContractError::UnsupportedFormat {
                format: "HWTBWAL1 WAL segment format_version",
                found: unknown_ver,
            }
        );
        let msg = err.to_string();
        assert!(
            msg.contains("HWTBWAL1") && msg.contains(&unknown_ver.to_string()),
            "diagnostic must include format and version {unknown_ver}: {msg}"
        );
        let after = read_all_bytes(&cold, &seg2_path);
        assert_eq!(after.len(), before.len());
        assert_eq!(after, before);
    }

    // Part 2: Two distinct unknown WalFrameKind values with valid CRCs followed by a valid frame.
    for unknown_kind in [7u8, 200u8] {
        let root = "/unknown-frame-kind";
        let fs = CrashFs::new();
        let clock = Arc::new(SimClock::new(1_000_000));
        let cfg = TabletPoolConfig::default();
        let mut pool = PersistentTabletPool::open(fs.clone(), root, Arc::clone(&clock), cfg)
            .expect("open baseline");
        pool.register_tablet(TabletRegistration::standard(
            ScopeGroupId::SHARED,
            TABLET,
            slots,
            EPOCH,
            TabletRole::Secondary,
            CoverageManifest::new_full(ScopeGroupId::SHARED, TABLET, slots, EPOCH),
        ))
        .expect("register tablet");
        drop(pool);

        let seg1_path = wal_path(root, 1);
        let file = fs.open(&seg1_path, Open::RW).expect("open wal-1");
        let offset = file.metadata().expect("meta").len;
        let mut frames = Vec::new();

        // First frame: unknown WalFrameKind with valid payload & header CRCs.
        let mut unknown_body = 1u64.to_le_bytes().to_vec();
        unknown_body.extend_from_slice(&[4, 0]);
        let hdr1 = TabletWalHeader::for_payload(
            TABLET,
            EPOCH,
            TabletSeq::ZERO,
            ScopeId::DEFAULT,
            WalFrameKind::CommittedWatermark,
            0,
            0,
            &unknown_body,
        )
        .expect("hdr1");
        hdr1.encode_frame(&unknown_body, &mut frames)
            .expect("encode frame 1");
        frames[28] = unknown_kind;
        let crc = crc32c::crc32c(&frames[0..TABLET_WAL_HEADER_LEN - 4]);
        frames[TABLET_WAL_HEADER_LEN - 4..TABLET_WAL_HEADER_LEN]
            .copy_from_slice(&crc.to_le_bytes());

        // Second frame: valid AdvanceCommitted record that must not be truncated away.
        let mut commit_body = 2u64.to_le_bytes().to_vec();
        commit_body.extend_from_slice(&[4, 0]);
        let hdr2 = TabletWalHeader::for_payload(
            TABLET,
            EPOCH,
            TabletSeq::ZERO,
            ScopeId::DEFAULT,
            WalFrameKind::CommittedWatermark,
            0,
            0,
            &commit_body,
        )
        .expect("hdr2");
        WalRecordPayload::decode_with_lsn(hdr2, &commit_body).expect("valid successor frame");
        hdr2.encode_frame(&commit_body, &mut frames)
            .expect("encode frame 2");

        write_all_at(&file, &frames, offset).expect("append frames");
        file.sync_all().expect("sync wal-1");
        drop(file);

        let before = read_all_bytes(&fs, &seg1_path);
        let cold = fs.crash_image().recover();
        let err = match PersistentTabletPool::open(cold.clone(), root, Arc::clone(&clock), cfg) {
            Ok(_) => panic!("expected UnsupportedFormat for WalFrameKind {unknown_kind}"),
            Err(err) => err,
        };
        assert_eq!(
            err,
            ContractError::UnsupportedFormat {
                format: "HWTBWAL1 WalFrameKind",
                found: u32::from(unknown_kind),
            }
        );
        let msg = err.to_string();
        assert!(
            msg.contains("WalFrameKind") && msg.contains(&unknown_kind.to_string()),
            "diagnostic must include WalFrameKind and value {unknown_kind}: {msg}"
        );
        let after = read_all_bytes(&cold, &seg1_path);
        assert_eq!(after.len(), before.len());
        assert_eq!(after, before);
    }
}

struct DualPoolHarness {
    clock: Arc<SimClock>,
    cfg: TabletPoolConfig,
    pri_fs: CrashFs,
    sec_fs: CrashFs,
    pri: PersistentTabletPool<CrashFs, SimClock>,
    sec: PersistentTabletPool<CrashFs, SimClock>,
    def: SeriesDef,
}

impl DualPoolHarness {
    fn new(ttl_ms: u64, max_entries: usize) -> Self {
        let clock = Arc::new(SimClock::new(1_000_000_000)); // 1,000 ms
        let cfg = TabletPoolConfig {
            ledger_config: RetryLedgerConfig {
                ttl_ms,
                max_entries,
                max_bytes: 8 * 1024 * 1024,
            },
            ..TabletPoolConfig::default()
        };
        let pri_fs = CrashFs::new();
        let sec_fs = CrashFs::new();
        let mut pri = PersistentTabletPool::open(pri_fs.clone(), "/pri", Arc::clone(&clock), cfg)
            .expect("open primary");
        let mut sec = PersistentTabletPool::open(sec_fs.clone(), "/sec", Arc::clone(&clock), cfg)
            .expect("open secondary");
        let slots = SlotRange::new(0, 63).expect("slots");
        pri.register_tablet(TabletRegistration::standard(
            ScopeGroupId::SHARED,
            TABLET,
            slots,
            EPOCH,
            TabletRole::Primary,
            CoverageManifest::new_full(ScopeGroupId::SHARED, TABLET, slots, EPOCH),
        ))
        .expect("register primary");
        sec.register_tablet(TabletRegistration::standard(
            ScopeGroupId::SHARED,
            TABLET,
            slots,
            EPOCH,
            TabletRole::Secondary,
            CoverageManifest::new_full(ScopeGroupId::SHARED, TABLET, slots, EPOCH),
        ))
        .expect("register secondary");

        let (def, is_new) = pri
            .allocate_series(
                TABLET,
                SCOPE,
                SlotId(0),
                vec![CanonicalLabel::new("__name__", "counterexample_b").expect("label")],
                OriginSeq::ZERO,
            )
            .expect("allocate series");
        assert!(is_new);

        Self {
            clock,
            cfg,
            pri_fs,
            sec_fs,
            pri,
            sec,
            def,
        }
    }

    fn write_and_replicate(
        &mut self,
        raw_wire_bytes: &[u8],
        attach_def: bool,
        timestamp_ms: i64,
        value: f64,
    ) -> (TabletSeq, bool, u64) {
        let (sub_batch_id, payload_sha256) = derive_request_identity(raw_wire_bytes);
        let series_defs = if attach_def {
            vec![self.def.clone()]
        } else {
            Vec::new()
        };
        let pri_out = self.pri.submit_node_write_batch(NodeWriteBatch {
            sub_batches: vec![TabletWriteSubBatch {
                tablet_id: TABLET,
                epoch: EPOCH,
                scope_id: SCOPE,
                sub_batch_id,
                payload_sha256,
                series_defs,
                samples: vec![(self.def.series_id, timestamp_ms, SampleValue::Float(value))],
                exemplars: Vec::new(),
            }],
        });
        let ack = *pri_out.results[0].as_ref().expect("primary write ok");
        if !ack.deduplicated_from_ledger {
            let origin = OriginSeq::new(EPOCH, ack.receipt.tablet_seq, 0);
            let inline_series_defs = if attach_def {
                vec![SeriesDef::new(
                    self.def.scope_id,
                    self.def.series_id,
                    self.def.canonical_labels.clone(),
                    origin,
                )
                .expect("secondary inline def")]
            } else {
                Vec::new()
            };
            let sec_out = self.sec.apply_node_replicate_batch(NodeReplicateBatch {
                frames: vec![TabletReplicateFrame {
                    tablet_id: TABLET,
                    epoch: EPOCH,
                    tablet_seq: ack.receipt.tablet_seq,
                    scope_id: SCOPE,
                    sub_batch_id,
                    payload_sha256,
                    inline_series_defs,
                    samples: vec![TimedSample {
                        series_id: self.def.series_id,
                        timestamp_ms,
                        start_timestamp_ms: 0,
                        value: SampleValue::Float(value),
                        origin,
                    }],
                    exemplars: Vec::new(),
                    piggybacked_committed_seq: ack.receipt.tablet_seq,
                }],
            });
            let sec_ack = *sec_out.results[0].as_ref().expect("secondary replicate ok");
            assert_eq!(sec_ack.durable_seq, ack.receipt.tablet_seq);
            assert_eq!(sec_ack.visible_committed_seq, ack.receipt.tablet_seq);
            self.pri
                .advance_committed_seq(TABLET, EPOCH, ack.receipt.tablet_seq)
                .expect("primary advance committed");
        }
        (
            ack.receipt.tablet_seq,
            ack.deduplicated_from_ledger,
            pri_out.wal_sync_ops,
        )
    }

    fn read_value(
        pool: &PersistentTabletPool<CrashFs, SimClock>,
        series_id: SeriesId,
        committed_seq: TabletSeq,
        timestamp_ms: i64,
    ) -> f64 {
        let view = pool
            .open_read_view(TABLET, SCOPE, ReadWatermark::new(EPOCH, committed_seq))
            .expect("open read view");
        let rows = view
            .query_series_samples(series_id, CoverageManifest::ALL_TIME)
            .expect("query samples");
        let matching: Vec<_> = rows
            .into_iter()
            .filter(|sample| sample.timestamp_ms == timestamp_ms)
            .collect();
        assert_eq!(
            matching.len(),
            1,
            "expected exactly one LWW-resolved sample at timestamp {timestamp_ms}, got {matching:?}"
        );
        match &matching[0].value {
            SampleValue::Float(v) => *v,
            other => panic!("expected Float sample, got {other:?}"),
        }
    }

    fn assert_both_pools_live_and_after_checkpoint_reopen(
        &mut self,
        expected_seq: TabletSeq,
        expected_target_val: f64,
        expected_other_val: Option<f64>,
    ) {
        let pri_fence = self.pri.tablet_fence_state(TABLET).expect("pri fence");
        let sec_fence = self.sec.tablet_fence_state(TABLET).expect("sec fence");
        assert_eq!(pri_fence.durable_seq, expected_seq);
        assert_eq!(pri_fence.committed_seq, expected_seq);
        assert_eq!(sec_fence.durable_seq, expected_seq);
        assert_eq!(sec_fence.committed_seq, expected_seq);

        assert_eq!(
            Self::read_value(&self.pri, self.def.series_id, expected_seq, TS_TARGET),
            expected_target_val
        );
        assert_eq!(
            Self::read_value(&self.sec, self.def.series_id, expected_seq, TS_TARGET),
            expected_target_val
        );
        if let Some(other_val) = expected_other_val {
            assert_eq!(
                Self::read_value(&self.pri, self.def.series_id, expected_seq, TS_OTHER),
                other_val
            );
            assert_eq!(
                Self::read_value(&self.sec, self.def.series_id, expected_seq, TS_OTHER),
                other_val
            );
        }

        // Checkpoint L0 on both pools, simulate power-loss recovery, and verify readback again.
        self.pri.sim_step_checkpoint_l0().expect("pri checkpoint");
        self.sec.sim_step_checkpoint_l0().expect("sec checkpoint");

        let pri_cold = self.pri_fs.crash_image().recover();
        let sec_cold = self.sec_fs.crash_image().recover();
        let reopened_pri =
            PersistentTabletPool::open(pri_cold, "/pri", Arc::clone(&self.clock), self.cfg)
                .expect("reopen primary");
        let reopened_sec =
            PersistentTabletPool::open(sec_cold, "/sec", Arc::clone(&self.clock), self.cfg)
                .expect("reopen secondary");

        assert_eq!(
            reopened_pri
                .tablet_fence_state(TABLET)
                .expect("pf")
                .committed_seq,
            expected_seq
        );
        assert_eq!(
            reopened_sec
                .tablet_fence_state(TABLET)
                .expect("sf")
                .committed_seq,
            expected_seq
        );
        assert_eq!(
            Self::read_value(&reopened_pri, self.def.series_id, expected_seq, TS_TARGET),
            expected_target_val
        );
        assert_eq!(
            Self::read_value(&reopened_sec, self.def.series_id, expected_seq, TS_TARGET),
            expected_target_val
        );
        if let Some(other_val) = expected_other_val {
            assert_eq!(
                Self::read_value(&reopened_pri, self.def.series_id, expected_seq, TS_OTHER),
                other_val
            );
            assert_eq!(
                Self::read_value(&reopened_sec, self.def.series_id, expected_seq, TS_OTHER),
                other_val
            );
        }
    }
}

#[test]
fn counterexample_b_retry_ledger_boundaries_across_dual_pools() {
    const TTL_MS: u64 = 5_000;
    const MAX_ENTRIES: usize = 2;
    const RAW_A: &[u8] = b"snappy-wire-request-A-val-1";
    const RAW_A_RECOMPRESSED: &[u8] = b"snappy-wire-request-A-recompressed-val-1";
    const RAW_B: &[u8] = b"snappy-wire-request-B-val-2";
    const RAW_C: &[u8] = b"snappy-wire-request-C-other-ts";

    // Case 1: In-window exact raw bytes -> deduplicated, newer correction B (2.0) stays winner.
    {
        let mut h = DualPoolHarness::new(TTL_MS, MAX_ENTRIES);
        let (seq_a, dedup_a, sync_a) = h.write_and_replicate(RAW_A, true, TS_TARGET, 1.0);
        assert_eq!((seq_a, dedup_a, sync_a), (TabletSeq(1), false, 1));

        h.clock.advance_ms(1_000);
        let (seq_b, dedup_b, sync_b) = h.write_and_replicate(RAW_B, false, TS_TARGET, 2.0);
        assert_eq!((seq_b, dedup_b, sync_b), (TabletSeq(2), false, 1));

        // 4,999 ms elapsed since A (< 5,000 ms TTL) and ledger has 2 entries (<= max_entries).
        h.clock.advance_ms(TTL_MS - 1_001);
        let (seq_retry, dedup_retry, sync_retry) =
            h.write_and_replicate(RAW_A, false, TS_TARGET, 1.0);
        assert_eq!(
            (seq_retry, dedup_retry, sync_retry),
            (TabletSeq(1), true, 0)
        );

        h.assert_both_pools_live_and_after_checkpoint_reopen(TabletSeq(2), 2.0, None);
    }

    // Case 2: Exact TTL expiry (`now == recorded_at + ttl_ms`) -> fresh sequence, old A (1.0) wins.
    {
        let mut h = DualPoolHarness::new(TTL_MS, MAX_ENTRIES);
        let (seq_a, _, _) = h.write_and_replicate(RAW_A, true, TS_TARGET, 1.0);
        assert_eq!(seq_a, TabletSeq(1));

        h.clock.advance_ms(1_000);
        let (seq_b, _, _) = h.write_and_replicate(RAW_B, false, TS_TARGET, 2.0);
        assert_eq!(seq_b, TabletSeq(2));

        // Exactly 5,000 ms elapsed since A -> A's receipt is expired.
        h.clock.advance_ms(TTL_MS - 1_000);
        let (seq_retry, dedup_retry, sync_retry) =
            h.write_and_replicate(RAW_A, false, TS_TARGET, 1.0);
        assert_eq!(
            (seq_retry, dedup_retry, sync_retry),
            (TabletSeq(3), false, 1)
        );

        h.assert_both_pools_live_and_after_checkpoint_reopen(TabletSeq(3), 1.0, None);
    }

    // Case 3: Capacity eviction (`max_entries = 2`, distinct point C evicts A while still within TTL)
    // -> resending exact bytes of A gets a fresh sequence and overwrites B (2.0) back to A (1.0).
    {
        let mut h = DualPoolHarness::new(TTL_MS, MAX_ENTRIES);
        let (seq_a, _, _) = h.write_and_replicate(RAW_A, true, TS_TARGET, 1.0);
        assert_eq!(seq_a, TabletSeq(1));

        h.clock.advance_ms(100);
        let (seq_b, _, _) = h.write_and_replicate(RAW_B, false, TS_TARGET, 2.0);
        assert_eq!(seq_b, TabletSeq(2));

        h.clock.advance_ms(100);
        let (seq_c, _, _) = h.write_and_replicate(RAW_C, false, TS_OTHER, 99.0);
        assert_eq!(seq_c, TabletSeq(3));

        // Only 300 ms elapsed since A (<< 5,000 ms TTL), but A was evicted by max_entries = 2.
        h.clock.advance_ms(100);
        let (seq_retry, dedup_retry, sync_retry) =
            h.write_and_replicate(RAW_A, false, TS_TARGET, 1.0);
        assert_eq!(
            (seq_retry, dedup_retry, sync_retry),
            (TabletSeq(4), false, 1)
        );

        h.assert_both_pools_live_and_after_checkpoint_reopen(TabletSeq(4), 1.0, Some(99.0));
    }

    // Case 4: Recompressed wire bytes (same logical sample, different raw bytes, well within TTL
    // and capacity) -> new SubBatchId allocates a fresh sequence and overwrites B (2.0) with A (1.0).
    {
        let mut h = DualPoolHarness::new(TTL_MS, MAX_ENTRIES);
        let (seq_a, _, _) = h.write_and_replicate(RAW_A, true, TS_TARGET, 1.0);
        assert_eq!(seq_a, TabletSeq(1));

        h.clock.advance_ms(100);
        let (seq_b, _, _) = h.write_and_replicate(RAW_B, false, TS_TARGET, 2.0);
        assert_eq!(seq_b, TabletSeq(2));

        h.clock.advance_ms(100);
        let (seq_recomp, dedup_recomp, sync_recomp) =
            h.write_and_replicate(RAW_A_RECOMPRESSED, false, TS_TARGET, 1.0);
        assert_eq!(
            (seq_recomp, dedup_recomp, sync_recomp),
            (TabletSeq(3), false, 1)
        );

        h.assert_both_pools_live_and_after_checkpoint_reopen(TabletSeq(3), 1.0, None);
    }
}
