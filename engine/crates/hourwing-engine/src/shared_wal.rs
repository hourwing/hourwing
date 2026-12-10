// SPDX-License-Identifier: Apache-2.0
//! Node-wide shared WAL multiplexing logical tablet streams with single-lane group commit (D12).
//!
//! On-disk format strictly follows [`hourwing_tablet_contract::format`] (`M1-G1` Contract Item 1):
//! - Segment files `{segment_seq:016x}.wal` start with a 32-byte [`TabletWalSegmentHeader`]
//!   (`WAL_MAGIC = b"HWTBWAL1"`, `segment_seq`, `first_node_lsn`, `format_version = 1`, CRC32C).
//! - Each logical frame consists of a 48-byte little-endian [`TabletWalHeader`] (carrying
//!   `(tablet_id, epoch, tablet_seq, scope_id, kind, flags, ordinal_count, payload_len)` and
//!   independent `payload_crc32c` + `header_crc32c`) followed by `payload[payload_len]`.
//!
//! Supports two execution modes:
//! - [`SharedWalMode::BackgroundGroupCommit`]: production double-buffered single committer thread;
//! - [`SharedWalMode::ManualStep`]: deterministic threadless simulation mode driven via
//!   [`SharedWal::step_flush_group`] (D10 M5).

use crate::error::{Error, Result};
use hourwing_faultfs::{protocol::ensure_dir_durable, read_exact_at, write_all_at, File, Fs, Open};
use hourwing_tablet_contract::{
    ContractError, Epoch, NodeWalCheckpointTracker, ScopeId, SimGroupCommitStats, TabletId,
    TabletSeq, TabletWalHeader, TabletWalSegmentHeader, WalFrameKind, WalSegmentSpan,
    MAX_WAL_FRAME_PAYLOAD_BYTES, TABLET_WAL_HEADER_LEN, WAL_DEFINED_FLAGS_MASK,
    WAL_SEGMENT_HEADER_LEN,
};
use parking_lot::{Condvar, Mutex};
use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::thread::JoinHandle;
use std::time::Duration;

/// Configuration for [`SharedWal`].
#[derive(Clone, Debug)]
pub struct SharedWalConfig {
    /// Soft byte limit at which the active segment rotates before writing the next group.
    pub segment_bytes: u64,
    /// Maximum buffered unwritten bytes before appenders wait for space (`BackgroundGroupCommit`)
    /// or receive backpressure (`ManualStep`).
    pub max_buffer_bytes: usize,
    /// Admission limit for a single logical frame payload (`<= MAX_WAL_FRAME_PAYLOAD_BYTES`).
    pub max_frame_payload_bytes: usize,
    /// Optional extra coalescing delay in [`SharedWalMode::BackgroundGroupCommit`] (`0` = none).
    pub max_group_wait: Duration,
}

impl Default for SharedWalConfig {
    fn default() -> Self {
        Self {
            segment_bytes: 64 << 20,
            max_buffer_bytes: 16 << 20,
            max_frame_payload_bytes: MAX_WAL_FRAME_PAYLOAD_BYTES as usize,
            max_group_wait: Duration::ZERO,
        }
    }
}

/// Execution mode of [`SharedWal`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SharedWalMode {
    /// Production mode: single background committer thread performs double-buffer swap,
    /// positional `write_at`, `sync_data`, and atomic publication of durable watermarks.
    BackgroundGroupCommit,
    /// Deterministic simulation mode (D10 M5): spawns zero OS threads; caller explicitly steps
    /// group commit via [`SharedWal::step_flush_group`].
    ManualStep,
}

/// Per-tablet durable state published only after `sync_data` succeeds.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct TabletDurableState {
    pub fenced_epoch: Epoch,
    pub durable_seq: TabletSeq,
}

/// Manifest-supplied baseline state for a tablet prior to WAL replay.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct TabletWalBaseline {
    pub tablet_id: TabletId,
    pub fenced_epoch: Epoch,
    pub durable_seq: TabletSeq,
    pub checkpoint_cut_seq: TabletSeq,
}

/// One validated logical frame replayed during [`SharedWal::open`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RecoveredTabletFrame<'a> {
    pub frame_seq: u64,
    pub segment_seq: u64,
    pub header: TabletWalHeader,
    pub payload: &'a [u8],
}

/// Global and per-tablet durability snapshot of [`SharedWal`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SharedDurableSnapshot {
    /// Exclusive global frame sequence watermark: every frame with `frame_seq < durable_frame_seq` is durable.
    pub durable_frame_seq: u64,
    pub failed: Option<Arc<str>>,
}

/// Sequence assignment/validation policy for a [`SharedWalWrite`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TabletSeqSpec {
    /// Validate exact `tablet_seq`:
    /// - Data frames (`SeriesDef`, `Samples`, `SamplesWithDefs`) require `seq == next_seq`.
    /// - Control frames (`Fence`, `CommittedWatermark`) permit `TabletSeq::ZERO` or `seq <= buffered_seq`.
    Exact(TabletSeq),
    /// Atomically assign the tablet's `next_seq` under the WAL buffer mutex (valid for data frames).
    AssignNext,
}

/// Borrowed logical frame descriptor submitted to [`SharedWal`].
#[derive(Clone, Copy, Debug)]
pub struct SharedWalWrite<'a> {
    pub tablet_id: TabletId,
    pub epoch: Epoch,
    pub seq_spec: TabletSeqSpec,
    pub scope_id: ScopeId,
    pub kind: WalFrameKind,
    pub flags: u8,
    pub ordinal_count: u32,
    pub payload: &'a [u8],
}

impl<'a> SharedWalWrite<'a> {
    /// Constructs a data frame write with an explicit `tablet_seq` to validate (`tablet_seq == next_seq`).
    #[allow(clippy::too_many_arguments)]
    pub const fn data(
        tablet_id: TabletId,
        epoch: Epoch,
        tablet_seq: TabletSeq,
        scope_id: ScopeId,
        kind: WalFrameKind,
        flags: u8,
        ordinal_count: u32,
        payload: &'a [u8],
    ) -> Self {
        Self {
            tablet_id,
            epoch,
            seq_spec: TabletSeqSpec::Exact(tablet_seq),
            scope_id,
            kind,
            flags,
            ordinal_count,
            payload,
        }
    }

    /// Constructs a data frame write that atomically assigns `tablet_seq = next_seq` under the WAL mutex.
    pub const fn data_next_seq(
        tablet_id: TabletId,
        epoch: Epoch,
        scope_id: ScopeId,
        kind: WalFrameKind,
        flags: u8,
        ordinal_count: u32,
        payload: &'a [u8],
    ) -> Self {
        Self {
            tablet_id,
            epoch,
            seq_spec: TabletSeqSpec::AssignNext,
            scope_id,
            kind,
            flags,
            ordinal_count,
            payload,
        }
    }

    /// Constructs a durable epoch fence frame (`tablet_seq = 0`, raises `fenced_epoch = max(fenced_epoch, min_epoch)`).
    pub const fn fence(tablet_id: TabletId, min_epoch: Epoch) -> Self {
        Self {
            tablet_id,
            epoch: min_epoch,
            seq_spec: TabletSeqSpec::Exact(TabletSeq::ZERO),
            scope_id: ScopeId::DEFAULT,
            kind: WalFrameKind::Fence,
            flags: 0,
            ordinal_count: 0,
            payload: b"",
        }
    }

    /// Constructs a committed-watermark control frame (`tablet_seq` may be `0` or `<= buffered_seq`).
    pub const fn watermark(
        tablet_id: TabletId,
        epoch: Epoch,
        committed_seq: TabletSeq,
        payload: &'a [u8],
    ) -> Self {
        Self {
            tablet_id,
            epoch,
            seq_spec: TabletSeqSpec::Exact(committed_seq),
            scope_id: ScopeId::DEFAULT,
            kind: WalFrameKind::CommittedWatermark,
            flags: 0,
            ordinal_count: 0,
            payload,
        }
    }
}

/// Enqueued (not yet synced) ticket returned by [`SharedWal::enqueue_frame`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SharedWalTicket {
    pub frame_seq: u64,
    pub tablet_id: TabletId,
    pub epoch: Epoch,
    pub tablet_seq: TabletSeq,
    pub resulting_fenced_epoch: Epoch,
}

/// Durable receipt returned after `sync_data` completes for a frame.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SharedWalReceipt {
    pub frame_seq: u64,
    pub tablet_id: TabletId,
    pub epoch: Epoch,
    pub tablet_seq: TabletSeq,
    pub fenced_epoch: Epoch,
    pub durable_seq: TabletSeq,
}

/// Result of enqueueing a multi-tablet node batch before waiting for `sync_data`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct EnqueuedNodeBatch {
    pub max_frame_seq: Option<u64>,
    pub items: Vec<std::result::Result<SharedWalTicket, ContractError>>,
}

#[derive(Clone, Copy, Debug)]
struct PreparedWrite<'a> {
    write: SharedWalWrite<'a>,
    payload_len: u32,
    payload_crc32c: u32,
}

#[derive(Clone, Copy, Debug)]
struct TabletBufferState {
    fenced_epoch: Epoch,
    next_seq: TabletSeq,
    /// True if populated solely from WAL replay without an explicit `register_tablet` call yet.
    recovered_only: bool,
}

#[derive(Clone, Copy, Debug)]
struct PendingFrameUpdate {
    tablet_id: TabletId,
    frame_epoch: Epoch,
    frame_tablet_seq: TabletSeq,
    new_fenced_epoch: Epoch,
    new_durable_seq: Option<TabletSeq>,
}

/// Closed historical segment summary retained for [`NodeWalCheckpointTracker`] and fence-epoch reclamation.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ClosedSegmentMeta {
    pub first_frame_seq: u64,
    pub end_frame_seq: u64,
    pub span: WalSegmentSpan,
    /// Highest `epoch` written in this segment per tablet (including `tablet_seq == 0` `Fence` / `CommittedWatermark` frames).
    pub per_tablet_max_epoch: BTreeMap<TabletId, Epoch>,
}

struct SegmentWriter<Fl: File> {
    file: Fl,
    segment_seq: u64,
    first_frame_seq: u64,
    offset: u64,
    next_frame_seq: u64,
    per_tablet_max_seq: BTreeMap<TabletId, TabletSeq>,
    per_tablet_max_epoch: BTreeMap<TabletId, Epoch>,
}

struct Inner {
    buf: Vec<u8>,
    pending_updates: Vec<PendingFrameUpdate>,
    buf_first_frame_seq: u64,
    next_frame_seq: u64,
    tablets: BTreeMap<TabletId, TabletBufferState>,
    checkpoint_tracker: NodeWalCheckpointTracker,
    /// Per-tablet `fenced_epoch` confirmed persisted in the node `HWTBMAN1` Manifest (distinct from
    /// in-WAL `fenced_epoch` so closed segments carrying un-manifested `Fence` frames are never unlinked).
    manifest_fenced_epochs: BTreeMap<TabletId, Epoch>,
    failed: Option<Arc<str>>,
    closing: bool,
    groups: u64,
    space_waiters: u32,
}

struct DurableStore {
    durable_frame_seq: u64,
    tablets: BTreeMap<TabletId, TabletDurableState>,
    failed: Option<Arc<str>>,
}

struct Shared<F: Fs> {
    fs: F,
    dir: PathBuf,
    cfg: SharedWalConfig,
    mode: SharedWalMode,
    // Lock acquisition order (never invert):
    // reclaim_lock -> writer -> segments -> inner -> durable
    reclaim_lock: Mutex<()>,
    writer: Mutex<SegmentWriter<F::File>>,
    segments: Mutex<Vec<ClosedSegmentMeta>>,
    inner: Mutex<Inner>,
    durable: Mutex<DurableStore>,
    cv_work: Condvar,
    cv_space: Condvar,
    cv_durable: Condvar,
    watch: tokio::sync::watch::Sender<SharedDurableSnapshot>,
}

/// Node-wide shared WAL multiplexing multiple logical tablet streams onto one group-commit pipeline.
pub struct SharedWal<F: Fs + Clone + 'static> {
    shared: Arc<Shared<F>>,
    committer: Mutex<Option<JoinHandle<()>>>,
    recovered_segments: Option<(u64, u64)>,
}

fn seg_name(seq: u64) -> String {
    format!("{seq:016x}.wal")
}

fn parse_seg_name(name: &str) -> Option<u64> {
    let hex = name.strip_suffix(".wal")?;
    if hex.len() != 16
        || !hex
            .bytes()
            .all(|b| b.is_ascii_hexdigit() && !b.is_ascii_uppercase())
    {
        return None;
    }
    u64::from_str_radix(hex, 16).ok()
}

fn u32_at(b: &[u8], at: usize) -> u32 {
    let mut arr = [0u8; 4];
    arr.copy_from_slice(&b[at..at + 4]);
    u32::from_le_bytes(arr)
}

fn u64_at(b: &[u8], at: usize) -> u64 {
    let mut arr = [0u8; 8];
    arr.copy_from_slice(&b[at..at + 8]);
    u64::from_le_bytes(arr)
}

fn all_zero(b: &[u8]) -> bool {
    b.iter().all(|&x| x == 0)
}

fn contract_err_to_engine(err: ContractError) -> Error {
    match err {
        ContractError::CorruptFormat(msg) => Error::corrupt(msg),
        ContractError::StorageIo(msg) => Error::Io(msg.into()),
        other => Error::invalid(other.to_string()),
    }
}

#[derive(Clone, Copy, Debug)]
struct WalStreamTabletSpan {
    max_epoch: Epoch,
    first_data_seq: Option<TabletSeq>,
    last_data_seq: TabletSeq,
}

fn should_replay_frame(hdr: &TabletWalHeader, baseline: Option<&TabletWalBaseline>) -> bool {
    let Some(b) = baseline else {
        return true;
    };
    if hdr.kind.requires_nonzero_seq() {
        hdr.tablet_seq > b.checkpoint_cut_seq
    } else if hdr.kind == WalFrameKind::Fence {
        hdr.epoch > b.fenced_epoch
    } else {
        (hdr.tablet_seq > TabletSeq::ZERO && hdr.tablet_seq > b.checkpoint_cut_seq)
            || hdr.epoch > b.fenced_epoch
    }
}

impl<F: Fs + Clone + 'static> SharedWal<F> {
    /// Opens or initializes a [`SharedWal`] in `dir`, scanning and validating all existing
    /// `HWTBWAL1` segments, safely truncating any torn tail or zero padding in the newest segment,
    /// calling `apply` on every valid frame in global order, and opening a fresh active segment.
    pub fn open(
        fs: F,
        dir: &Path,
        cfg: SharedWalConfig,
        mode: SharedWalMode,
        apply: impl FnMut(RecoveredTabletFrame<'_>) -> Result<()>,
    ) -> Result<Self> {
        Self::open_with_baselines(fs, dir, cfg, mode, &[], apply)
    }

    /// Opens [`SharedWal`] seeded with manifest-level per-tablet baselines (`fenced_epoch`,
    /// `durable_seq`, and `checkpoint_cut_seq`) prior to replaying surviving WAL segments.
    pub fn open_with_baselines(
        fs: F,
        dir: &Path,
        cfg: SharedWalConfig,
        mode: SharedWalMode,
        baselines: &[TabletWalBaseline],
        mut apply: impl FnMut(RecoveredTabletFrame<'_>) -> Result<()>,
    ) -> Result<Self> {
        if cfg.segment_bytes == 0
            || cfg.max_buffer_bytes == 0
            || cfg.max_frame_payload_bytes == 0
            || cfg.max_frame_payload_bytes > MAX_WAL_FRAME_PAYLOAD_BYTES as usize
        {
            return Err(Error::invalid(format!("invalid SharedWalConfig: {cfg:?}")));
        }

        let mut baseline_map: BTreeMap<TabletId, TabletWalBaseline> = BTreeMap::new();
        let mut checkpoint_tracker = NodeWalCheckpointTracker::new();
        let mut manifest_fenced_epochs: BTreeMap<TabletId, Epoch> = BTreeMap::new();

        for &b in baselines {
            if !b.tablet_id.is_valid() || !b.fenced_epoch.is_nonzero() {
                return Err(Error::invalid(
                    "baseline tablet_id and fenced_epoch must be >= 1",
                ));
            }
            if b.checkpoint_cut_seq > b.durable_seq {
                return Err(Error::invalid(
                    "baseline checkpoint_cut_seq cannot exceed durable_seq",
                ));
            }
            if baseline_map.insert(b.tablet_id, b).is_some() {
                return Err(Error::invalid("duplicate tablet_id in SharedWal baselines"));
            }
            checkpoint_tracker
                .upsert_tablet_cut(b.tablet_id, b.checkpoint_cut_seq)
                .map_err(contract_err_to_engine)?;
            manifest_fenced_epochs.insert(b.tablet_id, b.fenced_epoch);
        }

        // Contract 5: always ensure directory and re-sync parent even when `dir` already exists.
        ensure_dir_durable(&fs, dir)
            .map_err(|e| Error::io(format!("ensure SharedWal dir {}", dir.display()), e))?;

        let mut segs = list_segments(&fs, dir)?;
        segs.sort_unstable();
        for w in segs.windows(2) {
            if w[1] != w[0] + 1 {
                return Err(Error::corrupt(format!(
                    "SharedWal segment sequence gap between {} and {}",
                    w[0], w[1]
                )));
            }
        }

        // Stream-scan WAL segments independently of `baselines` so historical pre-checkpoint or
        // earlier-epoch frames retained in old segments (held by a slower co-located tablet)
        // validate cleanly against WAL-internal continuity, then reconcile with `baseline_map`.
        let mut wal_stream_tablets: BTreeMap<TabletId, WalStreamTabletSpan> = BTreeMap::new();
        let mut closed_segments: Vec<ClosedSegmentMeta> = Vec::new();
        let mut expected_frame_seq: Option<u64> = None;
        let seg_count = segs.len();
        let mut data = Vec::new();
        let mut removed_seq: Option<u64> = None;

        for (idx, &seg_seq) in segs.iter().enumerate() {
            let newest = idx + 1 == seg_count;
            let path = dir.join(seg_name(seg_seq));
            match recover_segment(
                &fs,
                &path,
                seg_seq,
                newest,
                &mut data,
                &baseline_map,
                &mut wal_stream_tablets,
            )? {
                RecoveredSegment::Removed => {
                    debug_assert!(newest);
                    removed_seq = Some(seg_seq);
                }
                RecoveredSegment::Valid {
                    first_frame_seq,
                    frames,
                    per_tablet_max_seq,
                    per_tablet_max_epoch,
                } => {
                    if let Some(exp) = expected_frame_seq {
                        if first_frame_seq != exp {
                            return Err(Error::corrupt(format!(
                                "SharedWal segment {seg_seq} starts at frame_seq {first_frame_seq}, expected {exp}"
                            )));
                        }
                    }
                    let mut frame_seq = first_frame_seq;
                    for (hdr, payload_off, payload_len) in frames {
                        if should_replay_frame(&hdr, baseline_map.get(&hdr.tablet_id)) {
                            let payload = &data[payload_off..payload_off + payload_len];
                            apply(RecoveredTabletFrame {
                                frame_seq,
                                segment_seq: seg_seq,
                                header: hdr,
                                payload,
                            })?;
                        }
                        frame_seq = frame_seq
                            .checked_add(1)
                            .ok_or_else(|| Error::corrupt("SharedWal frame_seq overflow"))?;
                    }
                    expected_frame_seq = Some(frame_seq);
                    closed_segments.push(ClosedSegmentMeta {
                        first_frame_seq,
                        end_frame_seq: frame_seq,
                        span: WalSegmentSpan {
                            segment_seq: seg_seq,
                            per_tablet_max_seq,
                        },
                        per_tablet_max_epoch,
                    });
                }
            }
        }

        // Reconcile WAL stream spans with Manifest baselines (detecting any missing uncheckpointed
        // prefix or truncated durable tail) and compute merged `(fenced_epoch, durable_seq)`.
        let all_tids: BTreeSet<TabletId> = baseline_map
            .keys()
            .copied()
            .chain(wal_stream_tablets.keys().copied())
            .collect();

        let mut merged_tablets: BTreeMap<TabletId, (Epoch, TabletSeq, bool)> = BTreeMap::new();
        for tid in all_tids {
            match (baseline_map.get(&tid), wal_stream_tablets.get(&tid)) {
                (Some(b), Some(w)) => {
                    let wal_last = match w.first_data_seq {
                        Some(wal_first) => {
                            let max_allowed_first = b
                                .checkpoint_cut_seq
                                .0
                                .checked_add(1)
                                .ok_or_else(|| Error::corrupt("checkpoint_cut_seq overflow"))?;
                            if wal_first.0 > max_allowed_first {
                                return Err(Error::corrupt(format!(
                                    "SharedWal gap on tablet {}: checkpoint_cut_seq is {}, but earliest surviving WAL frame is {}",
                                    tid.0, b.checkpoint_cut_seq.0, wal_first.0
                                )));
                            }
                            if w.last_data_seq < b.durable_seq {
                                return Err(Error::corrupt(format!(
                                    "SharedWal ends at seq {} on tablet {} but baseline requires durable_seq {}",
                                    w.last_data_seq.0, tid.0, b.durable_seq.0
                                )));
                            }
                            w.last_data_seq
                        }
                        None => {
                            if b.durable_seq > b.checkpoint_cut_seq {
                                return Err(Error::corrupt(format!(
                                    "SharedWal has no data frames for tablet {} but baseline requires durable_seq {} above checkpoint_cut_seq {}",
                                    tid.0, b.durable_seq.0, b.checkpoint_cut_seq.0
                                )));
                            }
                            TabletSeq::ZERO
                        }
                    };
                    let merged_fenced = b.fenced_epoch.max(w.max_epoch);
                    let merged_durable = b.durable_seq.max(wal_last);
                    merged_tablets.insert(tid, (merged_fenced, merged_durable, true));
                }
                (Some(b), None) => {
                    if b.durable_seq > b.checkpoint_cut_seq {
                        return Err(Error::corrupt(format!(
                            "SharedWal has no frames for tablet {} but baseline requires uncheckpointed durable_seq {} > checkpoint_cut_seq {}",
                            tid.0, b.durable_seq.0, b.checkpoint_cut_seq.0
                        )));
                    }
                    merged_tablets.insert(tid, (b.fenced_epoch, b.durable_seq, true));
                }
                (None, Some(w)) => {
                    let wal_last = w
                        .first_data_seq
                        .map_or(TabletSeq::ZERO, |_| w.last_data_seq);
                    merged_tablets.insert(tid, (w.max_epoch, wal_last, false));
                }
                (None, None) => unreachable!(),
            }
        }

        let recovered_segments = closed_segments
            .first()
            .zip(closed_segments.last())
            .map(|(first, last)| (first.span.segment_seq, last.span.segment_seq));

        let end_frame_seq = expected_frame_seq.unwrap_or(0);
        if end_frame_seq > u64::MAX / 2 {
            return Err(Error::corrupt("SharedWal frame_seq space exhausted"));
        }

        let next_seg_seq = match (closed_segments.last(), removed_seq) {
            (_, Some(r)) => r,
            (Some(last), None) => last
                .span
                .segment_seq
                .checked_add(1)
                .ok_or_else(|| Error::corrupt("SharedWal segment_seq space exhausted"))?,
            (None, None) => 0,
        };

        // Re-sync every surviving segment and the directory before declaring recovered state durable
        // (prevents double-crash page-cache loss across process restarts).
        for seg in &closed_segments {
            let path = dir.join(seg_name(seg.span.segment_seq));
            fs.open(&path, Open::READ)
                .and_then(|f| f.sync_all())
                .map_err(|e| {
                    Error::io(
                        format!("sync recovered SharedWal segment {}", path.display()),
                        e,
                    )
                })?;
        }
        fs.sync_dir(dir)
            .map_err(|e| Error::io(format!("sync SharedWal dir {}", dir.display()), e))?;

        // Populate buffered and durable per-tablet state from reconciled baselines + WAL spans.
        let mut buf_tablets = BTreeMap::new();
        let mut durable_tablets = BTreeMap::new();
        for (tid, (fenced_epoch, durable_seq, was_explicit)) in merged_tablets {
            let next_seq = durable_seq.checked_next().map_err(contract_err_to_engine)?;
            if !was_explicit {
                checkpoint_tracker
                    .upsert_tablet_cut(tid, TabletSeq::ZERO)
                    .map_err(contract_err_to_engine)?;
                manifest_fenced_epochs.insert(tid, Epoch::ZERO);
            }
            buf_tablets.insert(
                tid,
                TabletBufferState {
                    fenced_epoch,
                    next_seq,
                    recovered_only: !was_explicit,
                },
            );
            durable_tablets.insert(
                tid,
                TabletDurableState {
                    fenced_epoch,
                    durable_seq,
                },
            );
        }

        // Always start a fresh segment; never append to a recovered segment.
        let (file, active_seg_seq) = create_segment(&fs, dir, next_seg_seq, end_frame_seq)?;
        let snapshot = SharedDurableSnapshot {
            durable_frame_seq: end_frame_seq,
            failed: None,
        };
        let (watch, _) = tokio::sync::watch::channel(snapshot);

        let shared = Arc::new(Shared {
            fs,
            dir: dir.to_path_buf(),
            cfg,
            mode,
            reclaim_lock: Mutex::new(()),
            writer: Mutex::new(SegmentWriter {
                file,
                segment_seq: active_seg_seq,
                first_frame_seq: end_frame_seq,
                offset: WAL_SEGMENT_HEADER_LEN as u64,
                next_frame_seq: end_frame_seq,
                per_tablet_max_seq: BTreeMap::new(),
                per_tablet_max_epoch: BTreeMap::new(),
            }),
            segments: Mutex::new(closed_segments),
            inner: Mutex::new(Inner {
                buf: Vec::new(),
                pending_updates: Vec::new(),
                buf_first_frame_seq: end_frame_seq,
                next_frame_seq: end_frame_seq,
                tablets: buf_tablets,
                checkpoint_tracker,
                manifest_fenced_epochs,
                failed: None,
                closing: false,
                groups: 0,
                space_waiters: 0,
            }),
            durable: Mutex::new(DurableStore {
                durable_frame_seq: end_frame_seq,
                tablets: durable_tablets,
                failed: None,
            }),
            cv_work: Condvar::new(),
            cv_space: Condvar::new(),
            cv_durable: Condvar::new(),
            watch,
        });

        let committer = match mode {
            SharedWalMode::BackgroundGroupCommit => {
                let s2 = shared.clone();
                let handle = std::thread::Builder::new()
                    .name("hourwing-shared-wal".into())
                    .spawn(move || committer_loop(s2))
                    .map_err(|e| Error::io("spawn SharedWal committer", e))?;
                Some(handle)
            }
            SharedWalMode::ManualStep => None,
        };

        Ok(Self {
            shared,
            committer: Mutex::new(committer),
            recovered_segments,
        })
    }

    /// Execution mode of this [`SharedWal`].
    pub fn mode(&self) -> SharedWalMode {
        self.shared.mode
    }

    /// Range `(first_seg_seq, last_seg_seq)` of historical segments recovered at open time, if any.
    pub fn recovered_segments(&self) -> Option<(u64, u64)> {
        self.recovered_segments
    }

    /// Registers an active tablet with its initial `fenced_epoch` and `durable_seq`.
    ///
    /// If `tablet_id` was already discovered during WAL replay at `open` (and not yet explicitly
    /// registered), merges `initial_fenced_epoch` (`max`) and sets its initial `checkpoint_cut_seq`
    /// to `initial_durable_seq` provided `initial_durable_seq <= recovered.durable_seq`.
    pub fn register_tablet(
        &self,
        tablet_id: TabletId,
        initial_fenced_epoch: Epoch,
        initial_durable_seq: TabletSeq,
    ) -> Result<()> {
        if !tablet_id.is_valid() || !initial_fenced_epoch.is_nonzero() {
            return Err(Error::invalid(
                "register_tablet requires tablet_id >= 1 and initial_fenced_epoch >= 1",
            ));
        }
        let next_seq = initial_durable_seq
            .checked_next()
            .map_err(contract_err_to_engine)?;

        let s = &self.shared;
        let mut g = s.inner.lock();
        if let Some(f) = &g.failed {
            return Err(Error::Failed(f.clone()));
        }
        if g.closing {
            return Err(Error::Closed);
        }

        if let Some(existing) = g.tablets.get_mut(&tablet_id) {
            if !existing.recovered_only {
                return Err(Error::invalid(format!(
                    "tablet {} is already registered",
                    tablet_id.0
                )));
            }
            let recovered_durable = TabletSeq(existing.next_seq.0.saturating_sub(1));
            if initial_durable_seq > recovered_durable {
                return Err(Error::invalid(format!(
                    "initial_durable_seq {} exceeds WAL-recovered durable_seq {} for tablet {}",
                    initial_durable_seq.0, recovered_durable.0, tablet_id.0
                )));
            }
            existing.fenced_epoch = existing.fenced_epoch.max(initial_fenced_epoch);
            existing.recovered_only = false;
            let merged_fenced = existing.fenced_epoch;
            g.checkpoint_tracker
                .upsert_tablet_cut(tablet_id, initial_durable_seq)
                .map_err(contract_err_to_engine)?;
            let mf = g
                .manifest_fenced_epochs
                .entry(tablet_id)
                .or_insert(Epoch::ZERO);
            *mf = (*mf).max(initial_fenced_epoch);
            let mut d = s.durable.lock();
            if let Some(dst) = d.tablets.get_mut(&tablet_id) {
                dst.fenced_epoch = dst.fenced_epoch.max(merged_fenced);
            }
            return Ok(());
        }

        g.checkpoint_tracker
            .upsert_tablet_cut(tablet_id, initial_durable_seq)
            .map_err(contract_err_to_engine)?;
        g.manifest_fenced_epochs
            .insert(tablet_id, initial_fenced_epoch);
        g.tablets.insert(
            tablet_id,
            TabletBufferState {
                fenced_epoch: initial_fenced_epoch,
                next_seq,
                recovered_only: false,
            },
        );
        let mut d = s.durable.lock();
        d.tablets.insert(
            tablet_id,
            TabletDurableState {
                fenced_epoch: initial_fenced_epoch,
                durable_seq: initial_durable_seq,
            },
        );
        Ok(())
    }

    /// Unregisters a migrated-out or deleted tablet, immediately releasing its
    /// `checkpoint_cut_seq` and `manifest_fenced_epoch` holds on closed WAL segments (D12).
    pub fn unregister_tablet(&self, tablet_id: TabletId) -> Result<bool> {
        let s = &self.shared;
        let mut g = s.inner.lock();
        if let Some(f) = &g.failed {
            return Err(Error::Failed(f.clone()));
        }
        if g.closing {
            return Err(Error::Closed);
        }
        let existed = g.tablets.remove(&tablet_id).is_some();
        g.checkpoint_tracker.unregister_tablet(tablet_id);
        g.manifest_fenced_epochs.remove(&tablet_id);
        let mut d = s.durable.lock();
        d.tablets.remove(&tablet_id);
        Ok(existed)
    }

    /// Returns the Manifest-persisted `fenced_epoch` currently recorded for `tablet_id`.
    pub fn tablet_manifest_fenced_epoch(&self, tablet_id: TabletId) -> Result<Option<Epoch>> {
        let g = self.shared.inner.lock();
        if let Some(f) = &g.failed {
            return Err(Error::Failed(f.clone()));
        }
        Ok(g.manifest_fenced_epochs.get(&tablet_id).copied())
    }

    /// Returns the durable `(fenced_epoch, durable_seq)` for `tablet_id` (fails if WAL fail-stopped).
    pub fn tablet_durable_state(&self, tablet_id: TabletId) -> Result<Option<TabletDurableState>> {
        let d = self.shared.durable.lock();
        if let Some(f) = &d.failed {
            return Err(Error::Failed(f.clone()));
        }
        Ok(d.tablets.get(&tablet_id).copied())
    }

    /// Snapshot of all registered tablets' durable `(fenced_epoch, durable_seq)` states.
    pub fn all_tablet_durable_states(&self) -> Result<BTreeMap<TabletId, TabletDurableState>> {
        let d = self.shared.durable.lock();
        if let Some(f) = &d.failed {
            return Err(Error::Failed(f.clone()));
        }
        Ok(d.tablets.clone())
    }

    /// Global durability snapshot (`durable_frame_seq` and fail-stop status).
    pub fn durable_snapshot(&self) -> SharedDurableSnapshot {
        let d = self.shared.durable.lock();
        SharedDurableSnapshot {
            durable_frame_seq: d.durable_frame_seq,
            failed: d.failed.clone(),
        }
    }

    /// Next global `frame_seq` to be assigned under the append mutex.
    pub fn next_frame_seq(&self) -> u64 {
        self.shared.inner.lock().next_frame_seq
    }

    /// Total number of completed group-commit flushes since open.
    pub fn groups(&self) -> u64 {
        self.shared.inner.lock().groups
    }

    /// Number of appenders currently blocked waiting for buffer space.
    pub fn space_waiters(&self) -> u32 {
        self.shared.inner.lock().space_waiters
    }

    /// Total live segment count on disk (closed historical segments + 1 active segment).
    pub fn segment_count(&self) -> usize {
        self.shared.segments.lock().len() + 1
    }

    /// Returns metadata of all closed historical segments currently retained on disk.
    pub fn closed_segments(&self) -> Vec<ClosedSegmentMeta> {
        self.shared.segments.lock().clone()
    }

    /// Snapshot of the internal [`NodeWalCheckpointTracker`].
    pub fn checkpoint_tracker_snapshot(&self) -> NodeWalCheckpointTracker {
        self.shared.inner.lock().checkpoint_tracker.clone()
    }

    /// Enqueues a single frame into the group-commit buffer without waiting for `sync_data`.
    pub fn enqueue_frame(&self, write: SharedWalWrite<'_>) -> Result<SharedWalTicket> {
        let prepared = self.prepare_write(write)?;
        let s = &self.shared;
        let mut g = s.inner.lock();
        wait_for_buffer_space(s, &mut g)?;

        let ticket = validate_and_append_one(&mut g, prepared).map_err(contract_err_to_engine)?;
        let should_wake = s.mode == SharedWalMode::BackgroundGroupCommit;
        drop(g);
        if should_wake {
            s.cv_work.notify_one();
        }
        Ok(ticket)
    }

    /// Appends a single frame and waits for its group commit `sync_data` to complete.
    ///
    /// Intended for [`SharedWalMode::BackgroundGroupCommit`]; in [`SharedWalMode::ManualStep`]
    /// use [`Self::enqueue_frame`] + [`Self::step_flush_group`] + [`Self::wait_durable`].
    pub fn append_frame(&self, write: SharedWalWrite<'_>) -> Result<SharedWalReceipt> {
        if self.shared.mode == SharedWalMode::ManualStep {
            return Err(Error::invalid(
                "append_frame blocks on background group commit; use enqueue_frame + step_flush_group in ManualStep mode",
            ));
        }
        let ticket = self.enqueue_frame(write)?;
        self.wait_durable(ticket.frame_seq)?;
        self.receipt_from_ticket(ticket)
    }

    /// Appends a durable `WalFrameKind::Fence` barrier raising `fenced_epoch = max(fenced_epoch, min_epoch)`.
    pub fn fence_tablet(&self, tablet_id: TabletId, min_epoch: Epoch) -> Result<Epoch> {
        let receipt = self.append_frame(SharedWalWrite::fence(tablet_id, min_epoch))?;
        Ok(receipt.fenced_epoch)
    }

    /// Enqueues a node-coalesced multi-tablet batch under a single lock hold (D12).
    ///
    /// Each sub-batch is validated against its tablet's `(fenced_epoch, next_seq)` in order;
    /// valid sub-batches are encoded contiguously into the shared group-commit buffer while
    /// per-tablet `ContractError` rejections (e.g., `StaleEpoch`, `NonContiguousTabletSeq`)
    /// are returned in-place without poisoning valid sibling tablets.
    pub fn enqueue_node_batch(&self, writes: &[SharedWalWrite<'_>]) -> Result<EnqueuedNodeBatch> {
        if writes.is_empty() {
            let d = self.shared.durable.lock();
            if let Some(f) = &d.failed {
                return Err(Error::Failed(f.clone()));
            }
            return Ok(EnqueuedNodeBatch {
                max_frame_seq: None,
                items: Vec::new(),
            });
        }

        // Pre-validate payload bounds and compute payload CRC32C outside the shared WAL mutex.
        let mut prepared = Vec::with_capacity(writes.len());
        let mut total_bytes = 0usize;
        for &w in writes {
            let p = self.prepare_write(w)?;
            total_bytes = total_bytes
                .checked_add(TABLET_WAL_HEADER_LEN + p.payload_len as usize)
                .ok_or_else(|| Error::invalid("coalesced batch byte size overflow"))?;
            prepared.push(p);
        }

        let s = &self.shared;
        let mut g = s.inner.lock();
        wait_for_buffer_space(s, &mut g)?;
        g.buf.reserve(total_bytes);

        let mut max_frame_seq = None;
        let mut items = Vec::with_capacity(prepared.len());
        for p in prepared {
            match validate_and_append_one(&mut g, p) {
                Ok(ticket) => {
                    max_frame_seq = Some(ticket.frame_seq);
                    items.push(Ok(ticket));
                }
                Err(ce) => items.push(Err(ce)),
            }
        }
        let should_wake = max_frame_seq.is_some() && s.mode == SharedWalMode::BackgroundGroupCommit;
        drop(g);
        if should_wake {
            s.cv_work.notify_one();
        }
        Ok(EnqueuedNodeBatch {
            max_frame_seq,
            items,
        })
    }

    /// Submits a node-coalesced multi-tablet batch (D12), encoding all valid sub-batches under
    /// one lock hold and waiting once on the shared group-commit `sync_data`.
    pub fn submit_node_batch(
        &self,
        writes: &[SharedWalWrite<'_>],
    ) -> Result<Vec<std::result::Result<SharedWalReceipt, ContractError>>> {
        if self.shared.mode == SharedWalMode::ManualStep {
            return Err(Error::invalid(
                "submit_node_batch blocks on background group commit; use enqueue_node_batch + step_flush_group in ManualStep mode",
            ));
        }
        let enqueued = self.enqueue_node_batch(writes)?;
        if let Some(max_seq) = enqueued.max_frame_seq {
            self.wait_durable(max_seq)?;
        }
        self.resolve_enqueued_batch(enqueued)
    }

    /// Resolves an [`EnqueuedNodeBatch`] into durable receipts once its `max_frame_seq` has been synced.
    pub fn resolve_enqueued_batch(
        &self,
        enqueued: EnqueuedNodeBatch,
    ) -> Result<Vec<std::result::Result<SharedWalReceipt, ContractError>>> {
        let d = self.shared.durable.lock();
        if let Some(f) = &d.failed {
            return Err(Error::Failed(f.clone()));
        }
        if let Some(max_seq) = enqueued.max_frame_seq {
            if max_seq >= d.durable_frame_seq {
                return Err(Error::invalid(
                    "enqueued batch has not been flushed to durable storage yet",
                ));
            }
        }
        let mut out = Vec::with_capacity(enqueued.items.len());
        for item in enqueued.items {
            match item {
                Ok(ticket) => {
                    let durable_seq = d
                        .tablets
                        .get(&ticket.tablet_id)
                        .map_or(ticket.tablet_seq, |st| st.durable_seq);
                    let fenced_epoch = d
                        .tablets
                        .get(&ticket.tablet_id)
                        .map_or(ticket.resulting_fenced_epoch, |st| st.fenced_epoch);
                    out.push(Ok(SharedWalReceipt {
                        frame_seq: ticket.frame_seq,
                        tablet_id: ticket.tablet_id,
                        epoch: ticket.epoch,
                        tablet_seq: ticket.tablet_seq,
                        fenced_epoch,
                        durable_seq,
                    }));
                }
                Err(ce) => out.push(Err(ce)),
            }
        }
        Ok(out)
    }

    /// All-or-nothing atomic multi-tablet enqueue: validates every frame in `writes` under a
    /// single lock hold first; if any frame fails validation, zero frames are appended.
    pub fn enqueue_atomic_batch(
        &self,
        writes: &[SharedWalWrite<'_>],
    ) -> Result<Vec<SharedWalTicket>> {
        if writes.is_empty() {
            let d = self.shared.durable.lock();
            if let Some(f) = &d.failed {
                return Err(Error::Failed(f.clone()));
            }
            return Ok(Vec::new());
        }

        let mut prepared = Vec::with_capacity(writes.len());
        let mut total_bytes = 0usize;
        for &w in writes {
            let p = self.prepare_write(w)?;
            total_bytes = total_bytes
                .checked_add(TABLET_WAL_HEADER_LEN + p.payload_len as usize)
                .ok_or_else(|| Error::invalid("atomic batch byte size overflow"))?;
            prepared.push(p);
        }

        let s = &self.shared;
        let mut g = s.inner.lock();
        wait_for_buffer_space(s, &mut g)?;

        // Dry-run validation over shadow per-tablet states so a later failure leaves zero side effects.
        let mut shadow: BTreeMap<TabletId, TabletBufferState> = BTreeMap::new();
        for p in &prepared {
            let cur = match shadow.get(&p.write.tablet_id).copied() {
                Some(st) => st,
                None => *g.tablets.get(&p.write.tablet_id).ok_or_else(|| {
                    contract_err_to_engine(ContractError::UnknownTablet(p.write.tablet_id))
                })?,
            };
            let (_, updated) =
                validate_against_state(cur, p.write).map_err(contract_err_to_engine)?;
            shadow.insert(p.write.tablet_id, updated);
        }

        g.buf.reserve(total_bytes);
        let mut tickets = Vec::with_capacity(prepared.len());
        for p in prepared {
            let ticket = validate_and_append_one(&mut g, p).map_err(contract_err_to_engine)?;
            tickets.push(ticket);
        }
        let should_wake = s.mode == SharedWalMode::BackgroundGroupCommit;
        drop(g);
        if should_wake {
            s.cv_work.notify_one();
        }
        Ok(tickets)
    }

    /// Submits an all-or-nothing atomic multi-tablet batch and waits once for `sync_data`.
    pub fn submit_atomic_batch(
        &self,
        writes: &[SharedWalWrite<'_>],
    ) -> Result<Vec<SharedWalReceipt>> {
        if self.shared.mode == SharedWalMode::ManualStep {
            return Err(Error::invalid(
                "submit_atomic_batch blocks on background group commit; use enqueue_atomic_batch + step_flush_group in ManualStep mode",
            ));
        }
        let tickets = self.enqueue_atomic_batch(writes)?;
        if let Some(last) = tickets.last() {
            self.wait_durable(last.frame_seq)?;
        }
        let d = self.shared.durable.lock();
        if let Some(f) = &d.failed {
            return Err(Error::Failed(f.clone()));
        }
        let mut receipts = Vec::with_capacity(tickets.len());
        for t in tickets {
            let (fenced_epoch, durable_seq) = d
                .tablets
                .get(&t.tablet_id)
                .map_or((t.resulting_fenced_epoch, t.tablet_seq), |st| {
                    (st.fenced_epoch, st.durable_seq)
                });
            receipts.push(SharedWalReceipt {
                frame_seq: t.frame_seq,
                tablet_id: t.tablet_id,
                epoch: t.epoch,
                tablet_seq: t.tablet_seq,
                fenced_epoch,
                durable_seq,
            });
        }
        Ok(receipts)
    }

    /// Synchronously flushes one pending group-commit buffer (D10 M5 [`SharedWalMode::ManualStep`]).
    ///
    /// Also callable in tests or explicit drain barriers; returns `(flushed_frames, touched_tablets, sync_ops)`.
    pub fn step_flush_group(&self) -> Result<SimGroupCommitStats> {
        let s = &self.shared;
        let taken = {
            let mut g = s.inner.lock();
            if let Some(f) = &g.failed {
                return Err(Error::Failed(f.clone()));
            }
            if g.buf.is_empty() {
                None
            } else {
                let group = std::mem::take(&mut g.buf);
                let updates = std::mem::take(&mut g.pending_updates);
                let first = g.buf_first_frame_seq;
                let end = g.next_frame_seq;
                g.buf_first_frame_seq = end;
                Some((group, updates, first, end))
            }
        };
        let Some((group, updates, first, end)) = taken else {
            return Ok(SimGroupCommitStats {
                flushed_frames: 0,
                touched_tablets: 0,
                sync_ops: 0,
            });
        };
        s.cv_space.notify_all();
        flush_taken_group(s, &group, &updates, first, end)
    }

    /// Blocks until `frame_seq < durable_frame_seq` or the WAL fail-stops.
    pub fn wait_durable(&self, frame_seq: u64) -> Result<()> {
        let s = &self.shared;
        let mut d = s.durable.lock();
        loop {
            if let Some(f) = &d.failed {
                return Err(Error::Failed(f.clone()));
            }
            if frame_seq < d.durable_frame_seq {
                return Ok(());
            }
            if s.mode == SharedWalMode::ManualStep {
                return Err(Error::invalid(
                    "frame_seq is not yet durable in ManualStep mode; call step_flush_group() first",
                ));
            }
            s.cv_durable.wait(&mut d);
        }
    }

    /// Async variant of [`Self::wait_durable`].
    pub async fn wait_durable_async(&self, frame_seq: u64) -> Result<()> {
        let mut rx = self.shared.watch.subscribe();
        if self.shared.mode == SharedWalMode::ManualStep {
            let snap = rx.borrow().clone();
            if let Some(f) = snap.failed {
                return Err(Error::Failed(f));
            }
            if frame_seq < snap.durable_frame_seq {
                return Ok(());
            }
            return Err(Error::invalid(
                "frame_seq is not yet durable in ManualStep mode; call step_flush_group() first",
            ));
        }
        let snap = rx
            .wait_for(|d| frame_seq < d.durable_frame_seq || d.failed.is_some())
            .await
            .map_err(|_| Error::Closed)?
            .clone();
        match snap.failed {
            Some(f) => Err(Error::Failed(f)),
            None => Ok(()),
        }
    }

    /// Advances `checkpoint_cut_seq` for `tablet_id` after its L0 part and `HWTBMAN1` manifest are durable.
    ///
    /// Note: this method leaves `manifest_fenced_epoch` unchanged so un-manifested in-WAL `Fence`
    /// frames continue blocking segment reclamation until [`Self::advance_tablet_manifest_state`]
    /// confirms the new `fenced_epoch` is persisted in `HWTBMAN1`.
    pub fn advance_tablet_checkpoint_cut(
        &self,
        tablet_id: TabletId,
        cut_seq: TabletSeq,
    ) -> Result<TabletSeq> {
        let s = &self.shared;
        let mut g = s.inner.lock();
        if let Some(f) = &g.failed {
            return Err(Error::Failed(f.clone()));
        }
        if !g.tablets.contains_key(&tablet_id) {
            return Err(contract_err_to_engine(ContractError::UnknownTablet(
                tablet_id,
            )));
        }
        let d = s.durable.lock();
        if let Some(f) = &d.failed {
            return Err(Error::Failed(f.clone()));
        }
        let durable_seq = d
            .tablets
            .get(&tablet_id)
            .map_or(TabletSeq::ZERO, |st| st.durable_seq);
        drop(d);
        if cut_seq > durable_seq {
            return Err(Error::invalid(format!(
                "checkpoint_cut_seq {} exceeds durable_seq {} for tablet {}",
                cut_seq.0, durable_seq.0, tablet_id.0
            )));
        }
        g.checkpoint_tracker
            .upsert_tablet_cut(tablet_id, cut_seq)
            .map_err(contract_err_to_engine)?;
        Ok(cut_seq)
    }

    /// Advances both `checkpoint_cut_seq` and `manifest_fenced_epoch` for `tablet_id` after an
    /// atomic `HWTBMAN1` Manifest commit persists `(checkpoint_cut_seq, fenced_epoch)`.
    pub fn advance_tablet_manifest_state(
        &self,
        tablet_id: TabletId,
        checkpoint_cut_seq: TabletSeq,
        manifest_fenced_epoch: Epoch,
    ) -> Result<(TabletSeq, Epoch)> {
        if !manifest_fenced_epoch.is_nonzero() {
            return Err(Error::invalid(
                "advance_tablet_manifest_state requires manifest_fenced_epoch >= 1",
            ));
        }
        let s = &self.shared;
        let mut g = s.inner.lock();
        if let Some(f) = &g.failed {
            return Err(Error::Failed(f.clone()));
        }
        if !g.tablets.contains_key(&tablet_id) {
            return Err(contract_err_to_engine(ContractError::UnknownTablet(
                tablet_id,
            )));
        }
        {
            let mut d = s.durable.lock();
            if let Some(f) = &d.failed {
                return Err(Error::Failed(f.clone()));
            }
            let durable_seq = d
                .tablets
                .get(&tablet_id)
                .map_or(TabletSeq::ZERO, |st| st.durable_seq);
            if checkpoint_cut_seq > durable_seq {
                return Err(Error::invalid(format!(
                    "checkpoint_cut_seq {} exceeds durable_seq {} for tablet {}",
                    checkpoint_cut_seq.0, durable_seq.0, tablet_id.0
                )));
            }
            if let Some(dst) = d.tablets.get_mut(&tablet_id) {
                dst.fenced_epoch = dst.fenced_epoch.max(manifest_fenced_epoch);
            }
        }
        if let Some(bst) = g.tablets.get_mut(&tablet_id) {
            bst.fenced_epoch = bst.fenced_epoch.max(manifest_fenced_epoch);
        }
        g.checkpoint_tracker
            .upsert_tablet_cut(tablet_id, checkpoint_cut_seq)
            .map_err(contract_err_to_engine)?;
        let entry = g
            .manifest_fenced_epochs
            .entry(tablet_id)
            .or_insert(Epoch::ZERO);
        *entry = (*entry).max(manifest_fenced_epoch);
        let eff_epoch = *entry;
        Ok((checkpoint_cut_seq, eff_epoch))
    }

    /// Explicitly rotates the active segment if it holds at least one frame, sealing the previous
    /// segment into `closed_segments` while keeping a fresh active segment open.
    pub fn rotate_active_segment(&self) -> Result<u64> {
        let s = &self.shared;
        let mut writer = s.writer.lock();
        if let Some(f) = &s.durable.lock().failed {
            return Err(Error::Failed(f.clone()));
        }
        if writer.offset > WAL_SEGMENT_HEADER_LEN as u64 {
            if let Err(e) = rotate_segment(s, &mut writer) {
                fail(s, &e.to_string());
                return Err(e);
            }
        }
        Ok(writer.segment_seq)
    }

    /// Reclaims closed historical segments (oldest-first contiguous prefix, never the active segment)
    /// whose every participating active tablet satisfies both `checkpoint_cut_seq >= seg_max_seq`
    /// and `manifest_fenced_epoch >= seg_max_epoch`.
    pub fn reclaim_segments(&self) -> Result<Vec<u64>> {
        let s = &self.shared;
        let _reclaim_guard = s.reclaim_lock.lock();
        if let Some(f) = &s.durable.lock().failed {
            return Err(Error::Failed(f.clone()));
        }

        let doomed: Vec<u64> = {
            let segs = s.segments.lock();
            let g = s.inner.lock();
            segs.iter()
                .take_while(|seg| can_reclaim_segment(&g, seg))
                .map(|seg| seg.span.segment_seq)
                .collect()
        };

        if doomed.is_empty() {
            return Ok(Vec::new());
        }

        // Unlink oldest-first with a directory sync barrier after each removal so every crash
        // image preserves a contiguous sequence of segment files.
        for &seq in &doomed {
            let path = s.dir.join(seg_name(seq));
            if let Err(e) = s.fs.unlink(&path).and_then(|_| s.fs.sync_dir(&s.dir)) {
                let err = Error::io(format!("reclaim SharedWal segment {seq}"), e);
                fail(s, &err.to_string());
                return Err(err);
            }
            s.segments.lock().retain(|x| x.span.segment_seq != seq);
        }
        Ok(doomed)
    }

    /// Marks the WAL fail-stopped (e.g., when a dependent manifest/part sync fails).
    pub fn poison(&self, why: &str) {
        fail(&self.shared, why);
    }

    /// Flushes all buffered frames and cleanly stops the background committer thread.
    pub fn close(&self) -> Result<()> {
        if self.shared.mode == SharedWalMode::ManualStep {
            let flush_res = self.step_flush_group();
            self.shared.inner.lock().closing = true;
            flush_res?;
            return match &self.shared.durable.lock().failed {
                Some(f) => Err(Error::Failed(f.clone())),
                None => Ok(()),
            };
        }

        {
            let mut g = self.shared.inner.lock();
            g.closing = true;
        }
        self.shared.cv_work.notify_all();
        self.shared.cv_space.notify_all();
        if let Some(h) = self.committer.lock().take() {
            let _ = h.join();
        }
        match &self.shared.durable.lock().failed {
            Some(f) => Err(Error::Failed(f.clone())),
            None => Ok(()),
        }
    }

    fn prepare_write<'a>(&self, write: SharedWalWrite<'a>) -> Result<PreparedWrite<'a>> {
        if !write.tablet_id.is_valid() {
            return Err(Error::invalid("SharedWal frame tablet_id must be >= 1"));
        }
        if !write.epoch.is_nonzero() {
            return Err(Error::invalid("SharedWal frame epoch must be >= 1"));
        }
        if (write.flags & !WAL_DEFINED_FLAGS_MASK) != 0 {
            return Err(Error::invalid(
                "unknown reserved flag bit in SharedWalWrite",
            ));
        }
        if write.payload.len() > self.shared.cfg.max_frame_payload_bytes {
            return Err(Error::invalid(format!(
                "SharedWal payload of {} bytes exceeds limit {}",
                write.payload.len(),
                self.shared.cfg.max_frame_payload_bytes
            )));
        }
        if !write.kind.requires_nonzero_seq() && write.seq_spec == TabletSeqSpec::AssignNext {
            return Err(Error::invalid(
                "TabletSeqSpec::AssignNext is only valid for data frames",
            ));
        }
        let payload_len = u32::try_from(write.payload.len())
            .map_err(|_| Error::invalid("SharedWal payload exceeds u32"))?;
        let payload_crc32c = crc32c::crc32c(write.payload);
        Ok(PreparedWrite {
            write,
            payload_len,
            payload_crc32c,
        })
    }

    fn receipt_from_ticket(&self, ticket: SharedWalTicket) -> Result<SharedWalReceipt> {
        let d = self.shared.durable.lock();
        if let Some(f) = &d.failed {
            return Err(Error::Failed(f.clone()));
        }
        let (fenced_epoch, durable_seq) = d
            .tablets
            .get(&ticket.tablet_id)
            .map_or((ticket.resulting_fenced_epoch, ticket.tablet_seq), |st| {
                (st.fenced_epoch, st.durable_seq)
            });
        Ok(SharedWalReceipt {
            frame_seq: ticket.frame_seq,
            tablet_id: ticket.tablet_id,
            epoch: ticket.epoch,
            tablet_seq: ticket.tablet_seq,
            fenced_epoch,
            durable_seq,
        })
    }
}

impl<F: Fs + Clone + 'static> Drop for SharedWal<F> {
    fn drop(&mut self) {
        if self.shared.mode == SharedWalMode::BackgroundGroupCommit {
            let _ = self.close();
        }
    }
}

fn wait_for_buffer_space<F: Fs>(
    s: &Shared<F>,
    g: &mut parking_lot::MutexGuard<'_, Inner>,
) -> Result<()> {
    loop {
        if let Some(f) = &g.failed {
            return Err(Error::Failed(f.clone()));
        }
        if g.closing {
            return Err(Error::Closed);
        }
        if g.buf.len() < s.cfg.max_buffer_bytes {
            return Ok(());
        }
        if s.mode == SharedWalMode::ManualStep {
            return Err(Error::invalid(
                "SharedWal buffer exceeds max_buffer_bytes in ManualStep mode; call step_flush_group()",
            ));
        }
        g.space_waiters += 1;
        s.cv_space.wait(g);
        g.space_waiters -= 1;
    }
}

fn validate_against_state(
    mut state: TabletBufferState,
    w: SharedWalWrite<'_>,
) -> std::result::Result<(TabletSeq, TabletBufferState), ContractError> {
    if w.epoch < state.fenced_epoch {
        return Err(ContractError::StaleEpoch {
            tablet_id: w.tablet_id,
            request_epoch: w.epoch,
            fenced_epoch: state.fenced_epoch,
        });
    }

    let resolved_seq = if w.kind.requires_nonzero_seq() {
        let seq = match w.seq_spec {
            TabletSeqSpec::Exact(seq) => {
                if seq != state.next_seq {
                    return Err(ContractError::NonContiguousTabletSeq {
                        tablet_id: w.tablet_id,
                        expected_next: state.next_seq,
                        actual: seq,
                    });
                }
                seq
            }
            TabletSeqSpec::AssignNext => state.next_seq,
        };
        state.next_seq = seq.checked_next()?;
        state.fenced_epoch = state.fenced_epoch.max(w.epoch);
        seq
    } else {
        let buffered_durable = TabletSeq(state.next_seq.0.saturating_sub(1));
        let seq = match w.seq_spec {
            TabletSeqSpec::Exact(seq) => {
                if seq != TabletSeq::ZERO && seq > buffered_durable {
                    return Err(ContractError::NonContiguousTabletSeq {
                        tablet_id: w.tablet_id,
                        expected_next: buffered_durable,
                        actual: seq,
                    });
                }
                seq
            }
            TabletSeqSpec::AssignNext => {
                return Err(ContractError::InvalidArgument(
                    "AssignNext is only valid for data WAL frames",
                ));
            }
        };
        state.fenced_epoch = state.fenced_epoch.max(w.epoch);
        seq
    };

    Ok((resolved_seq, state))
}

fn validate_and_append_one(
    g: &mut Inner,
    prepared: PreparedWrite<'_>,
) -> std::result::Result<SharedWalTicket, ContractError> {
    let w = prepared.write;
    let cur = *g
        .tablets
        .get(&w.tablet_id)
        .ok_or(ContractError::UnknownTablet(w.tablet_id))?;

    let (tablet_seq, updated_state) = validate_against_state(cur, w)?;
    let hdr = TabletWalHeader {
        tablet_id: w.tablet_id,
        epoch: w.epoch,
        tablet_seq,
        scope_id: w.scope_id,
        kind: w.kind,
        flags: w.flags,
        ordinal_count: w.ordinal_count,
        payload_len: prepared.payload_len,
        payload_crc32c: prepared.payload_crc32c,
    };
    let hdr_bytes = hdr.encode()?;

    let frame_seq = g.next_frame_seq;
    g.next_frame_seq = frame_seq
        .checked_add(1)
        .ok_or(ContractError::InvalidArgument(
            "SharedWal frame_seq overflow",
        ))?;

    g.buf.reserve(TABLET_WAL_HEADER_LEN + w.payload.len());
    g.buf.extend_from_slice(&hdr_bytes);
    g.buf.extend_from_slice(w.payload);

    g.tablets.insert(w.tablet_id, updated_state);
    g.pending_updates.push(PendingFrameUpdate {
        tablet_id: w.tablet_id,
        frame_epoch: w.epoch,
        frame_tablet_seq: tablet_seq,
        new_fenced_epoch: updated_state.fenced_epoch,
        new_durable_seq: w.kind.requires_nonzero_seq().then_some(tablet_seq),
    });

    Ok(SharedWalTicket {
        frame_seq,
        tablet_id: w.tablet_id,
        epoch: w.epoch,
        tablet_seq,
        resulting_fenced_epoch: updated_state.fenced_epoch,
    })
}

fn can_reclaim_segment(g: &Inner, seg: &ClosedSegmentMeta) -> bool {
    if !g.checkpoint_tracker.can_reclaim_closed_segment(&seg.span) {
        return false;
    }
    for (&tablet_id, &seg_max_epoch) in &seg.per_tablet_max_epoch {
        if g.tablets.contains_key(&tablet_id) {
            let manifest_epoch = g
                .manifest_fenced_epochs
                .get(&tablet_id)
                .copied()
                .unwrap_or(Epoch::ZERO);
            if manifest_epoch < seg_max_epoch {
                return false;
            }
        }
    }
    true
}

fn fail<F: Fs>(s: &Shared<F>, why: &str) {
    let why: Arc<str> = why.into();
    {
        let mut d = s.durable.lock();
        if d.failed.is_none() {
            d.failed = Some(why.clone());
        }
        s.watch.send_replace(SharedDurableSnapshot {
            durable_frame_seq: d.durable_frame_seq,
            failed: d.failed.clone(),
        });
    }
    {
        let mut g = s.inner.lock();
        if g.failed.is_none() {
            g.failed = Some(why);
        }
    }
    s.cv_durable.notify_all();
    s.cv_space.notify_all();
    s.cv_work.notify_all();
}

fn committer_loop<F: Fs>(s: Arc<Shared<F>>) {
    let mut spare_buf: Vec<u8> = Vec::new();
    let mut spare_updates: Vec<PendingFrameUpdate> = Vec::new();
    loop {
        let (mut group, mut updates, first_seq, end_seq) = {
            let mut g = s.inner.lock();
            while g.buf.is_empty() && !g.closing && g.failed.is_none() {
                s.cv_work.wait(&mut g);
            }
            if g.failed.is_some() || g.buf.is_empty() {
                return;
            }
            if !s.cfg.max_group_wait.is_zero() && !g.closing {
                let _ = s.cv_work.wait_for(&mut g, s.cfg.max_group_wait);
                if g.failed.is_some() {
                    return;
                }
            }
            spare_buf.clear();
            spare_updates.clear();
            let group = std::mem::replace(&mut g.buf, std::mem::take(&mut spare_buf));
            let updates =
                std::mem::replace(&mut g.pending_updates, std::mem::take(&mut spare_updates));
            let first = g.buf_first_frame_seq;
            let end = g.next_frame_seq;
            g.buf_first_frame_seq = end;
            (group, updates, first, end)
        };
        s.cv_space.notify_all();
        debug_assert!(end_seq > first_seq);

        if flush_taken_group(&s, &group, &updates, first_seq, end_seq).is_err() {
            return;
        }

        group.clear();
        updates.clear();
        spare_buf = group;
        spare_updates = updates;
    }
}

fn flush_taken_group<F: Fs>(
    s: &Shared<F>,
    group: &[u8],
    updates: &[PendingFrameUpdate],
    first_seq: u64,
    end_seq: u64,
) -> Result<SimGroupCommitStats> {
    let mut writer = s.writer.lock();
    if let Some(f) = &s.durable.lock().failed {
        return Err(Error::Failed(f.clone()));
    }
    debug_assert_eq!(writer.next_frame_seq, first_seq);

    let io_res = (|| -> std::io::Result<()> {
        if writer.offset > WAL_SEGMENT_HEADER_LEN as u64 && writer.offset >= s.cfg.segment_bytes {
            rotate_segment(s, &mut writer).map_err(|e| std::io::Error::other(e.to_string()))?;
        }
        // Single positional write; short writes are terminal fail-stop, never retried.
        let n = writer.file.write_at(group, writer.offset)?;
        if n != group.len() {
            return Err(std::io::Error::other(format!(
                "short SharedWal write: {n} of {} bytes",
                group.len()
            )));
        }
        writer.file.sync_data()?;
        writer.offset += group.len() as u64;
        writer.next_frame_seq = end_seq;
        for u in updates {
            writer
                .per_tablet_max_epoch
                .entry(u.tablet_id)
                .and_modify(|m| *m = (*m).max(u.frame_epoch))
                .or_insert(u.frame_epoch);
            if u.frame_tablet_seq > TabletSeq::ZERO {
                writer
                    .per_tablet_max_seq
                    .entry(u.tablet_id)
                    .and_modify(|m| *m = (*m).max(u.frame_tablet_seq))
                    .or_insert(u.frame_tablet_seq);
            }
        }
        Ok(())
    })();

    if let Err(e) = io_res {
        let msg = format!(
            "SharedWal group [{first_seq}, {end_seq}) in segment {}: {e}",
            writer.segment_seq
        );
        fail(s, &msg);
        return Err(Error::Failed(msg.into()));
    }

    s.inner.lock().groups += 1;
    let mut touched_tablets = BTreeSet::new();
    {
        let mut d = s.durable.lock();
        if let Some(f) = &d.failed {
            return Err(Error::Failed(f.clone()));
        }
        for u in updates {
            touched_tablets.insert(u.tablet_id);
            if let Some(dst) = d.tablets.get_mut(&u.tablet_id) {
                dst.fenced_epoch = dst.fenced_epoch.max(u.new_fenced_epoch);
                if let Some(seq) = u.new_durable_seq {
                    dst.durable_seq = dst.durable_seq.max(seq);
                }
            }
        }
        d.durable_frame_seq = end_seq;
        s.watch.send_replace(SharedDurableSnapshot {
            durable_frame_seq: end_seq,
            failed: None,
        });
    }
    drop(writer);
    s.cv_durable.notify_all();

    Ok(SimGroupCommitStats {
        flushed_frames: updates.len(),
        touched_tablets: touched_tablets.len(),
        sync_ops: 1,
    })
}

fn rotate_segment<F: Fs>(s: &Shared<F>, writer: &mut SegmentWriter<F::File>) -> Result<()> {
    let next_seg_seq = writer
        .segment_seq
        .checked_add(1)
        .ok_or_else(|| Error::corrupt("SharedWal segment sequence exhausted"))?;
    let (new_file, _) = create_segment(&s.fs, &s.dir, next_seg_seq, writer.next_frame_seq)?;

    let closed = ClosedSegmentMeta {
        first_frame_seq: writer.first_frame_seq,
        end_frame_seq: writer.next_frame_seq,
        span: WalSegmentSpan {
            segment_seq: writer.segment_seq,
            per_tablet_max_seq: std::mem::take(&mut writer.per_tablet_max_seq),
        },
        per_tablet_max_epoch: std::mem::take(&mut writer.per_tablet_max_epoch),
    };
    s.segments.lock().push(closed);

    writer.file = new_file;
    writer.segment_seq = next_seg_seq;
    writer.first_frame_seq = writer.next_frame_seq;
    writer.offset = WAL_SEGMENT_HEADER_LEN as u64;
    Ok(())
}

fn create_segment<F: Fs>(
    fs: &F,
    dir: &Path,
    segment_seq: u64,
    first_frame_seq: u64,
) -> Result<(F::File, u64)> {
    let path = dir.join(seg_name(segment_seq));
    let ctx = || format!("create SharedWal segment {}", path.display());
    let file = fs.open(&path, Open::NEW).map_err(|e| Error::io(ctx(), e))?;
    let hdr = TabletWalSegmentHeader {
        segment_seq,
        first_node_lsn: first_frame_seq,
        format_version: TabletWalSegmentHeader::CURRENT_VERSION,
    };
    write_all_at(&file, &hdr.encode(), 0).map_err(|e| Error::io(ctx(), e))?;
    file.sync_all().map_err(|e| Error::io(ctx(), e))?;
    fs.sync_dir(dir).map_err(|e| Error::io(ctx(), e))?;
    Ok((file, segment_seq))
}

fn list_segments<F: Fs>(fs: &F, dir: &Path) -> Result<Vec<u64>> {
    let entries = fs
        .read_dir(dir)
        .map_err(|e| Error::io(format!("list SharedWal dir {}", dir.display()), e))?;
    let mut segs = Vec::with_capacity(entries.len());
    for e in entries {
        let name = e.path.file_name().and_then(|n| n.to_str()).unwrap_or("");
        match parse_seg_name(name) {
            Some(seq) => segs.push(seq),
            None => {
                return Err(Error::corrupt(format!(
                    "unrecognised file in SharedWal dir: {}",
                    e.path.display()
                )));
            }
        }
    }
    Ok(segs)
}

enum RecoveredSegment {
    Removed,
    Valid {
        first_frame_seq: u64,
        frames: Vec<(TabletWalHeader, usize, usize)>,
        per_tablet_max_seq: BTreeMap<TabletId, TabletSeq>,
        per_tablet_max_epoch: BTreeMap<TabletId, Epoch>,
    },
}

fn recover_segment<F: Fs>(
    fs: &F,
    path: &Path,
    expected_seg_seq: u64,
    newest: bool,
    data: &mut Vec<u8>,
    baseline_map: &BTreeMap<TabletId, TabletWalBaseline>,
    wal_stream_tablets: &mut BTreeMap<TabletId, WalStreamTabletSpan>,
) -> Result<RecoveredSegment> {
    let ctx = |what: &str| format!("{what} {}", path.display());
    let file = fs
        .open(path, Open::READ)
        .map_err(|e| Error::io(ctx("open SharedWal segment"), e))?;
    let len = file
        .metadata()
        .map_err(|e| Error::io(ctx("stat SharedWal segment"), e))?
        .len;
    let len =
        usize::try_from(len).map_err(|_| Error::corrupt(ctx("SharedWal segment too large")))?;
    data.clear();
    data.resize(len, 0);
    read_exact_at(&file, data, 0).map_err(|e| Error::io(ctx("read SharedWal segment"), e))?;
    drop(file);

    // An all-zero file or file shorter than the 32-byte segment header is an interrupted creation
    // (only legal in the newest segment). A complete 32-byte header failing magic/CRC is fatal.
    let interrupted_creation = all_zero(data) || len < WAL_SEGMENT_HEADER_LEN;
    if interrupted_creation {
        if !newest {
            return Err(Error::corrupt(ctx(
                "SharedWal segment without valid header is not the newest",
            )));
        }
        fs.unlink(path)
            .map_err(|e| Error::io(ctx("remove interrupted SharedWal segment"), e))?;
        let parent = path
            .parent()
            .ok_or_else(|| Error::corrupt(ctx("SharedWal segment has no parent dir")))?;
        fs.sync_dir(parent)
            .map_err(|e| Error::io(ctx("sync SharedWal dir after removing"), e))?;
        return Ok(RecoveredSegment::Removed);
    }

    let mut seg_hdr_bytes = [0u8; WAL_SEGMENT_HEADER_LEN];
    seg_hdr_bytes.copy_from_slice(&data[..WAL_SEGMENT_HEADER_LEN]);
    let seg_hdr = TabletWalSegmentHeader::decode(&seg_hdr_bytes)
        .map_err(|e| Error::corrupt(format!("{}: {e}", path.display())))?;
    if seg_hdr.segment_seq != expected_seg_seq {
        return Err(Error::corrupt(ctx(
            "SharedWal segment header sequence does not match filename",
        )));
    }

    let mut frames = Vec::new();
    let mut per_tablet_max_seq: BTreeMap<TabletId, TabletSeq> = BTreeMap::new();
    let mut per_tablet_max_epoch: BTreeMap<TabletId, Epoch> = BTreeMap::new();
    let mut pos = WAL_SEGMENT_HEADER_LEN;
    let mut truncate_at: Option<usize> = None;

    while pos < len {
        let rest = &data[pos..];
        if all_zero(rest) {
            if newest {
                truncate_at = Some(pos);
            }
            break;
        }

        if rest.len() < TABLET_WAL_HEADER_LEN {
            if newest && partial_header_ok(rest, baseline_map, wal_stream_tablets) {
                truncate_at = Some(pos);
                break;
            }
            return Err(Error::corrupt(format!(
                "{}: invalid {}-byte tail at offset {pos}",
                path.display(),
                rest.len()
            )));
        }

        let mut hdr_bytes = [0u8; TABLET_WAL_HEADER_LEN];
        hdr_bytes.copy_from_slice(&rest[..TABLET_WAL_HEADER_LEN]);
        let hdr = TabletWalHeader::decode(&hdr_bytes)
            .map_err(|e| Error::corrupt(format!("{} at offset {pos}: {e}", path.display())))?;

        // Check WAL-stream sequence/epoch continuity invariants before accepting even a torn-payload header.
        check_recovered_header_invariants(&hdr, baseline_map, wal_stream_tablets)
            .map_err(|msg| Error::corrupt(format!("{} at offset {pos}: {msg}", path.display())))?;

        let payload_len = hdr.payload_len as usize;
        let frame_total_len = TABLET_WAL_HEADER_LEN + payload_len;
        if rest.len() < frame_total_len {
            if newest {
                truncate_at = Some(pos);
                break;
            }
            return Err(Error::corrupt(format!(
                "{}: incomplete frame in sealed segment at offset {pos}",
                path.display()
            )));
        }

        let payload_off = pos + TABLET_WAL_HEADER_LEN;
        let payload = &data[payload_off..payload_off + payload_len];
        if crc32c::crc32c(payload) != hdr.payload_crc32c {
            return Err(Error::corrupt(format!(
                "{}: bad payload CRC32C at offset {pos}",
                path.display()
            )));
        }

        apply_recovered_header(
            &hdr,
            wal_stream_tablets,
            &mut per_tablet_max_seq,
            &mut per_tablet_max_epoch,
        );
        frames.push((hdr, payload_off, payload_len));
        pos += frame_total_len;
    }

    if let Some(at) = truncate_at {
        let f = fs
            .open(path, Open::RW)
            .map_err(|e| Error::io(ctx("open SharedWal segment for tail repair"), e))?;
        f.set_len(at as u64)
            .map_err(|e| Error::io(ctx("truncate SharedWal segment"), e))?;
        f.sync_all()
            .map_err(|e| Error::io(ctx("sync truncated SharedWal segment"), e))?;
    }

    Ok(RecoveredSegment::Valid {
        first_frame_seq: seg_hdr.first_node_lsn,
        frames,
        per_tablet_max_seq,
        per_tablet_max_epoch,
    })
}

fn partial_header_ok(
    b: &[u8],
    baseline_map: &BTreeMap<TabletId, TabletWalBaseline>,
    wal_stream_tablets: &BTreeMap<TabletId, WalStreamTabletSpan>,
) -> bool {
    debug_assert!(!b.is_empty() && b.len() < TABLET_WAL_HEADER_LEN);
    if b.len() >= 8 {
        let tid = TabletId(u64_at(b, 0));
        if !tid.is_valid() {
            return false;
        }
        if b.len() >= 16 {
            let epoch = Epoch(u64_at(b, 8));
            if !epoch.is_nonzero() {
                return false;
            }
            if let Some(st) = wal_stream_tablets.get(&tid) {
                if epoch < st.max_epoch {
                    return false;
                }
            }
            if b.len() >= 29 {
                let seq = TabletSeq(u64_at(b, 16));
                let Ok(kind) = WalFrameKind::from_u8(b[28]) else {
                    return false;
                };
                if kind.requires_nonzero_seq() && seq == TabletSeq::ZERO {
                    return false;
                }
                match wal_stream_tablets.get(&tid) {
                    Some(st) if kind.requires_nonzero_seq() && st.first_data_seq.is_some() => {
                        let Some(exp) = st.last_data_seq.0.checked_add(1) else {
                            return false;
                        };
                        if seq.0 != exp {
                            return false;
                        }
                    }
                    Some(_) | None if kind.requires_nonzero_seq() => {
                        if let Some(base) = baseline_map.get(&tid) {
                            let Some(max_first) = base.checkpoint_cut_seq.0.checked_add(1) else {
                                return false;
                            };
                            if seq.0 > max_first {
                                return false;
                            }
                        }
                    }
                    Some(st)
                        if seq != TabletSeq::ZERO
                            && st.first_data_seq.is_some()
                            && seq > st.last_data_seq =>
                    {
                        return false;
                    }
                    _ => {}
                }
            }
        }
    }
    if b.len() >= 30 && (b[29] & !WAL_DEFINED_FLAGS_MASK) != 0 {
        return false;
    }
    if b.len() >= 31 && b[30] != 0 {
        return false;
    }
    if b.len() >= 32 && b[31] != 0 {
        return false;
    }
    if b.len() >= 40 && u32_at(b, 36) > MAX_WAL_FRAME_PAYLOAD_BYTES {
        return false;
    }
    if b.len() > 44 {
        let expected_crc = crc32c::crc32c(&b[0..44]).to_le_bytes();
        if b[44..] != expected_crc[..b.len() - 44] {
            return false;
        }
    }
    true
}

fn check_recovered_header_invariants(
    hdr: &TabletWalHeader,
    baseline_map: &BTreeMap<TabletId, TabletWalBaseline>,
    wal_stream_tablets: &BTreeMap<TabletId, WalStreamTabletSpan>,
) -> std::result::Result<(), String> {
    if let Some(st) = wal_stream_tablets.get(&hdr.tablet_id) {
        if hdr.epoch < st.max_epoch {
            return Err(format!(
                "stale epoch {} below WAL stream max_epoch {} on tablet {}",
                hdr.epoch.0, st.max_epoch.0, hdr.tablet_id.0
            ));
        }
    }

    if hdr.kind.requires_nonzero_seq() {
        match wal_stream_tablets.get(&hdr.tablet_id) {
            Some(st) if st.first_data_seq.is_some() => {
                let expected = st
                    .last_data_seq
                    .0
                    .checked_add(1)
                    .ok_or_else(|| "tablet_seq overflow".to_string())?;
                if hdr.tablet_seq.0 != expected {
                    return Err(format!(
                        "non-contiguous tablet_seq {} (expected {}) on tablet {}",
                        hdr.tablet_seq.0, expected, hdr.tablet_id.0
                    ));
                }
            }
            _ => {
                if let Some(base) = baseline_map.get(&hdr.tablet_id) {
                    let max_first = base
                        .checkpoint_cut_seq
                        .0
                        .checked_add(1)
                        .ok_or_else(|| "checkpoint_cut_seq overflow".to_string())?;
                    if hdr.tablet_seq.0 > max_first {
                        return Err(format!(
                            "gap between baseline checkpoint_cut_seq {} and first surviving WAL tablet_seq {} on tablet {}",
                            base.checkpoint_cut_seq.0, hdr.tablet_seq.0, hdr.tablet_id.0
                        ));
                    }
                }
            }
        }
    } else if hdr.tablet_seq != TabletSeq::ZERO {
        if let Some(st) = wal_stream_tablets.get(&hdr.tablet_id) {
            if st.first_data_seq.is_some() && hdr.tablet_seq > st.last_data_seq {
                return Err(format!(
                    "control frame tablet_seq {} exceeds WAL durable_seq {} on tablet {}",
                    hdr.tablet_seq.0, st.last_data_seq.0, hdr.tablet_id.0
                ));
            }
        }
    }

    Ok(())
}

fn apply_recovered_header(
    hdr: &TabletWalHeader,
    wal_stream_tablets: &mut BTreeMap<TabletId, WalStreamTabletSpan>,
    per_tablet_max_seq: &mut BTreeMap<TabletId, TabletSeq>,
    per_tablet_max_epoch: &mut BTreeMap<TabletId, Epoch>,
) {
    per_tablet_max_epoch
        .entry(hdr.tablet_id)
        .and_modify(|m| *m = (*m).max(hdr.epoch))
        .or_insert(hdr.epoch);

    if hdr.tablet_seq > TabletSeq::ZERO {
        per_tablet_max_seq
            .entry(hdr.tablet_id)
            .and_modify(|m| *m = (*m).max(hdr.tablet_seq))
            .or_insert(hdr.tablet_seq);
    }

    let is_data = hdr.kind.requires_nonzero_seq();
    match wal_stream_tablets.get_mut(&hdr.tablet_id) {
        Some(st) => {
            st.max_epoch = st.max_epoch.max(hdr.epoch);
            if is_data {
                if st.first_data_seq.is_none() {
                    st.first_data_seq = Some(hdr.tablet_seq);
                }
                st.last_data_seq = hdr.tablet_seq;
            }
        }
        None => {
            wal_stream_tablets.insert(
                hdr.tablet_id,
                WalStreamTabletSpan {
                    max_epoch: hdr.epoch,
                    first_data_seq: is_data.then_some(hdr.tablet_seq),
                    last_data_seq: if is_data {
                        hdr.tablet_seq
                    } else {
                        TabletSeq::ZERO
                    },
                },
            );
        }
    }
}

#[cfg(test)]
mod tests;
