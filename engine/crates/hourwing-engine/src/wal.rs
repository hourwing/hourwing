//! Write-ahead log with group commit.
//!
//! Format and recovery rules follow `codex/cx-wal-fix` (see DESIGN.md 4.1):
//!
//! ```text
//! segment header (32): magic "HWWAL001" (legacy "CDBWAL01" on read) | seq u64 | first_lsn u64 | reserved u32 = 0 | crc32c(prev 28)
//! frame:  len u32 | crc32c(len bytes) u32 | body[len] | crc32c(body) u32
//! body:   lsn u64 | kind u8 | reserved [0;3] | stream u32 | epoch u32 | payload
//! ```
//!
//! Appenders copy complete frames into a shared buffer under one mutex that also assigns the LSN.
//! One committer thread swaps the buffer, writes it to the current segment, syncs, and only then
//! publishes `durable_lsn`. Any error is terminal for this WAL: every current and future waiter
//! and appender receives an error, and no LSN is ever published after the failure.

use crate::error::{Error, Result};
use hourwing_faultfs::{protocol::ensure_dir_durable, read_exact_at, write_all_at, File, Fs, Open};
use parking_lot::{Condvar, Mutex};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::thread::JoinHandle;
use std::time::Duration;

pub const MAGIC: &[u8; 8] = b"HWWAL001";
pub const LEGACY_MAGIC: &[u8; 8] = b"CDBWAL01";
pub const HEADER_LEN: usize = 32;
pub const PREFIX_LEN: usize = 8;
pub const SUFFIX_LEN: usize = 4;
pub const BODY_HEADER_LEN: usize = 20;
/// Bytes added to every frame besides the payload.
pub const FRAME_OVERHEAD: usize = PREFIX_LEN + BODY_HEADER_LEN + SUFFIX_LEN;

/// Format limit for one frame body; recovery always uses this, never the configured limit.
pub const MAX_FORMAT_BODY: usize = 16 << 20;

pub const KIND_SERIES_DEF: u8 = 1;
pub const KIND_SAMPLES: u8 = 2;
pub const KIND_FENCE: u8 = 3;
pub const KIND_REPLICA_SAMPLES: u8 = 4;
/// Atomic standalone write with float and native histogram values.
pub const KIND_TYPED_SAMPLES: u8 = 5;
/// Typed standalone write that may carry per-sample start timestamps.
pub const KIND_SAMPLES_WITH_STARTS: u8 = 6;
/// ReplicaBatch prefix followed by typed rows, including any nonzero sample start times.
pub const KIND_REPLICA_TYPED_SAMPLES: u8 = 7;

#[derive(Clone, Debug)]
pub struct WalConfig {
    /// Rotate to a new segment once the current one reaches this size (soft limit).
    pub segment_bytes: u64,
    /// Appenders wait when the unwritten buffer exceeds this many bytes.
    pub max_buffer_bytes: usize,
    /// Admission limit for one frame body (at most [`MAX_FORMAT_BODY`]).
    pub max_body_bytes: usize,
    /// Optional extra time the committer waits to collect a larger group (0 = none).
    pub max_group_wait: Duration,
}

impl Default for WalConfig {
    fn default() -> Self {
        WalConfig {
            segment_bytes: 64 << 20,
            max_buffer_bytes: 16 << 20,
            max_body_bytes: MAX_FORMAT_BODY,
            max_group_wait: Duration::ZERO,
        }
    }
}

/// One recovered frame.
pub struct Frame<'a> {
    pub lsn: u64,
    pub kind: u8,
    pub stream: u32,
    pub epoch: u32,
    pub payload: &'a [u8],
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DurableState {
    /// Every frame with `lsn < durable_lsn` is synced.
    pub durable_lsn: u64,
    pub failed: Option<Arc<str>>,
}

#[derive(Clone, Copy, Debug)]
struct SegInfo {
    seq: u64,
    first_lsn: u64,
}

struct SegmentWriter<Fl: File> {
    file: Fl,
    info: SegInfo,
    offset: u64,
    // End of the last synced group, or the first LSN of an empty segment.
    next_lsn: u64,
}

struct Inner {
    buf: Vec<u8>,
    /// LSN of the first frame in `buf`.
    buf_first_lsn: u64,
    next_lsn: u64,
    failed: Option<Arc<str>>,
    closing: bool,
    /// Number of groups written (for tests and metrics).
    groups: u64,
    /// Appenders currently waiting for buffer space.
    space_waiters: u32,
}

struct Shared<F: Fs> {
    fs: F,
    dir: PathBuf,
    cfg: WalConfig,
    inner: Mutex<Inner>,
    cv_work: Condvar,
    cv_space: Condvar,
    durable: Mutex<DurableState>,
    cv_durable: Condvar,
    watch: tokio::sync::watch::Sender<DurableState>,
    segments: Mutex<Vec<SegInfo>>,
    writer: Mutex<SegmentWriter<F::File>>,
}

pub struct Wal<F: Fs + Clone + 'static> {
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

fn encode_header(seq: u64, first_lsn: u64) -> [u8; HEADER_LEN] {
    let mut h = [0u8; HEADER_LEN];
    h[0..8].copy_from_slice(MAGIC);
    h[8..16].copy_from_slice(&seq.to_le_bytes());
    h[16..24].copy_from_slice(&first_lsn.to_le_bytes());
    let crc = crc32c::crc32c(&h[0..28]);
    h[28..32].copy_from_slice(&crc.to_le_bytes());
    h
}

fn u32_at(b: &[u8], at: usize) -> u32 {
    u32::from_le_bytes(b[at..at + 4].try_into().unwrap())
}

fn u64_at(b: &[u8], at: usize) -> u64 {
    u64::from_le_bytes(b[at..at + 8].try_into().unwrap())
}

/// Appends one complete frame to `buf`. `fill` writes the payload.
fn encode_frame(
    buf: &mut Vec<u8>,
    lsn: u64,
    kind: u8,
    stream: u32,
    epoch: u32,
    fill: impl FnOnce(&mut Vec<u8>),
) -> usize {
    let start = buf.len();
    buf.extend_from_slice(&[0u8; PREFIX_LEN]);
    let body_start = buf.len();
    buf.extend_from_slice(&lsn.to_le_bytes());
    buf.push(kind);
    buf.extend_from_slice(&[0u8; 3]);
    buf.extend_from_slice(&stream.to_le_bytes());
    buf.extend_from_slice(&epoch.to_le_bytes());
    fill(buf);
    let body_len = buf.len() - body_start;
    let len_bytes = (body_len as u32).to_le_bytes();
    buf[start..start + 4].copy_from_slice(&len_bytes);
    buf[start + 4..start + 8].copy_from_slice(&crc32c::crc32c(&len_bytes).to_le_bytes());
    let crc = crc32c::crc32c(&buf[body_start..]);
    buf.extend_from_slice(&crc.to_le_bytes());
    body_len
}

impl<F: Fs + Clone + 'static> Wal<F> {
    /// Opens the WAL in `dir` (created if missing, its parent synced in every case), validates
    /// every segment, calls `apply` for every frame with `lsn >= replay_from` in LSN order, and
    /// starts a new segment for appends. Any I/O error or validation failure is returned and
    /// nothing is repaired beyond the rules in DESIGN.md 4.1.
    pub fn open(
        fs: F,
        dir: &Path,
        cfg: WalConfig,
        replay_from: u64,
        mut apply: impl FnMut(Frame<'_>) -> Result<()>,
    ) -> Result<Self> {
        if cfg.max_buffer_bytes == 0
            || cfg.max_body_bytes < BODY_HEADER_LEN
            || cfg.max_body_bytes > MAX_FORMAT_BODY
            || cfg.segment_bytes == 0
        {
            return Err(Error::invalid(format!("invalid WAL config {cfg:?}")));
        }
        ensure_dir_durable(&fs, dir)
            .map_err(|e| Error::io(format!("ensure WAL dir {}", dir.display()), e))?;
        let mut segs = list_segments(&fs, dir)?;
        segs.sort_unstable();
        for w in segs.windows(2) {
            if w[1] != w[0] + 1 {
                return Err(Error::corrupt(format!(
                    "WAL segment sequence gap between {} and {}",
                    w[0], w[1]
                )));
            }
        }
        let mut infos: Vec<SegInfo> = Vec::new();
        let mut expected_lsn: Option<u64> = None;
        let n = segs.len();
        let mut data = Vec::new();
        let mut removed_seq: Option<u64> = None;
        for (i, &seq) in segs.iter().enumerate() {
            let newest = i + 1 == n;
            let path = dir.join(seg_name(seq));
            match recover_segment(&fs, &path, seq, newest, &mut data)? {
                SegmentOutcome::Removed => {
                    debug_assert!(newest);
                    removed_seq = Some(seq);
                    continue;
                }
                SegmentOutcome::Frames { first_lsn, frames } => {
                    if let Some(e) = expected_lsn {
                        if first_lsn != e {
                            return Err(Error::corrupt(format!(
                                "WAL segment {seq} starts at LSN {first_lsn}, expected {e}"
                            )));
                        }
                    }
                    let mut lsn = first_lsn;
                    for (off, body_len) in frames {
                        let body = &data[off..off + body_len];
                        let frame = parse_body(body, lsn)?;
                        if frame.lsn >= replay_from {
                            apply(frame)?;
                        }
                        lsn = lsn
                            .checked_add(1)
                            .ok_or_else(|| Error::corrupt("WAL LSN overflow"))?;
                    }
                    expected_lsn = Some(lsn);
                    infos.push(SegInfo { seq, first_lsn });
                }
            }
        }
        if let Some(first) = infos.first() {
            if first.first_lsn > replay_from {
                return Err(Error::corrupt(format!(
                    "WAL starts at LSN {} but the manifest requires replay from {replay_from}",
                    first.first_lsn
                )));
            }
        }
        let recovered_segments = infos
            .first()
            .zip(infos.last())
            .map(|(first, last)| (first.seq, last.seq));
        let end = expected_lsn.unwrap_or(replay_from);
        if end < replay_from {
            return Err(Error::corrupt(format!(
                "WAL ends at LSN {end} but the manifest requires replay from {replay_from}"
            )));
        }
        // Keep sequence numbers contiguous: a removed interrupted creation's number is reused.
        let next_seq = match (infos.last(), removed_seq) {
            (_, Some(r)) => r,
            (Some(last), None) => last
                .seq
                .checked_add(1)
                .ok_or_else(|| Error::corrupt("WAL segment sequence exhausted"))?,
            (None, None) => 0,
        };
        if end > u64::MAX / 2 {
            return Err(Error::corrupt("WAL LSN space exhausted"));
        }
        // Everything recovered is about to be declared durable: re-establish the barrier for every
        // recovered segment and the directory in this session. A previous session may have
        // written frames whose sync failed; a process restart still sees them in the page cache.
        for info in &infos {
            let path = dir.join(seg_name(info.seq));
            let res = fs.open(&path, Open::READ).and_then(|f| f.sync_all());
            res.map_err(|e| {
                Error::io(format!("sync recovered WAL segment {}", path.display()), e)
            })?;
        }
        fs.sync_dir(dir)
            .map_err(|e| Error::io(format!("sync WAL dir {}", dir.display()), e))?;
        // Start a fresh segment; never append to a recovered one.
        let (file, info) = create_segment(&fs, dir, next_seq, end)?;
        infos.push(info);
        let state = DurableState {
            durable_lsn: end,
            failed: None,
        };
        let (watch, _) = tokio::sync::watch::channel(state.clone());
        let shared = Arc::new(Shared {
            fs,
            dir: dir.to_path_buf(),
            cfg,
            inner: Mutex::new(Inner {
                buf: Vec::new(),
                buf_first_lsn: end,
                next_lsn: end,
                failed: None,
                closing: false,
                groups: 0,
                space_waiters: 0,
            }),
            cv_work: Condvar::new(),
            cv_space: Condvar::new(),
            durable: Mutex::new(state),
            cv_durable: Condvar::new(),
            watch,
            segments: Mutex::new(infos),
            writer: Mutex::new(SegmentWriter {
                file,
                info,
                offset: HEADER_LEN as u64,
                next_lsn: end,
            }),
        });
        let s2 = shared.clone();
        let handle = std::thread::Builder::new()
            .name("hourwing-wal-commit".into())
            .spawn(move || committer(s2))
            .map_err(|e| Error::io("spawn WAL committer", e))?;
        Ok(Wal {
            shared,
            committer: Mutex::new(Some(handle)),
            recovered_segments,
        })
    }

    pub(crate) fn recovered_segments(&self) -> Option<(u64, u64)> {
        self.recovered_segments
    }

    /// Appends one frame and returns `(lsn, r)` where `r` is the value returned by `fill`.
    /// `fill` runs under the WAL mutex: anything it allocates (series ids) is ordered with the LSN.
    /// Blocks while the unwritten buffer is over budget.
    pub fn append<R>(
        &self,
        kind: u8,
        stream: u32,
        epoch: u32,
        fill: impl FnOnce(&mut Vec<u8>) -> R,
    ) -> Result<(u64, R)> {
        let s = &self.shared;
        let mut g = s.inner.lock();
        loop {
            if let Some(f) = &g.failed {
                return Err(Error::Failed(f.clone()));
            }
            if g.closing {
                return Err(Error::Closed);
            }
            if g.buf.len() < s.cfg.max_buffer_bytes {
                break;
            }
            g.space_waiters += 1;
            s.cv_space.wait(&mut g);
            g.space_waiters -= 1;
        }
        let lsn = g.next_lsn;
        let start = g.buf.len();
        let mut out = None;
        let body_len = encode_frame(&mut g.buf, lsn, kind, stream, epoch, |b| {
            out = Some(fill(b))
        });
        if body_len > s.cfg.max_body_bytes {
            g.buf.truncate(start);
            return Err(Error::invalid(format!(
                "WAL frame of {body_len} bytes exceeds limit {}",
                s.cfg.max_body_bytes
            )));
        }
        g.next_lsn += 1;
        drop(g);
        s.cv_work.notify_one();
        Ok((lsn, out.unwrap()))
    }

    /// Appends one frame whose payload was encoded by the caller outside the WAL mutex. The body
    /// CRC is computed under the mutex (the LSN is part of the body) with hardware CRC32C.
    pub fn append_payload(&self, kind: u8, stream: u32, epoch: u32, payload: &[u8]) -> Result<u64> {
        let body_len = BODY_HEADER_LEN + payload.len();
        if body_len > self.shared.cfg.max_body_bytes {
            return Err(Error::invalid(format!(
                "WAL frame of {body_len} bytes exceeds limit {}",
                self.shared.cfg.max_body_bytes
            )));
        }
        let len_bytes = (body_len as u32).to_le_bytes();
        let len_crc = crc32c::crc32c(&len_bytes);
        let s = &self.shared;
        let mut g = s.inner.lock();
        loop {
            if let Some(f) = &g.failed {
                return Err(Error::Failed(f.clone()));
            }
            if g.closing {
                return Err(Error::Closed);
            }
            if g.buf.len() < s.cfg.max_buffer_bytes {
                break;
            }
            g.space_waiters += 1;
            s.cv_space.wait(&mut g);
            g.space_waiters -= 1;
        }
        let lsn = g.next_lsn;
        let mut hdr = [0u8; BODY_HEADER_LEN];
        hdr[0..8].copy_from_slice(&lsn.to_le_bytes());
        hdr[8] = kind;
        hdr[12..16].copy_from_slice(&stream.to_le_bytes());
        hdr[16..20].copy_from_slice(&epoch.to_le_bytes());
        let crc = crc32c::crc32c_append(crc32c::crc32c(&hdr), payload);
        g.buf.reserve(FRAME_OVERHEAD + payload.len());
        g.buf.extend_from_slice(&len_bytes);
        g.buf.extend_from_slice(&len_crc.to_le_bytes());
        g.buf.extend_from_slice(&hdr);
        g.buf.extend_from_slice(payload);
        g.buf.extend_from_slice(&crc.to_le_bytes());
        g.next_lsn += 1;
        drop(g);
        s.cv_work.notify_one();
        Ok(lsn)
    }

    /// The LSN the next frame will get. Every frame below it has been appended to the buffer.
    pub fn next_lsn(&self) -> u64 {
        self.shared.inner.lock().next_lsn
    }

    pub fn durable(&self) -> DurableState {
        self.shared.durable.lock().clone()
    }

    /// Number of groups (write + sync) completed.
    pub fn groups(&self) -> u64 {
        self.shared.inner.lock().groups
    }

    /// Blocks until `lsn < durable_lsn` or the WAL fails.
    pub fn wait_durable(&self, lsn: u64) -> Result<()> {
        let s = &self.shared;
        let mut d = s.durable.lock();
        loop {
            // Failure first: after fail-stop every waiter gets an error, even for covered LSNs.
            if let Some(f) = &d.failed {
                return Err(Error::Failed(f.clone()));
            }
            if lsn < d.durable_lsn {
                return Ok(());
            }
            s.cv_durable.wait(&mut d);
        }
    }

    /// Async variant of [`Wal::wait_durable`].
    pub async fn wait_durable_async(&self, lsn: u64) -> Result<()> {
        let mut rx = self.shared.watch.subscribe();
        let state = rx
            .wait_for(|d| lsn < d.durable_lsn || d.failed.is_some())
            .await
            .map_err(|_| Error::Closed)?
            .clone();
        match state.failed {
            Some(f) => Err(Error::Failed(f)),
            None => Ok(()),
        }
    }

    /// Deletes segments all of whose frames are below `lsn`, then syncs the directory. The current
    /// segment is never deleted. Call only after a manifest with `replay_from >= lsn` is durable.
    pub fn remove_segments_below(&self, lsn: u64) -> Result<usize> {
        let s = &self.shared;
        if let Some(f) = &s.durable.lock().failed {
            return Err(Error::Failed(f.clone()));
        }
        let doomed: Vec<SegInfo> = {
            let segs = s.segments.lock();
            let mut v = Vec::new();
            for w in segs.windows(2) {
                if w[1].first_lsn <= lsn {
                    v.push(w[0]);
                } else {
                    break;
                }
            }
            v
        };
        if doomed.is_empty() {
            return Ok(0);
        }
        // Oldest first, with a directory barrier after each, so that every crash image keeps a
        // contiguous run of segments.
        for d in &doomed {
            let res =
                s.fs.unlink(&s.dir.join(seg_name(d.seq)))
                    .and_then(|_| s.fs.sync_dir(&s.dir));
            if let Err(e) = res {
                let err = Error::io(format!("remove WAL segment {}", d.seq), e);
                fail(s, &err.to_string());
                return Err(err);
            }
            s.segments.lock().retain(|x| x.seq != d.seq);
        }
        Ok(doomed.len())
    }

    /// After a durable checkpoint, retire the active segment too if its nonempty contents
    /// end exactly at the cut. A concurrent group can still append to the new segment. If a
    /// group has already written past the cut, keep its segment for recovery.
    pub(crate) fn reclaim_checkpointed_segments(&self, cut: u64) -> Result<usize> {
        let s = &self.shared;
        {
            let mut writer = s.writer.lock();
            if let Some(f) = &s.durable.lock().failed {
                return Err(Error::Failed(f.clone()));
            }
            if writer.next_lsn == cut && writer.info.first_lsn < cut {
                if let Err(e) = rotate(s, &mut writer) {
                    fail(s, &e.to_string());
                    return Err(e);
                }
            }
        }
        self.remove_segments_below(cut)
    }

    /// Appenders currently blocked on buffer space (for tests).
    pub fn space_waiters(&self) -> u32 {
        self.shared.inner.lock().space_waiters
    }

    /// Number of live segment files.
    pub fn segment_count(&self) -> usize {
        self.shared.segments.lock().len()
    }

    /// Marks the WAL failed (used when a dependent durability step fails).
    pub fn poison(&self, why: &str) {
        fail(&self.shared, why);
    }

    /// Writes and syncs everything appended so far, then stops the committer.
    pub fn close(&self) -> Result<()> {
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
}

impl<F: Fs + Clone + 'static> Drop for Wal<F> {
    fn drop(&mut self) {
        let _ = self.close();
    }
}

fn fail<F: Fs>(s: &Shared<F>, why: &str) {
    let why: Arc<str> = why.into();
    // Publish the failure to the durability state first: once any appender can observe the
    // failure, the committer can no longer publish a new durable_lsn.
    {
        let mut d = s.durable.lock();
        if d.failed.is_none() {
            d.failed = Some(why.clone());
        }
        let snapshot = d.clone();
        s.watch.send_replace(snapshot);
    }
    {
        let mut g = s.inner.lock();
        if g.failed.is_none() {
            g.failed = Some(why.clone());
        }
    }
    s.cv_durable.notify_all();
    s.cv_space.notify_all();
    s.cv_work.notify_all();
}

fn rotate<F: Fs>(s: &Shared<F>, writer: &mut SegmentWriter<F::File>) -> Result<()> {
    let (file, info) = create_segment(&s.fs, &s.dir, writer.info.seq + 1, writer.next_lsn)?;
    writer.file = file;
    writer.info = info;
    writer.offset = HEADER_LEN as u64;
    s.segments.lock().push(info);
    Ok(())
}

fn committer<F: Fs>(s: Arc<Shared<F>>) {
    let mut spare: Vec<u8> = Vec::new();
    loop {
        let (mut group, first_lsn, end_lsn) = {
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
            spare.clear();
            let group = std::mem::replace(&mut g.buf, std::mem::take(&mut spare));
            let first = g.buf_first_lsn;
            let end = g.next_lsn;
            g.buf_first_lsn = end;
            (group, first, end)
        };
        s.cv_space.notify_all();
        debug_assert!(end_lsn > first_lsn);

        let mut writer = s.writer.lock();
        if s.durable.lock().failed.is_some() {
            return;
        }
        debug_assert_eq!(writer.next_lsn, first_lsn);
        let result = (|| -> std::io::Result<()> {
            if writer.offset >= s.cfg.segment_bytes {
                rotate(&s, &mut writer).map_err(to_io)?;
            }
            // One positional write; a short count is terminal, never completed by a retry.
            let n = writer.file.write_at(&group, writer.offset)?;
            if n != group.len() {
                return Err(std::io::Error::other(format!(
                    "short WAL write: {n} of {} bytes",
                    group.len()
                )));
            }
            writer.file.sync_data()?;
            writer.offset += group.len() as u64;
            writer.next_lsn = end_lsn;
            Ok(())
        })();
        if let Err(e) = result {
            fail(
                &s,
                &format!(
                    "WAL group [{first_lsn}, {end_lsn}) in segment {}: {e}",
                    writer.info.seq
                ),
            );
            return;
        }
        {
            let mut d = s.durable.lock();
            if d.failed.is_some() {
                // Fail-stop raced with this group: never publish after a failure.
                return;
            }
            d.durable_lsn = end_lsn;
            let snapshot = d.clone();
            s.watch.send_replace(snapshot);
        }
        drop(writer);
        s.cv_durable.notify_all();
        s.inner.lock().groups += 1;
        group.clear();
        spare = group;
    }
}

fn to_io(e: Error) -> std::io::Error {
    std::io::Error::other(e.to_string())
}

fn create_segment<F: Fs>(
    fs: &F,
    dir: &Path,
    seq: u64,
    first_lsn: u64,
) -> Result<(F::File, SegInfo)> {
    let path = dir.join(seg_name(seq));
    let ctx = || format!("create WAL segment {}", path.display());
    let file = fs.open(&path, Open::NEW).map_err(|e| Error::io(ctx(), e))?;
    write_all_at(&file, &encode_header(seq, first_lsn), 0).map_err(|e| Error::io(ctx(), e))?;
    file.sync_data().map_err(|e| Error::io(ctx(), e))?;
    fs.sync_dir(dir).map_err(|e| Error::io(ctx(), e))?;
    Ok((file, SegInfo { seq, first_lsn }))
}

fn list_segments<F: Fs>(fs: &F, dir: &Path) -> Result<Vec<u64>> {
    let entries = fs
        .read_dir(dir)
        .map_err(|e| Error::io(format!("list WAL dir {}", dir.display()), e))?;
    let mut segs = Vec::with_capacity(entries.len());
    for e in entries {
        let name = e.path.file_name().and_then(|n| n.to_str()).unwrap_or("");
        match parse_seg_name(name) {
            Some(seq) => segs.push(seq),
            None => {
                return Err(Error::corrupt(format!(
                    "unrecognised file in WAL dir: {}",
                    e.path.display()
                )))
            }
        }
    }
    Ok(segs)
}

enum SegmentOutcome {
    /// An interrupted creation of the newest segment was removed.
    Removed,
    /// Frames as (offset in the data buffer, body length).
    Frames {
        first_lsn: u64,
        frames: Vec<(usize, usize)>,
    },
}

fn all_zero(b: &[u8]) -> bool {
    b.iter().all(|&x| x == 0)
}

/// Reads and validates one segment. `data` receives the segment bytes.
fn recover_segment<F: Fs>(
    fs: &F,
    path: &Path,
    seq: u64,
    newest: bool,
    data: &mut Vec<u8>,
) -> Result<SegmentOutcome> {
    let max_body = MAX_FORMAT_BODY;
    let ctx = |what: &str| format!("{what} {}", path.display());
    let file = fs
        .open(path, Open::READ)
        .map_err(|e| Error::io(ctx("open WAL segment"), e))?;
    let len = file
        .metadata()
        .map_err(|e| Error::io(ctx("stat WAL segment"), e))?
        .len;
    let len = usize::try_from(len).map_err(|_| Error::corrupt(ctx("WAL segment too large")))?;
    data.clear();
    data.resize(len, 0);
    read_exact_at(&file, data, 0).map_err(|e| Error::io(ctx("read WAL segment"), e))?;
    drop(file);

    // Frames are written only after the header was synced, so a file that is all zero, or no
    // longer than a header whose checksum fails, never held an acknowledged frame.
    let header_ok = |h: &[u8]| {
        (&h[0..8] == MAGIC || &h[0..8] == LEGACY_MAGIC)
            && u32_at(h, 24) == 0
            && u32_at(h, 28) == crc32c::crc32c(&h[0..28])
    };
    // A complete 32-byte header that fails validation is corruption, not an interrupted creation.
    let interrupted_creation = all_zero(data) || len < HEADER_LEN;
    if interrupted_creation {
        if !newest {
            return Err(Error::corrupt(ctx(
                "WAL segment without a valid header that is not the newest",
            )));
        }
        // Created but its header never synced: no frame in it can have been acknowledged.
        fs.unlink(path)
            .map_err(|e| Error::io(ctx("remove interrupted WAL segment"), e))?;
        let dir = path.parent().unwrap();
        fs.sync_dir(dir)
            .map_err(|e| Error::io(ctx("sync WAL dir after removing"), e))?;
        return Ok(SegmentOutcome::Removed);
    }
    let h = &data[..HEADER_LEN];
    if !header_ok(h) {
        return Err(Error::corrupt(ctx("bad WAL segment header")));
    }
    if u64_at(h, 8) != seq {
        return Err(Error::corrupt(ctx(
            "WAL segment header sequence does not match its name",
        )));
    }
    let first_lsn = u64_at(h, 16);

    let mut frames = Vec::new();
    let mut pos = HEADER_LEN;
    let mut truncate_at: Option<usize> = None;
    while pos < len {
        let rest = &data[pos..];
        if all_zero(rest) {
            // Legal zero padding of any length (cx-wal-fix contract 3), verified byte by byte.
            // In the newest segment it is truncated; in a sealed segment it is left in place.
            if newest {
                truncate_at = Some(pos);
            }
            break;
        }
        if rest.len() < PREFIX_LEN {
            // Shorter than a frame prefix: only an interrupted append of the newest segment's last
            // (unsynced, unacknowledged) group can leave this, and only if the bytes have a legal
            // completion.
            if newest && partial_prefix_ok(rest, first_lsn + frames.len() as u64) {
                truncate_at = Some(pos);
                break;
            }
            return Err(Error::corrupt(format!(
                "{}: invalid {}-byte tail at offset {pos}",
                path.display(),
                rest.len()
            )));
        }
        let body_len = u32_at(rest, 0) as usize;
        if u32_at(rest, 4) != crc32c::crc32c(&rest[0..4]) {
            return Err(Error::corrupt(format!(
                "{}: bad frame length checksum at offset {pos}",
                path.display()
            )));
        }
        if body_len < BODY_HEADER_LEN || body_len > max_body {
            return Err(Error::corrupt(format!(
                "{}: frame length {body_len} out of bounds at offset {pos}",
                path.display()
            )));
        }
        let frame_len = PREFIX_LEN + body_len + SUFFIX_LEN;
        if rest.len() < frame_len {
            // Interrupted append of a group whose sync never returned: the bytes present must be
            // a legal prefix of the declared frame.
            if newest
                && partial_body_ok(
                    &rest[PREFIX_LEN..],
                    body_len,
                    first_lsn + frames.len() as u64,
                )
            {
                truncate_at = Some(pos);
                break;
            }
            return Err(Error::corrupt(format!(
                "{}: incomplete or damaged frame at offset {pos}",
                path.display()
            )));
        }
        let body = &rest[PREFIX_LEN..PREFIX_LEN + body_len];
        let crc = u32_at(rest, PREFIX_LEN + body_len);
        if crc != crc32c::crc32c(body) {
            return Err(Error::corrupt(format!(
                "{}: bad frame checksum at offset {pos}",
                path.display()
            )));
        }
        frames.push((pos + PREFIX_LEN, body_len));
        pos += frame_len;
    }
    if let Some(at) = truncate_at {
        let f = fs
            .open(path, Open::RW)
            .map_err(|e| Error::io(ctx("open WAL segment for repair"), e))?;
        f.set_len(at as u64)
            .map_err(|e| Error::io(ctx("truncate WAL segment"), e))?;
        f.sync_all()
            .map_err(|e| Error::io(ctx("sync truncated WAL segment"), e))?;
    }
    Ok(SegmentOutcome::Frames { first_lsn, frames })
}

/// Whether a tail shorter than a frame prefix has a legal completion: when all four length
/// bytes are present the length must be in bounds and any present CRC bytes must match.
fn partial_prefix_ok(b: &[u8], _lsn: u64) -> bool {
    debug_assert!(b.len() < PREFIX_LEN);
    if b.len() < 4 {
        // Some completion of the length is in bounds unless the low bytes already exceed it.
        let mut lo = [0u8; 4];
        lo[..b.len()].copy_from_slice(b);
        let known = u32::from_le_bytes(lo) as u64;
        let stride = 1u64 << (b.len() * 8);
        let mut len = known;
        while len <= MAX_FORMAT_BODY as u64 {
            if len >= BODY_HEADER_LEN as u64 {
                return true;
            }
            len += stride;
        }
        return false;
    }
    let len = u32_at(b, 0) as usize;
    if !(BODY_HEADER_LEN..=MAX_FORMAT_BODY).contains(&len) {
        return false;
    }
    let crc = crc32c::crc32c(&b[0..4]).to_le_bytes();
    b[4..] == crc[..b.len() - 4]
}

/// Whether `got` (the bytes after a valid prefix) can be the start of a body of `body_len` bytes
/// for LSN `lsn` followed by its CRC.
fn partial_body_ok(got: &[u8], body_len: usize, lsn: u64) -> bool {
    let hdr_known = got.len().min(BODY_HEADER_LEN);
    let lsn_bytes = lsn.to_le_bytes();
    for (i, &b) in got[..hdr_known].iter().enumerate() {
        let ok = match i {
            0..=7 => b == lsn_bytes[i],
            8 => (KIND_SERIES_DEF..=KIND_REPLICA_TYPED_SAMPLES).contains(&b),
            9..=11 => b == 0,
            _ => true,
        };
        if !ok {
            return false;
        }
    }
    if got.len() > body_len {
        let crc = crc32c::crc32c(&got[..body_len]).to_le_bytes();
        if got[body_len..] != crc[..got.len() - body_len] {
            return false;
        }
    }
    true
}

fn parse_body(body: &[u8], expected_lsn: u64) -> Result<Frame<'_>> {
    let lsn = u64_at(body, 0);
    if lsn != expected_lsn {
        return Err(Error::corrupt(format!(
            "WAL frame LSN {lsn}, expected {expected_lsn}"
        )));
    }
    if body[9..12] != [0, 0, 0] {
        return Err(Error::corrupt("nonzero reserved bytes in WAL frame"));
    }
    if !(KIND_SERIES_DEF..=KIND_REPLICA_TYPED_SAMPLES).contains(&body[8]) {
        return Err(Error::corrupt(format!(
            "unknown WAL frame kind {}",
            body[8]
        )));
    }
    Ok(Frame {
        lsn,
        kind: body[8],
        stream: u32_at(body, 12),
        epoch: u32_at(body, 16),
        payload: &body[BODY_HEADER_LEN..],
    })
}

#[cfg(test)]
mod tests;
