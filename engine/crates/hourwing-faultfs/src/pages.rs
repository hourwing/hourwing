// SPDX-License-Identifier: Apache-2.0
//! Rebuildable scratch storage. These bytes never participate in WAL recovery or
//! manifest publication. A failed allocation leaves the heap index authoritative.
use crate::{errno, Session};
use memmap2::{Mmap, MmapOptions};
use std::fs::File;
use std::io::{self, BufWriter, Write};
use std::os::unix::{
    fs::{FileExt, MetadataExt},
    io::AsRawFd,
};
use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::Instant;

static MAPPED_BYTES: AtomicU64 = AtomicU64::new(0);
static TOUCHED_BYTES: AtomicU64 = AtomicU64::new(0);
static RELEASED_BYTES: AtomicU64 = AtomicU64::new(0);
static MONOTONIC_EPOCH: OnceLock<Instant> = OnceLock::new();

#[inline]
fn monotonic_ns() -> u64 {
    let origin = MONOTONIC_EPOCH.get_or_init(Instant::now);
    u64::try_from(origin.elapsed().as_nanos())
        .unwrap_or(u64::MAX)
        .max(1)
}

/// Owner category for rebuildable scratch mappings. Every mapping belongs to
/// exactly one category so per-kind totals reconcile with global counters.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
#[repr(usize)]
pub enum PageKind {
    Directory = 0,
    Allocator = 1,
    Label = 2,
    Bounds = 3,
    Retry = 4,
    Other = 5,
}

impl PageKind {
    pub const COUNT: usize = 6;
    pub const ALL: [Self; Self::COUNT] = [
        Self::Directory,
        Self::Allocator,
        Self::Label,
        Self::Bounds,
        Self::Retry,
        Self::Other,
    ];

    #[inline]
    pub const fn index(self) -> usize {
        self as usize
    }

    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Directory => "directory",
            Self::Allocator => "allocator",
            Self::Label => "label",
            Self::Bounds => "bounds",
            Self::Retry => "retry",
            Self::Other => "other",
        }
    }
}

/// Snapshot of process-wide scratch mapping counters for one [`PageKind`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct PageKindMetrics {
    pub live_mappings: u64,
    pub peak_mappings: u64,
    pub mapped_bytes: u64,
    pub peak_mapped_bytes: u64,
    pub touched_bytes: u64,
    pub peak_touched_bytes: u64,
    pub released_bytes: u64,
    pub captured_fds: u64,
    pub peak_captured_fds: u64,
    pub uncaptured_total: u64,
    pub copy_at_ok_total: u64,
    pub copy_at_short_read_total: u64,
    pub copy_at_no_fd_fallback_total: u64,
    pub pin_from_as_ref_total: u64,
    pub pin_from_copy_fallback_total: u64,
    pub pin_retouch_total: u64,
    pub pin_since_retire_ms_sum: u64,
    pub pin_since_retire_ms_min: u64,
    pub pin_since_retire_ms_max: u64,
    pub retire_not_last_reader_total: u64,
    pub retire_remap_ok_total: u64,
    pub retire_remap_err_total: u64,
    pub retire_hint_ok_total: u64,
    pub retire_hint_err_total: u64,
    pub drop_total: u64,
    pub drop_while_touched_total: u64,
    pub drop_touched_bytes_total: u64,
}

/// Process-wide scratch mapping metrics broken down by [`PageKind`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct PageFileMetricsSnapshot {
    pub live_fds: u64,
    pub fd_limit: u64,
    pub mapped_bytes: u64,
    pub touched_bytes: u64,
    pub released_bytes: u64,
    pub by_kind: [PageKindMetrics; PageKind::COUNT],
}

impl PageFileMetricsSnapshot {
    #[inline]
    pub fn kind(&self, kind: PageKind) -> PageKindMetrics {
        self.by_kind[kind.index()]
    }
}

struct PageKindCounters {
    live_mappings: AtomicU64,
    peak_mappings: AtomicU64,
    mapped_bytes: AtomicU64,
    peak_mapped_bytes: AtomicU64,
    touched_bytes: AtomicU64,
    peak_touched_bytes: AtomicU64,
    released_bytes: AtomicU64,
    captured_fds: AtomicU64,
    peak_captured_fds: AtomicU64,
    uncaptured_total: AtomicU64,
    copy_at_ok_total: AtomicU64,
    copy_at_short_read_total: AtomicU64,
    copy_at_no_fd_fallback_total: AtomicU64,
    pin_from_as_ref_total: AtomicU64,
    pin_from_copy_fallback_total: AtomicU64,
    pin_retouch_total: AtomicU64,
    pin_since_retire_ms_sum: AtomicU64,
    pin_since_retire_ms_min: AtomicU64,
    pin_since_retire_ms_max: AtomicU64,
    retire_not_last_reader_total: AtomicU64,
    retire_remap_ok_total: AtomicU64,
    retire_remap_err_total: AtomicU64,
    retire_hint_ok_total: AtomicU64,
    retire_hint_err_total: AtomicU64,
    drop_total: AtomicU64,
    drop_while_touched_total: AtomicU64,
    drop_touched_bytes_total: AtomicU64,
}

impl PageKindCounters {
    const fn new() -> Self {
        Self {
            live_mappings: AtomicU64::new(0),
            peak_mappings: AtomicU64::new(0),
            mapped_bytes: AtomicU64::new(0),
            peak_mapped_bytes: AtomicU64::new(0),
            touched_bytes: AtomicU64::new(0),
            peak_touched_bytes: AtomicU64::new(0),
            released_bytes: AtomicU64::new(0),
            captured_fds: AtomicU64::new(0),
            peak_captured_fds: AtomicU64::new(0),
            uncaptured_total: AtomicU64::new(0),
            copy_at_ok_total: AtomicU64::new(0),
            copy_at_short_read_total: AtomicU64::new(0),
            copy_at_no_fd_fallback_total: AtomicU64::new(0),
            pin_from_as_ref_total: AtomicU64::new(0),
            pin_from_copy_fallback_total: AtomicU64::new(0),
            pin_retouch_total: AtomicU64::new(0),
            pin_since_retire_ms_sum: AtomicU64::new(0),
            pin_since_retire_ms_min: AtomicU64::new(u64::MAX),
            pin_since_retire_ms_max: AtomicU64::new(0),
            retire_not_last_reader_total: AtomicU64::new(0),
            retire_remap_ok_total: AtomicU64::new(0),
            retire_remap_err_total: AtomicU64::new(0),
            retire_hint_ok_total: AtomicU64::new(0),
            retire_hint_err_total: AtomicU64::new(0),
            drop_total: AtomicU64::new(0),
            drop_while_touched_total: AtomicU64::new(0),
            drop_touched_bytes_total: AtomicU64::new(0),
        }
    }

    fn snapshot(&self) -> PageKindMetrics {
        let retouch = self.pin_retouch_total.load(Ordering::Relaxed);
        let raw_min = self.pin_since_retire_ms_min.load(Ordering::Relaxed);
        PageKindMetrics {
            live_mappings: self.live_mappings.load(Ordering::Relaxed),
            peak_mappings: self.peak_mappings.load(Ordering::Relaxed),
            mapped_bytes: self.mapped_bytes.load(Ordering::Relaxed),
            peak_mapped_bytes: self.peak_mapped_bytes.load(Ordering::Relaxed),
            touched_bytes: self.touched_bytes.load(Ordering::Relaxed),
            peak_touched_bytes: self.peak_touched_bytes.load(Ordering::Relaxed),
            released_bytes: self.released_bytes.load(Ordering::Relaxed),
            captured_fds: self.captured_fds.load(Ordering::Relaxed),
            peak_captured_fds: self.peak_captured_fds.load(Ordering::Relaxed),
            uncaptured_total: self.uncaptured_total.load(Ordering::Relaxed),
            copy_at_ok_total: self.copy_at_ok_total.load(Ordering::Relaxed),
            copy_at_short_read_total: self.copy_at_short_read_total.load(Ordering::Relaxed),
            copy_at_no_fd_fallback_total: self.copy_at_no_fd_fallback_total.load(Ordering::Relaxed),
            pin_from_as_ref_total: self.pin_from_as_ref_total.load(Ordering::Relaxed),
            pin_from_copy_fallback_total: self.pin_from_copy_fallback_total.load(Ordering::Relaxed),
            pin_retouch_total: retouch,
            pin_since_retire_ms_sum: self.pin_since_retire_ms_sum.load(Ordering::Relaxed),
            pin_since_retire_ms_min: if retouch == 0 || raw_min == u64::MAX {
                0
            } else {
                raw_min
            },
            pin_since_retire_ms_max: self.pin_since_retire_ms_max.load(Ordering::Relaxed),
            retire_not_last_reader_total: self.retire_not_last_reader_total.load(Ordering::Relaxed),
            retire_remap_ok_total: self.retire_remap_ok_total.load(Ordering::Relaxed),
            retire_remap_err_total: self.retire_remap_err_total.load(Ordering::Relaxed),
            retire_hint_ok_total: self.retire_hint_ok_total.load(Ordering::Relaxed),
            retire_hint_err_total: self.retire_hint_err_total.load(Ordering::Relaxed),
            drop_total: self.drop_total.load(Ordering::Relaxed),
            drop_while_touched_total: self.drop_while_touched_total.load(Ordering::Relaxed),
            drop_touched_bytes_total: self.drop_touched_bytes_total.load(Ordering::Relaxed),
        }
    }
}

static KIND_COUNTERS: [PageKindCounters; PageKind::COUNT] = [
    PageKindCounters::new(),
    PageKindCounters::new(),
    PageKindCounters::new(),
    PageKindCounters::new(),
    PageKindCounters::new(),
    PageKindCounters::new(),
];

#[derive(Clone, Copy)]
enum PinSource {
    AsRef,
    CopyFallback,
}

#[derive(Debug)]
struct Mapping {
    kind: PageKind,
    backing: Option<Arc<ReopenFile>>,
    file_offset: u64,
    len: usize,
    touched: AtomicBool,
    last_pinned_ns: AtomicU64,
    last_retired_ns: AtomicU64,
    state: Mutex<PageState>,
}

#[derive(Debug)]
struct PageState {
    pages: Arc<Mmap>,
    usage: PageUse,
}

#[derive(Debug, PartialEq, Eq)]
enum PageUse {
    Cold,
    Touched,
    /// Still charged. Defer further hints until the next read pin.
    #[cfg(target_os = "macos")]
    HintAttempted,
}

impl Drop for Mapping {
    fn drop(&mut self) {
        let len = self.len as u64;
        let counters = &KIND_COUNTERS[self.kind.index()];
        MAPPED_BYTES.fetch_sub(len, Ordering::Relaxed);
        counters.mapped_bytes.fetch_sub(len, Ordering::Relaxed);
        counters.live_mappings.fetch_sub(1, Ordering::Relaxed);
        counters.drop_total.fetch_add(1, Ordering::Relaxed);
        if self
            .state
            .get_mut()
            .is_ok_and(|state| state.usage != PageUse::Cold)
        {
            TOUCHED_BYTES.fetch_sub(len, Ordering::Relaxed);
            counters.touched_bytes.fetch_sub(len, Ordering::Relaxed);
            counters
                .drop_while_touched_total
                .fetch_add(1, Ordering::Relaxed);
            counters
                .drop_touched_bytes_total
                .fetch_add(len, Ordering::Relaxed);
        }
    }
}

/// A handle to a sealed scratch file. A view pins the mapping on first
/// access and needs no further locks while borrowed, including by snapshots.
#[derive(Debug)]
pub struct PageFile {
    view: OnceLock<Arc<Mmap>>,
    mapping: Arc<Mapping>,
}

impl Clone for PageFile {
    fn clone(&self) -> Self {
        Self {
            view: OnceLock::new(),
            mapping: self.mapping.clone(),
        }
    }
}

impl PageFile {
    /// Process-wide sum of the file lengths pinned by live mappings. Clones
    /// share one charge until the last pin drops. This does not measure RSS.
    pub fn mapped_bytes() -> u64 {
        MAPPED_BYTES.load(Ordering::Relaxed)
    }

    /// Conservative working-set charge. A mapped read charges the entire
    /// image once, irrespective of how many slabs and snapshots reference it.
    pub fn touched_bytes() -> u64 {
        TOUCHED_BYTES.load(Ordering::Relaxed)
    }

    /// Conservative working-set charge for mappings belonging to `kind`.
    #[inline]
    pub fn touched_bytes_by_kind(kind: PageKind) -> u64 {
        KIND_COUNTERS[kind.index()]
            .touched_bytes
            .load(Ordering::Relaxed)
    }

    /// Conservative working-set charge for all mappings except `excluded`.
    #[inline]
    pub fn touched_bytes_excluding(excluded: PageKind) -> u64 {
        let mut sum = 0u64;
        for kind in PageKind::ALL {
            if kind != excluded {
                sum = sum.saturating_add(
                    KIND_COUNTERS[kind.index()]
                        .touched_bytes
                        .load(Ordering::Relaxed),
                );
            }
        }
        sum
    }

    /// Fast lock-free check for whether any handle on this mapping has already pinned it.
    #[inline]
    pub fn is_mapping_touched(&self) -> bool {
        self.mapping.touched.load(Ordering::Relaxed)
    }

    /// Return a mapped slice when already pinned or when pinning stays within
    /// `kind_budget` bytes for `self.kind()`. Returns `None` without touching
    /// the mapping if pinning would exceed `kind_budget`.
    #[inline]
    pub fn as_ref_if_within_budget(&self, kind_budget: u64) -> Option<&[u8]> {
        if let Some(view) = self.view.get() {
            return Some(&view[..]);
        }
        if self.mapping.touched.load(Ordering::Acquire) {
            return Some(self.as_ref());
        }
        if kind_budget == 0 {
            return None;
        }
        let len = self.mapping.len as u64;
        let current = KIND_COUNTERS[self.mapping.kind.index()]
            .touched_bytes
            .load(Ordering::Relaxed);
        if current.saturating_add(len) > kind_budget {
            return None;
        }
        Some(self.view.get_or_init(|| self.pin(PinSource::AsRef)))
    }

    /// Returns `true` when this mapping has not been pinned within `min_idle`.
    #[inline]
    pub fn is_idle_for(&self, min_idle: std::time::Duration) -> bool {
        if min_idle.is_zero() {
            return true;
        }
        let last_pinned = self.mapping.last_pinned_ns.load(Ordering::Relaxed);
        if last_pinned == 0 {
            return true;
        }
        let min_ns = u64::try_from(min_idle.as_nanos()).unwrap_or(u64::MAX);
        monotonic_ns().saturating_sub(last_pinned) >= min_ns
    }

    /// Nonblocking hint for a maintenance pass. All clones see the same
    /// mapping, even if this handle has no view. Defer on contention or
    /// after a best-effort Darwin hint until another reader pins the image.
    /// Only `unpin` can decide whether the last reader has released its pin.
    pub fn try_is_touched(&self) -> Option<bool> {
        match self.mapping.state.try_lock().ok()?.usage {
            PageUse::Cold => Some(false),
            PageUse::Touched => Some(true),
            #[cfg(target_os = "macos")]
            PageUse::HintAttempted => None,
        }
    }

    /// Logical image lengths successfully retired, including untouched
    /// subranges. Use independent RSS measurements for actual residency.
    pub fn released_bytes() -> u64 {
        RELEASED_BYTES.load(Ordering::Relaxed)
    }

    /// Process-wide mapping and descriptor metrics split by [`PageKind`].
    pub fn metrics_snapshot() -> PageFileMetricsSnapshot {
        let mut by_kind = [PageKindMetrics::default(); PageKind::COUNT];
        for kind in PageKind::ALL {
            by_kind[kind.index()] = KIND_COUNTERS[kind.index()].snapshot();
        }
        PageFileMetricsSnapshot {
            live_fds: DESCRIPTORS.load(Ordering::Relaxed),
            fd_limit: effective_descriptor_limit(),
            mapped_bytes: MAPPED_BYTES.load(Ordering::Relaxed),
            touched_bytes: TOUCHED_BYTES.load(Ordering::Relaxed),
            released_bytes: RELEASED_BYTES.load(Ordering::Relaxed),
            by_kind,
        }
    }

    /// Owner category assigned when this mapping was sealed.
    #[inline]
    pub fn kind(&self) -> PageKind {
        self.mapping.kind
    }

    /// Logical byte length of this sealed scratch image.
    #[inline]
    pub fn len(&self) -> usize {
        self.mapping.len
    }

    /// Returns true if this image has zero logical bytes.
    #[inline]
    pub fn is_empty(&self) -> bool {
        self.mapping.len == 0
    }

    /// Returns true if this mapping retains a private backing descriptor.
    #[inline]
    pub fn has_backing_fd(&self) -> bool {
        self.mapping.backing.is_some()
    }

    /// Process-local identifier of the immutable anonymous backing file, if FD-backed.
    #[inline]
    pub fn backing_id(&self) -> Option<u64> {
        self.mapping.backing.as_ref().map(|b| b.2)
    }

    /// Current number of live logical subranges sharing this mapping's backing FD.
    #[inline]
    pub fn backing_live_subranges(&self) -> usize {
        self.mapping.backing.as_ref().map_or(0, Arc::strong_count)
    }

    /// Total number of logical subranges originally sealed into this mapping's backing FD.
    #[inline]
    pub fn backing_total_subranges(&self) -> usize {
        self.mapping.backing.as_ref().map_or(0, |b| b.3)
    }

    /// Budgeted off-lock repacking of live logical images (e.g. from low-survival
    /// shared backings or previously uncaptured images) into one fresh shared
    /// immutable anonymous backing. Streams via bounded 64 KiB `copy_at` chunks
    /// so FD-backed sources never pin their mappings.
    pub fn repack_into_shared_batch(
        images: &[&PageFile],
        writer: PageWriter,
        kind: PageKind,
    ) -> io::Result<Vec<PageFile>> {
        if images.is_empty() {
            return Ok(Vec::new());
        }
        let mut batch = writer.into_shared_batch(kind)?;
        let ps = batch.page_size;
        let expected_total = images.iter().try_fold(0usize, |acc, img| {
            let aligned = acc
                .checked_add(ps - 1)
                .map(|v| v / ps * ps)
                .ok_or_else(|| errno(libc::EFBIG))?;
            aligned
                .checked_add(img.len())
                .ok_or_else(|| errno(libc::EFBIG))
        })?;
        batch.preflight_batch(expected_total)?;
        let mut chunk = vec![0u8; 64 << 10];
        for img in images {
            let start = batch.begin_subrange()?;
            let mut off = 0usize;
            let total = img.len();
            while off < total {
                let take = (total - off).min(chunk.len());
                img.copy_at(off, &mut chunk[..take]);
                batch.writer_mut().append(&chunk[..take])?;
                off += take;
            }
            batch.finish_subrange(start)?;
        }
        batch.seal()
    }

    /// Drop this handle's read pin. Only the last reader can retire pages.
    /// An unpinned handle can subsequently read the same immutable image.
    /// On Darwin without a spare descriptor, a reclamation hint alone
    /// returns false and leaves the image charged until the mapping drops.
    pub fn unpin(&mut self) -> bool {
        self.retire(Mapping::retire)
    }

    /// Drop only this handle's view. A maintenance worker can later
    /// unpin a single handle per file outside the tablet pool lock.
    pub fn forget_view(&mut self) {
        self.view.take();
    }

    /// Read a bounded range without pinning the mapping. On descriptor
    /// pressure or a failed positional read, copy the *entire* requested
    /// range from the original immutable view. A short read is never a miss.
    pub fn copy_at(&self, offset: usize, out: &mut [u8]) {
        let end = offset
            .checked_add(out.len())
            .expect("scratch range overflow");
        assert!(end <= self.mapping.len);
        let counters = &KIND_COUNTERS[self.mapping.kind.index()];
        if let Some(file) = &self.mapping.backing {
            let abs_offset = self
                .mapping
                .file_offset
                .checked_add(offset as u64)
                .expect("backing offset overflow");
            if file.0.read_exact_at(out, abs_offset).is_ok() {
                counters.copy_at_ok_total.fetch_add(1, Ordering::Relaxed);
                return;
            }
            counters
                .copy_at_short_read_total
                .fetch_add(1, Ordering::Relaxed);
        } else {
            counters
                .copy_at_no_fd_fallback_total
                .fetch_add(1, Ordering::Relaxed);
        }
        // A fallback must not leave a long-lived view on a directory
        // snapshot. Pin only until the copy completes, like a short reader.
        out.copy_from_slice(&self.pin(PinSource::CopyFallback)[offset..end]);
    }

    fn pin(&self, source: PinSource) -> Arc<Mmap> {
        let counters = &KIND_COUNTERS[self.mapping.kind.index()];
        match source {
            PinSource::AsRef => {
                counters
                    .pin_from_as_ref_total
                    .fetch_add(1, Ordering::Relaxed);
            }
            PinSource::CopyFallback => {
                counters
                    .pin_from_copy_fallback_total
                    .fetch_add(1, Ordering::Relaxed);
            }
        }
        let mut state = self.mapping.state.lock().expect("scratch mapping poisoned");
        if state.usage == PageUse::Cold {
            let len = self.mapping.len as u64;
            TOUCHED_BYTES.fetch_add(len, Ordering::Relaxed);
            let prev = counters.touched_bytes.fetch_add(len, Ordering::Relaxed);
            counters
                .peak_touched_bytes
                .fetch_max(prev + len, Ordering::Relaxed);
            let last_retired = self.mapping.last_retired_ns.load(Ordering::Relaxed);
            if last_retired > 0 {
                let elapsed_ms = monotonic_ns().saturating_sub(last_retired) / 1_000_000;
                counters.pin_retouch_total.fetch_add(1, Ordering::Relaxed);
                counters
                    .pin_since_retire_ms_sum
                    .fetch_add(elapsed_ms, Ordering::Relaxed);
                counters
                    .pin_since_retire_ms_min
                    .fetch_min(elapsed_ms, Ordering::Relaxed);
                counters
                    .pin_since_retire_ms_max
                    .fetch_max(elapsed_ms, Ordering::Relaxed);
            }
        }
        state.usage = PageUse::Touched;
        self.mapping
            .last_pinned_ns
            .store(monotonic_ns(), Ordering::Relaxed);
        self.mapping.touched.store(true, Ordering::Release);
        state.pages.clone()
    }

    fn retire(&mut self, release: impl FnOnce(&Mapping, &mut Mmap) -> PageUse) -> bool {
        self.forget_view();
        let counters = &KIND_COUNTERS[self.mapping.kind.index()];
        let mut state = self.mapping.state.lock().expect("scratch mapping poisoned");
        if state.usage != PageUse::Touched {
            return false;
        }
        let Some(pages) = Arc::get_mut(&mut state.pages) else {
            counters
                .retire_not_last_reader_total
                .fetch_add(1, Ordering::Relaxed);
            return false;
        };
        state.usage = release(&self.mapping, pages);
        if state.usage != PageUse::Cold {
            return false;
        }
        let len = self.mapping.len as u64;
        self.mapping
            .last_retired_ns
            .store(monotonic_ns(), Ordering::Relaxed);
        self.mapping.last_pinned_ns.store(0, Ordering::Relaxed);
        self.mapping.touched.store(false, Ordering::Release);
        TOUCHED_BYTES.fetch_sub(len, Ordering::Relaxed);
        RELEASED_BYTES.fetch_add(len, Ordering::Relaxed);
        counters.touched_bytes.fetch_sub(len, Ordering::Relaxed);
        counters.released_bytes.fetch_add(len, Ordering::Relaxed);
        true
    }
}

impl AsRef<[u8]> for PageFile {
    fn as_ref(&self) -> &[u8] {
        self.view.get_or_init(|| self.pin(PinSource::AsRef))
    }
}

// A bounded pool of private descriptors supports positional reads. Darwin
// also needs these to retire a view because MADV_DONTNEED only lowers
// reclamation priority. Never reopen by name or change protection.
#[derive(Debug)]
struct ReopenFile(File, PageKind, u64, usize);

static DESCRIPTORS: AtomicU64 = AtomicU64::new(0);
static DESCRIPTOR_LIMIT_OVERRIDE: AtomicU64 = AtomicU64::new(u64::MAX);
static NEXT_BACKING_ID: AtomicU64 = AtomicU64::new(1);

fn host_page_size() -> usize {
    static PAGE_SIZE: OnceLock<usize> = OnceLock::new();
    *PAGE_SIZE.get_or_init(|| {
        // SAFETY: sysconf(_SC_PAGESIZE) is a thread-safe POSIX query.
        let raw = unsafe { libc::sysconf(libc::_SC_PAGESIZE) };
        if raw > 0 {
            usize::try_from(raw).unwrap_or(4096).max(4096)
        } else {
            4096
        }
    })
}

fn os_descriptor_limit() -> u64 {
    static LIMIT: OnceLock<u64> = OnceLock::new();
    *LIMIT.get_or_init(|| {
        let mut limit = libc::rlimit {
            rlim_cur: 0,
            rlim_max: 0,
        };
        // SAFETY: getrlimit writes into one initialized rlimit value.
        if unsafe { libc::getrlimit(libc::RLIMIT_NOFILE, &mut limit) } != 0 {
            return 0;
        }
        (limit.rlim_cur / 4).min(1024)
    })
}

fn effective_descriptor_limit() -> u64 {
    let override_limit = DESCRIPTOR_LIMIT_OVERRIDE.load(Ordering::Relaxed);
    if override_limit != u64::MAX {
        override_limit
    } else {
        os_descriptor_limit()
    }
}

/// Scoped fault-injection guard for testing descriptor pressure without
/// modifying host `RLIMIT_NOFILE`.
pub struct DescriptorLimitGuard {
    prev: u64,
}

impl DescriptorLimitGuard {
    pub fn new(limit: u64) -> Self {
        let clamped = limit.min(u64::MAX - 1);
        let prev = DESCRIPTOR_LIMIT_OVERRIDE.swap(clamped, Ordering::AcqRel);
        Self { prev }
    }
}

impl Drop for DescriptorLimitGuard {
    fn drop(&mut self) {
        DESCRIPTOR_LIMIT_OVERRIDE.store(self.prev, Ordering::Release);
    }
}

impl ReopenFile {
    fn capture(file: File, kind: PageKind, total_subranges: usize) -> Option<Self> {
        let limit = effective_descriptor_limit();
        let counters = &KIND_COUNTERS[kind.index()];
        if DESCRIPTORS
            .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |n| {
                (n < limit).then_some(n + 1)
            })
            .is_err()
        {
            counters.uncaptured_total.fetch_add(1, Ordering::Relaxed);
            return None;
        }
        let prev = counters.captured_fds.fetch_add(1, Ordering::Relaxed);
        counters
            .peak_captured_fds
            .fetch_max(prev + 1, Ordering::Relaxed);
        let id = NEXT_BACKING_ID.fetch_add(1, Ordering::Relaxed);
        // Transfer the flushed writer's descriptor. Duplicating it could
        // fail precisely when the process reaches its open-file limit.
        Some(Self(file, kind, id, total_subranges.max(1)))
    }
}

impl Drop for ReopenFile {
    fn drop(&mut self) {
        DESCRIPTORS.fetch_sub(1, Ordering::Relaxed);
        KIND_COUNTERS[self.1.index()]
            .captured_fds
            .fetch_sub(1, Ordering::Relaxed);
    }
}

impl Mapping {
    #[cfg(target_os = "macos")]
    fn retire(&self, pages: &mut Mmap) -> PageUse {
        let counters = &KIND_COUNTERS[self.kind.index()];
        let Some(file) = &self.backing else {
            // No descriptor can be recovered for this unnamed file. Ask
            // Darwin once per pin cycle, even if the kernel rejects the hint.
            // Neither outcome proves eviction. Keep the full charge.
            if Self::advise_dont_need(pages) {
                counters
                    .retire_hint_ok_total
                    .fetch_add(1, Ordering::Relaxed);
            } else {
                counters
                    .retire_hint_err_total
                    .fetch_add(1, Ordering::Relaxed);
            }
            return PageUse::HintAttempted;
        };
        // SAFETY: same sealed, unnamed file and page-aligned subrange. Its only
        // remaining descriptor is private here. No writes, truncation or writable views exist.
        let replacement = unsafe {
            MmapOptions::new()
                .offset(self.file_offset)
                .len(self.len)
                .map_copy_read_only(&file.0)
        };
        match replacement {
            Ok(new_view) => {
                *pages = new_view;
                counters
                    .retire_remap_ok_total
                    .fetch_add(1, Ordering::Relaxed);
                PageUse::Cold
            }
            Err(_) => {
                counters
                    .retire_remap_err_total
                    .fetch_add(1, Ordering::Relaxed);
                PageUse::Touched
            }
        }
    }

    #[cfg(not(target_os = "macos"))]
    fn retire(&self, pages: &mut Mmap) -> PageUse {
        let counters = &KIND_COUNTERS[self.kind.index()];
        if Self::advise_dont_need(pages) {
            counters
                .retire_hint_ok_total
                .fetch_add(1, Ordering::Relaxed);
            PageUse::Cold
        } else {
            counters
                .retire_hint_err_total
                .fetch_add(1, Ordering::Relaxed);
            PageUse::Touched
        }
    }

    fn advise_dont_need(pages: &mut Mmap) -> bool {
        // SAFETY: exclusive access, a clean private mapping of a sealed file
        // and no writable aliases. Refaults read identical bytes.
        unsafe {
            pages
                .unchecked_advise(memmap2::UncheckedAdvice::DontNeed)
                .is_ok()
        }
    }
}

/// No file descriptor, writable alias or path escapes this type.
pub struct PageWriter {
    session: Arc<Session>,
    file: Option<BufWriter<File>>,
    length: usize,
    check_at: usize,
}

impl PageWriter {
    pub(super) fn new(root: &Path, session: Arc<Session>) -> io::Result<Self> {
        let file = tempfile::tempfile_in(root)?;
        if file.metadata()?.nlink() != 0 {
            return Err(io::Error::other("scratch file must be unnamed"));
        }
        Ok(Self {
            session,
            file: Some(BufWriter::with_capacity(64 * 1024, file)),
            length: 0,
            check_at: 0,
        })
    }

    pub fn position(&self) -> usize {
        self.length
    }

    /// Check space for this many additional bytes before expensive serialization.
    /// This reserves no blocks. Appends keep checking as the file grows.
    pub fn preflight(&self, expected_bytes: usize) -> io::Result<()> {
        let _session = self.session.mutation()?;
        let file = self.file.as_ref().ok_or_else(|| errno(libc::EIO))?;
        self.end_after(expected_bytes)?;
        Self::check_space(file, expected_bytes)
    }

    fn end_after(&self, additional: usize) -> io::Result<usize> {
        self.length
            .checked_add(additional)
            .filter(|&end| end <= isize::MAX as usize)
            .ok_or_else(|| errno(libc::EFBIG))
    }

    /// An append error permanently invalidates this writer, even if a prefix
    /// reached disk and its length happens to match the last good position.
    pub fn append(&mut self, bytes: &[u8]) -> io::Result<()> {
        let result = self.try_append(bytes);
        if result.is_err() {
            self.discard();
        }
        result
    }

    fn try_append(&mut self, bytes: &[u8]) -> io::Result<()> {
        let _session = self.session.mutation()?;
        let end = self.end_after(bytes.len())?;
        let file = self.file.as_mut().ok_or_else(|| errno(libc::EIO))?;
        if end > self.check_at {
            Self::check_space(file, bytes.len())?;
            self.check_at = end.saturating_add(4 << 20);
        }
        file.write_all(bytes)?;
        self.length = end;
        Ok(())
    }

    fn check_space(file: &BufWriter<File>, needed: usize) -> io::Result<()> {
        let mut info = std::mem::MaybeUninit::<libc::statvfs>::uninit();
        // SAFETY: we hold the open file and supply storage for one statvfs result.
        if unsafe { libc::fstatvfs(file.get_ref().as_raw_fd(), info.as_mut_ptr()) } != 0 {
            return Err(io::Error::last_os_error());
        }
        // SAFETY: successful fstatvfs initialized info.
        let stat = unsafe { info.assume_init() };
        let free = (stat.f_bavail as u128) * (stat.f_frsize as u128);
        let total = (stat.f_blocks as u128) * (stat.f_frsize as u128);
        Self::check_budget(free, total, file.buffer().len() as u128 + needed as u128)
    }

    fn check_budget(free: u128, total: u128, needed: u128) -> io::Result<()> {
        let reserve = (total / 20).clamp(256 << 20, 4 << 30);
        if free > total || free < reserve + (8 << 20) + needed {
            return Err(io::Error::new(
                io::ErrorKind::StorageFull,
                "insufficient space for optional identity pages",
            ));
        }
        Ok(())
    }

    /// Verify writeback on the original descriptor before exposing any bytes.
    pub fn seal(self) -> io::Result<PageFile> {
        self.seal_with_kind(PageKind::Other)
    }

    /// Verify writeback and classify the sealed mapping under `kind`.
    pub fn seal_with_kind(self, kind: PageKind) -> io::Result<PageFile> {
        self.finish(File::sync_data, cfg!(target_os = "macos"), kind)
    }

    /// Request positional access for cold scans and sparse index probes.
    /// Failure to reserve a descriptor retains ordinary mapped access.
    pub fn seal_for_reads(self) -> io::Result<PageFile> {
        self.seal_for_reads_with_kind(PageKind::Other)
    }

    /// Request positional access and classify the sealed mapping under `kind`.
    pub fn seal_for_reads_with_kind(self, kind: PageKind) -> io::Result<PageFile> {
        self.finish(File::sync_data, true, kind)
    }

    #[cfg(test)]
    fn seal_with(self, writeback: impl FnOnce(&File) -> io::Result<()>) -> io::Result<PageFile> {
        self.finish(writeback, cfg!(target_os = "macos"), PageKind::Other)
    }

    /// Convert an empty writer into a shared read-only immutable anonymous
    /// backing batch that packs multiple page-aligned logical images under one FD.
    pub fn into_shared_batch(self, kind: PageKind) -> io::Result<SharedPageBatch> {
        if self.length != 0 {
            return Err(io::Error::other(
                "shared page batch requires an empty scratch writer",
            ));
        }
        Ok(SharedPageBatch {
            writer: self,
            kind,
            entries: Vec::new(),
            page_size: host_page_size(),
        })
    }

    fn finish(
        mut self,
        writeback: impl FnOnce(&File) -> io::Result<()>,
        retain_file: bool,
        kind: PageKind,
    ) -> io::Result<PageFile> {
        let _session = self.session.mutation()?;
        let writer = self.file.as_mut().ok_or_else(|| errno(libc::EIO))?;
        if self.length == 0 {
            return Err(io::Error::other("empty identity page file"));
        }
        writer.flush()?;
        let (file, _) = self
            .file
            .take()
            .ok_or_else(|| errno(libc::EIO))?
            .into_parts();
        // A successful write and matching length can still hide delayed ENOSPC
        // or EIO. Check once per file, outside the durable Session::sync path.
        writeback(&file)?;
        let metadata = file.metadata()?;
        if metadata.nlink() != 0 || metadata.len() != self.length as u64 {
            return Err(io::Error::other("incomplete identity page file"));
        }
        // SAFETY: this process owns the unnamed file exclusively. Only
        // Mapping can keep a private descriptor to remap the sealed bytes.
        // No method exposes the file for further writes or truncation.
        let pages = unsafe {
            MmapOptions::new()
                .len(self.length)
                .map_copy_read_only(&file)?
        };
        let len = pages.len() as u64;
        let counters = &KIND_COUNTERS[kind.index()];
        MAPPED_BYTES.fetch_add(len, Ordering::Relaxed);
        let prev_mapped = counters.mapped_bytes.fetch_add(len, Ordering::Relaxed);
        counters
            .peak_mapped_bytes
            .fetch_max(prev_mapped + len, Ordering::Relaxed);
        let prev_live = counters.live_mappings.fetch_add(1, Ordering::Relaxed);
        counters
            .peak_mappings
            .fetch_max(prev_live + 1, Ordering::Relaxed);
        Ok(PageFile {
            view: OnceLock::new(),
            mapping: Arc::new(Mapping {
                kind,
                backing: if retain_file {
                    ReopenFile::capture(file, kind, 1).map(Arc::new)
                } else {
                    None
                },
                file_offset: 0,
                len: pages.len(),
                touched: AtomicBool::new(false),
                last_pinned_ns: AtomicU64::new(0),
                last_retired_ns: AtomicU64::new(0),
                state: Mutex::new(PageState {
                    pages: Arc::new(pages),
                    usage: PageUse::Cold,
                }),
            }),
        })
    }

    fn discard(&mut self) {
        // BufWriter's normal Drop would try to write buffered bytes, including
        // after a failed flush or after the durable session has stopped.
        if let Some(file) = self.file.take() {
            let _ = file.into_parts();
        }
    }
}

impl Drop for PageWriter {
    fn drop(&mut self) {
        self.discard();
    }
}

/// Coalesces multiple same-owner/same-lifetime logical images into one sealed,
/// read-only, unnamed anonymous backing file. Each logical subrange starts on a
/// host page boundary, maps independently, checks bounds strictly, and accounts
/// its own `touched`/`mapped` charge without combining sibling images into one pin.
pub struct SharedPageBatch {
    writer: PageWriter,
    kind: PageKind,
    entries: Vec<(u64, usize, PageKind)>,
    page_size: usize,
}

impl SharedPageBatch {
    /// Preflight disk headroom for the entire batch before serializing any image.
    pub fn preflight_batch(&self, expected_total_bytes: usize) -> io::Result<()> {
        self.writer.preflight(expected_total_bytes)
    }

    /// Number of completed logical subranges currently staged in this batch.
    #[inline]
    pub fn len(&self) -> usize {
        self.entries.len()
    }

    /// Returns true if no subranges have been finalized yet.
    #[inline]
    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    /// Host page alignment used between logical subranges.
    #[inline]
    pub fn page_size(&self) -> usize {
        self.page_size
    }

    /// Pad the backing stream up to the next host page boundary and return the
    /// starting byte offset for the next logical image.
    pub fn begin_subrange(&mut self) -> io::Result<usize> {
        let pos = self.writer.position();
        let rem = pos % self.page_size;
        if rem != 0 {
            let mut pad = self.page_size - rem;
            const ZEROS: [u8; 4096] = [0u8; 4096];
            while pad > 0 {
                let take = pad.min(ZEROS.len());
                self.writer.append(&ZEROS[..take])?;
                pad -= take;
            }
        }
        Ok(self.writer.position())
    }

    /// Mutable access to the underlying sequential writer for streaming one subrange.
    #[inline]
    pub fn writer_mut(&mut self) -> &mut PageWriter {
        &mut self.writer
    }

    /// Record the finished logical subrange that started at `start_offset`,
    /// tagged with the batch's default [`PageKind`].
    pub fn finish_subrange(&mut self, start_offset: usize) -> io::Result<usize> {
        self.finish_subrange_with_kind(start_offset, self.kind)
    }

    /// Record the finished logical subrange with an explicit per-subrange
    /// [`PageKind`] while still sharing the single immutable backing FD.
    pub fn finish_subrange_with_kind(
        &mut self,
        start_offset: usize,
        kind: PageKind,
    ) -> io::Result<usize> {
        if start_offset % self.page_size != 0 {
            return Err(io::Error::other("unaligned shared page subrange start"));
        }
        let end = self.writer.position();
        let len = end
            .checked_sub(start_offset)
            .ok_or_else(|| io::Error::other("shared page subrange length underflow"))?;
        if len == 0 {
            return Err(io::Error::other("empty shared page subrange"));
        }
        self.entries.push((start_offset as u64, len, kind));
        Ok(len)
    }

    /// Convenience helper to write one complete byte slice as an aligned subrange.
    pub fn push_bytes(&mut self, bytes: &[u8]) -> io::Result<usize> {
        let start = self.begin_subrange()?;
        self.writer.append(bytes)?;
        self.finish_subrange(start)
    }

    /// Sync once, verify `nlink == 0` and exact total length, map each logical
    /// subrange independently, and capture at most one shared backing FD.
    pub fn seal(self) -> io::Result<Vec<PageFile>> {
        self.seal_with(File::sync_data)
    }

    fn seal_with(
        mut self,
        writeback: impl FnOnce(&File) -> io::Result<()>,
    ) -> io::Result<Vec<PageFile>> {
        if self.entries.is_empty() {
            return Err(io::Error::other("empty shared page batch"));
        }
        let _session = self.writer.session.mutation()?;
        let buf_writer = self.writer.file.as_mut().ok_or_else(|| errno(libc::EIO))?;
        let total_len = self.writer.length;
        if total_len == 0 {
            return Err(io::Error::other("empty shared page batch"));
        }
        buf_writer.flush()?;
        let (file, _) = self
            .writer
            .file
            .take()
            .ok_or_else(|| errno(libc::EIO))?
            .into_parts();
        writeback(&file)?;
        let metadata = file.metadata()?;
        if metadata.nlink() != 0 || metadata.len() != total_len as u64 {
            return Err(io::Error::other("incomplete shared page batch"));
        }

        // Map all subranges before committing any counters so an error mid-map
        // leaves zero leaked mappings or accounting drift.
        let mut mmaps = Vec::with_capacity(self.entries.len());
        for &(offset, len, kind) in &self.entries {
            let end = offset
                .checked_add(len as u64)
                .ok_or_else(|| errno(libc::EFBIG))?;
            if end > total_len as u64 || offset % (self.page_size as u64) != 0 {
                return Err(io::Error::other("invalid shared page subrange"));
            }
            // SAFETY: this process owns the sealed, unnamed file exclusively,
            // offset is host page-aligned, and offset + len <= file length.
            let pages = unsafe {
                MmapOptions::new()
                    .offset(offset)
                    .len(len)
                    .map_copy_read_only(&file)?
            };
            mmaps.push((offset, pages, kind));
        }

        let subrange_count = mmaps.len();
        let backing = ReopenFile::capture(file, self.kind, subrange_count).map(Arc::new);
        let mut out = Vec::with_capacity(subrange_count);
        for (file_offset, pages, entry_kind) in mmaps {
            let counters = &KIND_COUNTERS[entry_kind.index()];
            let len = pages.len();
            let len_u64 = len as u64;
            MAPPED_BYTES.fetch_add(len_u64, Ordering::Relaxed);
            let prev_mapped = counters.mapped_bytes.fetch_add(len_u64, Ordering::Relaxed);
            counters
                .peak_mapped_bytes
                .fetch_max(prev_mapped + len_u64, Ordering::Relaxed);
            let prev_live = counters.live_mappings.fetch_add(1, Ordering::Relaxed);
            counters
                .peak_mappings
                .fetch_max(prev_live + 1, Ordering::Relaxed);
            out.push(PageFile {
                view: OnceLock::new(),
                mapping: Arc::new(Mapping {
                    kind: entry_kind,
                    backing: backing.clone(),
                    file_offset,
                    len,
                    touched: AtomicBool::new(false),
                    last_pinned_ns: AtomicU64::new(0),
                    last_retired_ns: AtomicU64::new(0),
                    state: Mutex::new(PageState {
                        pages: Arc::new(pages),
                        usage: PageUse::Cold,
                    }),
                }),
            });
        }
        Ok(out)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{Fs, RealFs};

    fn writer(fs: &RealFs, root: &Path) -> PageWriter {
        fs.page_writer(root).unwrap().unwrap()
    }

    // Tests that seal mappings share process-wide byte counters.
    static MAPPING_TEST: Mutex<()> = Mutex::new(());

    #[test]
    fn positional_copy_does_not_pin_and_can_fall_back_to_the_original_view() {
        let _guard = MAPPING_TEST.lock().unwrap();
        let root = tempfile::tempdir().unwrap();
        let mut w = writer(&RealFs::default(), root.path());
        w.append(b"prefix-middle-suffix").unwrap();
        let mut image = w.seal_for_reads().unwrap();
        let mut dst = [0; 6];
        image.copy_at(7, &mut dst);
        assert_eq!(&dst, b"middle");
        assert_eq!(image.try_is_touched(), Some(false));
        // Force a short positional read without modifying the sealed file.
        let backing = Arc::get_mut(&mut image.mapping)
            .unwrap()
            .backing
            .as_mut()
            .unwrap();
        let mut short = tempfile::tempfile().unwrap();
        short.write_all(b"bad").unwrap();
        Arc::get_mut(backing).unwrap().0 = short;
        image.copy_at(0, &mut dst);
        assert_eq!(&dst, b"prefix");
        assert_eq!(image.try_is_touched(), Some(true));
        assert!(image.view.get().is_none());
        Arc::get_mut(&mut image.mapping).unwrap().backing = None;
        image.copy_at(14, &mut dst);
        assert_eq!(&dst, b"suffix");
        assert!(image.view.get().is_none());
        let state = image.mapping.state.lock().unwrap();
        assert_eq!(Arc::strong_count(&state.pages), 1);
    }

    #[cfg(target_os = "macos")]
    #[test]
    fn descriptor_exhaustion_defers_repeat_hints_without_crediting_eviction() {
        let _guard = MAPPING_TEST.lock().unwrap();
        let root = tempfile::tempdir().unwrap();
        let mut w = writer(&RealFs::default(), root.path());
        let bytes = b"sealed";
        w.append(bytes).unwrap();
        let touched = PageFile::touched_bytes();
        let released = PageFile::released_bytes();
        let mut image = w.seal().unwrap();
        // Reproduce capture failure without changing the process fd limit.
        Arc::get_mut(&mut image.mapping).unwrap().backing = None;
        drop(root);
        let mut reader = image.clone();
        for _ in 0..2 {
            let view = reader.as_ref();
            assert_eq!(image.try_is_touched(), Some(true));
            assert!(!image.unpin());
            assert_eq!(image.try_is_touched(), Some(true));
            assert_eq!(view, bytes);
            assert!(!reader.unpin());
            assert_eq!(image.try_is_touched(), None);
            assert!(!image.retire(|_, _| panic!("repeated hint without a read")));
            assert_eq!(PageFile::touched_bytes(), touched + bytes.len() as u64);
            assert_eq!(PageFile::released_bytes(), released);
        }
        drop(reader);
        drop(image);
        assert_eq!(PageFile::touched_bytes(), touched);
    }

    #[test]
    fn pages_have_no_namespace_and_outlive_the_writer() {
        let _guard = MAPPING_TEST.lock().unwrap();
        let root = tempfile::tempdir().unwrap();
        let fs = RealFs::default();
        let baseline = PageFile::mapped_bytes();
        let mut old = writer(&fs, root.path());
        assert_eq!(root.path().read_dir().unwrap().count(), 0);
        old.preflight(8).unwrap();
        old.append(b"old").unwrap();
        old.append(b" data").unwrap();
        assert_eq!(PageFile::mapped_bytes(), baseline);
        let first = old.seal().unwrap();
        let mut pin = first.clone();
        assert_eq!(pin.try_is_touched(), Some(false));
        {
            let _busy = first.mapping.state.lock().unwrap();
            assert_eq!(pin.try_is_touched(), None);
        }
        let borrowed = first.as_ref();
        assert_eq!(pin.try_is_touched(), Some(true));
        assert_eq!(pin.as_ref(), borrowed);
        assert!(!pin.unpin());
        assert_eq!(pin.try_is_touched(), Some(true));
        assert_eq!(borrowed, b"old data");
        assert_eq!(PageFile::mapped_bytes(), baseline + 8);
        let mut new = writer(&RealFs::default(), root.path());
        new.append(b"new").unwrap();
        let second = new.seal().unwrap();
        drop(first);
        assert_eq!(PageFile::mapped_bytes(), baseline + 11);
        assert!(fs.sync_dir(&root.path().join("missing")).is_err());
        assert_eq!(root.path().read_dir().unwrap().count(), 0);
        drop(root);
        assert!(!pin.retire(|_, _| PageUse::Touched));
        assert_eq!(pin.try_is_touched(), Some(true));
        assert_eq!(pin.as_ref(), b"old data");
        assert!(pin.unpin());
        assert_eq!(pin.try_is_touched(), Some(false));
        assert!(!pin.unpin());
        let not_yet_read = pin.clone();
        std::thread::scope(|scope| {
            let mut reader = pin.clone();
            let (ready, pin_state) = std::sync::mpsc::sync_channel(0);
            let (done, resume) = std::sync::mpsc::sync_channel(0);
            scope.spawn(move || {
                for _ in 0..32 {
                    let view = reader.as_ref();
                    ready.send(()).unwrap();
                    resume.recv().unwrap();
                    assert_eq!(view, b"old data");
                    reader.forget_view();
                    ready.send(()).unwrap();
                    resume.recv().unwrap();
                }
            });
            for _ in 0..32 {
                pin_state.recv().unwrap();
                assert!(!pin.unpin());
                done.send(()).unwrap();
                pin_state.recv().unwrap();
                assert!(pin.unpin());
                done.send(()).unwrap();
            }
        });
        assert_eq!(not_yet_read.as_ref(), b"old data");
        drop(not_yet_read);
        assert_eq!(pin.as_ref(), b"old data");
        assert!(pin.unpin());
        assert_eq!(pin.as_ref(), b"old data");
        drop(pin);
        assert_eq!(PageFile::mapped_bytes(), baseline + 3);
        assert_eq!(second.as_ref(), b"new");
        drop(second);
        assert_eq!(PageFile::mapped_bytes(), baseline);
    }

    #[test]
    fn capacity_keeps_headroom_without_filling_a_disk() {
        let mib = 1u128 << 20;
        // Exercise the floor, five percent, and cap with synthetic capacities.
        for (size, reserve) in [(1024u128, 256u128), (10240, 512), (102400, 4096)] {
            let total = size * mib;
            let free = (reserve + 8) * mib + 123;
            PageWriter::check_budget(free, total, 123).unwrap();
            let err = PageWriter::check_budget(free, total, 124).unwrap_err();
            assert_eq!(err.kind(), io::ErrorKind::StorageFull);
        }
    }

    #[test]
    fn oversized_preflight_never_allocates_or_advances() {
        let root = tempfile::tempdir().unwrap();
        let fs = RealFs::default();
        let w = writer(&fs, root.path());
        assert_eq!(
            w.preflight(usize::MAX).unwrap_err().raw_os_error(),
            Some(libc::EFBIG)
        );
        assert_eq!(w.position(), 0);
        assert_eq!(
            w.file.as_ref().unwrap().get_ref().metadata().unwrap().len(),
            0
        );
        assert!(w.seal_with(|_| panic!("empty file")).is_err());
        assert!(crate::CrashFs::new()
            .page_writer(root.path())
            .unwrap()
            .is_none());
        assert_eq!(root.path().read_dir().unwrap().count(), 0);
    }

    #[test]
    fn failed_append_cannot_seal_a_prefix() {
        let root = tempfile::tempdir().unwrap();
        let mut w = writer(&RealFs::default(), root.path());
        w.append(b"prefix").unwrap();
        // Simulate reaching the mapping limit without creating a large file.
        w.length = isize::MAX as usize;
        assert_eq!(
            w.append(b"x").unwrap_err().raw_os_error(),
            Some(libc::EFBIG)
        );
        assert!(w.append(b"").is_err());
        assert!(w.seal_with(|_| panic!("aborted writer")).is_err());
        assert_eq!(root.path().read_dir().unwrap().count(), 0);
    }

    #[test]
    fn delayed_writeback_failure_discards_only_scratch() {
        let root = tempfile::tempdir().unwrap();
        let fs = RealFs::default();
        for code in [libc::ENOSPC, libc::EIO] {
            let mut w = writer(&fs, root.path());
            w.append(b"data").unwrap();
            let err = w
                .seal_with(|file| {
                    let metadata = file.metadata()?;
                    assert_eq!(metadata.nlink(), 0);
                    assert_eq!(metadata.len(), 4);
                    Err(errno(code))
                })
                .unwrap_err();
            assert_eq!(err.raw_os_error(), Some(code));
        }
        assert_eq!(root.path().read_dir().unwrap().count(), 0);
        fs.mkdir(&root.path().join("still-writable")).unwrap();
    }

    #[test]
    fn durable_failure_stops_existing_writers_without_a_drop_flush() {
        let root = tempfile::tempdir().unwrap();
        let fs = RealFs::default();
        let mut active = writer(&fs, root.path());
        let mut pending = writer(&fs, root.path());
        pending.append(b"buffered").unwrap();
        let observer = pending
            .file
            .as_ref()
            .unwrap()
            .get_ref()
            .try_clone()
            .unwrap();
        assert!(fs.clone().sync_dir(&root.path().join("missing")).is_err());
        assert!(fs.page_writer(root.path()).is_err());
        assert!(active.preflight(1).is_err());
        assert!(active.append(b"x").is_err());
        assert!(pending.seal_with(|_| panic!("session failed")).is_err());
        assert_eq!(observer.metadata().unwrap().len(), 0);
        assert_eq!(root.path().read_dir().unwrap().count(), 0);
    }

    fn make_s51_image_payload(index: usize, len: usize) -> Vec<u8> {
        let mut payload = vec![((index * 31 + 7) & 0xff) as u8; len];
        let tag = (index as u64).to_le_bytes();
        let magic = 0x5731_4253_3531_0000u64.to_le_bytes();
        payload[..8].copy_from_slice(&magic);
        payload[8..16].copy_from_slice(&tag);
        let mid = len / 2;
        payload[mid..mid + 8].copy_from_slice(&tag);
        payload[len - 8..].copy_from_slice(&tag);
        payload
    }

    /// §5.1 batch helper (§4A): coalesces logical images into at most 2 shared
    /// page-aligned immutable anonymous backings so 24 images need <= 2 FDs.
    fn seal_s51_batch(
        fs: &RealFs,
        root: &Path,
        count: usize,
        bytes_per_image: usize,
        kind: PageKind,
    ) -> io::Result<Vec<PageFile>> {
        let split = count.div_ceil(2);
        let mut images = Vec::with_capacity(count);
        for chunk_start in (0..count).step_by(split.max(1)) {
            let chunk_end = (chunk_start + split).min(count);
            let w = fs
                .page_writer(root)?
                .ok_or_else(|| io::Error::other("real fs must provide page writer"))?;
            let mut batch = w.into_shared_batch(kind)?;
            let ps = batch.page_size();
            let stride = bytes_per_image.div_ceil(ps) * ps;
            batch.preflight_batch(stride * (chunk_end - chunk_start))?;
            for i in chunk_start..chunk_end {
                let payload = make_s51_image_payload(i, bytes_per_image);
                batch.push_bytes(&payload)?;
            }
            images.extend(batch.seal()?);
        }
        Ok(images)
    }

    #[test]
    fn s51_conservative_no_fd_24x4mib_and_short_read_semantics() {
        let _guard = MAPPING_TEST.lock().unwrap();
        let root = tempfile::tempdir().unwrap();
        let fs = RealFs::default();
        const COUNT: usize = 24;
        const IMG_BYTES: usize = 4 << 20;

        // First hold two real FD-backed images to verify freeing other FDs later
        // cannot retroactively attach descriptors to already-uncaptured files.
        let mut extra_fds = Vec::new();
        for i in 0..2 {
            let mut w = writer(&fs, root.path());
            w.append(&make_s51_image_payload(100 + i, 64 << 10))
                .unwrap();
            let img = w.seal_for_reads_with_kind(PageKind::Bounds).unwrap();
            assert!(img.has_backing_fd());
            extra_fds.push(img);
        }

        let before = PageFile::metrics_snapshot();
        // Verify per-kind totals reconcile with global counters.
        assert_eq!(
            before.by_kind.iter().map(|m| m.mapped_bytes).sum::<u64>(),
            before.mapped_bytes
        );
        assert_eq!(
            before.by_kind.iter().map(|m| m.touched_bytes).sum::<u64>(),
            before.touched_bytes
        );
        assert_eq!(
            before.by_kind.iter().map(|m| m.released_bytes).sum::<u64>(),
            before.released_bytes
        );

        let mut images = {
            let _cap0 = DescriptorLimitGuard::new(0);
            let mut imgs = Vec::with_capacity(COUNT);
            for i in 0..COUNT {
                let mut w = writer(&fs, root.path());
                w.append(&make_s51_image_payload(i, IMG_BYTES)).unwrap();
                let img = w.seal_for_reads_with_kind(PageKind::Label).unwrap();
                assert!(!img.has_backing_fd());
                imgs.push(img);
            }
            imgs
        };

        let after_seal = PageFile::metrics_snapshot();
        assert_eq!(
            after_seal.kind(PageKind::Label).uncaptured_total
                - before.kind(PageKind::Label).uncaptured_total,
            COUNT as u64
        );
        assert_eq!(
            after_seal.mapped_bytes - before.mapped_bytes,
            (COUNT * IMG_BYTES) as u64
        );
        assert_eq!(after_seal.touched_bytes, before.touched_bytes);

        // Read 16 B per image in 6 groups of 4 (384 B total request).
        for group in 0..6 {
            for k in 0..4 {
                let idx = group * 4 + k;
                let mut buf = [0u8; 16];
                images[idx].copy_at(0, &mut buf);
                assert_eq!(&buf[..8], &0x5731_4253_3531_0000u64.to_le_bytes());
                assert_eq!(&buf[8..16], &(idx as u64).to_le_bytes());
            }
        }

        let after_read = PageFile::metrics_snapshot();
        assert_eq!(
            after_read.touched_bytes - before.touched_bytes,
            (COUNT * IMG_BYTES) as u64,
            "384 B of no-FD copy_at requests must charge full 96 MiB conservatively"
        );
        assert_eq!(
            after_read
                .kind(PageKind::Label)
                .copy_at_no_fd_fallback_total
                - before.kind(PageKind::Label).copy_at_no_fd_fallback_total,
            COUNT as u64
        );

        // Two unpin passes on Darwin leave all 96 MiB charged (HintAttempted).
        for _ in 0..2 {
            for img in &mut images {
                let retired = img.unpin();
                #[cfg(target_os = "macos")]
                assert!(!retired);
                #[cfg(not(target_os = "macos"))]
                let _ = retired;
            }
        }
        #[cfg(target_os = "macos")]
        {
            for img in &images {
                assert_eq!(img.try_is_touched(), None);
            }
            assert_eq!(
                PageFile::touched_bytes() - before.touched_bytes,
                (COUNT * IMG_BYTES) as u64
            );
            assert_eq!(PageFile::released_bytes(), before.released_bytes);
            // Releasing other FDs cannot recover already-uncaptured anonymous files.
            drop(extra_fds);
            for img in &mut images {
                assert!(!img.unpin());
            }
            assert_eq!(
                PageFile::touched_bytes() - before.touched_bytes,
                (COUNT * IMG_BYTES) as u64
            );
        }
        #[cfg(not(target_os = "macos"))]
        drop(extra_fds);

        // Dropping the mappings finally returns touched_bytes to baseline.
        drop(images);
        let after_drop = PageFile::metrics_snapshot();
        assert_eq!(after_drop.touched_bytes, before.touched_bytes);
        assert_eq!(
            after_drop.mapped_bytes,
            before.mapped_bytes - 2 * (64 << 10)
        );
        #[cfg(target_os = "macos")]
        assert_eq!(
            after_drop.kind(PageKind::Label).drop_while_touched_total
                - before.kind(PageKind::Label).drop_while_touched_total,
            COUNT as u64
        );

        // Verify FD-backed short-read fallback, live reader clone block, remap failure, and clean retire.
        let mut w = writer(&fs, root.path());
        w.append(&make_s51_image_payload(77, IMG_BYTES)).unwrap();
        let mut fd_img = w.seal_for_reads_with_kind(PageKind::Directory).unwrap();
        assert!(fd_img.has_backing_fd());
        let snap0 = PageFile::metrics_snapshot();
        let mut probe = [0u8; 16];
        fd_img.copy_at(0, &mut probe);
        assert_eq!(&probe[8..16], &77u64.to_le_bytes());
        assert_eq!(fd_img.try_is_touched(), Some(false));
        assert_eq!(
            PageFile::metrics_snapshot()
                .kind(PageKind::Directory)
                .copy_at_ok_total
                - snap0.kind(PageKind::Directory).copy_at_ok_total,
            1
        );

        // Reader clone prevents retire until dropped.
        let reader = fd_img.clone();
        assert_eq!(&reader.as_ref()[8..16], &77u64.to_le_bytes());
        assert!(!fd_img.unpin());
        assert_eq!(
            PageFile::metrics_snapshot()
                .kind(PageKind::Directory)
                .retire_not_last_reader_total
                - snap0.kind(PageKind::Directory).retire_not_last_reader_total,
            1
        );
        drop(reader);
        // Forced remap failure keeps Touched.
        assert!(!fd_img.retire(|_, _| PageUse::Touched));
        assert_eq!(fd_img.try_is_touched(), Some(true));
        // Real unpin succeeds with FD and no live reader.
        assert!(fd_img.unpin());
        assert_eq!(fd_img.try_is_touched(), Some(false));
        assert_eq!(PageFile::touched_bytes(), before.touched_bytes);

        // Forced short positional read falls back to intact original mapping.
        {
            let backing = Arc::get_mut(&mut fd_img.mapping)
                .unwrap()
                .backing
                .as_mut()
                .unwrap();
            let mut short = tempfile::tempfile().unwrap();
            short.write_all(b"bad").unwrap();
            Arc::get_mut(backing).unwrap().0 = short;
        }
        let mut full = [0u8; 16];
        fd_img.copy_at(0, &mut full);
        assert_eq!(&full[8..16], &77u64.to_le_bytes());
        assert_eq!(
            PageFile::metrics_snapshot()
                .kind(PageKind::Directory)
                .copy_at_short_read_total
                - snap0.kind(PageKind::Directory).copy_at_short_read_total,
            1
        );
        drop(fd_img);
        assert_eq!(PageFile::touched_bytes(), before.touched_bytes);
    }

    /// §5.1 Red->Green test:
    /// Under an injected 2-FD budget, sealing 24 x 4 MiB logical images and
    /// reading 16 B from each (384 B total) followed by 2 unpin rounds must
    /// keep live FDs <= 2, 0 mmap fallbacks, 0 cross-range reads, and 0
    /// residual touched bytes.
    /// - Commit 2 (pre-§4A): RED (22 images fail FD capture -> 88 MiB stuck).
    /// - Commit 3 (§4A shared backing): GREEN (<= 2 shared FDs, 0 fallbacks, 0 Tch).
    #[test]
    fn s51_fd_budget_2_24x4mib_384b_red_then_green() {
        let _guard = MAPPING_TEST.lock().unwrap();
        let root = tempfile::tempdir().unwrap();
        let fs = RealFs::default();
        const COUNT: usize = 24;
        const IMG_BYTES: usize = 4 << 20;

        let before = PageFile::metrics_snapshot();
        let _cap2 = DescriptorLimitGuard::new(2);
        let mut images =
            seal_s51_batch(&fs, root.path(), COUNT, IMG_BYTES, PageKind::Label).unwrap();
        assert_eq!(images.len(), COUNT);

        for group in 0..6 {
            for k in 0..4 {
                let idx = group * 4 + k;
                let mut head = [0u8; 16];
                let mut mid = [0u8; 8];
                let mut tail = [0u8; 8];
                images[idx].copy_at(0, &mut head);
                images[idx].copy_at(IMG_BYTES / 2, &mut mid);
                images[idx].copy_at(IMG_BYTES - 8, &mut tail);
                assert_eq!(&head[..8], &0x5731_4253_3531_0000u64.to_le_bytes());
                assert_eq!(&head[8..16], &(idx as u64).to_le_bytes());
                assert_eq!(&mid, &(idx as u64).to_le_bytes());
                assert_eq!(&tail, &(idx as u64).to_le_bytes());
            }
        }

        for _ in 0..2 {
            for img in &mut images {
                let _ = img.unpin();
            }
        }

        let after = PageFile::metrics_snapshot();
        let fd_delta = after.live_fds.saturating_sub(before.live_fds);
        let no_fd_fallbacks = after.kind(PageKind::Label).copy_at_no_fd_fallback_total
            - before.kind(PageKind::Label).copy_at_no_fd_fallback_total;
        let touched_delta = after.touched_bytes.saturating_sub(before.touched_bytes);

        assert!(
            fd_delta <= 2,
            "shared backing must use at most 2 FDs, used {fd_delta}"
        );
        assert_eq!(
            no_fd_fallbacks, 0,
            "§5.1 RED on pre-§4A: {no_fd_fallbacks}/24 logical images lost FD capture and fell back to mmap"
        );
        assert_eq!(
            touched_delta,
            0,
            "§5.1 RED on pre-§4A: 384 B positional reads left {} MiB touched after 2 unpin rounds",
            touched_delta / (1 << 20)
        );
        drop(images);
        assert_eq!(PageFile::touched_bytes(), before.touched_bytes);
    }

    /// §5.1 Green edge cases: mid-batch sync failure, wrong file length, forced
    /// 0-FD conservative accounting on shared batches, and budgeted repacking
    /// while an old reader still reads across the swap.
    #[test]
    fn s51_shared_backing_sync_error_wrong_length_zero_fd_and_repack() {
        let _guard = MAPPING_TEST.lock().unwrap();
        let root = tempfile::tempdir().unwrap();
        let fs = RealFs::default();
        let before = PageFile::metrics_snapshot();

        // 1. Mid-batch sync failure must leak zero mappings/bytes.
        {
            let mut batch = writer(&fs, root.path())
                .into_shared_batch(PageKind::Label)
                .unwrap();
            batch.push_bytes(&make_s51_image_payload(1, 8192)).unwrap();
            batch.push_bytes(&make_s51_image_payload(2, 8192)).unwrap();
            let err = batch.seal_with(|_| Err(errno(libc::EIO))).unwrap_err();
            assert_eq!(err.raw_os_error(), Some(libc::EIO));
            let after_err = PageFile::metrics_snapshot();
            assert_eq!(after_err.mapped_bytes, before.mapped_bytes);
            assert_eq!(after_err.touched_bytes, before.touched_bytes);
        }

        // 2. Wrong file length (truncated before sync) must fail closed cleanly.
        {
            let mut batch = writer(&fs, root.path())
                .into_shared_batch(PageKind::Bounds)
                .unwrap();
            batch.push_bytes(&make_s51_image_payload(3, 8192)).unwrap();
            let err = batch.seal_with(|file| file.set_len(128)).unwrap_err();
            assert_eq!(err.kind(), io::ErrorKind::Other);
            assert_eq!(PageFile::mapped_bytes(), before.mapped_bytes);
        }

        // 3. Forced 0-FD limit on SharedPageBatch must STILL retain conservative accounting.
        {
            let _cap0 = DescriptorLimitGuard::new(0);
            let mut batch = writer(&fs, root.path())
                .into_shared_batch(PageKind::Label)
                .unwrap();
            batch.push_bytes(&make_s51_image_payload(4, 16384)).unwrap();
            batch.push_bytes(&make_s51_image_payload(5, 16384)).unwrap();
            let imgs = batch.seal().unwrap();
            #[cfg(target_os = "macos")]
            let mut imgs = imgs;
            assert!(!imgs[0].has_backing_fd());
            assert!(!imgs[1].has_backing_fd());
            let mut probe = [0u8; 16];
            imgs[0].copy_at(0, &mut probe);
            assert_eq!(&probe[8..16], &4u64.to_le_bytes());
            // Touching subrange 0 must charge ONLY subrange 0 (16 KiB), not subrange 1!
            assert_eq!(PageFile::touched_bytes() - before.touched_bytes, 16384);
            #[cfg(target_os = "macos")]
            {
                assert!(!imgs[0].unpin());
                assert_eq!(PageFile::touched_bytes() - before.touched_bytes, 16384);
            }
            drop(imgs);
            assert_eq!(PageFile::touched_bytes(), before.touched_bytes);
        }

        // 4. Low-survival shared backing repacking with an old reader reading across swap.
        {
            let mut batch = writer(&fs, root.path())
                .into_shared_batch(PageKind::Label)
                .unwrap();
            for i in 0..4 {
                batch
                    .push_bytes(&make_s51_image_payload(10 + i, 32768))
                    .unwrap();
            }
            let mut imgs = batch.seal().unwrap();
            let old_backing_id = imgs[0].backing_id().unwrap();
            assert_eq!(imgs[0].backing_total_subranges(), 4);
            assert_eq!(imgs[0].backing_live_subranges(), 4);

            // Drop 3 of 4 subranges -> 25% survival on old backing.
            let survivor = imgs.remove(2);
            drop(imgs);
            assert_eq!(survivor.backing_live_subranges(), 1);
            assert_eq!(survivor.backing_total_subranges(), 4);

            // Keep an old reader clone alive across repacking.
            let old_reader = survivor.clone();
            assert_eq!(&old_reader.as_ref()[8..16], &12u64.to_le_bytes());

            let repacked = PageFile::repack_into_shared_batch(
                &[&survivor],
                writer(&fs, root.path()),
                PageKind::Label,
            )
            .unwrap();
            assert_eq!(repacked.len(), 1);
            let new_img = &repacked[0];
            assert_ne!(new_img.backing_id().unwrap(), old_backing_id);
            assert_eq!(new_img.backing_live_subranges(), 1);
            assert_eq!(new_img.backing_total_subranges(), 1);

            let mut buf = [0u8; 16];
            new_img.copy_at(0, &mut buf);
            assert_eq!(&buf[8..16], &12u64.to_le_bytes());
            assert_eq!(new_img.try_is_touched(), Some(false));

            // Old reader continues reading valid bytes from original backing until drop.
            assert_eq!(&old_reader.as_ref()[8..16], &12u64.to_le_bytes());
            drop(old_reader);
            drop(survivor);
            drop(repacked);
            assert_eq!(PageFile::mapped_bytes(), before.mapped_bytes);
            assert_eq!(PageFile::touched_bytes(), before.touched_bytes);
        }
    }
}
