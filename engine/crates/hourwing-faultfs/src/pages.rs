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

static MAPPED_BYTES: AtomicU64 = AtomicU64::new(0);
static TOUCHED_BYTES: AtomicU64 = AtomicU64::new(0);
static RELEASED_BYTES: AtomicU64 = AtomicU64::new(0);

#[derive(Debug)]
struct Mapping {
    backing: Option<ReopenFile>,
    len: usize,
    touched: AtomicBool,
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
        MAPPED_BYTES.fetch_sub(self.len as u64, Ordering::Relaxed);
        if self
            .state
            .get_mut()
            .is_ok_and(|state| state.usage != PageUse::Cold)
        {
            TOUCHED_BYTES.fetch_sub(self.len as u64, Ordering::Relaxed);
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

    /// Fast lock-free check for whether any handle on this mapping has already pinned it.
    #[inline]
    pub fn is_mapping_touched(&self) -> bool {
        self.mapping.touched.load(Ordering::Relaxed)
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
        if let Some(file) = &self.mapping.backing {
            if file.0.read_exact_at(out, offset as u64).is_ok() {
                return;
            }
        }
        // A fallback must not leave a long-lived view on a directory
        // snapshot. Pin only until the copy completes, like a short reader.
        out.copy_from_slice(&self.pin()[offset..end]);
    }

    fn pin(&self) -> Arc<Mmap> {
        let mut state = self.mapping.state.lock().expect("scratch mapping poisoned");
        if state.usage == PageUse::Cold {
            TOUCHED_BYTES.fetch_add(self.mapping.len as u64, Ordering::Relaxed);
        }
        state.usage = PageUse::Touched;
        self.mapping.touched.store(true, Ordering::Release);
        state.pages.clone()
    }

    fn retire(&mut self, release: impl FnOnce(&Mapping, &mut Mmap) -> PageUse) -> bool {
        self.forget_view();
        let mut state = self.mapping.state.lock().expect("scratch mapping poisoned");
        if state.usage != PageUse::Touched {
            return false;
        }
        let Some(pages) = Arc::get_mut(&mut state.pages) else {
            return false;
        };
        state.usage = release(&self.mapping, pages);
        if state.usage != PageUse::Cold {
            return false;
        }
        self.mapping.touched.store(false, Ordering::Release);
        TOUCHED_BYTES.fetch_sub(self.mapping.len as u64, Ordering::Relaxed);
        RELEASED_BYTES.fetch_add(self.mapping.len as u64, Ordering::Relaxed);
        true
    }
}

impl AsRef<[u8]> for PageFile {
    fn as_ref(&self) -> &[u8] {
        self.view.get_or_init(|| self.pin())
    }
}

// A bounded pool of private descriptors supports positional reads. Darwin
// also needs these to retire a view because MADV_DONTNEED only lowers
// reclamation priority. Never reopen by name or change protection.
#[derive(Debug)]
struct ReopenFile(File);

static DESCRIPTORS: AtomicU64 = AtomicU64::new(0);

impl ReopenFile {
    fn capture(file: File) -> Option<Self> {
        static LIMIT: OnceLock<u64> = OnceLock::new();
        let limit = *LIMIT.get_or_init(|| {
            let mut limit = libc::rlimit {
                rlim_cur: 0,
                rlim_max: 0,
            };
            // SAFETY: getrlimit writes into one initialized rlimit value.
            if unsafe { libc::getrlimit(libc::RLIMIT_NOFILE, &mut limit) } != 0 {
                return 0;
            }
            (limit.rlim_cur / 4).min(1024)
        });
        DESCRIPTORS
            .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |n| {
                (n < limit).then_some(n + 1)
            })
            .ok()?;
        // Transfer the flushed writer's descriptor. Duplicating it could
        // fail precisely when the process reaches its open-file limit.
        Some(Self(file))
    }
}

impl Drop for ReopenFile {
    fn drop(&mut self) {
        DESCRIPTORS.fetch_sub(1, Ordering::Relaxed);
    }
}

impl Mapping {
    #[cfg(target_os = "macos")]
    fn retire(&self, pages: &mut Mmap) -> PageUse {
        let Some(file) = &self.backing else {
            // No descriptor can be recovered for this unnamed file. Ask
            // Darwin once per pin cycle, even if the kernel rejects the hint.
            // Neither outcome proves eviction. Keep the full charge.
            let _ = Self::advise_dont_need(pages);
            return PageUse::HintAttempted;
        };
        // SAFETY: same sealed, unnamed file. Its only remaining descriptor
        // is private here. No writes, truncation or writable views exist.
        let replacement = unsafe { MmapOptions::new().len(self.len).map_copy_read_only(&file.0) };
        match replacement {
            Ok(new_view) => {
                *pages = new_view;
                PageUse::Cold
            }
            Err(_) => PageUse::Touched,
        }
    }

    #[cfg(not(target_os = "macos"))]
    fn retire(&self, pages: &mut Mmap) -> PageUse {
        if Self::advise_dont_need(pages) {
            PageUse::Cold
        } else {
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
        self.seal_with(File::sync_data)
    }

    /// Request positional access for cold scans and sparse index probes.
    /// Failure to reserve a descriptor retains ordinary mapped access.
    pub fn seal_for_reads(self) -> io::Result<PageFile> {
        self.finish(File::sync_data, true)
    }

    fn seal_with(self, writeback: impl FnOnce(&File) -> io::Result<()>) -> io::Result<PageFile> {
        self.finish(writeback, cfg!(target_os = "macos"))
    }

    fn finish(
        mut self,
        writeback: impl FnOnce(&File) -> io::Result<()>,
        retain_file: bool,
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
        MAPPED_BYTES.fetch_add(pages.len() as u64, Ordering::Relaxed);
        Ok(PageFile {
            view: OnceLock::new(),
            mapping: Arc::new(Mapping {
                backing: if retain_file {
                    ReopenFile::capture(file)
                } else {
                    None
                },
                len: pages.len(),
                touched: AtomicBool::new(false),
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
        backing.0 = short;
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
}
