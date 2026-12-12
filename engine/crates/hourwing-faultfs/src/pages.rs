// SPDX-License-Identifier: Apache-2.0
//! Rebuildable scratch storage. These bytes never participate in WAL recovery or
//! manifest publication. A failed allocation leaves the heap index authoritative.
use crate::{errno, Session};
use memmap2::{Mmap, MmapOptions};
use std::fs::File;
use std::io::{self, BufWriter, Write};
use std::os::unix::{fs::MetadataExt, io::AsRawFd};
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

static MAPPED_BYTES: AtomicU64 = AtomicU64::new(0);

#[derive(Debug)]
struct Mapping {
    pages: Mmap,
}

impl Drop for Mapping {
    fn drop(&mut self) {
        MAPPED_BYTES.fetch_sub(self.pages.len() as u64, Ordering::Relaxed);
    }
}

/// A read-only pin on a sealed scratch file.
#[derive(Clone, Debug)]
pub struct PageFile(Arc<Mapping>);

impl PageFile {
    /// Process-wide sum of the file lengths pinned by live mappings. Clones
    /// share one charge until the last pin drops. This does not measure RSS.
    pub fn mapped_bytes() -> u64 {
        MAPPED_BYTES.load(Ordering::Relaxed)
    }
}

impl AsRef<[u8]> for PageFile {
    fn as_ref(&self) -> &[u8] {
        &self.0.pages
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

    fn seal_with(
        mut self,
        writeback: impl FnOnce(&File) -> io::Result<()>,
    ) -> io::Result<PageFile> {
        let _session = self.session.mutation()?;
        let writer = self.file.as_mut().ok_or_else(|| errno(libc::EIO))?;
        if self.length == 0 {
            return Err(io::Error::other("empty identity page file"));
        }
        writer.flush()?;
        let file = writer.get_ref();
        // A successful write and matching length can still hide delayed ENOSPC
        // or EIO. Check once per file, outside the durable Session::sync path.
        writeback(file)?;
        let metadata = file.metadata()?;
        if metadata.nlink() != 0 || metadata.len() != self.length as u64 {
            return Err(io::Error::other("incomplete identity page file"));
        }
        // SAFETY: the temporary file has no directory entry. Its sole descriptor
        // is owned here, has never been shared and is dropped after mapping.
        // No method exposes the file for further writes or truncation.
        let pages = unsafe {
            MmapOptions::new()
                .len(self.length)
                .map_copy_read_only(file)?
        };
        MAPPED_BYTES.fetch_add(pages.len() as u64, Ordering::Relaxed);
        Ok(PageFile(Arc::new(Mapping { pages })))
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

    #[test]
    fn pages_have_no_namespace_and_outlive_the_writer() {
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
        let pin = first.clone();
        assert_eq!(PageFile::mapped_bytes(), baseline + 8);
        let mut new = writer(&RealFs::default(), root.path());
        new.append(b"new").unwrap();
        let second = new.seal().unwrap();
        drop(first);
        assert_eq!(PageFile::mapped_bytes(), baseline + 11);
        assert!(fs.sync_dir(&root.path().join("missing")).is_err());
        assert_eq!(root.path().read_dir().unwrap().count(), 0);
        drop(root);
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
