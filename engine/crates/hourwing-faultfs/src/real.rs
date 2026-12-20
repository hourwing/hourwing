// SPDX-License-Identifier: Apache-2.0
use crate::{errno, DirEntry, File, Fs, Metadata, Open, Session};
use std::{
    fs, io,
    os::{
        fd::AsRawFd,
        unix::fs::{FileExt, MetadataExt, OpenOptionsExt},
    },
    path::{Path, PathBuf},
    sync::{
        atomic::{AtomicU64, Ordering},
        Arc, OnceLock,
    },
    time::{Duration, Instant},
};

/// Optional test-only dynamic sync-delay hook (`HOURWING_TEST_SYNC_DELAY_FILE`).
/// When unset (default in all production deployments), evaluates a single cached `None`.
/// When set to a file path, caches the parsed millisecond integer for 250 ms and sleeps
/// inside [`primitive`] so `DATA_SYNC`/`FULL_SYNC` record realistic slow-disk sync latency.
fn test_sync_delay() -> Duration {
    struct DelayCache {
        path: PathBuf,
        origin: Instant,
        last_check_ms: AtomicU64,
        cached_ms: AtomicU64,
    }
    static CACHE: OnceLock<Option<DelayCache>> = OnceLock::new();
    let Some(cache) = CACHE.get_or_init(|| {
        let path = std::env::var_os("HOURWING_TEST_SYNC_DELAY_FILE")?;
        if path.is_empty() {
            return None;
        }
        Some(DelayCache {
            path: PathBuf::from(path),
            origin: Instant::now(),
            last_check_ms: AtomicU64::new(u64::MAX),
            cached_ms: AtomicU64::new(0),
        })
    }) else {
        return Duration::ZERO;
    };
    let now_ms = cache.origin.elapsed().as_millis() as u64;
    let last = cache.last_check_ms.load(Ordering::Relaxed);
    if last == u64::MAX || now_ms.saturating_sub(last) >= 250 {
        cache.last_check_ms.store(now_ms, Ordering::Relaxed);
        let delay = fs::read_to_string(&cache.path)
            .ok()
            .and_then(|s| s.trim().parse::<u64>().ok())
            .unwrap_or(0)
            .min(5_000);
        cache.cached_ms.store(delay, Ordering::Relaxed);
    }
    Duration::from_millis(cache.cached_ms.load(Ordering::Relaxed))
}

#[derive(Clone, Default)]
pub struct RealFs {
    failed: Arc<Session>,
}
pub struct RealFile {
    inner: fs::File,
    flags: Open,
    failed: Arc<Session>,
}

// Instrument only RealFs entry points. Keep the shared Session implementation
// unchanged for fault injection and the per-record PageWriter append path.
fn timed_mutation(session: &Session) -> io::Result<std::sync::RwLockReadGuard<'_, bool>> {
    let _wait = crate::latency::SESSION_WRITE_WAIT.timer();
    session.mutation()
}

fn timed_sync(session: &Session, call: impl FnOnce() -> io::Result<()>) -> io::Result<()> {
    let wait = crate::latency::SESSION_SYNC_WAIT.timer();
    session.sync(|| {
        // End the wait before opening a directory or timing the OS sync.
        drop(wait);
        call()
    })
}

fn metadata(m: fs::Metadata) -> Metadata {
    Metadata {
        len: m.len(),
        is_dir: m.is_dir(),
        inode: m.ino(),
    }
}

fn primitive(file: &fs::File, data_only: bool) -> io::Result<()> {
    let _elapsed = if data_only {
        crate::latency::DATA_SYNC.timer()
    } else {
        crate::latency::FULL_SYNC.timer()
    };
    let injected = test_sync_delay();
    if !injected.is_zero() {
        std::thread::sleep(injected);
    }
    #[cfg(target_os = "macos")]
    let result = {
        let _ = data_only; // F_FULLFSYNC includes metadata and the device-cache flush.
                           // SAFETY: live owned file descriptor; F_FULLFSYNC takes no third argument.
        let rc = unsafe { libc::fcntl(file.as_raw_fd(), libc::F_FULLFSYNC) };
        if rc == -1 {
            Err(io::Error::last_os_error())
        } else {
            Ok(())
        }
    };
    #[cfg(not(target_os = "macos"))]
    let result = if data_only {
        file.sync_data()
    } else {
        file.sync_all()
    };
    result
}

impl Fs for RealFs {
    fn page_writer(&self, root: &Path) -> io::Result<Option<crate::PageWriter>> {
        let _session = timed_mutation(&self.failed)?;
        crate::PageWriter::new(root, self.failed.clone()).map(Some)
    }
    type File = RealFile;
    fn open(&self, path: &Path, flags: Open) -> io::Result<RealFile> {
        flags.validate()?;
        let _session = flags
            .writable()
            .then(|| timed_mutation(&self.failed))
            .transpose()?;
        let inner = fs::OpenOptions::new()
            .read(flags.read)
            .write(flags.write)
            .append(flags.append)
            .create(flags.create)
            .create_new(flags.create_new)
            .truncate(flags.truncate)
            .custom_flags(libc::O_NOFOLLOW)
            .open(path)?;
        if !inner.metadata()?.is_file() {
            return Err(errno(libc::EINVAL));
        }
        Ok(RealFile {
            inner,
            flags,
            failed: self.failed.clone(),
        })
    }
    fn rename(&self, from: &Path, to: &Path) -> io::Result<()> {
        let _session = timed_mutation(&self.failed)?;
        if !fs::symlink_metadata(from)?.is_file() {
            return Err(errno(libc::EINVAL));
        }
        match fs::symlink_metadata(to) {
            Ok(m) if !m.is_file() => return Err(errno(libc::EINVAL)),
            Err(e) if e.kind() != io::ErrorKind::NotFound => return Err(e),
            _ => {}
        }
        fs::rename(from, to)
    }
    fn unlink(&self, path: &Path) -> io::Result<()> {
        let _session = timed_mutation(&self.failed)?;
        fs::remove_file(path)
    }
    fn mkdir(&self, path: &Path) -> io::Result<()> {
        let _session = timed_mutation(&self.failed)?;
        fs::create_dir(path)
    }
    fn read_dir(&self, path: &Path) -> io::Result<Vec<DirEntry>> {
        fs::read_dir(path)?
            .map(|e| e.map(|e| DirEntry { path: e.path() }))
            .collect()
    }
    fn sync_dir(&self, path: &Path) -> io::Result<()> {
        // Opening the directory is part of the barrier and participates in fail-stop.
        timed_sync(&self.failed, || {
            fs::OpenOptions::new()
                .read(true)
                .custom_flags(libc::O_DIRECTORY | libc::O_NOFOLLOW)
                .open(path)
                .and_then(|f| primitive(&f, false))
        })
    }
    fn lock_exclusive(&self, path: &Path) -> io::Result<crate::LockGuard> {
        let f = fs::OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .custom_flags(libc::O_NOFOLLOW)
            .open(path)?;
        crate::LockGuard::try_exclusive(f)
    }
    fn metadata(&self, path: &Path) -> io::Result<Metadata> {
        let m = fs::symlink_metadata(path)?;
        if !m.is_dir() && !m.is_file() {
            return Err(errno(libc::EINVAL));
        }
        Ok(metadata(m))
    }
}

impl RealFile {
    fn writable(&self) -> io::Result<std::sync::RwLockReadGuard<'_, bool>> {
        let session = timed_mutation(&self.failed)?;
        if !self.flags.writable() {
            return Err(errno(libc::EBADF));
        }
        Ok(session)
    }
}
impl File for RealFile {
    fn read_at(&self, buf: &mut [u8], offset: u64) -> io::Result<usize> {
        self.inner.read_at(buf, offset)
    }
    fn write_at(&self, buf: &[u8], offset: u64) -> io::Result<usize> {
        let _session = self.writable()?;
        if self.flags.append {
            return Err(errno(libc::EINVAL));
        }
        self.inner.write_at(buf, offset)
    }
    fn append(&self, buf: &[u8]) -> io::Result<usize> {
        use io::Write;
        let _session = self.writable()?;
        if !self.flags.append {
            return Err(errno(libc::EINVAL));
        }
        (&self.inner).write(buf)
    }
    fn set_len(&self, len: u64) -> io::Result<()> {
        let _session = self.writable()?;
        self.inner.set_len(len)
    }
    fn fallocate(&self, offset: u64, len: u64) -> io::Result<()> {
        let _session = self.writable()?;
        let end = offset
            .checked_add(len)
            .filter(|x| *x <= i64::MAX as u64)
            .ok_or_else(|| errno(libc::EFBIG))?;
        if len == 0 {
            return Err(errno(libc::EINVAL));
        }
        #[cfg(target_os = "linux")]
        {
            // SAFETY: fd is live; both values are checked to fit off_t.
            let rc =
                unsafe { libc::posix_fallocate(self.inner.as_raw_fd(), offset as i64, len as i64) };
            let _ = end;
            if rc != 0 {
                return Err(errno(rc));
            }
        }
        #[cfg(target_os = "macos")]
        {
            let old_len = self.inner.metadata()?.len();
            {
                // Darwin allocates from physical EOF. Request the whole target range,
                // including when logical length already covers it; this may reserve extra.
                let mut request = libc::fstore_t {
                    fst_flags: libc::F_ALLOCATEALL,
                    fst_posmode: libc::F_PEOFPOSMODE,
                    fst_offset: 0,
                    fst_length: end as i64,
                    fst_bytesalloc: 0,
                };
                // SAFETY: F_PREALLOCATE receives an initialized, writable fstore_t.
                let rc = unsafe {
                    libc::fcntl(self.inner.as_raw_fd(), libc::F_PREALLOCATE, &mut request)
                };
                if rc == -1 {
                    return Err(io::Error::last_os_error());
                }
                if end > old_len {
                    self.inner.set_len(end)?;
                }
            }
        }
        #[cfg(not(any(target_os = "linux", target_os = "macos")))]
        {
            let _ = end;
            return Err(io::ErrorKind::Unsupported.into());
        }
        Ok(())
    }
    fn sync_data(&self) -> io::Result<()> {
        timed_sync(&self.failed, || primitive(&self.inner, true))
    }
    fn sync_all(&self) -> io::Result<()> {
        timed_sync(&self.failed, || primitive(&self.inner, false))
    }
    fn metadata(&self) -> io::Result<Metadata> {
        self.inner.metadata().map(metadata)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::latency::{BOUNDS_US, SESSION_SYNC_WAIT, SESSION_WRITE_WAIT};

    #[test]
    fn session_waits_end_before_io_and_preserve_failed_barrier() {
        let root = tempfile::tempdir().unwrap();
        let fs = RealFs::default();
        let file = fs.open(&root.path().join("data"), Open::NEW).unwrap();
        let writes = SESSION_WRITE_WAIT.cumulative()[BOUNDS_US.len()];
        assert_eq!(file.write_at(b"x", 0).unwrap(), 1);
        assert!(SESSION_WRITE_WAIT.cumulative()[BOUNDS_US.len()] > writes);

        let syncs = SESSION_SYNC_WAIT.cumulative()[BOUNDS_US.len()];
        let result = timed_sync(&fs.failed, || {
            assert!(SESSION_SYNC_WAIT.cumulative()[BOUNDS_US.len()] > syncs);
            Err(errno(libc::EIO))
        });
        let eio = Some(libc::EIO);
        assert_eq!(result.unwrap_err().raw_os_error(), eio);
        assert_eq!(file.write_at(b"y", 0).unwrap_err().raw_os_error(), eio);
        assert_eq!(file.sync_data().unwrap_err().raw_os_error(), eio);
        assert_eq!(fs.sync_dir(root.path()).unwrap_err().raw_os_error(), eio);
        assert!(timed_sync(&fs.failed, || panic!("failed session ran a barrier")).is_err());
    }
}
