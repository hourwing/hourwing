// SPDX-License-Identifier: Apache-2.0
//! Filesystem boundary for storage code. Durable sync errors poison a session's mutations.
//! See the README for the explicit, bounded CrashFs persistence model.
#![deny(unsafe_op_in_unsafe_fn)]

mod crash;
mod fault;
pub mod latency;
mod pages;
pub use pages::{
    DescriptorLimitGuard, PageFile, PageFileMetricsSnapshot, PageKind, PageKindMetrics, PageWriter,
    SharedPageBatch,
};
pub mod protocol;
mod real;

pub use crash::{CrashFile, CrashFs, CrashImage, CrashLimits, Step};
pub use fault::{Action, FaultFile, FaultFs, FaultRecord, Op, PathMatch, Rule};
pub use real::{RealFile, RealFs};
use std::{
    io,
    os::fd::AsRawFd,
    path::{Path, PathBuf},
};

/// Filesystem capacity snapshot for disk-watermark admission and evacuation.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct FilesystemSpace {
    pub total_bytes: u64,
    pub available_bytes: u64,
}

impl FilesystemSpace {
    /// Percentage of filesystem capacity used (in `0.0..=100.0`), using non-root available bytes.
    pub fn used_percent(self) -> f64 {
        if self.total_bytes == 0 {
            return 0.0;
        }
        let avail = self.available_bytes.min(self.total_bytes);
        let used = self.total_bytes - avail;
        ((used as f64) / (self.total_bytes as f64) * 100.0).clamp(0.0, 100.0)
    }
}

fn parse_test_disk_usage(raw: &str) -> Option<FilesystemSpace> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return None;
    }
    let parts: Vec<&str> = trimmed.split_whitespace().collect();
    if parts.len() == 2 {
        let total = parts[0].parse::<u64>().ok()?;
        let avail = parts[1].parse::<u64>().ok()?;
        if total > 0 {
            return Some(FilesystemSpace {
                total_bytes: total,
                available_bytes: avail.min(total),
            });
        }
    } else if parts.len() == 1 {
        let pct = parts[0].parse::<f64>().ok()?;
        if pct.is_finite() && (0.0..=100.0).contains(&pct) {
            const SYNTHETIC_TOTAL: u64 = 100 * 1024 * 1024 * 1024;
            let avail = ((SYNTHETIC_TOTAL as f64) * ((100.0 - pct) / 100.0)).round() as u64;
            return Some(FilesystemSpace {
                total_bytes: SYNTHETIC_TOTAL,
                available_bytes: avail.min(SYNTHETIC_TOTAL),
            });
        }
    }
    None
}

/// Queries filesystem total and unprivileged-available bytes for `path` via `fstatvfs`.
///
/// For deterministic integration testing without filling a host volume, setting
/// `HOURWING_TEST_DISK_USAGE_FILE` to a file containing `<used_percent>` (e.g. `96`) or
/// `<total_bytes> <available_bytes>` overrides the reported filesystem capacity.
pub fn filesystem_space(path: &Path) -> io::Result<FilesystemSpace> {
    if let Ok(override_path) = std::env::var("HOURWING_TEST_DISK_USAGE_FILE") {
        if !override_path.is_empty() {
            if let Ok(raw) = std::fs::read_to_string(&override_path) {
                if let Some(space) = parse_test_disk_usage(&raw) {
                    return Ok(space);
                }
            }
        }
    }
    let handle = std::fs::File::open(path)?;
    let mut info = std::mem::MaybeUninit::<libc::statvfs>::uninit();
    // SAFETY: `handle` is an open descriptor and `info` provides valid storage for `fstatvfs`.
    if unsafe { libc::fstatvfs(handle.as_raw_fd(), info.as_mut_ptr()) } != 0 {
        return Err(io::Error::last_os_error());
    }
    // SAFETY: `fstatvfs` succeeded and initialized `info`.
    let stat = unsafe { info.assume_init() };
    let unit = u128::from(if stat.f_frsize > 0 {
        stat.f_frsize
    } else {
        stat.f_bsize
    });
    let total = (u128::from(stat.f_blocks) * unit).min(u128::from(u64::MAX)) as u64;
    let avail = (u128::from(stat.f_bavail) * unit).min(u128::from(total)) as u64;
    Ok(FilesystemSpace {
        total_bytes: total,
        available_bytes: avail,
    })
}

/// Explicit regular-file flags. `write_at` on append handles is rejected on all backends.
#[derive(Clone, Copy, Debug, Default)]
pub struct Open {
    pub read: bool,
    pub write: bool,
    pub append: bool,
    pub create: bool,
    pub create_new: bool,
    pub truncate: bool,
}
impl Open {
    pub const READ: Self = Self {
        read: true,
        write: false,
        append: false,
        create: false,
        create_new: false,
        truncate: false,
    };
    pub const NEW: Self = Self {
        read: true,
        write: true,
        create_new: true,
        ..Self::READ
    };
    pub const RW: Self = Self {
        write: true,
        ..Self::READ
    };
    pub(crate) fn validate(self) -> io::Result<()> {
        if ((!self.read || self.create || self.create_new || self.truncate)
            && !self.write
            && !self.append)
            || (self.truncate && self.append && !self.create_new)
        {
            return Err(errno(libc::EINVAL));
        }
        Ok(())
    }
    pub(crate) fn writable(self) -> bool {
        self.write || self.append
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Metadata {
    pub len: u64,
    pub is_dir: bool,
    pub inode: u64,
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct DirEntry {
    pub path: PathBuf,
}

/// File handles retain inode identity across rename/unlink. No implicit sync on drop.
pub trait File: Send + Sync {
    fn read_at(&self, buf: &mut [u8], offset: u64) -> io::Result<usize>;
    fn write_at(&self, buf: &[u8], offset: u64) -> io::Result<usize>;
    /// Requires an append-enabled handle; one call is atomic relative to other appends.
    fn append(&self, buf: &[u8]) -> io::Result<usize>;
    fn set_len(&self, len: u64) -> io::Result<()>;
    /// Reserve [offset, offset+len), extend logical length as needed, preserve existing bytes.
    /// This does not establish durability. Unsupported allocation must return an error.
    fn fallocate(&self, offset: u64, len: u64) -> io::Result<()>;
    fn sync_data(&self) -> io::Result<()>;
    fn sync_all(&self) -> io::Result<()>;
    fn metadata(&self) -> io::Result<Metadata>;
    /// Injection hook: write/persist a supplied prefix. None means append.
    /// The default syncs the entire file (RealFs); CrashFs persists only this range.
    fn persist_torn(&self, prefix: &[u8], offset: Option<u64>) -> io::Result<()> {
        let n = match offset {
            Some(at) => self.write_at(prefix, at)?,
            None => self.append(prefix)?,
        };
        self.sync_data()?;
        if n != prefix.len() {
            return Err(errno(libc::EIO));
        }
        Ok(())
    }
}

/// One instance (and its clones/handles) is one fail-stop storage session.
/// After any durable file or directory sync error, reject mutations and syncs.
/// Reads remain available for diagnostics.
/// Recovery requires a fresh session and must reestablish barriers before cleanup.
pub trait Fs: Send + Sync {
    /// Only real storage offers rebuildable, unlinked scratch pages. Unsupported
    /// backends return `Ok(None)`. Keep the original data until sealing succeeds.
    /// Scratch errors leave the durable session usable. A failed durable session
    /// rejects new and outstanding writers, while sealed pages remain readable.
    fn page_writer(&self, _root: &Path) -> io::Result<Option<PageWriter>> {
        Ok(None)
    }
    type File: File;
    fn open(&self, path: &Path, flags: Open) -> io::Result<Self::File>;
    /// Regular-file rename, replacing an existing regular file atomically in the live view.
    fn rename(&self, from: &Path, to: &Path) -> io::Result<()>;
    fn unlink(&self, path: &Path) -> io::Result<()>;
    fn mkdir(&self, path: &Path) -> io::Result<()>;
    /// Eagerly collect entries; every iterator error is propagated, never silently discarded.
    fn read_dir(&self, path: &Path) -> io::Result<Vec<DirEntry>>;
    fn sync_dir(&self, path: &Path) -> io::Result<()>;
    fn metadata(&self, path: &Path) -> io::Result<Metadata>;
    /// Takes an exclusive advisory lock on `path` (created if missing) for as long as the
    /// returned guard lives. A separately opened holder gets `EWOULDBLOCK`. Simulated
    /// filesystems have a single opener and return a no-op guard. (Hourwing engine addition.)
    fn lock_exclusive(&self, path: &Path) -> io::Result<LockGuard> {
        let _ = path;
        Ok(LockGuard(None))
    }
}

/// Holds an exclusive flock until dropped.
pub struct LockGuard(Option<HeldLock>);

struct HeldLock {
    file: std::fs::File,
    owner_pid: u32,
}

impl LockGuard {
    /// Acquire a nonblocking exclusive lock on an already opened file.
    pub fn try_exclusive(file: std::fs::File) -> io::Result<Self> {
        // SAFETY: the descriptor is owned by this call and stays open in the guard.
        if unsafe { libc::flock(file.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) } != 0 {
            return Err(io::Error::last_os_error());
        }
        Ok(Self(Some(HeldLock {
            file,
            owner_pid: std::process::id(),
        })))
    }
}

impl Drop for LockGuard {
    fn drop(&mut self) {
        let Some(lock) = &self.0 else { return };
        if lock.owner_pid == std::process::id() {
            // A concurrent spawn can retain this open file description until
            // exec. Only the acquiring process may release the shared flock.
            // SAFETY: This process owns the flock on this live descriptor.
            unsafe { libc::flock(lock.file.as_raw_fd(), libc::LOCK_UN) };
        }
    }
}

pub(crate) fn errno(code: i32) -> io::Error {
    io::Error::from_raw_os_error(code)
}

/// Shared session gate: mutations may overlap, but barriers serialize with mutations and
/// other barriers. Once a failed barrier returns, no in-flight mutation can later succeed.
#[derive(Default)]
pub(crate) struct Session(std::sync::RwLock<bool>);
impl Session {
    pub(crate) fn mutation(&self) -> io::Result<std::sync::RwLockReadGuard<'_, bool>> {
        let state = self.0.read().unwrap();
        if *state {
            return Err(errno(libc::EIO));
        }
        Ok(state)
    }
    pub(crate) fn sync(&self, call: impl FnOnce() -> io::Result<()>) -> io::Result<()> {
        let mut state = self.0.write().unwrap();
        if *state {
            return Err(errno(libc::EIO));
        }
        let result = call();
        if result.is_err() {
            *state = true;
        }
        result
    }
}
/// Lexical absolute simulator/rule paths. Relative paths are rooted at `/` in CrashFs.
/// Reject `..`; the library is not a sandbox and assumes no external namespace races.
pub fn normalize(path: &Path) -> io::Result<PathBuf> {
    use std::path::Component;
    let mut out = PathBuf::from("/");
    for p in path.components() {
        match p {
            Component::Normal(x) => out.push(x),
            Component::RootDir | Component::CurDir => {}
            _ => return Err(errno(libc::EINVAL)),
        }
    }
    Ok(out)
}

/// Complete a positional write, handling short writes and EINTR but never retrying a sync.
pub fn write_all_at(file: &impl File, mut bytes: &[u8], mut offset: u64) -> io::Result<()> {
    while !bytes.is_empty() {
        match file.write_at(bytes, offset) {
            Ok(0) => return Err(io::ErrorKind::WriteZero.into()),
            Ok(n) if n <= bytes.len() => {
                bytes = &bytes[n..];
                offset = offset
                    .checked_add(n as u64)
                    .ok_or_else(|| errno(libc::EFBIG))?;
            }
            Ok(_) => return Err(errno(libc::EIO)),
            Err(e) if e.kind() == io::ErrorKind::Interrupted => {}
            Err(e) => return Err(e),
        }
    }
    Ok(())
}

pub fn read_exact_at(file: &impl File, mut bytes: &mut [u8], mut offset: u64) -> io::Result<()> {
    while !bytes.is_empty() {
        match file.read_at(bytes, offset) {
            Ok(0) => return Err(io::ErrorKind::UnexpectedEof.into()),
            Ok(n) if n <= bytes.len() => {
                bytes = &mut bytes[n..];
                offset = offset
                    .checked_add(n as u64)
                    .ok_or_else(|| errno(libc::EFBIG))?;
            }
            Ok(_) => return Err(errno(libc::EIO)),
            Err(e) if e.kind() == io::ErrorKind::Interrupted => {}
            Err(e) => return Err(e),
        }
    }
    Ok(())
}

#[cfg(test)]
mod session_tests {
    use super::*;
    use std::sync::{mpsc, Arc};
    #[test]
    fn failed_barrier_excludes_mutations_from_other_threads() {
        let session = Arc::new(Session::default());
        let (entered_tx, entered_rx) = mpsc::channel();
        let other = session.clone();
        let barrier = std::thread::spawn(move || {
            other.sync(|| {
                entered_tx.send(()).unwrap();
                Err(errno(libc::EIO))
            })
        });
        entered_rx.recv().unwrap();
        // If the barrier is still running, this must wait until it marks failure.
        assert!(session.mutation().is_err());
        assert!(barrier.join().unwrap().is_err());
        assert!(session
            .sync(|| panic!("retry must not reach the OS"))
            .is_err());
    }
}
