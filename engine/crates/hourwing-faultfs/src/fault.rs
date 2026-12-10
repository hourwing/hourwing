// SPDX-License-Identifier: Apache-2.0
use crate::{errno, normalize, DirEntry, File, Fs, Metadata, Open, Session};
use std::{
    collections::VecDeque,
    io,
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
    time::Duration,
};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Op {
    Checkpoint,
    Open,
    ReadAt,
    WriteAt,
    Append,
    SetLen,
    Fallocate,
    SyncData,
    SyncAll,
    Rename,
    Unlink,
    Mkdir,
    ReadDir,
    ReadDirEntry,
    SyncDir,
    Metadata,
    FileMetadata,
    TornWrite,
}
impl Op {
    fn is_sync(self) -> bool {
        matches!(self, Self::SyncData | Self::SyncAll | Self::SyncDir)
    }
}

#[derive(Clone, Debug)]
pub enum PathMatch {
    Any,
    Exact(PathBuf),
    Prefix(PathBuf),
}
impl PathMatch {
    fn matches(&self, path: &Path) -> bool {
        match self {
            Self::Any => true,
            Self::Exact(p) => p == path,
            Self::Prefix(p) => path.starts_with(p),
        }
    }
}
#[derive(Clone, Debug)]
pub enum Action {
    Eio,
    Enospc,
    SyncFailure,
    /// A successful short syscall; it does not persist data by itself.
    ShortWrite(usize),
    ShortRead(usize),
    /// Persist this prefix, then return EIO. See File::persist_torn for backend scope.
    TornWrite(usize),
    Delay(Duration),
}
#[derive(Clone, Debug)]
pub struct Rule {
    pub op: Op,
    pub path: PathMatch,
    pub action: Action,
    /// One-based occurrence among calls matching THIS rule's op/path, before probability.
    pub nth: Option<u64>,
    /// Fire on 1/one_in matching occurrences, deterministic from seed/rule/occurrence.
    pub one_in: u64,
}
impl Rule {
    pub fn once(op: Op, path: PathMatch, action: Action) -> Self {
        Self {
            op,
            path,
            action,
            nth: Some(1),
            one_in: 1,
        }
    }
}
#[derive(Clone, Debug)]
pub struct FaultRecord {
    pub call: u64,
    pub op: Op,
    pub path: PathBuf,
    pub rule: usize,
    pub action: Action,
}
struct Rules {
    rules: Vec<Rule>,
    seen: Vec<u64>,
    calls: u64,
    faults: VecDeque<FaultRecord>,
}
struct Shared<F> {
    inner: F,
    seed: u64,
    state: Mutex<Rules>,
    session: Session,
}
pub struct FaultFs<F> {
    shared: Arc<Shared<F>>,
}
impl<F> Clone for FaultFs<F> {
    fn clone(&self) -> Self {
        Self {
            shared: self.shared.clone(),
        }
    }
}
pub struct FaultFile<F: Fs> {
    inner: F::File,
    fs: FaultFs<F>,
    path: PathBuf,
}

/// Stable mixer; scheduling remains part of a concurrent run's input, not controlled by a seed.
fn mix(mut n: u64) -> u64 {
    n = (n ^ (n >> 30)).wrapping_mul(0xbf58476d1ce4e5b9);
    n = (n ^ (n >> 27)).wrapping_mul(0x94d049bb133111eb);
    n ^ (n >> 31)
}
impl<F: Fs> FaultFs<F> {
    pub fn new(inner: F, seed: u64, mut rules: Vec<Rule>) -> io::Result<Self> {
        for r in &mut rules {
            if r.one_in == 0
                || r.nth == Some(0)
                || match &r.action {
                    Action::ShortWrite(_) | Action::TornWrite(_) => {
                        !matches!(r.op, Op::WriteAt | Op::Append)
                    }
                    Action::ShortRead(_) => r.op != Op::ReadAt,
                    Action::SyncFailure => !r.op.is_sync(),
                    _ => false,
                }
            {
                return Err(errno(libc::EINVAL));
            }
            match &mut r.path {
                PathMatch::Any => {}
                PathMatch::Exact(p) | PathMatch::Prefix(p) => *p = normalize(p)?,
            }
        }
        let seen = vec![0; rules.len()];
        Ok(Self {
            shared: Arc::new(Shared {
                inner,
                seed,
                session: Session::default(),
                state: Mutex::new(Rules {
                    rules,
                    seen,
                    calls: 0,
                    faults: VecDeque::new(),
                }),
            }),
        })
    }
    /// Last injected faults, bounded to 4096 entries. Rule counters never reset on clone.
    pub fn faults(&self) -> Vec<FaultRecord> {
        self.shared
            .state
            .lock()
            .unwrap()
            .faults
            .iter()
            .cloned()
            .collect()
    }
    pub fn call_count(&self) -> u64 {
        self.shared.state.lock().unwrap().calls
    }
    fn before(
        &self,
        op: Op,
        path: &Path,
        other: Option<&Path>,
        _mutation: bool,
    ) -> io::Result<Option<Action>> {
        let path = normalize(path)?;
        let other = other.map(normalize).transpose()?;
        let mut s = self.shared.state.lock().unwrap();
        s.calls += 1;
        let call = s.calls;
        let mut chosen = None;
        for i in 0..s.rules.len() {
            let r = &s.rules[i];
            if r.op != op
                || !(r.path.matches(&path) || other.as_ref().is_some_and(|p| r.path.matches(p)))
            {
                continue;
            }
            s.seen[i] += 1;
            let r = &s.rules[i];
            let occurrence = s.seen[i];
            if chosen.is_none()
                && r.nth.is_none_or(|n| n == occurrence)
                && mix(self.shared.seed ^ mix(i as u64) ^ mix(occurrence)) % r.one_in == 0
            {
                chosen = Some((i, r.action.clone()));
            }
        }
        let Some((rule, action)) = chosen else {
            return Ok(None);
        };
        if s.faults.len() == 4096 {
            s.faults.pop_front();
        }
        s.faults.push_back(FaultRecord {
            call,
            op,
            path,
            rule,
            action: action.clone(),
        });
        let failure = match action {
            Action::Eio | Action::SyncFailure => Some(libc::EIO),
            Action::Enospc => Some(libc::ENOSPC),
            _ => None,
        };
        if let Some(code) = failure {
            return Err(errno(code));
        }
        drop(s);
        if let Action::Delay(d) = action {
            std::thread::sleep(d);
            return Ok(None);
        }
        Ok(Some(action))
    }
    fn sync_call(
        &self,
        op: Op,
        path: &Path,
        call: impl FnOnce() -> io::Result<()>,
    ) -> io::Result<()> {
        self.shared
            .session
            .sync(|| self.before(op, path, None, true).and_then(|_| call()))
    }
}
impl<F: Fs> Fs for FaultFs<F> {
    type File = FaultFile<F>;
    fn lock_exclusive(&self, path: &Path) -> io::Result<crate::LockGuard> {
        self.shared.inner.lock_exclusive(path)
    }
    fn open(&self, path: &Path, flags: Open) -> io::Result<Self::File> {
        let _session = flags
            .writable()
            .then(|| self.shared.session.mutation())
            .transpose()?;
        self.before(Op::Open, path, None, flags.writable())?;
        Ok(FaultFile {
            inner: self.shared.inner.open(path, flags)?,
            fs: self.clone(),
            path: normalize(path)?,
        })
    }
    fn rename(&self, from: &Path, to: &Path) -> io::Result<()> {
        let _session = self.shared.session.mutation()?;
        self.before(Op::Rename, from, Some(to), true)?;
        self.shared.inner.rename(from, to)
    }
    fn unlink(&self, path: &Path) -> io::Result<()> {
        let _session = self.shared.session.mutation()?;
        self.before(Op::Unlink, path, None, true)?;
        self.shared.inner.unlink(path)
    }
    fn mkdir(&self, path: &Path) -> io::Result<()> {
        let _session = self.shared.session.mutation()?;
        self.before(Op::Mkdir, path, None, true)?;
        self.shared.inner.mkdir(path)
    }
    fn read_dir(&self, path: &Path) -> io::Result<Vec<DirEntry>> {
        self.before(Op::ReadDir, path, None, false)?;
        let entries = self.shared.inner.read_dir(path)?;
        for e in &entries {
            self.before(Op::ReadDirEntry, &e.path, None, false)?;
        }
        Ok(entries)
    }
    fn sync_dir(&self, path: &Path) -> io::Result<()> {
        self.sync_call(Op::SyncDir, path, || self.shared.inner.sync_dir(path))
    }
    fn metadata(&self, path: &Path) -> io::Result<Metadata> {
        self.before(Op::Metadata, path, None, false)?;
        self.shared.inner.metadata(path)
    }
}
impl<F: Fs> File for FaultFile<F> {
    fn read_at(&self, buf: &mut [u8], offset: u64) -> io::Result<usize> {
        let action = self.fs.before(Op::ReadAt, &self.path, None, false)?;
        let len = match action {
            Some(Action::ShortRead(n)) => n.min(buf.len()),
            _ => buf.len(),
        };
        self.inner.read_at(&mut buf[..len], offset)
    }
    fn write_at(&self, buf: &[u8], offset: u64) -> io::Result<usize> {
        let _session = self.fs.shared.session.mutation()?;
        match self.fs.before(Op::WriteAt, &self.path, None, true)? {
            Some(Action::ShortWrite(n)) => self.inner.write_at(&buf[..n.min(buf.len())], offset),
            Some(Action::TornWrite(n)) => {
                self.inner
                    .persist_torn(&buf[..n.min(buf.len())], Some(offset))?;
                Err(errno(libc::EIO))
            }
            _ => self.inner.write_at(buf, offset),
        }
    }
    fn append(&self, buf: &[u8]) -> io::Result<usize> {
        let _session = self.fs.shared.session.mutation()?;
        match self.fs.before(Op::Append, &self.path, None, true)? {
            Some(Action::ShortWrite(n)) => self.inner.append(&buf[..n.min(buf.len())]),
            Some(Action::TornWrite(n)) => {
                self.inner.persist_torn(&buf[..n.min(buf.len())], None)?;
                Err(errno(libc::EIO))
            }
            _ => self.inner.append(buf),
        }
    }
    fn set_len(&self, len: u64) -> io::Result<()> {
        let _session = self.fs.shared.session.mutation()?;
        self.fs.before(Op::SetLen, &self.path, None, true)?;
        self.inner.set_len(len)
    }
    fn fallocate(&self, offset: u64, len: u64) -> io::Result<()> {
        let _session = self.fs.shared.session.mutation()?;
        self.fs.before(Op::Fallocate, &self.path, None, true)?;
        self.inner.fallocate(offset, len)
    }
    fn sync_data(&self) -> io::Result<()> {
        self.fs
            .sync_call(Op::SyncData, &self.path, || self.inner.sync_data())
    }
    fn sync_all(&self) -> io::Result<()> {
        self.fs
            .sync_call(Op::SyncAll, &self.path, || self.inner.sync_all())
    }
    fn metadata(&self) -> io::Result<Metadata> {
        self.fs.before(Op::FileMetadata, &self.path, None, false)?;
        self.inner.metadata()
    }
}
