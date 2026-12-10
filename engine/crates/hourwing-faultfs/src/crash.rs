// SPDX-License-Identifier: Apache-2.0
use crate::{errno, normalize, DirEntry, File, Fs, Metadata, Op, Open};
use std::{
    collections::BTreeMap,
    ffi::OsString,
    io,
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
};

type Id = u64;
const MAX_PENDING: usize = 256;
const MAX_STEPS: usize = 128;

/// Capacity of one simulated disk. Exceeding `max_file_bytes` fails with `EFBIG`; exceeding
/// `max_total_bytes` of file data or `max_nodes` inodes fails with `ENOSPC`.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct CrashLimits {
    pub max_file_bytes: usize,
    pub max_total_bytes: usize,
    pub max_nodes: usize,
}
impl Default for CrashLimits {
    fn default() -> Self {
        Self {
            max_file_bytes: 64 * 1024,
            max_total_bytes: 1024 * 1024,
            max_nodes: 256,
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
enum Node {
    File(Arc<Vec<u8>>),
    Dir(Arc<BTreeMap<OsString, Id>>),
}
#[derive(Clone, Debug, Eq, PartialEq)]
struct Disk {
    nodes: BTreeMap<Id, Node>,
}
impl Disk {
    fn image_cost(&self) -> usize {
        self.nodes
            .values()
            .map(|node| {
                128 + match node {
                    Node::File(bytes) => bytes.len(),
                    Node::Dir(entries) => entries.keys().map(|n| 64 + n.len()).sum(),
                }
            })
            .sum()
    }
    fn new() -> Self {
        Self {
            nodes: BTreeMap::from([(1, Node::Dir(Arc::new(BTreeMap::new())))]),
        }
    }
    fn dir(&self, id: Id) -> io::Result<&BTreeMap<OsString, Id>> {
        match self.nodes.get(&id) {
            Some(Node::Dir(d)) => Ok(d),
            _ => Err(errno(libc::ENOTDIR)),
        }
    }
    fn bytes(&self, id: Id) -> io::Result<&[u8]> {
        match self.nodes.get(&id) {
            Some(Node::File(b)) => Ok(b),
            _ => Err(errno(libc::EISDIR)),
        }
    }
    fn resolve(&self, path: &Path) -> io::Result<Id> {
        let mut id = 1;
        for name in path.iter().skip(1) {
            id = *self.dir(id)?.get(name).ok_or_else(|| errno(libc::ENOENT))?;
        }
        Ok(id)
    }
    fn parent(&self, path: &Path) -> io::Result<(Id, OsString)> {
        let parent = path.parent().ok_or_else(|| errno(libc::EINVAL))?;
        let name = path
            .file_name()
            .ok_or_else(|| errno(libc::EINVAL))?
            .to_os_string();
        let id = self.resolve(parent)?;
        self.dir(id)?;
        Ok((id, name))
    }
    fn set(&mut self, dir: Id, name: OsString, value: Option<Id>) {
        let Node::Dir(d) = self.nodes.get_mut(&dir).expect("known directory") else {
            unreachable!()
        };
        let d = Arc::make_mut(d);
        match value {
            Some(id) => {
                d.insert(name, id);
            }
            None => {
                d.remove(&name);
            }
        }
    }
    fn meta(&self, id: Id) -> io::Result<Metadata> {
        match self.nodes.get(&id) {
            Some(Node::File(b)) => Ok(Metadata {
                len: b.len() as u64,
                is_dir: false,
                inode: id,
            }),
            Some(Node::Dir(_)) => Ok(Metadata {
                len: 0,
                is_dir: true,
                inode: id,
            }),
            None => Err(errno(libc::EBADF)),
        }
    }
    fn files(&self) -> BTreeMap<PathBuf, Vec<u8>> {
        fn walk(disk: &Disk, dir: Id, base: &Path, out: &mut BTreeMap<PathBuf, Vec<u8>>) {
            for (name, id) in disk.dir(dir).expect("directory image") {
                let path = base.join(name);
                match &disk.nodes[id] {
                    Node::File(b) => {
                        out.insert(path, b.as_ref().clone());
                    }
                    Node::Dir(_) => walk(disk, *id, &path, out),
                }
            }
        }
        let mut out = BTreeMap::new();
        walk(self, 1, Path::new("/"), &mut out);
        out
    }
}
#[derive(Clone, Debug)]
struct Edit {
    dir: Id,
    name: OsString,
    before: Option<Id>,
    after: Option<Id>,
}
#[derive(Clone, Debug)]
struct Change {
    edits: Vec<Edit>,
}
impl Change {
    fn apply(&self, disk: &mut Disk) -> bool {
        if !self.edits.iter().all(|e| {
            disk.dir(e.dir)
                .is_ok_and(|d| d.get(&e.name).copied() == e.before)
        }) {
            return false;
        }
        for e in &self.edits {
            disk.set(e.dir, e.name.clone(), e.after);
        }
        true
    }
}

#[derive(Clone, Debug)]
enum Dirty {
    Write {
        id: Id,
        offset: usize,
        bytes: Arc<Vec<u8>>,
    },
    Resize {
        id: Id,
        len: usize,
    },
}
impl Dirty {
    fn id(&self) -> Id {
        match self {
            Self::Write { id, .. } | Self::Resize { id, .. } => *id,
        }
    }
    fn choices(&self) -> usize {
        match self {
            Self::Write { bytes, .. } => bytes.len(),
            Self::Resize { .. } => 1,
        }
    }
    fn apply(&self, disk: &mut Disk, prefix: usize) {
        let Node::File(file) = disk.nodes.get_mut(&self.id()).expect("known inode") else {
            unreachable!()
        };
        let file = Arc::make_mut(file);
        match self {
            Self::Write { offset, bytes, .. } => {
                let end = offset + prefix;
                file.resize(file.len().max(end), 0);
                file[*offset..end].copy_from_slice(&bytes[..prefix]);
            }
            Self::Resize { len, .. } => file.resize(*len, 0),
        }
    }
}
#[derive(Clone, Debug)]
struct Snapshot {
    limits: CrashLimits,
    durable: Disk,
    pending: Vec<Change>,
    dirty: Vec<Dirty>,
}
/// One recorded call boundary; includes the baseline boundary when recording starts.
#[derive(Clone, Debug)]
pub struct Step {
    pub op: Op,
    pub path: PathBuf,
    snapshot: Arc<Snapshot>,
}
#[derive(Clone, Debug)]
pub struct CrashImage {
    disk: Disk,
    limits: CrashLimits,
}
impl CrashImage {
    pub fn files(&self) -> BTreeMap<PathBuf, Vec<u8>> {
        self.disk.files()
    }
    /// Cold recovery: only the chosen image survives, with a new, unpoisoned session.
    pub fn recover(&self) -> CrashFs {
        CrashFs::from_state(State {
            live: self.disk.clone(),
            durable: self.disk.clone(),
            pending: vec![],
            dirty: vec![],
            next_id: self.disk.nodes.keys().next_back().copied().unwrap_or(1) + 1,
            failed: false,
            steps: vec![],
            record_limit: None,
            limits: self.limits,
        })
    }
}
impl Step {
    /// Guaranteed persistence only: no opportunistic writeback of pending namespace changes.
    pub fn durable_image(&self) -> CrashImage {
        CrashImage {
            disk: self.snapshot.durable.clone(),
            limits: self.snapshot.limits,
        }
    }
    /// Enumerate every image in the bounded model: namespace subsets, and for each
    /// unsynced write every prefix (including none), plus optional length changes.
    /// Unsynced survival is POSSIBLE, never part of durable_image's guarantee.
    /// Return E2BIG rather than silently truncate. At most 4096 images per request.
    pub fn crash_images(&self, limit: usize) -> io::Result<Vec<CrashImage>> {
        self.images(limit, true)
    }
    /// Namespace-only exploration with file bytes held at the guaranteed durable floor.
    pub fn namespace_images(&self, limit: usize) -> io::Result<Vec<CrashImage>> {
        self.images(limit, false)
    }
    fn images(&self, limit: usize, writeback: bool) -> io::Result<Vec<CrashImage>> {
        if limit > 4096 {
            return Err(errno(libc::E2BIG));
        }
        fn data(
            s: &Snapshot,
            at: usize,
            disk: Disk,
            limit: usize,
            writeback: bool,
            out: &mut Vec<CrashImage>,
            budget: &mut usize,
        ) -> io::Result<()> {
            if !writeback || at == s.dirty.len() {
                if out.len() >= limit || disk.image_cost() > 64 * 1024 * 1024 - *budget {
                    return Err(errno(libc::E2BIG));
                }
                *budget += disk.image_cost();
                out.push(CrashImage {
                    disk,
                    limits: s.limits,
                });
                return Ok(());
            }
            data(s, at + 1, disk.clone(), limit, writeback, out, budget)?;
            for prefix in 1..=s.dirty[at].choices() {
                let mut selected = disk.clone();
                s.dirty[at].apply(&mut selected, prefix);
                data(s, at + 1, selected, limit, writeback, out, budget)?;
            }
            Ok(())
        }
        fn namespace(
            s: &Snapshot,
            at: usize,
            disk: Disk,
            limit: usize,
            writeback: bool,
            out: &mut Vec<CrashImage>,
            budget: &mut usize,
        ) -> io::Result<()> {
            if at == s.pending.len() {
                return data(s, 0, disk, limit, writeback, out, budget);
            }
            namespace(s, at + 1, disk.clone(), limit, writeback, out, budget)?;
            let mut selected = disk;
            if s.pending[at].apply(&mut selected) {
                namespace(s, at + 1, selected, limit, writeback, out, budget)?;
            }
            Ok(())
        }
        let mut images = vec![];
        namespace(
            &self.snapshot,
            0,
            self.snapshot.durable.clone(),
            limit,
            writeback,
            &mut images,
            &mut 0,
        )?;
        Ok(images)
    }
}
#[derive(Clone)]
struct State {
    live: Disk,
    durable: Disk,
    pending: Vec<Change>,
    dirty: Vec<Dirty>,
    next_id: Id,
    failed: bool,
    steps: Vec<Step>,
    record_limit: Option<usize>,
    limits: CrashLimits,
}
impl State {
    fn guard(&self) -> io::Result<()> {
        if self.failed {
            Err(errno(libc::EIO))
        } else {
            Ok(())
        }
    }
    fn capacity(&self) -> io::Result<()> {
        if self
            .record_limit
            .is_some_and(|limit| self.steps.len() >= limit)
        {
            return Err(errno(libc::E2BIG));
        }
        Ok(())
    }
    fn record(&mut self, op: Op, path: &Path) {
        if self.record_limit.is_some() {
            self.steps.push(Step {
                op,
                path: path.into(),
                snapshot: Arc::new(Snapshot {
                    limits: self.limits,
                    durable: self.durable.clone(),
                    pending: self.pending.clone(),
                    dirty: self.dirty.clone(),
                }),
            });
        }
    }
    fn allocate(&mut self, dir: bool) -> io::Result<Id> {
        if self.live.nodes.len() >= self.limits.max_nodes {
            return Err(errno(libc::ENOSPC));
        }
        let id = self.next_id;
        self.next_id += 1;
        let node = if dir {
            Node::Dir(Arc::new(BTreeMap::new()))
        } else {
            Node::File(Arc::new(vec![]))
        };
        self.live.nodes.insert(id, node.clone());
        self.durable.nodes.insert(id, node);
        Ok(id)
    }
    fn namespace_capacity(&self) -> io::Result<()> {
        if self.pending.len() >= MAX_PENDING {
            return Err(errno(libc::E2BIG));
        }
        Ok(())
    }
    fn change(&mut self, edits: Vec<Edit>) {
        for e in &edits {
            self.live.set(e.dir, e.name.clone(), e.after);
        }
        self.pending.push(Change { edits });
    }
    fn resize(&mut self, id: Id, size: usize) -> io::Result<()> {
        if size > self.limits.max_file_bytes {
            return Err(errno(libc::EFBIG));
        }
        let old = self.live.bytes(id)?.len();
        let total: usize = self
            .live
            .nodes
            .values()
            .map(|n| match n {
                Node::File(b) => b.len(),
                _ => 0,
            })
            .sum();
        if total - old + size > self.limits.max_total_bytes {
            return Err(errno(libc::ENOSPC));
        }
        let Node::File(b) = self.live.nodes.get_mut(&id).unwrap() else {
            unreachable!()
        };
        Arc::make_mut(b).resize(size, 0);
        Ok(())
    }
    fn write(&mut self, id: Id, offset: u64, bytes: &[u8]) -> io::Result<()> {
        if bytes.is_empty() {
            return Ok(());
        }
        if self.dirty.len() >= MAX_PENDING {
            return Err(errno(libc::E2BIG));
        }
        let end = offset
            .checked_add(bytes.len() as u64)
            .filter(|x| *x <= self.limits.max_file_bytes as u64)
            .ok_or_else(|| errno(libc::EFBIG))? as usize;
        let size = self.live.bytes(id)?.len().max(end);
        self.resize(id, size)?;
        let Node::File(b) = self.live.nodes.get_mut(&id).unwrap() else {
            unreachable!()
        };
        Arc::make_mut(b)[offset as usize..end].copy_from_slice(bytes);
        self.dirty.push(Dirty::Write {
            id,
            offset: offset as usize,
            bytes: Arc::new(bytes.to_vec()),
        });
        Ok(())
    }
}

/// Bounded, case-sensitive regular-file/directory model; no host filesystem accesses.
/// File bytes/length sync separately from directory entries. See README for omitted behavior.
#[derive(Clone)]
pub struct CrashFs {
    state: Arc<Mutex<State>>,
}
pub struct CrashFile {
    fs: CrashFs,
    id: Id,
    path: PathBuf,
    flags: Open,
}
impl Default for CrashFs {
    fn default() -> Self {
        Self::new()
    }
}
impl CrashFs {
    pub fn new() -> Self {
        Self::with_limits(CrashLimits::default())
    }
    /// A fresh disk with the given capacity. Crash images and recovered disks keep it.
    pub fn with_limits(limits: CrashLimits) -> Self {
        Self::from_state(State {
            live: Disk::new(),
            durable: Disk::new(),
            pending: vec![],
            dirty: vec![],
            next_id: 2,
            failed: false,
            steps: vec![],
            record_limit: None,
            limits,
        })
    }
    /// Changes the capacity of the live disk. Data already above a lowered limit stays, but
    /// further growth fails.
    pub fn set_limits(&self, limits: CrashLimits) {
        self.state.lock().unwrap().limits = limits;
    }
    /// Live file-data bytes and inode count, measured against [`CrashLimits`].
    pub fn usage(&self) -> (usize, usize) {
        let s = self.state.lock().unwrap();
        let bytes = s
            .live
            .nodes
            .values()
            .map(|n| match n {
                Node::File(b) => b.len(),
                _ => 0,
            })
            .sum();
        (bytes, s.live.nodes.len())
    }
    fn from_state(state: State) -> Self {
        Self {
            state: Arc::new(Mutex::new(state)),
        }
    }
    /// Record all successful calls, including reads, up to an explicit bounded step count.
    pub fn start_recording(&self, max_steps: usize) -> io::Result<()> {
        if !(1..=MAX_STEPS).contains(&max_steps) {
            return Err(errno(libc::EINVAL));
        }
        let mut s = self.state.lock().unwrap();
        s.steps.clear();
        s.record_limit = Some(max_steps);
        s.record(Op::Checkpoint, Path::new("/"));
        Ok(())
    }
    pub fn steps(&self) -> Vec<Step> {
        self.state.lock().unwrap().steps.clone()
    }
    pub fn checkpoint(&self) -> Step {
        let s = self.state.lock().unwrap();
        Step {
            op: Op::Checkpoint,
            path: "/".into(),
            snapshot: Arc::new(Snapshot {
                limits: s.limits,
                durable: s.durable.clone(),
                pending: s.pending.clone(),
                dirty: s.dirty.clone(),
            }),
        }
    }
    pub fn crash_image(&self) -> CrashImage {
        self.checkpoint().durable_image()
    }
    /// User-process restart: keep kernel-cache state. Old handles stay in the old session.
    /// Reinitialize recording explicitly. This is deliberately different from cold recovery.
    pub fn process_restart(&self) -> Self {
        let mut s = self.state.lock().unwrap().clone();
        s.failed = false;
        s.steps.clear();
        s.record_limit = None;
        Self::from_state(s)
    }
}
impl Fs for CrashFs {
    type File = CrashFile;
    fn open(&self, path: &Path, flags: Open) -> io::Result<CrashFile> {
        let path = normalize(path)?;
        flags.validate()?;
        let mut s = self.state.lock().unwrap();
        s.capacity()?;
        if flags.writable() {
            s.guard()?;
        }
        let id = match s.live.resolve(&path) {
            Ok(id) => {
                if flags.create_new {
                    return Err(errno(libc::EEXIST));
                }
                s.live.bytes(id)?;
                id
            }
            Err(e) if e.kind() == io::ErrorKind::NotFound && (flags.create || flags.create_new) => {
                s.namespace_capacity()?;
                let (dir, name) = s.live.parent(&path)?;
                let id = s.allocate(false)?;
                s.change(vec![Edit {
                    dir,
                    name,
                    before: None,
                    after: Some(id),
                }]);
                id
            }
            Err(e) => return Err(e),
        };
        if flags.truncate {
            if s.dirty.len() >= MAX_PENDING {
                return Err(errno(libc::E2BIG));
            }
            s.resize(id, 0)?;
            s.dirty.push(Dirty::Resize { id, len: 0 });
        }
        s.record(Op::Open, &path);
        Ok(CrashFile {
            fs: self.clone(),
            id,
            path,
            flags,
        })
    }
    fn rename(&self, from: &Path, to: &Path) -> io::Result<()> {
        let (from, to) = (normalize(from)?, normalize(to)?);
        let mut s = self.state.lock().unwrap();
        s.guard()?;
        s.capacity()?;
        s.namespace_capacity()?;
        let id = s.live.resolve(&from)?;
        s.live.bytes(id)?;
        let (src, sn) = s.live.parent(&from)?;
        let (dst, dn) = s.live.parent(&to)?;
        let old = s.live.dir(dst)?.get(&dn).copied();
        if let Some(id) = old {
            s.live.bytes(id)?;
        }
        if from != to {
            s.change(vec![
                Edit {
                    dir: src,
                    name: sn,
                    before: Some(id),
                    after: None,
                },
                Edit {
                    dir: dst,
                    name: dn,
                    before: old,
                    after: Some(id),
                },
            ]);
        }
        s.record(Op::Rename, &from);
        Ok(())
    }
    fn unlink(&self, path: &Path) -> io::Result<()> {
        let path = normalize(path)?;
        let mut s = self.state.lock().unwrap();
        s.guard()?;
        s.capacity()?;
        s.namespace_capacity()?;
        let id = s.live.resolve(&path)?;
        s.live.bytes(id)?;
        let (dir, name) = s.live.parent(&path)?;
        s.change(vec![Edit {
            dir,
            name,
            before: Some(id),
            after: None,
        }]);
        s.record(Op::Unlink, &path);
        Ok(())
    }
    fn mkdir(&self, path: &Path) -> io::Result<()> {
        let path = normalize(path)?;
        let mut s = self.state.lock().unwrap();
        s.guard()?;
        s.capacity()?;
        s.namespace_capacity()?;
        match s.live.resolve(&path) {
            Ok(_) => return Err(errno(libc::EEXIST)),
            Err(e) if e.kind() == io::ErrorKind::NotFound => {}
            Err(e) => return Err(e),
        }
        let (dir, name) = s.live.parent(&path)?;
        let id = s.allocate(true)?;
        s.change(vec![Edit {
            dir,
            name,
            before: None,
            after: Some(id),
        }]);
        s.record(Op::Mkdir, &path);
        Ok(())
    }
    fn read_dir(&self, path: &Path) -> io::Result<Vec<DirEntry>> {
        let path = normalize(path)?;
        let mut s = self.state.lock().unwrap();
        s.capacity()?;
        let entries = s
            .live
            .dir(s.live.resolve(&path)?)?
            .keys()
            .map(|n| DirEntry { path: path.join(n) })
            .collect();
        s.record(Op::ReadDir, &path);
        Ok(entries)
    }
    fn sync_dir(&self, path: &Path) -> io::Result<()> {
        let mut s = self.state.lock().unwrap();
        s.guard()?;
        let result = (|| {
            let path = normalize(path)?;
            s.capacity()?;
            let id = s.live.resolve(&path)?;
            s.live.dir(id)?;
            let node = s.live.nodes[&id].clone();
            s.durable.nodes.insert(id, node);
            for change in &mut s.pending {
                change.edits.retain(|e| e.dir != id);
            }
            s.pending.retain(|c| !c.edits.is_empty());
            s.record(Op::SyncDir, &path);
            Ok(())
        })();
        if result.is_err() {
            s.failed = true;
        }
        result
    }
    fn metadata(&self, path: &Path) -> io::Result<Metadata> {
        let path = normalize(path)?;
        let mut s = self.state.lock().unwrap();
        s.capacity()?;
        let meta = s.live.meta(s.live.resolve(&path)?)?;
        s.record(Op::Metadata, &path);
        Ok(meta)
    }
}

impl CrashFile {
    fn writable(&self, s: &State) -> io::Result<()> {
        s.guard()?;
        if !self.flags.writable() {
            return Err(errno(libc::EBADF));
        }
        Ok(())
    }
    fn sync(&self, op: Op) -> io::Result<()> {
        let mut s = self.fs.state.lock().unwrap();
        s.guard()?;
        let result = (|| {
            s.capacity()?;
            let node = s
                .live
                .nodes
                .get(&self.id)
                .ok_or_else(|| errno(libc::EBADF))?
                .clone();
            s.durable.nodes.insert(self.id, node);
            s.dirty.retain(|d| d.id() != self.id);
            s.record(op, &self.path);
            Ok(())
        })();
        if result.is_err() {
            s.failed = true;
        }
        result
    }
}
impl File for CrashFile {
    fn read_at(&self, buf: &mut [u8], offset: u64) -> io::Result<usize> {
        if !self.flags.read {
            return Err(errno(libc::EBADF));
        }
        let mut s = self.fs.state.lock().unwrap();
        s.capacity()?;
        let bytes = s.live.bytes(self.id)?;
        let n = if offset >= bytes.len() as u64 {
            0
        } else {
            let n = buf.len().min(bytes.len() - offset as usize);
            buf[..n].copy_from_slice(&bytes[offset as usize..offset as usize + n]);
            n
        };
        s.record(Op::ReadAt, &self.path);
        Ok(n)
    }
    fn write_at(&self, buf: &[u8], offset: u64) -> io::Result<usize> {
        let mut s = self.fs.state.lock().unwrap();
        self.writable(&s)?;
        s.capacity()?;
        if self.flags.append {
            return Err(errno(libc::EINVAL));
        }
        s.write(self.id, offset, buf)?;
        s.record(Op::WriteAt, &self.path);
        Ok(buf.len())
    }
    fn append(&self, buf: &[u8]) -> io::Result<usize> {
        let mut s = self.fs.state.lock().unwrap();
        self.writable(&s)?;
        s.capacity()?;
        if !self.flags.append {
            return Err(errno(libc::EINVAL));
        }
        let offset = s.live.bytes(self.id)?.len() as u64;
        s.write(self.id, offset, buf)?;
        s.record(Op::Append, &self.path);
        Ok(buf.len())
    }
    fn set_len(&self, len: u64) -> io::Result<()> {
        let mut s = self.fs.state.lock().unwrap();
        self.writable(&s)?;
        s.capacity()?;
        if len > s.limits.max_file_bytes as u64 {
            return Err(errno(libc::EFBIG));
        }
        if s.dirty.len() >= MAX_PENDING {
            return Err(errno(libc::E2BIG));
        }
        s.resize(self.id, len as usize)?;
        s.dirty.push(Dirty::Resize {
            id: self.id,
            len: len as usize,
        });
        s.record(Op::SetLen, &self.path);
        Ok(())
    }
    fn fallocate(&self, offset: u64, len: u64) -> io::Result<()> {
        let mut s = self.fs.state.lock().unwrap();
        self.writable(&s)?;
        s.capacity()?;
        if len == 0 {
            return Err(errno(libc::EINVAL));
        }
        let end = offset
            .checked_add(len)
            .filter(|x| *x <= s.limits.max_file_bytes as u64)
            .ok_or_else(|| errno(libc::EFBIG))?;
        let size = s.live.bytes(self.id)?.len().max(end as usize);
        if s.dirty.len() >= MAX_PENDING {
            return Err(errno(libc::E2BIG));
        }
        s.resize(self.id, size)?;
        s.dirty.push(Dirty::Resize {
            id: self.id,
            len: size,
        });
        s.record(Op::Fallocate, &self.path);
        Ok(())
    }
    fn sync_data(&self) -> io::Result<()> {
        self.sync(Op::SyncData)
    }
    fn sync_all(&self) -> io::Result<()> {
        self.sync(Op::SyncAll)
    }
    fn metadata(&self) -> io::Result<Metadata> {
        let mut s = self.fs.state.lock().unwrap();
        s.capacity()?;
        let meta = s.live.meta(self.id)?;
        s.record(Op::FileMetadata, &self.path);
        Ok(meta)
    }
    fn persist_torn(&self, prefix: &[u8], offset: Option<u64>) -> io::Result<()> {
        let mut s = self.fs.state.lock().unwrap();
        self.writable(&s)?;
        s.capacity()?;
        if offset.is_none() != self.flags.append {
            return Err(errno(libc::EINVAL));
        }
        let at = offset.unwrap_or(s.live.bytes(self.id)?.len() as u64);
        s.write(self.id, at, prefix)?;
        if !prefix.is_empty() {
            s.dirty.pop(); // the injected prefix is forced durable, not pending
            let lo = at as usize;
            let hi = lo + prefix.len();
            let mut remaining = vec![];
            for change in s.dirty.drain(..) {
                match change {
                    Dirty::Write { id, offset, bytes } if id == self.id => {
                        let end = offset + bytes.len();
                        if offset < lo {
                            let n = (lo - offset).min(bytes.len());
                            remaining.push(Dirty::Write {
                                id,
                                offset,
                                bytes: Arc::new(bytes[..n].to_vec()),
                            });
                        }
                        if end > hi {
                            let start = hi.max(offset);
                            remaining.push(Dirty::Write {
                                id,
                                offset: start,
                                bytes: Arc::new(bytes[start - offset..].to_vec()),
                            });
                        }
                    }
                    Dirty::Resize { id, .. } if id == self.id => {}
                    other => remaining.push(other),
                }
            }
            s.dirty = remaining;
            let end = at as usize + prefix.len();
            let Node::File(b) = s.durable.nodes.get_mut(&self.id).unwrap() else {
                unreachable!()
            };
            let b = Arc::make_mut(b);
            b.resize(b.len().max(end), 0);
            b[at as usize..end].copy_from_slice(prefix);
        }
        s.record(Op::TornWrite, &self.path);
        Ok(())
    }
}
