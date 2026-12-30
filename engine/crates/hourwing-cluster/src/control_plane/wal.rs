// SPDX-License-Identifier: Apache-2.0
//! One checkpoint and one append-only segment per generation. The checkpoint is
//! inside the atomic raft-state.json manifest, without the legacy top-level
//! catalog. A pre-WAL executable therefore refuses it even before the first
//! append. No record in a generation depends on a retired file.

mod frame;
#[cfg(test)]
mod observation;
mod recovery;

use super::*;
use crc32c::crc32c;
use frame::Cursor;
use hourwing_faultfs::{protocol, read_exact_at, write_all_at, File, Fs, Open, RealFs};
use std::path::{Path, PathBuf};

const MANIFEST: &str = "raft-state.json";
const FORMAT: u32 = 1;
const HEADER: usize = 32;

// Independent of OpenRaft's 16-log snapshot schedule. Bound replay work in
// transactions as well as bytes, with a floor against repeated large batches.
const MAX_RECORDS: u64 = 1024;
const TARGET_BYTES: u64 = 16 * 1024 * 1024;
const MIN_RECORDS: u64 = 64;

fn invalid(message: impl Into<String>) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, message.into())
}

fn directory(path: &Path) -> io::Result<&Path> {
    let dir = path
        .parent()
        .ok_or_else(|| invalid("missing Raft parent"))?;
    Ok(if dir.as_os_str().is_empty() {
        Path::new(".")
    } else {
        dir
    })
}

fn segment_prefix(path: &Path) -> io::Result<String> {
    if path.file_name().is_some_and(|name| name == MANIFEST) {
        return Ok("raft-wal-".into());
    }
    // Socket fixtures can place several independently named voters in a
    // single directory. The public inspection API only accepts MANIFEST.
    #[cfg(test)]
    if let Some(stem) = path.file_stem().and_then(|name| name.to_str()) {
        return Ok(format!("{stem}-wal-"));
    }
    Err(invalid("expected raft-state.json"))
}

fn segment_path(path: &Path, generation: u64) -> io::Result<PathBuf> {
    Ok(path.with_file_name(format!("{}{generation:020}.log", segment_prefix(path)?)))
}

fn read_bytes(file: &impl File, offset: u64, len: u64) -> io::Result<Vec<u8>> {
    let size = usize::try_from(len).map_err(|_| invalid("Raft file too large"))?;
    let mut data = Vec::new();
    data.try_reserve_exact(size).map_err(io::Error::other)?;
    data.resize(size, 0);
    read_exact_at(file, &mut data, offset)?;
    Ok(data)
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Manifest {
    hourwing_raft_wal: u32,
    generation: u64,
    segment_id: u64,
    previous_id: Option<u64>,
    checkpoint: String,
}

impl Manifest {
    fn decode(bytes: &[u8]) -> io::Result<Self> {
        let manifest: Self = serde_json::from_slice(bytes)?;
        if manifest.hourwing_raft_wal != FORMAT {
            return Err(invalid("unsupported Raft WAL version"));
        }
        if manifest.generation == 0 || (manifest.generation > 1) != manifest.previous_id.is_some() {
            return Err(invalid("invalid Raft WAL generation"));
        }
        Ok(manifest)
    }

    // The active segment checksums the exact bytes of its manifest. The
    // random ID also separates voters with identical initial state and offsets.
    fn header(&self, bytes: &[u8]) -> [u8; HEADER] {
        let mut header = [0; HEADER];
        header[..8].copy_from_slice(b"HWCPW001");
        header[8..16].copy_from_slice(&self.generation.to_le_bytes());
        header[16..24].copy_from_slice(&self.segment_id.to_le_bytes());
        header[24..28].copy_from_slice(&crc32c(bytes).to_le_bytes());
        let checksum = crc32c(&header[..28]);
        header[28..].copy_from_slice(&checksum.to_le_bytes());
        header
    }
}

struct Segment<F> {
    path: PathBuf,
    file: F,
    generation: u64,
    id: u64,
    inode: u64,
    cursor: Cursor,
}

impl<F: File> Segment<F> {
    fn new(file: F, path: PathBuf, manifest: &Manifest, header: &[u8; HEADER]) -> io::Result<Self> {
        Ok(Self {
            inode: file.metadata()?.inode,
            file,
            path,
            generation: manifest.generation,
            id: manifest.segment_id,
            cursor: Cursor::new(header),
        })
    }
}

pub(super) struct Wal<F: Fs> {
    fs: F,
    path: PathBuf,
    active: Segment<F::File>,
    cluster_version: u16,
}

impl<F: Fs> Wal<F> {
    pub(super) fn open(
        fs: F,
        path: PathBuf,
        enrolled: bool,
        versions: VersionRange,
    ) -> io::Result<(Self, CpStoreInner)> {
        let (active, state) = recovery::open(&fs, &path, enrolled, versions)?;
        let active = match active {
            Some(active) => active,
            None => Self::checkpoint(&fs, &path, None, &state, None)?,
        };
        let cluster_version = state.catalog.cluster_version;
        Ok((
            Self {
                fs,
                path,
                active,
                cluster_version,
            },
            state,
        ))
    }

    fn checkpoint(
        fs: &F,
        path: &Path,
        previous: Option<&Segment<F::File>>,
        state: &CpStoreInner,
        mut timing: Option<&mut socket::ImageTiming<'_>>,
    ) -> io::Result<Segment<F::File>> {
        let generation = previous
            .map_or(0, |s| s.generation)
            .checked_add(1)
            .ok_or_else(|| invalid("Raft WAL generation overflow"))?;
        let manifest = Manifest {
            hourwing_raft_wal: FORMAT,
            generation,
            segment_id: rand::random(),
            previous_id: previous.map(|s| s.id),
            checkpoint: serde_json::to_string(state)?,
        };
        let bytes = serde_json::to_vec(&manifest)?;
        let header = manifest.header(&bytes);
        let tmp = path.with_extension("tmp");
        let dir = directory(path)?;
        let next = segment_path(path, generation)?;
        if let Some(t) = timing.as_deref_mut() {
            t.checkpoint = true;
        }
        // This durable intent precedes even creation of the new segment. An
        // interrupted migration is distinguishable from a legacy file placed
        // over an activated node, which has no such intent.
        let intent = fs.open(&tmp, Open::NEW)?;
        write_all_at(&intent, &bytes, 0)?;
        barrier(&mut timing, false, || intent.sync_all())?;
        barrier(&mut timing, true, || fs.sync_dir(dir))?;

        let file = fs.open(&next, Open::NEW)?;
        write_all_at(&file, &header, 0)?;
        barrier(&mut timing, false, || file.sync_all())?;
        barrier(&mut timing, true, || fs.sync_dir(dir))?;
        let segment = Segment::new(file, next, &manifest, &header)?;
        fs.rename(&tmp, path)?;
        barrier(&mut timing, true, || fs.sync_dir(dir))?;
        if let Some(old) = previous {
            fs.unlink(&old.path)?;
            barrier(&mut timing, true, || fs.sync_dir(dir))?;
        }
        Ok(segment)
    }

    pub(super) fn persist(
        &mut self,
        record: &Record,
        state: &CpStoreInner,
        mut timing: Option<&mut socket::ImageTiming<'_>>,
    ) -> io::Result<()> {
        let segment = &mut self.active;
        let cursor = segment.cursor;
        let on_disk = self.fs.metadata(&segment.path)?;
        if on_disk.inode != segment.inode || on_disk.len != cursor.offset {
            return Err(invalid("active Raft WAL replaced or resized"));
        }
        // A version raise must also be visible to the pre-decode version
        // probe. It is the only semantic reason to checkpoint early.
        if cursor.records >= MAX_RECORDS
            || (cursor.records >= MIN_RECORDS && cursor.offset >= TARGET_BYTES)
            || state.catalog.cluster_version != self.cluster_version
        {
            self.active = Self::checkpoint(&self.fs, &self.path, Some(segment), state, timing)?;
            self.cluster_version = state.catalog.cluster_version;
        } else {
            let (bytes, next) = cursor.encode(record)?;
            write_all_at(&segment.file, &bytes, cursor.offset)?;
            barrier(&mut timing, false, || segment.file.sync_all())?;
            segment.cursor = next;
        }
        Ok(())
    }
}

fn barrier(
    timing: &mut Option<&mut socket::ImageTiming<'_>>,
    directory: bool,
    sync: impl FnOnce() -> io::Result<()>,
) -> io::Result<()> {
    let Some(timing) = timing else { return sync() };
    let started = Instant::now();
    let result = sync();
    let slot = if directory {
        &mut timing.dir_sync_us
    } else {
        &mut timing.file_sync_us
    };
    *slot.get_or_insert(0) += started.elapsed().as_micros() as u64;
    result
}

/// Reads a stopped node's `raft-state.json` as one logical V2 voter image.
/// Validates the entire active generation without migrating, syncing, repairing
/// or truncating anything. During a live append, the result covers a sampled
/// complete prefix, possibly before its sync. A torn frame or concurrent
/// generation switch can cause an error. This is neither proof of durability
/// nor an online backup cut. Keep the node directory stable for verification.
pub fn read_raft_state_image(path: &Path) -> Result<Vec<u8>, String> {
    inspect(path).and_then(|state| serde_json::to_vec(&state).map_err(|e| e.to_string()))
}

/// Live test observation only. A complete visible frame need not be synced.
#[cfg(debug_assertions)]
pub fn read_live_raft_state_image_for_test(
    path: &Path,
    next_sample: impl FnOnce(),
) -> Result<Vec<u8>, String> {
    if path.file_name().is_none_or(|name| name != MANIFEST) {
        return Err("expected raft-state.json".into());
    }
    let state = recovery::inspect_live(&RealFs::default(), path, cluster_versions(), next_sample)
        .map_err(|e| format!("read raft-state.json: {e}"))?;
    serde_json::to_vec(&state).map_err(|e| e.to_string())
}

pub(super) fn inspect(path: &Path) -> Result<CpStoreInner, String> {
    if path.file_name().is_none_or(|name| name != MANIFEST) {
        return Err("expected raft-state.json".into());
    }
    recovery::inspect(&RealFs::default(), path, cluster_versions())
        .map_err(|e| format!("read raft-state.json: {e}"))
}

#[cfg(test)]
mod tests;
