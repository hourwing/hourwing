// SPDX-License-Identifier: Apache-2.0
//! Read-only discovery is shared with startup. No deletion, truncation or
//! publication is allowed until the manifest, active segment and reserved
//! namespace have all been checked.

use super::*;

#[derive(Clone, Copy, PartialEq, Eq)]
enum Mode {
    Inspect,
    Start { enrolled: bool },
}

struct Loaded<T> {
    state: CpStoreInner,
    active: Option<Segment<T>>,
    exists: bool,
    tail: bool,
    obsolete: Option<PathBuf>,
    intent: Option<PathBuf>,
}

fn file_stat(fs: &impl Fs, path: &Path, mode: Mode) -> io::Result<hourwing_faultfs::Metadata> {
    let stat = fs.metadata(path)?;
    if stat.is_dir {
        return Err(invalid("expected a regular Raft file"));
    }
    // Offline inspection is local. RealFs already rejects symlinks. Match
    // the backup walk's single-link requirement before opening the inode.
    #[cfg(unix)]
    if mode == Mode::Inspect {
        use std::os::unix::fs::MetadataExt;
        let native = std::fs::symlink_metadata(path)?;
        if !native.is_file() || native.nlink() != 1 || native.ino() != stat.inode {
            return Err(invalid("linked or replaced Raft file"));
        }
    }
    Ok(stat)
}

fn read_file(fs: &impl Fs, path: &Path) -> io::Result<Vec<u8>> {
    let size = fs.metadata(path)?.len;
    let file = fs.open(path, Open::READ)?;
    read_bytes(&file, 0, size)
}

fn decode_image(bytes: &[u8], versions: VersionRange) -> io::Result<CpStoreInner> {
    let version = upgrade::probe_cluster_version(bytes)?;
    if !versions.contains(version) {
        return Err(io::Error::new(io::ErrorKind::Unsupported, format!(
            "raft-state.json is at cluster version {version}, and this build runs cluster versions {versions}; start a build that runs cluster version {version}"
        )));
    }
    serde_json::from_slice(bytes).map_err(|e| {
        invalid(format!(
            "load raft-state.json, which may hold entries of a newer build: {e}"
        ))
    })
}

fn validate(state: &CpStoreInner, versions: VersionRange) -> io::Result<()> {
    let mut previous = state.last_purged_log_id.map(|id| id.index);
    for (&index, entry) in &state.log {
        if index != entry.log_id.index || previous.is_some_and(|n| n.checked_add(1) != Some(index))
        {
            return Err(invalid("non-contiguous Raft log"));
        }
        previous = Some(index);
    }
    if let Some((meta, image)) = &state.current_snapshot {
        let snapshot: PersistedSnapshotImage = serde_json::from_slice(image)?;
        if snapshot.meta != *meta
            || !versions.contains(snapshot.catalog.cluster_version)
            || snapshot.catalog.cluster_version > state.catalog.cluster_version
        {
            return Err(invalid("invalid Raft snapshot metadata or version"));
        }
    }
    Ok(())
}

fn replay_active<F: Fs>(
    fs: &F,
    segment: &mut Segment<F::File>,
    initial: hourwing_faultfs::Metadata,
    mode: Mode,
    versions: VersionRange,
    state: &mut CpStoreInner,
) -> io::Result<bool> {
    if segment.inode != initial.inode {
        return Err(invalid("Raft WAL replaced while opening"));
    }
    let store = CpRaftStore::with_versions(versions);
    let checkpoint_version = state.catalog.cluster_version;
    let mut replay_to = |end| {
        segment
            .cursor
            .replay(&segment.file, end, &store, state)
            .map_err(|e| {
                invalid(format!(
                    "Raft WAL generation {} at offset {}: {e}",
                    segment.generation, segment.cursor.offset
                ))
            })?;
        if state.catalog.cluster_version != checkpoint_version {
            return Err(invalid("Raft WAL crossed a cluster version boundary"));
        }
        if segment.cursor.offset != end && mode == Mode::Inspect {
            return Err(invalid("incomplete Raft WAL tail"));
        }
        Ok(segment.cursor.offset != end)
    };
    let tail = replay_to(initial.len)?;
    let cut = fs.metadata(&segment.path)?;
    if cut == initial {
        return Ok(tail);
    }
    if mode != Mode::Inspect || cut.inode != initial.inode || cut.len < initial.len {
        return Err(invalid("Raft WAL changed during recovery"));
    }
    // A live observer can overlap an append. Validate the additional range
    // exactly once through the sampled end, preserving the sequence and CRC
    // chain. Further appends follow that cut. Never follow a replaced file.
    replay_to(cut.len)?;
    let current = fs.metadata(&segment.path)?;
    if current.inode != cut.inode || current.len < cut.len {
        return Err(invalid("Raft WAL observation lost its prefix"));
    }
    Ok(false)
}

fn load<F: Fs>(
    fs: &F,
    path: &Path,
    versions: VersionRange,
    mode: Mode,
) -> io::Result<Loaded<F::File>> {
    let dir = directory(path)?;
    if !fs.metadata(dir)?.is_dir {
        return Err(invalid("expected a Raft node directory"));
    }
    let name = match file_stat(fs, path, mode) {
        Ok(meta) => Some(meta),
        Err(e)
            if mode == (Mode::Start { enrolled: false }) && e.kind() == io::ErrorKind::NotFound =>
        {
            None
        }
        Err(e) => return Err(e),
    };
    let mut active = None;
    let mut previous_id = None;
    let mut tail = false;
    let state = if name.is_some() {
        let bytes = read_file(fs, path)?;
        let keys: BTreeMap<String, serde::de::IgnoredAny> = serde_json::from_slice(&bytes)?;
        if keys.contains_key("hourwing_raft_wal") {
            let manifest = Manifest::decode(&bytes)?;
            let header = manifest.header(&bytes);
            previous_id = manifest.previous_id;
            let segment = segment_path(path, manifest.generation)?;
            let stat = file_stat(fs, &segment, mode)?;
            let file = fs.open(
                &segment,
                if mode == Mode::Inspect {
                    Open::READ
                } else {
                    Open::RW
                },
            )?;
            let mut actual = [0; HEADER];
            read_exact_at(&file, &mut actual, 0)?;
            if actual != header {
                return Err(invalid(
                    "Raft WAL generation or checkpoint checksum mismatch",
                ));
            }
            let mut segment = Segment::new(file, segment, &manifest, &header)?;
            let mut state = decode_image(manifest.checkpoint.as_bytes(), versions)?;
            tail = replay_active(fs, &mut segment, stat, mode, versions, &mut state)?;
            active = Some(segment);
            state
        } else {
            decode_image(&bytes, versions)?
        }
    } else {
        CpStoreInner::default()
    };
    validate(&state, versions)?;

    let (obsolete, intent) = leftovers(fs, path, mode, active.as_ref(), previous_id, &state)?;
    if let Some(meta) = &name {
        if fs.metadata(path)? != *meta {
            return Err(invalid("Raft manifest changed during recovery"));
        }
    }
    Ok(Loaded {
        state,
        active,
        exists: name.is_some(),
        tail,
        obsolete,
        intent,
    })
}

// The only possible extra segment is the immediate predecessor (after
// publication), or an empty successor with its durable intent (before it).
fn leftovers<F: Fs>(
    fs: &F,
    path: &Path,
    mode: Mode,
    active: Option<&Segment<F::File>>,
    previous_id: Option<u64>,
    state: &CpStoreInner,
) -> io::Result<(Option<PathBuf>, Option<PathBuf>)> {
    let prefix = segment_prefix(path)?;
    let generation = active.map_or(0, |segment| segment.generation);
    let mut intent = None;
    let mut extra = None;
    let temp = path.with_extension("tmp");
    for entry in fs.read_dir(directory(path)?)? {
        let Some(name) = entry.path.file_name() else {
            continue;
        };
        if Some(name) == path.file_name() {
            continue;
        }
        if Some(name) == temp.file_name() {
            file_stat(fs, &temp, mode)?;
            intent = Some(temp.clone());
            continue;
        }
        let bytes = name.as_encoded_bytes();
        if !bytes.starts_with(prefix.as_bytes()) {
            let lower = bytes.to_ascii_lowercase();
            if prefix == "raft-wal-"
                && (lower.starts_with(b"raft-wal") || lower.starts_with(b"raft-state."))
            {
                return Err(invalid("unknown Raft state file"));
            }
            continue;
        }
        let n = name
            .to_str()
            .and_then(|s| s.strip_prefix(&prefix))
            .and_then(|s| s.strip_suffix(".log"))
            .and_then(|s| s.parse::<u64>().ok())
            .ok_or_else(|| invalid("unknown Raft WAL file"))?;
        let known = segment_path(path, n)?;
        if n == 0 || known.file_name() != Some(name) {
            return Err(invalid("invalid Raft WAL filename"));
        }
        if n == generation {
            continue;
        }
        if extra.replace((n, known)).is_some() {
            return Err(invalid("unexpected extra Raft WAL generations"));
        }
    }
    if mode == Mode::Inspect && generation == 0 && (intent.is_some() || extra.is_some()) {
        return Err(invalid("mixed legacy and WAL state"));
    }
    let Some((n, segment)) = extra else {
        return Ok((None, intent));
    };
    let size = file_stat(fs, &segment, mode)?.len;
    let file = fs.open(&segment, Open::READ)?;
    if n.checked_add(1) == Some(generation) && intent.is_none() {
        let mut header = [0; HEADER];
        read_exact_at(&file, &mut header, 0)?;
        if &header[..8] != b"HWCPW001"
            || header[8..16] != n.to_le_bytes()
            || previous_id.is_none_or(|id| header[16..24] != id.to_le_bytes())
            || header[28..] != crc32c(&header[..28]).to_le_bytes()
        {
            return Err(invalid("unrelated retired Raft WAL segment"));
        }
    } else {
        let temp = intent
            .as_ref()
            .ok_or_else(|| invalid("Raft WAL without matching intent"))?;
        let bytes = read_file(fs, temp)?;
        let pending = Manifest::decode(&bytes)?;
        if generation.checked_add(1) != Some(n)
            || pending.generation != n
            || pending.previous_id != active.map(|s| s.id)
            || size > HEADER as u64
            || (mode == Mode::Inspect && size != HEADER as u64)
            || read_bytes(&file, 0, size)? != pending.header(&bytes)[..size as usize]
            || (generation == 0 && pending.checkpoint != serde_json::to_string(state)?)
        {
            return Err(invalid("invalid pending Raft WAL generation"));
        }
    }
    Ok((Some(segment), intent))
}

pub(super) fn inspect(
    fs: &impl Fs,
    path: &Path,
    versions: VersionRange,
) -> io::Result<CpStoreInner> {
    Ok(load(fs, path, versions, Mode::Inspect)?.state)
}

pub(super) fn open<F: Fs>(
    fs: &F,
    path: &Path,
    enrolled: bool,
    versions: VersionRange,
) -> io::Result<(Option<Segment<F::File>>, CpStoreInner)> {
    let loaded = load(fs, path, versions, Mode::Start { enrolled })?;
    let dir = directory(path)?;
    if let Some(ref segment) = loaded.active {
        if loaded.tail {
            segment.file.set_len(segment.cursor.offset)?;
        }
        // Even complete records may have been visible before a process crash
        // without a completed sync. Stabilize them before publishing a voter.
        segment.file.sync_all()?;
    }
    if loaded.exists {
        protocol::stabilize_manifest(fs, path)?;
    } else {
        fs.sync_dir(dir)?;
    }
    // When aborting preparation, keep the evidence until the unpublished
    // successor is durably gone. A second crash can repeat this cleanup.
    for stale in [loaded.obsolete, loaded.intent].into_iter().flatten() {
        fs.unlink(&stale)?;
        fs.sync_dir(dir)?;
    }
    Ok((loaded.active, loaded.state))
}
