use super::disk::{check_directory, check_file, io, read_bounded};
use super::journal::JournalState;
use super::*;
use hourwing_faultfs::{
    protocol::{atomic_replace, ensure_dir_durable},
    File as _, Fs, Open,
};
use std::{borrow::Cow, fs, io::ErrorKind};

pub(super) const STATE: &str = "cluster-v1.json";
pub(super) const STATE_TMP: &str = "cluster-v1.tmp";
pub(super) const DIR: &str = "cluster-log-v2";
const SEGMENT_TMP: &str = "segment.tmp";
pub(super) const SEGMENT_COMMITS: usize = 64;
const MAX_LEGACY_COMMITS: usize = 1024;
const MAX_LEGACY_BYTES: usize = 16 << 20;
const MAX_LOG_FILE_BYTES: usize = 1 << 20;
const STATE_DOMAIN: &[u8] = b"hourwing-cluster-state-v2";
const SEGMENT_DOMAIN: &[u8] = b"hourwing-cluster-segment-v2";

#[derive(Clone, Copy, Default, Eq, PartialEq)]
pub(super) struct Seal {
    through: usize,
    digest: Digest,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Snapshot<'a> {
    format: u64,
    config: ClusterConfig,
    epoch: u64,
    commits: Cow<'a, [CommitRecord]>,
    pending: Option<Intent>,
    fence: Option<Fence>,
    #[serde(skip_serializing_if = "Option::is_none")]
    sealed_through: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    sealed_digest: Option<Digest>,
    #[serde(skip_serializing_if = "Option::is_none")]
    state_digest: Option<Digest>,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Segment<'a> {
    format: u64,
    layout: Digest,
    member: Member,
    start_sequence: u64,
    previous_segment: Digest,
    commits: Cow<'a, [CommitRecord]>,
}

fn segment_name(start: u64) -> String {
    format!("{start:020}.json")
}

pub(super) fn read(fs: &RealFs, root: &Path, config: ClusterConfig) -> Result<Journal> {
    let path = root.join(STATE);
    check_file(&path)?;
    let active = fs
        .open(&path, Open::READ)
        .map_err(io("open cluster journal"))?;
    let bytes = read_bounded(&active, MAX_LEGACY_BYTES)?;
    let mut snapshot: Snapshot<'_> = serde_json::from_slice(&bytes)
        .map_err(|e| ClusterError::corrupt(format!("invalid cluster journal: {e}")))?;
    if snapshot.config != config {
        return Err(ClusterError::corrupt(
            "cluster journal configuration mismatch",
        ));
    }
    let seal = match (
        snapshot.format,
        snapshot.sealed_through,
        snapshot.sealed_digest,
        snapshot.state_digest.take(),
    ) {
        (1, None, None, None) if snapshot.commits.len() <= MAX_LEGACY_COMMITS => Seal::default(),
        (2, Some(through), Some(digest), Some(checksum))
            if bytes.len() <= MAX_LOG_FILE_BYTES && snapshot.commits.len() <= SEGMENT_COMMITS =>
        {
            let through = usize::try_from(through)
                .ok()
                .filter(|n| {
                    *n != 0
                        && n % SEGMENT_COMMITS == 0
                        && n.checked_add(snapshot.commits.len()).is_some()
                })
                .ok_or_else(|| ClusterError::corrupt("invalid sealed cluster sequence"))?;
            let unsigned = serde_json::to_vec(&snapshot).expect("fixed cluster journal structure");
            if hash(STATE_DOMAIN, &[&unsigned]) != checksum {
                return Err(ClusterError::corrupt(
                    "cluster journal state digest mismatch",
                ));
            }
            Seal { through, digest }
        }
        _ => {
            return Err(ClusterError::corrupt(
                "invalid cluster journal format or size",
            ))
        }
    };

    let directory = root.join(DIR);
    if seal.through != 0 {
        check_directory(&directory)?;
    }
    let mut previous_segment = GENESIS;
    let blocks = (0..seal.through).step_by(SEGMENT_COMMITS).map(|offset| {
        let start = offset as u64 + 1;
        let (_, bytes) = read_segment_file(fs, &directory.join(segment_name(start)))?;
        let segment: Segment<'_> = serde_json::from_slice(&bytes)
            .map_err(|e| ClusterError::corrupt(format!("invalid cluster log segment: {e}")))?;
        if segment.format != 2
            || segment.layout != config.layout()
            || segment.member != config.member
            || segment.start_sequence != start
            || segment.previous_segment != previous_segment
            || segment.commits.len() != SEGMENT_COMMITS
        {
            return Err(ClusterError::corrupt(
                "cluster log segment identity or order mismatch",
            ));
        }
        previous_segment = hash(SEGMENT_DOMAIN, &[&bytes]);
        if offset + SEGMENT_COMMITS == seal.through && previous_segment != seal.digest {
            return Err(ClusterError::corrupt("sealed cluster log digest mismatch"));
        }
        Ok(segment.commits.into_owned())
    });
    let state = JournalState {
        epoch: snapshot.epoch,
        pending: snapshot.pending,
        fence: snapshot.fence,
    };
    let journal = Journal::replay(
        config,
        state,
        seal,
        blocks.chain(std::iter::once(Ok(snapshot.commits.into_owned()))),
    )?;

    // The active inode may have been replaced while we read. Its referenced segment
    // names were already synced before it could become visible and never change.
    active
        .sync_all()
        .map_err(io("stabilize cluster journal contents"))?;
    fs.sync_dir(root)
        .map_err(io("stabilize cluster journal name"))?;
    Ok(journal)
}

fn read_segment_file<F: Fs>(fs: &F, path: &Path) -> Result<(F::File, Vec<u8>)> {
    check_file(path)?;
    let file = fs
        .open(path, Open::READ)
        .map_err(io("open cluster log segment"))?;
    let bytes = read_bounded(&file, MAX_LOG_FILE_BYTES)?;
    Ok((file, bytes))
}

fn segment_bytes(journal: &Journal, seal: Seal) -> Vec<u8> {
    let segment = Segment {
        format: 2,
        layout: journal.config.layout(),
        member: journal.config.member,
        start_sequence: seal.through as u64 + 1,
        previous_segment: seal.digest,
        commits: Cow::Borrowed(&journal.commits[seal.through..seal.through + SEGMENT_COMMITS]),
    };
    serde_json::to_vec(&segment).expect("fixed cluster log segment structure")
}

fn extend_seal(seal: &mut Seal, segment: &[u8]) {
    seal.through += SEGMENT_COMMITS;
    seal.digest = hash(SEGMENT_DOMAIN, &[segment]);
}

pub(super) fn prepare_directory(fs: &impl Fs, root: &Path) -> Result<()> {
    let directory = root.join(DIR);
    ensure_dir_durable(fs, &directory).map_err(io("create durable cluster log directory"))?;
    check_directory(&directory)
}

pub(super) fn publish(
    fs: &impl Fs,
    root: &Path,
    journal: &Journal,
    state: &JournalState,
    commit: Option<&CommitRecord>,
) -> Result<Seal> {
    let mut seal = journal.seal;
    // Only entries in the previous authoritative state can be sealed. Thus even
    // a fully written but unreferenced segment can never publish an intent.
    if journal.len() - seal.through >= SEGMENT_COMMITS {
        let directory = root.join(DIR);
        check_directory(&directory)?;
        while journal.len() - seal.through >= SEGMENT_COMMITS {
            let bytes = segment_bytes(journal, seal);
            if bytes.len() > MAX_LOG_FILE_BYTES {
                return Err(unavailable("cluster log segment exceeds its byte bound"));
            }
            let path = directory.join(segment_name(seal.through as u64 + 1));
            match fs::symlink_metadata(&path) {
                Err(error) if error.kind() == ErrorKind::NotFound => {
                    atomic_replace(fs, &directory.join(SEGMENT_TMP), &path, &bytes)
                        .map_err(io("seal cluster log segment"))?;
                }
                Err(error) => return Err(io("stat cluster log segment")(error)),
                Ok(_) => {
                    let (file, staged) = read_segment_file(fs, &path)?;
                    if staged != bytes {
                        return Err(ClusterError::corrupt(
                            "staged cluster log segment disagrees with the active state",
                        ));
                    }
                    file.sync_all()
                        .map_err(io("stabilize staged cluster log segment"))?;
                    fs.sync_dir(&directory)
                        .map_err(io("stabilize staged cluster log name"))?;
                }
            }
            extend_seal(&mut seal, &bytes);
        }
    }
    let mut commits = Cow::Borrowed(&journal.commits[seal.through..]);
    if let Some(commit) = commit {
        commits.to_mut().push(commit.clone());
    }
    let segmented = seal.through != 0;
    let mut snapshot = Snapshot {
        format: if segmented { 2 } else { 1 },
        config: journal.config,
        epoch: state.epoch,
        commits,
        pending: state.pending.clone(),
        fence: state.fence.clone(),
        sealed_through: segmented.then_some(seal.through as u64),
        sealed_digest: segmented.then_some(seal.digest),
        state_digest: None,
    };
    if segmented {
        let unsigned = serde_json::to_vec(&snapshot).expect("fixed cluster journal structure");
        snapshot.state_digest = Some(hash(STATE_DOMAIN, &[&unsigned]));
    }
    let bytes = serde_json::to_vec(&snapshot).expect("fixed cluster journal structure");
    if bytes.len() > MAX_LOG_FILE_BYTES {
        return Err(unavailable("active cluster journal exceeds its byte bound"));
    }
    atomic_replace(fs, &root.join(STATE_TMP), &root.join(STATE), &bytes)
        .map_err(io("publish cluster journal"))?;
    Ok(seal)
}

/// Under the member lock, check artifacts left by migration or rotation. A
/// published segment is either reachable from the active state, or an exact
/// duplicate of already committed records in the previous active state.
pub(super) fn check_staged(fs: &RealFs, root: &Path, journal: &Journal) -> Result<bool> {
    let directory = root.join(DIR);
    match fs::symlink_metadata(&directory) {
        Err(e) if e.kind() == ErrorKind::NotFound && journal.seal.through == 0 => return Ok(false),
        Err(e) => return Err(io("stat cluster log directory")(e)),
        Ok(meta) if meta.is_dir() => {}
        Ok(_) => return Err(ClusterError::corrupt("invalid cluster log directory")),
    }
    let mut staged = Vec::new();
    let mut temporary = false;
    for entry in fs
        .read_dir(&directory)
        .map_err(io("list cluster log directory"))?
    {
        let name = entry.path.file_name().expect("segment basename");
        if name == SEGMENT_TMP {
            check_file(&entry.path)?;
            temporary = true;
            continue;
        }
        let index = name
            .to_str()
            .and_then(|s| s.strip_suffix(".json"))
            .and_then(|s| s.parse::<u64>().ok())
            .filter(|&n| {
                n != 0 && (n - 1) % SEGMENT_COMMITS as u64 == 0 && name == segment_name(n).as_str()
            })
            .ok_or_else(|| ClusterError::corrupt("unexpected file in cluster log directory"))?;
        if index > journal.seal.through as u64 {
            staged.push((index, entry.path));
        }
    }
    staged.sort_unstable();
    let mut seal = journal.seal;
    for (start, path) in staged {
        if start != seal.through as u64 + 1 || journal.len() - seal.through < SEGMENT_COMMITS {
            return Err(ClusterError::corrupt(
                "unexpected staged cluster log segment",
            ));
        }
        let (_, bytes) = read_segment_file(fs, &path)?;
        if bytes != segment_bytes(journal, seal) {
            return Err(ClusterError::corrupt(
                "staged cluster log segment disagrees with the active state",
            ));
        }
        extend_seal(&mut seal, &bytes);
    }
    if temporary && journal.len() - seal.through < SEGMENT_COMMITS {
        return Err(ClusterError::corrupt(
            "unexpected cluster log segment temporary file",
        ));
    }
    Ok(temporary)
}

pub(super) fn clean_staged_temp(fs: &RealFs, root: &Path) -> Result<()> {
    let directory = root.join(DIR);
    fs.unlink(&directory.join(SEGMENT_TMP))
        .map_err(io("remove interrupted cluster log segment"))?;
    fs.sync_dir(&directory)
        .map_err(io("stabilize cluster log segment cleanup"))
}

#[cfg(test)]
#[path = "log_tests.rs"]
mod tests;
