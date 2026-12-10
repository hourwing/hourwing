use super::{
    disk, fingerprint, ClusterError, Journal, Member, RawWrite, Result, WritePlan, MAX_RAW_BYTES,
};
use hourwing_faultfs::{write_all_at, File, Fs, Open, RealFs};
use std::ffi::OsStr;
use std::fs::{self, Metadata};
use std::io::{ErrorKind, Read};
use std::os::unix::fs::MetadataExt;
use std::path::{Path, PathBuf};
use zstd::zstd_safe;

const ZSTD_MAGIC: [u8; 4] = [0x28, 0xb5, 0x2f, 0xfd];
const WINDOW_LOG_MAX: u32 = MAX_RAW_BYTES.ilog2();
const WINDOW_DESCRIPTOR_MAX: u8 = ((WINDOW_LOG_MAX - 10) << 3) as u8;
const COMPRESSED_SUFFIX: &str = ".pb.zst";
const STAGED_SUFFIX: &str = ".pb.zst.tmp";

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum RawName {
    Loose(u64),
    Compressed(u64),
    Staged(u64),
    WriteTemp,
}

pub(super) fn parse_name(name: &OsStr) -> Option<RawName> {
    let name = name.to_str()?;
    if name == disk::RAW_TMP {
        return Some(RawName::WriteTemp);
    }
    let sequence = |stem: &str| {
        if stem.len() != 20 || !stem.bytes().all(|byte| byte.is_ascii_digit()) {
            return None;
        }
        stem.parse::<u64>().ok().filter(|&sequence| sequence != 0)
    };
    if let Some(stem) = name.strip_suffix(STAGED_SUFFIX) {
        return sequence(stem).map(RawName::Staged);
    }
    if let Some(stem) = name.strip_suffix(COMPRESSED_SUFFIX) {
        return sequence(stem).map(RawName::Compressed);
    }
    sequence(name.strip_suffix(".pb")?).map(RawName::Loose)
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) struct FileSize {
    pub len: u64,
    pub allocated: u64,
}

impl From<&Metadata> for FileSize {
    fn from(meta: &Metadata) -> Self {
        Self {
            len: meta.len(),
            allocated: meta.blocks() * 512,
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) struct RawSizes {
    pub loose: Option<FileSize>,
    pub compressed: Option<FileSize>,
    loose_links: Option<u64>,
}

/// Sizes of the published representations. Use `disk::read_raw` to verify contents.
pub(super) fn sizes(root: &Path, sequence: u64) -> Result<RawSizes> {
    let paths = Paths::new(&RealFs::default(), root, sequence)?;
    let loose = stat_regular(&paths.loose)?;
    Ok(RawSizes {
        loose: loose.as_ref().map(FileSize::from),
        compressed: stat_regular(&paths.compressed)?
            .as_ref()
            .map(FileSize::from),
        loose_links: loose.as_ref().map(MetadataExt::nlink),
    })
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum CompactOutcome {
    Ineligible,
    NoSavings,
    AlreadyCompressed,
    Compacted {
        loose: FileSize,
        compressed: FileSize,
    },
}

struct Paths {
    dir: PathBuf,
    loose: PathBuf,
    compressed: PathBuf,
    staged: PathBuf,
}

impl Paths {
    fn new(fs: &impl Fs, root: &Path, sequence: u64) -> Result<Self> {
        if sequence == 0 {
            return Err(ClusterError::corrupt("invalid raw archive sequence"));
        }
        let dir = root.join(disk::RAW);
        for path in [root, dir.as_path()] {
            if !fs
                .metadata(path)
                .map_err(disk::io("stat cluster raw directory"))?
                .is_dir
            {
                return Err(ClusterError::corrupt("expected a cluster raw directory"));
            }
        }
        Ok(Self {
            loose: dir.join(disk::raw_name(sequence)),
            compressed: dir.join(format!("{sequence:020}{COMPRESSED_SUFFIX}")),
            staged: dir.join(format!("{sequence:020}{STAGED_SUFFIX}")),
            dir,
        })
    }
}

fn stat_regular(path: &Path) -> Result<Option<Metadata>> {
    match fs::symlink_metadata(path) {
        Ok(meta) if meta.is_file() => Ok(Some(meta)),
        Ok(_) => Err(ClusterError::corrupt("expected a regular raw archive file")),
        Err(error) if error.kind() == ErrorKind::NotFound => Ok(None),
        Err(error) => Err(disk::io("stat raw archive file")(error)),
    }
}

fn open_regular<F: Fs>(fs: &F, path: &Path) -> Result<Option<F::File>> {
    // RealFs metadata rejects special files without opening them. Its subsequent
    // open also checks the file type and uses O_NOFOLLOW.
    match fs.metadata(path) {
        Ok(meta) if !meta.is_dir => fs
            .open(path, Open::READ)
            .map(Some)
            .map_err(disk::io("open immutable cluster request")),
        Ok(_) => Err(ClusterError::corrupt("expected a regular raw archive file")),
        Err(error) if error.kind() == ErrorKind::NotFound => Ok(None),
        Err(error) if error.raw_os_error() == Some(libc::EINVAL) => {
            Err(ClusterError::corrupt("expected a regular raw archive file"))
        }
        Err(error) => Err(disk::io("stat immutable cluster request")(error)),
    }
}

fn check_payload(plan: &WritePlan, payload: &[u8]) -> Result<()> {
    if payload.len() != plan.raw_len || fingerprint(plan.protocol, payload) != plan.digest {
        return Err(ClusterError::corrupt(
            "archived cluster request length or digest mismatch",
        ));
    }
    Ok(())
}

fn decode(file: &impl File, plan: &WritePlan) -> Result<Vec<u8>> {
    let encoded = disk::read_bounded(file, MAX_RAW_BYTES)?;
    let invalid = || ClusterError::corrupt("invalid compressed cluster request");
    if !encoded.starts_with(&ZSTD_MAGIC)
        || zstd_safe::find_frame_compressed_size(&encoded) != Ok(encoded.len())
        || zstd_safe::get_frame_content_size(&encoded).ok() != Some(Some(plan.raw_len as u64))
    {
        return Err(invalid());
    }
    // Single-segment frames use the checked content size as their window. For
    // other frames, bound the window descriptor (exponent and mantissa) explicitly.
    // zstd's streaming decoder can bypass its window limit on the one-shot path.
    if encoded[4] & 0x20 == 0 && encoded[5] > WINDOW_DESCRIPTOR_MAX {
        return Err(invalid());
    }
    let mut decoder = zstd::stream::read::Decoder::with_buffer(encoded.as_slice())
        .map_err(|_| invalid())?
        .single_frame();
    decoder
        .window_log_max(WINDOW_LOG_MAX)
        .map_err(|_| invalid())?;
    let mut payload = vec![0; plan.raw_len];
    decoder.read_exact(&mut payload).map_err(|_| invalid())?;
    if decoder.read(&mut [0]).map_err(|_| invalid())? != 0 {
        return Err(invalid());
    }
    check_payload(plan, &payload)?;
    Ok(payload)
}

struct Verified<F> {
    file: F,
    payload: Vec<u8>,
}

struct Representations<F> {
    loose: Option<Verified<F>>,
    compressed: Option<Verified<F>>,
}

fn read_pair<F: Fs>(fs: &F, paths: &Paths, plan: &WritePlan) -> Result<Representations<F::File>> {
    if plan.raw_len > MAX_RAW_BYTES {
        return Err(ClusterError::corrupt("oversized cluster raw request plan"));
    }
    let loose = if let Some(file) = open_regular(fs, &paths.loose)? {
        let payload = disk::read_bounded(&file, plan.raw_len)?;
        check_payload(plan, &payload)?;
        Some(Verified { file, payload })
    } else {
        None
    };
    let compressed = if let Some(file) = open_regular(fs, &paths.compressed)? {
        let payload = decode(&file, plan)?;
        Some(Verified { file, payload })
    } else {
        None
    };
    match (&loose, &compressed) {
        (None, None) => return Err(ClusterError::corrupt("missing archived cluster request")),
        (Some(loose), Some(compressed)) if loose.payload != compressed.payload => {
            return Err(ClusterError::corrupt(
                "raw archive representations disagree",
            ));
        }
        _ => {}
    }
    Ok(Representations { loose, compressed })
}

pub(super) fn read_raw(fs: &RealFs, root: &Path, plan: &WritePlan) -> Result<RawWrite> {
    let paths = Paths::new(fs, root, plan.sequence)?;
    let copies = read_pair(fs, &paths, plan)?;
    for copy in copies.loose.iter().chain(&copies.compressed) {
        copy.file
            .sync_all()
            .map_err(disk::io("stabilize immutable cluster request"))?;
    }
    let verified = copies
        .loose
        .or(copies.compressed)
        .expect("verified archive copy");
    Ok(RawWrite {
        protocol: plan.protocol,
        payload: verified.payload.into(),
    })
}

/// The stopped member's exclusive root LOCK must cover the journal read and this call.
/// The journal must be the verified, durable journal for this root.
pub(super) fn compact(
    fs: &RealFs,
    root: &Path,
    journal: &Journal,
    plan: &WritePlan,
) -> Result<CompactOutcome> {
    if !journal
        .committed(plan.sequence)
        .is_some_and(|record| record.plan == *plan && record.local(journal.config.member).is_some())
    {
        return Ok(CompactOutcome::Ineligible);
    }
    compact_raw(fs, root, plan)
}

/// The exclusive member LOCK must cover the journal and verified projection
/// progress reads. `root` is C's history projection, and `through_sequence`
/// is its durable installed prefix.
pub(super) fn compact_history(
    fs: &RealFs,
    root: &Path,
    journal: &Journal,
    plan: &WritePlan,
    through_sequence: u64,
) -> Result<CompactOutcome> {
    if journal.config.member != Member::C
        || plan.epoch != 1
        || plan.sequence > through_sequence
        || journal
            .fence
            .as_ref()
            .is_none_or(|fence| plan.sequence > fence.sequence)
        || journal
            .committed(plan.sequence)
            .is_none_or(|record| record.plan != *plan)
    {
        return Ok(CompactOutcome::Ineligible);
    }
    compact_raw(fs, root, plan)
}

fn compact_raw(fs: &impl Fs, root: &Path, plan: &WritePlan) -> Result<CompactOutcome> {
    let paths = Paths::new(fs, root, plan.sequence)?;
    let copies = read_pair(fs, &paths, plan)?;
    let Some(loose) = copies.loose else {
        copies
            .compressed
            .expect("verified compressed archive copy")
            .file
            .sync_all()
            .map_err(disk::io("stabilize compressed cluster request"))?;
        sync_archive(fs, &paths)?;
        return Ok(CompactOutcome::AlreadyCompressed);
    };
    let measured = sizes(root, plan.sequence)?;
    let before = measured.loose.ok_or_else(|| {
        ClusterError::corrupt("loose cluster request disappeared during compaction")
    })?;
    if measured.loose_links != Some(1) || before.allocated == 0 {
        return Ok(CompactOutcome::NoSavings);
    }
    let after = if let Some(compressed) = copies.compressed {
        let after = measured
            .compressed
            .ok_or_else(|| ClusterError::corrupt("compressed cluster request disappeared"))?;
        if after.len >= before.len || after.allocated >= before.allocated {
            return Ok(CompactOutcome::NoSavings);
        }
        compressed
            .file
            .sync_all()
            .map_err(disk::io("stabilize compressed cluster request"))?;
        after
    } else {
        let encoded = encode(&loose.payload)?;
        if encoded.len() as u64 >= before.len || encoded.len() as u64 >= before.allocated {
            return Ok(CompactOutcome::NoSavings);
        }
        stage(fs, &paths, plan, &encoded, &loose.payload)?;
        let after = required_size(&paths.staged)?;
        if after.allocated >= before.allocated {
            fs.unlink(&paths.staged)
                .map_err(disk::io("remove unprofitable staged cluster request"))?;
            sync_archive(fs, &paths)?;
            return Ok(CompactOutcome::NoSavings);
        }
        fs.rename(&paths.staged, &paths.compressed)
            .map_err(disk::io("publish compressed cluster request"))?;
        after
    };
    // A restart may see the compressed name from a rename that never synced.
    // Establish that barrier on both the new-publication and retry paths.
    sync_archive(fs, &paths)?;
    fs.unlink(&paths.loose)
        .map_err(disk::io("reclaim loose cluster request"))?;
    sync_archive(fs, &paths)?;
    Ok(CompactOutcome::Compacted {
        loose: before,
        compressed: after,
    })
}

fn encode(payload: &[u8]) -> Result<Vec<u8>> {
    let mut compressor = zstd::bulk::Compressor::new(zstd::DEFAULT_COMPRESSION_LEVEL)
        .map_err(disk::io("initialize raw archive compression"))?;
    compressor
        .include_checksum(true)
        .map_err(disk::io("enable raw archive checksum"))?;
    compressor
        .compress(payload)
        .map_err(disk::io("compress immutable cluster request"))
}

fn stage(
    fs: &impl Fs,
    paths: &Paths,
    plan: &WritePlan,
    encoded: &[u8],
    payload: &[u8],
) -> Result<()> {
    let (file, written) = if let Some(meta) = stat_regular(&paths.staged)? {
        if meta.nlink() != 1 {
            return Err(ClusterError::corrupt("shared staged raw archive file"));
        }
        let file = fs
            .open(&paths.staged, Open::RW)
            .map_err(disk::io("open staged cluster request"))?;
        let prefix = disk::read_bounded(&file, encoded.len())?;
        // Recover short/torn writes by extending the verified encoder prefix.
        // A name collision with other contents stays intact for inspection.
        if !encoded.starts_with(&prefix) {
            return Err(ClusterError::corrupt(
                "unexpected staged cluster request contents",
            ));
        }
        (file, prefix.len())
    } else {
        let file = fs
            .open(&paths.staged, Open::NEW)
            .map_err(disk::io("create staged cluster request"))?;
        (file, 0)
    };
    write_all_at(&file, &encoded[written..], written as u64)
        .map_err(disk::io("write staged cluster request"))?;
    if decode(&file, plan)? != payload {
        return Err(ClusterError::corrupt(
            "staged cluster request differs from original",
        ));
    }
    file.sync_all()
        .map_err(disk::io("sync staged cluster request"))
}

fn required_size(path: &Path) -> Result<FileSize> {
    stat_regular(path)?
        .as_ref()
        .map(FileSize::from)
        .ok_or_else(|| ClusterError::corrupt("compressed cluster request disappeared"))
}

fn sync_archive(fs: &impl Fs, paths: &Paths) -> Result<()> {
    fs.sync_dir(&paths.dir)
        .map_err(disk::io("stabilize compressed raw archive directory"))
}

#[cfg(test)]
mod tests;
