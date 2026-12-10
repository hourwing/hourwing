use super::*;
use archive::{FileSize, RawName};
use history_disk::Projection;
use std::collections::BTreeMap;
use std::fs;

/// Report published only after compaction and both Store closes succeed.
#[derive(Debug, Serialize)]
pub struct ArchiveCompactionReport {
    member: Member,
    store_ids: [u64; 2],
    head: Fence,
    history_through_sequence: Option<u64>,
    native_committed: ArchiveUsage,
    history_applied: ArchiveUsage,
    native_pending: Option<ProtectedRaw>,
    history_pending: Option<ProtectedRaw>,
    stored_bytes_before: u64,
    stored_bytes_after: u64,
    reclaimed_bytes: u64,
    allocated_bytes_before: u64,
    allocated_bytes_after: u64,
    reclaimed_allocated_bytes: u64,
    logical_limit_bytes: u64,
}

#[derive(Debug, Serialize)]
struct ArchiveUsage {
    batches: u64,
    logical_bytes: u64,
    stored_bytes_before: u64,
    stored_bytes_after: u64,
    reclaimed_bytes: u64,
    allocated_bytes_before: u64,
    allocated_bytes_after: u64,
    reclaimed_allocated_bytes: u64,
}

impl ArchiveUsage {
    fn new(batches: u64, logical_bytes: u64, before: FileSize, after: FileSize) -> Result<Self> {
        Ok(Self {
            batches,
            logical_bytes,
            stored_bytes_before: before.len,
            stored_bytes_after: after.len,
            reclaimed_bytes: saved_bytes(before.len, after.len)?,
            allocated_bytes_before: before.allocated,
            allocated_bytes_after: after.allocated,
            reclaimed_allocated_bytes: saved_bytes(before.allocated, after.allocated)?,
        })
    }
}

#[derive(Debug, Serialize)]
struct ProtectedRaw {
    sequence: u64,
    epoch: u64,
    archive: &'static str,
    logical_bytes: u64,
    stored_bytes: u64,
    allocated_bytes: u64,
}

impl ProtectedRaw {
    fn measure(
        plan: &WritePlan,
        archive: &'static str,
        before: &ArchiveFiles,
        after: &ArchiveFiles,
    ) -> Result<Self> {
        let bytes = before.bytes_for(plan.sequence)?;
        if after.bytes_for(plan.sequence)? != bytes {
            return Err(ClusterError::corrupt("protected archive body size changed"));
        }
        Ok(Self {
            sequence: plan.sequence,
            epoch: plan.epoch,
            archive,
            logical_bytes: plan.raw_len as u64,
            stored_bytes: bytes.len,
            allocated_bytes: bytes.allocated,
        })
    }

    fn size(&self) -> FileSize {
        FileSize {
            len: self.stored_bytes,
            allocated: self.allocated_bytes,
        }
    }
}

const EMPTY: FileSize = FileSize {
    len: 0,
    allocated: 0,
};

struct ArchiveFiles {
    bytes: BTreeMap<u64, FileSize>,
    total: FileSize,
}

impl ArchiveFiles {
    fn empty() -> Self {
        Self {
            bytes: BTreeMap::new(),
            total: EMPTY,
        }
    }

    fn measure(root: &Path, protected: [Option<u64>; 2]) -> Result<Self> {
        let mut files = Self::empty();
        for entry in fs::read_dir(root.join(disk::RAW)).map_err(disk::io("measure raw archive"))? {
            let entry = entry.map_err(disk::io("list raw archive file"))?;
            let sequence = match archive::parse_name(&entry.file_name()) {
                Some(RawName::Loose(seq) | RawName::Compressed(seq) | RawName::Staged(seq)) => seq,
                _ => {
                    return Err(ClusterError::corrupt(
                        "unexpected file while measuring archive",
                    ))
                }
            };
            let metadata = entry
                .metadata()
                .map_err(disk::io("stat raw archive file"))?;
            if !metadata.is_file() {
                return Err(ClusterError::corrupt(
                    "non-file while measuring raw archive",
                ));
            }
            let measured = FileSize::from(&metadata);
            files.total = add_size(files.total, measured)?;
            if protected.contains(&Some(sequence)) {
                let size = files.bytes.entry(sequence).or_insert(EMPTY);
                *size = add_size(*size, measured)?;
            }
        }
        Ok(files)
    }

    fn bytes_for(&self, sequence: u64) -> Result<FileSize> {
        self.bytes
            .get(&sequence)
            .copied()
            .ok_or_else(|| ClusterError::corrupt("missing protected raw archive body"))
    }
}

fn add_size(left: FileSize, right: FileSize) -> Result<FileSize> {
    Ok(FileSize {
        len: add_bytes(left.len, right.len)?,
        allocated: add_bytes(left.allocated, right.allocated)?,
    })
}

fn minus_protected(total: FileSize, part: FileSize) -> FileSize {
    FileSize {
        len: total.len - part.len,
        allocated: total.allocated - part.allocated,
    }
}

fn add_bytes(left: u64, right: u64) -> Result<u64> {
    left.checked_add(right)
        .ok_or_else(|| ClusterError::corrupt("raw archive byte count overflow"))
}

fn saved_bytes(before: u64, after: u64) -> Result<u64> {
    before
        .checked_sub(after)
        .ok_or_else(|| ClusterError::corrupt("raw archive grew during compaction"))
}

impl ClusterStore {
    /// Open under the ordinary member lock, verify both native Stores and any C
    /// projection, then compact the verified archive while retaining that lock.
    pub fn compact_archive_at(
        root: &Path,
        config: ClusterConfig,
    ) -> Result<ArchiveCompactionReport> {
        let store = Self::open(root, config)?;
        let projection = if config.member == Member::C {
            Projection::open_existing(&store.root, &store.journal)?
        } else {
            None
        };
        let compacted = store.compact_archive(projection.as_ref());
        let history_closed = projection.as_ref().map_or(Ok(()), Projection::close);
        let native_closed = store.close();
        let report = compacted?;
        history_closed?;
        native_closed?;
        Ok(report)
    }

    fn compact_archive(&self, projection: Option<&Projection>) -> Result<ArchiveCompactionReport> {
        self.healthy()?;
        let native_pending = self.journal.pending.as_ref().map(|intent| &intent.plan);
        let history_pending = projection.and_then(|p| p.progress.pending_plan(&self.journal));
        let native_protected = [
            native_pending.map(|p| p.sequence),
            history_pending.filter(|p| p.epoch != 1).map(|p| p.sequence),
        ];
        let history_protected = [
            history_pending.filter(|p| p.epoch == 1).map(|p| p.sequence),
            None,
        ];
        let measure_history = || {
            projection.map_or_else(
                || Ok(ArchiveFiles::empty()),
                |projection| {
                    projection.verify_directories()?;
                    ArchiveFiles::measure(projection.archive_root(), history_protected)
                },
            )
        };
        let native_before = ArchiveFiles::measure(&self.root, native_protected)?;
        let history_before = measure_history()?;
        let member = self.journal.config.member;
        let mut native_batches = 0;
        for record in self.journal.iter().filter(|r| r.local(member).is_some()) {
            native_batches += 1;
            // An in-flight BC projection uses the same immutable body as C's native Store.
            if history_pending != Some(&record.plan) {
                self.directories.verify()?;
                archive::compact(&self.fs, &self.root, &self.journal, &record.plan)?;
            }
        }

        let mut installed_ab = history::HistoryTotals::default();
        if let Some(projection) = projection {
            for record in self.journal.iter().take_while(|r| {
                r.plan.epoch == 1 && r.plan.sequence <= projection.progress.through_sequence
            }) {
                projection.verify_directories()?;
                archive::compact_history(
                    &self.fs,
                    projection.archive_root(),
                    &self.journal,
                    &record.plan,
                    projection.progress.through_sequence,
                )?;
                installed_ab.add(record);
            }
        }

        self.directories.verify()?;
        let native_after = ArchiveFiles::measure(&self.root, native_protected)?;
        let history_after = measure_history()?;
        let native_pending = native_pending
            .map(|plan| ProtectedRaw::measure(plan, "native", &native_before, &native_after))
            .transpose()?;
        let history_pending = history_pending
            .map(|plan| {
                if plan.epoch == 1 {
                    ProtectedRaw::measure(plan, "history", &history_before, &history_after)
                } else {
                    ProtectedRaw::measure(plan, "native", &native_before, &native_after)
                }
            })
            .transpose()?;
        let native_pending_bytes = native_pending.as_ref().map_or(EMPTY, ProtectedRaw::size);
        let history_pending_bytes = history_pending
            .as_ref()
            .filter(|raw| raw.epoch == 1)
            .map_or(EMPTY, ProtectedRaw::size);
        let before = add_size(native_before.total, history_before.total)?;
        let after = add_size(native_after.total, history_after.total)?;
        Ok(ArchiveCompactionReport {
            member,
            store_ids: self.journal.config.store_ids[member.index()],
            head: self.journal.fence_at_head(),
            history_through_sequence: projection.map(|p| p.progress.through_sequence),
            native_committed: ArchiveUsage::new(
                native_batches,
                self.journal.local_committed_logical_bytes(),
                minus_protected(native_before.total, native_pending_bytes),
                minus_protected(native_after.total, native_pending_bytes),
            )?,
            history_applied: ArchiveUsage::new(
                installed_ab.batches,
                installed_ab.raw_bytes,
                minus_protected(history_before.total, history_pending_bytes),
                minus_protected(history_after.total, history_pending_bytes),
            )?,
            native_pending,
            history_pending,
            stored_bytes_before: before.len,
            stored_bytes_after: after.len,
            reclaimed_bytes: saved_bytes(before.len, after.len)?,
            allocated_bytes_before: before.allocated,
            allocated_bytes_after: after.allocated,
            reclaimed_allocated_bytes: saved_bytes(before.allocated, after.allocated)?,
            logical_limit_bytes: MAX_LOGICAL_ARCHIVE_BYTES,
        })
    }
}
