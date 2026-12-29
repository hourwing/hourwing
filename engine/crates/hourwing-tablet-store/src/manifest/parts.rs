// SPDX-License-Identifier: Apache-2.0

use super::*;
use crate::compaction::{l0_part_filename, l1_part_filename};
use crate::l0_part::{encode_l0_part_bytes, encode_l0_part_bytes_with_exemplars, L0ScopeInput};
use crate::l1_part::{encode_l1_rows_with_exemplars, L1PartBuildParams, L1Rows};
use hourwing_faultfs::{write_all_at, Metadata};
use hourwing_tablet_contract::engine::{TimedExemplar, TimedSample};

/// A publication owns immutable outputs from its maintenance step or slice
/// reservation. Only the exclusive-create writers can supply a sync receipt.
/// No writable handle escapes, and publication consumes the set.
pub(crate) struct SyncedParts<'a, F: Fs> {
    fs: &'a F,
    root: &'a Path,
    files: Vec<(PathBuf, Metadata)>,
    before_sync: Option<&'a mut dyn FnMut()>,
}

impl<'a, F: Fs> SyncedParts<'a, F> {
    pub(crate) fn new(fs: &'a F, root: &'a Path) -> Self {
        Self {
            fs,
            root,
            files: Vec::new(),
            before_sync: None,
        }
    }

    pub(crate) fn with_pacing(mut self, before_sync: &'a mut dyn FnMut()) -> Self {
        self.before_sync = Some(before_sync);
        self
    }

    pub(crate) fn take_staged_l1(
        &mut self,
        part: crate::store_pool::StagedSlicePart,
    ) -> SingleScopePartMeta {
        let (path, identity, meta) = part.into_synced();
        self.files.push((path, identity));
        meta
    }

    pub(crate) fn yield_before_sync(&mut self) {
        if let Some(pace) = &mut self.before_sync {
            pace();
        }
    }

    #[allow(dead_code)]
    pub(crate) fn write_l0(
        &mut self,
        part_id: u64,
        tablet_id: TabletId,
        scopes: BTreeMap<ScopeId, Vec<TimedSample>>,
        zstd_level: i32,
    ) -> Result<L0PartMeta> {
        self.yield_before_sync();
        let (bytes, meta) = encode_l0_part_bytes(part_id, tablet_id, scopes, zstd_level)?;
        self.write(self.root.join(l0_part_filename(part_id)), &bytes, "L0")?;
        Ok(meta)
    }

    pub(crate) fn write_l0_with_exemplars(
        &mut self,
        part_id: u64,
        tablet_id: TabletId,
        scopes: BTreeMap<ScopeId, L0ScopeInput>,
        zstd_level: i32,
    ) -> Result<L0PartMeta> {
        self.yield_before_sync();
        let (bytes, meta) =
            encode_l0_part_bytes_with_exemplars(part_id, tablet_id, scopes, zstd_level)?;
        self.write(self.root.join(l0_part_filename(part_id)), &bytes, "L0")?;
        Ok(meta)
    }

    #[allow(dead_code)]
    pub(crate) fn write_l1<'r>(
        &mut self,
        path: &Path,
        params: L1PartBuildParams,
        samples: impl Into<L1Rows<'r>>,
    ) -> Result<SingleScopePartMeta> {
        self.write_l1_with_exemplars(path, params, samples, Vec::new())
    }

    pub(crate) fn write_l1_with_exemplars<'r>(
        &mut self,
        path: &Path,
        params: L1PartBuildParams,
        samples: impl Into<L1Rows<'r>>,
        exemplars: Vec<TimedExemplar>,
    ) -> Result<SingleScopePartMeta> {
        let expected = self.root.join(l1_part_filename(params.part_id));
        if path != expected {
            return Err(ContractError::InvalidArgument("unexpected L1 output path"));
        }
        self.yield_before_sync();
        let (bytes, meta) = encode_l1_rows_with_exemplars(params, samples.into(), exemplars)?;
        self.write(expected, &bytes, "L1")?;
        Ok(meta)
    }

    fn write(&mut self, path: PathBuf, bytes: &[u8], level: &str) -> Result<()> {
        let file = self.fs.open(&path, Open::NEW).map_err(|e| {
            ContractError::StorageIo(format!("open {level} part {}: {e}", path.display()))
        })?;
        write_all_at(&file, bytes, 0).map_err(|e| {
            ContractError::StorageIo(format!("write {level} part {}: {e}", path.display()))
        })?;
        self.yield_before_sync();
        file.sync_all().map_err(|e| {
            ContractError::StorageIo(format!("sync {level} part {}: {e}", path.display()))
        })?;
        let identity = file.metadata().map_err(|e| {
            ContractError::StorageIo(format!("stat {level} part {}: {e}", path.display()))
        })?;
        if identity.is_dir || identity.len != bytes.len() as u64 {
            return Err(ContractError::StorageIo(format!(
                "incomplete {level} part {}",
                path.display()
            )));
        }
        drop(file);
        self.files.push((path, identity));
        Ok(())
    }
}

pub(crate) enum PartOutputs<'a, F: Fs> {
    Paths(&'a [PathBuf]),
    Online(SyncedParts<'a, F>),
}

impl<'a, F: Fs> From<&'a [PathBuf]> for PartOutputs<'a, F> {
    fn from(paths: &'a [PathBuf]) -> Self {
        Self::Paths(paths)
    }
}

impl<'a, F: Fs> From<&'a Vec<PathBuf>> for PartOutputs<'a, F> {
    fn from(paths: &'a Vec<PathBuf>) -> Self {
        Self::Paths(paths)
    }
}

impl<'a, F: Fs, const N: usize> From<&'a [PathBuf; N]> for PartOutputs<'a, F> {
    fn from(paths: &'a [PathBuf; N]) -> Self {
        Self::Paths(paths)
    }
}

impl<F: Fs> PartOutputs<'_, F> {
    pub(super) fn yield_before_sync(&mut self) {
        if let Self::Online(parts) = self {
            parts.yield_before_sync();
        }
    }

    /// Returns whether the pre-rename directory barrier must cover new names.
    pub(super) fn verify(&self, fs: &F, dir: &Path) -> Result<bool> {
        match self {
            Self::Paths(paths) => {
                for out in *paths {
                    fs.open(out, Open::READ)
                        .and_then(|f| f.sync_all())
                        .map_err(|e| {
                            ContractError::StorageIo(format!("sync output {}: {e}", out.display()))
                        })?;
                }
                Ok(!paths.is_empty())
            }
            Self::Online(parts) => {
                if !std::ptr::eq(parts.fs, fs) || parts.root != dir {
                    return Err(ContractError::InvalidArgument(
                        "part publication context changed",
                    ));
                }
                for (path, expected) in &parts.files {
                    // Keep the read-open failure boundary. Reject a missing, replaced or
                    // truncated file even though the writer owns the names.
                    let current = fs
                        .open(path, Open::READ)
                        .and_then(|file| file.metadata())
                        .map_err(|e| {
                            ContractError::StorageIo(format!(
                                "verify output {}: {e}",
                                path.display()
                            ))
                        })?;
                    if current != *expected {
                        return Err(ContractError::StorageIo(format!(
                            "synced output changed: {}",
                            path.display()
                        )));
                    }
                }
                Ok(!parts.files.is_empty())
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use hourwing_faultfs::{Action, CrashFs, FaultFs, Op, PathMatch, Rule};
    use hourwing_tablet_contract::{OriginSeq, SampleValue};

    fn checkpoint<F: Fs>(parts: &mut SyncedParts<'_, F>) -> Result<()> {
        let row = TimedSample {
            series_id: SeriesId::encode(SlotId(1), 1)?,
            timestamp_ms: 10,
            start_timestamp_ms: 0,
            value: SampleValue::Float(1.0),
            origin: OriginSeq::new(Epoch(1), TabletSeq(1), 0),
        };
        parts.write_l0(1, TabletId(1), BTreeMap::from([(ScopeId(2), vec![row])]), 1)?;
        Ok(())
    }

    #[test]
    fn split_keeps_first_l1_sync_and_reuses_it_at_publication() {
        let root = Path::new("/");
        let output = root.join(l1_part_filename(2));
        for nth in [1, 2] {
            let mut rule = Rule::once(
                Op::SyncAll,
                PathMatch::Exact(output.clone()),
                Action::SyncFailure,
            );
            rule.nth = Some(nth);
            let fs = FaultFs::new(CrashFs::new(), 1, vec![rule]).unwrap();
            let mut input = SyncedParts::new(&fs, root);
            checkpoint(&mut input).unwrap();
            fs.sync_dir(root).unwrap();

            let mut parts = SyncedParts::new(&fs, root);
            let mut next = 2;
            let split = crate::compaction::split_l0_parts_to_l1_with_writer(
                &fs,
                root,
                TabletId(1),
                &[root.join(l0_part_filename(1))],
                &mut next,
                |_| None,
                1,
                |path, params, rows, exemplars| {
                    parts.write_l1_with_exemplars(path, params, rows, exemplars)
                },
            );
            if nth == 1 {
                assert!(split.is_err());
                assert_eq!(fs.faults().len(), 1);
                assert!(parts.files.is_empty());
                continue;
            }
            assert_eq!(split.unwrap().len(), 1);
            assert_eq!(parts.files[0].0, output);
            publish_encoded_manifest(&fs, root, b"root", PartOutputs::Online(parts)).unwrap();
            assert!(fs.faults().is_empty());
        }
    }

    #[test]
    fn synced_part_publication_rejects_lost_replaced_or_truncated_output() {
        let root = Path::new("/");
        let path = root.join(crate::compaction::l0_part_filename(1));
        for change in ["remove", "replace", "truncate"] {
            let fs = CrashFs::new();
            let mut parts = SyncedParts::new(&fs, root);
            checkpoint(&mut parts).unwrap();
            let size = fs.metadata(&path).unwrap().len;
            match change {
                "remove" => fs.unlink(&path).unwrap(),
                "replace" => {
                    fs.unlink(&path).unwrap();
                    fs.open(&path, Open::NEW).unwrap().set_len(size).unwrap();
                }
                _ => fs.open(&path, Open::RW).unwrap().set_len(size - 1).unwrap(),
            }
            assert!(
                publish_encoded_manifest(&fs, root, b"new", PartOutputs::Online(parts)).is_err()
            );
            assert!(fs.metadata(&root.join(MANIFEST_FILENAME)).is_err());
        }
    }

    #[test]
    fn sealed_catalog_packs_do_not_bypass_part_checks() {
        let root = Path::new("/");
        let path = root.join(l0_part_filename(1));
        for (op, action) in [(Op::Open, Action::Eio), (Op::SyncAll, Action::SyncFailure)] {
            let mut rule = Rule::once(op, PathMatch::Exact(path.clone()), action);
            rule.nth = Some(2);
            let fs = FaultFs::new(CrashFs::new(), 1, vec![rule]).unwrap();
            let mut parts = SyncedParts::new(&fs, root);
            checkpoint(&mut parts).unwrap();
            let outputs = if op == Op::Open {
                PartOutputs::Online(parts)
            } else {
                PartOutputs::Paths(std::slice::from_ref(&path))
            };
            assert!(
                publish_encoded_manifest_with_synced_files(&fs, root, b"new", outputs, true,)
                    .is_err()
            );
            assert_eq!(fs.faults().len(), 1);
            assert!(fs.metadata(&root.join(MANIFEST_FILENAME)).is_err());
        }
    }

    #[test]
    fn synced_part_keeps_first_sync_and_directory_barriers_and_unproven_paths_resync() {
        let root = Path::new("/");
        let path = root.join(crate::compaction::l0_part_filename(1));
        for (op, target, nth, proven) in [
            (Op::SyncAll, path.clone(), 1, true),
            (Op::SyncAll, path.clone(), 2, false),
            (Op::SyncDir, root.to_owned(), 1, true),
            (Op::SyncAll, root.join(MANIFEST_TEMP_FILENAME), 1, true),
            (Op::SyncDir, root.to_owned(), 2, true),
        ] {
            let first_part_sync = op == Op::SyncAll && target == path && nth == 1;
            let mut rule = Rule::once(op, PathMatch::Exact(target), Action::SyncFailure);
            rule.nth = Some(nth);
            let fs = FaultFs::new(CrashFs::new(), 1, vec![rule]).unwrap();
            let mut parts = SyncedParts::new(&fs, root);
            let written = checkpoint(&mut parts);
            if first_part_sync {
                assert!(written.is_err());
            } else {
                written.unwrap();
                let snapshot = NodeManifestSnapshot::empty();
                let result = if proven {
                    publish_encoded_manifest(
                        &fs,
                        root,
                        &snapshot.encode(1).unwrap(),
                        PartOutputs::Online(parts),
                    )
                } else {
                    // Even a previously synced part needs a fresh barrier when supplied by path.
                    publish_manifest_ordered(
                        &fs,
                        root,
                        &snapshot,
                        std::slice::from_ref(&path),
                        &[],
                        1,
                    )
                };
                assert!(result.is_err());
            }
            assert_eq!(fs.faults().len(), 1);
            assert!(fs.sync_dir(root).is_err());
        }
    }
}
