// SPDX-License-Identifier: Apache-2.0

//! HWTBMAN2 is the node's only commit record. It binds the WAL cut, metadata
//! sidecar, by-ID tree roots, and live immutable packs in one ordered publication.

use super::*;

#[path = "catalog.rs"]
mod catalog;
#[path = "files.rs"]
mod files;
#[path = "metadata.rs"]
mod metadata;
#[path = "repack.rs"]
mod repack;

pub(crate) use catalog::CatalogEdit;
pub(crate) use files::is_catalog_file_name;
use files::{corrupt, FileRef, OutputFiles, PackId, PackReaders, PackState, Packs, MAX_PACKS};

const MAGIC: &[u8; 8] = b"HWTBMAN2";
const ROOT_HEADER_BYTES: usize = 64;
const ROOT_CRC_BYTES: usize = 4;
const TABLET_REF_BYTES: usize = 40;
const PACK_REF_BYTES: usize = 32;
const MAX_ROOT_BYTES: usize = ROOT_HEADER_BYTES
    + metadata::MAX_TABLETS * TABLET_REF_BYTES
    + MAX_PACKS * PACK_REF_BYTES
    + ROOT_CRC_BYTES;

pub(crate) struct OpenedManifest {
    pub snapshot: NodeManifestSnapshot,
    pub catalog: Option<CatalogRoot>,
}

#[derive(Clone)]
pub(crate) struct CatalogRoot {
    generation: u64,
    node_lsn: u64,
    metadata: FileRef,
    roots: BTreeMap<TabletId, FileRef>,
    slots: BTreeMap<TabletId, SlotRange>,
    packs: Packs,
    // Disposable scheduling hints. Neither is encoded in HWTBMAN2.
    repack_cursor: repack::Cursor,
    recent: Option<repack::Batch>,
}

impl CatalogRoot {
    pub(crate) fn visit_tablet_defs<F: Fs>(
        &self,
        fs: &F,
        dir: &Path,
        tablet: TabletId,
        mut visit: impl FnMut(SeriesDef) -> Result<()>,
    ) -> Result<()> {
        let Some(root) = self.roots.get(&tablet).copied() else {
            return Ok(());
        };
        let slots = self
            .slots
            .get(&tablet)
            .copied()
            .ok_or(corrupt("catalog tablet missing"))?;
        catalog::visit_defs(
            &mut PackReaders::new(fs, dir),
            tablet,
            catalog::ROOT_DEPTH,
            0,
            root,
            &mut |def| {
                def.series_id.validate_in_range(slots)?;
                visit(def)
            },
        )
    }

    /// Reconcile pack reference counts before giving the caller any live paths.
    pub(crate) fn visit_live_files<F: Fs>(
        &self,
        fs: &F,
        dir: &Path,
        mut visit: impl FnMut(&Path) -> Result<()>,
    ) -> Result<()> {
        let mut observed: BTreeMap<PackId, u64> = BTreeMap::new();
        let mut record = |reference: FileRef| -> Result<()> {
            reference.validate_pack(&self.packs)?;
            let count = observed.entry(reference.pack).or_insert(0);
            *count = count
                .checked_add(1)
                .ok_or(corrupt("catalog reference count overflow"))?;
            Ok(())
        };
        record(self.metadata)?;
        let mut readers = PackReaders::new(fs, dir);
        for (&tablet, &root) in &self.roots {
            catalog::visit_refs(
                &mut readers,
                tablet,
                catalog::ROOT_DEPTH,
                0,
                root,
                &mut record,
            )?;
        }
        if self.packs.len() != observed.len()
            || self
                .packs
                .iter()
                .any(|(id, pack)| observed.get(id).copied() != Some(pack.count))
        {
            return Err(corrupt("catalog pack counts disagree with tree"));
        }
        for id in self.packs.keys() {
            visit(&dir.join(id.filename()))?;
        }
        Ok(())
    }
}

pub(crate) struct CatalogPublication {
    pub catalog: CatalogRoot,
    retired_packs: Vec<PackId>,
}

impl CatalogPublication {
    /// Invoke after the new catalog is installed and previous readers are safe.
    pub(crate) fn visit_obsolete_catalog_files<F: Fs>(
        &self,
        _fs: &F,
        dir: &Path,
        mut visit: impl FnMut(&Path) -> Result<()>,
    ) -> Result<()> {
        for id in &self.retired_packs {
            visit(&dir.join(id.filename()))?;
        }
        Ok(())
    }
}

#[cfg(test)]
pub(crate) fn read_manifest_generation<F: Fs>(
    fs: &F,
    dir: &Path,
) -> Result<Option<OpenedManifest>> {
    read_manifest_with_bounds(fs, dir, &mut |_| {})
}

pub(crate) fn read_manifest_with_bounds<F: Fs>(
    fs: &F,
    dir: &Path,
    visit: &mut dyn FnMut(&SeriesTimeIndex),
) -> Result<Option<OpenedManifest>> {
    read_manifest_inner(fs, dir, visit, true)
}

/// Strictly read-only V1/V2 MANIFEST loader used by `hourwing backup-inspect`: never writes,
/// never truncates, and never calls `sync_dir` / `stabilize_manifest`.
pub(crate) fn read_manifest_readonly<F: Fs>(fs: &F, dir: &Path) -> Result<Option<OpenedManifest>> {
    read_manifest_inner(fs, dir, &mut |_| {}, false)
}

fn read_manifest_inner<F: Fs>(
    fs: &F,
    dir: &Path,
    visit: &mut dyn FnMut(&SeriesTimeIndex),
    stabilize: bool,
) -> Result<Option<OpenedManifest>> {
    let path = dir.join(MANIFEST_FILENAME);
    let file = match fs.open(&path, Open::READ) {
        Ok(file) => file,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(e) => return Err(ContractError::StorageIo(format!("open MANIFEST: {e}"))),
    };
    let mut magic = [0; 8];
    read_exact_at(&file, &mut magic, 0)
        .map_err(|e| ContractError::StorageIo(format!("read MANIFEST magic: {e}")))?;
    if &magic == MANIFEST_MAGIC {
        drop(file);
        let res = if stabilize {
            read_v1_with_bounds(fs, dir, visit)
        } else {
            super::read_v1_readonly(fs, dir, visit)
        };
        return res.map(|entry| {
            entry.map(|snapshot| OpenedManifest {
                snapshot,
                catalog: None,
            })
        });
    }
    if &magic != MAGIC {
        return Err(corrupt("unknown MANIFEST magic"));
    }
    let len = file
        .metadata()
        .map_err(|e| ContractError::StorageIo(format!("stat V2 MANIFEST: {e}")))?
        .len;
    if len < (ROOT_HEADER_BYTES + ROOT_CRC_BYTES) as u64 || len > MAX_ROOT_BYTES as u64 {
        return Err(corrupt("V2 MANIFEST size out of bounds"));
    }
    let mut bytes = vec![0; len as usize];
    read_exact_at(&file, &mut bytes, 0)
        .map_err(|e| ContractError::StorageIo(format!("read V2 MANIFEST: {e}")))?;
    drop(file);
    let mut catalog = decode_root(&bytes)?;
    if stabilize {
        // A process reopen can observe a rename whose directory fsync never ran.
        // Reestablish the publication barrier before integration can unlink.
        stabilize_manifest(fs, &path)
            .map_err(|e| ContractError::StorageIo(format!("stabilize V2 MANIFEST: {e}")))?;
    }
    for (&id, pack) in &catalog.packs {
        let path = dir.join(id.filename());
        let stat = fs.metadata(&path).map_err(|e| {
            ContractError::StorageIo(format!("stat catalog pack {}: {e}", path.display()))
        })?;
        if stat.is_dir || stat.len != pack.len {
            return Err(corrupt("catalog pack length mismatch"));
        }
    }
    let snapshot = metadata::read(
        fs,
        dir,
        catalog.metadata,
        catalog.generation,
        catalog.node_lsn,
        visit,
    )?;
    catalog.slots = metadata::tablet_slots(&snapshot)?;
    if catalog
        .roots
        .keys()
        .any(|tablet| !catalog.slots.contains_key(tablet))
    {
        return Err(corrupt("V2 catalog root for unknown tablet"));
    }
    Ok(Some(OpenedManifest {
        snapshot,
        catalog: Some(catalog),
    }))
}

fn decode_root(bytes: &[u8]) -> Result<CatalogRoot> {
    if bytes.len() < ROOT_HEADER_BYTES + ROOT_CRC_BYTES
        || bytes.len() > MAX_ROOT_BYTES
        || &bytes[..8] != MAGIC
    {
        return Err(corrupt("invalid V2 MANIFEST header"));
    }
    let content_end = bytes.len() - ROOT_CRC_BYTES;
    let mut checksum = Reader::new(&bytes[content_end..]);
    if checksum.u32_le().map_err(|_| corrupt("V2 root checksum"))?
        != crc32c::crc32c(&bytes[..content_end])
    {
        return Err(corrupt("V2 root checksum mismatch"));
    }
    let mut r = Reader::new(&bytes[8..content_end]);
    let generation = r.u64_le().map_err(|_| corrupt("V2 root generation"))?;
    let node_lsn = r.u64_le().map_err(|_| corrupt("V2 root node LSN"))?;
    let tablet_count = r.u32_le().map_err(|_| corrupt("V2 tablet root count"))? as usize;
    let pack_count = r.u32_le().map_err(|_| corrupt("V2 pack count"))? as usize;
    let metadata = FileRef::decode(&mut r, generation)?;
    if generation == 0
        || metadata.pack.generation != generation
        || metadata.offset != 0
        || tablet_count > metadata::MAX_TABLETS
        || pack_count == 0
        || pack_count > MAX_PACKS
        || r.remaining() != tablet_count * TABLET_REF_BYTES + pack_count * PACK_REF_BYTES
    {
        return Err(corrupt("V2 root fields out of bounds"));
    }
    let mut roots = BTreeMap::new();
    for _ in 0..tablet_count {
        let tablet = TabletId(r.u64_le().map_err(|_| corrupt("V2 catalog root tablet"))?);
        let root = FileRef::decode(&mut r, generation)?;
        if roots.insert(tablet, root).is_some() || root.pack == metadata.pack {
            return Err(corrupt("duplicate or invalid V2 tablet root"));
        }
    }
    let mut packs = Packs::new();
    for _ in 0..pack_count {
        let id = PackId::decode(&mut r, generation)?;
        let len = r.u64_le().map_err(|_| corrupt("V2 pack length"))?;
        let count = r.u64_le().map_err(|_| corrupt("V2 pack reference count"))?;
        if len == 0 || count == 0 || packs.insert(id, PackState { len, count }).is_some() {
            return Err(corrupt("duplicate or invalid V2 pack"));
        }
    }
    metadata.validate_pack(&packs)?;
    if packs.get(&metadata.pack).is_none_or(|pack| pack.count != 1) {
        return Err(corrupt("V2 metadata pack must be dedicated"));
    }
    for root in roots.values() {
        root.validate_pack(&packs)?;
    }
    Ok(CatalogRoot {
        generation,
        node_lsn,
        metadata,
        roots,
        slots: BTreeMap::new(),
        packs,
        repack_cursor: None,
        recent: None,
    })
}

fn encode_root(root: &CatalogRoot) -> Result<Vec<u8>> {
    if root.roots.len() > metadata::MAX_TABLETS || root.packs.len() > MAX_PACKS {
        return Err(ContractError::InvalidArgument(
            "V2 root descriptor budget exceeded",
        ));
    }
    let mut out = Vec::new();
    out.extend_from_slice(MAGIC);
    out.extend_from_slice(&root.generation.to_le_bytes());
    out.extend_from_slice(&root.node_lsn.to_le_bytes());
    out.extend_from_slice(&(root.roots.len() as u32).to_le_bytes());
    out.extend_from_slice(&(root.packs.len() as u32).to_le_bytes());
    root.metadata.encode(&mut out);
    for (tablet, reference) in &root.roots {
        out.extend_from_slice(&tablet.0.to_le_bytes());
        reference.encode(&mut out);
    }
    for (id, pack) in &root.packs {
        id.encode(&mut out);
        out.extend_from_slice(&pack.len.to_le_bytes());
        out.extend_from_slice(&pack.count.to_le_bytes());
    }
    let crc = crc32c::crc32c(&out);
    out.extend_from_slice(&crc.to_le_bytes());
    Ok(out)
}

pub(crate) fn validate_v2_manifest_snapshot(snapshot: &NodeManifestSnapshot) -> Result<()> {
    metadata::validate_snapshot(snapshot)?;
    Ok(())
}

/// Prepare and commit one exact node generation. New packs are synced as they
/// seal. No reclaim receipt exists until the root's post-rename fsync succeeds.
#[cfg(test)]
pub(crate) fn publish_manifest_v2<'a, 'p, F: Fs + 'p>(
    fs: &F,
    dir: &Path,
    snapshot: &NodeManifestSnapshot,
    prior: Option<&CatalogRoot>,
    updates: impl IntoIterator<Item = (TabletId, CatalogEdit<'a>)>,
    new_part_outputs: impl Into<PartOutputs<'p, F>>,
    zstd_level: i32,
) -> Result<CatalogPublication> {
    publish_manifest_v2_with_zstd_upgrade(
        fs,
        dir,
        snapshot,
        prior,
        updates,
        new_part_outputs,
        zstd_level,
        true,
    )
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn publish_manifest_v2_with_zstd_upgrade<'a, 'p, F: Fs + 'p>(
    fs: &F,
    dir: &Path,
    snapshot: &NodeManifestSnapshot,
    prior: Option<&CatalogRoot>,
    updates: impl IntoIterator<Item = (TabletId, CatalogEdit<'a>)>,
    new_part_outputs: impl Into<PartOutputs<'p, F>>,
    zstd_level: i32,
    upgrade_data_zstd: bool,
) -> Result<CatalogPublication> {
    publish_with_limits_and_zstd(
        (fs, dir),
        snapshot,
        prior,
        updates,
        new_part_outputs,
        zstd_level,
        upgrade_data_zstd,
        repack::LIMITS,
    )
}

#[cfg(test)]
fn publish_with_limits<'a, 'p, F: Fs + 'p>(
    (fs, dir): (&F, &Path),
    snapshot: &NodeManifestSnapshot,
    prior: Option<&CatalogRoot>,
    updates: impl IntoIterator<Item = (TabletId, CatalogEdit<'a>)>,
    new_part_outputs: impl Into<PartOutputs<'p, F>>,
    zstd_level: i32,
    limits: repack::Limits,
) -> Result<CatalogPublication> {
    publish_with_limits_and_zstd(
        (fs, dir),
        snapshot,
        prior,
        updates,
        new_part_outputs,
        zstd_level,
        true,
        limits,
    )
}

#[allow(clippy::too_many_arguments)]
fn publish_with_limits_and_zstd<'a, 'p, F: Fs + 'p>(
    (fs, dir): (&F, &Path),
    snapshot: &NodeManifestSnapshot,
    prior: Option<&CatalogRoot>,
    updates: impl IntoIterator<Item = (TabletId, CatalogEdit<'a>)>,
    new_part_outputs: impl Into<PartOutputs<'p, F>>,
    zstd_level: i32,
    upgrade_data_zstd: bool,
    limits: repack::Limits,
) -> Result<CatalogPublication> {
    let slots = metadata::validate_snapshot(snapshot)?;
    let generation = snapshot.manifest_seq;
    let node_lsn = snapshot.manifest_node_lsn;
    if prior.is_some_and(|prior| {
        prior.generation.checked_add(1) != Some(generation) || prior.node_lsn > node_lsn
    }) {
        return Err(ContractError::InvalidArgument(
            "V2 generation or WAL cut is stale",
        ));
    }
    let mut edits = repack::Edits::new();
    for (tablet, edit) in updates {
        if edits
            .insert(tablet, (edit, repack::Rewrite::default()))
            .is_some()
        {
            return Err(ContractError::InvalidArgument("duplicate V2 catalog edit"));
        }
    }
    for (&tablet, &range) in &slots {
        if prior.and_then(|root| root.slots.get(&tablet).copied()) != Some(range)
            && !matches!(edits.get(&tablet), Some((CatalogEdit::Replace(_), _)))
        {
            return Err(ContractError::InvalidArgument(
                "V2 new tablet requires explicit replacement",
            ));
        }
    }
    if prior.is_some_and(|root| {
        root.slots.keys().any(|id| {
            !slots.contains_key(id) && !matches!(edits.get(id), Some((CatalogEdit::Remove, _)))
        })
    }) {
        return Err(ContractError::InvalidArgument(
            "V2 deleted tablet requires explicit removal",
        ));
    }

    let mut roots = prior.map(|root| root.roots.clone()).unwrap_or_default();
    let packs = prior.map(|root| root.packs.clone()).unwrap_or_default();
    let mut parts = new_part_outputs.into();
    let mut before_seal = || parts.yield_before_sync();
    // Long-lived series definition packs benefit substantially from Zstd level >= 3
    // (mirroring L1 compaction merges), while foreground-busy cuts keep the configured
    // fast level to avoid CPU spikes during timed writes.
    let data_zstd_level = if upgrade_data_zstd {
        zstd_level.max(3)
    } else {
        zstd_level
    };
    let mut files = OutputFiles::new(
        fs,
        dir,
        generation,
        data_zstd_level,
        packs,
        &mut before_seal,
    );
    let repack_cursor = repack::prepare(&mut files, prior, &mut edits, limits)?;
    // Allow one fresh group after an oversized sweep, never after an
    // oversized group. This bounds the number of cuts between sweep steps.
    let collect_next = files.recent.is_some()
        && prior.is_some_and(|root| root.recent.is_none() && root.packs.len() + 1 < limits.full);
    if let Some(root) = prior {
        files.retire(root.metadata)?;
    }

    for (tablet, (edit, rewrite)) in edits {
        let old = roots.get(&tablet).copied();
        let slot_range = slots.get(&tablet).copied();
        let updated = match edit {
            CatalogEdit::Upsert(definitions) => {
                if prior.and_then(|root| root.slots.get(&tablet).copied()) != slot_range
                    || slot_range.is_none()
                {
                    return Err(ContractError::InvalidArgument(
                        "V2 upsert requires existing tablet",
                    ));
                }
                let range = slot_range.ok_or(corrupt("V2 upsert missing slots"))?;
                catalog::edit(
                    &mut files,
                    tablet,
                    range,
                    old,
                    definitions,
                    rewrite,
                    limits.adaptive_leaf_bytes,
                )?
            }
            CatalogEdit::Replace(definitions) => {
                let range = slot_range.ok_or(ContractError::InvalidArgument(
                    "V2 replace requires current tablet",
                ))?;
                retire_tree(fs, dir, &mut files, tablet, old)?;
                catalog::edit(
                    &mut files,
                    tablet,
                    range,
                    None,
                    definitions,
                    rewrite,
                    limits.adaptive_leaf_bytes,
                )?
            }
            CatalogEdit::Remove => {
                if slot_range.is_some()
                    || !prior.is_some_and(|root| root.slots.contains_key(&tablet))
                {
                    return Err(ContractError::InvalidArgument(
                        "V2 remove requires deleted tablet",
                    ));
                }
                retire_tree(fs, dir, &mut files, tablet, old)?;
                None
            }
        };
        if let Some(reference) = updated {
            roots.insert(tablet, reference);
        } else {
            roots.remove(&tablet);
        }
    }
    files.seal()?;
    files.set_zstd_level(zstd_level);
    let metadata = metadata::write(&mut files, snapshot)?;
    let recent = files
        .recent
        .take()
        .and_then(|batch| batch.finish(generation, limits))
        .or_else(|| collect_next.then(repack::Batch::default));
    let packs = files.finish()?;
    let catalog = CatalogRoot {
        generation,
        node_lsn,
        metadata,
        roots,
        slots,
        packs,
        repack_cursor,
        recent,
    };
    let encoded = encode_root(&catalog)?;
    // Use the same pre-rename directory sync for the already synced packs and
    // any new parts. Their names must all be durable before replacing the root.
    publish_encoded_manifest_with_synced_files(fs, dir, &encoded, parts, true)?;
    let retired_packs = prior
        .into_iter()
        .flat_map(|root| root.packs.keys().copied())
        .filter(|id| !catalog.packs.contains_key(id))
        .collect();
    Ok(CatalogPublication {
        catalog,
        retired_packs,
    })
}

fn retire_tree<F: Fs>(
    fs: &F,
    dir: &Path,
    files: &mut OutputFiles<'_, F>,
    tablet: TabletId,
    old: Option<FileRef>,
) -> Result<()> {
    if let Some(root) = old {
        catalog::visit_refs(
            &mut PackReaders::new(fs, dir),
            tablet,
            catalog::ROOT_DEPTH,
            0,
            root,
            &mut |reference| files.retire(reference),
        )?;
    }
    Ok(())
}

#[cfg(test)]
#[path = "tests.rs"]
mod tests;

#[cfg(test)]
#[path = "bounds_tests.rs"]
mod bounds_tests;
