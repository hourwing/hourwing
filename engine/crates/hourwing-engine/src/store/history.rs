use super::{check_ok, part_name, publish, DiskParts, Store};
use crate::manifest::{Manifest, SuccessorBinding};
use crate::part::{Part, PartData};
use crate::replica_batch::{ReplicaEnrollment, ReplicaRole};
use crate::successor_history::{self, HistorySeed, MissingHistoryPart};
use crate::{Error, Result};
use hourwing_faultfs::protocol::atomic_replace;
use hourwing_faultfs::{read_exact_at, write_all_at, File, Fs, Open};
use roaring::RoaringTreemap;
use sha2::{Digest, Sha256};
use std::{
    collections::{BTreeMap, BTreeSet},
    path::Path,
    sync::{atomic::Ordering, Arc},
};

pub(super) const PART_TEMP_NAME: &str = "history-part.tmp";

pub(super) struct InheritedHistory {
    pub seed: HistorySeed,
    pub series: RoaringTreemap,
}

pub(super) struct RecoveryState<'a, Fl: File> {
    pub manifest: &'a mut Manifest,
    pub disk: &'a mut DiskParts<Fl>,
    pub referenced: &'a mut BTreeSet<u64>,
}

pub(super) fn load_seed(
    fs: &impl Fs,
    root: &Path,
    contract: ReplicaEnrollment,
    binding: SuccessorBinding,
) -> Result<HistorySeed> {
    let file = fs
        .open(&root.join(successor_history::FILE_NAME), Open::READ)
        .map_err(|e| Error::io("open SUCCESSOR_HISTORY", e))?;
    let len = file
        .metadata()
        .map_err(|e| Error::io("stat SUCCESSOR_HISTORY", e))?
        .len;
    if len > successor_history::MAX_DESCRIPTOR {
        return Err(Error::corrupt("SUCCESSOR_HISTORY exceeds size limit"));
    }
    let mut bytes = vec![0; len as usize];
    read_exact_at(&file, &mut bytes, 0).map_err(|e| Error::io("read SUCCESSOR_HISTORY", e))?;
    HistorySeed::decode(&bytes, contract, binding)
}

fn check_series(series: &RoaringTreemap, sid: u64) -> Result<()> {
    if !series.contains(sid) {
        return Err(Error::corrupt(
            "history part references an undefined inherited series",
        ));
    }
    Ok(())
}

/// A final filename held outside the manifest is possible when repair was interrupted after
/// syncing the file. Recover it by digest, rather than letting orphan cleanup discard coverage.
pub(super) fn recover<F: Fs>(
    fs: &F,
    root: &Path,
    state: RecoveryState<'_, F::File>,
    paths: &BTreeMap<u64, &Path>,
    inherited: &InheritedHistory,
    allow_partial: bool,
    have_temp: bool,
) -> Result<Vec<MissingHistoryPart>> {
    let RecoveryState {
        manifest,
        disk,
        referenced,
    } = state;
    let data = root.join("data");
    let mut missing = Vec::new();
    let mut adopted = false;
    for (seq, history) in &inherited.seed.parts {
        let entry = &history.entry;
        if referenced.contains(seq) {
            let parts = &disk[&entry.day];
            // The loaded manifest already matched this entry in check_manifest.
            let part = &parts[parts.partition_point(|p| p.meta.gen_lo < entry.gen_lo)];
            let PartData::File(file) = &part.data else {
                unreachable!("inherited disk part")
            };
            successor_history::verify_file(file, entry.size, history.sha256)?;
            history.verify(part, |sid| check_series(&inherited.series, sid))?;
        } else if let Some(path) = paths.get(seq) {
            let file = fs
                .open(path, Open::READ)
                .map_err(|e| Error::io("open interrupted history repair", e))?;
            successor_history::verify_file(&file, entry.size, history.sha256)?;
            file.sync_all()
                .map_err(|e| Error::io("sync interrupted history repair", e))?;
            let part = Part::open_file(file, *seq, Some(entry.size))?;
            history.verify(&part, |sid| check_series(&inherited.series, sid))?;
            let parts = disk.entry(entry.day).or_default();
            let i = parts.partition_point(|p| p.meta.gen_lo < entry.gen_lo);
            parts.insert(i, Arc::new(part));
            manifest.parts.push(entry.clone());
            referenced.insert(*seq);
            adopted = true;
        } else {
            missing.push(history.range);
        }
    }
    if !allow_partial && !missing.is_empty() {
        return Err(Error::invalid(
            "successor history is incomplete; use an explicit partial open",
        ));
    }
    if adopted {
        fs.sync_dir(&data)
            .map_err(|e| Error::io("sync recovered history parts", e))?;
        manifest.parts.sort_by_key(|p| (p.day, p.gen_lo));
        atomic_replace(
            fs,
            &root.join("MANIFEST.tmp"),
            &root.join("MANIFEST"),
            &manifest.encode(),
        )
        .map_err(|e| Error::io("publish recovered history", e))?;
    }
    if have_temp {
        fs.unlink(&data.join(PART_TEMP_NAME))
            .map_err(|e| Error::io("remove incomplete history transfer", e))?;
        fs.sync_dir(&data)
            .map_err(|e| Error::io("sync history transfer cleanup", e))?;
    }
    Ok(missing)
}

impl<F: Fs + Clone + 'static> Store<F> {
    /// Inherited parts still missing from the current published state, ordered by sequence.
    pub fn missing_history(&self) -> Vec<MissingHistoryPart> {
        self.inner.state.lock().missing_history.to_vec()
    }

    /// Exact expected byte count for any part in the authenticated inherited inventory.
    pub fn history_part_size(&self, seq: u64) -> Option<u64> {
        self.inner
            .history
            .as_ref()?
            .seed
            .parts
            .get(&seq)
            .map(|part| part.entry.size)
    }

    /// Install one authenticated inherited part. Returns false for an already published exact
    /// retry. A read view sees the new part and the cleared gap together.
    pub fn repair_history_part(&self, seq: u64, bytes: Vec<u8>) -> Result<bool> {
        if !self
            .replica_enrollment
            .is_some_and(|c| c.role == ReplicaRole::Secondary)
        {
            return Err(Error::invalid(
                "history repair requires the deferred secondary",
            ));
        }
        let inner = &self.inner;
        let history = inner
            .history
            .as_ref()
            .ok_or_else(|| Error::invalid("store has no deferred history"))?;
        let part = history
            .seed
            .parts
            .get(&seq)
            .ok_or_else(|| Error::invalid("unknown inherited part sequence"))?;
        if part.entry.size != bytes.len() as u64
            || part.sha256 != <[u8; 32]>::from(Sha256::digest(&bytes))
        {
            return Err(Error::invalid(
                "history repair part size or SHA-256 does not match the seed",
            ));
        }
        check_ok(inner)?;
        // Do the full content check before taking the checkpoint/compaction publication lock.
        // Source series are immutable and their IDs remain reserved even if the live head rotates.
        let decoded = Part::<F::File>::from_mem(bytes)?;
        part.verify(&decoded, |sid| check_series(&history.series, sid))?;
        let PartData::Mem(bytes) = decoded.data else {
            unreachable!("part was decoded from memory")
        };

        let _ck = inner.ckpt_lock.lock();
        check_ok(inner)?;
        if inner.stop.load(Ordering::SeqCst) {
            return Err(Error::Closed);
        }
        let mut manifest = {
            let state = inner.state.lock();
            if state
                .missing_history
                .binary_search_by_key(&seq, |p| p.seq)
                .is_err()
            {
                return Ok(false);
            }
            state.manifest.clone()
        };
        let result = (|| {
            let temp = inner.data.join(PART_TEMP_NAME);
            let path = inner.data.join(part_name(seq));
            let file = inner
                .fs
                .open(&temp, Open::NEW)
                .map_err(|e| Error::io("create history part staging file", e))?;
            write_all_at(&file, &bytes, 0).map_err(|e| Error::io("write history part", e))?;
            file.sync_all()
                .map_err(|e| Error::io("sync history part", e))?;
            let stored = Part::open_file(file, seq, Some(part.entry.size))?;
            inner
                .fs
                .rename(&temp, &path)
                .map_err(|e| Error::io("publish history part file", e))?;
            inner
                .fs
                .sync_dir(&inner.data)
                .map_err(|e| Error::io("sync history part name", e))?;

            manifest.parts.push(part.entry.clone());
            manifest.parts.sort_by_key(|p| (p.day, p.gen_lo));
            publish(inner, &manifest)?;

            let mut state = inner.state.lock();
            state.manifest = manifest;
            let parts = Arc::make_mut(&mut state.disk)
                .entry(part.entry.day)
                .or_default();
            let i = parts.partition_point(|p| p.meta.gen_lo < part.entry.gen_lo);
            parts.insert(i, Arc::new(stored));
            state.missing_history = state
                .missing_history
                .iter()
                .copied()
                .filter(|p| p.seq != seq)
                .collect();
            Ok(true)
        })();
        if let Err(e) = &result {
            self.fail(e);
        }
        result
    }
}
