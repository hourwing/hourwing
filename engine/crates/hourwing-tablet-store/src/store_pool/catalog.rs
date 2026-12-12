// SPDX-License-Identifier: Apache-2.0

//! Integration of catalog generations with the pool's durable WAL and manifest cuts.

use super::*;
use crate::manifest::{publish_manifest_v2, CatalogEdit, CatalogPublication, CatalogRoot};
use hourwing_tablet_contract::SeriesDefinitionsSnapshot;
use std::io::ErrorKind;

type DirtyDefinitions = Arc<BTreeMap<SeriesId, u64>>;

enum Edit {
    Upsert(SeriesDefinitionsSnapshot, DirtyDefinitions),
    Replace(SeriesDefinitionsSnapshot, DirtyDefinitions),
    Remove,
}

/// An immutable catalog cut. The pool permits WAL appends while this cut is being written.
pub(super) struct CatalogCut {
    prior: Option<Arc<CatalogRoot>>,
    edits: BTreeMap<TabletId, Edit>,
}

pub(super) fn apply_definition(
    directory: &mut Arc<ReplicaSeriesDirectory>,
    definition: &SeriesDef,
) -> Result<bool> {
    if directory.has_exact_definition_at_or_earlier(definition) {
        // Identical definitions carried by replication do not dirty a page or copy the directory.
        return Ok(false);
    }
    Arc::make_mut(directory).apply_series_def(definition.clone())?;
    Ok(true)
}

impl DiskTabletState {
    pub(super) fn mark_dirty_definitions(&mut self, changed: Vec<SeriesId>, node_lsn: u64) {
        if self.track_dirty_defs && !changed.is_empty() {
            Arc::make_mut(&mut self.dirty_defs)
                .extend(changed.into_iter().map(|id| (id, node_lsn)));
        }
    }

    pub(super) fn apply_durable_definition(
        &mut self,
        definition: &SeriesDef,
        node_lsn: u64,
    ) -> Result<()> {
        if apply_definition(&mut self.directory, definition)? && self.track_dirty_defs {
            Arc::make_mut(&mut self.dirty_defs).insert(definition.series_id, node_lsn);
        }
        Ok(())
    }

    pub(super) fn retain_dirty_definitions_after(&mut self, node_lsn: u64) {
        if !self.dirty_defs.is_empty() {
            Arc::make_mut(&mut self.dirty_defs).retain(|_, lsn| *lsn > node_lsn);
        }
    }
}

impl CatalogCut {
    pub(super) fn capture(
        prior: Option<Arc<CatalogRoot>>,
        tablets: &BTreeMap<TabletId, DiskTabletState>,
        changed: &[TabletId],
    ) -> Self {
        let mut edits = BTreeMap::new();
        for (&id, tablet) in tablets {
            if prior.is_none() || changed.contains(&id) {
                edits.insert(
                    id,
                    Edit::Replace(
                        tablet.directory.definitions_snapshot(),
                        tablet.dirty_defs.clone(),
                    ),
                );
            } else if !tablet.dirty_defs.is_empty() {
                edits.insert(
                    id,
                    Edit::Upsert(
                        tablet.directory.definitions_snapshot(),
                        tablet.dirty_defs.clone(),
                    ),
                );
            }
        }
        if prior.is_some() {
            for &id in changed {
                if !tablets.contains_key(&id) {
                    edits.insert(id, Edit::Remove);
                }
            }
        }
        Self { prior, edits }
    }

    pub(super) fn publish<'p, F: Fs + 'p>(
        &self,
        fs: &F,
        root: &Path,
        snapshot: &NodeManifestSnapshot,
        new_outputs: impl Into<crate::manifest::PartOutputs<'p, F>>,
        zstd_level: i32,
    ) -> Result<CatalogPublication> {
        let mut edits = Vec::with_capacity(self.edits.len());
        for (&id, edit) in &self.edits {
            let edit = match edit {
                Edit::Upsert(directory, dirty) => {
                    if dirty.iter().any(|(series, &lsn)| {
                        lsn > snapshot.manifest_node_lsn || !directory.contains_series(*series)
                    }) {
                        return Err(ContractError::CorruptFormat(
                            "catalog upsert is outside its durable manifest cut",
                        ));
                    }
                    CatalogEdit::Upsert(Box::new(dirty.keys().filter_map(|id| directory.get(*id))))
                }
                // ReplicaSeriesDirectory is ordered by ID. Replacements include empty tablets.
                Edit::Replace(directory, _) => CatalogEdit::Replace(Box::new(directory.all_defs())),
                Edit::Remove => CatalogEdit::Remove,
            };
            edits.push((id, edit));
        }
        publish_manifest_v2(
            fs,
            root,
            snapshot,
            self.prior.as_deref(),
            edits,
            new_outputs,
            zstd_level,
        )
    }

    pub(super) fn acknowledge(
        &self,
        tablets: &mut BTreeMap<TabletId, DiskTabletState>,
        node_lsn: u64,
    ) {
        for (&id, edit) in &self.edits {
            let captured = match edit {
                Edit::Upsert(_, captured) | Edit::Replace(_, captured) => captured,
                Edit::Remove => continue,
            };
            if let Some(tablet) = tablets.get_mut(&id) {
                if Arc::ptr_eq(&tablet.dirty_defs, captured) {
                    // The cut holds a reference so the retired map is dropped outside the lock.
                    tablet.dirty_defs = Arc::new(BTreeMap::new());
                } else {
                    tablet.retain_dirty_definitions_after(node_lsn);
                }
            }
        }
    }
}

pub(super) fn remove_obsolete_catalog_files<F: Fs>(
    publication: &CatalogPublication,
    fs: &F,
    root: &Path,
) -> Result<()> {
    let mut removed = false;
    publication.visit_obsolete_catalog_files(fs, root, |path| {
        match fs.unlink(path) {
            Ok(()) => removed = true,
            Err(e) if e.kind() == ErrorKind::NotFound => {}
            Err(e) => {
                return Err(ContractError::StorageIo(format!(
                    "unlink obsolete catalog file {}: {e}",
                    path.display(),
                )));
            }
        }
        Ok(())
    })?;
    if removed {
        fs.sync_dir(root).map_err(|e| {
            ContractError::StorageIo(format!("sync_dir after catalog cleanup: {e}"))
        })?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use hourwing_faultfs::CrashFs;
    use hourwing_tablet_contract::{SimClock, SlotRange};

    #[test]
    fn acknowledged_catalog_cut_keeps_newer_changes_to_the_same_id() {
        let tid = TabletId(1);
        let slots = SlotRange::new(0, 127).unwrap();
        let mut pool = PersistentTabletPool::open(
            CrashFs::new(),
            "/catalog",
            Arc::new(SimClock::new(0)),
            TabletPoolConfig::default(),
        )
        .unwrap();
        pool.enable_catalog_v2();
        let mut tablet = pool
            .new_registered_state(TabletRegistration::standard(
                ScopeGroupId::SHARED,
                tid,
                slots,
                Epoch(1),
                TabletRole::Secondary,
                CoverageManifest::new_full(ScopeGroupId::SHARED, tid, slots, Epoch(1)),
            ))
            .unwrap();

        let mut one = SeriesDef {
            scope_id: ScopeId(2),
            series_id: SeriesId::encode(SlotId(1), 1).unwrap(),
            canonical_labels: vec![CanonicalLabel::new("__name__", "one").unwrap()],
            first_origin: OriginSeq::new(Epoch(1), TabletSeq(8), 0),
        };
        let two = SeriesDef {
            series_id: SeriesId::encode(SlotId(1), 2).unwrap(),
            canonical_labels: vec![CanonicalLabel::new("__name__", "two").unwrap()],
            ..one.clone()
        };
        tablet.apply_durable_definition(&one, 10).unwrap();
        tablet.apply_durable_definition(&two, 10).unwrap();
        let mut tablets = BTreeMap::from([(tid, tablet)]);
        let cut = CatalogCut::capture(None, &tablets, &[]);

        let live = tablets.get_mut(&tid).unwrap();
        let Edit::Replace(directory, captured) = &cut.edits[&tid] else {
            panic!("V1 conversion requires a complete definition stream");
        };
        assert!(Arc::ptr_eq(&live.dirty_defs, captured));
        one.first_origin = OriginSeq::new(Epoch(1), TabletSeq(7), 0);
        live.apply_durable_definition(&one, 11).unwrap();
        live.apply_durable_definition(&one, 12).unwrap();
        assert_eq!(captured.get(&one.series_id), Some(&10));
        assert_eq!(
            directory
                .get(one.series_id)
                .unwrap()
                .first_origin
                .tablet_seq,
            8
        );
        cut.acknowledge(&mut tablets, 10);
        assert!(tablets[&tid]
            .dirty_defs
            .iter()
            .map(|(&id, &lsn)| (id, lsn))
            .eq([(one.series_id, 11)]));
    }

    #[test]
    fn rejected_replica_frame_leaves_no_tentative_definition_or_dirty_entry() {
        let tid = TabletId(1);
        let slots = SlotRange::new(0, 127).unwrap();
        let epoch = Epoch(1);
        let scope = ScopeId(2);
        let mut pool = PersistentTabletPool::open(
            CrashFs::new(),
            "/replica",
            Arc::new(SimClock::new(0)),
            TabletPoolConfig::default(),
        )
        .unwrap();
        pool.register_tablet(TabletRegistration::standard(
            ScopeGroupId::SHARED,
            tid,
            slots,
            epoch,
            TabletRole::Secondary,
            CoverageManifest::new_full(ScopeGroupId::SHARED, tid, slots, epoch),
        ))
        .unwrap();
        pool.enable_catalog_v2();

        let series = SeriesId::encode(SlotId(1), 1).unwrap();
        let definition = SeriesDef::new(
            scope,
            series,
            vec![CanonicalLabel::new("__name__", "replica").unwrap()],
            OriginSeq::new(epoch, TabletSeq::FIRST, 0),
        )
        .unwrap();
        let mut frame = TabletReplicateFrame {
            tablet_id: tid,
            epoch,
            scope_id: scope,
            tablet_seq: TabletSeq::FIRST,
            sub_batch_id: hourwing_tablet_contract::SubBatchId(1),
            payload_sha256: [1; 32],
            piggybacked_committed_seq: TabletSeq::FIRST,
            inline_series_defs: vec![definition.clone()],
            samples: vec![TimedSample {
                series_id: series,
                timestamp_ms: 1,
                start_timestamp_ms: 0,
                value: hourwing_tablet_contract::SampleValue::Float(1.0),
                origin: OriginSeq::new(epoch, TabletSeq(2), 0),
            }],
        };
        let expected_lsn = pool.wal.next_node_lsn();
        let bad = pool.apply_node_replicate_batch(NodeReplicateBatch {
            frames: vec![frame.clone()],
        });
        assert!(bad.results[0].is_err());
        assert!(pool.tablets[&tid].directory.get(series).is_none());
        assert!(pool.tablets[&tid].dirty_defs.is_empty());
        assert_eq!(pool.wal.next_node_lsn(), expected_lsn);

        frame.samples[0].origin = definition.first_origin;
        let good = pool.apply_node_replicate_batch(NodeReplicateBatch {
            frames: vec![frame],
        });
        assert!(good.results[0].is_ok());
        assert_eq!(pool.tablets[&tid].directory.get(series), Some(definition));
        assert_eq!(
            pool.tablets[&tid].dirty_defs.get(&series),
            Some(&expected_lsn)
        );
    }
}
