// SPDX-License-Identifier: Apache-2.0
//! Keep a bounded list of shared maps while a WAL tip advances during
//! identity paging. Changes to a label and its ID always move together.

use super::*;
use std::borrow::Cow;

#[derive(Clone, Debug, Default)]
pub(super) struct AllocatorOverlay {
    pub(super) identities: DeltaIdentityMap,
    pub(super) by_id: DeltaDefinitionsMap,
    // Only the overflow after the next installable cut combines maps.
    order: u8,
}

impl AllocatorOverlay {
    // Every edit already resolved aliases and origins against its base.
    // Replace matching identities with those resolved entries. Keep distinct
    // colliding labels and every older ID, even one no longer used for writes.
    fn append(&mut self, newer: Self) {
        debug_assert_eq!(self.order, newer.order);
        self.order += 1;
        for (id, definition) in newer.by_id {
            self.by_id.insert(id, definition);
        }
        for (fingerprint, mut entries) in newer.identities {
            if let Some(previous) = self.identities.get(&fingerprint) {
                for prior in previous {
                    if !entries
                        .iter()
                        .any(|e| e.scope_id == prior.scope_id && e.packed == prior.packed)
                    {
                        entries.push(prior.clone());
                    }
                }
            }
            self.identities.insert(fingerprint, entries);
        }
    }

    pub(super) fn is_empty(&self) -> bool {
        self.identities.is_empty() && self.by_id.is_empty()
    }

    pub(super) fn payload_bytes(&self) -> usize {
        self.identities
            .payload_bytes()
            .saturating_add(self.by_id.payload_bytes())
    }

    pub(super) fn small(&self) -> bool {
        self.identities.len() < 512 && self.by_id.len() < 512 && self.payload_bytes() <= 128 << 10
    }

    #[inline]
    pub(super) fn find(
        &self,
        fingerprint: u64,
        scope_id: ScopeId,
        packed: &[u8],
    ) -> Option<IdentityHit> {
        if self.identities.is_empty() {
            return None;
        }
        let entry = self
            .identities
            .get(&fingerprint)?
            .iter()
            .find(|entry| entry.scope_id == scope_id && entry.packed.as_ref() == packed)?;
        Some(IdentityHit {
            series_id: entry.series_id,
            first_origin: entry.first_origin,
            durable: entry.durable,
        })
    }

    pub(super) fn drain_into(&mut self, flat: &mut FlatAllocatorStore) {
        if !self.identities.is_empty() {
            let delta = std::mem::take(&mut self.identities);
            for (fp, entries) in delta {
                let mut retained = DeltaIdentityBucket::new();
                for mut entry in entries {
                    let by_id = self.by_id.occupied(entry.series_id);
                    let in_delta_by_id = by_id.is_some();
                    // Older maps drain in order. Combining maps replaces a
                    // matching entry with the newer edit, never the reverse.
                    // A later promotion of the same reservation preserves
                    // the original miss. Aliases still check the full key.
                    let applied = if entry.absent_from_base && in_delta_by_id {
                        flat.insert_missing(
                            fp,
                            entry.scope_id,
                            &entry.packed,
                            IdentityHit {
                                series_id: entry.series_id,
                                first_origin: entry.first_origin,
                                durable: entry.durable,
                            },
                            true,
                        )
                    } else {
                        flat.upsert_identity(
                            fp,
                            entry.scope_id,
                            &entry.packed,
                            entry.series_id,
                            entry.first_origin,
                            entry.durable,
                            in_delta_by_id,
                        )
                    };
                    if !applied {
                        entry.absent_from_base = false;
                        retained.push(entry);
                    } else if let Some(by_id) = by_id {
                        // A different version still needs the by-ID pass below.
                        by_id.remove_if(|def| {
                            def.first_origin == entry.first_origin && def.durable == entry.durable
                        });
                    }
                }
                if !retained.is_empty() {
                    self.identities.insert(fp, retained);
                }
            }
        }
        if !self.by_id.is_empty() {
            let delta_by_id = std::mem::take(&mut self.by_id);
            for (sid, def) in delta_by_id {
                if !flat.upsert_by_id_def(sid, &def) {
                    self.by_id.insert(sid, def);
                }
            }
        }
    }
}

impl PrimarySeriesAllocator {
    // The next build owns a stable prefix. Even a build delayed for many WAL
    // batches can install without comparing or copying the subsequent keys.
    pub(super) const CUT_MAPS: usize = 16;
    const MAX_FROZEN: usize = Self::CUT_MAPS + u64::BITS as usize;

    fn freeze_pending(&mut self) {
        let mut incoming = std::mem::take(&mut self.pending);
        // A delayed builder must never cause a growing map to be copied on
        // EVERY new batch. Outside the stable prefix use binary carries. Each
        // overflow order occurs at most once per 2^order incoming maps.
        while self.frozen.len() > Self::CUT_MAPS
            && self
                .frozen
                .last()
                .is_some_and(|last| last.order == incoming.order)
        {
            let mut older = self.frozen.pop().expect("matching order");
            Arc::make_mut(&mut older).append(Arc::unwrap_or_clone(incoming));
            incoming = older;
        }
        self.frozen.push(incoming);
    }

    pub(super) fn overlays(&self) -> impl DoubleEndedIterator<Item = &Arc<AllocatorOverlay>> {
        self.frozen.iter().chain(std::iter::once(&self.pending))
    }

    pub(super) fn edits(&mut self) -> &mut AllocatorOverlay {
        // Detach both directions at once. Small independent tips are cheaper
        // to copy. An existing prefix may be in a build with its promotions,
        // so preserve the exact tail in that case, too.
        if self.frozen.len() < Self::MAX_FROZEN
            && Arc::strong_count(&self.pending) > 1
            && !self.pending.is_empty()
            && (!self.frozen.is_empty() || !self.pending.small())
        {
            self.freeze_pending();
        }
        Arc::make_mut(&mut self.pending)
    }

    #[inline]
    pub(super) fn base_hit(
        &self,
        fingerprint: u64,
        scope_id: ScopeId,
        packed: &[u8],
    ) -> Option<IdentityHit> {
        self.base_hit_with_budget(fingerprint, scope_id, packed, 0)
    }

    #[inline]
    pub(super) fn base_hit_with_budget(
        &self,
        fingerprint: u64,
        scope_id: ScopeId,
        packed: &[u8],
        hot_budget: u64,
    ) -> Option<IdentityHit> {
        self.frozen
            .iter()
            .rev()
            .find_map(|older| older.find(fingerprint, scope_id, packed))
            .or_else(|| {
                self.flat
                    .find_with_budget(fingerprint, scope_id, packed, hot_budget)
            })
    }

    #[inline]
    pub(super) fn pending_definition(&self, id: SeriesId) -> Option<&PendingDefinition> {
        self.overlays().rev().find_map(|part| part.by_id.get(&id))
    }

    // Only used for equality. Normal lookups never materialize the union.
    pub(super) fn pending_by_id(&self) -> Cow<'_, DeltaDefinitionsMap> {
        if self.frozen.is_empty() {
            return Cow::Borrowed(&self.pending.by_id);
        }
        let mut merged = DeltaDefinitionsMap::default();
        for part in self.overlays() {
            for (&id, def) in part.by_id.iter() {
                merged.insert(id, def.clone());
            }
        }
        Cow::Owned(merged)
    }

    pub(super) fn writable_flat(&mut self) -> Option<&mut FlatAllocatorStore> {
        if !self.frozen.is_empty() || !self.pending.is_empty() {
            return None;
        }
        Arc::get_mut(&mut self.flat)
    }

    /// Drain in write order only while both the flat index and the next
    /// edit are unique. Stop at a reader or a retained overflow row.
    pub fn flush_fast_index_if_unique(&mut self) {
        if self.pending.is_empty() && self.frozen.is_empty() {
            return;
        }
        let Some(flat) = Arc::get_mut(&mut self.flat) else {
            return;
        };
        let mut drained = 0;
        for older in &mut self.frozen {
            let Some(part) = Arc::get_mut(older) else {
                break;
            };
            part.drain_into(flat);
            if !part.is_empty() {
                break;
            }
            drained += 1;
        }
        self.frozen.drain(..drained);
        if self.frozen.is_empty() {
            if let Some(current) = Arc::get_mut(&mut self.pending) {
                current.drain_into(flat);
            }
        }
    }
}
