// SPDX-License-Identifier: Apache-2.0
//! A WAL tip can advance while its identity pages are being built. Keep one
//! immutable prefix and one writable suffix, never a chain of old generations.
//! A suffix shadows the prefix in both directions, including alias and origin
//! corrections. A page builder may replace the prefix without touching it.

use super::*;
use std::borrow::Cow;

#[derive(Clone, Debug, Default)]
pub(super) struct AllocatorOverlay {
    pub(super) identities: DeltaIdentityMap,
    pub(super) by_id: DeltaDefinitionsMap,
}

impl AllocatorOverlay {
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

    fn drain_into(&mut self, flat: &mut FlatAllocatorStore) {
        if !self.identities.is_empty() {
            let delta = std::mem::take(&mut self.identities);
            for (fp, entries) in delta {
                let mut retained = Vec::new();
                for entry in entries {
                    let in_delta_by_id = self.by_id.contains_key(&entry.series_id);
                    if !flat.upsert_identity(
                        fp,
                        entry.scope_id,
                        &entry.packed,
                        entry.series_id,
                        entry.first_origin,
                        entry.durable,
                        in_delta_by_id,
                    ) {
                        retained.push(entry);
                    } else if in_delta_by_id {
                        // Keep the by-ID entry if its `first_origin` differs from `entry.first_origin`.
                        if let Some(def) = self.by_id.get(&entry.series_id) {
                            if def.first_origin == entry.first_origin {
                                self.by_id.remove(&entry.series_id);
                            }
                        }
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
    pub(super) fn prefix(&self) -> &Arc<AllocatorOverlay> {
        self.frozen.as_ref().unwrap_or(&self.pending)
    }

    pub(super) fn edits(&mut self) -> &mut AllocatorOverlay {
        // A builder or earlier WAL batch may hold the large current overlay.
        // Move both lookup directions together before modifying either one.
        if self.frozen.is_none() && Arc::strong_count(&self.pending) > 1 && !self.pending.small() {
            self.frozen = Some(std::mem::take(&mut self.pending));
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
        self.frozen
            .as_ref()
            .and_then(|older| older.find(fingerprint, scope_id, packed))
            .or_else(|| self.flat.find(fingerprint, scope_id, packed))
    }

    #[inline]
    pub(super) fn pending_definition(&self, id: SeriesId) -> Option<&PendingDefinition> {
        self.pending
            .by_id
            .get(&id)
            .or_else(|| self.frozen.as_ref()?.by_id.get(&id))
    }

    // Only used for equality. Normal lookups never materialize the union.
    pub(super) fn pending_by_id(&self) -> Cow<'_, DeltaDefinitionsMap> {
        let Some(frozen) = &self.frozen else {
            return Cow::Borrowed(&self.pending.by_id);
        };
        let mut merged = frozen.by_id.clone();
        for (&id, def) in self.pending.by_id.iter() {
            merged.insert(id, def.clone());
        }
        Cow::Owned(merged)
    }

    pub(super) fn writable_flat(&mut self) -> Option<&mut FlatAllocatorStore> {
        if self.frozen.is_some() || !self.pending.is_empty() {
            return None;
        }
        Arc::get_mut(&mut self.flat)
    }

    /// Drain changes in prefix order if neither a reader nor a builder
    /// needs the prior state. A retained entry keeps the suffix separate.
    pub fn flush_fast_index_if_unique(&mut self) {
        if self.pending.is_empty() && self.frozen.is_none() {
            return;
        }
        let Some(flat) = Arc::get_mut(&mut self.flat) else {
            return;
        };
        if let Some(older) = &mut self.frozen {
            let Some(prefix) = Arc::get_mut(older) else {
                return;
            };
            prefix.drain_into(flat);
            if !prefix.is_empty() {
                return;
            }
            self.frozen = None;
        }
        if let Some(current) = Arc::get_mut(&mut self.pending) {
            current.drain_into(flat);
        }
    }
}
