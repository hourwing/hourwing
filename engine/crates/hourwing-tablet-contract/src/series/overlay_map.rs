// SPDX-License-Identifier: Apache-2.0
//! Keep a running payload count for the writable overlay. In particular,
//! a metrics scrape or a maintenance admission check must not walk label
//! strings under the pool lock.

use super::{CanonicalLabel, DeltaIdentityEntry, PendingDefinition, SeriesDef};
use std::collections::BTreeMap;
use std::ops::Deref;
use std::sync::Arc;

pub(super) trait Payload {
    fn payload_bytes(&self) -> usize;
}

impl Payload for Arc<SeriesDef> {
    fn payload_bytes(&self) -> usize {
        self.canonical_labels
            .iter()
            .map(|label| size_of::<CanonicalLabel>() + label.name.len() + label.value.len())
            .sum()
    }
}

impl Payload for PendingDefinition {
    fn payload_bytes(&self) -> usize {
        // Either map may outlive the other. Budget each independently.
        size_of::<Self>() + self.packed.len()
    }
}

impl Payload for Vec<DeltaIdentityEntry> {
    fn payload_bytes(&self) -> usize {
        self.iter()
            .map(|entry| size_of::<DeltaIdentityEntry>() + entry.packed.len())
            .sum()
    }
}

#[derive(Debug, Clone, PartialEq)]
pub(super) struct OverlayMap<K, V> {
    values: BTreeMap<K, V>,
    bytes: usize,
}

impl<K, V> Default for OverlayMap<K, V> {
    fn default() -> Self {
        Self {
            values: BTreeMap::new(),
            bytes: 0,
        }
    }
}

impl<K: Ord, V: Payload> OverlayMap<K, V> {
    pub(super) fn payload_bytes(&self) -> usize {
        self.bytes
    }

    pub(super) fn insert(&mut self, key: K, value: V) {
        let bytes = value.payload_bytes();
        if let Some(prior) = self.values.insert(key, value) {
            self.bytes -= prior.payload_bytes();
        }
        self.bytes += bytes;
    }

    pub(super) fn remove(&mut self, key: &K) {
        if let Some(prior) = self.values.remove(key) {
            self.bytes -= prior.payload_bytes();
        }
    }

    pub(super) fn modify<R>(&mut self, key: &K, change: impl FnOnce(&mut V) -> R) -> Option<R> {
        let value = self.values.get_mut(key)?;
        let prior = value.payload_bytes();
        let result = change(value);
        self.bytes = self.bytes - prior + value.payload_bytes();
        Some(result)
    }
}

// No DerefMut. All updates must go through the accounting methods.
impl<K, V> Deref for OverlayMap<K, V> {
    type Target = BTreeMap<K, V>;
    fn deref(&self) -> &Self::Target {
        &self.values
    }
}

impl<K, V> IntoIterator for OverlayMap<K, V> {
    type Item = (K, V);
    type IntoIter = std::collections::btree_map::IntoIter<K, V>;
    fn into_iter(self) -> Self::IntoIter {
        self.values.into_iter()
    }
}
