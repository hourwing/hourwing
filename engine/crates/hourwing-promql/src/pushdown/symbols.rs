//! Interned `u32` symbol table abstractions and zero-`BTreeMap` streaming series cursors.

use super::PushdownError;
use crate::Sample;
use std::collections::HashMap;

/// Compact tablet-local `u32` symbol identifier for label names and values.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct SymbolId(pub u32);

/// Resolves tablet-local `SymbolId`s to UTF-8 string slices without allocating.
pub trait SymbolResolver {
    /// Resolve `id` to its UTF-8 label name or value.
    fn resolve(&self, id: SymbolId) -> Option<&str>;

    /// Reverse-lookup `text` into its tablet-local `SymbolId` when supported.
    fn lookup(&self, _text: &str) -> Option<SymbolId> {
        None
    }

    /// Return `true` when `lookup` is authoritative (`None` guarantees no series in this tablet
    /// carries `text`). Enables `O(1)` pre-bound `u32` matcher & grouping projection.
    fn has_reverse_index(&self) -> bool {
        false
    }
}

/// In-memory bidirectional `SymbolId <-> String` symbol table supporting both sequential
/// interning and arbitrary/shuffled `SymbolId` assignments per tablet.
#[derive(Debug, Clone, Default)]
pub struct SymbolDictionary {
    dense: Vec<Option<String>>,
    sparse: HashMap<SymbolId, String>,
    by_str: HashMap<String, SymbolId>,
    next_id: u32,
}

/// Alias matching tablet storage nomenclature.
pub type TabletSymbolTable = SymbolDictionary;

const DENSE_LIMIT: u32 = 1 << 20;

impl SymbolDictionary {
    pub fn new() -> Self {
        Self::default()
    }

    /// Number of distinct symbols registered in this dictionary.
    pub fn len(&self) -> usize {
        self.by_str.len()
    }

    pub fn is_empty(&self) -> bool {
        self.by_str.is_empty()
    }

    /// Intern `text`, returning its existing `SymbolId` or assigning the next unused `SymbolId`.
    pub fn intern(&mut self, text: &str) -> SymbolId {
        if let Some(&existing) = self.by_str.get(text) {
            return existing;
        }
        while self.contains_id(SymbolId(self.next_id)) {
            self.next_id = self.next_id.wrapping_add(1);
        }
        let id = SymbolId(self.next_id);
        self.next_id = self.next_id.wrapping_add(1);
        self.store_unchecked(id, text.to_owned());
        id
    }

    /// Insert an explicit `(id, text)` mapping (useful when loading persisted or shuffled tables).
    pub fn insert_with_id(
        &mut self,
        id: SymbolId,
        text: impl Into<String>,
    ) -> Result<(), PushdownError> {
        let text = text.into();
        if let Some(existing) = self.resolve(id) {
            if existing == text {
                return Ok(());
            }
            return Err(PushdownError::Codec(format!(
                "conflicting symbol id {} for {:?} vs {:?}",
                id.0, existing, text
            )));
        }
        if let Some(&existing_id) = self.by_str.get(&text) {
            if existing_id != id {
                return Err(PushdownError::Codec(format!(
                    "duplicate symbol text {:?} mapped to {} and {}",
                    text, existing_id.0, id.0
                )));
            }
        }
        self.store_unchecked(id, text);
        Ok(())
    }

    fn contains_id(&self, id: SymbolId) -> bool {
        if id.0 < DENSE_LIMIT {
            self.dense
                .get(id.0 as usize)
                .and_then(Option::as_ref)
                .is_some()
        } else {
            self.sparse.contains_key(&id)
        }
    }

    fn store_unchecked(&mut self, id: SymbolId, text: String) {
        self.by_str.insert(text.clone(), id);
        if id.0 < DENSE_LIMIT {
            let idx = id.0 as usize;
            if self.dense.len() <= idx {
                self.dense.resize(idx + 1, None);
            }
            self.dense[idx] = Some(text);
        } else {
            self.sparse.insert(id, text);
        }
    }
}

impl SymbolResolver for SymbolDictionary {
    fn resolve(&self, id: SymbolId) -> Option<&str> {
        if id.0 < DENSE_LIMIT {
            self.dense.get(id.0 as usize).and_then(Option::as_deref)
        } else {
            self.sparse.get(&id).map(String::as_str)
        }
    }

    fn lookup(&self, text: &str) -> Option<SymbolId> {
        self.by_str.get(text).copied()
    }

    fn has_reverse_index(&self) -> bool {
        true
    }
}

/// Compact projected grouping key in tablet-local `SymbolId` space (sorted by `name_id`).
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct InternedGroupKey(pub Vec<(SymbolId, SymbolId)>);

impl std::borrow::Borrow<[(SymbolId, SymbolId)]> for InternedGroupKey {
    fn borrow(&self) -> &[(SymbolId, SymbolId)] {
        &self.0
    }
}

impl InternedGroupKey {
    pub const fn empty() -> Self {
        Self(Vec::new())
    }

    pub fn heap_bytes(&self) -> usize {
        self.0.capacity() * std::mem::size_of::<(SymbolId, SymbolId)>()
    }
}

/// Borrowed view of a single time series during streaming tablet scan.
///
/// Zero `String` or `BTreeMap` decoding is required: `labels` carries `(name_id, value_id)` pairs
/// in the tablet's local `SymbolId` space, and `samples` carries ordered unique-timestamp samples.
#[derive(Debug, Clone, Copy)]
pub struct InternedSeries<'a> {
    pub labels: &'a [(SymbolId, SymbolId)],
    pub samples: &'a [Sample],
}

/// Owned representation of an interned tablet series for in-memory fixtures and tests.
#[derive(Debug, Clone)]
pub struct OwnedInternedSeries {
    pub labels: Vec<(SymbolId, SymbolId)>,
    pub samples: Vec<Sample>,
}

impl OwnedInternedSeries {
    pub fn as_borrowed(&self) -> InternedSeries<'_> {
        InternedSeries {
            labels: &self.labels,
            samples: &self.samples,
        }
    }
}

/// Lending cursor over a tablet's interned series stream.
///
/// Storage implementations can reuse a single scratch `Vec<(SymbolId, SymbolId)>` and
/// `Vec<Sample>` across `next_series` calls without per-series heap allocations.
pub trait InternedSeriesCursor {
    fn next_series(&mut self) -> Result<Option<InternedSeries<'_>>, PushdownError>;
}

/// Cursor adapter over a slice of `OwnedInternedSeries`.
#[derive(Debug)]
pub struct SliceSeriesCursor<'a> {
    series: &'a [OwnedInternedSeries],
    index: usize,
}

impl<'a> SliceSeriesCursor<'a> {
    pub const fn new(series: &'a [OwnedInternedSeries]) -> Self {
        Self { series, index: 0 }
    }
}

impl InternedSeriesCursor for SliceSeriesCursor<'_> {
    fn next_series(&mut self) -> Result<Option<InternedSeries<'_>>, PushdownError> {
        let Some(item) = self.series.get(self.index) else {
            return Ok(None);
        };
        self.index += 1;
        Ok(Some(item.as_borrowed()))
    }
}
