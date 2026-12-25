// SPDX-License-Identifier: Apache-2.0
//! Exact two-hour activity tracking. Adjacent IDs frequently share the
//! same tenant and expiry. A bitmap holds up to 64 of them, while per-series
//! schema IDs live in an O(1) per-block table so governance never fragments
//! `(scope, expiry)` groups.
use super::{FastEntry, FastHashMap, FastHashSet, ScopeId, SeriesId};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct Stamp {
    pub scope: ScopeId,
    /// Interned `(scope, __name__, sorted_label_names)` schema ID (`0` = unknown / overflow).
    pub schema_id: u32,
    pub expiry: i64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct GroupKey {
    scope: ScopeId,
    expiry: i64,
}

struct Group {
    key: GroupKey,
    mask: u64,
}

const _: () = assert!(size_of::<Stamp>() == 16 && size_of::<Group>() == 24);

pub(super) fn split(id: SeriesId) -> (u64, u64) {
    (id.0 >> 6, 1 << (id.0 & 63))
}

/// Compact O(1) schema-ID storage for the 64 slots of one `ActiveBlocks` block.
/// Zero heap allocation when all active series in the block share one schema ID
/// (including `0` when governance is disabled).
enum BlockSchemas {
    Uniform(u32),
    U16(Box<[u16; 64]>),
    U32(Box<[u32; 64]>),
}

impl Default for BlockSchemas {
    #[inline]
    fn default() -> Self {
        Self::Uniform(0)
    }
}

impl BlockSchemas {
    #[inline]
    fn get(&self, slot: usize) -> u32 {
        match self {
            Self::Uniform(sid) => *sid,
            Self::U16(arr) => u32::from(arr[slot]),
            Self::U32(arr) => arr[slot],
        }
    }

    #[inline]
    fn heap_bytes(&self) -> usize {
        match self {
            Self::Uniform(_) => 0,
            Self::U16(_) => size_of::<[u16; 64]>(),
            Self::U32(_) => size_of::<[u32; 64]>(),
        }
    }

    #[inline]
    fn set(&mut self, prev_union_mask: u64, slot: usize, sid: u32, group_bytes: &mut usize) {
        let bit = 1u64 << slot;
        if prev_union_mask == 0 || prev_union_mask == bit {
            let old_bytes = self.heap_bytes();
            if old_bytes != 0 {
                *group_bytes -= old_bytes;
            }
            *self = Self::Uniform(sid);
            return;
        }
        match self {
            Self::Uniform(cur) if *cur == sid => {}
            Self::Uniform(cur) => {
                let old = *cur;
                if old <= u32::from(u16::MAX) && sid <= u32::from(u16::MAX) {
                    let mut arr = Box::new([old as u16; 64]);
                    arr[slot] = sid as u16;
                    *self = Self::U16(arr);
                    *group_bytes += size_of::<[u16; 64]>();
                } else {
                    let mut arr = Box::new([old; 64]);
                    arr[slot] = sid;
                    *self = Self::U32(arr);
                    *group_bytes += size_of::<[u32; 64]>();
                }
            }
            Self::U16(arr) => {
                if sid <= u32::from(u16::MAX) {
                    arr[slot] = sid as u16;
                } else {
                    let mut arr32 = Box::new([0u32; 64]);
                    for (dst, &src) in arr32.iter_mut().zip(arr.iter()) {
                        *dst = u32::from(src);
                    }
                    arr32[slot] = sid;
                    *self = Self::U32(arr32);
                    *group_bytes += size_of::<[u32; 64]>() - size_of::<[u16; 64]>();
                }
            }
            Self::U32(arr) => {
                arr[slot] = sid;
            }
        }
    }
}

#[derive(Default)]
struct BlockEntry {
    union_mask: u64,
    groups: Vec<Group>,
    schemas: BlockSchemas,
}

#[derive(Default)]
pub(super) struct ActiveBlocks {
    blocks: FastHashMap<u64, BlockEntry>,
    len: usize,
    group_bytes: usize,
}

pub(super) enum Update {
    Unchanged,
    Added {
        schema_id: u32,
    },
    Extended {
        remove_deadline: Option<i64>,
        /// Set when an existing active entry with `schema_id == 0` was upgraded to a concrete schema.
        upgraded_schema: Option<u32>,
    },
}

impl ActiveBlocks {
    pub(super) fn len(&self) -> usize {
        self.len
    }

    #[cfg(test)]
    pub(super) fn capacity(&self) -> usize {
        self.blocks.capacity()
    }

    pub(super) fn buffer_bytes(&self) -> usize {
        self.blocks.allocation_size() + self.group_bytes
    }

    #[inline]
    pub(super) fn get(&self, id: &SeriesId) -> Option<Stamp> {
        let (key, bit) = split(*id);
        let entry = self.blocks.get(&key)?;
        if (entry.union_mask & bit) == 0 {
            return None;
        }
        let g = entry.groups.iter().find(|group| group.mask & bit != 0)?;
        let slot = (id.0 & 63) as usize;
        Some(Stamp {
            scope: g.key.scope,
            schema_id: entry.schemas.get(slot),
            expiry: g.key.expiry,
        })
    }

    // Groups in a block have disjoint masks. Even adversarial scopes or
    // arbitrary future timestamps require at most 64 `(scope, expiry)` groups per block.
    pub(super) fn mark(
        &mut self,
        id: SeriesId,
        scope: ScopeId,
        expiry: i64,
        schema_id: Option<u32>,
    ) -> (u64, Update) {
        self.mark_with_lazy_schema(id, scope, expiry, |_| schema_id)
    }

    /// Single-lookup variant of `mark`: passes the existing `Option<Stamp>` (if any) to
    /// `resolve_schema` so callers can resolve schemas / record churn without probing `blocks` twice.
    pub(super) fn mark_with_lazy_schema(
        &mut self,
        id: SeriesId,
        scope: ScopeId,
        expiry: i64,
        resolve_schema: impl FnOnce(Option<Stamp>) -> Option<u32>,
    ) -> (u64, Update) {
        let (key, bit) = split(id);
        let slot = (id.0 & 63) as usize;
        let entry = self.blocks.entry(key).or_default();
        let (target_key, update) = if (entry.union_mask & bit) != 0 {
            let previous = entry.groups.iter().position(|g| g.mask & bit != 0);
            if let Some(i) = previous {
                let old_key = entry.groups[i].key;
                debug_assert_eq!(old_key.scope, scope);
                let old_sid = entry.schemas.get(slot);
                let old_stamp = Stamp {
                    scope: old_key.scope,
                    schema_id: old_sid,
                    expiry: old_key.expiry,
                };
                let schema_id = resolve_schema(Some(old_stamp));
                let upgraded = (old_sid == 0)
                    .then(|| schema_id.filter(|&s| s != 0))
                    .flatten();
                let final_expiry = old_key.expiry.max(expiry);
                if final_expiry == old_key.expiry && upgraded.is_none() {
                    return (key, Update::Unchanged);
                }
                if let Some(new_sid) = upgraded {
                    entry
                        .schemas
                        .set(entry.union_mask, slot, new_sid, &mut self.group_bytes);
                }
                if final_expiry == old_key.expiry {
                    return (
                        key,
                        Update::Extended {
                            remove_deadline: None,
                            upgraded_schema: upgraded,
                        },
                    );
                }
                entry.groups[i].mask &= !bit;
                let remove_deadline = if entry.groups[i].mask == 0 {
                    entry.groups.swap_remove(i);
                    (!entry.groups.iter().any(|g| g.key.expiry == old_key.expiry))
                        .then_some(old_key.expiry)
                } else {
                    None
                };
                (
                    GroupKey {
                        scope,
                        expiry: final_expiry,
                    },
                    Update::Extended {
                        remove_deadline,
                        upgraded_schema: upgraded,
                    },
                )
            } else {
                let schema_id = resolve_schema(None);
                let sid = schema_id.unwrap_or(0);
                let prev_union = entry.union_mask;
                entry.union_mask |= bit;
                entry
                    .schemas
                    .set(prev_union, slot, sid, &mut self.group_bytes);
                self.len += 1;
                (GroupKey { scope, expiry }, Update::Added { schema_id: sid })
            }
        } else {
            let schema_id = resolve_schema(None);
            let sid = schema_id.unwrap_or(0);
            let prev_union = entry.union_mask;
            entry.union_mask |= bit;
            entry
                .schemas
                .set(prev_union, slot, sid, &mut self.group_bytes);
            self.len += 1;
            (GroupKey { scope, expiry }, Update::Added { schema_id: sid })
        };
        let groups = &mut entry.groups;
        if let Some(group) = groups.iter_mut().find(|g| g.key == target_key) {
            group.mask |= bit;
            // Refreshing staggered IDs can coalesce every old stamp without
            // running an expiry sweep. Do not pin that peak indefinitely.
            let old = groups.capacity();
            if old > (groups.len() * 4).max(4) {
                groups.shrink_to(groups.len() * 2);
                self.group_bytes -= (old - groups.capacity()) * size_of::<Group>();
            }
        } else {
            let old = groups.capacity();
            if old == 0 {
                groups.reserve_exact(1);
            }
            groups.push(Group {
                key: target_key,
                mask: bit,
            });
            self.group_bytes += (groups.capacity() - old) * size_of::<Group>();
        }
        (key, update)
    }

    pub(super) fn expire(
        &mut self,
        key: u64,
        deadline: i64,
        mut remove: impl FnMut(ScopeId, u32, u64, u64),
    ) {
        let FastEntry::Occupied(mut entry) = self.blocks.entry(key) else {
            debug_assert!(false, "expiry points to an absent block");
            return;
        };
        let block = entry.get_mut();
        let old = block.groups.capacity();
        let mut cleared_mask = 0u64;
        let schemas = &block.schemas;
        block.groups.retain(|g| {
            if g.key.expiry != deadline {
                return true;
            }
            let count = g.mask.count_ones();
            self.len -= count as usize;
            cleared_mask |= g.mask;
            match schemas {
                BlockSchemas::Uniform(sid) => {
                    remove(g.key.scope, *sid, g.mask, u64::from(count));
                }
                BlockSchemas::U16(_) | BlockSchemas::U32(_) => {
                    let mut buckets: [(u32, u64); 16] = [(0, 0); 16];
                    let mut n_buckets = 0usize;
                    let mut m = g.mask;
                    while m != 0 {
                        let slot = m.trailing_zeros() as usize;
                        let bit = 1u64 << slot;
                        m &= m - 1;
                        let sid = schemas.get(slot);
                        if let Some(b) = buckets[..n_buckets].iter_mut().find(|b| b.0 == sid) {
                            b.1 |= bit;
                        } else if n_buckets < buckets.len() {
                            buckets[n_buckets] = (sid, bit);
                            n_buckets += 1;
                        } else {
                            remove(g.key.scope, sid, bit, 1);
                        }
                    }
                    for &(sid, submask) in &buckets[..n_buckets] {
                        remove(g.key.scope, sid, submask, u64::from(submask.count_ones()));
                    }
                }
            }
            false
        });
        block.union_mask &= !cleared_mask;
        if block.groups.is_empty() {
            let schema_bytes = block.schemas.heap_bytes();
            entry.remove();
            self.group_bytes -= old * size_of::<Group>() + schema_bytes;
        } else if old > 4 * block.groups.len() {
            block.groups.shrink_to_fit();
            self.group_bytes -= (old - block.groups.capacity()) * size_of::<Group>();
        }
    }

    pub(super) fn shrink(&mut self) {
        let len = self.blocks.len();
        if len > 0
            && self.blocks.allocation_size() > (len * 4).max(8) * size_of::<(u64, BlockEntry)>()
        {
            self.blocks.shrink_to(len.saturating_mul(2));
        }
    }

    /// Visits every active `(scope, block_key, bitmask)` group for O(blocks) window baseline reconstruction.
    pub(super) fn visit_scope_blocks(&self, mut f: impl FnMut(ScopeId, u64, u64)) {
        for (&block_key, entry) in &self.blocks {
            for g in &entry.groups {
                if g.mask != 0 {
                    f(g.key.scope, block_key, g.mask);
                }
            }
        }
    }
}

/// One block appears once per live deadline, regardless of its series
/// count. Keep a lone cooling block inline instead of pinning a peak set.
#[derive(Default)]
pub(super) struct DueBlocks {
    first: Option<u64>,
    others: FastHashSet<u64>,
}

impl DueBlocks {
    pub(super) fn allocation_size(&self) -> usize {
        self.others.allocation_size()
    }

    pub(super) fn insert(&mut self, key: u64) {
        if self.first == Some(key) {
            return;
        }
        if self.first.is_none() && self.others.is_empty() {
            self.first = Some(key);
        } else {
            self.others.insert(key);
        }
    }

    /// Return true when the deadline has no members left.
    pub(super) fn remove(&mut self, key: u64) -> bool {
        if self.first == Some(key) {
            self.first = None;
        } else {
            let removed = self.others.remove(&key);
            debug_assert!(removed);
        }
        let len = self.others.len();
        if len == 0 || (len == 1 && self.first.is_none()) {
            self.first = self.first.or_else(|| self.others.iter().next().copied());
            self.others = FastHashSet::default();
        } else if len.is_power_of_two() && self.others.allocation_size() > (len * 64).max(128) {
            self.others.shrink_to(len * 2);
        }
        self.first.is_none() && self.others.is_empty()
    }

    pub(super) fn keys(self) -> impl Iterator<Item = u64> {
        self.first.into_iter().chain(self.others)
    }
}
