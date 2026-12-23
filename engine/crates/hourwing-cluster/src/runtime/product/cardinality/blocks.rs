// SPDX-License-Identifier: Apache-2.0
//! Exact two-hour activity tracking. Adjacent IDs frequently share the
//! same tenant, schema and expiry. A bitmap holds up to 64 of them. All lookups
//! retain the full slot and scope and the original minute deadline.
use super::{FastEntry, FastHashMap, FastHashSet, ScopeId, SeriesId};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct Stamp {
    pub scope: ScopeId,
    /// Interned `(scope, __name__, sorted_label_names)` schema ID (`0` = unknown / overflow).
    /// Occupies the 4-byte alignment padding between `ScopeId(u32)` and `expiry(i64)`.
    pub schema_id: u32,
    pub expiry: i64,
}

struct Group {
    stamp: Stamp,
    mask: u64,
}

// Keep zero per-group memory overhead vs the original `(ScopeId, i64)` layout.
const _: () = assert!(size_of::<Stamp>() == 16 && size_of::<Group>() == 24);

pub(super) fn split(id: SeriesId) -> (u64, u64) {
    (id.0 >> 6, 1 << (id.0 & 63))
}

#[derive(Default)]
pub(super) struct ActiveBlocks {
    blocks: FastHashMap<u64, Vec<Group>>,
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

    pub(super) fn get(&self, id: &SeriesId) -> Option<&Stamp> {
        let (key, bit) = split(*id);
        self.blocks
            .get(&key)?
            .iter()
            .find(|group| group.mask & bit != 0)
            .map(|group| &group.stamp)
    }

    // Groups in a block have disjoint masks. Even adversarial scopes or
    // arbitrary future timestamps require at most 64 stamps per block.
    pub(super) fn mark(
        &mut self,
        id: SeriesId,
        scope: ScopeId,
        expiry: i64,
        schema_id: Option<u32>,
    ) -> (u64, Update) {
        let (key, bit) = split(id);
        let groups = self.blocks.entry(key).or_default();
        let previous = groups.iter().position(|g| g.mask & bit != 0);
        let (target_stamp, update) = if let Some(i) = previous {
            let old = groups[i].stamp;
            debug_assert_eq!(old.scope, scope);
            let upgraded = (old.schema_id == 0)
                .then(|| schema_id.filter(|&s| s != 0))
                .flatten();
            let final_schema = upgraded.unwrap_or(old.schema_id);
            let final_expiry = old.expiry.max(expiry);
            if final_expiry == old.expiry && upgraded.is_none() {
                return (key, Update::Unchanged);
            }
            groups[i].mask &= !bit;
            let remove_deadline = if groups[i].mask == 0 {
                groups.swap_remove(i);
                // Other scopes or schemas can share the same minute in this block.
                (final_expiry != old.expiry && !groups.iter().any(|g| g.stamp.expiry == old.expiry))
                    .then_some(old.expiry)
            } else {
                None
            };
            (
                Stamp {
                    scope,
                    schema_id: final_schema,
                    expiry: final_expiry,
                },
                Update::Extended {
                    remove_deadline,
                    upgraded_schema: upgraded,
                },
            )
        } else {
            self.len += 1;
            let sid = schema_id.unwrap_or(0);
            (
                Stamp {
                    scope,
                    schema_id: sid,
                    expiry,
                },
                Update::Added { schema_id: sid },
            )
        };
        if let Some(group) = groups.iter_mut().find(|g| g.stamp == target_stamp) {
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
                stamp: target_stamp,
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
        let groups = entry.get_mut();
        let old = groups.capacity();
        groups.retain(|g| {
            if g.stamp.expiry != deadline {
                return true;
            }
            let count = g.mask.count_ones();
            self.len -= count as usize;
            remove(g.stamp.scope, g.stamp.schema_id, g.mask, u64::from(count));
            false
        });
        if groups.is_empty() {
            entry.remove();
            self.group_bytes -= old * size_of::<Group>();
        } else if old > 4 * groups.len() {
            groups.shrink_to_fit();
            self.group_bytes -= (old - groups.capacity()) * size_of::<Group>();
        }
    }

    pub(super) fn shrink(&mut self) {
        let len = self.blocks.len();
        if len > 0
            && self.blocks.allocation_size() > (len * 4).max(8) * size_of::<(u64, Vec<Group>)>()
        {
            self.blocks.shrink_to(len.saturating_mul(2));
        }
    }

    /// Visits every active `(scope, block_key, bitmask)` group for O(blocks) window baseline reconstruction.
    pub(super) fn visit_scope_blocks(&self, mut f: impl FnMut(ScopeId, u64, u64)) {
        for (&block_key, groups) in &self.blocks {
            for g in groups {
                if g.mask != 0 {
                    f(g.stamp.scope, block_key, g.mask);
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
