// SPDX-License-Identifier: Apache-2.0

//! Repack live objects into the data packs already being written for this cut.
//! A sweep has a fixed upper bound. Between steps, remember a bounded set
//! of new pack members so we can retire several small packs in a single cut.

use super::{
    catalog, CatalogEdit, CatalogRoot, FileRef, Fs, OutputFiles, PackReaders, Result, TabletId,
    MAX_PACKS,
};
use std::collections::{BTreeMap, VecDeque};

type Key = (TabletId, u64);
pub(super) type Cursor = Option<(Key, Key)>; // next inclusive key, last inclusive key
pub(super) type Edits<'a> = BTreeMap<TabletId, (CatalogEdit<'a>, Rewrite)>;

const MAX_BATCH_LEAVES: usize = 128;
const GROUP_CUTS: u8 = 4;

// A short history of actual output leaves. Each new upsert replaces its
// predecessor here too. On overflow keep at most the current cut, never
// a partial set of keys from a pack.
#[derive(Clone)]
struct Member {
    generation: u64,
    bytes: u64,
    raw_bytes: u64,
}

#[derive(Clone, Default)]
pub(super) struct Batch {
    members: BTreeMap<Key, Member>,
    cuts: u8,
}

impl Batch {
    pub fn record(batch: &mut Option<Self>, key: Key, leaf: FileRef, raw_bytes: u64) {
        let Some(group) = batch else { return };
        group.members.insert(
            key,
            Member {
                generation: leaf.pack.generation,
                bytes: leaf.len,
                raw_bytes,
            },
        );
        if group.members.len() > MAX_BATCH_LEAVES {
            group.keep_cut(leaf.pack.generation);
            if group.members.len() > MAX_BATCH_LEAVES {
                *batch = None;
            }
        }
    }

    pub fn retire_key(batch: &mut Option<Self>, key: Key) {
        if let Some(group) = batch {
            group.members.remove(&key);
        }
    }

    fn keep_cut(&mut self, generation: u64) {
        self.members.retain(|_, leaf| leaf.generation == generation);
    }

    pub fn finish(mut self, generation: u64, budget: Limits) -> Option<Self> {
        if self.members.is_empty() {
            return Some(self);
        }
        if !self.fits(budget) {
            self.keep_cut(generation);
            if !self.fits(budget) {
                return None;
            }
        }
        Some(self)
    }

    // Costs come from the writer, not estimates based on compression ratio.
    // They buy no trust: put_subtree rereads and checks the authoritative leaf.
    fn fits(&self, mut budget: Limits) -> bool {
        !self.members.is_empty()
            && self
                .members
                .values()
                .all(|leaf| budget.charge(leaf.bytes, leaf.raw_bytes, false))
    }

    fn start() -> Self {
        Self {
            cuts: 1,
            ..Self::default()
        }
    }
}

#[derive(Default)]
pub(super) struct Rewrite {
    pub buckets: VecDeque<u64>,
    pub all: bool,
}

#[derive(Clone, Copy)]
pub(super) struct Limits {
    pub soft: usize,
    pub full: usize,
    // Discovery work per sweep step. Already collected groups need no
    // search. Both paths obey MAX_BATCH_LEAVES and both byte limits.
    pub leaves: usize,
    pub bytes: u64,
    pub raw_bytes: u64,
    // Subtrees at depth > 0 whose raw serialized definitions fit within this
    // byte cap collapse into a single adaptive leaf instead of a 7-level chain.
    // Set to 0 to disable adaptive leaves (forcing depth-0 leaves only).
    pub adaptive_leaf_bytes: usize,
}

pub(super) const LIMITS: Limits = Limits {
    soft: 32,
    full: MAX_PACKS - 1024,
    leaves: MAX_BATCH_LEAVES,
    bytes: 2 << 20,
    raw_bytes: 2 << 20,
    // 64 KiB keeps realistic multi-label ~155 B/series tablets (~200-400 series/
    // tablet, ~31-62 KiB raw) collapsed in one root leaf and keeps full 256-ID
    // single-slot buckets (~40 KiB raw) from shattering into tiny per-slot leaves
    // or 5-level chains, while bounding per-cut rewrite amplification.
    adaptive_leaf_bytes: 64 << 10,
};

fn replaced(edits: &Edits<'_>, tablet: TabletId) -> bool {
    matches!(
        edits.get(&tablet),
        Some((CatalogEdit::Replace(_) | CatalogEdit::Remove, _))
    )
}

impl Limits {
    fn charge(&mut self, bytes: u64, raw: u64, first: bool) -> bool {
        if !first && (bytes > self.bytes || raw > self.raw_bytes) {
            return false;
        }
        self.bytes = self.bytes.saturating_sub(bytes);
        self.raw_bytes = self.raw_bytes.saturating_sub(raw);
        true
    }
}

// Even at the soft limit a metadata-only cut must not create a data pack.
// Peek at most one live definition across all the lazy input streams.
fn has_definitions(edits: &mut Edits<'_>) -> bool {
    edits.values_mut().any(|(edit, _)| {
        let (CatalogEdit::Upsert(defs) | CatalogEdit::Replace(defs)) = edit else {
            return false;
        };
        let mut stream = std::mem::replace(defs, Box::new(std::iter::empty())).peekable();
        let present = stream.peek().is_some();
        *defs = Box::new(stream);
        present
    })
}

fn target<'a>(edits: &'a mut Edits<'_>, tablet: TabletId) -> &'a mut Rewrite {
    &mut edits
        .entry(tablet)
        .or_insert_with(|| {
            (
                CatalogEdit::Upsert(Box::new(std::iter::empty())),
                Rewrite::default(),
            )
        })
        .1
}

pub(super) fn prepare<F: Fs>(
    files: &mut OutputFiles<'_, F>,
    prior: Option<&CatalogRoot>,
    edits: &mut Edits<'_>,
    budget: Limits,
) -> Result<Cursor> {
    let Some(root) = prior else {
        return Ok(None);
    };
    if root.packs.len() < budget.soft {
        return Ok(root.repack_cursor);
    }
    let mut recent = root.recent.clone().unwrap_or_default();
    recent
        .members
        .retain(|&(tablet, _), _| !replaced(edits, tablet));
    if !has_definitions(edits) {
        files.recent = root.recent.as_ref().map(|_| recent);
        return Ok(root.repack_cursor);
    }

    // Repeated restarts can starve the end of a sweep. Near the hard limit,
    // rebuild once from the old roots, still streaming one leaf at a time.
    if root.packs.len() >= budget.full {
        files.begin_full_repack();
        for &tablet in root.roots.keys() {
            if !replaced(edits, tablet) {
                target(edits, tablet).all = true;
            }
        }
        return Ok(None);
    }

    let urgent = root.packs.len() + 1 >= budget.full;
    // If the sweep itself filled the budget, collect the next cut on
    // its own. Otherwise a 128-leaf sweep plus one append would overflow
    // every hint and force a maximum-size sweep on every single cut.
    if !urgent && root.recent.is_some() && recent.members.is_empty() {
        files.recent = Some(Batch::start());
        return Ok(root.repack_cursor);
    }
    if recent.fits(budget) {
        if !urgent && recent.cuts < GROUP_CUTS {
            // Accumulate small cuts instead of rewriting the same prefix
            // on every append. A metadata-only cut never advances this group.
            recent.cuts += 1;
            files.recent = Some(recent);
            return Ok(root.repack_cursor);
        }
        // Only schedule the group if it fits in its entirety. The tree is
        // still authoritative, including for keys dirtied again this cut.
        for (tablet, bucket) in recent.members.into_keys() {
            target(edits, tablet).buckets.push_back(bucket);
        }
        // With only one spare descriptor keep the merged tail available
        // for the next group. Otherwise resume the cold sweep next time.
        if urgent {
            files.recent = Some(Batch::start());
        }
        return Ok(root.repack_cursor);
    }

    if root.packs.len() > budget.soft || urgent {
        files.recent = Some(Batch::start());
    }
    sweep(files, root, edits, budget)
}

fn sweep<F: Fs>(
    files: &OutputFiles<'_, F>,
    root: &CatalogRoot,
    edits: &mut Edits<'_>,
    mut budget: Limits,
) -> Result<Cursor> {
    let mut readers = PackReaders::new(files.fs, files.dir);
    let ((first, start), last) = match root.repack_cursor {
        Some(range) => range,
        None => {
            let Some((&tablet, &reference)) = root
                .roots
                .iter()
                .rev()
                .find(|&(&id, _)| !replaced(edits, id))
            else {
                return Ok(None);
            };
            let last = catalog::last_bucket(&mut readers, tablet, reference)?;
            ((TabletId(0), 0), (tablet, last))
        }
    };
    budget.leaves = budget.leaves.min(MAX_BATCH_LEAVES);
    let mut selected = false;
    let mut next = None;
    for (&tablet, &reference) in root.roots.range(first..=last.0) {
        if replaced(edits, tablet) {
            continue;
        }
        if !catalog::visit_leaf_refs(
            &mut readers,
            tablet,
            catalog::ROOT_DEPTH,
            0,
            reference,
            if tablet == first { start } else { 0 },
            &mut |readers, leaf| {
                let key = (tablet, leaf.bucket);
                if key > last {
                    return Ok(false);
                }
                // One oversized leaf can always advance the cursor. Stop at
                // the first excluded key so it is first in the next batch.
                if budget.leaves == 0
                    || (selected && (leaf.file.len > budget.bytes || budget.raw_bytes == 0))
                    || !budget.charge(
                        leaf.file.len,
                        catalog::leaf_raw_bytes(readers, tablet, leaf)?,
                        !selected,
                    )
                {
                    next = Some((key, last));
                    return Ok(false);
                }
                target(edits, tablet).buckets.push_back(leaf.bucket);
                selected = true;
                budget.leaves -= 1;
                Ok(key != last)
            },
        )? {
            break;
        }
    }
    Ok(next)
}
