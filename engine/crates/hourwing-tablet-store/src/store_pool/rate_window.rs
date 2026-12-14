// SPDX-License-Identifier: Apache-2.0

//! A volatile proof for repeated reads of the same evaluation window.
//! A new primary, a replacement tablet or a retention cut starts over.
//! Plain checkpoints preserve the visible rows. A WAL publication can
//! extend the proof only with complete, disjoint time bounds.

use super::*;
use crate::part_pages::{PartPagesCache, PartialCharge};
use parking_lot::Mutex;
use std::sync::Weak;

#[derive(Debug)]
pub struct RateWindow {
    scope: ScopeId,
    range: TimeRange,
    epoch: Epoch,
    pages: Arc<PartPagesCache>,
}

impl RateWindow {
    /// A refused reservation disables caching, never the read.
    pub fn charge_partial(&self, bytes: usize) -> Option<PartialCharge> {
        self.pages.charge_partial(bytes)
    }
}

#[derive(Debug)]
struct Observed {
    input: Arc<RateWindow>,
    through: TabletSeq,
}

#[derive(Debug, Default)]
pub(super) struct TrackedWindow(Mutex<Option<Observed>>);

impl Clone for TrackedWindow {
    fn clone(&self) -> Self {
        // Catalog, handoff and repair transactions replace live state
        // with a staged copy. Never transfer proofs to the replacement.
        Self::default()
    }
}

impl TrackedWindow {
    pub(super) fn pin(
        &self,
        state: &DiskTabletState,
        scope: ScopeId,
        range: TimeRange,
        watermark: ReadWatermark,
        pages: &Arc<PartPagesCache>,
    ) -> Option<Weak<RateWindow>> {
        if watermark.committed_seq != state.fence.committed_seq
            || state.staging_has_mismatched_seq
            || state.fence.donor_clamp.is_some()
        {
            return None;
        }
        let mut current = self.0.lock();
        if let Some(entry) = current.as_ref() {
            if entry.input.scope == scope
                && entry.input.range == range
                && entry.input.epoch == watermark.epoch
                && entry.through == watermark.committed_seq
            {
                return Some(Arc::downgrade(&entry.input));
            }
        }
        let input = Arc::new(RateWindow {
            scope,
            range,
            epoch: watermark.epoch,
            pages: Arc::clone(pages),
        });
        let version = Arc::downgrade(&input);
        *current = Some(Observed {
            input,
            through: watermark.committed_seq,
        });
        Some(version)
    }

    pub(super) fn publish(
        &mut self,
        previous: &TabletFenceState,
        next: &TabletFenceState,
        pending: &UncommittedSeqBounds,
    ) {
        let current = self.0.get_mut();
        let Some(entry) = current else { return };
        if entry.through != previous.committed_seq
            || next.installed_epoch != entry.input.epoch
            || next.role != TabletRole::Primary
            || next.donor_clamp.is_some()
            || !unchanged(
                entry.through,
                next.committed_seq,
                entry.input.range,
                pending,
            )
        {
            *current = None;
        } else {
            entry.through = next.committed_seq;
        }
    }
}

fn unchanged(
    from: TabletSeq,
    through: TabletSeq,
    window: TimeRange,
    pending: &UncommittedSeqBounds,
) -> bool {
    if through <= from {
        return through == from;
    }
    // Only rely on the bounds of previously published durable frames.
    // An append and commit in the same delta may have none.
    let mut contiguous = from.0;
    for (seq, span) in pending.range_after_le(from, through) {
        if seq.0 != contiguous + 1 || span.intersect(window).is_some() {
            return false;
        }
        contiguous = seq.0;
    }
    contiguous == through.0
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn every_advanced_sequence_needs_a_disjoint_durable_span() {
        let span = |lo, hi| TimeRange::inclusive(lo, hi).unwrap();
        let window = span(100, 400);
        let mut pending = UncommittedSeqBounds::new();
        pending.insert_or_merge(TabletSeq(2), span(-10, 99));
        pending.insert_or_merge(TabletSeq(3), span(401, 405));
        pending.insert_or_merge(TabletSeq(4), span(600, 600));
        let valid = |map: &UncommittedSeqBounds| unchanged(TabletSeq(1), TabletSeq(4), window, map);
        assert!(valid(&pending));
        for overlap in [
            span(100, 100),
            span(400, 410),
            span(10, 800),
            span(201, 299),
        ] {
            pending.replace_or_insert(TabletSeq(3), overlap);
            assert!(!valid(&pending));
        }
        pending.remove(TabletSeq(3));
        assert!(!valid(&pending));
        assert!(!unchanged(TabletSeq(1), TabletSeq(3), window, &pending));
        assert!(!unchanged(TabletSeq(4), TabletSeq(2), window, &pending));
        assert!(unchanged(
            TabletSeq(u64::MAX),
            TabletSeq(u64::MAX),
            window,
            &pending
        ));
    }

    #[test]
    fn saved_results_share_page_memory_and_cannot_borrow_from_other_readers() {
        let pages = Arc::new(PartPagesCache::new(1 << 20));
        let mut active = pages.lookups();
        assert!(active.resize(128 << 10));
        let held = pages.charge_partial(32 << 10).unwrap();
        assert!(pages.charge_partial(1).is_none());
        assert_eq!(pages.stats().partial_bytes, 32 << 10);
        assert_eq!(pages.stats().bytes, 160 << 10);
        drop(active);
        assert_eq!(pages.stats().bytes, 32 << 10);
        drop(held);
        assert_eq!(pages.stats().bytes, 0);
        assert!(Arc::new(PartPagesCache::new(0)).charge_partial(1).is_none());
        let large = Arc::new(PartPagesCache::new(256 << 20));
        assert!(large.charge_partial((2 << 20) + 1).is_none());
    }
}
