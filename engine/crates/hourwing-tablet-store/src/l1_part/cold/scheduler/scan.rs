// SPDX-License-Identifier: Apache-2.0

use super::{ArchiveScheduler, PartObjects, ScanPage, SharedPoolLock, Snapshot, MAX_PROBES};
use hourwing_faultfs::RealFs;
use hourwing_tablet_contract::{Clock, Result, SingleScopePartMeta};
use std::collections::BTreeMap;

pub(super) fn order(part: &SingleScopePartMeta) -> (i64, u64) {
    (part.time_window.max_ts, part.part_id)
}

#[derive(Default)]
struct Candidates<'a> {
    earliest: BTreeMap<(i64, u64), &'a SingleScopePartMeta>,
    total: usize,
}

impl<'a> Candidates<'a> {
    fn consider(&mut self, part: &'a SingleScopePartMeta) {
        self.total += 1;
        let key = order(part);
        if self.earliest.len() == MAX_PROBES {
            if self
                .earliest
                .last_key_value()
                .is_some_and(|(&last, _)| last <= key)
            {
                return;
            }
            // Evict before inserting, even when catalog order is reversed.
            self.earliest.pop_last();
        }
        self.earliest.insert(key, part);
        debug_assert!(self.earliest.len() <= MAX_PROBES);
    }
}

impl<S: PartObjects, C: Clock, L: SharedPoolLock<RealFs, C>, const INCREMENTAL: bool>
    ArchiveScheduler<'_, S, C, L, INCREMENTAL>
{
    pub(super) fn scan_page<'g>(
        &mut self,
        pool: L::Guard<'g>,
        through_ms: i64,
        busy: bool,
    ) -> Result<ScanPage>
    where
        L: 'g,
    {
        let root = pool.root().to_owned();
        let capture = self.archive_window(&pool, through_ms).and_then(|window| {
            let Some(window) = window else {
                return Ok(None);
            };
            Ok(Some((window, pool.l1_catalog_snapshot(self.tablet)?)))
        });
        drop(pool);
        // Only failure to capture the publication invalidates prior records.
        // A budget error below must leave the cursor and valid records intact.
        if INCREMENTAL && capture.is_err() {
            self.invalidate_records();
        }
        let mut page = ScanPage {
            snapshot: Snapshot {
                root,
                parts: Vec::new(),
                waiting_for_commit: false,
            },
            unexamined: 0,
            missing: false,
        };
        let Some((mut window, catalog)) = capture? else {
            return Ok(page);
        };
        if INCREMENTAL {
            // Even a full session must observe retirements. A narrower time
            // cut alone cannot retire a pending job or a later success.
            let (tablet, scope) = (self.tablet, self.scope);
            self.reconcile_by_id(|id| {
                catalog.get(&id).filter(|p| {
                    p.part_id == id && Self::includes_part_for(tablet, scope, &mut window, p)
                })
            });
            if busy {
                return Ok(page);
            }
        }

        let mut left = INCREMENTAL.then(|| self.remaining_records());
        let mut candidates = Candidates::default();
        let mut eligible = |p: &&SingleScopePartMeta| {
            self.includes_part(&mut window, p) && p.time_window.max_ts <= through_ms
        };
        for part in catalog.values().filter(&mut eligible) {
            // Preflight both sides of the cursor, including late seals and
            // parts beyond the page, before any candidate reaches submit.
            if let Some(left) = &mut left {
                page.missing |= self.charge_missing(part, left)?;
            }
            if self.after.is_none_or(|after| order(part) > after) {
                candidates.consider(part);
            }
        }
        // Never fill a short tail from the head. Only an empty suffix wraps,
        // using the same publication and without charging the window twice.
        if self.after.is_some() && candidates.total == 0 {
            for part in catalog.values().filter(eligible) {
                candidates.consider(part);
            }
        }
        page.unexamined = candidates.total;
        page.snapshot.parts = candidates.earliest.into_values().cloned().collect();
        page.snapshot.waiting_for_commit = window.waiting_for_commit;
        Ok(page)
    }
}
