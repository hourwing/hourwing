// SPDX-License-Identifier: Apache-2.0

use super::{
    ArchiveBudget, ArchiveRoutes, ArchiveScheduler, Clock, ContractError, PartObjects, RealFs,
    Result, ScopeId, SharedPoolLock, SingleScopePartMeta, TabletId,
};
use crate::l1_part::cold::scheduler::{ArchiveWindow, Stamp, MAX_PROBES};
use crate::l1_part::cold::{storage_error, ArchiveCompletion, ArchiveOutcome};
use crate::l1_part_filename;
use hourwing_tablet_contract::ReadWatermark;
use std::collections::BTreeMap;
use std::ops::Bound::{Excluded, Unbounded};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Weak};

type Catalog = BTreeMap<u64, SingleScopePartMeta>;

#[derive(Clone, Copy, Debug)]
struct Position {
    after: Option<u64>,
    remaining: usize,
}

/// An opaque, process-local position in one route's retained L1+ catalog.
#[derive(Debug)]
pub struct RecoveryCursor {
    route: (TabletId, ScopeId),
    through_ms: i64,
    catalog: Weak<Catalog>,
    committed: ReadWatermark,
    caught_up: bool,
    position: Position,
}

/// One bounded selection and its independent, per-part outcomes.
#[derive(Debug)]
pub struct RecoveryPage {
    /// Raw catalog rows examined, including filtered and deferred rows.
    pub examined: usize,
    /// Conservative upper bound on GET body bytes, including failed probes.
    pub charged_bytes: usize,
    /// One result per attempted part, in catalog order.
    pub items: Vec<ArchiveCompletion>,
    /// A changed or unavailable publication after probing requires a new pass.
    pub next: Result<Option<RecoveryCursor>>,
}

pub(super) struct BudgetedRecoveryPage {
    pub(super) page: RecoveryPage,
    pub(super) deferred_bytes: Option<usize>,
}

#[derive(Default)]
pub(super) struct RecoveryGetBudget {
    pub(super) limit: Option<usize>,
    pub(super) charged: usize,
}

impl RecoveryGetBudget {
    pub(super) fn remaining(&self) -> Option<usize> {
        self.limit.map(|limit| limit - self.charged)
    }
}

struct Candidate {
    before: Position,
    meta: SingleScopePartMeta,
    visible: bool,
}

struct Selection {
    root: PathBuf,
    cursor: RecoveryCursor,
    examined: usize,
    candidates: Vec<Candidate>,
}

impl<S: PartObjects, C: Clock, L: SharedPoolLock<RealFs, C>> ArchiveRoutes<'_, S, C, L, true> {
    /// Explicit, blocking restart recovery for one registered route. Call on
    /// a background thread outside the pool lock, before ordinary scheduling.
    /// Start with `let mut cursor = None;` and pass `cursor.as_ref()`.
    /// After inspecting the items, set `cursor = page.next?;` and continue
    /// while it is present. Keep a separate cursor per session, route and
    /// inclusive cutoff. It holds no catalog, file, receipt or object body.
    ///
    /// `limit.parts` bounds raw tablet catalog rows in part ID order (at most
    /// 128), including other scopes and newer windows. A page can have no
    /// items and still have a successor. Each selected part gets at most one
    /// uncached GET. `limit.bytes` bounds their combined encoded bodies, even
    /// on failure. A part that only fits a fresh page is left for that page.
    /// A larger part gets an individual error. Existing work, record and tier
    /// limits apply independently, just as for [`Self::recheck_part`]. Each
    /// probe still accounts for the route's retained and pending stamps.
    ///
    /// Inspect every item's outcome. Only `Archived` carries a verified receipt.
    /// A page error before selection performs no probes. If the catalog or
    /// committed visibility changes during recovery, `next` returns an error
    /// and this page's successes are retired as stale. Restart from `None`
    /// after a change or a failed final try-lock. `Ok(None)` ends
    /// only this catalog walk. Retry unresolved parts or run a full ordinary
    /// scan. This never uploads, collects, moves the upload cursor or permits
    /// removing originals.
    pub fn recheck_page(
        &mut self,
        tablet: TabletId,
        scope: ScopeId,
        through_ms: i64,
        limit: ArchiveBudget,
        previous: Option<&RecoveryCursor>,
    ) -> Result<RecoveryPage> {
        self.recheck_page_budgeted(
            (tablet, scope),
            through_ms,
            limit,
            limit.bytes,
            &mut RecoveryGetBudget::default(),
            previous,
        )
        .map(|budgeted| budgeted.page)
    }

    pub(super) fn recheck_page_budgeted(
        &mut self,
        (tablet, scope): (TabletId, ScopeId),
        through_ms: i64,
        limit: ArchiveBudget,
        full_bytes: usize,
        gets: &mut RecoveryGetBudget,
        previous: Option<&RecoveryCursor>,
    ) -> Result<BudgetedRecoveryPage> {
        let max_candidates = gets.remaining().unwrap_or(MAX_PROBES);
        if limit.parts == 0 || limit.bytes == 0 || max_candidates == 0 {
            return Err(ContractError::InvalidArgument("empty cold recovery page"));
        }
        let left = self.remaining()?;
        let scheduler = self.recheck_route(tablet, scope)?;
        if previous.is_some_and(|p| p.route != (tablet, scope) || p.through_ms != through_ms) {
            return Err(ContractError::InvalidArgument(
                "cold recovery cursor outside route or cutoff",
            ));
        }
        let Selection {
            root,
            mut cursor,
            examined,
            candidates,
        } = scheduler.select_recovery(through_ms, limit.parts, max_candidates, previous)?;
        let mut items = Vec::with_capacity(candidates.len());
        let mut charged_bytes = 0;
        let mut deferred_bytes = None;
        for candidate in candidates {
            let meta = candidate.meta;
            let id = meta.part_id;
            let length = if candidate.visible {
                Stamp::read(&root.join(l1_part_filename(id)), &meta)
                    .map(|stamp| stamp.len)
                    .map_err(storage_error)
            } else {
                Err(ContractError::InvalidArgument(
                    "cold recovery part awaiting committed visibility",
                ))
            };
            let result = match length {
                Err(error) => Err(error),
                Ok(len) if len > full_bytes as u64 => Err(ContractError::InvalidArgument(
                    "cold recovery part exceeds page byte limit",
                )),
                Ok(len) if len as usize > limit.bytes - charged_bytes => {
                    cursor.position = candidate.before;
                    deferred_bytes = Some(len as usize);
                    break;
                }
                Ok(len) => {
                    // Charge before GET. A failed verification can still have
                    // read the whole object. Cap the loan too in case the file
                    // grows between the stat and the scheduler's own probe.
                    let bytes = len as usize;
                    charged_bytes += bytes;
                    // Selection admitted at most one candidate per available
                    // slot. Only this branch can issue a GET (at most one).
                    // A deeper admission failure still consumes the slot.
                    gets.charged += 1;
                    let loan = ArchiveBudget {
                        parts: left.parts,
                        bytes: left.bytes.min(bytes),
                    };
                    scheduler.recheck_with_loan(loan, id, through_ms)
                }
            };
            items.push(match result {
                Ok((live, key)) => ArchiveCompletion {
                    meta: live,
                    outcome: ArchiveOutcome::Archived(key),
                },
                Err(error) => {
                    // Preflight failures must forget old hits too.
                    scheduler.check_record(id, None);
                    ArchiveCompletion {
                        meta,
                        outcome: ArchiveOutcome::Failed(error),
                    }
                }
            });
        }

        // Even the last GET can overlap a new publication. Preserve individual
        // diagnostics, but never give out a successful tail for an obsolete walk.
        let next = scheduler.with_recovery_catalog(through_ms, Some(&cursor), |_, _, _| Ok(()));
        if next.is_err() {
            deferred_bytes = None;
            for item in &mut items {
                if matches!(item.outcome, ArchiveOutcome::Archived(_)) {
                    scheduler.check_record(item.meta.part_id, None);
                    item.outcome = ArchiveOutcome::Stale;
                }
            }
        }
        Ok(BudgetedRecoveryPage {
            page: RecoveryPage {
                examined,
                charged_bytes,
                items,
                next: next.map(|()| (cursor.position.remaining != 0).then_some(cursor)),
            },
            deferred_bytes,
        })
    }
}

impl<S: PartObjects, C: Clock, L: SharedPoolLock<RealFs, C>> ArchiveScheduler<'_, S, C, L, true> {
    // Keep the strong snapshot inside the guard. A writer using Arc::make_mut
    // then detaches the weak cursor without copying a catalog for this reader.
    fn with_recovery_catalog<T>(
        &self,
        through_ms: i64,
        previous: Option<&RecoveryCursor>,
        visit: impl FnOnce(&Path, &Arc<Catalog>, ArchiveWindow) -> Result<T>,
    ) -> Result<T> {
        let pool = self
            .pool
            .try_lock_exclusive()
            .ok_or_else(|| ContractError::StorageIo("cold archive pool busy".into()))?;
        let window = self
            .archive_window(&pool, through_ms)?
            .ok_or(ContractError::InvalidArgument("cold recovery unavailable"))?;
        let catalog = pool.l1_catalog_snapshot(self.tablet)?;
        if previous.is_some_and(|p| {
            !p.catalog.ptr_eq(&Arc::downgrade(&catalog))
                || p.committed != window.committed
                || p.caught_up != window.caught_up
        }) {
            return Err(ContractError::InvalidArgument(
                "cold recovery publication changed, restart from the first page",
            ));
        }
        visit(pool.root(), &catalog, window)
    }

    fn select_recovery(
        &self,
        through_ms: i64,
        rows: usize,
        max_candidates: usize,
        previous: Option<&RecoveryCursor>,
    ) -> Result<Selection> {
        self.with_recovery_catalog(through_ms, previous, |root, catalog, mut window| {
            let mut position = previous.map_or(
                Position {
                    after: None,
                    remaining: catalog.len(),
                },
                |p| p.position,
            );
            let start = position.after.map_or(Unbounded, Excluded);
            let mut candidates = Vec::new();
            let remaining = position.remaining;
            // Limit the range before filtering. Count the suffix by length,
            // without a lookahead row or a walk over the consumed prefix.
            for (&id, part) in catalog.range((start, Unbounded)).take(rows.min(MAX_PROBES)) {
                if part.tablet_id == self.tablet
                    && part.scope_id == self.scope
                    && part.level >= 1
                    && part.time_window.max_ts <= through_ms
                {
                    if part.part_id != id {
                        return Err(ContractError::CorruptFormat(
                            "cold recovery catalog key mismatch",
                        ));
                    }
                    candidates.push(Candidate {
                        before: position,
                        meta: part.clone(),
                        visible: self.includes_part(&mut window, part),
                    });
                }
                position.after = Some(id);
                position.remaining -= 1;
                // Stop at the last possible GET, before even examining the
                // next row. Filtered rows consume only the catalog allowance.
                if candidates.len() == max_candidates {
                    break;
                }
            }
            Ok(Selection {
                root: root.to_owned(),
                cursor: RecoveryCursor {
                    route: (self.tablet, self.scope),
                    through_ms,
                    catalog: Arc::downgrade(catalog),
                    committed: window.committed,
                    caught_up: window.caught_up,
                    position,
                },
                examined: remaining - position.remaining,
                candidates,
            })
        })
    }
}
