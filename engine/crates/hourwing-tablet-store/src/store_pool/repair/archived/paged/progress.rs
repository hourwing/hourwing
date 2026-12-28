// SPDX-License-Identifier: Apache-2.0
//! Fixed-size observations of one in-process export.

use super::{
    ArchiveBudget, ArchivedPage, ArchivedPages, BackfillCursor, BackfillKey, Fs, PartObjects,
    Position,
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ArchivedPageProgress {
    /// Only pages returned successfully by next_page, including an empty final page.
    pub exported: ExportedPages,
    /// Current admission counters. A failed attempt can debit only some of
    /// them. The difference from failure.before is not a measure of I/O.
    pub remaining: Remaining,
    /// The first error stops the run. Rejected retries never replace it.
    pub failure: Option<FailedPage>,
    /// Mirrors is_complete, including invalidation by an extra terminal call.
    pub complete: bool,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct FailedPage {
    pub previous: Option<BackfillCursor>,
    /// Allowances just after the last success, or at start if none succeeded.
    pub before: Remaining,
    pub budget_exceeded: bool,
    /// Actual work on an admitted failure is unknown, including possible
    /// source reads and object GETs. Only cursor and page-count rejections
    /// are known to stop before any page I/O.
    pub cost_unknown: bool,
}

/// Unspent cumulative limits. Rows and whole-candidate rows are independent.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Remaining {
    pub pages: usize,
    pub rows: usize,
    pub full_bytes: usize,
    pub candidate_rows: usize,
    pub candidates: ArchiveBudget,
    pub source_bytes: usize,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct LastPage {
    pub previous: Option<BackfillCursor>,
    /// None on the terminal page, even when it contained rows.
    pub next: Option<BackfillCursor>,
    /// Last native key, absent only for an empty selection.
    pub through: Option<BackfillKey>,
}

/// Cumulative in the same units as ArchivedPage. Logical sizes exclude
/// physical reads. Repeated proof work and object reads count on every page.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ExportedPages {
    pub pages: usize,
    pub last: Option<LastPage>,
    pub rows: usize,
    pub full_bytes: usize,
    pub hot_bytes: usize,
    pub saved_bytes: usize,
    pub source_l0_bytes: usize,
    pub source_l1_bytes: usize,
    pub proof_bytes: usize,
    pub candidate_rows: usize,
    pub candidates: ArchiveBudget,
    /// Verified whole object bodies only, distinct from candidate admissions.
    pub verified_gets: ArchiveBudget,
}

impl ExportedPages {
    pub(super) fn record(&mut self, page: &ArchivedPage, through: Option<BackfillKey>) {
        // Each sum is bounded by a checked cumulative debit. Hot and saved
        // bytes partition full_bytes, and verified GETs are a subset of candidates.
        self.pages += 1;
        self.last = Some(LastPage {
            previous: page.previous,
            next: page.next,
            through,
        });
        self.rows += page.rows;
        self.full_bytes += page.repair.full_bytes;
        self.hot_bytes += page.repair.hot_bytes;
        self.saved_bytes += page.repair.saved_bytes;
        self.source_l0_bytes += page.source_l0_bytes;
        self.source_l1_bytes += page.source_l1_bytes;
        self.proof_bytes += page.proof_bytes;
        self.candidate_rows += page.candidate_rows;
        self.candidates.parts += page.candidates.parts;
        self.candidates.bytes += page.candidates.bytes;
        self.verified_gets.parts += page.repair.reused_part_ids.len();
        self.verified_gets.bytes += page.repair.archive_bytes;
    }
}

impl<F: Fs, S: PartObjects> ArchivedPages<'_, F, S> {
    /// Read the export snapshot even after next_page fails. No I/O or replay.
    /// This gives no evidence of receiver installation, coverage or durable
    /// restart state. Remaining allowances cannot revive a stopped export.
    pub fn progress(&self) -> ArchivedPageProgress {
        ArchivedPageProgress {
            exported: self.exported,
            remaining: self.remaining(),
            failure: match self.position {
                Position::Failed(failure) => Some(failure),
                _ => None,
            },
            complete: self.is_complete(),
        }
    }

    pub(super) fn remaining(&self) -> Remaining {
        Remaining {
            pages: self.plan.pages,
            rows: self.left.rows,
            full_bytes: self.left.bytes,
            candidate_rows: self.candidate_rows_left,
            candidates: self.left.archive,
            source_bytes: self.left.source_bytes,
        }
    }
}
