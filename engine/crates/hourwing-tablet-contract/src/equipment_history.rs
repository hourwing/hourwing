// SPDX-License-Identifier: Apache-2.0
//! Read-only correlation of externally authorized cell inventory and inspections.
//! The caller confirms the cell, its grant and its association with the input
//! series. These records cannot authorize a tenant, select a series or attest
//! to storage visibility. No entity lookup runs on the metric write path.

use crate::{CanonicalLabel, ContractError, ScopeId};

pub const MAX_RECORDS: usize = 32;
const MAX_WINDOW_MS: u64 = 10 * 60 * 1000;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum HistoryError {
    Identity,
    Interval,
    Budget,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Asset<'a> {
    pub scope: ScopeId,
    pub issuer: &'a str,
    pub serial: &'a str,
}

impl Asset<'_> {
    fn validate(self) -> Result<(), HistoryError> {
        if self.scope.is_reserved()
            || [self.issuer, self.serial]
                .iter()
                .any(|key| key.len() > 128 || key.trim().is_empty())
        {
            return Err(HistoryError::Identity);
        }
        Ok(())
    }

    pub fn temperature_labels(self) -> Result<Vec<CanonicalLabel>, ContractError> {
        Ok(vec![
            CanonicalLabel::new("__name__", "cell_temperature_celsius")?,
            CanonicalLabel::new("cell_serial", self.serial)?,
            CanonicalLabel::new("issuer", self.issuer)?,
        ])
    }
}

/// All validity, authorization and query intervals are [from_ms, until_ms).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Interval {
    pub from_ms: i64,
    pub until_ms: i64,
}

pub const fn interval(from_ms: i64, until_ms: i64) -> Interval {
    Interval { from_ms, until_ms }
}

impl Interval {
    fn validate(self) -> Result<(), HistoryError> {
        if self.from_ms >= self.until_ms {
            return Err(HistoryError::Interval);
        }
        Ok(())
    }

    fn intersect(self, other: Self) -> Option<Self> {
        let overlap = interval(
            self.from_ms.max(other.from_ms),
            self.until_ms.min(other.until_ms),
        );
        (overlap.from_ms < overlap.until_ms).then_some(overlap)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Status {
    Pending,
    Cleared,
}

#[derive(Clone, Copy, Debug)]
pub enum Fact<'a> {
    InstalledIn { pack: Asset<'a>, lifetime: Interval },
    Inspection(Status),
}

#[derive(Clone, Copy, Debug)]
pub struct Record<'a> {
    pub cell: Asset<'a>,
    pub valid: Interval,
    pub fact: Fact<'a>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Resolution<T> {
    Unknown,
    Known(T),
    Conflict,
}

impl<T: Eq> Resolution<T> {
    fn observe(&mut self, value: T) {
        match self {
            Self::Unknown => *self = Self::Known(value),
            Self::Known(prior) if *prior != value => *self = Self::Conflict,
            _ => {}
        }
    }
}

/// Keep coverage even for intervals with no temperature observations.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Period<'a> {
    pub valid: Interval,
    pub pack: Resolution<Asset<'a>>,
    pub inspection: Resolution<Status>,
}

/// Ordered, disjoint periods including unknown and conflicting evidence.
#[derive(Debug, PartialEq, Eq)]
pub struct Timeline<'a> {
    periods: Vec<Period<'a>>,
}

impl<'a> Timeline<'a> {
    /// Resolve one confirmed cell for a window wholly within its grant.
    /// Inputs are bounded before any allocation, including out-of-window facts.
    pub fn resolve(
        cell: Asset<'a>,
        authorized: Interval,
        window: Interval,
        history: &[Record<'a>],
    ) -> Result<Self, HistoryError> {
        if history.len() > MAX_RECORDS || window.from_ms.abs_diff(window.until_ms) > MAX_WINDOW_MS {
            return Err(HistoryError::Budget);
        }
        cell.validate()?;
        authorized.validate()?;
        window.validate()?;
        if authorized.intersect(window) != Some(window) {
            return Err(HistoryError::Interval);
        }
        let mut cuts = vec![window.from_ms, window.until_ms];
        let mut facts = Vec::new();
        for record in history {
            if record.cell != cell {
                return Err(HistoryError::Identity);
            }
            record.valid.validate()?;
            let mut active = window.intersect(record.valid);
            if let Fact::InstalledIn { pack, lifetime } = record.fact {
                pack.validate()?;
                if pack.scope != cell.scope || pack.issuer != cell.issuer {
                    return Err(HistoryError::Identity);
                }
                lifetime.validate()?;
                active = active.and_then(|span| span.intersect(lifetime));
            }
            if let Some(span) = active {
                cuts.extend([span.from_ms, span.until_ms]);
                facts.push((span, record.fact));
            }
        }
        cuts.sort_unstable();
        cuts.dedup();
        // At most 2 * MAX_RECORDS + 1 periods. All evidence has equal authority.
        let mut periods = Vec::with_capacity(cuts.len() - 1);
        for pair in cuts.windows(2) {
            let mut pack = Resolution::Unknown;
            let mut inspection = Resolution::Unknown;
            for &(span, fact) in &facts {
                if (span.from_ms..span.until_ms).contains(&pair[0]) {
                    match fact {
                        Fact::InstalledIn { pack: id, .. } => pack.observe(id),
                        Fact::Inspection(status) => inspection.observe(status),
                    }
                }
            }
            periods.push(Period {
                valid: interval(pair[0], pair[1]),
                pack,
                inspection,
            });
        }
        Ok(Self { periods })
    }

    pub fn periods(&self) -> &[Period<'a>] {
        &self.periods
    }

    /// Return the index and unique period for an observation timestamp.
    /// Outside the window there is no match, even if a grant lasts longer.
    pub fn at(&self, timestamp_ms: i64) -> Option<(usize, &Period<'a>)> {
        let index = self
            .periods
            .partition_point(|p| p.valid.until_ms <= timestamp_ms);
        let period = self.periods.get(index)?;
        (period.valid.from_ms <= timestamp_ms).then_some((index, period))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const CELL: Asset<'static> = Asset {
        scope: ScopeId::FIRST_ALLOCATABLE,
        issuer: "factory-1",
        serial: "C",
    };

    #[test]
    fn lookup_distinguishes_unknown_coverage_from_outside_the_grant() {
        let grant = interval(10, 20);
        let record = Record {
            cell: CELL,
            valid: interval(15, 25),
            fact: Fact::Inspection(Status::Cleared),
        };
        let timeline = Timeline::resolve(CELL, grant, grant, &[record]).unwrap();
        assert_eq!(timeline.at(9), None);
        assert_eq!(timeline.at(10).unwrap().1.inspection, Resolution::Unknown);
        assert_eq!(timeline.at(14).unwrap().0, 0);
        assert_eq!(timeline.at(15).unwrap().0, 1);
        assert_eq!(
            timeline.at(19).unwrap().1.inspection,
            Resolution::Known(Status::Cleared)
        );
        assert_eq!(timeline.at(20), None);
        assert_eq!(
            Timeline::resolve(CELL, grant, interval(10, 21), &[record]),
            Err(HistoryError::Interval)
        );
    }

    #[test]
    fn even_out_of_window_records_count_and_require_authorized_endpoints() {
        let window = interval(0, 600_000);
        let mut record = Record {
            cell: CELL,
            valid: interval(-2, -1),
            fact: Fact::Inspection(Status::Pending),
        };
        assert!(Timeline::resolve(CELL, window, window, &[record; MAX_RECORDS]).is_ok());
        assert_eq!(
            Timeline::resolve(CELL, window, window, &[record; MAX_RECORDS + 1]),
            Err(HistoryError::Budget)
        );
        assert_eq!(
            Timeline::resolve(CELL, window, interval(0, 600_001), &[]),
            Err(HistoryError::Budget)
        );
        record.fact = Fact::InstalledIn {
            pack: Asset {
                issuer: "factory-2",
                serial: "A",
                ..CELL
            },
            lifetime: record.valid,
        };
        assert_eq!(
            Timeline::resolve(CELL, window, window, &[record]),
            Err(HistoryError::Identity)
        );
    }
}
