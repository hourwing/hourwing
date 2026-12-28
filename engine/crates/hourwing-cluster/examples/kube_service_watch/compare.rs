// SPDX-License-Identifier: Apache-2.0
//! Compare two adjacent half-open windows `[from_ms, split_ms)` and
//! `[split_ms, until_ms)` for one TCP VIP from a single authorized
//! `availability::Report`.
//!
//! Each window is evaluated independently per Service UID: continuous
//! no-ready-candidate intervals and coverage gaps are truncated at `split_ms`,
//! so a window's longest continuous no-ready-candidate interval never crosses
//! the split boundary. Undecidable readiness, coverage gaps and proven
//! no-ready-candidate durations remain strictly separate. Neither ready
//! candidates, no-ready-candidate intervals, undecidable readiness nor coverage
//! gaps prove actual VIP traffic or client-observed disconnection.

use super::availability::{
    CoverageGap, Interval, ReadinessStatus, Report as AvailabilityReport, ServiceSummary,
};
use hourwing_tablet_contract::series::entity::EntityError;
use hourwing_tablet_contract::ScopeId;
use serde::Serialize;
use std::net::SocketAddr;

use EntityError::InvalidInput;
type Result<T> = std::result::Result<T, EntityError>;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum ObservedIn {
    BeforeOnly,
    AfterOnly,
    Both,
}

impl ObservedIn {
    fn from_observed(before_ms: u64, after_ms: u64) -> Result<Self> {
        match (before_ms > 0, after_ms > 0) {
            (true, false) => Ok(Self::BeforeOnly),
            (false, true) => Ok(Self::AfterOnly),
            (true, true) => Ok(Self::Both),
            (false, false) => Err(InvalidInput),
        }
    }
}

#[derive(Debug, Default, PartialEq, Eq, Serialize)]
pub struct ServiceWindow {
    pub observed_ms: u64,
    pub ready_candidates_ms: u64,
    pub no_ready_candidates_ms: u64,
    pub longest_no_ready_candidates: Option<Interval>,
    pub undecidable_ms: u64,
    pub no_ready_intervals: Vec<Interval>,
    pub undecidable_intervals: Vec<Interval>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
pub struct ServiceDelta {
    pub observed_ms: i64,
    pub ready_candidates_ms: i64,
    pub no_ready_candidates_ms: i64,
    pub longest_no_ready_candidates_ms: i64,
    pub undecidable_ms: i64,
}

#[derive(Debug, PartialEq, Eq, Serialize)]
pub struct ServiceComparison<'a> {
    pub service_uid: &'a str,
    pub service: &'a str,
    pub observed_in: ObservedIn,
    pub before: ServiceWindow,
    pub after: ServiceWindow,
    pub delta: ServiceDelta,
}

#[derive(Debug, PartialEq, Eq, Serialize)]
pub struct WindowSummary {
    pub from_ms: i64,
    pub until_ms: i64,
    pub window_ms: u64,
    pub observed_ms: u64,
    pub ready_candidates_ms: u64,
    pub no_ready_candidates_ms: u64,
    pub undecidable_ms: u64,
    pub coverage_gaps_ms: u64,
    pub longest_coverage_gap: Option<Interval>,
    pub coverage_gaps: Vec<CoverageGap>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
pub struct WindowDelta {
    pub observed_ms: i64,
    pub ready_candidates_ms: i64,
    pub no_ready_candidates_ms: i64,
    pub undecidable_ms: i64,
    pub coverage_gaps_ms: i64,
    pub longest_coverage_gap_ms: i64,
}

#[derive(Debug, PartialEq, Eq, Serialize)]
pub struct Report<'a> {
    pub scope: ScopeId,
    pub cluster: &'a str,
    pub namespace: &'a str,
    pub vip: SocketAddr,
    pub protocol: &'static str,
    pub from_ms: i64,
    pub split_ms: i64,
    pub until_ms: i64,
    pub window_ms: u64,
    pub before: WindowSummary,
    pub after: WindowSummary,
    pub delta: WindowDelta,
    pub services: Vec<ServiceComparison<'a>>,
}

fn clip(from_ms: i64, until_ms: i64, win_from: i64, win_until: i64) -> Option<(i64, i64)> {
    let lo = from_ms.max(win_from);
    let hi = until_ms.min(win_until);
    (lo < hi).then_some((lo, hi))
}

fn checked_add(total: &mut u64, amount: u64) -> Result<()> {
    *total = total.checked_add(amount).ok_or(InvalidInput)?;
    Ok(())
}

fn delta_ms(before: u64, after: u64) -> Result<i64> {
    let diff = i128::from(after) - i128::from(before);
    i64::try_from(diff).map_err(|_| InvalidInput)
}

fn push_interval(intervals: &mut Vec<Interval>, from_ms: i64, until_ms: i64) {
    if let Some(last) = intervals.last_mut().filter(|last| last.until_ms == from_ms) {
        last.until_ms = until_ms;
        last.duration_ms = last.until_ms.abs_diff(last.from_ms);
    } else {
        intervals.push(Interval {
            from_ms,
            until_ms,
            duration_ms: until_ms.abs_diff(from_ms),
        });
    }
}

fn longest_interval(intervals: &[Interval]) -> Option<Interval> {
    let mut best: Option<Interval> = None;
    for &interval in intervals {
        if best.is_none_or(|current| interval.duration_ms > current.duration_ms) {
            best = Some(interval);
        }
    }
    best
}

fn push_gap(gaps: &mut Vec<CoverageGap>, from_ms: i64, until_ms: i64, reason: &'static str) {
    if let Some(last) = gaps
        .last_mut()
        .filter(|last| last.until_ms == from_ms && last.reason == reason)
    {
        last.until_ms = until_ms;
        last.duration_ms = last.until_ms.abs_diff(last.from_ms);
    } else {
        gaps.push(CoverageGap {
            from_ms,
            until_ms,
            duration_ms: until_ms.abs_diff(from_ms),
            reason,
        });
    }
}

fn longest_gap(gaps: &[CoverageGap]) -> Option<Interval> {
    let mut best: Option<Interval> = None;
    for gap in gaps {
        let interval = Interval {
            from_ms: gap.from_ms,
            until_ms: gap.until_ms,
            duration_ms: gap.duration_ms,
        };
        if best.is_none_or(|current| interval.duration_ms > current.duration_ms) {
            best = Some(interval);
        }
    }
    best
}

impl ServiceWindow {
    fn record(&mut self, from_ms: i64, until_ms: i64, status: ReadinessStatus) -> Result<()> {
        let duration_ms = until_ms.abs_diff(from_ms);
        checked_add(&mut self.observed_ms, duration_ms)?;
        match status {
            ReadinessStatus::ReadyCandidates => {
                checked_add(&mut self.ready_candidates_ms, duration_ms)?;
            }
            ReadinessStatus::NoReadyCandidates => {
                checked_add(&mut self.no_ready_candidates_ms, duration_ms)?;
                push_interval(&mut self.no_ready_intervals, from_ms, until_ms);
            }
            ReadinessStatus::Undecidable => {
                checked_add(&mut self.undecidable_ms, duration_ms)?;
                push_interval(&mut self.undecidable_intervals, from_ms, until_ms);
            }
        }
        Ok(())
    }

    fn finish(&mut self) {
        self.longest_no_ready_candidates = longest_interval(&self.no_ready_intervals);
    }
}

impl WindowSummary {
    fn new(from_ms: i64, until_ms: i64) -> Self {
        Self {
            from_ms,
            until_ms,
            window_ms: until_ms.abs_diff(from_ms),
            observed_ms: 0,
            ready_candidates_ms: 0,
            no_ready_candidates_ms: 0,
            undecidable_ms: 0,
            coverage_gaps_ms: 0,
            longest_coverage_gap: None,
            coverage_gaps: Vec::new(),
        }
    }

    fn add_service(&mut self, service: &ServiceWindow) -> Result<()> {
        checked_add(&mut self.observed_ms, service.observed_ms)?;
        checked_add(&mut self.ready_candidates_ms, service.ready_candidates_ms)?;
        checked_add(
            &mut self.no_ready_candidates_ms,
            service.no_ready_candidates_ms,
        )?;
        checked_add(&mut self.undecidable_ms, service.undecidable_ms)?;
        Ok(())
    }

    fn record_gap(&mut self, from_ms: i64, until_ms: i64, reason: &'static str) -> Result<()> {
        checked_add(&mut self.coverage_gaps_ms, until_ms.abs_diff(from_ms))?;
        push_gap(&mut self.coverage_gaps, from_ms, until_ms, reason);
        Ok(())
    }

    fn finish(&mut self) -> Result<()> {
        self.longest_coverage_gap = longest_gap(&self.coverage_gaps);
        let total = self
            .observed_ms
            .checked_add(self.coverage_gaps_ms)
            .ok_or(InvalidInput)?;
        if total != self.window_ms {
            return Err(InvalidInput);
        }
        Ok(())
    }
}

fn split_service<'a>(
    service: &ServiceSummary<'a>,
    from_ms: i64,
    split_ms: i64,
    until_ms: i64,
) -> Result<ServiceComparison<'a>> {
    let mut before = ServiceWindow::default();
    let mut after = ServiceWindow::default();
    let mut prev_until: Option<i64> = None;

    for seg in &service.segments {
        if seg.from_ms >= seg.until_ms
            || seg.from_ms < from_ms
            || seg.until_ms > until_ms
            || seg.duration_ms != seg.until_ms.abs_diff(seg.from_ms)
            || prev_until.is_some_and(|prev| seg.from_ms < prev)
        {
            return Err(InvalidInput);
        }
        prev_until = Some(seg.until_ms);
        if let Some((lo, hi)) = clip(seg.from_ms, seg.until_ms, from_ms, split_ms) {
            before.record(lo, hi, seg.status)?;
        }
        if let Some((lo, hi)) = clip(seg.from_ms, seg.until_ms, split_ms, until_ms) {
            after.record(lo, hi, seg.status)?;
        }
    }

    before.finish();
    after.finish();

    if before.observed_ms.checked_add(after.observed_ms) != Some(service.observed_ms)
        || before
            .ready_candidates_ms
            .checked_add(after.ready_candidates_ms)
            != Some(service.ready_candidates_ms)
        || before
            .no_ready_candidates_ms
            .checked_add(after.no_ready_candidates_ms)
            != Some(service.no_ready_candidates_ms)
        || before.undecidable_ms.checked_add(after.undecidable_ms) != Some(service.undecidable_ms)
    {
        return Err(InvalidInput);
    }

    let observed_in = ObservedIn::from_observed(before.observed_ms, after.observed_ms)?;
    let before_longest = before
        .longest_no_ready_candidates
        .map_or(0, |interval| interval.duration_ms);
    let after_longest = after
        .longest_no_ready_candidates
        .map_or(0, |interval| interval.duration_ms);
    let delta = ServiceDelta {
        observed_ms: delta_ms(before.observed_ms, after.observed_ms)?,
        ready_candidates_ms: delta_ms(before.ready_candidates_ms, after.ready_candidates_ms)?,
        no_ready_candidates_ms: delta_ms(
            before.no_ready_candidates_ms,
            after.no_ready_candidates_ms,
        )?,
        longest_no_ready_candidates_ms: delta_ms(before_longest, after_longest)?,
        undecidable_ms: delta_ms(before.undecidable_ms, after.undecidable_ms)?,
    };

    Ok(ServiceComparison {
        service_uid: service.service_uid,
        service: service.service,
        observed_in,
        before,
        after,
        delta,
    })
}

/// Split one authorized `availability::Report` at `split_ms` into
/// `[from_ms, split_ms)` and `[split_ms, until_ms)` and compare per-Service-UID
/// ready candidates, undecidable readiness and VIP coverage gaps.
pub fn compare<'a>(summary: &AvailabilityReport<'a>, split_ms: i64) -> Result<Report<'a>> {
    let from_ms = summary.from_ms;
    let until_ms = summary.until_ms;
    if from_ms >= split_ms || split_ms >= until_ms {
        return Err(InvalidInput);
    }
    let window_ms = until_ms.abs_diff(from_ms);
    if summary.window_ms != window_ms {
        return Err(InvalidInput);
    }
    if summary
        .services
        .windows(2)
        .any(|pair| pair[0].service_uid >= pair[1].service_uid)
    {
        return Err(InvalidInput);
    }

    let mut before = WindowSummary::new(from_ms, split_ms);
    let mut after = WindowSummary::new(split_ms, until_ms);

    let mut services = Vec::with_capacity(summary.services.len());
    for service in &summary.services {
        let comparison = split_service(service, from_ms, split_ms, until_ms)?;
        before.add_service(&comparison.before)?;
        after.add_service(&comparison.after)?;
        services.push(comparison);
    }

    let mut prev_gap_until: Option<i64> = None;
    for gap in &summary.coverage_gaps {
        if gap.from_ms >= gap.until_ms
            || gap.from_ms < from_ms
            || gap.until_ms > until_ms
            || gap.duration_ms != gap.until_ms.abs_diff(gap.from_ms)
            || prev_gap_until.is_some_and(|prev| gap.from_ms < prev)
        {
            return Err(InvalidInput);
        }
        prev_gap_until = Some(gap.until_ms);
        if let Some((lo, hi)) = clip(gap.from_ms, gap.until_ms, from_ms, split_ms) {
            before.record_gap(lo, hi, gap.reason)?;
        }
        if let Some((lo, hi)) = clip(gap.from_ms, gap.until_ms, split_ms, until_ms) {
            after.record_gap(lo, hi, gap.reason)?;
        }
    }

    if before.coverage_gaps_ms.checked_add(after.coverage_gaps_ms) != Some(summary.coverage_gaps_ms)
    {
        return Err(InvalidInput);
    }
    before.finish()?;
    after.finish()?;

    let before_longest_gap = before
        .longest_coverage_gap
        .map_or(0, |interval| interval.duration_ms);
    let after_longest_gap = after
        .longest_coverage_gap
        .map_or(0, |interval| interval.duration_ms);
    let delta = WindowDelta {
        observed_ms: delta_ms(before.observed_ms, after.observed_ms)?,
        ready_candidates_ms: delta_ms(before.ready_candidates_ms, after.ready_candidates_ms)?,
        no_ready_candidates_ms: delta_ms(
            before.no_ready_candidates_ms,
            after.no_ready_candidates_ms,
        )?,
        undecidable_ms: delta_ms(before.undecidable_ms, after.undecidable_ms)?,
        coverage_gaps_ms: delta_ms(before.coverage_gaps_ms, after.coverage_gaps_ms)?,
        longest_coverage_gap_ms: delta_ms(before_longest_gap, after_longest_gap)?,
    };

    Ok(Report {
        scope: summary.scope,
        cluster: summary.cluster,
        namespace: summary.namespace,
        vip: summary.vip,
        protocol: summary.protocol,
        from_ms,
        split_ms,
        until_ms,
        window_ms,
        before,
        after,
        delta,
        services,
    })
}
