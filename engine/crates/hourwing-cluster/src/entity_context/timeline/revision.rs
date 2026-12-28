// SPDX-License-Identifier: Apache-2.0
//! Opt-in correction of local Pod metric evidence. The host supplies both
//! trusted captures in correction order and a fresh grant for every query.
//! This compares valid time at one committed watermark. It cannot reconstruct
//! what was known at a prior ingestion time or enumerate all changed samples.

use super::{
    EntityTimeline, Evidence, Interval, Phase, TimelineAnchor, TimelineGrant, TimelineQuery,
    MAX_CALLS,
};
use crate::entity_context::{ContextBudget, ContextError, Limit, Observation};
use hourwing_faultfs::Fs;
use hourwing_tablet_contract::entity_events::PodHistory;
use hourwing_tablet_contract::series::entity::{EntityHistory, EntityScope};
use hourwing_tablet_contract::{Clock, ReadWatermark, TabletId, TimeRange};
use hourwing_tablet_store::PersistentTabletPool;
use std::mem::size_of;
use std::time::Instant;

type Result<T> = std::result::Result<T, RevisionError>;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum RevisionError {
    Context(ContextError),
    ConflictingSource,
    UnverifiedClock,
    WatermarkMismatch,
}

impl From<ContextError> for RevisionError {
    fn from(error: ContextError) -> Self {
        Self::Context(error)
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum CaptureClock {
    /// The issuer included clock uncertainty in the request/response
    /// bounds, expressed in the same milliseconds as the samples.
    SampleMillis,
    Unverified,
}

/// One trusted import. The host must bind both indexes from the same capture
/// to these identifiers. The indexes do not authenticate that assertion.
/// Nonzero IDs are opaque and local to the issuer. Neither ID is a timestamp
/// or a Kubernetes resourceVersion.
#[derive(Clone, Copy)]
pub struct HistoryRevision<'a> {
    pub owner: EntityScope<'a>,
    pub source_id: u32,
    pub revision_id: u64,
    pub clock: CaptureClock,
    pub placements: &'a EntityHistory,
    pub history: &'a PodHistory,
}

#[derive(Default)]
pub struct TimelineRevisions<'a>(Option<[HistoryRevision<'a>; 2]>);

#[derive(Debug, Eq, PartialEq)]
pub struct Comparison<'a> {
    pub owner: EntityScope<'a>,
    pub source_id: u32,
    pub before_revision: u64,
    pub after_revision: u64,
    pub tablet: TabletId,
    pub watermark: ReadWatermark,
    pub metric: &'a str,
    pub deployment_uid: Option<&'a str>,
    pub window: TimeRange,
    /// A complete partition per requested UID in roster order, including
    /// unknown and unchanged evidence. Never paired by name, IP or series.
    pub rows: Vec<ComparisonRow<'a>>,
}

#[derive(Debug, Eq, PartialEq)]
pub struct ComparisonRow<'a> {
    pub pod_uid: &'a str,
    /// Intersection of the two original, query-clipped validity windows.
    pub window: TimeRange,
    pub before: Version,
    pub after: Version,
}

#[derive(Debug, Eq, PartialEq)]
pub struct Version {
    pub source_window: TimeRange,
    pub evidence: LocalEvidence,
}

#[derive(Debug, Eq, PartialEq)]
pub enum LocalEvidence {
    UnknownAttributes,
    NoSeries,
    NoSample,
    /// The version's representative point falls outside this intersection.
    /// Even its projected attributes must not be copied into this row.
    WitnessElsewhere,
    Witnessed(Witness),
}

#[derive(Debug, Eq, PartialEq)]
pub struct Witness {
    pub point: Observation,
    pub phase: Option<Phase>,
    pub deployment_uid: Option<Box<str>>,
    pub replica_set_uid: Option<Box<str>>,
    pub node_uid: Option<Box<str>>,
}

/// Describes only the evidence shown for this UID. Addition and withdrawal
/// concern the association, never the insertion or deletion of a sample.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Effect {
    SameEvidence,
    Added,
    Withdrawn,
    /// The same committed point, with a known target on both sides.
    Reassigned,
    /// A known phase differs at the same point.
    PhaseChanged,
    /// Some projected field became known or unavailable.
    ProjectionChanged,
    /// Different representative points cannot establish reassignment.
    DifferentPoint,
    /// A change between unwitnessed coverage kinds.
    CoverageChanged,
    /// At least one version's witness lies outside the intersection.
    Recheck,
}

impl ComparisonRow<'_> {
    pub fn effect(&self) -> Effect {
        use LocalEvidence::{WitnessElsewhere, Witnessed};
        match (&self.before.evidence, &self.after.evidence) {
            (WitnessElsewhere, _) | (_, WitnessElsewhere) => Effect::Recheck,
            (a, b) if a == b => Effect::SameEvidence,
            (Witnessed(a), Witnessed(b)) => {
                if a.point != b.point {
                    Effect::DifferentPoint
                } else if [
                    (&a.deployment_uid, &b.deployment_uid),
                    (&a.replica_set_uid, &b.replica_set_uid),
                    (&a.node_uid, &b.node_uid),
                ]
                .iter()
                .any(|(x, y)| x.is_some() && y.is_some() && x != y)
                {
                    Effect::Reassigned
                } else if a.phase.is_some() && b.phase.is_some() && a.phase != b.phase {
                    Effect::PhaseChanged
                } else {
                    Effect::ProjectionChanged
                }
            }
            (Witnessed(_), _) => Effect::Withdrawn,
            (_, Witnessed(_)) => Effect::Added,
            _ => Effect::CoverageChanged,
        }
    }

    /// Discard the old version's derived association over this intersection
    /// when its bounds or evidence changed. A replacement point, if any,
    /// is usable only at its own timestamp. Recheck never certifies absence.
    pub fn invalidates_before(&self) -> bool {
        matches!(
            self.before.evidence,
            LocalEvidence::Witnessed(_) | LocalEvidence::WitnessElsewhere
        ) && self.before != self.after
    }
}

impl<'a> TimelineRevisions<'a> {
    /// Enable exactly this pair, without retaining any prior authorization.
    pub fn register(before: HistoryRevision<'a>, after: HistoryRevision<'a>) -> Result<Self> {
        if before.owner != after.owner {
            return Err(ContextError::Forbidden.into());
        }
        if before.source_id == 0
            || before.source_id != after.source_id
            || before.revision_id == 0
            || after.revision_id == 0
            || before.revision_id == after.revision_id
        {
            return Err(RevisionError::ConflictingSource);
        }
        if before.clock != CaptureClock::SampleMillis || after.clock != CaptureClock::SampleMillis {
            return Err(RevisionError::UnverifiedClock);
        }
        Ok(Self(Some([before, after])))
    }

    /// The host supplies the authenticated caller and current grant separately
    /// from the request. Both reads use precisely that grant, even for a
    /// revision once visible under broader permissions. Any error discards
    /// both results. Use Explore for explicit gaps instead of Complete's error.
    pub fn query<'q, F: Fs, C: Clock>(
        &self,
        caller: EntityScope<'_>,
        current: TimelineGrant<'q>,
        pool: &PersistentTabletPool<F, C>,
        expected: ReadWatermark,
        request: TimelineQuery<'q>,
    ) -> Result<Comparison<'q>> {
        let started = Instant::now();
        let [before, after] = self.0.ok_or(ContextError::Disabled)?;
        if caller != before.owner || caller != current.owner {
            return Err(ContextError::Forbidden.into());
        }
        let old = EntityTimeline::register(current, before.placements, before.history)?;
        let new = EntityTimeline::register(current, after.placements, after.history)?;

        // The readers do not return counters. Split cumulative limits up
        // front, retaining half of output for the comparison. Depth and
        // window width are per path. The deadline spans all three stages.
        let max = ContextBudget::MAX;
        let budget = request.budget;
        let timeout = budget.timeout.min(max.timeout);
        let remaining = || {
            timeout
                .checked_sub(started.elapsed())
                .filter(|d| !d.is_zero())
                .ok_or(ContextError::Budget(Limit::Timeout))
        };
        let mut output = Output(budget.max_output_bytes.min(max.max_output_bytes) / 2);
        let mut side = TimelineQuery {
            budget: ContextBudget {
                max_hops: budget.max_hops,
                max_entities: budget.max_entities.min(max.max_entities) / 2,
                max_edges: budget.max_edges.min(max.max_edges) / 2,
                max_fanout: budget.max_fanout.min(max.max_fanout) / 2,
                max_samples: budget.max_samples.min(max.max_samples) / 2,
                max_input_bytes: budget.max_input_bytes.min(max.max_input_bytes) / 2,
                max_output_bytes: output.0 / 2,
                timeout: remaining()?,
            },
            max_calls: request.max_calls.min(MAX_CALLS) / 2,
            ..request
        };
        let first = old.query(caller, pool, side)?;
        if first.watermark != expected {
            return Err(RevisionError::WatermarkMismatch);
        }
        side.budget.timeout = remaining()?;
        let second = new.query(caller, pool, side)?;
        if second.watermark != expected {
            return Err(RevisionError::WatermarkMismatch);
        }
        let (deployment_uid, roster) = match request.anchor {
            TimelineAnchor::Deployment(uid) => (Some(uid), current.allowed_pods),
            TimelineAnchor::Pods(pods) => (None, pods),
        };
        if first.pods.len() != roster.len() || second.pods.len() != roster.len() {
            return Err(ContextError::ConflictingHistory.into());
        }
        output.charge(
            size_of::<Comparison<'_>>()
                + current.owner.namespace.len()
                + current.owner.cluster.map_or(0, str::len)
                + current.metric.len()
                + deployment_uid.map_or(0, str::len),
        )?;
        let mut rows = Vec::new();
        for ((a, b), &pod_uid) in first.pods.iter().zip(&second.pods).zip(roster) {
            if a.pod_uid != pod_uid || b.pod_uid != pod_uid {
                return Err(ContextError::ConflictingHistory.into());
            }
            let mut left = a.intervals.as_slice();
            let mut right = b.intervals.as_slice();
            // Advance the earlier end, or both on a tie. No timestamp
            // arithmetic, even for a query ending at i64::MAX.
            while let (Some((x, xs)), Some((y, ys))) = (left.split_first(), right.split_first()) {
                remaining()?;
                let window = x
                    .window
                    .intersect(y.window)
                    .ok_or(ContextError::ConflictingHistory)?;
                output.reserve_row(&mut rows, pod_uid)?;
                rows.push(ComparisonRow {
                    pod_uid,
                    window,
                    before: output.project(x, window)?,
                    after: output.project(y, window)?,
                });
                if x.window.max_ts <= y.window.max_ts {
                    left = xs;
                }
                if y.window.max_ts <= x.window.max_ts {
                    right = ys;
                }
            }
            if !left.is_empty() || !right.is_empty() {
                return Err(ContextError::ConflictingHistory.into());
            }
        }
        remaining()?;
        Ok(Comparison {
            owner: current.owner,
            source_id: before.source_id,
            before_revision: before.revision_id,
            after_revision: after.revision_id,
            tablet: current.tablet,
            watermark: expected,
            metric: current.metric,
            deployment_uid,
            window: request.window,
            rows,
        })
    }
}

// Charge every occurrence of borrowed text, all reserved slots and the
// copies of projected IDs that outlive the two short-lived registrations.
struct Output(usize);

impl Output {
    fn charge(&mut self, bytes: usize) -> Result<()> {
        self.0 = self
            .0
            .checked_sub(bytes)
            .ok_or(ContextError::Budget(Limit::OutputBytes))?;
        Ok(())
    }

    fn reserve_row(&mut self, rows: &mut Vec<ComparisonRow<'_>>, uid: &str) -> Result<()> {
        self.charge(uid.len())?;
        let old = rows.capacity();
        if rows.len() == old {
            let size = size_of::<ComparisonRow<'_>>();
            let grow = old.max(1).min(self.0 / size);
            if grow == 0 {
                return Err(ContextError::Budget(Limit::OutputBytes).into());
            }
            rows.try_reserve_exact(grow)
                .map_err(|_| ContextError::Budget(Limit::OutputBytes))?;
            self.charge((rows.capacity() - old) * size)?;
        }
        Ok(())
    }

    fn project(&mut self, interval: &Interval<'_>, window: TimeRange) -> Result<Version> {
        let evidence = match interval.evidence {
            Evidence::UnknownAttributes => LocalEvidence::UnknownAttributes,
            Evidence::NoSeries => LocalEvidence::NoSeries,
            Evidence::NoSample => LocalEvidence::NoSample,
            Evidence::Witnessed { point, .. }
                if !(window.min_ts..=window.max_ts).contains(&point.timestamp_ms) =>
            {
                LocalEvidence::WitnessElsewhere
            }
            Evidence::Witnessed {
                point,
                phase,
                deployment_uid,
                replica_set_uid,
                node_uid,
            } => {
                for uid in [deployment_uid, replica_set_uid, node_uid]
                    .into_iter()
                    .flatten()
                {
                    self.charge(uid.len())?;
                }
                LocalEvidence::Witnessed(Witness {
                    point,
                    phase,
                    deployment_uid: deployment_uid.map(Box::from),
                    replica_set_uid: replica_set_uid.map(Box::from),
                    node_uid: node_uid.map(Box::from),
                })
            }
        };
        Ok(Version {
            source_window: interval.window,
            evidence,
        })
    }
}
