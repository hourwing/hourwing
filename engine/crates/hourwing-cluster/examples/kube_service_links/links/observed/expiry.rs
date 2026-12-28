// SPDX-License-Identifier: Apache-2.0
//! Query-time visibility of one authenticated observation. Neither the
//! expiry clock nor Watch progress is a heartbeat from the caller.

use super::{
    flow, history, Budget, Capture, FlowGrant, Grant, Membership, Plan, Result, ServiceLinks,
};
use hourwing_cluster::entity_links::{LinkError, Signals};
use hourwing_faultfs::Fs;
use hourwing_tablet_contract::entity_events::PodQuery;
use hourwing_tablet_contract::{Clock, TimeRange};
use hourwing_tablet_store::PersistentTabletPool;
use serde::Serialize;
use std::time::Instant;

#[derive(Debug, Eq, PartialEq, Serialize)]
pub struct Observation<'a> {
    /// Only the original millisecond has a traffic and metric witness.
    pub historical: Plan<'a>,
    pub recency: Recency,
}

#[derive(Debug, Eq, PartialEq, Serialize)]
pub struct Recency {
    pub last_observed_ms: i64,
    pub as_of_ms: i64,
    /// Exclusive policy cutoff, never a claim of coverage up to this time.
    pub expires_at_ms: i64,
    pub status: Status,
}

#[derive(Debug, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Status {
    Recent,
    Expired,
    UnknownCallerContinuity,
    UnknownMembershipContinuity,
}

#[derive(Clone, Copy)]
pub(super) struct Policy {
    pub(super) as_of_ms: i64,
    keep_alive_seconds: u32,
}

pub struct AsOf<'s, 'a> {
    pub(super) links: &'s ServiceLinks<'a>,
    pub(super) policy: Policy,
}

impl<'a> ServiceLinks<'a> {
    /// Opt in on the authenticated capture clock. The host chooses a TTL
    /// of 1..=3600 seconds and supplies both grants through as_of_ms, even
    /// when expired. Use the paired Capture::import_watch evidence. No wall
    /// clock, ingestion time or later traffic event is used.
    pub fn observed_as_of(&self, as_of_ms: i64, keep_alive_seconds: u32) -> AsOf<'_, 'a> {
        AsOf {
            links: self,
            policy: Policy {
                as_of_ms,
                keep_alive_seconds,
            },
        }
    }
}

impl<'a> AsOf<'_, 'a> {
    /// Same event and metric contract as resolve_observed. List the
    /// observation only if recency.is_recent(). Failure to prove continuity
    /// says nothing about actual traffic, deletion time or service health.
    pub fn resolve<F: Fs, C: Clock>(
        self,
        grant: &Grant<'_>,
        source: FlowGrant<'_>,
        pool: &PersistentTabletPool<F, C>,
        input: &[u8],
        signals: Signals,
        budget: Budget,
    ) -> Result<Observation<'a>> {
        let (historical, recency) = self.links.observed_plan(
            grant,
            (source, input),
            pool,
            signals,
            budget,
            Some(self.policy),
        )?;
        Ok(Observation {
            historical,
            recency: recency.ok_or(LinkError::Unknown)?,
        })
    }
}

impl Policy {
    pub(super) fn begin(
        self,
        grant: &Grant<'_>,
        source: FlowGrant<'_>,
        at: i64,
    ) -> Result<(TimeRange, Recency)> {
        let span = TimeRange::inclusive(at, self.as_of_ms).map_err(|_| LinkError::InvalidInput)?;
        if !(1..=3600).contains(&self.keep_alive_seconds) {
            return Err(LinkError::InvalidInput);
        }
        let expires_at_ms = at
            .checked_add(i64::from(self.keep_alive_seconds) * 1000)
            .ok_or(LinkError::InvalidInput)?;
        if at < source.from_ms
            || self.as_of_ms >= source.until_ms
            || !grant.window.contains_range(span)
        {
            return Err(LinkError::Forbidden);
        }
        let status = if self.as_of_ms >= expires_at_ms {
            Status::Expired
        } else {
            Status::Recent
        };
        Ok((
            span,
            Recency {
                last_observed_ms: at,
                as_of_ms: self.as_of_ms,
                expires_at_ms,
                status,
            },
        ))
    }

    pub(super) fn review(
        self,
        grant: &Grant<'_>,
        source: FlowGrant<'_>,
        at: i64,
        capture: &Capture<'_>,
        caller: history::Backend<'_>,
        budget: &mut history::Budget,
    ) -> Result<Recency> {
        let (span, mut recency) = self.begin(grant, source, at)?;
        budget.max_fanout = budget.max_fanout.min(flow::MAX_FANOUT);
        if !recency.is_expired() {
            let mut covered = [false];
            check_caller_group(
                capture,
                caller,
                span.max_ts,
                &[(0, span.min_ts)],
                budget,
                &mut covered,
            )?;
            if !covered[0] {
                recency.status = Status::UnknownCallerContinuity;
            }
        }
        Ok(recency)
    }
}

// The caller need not be a member of the Service. Follow only contiguous
// certified placements, never the next observation after a miss. Charge
// each lookup before passing the remaining items to the single roster scan.
// `entries` must be sorted ascending by `at_ms`.
pub(super) fn check_caller_group(
    capture: &Capture<'_>,
    caller: history::Backend<'_>,
    as_of_ms: i64,
    entries: &[(usize, i64)],
    budget: &mut history::Budget,
    covered: &mut [bool],
) -> Result<()> {
    let start = Instant::now();
    let query = PodQuery {
        owner: capture.owner,
        pod_uid: caller.pod_uid,
        max_bytes: budget.lookup_bytes,
    };
    let instance = caller.instance.to_string();
    budget.max_items = budget.max_items.min(history::Budget::MAX.max_items);
    let mut index = 0;
    while index < entries.len() {
        let mut cursor = entries[index].1;
        let mut reached = true;
        while cursor <= as_of_ms {
            if start.elapsed() >= budget.timeout {
                return Err(LinkError::Budget);
            }
            budget.max_items = budget.max_items.checked_sub(1).ok_or(LinkError::Budget)?;
            let Some(row) = capture.pods.at(query, cursor)? else {
                reached = false;
                break;
            };
            if row.owner != query.owner || row.pod_uid != caller.pod_uid {
                return Err(LinkError::Forbidden);
            }
            if row.attributes.pod != caller.pod || row.attributes.instance != instance {
                reached = false;
                break;
            }
            let Some(end) = row.valid_until_ms.filter(|&end| end > cursor) else {
                reached = false;
                break;
            };
            cursor = end;
        }
        if reached {
            for &(entry_index, _) in &entries[index..] {
                covered[entry_index] = true;
            }
            break;
        }
        while index < entries.len() && entries[index].1 <= cursor {
            covered[entries[index].0] = false;
            index += 1;
        }
    }
    Ok(())
}

pub(super) fn check_service_segments(
    grant: &Grant<'_>,
    source: FlowGrant<'_>,
    segments: &[history::Segment<'_>],
) -> Result<()> {
    let mut members = flow::MAX_MEMBERS;
    for segment in segments {
        if let Membership::Known(set) = &segment.membership {
            members = members
                .checked_sub(set.slice_uids.len() + set.backends.len())
                .ok_or(LinkError::Budget)?;
            if set.service != grant.service
                || !grant.generations.contains_key(set.service_uid)
                || !source.services.contains(&set.service_uid)
                || set
                    .slice_uids
                    .iter()
                    .any(|uid| !source.slices.contains(uid))
                || set
                    .backends
                    .iter()
                    .any(|p| !source.backends.contains(&p.pod_uid))
            {
                return Err(LinkError::Forbidden);
            }
        }
    }
    Ok(())
}

/// Earliest segment index whose suffix remains contiguous with identical
/// membership through `until_ms`, or `segments.len()` if none reaches it.
pub(super) fn continuous_tail(segments: &[history::Segment<'_>], until_ms: i64) -> usize {
    let Some(last) = segments.last() else {
        return 0;
    };
    if last.until_ms != until_ms || last.until_ms <= last.from_ms {
        return segments.len();
    }
    let mut tail = segments.len() - 1;
    while tail > 0 {
        let prev = &segments[tail - 1];
        let next = &segments[tail];
        if prev.until_ms != next.from_ms
            || prev.until_ms <= prev.from_ms
            || prev.membership != next.membership
        {
            break;
        }
        tail -= 1;
    }
    tail
}

impl Recency {
    pub fn is_recent(&self) -> bool {
        self.status == Status::Recent
    }

    pub fn is_expired(&self) -> bool {
        self.status == Status::Expired
    }

    // ServiceHistory already checks every backend placement. Demand the
    // same complete roster as the event across adjacent intervals. Validate
    // later generations and siblings even if an earlier gap ruled us out.
    pub(super) fn check_service(
        &mut self,
        grant: &Grant<'_>,
        source: FlowGrant<'_>,
        segments: &[history::Segment<'_>],
    ) -> Result<()> {
        if self.is_expired() {
            return Ok(());
        }
        let first = segments.first().ok_or(LinkError::Unknown)?;
        check_service_segments(grant, source, segments)?;
        let continuous = self.as_of_ms.checked_add(1).is_some_and(|until| {
            first.from_ms == self.last_observed_ms && continuous_tail(segments, until) == 0
        });
        if !continuous {
            self.status = Status::UnknownMembershipContinuity;
        }
        Ok(())
    }
}
