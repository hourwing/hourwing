// SPDX-License-Identifier: Apache-2.0
//! Project synchronized collector cuts into the existing PodHistory contract.
//! A watch cut is bounded by [through_ms, observed_ms], not by event receipt
//! times. Only the space *between* two cuts can be certified. Even a label-only
//! revision means the old and new PathVersions lack an equal right witness.

use super::{Changed, Error, Intervals, Path, PodStatus, Result, Tracker, BUDGET};
use hourwing_tablet_contract::entity_events::{
    PathVersions, PodAttributes, PodHistory, PodVersion,
};
use hourwing_tablet_contract::series::entity::EntityScope;
use hourwing_tablet_contract::TimeRange;
use std::mem::size_of;

impl<'a, S: PodStatus> Path<'a, S> {
    fn version(&self, owner: EntityScope<'a>, snapshot: usize, read: TimeRange) -> PodVersion<'a> {
        PodVersion {
            owner,
            pod_uid: &self.pod.metadata.uid,
            attributes: PodAttributes {
                pod: &self.pod.metadata.name,
                instance: self.instance,
                node_uid: &self.node.metadata.uid,
                replica_set_uid: &self.rs.metadata.uid,
                deployment_uid: &self.deployment.metadata.uid,
                phase: self.pod.phase(),
            },
            versions: PathVersions {
                pod: &self.pod.metadata.resource_version,
                node: &self.node.metadata.resource_version,
                replica_set: &self.rs.metadata.resource_version,
                deployment: &self.deployment.metadata.resource_version,
            },
            snapshot,
            read,
            valid_until_ms: None,
        }
    }
}

pub(super) struct Versions<'a> {
    rows: Vec<PodVersion<'a>>,
    remaining: usize,
    snapshot: usize,
    previous_start: usize,
}

impl<'a> Versions<'a> {
    pub fn new(remaining: usize) -> Self {
        Self {
            rows: Vec::new(),
            remaining,
            snapshot: 0,
            previous_start: 0,
        }
    }

    pub fn observe<S: PodStatus>(
        &mut self,
        owner: EntityScope<'a>,
        tracker: &Tracker<'a, S>,
        read: TimeRange,
        changes: Option<&Changed<'_>>,
    ) -> Result<()> {
        // A fresh LIST starts a new chain even with the very same UIDs,
        // versions and receipts. Reserve an empty cut for the interruption
        // so differences across it also report skipped_snapshots.
        if changes.is_none() && self.snapshot != 0 {
            self.snapshot += 1;
        }
        let start = self.rows.len();
        for path in tracker.paths() {
            let row = path.version(owner, self.snapshot, read);
            // Tracker iterates in UID order. Match only the immediately
            // preceding cut. Even exact version equality cannot rule out a
            // transient third party on the same IP inside this batch.
            if changes.is_some_and(|c| path.unchanged(c)) {
                let previous = &mut self.rows[self.previous_start..start];
                if let Ok(i) = previous.binary_search_by_key(&row.pod_uid, |v| v.pod_uid) {
                    let left = &mut previous[i];
                    if left.versions == row.versions && left.attributes == row.attributes {
                        left.valid_until_ms = Some(read.min_ts);
                    }
                }
            }
            self.push(row)?;
        }
        self.previous_start = start;
        self.snapshot += 1;
        Ok(())
    }

    // Charge all allocated observation slots, including spare capacity,
    // before passing the remaining independent budget to PodHistory.
    fn push(&mut self, row: PodVersion<'a>) -> Result<()> {
        let capacity = self.rows.capacity();
        if self.rows.len() == capacity {
            let available = self.remaining / size_of::<PodVersion<'_>>();
            let grow = capacity.max(1).min(available);
            if grow == 0 {
                return Err(BUDGET);
            }
            self.rows.try_reserve_exact(grow).map_err(|_| BUDGET)?;
            let bytes = (self.rows.capacity() - capacity) * size_of::<PodVersion<'_>>();
            self.remaining = self.remaining.checked_sub(bytes).ok_or(BUDGET)?;
        }
        self.rows.push(row);
        Ok(())
    }

    pub fn finish(
        self,
        owner: EntityScope<'a>,
        intervals: &mut Intervals<'a>,
    ) -> Result<PodHistory> {
        // EntityTimeline checks the exact clipped path for each observation.
        // Never independently widen or coalesce the placement side of a pair.
        for path in self.rows.iter().filter_map(|row| row.placement()) {
            intervals.push(path)?;
        }
        PodHistory::build(owner, &self.rows, self.remaining).map_err(Error::Entity)
    }
}
