// SPDX-License-Identifier: Apache-2.0
//! Explicit, local fan-in over one immutable pool. No remote or replica fallback.

use super::NodeGroup;
use crate::PersistentTabletPool;
use hourwing_faultfs::Fs;
use hourwing_tablet_contract::series::entity::{
    Entity, EntityError, EntityHistory, EntityQuery, EntityScope,
};
use hourwing_tablet_contract::{
    Clock, ContractError, ReadWatermark, ScopeGroupId, ScopeId, SeqRange, SlotRange, TabletId,
    TabletRole, TabletSeq, TimeRange,
};
use std::collections::BTreeSet;
use std::mem::size_of;

mod metrics;

const DAY_MS: i64 = 86_400_000;
type Result<T> = std::result::Result<T, EntityError>;

/// A fixed set of local sources for one scope and inclusive UTC window.
#[must_use]
pub struct LocalEntityWindow<'p, F: Fs, C: Clock> {
    pool: &'p PersistentTabletPool<F, C>,
    scope_group: ScopeGroupId,
    scope: ScopeId,
    window: TimeRange,
    expected: &'p [(TabletId, SlotRange, ReadWatermark)],
    max_views: usize,
}

/// One actual read, including days with no confirmed contribution.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct TabletDayRead {
    pub tablet_id: TabletId,
    pub slots: SlotRange,
    pub watermark: ReadWatermark,
    pub window: TimeRange,
    pub has_confirmed_samples: bool,
}

/// Positive evidence only. The read list accounts for the supplied tablets,
/// not the completeness of the caller's routing map or entity history.
#[derive(Debug, PartialEq)]
pub struct AcrossNodeGroups<'a> {
    pub owner: EntityScope<'a>,
    pub deployment_uid: &'a str,
    pub metric: &'a str,
    pub scope_group: ScopeGroupId,
    pub requested_window: TimeRange,
    /// UTC day, then tablet ID. These cuts do not form an atomic snapshot.
    pub reads: Vec<TabletDayRead>,
    /// Ordered by (timestamp_ms, node_uid). None and absent keys mean unknown.
    pub confirmed: Option<Vec<NodeGroup<'a>>>,
}

impl<F: Fs, C: Clock> PersistentTabletPool<F, C> {
    /// The caller supplies the authorized routing set as (tablet, slots,
    /// exact read watermark) triples. Every tablet must serve the entire
    /// requested window from this pool. Only fully covered local primaries
    /// are supported. No externally labelled views or partial results enter.
    pub fn local_entity_window<'p>(
        &'p self,
        scope_group: ScopeGroupId,
        scope: ScopeId,
        window: TimeRange,
        expected: &'p [(TabletId, SlotRange, ReadWatermark)],
        max_views: usize,
    ) -> LocalEntityWindow<'p, F, C> {
        LocalEntityWindow {
            pool: self,
            scope_group,
            scope,
            window,
            expected,
            max_views,
        }
    }
}

impl<F: Fs, C: Clock> LocalEntityWindow<'_, F, C> {
    /// Use one history, deployment, selector and node grant for all reads.
    /// Sum tablet subtotals in ascending tablet ID order. No prefix escapes
    /// a late error. Empty reads still consume a view and report their cut.
    ///
    /// max_views bounds days times tablets. max_samples and max_groups are
    /// cumulative, counting local groups even when several merge into one.
    /// Reserve selector checks, receipts, partials and output from
    /// query.max_bytes first, then share the remainder equally among the
    /// reads. Caller data and storage reader buffers remain separate.
    pub fn confirmed_deployment_node_groups_across<'a>(
        self,
        history: &'a EntityHistory,
        mut query: EntityQuery<'a>,
        owner: EntityScope<'a>,
        authorized_nodes: &BTreeSet<&str>,
        mut max_samples: usize,
        max_groups: usize,
    ) -> Result<AcrossNodeGroups<'a>> {
        if owner.scope != self.scope
            || owner.namespace.is_empty()
            || owner.cluster == Some("")
            || authorized_nodes.is_empty()
        {
            return Err(EntityError::ScopeMismatch);
        }
        let Entity::Deployment(deployment_uid) = query.entity else {
            return Err(EntityError::InvalidInput);
        };
        let limit = max_groups.min(max_samples);
        if limit == 0 {
            return Err(EntityError::Budget);
        }
        self.check_live()?;
        let mut bytes = query.max_bytes;
        check_filters(query, deployment_uid, owner, authorized_nodes, &mut bytes)?;
        let mut reads = self.plan(&mut bytes)?;
        let mut partials = reserve::<(TabletId, NodeGroup<'_>)>(limit, &mut bytes)?;
        let mut groups = reserve::<NodeGroup<'_>>(limit, &mut bytes)?;
        query.max_bytes = bytes / reads.len();

        for read in &mut reads {
            // The same immutable pool supplies the fence, manifest and pin.
            // Open exactly this tablet/day here, including for empty reads
            // where the single-tablet method returns no metadata.
            let view = self
                .pool
                .open_selected_read_view(read.tablet_id, self.scope, read.watermark, &[read.window])
                .map_err(EntityError::Storage)?;
            let remaining = limit - partials.len();
            // The local API requires positive limits. At an exact limit
            // allow an emptiness check, never an extra contribution.
            let Some(local) = view.confirmed_deployment_node_groups(
                history,
                query,
                owner,
                authorized_nodes,
                if remaining == 0 {
                    1
                } else {
                    max_samples.max(1)
                },
                remaining.max(1),
            )?
            else {
                continue;
            };
            if local.owner != owner {
                return Err(EntityError::ScopeMismatch);
            }
            if local.watermark != read.watermark
                || local.requested_window != read.window
                || local.deployment_uid != deployment_uid
                || local.metric != query.metric
            {
                return Err(EntityError::InvalidInput);
            }
            if local.groups.len() > remaining {
                return Err(EntityError::Budget);
            }
            read.has_confirmed_samples = true;
            for group in local.groups {
                if !(read.window.min_ts..=read.window.max_ts).contains(&group.timestamp_ms) {
                    return Err(EntityError::InvalidInput);
                }
                max_samples = max_samples
                    .checked_sub(group.sample_count)
                    .ok_or(EntityError::Budget)?;
                partials.push((read.tablet_id, group));
            }
        }

        // Each local key is unique and UTC slices are disjoint. The tablet
        // tie-breaker makes floating-point addition independent of input order.
        partials.sort_unstable_by_key(|(id, g)| (g.timestamp_ms, g.node_uid, *id));
        for (_, next) in partials {
            match groups.last_mut() {
                Some(last)
                    if (last.timestamp_ms, last.node_uid) == (next.timestamp_ms, next.node_uid) =>
                {
                    last.sample_count = last
                        .sample_count
                        .checked_add(next.sample_count)
                        .ok_or(EntityError::Budget)?;
                    last.sum += next.sum;
                    if !last.sum.is_finite() {
                        return Err(EntityError::InvalidInput);
                    }
                }
                _ => groups.push(next),
            }
        }
        self.check_live()?;
        Ok(AcrossNodeGroups {
            owner,
            deployment_uid,
            metric: query.metric,
            scope_group: self.scope_group,
            requested_window: self.window,
            reads,
            confirmed: (!groups.is_empty()).then_some(groups),
        })
    }

    fn check_live(&self) -> Result<()> {
        if self.pool.is_poisoned() {
            return Err(EntityError::Storage(ContractError::StorageIo(
                "local entity read on a poisoned store".into(),
            )));
        }
        Ok(())
    }

    fn plan(&self, bytes: &mut usize) -> Result<Vec<TabletDayRead>> {
        let TimeRange { min_ts, max_ts } = self.window;
        if min_ts > max_ts || self.expected.is_empty() {
            return Err(EntityError::InvalidInput);
        }
        let days = usize::try_from(max_ts.div_euclid(DAY_MS) - min_ts.div_euclid(DAY_MS) + 1)
            .map_err(|_| EntityError::Budget)?;
        let views = days
            .checked_mul(self.expected.len())
            .filter(|n| *n <= self.max_views)
            .ok_or(EntityError::Budget)?;
        let mut reads = reserve(views, bytes)?;
        let mut window = utc_slice(min_ts, max_ts);
        for &(tablet_id, slots, cut) in self.expected {
            let watermark = self.checked_watermark(tablet_id, slots, cut)?;
            reads.push(TabletDayRead {
                tablet_id,
                slots,
                watermark,
                window,
                has_confirmed_samples: false,
            });
        }
        // A repeated tablet necessarily has the same verified slot range.
        // Also reject a different ID claiming any of those slots.
        reads.sort_unstable_by_key(|r| r.slots);
        if reads.windows(2).any(|w| w[0].slots.overlaps(w[1].slots)) {
            return Err(EntityError::InvalidInput);
        }
        reads.sort_unstable_by_key(|r| r.tablet_id);
        for _ in 1..days {
            if window.max_ts >= max_ts {
                return Err(EntityError::InvalidInput);
            }
            window = utc_slice(window.max_ts + 1, max_ts);
            let start = reads.len();
            reads.extend_from_within(..self.expected.len());
            for read in &mut reads[start..] {
                read.window = window;
            }
        }
        if window.max_ts != max_ts {
            return Err(EntityError::InvalidInput);
        }
        Ok(reads)
    }

    fn checked_watermark(
        &self,
        tablet_id: TabletId,
        slots: SlotRange,
        cut: ReadWatermark,
    ) -> Result<ReadWatermark> {
        let fence = self
            .pool
            .tablet_fence_state(tablet_id)
            .map_err(EntityError::Storage)?;
        let coverage = self
            .pool
            .tablet_coverage(tablet_id)
            .map_err(EntityError::Storage)?;
        if coverage.scope_group != self.scope_group {
            return Err(EntityError::ScopeMismatch);
        }
        if fence.role != TabletRole::Primary {
            return Err(EntityError::Storage(ContractError::RoleMismatch {
                tablet_id,
                expected: TabletRole::Primary.as_str(),
                actual: fence.role.as_str(),
            }));
        }
        if SlotRange::new(slots.start, slots.end_inclusive).is_err()
            || fence.tablet_id != tablet_id
            || coverage.tablet_id != tablet_id
            || fence.slot_range != slots
            || coverage.slot_range != slots
            || fence.installed_epoch != cut.epoch
            || fence.fenced_epoch != cut.epoch
            || coverage.epoch != cut.epoch
            || coverage.committed_seq != fence.committed_seq
            || fence.durable_seq < fence.committed_seq
        {
            return Err(EntityError::InvalidInput);
        }
        // Do not let the ordinary selected reader silently lower the cut.
        // Reject incomplete replicas before asking for gap details, which
        // may otherwise allocate a copy of the entire pending interval set.
        if !coverage.is_fully_caught_up() {
            return Err(EntityError::Storage(ContractError::InvalidArgument(
                "local entity read requires complete tablet coverage",
            )));
        }
        coverage
            .require_local_query_complete(cut.committed_seq, self.window)
            .map_err(EntityError::Storage)?;
        if cut.committed_seq != TabletSeq::ZERO
            && !coverage.covered_seqs_contains(SeqRange {
                start: TabletSeq::FIRST,
                end_inclusive: cut.committed_seq,
            })
        {
            return Err(EntityError::InvalidInput);
        }
        Ok(ReadWatermark::new(fence.installed_epoch, cut.committed_seq))
    }
}

// A contradictory exact filter could otherwise hide every matching path,
// including the one that would have exposed a grant mismatch.
fn check_filters(
    query: EntityQuery<'_>,
    deployment_uid: &str,
    owner: EntityScope<'_>,
    authorized_nodes: &BTreeSet<&str>,
    bytes: &mut usize,
) -> Result<()> {
    let mut labels = reserve(query.labels.len(), bytes)?;
    for &(name, value) in query.labels {
        match name {
            "namespace" if value != owner.namespace => return Err(EntityError::ScopeMismatch),
            "cluster" if Some(value) != owner.cluster => return Err(EntityError::ScopeMismatch),
            "node_uid" if !authorized_nodes.contains(value) => {
                return Err(EntityError::ScopeMismatch)
            }
            "__name__" if value != query.metric => return Err(EntityError::InvalidInput),
            "deployment_uid" if value != deployment_uid => return Err(EntityError::InvalidInput),
            _ => {}
        }
        let key = match name {
            "replicaset_uid" => "replica_set_uid",
            "uid" => "pod_uid",
            _ => name,
        };
        labels.push((key, value));
    }
    labels.sort_unstable();
    if labels
        .windows(2)
        .any(|w| w[0].0 == w[1].0 && w[0].1 != w[1].1)
    {
        return Err(EntityError::InvalidInput);
    }
    Ok(())
}

// Work from the requested start, never from a possibly unrepresentable
// midnight before i64::MIN or after i64::MAX.
fn utc_slice(min_ts: i64, end: i64) -> TimeRange {
    let remaining = DAY_MS - 1 - min_ts.rem_euclid(DAY_MS);
    TimeRange {
        min_ts,
        max_ts: end.min(min_ts.saturating_add(remaining)),
    }
}

fn reserve<T>(count: usize, bytes: &mut usize) -> Result<Vec<T>> {
    let cost = count
        .checked_mul(size_of::<T>())
        .ok_or(EntityError::Budget)?;
    *bytes = bytes.checked_sub(cost).ok_or(EntityError::Budget)?;
    let mut buffer = Vec::new();
    buffer
        .try_reserve_exact(count)
        .map_err(|_| EntityError::Budget)?;
    if buffer.capacity() > count {
        return Err(EntityError::Budget);
    }
    Ok(buffer)
}
