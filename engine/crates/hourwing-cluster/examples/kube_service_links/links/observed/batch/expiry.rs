// SPDX-License-Identifier: Apache-2.0
//! All-or-nothing batch expiry and continuity evaluation for source-attested
//! observations sharing one review instant, TTL, history, watermark and budget.

use super::super::expiry::{
    check_caller_group, check_service_segments, continuous_tail, AsOf, Observation, Recency, Status,
};
use super::super::{flow, history, Budget, Condition, FlowGrant, Grant, Plan, Result};
use super::capture::prepare_capture;
use super::{
    authorize_observed_backend, check_bindings, open_watermark_and_directory, prepare_inputs,
    resolve_verified_links, verify_watermark, MetricQuery, MetricTarget,
};
use hourwing_cluster::entity_links::{LinkBudget, LinkError, Signals};
use hourwing_faultfs::Fs;
use hourwing_tablet_contract::{Clock, ReadWatermark, ScopeId, TabletId, TimeRange};
use hourwing_tablet_store::PersistentTabletPool;
use serde::Serialize;
use std::collections::{btree_map::Entry, BTreeMap, BTreeSet};
use std::net::SocketAddr;
use std::time::Instant;

/// One deduplicated source-attested observation evaluated at the shared review
/// instant, in first-seen input order. Identical replays attach their input
/// index to `source_indices` without refreshing the event clock or adding
/// another entry.
#[derive(Debug, Eq, PartialEq, Serialize)]
pub struct ObservationEntry<'a> {
    pub source_indices: Vec<usize>,
    pub observation: Observation<'a>,
}

/// Resolved source-attested observations evaluated at one shared `as_of_ms`
/// and TTL on one route, committed watermark and total budget. Only each
/// entry's original millisecond carries a traffic and metric witness; no
/// external requests are issued.
#[derive(Debug, Eq, PartialEq, Serialize)]
pub struct ObservationBatch<'a> {
    pub scope: ScopeId,
    pub cluster: &'a str,
    pub namespace: &'a str,
    pub tablet: TabletId,
    pub watermark: ReadWatermark,
    pub entries: Vec<ObservationEntry<'a>>,
}

type CallerKey<'a> = (&'a str, &'a str, SocketAddr);
type MetricKey<'a> = (&'a str, &'a str, i64, i64);

enum Input<'i> {
    Singles(&'i [&'i [u8]]),
    Capture(&'i [u8]),
}

struct Target<'a> {
    source_indices: Vec<usize>,
    service_uid: &'a str,
    pod_uid: &'a str,
    window: TimeRange,
    recency: Recency,
}

impl<'a> AsOf<'_, 'a> {
    /// Explicit host batch entry combining `observed_as_of` and `#334`.
    ///
    /// Pass 1..=`flow::MAX_EVENTS` independent one-row flow captures sharing
    /// one `grant`, `source`, history, `pool`, committed watermark, total
    /// `budget`, review instant `as_of_ms` and TTL `keep_alive_seconds`.
    /// Expired, unknown caller continuity, unknown membership continuity and
    /// recent statuses remain separate; each entry's historical selectors stay
    /// scoped to its original millisecond. Replays deduplicate onto the first
    /// occurrence's `source_indices` without refreshing the event clock, and
    /// any failure discards the entire batch without returning a prefix.
    pub fn resolve_batch<F: Fs, C: Clock>(
        self,
        grant: &Grant<'_>,
        source: FlowGrant<'_>,
        pool: &PersistentTabletPool<F, C>,
        inputs: &[&[u8]],
        signals: Signals,
        budget: Budget,
    ) -> Result<ObservationBatch<'a>> {
        self.plan_batch(grant, source, pool, Input::Singles(inputs), signals, budget)
    }

    /// Resolve one trusted `kube_flow_history` JSON array under the same
    /// grants, deadline, watermark and total budget as `resolve_batch`.
    /// Supply 1..=256 observations in at most 256 KiB, including replays.
    /// Entries follow first occurrence. Each `source_indices` lists all
    /// zero-based positions in the original array, even after expiry.
    pub fn resolve_capture<F: Fs, C: Clock>(
        self,
        grant: &Grant<'_>,
        source: FlowGrant<'_>,
        pool: &PersistentTabletPool<F, C>,
        input: &[u8],
        signals: Signals,
        budget: Budget,
    ) -> Result<ObservationBatch<'a>> {
        self.plan_batch(grant, source, pool, Input::Capture(input), signals, budget)
    }

    fn plan_batch<F: Fs, C: Clock>(
        self,
        grant: &Grant<'_>,
        source: FlowGrant<'_>,
        pool: &PersistentTabletPool<F, C>,
        input: Input<'_>,
        signals: Signals,
        budget: Budget,
    ) -> Result<ObservationBatch<'a>> {
        let reg = self.links.0.as_ref().ok_or(LinkError::Disabled)?;
        let capture = reg.capture;
        let owner = capture.owner;
        let start = Instant::now();
        let timeout = budget.links.timeout.min(LinkBudget::MAX.timeout);
        let remaining = || {
            timeout
                .checked_sub(start.elapsed())
                .filter(|d| !d.is_zero())
                .ok_or(LinkError::Budget)
        };
        let count = if signals == Signals::Both { 2 } else { 1 };
        if budget.max_queries == 0
            || budget.links.max_links < count
            || budget.links.max_samples == 0
        {
            return Err(LinkError::Budget);
        }

        let prepared = match input {
            Input::Singles(inputs) => prepare_inputs(capture, grant, source, inputs, remaining)?,
            Input::Capture(bytes) => prepare_capture(capture, grant, source, bytes, remaining)?,
        };
        let unique_count = prepared.len();
        let mut recencies = Vec::with_capacity(unique_count);
        let mut caller_groups: BTreeMap<CallerKey<'a>, Vec<(usize, i64)>> = BTreeMap::new();
        let mut expired_timestamps: BTreeSet<i64> = BTreeSet::new();
        let mut min_unexpired_at: Option<i64> = None;

        for (index, item) in prepared.iter().enumerate() {
            remaining()?;
            let (_, recency) = self.policy.begin(grant, source, item.at)?;
            if recency.is_expired() {
                expired_timestamps.insert(item.at);
            } else {
                min_unexpired_at = Some(min_unexpired_at.map_or(item.at, |min| min.min(item.at)));
                let key = (item.caller.pod_uid, item.caller.pod, item.caller.instance);
                caller_groups.entry(key).or_default().push((index, item.at));
            }
            recencies.push(recency);
        }

        let replays = prepared
            .iter()
            .map(|item| item.source_indices.len().saturating_sub(1))
            .sum();
        let mut items_left = budget
            .max_items
            .min(history::Budget::MAX.max_items)
            .checked_sub(replays)
            .ok_or(LinkError::Budget)?;
        let lookup_bytes = budget.lookup_bytes.min(Budget::MAX.lookup_bytes);
        let max_fanout = budget
            .max_fanout
            .min(Budget::MAX.max_fanout)
            .min(flow::MAX_FANOUT);

        let mut caller_ok = vec![false; unique_count];
        for ((pod_uid, pod, instance), mut group) in caller_groups {
            group.sort_unstable_by_key(|&(_, at)| at);
            let mut caller_budget = history::Budget {
                max_fanout,
                max_items: items_left,
                lookup_bytes,
                timeout: remaining()?,
            };
            check_caller_group(
                capture,
                history::Backend {
                    pod_uid,
                    pod,
                    instance,
                },
                self.policy.as_of_ms,
                &group,
                &mut caller_budget,
                &mut caller_ok,
            )?;
            items_left = caller_budget.max_items;
        }
        for (recency, &covered) in recencies.iter_mut().zip(&caller_ok) {
            if !recency.is_expired() && !covered {
                recency.status = Status::UnknownCallerContinuity;
            }
        }

        let service_queries = expired_timestamps.len() + usize::from(min_unexpired_at.is_some());
        let items_per_service_query = items_left.checked_div(service_queries).unwrap_or_default();
        if items_per_service_query == 0 {
            return Err(LinkError::Budget);
        }

        let mut expired_segments = BTreeMap::new();
        for at in expired_timestamps {
            let end = at.checked_add(1).ok_or(LinkError::InvalidInput)?;
            let mut segments = capture.services.query(
                owner,
                &capture.pods,
                grant.tcp_vip,
                at,
                end,
                history::Budget {
                    max_fanout,
                    max_items: items_per_service_query,
                    lookup_bytes,
                    timeout: remaining()?,
                },
            )?;
            if segments.len() != 1 {
                return Err(LinkError::Unknown);
            }
            let segment = segments.pop().ok_or(LinkError::Unknown)?;
            if segment.from_ms != at || segment.until_ms != end {
                return Err(LinkError::Unknown);
            }
            expired_segments.insert(at, segment);
        }

        let unexpired_scan = if let Some(min_at) = min_unexpired_at {
            let until = self
                .policy
                .as_of_ms
                .checked_add(1)
                .ok_or(LinkError::InvalidInput)?;
            let segments = capture.services.query(
                owner,
                &capture.pods,
                grant.tcp_vip,
                min_at,
                until,
                history::Budget {
                    max_fanout,
                    max_items: items_per_service_query,
                    lookup_bytes,
                    timeout: remaining()?,
                },
            )?;
            if segments.is_empty() {
                return Err(LinkError::Unknown);
            }
            check_service_segments(grant, source, &segments)?;
            let tail = continuous_tail(&segments, until);
            Some((until, segments, tail))
        } else {
            None
        };

        let mut targets = Vec::with_capacity(unique_count);
        for (item, mut recency) in prepared.into_iter().zip(recencies) {
            let service_uid = if recency.is_expired() {
                let segment = expired_segments.get(&item.at).ok_or(LinkError::Unknown)?;
                if item.api_membership.as_ref() != Some(&segment.membership) {
                    return Err(LinkError::Unknown);
                }
                authorize_observed_backend(&segment.membership, item.backend, grant)?
            } else {
                let (until, segments, tail) = unexpired_scan.as_ref().ok_or(LinkError::Unknown)?;
                let idx = segments.partition_point(|segment| segment.until_ms <= item.at);
                let segment = segments.get(idx).ok_or(LinkError::Unknown)?;
                if segment.from_ms > item.at
                    || !(item.end..=*until).contains(&segment.until_ms)
                    || item.api_membership.as_ref() != Some(&segment.membership)
                {
                    return Err(LinkError::Unknown);
                }
                if idx < *tail {
                    recency.status = Status::UnknownMembershipContinuity;
                }
                authorize_observed_backend(&segment.membership, item.backend, grant)?
            };
            targets.push(Target {
                source_indices: item.source_indices,
                service_uid,
                pod_uid: item.backend.pod_uid,
                window: item.window,
                recency,
            });
        }

        check_bindings(reg, signals)?;
        let mut metric_index: BTreeMap<MetricKey<'a>, usize> = BTreeMap::new();
        let mut metric_targets = Vec::new();
        let mut target_groups = Vec::with_capacity(unique_count);
        for target in &targets {
            let key = (
                target.service_uid,
                target.pod_uid,
                target.window.min_ts,
                target.window.max_ts,
            );
            let group = match metric_index.entry(key) {
                Entry::Occupied(entry) => *entry.get(),
                Entry::Vacant(entry) => {
                    let id = metric_targets.len();
                    entry.insert(id);
                    metric_targets.push(MetricTarget {
                        service_uid: target.service_uid,
                        pod_uid: target.pod_uid,
                        window: target.window,
                    });
                    id
                }
            };
            target_groups.push(group);
        }

        let distinct_queries = metric_targets.len();
        let max_queries = budget.max_queries.min(Budget::MAX.max_queries);
        if distinct_queries > max_queries {
            return Err(LinkError::Budget);
        }
        let max_links = budget.links.max_links.min(LinkBudget::MAX.max_links);
        let total_links = unique_count.checked_mul(count).ok_or(LinkError::Budget)?;
        if total_links > max_links {
            return Err(LinkError::Budget);
        }
        // DataLinks::resolve() does not report scanned rows. Divide max_samples
        // across distinct metric targets so per-item budgets are never amplified.
        let max_samples = budget.links.max_samples.min(LinkBudget::MAX.max_samples);
        let samples_per_query = max_samples
            .checked_div(distinct_queries)
            .unwrap_or_default();
        if samples_per_query == 0 {
            return Err(LinkError::Budget);
        }
        remaining()?;

        let (watermark, directory) = open_watermark_and_directory(pool, grant.tablet)?;
        let cluster = owner.cluster.ok_or(LinkError::InvalidInput)?;

        let mut resolved_links = Vec::with_capacity(distinct_queries);
        for target in metric_targets {
            remaining()?;
            let links = resolve_verified_links(
                reg,
                grant,
                pool,
                directory,
                target,
                MetricQuery {
                    signals,
                    lookup_bytes,
                    links: LinkBudget {
                        max_samples: samples_per_query,
                        max_links: count,
                        timeout: remaining()?,
                    },
                },
            )?;
            resolved_links.push(links);
        }

        verify_watermark(pool, grant.tablet, watermark)?;
        remaining()?;

        let mut entries = Vec::with_capacity(unique_count);
        for (target, group) in targets.into_iter().zip(target_groups) {
            let conditions = resolved_links[group]
                .iter()
                .copied()
                .map(|link| Condition {
                    service_uid: target.service_uid,
                    inferred_via: "observed_via_service",
                    link,
                })
                .collect();
            entries.push(ObservationEntry {
                source_indices: target.source_indices,
                observation: Observation {
                    historical: Plan {
                        scope: owner.scope,
                        cluster,
                        namespace: owner.namespace,
                        tablet: grant.tablet,
                        watermark,
                        conditions,
                        gaps: Vec::new(),
                    },
                    recency: target.recency,
                },
            });
        }
        Ok(ObservationBatch {
            scope: owner.scope,
            cluster,
            namespace: owner.namespace,
            tablet: grant.tablet,
            watermark,
            entries,
        })
    }
}
