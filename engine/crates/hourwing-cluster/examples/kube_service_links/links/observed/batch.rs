// SPDX-License-Identifier: Apache-2.0
//! All-or-nothing batch of source-attested observations on one authorized
//! service window, history capture, committed watermark and shared budget.

#[path = "batch/capture.rs"]
mod capture;
#[path = "batch/expiry.rs"]
mod expiry;

use super::super::Registration;
use super::{
    authorize, flow, history, valid_grant, Budget, Capture, Condition, FlowGrant, Grant,
    Membership, Path, Plan, PodCheck, Result, ServiceLinks,
};
use hourwing_cluster::entity_links::{DataLink, LinkBudget, LinkError, LinkRequest, Signals};
use hourwing_faultfs::Fs;
use hourwing_tablet_contract::series::entity::{Entity, EntityQuery};
use hourwing_tablet_contract::{
    Clock, ReadWatermark, ReplicaSeriesDirectory, ScopeId, TabletId, TabletRole, TimeRange,
};
use hourwing_tablet_store::PersistentTabletPool;
use serde::de::IgnoredAny;
use serde::{Deserialize, Serialize};
use std::collections::{btree_map::Entry, BTreeMap};
use std::time::{Duration, Instant};

/// One deduplicated source-attested observation in first-seen input order.
/// Identical replays attach their input index to `source_indices` rather than
/// producing another entry; entries are never a count of distinct requests,
/// traffic shares or causality.
#[derive(Debug, Eq, PartialEq, Serialize)]
pub struct ObservedEntry<'a> {
    pub source_indices: Vec<usize>,
    pub plan: Plan<'a>,
}

/// Resolved source-attested observations sharing one route, committed
/// watermark and total budget. No external requests are issued.
#[derive(Debug, Eq, PartialEq, Serialize)]
pub struct ObservedBatch<'a> {
    pub scope: ScopeId,
    pub cluster: &'a str,
    pub namespace: &'a str,
    pub tablet: TabletId,
    pub watermark: ReadWatermark,
    pub entries: Vec<ObservedEntry<'a>>,
}

#[derive(Deserialize)]
struct EventId {
    event_id: String,
}

fn event_id(observation: &flow::Observation) -> Result<String> {
    let bytes = serde_json::to_vec(observation).map_err(|_| LinkError::InvalidInput)?;
    let row: EventId = serde_json::from_slice(&bytes).map_err(|_| LinkError::InvalidInput)?;
    Ok(row.event_id)
}

struct Prepared<'a> {
    source_indices: Vec<usize>,
    observation: flow::Observation,
    api_membership: Option<Membership<'a>>,
    caller: history::Backend<'a>,
    backend: history::Backend<'a>,
    at: i64,
    end: i64,
    window: TimeRange,
}

fn prepare_event<'a>(
    grant: &Grant<'_>,
    event: flow::Finding<'a>,
    source_indices: Vec<usize>,
    members_left: &mut usize,
) -> Result<Prepared<'a>> {
    if let Some(Membership::Known(set)) = &event.api_membership {
        // Flow history folds identical rows. Charge the full roster for
        // every occurrence, just as for independent one-row captures.
        let cost = (set.backends.len() + set.slice_uids.len())
            .checked_mul(source_indices.len())
            .ok_or(LinkError::Budget)?;
        *members_left = members_left.checked_sub(cost).ok_or(LinkError::Budget)?;
    }
    let (Path::ObservedViaService, PodCheck::Verified(caller), PodCheck::Verified(backend)) =
        (&event.path, &event.caller_pod, &event.observed_backend)
    else {
        return Err(LinkError::Unknown);
    };
    let at = event.at_ms();
    let end = at.checked_add(1).ok_or(LinkError::InvalidInput)?;
    let window = TimeRange::half_open(at, end).map_err(|_| LinkError::InvalidInput)?;
    if event.service_vip() != Some(grant.tcp_vip) || !grant.window.contains_range(window) {
        return Err(LinkError::Forbidden);
    }
    if !valid_grant(grant) {
        return Err(LinkError::InvalidInput);
    }
    Ok(Prepared {
        source_indices,
        observation: event.observation,
        api_membership: event.api_membership,
        caller: *caller,
        backend: *backend,
        at,
        end,
        window,
    })
}

#[derive(Clone, Copy)]
struct MetricTarget<'a> {
    service_uid: &'a str,
    pod_uid: &'a str,
    window: TimeRange,
}

#[derive(Clone, Copy)]
struct MetricQuery {
    signals: Signals,
    lookup_bytes: usize,
    links: LinkBudget,
}

fn prepare_inputs<'a>(
    capture: &'a Capture<'a>,
    grant: &Grant<'_>,
    source: FlowGrant<'_>,
    inputs: &[&[u8]],
    remaining: impl Fn() -> Result<Duration>,
) -> Result<Vec<Prepared<'a>>> {
    let owner = capture.owner;
    if inputs.is_empty() {
        return Err(LinkError::InvalidInput);
    }
    if inputs.len() > flow::MAX_EVENTS {
        return Err(LinkError::Budget);
    }
    let mut total_bytes = 0usize;
    for input in inputs {
        total_bytes = total_bytes
            .checked_add(input.len())
            .ok_or(LinkError::Budget)?;
    }
    if total_bytes > flow::MAX_INPUT_BYTES {
        return Err(LinkError::Budget);
    }
    if source.owner != owner || grant.owner != owner {
        return Err(LinkError::Forbidden);
    }
    remaining()?;

    // Validate, authorize and deduplicate every input before touching the
    // tablet pool. Charge cumulative members across the whole batch.
    let mut members_left = flow::MAX_MEMBERS;
    let mut by_id: BTreeMap<String, usize> = BTreeMap::new();
    let mut prepared: Vec<Prepared<'a>> = Vec::new();
    for (input_index, input) in inputs.iter().enumerate() {
        remaining()?;
        serde_json::from_slice::<[IgnoredAny; 1]>(input).map_err(|_| LinkError::InvalidInput)?;
        let [event]: [flow::Finding<'a>; 1] =
            flow::resolve(source, &capture.services, &capture.pods, input)?
                .try_into()
                .map_err(|_| LinkError::InvalidInput)?;
        let item = prepare_event(grant, event, vec![input_index], &mut members_left)?;
        let id = event_id(&item.observation)?;
        match by_id.entry(id) {
            Entry::Occupied(entry) => {
                let existing = &mut prepared[*entry.get()];
                if existing.observation != item.observation {
                    return Err(LinkError::Unknown);
                }
                existing.source_indices.push(input_index);
            }
            Entry::Vacant(entry) => {
                entry.insert(prepared.len());
                prepared.push(item);
            }
        }
    }
    Ok(prepared)
}

fn authorize_observed_backend<'a>(
    membership: &Membership<'a>,
    backend: history::Backend<'a>,
    grant: &Grant<'_>,
) -> Result<&'a str> {
    let Membership::Known(set) = membership else {
        return Err(LinkError::Unknown);
    };
    let backends: Vec<_> = set
        .backends
        .iter()
        .copied()
        .filter(|&candidate| candidate == backend)
        .collect();
    let narrowed = history::Segment {
        from_ms: 0,
        until_ms: 1,
        membership: Membership::Known(history::Evidence {
            service: set.service,
            service_uid: set.service_uid,
            inferred_via: set.inferred_via,
            slice_uids: Vec::new(),
            backends,
        }),
    };
    if authorize(std::slice::from_ref(&narrowed), grant)? != 1 {
        return Err(LinkError::Unknown);
    }
    Ok(set.service_uid)
}

fn check_bindings(reg: &Registration<'_>, signals: Signals) -> Result<()> {
    if (matches!(signals, Signals::Logs | Signals::Both) && !reg.logs)
        || (matches!(signals, Signals::Traces | Signals::Both) && !reg.traces)
    {
        return Err(LinkError::Unbound);
    }
    Ok(())
}

fn open_watermark_and_directory<F: Fs, C: Clock>(
    pool: &PersistentTabletPool<F, C>,
    tablet: TabletId,
) -> Result<(ReadWatermark, &ReplicaSeriesDirectory)> {
    let fence = pool
        .tablet_fence_state(tablet)
        .map_err(|_| LinkError::Unavailable)?;
    if !matches!(fence.role, TabletRole::Primary | TabletRole::Secondary) {
        return Err(LinkError::Unavailable);
    }
    let watermark = ReadWatermark::new(fence.installed_epoch, fence.committed_seq);
    let (directory, _) = pool
        .tablet_directory_with_gen(tablet)
        .map_err(|_| LinkError::Unavailable)?;
    Ok((watermark, directory))
}

fn verify_watermark<F: Fs, C: Clock>(
    pool: &PersistentTabletPool<F, C>,
    tablet: TabletId,
    watermark: ReadWatermark,
) -> Result<()> {
    let after = pool
        .tablet_fence_state(tablet)
        .map_err(|_| LinkError::Unavailable)?;
    if !matches!(after.role, TabletRole::Primary | TabletRole::Secondary)
        || ReadWatermark::new(after.installed_epoch, after.committed_seq) != watermark
    {
        return Err(LinkError::Unavailable);
    }
    Ok(())
}

fn resolve_verified_links<'a, F: Fs, C: Clock>(
    reg: &Registration<'a>,
    grant: &Grant<'_>,
    pool: &PersistentTabletPool<F, C>,
    directory: &ReplicaSeriesDirectory,
    target: MetricTarget<'a>,
    query: MetricQuery,
) -> Result<Vec<DataLink<'a>>> {
    let owner = reg.capture.owner;
    let count = if query.signals == Signals::Both { 2 } else { 1 };
    let result = reg.resolver.resolve(
        owner,
        pool,
        LinkRequest {
            tablet: grant.tablet,
            metric: EntityQuery {
                entity: Entity::Pod(target.pod_uid),
                metric: grant.metric,
                labels: &[],
                max_bytes: query.lookup_bytes,
            },
            window: target.window,
            signals: query.signals,
            budget: query.links,
        },
    )?;
    if !result.unknown.is_empty() || result.links.len() != count {
        return Err(LinkError::Unknown);
    }
    for &link in &result.links {
        if link.owner != owner || link.pod_uid != target.pod_uid {
            return Err(LinkError::Forbidden);
        }
        if link.window != target.window || link.confirmed_by.timestamp_ms != target.window.min_ts {
            return Err(LinkError::Unknown);
        }
        reg.capture
            .check_witness(directory, target.service_uid, link, query.lookup_bytes)?;
    }
    Ok(result.links)
}

struct BatchTarget<'a> {
    source_indices: Vec<usize>,
    service_uid: &'a str,
    pod_uid: &'a str,
    window: TimeRange,
}

impl<'a> ServiceLinks<'a> {
    /// Explicit host batch entry built on `resolve_observed`.
    ///
    /// Pass 1..=`flow::MAX_EVENTS` independent one-row flow captures sharing
    /// one `grant`, `source`, history, `pool`, committed watermark and total
    /// `budget`. Identical replayed observations deduplicate onto the first
    /// occurrence's `source_indices`; conflicting duplicate `event_id`s fail
    /// closed with `LinkError::Unknown`. Candidate-only or direct traffic is
    /// never promoted, distinct UIDs and unproven gaps are never merged, and
    /// any failure discards the entire batch without returning a prefix.
    pub fn resolve_observed_batch<F: Fs, C: Clock>(
        &self,
        grant: &Grant<'_>,
        source: FlowGrant<'_>,
        pool: &PersistentTabletPool<F, C>,
        inputs: &[&[u8]],
        signals: Signals,
        budget: Budget,
    ) -> Result<ObservedBatch<'a>> {
        let reg = self.0.as_ref().ok_or(LinkError::Disabled)?;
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
        let prepared = prepare_inputs(capture, grant, source, inputs, remaining)?;

        let unique_count = prepared.len();
        let replays = inputs.len().saturating_sub(unique_count);
        let max_items = budget
            .max_items
            .min(history::Budget::MAX.max_items)
            .checked_sub(replays)
            .ok_or(LinkError::Budget)?;
        let items_per_query = max_items.checked_div(unique_count).unwrap_or_default();
        if items_per_query == 0 {
            return Err(LinkError::Budget);
        }
        let lookup_bytes = budget.lookup_bytes.min(Budget::MAX.lookup_bytes);
        let max_fanout = budget.max_fanout.min(Budget::MAX.max_fanout);

        let mut targets = Vec::with_capacity(unique_count);
        for item in prepared {
            let segments = capture.services.query(
                owner,
                &capture.pods,
                grant.tcp_vip,
                item.at,
                item.end,
                history::Budget {
                    max_fanout,
                    max_items: items_per_query,
                    lookup_bytes,
                    timeout: remaining()?,
                },
            )?;
            if segments.len() != 1 {
                return Err(LinkError::Unknown);
            }
            let segment = segments.first().ok_or(LinkError::Unknown)?;
            if segment.from_ms != item.at
                || segment.until_ms != item.end
                || item.api_membership.as_ref() != Some(&segment.membership)
            {
                return Err(LinkError::Unknown);
            }
            let service_uid = authorize_observed_backend(&segment.membership, item.backend, grant)?;
            targets.push(BatchTarget {
                source_indices: item.source_indices,
                service_uid,
                pod_uid: item.backend.pod_uid,
                window: item.window,
            });
        }

        check_bindings(reg, signals)?;
        let max_queries = budget.max_queries.min(Budget::MAX.max_queries);
        if unique_count > max_queries {
            return Err(LinkError::Budget);
        }
        let max_links = budget.links.max_links.min(LinkBudget::MAX.max_links);
        let total_links = unique_count.checked_mul(count).ok_or(LinkError::Budget)?;
        if total_links > max_links {
            return Err(LinkError::Budget);
        }
        // DataLinks::resolve() does not report scanned rows. Divide max_samples
        // across unique observations so per-item budgets are never amplified.
        let max_samples = budget.links.max_samples.min(LinkBudget::MAX.max_samples);
        let samples_per_query = max_samples.checked_div(unique_count).unwrap_or_default();
        if samples_per_query == 0 {
            return Err(LinkError::Budget);
        }
        remaining()?;

        let (watermark, directory) = open_watermark_and_directory(pool, grant.tablet)?;
        let cluster = owner.cluster.ok_or(LinkError::InvalidInput)?;

        let mut links_left = max_links;
        let mut entries = Vec::with_capacity(unique_count);
        for target in targets {
            remaining()?;
            let links = resolve_verified_links(
                reg,
                grant,
                pool,
                directory,
                MetricTarget {
                    service_uid: target.service_uid,
                    pod_uid: target.pod_uid,
                    window: target.window,
                },
                MetricQuery {
                    signals,
                    lookup_bytes,
                    links: LinkBudget {
                        max_samples: samples_per_query,
                        max_links: count.min(links_left),
                        timeout: remaining()?,
                    },
                },
            )?;
            links_left = links_left
                .checked_sub(links.len())
                .ok_or(LinkError::Budget)?;
            let conditions = links
                .into_iter()
                .map(|link| Condition {
                    service_uid: target.service_uid,
                    inferred_via: "observed_via_service",
                    link,
                })
                .collect();
            entries.push(ObservedEntry {
                source_indices: target.source_indices,
                plan: Plan {
                    scope: owner.scope,
                    cluster,
                    namespace: owner.namespace,
                    tablet: grant.tablet,
                    watermark,
                    conditions,
                    gaps: Vec::new(),
                },
            });
        }
        verify_watermark(pool, grant.tablet, watermark)?;
        remaining()?;
        Ok(ObservedBatch {
            scope: owner.scope,
            cluster,
            namespace: owner.namespace,
            tablet: grant.tablet,
            watermark,
            entries,
        })
    }
}
