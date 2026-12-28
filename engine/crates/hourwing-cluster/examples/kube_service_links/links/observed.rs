// SPDX-License-Identifier: Apache-2.0
//! One source-attested event, one Pod metric query, no external requests.

#[path = "observed/batch.rs"]
mod batch;
#[path = "observed/expiry.rs"]
mod expiry;

use super::flow::{Path, PodCheck};
use super::{
    authorize, flow, history, identifier, Budget, Capture, Condition, FlowGrant, Grant, Membership,
    Plan, Result, ServiceLinks,
};
use hourwing_cluster::entity_links::{LinkBudget, LinkError, LinkRequest, Signals};
use hourwing_faultfs::Fs;
use hourwing_tablet_contract::series::entity::{Entity, EntityQuery};
use hourwing_tablet_contract::{Clock, ReadWatermark, TimeRange};
use hourwing_tablet_store::PersistentTabletPool;
use serde::de::IgnoredAny;
use std::time::Instant;

fn valid_grant(grant: &Grant<'_>) -> bool {
    grant.tablet.is_valid()
        && identifier(grant.service)
        && (1..=255).contains(&grant.metric.len())
        && grant.metric.bytes().enumerate().all(|(i, b)| {
            b.is_ascii_alphabetic() || matches!(b, b'_' | b':') || (i > 0 && b.is_ascii_digit())
        })
}

struct Target<'a> {
    service_uid: &'a str,
    pod_uid: &'a str,
    window: TimeRange,
    recency: Option<expiry::Recency>,
}

impl<'a> Capture<'a> {
    fn observed_target(
        &'a self,
        grant: &Grant<'_>,
        source: FlowGrant<'_>,
        input: &[u8],
        mut budget: history::Budget,
        policy: Option<expiry::Policy>,
    ) -> Result<Target<'a>> {
        let start = Instant::now();
        if source.owner != self.owner || grant.owner != self.owner {
            return Err(LinkError::Forbidden);
        }
        if input.len() > flow::MAX_INPUT_BYTES {
            return Err(LinkError::Budget);
        }
        // Count before flow::resolve deduplicates replays. Only the original
        // decoder interprets the row, including duplicate fields and UIDs.
        serde_json::from_slice::<[IgnoredAny; 1]>(input).map_err(|_| LinkError::InvalidInput)?;
        let [event]: [flow::Finding<'_>; 1] =
            flow::resolve(source, &self.services, &self.pods, input)?
                .try_into()
                .map_err(|_| LinkError::InvalidInput)?;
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

        // Flow checks the event under its own hard limits. Charge the caller
        // and the whole roster to one history budget before narrowing metric
        // authorization to the observed member at the original instant.
        let timeout = budget.timeout;
        let remaining = || {
            timeout
                .checked_sub(start.elapsed())
                .ok_or(LinkError::Budget)
        };
        budget.timeout = remaining()?;
        let mut recency = policy
            .map(|p| p.review(grant, source, at, self, *caller, &mut budget))
            .transpose()?;
        let until = match &recency {
            Some(r) if !r.is_expired() => {
                r.as_of_ms.checked_add(1).ok_or(LinkError::InvalidInput)?
            }
            _ => end,
        };
        budget.timeout = remaining()?;
        let mut segments =
            self.services
                .query(self.owner, &self.pods, grant.tcp_vip, at, until, budget)?;
        if let Some(review) = &mut recency {
            review.check_service(grant, source, &segments)?;
        } else if segments.len() != 1 {
            return Err(LinkError::Unknown);
        }
        let segment = segments.first_mut().ok_or(LinkError::Unknown)?;
        if segment.from_ms != at
            || !(end..=until).contains(&segment.until_ms)
            || event.api_membership.as_ref() != Some(&segment.membership)
        {
            return Err(LinkError::Unknown);
        }
        let Membership::Known(set) = &mut segment.membership else {
            return Err(LinkError::Unknown);
        };
        let service_uid = set.service_uid;
        set.backends.retain(|candidate| candidate == backend);
        if authorize(std::slice::from_ref(segment), grant)? != 1 {
            return Err(LinkError::Unknown);
        }
        Ok(Target {
            service_uid,
            pod_uid: backend.pod_uid,
            window,
            recency,
        })
    }
}

impl<'a> ServiceLinks<'a> {
    /// The host supplies both authenticated grants and a trusted one-row
    /// flow capture on the history clock. Flow access covers all candidates.
    /// Only the observed backend needs metric access in this Service UID.
    /// Unknown means no complete path or committed witness at that instant.
    /// A selector implies neither a log/span hit nor causality.
    pub fn resolve_observed<F: Fs, C: Clock>(
        &self,
        grant: &Grant<'_>,
        source: FlowGrant<'_>,
        pool: &PersistentTabletPool<F, C>,
        input: &[u8],
        signals: Signals,
        budget: Budget,
    ) -> Result<Plan<'a>> {
        self.observed_plan(grant, (source, input), pool, signals, budget, None)
            .map(|(plan, _)| plan)
    }

    fn observed_plan<F: Fs, C: Clock>(
        &self,
        grant: &Grant<'_>,
        (source, input): (FlowGrant<'_>, &[u8]),
        pool: &PersistentTabletPool<F, C>,
        signals: Signals,
        budget: Budget,
        policy: Option<expiry::Policy>,
    ) -> Result<(Plan<'a>, Option<expiry::Recency>)> {
        let reg = self.0.as_ref().ok_or(LinkError::Disabled)?;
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
        let lookup_bytes = budget.lookup_bytes.min(Budget::MAX.lookup_bytes);
        let Target {
            service_uid,
            pod_uid,
            window,
            recency,
        } = reg.capture.observed_target(
            grant,
            source,
            input,
            history::Budget {
                max_fanout: budget.max_fanout.min(Budget::MAX.max_fanout),
                max_items: budget.max_items,
                lookup_bytes,
                timeout: remaining()?,
            },
            policy,
        )?;
        let owner = reg.capture.owner;
        let result = reg.resolver.resolve(
            owner,
            pool,
            LinkRequest {
                tablet: grant.tablet,
                metric: EntityQuery {
                    entity: Entity::Pod(pod_uid),
                    metric: grant.metric,
                    labels: &[],
                    max_bytes: lookup_bytes,
                },
                window,
                signals,
                budget: LinkBudget {
                    timeout: remaining()?,
                    ..budget.links
                },
            },
        )?;
        if !result.unknown.is_empty() || result.links.len() != count {
            return Err(LinkError::Unknown);
        }
        let fence = pool
            .tablet_fence_state(grant.tablet)
            .map_err(|_| LinkError::Unavailable)?;
        let (directory, _) = pool
            .tablet_directory_with_gen(grant.tablet)
            .map_err(|_| LinkError::Unavailable)?;
        let mut conditions = Vec::with_capacity(count);
        for link in result.links {
            if link.owner != owner || link.pod_uid != pod_uid {
                return Err(LinkError::Forbidden);
            }
            if link.window != window || link.confirmed_by.timestamp_ms != window.min_ts {
                return Err(LinkError::Unknown);
            }
            reg.capture
                .check_witness(directory, service_uid, link, lookup_bytes)?;
            conditions.push(Condition {
                service_uid,
                inferred_via: "observed_via_service",
                link,
            });
        }
        remaining()?;
        let plan = Plan {
            scope: owner.scope,
            cluster: owner.cluster.ok_or(LinkError::InvalidInput)?,
            namespace: owner.namespace,
            tablet: grant.tablet,
            watermark: ReadWatermark::new(fence.installed_epoch, fence.committed_seq),
            conditions,
            gaps: Vec::new(),
        };
        Ok((plan, recency))
    }
}
