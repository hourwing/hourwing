// SPDX-License-Identifier: Apache-2.0
//! Explicit offline Pod LIST/WATCH input mode for `kube_service_watch`.
//!
//! Reuses `kube_entity_watch::import_watch_history`, `kube_service_watch::import_watch`,
//! `ServiceHistory::query`, `availability::summarize`, and `compare::compare`.
//!
//! The trusted local host pins one immutable issuer, scope, and common sample
//! clock outside the JSON for both LIST/WATCH captures. Neither JSON export can
//! authenticate its own producer, expand scope, or convert between clocks.
//! Watch disconnects, unconfirmed Pod bindings, label-only Pod revisions, and
//! Service/Slice mutations leave coverage gaps (`unknown`) without bridging.
//! Neither membership, unready/empty EndpointSlices, undecidable readiness, nor
//! coverage gaps prove actual VIP traffic or client-observed disconnection.

#[path = "../kube_entity_watch/import.rs"]
pub mod pods;

use super::import::history::{Budget, Segment, ServiceHistory};
use super::import::{encode, import_watch, Limits as ServiceLimits, Source};
use super::{availability, compare, import, Query, Report, OUTPUT_BYTES};
use hourwing_tablet_contract::entity_events::PodHistory;
use hourwing_tablet_contract::series::entity::{EntityError, EntityScope};
use serde::Serialize;
use std::net::SocketAddr;
use std::time::{Duration, Instant};

use EntityError::{Budget as BudgetErr, InvalidInput, ScopeMismatch};
type Result<T> = std::result::Result<T, EntityError>;

pub const MAX_INPUT_BYTES: usize = import::MAX_INPUT_BYTES + pods::MAX_INPUT_BYTES;
pub const MAX_HISTORY_BYTES: usize = 20 << 20;

/// Trusted host provenance bound to these exact capture bytes outside the JSON.
/// `sample_clock` identifies the shared time base on which both LIST/WATCH
/// collectors bound LIST reads, certified progress (`through_ms`), and
/// observation uncertainty (`observed_ms`).
#[derive(Clone, Copy)]
pub struct Export<'a, 'data> {
    pub source: Source<'a>,
    pub sample_clock: &'a str,
    pub bytes: &'data [u8],
}

/// Cumulative offline replay limits across both watch inputs, imported history
/// indexes, `ServiceHistory::query` execution, serialized JSON output, and a
/// cooperative wall-clock timeout.
#[derive(Clone, Copy)]
pub struct Limits {
    pub max_input_bytes: usize,
    pub max_history_bytes: usize,
    pub service_limits: ServiceLimits,
    pub query_budget: Budget,
    pub max_output_bytes: usize,
}

impl Limits {
    pub const MAX: Self = Self {
        max_input_bytes: MAX_INPUT_BYTES,
        max_history_bytes: MAX_HISTORY_BYTES,
        service_limits: ServiceLimits::MAX,
        query_budget: Budget::MAX,
        max_output_bytes: OUTPUT_BYTES,
    };
}

pub(super) fn valid_identifier(value: &str) -> bool {
    (1..=253).contains(&value.len())
        && value
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'-' | b'_'))
}

pub(super) fn check_host_and_query(
    source: Source<'_>,
    sample_clock: &str,
    query: Query,
    split_ms: Option<i64>,
) -> Result<()> {
    if source.owner.scope.is_reserved()
        || !valid_identifier(source.issuer)
        || !source.owner.cluster.is_some_and(valid_identifier)
        || !valid_identifier(source.owner.namespace)
        || !valid_identifier(sample_clock)
    {
        return Err(InvalidInput);
    }
    if query.vip.port() == 0
        || query.vip != SocketAddr::new(query.vip.ip(), query.vip.port())
        || query.from_ms >= query.until_ms
    {
        return Err(InvalidInput);
    }
    if let Some(split) = split_ms {
        if query.from_ms >= split || split >= query.until_ms {
            return Err(InvalidInput);
        }
    }
    Ok(())
}

fn check_inputs(
    services: Export<'_, '_>,
    pods: Export<'_, '_>,
    query: Query,
    split_ms: Option<i64>,
    limits: Limits,
) -> Result<()> {
    if services.source.owner != pods.source.owner
        || services.source.issuer != pods.source.issuer
        || services.sample_clock != pods.sample_clock
    {
        return Err(ScopeMismatch);
    }
    check_host_and_query(services.source, services.sample_clock, query, split_ms)?;
    let max_input = limits.max_input_bytes.min(MAX_INPUT_BYTES);
    if limits.max_output_bytes == 0
        || services.bytes.len() > import::MAX_INPUT_BYTES
        || pods.bytes.len() > pods::MAX_INPUT_BYTES
        || services.bytes.len().saturating_add(pods.bytes.len()) > max_input
    {
        return Err(BudgetErr);
    }
    Ok(())
}

fn remaining(started: Instant, timeout: Duration) -> Result<Duration> {
    timeout
        .checked_sub(started.elapsed())
        .filter(|d| !d.is_zero())
        .ok_or(BudgetErr)
}

fn load_pod_watch(owner: EntityScope<'_>, input: &[u8], budget: usize) -> Result<PodHistory> {
    let (_, index) = pods::import_watch_history(owner, input, budget, Some(budget)).map_err(
        |error| match error {
            pods::Error::Entity(entity) => entity,
            pods::Error::Json { .. } | pods::Error::Evidence(_) => InvalidInput,
        },
    )?;
    index.ok_or(InvalidInput)
}

struct Prepared<'a> {
    owner: EntityScope<'a>,
    cluster: &'a str,
    service_limits: ServiceLimits,
    query_budget: Budget,
    max_output_bytes: usize,
    started: Instant,
    timeout: Duration,
    history: ServiceHistory<'a>,
    pods: PodHistory,
}

impl<'a> Prepared<'a> {
    fn import(
        services: Export<'a, '_>,
        pods: Export<'_, '_>,
        query: Query,
        split_ms: Option<i64>,
        limits: Limits,
    ) -> Result<Self> {
        let started = Instant::now();
        let timeout = limits.query_budget.timeout.min(Budget::MAX.timeout);
        check_inputs(services, pods, query, split_ms, limits)?;
        remaining(started, timeout)?;

        let owner = services.source.owner;
        let cluster = owner.cluster.ok_or(InvalidInput)?;

        // Reserve up to 4 MiB for Service frames and 8 MiB per Pod index.
        let history_bytes = limits.max_history_bytes.min(MAX_HISTORY_BYTES);
        let share = history_bytes / 5;
        let service_limits = ServiceLimits {
            max_objects: limits
                .service_limits
                .max_objects
                .min(ServiceLimits::MAX.max_objects),
            max_visits: limits
                .service_limits
                .max_visits
                .min(ServiceLimits::MAX.max_visits),
            max_frames: limits
                .service_limits
                .max_frames
                .min(ServiceLimits::MAX.max_frames),
            max_history_bytes: limits
                .service_limits
                .max_history_bytes
                .min(share)
                .min(ServiceLimits::MAX.max_history_bytes),
        };

        let history = import_watch(services.source, services.bytes, service_limits)?;
        remaining(started, timeout)?;
        let pods = load_pod_watch(owner, pods.bytes, 2 * share)?;
        remaining(started, timeout)?;

        Ok(Self {
            owner,
            cluster,
            service_limits,
            query_budget: limits.query_budget,
            max_output_bytes: limits.max_output_bytes.min(OUTPUT_BYTES),
            started,
            timeout,
            history,
            pods,
        })
    }

    fn query(&self, query: Query) -> Result<Vec<Segment<'_>>> {
        let budget = Budget {
            timeout: remaining(self.started, self.timeout)?,
            ..self.query_budget
        };
        let segments = self.history.query(
            self.owner,
            &self.pods,
            query.vip,
            query.from_ms,
            query.until_ms,
            budget,
        )?;
        remaining(self.started, self.timeout)?;
        Ok(segments)
    }

    fn finish(&self, value: &impl Serialize) -> Result<Vec<u8>> {
        remaining(self.started, self.timeout)?;
        let bytes = encode(value, self.max_output_bytes)?;
        remaining(self.started, self.timeout)?;
        Ok(bytes)
    }
}

/// Build both watch histories under the same host-attested issuer, scope, and
/// sample clock. Return nothing until the entire authorized report fits.
pub fn lookup(
    services: Export<'_, '_>,
    pods: Export<'_, '_>,
    query: Query,
    limits: Limits,
) -> Result<Vec<u8>> {
    let prepared = Prepared::import(services, pods, query, None, limits)?;
    let segments = prepared.query(query)?;
    let report = Report {
        scope: prepared.owner.scope,
        cluster: prepared.cluster,
        namespace: prepared.owner.namespace,
        vip: query.vip,
        protocol: "TCP",
        segments,
    };
    prepared.finish(&report)
}

/// Summarize ready candidates over time, proven no-ready intervals, undecidable
/// readiness, and coverage gaps per Service UID from paired Service and Pod
/// LIST/WATCH exports. Return nothing until the entire authorized report fits.
pub fn availability_report(
    services: Export<'_, '_>,
    pods: Export<'_, '_>,
    query: Query,
    limits: Limits,
) -> Result<Vec<u8>> {
    let prepared = Prepared::import(services, pods, query, None, limits)?;
    let segments = prepared.query(query)?;
    let report = availability::summarize(
        prepared.owner,
        query,
        &segments,
        services.bytes,
        prepared.service_limits,
    )?;
    prepared.finish(&report)
}

/// Compare ready candidates, proven no-ready intervals, undecidable readiness,
/// and coverage gaps across `[from_ms, split_ms)` and `[split_ms, until_ms)`
/// per Service UID from paired Service and Pod LIST/WATCH exports. Return
/// nothing until the entire authorized report fits.
pub fn compare_report(
    services: Export<'_, '_>,
    pods: Export<'_, '_>,
    query: Query,
    split_ms: i64,
    limits: Limits,
) -> Result<Vec<u8>> {
    let prepared = Prepared::import(services, pods, query, Some(split_ms), limits)?;
    let segments = prepared.query(query)?;
    let summary = availability::summarize(
        prepared.owner,
        query,
        &segments,
        services.bytes,
        prepared.service_limits,
    )?;
    remaining(prepared.started, prepared.timeout)?;
    let report = compare::compare(&summary, split_ms)?;
    prepared.finish(&report)
}
