// SPDX-License-Identifier: Apache-2.0
//! Opt-in, local metric → external log/trace query planning for Kubernetes Pods.
//!
//! The embedding application authenticates the caller and registers one trusted
//! history and binding set per permitted (ScopeId, cluster, namespace). A source
//! ID is local to that tenant. No URLs, credentials, expressions or I/O to the
//! external source are part of this interface. All identity tests are equality.

use hourwing_faultfs::Fs;
use hourwing_tablet_contract::series::entity::{
    EntityError, EntityHistory, EntityQuery, EntityScope, EntitySelection,
};
use hourwing_tablet_contract::{
    Clock, ReadWatermark, SampleValue, SeriesId, TabletId, TabletRole, TimeRange,
};
use hourwing_tablet_store::PersistentTabletPool;
use std::collections::BTreeMap;
use std::time::{Duration, Instant};

pub mod exemplars;
pub mod metrics;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Severity {
    Trace,
    Debug,
    Info,
    Warn,
    Error,
    Fatal,
}

/// One registered selector per signal. The limit applies to each external query.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DataLinkBinding {
    Logs {
        source_id: u32,
        severity_min: Severity,
        limit: u16,
    },
    Traces {
        source_id: u32,
        error_only: bool,
        limit: u16,
    },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Signals {
    Logs,
    Traces,
    Both,
}

/// Caller limits can lower the hard caps. EntityQuery::max_bytes separately
/// bounds metric selection (up to 1 MiB). At most 1024 distinct placement
/// windows are retained. The underlying reader owns its per-series buffers
/// and cooperatively checks the deadline between batches.
#[derive(Clone, Copy, Debug)]
pub struct LinkBudget {
    pub max_samples: usize,
    pub max_links: usize,
    pub timeout: Duration,
}

impl LinkBudget {
    pub const MAX: Self = Self {
        max_samples: 65_536,
        max_links: 1024,
        timeout: Duration::from_secs(5),
    };
}

#[derive(Clone, Copy)]
pub struct LinkRequest<'a> {
    pub tablet: TabletId,
    pub metric: EntityQuery<'a>,
    /// Inclusive milliseconds, at most one day.
    pub window: TimeRange,
    pub signals: Signals,
    pub budget: LinkBudget,
}

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub struct MetricPoint {
    pub timestamp_ms: i64,
    pub series_id: SeriesId,
}

/// Match every identity field exactly. Use the inclusive millisecond window
/// for log timestamps and for span overlap. The point is evidence only.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct DataLink<'a> {
    pub owner: EntityScope<'a>,
    pub pod_uid: &'a str,
    pub window: TimeRange,
    pub binding: DataLinkBinding,
    pub confirmed_by: MetricPoint,
}

#[derive(Debug, Eq, PartialEq)]
pub struct LinkPlan<'a> {
    pub links: Vec<DataLink<'a>>,
    /// Intervals with no matching identity in the visible metric directory.
    /// A known interval with no committed points generates neither a link
    /// nor a gap. For multi-Pod anchors coverage is the union over Pods.
    pub unknown: Vec<TimeRange>,
}

/// Reject the entire request on any failure. Never echo labels or store errors.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum LinkError {
    Disabled,
    Forbidden,
    Unbound,
    InvalidInput,
    Budget,
    Unavailable,
    /// No matching identity anywhere in the window, or conflicting evidence.
    Unknown,
}

impl From<EntityError> for LinkError {
    fn from(error: EntityError) -> Self {
        match error {
            EntityError::ScopeMismatch => Self::Forbidden,
            EntityError::Budget => Self::Budget,
            EntityError::InvalidInput => Self::InvalidInput,
            EntityError::AmbiguousHistory => Self::Unknown,
            EntityError::PostingUnavailable | EntityError::Storage(_) => Self::Unavailable,
        }
    }
}

struct Registration<'a> {
    owner: EntityScope<'a>,
    history: &'a EntityHistory,
    logs: Option<DataLinkBinding>,
    traces: Option<DataLinkBinding>,
}

#[derive(Default)]
pub struct DataLinks<'a>(Option<Registration<'a>>);

fn identifier(value: &str) -> bool {
    (1..=253).contains(&value.len())
        && value
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.'))
}

impl<'a> DataLinks<'a> {
    /// Explicitly enable Pod links for one tenant issuer. No implicit defaults,
    /// absent-cluster wildcard, duplicate overrides or platform registrations.
    pub fn for_pods(
        owner: EntityScope<'a>,
        history: &'a EntityHistory,
        bindings: &[DataLinkBinding],
    ) -> Result<Self, LinkError> {
        if owner.scope.is_reserved()
            || !owner.cluster.is_some_and(identifier)
            || !identifier(owner.namespace)
        {
            return Err(LinkError::InvalidInput);
        }
        let mut registration = Registration {
            owner,
            history,
            logs: None,
            traces: None,
        };
        for &binding in bindings {
            let (slot, limit) = match binding {
                DataLinkBinding::Logs { limit, .. } => (&mut registration.logs, limit),
                DataLinkBinding::Traces { limit, .. } => (&mut registration.traces, limit),
            };
            if limit == 0 || slot.replace(binding).is_some() {
                return Err(LinkError::InvalidInput);
            }
        }
        Ok(Self(Some(registration)))
    }

    /// Resolve on one local committed snapshot. Pass the caller's authorized
    /// issuer separately from the request. Both signals must be bound if asked
    /// for together. Budgets fail closed, including on a late callback.
    pub fn resolve<F: Fs, C: Clock>(
        &self,
        caller: EntityScope<'_>,
        pool: &PersistentTabletPool<F, C>,
        request: LinkRequest<'_>,
    ) -> Result<LinkPlan<'a>, LinkError> {
        let registration = self.0.as_ref().ok_or(LinkError::Disabled)?;
        if registration.owner != caller {
            return Err(LinkError::Forbidden);
        }
        let mut bindings = [None, None];
        if matches!(request.signals, Signals::Logs | Signals::Both) {
            bindings[0] = Some(registration.logs.ok_or(LinkError::Unbound)?);
        }
        if matches!(request.signals, Signals::Traces | Signals::Both) {
            bindings[1] = Some(registration.traces.ok_or(LinkError::Unbound)?);
        }

        let LinkRequest {
            tablet,
            window,
            mut metric,
            budget,
            ..
        } = request;
        if window.min_ts > window.max_ts {
            return Err(LinkError::InvalidInput);
        }
        if window.max_ts.saturating_sub(window.min_ts) >= 86_400_000
            || budget.max_links == 0
            || budget.max_samples == 0
        {
            return Err(LinkError::Budget);
        }
        let start = Instant::now();
        let stop = || {
            (start.elapsed() >= budget.timeout.min(LinkBudget::MAX.timeout))
                .then_some(LinkError::Budget)
        };
        let check = || stop().map_or(Ok(()), Err);
        check()?;
        let mut remaining = budget.max_samples.min(LinkBudget::MAX.max_samples);
        let max_links = budget.max_links.min(LinkBudget::MAX.max_links);
        metric.max_bytes = metric.max_bytes.min(1 << 20);

        // Keep the same immutable pool borrow through selection and read.
        // As in visit_entity_series, select before reading samples. Retain the
        // selected windows here so a gap is distinguishable from an empty read.
        let unavailable = |_| LinkError::Unavailable;
        let fence = pool.tablet_fence_state(tablet).map_err(unavailable)?;
        if !matches!(fence.role, TabletRole::Primary | TabletRole::Secondary) {
            return Err(LinkError::Unavailable);
        }
        let watermark = ReadWatermark::new(fence.installed_epoch, fence.committed_seq);
        let (directory, _) = pool
            .tablet_directory_with_gen(tablet)
            .map_err(unavailable)?;
        let selected = registration.history.select(
            directory,
            caller.scope,
            watermark,
            None,
            window,
            metric,
        )?;
        check()?;
        let mut segments = selected_segments(&selected, caller, check)?;
        pool.open_selected_read_view(tablet, caller.scope, watermark, &[window])
            .map_err(unavailable)?
            .visit_series_selected_with_stop(
                &[window],
                Some(selected.ids()),
                |def, ranges| {
                    ranges.extend(selected.windows(def.series_id));
                    false
                },
                stop,
                unavailable,
                |def, rows| {
                    if def.scope_id != caller.scope {
                        return Err(LinkError::Forbidden);
                    }
                    remaining = remaining.checked_sub(rows.len()).ok_or(LinkError::Budget)?;
                    for row in rows {
                        check()?;
                        if row.series_id != def.series_id {
                            return Err(LinkError::Unavailable);
                        }
                        let path = selected
                            .placement_at(row.series_id, row.timestamp_ms)
                            .ok_or(LinkError::Unknown)?;
                        if path.owner != caller {
                            return Err(LinkError::Forbidden);
                        }
                        let key = (path.from_ms.max(window.min_ts), path.pod_uid);
                        let segment = segments.get_mut(&key).ok_or(LinkError::Unknown)?;
                        // A Prometheus staleness marker ends a series. It is
                        // charged as work but cannot witness an observation.
                        let stale = match row.value {
                            SampleValue::Float(v) => v.to_bits() == hourwing_promql::STALE_NAN,
                            SampleValue::Histogram(h) => h.is_stale(),
                        };
                        if stale {
                            continue;
                        }
                        let point = MetricPoint {
                            timestamp_ms: row.timestamp_ms,
                            series_id: row.series_id,
                        };
                        if segment.witness.is_none_or(|old| point < old) {
                            segment.witness = Some(point);
                        }
                    }
                    Ok(())
                },
            )?;

        let plan = assemble(registration.owner, window, segments, bindings, max_links)?;
        check()?;
        Ok(plan)
    }
}

struct Segment {
    range: TimeRange,
    witness: Option<MetricPoint>,
}

type Segments<'a> = BTreeMap<(i64, &'a str), Segment>;

fn selected_segments<'a>(
    selected: &EntitySelection<'a>,
    owner: EntityScope<'_>,
    check: impl Fn() -> Result<(), LinkError>,
) -> Result<Segments<'a>, LinkError> {
    // A UID has at most one placement at any instant. Keep every split,
    // including adjacent versions of the same UID, across repeated series.
    let mut segments = BTreeMap::new();
    for &id in selected.ids() {
        for range in selected.windows(id) {
            check()?;
            let path = selected
                .placement_at(id, range.min_ts)
                .ok_or(LinkError::Unknown)?;
            if path.owner != owner {
                return Err(LinkError::Forbidden);
            }
            if !identifier(path.pod_uid) {
                return Err(LinkError::InvalidInput);
            }
            segments.insert(
                (range.min_ts, path.pod_uid),
                Segment {
                    range,
                    witness: None,
                },
            );
            if segments.len() > LinkBudget::MAX.max_links {
                return Err(LinkError::Budget);
            }
        }
    }
    if segments.is_empty() {
        return Err(LinkError::Unknown);
    }
    Ok(segments)
}

// Walk the union in start order to expose holes without coalescing filters.
// checked_add handles a final open-ended placement through i64::MAX.
fn assemble<'a>(
    owner: EntityScope<'a>,
    window: TimeRange,
    segments: Segments<'a>,
    bindings: [Option<DataLinkBinding>; 2],
    max_links: usize,
) -> Result<LinkPlan<'a>, LinkError> {
    let mut links = Vec::new();
    let mut unknown = Vec::new();
    let mut next = Some(window.min_ts);
    for ((_, pod_uid), Segment { range, witness }) in segments {
        if let Some(t) = next {
            if t < range.min_ts {
                unknown.push(TimeRange {
                    min_ts: t,
                    max_ts: range.min_ts - 1,
                });
            }
            if t <= range.max_ts {
                next = range.max_ts.checked_add(1);
            }
        }
        if let Some(confirmed_by) = witness {
            for binding in bindings.into_iter().flatten() {
                if links.len() == max_links {
                    return Err(LinkError::Budget);
                }
                links.push(DataLink {
                    owner,
                    pod_uid,
                    window: range,
                    binding,
                    confirmed_by,
                });
            }
        }
    }
    if let Some(t) = next.filter(|&t| t <= window.max_ts) {
        unknown.push(TimeRange {
            min_ts: t,
            max_ts: window.max_ts,
        });
    }
    Ok(LinkPlan { links, unknown })
}
