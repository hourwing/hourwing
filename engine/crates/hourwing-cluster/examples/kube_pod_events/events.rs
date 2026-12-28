// SPDX-License-Identifier: Apache-2.0
//! Offline projection of events.k8s.io/v1 Event notifications about v1 Pods.
//! The host authenticates ONE source for both captures, independently of the
//! JSON and of the current grant. See pods::import_history for snapshots
//! and pod_watch::import_watch_history for offline LIST/WATCH evidence.
//!
//! The trusted collector projects each Event as in events.json. It replaces
//! eventTime and series.lastObservedTime with lossless integer UTC timestamps
//! (unix_ns, precision_ns), supplies a bound on absolute clock error against
//! the sample clock, and records its own independent observed timestamp on
//! that clock. Precision denotes truncation to microseconds, milliseconds
//! or seconds (also nanoseconds for receipt time). Only a single occurrence
//! or a complete series with count and lastObservedTime is supported. The
//! collector must reject legacy aggregates instead of dropping their counts.
//! A watch or creation timestamp must never substitute for eventTime.
//! Alternatively, pass original Event JSON and trusted delivery metadata to
//! Capture::import_native. Both paths use the same validation and history.
//! No live watch, event storage or source authentication here.
//!
//! One result per Event UID. Versions are equality keys only. Receipts are
//! retained even on exact replay. Neither array order nor co-occurrence in
//! a millisecond establishes order, simultaneity or causality.

#[path = "events/native.rs"]
mod native;
#[path = "../kube_entity_watch/import.rs"]
pub mod pod_watch;
#[path = "../kube_entity_history/import.rs"]
pub mod pods;

use hourwing_cluster::entity_context::timeline::{
    EntityTimeline, Evidence, TimelineAnchor, TimelineGrant, TimelineQuery, MAX_CALLS,
};
use hourwing_cluster::entity_context::{ContextBudget, ContextError, Limit, Mode};
use hourwing_faultfs::Fs;
use hourwing_tablet_contract::entity_events::{PodHistory, PodQuery, PodVersion};
use hourwing_tablet_contract::series::entity::{EntityHistory, EntityScope};
use hourwing_tablet_contract::{Clock, ReadWatermark, ScopeId, SeriesId, TabletId, TimeRange};
use hourwing_tablet_store::PersistentTabletPool;
pub use native::NativeNotice;
use pod_watch::import_watch_history;
use pods::import_history;
use serde::{Deserialize, Serialize};
use std::borrow::Cow;
use std::collections::{btree_map::Entry, BTreeMap};
use std::io::{Cursor, Write};
use std::time::{Duration, Instant};

use ContextError::{Budget as Exceeded, ConflictingHistory, Forbidden, InvalidInput};
type Result<T> = std::result::Result<T, ContextError>;

pub const MAX_EVENT_BYTES: usize = 128 << 10;
pub const MAX_NOTICES: usize = 128;
/// Same roster bound as the underlying timeline, even for UIDs without events.
pub const MAX_POD_UIDS: usize = ContextBudget::MAX.max_fanout;
// One context read, left lookup, observations, changes and a witness lookup.
const TIMELINE_CALLS: usize = 5;
const CALLS_PER_EVENT: usize = 1 + TIMELINE_CALLS + 1;

/// UTC timestamp truncated to a multiple of `precision_ns`.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Stamp {
    pub unix_ns: i64,
    pub precision_ns: u32,
}

impl Stamp {
    fn bounds(self, error_ns: u64) -> Result<(i128, i128)> {
        if !matches!(self.precision_ns, 1 | 1_000 | 1_000_000 | 1_000_000_000)
            || self.unix_ns.rem_euclid(i64::from(self.precision_ns)) != 0
        {
            return Err(InvalidInput);
        }
        let ns = i128::from(self.unix_ns);
        let error = i128::from(error_ns);
        Ok((ns - error, ns + i128::from(self.precision_ns) + error))
    }
}

#[derive(Clone, Copy, Deserialize, Eq, PartialEq, Serialize)]
enum Level {
    Normal,
    Warning,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Notice<'a> {
    source_id: u32,
    scope: ScopeId,
    #[serde(borrow)]
    cluster: Cow<'a, str>,
    observed: Stamp,
    clock_error_ns: u64,
    event: Event,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Event {
    api_version: String,
    kind: String,
    metadata: Metadata,
    regarding: Pod,
    event_time: Stamp,
    #[serde(rename = "type")]
    level: Level,
    reason: String,
    series: Option<Series>,
    #[serde(rename = "note")]
    _note: Option<serde::de::IgnoredAny>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Metadata {
    uid: String,
    namespace: String,
    resource_version: String,
}

#[derive(Deserialize, Eq, PartialEq)]
#[serde(rename_all = "camelCase")]
struct Pod {
    api_version: String,
    kind: String,
    namespace: String,
    name: String,
    uid: String,
}

#[derive(Clone, Copy, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Series {
    count: i32,
    last_observed_time: Stamp,
}

#[derive(Serialize)]
struct Revision {
    #[serde(skip)]
    key: String,
    series: Option<Series>,
    observed: Vec<Stamp>,
}

struct Group {
    event: Event,
    clock_error_ns: u64,
    // Inclusive ms envelope. For series this is NOT continuous coverage.
    possible_ms: TimeRange,
    reports: Vec<Revision>,
}

fn identifier(s: &str) -> bool {
    (1..=253).contains(&s.len())
        && s.bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.'))
}

impl Notice<'_> {
    fn validate(&self, owner: EntityScope<'_>, source_id: u32) -> Result<TimeRange> {
        let e = &self.event;
        let m = &e.metadata;
        let pod = &e.regarding;
        if self.source_id != source_id
            || self.scope != owner.scope
            || Some(self.cluster.as_ref()) != owner.cluster
            || m.namespace != owner.namespace
            || pod.namespace != owner.namespace
        {
            return Err(Forbidden);
        }
        if e.api_version != "events.k8s.io/v1"
            || e.kind != "Event"
            || pod.api_version != "v1"
            || pod.kind != "Pod"
            || !identifier(&m.uid)
            || !identifier(&pod.uid)
            || m.uid == pod.uid
            || !identifier(&pod.name)
            || !(1..=256).contains(&m.resource_version.len())
            || m.resource_version.chars().any(char::is_whitespace)
            || !(1..=128).contains(&e.reason.len())
            || e.event_time.precision_ns < 1_000
        {
            return Err(InvalidInput);
        }
        let first = e.event_time.bounds(self.clock_error_ns)?;
        let last = match e.series {
            Some(series) => {
                let end = series.last_observed_time;
                if series.count < 2
                    || end.precision_ns < 1_000
                    || end.unix_ns < e.event_time.unix_ns
                {
                    return Err(InvalidInput);
                }
                end.bounds(self.clock_error_ns)?
            }
            None => first,
        };
        if self.observed.bounds(0)?.1 <= last.0 {
            return Err(InvalidInput);
        }
        // Convert [lo, hi) only after applying uncertainty in the original
        // units. Even i64 ns +/- u64 ns fits i64 after division into ms.
        Ok(TimeRange {
            min_ts: first.0.div_euclid(1_000_000) as i64,
            max_ts: (first.1.max(last.1) - 1).div_euclid(1_000_000) as i64,
        })
    }
}

impl Group {
    // A hit at the lower bound alone is insufficient. The entire clock
    // envelope must stay in this single certified version, including gaps
    // between two reads of a Pod that kept its UID.
    fn version<'a>(
        &self,
        owner: EntityScope<'_>,
        history: &'a PodHistory,
        max_bytes: usize,
    ) -> Result<Option<(PodVersion<'a>, TimeRange)>> {
        let pod = &self.event.regarding;
        let query = PodQuery {
            owner,
            pod_uid: &pod.uid,
            max_bytes,
        };
        let Some(version) = history.at(query, self.possible_ms.min_ts)? else {
            return Ok(None);
        };
        let valid = TimeRange::half_open(
            version.read.max_ts,
            version.valid_until_ms.ok_or(ConflictingHistory)?,
        )
        .map_err(|_| ConflictingHistory)?;
        if !valid.contains_range(self.possible_ms) {
            return Ok(None);
        }
        if version.attributes.pod != pod.name {
            return Err(ConflictingHistory);
        }
        Ok(Some((version, valid)))
    }

    fn add(&mut self, notice: Notice<'_>, bounds: TimeRange) -> Result<()> {
        let e = notice.event;
        if self.event.regarding != e.regarding
            || self.event.event_time != e.event_time
            || self.event.level != e.level
            || self.event.reason != e.reason
            || self.clock_error_ns != notice.clock_error_ns
        {
            return Err(ConflictingHistory);
        }
        self.possible_ms.max_ts = self.possible_ms.max_ts.max(bounds.max_ts);
        let key = e.metadata.resource_version;
        if let Some(report) = self.reports.iter_mut().find(|r| r.key == key) {
            if report.series != e.series {
                return Err(ConflictingHistory);
            }
            report.observed.push(notice.observed);
        } else {
            self.reports.push(Revision {
                key,
                series: e.series,
                observed: vec![notice.observed],
            });
        }
        Ok(())
    }
}

/// No retained grants. The caller supplies its current policy on every read.
/// The grant covers occurrence time (including the full uncertainty and
/// summary envelope) and the corresponding delivery metadata, even if late.
#[derive(Clone, Copy)]
pub struct Grant<'a> {
    pub source_id: u32,
    pub timeline: TimelineGrant<'a>,
}

/// Before any lookup reserve one PodHistory call, up to five timeline calls
/// and one label check per event. Split opaque reader budgets up front.
/// Storage cache/pins and the bounded import indexes are separate. Deadline
/// checks are cooperative. Output bytes include the final newline.
#[derive(Clone, Copy)]
pub struct Budget {
    pub max_calls: usize,
    pub max_samples: usize,
    pub max_query_bytes: usize,
    pub max_output_bytes: usize,
    pub timeout: Duration,
}

impl Budget {
    pub const MAX: Self = Self {
        max_calls: MAX_CALLS,
        max_samples: ContextBudget::MAX.max_samples,
        max_query_bytes: ContextBudget::MAX.max_input_bytes,
        max_output_bytes: ContextBudget::MAX.max_output_bytes,
        timeout: ContextBudget::MAX.timeout,
    };
}

pub struct Capture<'a> {
    source_id: u32,
    owner: EntityScope<'a>,
    groups: BTreeMap<String, Group>,
    paths: EntityHistory,
    history: PodHistory,
}

enum PodSelection<'a> {
    All,
    One(&'a str),
    Many(&'a [&'a str]),
}

impl PodSelection<'_> {
    fn authorized_uids(&self, allowed: &[&str]) -> Result<Option<&[&str]>> {
        let uids: &[&str] = match self {
            Self::All => return Ok(None),
            // Preserve the single-UID grant check, including for malformed names.
            Self::One(uid) => std::slice::from_ref(uid),
            Self::Many(uids) => {
                if uids.len() > MAX_POD_UIDS || allowed.len() > MAX_POD_UIDS {
                    return Err(Exceeded(Limit::Fanout));
                }
                if uids.is_empty()
                    || uids
                        .iter()
                        .enumerate()
                        .any(|(i, uid)| !identifier(uid) || uids[..i].contains(uid))
                {
                    return Err(InvalidInput);
                }
                uids
            }
        };
        if !uids.iter().all(|uid| allowed.contains(uid)) {
            return Err(Forbidden);
        }
        Ok(Some(uids))
    }
}

/// Host-authenticated Pod evidence, subject to the same contracts as
/// `Capture::import` and `Capture::import_watch`, respectively.
pub enum PodInput<'a> {
    Snapshots(&'a [u8]),
    Watch(&'a [u8]),
}

impl PodInput<'_> {
    fn check(&self, owner: EntityScope<'_>, source_id: u32, event_bytes: usize) -> Result<()> {
        if owner.scope.is_reserved() || source_id == 0 {
            return Err(Forbidden);
        }
        let (bytes, limit) = match self {
            Self::Snapshots(input) => (input.len(), pods::MAX_INPUT_BYTES),
            Self::Watch(input) => (input.len(), pod_watch::MAX_INPUT_BYTES),
        };
        if event_bytes > MAX_EVENT_BYTES || bytes.saturating_add(event_bytes) > limit {
            return Err(Exceeded(Limit::InputBytes));
        }
        Ok(())
    }
}

impl<'a> Capture<'a> {
    /// Input bytes include both captures. The event byte cap applies before
    /// decoding, and the record cap applies before grouping any duplicate.
    pub fn import(
        owner: EntityScope<'a>,
        source_id: u32,
        snapshots: &[u8],
        events: &[u8],
    ) -> Result<Self> {
        Self::from_inputs(owner, source_id, PodInput::Snapshots(snapshots), events)
    }

    /// Replay a finite LIST/WATCH export and the same Event format as `import`.
    /// The host must bind BOTH byte streams, including relists and successful
    /// Bindings, to this owner and immutable source_id. The Pod export has no
    /// issuer field. Matching JSON fields cannot authenticate either stream
    /// or authorize a read. Supply a fresh Grant to `read` for each request.
    ///
    /// The host must bound Watch progress and observation times on the same
    /// sample clock as the Event bounds. Neither receipt times nor bookmarks
    /// establish progress. An interrupted stream needs a fresh LIST and new
    /// binding evidence. Even unchanged UIDs cannot bridge the interruption.
    pub fn import_watch(
        owner: EntityScope<'a>,
        source_id: u32,
        watch: &[u8],
        events: &[u8],
    ) -> Result<Self> {
        Self::from_inputs(owner, source_id, PodInput::Watch(watch), events)
    }

    fn from_inputs(
        owner: EntityScope<'a>,
        source_id: u32,
        pods: PodInput<'_>,
        events: &[u8],
    ) -> Result<Self> {
        pods.check(owner, source_id, events.len())?;
        let notices = serde_json::from_slice(events).map_err(|_| InvalidInput)?;
        Self::from_notices(owner, source_id, pods, notices)
    }

    fn from_notices(
        owner: EntityScope<'a>,
        source_id: u32,
        pods: PodInput<'_>,
        notices: Vec<Notice<'_>>,
    ) -> Result<Self> {
        if notices.len() > MAX_NOTICES {
            return Err(Exceeded(Limit::Fanout));
        }
        let mut groups = BTreeMap::<String, Group>::new();
        for notice in notices {
            let bounds = notice.validate(owner, source_id)?;
            let event = &notice.event;
            match groups.entry(event.metadata.uid.clone()) {
                Entry::Occupied(mut entry) => {
                    entry.get_mut().add(notice, bounds)?;
                }
                Entry::Vacant(entry) => {
                    let first = Revision {
                        key: event.metadata.resource_version.clone(),
                        series: event.series,
                        observed: vec![notice.observed],
                    };
                    entry.insert(Group {
                        event: notice.event,
                        clock_error_ns: notice.clock_error_ns,
                        possible_ms: bounds,
                        reports: vec![first],
                    });
                }
            }
        }
        // Reserve 8 MiB per index. Always build the matched pair in one
        // pass. Placement-only imports can coalesce across Pod revisions.
        let bytes = 8 << 20;
        let (paths, history) = match pods {
            PodInput::Snapshots(input) => import_history(owner, input, bytes, Some(bytes))
                .map_err(|e| match e {
                    pods::Error::Entity(e) => ContextError::from(e),
                    _ => InvalidInput,
                })?,
            PodInput::Watch(input) => import_watch_history(owner, input, bytes, Some(bytes))
                .map_err(|e| match e {
                    pod_watch::Error::Entity(e) => ContextError::from(e),
                    _ => InvalidInput,
                })?,
        };
        Ok(Self {
            source_id,
            owner,
            groups,
            paths,
            history: history.ok_or(InvalidInput)?,
        })
    }

    /// Return a complete, bounded JSON document or an error with no prefix.
    /// Select by overlap with the occurrence envelope, never delivery time.
    pub fn read<F: Fs, C: Clock>(
        &self,
        caller: EntityScope<'_>,
        grant: Grant<'_>,
        pool: &PersistentTabletPool<F, C>,
        window: TimeRange,
        budget: Budget,
    ) -> Result<Vec<u8>> {
        self.read_selected(caller, grant, pool, PodSelection::All, window, budget)
    }

    /// Read only Event groups regarding this exact Pod UID. The current
    /// grant must authorize the UID even if no occurrence overlaps the window.
    pub fn read_by_pod_uid<F: Fs, C: Clock>(
        &self,
        caller: EntityScope<'_>,
        grant: Grant<'_>,
        pool: &PersistentTabletPool<F, C>,
        pod_uid: &str,
        window: TimeRange,
        budget: Budget,
    ) -> Result<Vec<u8>> {
        let selection = PodSelection::One(pod_uid);
        self.read_selected(caller, grant, pool, selection, window, budget)
    }

    /// Select `1..=MAX_POD_UIDS` distinct, exact Pod UIDs. All must be granted,
    /// even if absent. Matching Event groups share one budget and retain the
    /// Event UID order of `read`, independent of the requested UID order.
    pub fn read_by_pod_uids<F: Fs, C: Clock>(
        &self,
        caller: EntityScope<'_>,
        grant: Grant<'_>,
        pool: &PersistentTabletPool<F, C>,
        pod_uids: &[&str],
        window: TimeRange,
        budget: Budget,
    ) -> Result<Vec<u8>> {
        let selection = PodSelection::Many(pod_uids);
        self.read_selected(caller, grant, pool, selection, window, budget)
    }

    fn read_selected<F: Fs, C: Clock>(
        &self,
        caller: EntityScope<'_>,
        grant: Grant<'_>,
        pool: &PersistentTabletPool<F, C>,
        selection: PodSelection<'_>,
        window: TimeRange,
        budget: Budget,
    ) -> Result<Vec<u8>> {
        let started = Instant::now();
        let remaining = || {
            budget
                .timeout
                .min(Budget::MAX.timeout)
                .checked_sub(started.elapsed())
                .filter(|d| !d.is_zero())
                .ok_or(Exceeded(Limit::Timeout))
        };
        let policy = grant.timeline;
        if caller != self.owner
            || policy.owner != self.owner
            || grant.source_id != self.source_id
            || policy.allowed_pods.is_empty()
            || !policy.window.contains_range(window)
        {
            return Err(Forbidden);
        }
        let requested = selection.authorized_uids(policy.allowed_pods)?;
        if window.min_ts > window.max_ts
            || !policy.tablet.is_valid()
            || !(1..=255).contains(&policy.metric.len())
            || !policy.metric.bytes().enumerate().all(|(i, b)| {
                b.is_ascii_alphabetic() || matches!(b, b'_' | b':') || (i > 0 && b.is_ascii_digit())
            })
        {
            return Err(InvalidInput);
        }
        if window.max_ts.saturating_sub(window.min_ts) >= 86_400_000 {
            return Err(Exceeded(Limit::Window));
        }
        let reader = EntityTimeline::register(policy, &self.paths, &self.history)?;
        // Preflight all selected UIDs, including unknowns and aggregates,
        // before opening any storage view. Never clip to hide a denial.
        let mut groups = Vec::new();
        for group in self.groups.values() {
            let uid = group.event.regarding.uid.as_str();
            if requested.is_some_and(|uids| !uids.contains(&uid))
                || group.possible_ms.intersect(window).is_none()
            {
                continue;
            }
            if (requested.is_none() && !policy.allowed_pods.contains(&uid))
                || !policy.window.contains_range(group.possible_ms)
            {
                return Err(Forbidden);
            }
            groups.push(group);
        }
        let count = groups.len().max(1);
        if groups.len() * CALLS_PER_EVENT > budget.max_calls.min(MAX_CALLS) {
            return Err(Exceeded(Limit::Fanout));
        }
        let share = budget.max_query_bytes.min(Budget::MAX.max_query_bytes) / count;
        let mut watermark = None;
        let mut rows = Vec::with_capacity(groups.len());
        for group in groups {
            remaining()?;
            let e = &group.event;
            let pod_uid = e.regarding.uid.as_str();
            let at = group.possible_ms;
            let mut attributes = None;
            let metric_evidence = if group.reports.iter().any(|r| r.series.is_some()) {
                Metric::Aggregate
            } else if !window.contains_range(at) {
                Metric::PartialWindow
            } else if let Some((version, valid)) =
                group.version(self.owner, &self.history, share / 4)?
            {
                attributes = Some(Attributes {
                    valid_ms: valid.intersect(window).ok_or(ConflictingHistory)?,
                    phase: version.attributes.phase.filter(|s| {
                        matches!(
                            *s,
                            "Pending" | "Running" | "Succeeded" | "Failed" | "Unknown"
                        )
                    }),
                });
                if at.min_ts != at.max_ts {
                    Metric::UncertainTime
                } else {
                    let limits = ContextBudget {
                        max_hops: 0,
                        max_samples: budget.max_samples.min(Budget::MAX.max_samples) / count,
                        max_input_bytes: share / 2,
                        max_output_bytes: share / 4,
                        timeout: remaining()?,
                        ..ContextBudget::MAX
                    };
                    witness(&reader, pool, version, at, limits, &mut watermark)?
                }
            } else {
                Metric::UnknownAttributes
            };
            rows.push(Row {
                event_uid: &e.metadata.uid,
                pod_uid,
                level: e.level,
                reason: match e.reason.as_str() {
                    "Scheduled" | "Pulled" | "Created" | "Started" | "Killing" | "BackOff"
                    | "Unhealthy" | "Failed" | "FailedScheduling" | "Evicted" => e.reason.as_str(),
                    _ => "Other",
                },
                event_time: e.event_time,
                clock_error_ns: group.clock_error_ns,
                possible_ms: at,
                reports: &group.reports,
                attributes,
                metric_evidence,
            });
        }
        remaining()?;
        let report = Report {
            source_id: self.source_id,
            scope: caller.scope,
            cluster: caller.cluster.ok_or(InvalidInput)?,
            namespace: caller.namespace,
            tablet: policy.tablet,
            metric: policy.metric,
            window_ms: window,
            watermark,
            events: rows,
        };
        let mut buffer = vec![0; budget.max_output_bytes.min(Budget::MAX.max_output_bytes)];
        let mut writer = Cursor::new(buffer.as_mut_slice());
        serde_json::to_writer(&mut writer, &report).map_err(|_| Exceeded(Limit::OutputBytes))?;
        writer
            .write_all(b"\n")
            .map_err(|_| Exceeded(Limit::OutputBytes))?;
        let len = writer.position() as usize;
        buffer.truncate(len);
        remaining()?;
        Ok(buffer)
    }
}

// Never ask for a whole placement and call its first point an event-time
// witness. Each request has exactly one UID, one millisecond and zero hops.
fn witness<F: Fs, C: Clock>(
    reader: &EntityTimeline<'_>,
    pool: &PersistentTabletPool<F, C>,
    version: PodVersion<'_>,
    window: TimeRange,
    budget: ContextBudget,
    watermark: &mut Option<ReadWatermark>,
) -> Result<Metric> {
    let roster = [version.pod_uid];
    let answer = reader.query(
        version.owner,
        pool,
        TimelineQuery {
            anchor: TimelineAnchor::Pods(&roster),
            window,
            mode: Mode::Explore,
            budget,
            max_calls: TIMELINE_CALLS,
        },
    )?;
    if watermark
        .replace(answer.watermark)
        .is_some_and(|w| w != answer.watermark)
    {
        return Err(ContextError::Unavailable);
    }
    let [pod] = answer.pods.as_slice() else {
        return Err(ConflictingHistory);
    };
    let [interval] = pod.intervals.as_slice() else {
        return Err(ConflictingHistory);
    };
    if pod.pod_uid != version.pod_uid || interval.window != window {
        return Err(ConflictingHistory);
    }
    match interval.evidence {
        Evidence::NoSeries => Ok(Metric::NoSeries),
        Evidence::NoSample => Ok(Metric::NoSample),
        Evidence::Witnessed { point, .. } if point.timestamp_ms == window.min_ts => {
            verify_labels(pool, answer.tablet, point.series_id, version)?;
            Ok(Metric::SameMillisecond {
                timestamp_ms: point.timestamp_ms,
                series_id: point.series_id,
            })
        }
        _ => Err(ConflictingHistory),
    }
}

// EntityHistory checks the canonical cluster/namespace/pod, optional instance,
// uid and pod_uid. Do not accept a contradictory explicit Kubernetes UID.
fn verify_labels<F: Fs, C: Clock>(
    pool: &PersistentTabletPool<F, C>,
    tablet: TabletId,
    id: SeriesId,
    version: PodVersion<'_>,
) -> Result<()> {
    let (directory, _) = pool
        .tablet_directory_with_gen(tablet)
        .map_err(|_| ContextError::Unavailable)?;
    let mut consistent = true;
    let found = directory.visit_labels(id, |key, value| {
        consistent = match key {
            "k8s.pod.uid" | "k8s_pod_uid" => value == version.pod_uid,
            "node_uid" => value == version.attributes.node_uid,
            "replicaset_uid" | "replica_set_uid" => value == version.attributes.replica_set_uid,
            "deployment_uid" => value == version.attributes.deployment_uid,
            _ => true,
        };
        consistent
    });
    if !found || !consistent {
        return Err(ConflictingHistory);
    }
    Ok(())
}

#[derive(Serialize)]
struct Report<'a> {
    source_id: u32,
    scope: ScopeId,
    cluster: &'a str,
    namespace: &'a str,
    tablet: TabletId,
    metric: &'a str,
    window_ms: TimeRange,
    watermark: Option<ReadWatermark>,
    events: Vec<Row<'a>>,
}

#[derive(Serialize)]
struct Row<'a> {
    event_uid: &'a str,
    pod_uid: &'a str,
    level: Level,
    reason: &'a str,
    event_time: Stamp,
    clock_error_ns: u64,
    possible_ms: TimeRange,
    reports: &'a [Revision],
    attributes: Option<Attributes<'a>>,
    metric_evidence: Metric,
}

#[derive(Serialize)]
struct Attributes<'a> {
    valid_ms: TimeRange,
    phase: Option<&'a str>,
}

#[derive(Serialize)]
#[serde(tag = "status", rename_all = "snake_case")]
enum Metric {
    Aggregate,
    PartialWindow,
    UnknownAttributes,
    UncertainTime,
    NoSeries,
    NoSample,
    SameMillisecond {
        timestamp_ms: i64,
        series_id: SeriesId,
    },
}
