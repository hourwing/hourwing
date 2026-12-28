// SPDX-License-Identifier: Apache-2.0
//! Offline per-Service-UID readiness summary built on top of the authorized
//! ServiceHistory segments from kube_service_watch.
//!
//! Readiness comes solely from explicit EndpointSlice `conditions.ready` flags
//! (checked for contradictions against `serving` and `terminating`) and
//! witnessed empty endpoint arrays on certified watch frames. Missing or
//! contradictory readiness flags are classified conservatively as `undecidable`,
//! never assumed ready or unready. Coverage gaps come from `Membership::Unknown`
//! and are reported separately from per-Service-UID intervals. Neither ready
//! candidates, unready/empty candidates, undecidable readiness nor coverage
//! gaps prove actual VIP traffic or client-observed disconnection.

use super::import::history::{Backend, Evidence, Membership, Segment};
use super::import::{Limits, MAX_INPUT_BYTES};
use super::Query;
use hourwing_tablet_contract::series::entity::{EntityError, EntityScope};
use hourwing_tablet_contract::ScopeId;
use serde::{Deserialize, Deserializer, Serialize};
use std::collections::{BTreeMap, BTreeSet};
use std::net::{IpAddr, SocketAddr};

use EntityError::{AmbiguousHistory, Budget, InvalidInput};
type Result<T> = std::result::Result<T, EntityError>;

const SERVICE: &str = "Service";
const SLICE: &str = "EndpointSlice";
const UNKNOWN_MEMBERSHIP: &str = "unknown_membership";

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
pub struct Interval {
    pub from_ms: i64,
    pub until_ms: i64,
    pub duration_ms: u64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
pub struct CoverageGap {
    pub from_ms: i64,
    pub until_ms: i64,
    pub duration_ms: u64,
    pub reason: &'static str,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum ReadinessStatus {
    ReadyCandidates,
    NoReadyCandidates,
    Undecidable,
}

#[derive(Debug, PartialEq, Eq, Serialize)]
pub struct AvailabilitySegment<'a> {
    pub from_ms: i64,
    pub until_ms: i64,
    pub duration_ms: u64,
    pub status: ReadinessStatus,
    pub inferred_via: &'static str,
    pub slice_uids: Vec<&'a str>,
    pub ready_backends: Vec<Backend<'a>>,
    pub unready_backends: Vec<Backend<'a>>,
    pub unknown_readiness_backends: Vec<Backend<'a>>,
}

#[derive(Debug, PartialEq, Eq, Serialize)]
pub struct ServiceSummary<'a> {
    pub service_uid: &'a str,
    pub service: &'a str,
    pub observed_ms: u64,
    pub ready_candidates_ms: u64,
    pub no_ready_candidates_ms: u64,
    pub longest_no_ready_candidates: Option<Interval>,
    pub undecidable_ms: u64,
    pub segments: Vec<AvailabilitySegment<'a>>,
    pub no_ready_intervals: Vec<Interval>,
    pub undecidable_intervals: Vec<Interval>,
}

#[derive(Debug, PartialEq, Eq, Serialize)]
pub struct Report<'a> {
    pub scope: ScopeId,
    pub cluster: &'a str,
    pub namespace: &'a str,
    pub vip: SocketAddr,
    pub protocol: &'static str,
    pub from_ms: i64,
    pub until_ms: i64,
    pub window_ms: u64,
    pub services: Vec<ServiceSummary<'a>>,
    pub coverage_gaps_ms: u64,
    pub longest_coverage_gap: Option<Interval>,
    pub coverage_gaps: Vec<CoverageGap>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum EndpointReadiness {
    Ready,
    NotReady,
    Unknown,
}

#[derive(Clone, Copy, Default, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
struct Conditions {
    ready: Option<bool>,
    serving: Option<bool>,
    terminating: Option<bool>,
}

impl Conditions {
    fn readiness(self) -> EndpointReadiness {
        match self.ready {
            // Contradictory flags cannot prove readiness; classify conservatively.
            Some(true) if self.serving != Some(false) && self.terminating != Some(true) => {
                EndpointReadiness::Ready
            }
            Some(true) => EndpointReadiness::Unknown,
            Some(false) => EndpointReadiness::NotReady,
            // Kubernetes EndpointSlice treats nil `ready` as unknown state.
            None => EndpointReadiness::Unknown,
        }
    }
}

fn nullable_conditions<'de, D: Deserializer<'de>>(
    deserializer: D,
) -> std::result::Result<Conditions, D::Error> {
    Ok(Option::<Conditions>::deserialize(deserializer)?.unwrap_or_default())
}

#[derive(Deserialize)]
struct WatchSegment {
    observed_ms: i64,
    services: Start,
    endpoint_slices: Start,
    watch: Vec<Batch>,
}

#[derive(Deserialize)]
struct Start {
    list: List,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct List {
    api_version: String,
    items: Vec<Object>,
}

#[derive(Deserialize)]
struct Batch {
    services: Option<Box<Cut>>,
    endpoint_slices: Option<Box<Cut>>,
}

#[derive(Deserialize)]
struct Cut {
    continuous: Option<bool>,
    through_ms: Option<i64>,
    observed_ms: Option<i64>,
    events: Vec<Event>,
}

impl Cut {
    fn bounds(&self, previous: i64) -> Option<(i64, i64)> {
        let (end, observed) = (self.through_ms?, self.observed_ms?);
        (self.continuous == Some(true)
            && previous < end
            && end <= observed
            && !self.events.iter().any(|e| matches!(e, Event::Error(_))))
        .then_some((end, observed))
    }
}

#[derive(Deserialize)]
#[serde(tag = "type", content = "object", rename_all = "UPPERCASE")]
enum Event {
    Added(Box<Object>),
    Modified(Box<Object>),
    Deleted(Box<Object>),
    Bookmark(serde::de::IgnoredAny),
    Error(serde::de::IgnoredAny),
}

// Mirror kube.rs fields for exact copy-equality semantics during watch replay,
// plus EndpointSlice `conditions` for conservative readiness extraction.
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Object {
    #[serde(default)]
    api_version: String,
    #[serde(default)]
    kind: String,
    metadata: Metadata,
    spec: Option<Spec>,
    address_type: Option<String>,
    ports: Option<Vec<Port>>,
    endpoints: Option<Vec<Endpoint>>,
}

impl PartialEq for Object {
    fn eq(&self, other: &Self) -> bool {
        self.api_version == other.api_version
            && self.kind == other.kind
            && self.metadata == other.metadata
            && self.spec == other.spec
            && self.address_type == other.address_type
            && self.ports == other.ports
            && self.endpoints == other.endpoints
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Metadata {
    namespace: String,
    name: String,
    uid: String,
    resource_version: String,
    deletion_timestamp: Option<String>,
    #[serde(default)]
    owner_references: Vec<Reference>,
    #[serde(default)]
    labels: Labels,
}

impl PartialEq for Metadata {
    fn eq(&self, other: &Self) -> bool {
        self.namespace == other.namespace
            && self.name == other.name
            && self.uid == other.uid
            && self.resource_version == other.resource_version
            && self.deletion_timestamp == other.deletion_timestamp
            && self.owner_references == other.owner_references
            && self.labels == other.labels
    }
}

#[derive(Default, Deserialize)]
struct Labels {
    #[serde(rename = "kubernetes.io/service-name")]
    service: Option<String>,
}

impl PartialEq for Labels {
    fn eq(&self, other: &Self) -> bool {
        self.service == other.service
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Reference {
    api_version: Option<String>,
    kind: String,
    namespace: Option<String>,
    name: String,
    uid: String,
    controller: Option<bool>,
}

impl PartialEq for Reference {
    fn eq(&self, other: &Self) -> bool {
        self.api_version == other.api_version
            && self.kind == other.kind
            && self.namespace == other.namespace
            && self.name == other.name
            && self.uid == other.uid
            && self.controller == other.controller
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Spec {
    #[serde(rename = "type")]
    service_type: Option<String>,
    #[serde(rename = "clusterIP")]
    primary: IpAddr,
    #[serde(default, rename = "clusterIPs")]
    addresses: Vec<IpAddr>,
    ip_families: Option<Vec<String>>,
    ports: Vec<Port>,
}

impl PartialEq for Spec {
    fn eq(&self, other: &Self) -> bool {
        self.service_type == other.service_type
            && self.primary == other.primary
            && self.addresses == other.addresses
            && self.ip_families == other.ip_families
            && self.ports == other.ports
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Port {
    name: Option<String>,
    port: Option<u16>,
    protocol: Option<String>,
    target_port: Option<Target>,
}

impl PartialEq for Port {
    fn eq(&self, other: &Self) -> bool {
        self.name == other.name
            && self.port == other.port
            && self.protocol == other.protocol
            && self.target_port == other.target_port
    }
}

#[derive(Deserialize)]
#[serde(untagged)]
enum Target {
    Name(String),
    Number(u16),
}

impl PartialEq for Target {
    fn eq(&self, other: &Self) -> bool {
        match (self, other) {
            (Self::Name(a), Self::Name(b)) => a == b,
            (Self::Number(a), Self::Number(b)) => a == b,
            (Self::Name(_), Self::Number(_)) | (Self::Number(_), Self::Name(_)) => false,
        }
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Endpoint {
    addresses: Vec<IpAddr>,
    #[serde(default, deserialize_with = "nullable_conditions")]
    conditions: Conditions,
    target_ref: Option<Reference>,
}

impl PartialEq for Endpoint {
    fn eq(&self, other: &Self) -> bool {
        self.addresses == other.addresses
            && self.conditions == other.conditions
            && self.target_ref == other.target_ref
    }
}

struct Meter {
    max_objects: usize,
    max_visits: usize,
    max_frames: usize,
}

impl Meter {
    fn new(limits: Limits) -> Self {
        Self {
            max_objects: limits.max_objects.min(Limits::MAX.max_objects),
            max_visits: limits.max_visits.min(Limits::MAX.max_visits),
            max_frames: limits.max_frames.min(Limits::MAX.max_frames),
        }
    }

    fn objects(&mut self, count: usize) -> Result<()> {
        self.max_objects = self.max_objects.checked_sub(count).ok_or(Budget)?;
        Ok(())
    }

    fn visit(&mut self, count: usize) -> Result<()> {
        self.max_visits = self.max_visits.checked_sub(count).ok_or(Budget)?;
        Ok(())
    }
}

impl WatchSegment {
    fn prepare(&mut self, meter: &mut Meter) -> Result<()> {
        meter.visit(1 + self.watch.len())?;
        for (start, kind) in [
            (&mut self.services, SERVICE),
            (&mut self.endpoint_slices, SLICE),
        ] {
            meter.objects(start.list.items.len())?;
            for item in &mut start.list.items {
                if item.api_version.is_empty() {
                    item.api_version.clone_from(&start.list.api_version);
                }
                if item.kind.is_empty() {
                    item.kind = kind.to_owned();
                }
            }
        }
        for batch in &self.watch {
            for cut in [&batch.services, &batch.endpoint_slices]
                .into_iter()
                .flatten()
            {
                meter.objects(cut.events.len())?;
            }
        }
        Ok(())
    }
}

fn same_conditions(left: &Object, right: &Object) -> bool {
    let left = left.endpoints.as_deref().unwrap_or_default();
    let right = right.endpoints.as_deref().unwrap_or_default();
    left.len() == right.len()
        && left
            .iter()
            .zip(right)
            .all(|(a, b)| a.conditions == b.conditions)
}

// Reject conflicting readiness conditions for the same immutable EndpointSlice
// (uid, resourceVersion) anywhere in the capture, including ignored watch tails.
fn check_slice_versions(segments: &[WatchSegment], meter: &mut Meter) -> Result<()> {
    let mut seen: BTreeMap<(&str, &str), &Object> = BTreeMap::new();
    let slices = segments.iter().flat_map(|segment| {
        let watch = segment
            .watch
            .iter()
            .filter_map(|batch| batch.endpoint_slices.as_deref())
            .flat_map(|cut| &cut.events)
            .filter_map(|event| match event {
                Event::Added(o) | Event::Modified(o) | Event::Deleted(o) => Some(o.as_ref()),
                Event::Bookmark(_) | Event::Error(_) => None,
            });
        segment.endpoint_slices.list.items.iter().chain(watch)
    });
    for object in slices {
        meter.visit(1)?;
        let key = (
            object.metadata.uid.as_str(),
            object.metadata.resource_version.as_str(),
        );
        if seen
            .insert(key, object)
            .is_some_and(|prior| !same_conditions(prior, object))
        {
            return Err(AmbiguousHistory);
        }
    }
    Ok(())
}

#[derive(Default)]
struct Tracker<'w> {
    live: BTreeMap<&'w str, &'w Object>,
    names: BTreeSet<(&'w str, &'w str)>,
    versions: BTreeSet<(&'w str, &'w str)>,
    retired: BTreeSet<&'w str>,
}

impl<'w> Tracker<'w> {
    fn accept(&mut self, object: &'w Object, old: Option<&Object>, copy: bool) -> bool {
        let m = &object.metadata;
        if self.retired.contains(m.uid.as_str())
            || old.is_some_and(|o| {
                o.kind != object.kind
                    || o.metadata.name != m.name
                    || (o.metadata.deletion_timestamp.is_some() && m.deletion_timestamp.is_none())
            })
        {
            return false;
        }
        self.versions.insert((&m.uid, &m.resource_version)) || (copy && old == Some(object))
    }

    fn start(&mut self, segment: &'w WatchSegment) -> Result<()> {
        let mut prior = std::mem::take(&mut self.live);
        self.names.clear();
        for object in segment
            .services
            .list
            .items
            .iter()
            .chain(&segment.endpoint_slices.list.items)
        {
            let m = &object.metadata;
            let old = prior.remove(m.uid.as_str());
            if !self.accept(object, old, true)
                || !self.names.insert((&object.kind, &m.name))
                || self.live.insert(&m.uid, object).is_some()
            {
                return Err(AmbiguousHistory);
            }
        }
        self.retired.extend(prior.into_keys());
        Ok(())
    }

    fn apply(&mut self, event: &'w Event) -> bool {
        let object = match event {
            Event::Added(o) | Event::Modified(o) | Event::Deleted(o) => o.as_ref(),
            Event::Bookmark(_) => return true,
            Event::Error(_) => return false,
        };
        let m = &object.metadata;
        let uid = m.uid.as_str();
        let name = (object.kind.as_str(), m.name.as_str());
        let old = self.live.get(uid).copied();
        let deleting = matches!(event, Event::Deleted(_));
        if matches!(event, Event::Added(_)) {
            if old.is_some() || !self.names.insert(name) {
                return false;
            }
        } else if old.is_none() {
            return false;
        }
        if !self.accept(object, old, deleting) {
            return false;
        }
        if deleting {
            self.live.remove(uid);
            self.names.remove(&name);
            self.retired.insert(uid);
        } else {
            self.live.insert(uid, object);
        }
        true
    }
}

struct Frame<'w> {
    from_ms: i64,
    until_ms: i64,
    slices: BTreeMap<&'w str, &'w Object>,
}

fn replay<'w>(
    segment: &'w WatchSegment,
    tracker: &mut Tracker<'w>,
    frames: &mut Vec<Frame<'w>>,
    meter: &mut Meter,
) -> Result<()> {
    tracker.start(segment)?;
    let mut start = segment.observed_ms;
    let mut extending = false;
    for batch in &segment.watch {
        let (Some(services), Some(slices)) = (&batch.services, &batch.endpoint_slices) else {
            break;
        };
        let (Some((s_end, s_time)), Some((e_end, e_time))) =
            (services.bounds(start), slices.bounds(start))
        else {
            break;
        };
        let mut changed = false;
        let valid = services.events.iter().chain(&slices.events).all(|event| {
            changed |= !matches!(event, Event::Bookmark(_));
            tracker.apply(event)
        });
        if !valid {
            break;
        }
        meter.visit(tracker.live.len())?;
        let end = s_end.min(e_end);
        if !changed {
            if extending {
                frames.last_mut().ok_or(InvalidInput)?.until_ms = end;
            } else {
                if frames.len() >= meter.max_frames {
                    return Err(Budget);
                }
                let slices = tracker
                    .live
                    .values()
                    .copied()
                    .filter(|o| o.kind == SLICE)
                    .map(|o| (o.metadata.uid.as_str(), o))
                    .collect();
                frames.push(Frame {
                    from_ms: start,
                    until_ms: end,
                    slices,
                });
            }
        }
        extending = !changed;
        start = s_time.max(e_time);
    }
    Ok(())
}

struct Classified<'a> {
    status: ReadinessStatus,
    ready: Vec<Backend<'a>>,
    unready: Vec<Backend<'a>>,
    unknown: Vec<Backend<'a>>,
}

fn classify_backends<'a>(ev: &Evidence<'a>, frame: &Frame<'_>) -> Result<Classified<'a>> {
    let mut states: BTreeMap<&str, EndpointReadiness> = BTreeMap::new();
    for &slice_uid in &ev.slice_uids {
        let slice = frame.slices.get(slice_uid).ok_or(AmbiguousHistory)?;
        let endpoints = slice.endpoints.as_deref().ok_or(AmbiguousHistory)?;
        for endpoint in endpoints {
            let pod_uid = endpoint
                .target_ref
                .as_ref()
                .map(|r| r.uid.as_str())
                .ok_or(AmbiguousHistory)?;
            let state = endpoint.conditions.readiness();
            states
                .entry(pod_uid)
                .and_modify(|existing| {
                    if *existing != state {
                        *existing = EndpointReadiness::Unknown;
                    }
                })
                .or_insert(state);
        }
    }
    if states.len() != ev.backends.len() {
        return Err(AmbiguousHistory);
    }
    let mut ready = Vec::new();
    let mut unready = Vec::new();
    let mut unknown = Vec::new();
    for &backend in &ev.backends {
        let state = states
            .get(backend.pod_uid)
            .copied()
            .ok_or(AmbiguousHistory)?;
        match state {
            EndpointReadiness::Ready => ready.push(backend),
            EndpointReadiness::NotReady => unready.push(backend),
            EndpointReadiness::Unknown => unknown.push(backend),
        }
    }
    let status = if !unknown.is_empty() {
        ReadinessStatus::Undecidable
    } else if !ready.is_empty() {
        ReadinessStatus::ReadyCandidates
    } else {
        ReadinessStatus::NoReadyCandidates
    };
    Ok(Classified {
        status,
        ready,
        unready,
        unknown,
    })
}

fn push_interval(intervals: &mut Vec<Interval>, from_ms: i64, until_ms: i64) {
    if let Some(last) = intervals.last_mut().filter(|last| last.until_ms == from_ms) {
        last.until_ms = until_ms;
        last.duration_ms = last.until_ms.abs_diff(last.from_ms);
    } else {
        intervals.push(Interval {
            from_ms,
            until_ms,
            duration_ms: until_ms.abs_diff(from_ms),
        });
    }
}

fn longest_interval(intervals: &[Interval]) -> Option<Interval> {
    let mut best: Option<Interval> = None;
    for &interval in intervals {
        if best.is_none_or(|current| interval.duration_ms > current.duration_ms) {
            best = Some(interval);
        }
    }
    best
}

fn push_gap(gaps: &mut Vec<CoverageGap>, from_ms: i64, until_ms: i64, reason: &'static str) {
    if let Some(last) = gaps
        .last_mut()
        .filter(|last| last.until_ms == from_ms && last.reason == reason)
    {
        last.until_ms = until_ms;
        last.duration_ms = last.until_ms.abs_diff(last.from_ms);
    } else {
        gaps.push(CoverageGap {
            from_ms,
            until_ms,
            duration_ms: until_ms.abs_diff(from_ms),
            reason,
        });
    }
}

/// Summarize ready candidates over time, proven no-ready-candidate durations
/// and longest continuous intervals, undecidable readiness intervals and
/// coverage gaps for one authorized TCP VIP query window.
///
/// The caller must supply `segments` produced by `import_watch` and
/// `ServiceHistory::query` on the same `watch` capture and `owner` scope.
pub fn summarize<'a>(
    owner: EntityScope<'a>,
    query: Query,
    segments: &[Segment<'a>],
    watch: &[u8],
    limits: Limits,
) -> Result<Report<'a>> {
    if watch.len() > MAX_INPUT_BYTES {
        return Err(Budget);
    }
    if query.from_ms >= query.until_ms {
        return Err(InvalidInput);
    }
    let cluster = owner.cluster.ok_or(InvalidInput)?;
    let mut watch_segments: Vec<WatchSegment> =
        serde_json::from_slice(watch).map_err(|_| InvalidInput)?;
    if watch_segments.is_empty() {
        return Err(InvalidInput);
    }
    let mut meter = Meter::new(limits);
    for segment in &mut watch_segments {
        segment.prepare(&mut meter)?;
    }
    check_slice_versions(&watch_segments, &mut meter)?;

    let mut tracker = Tracker::default();
    let mut frames = Vec::new();
    for segment in &watch_segments {
        replay(segment, &mut tracker, &mut frames, &mut meter)?;
    }
    if frames
        .windows(2)
        .any(|pair| pair[0].until_ms > pair[1].from_ms)
    {
        return Err(AmbiguousHistory);
    }

    let mut services: BTreeMap<&'a str, ServiceSummary<'a>> = BTreeMap::new();
    let mut coverage_gaps = Vec::new();
    let mut coverage_gaps_ms = 0u64;
    let mut cursor = query.from_ms;

    for seg in segments {
        meter.visit(1)?;
        if seg.from_ms != cursor || seg.from_ms >= seg.until_ms || seg.until_ms > query.until_ms {
            return Err(InvalidInput);
        }
        cursor = seg.until_ms;
        let duration_ms = seg.until_ms.abs_diff(seg.from_ms);
        match &seg.membership {
            Membership::Unknown => {
                coverage_gaps_ms = coverage_gaps_ms.saturating_add(duration_ms);
                push_gap(
                    &mut coverage_gaps,
                    seg.from_ms,
                    seg.until_ms,
                    UNKNOWN_MEMBERSHIP,
                );
            }
            Membership::Known(ev) => {
                let index = frames.partition_point(|f| f.until_ms <= seg.from_ms);
                let frame = frames
                    .get(index)
                    .filter(|f| f.from_ms <= seg.from_ms && seg.until_ms <= f.until_ms)
                    .ok_or(AmbiguousHistory)?;
                let classified = classify_backends(ev, frame)?;
                let entry = services
                    .entry(ev.service_uid)
                    .or_insert_with(|| ServiceSummary {
                        service_uid: ev.service_uid,
                        service: ev.service,
                        observed_ms: 0,
                        ready_candidates_ms: 0,
                        no_ready_candidates_ms: 0,
                        longest_no_ready_candidates: None,
                        undecidable_ms: 0,
                        segments: Vec::new(),
                        no_ready_intervals: Vec::new(),
                        undecidable_intervals: Vec::new(),
                    });
                if entry.service != ev.service {
                    return Err(AmbiguousHistory);
                }
                entry.observed_ms = entry.observed_ms.saturating_add(duration_ms);
                match classified.status {
                    ReadinessStatus::ReadyCandidates => {
                        entry.ready_candidates_ms =
                            entry.ready_candidates_ms.saturating_add(duration_ms);
                    }
                    ReadinessStatus::NoReadyCandidates => {
                        entry.no_ready_candidates_ms =
                            entry.no_ready_candidates_ms.saturating_add(duration_ms);
                        push_interval(&mut entry.no_ready_intervals, seg.from_ms, seg.until_ms);
                    }
                    ReadinessStatus::Undecidable => {
                        entry.undecidable_ms = entry.undecidable_ms.saturating_add(duration_ms);
                        push_interval(&mut entry.undecidable_intervals, seg.from_ms, seg.until_ms);
                    }
                }
                if let Some(last) = entry.segments.last_mut().filter(|last| {
                    last.until_ms == seg.from_ms
                        && last.status == classified.status
                        && last.inferred_via == ev.inferred_via
                        && last.slice_uids == ev.slice_uids
                        && last.ready_backends == classified.ready
                        && last.unready_backends == classified.unready
                        && last.unknown_readiness_backends == classified.unknown
                }) {
                    last.until_ms = seg.until_ms;
                    last.duration_ms = last.until_ms.abs_diff(last.from_ms);
                } else {
                    entry.segments.push(AvailabilitySegment {
                        from_ms: seg.from_ms,
                        until_ms: seg.until_ms,
                        duration_ms,
                        status: classified.status,
                        inferred_via: ev.inferred_via,
                        slice_uids: ev.slice_uids.clone(),
                        ready_backends: classified.ready,
                        unready_backends: classified.unready,
                        unknown_readiness_backends: classified.unknown,
                    });
                }
            }
        }
    }
    if cursor != query.until_ms {
        return Err(InvalidInput);
    }

    let services = services
        .into_values()
        .map(|mut summary| {
            summary.longest_no_ready_candidates = longest_interval(&summary.no_ready_intervals);
            summary
        })
        .collect();

    let mut longest_coverage_gap: Option<Interval> = None;
    for gap in &coverage_gaps {
        let interval = Interval {
            from_ms: gap.from_ms,
            until_ms: gap.until_ms,
            duration_ms: gap.duration_ms,
        };
        if longest_coverage_gap.is_none_or(|current| interval.duration_ms > current.duration_ms) {
            longest_coverage_gap = Some(interval);
        }
    }

    Ok(Report {
        scope: owner.scope,
        cluster,
        namespace: owner.namespace,
        vip: query.vip,
        protocol: "TCP",
        from_ms: query.from_ms,
        until_ms: query.until_ms,
        window_ms: query.until_ms.abs_diff(query.from_ms),
        services,
        coverage_gaps_ms,
        longest_coverage_gap,
        coverage_gaps,
    })
}
