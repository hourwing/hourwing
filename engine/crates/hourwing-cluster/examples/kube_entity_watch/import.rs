// SPDX-License-Identifier: Apache-2.0
//! Import one trusted issuer's finite, offline LIST/WATCH capture.
//!
//! The collector authenticates every segment for one
//! immutable ScopeId/cluster/namespace, excludes cached reads and restores,
//! and includes clock uncertainty relative to the metric samples. Each
//! MostRecent read supplies four complete typed LIST responses covering the
//! namespace's Pods, ReplicaSets and Deployments and the cluster's Nodes.
//! Each watch starts at its own LIST metadata.resourceVersion. No filtering,
//! dropped events, reordering within a stream or changes of issuer are allowed.
//! confirmed_bindings contains only successful v1 Binding request bodies,
//! vouched for by the same issuer, never attempts or inferred node names.
//!
//! A batch is one collector cut across ALL four watches. observed_ms is an
//! upper bound on the time of the last included evidence. Mutation times
//! remain unknown. continuous attests gapless delivery since the previous cut.
//! through_ms is a separate lower bound on progress: every change before
//! that sample time is included. Neither a BOOKMARK nor a receipt time
//! alone supplies this guarantee. Batches must have nonoverlapping bounds.
//! Only a path unchanged throughout the next batch earns the half-open
//! interval [previous observed_ms, through_ms). Changes (even A -> B -> A)
//! leave a gap; credit can resume from this batch's observed_ms at the next
//! cut. A disconnect, ERROR, missing progress bound, replayed version or
//! impossible lifecycle stops the segment. Ignore the remaining watches
//! until a fresh LIST with fresh Binding evidence.
//!
//! Like the snapshot adapter, only direct primary Pod IP scrapes on a single
//! named TCP "metrics" port and Deployment -> ReplicaSet Pods are supported.
//! Decode a bounded input once. State and version checks borrow its strings.
//! Bound fan-out separately: at most 1M live object / batch pairs and
//! 32K output paths, plus the caller's EntityHistory build budget.
//!
//! Pass a separate observation budget to import_watch_history to obtain
//! both indexes for EntityTimeline. This stricter projection also charges
//! LIST cuts as visits and requires identical versions at adjacent cuts.
//! It never combines the default, coalesced paths with finer-grained reads.
//! For committed three-hop reads, include the sibling deployment.rs adapter.

#[path = "kube.rs"]
mod kube;
#[path = "versions.rs"]
mod versions;

use hourwing_tablet_contract::entity_events::PodHistory;
use hourwing_tablet_contract::series::entity::{
    EntityError, EntityHistory, EntityScope, PodPlacement,
};
use hourwing_tablet_contract::{ScopeId, TimeRange};
use kube::{missing, Binding, Event, List, Object, PodStatus, Reference, Status, StatusWithPhase};
use serde::de::DeserializeOwned;
use serde::Deserialize;
use std::collections::{BTreeMap, BTreeSet};
use std::mem::size_of;
use std::net::IpAddr;
use versions::Versions;

pub const MAX_INPUT_BYTES: usize = 4 << 20;
const MAX_VISITS: usize = 1 << 20;
const MAX_PATHS: usize = 1 << 15;

#[derive(Debug, PartialEq)]
pub enum Error {
    Json { line: usize, column: usize },
    Evidence(&'static str),
    Entity(EntityError),
}

impl std::fmt::Display for Error {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Json { line, column } => write!(f, "invalid watch JSON at {line}:{column}"),
            Self::Evidence(reason) => f.write_str(reason),
            Self::Entity(error) => write!(f, "{error:?}"),
        }
    }
}

use Error::Evidence;
type Result<T> = std::result::Result<T, Error>;
const BUDGET: Error = Error::Entity(EntityError::Budget);

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Segment<S: PodStatus> {
    scope: ScopeId,
    cluster: String,
    namespace: String,
    read_consistency: String,
    requested_ms: i64,
    observed_ms: i64,
    lists: [List<S>; 4],
    #[serde(default)]
    confirmed_bindings: Vec<Binding>,
    watch: Vec<Batch<S>>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Batch<S: PodStatus> {
    continuous: bool,
    through_ms: Option<i64>,
    observed_ms: i64,
    events: Vec<Event<S>>,
    #[serde(default)]
    confirmed_bindings: Vec<Binding>,
}

impl<S: PodStatus> Batch<S> {
    fn progress(&self) -> Option<i64> {
        // A failed batch may report the last good cursor or clock bound.
        // Neither can be used to advance any of the four streams.
        if !self.continuous || self.events.iter().any(|e| matches!(e, Event::Error(_))) {
            return None;
        }
        self.through_ms
    }
}

impl<S: PodStatus> Segment<S> {
    fn prepare(&mut self, owner: EntityScope<'_>, previous: Option<i64>) -> Result<i64> {
        if self.scope != owner.scope
            || Some(self.cluster.as_str()) != owner.cluster
            || self.namespace != owner.namespace
        {
            return Err(Error::Entity(EntityError::ScopeMismatch));
        }
        if self.read_consistency != "MostRecent"
            || self.requested_ms > self.observed_ms
            || previous.is_some_and(|last| last >= self.requested_ms)
        {
            return Err(Evidence("need ordered fresh LIST bounds"));
        }
        let mut kinds = BTreeSet::new();
        for list in &mut self.lists {
            if !kinds.insert(list.prepare(owner.namespace)?) {
                return Err(Evidence("duplicate LIST kind"));
            }
        }
        let mut last = self.observed_ms;
        for batch in &mut self.watch {
            if batch.observed_ms <= last
                || batch
                    .progress()
                    .is_some_and(|end| end <= last || end > batch.observed_ms)
            {
                return Err(Evidence("invalid watch bounds"));
            }
            last = batch.observed_ms;
            for event in &mut batch.events {
                event.prepare(owner.namespace)?;
            }
            for receipt in &batch.confirmed_bindings {
                receipt.pod_uid(owner.namespace)?;
            }
        }
        Ok(last)
    }
}

// Remember every affected UID and address, not merely the final state at
// the cut. Even an unbound Pod can make another Pod's IP ambiguous.
#[derive(Default)]
struct Changed<'a> {
    uids: BTreeSet<&'a str>,
    addresses: BTreeSet<IpAddr>,
}

impl<'a> Changed<'a> {
    fn touch<S: PodStatus>(&mut self, object: &'a Object<S>) {
        self.uids.insert(&object.metadata.uid);
        self.addresses.extend(object.ip());
    }
}

#[derive(Default)]
struct Tracker<'a, S: PodStatus> {
    live: BTreeMap<&'a str, &'a Object<S>>,
    names: BTreeSet<(&'a str, &'a str)>,
    confirmed: BTreeSet<&'a str>,
    // Across relists these only detect contradictions. They cannot supply
    // missing evidence, not even a previously confirmed Binding.
    receipts: BTreeMap<&'a str, &'a Binding>,
    versions: BTreeSet<(&'a str, &'a str)>,
    deleted: BTreeSet<&'a str>,
}

impl<'a, S: PodStatus> Tracker<'a, S> {
    fn start(&mut self, segment: &'a Segment<S>) -> Result<()> {
        let mut previous = std::mem::take(&mut self.live);
        self.names.clear();
        self.confirmed.clear();
        for object in segment.lists.iter().flat_map(|list| &list.items) {
            let m = &object.metadata;
            let old = previous.remove(m.uid.as_str());
            let replay = !self.versions.insert((&m.uid, &m.resource_version));
            if self.deleted.contains(m.uid.as_str())
                || old.is_some_and(|o| !object.can_follow(o))
                || (replay && old.is_none_or(|o| !o.same_version(object)))
                || self.live.insert(&m.uid, object).is_some()
                || !self.names.insert((&object.kind, &m.name))
            {
                return Err(Evidence("conflicting LIST evidence"));
            }
        }
        // Absent from a complete fresh LIST: never reuse this UID. This
        // does not date its deletion or extend the old interval.
        self.deleted.extend(previous.into_keys());
        for binding in &segment.confirmed_bindings {
            self.bind(binding, &segment.namespace)?;
        }
        Ok(())
    }

    fn bind(&mut self, binding: &'a Binding, namespace: &str) -> Result<Option<&'a str>> {
        let Some(uid) = binding.pod_uid(namespace)? else {
            return Ok(None);
        };
        if self
            .receipts
            .insert(uid, binding)
            .is_some_and(|old| !old.same_receipt(binding))
        {
            return Err(Evidence("conflicting successful Bindings"));
        }
        Ok(self.confirmed.insert(uid).then_some(uid))
    }

    // An unexpected lifecycle or replayed version invalidates continuity.
    // Never apply it to the current object under a reused name.
    fn apply(&mut self, event: &'a Event<S>, changed: &mut Changed<'a>) -> bool {
        let object = match event {
            Event::Bookmark(_) => return true,
            Event::Error(_status) => return false,
            Event::Added(o) | Event::Modified(o) | Event::Deleted(o) => o,
        };
        let m = &object.metadata;
        let uid = m.uid.as_str();
        let name = (object.kind.as_str(), m.name.as_str());
        let previous = self.live.get(uid).copied();
        let deleting = matches!(event, Event::Deleted(_));
        if self.deleted.contains(uid) {
            return false;
        }
        if matches!(event, Event::Added(_)) {
            if previous.is_some() || !self.names.insert(name) {
                return false;
            }
        } else if previous.is_none_or(|old| !object.can_follow(old)) {
            return false;
        }
        // Versions are opaque equality tokens local to this UID. A delete
        // can carry the last live object unchanged.
        let key = (uid, m.resource_version.as_str());
        let final_copy = deleting && previous.is_some_and(|old| old.same_version(object));
        if !self.versions.insert(key) && !final_copy {
            return false;
        }
        if deleting || previous.is_none_or(|old| !old.same_path(object)) {
            if let Some(old) = previous {
                changed.touch(old);
            }
            changed.touch(object);
        }
        if deleting {
            self.live.remove(uid);
            self.names.remove(&name);
            self.deleted.insert(uid);
        } else {
            self.live.insert(uid, object);
        }
        true
    }

    fn resolve(&self, r: &Reference, kind: &str) -> Option<&'a Object<S>> {
        let object = *self.live.get(r.uid.as_deref()?)?;
        (object.kind == kind && object.metadata.name == r.name && !object.deleting())
            .then_some(object)
    }

    // A complete path at this cut can be an observation even if a change
    // within the batch prevents it from certifying the preceding interval.
    fn paths(&self) -> impl Iterator<Item = Path<'a, S>> + '_ {
        let mut ips = BTreeSet::new();
        let mut ambiguous = BTreeSet::new();
        for ip in self.live.values().filter_map(|o| o.ip()) {
            if !ips.insert(ip) {
                ambiguous.insert(ip);
            }
        }
        self.live.values().filter_map(move |&pod| {
            let ip = pod.ip()?;
            let uid = pod.metadata.uid.as_str();
            if pod.deleting() || ambiguous.contains(&ip) || !self.confirmed.contains(uid) {
                return None;
            }
            let receipt = self.receipts.get(uid)?;
            if !receipt.matches(pod) {
                return None;
            }
            let rs = self.resolve(pod.controller.as_ref()?, "ReplicaSet")?;
            Some(Path {
                pod,
                ip,
                instance: pod.instance.as_deref()?,
                node: self.resolve(&receipt.target, "Node")?,
                rs,
                deployment: self.resolve(rs.controller.as_ref()?, "Deployment")?,
            })
        })
    }
}

struct Path<'a, S: PodStatus> {
    pod: &'a Object<S>,
    ip: IpAddr,
    instance: &'a str,
    node: &'a Object<S>,
    rs: &'a Object<S>,
    deployment: &'a Object<S>,
}

impl<'a, S: PodStatus> Path<'a, S> {
    fn unchanged(&self, changed: &Changed<'_>) -> bool {
        !changed.addresses.contains(&self.ip)
            && [self.pod, self.node, self.rs, self.deployment]
                .iter()
                .all(|o| !changed.uids.contains(o.metadata.uid.as_str()))
    }

    fn placement(&self, owner: EntityScope<'a>, start: i64, end: i64) -> PodPlacement<'a> {
        PodPlacement {
            owner,
            pod_uid: &self.pod.metadata.uid,
            node_uid: &self.node.metadata.uid,
            replica_set_uid: &self.rs.metadata.uid,
            deployment_uid: &self.deployment.metadata.uid,
            pod: &self.pod.metadata.name,
            instance: self.instance,
            from_ms: start,
            until_ms: Some(end),
        }
    }
}

struct Intervals<'a> {
    records: Vec<PodPlacement<'a>>,
    limit: usize,
    visits: usize,
}

impl<'a> Intervals<'a> {
    fn push(&mut self, path: PodPlacement<'a>) -> Result<usize> {
        let index = self.records.len();
        if index >= self.limit {
            return Err(BUDGET);
        }
        self.records.push(path);
        Ok(index)
    }

    fn extend<S: PodStatus>(
        &mut self,
        owner: EntityScope<'a>,
        tracker: &mut Tracker<'a, S>,
        segment: &'a Segment<S>,
        mut versions: Option<&mut Versions<'a>>,
    ) -> Result<()> {
        tracker.start(segment)?;
        if let Some(index) = &mut versions {
            self.visits = self.visits.checked_sub(tracker.live.len()).ok_or(BUDGET)?;
            let read = TimeRange {
                min_ts: segment.requested_ms,
                max_ts: segment.observed_ms,
            };
            index.observe(owner, tracker, read, None)?;
        }
        let mut start = segment.observed_ms;
        let mut active = BTreeMap::<&str, usize>::new();
        for batch in &segment.watch {
            let Some(end) = batch.progress() else { break };
            let mut changed = Changed::default();
            if !batch
                .events
                .iter()
                .all(|event| tracker.apply(event, &mut changed))
            {
                break;
            }
            for receipt in &batch.confirmed_bindings {
                changed.uids.extend(tracker.bind(receipt, owner.namespace)?);
            }
            self.visits = self.visits.checked_sub(tracker.live.len()).ok_or(BUDGET)?;
            if let Some(index) = &mut versions {
                let read = TimeRange {
                    min_ts: end,
                    max_ts: batch.observed_ms,
                };
                index.observe(owner, tracker, read, Some(&changed))?;
                continue;
            }
            let mut next = BTreeMap::new();
            for current in tracker.paths().filter(|p| p.unchanged(&changed)) {
                let path = current.placement(owner, start, end);
                // Adjacent certified cuts with the very same uninterrupted
                // path also cover the uncertainty between the two cuts.
                let index = if let Some(&i) = active.get(path.pod_uid) {
                    self.records[i].until_ms = Some(end);
                    i
                } else {
                    self.push(path)?
                };
                next.insert(path.pod_uid, index);
            }
            active = next;
            start = batch.observed_ms;
        }
        Ok(())
    }
}

/// A valid capture with no certified interval yields an empty, queryable
/// history. Reject malformed, foreign or over-budget input without a prefix.
pub fn import_watch(
    owner: EntityScope<'_>,
    input: &[u8],
    history_bytes: usize,
) -> Result<EntityHistory> {
    import_watch_history(owner, input, history_bytes, None).map(|(history, _)| history)
}

/// Some opts into a matched pair for EntityTimeline::register. Only pass
/// these two indexes together. An observation can outlive its last proven
/// interval, and an observed difference is not a mutation timestamp.
pub fn import_watch_history(
    owner: EntityScope<'_>,
    input: &[u8],
    history_bytes: usize,
    change_bytes: Option<usize>,
) -> Result<(EntityHistory, Option<PodHistory>)> {
    with_history(
        owner,
        input,
        history_bytes,
        change_bytes,
        |paths, changes, _| (paths, changes),
    )
}

// The adapter may borrow exactly the records that passed the final index
// build. Their strings belong to this replay and cannot escape in R.
pub(super) fn with_history<R>(
    owner: EntityScope<'_>,
    input: &[u8],
    history_bytes: usize,
    change_bytes: Option<usize>,
    finish: impl for<'a> FnOnce(EntityHistory, Option<PodHistory>, &'a [PodPlacement<'a>]) -> R,
) -> Result<R> {
    if input.len() > MAX_INPUT_BYTES {
        return Err(BUDGET);
    }
    if owner.cluster.is_none_or(missing) || missing(owner.namespace) {
        return Err(Evidence("an explicit cluster and namespace are required"));
    }
    match change_bytes {
        None => load::<Status, _>(owner, input, history_bytes, None, finish),
        Some(bytes) => load::<StatusWithPhase, _>(owner, input, history_bytes, Some(bytes), finish),
    }
}

fn load<S: PodStatus + DeserializeOwned, R>(
    owner: EntityScope<'_>,
    input: &[u8],
    history_bytes: usize,
    change_bytes: Option<usize>,
    finish: impl for<'a> FnOnce(EntityHistory, Option<PodHistory>, &'a [PodPlacement<'a>]) -> R,
) -> Result<R> {
    let mut segments: Vec<Segment<S>> = serde_json::from_slice(input).map_err(|e| Error::Json {
        line: e.line(),
        column: e.column(),
    })?;
    if segments.is_empty() {
        return Err(Evidence("missing initial LIST"));
    }
    let mut previous = None;
    for segment in &mut segments {
        previous = Some(segment.prepare(owner, previous)?);
    }
    let mut intervals = Intervals {
        records: Vec::new(),
        limit: MAX_PATHS.min(history_bytes / size_of::<PodPlacement<'_>>()),
        visits: MAX_VISITS,
    };
    let mut tracker = Tracker::default();
    let mut versions = change_bytes.map(Versions::new);
    for segment in &segments {
        intervals.extend(owner, &mut tracker, segment, versions.as_mut())?;
    }
    drop(tracker);
    let history = versions
        .map(|index| index.finish(owner, &mut intervals))
        .transpose()?;
    let paths =
        EntityHistory::build(owner, &intervals.records, history_bytes).map_err(Error::Entity)?;
    Ok(finish(paths, history, &intervals.records))
}
