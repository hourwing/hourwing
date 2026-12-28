// SPDX-License-Identifier: Apache-2.0
//! Replay a finite, authenticated local export. The host pins ONE immutable
//! issuer and scope for both watches and the independent Pod export. It
//! attests complete, unfiltered MostRecent LISTs (including VIP exclusivity),
//! no restores, and watches starting at their own LIST cursors. The envelope
//! binds each watch to that source until the next LIST. Labels in the file
//! cannot authenticate its producer.
//!
//! requested_ms..observed_ms brackets BOTH initial reads. Each later pair
//! of cuts independently attests ordered, gapless delivery since the prior
//! cut, including every change before through_ms, with no included change
//! later than observed_ms. These host bounds include clock uncertainty on
//! the sample clock. A receipt time or BOOKMARK supplies neither guarantee.
//! Use the later upper bound and the earlier progress bound across streams.
//!
//! Any mutation loses the preceding interval, even a transient addition or
//! an update reverting to the original state. A stable cut after the change
//! can certify [previous observed_ms, current through_ms). Missing proof,
//! watch loss, ERROR or invalid lifecycle stops BOTH streams until new LISTs.
//! The absence of a matching Slice is unknown under ServiceHistory. A proven
//! empty set needs a matching Slice with an empty endpoint array.

#[path = "../kube_service_history/history.rs"]
pub mod history;
#[path = "kube.rs"]
mod kube;

use history::ServiceHistory;
use hourwing_tablet_contract::series::entity::{EntityError, EntityScope};
use hourwing_tablet_contract::ScopeId;
use kube::{identifier, Event, Object, Start, SERVICE, SLICE};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};
use std::io::{Cursor, Write};

use EntityError::{AmbiguousHistory, Budget, InvalidInput, ScopeMismatch};
type Result<T> = std::result::Result<T, EntityError>;

pub const MAX_INPUT_BYTES: usize = 2 << 20;

#[derive(Clone, Copy)]
pub struct Source<'a> {
    pub owner: EntityScope<'a>,
    pub issuer: &'a str,
}

/// Separate from the Pod build, ServiceHistory query and report budgets.
/// Count all input objects and events, even after a disconnection. Charge
/// visits for each segment, batch and live object at each successful cut.
/// Frames borrow objects. The byte cap bounds repeated serialization of
/// large nested collections across frames before the original import.
#[derive(Clone, Copy)]
pub struct Limits {
    pub max_objects: usize,
    pub max_visits: usize,
    pub max_frames: usize,
    pub max_history_bytes: usize,
}

impl Limits {
    pub const MAX: Self = Self {
        max_objects: 8192,
        max_visits: 1 << 20,
        max_frames: 2048,
        max_history_bytes: history::MAX_INPUT_BYTES,
    };

    fn objects(&mut self, count: usize) -> Result<()> {
        self.max_objects = self.max_objects.checked_sub(count).ok_or(Budget)?;
        Ok(())
    }

    fn visit(&mut self, count: usize) -> Result<()> {
        self.max_visits = self.max_visits.checked_sub(count).ok_or(Budget)?;
        Ok(())
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Segment {
    scope: ScopeId,
    cluster: String,
    namespace: String,
    read_consistency: String,
    requested_ms: i64,
    observed_ms: i64,
    services: Start,
    endpoint_slices: Start,
    watch: Vec<Batch>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Batch {
    services: Option<Box<Cut>>,
    endpoint_slices: Option<Box<Cut>>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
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

impl Segment {
    // Check even ignored tails for foreign evidence. An invalid source or
    // exhausted budget rejects the entire request, including any good prefix.
    fn prepare(
        &mut self,
        source: Source<'_>,
        previous: Option<i64>,
        limits: &mut Limits,
    ) -> Result<i64> {
        if self.scope != source.owner.scope
            || Some(self.cluster.as_str()) != source.owner.cluster
            || self.namespace != source.owner.namespace
        {
            return Err(ScopeMismatch);
        }
        if self.read_consistency != "MostRecent"
            || self.requested_ms > self.observed_ms
            || previous.is_some_and(|last| self.requested_ms <= last)
        {
            return Err(InvalidInput);
        }
        limits.visit(1 + self.watch.len())?;
        for (start, kind) in [
            (&mut self.services, SERVICE),
            (&mut self.endpoint_slices, SLICE),
        ] {
            limits.objects(start.list.items.len())?;
            start.prepare(source, kind)?;
        }
        let mut last = self.observed_ms;
        for batch in &self.watch {
            for (stream, kind) in [(&batch.services, SERVICE), (&batch.endpoint_slices, SLICE)] {
                if let Some(cut) = stream {
                    limits.objects(cut.events.len())?;
                    if let Some(t) = cut.observed_ms {
                        last = last.max(t);
                    }
                    for event in &cut.events {
                        event.check(&self.namespace, kind)?;
                    }
                }
            }
        }
        Ok(last)
    }
}

#[derive(Default)]
struct Tracker<'a> {
    live: BTreeMap<&'a str, &'a Object>,
    names: BTreeSet<(&'a str, &'a str)>,
    versions: BTreeSet<(&'a str, &'a str)>,
    retired: BTreeSet<&'a str>,
}

impl<'a> Tracker<'a> {
    // Equality is meaningful only for the same UID. A fresh LIST or final
    // DELETED copy can repeat the current version with identical content.
    fn accept(&mut self, object: &'a Object, old: Option<&Object>, copy: bool) -> bool {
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

    fn start(&mut self, segment: &'a Segment) -> Result<()> {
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
        // A complete relist can retire a UID but cannot date its deletion.
        self.retired.extend(prior.into_keys());
        Ok(())
    }

    fn apply(&mut self, event: &'a Event) -> bool {
        let object = match event {
            Event::Added(o) | Event::Modified(o) | Event::Deleted(o) => o.as_ref(),
            Event::Bookmark(_) => return true,
            Event::Error(_status) => return false,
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

#[derive(Serialize)]
struct Frame<'a> {
    scope: ScopeId,
    cluster: &'a str,
    namespace: &'a str,
    complete_for_interval: bool,
    from_ms: i64,
    until_ms: i64,
    services: Vec<&'a Object>,
    endpoint_slices: Vec<&'a Object>,
}

fn replay<'a>(
    segment: &'a Segment,
    tracker: &mut Tracker<'a>,
    frames: &mut Vec<Frame<'a>>,
    limits: &mut Limits,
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
        limits.visit(tracker.live.len())?;
        let end = s_end.min(e_end);
        if !changed {
            if extending {
                // The next continuous, unchanged cut proves the intervening
                // uncertainty too. This flag never survives a change or LIST.
                frames.last_mut().ok_or(InvalidInput)?.until_ms = end;
            } else {
                if frames.len() >= limits.max_frames {
                    return Err(Budget);
                }
                let (services, endpoint_slices) = tracker
                    .live
                    .values()
                    .copied()
                    .partition(|o| o.kind == SERVICE);
                frames.push(Frame {
                    scope: segment.scope,
                    cluster: &segment.cluster,
                    namespace: &segment.namespace,
                    complete_for_interval: true,
                    from_ms: start,
                    until_ms: end,
                    services,
                    endpoint_slices,
                });
            }
        }
        extending = !changed;
        start = s_time.max(e_time);
    }
    Ok(())
}

pub(super) fn encode(value: &impl Serialize, bytes: usize) -> Result<Vec<u8>> {
    let mut buffer = vec![0; bytes.min(history::MAX_INPUT_BYTES)];
    let mut writer = Cursor::new(buffer.as_mut_slice());
    serde_json::to_writer(&mut writer, value).map_err(|_| Budget)?;
    writer.write_all(b"\n").map_err(|_| Budget)?;
    let len = writer.position() as usize;
    buffer.truncate(len);
    Ok(buffer)
}

/// A complete capture can have zero provable frames. The normal resolver
/// still answers such a query, covering its whole window with Unknown.
pub fn import_watch<'a>(
    source: Source<'a>,
    input: &[u8],
    limits: Limits,
) -> Result<ServiceHistory<'a>> {
    if input.len() > MAX_INPUT_BYTES {
        return Err(Budget);
    }
    if !identifier(source.issuer)
        || !source.owner.cluster.is_some_and(identifier)
        || !identifier(source.owner.namespace)
    {
        return Err(InvalidInput);
    }
    let mut segments: Vec<Segment> = serde_json::from_slice(input).map_err(|_| InvalidInput)?;
    if segments.is_empty() {
        return Err(InvalidInput);
    }
    let mut limits = Limits {
        max_objects: limits.max_objects.min(Limits::MAX.max_objects),
        max_visits: limits.max_visits.min(Limits::MAX.max_visits),
        max_frames: limits.max_frames.min(Limits::MAX.max_frames),
        max_history_bytes: limits.max_history_bytes.min(Limits::MAX.max_history_bytes),
    };
    let mut previous = None;
    for segment in &mut segments {
        previous = Some(segment.prepare(source, previous, &mut limits)?);
    }
    let mut tracker = Tracker::default();
    let mut frames = Vec::new();
    for segment in &segments {
        replay(segment, &mut tracker, &mut frames, &mut limits)?;
    }
    let data = encode(&frames, limits.max_history_bytes)?;
    ServiceHistory::import(source.owner, &data)
}
