// SPDX-License-Identifier: Apache-2.0
//! One issuer per capture. Each frame certifies the *entire* relevant
//! ClusterIP Service and EndpointSlice inventory throughout [from_ms, until_ms).
//! This is a trusted caller assertion, including exclusivity of the VIP, any
//! clock uncertainty and absence of unobserved intermediate changes. Two
//! identical LISTs alone cannot exclude a short-lived additional slice.
//! Leave holes on watch loss or uncertainty. Re-import late evidence with
//! its original bounds. A conflicting export must be corrected at source.

#[path = "kube.rs"]
mod kube;

use hourwing_tablet_contract::entity_events::{PodHistory, PodQuery, PodVersion};
use hourwing_tablet_contract::series::entity::{EntityError, EntityScope, PodPlacement};
use hourwing_tablet_contract::TimeRange;
use serde::Serialize;
use std::net::SocketAddr;
use std::time::{Duration, Instant};

type Result<T> = std::result::Result<T, EntityError>;
pub const MAX_INPUT_BYTES: usize = 4 << 20;

pub struct ServiceHistory<'a> {
    owner: EntityScope<'a>,
    frames: Vec<kube::Frame>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
pub struct Backend<'a> {
    pub pod_uid: &'a str,
    pub pod: &'a str,
    pub instance: SocketAddr,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct Evidence<'a> {
    pub service: &'a str,
    pub service_uid: &'a str,
    pub inferred_via: &'static str,
    pub slice_uids: Vec<&'a str>,
    pub backends: Vec<Backend<'a>>,
}

#[derive(Debug, PartialEq, Eq, Serialize)]
#[serde(tag = "status", rename_all = "snake_case")]
pub enum Membership<'a> {
    Unknown,
    /// An empty vector represents a witnessed empty set.
    Known(Evidence<'a>),
}

#[derive(Debug, PartialEq, Eq, Serialize)]
pub struct Segment<'a> {
    pub from_ms: i64,
    pub until_ms: i64,
    #[serde(flatten)]
    pub membership: Membership<'a>,
}

#[derive(Clone, Copy)]
pub struct Budget {
    pub max_fanout: usize,
    /// Across all frames, Pod observations, breakpoints and returned rows.
    pub max_items: usize,
    /// The Pod index bounds each temporary result independently.
    pub lookup_bytes: usize,
    pub timeout: Duration,
}

impl Budget {
    pub const MAX: Self = Self {
        max_fanout: 1024,
        max_items: 65_536,
        lookup_bytes: 8 << 20,
        timeout: Duration::from_secs(5),
    };
}

struct Meter {
    start: Instant,
    budget: Budget,
}

impl Meter {
    fn charge(&mut self, count: usize) -> Result<()> {
        if self.start.elapsed() >= self.budget.timeout {
            return Err(EntityError::Budget);
        }
        self.budget.max_items = self
            .budget
            .max_items
            .checked_sub(count)
            .ok_or(EntityError::Budget)?;
        Ok(())
    }

    fn fanout(&self, count: usize) -> Result<()> {
        if count > self.budget.max_fanout {
            return Err(EntityError::Budget);
        }
        Ok(())
    }
}

impl Backend<'_> {
    fn matches(self, owner: EntityScope<'_>, path: PodPlacement<'_>) -> bool {
        path.owner == owner
            && path.pod_uid == self.pod_uid
            && path.pod == self.pod
            && path.instance.parse::<SocketAddr>() == Ok(self.instance)
    }
}

// For each member take the covering placement (possibly older than the
// query) and all later placements. The real Pod index proves non-overlap
// per UID. Thus an interval is complete exactly when every UID is active.
fn covered(
    owner: EntityScope<'_>,
    pods: &PodHistory,
    window: TimeRange,
    backends: &[Backend<'_>],
    meter: &mut Meter,
) -> Result<Vec<TimeRange>> {
    if backends.is_empty() {
        return Ok(vec![window]);
    }
    let mut events = Vec::new();
    for backend in backends {
        meter.charge(1)?;
        let query = PodQuery {
            owner,
            pod_uid: backend.pod_uid,
            max_bytes: meter.budget.lookup_bytes,
        };
        let earlier = pods
            .at(query, window.min_ts)?
            .filter(|p| p.read.max_ts < window.min_ts);
        let observations = pods.observations(query, window)?;
        meter.charge(observations.len())?;
        let before = events.len();
        for path in earlier
            .into_iter()
            .chain(observations)
            .filter_map(PodVersion::placement)
        {
            if !backend.matches(owner, path) {
                continue;
            }
            let interval = TimeRange::half_open(
                path.from_ms,
                path.until_ms.ok_or(EntityError::InvalidInput)?,
            )
            .map_err(|_| EntityError::InvalidInput)?;
            if let Some(range) = interval.intersect(window) {
                meter.charge(2)?;
                events.push((range.min_ts, 1isize));
                // The query itself is half-open with a finite exclusive end.
                events.push((range.max_ts + 1, -1));
            }
        }
        if before == events.len() {
            return Ok(Vec::new());
        }
    }
    events.sort_unstable();
    let mut start = window.min_ts;
    let mut active = 0isize;
    let mut ranges = Vec::new();
    for (at, delta) in events {
        if start < at && active == backends.len() as isize {
            ranges.push(TimeRange {
                min_ts: start,
                max_ts: at - 1,
            });
        }
        start = at;
        active += delta;
    }
    Ok(ranges)
}

impl<'a> ServiceHistory<'a> {
    pub fn import(owner: EntityScope<'a>, input: &[u8]) -> Result<Self> {
        if input.len() > MAX_INPUT_BYTES {
            return Err(EntityError::Budget);
        }
        if owner.cluster.is_none_or(kube::missing) || kube::missing(owner.namespace) {
            return Err(EntityError::InvalidInput);
        }
        let mut frames: Vec<kube::Frame> =
            serde_json::from_slice(input).map_err(|_| EntityError::InvalidInput)?;
        kube::validate(owner, &mut frames)?;
        frames.sort_unstable_by_key(|f| (f.from_ms, f.until_ms));
        frames.dedup();
        if frames
            .windows(2)
            .any(|pair| pair[0].until_ms > pair[1].from_ms)
        {
            return Err(EntityError::AmbiguousHistory);
        }
        Ok(Self { owner, frames })
    }

    /// Resolve a TCP VIP in one authorized scope. No request destination or
    /// traffic distribution can be inferred, even for a singleton set.
    pub fn query(
        &self,
        owner: EntityScope<'_>,
        pods: &PodHistory,
        vip: SocketAddr,
        from_ms: i64,
        until_ms: i64,
        budget: Budget,
    ) -> Result<Vec<Segment<'_>>> {
        if owner != self.owner {
            return Err(EntityError::ScopeMismatch);
        }
        if vip.port() == 0 || vip != SocketAddr::new(vip.ip(), vip.port()) {
            return Err(EntityError::InvalidInput);
        }
        let window =
            TimeRange::half_open(from_ms, until_ms).map_err(|_| EntityError::InvalidInput)?;
        let mut meter = Meter {
            start: Instant::now(),
            budget: Budget {
                max_fanout: budget.max_fanout.min(Budget::MAX.max_fanout),
                max_items: budget.max_items.min(Budget::MAX.max_items),
                lookup_bytes: budget.lookup_bytes.min(Budget::MAX.lookup_bytes),
                timeout: budget.timeout.min(Budget::MAX.timeout),
            },
        };
        let mut result = Vec::new();
        let mut cursor = from_ms;
        let first = self.frames.partition_point(|f| f.until_ms <= from_ms);
        for frame in self.frames[first..]
            .iter()
            .take_while(|f| f.from_ms < until_ms)
        {
            meter.charge(1)?;
            let Some(set) = frame.evidence(vip, &mut meter)? else {
                continue;
            };
            let clipped = TimeRange {
                min_ts: window.min_ts.max(frame.from_ms),
                max_ts: window.max_ts.min(frame.until_ms - 1),
            };
            for interval in covered(owner, pods, clipped, &set.backends, &mut meter)? {
                if cursor < interval.min_ts {
                    meter.charge(1)?;
                    result.push(Segment {
                        from_ms: cursor,
                        until_ms: interval.min_ts,
                        membership: Membership::Unknown,
                    });
                }
                meter.charge(1 + set.slice_uids.len() + set.backends.len())?;
                cursor = interval.max_ts + 1;
                result.push(Segment {
                    from_ms: interval.min_ts,
                    until_ms: cursor,
                    membership: Membership::Known(set.clone()),
                });
            }
        }
        if cursor < until_ms {
            meter.charge(1)?;
            result.push(Segment {
                from_ms: cursor,
                until_ms,
                membership: Membership::Unknown,
            });
        }
        meter.charge(0)?;
        Ok(result)
    }
}
