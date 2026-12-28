// SPDX-License-Identifier: Apache-2.0
//! Shared exact-UID query, certified placement intervals and bounded JSON output.
//! Each adapter supplies its own authorized importer and command usage.

use super::super::import::{self, MAX_INPUT_BYTES};
use super::{SOURCE, USAGE};
use hourwing_tablet_contract::entity_events::{PodHistory, PodQuery};
use hourwing_tablet_contract::series::entity::{EntityError, EntityHistory, EntityScope};
use hourwing_tablet_contract::{ScopeId, TimeRange};
use serde::Serialize;
use std::collections::BTreeSet;
use std::fmt;
use std::io::{self, Write};
use std::mem::size_of;
use std::net::{IpAddr, SocketAddr};

type ImportHistory = fn(
    EntityScope<'_>,
    &[u8],
    usize,
    Option<usize>,
) -> Result<(EntityHistory, Option<PodHistory>), import::Error>;

// Snapshots certify sockets. A source that already excludes IP collisions
// across all ports during import needs no additional peer lookup.
type PeerLookup = fn(&[u8], &str, &BTreeSet<IpAddr>, &mut usize) -> Result<BTreeSet<String>, Error>;

#[derive(Debug, PartialEq)]
pub(crate) enum Error {
    Import(import::Error),
    Entity(EntityError),
    InvalidInput(&'static str),
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Import(error) => write!(f, "{SOURCE} import failed: {error}"),
            Self::Entity(error) => write!(f, "Pod UID history lookup failed: {error:?}"),
            Self::InvalidInput(reason) => f.write_str(reason),
        }
    }
}

impl std::error::Error for Error {}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct Query<'a> {
    pod_uid: &'a str,
    window: Window,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct Window {
    range: TimeRange,
    until_ms: i64,
}

impl<'a> Query<'a> {
    pub(crate) fn parse(args: &'a [String]) -> Result<Self, Error> {
        let [pod_uid, from, until] = args else {
            return Err(Error::InvalidInput(USAGE));
        };
        if missing(pod_uid) {
            return Err(Error::InvalidInput("invalid Pod UID"));
        }
        Ok(Self {
            pod_uid,
            window: Window::parse(from, until)?,
        })
    }
}

impl Window {
    pub(crate) fn parse(from: &str, until: &str) -> Result<Self, Error> {
        let from_ms: i64 = from
            .parse()
            .map_err(|_| Error::InvalidInput("invalid from_ms"))?;
        let until_ms: i64 = until
            .parse()
            .map_err(|_| Error::InvalidInput("invalid until_ms"))?;
        let range = TimeRange::half_open(from_ms, until_ms)
            .map_err(|_| Error::InvalidInput("expected from_ms < until_ms"))?;
        Ok(Self { range, until_ms })
    }
}

#[derive(Serialize)]
struct Report<'a> {
    scope: ScopeId,
    cluster: &'a str,
    namespace: &'a str,
    pod_uid: &'a str,
    from_ms: i64,
    until_ms: i64,
    proven_intervals: Vec<ProvenInterval<'a>>,
    unknown_intervals: Vec<UnknownInterval>,
}

#[derive(Serialize)]
struct ProvenInterval<'a> {
    from_ms: i64,
    until_ms: i64,
    #[serde(flatten)]
    state: PodState<'a>,
}

#[derive(Eq, PartialEq, Serialize)]
struct PodState<'a> {
    placement_via: &'static str,
    pod: &'a str,
    pod_ip: IpAddr,
    instance: &'a str,
    node_uid: &'a str,
    replica_set_uid: &'a str,
    deployment_uid: &'a str,
    phase: Option<&'a str>,
}

#[derive(Serialize)]
struct UnknownInterval {
    from_ms: i64,
    until_ms: i64,
}

struct Output {
    bytes: Vec<u8>,
    remaining: usize,
}

impl Write for Output {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        let remaining = self
            .remaining
            .checked_sub(bytes.len())
            .ok_or_else(|| io::Error::other("Pod UID history report exceeds output budget"))?;
        if self.bytes.capacity() - self.bytes.len() < bytes.len() {
            // Limit spare capacity as well as the bytes already serialized.
            let grow = self.bytes.len().max(bytes.len()).min(self.remaining);
            self.bytes
                .try_reserve_exact(grow)
                .map_err(|_| io::Error::other("Pod UID history report exceeds output budget"))?;
        }
        self.remaining = remaining;
        self.bytes.extend_from_slice(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

fn missing(value: &str) -> bool {
    value.is_empty() || value.chars().any(char::is_whitespace)
}

fn valid_pod_ip(ip: IpAddr) -> bool {
    !ip.is_unspecified()
        && !ip.is_multicast()
        && !ip.is_loopback()
        && match ip {
            IpAddr::V4(v4) => !v4.is_broadcast(),
            IpAddr::V6(v6) => v6.to_ipv4_mapped().is_none(),
        }
}

pub(super) fn charge(remaining: &mut usize, bytes: usize) -> Result<(), Error> {
    *remaining = remaining
        .checked_sub(bytes)
        .ok_or(Error::Entity(EntityError::Budget))?;
    Ok(())
}

fn push_charged<T>(items: &mut Vec<T>, item: T, remaining: &mut usize) -> Result<(), Error> {
    if items.len() == items.capacity() {
        let available = *remaining / size_of::<T>();
        let grow = items.len().max(4).min(available);
        if grow == 0 {
            return Err(Error::Entity(EntityError::Budget));
        }
        let before = items.capacity();
        items
            .try_reserve_exact(grow)
            .map_err(|_| Error::Entity(EntityError::Budget))?;
        let added = items
            .capacity()
            .saturating_sub(before)
            .checked_mul(size_of::<T>())
            .ok_or(Error::Entity(EntityError::Budget))?;
        charge(remaining, added)?;
    }
    items.push(item);
    Ok(())
}

fn verify_no_peer_ip_overlap(
    owner: EntityScope<'_>,
    window: TimeRange,
    pods: &PodHistory,
    peer_uids: &BTreeSet<String>,
    proven: &[ProvenInterval<'_>],
    lookup_bytes: usize,
) -> Result<(), Error> {
    for peer_uid in peer_uids {
        let peer_query = PodQuery {
            owner,
            pod_uid: peer_uid.as_str(),
            max_bytes: lookup_bytes,
        };
        let earlier = pods
            .at(peer_query, window.min_ts)
            .map_err(Error::Entity)?
            .filter(|v| v.read.max_ts < window.min_ts);
        let observations = pods
            .observations(peer_query, window)
            .map_err(Error::Entity)?;
        for version in earlier.into_iter().chain(observations) {
            let Some(placement) = version.placement() else {
                continue;
            };
            if placement.owner != owner || placement.pod_uid != peer_uid.as_str() {
                return Err(Error::Entity(EntityError::ScopeMismatch));
            }
            let socket: SocketAddr = placement
                .instance
                .parse()
                .map_err(|_| Error::Entity(EntityError::InvalidInput))?;
            let peer_ip = socket.ip();
            let until = placement
                .until_ms
                .ok_or(Error::Entity(EntityError::InvalidInput))?;
            let certified = TimeRange::half_open(placement.from_ms, until)
                .map_err(|_| Error::Entity(EntityError::InvalidInput))?;
            let Some(clipped) = certified.intersect(window) else {
                continue;
            };
            let peer_from = clipped.min_ts;
            let peer_until = clipped
                .max_ts
                .checked_add(1)
                .ok_or(Error::Entity(EntityError::InvalidInput))?;
            let start = proven.partition_point(|s| s.until_ms <= peer_from);
            for span in &proven[start..] {
                if span.from_ms >= peer_until {
                    break;
                }
                if span.state.pod_ip == peer_ip {
                    return Err(Error::Entity(EntityError::AmbiguousHistory));
                }
            }
        }
    }
    Ok(())
}

fn resolve_intervals<'a>(
    owner: EntityScope<'_>,
    query: Query<'_>,
    pods: &'a PodHistory,
    input: &[u8],
    lookup_bytes: usize,
    scratch_bytes: &mut usize,
    collect_peer_uids: Option<PeerLookup>,
) -> Result<(Vec<ProvenInterval<'a>>, Vec<UnknownInterval>), Error> {
    let window = query.window.range;
    let pod_query = PodQuery {
        owner,
        pod_uid: query.pod_uid,
        max_bytes: lookup_bytes,
    };
    let earlier = pods
        .at(pod_query, window.min_ts)
        .map_err(Error::Entity)?
        .filter(|v| v.read.max_ts < window.min_ts);
    let observations = pods
        .observations(pod_query, window)
        .map_err(Error::Entity)?;

    let mut raw_spans = Vec::new();
    let mut witnessed_ips = BTreeSet::new();
    for version in earlier.into_iter().chain(observations) {
        let Some(placement) = version.placement() else {
            continue;
        };
        if placement.owner != owner || placement.pod_uid != query.pod_uid {
            return Err(Error::Entity(EntityError::ScopeMismatch));
        }
        let socket: SocketAddr = placement
            .instance
            .parse()
            .map_err(|_| Error::Entity(EntityError::InvalidInput))?;
        let ip = socket.ip();
        if socket.port() == 0 || socket != SocketAddr::new(ip, socket.port()) || !valid_pod_ip(ip) {
            return Err(Error::Entity(EntityError::InvalidInput));
        }
        let until = placement
            .until_ms
            .ok_or(Error::Entity(EntityError::InvalidInput))?;
        let certified = TimeRange::half_open(placement.from_ms, until)
            .map_err(|_| Error::Entity(EntityError::InvalidInput))?;
        let Some(clipped) = certified.intersect(window) else {
            continue;
        };
        let seg_from = clipped.min_ts;
        let seg_until = clipped
            .max_ts
            .checked_add(1)
            .ok_or(Error::Entity(EntityError::InvalidInput))?;
        if collect_peer_uids.is_some() && !witnessed_ips.contains(&ip) {
            charge(scratch_bytes, size_of::<IpAddr>())?;
            witnessed_ips.insert(ip);
        }
        push_charged(
            &mut raw_spans,
            ProvenInterval {
                from_ms: seg_from,
                until_ms: seg_until,
                state: PodState {
                    placement_via: "confirmed_binding",
                    pod: placement.pod,
                    pod_ip: ip,
                    instance: placement.instance,
                    node_uid: placement.node_uid,
                    replica_set_uid: placement.replica_set_uid,
                    deployment_uid: placement.deployment_uid,
                    phase: version.attributes.phase,
                },
            },
            scratch_bytes,
        )?;
    }

    raw_spans.sort_unstable_by_key(|s| (s.from_ms, s.until_ms));
    let mut proven: Vec<ProvenInterval<'_>> = Vec::new();
    let mut unknown = Vec::new();
    let mut cursor = window.min_ts;
    for span in raw_spans {
        if span.from_ms < cursor {
            return Err(Error::Entity(EntityError::AmbiguousHistory));
        }
        if cursor < span.from_ms {
            push_charged(
                &mut unknown,
                UnknownInterval {
                    from_ms: cursor,
                    until_ms: span.from_ms,
                },
                scratch_bytes,
            )?;
        }
        let next_cursor = span.until_ms;
        let coalesced = match proven.last_mut() {
            Some(prev) if prev.until_ms == span.from_ms && prev.state == span.state => {
                prev.until_ms = next_cursor;
                true
            }
            _ => false,
        };
        if !coalesced {
            push_charged(&mut proven, span, scratch_bytes)?;
        }
        cursor = next_cursor;
    }
    if cursor < query.window.until_ms {
        push_charged(
            &mut unknown,
            UnknownInterval {
                from_ms: cursor,
                until_ms: query.window.until_ms,
            },
            scratch_bytes,
        )?;
    }

    if let Some(collect_peer_uids) = collect_peer_uids.filter(|_| !witnessed_ips.is_empty()) {
        let peer_uids = collect_peer_uids(input, query.pod_uid, &witnessed_ips, scratch_bytes)?;
        verify_no_peer_ip_overlap(owner, window, pods, &peer_uids, &proven, lookup_bytes)?;
    }

    Ok((proven, unknown))
}

/// Build the complete JSON report (including trailing newline) in memory under
/// `max_bytes`, failing closed with no output on unauthorized scope, invalid
/// input or budget exhaustion. Only certified placements can contribute.
pub(super) fn report(
    owner: EntityScope<'_>,
    query: Query<'_>,
    input: &[u8],
    max_bytes: usize,
    import_history: ImportHistory,
    collect_peer_uids: Option<PeerLookup>,
) -> Result<Vec<u8>, Error> {
    reports(
        owner,
        std::iter::once(query.pod_uid),
        query.window,
        input,
        max_bytes,
        import_history,
        collect_peer_uids,
    )
}

/// The caller supplies a validated, bounded UID roster. Import once and
/// buffer all lines privately so even a failure on the last UID is atomic.
pub(crate) fn reports<'a>(
    owner: EntityScope<'_>,
    uids: impl Iterator<Item = &'a str> + Clone,
    window: Window,
    input: &[u8],
    max_bytes: usize,
    import_history: ImportHistory,
    collect_peer_uids: Option<PeerLookup>,
) -> Result<Vec<u8>, Error> {
    if owner.scope.is_reserved() {
        return Err(Error::Entity(EntityError::ScopeMismatch));
    }
    let Some(cluster) = owner.cluster.filter(|c| !missing(c)) else {
        return Err(Error::InvalidInput(
            "an explicit cluster and namespace are required",
        ));
    };
    if missing(owner.namespace) {
        return Err(Error::InvalidInput(
            "an explicit cluster and namespace are required",
        ));
    }
    if input.len() > MAX_INPUT_BYTES {
        return Err(Error::Entity(EntityError::Budget));
    }

    let index_bytes = max_bytes / 4;
    let change_bytes = max_bytes / 4;
    let work_bytes = max_bytes / 4;
    let output_bytes = max_bytes - index_bytes - change_bytes - work_bytes;

    // PodHistory doesn't return consumed bytes. For multiple UIDs, reserve
    // a disjoint share for each at/observations call up front. Keep the
    // original single-UID limit and charge all interval vectors cumulatively.
    let mut scratch_bytes = work_bytes - work_bytes / 2;
    let lookup_bytes = match uids.clone().count() {
        0 => return Err(Error::InvalidInput("missing Pod UID")),
        1 => work_bytes / 2,
        count => work_bytes / 2 / count / 2,
    };

    let (_, pods) = import_history(owner, input, index_bytes, Some(change_bytes)).map_err(
        |error| match error {
            import::Error::Entity(e) => Error::Entity(e),
            other => Error::Import(other),
        },
    )?;
    let pods = pods.ok_or(Error::InvalidInput("missing Pod history"))?;

    let mut output = Output {
        bytes: Vec::new(),
        remaining: output_bytes,
    };
    for pod_uid in uids {
        let (proven_intervals, unknown_intervals) = resolve_intervals(
            owner,
            Query { pod_uid, window },
            &pods,
            input,
            lookup_bytes,
            &mut scratch_bytes,
            collect_peer_uids,
        )?;
        let report = Report {
            scope: owner.scope,
            cluster,
            namespace: owner.namespace,
            pod_uid,
            from_ms: window.range.min_ts,
            until_ms: window.until_ms,
            proven_intervals,
            unknown_intervals,
        };
        serde_json::to_writer(&mut output, &report)
            .map_err(|_| Error::Entity(EntityError::Budget))?;
        output
            .write_all(b"\n")
            .map_err(|_| Error::Entity(EntityError::Budget))?;
    }
    Ok(output.bytes)
}
