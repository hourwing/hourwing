// SPDX-License-Identifier: Apache-2.0
//! Shared direct-Pod address query, certified ownership intervals and bounded
//! JSON output. Each adapter supplies its own authorized importer, candidate
//! UID collector and command usage.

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

type CandidateLookup = fn(&[u8], IpAddr, &mut usize) -> Result<BTreeSet<String>, Error>;

#[derive(Debug, PartialEq)]
pub(crate) enum Error {
    Import(import::Error),
    Entity(EntityError),
    UntrustedInstance,
    InvalidInput(&'static str),
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Import(error) => write!(f, "{SOURCE} import failed: {error}"),
            Self::Entity(error) => write!(f, "Pod owner lookup failed: {error:?}"),
            Self::UntrustedInstance => {
                f.write_str("untrusted instance cannot establish direct Pod ownership")
            }
            Self::InvalidInput(reason) => f.write_str(reason),
        }
    }
}

impl std::error::Error for Error {}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum PathMode {
    DirectPod,
    UntrustedInstance,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Address {
    PodIp(IpAddr),
    PodSocket(SocketAddr),
}

impl Address {
    fn parse(raw: &str) -> Result<Self, Error> {
        if raw.is_empty() || raw.chars().any(char::is_whitespace) {
            return Err(Error::InvalidInput("invalid Pod IP or socket"));
        }
        if let Ok(socket) = raw.parse::<SocketAddr>() {
            let ip = socket.ip();
            if socket.port() == 0
                || socket != SocketAddr::new(ip, socket.port())
                || socket.to_string() != raw
                || !valid_pod_ip(ip)
            {
                return Err(Error::InvalidInput("invalid Pod socket"));
            }
            return Ok(Self::PodSocket(socket));
        }
        if let Ok(ip) = raw.parse::<IpAddr>() {
            if ip.to_string() != raw || !valid_pod_ip(ip) {
                return Err(Error::InvalidInput("invalid Pod IP"));
            }
            return Ok(Self::PodIp(ip));
        }
        Err(Error::InvalidInput("invalid Pod IP or socket"))
    }

    fn ip(self) -> IpAddr {
        match self {
            Self::PodIp(ip) => ip,
            Self::PodSocket(socket) => socket.ip(),
        }
    }

    fn kind(self) -> &'static str {
        match self {
            Self::PodIp(_) => "pod_ip",
            Self::PodSocket(_) => "pod_socket",
        }
    }

    fn matches(self, socket: SocketAddr) -> bool {
        match self {
            Self::PodIp(ip) => socket.ip() == ip,
            Self::PodSocket(expected) => socket == expected,
        }
    }
}

impl fmt::Display for Address {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::PodIp(ip) => write!(f, "{ip}"),
            Self::PodSocket(socket) => write!(f, "{socket}"),
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct Query {
    mode: PathMode,
    address: Address,
    from_ms: i64,
    until_ms: i64,
    window: TimeRange,
}

impl Query {
    pub(crate) fn parse(args: &[String]) -> Result<Self, Error> {
        let [mode, address, from, until] = args else {
            return Err(Error::InvalidInput(USAGE));
        };
        let mode = match mode.as_str() {
            "direct-pod" => PathMode::DirectPod,
            "untrusted-instance" | "instance" => PathMode::UntrustedInstance,
            _ => {
                return Err(Error::InvalidInput(
                    "expected path mode direct-pod or untrusted-instance",
                ))
            }
        };
        let address = Address::parse(address)?;
        let from_ms: i64 = from
            .parse()
            .map_err(|_| Error::InvalidInput("invalid from_ms"))?;
        let until_ms: i64 = until
            .parse()
            .map_err(|_| Error::InvalidInput("invalid until_ms"))?;
        let window = TimeRange::half_open(from_ms, until_ms)
            .map_err(|_| Error::InvalidInput("expected from_ms < until_ms"))?;
        Ok(Self {
            mode,
            address,
            from_ms,
            until_ms,
            window,
        })
    }
}

struct IpSpan {
    from_ms: i64,
    until_ms: i64,
}

struct MatchedSpan<'a> {
    from_ms: i64,
    until_ms: i64,
    owner: PodOwner<'a>,
}

#[derive(Serialize)]
struct Report<'a> {
    scope: ScopeId,
    cluster: &'a str,
    namespace: &'a str,
    address: String,
    address_kind: &'static str,
    path_mode: &'static str,
    from_ms: i64,
    until_ms: i64,
    segments: Vec<Segment<'a>>,
}

#[derive(Serialize)]
struct Segment<'a> {
    from_ms: i64,
    until_ms: i64,
    #[serde(flatten)]
    ownership: Ownership<'a>,
}

#[derive(Serialize)]
#[serde(tag = "status", rename_all = "snake_case")]
enum Ownership<'a> {
    Unknown,
    Known(PodOwner<'a>),
}

#[derive(Eq, PartialEq, Serialize)]
struct PodOwner<'a> {
    placement_via: &'static str,
    pod_uid: &'a str,
    pod: &'a str,
    instance: &'a str,
    node_uid: &'a str,
    replica_set_uid: &'a str,
    deployment_uid: &'a str,
    phase: Option<&'a str>,
}

struct Output {
    bytes: Vec<u8>,
    remaining: usize,
}

impl Write for Output {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        self.remaining = self
            .remaining
            .checked_sub(bytes.len())
            .ok_or_else(|| io::Error::other("owner report exceeds output budget"))?;
        self.bytes
            .try_reserve(bytes.len())
            .map_err(|_| io::Error::other("owner report exceeds output budget"))?;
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

fn resolve_segments<'a>(
    owner: EntityScope<'_>,
    query: Query,
    pods: &'a PodHistory,
    candidate_uids: &BTreeSet<String>,
    lookup_bytes: usize,
    work_bytes: &mut usize,
) -> Result<Vec<Segment<'a>>, Error> {
    let mut ip_spans = Vec::new();
    let mut matched = Vec::new();
    for uid in candidate_uids {
        let pod_query = PodQuery {
            owner,
            pod_uid: uid.as_str(),
            max_bytes: lookup_bytes,
        };
        let earlier = pods
            .at(pod_query, query.window.min_ts)
            .map_err(Error::Entity)?
            .filter(|v| v.read.max_ts < query.window.min_ts);
        let observations = pods
            .observations(pod_query, query.window)
            .map_err(Error::Entity)?;
        for version in earlier.into_iter().chain(observations) {
            let Some(placement) = version.placement() else {
                continue;
            };
            if placement.owner != owner || placement.pod_uid != uid.as_str() {
                return Err(Error::Entity(EntityError::ScopeMismatch));
            }
            let socket: SocketAddr = placement
                .instance
                .parse()
                .map_err(|_| Error::Entity(EntityError::InvalidInput))?;
            if socket.ip() != query.address.ip() {
                continue;
            }
            let until = placement
                .until_ms
                .ok_or(Error::Entity(EntityError::InvalidInput))?;
            let certified = TimeRange::half_open(placement.from_ms, until)
                .map_err(|_| Error::Entity(EntityError::InvalidInput))?;
            let Some(clipped) = certified.intersect(query.window) else {
                continue;
            };
            let seg_from = clipped.min_ts;
            let seg_until = clipped
                .max_ts
                .checked_add(1)
                .ok_or(Error::Entity(EntityError::InvalidInput))?;
            push_charged(
                &mut ip_spans,
                IpSpan {
                    from_ms: seg_from,
                    until_ms: seg_until,
                },
                work_bytes,
            )?;
            if query.address.matches(socket) {
                push_charged(
                    &mut matched,
                    MatchedSpan {
                        from_ms: seg_from,
                        until_ms: seg_until,
                        owner: PodOwner {
                            placement_via: "confirmed_binding",
                            pod_uid: placement.pod_uid,
                            pod: placement.pod,
                            instance: placement.instance,
                            node_uid: placement.node_uid,
                            replica_set_uid: placement.replica_set_uid,
                            deployment_uid: placement.deployment_uid,
                            phase: version.attributes.phase,
                        },
                    },
                    work_bytes,
                )?;
            }
        }
    }

    ip_spans.sort_unstable_by_key(|s| (s.from_ms, s.until_ms));
    if ip_spans
        .windows(2)
        .any(|pair| pair[0].until_ms > pair[1].from_ms)
    {
        return Err(Error::Entity(EntityError::AmbiguousHistory));
    }

    matched.sort_unstable_by_key(|s| (s.from_ms, s.until_ms));
    let mut segments = Vec::new();
    let mut cursor = query.from_ms;
    for span in matched {
        if span.from_ms < cursor {
            return Err(Error::Entity(EntityError::AmbiguousHistory));
        }
        if cursor < span.from_ms {
            push_charged(
                &mut segments,
                Segment {
                    from_ms: cursor,
                    until_ms: span.from_ms,
                    ownership: Ownership::Unknown,
                },
                work_bytes,
            )?;
        }
        let coalesced = match segments.last_mut() {
            Some(Segment {
                until_ms,
                ownership: Ownership::Known(prev),
                ..
            }) if *until_ms == span.from_ms && *prev == span.owner => {
                *until_ms = span.until_ms;
                true
            }
            _ => false,
        };
        if coalesced {
            cursor = span.until_ms;
            continue;
        }
        push_charged(
            &mut segments,
            Segment {
                from_ms: span.from_ms,
                until_ms: span.until_ms,
                ownership: Ownership::Known(span.owner),
            },
            work_bytes,
        )?;
        cursor = span.until_ms;
    }
    if cursor < query.until_ms {
        push_charged(
            &mut segments,
            Segment {
                from_ms: cursor,
                until_ms: query.until_ms,
                ownership: Ownership::Unknown,
            },
            work_bytes,
        )?;
    }
    Ok(segments)
}

/// Build the complete JSON report (including trailing newline) in memory under
/// `max_bytes`, failing closed with no output on unauthorized scope, untrusted
/// instance, uncertified node/binding, ambiguity, or budget exhaustion.
pub(super) fn report(
    owner: EntityScope<'_>,
    query: Query,
    input: &[u8],
    max_bytes: usize,
    import_history: ImportHistory,
    collect_candidate_uids: CandidateLookup,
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
    if query.mode == PathMode::UntrustedInstance {
        return Err(Error::UntrustedInstance);
    }
    if input.len() > MAX_INPUT_BYTES {
        return Err(Error::Entity(EntityError::Budget));
    }

    let index_bytes = max_bytes / 4;
    let change_bytes = max_bytes / 4;
    let mut work_bytes = max_bytes / 4;
    let output_bytes = max_bytes - index_bytes - change_bytes - work_bytes;

    let (_, pods) = import_history(owner, input, index_bytes, Some(change_bytes)).map_err(
        |error| match error {
            import::Error::Entity(e) => Error::Entity(e),
            other => Error::Import(other),
        },
    )?;
    let pods = pods.ok_or(Error::InvalidInput("missing Pod history"))?;

    let candidate_uids = collect_candidate_uids(input, query.address.ip(), &mut work_bytes)?;
    let lookup_bytes = work_bytes / 2;
    let mut segment_bytes = work_bytes - lookup_bytes;
    let segments = resolve_segments(
        owner,
        query,
        &pods,
        &candidate_uids,
        lookup_bytes,
        &mut segment_bytes,
    )?;

    let report = Report {
        scope: owner.scope,
        cluster,
        namespace: owner.namespace,
        address: query.address.to_string(),
        address_kind: query.address.kind(),
        path_mode: "direct_pod",
        from_ms: query.from_ms,
        until_ms: query.until_ms,
        segments,
    };
    let mut output = Output {
        bytes: Vec::new(),
        remaining: output_bytes,
    };
    serde_json::to_writer(&mut output, &report).map_err(|_| Error::Entity(EntityError::Budget))?;
    output
        .write_all(b"\n")
        .map_err(|_| Error::Entity(EntityError::Budget))?;
    Ok(output.bytes)
}
