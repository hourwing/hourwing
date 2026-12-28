// SPDX-License-Identifier: Apache-2.0
//! Local evidence only. One row is one event attested by the registered
//! source, including its original clock and any pre/post-NAT pairing. Never
//! join rows by time, address, or even a matching ID. The private projection
//! below describes just the redacted fixture.
//!
//! The caller supplies the authenticated grant separately. All three
//! captures must already be trusted and use the same issuer and clock.
//! Neither event IDs nor the source string can authenticate a capture.

#[path = "../kube_entity_history/import.rs"]
pub mod pods;
#[path = "../kube_service_watch/import.rs"]
pub mod service_watch;
pub use service_watch::history as services;

use hourwing_tablet_contract::entity_events::{PodHistory, PodQuery};
use hourwing_tablet_contract::series::entity::{EntityError, EntityScope};
use hourwing_tablet_contract::ScopeId;
use serde::{Deserialize, Serialize};
use services::{Backend, Budget, Membership, ServiceHistory};
use std::net::{IpAddr, SocketAddr};
use std::time::Instant;

use EntityError::{AmbiguousHistory, InvalidInput, ScopeMismatch};

type Result<T> = std::result::Result<T, EntityError>;

pub const MAX_INPUT_BYTES: usize = 256 << 10;
pub const MAX_EVENTS: usize = 256;
pub const MAX_UIDS: usize = 1024;
pub const MAX_FANOUT: usize = 64;
pub const MAX_MEMBERS: usize = 1024; // Candidates and slices across all events.
const MAX_WINDOW_MS: u64 = 86_400_000;

/// Role-specific allowlists for exactly one source and [from_ms, until_ms).
/// A grant to read a caller does not confer access to it as a backend.
#[derive(Clone, Copy)]
pub struct Grant<'a> {
    pub owner: EntityScope<'a>,
    pub source: &'a str,
    pub from_ms: i64,
    pub until_ms: i64,
    pub callers: &'a [&'a str],
    pub services: &'a [&'a str],
    pub slices: &'a [&'a str],
    pub backends: &'a [&'a str],
}

pub fn identifier(s: &str) -> bool {
    (1..=253).contains(&s.len())
        && s.bytes()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, b'-' | b'_' | b'.'))
}

pub fn permit(allowed: &[&str], uid: &str) -> Result<()> {
    if !allowed.contains(&uid) {
        return Err(ScopeMismatch);
    }
    Ok(())
}

impl Grant<'_> {
    pub fn validate(self) -> Result<()> {
        if self.owner.scope.is_reserved()
            || !self.owner.cluster.is_some_and(identifier)
            || !identifier(self.owner.namespace)
            || !identifier(self.source)
            || self.from_ms >= self.until_ms
        {
            return Err(InvalidInput);
        }
        if self.until_ms.abs_diff(self.from_ms) > MAX_WINDOW_MS {
            return Err(EntityError::Budget);
        }
        for roster in [self.callers, self.services, self.slices, self.backends] {
            if roster.len() > MAX_UIDS {
                return Err(EntityError::Budget);
            }
            if !roster.iter().all(|uid| identifier(uid)) {
                return Err(InvalidInput);
            }
        }
        Ok(())
    }

    fn authorize(self, row: &Observation) -> Result<()> {
        if row.scope != self.owner.scope
            || Some(row.cluster.as_str()) != self.owner.cluster
            || row.namespace != self.owner.namespace
            || row.source != self.source
            || !(self.from_ms..self.until_ms).contains(&row.at_ms)
        {
            return Err(ScopeMismatch);
        }
        if !identifier(&row.event_id)
            || row.protocol != "TCP"
            || (row.service.is_none() && row.backend.is_none())
        {
            return Err(InvalidInput);
        }
        if let Some(uid) = row.service.as_ref().and_then(|s| s.service_uid.as_deref()) {
            permit(self.services, uid)?;
        }
        for (claim, roster) in [(&row.caller, self.callers), (&row.backend, self.backends)] {
            if let Some(uid) = claim.as_ref().and_then(|p| p.pod_uid.as_deref()) {
                permit(roster, uid)?;
            }
        }
        Ok(())
    }
}

// Parse the literal before normalization. No DNS, IPv6 zone, mapped IPv4,
// noncanonical spelling, implicit port or wildcard endpoint.
fn socket<'de, D: serde::Deserializer<'de>>(d: D) -> std::result::Result<SocketAddr, D::Error> {
    use serde::de::Error;
    let text = String::deserialize(d)?;
    let addr: SocketAddr = text.parse().map_err(D::Error::custom)?;
    let ip = addr.ip();
    if addr.port() == 0
        || addr != SocketAddr::new(ip, addr.port())
        || addr.to_string() != text
        || ip.is_unspecified()
        || ip.is_multicast()
        || ip.is_loopback()
        || match ip {
            IpAddr::V4(v4) => v4.is_broadcast(),
            IpAddr::V6(v6) => v6.to_ipv4_mapped().is_some(),
        }
    {
        return Err(D::Error::custom("invalid TCP endpoint"));
    }
    Ok(addr)
}

#[derive(Deserialize, Serialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
struct Endpoint {
    // For the caller this is the recorded Pod identity endpoint, never
    // an ephemeral client port. Both sides require the exact metrics socket.
    #[serde(deserialize_with = "socket")]
    instance: SocketAddr,
    pod_uid: Option<String>,
}

#[derive(Deserialize, Serialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct Service {
    #[serde(deserialize_with = "socket")]
    vip: SocketAddr,
    pub service_uid: Option<String>,
}

#[derive(Deserialize, Serialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct Observation {
    scope: ScopeId,
    cluster: String,
    namespace: String,
    source: String,
    event_id: String,
    at_ms: i64,
    protocol: String,
    caller: Option<Endpoint>,
    pub service: Option<Service>,
    backend: Option<Endpoint>,
}

#[derive(Debug, Serialize, PartialEq, Eq)]
#[serde(tag = "status", rename_all = "snake_case")]
pub enum PodCheck<'a> {
    NotObserved,
    MissingUid,
    UnknownPlacement,
    SocketConflict,
    Verified(Backend<'a>),
}

#[derive(Debug, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum Path {
    VipOnly,
    UnknownService,
    ServiceUidConflict,
    MissingServiceUid,
    BackendUidConflict,
    BackendOutsideMembership,
    UnverifiedBackend,
    UnverifiedCaller,
    ObservedDirect,
    ObservedViaService,
}

/// Keep the source's claims separate from Pod lookups and API candidates.
/// Only ObservedViaService certifies all three identities in a single event.
#[derive(Serialize)]
pub struct Finding<'a> {
    pub observation: Observation,
    pub caller_pod: PodCheck<'a>,
    pub api_membership: Option<Membership<'a>>,
    pub observed_backend: PodCheck<'a>,
    pub path: Path,
}

impl Finding<'_> {
    pub fn at_ms(&self) -> i64 {
        self.observation.at_ms
    }

    pub fn service_vip(&self) -> Option<SocketAddr> {
        self.observation.service.as_ref().map(|s| s.vip)
    }
}

fn pod_at<'a>(
    pods: &'a PodHistory,
    owner: EntityScope<'_>,
    roster: &[&str],
    endpoint: Option<&Endpoint>,
    at_ms: i64,
) -> Result<PodCheck<'a>> {
    let Some(endpoint) = endpoint else {
        return Ok(PodCheck::NotObserved);
    };
    let Some(uid) = endpoint.pod_uid.as_deref() else {
        return Ok(PodCheck::MissingUid);
    };
    let query = PodQuery {
        owner,
        pod_uid: uid,
        max_bytes: Budget::MAX.lookup_bytes,
    };
    let Some(version) = pods.at(query, at_ms)? else {
        return Ok(PodCheck::UnknownPlacement);
    };
    if version.owner != owner || version.pod_uid != uid {
        return Err(ScopeMismatch);
    }
    permit(roster, version.pod_uid)?;
    if version.attributes.instance != endpoint.instance.to_string() {
        return Ok(PodCheck::SocketConflict);
    }
    if !identifier(version.attributes.pod) {
        return Err(InvalidInput);
    }
    Ok(PodCheck::Verified(Backend {
        pod_uid: version.pod_uid,
        pod: version.attributes.pod,
        instance: endpoint.instance,
    }))
}

fn membership_at<'a>(
    services: &'a ServiceHistory<'_>,
    pods: &PodHistory,
    grant: Grant<'_>,
    vip: SocketAddr,
    at_ms: i64,
    remaining: &mut usize,
    start: Instant,
) -> Result<Membership<'a>> {
    let budget = Budget {
        max_fanout: MAX_FANOUT.min(*remaining),
        timeout: Budget::MAX
            .timeout
            .checked_sub(start.elapsed())
            .ok_or(EntityError::Budget)?,
        ..Budget::MAX
    };
    let end = at_ms.checked_add(1).ok_or(InvalidInput)?;
    let rows = services.query(grant.owner, pods, vip, at_ms, end, budget)?;
    let [segment]: [services::Segment<'_>; 1] = rows.try_into().map_err(|_| AmbiguousHistory)?;
    if let Membership::Known(set) = &segment.membership {
        // Recheck the *resolved* generation and the entire set. Filtering
        // unauthorized members would incorrectly certify a smaller set.
        permit(grant.services, set.service_uid)?;
        *remaining = remaining
            .checked_sub(set.backends.len() + set.slice_uids.len())
            .ok_or(EntityError::Budget)?;
        for uid in &set.slice_uids {
            permit(grant.slices, uid)?;
        }
        if !identifier(set.service) {
            return Err(InvalidInput);
        }
        for candidate in &set.backends {
            permit(grant.backends, candidate.pod_uid)?;
            if !identifier(candidate.pod) {
                return Err(InvalidInput);
            }
        }
    }
    Ok(segment.membership)
}

fn classify(
    row: &Observation,
    caller: &PodCheck<'_>,
    api: Option<&Membership<'_>>,
    backend: &PodCheck<'_>,
) -> Path {
    if let Some(front) = &row.service {
        let Some(Membership::Known(set)) = api else {
            return Path::UnknownService;
        };
        let uid = front.service_uid.as_deref();
        if uid.is_some_and(|id| id != set.service_uid) {
            return Path::ServiceUidConflict;
        }
        let Some(claim) = &row.backend else {
            return Path::VipOnly;
        };
        if uid.is_none() {
            return Path::MissingServiceUid;
        }
        if claim.pod_uid.as_deref().is_some_and(|id| {
            set.backends
                .iter()
                .any(|b| b.instance == claim.instance && b.pod_uid != id)
        }) {
            return Path::BackendUidConflict;
        }
        if matches!(backend, PodCheck::Verified(pod) if !set.backends.contains(pod)) {
            return Path::BackendOutsideMembership;
        }
    }
    if !matches!(backend, PodCheck::Verified(_)) {
        Path::UnverifiedBackend
    } else if !matches!(caller, PodCheck::Verified(_)) {
        Path::UnverifiedCaller
    } else if row.service.is_some() {
        Path::ObservedViaService
    } else {
        Path::ObservedDirect
    }
}

/// All-or-error, including malformed, out-of-grant and over-budget batches.
/// Replaying an identical row adds no evidence. Reusing an ID for any other
/// projection (even a complementary half) is contradictory.
pub fn resolve<'a>(
    grant: Grant<'_>,
    services: &'a ServiceHistory<'_>,
    pods: &'a PodHistory,
    input: &[u8],
) -> Result<Vec<Finding<'a>>> {
    let start = Instant::now();
    grant.validate()?;
    if input.len() > MAX_INPUT_BYTES {
        return Err(EntityError::Budget);
    }
    let mut rows: Vec<Observation> = serde_json::from_slice(input).map_err(|_| InvalidInput)?;
    if rows.len() > MAX_EVENTS {
        return Err(EntityError::Budget);
    }
    for row in &rows {
        grant.authorize(row)?;
    }
    rows.sort_unstable_by(|a, b| a.event_id.cmp(&b.event_id));
    rows.dedup();
    if rows.windows(2).any(|p| p[0].event_id == p[1].event_id) {
        return Err(AmbiguousHistory);
    }
    rows.sort_by_key(|r| r.at_ms);
    let mut remaining = MAX_MEMBERS;
    let mut findings = Vec::with_capacity(rows.len());
    for row in rows {
        let at = row.at_ms;
        let caller_pod = pod_at(pods, grant.owner, grant.callers, row.caller.as_ref(), at)?;
        let observed_backend = pod_at(pods, grant.owner, grant.backends, row.backend.as_ref(), at)?;
        let api_membership = if let Some(front) = &row.service {
            Some(membership_at(
                services,
                pods,
                grant,
                front.vip,
                at,
                &mut remaining,
                start,
            )?)
        } else {
            None
        };
        let path = classify(
            &row,
            &caller_pod,
            api_membership.as_ref(),
            &observed_backend,
        );
        if start.elapsed() >= Budget::MAX.timeout {
            return Err(EntityError::Budget);
        }
        findings.push(Finding {
            observation: row,
            caller_pod,
            api_membership,
            observed_backend,
            path,
        });
    }
    Ok(findings)
}
