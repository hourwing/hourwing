// SPDX-License-Identifier: Apache-2.0
//! Kubernetes projections for a trusted, continuous export. No selectors,
//! readiness flags, traffic observations or arbitrary annotations are retained.

use super::{Backend, Evidence, Meter, Result};
use hourwing_tablet_contract::series::entity::{EntityError, EntityScope};
use hourwing_tablet_contract::ScopeId;
use serde::Deserialize;
use std::collections::{BTreeMap, BTreeSet};
use std::net::{IpAddr, SocketAddr};

use EntityError::{AmbiguousHistory, InvalidInput, ScopeMismatch};

#[derive(Deserialize, Eq, PartialEq)]
#[serde(deny_unknown_fields)]
pub(super) struct Frame {
    scope: ScopeId,
    cluster: String,
    namespace: String,
    complete_for_interval: bool,
    pub from_ms: i64,
    pub until_ms: i64,
    services: Vec<Service>,
    endpoint_slices: Vec<Slice>,
}

#[derive(Deserialize, Eq, PartialEq)]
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

#[derive(Default, Deserialize, Eq, PartialEq)]
struct Labels {
    #[serde(rename = "kubernetes.io/service-name")]
    service: Option<String>,
}

#[derive(Deserialize, Eq, PartialEq)]
#[serde(rename_all = "camelCase")]
struct Reference {
    api_version: Option<String>,
    kind: String,
    namespace: Option<String>,
    name: String,
    uid: String,
    controller: Option<bool>,
}

#[derive(Deserialize, Eq, PartialEq)]
#[serde(rename_all = "camelCase")]
struct Service {
    api_version: String,
    kind: String,
    metadata: Metadata,
    spec: Spec,
}

#[derive(Deserialize, Eq, PartialEq)]
struct Spec {
    #[serde(rename = "type")]
    service_type: Option<String>,
    #[serde(rename = "clusterIP")]
    primary: IpAddr,
    #[serde(default, rename = "clusterIPs")]
    addresses: Vec<IpAddr>,
    #[serde(rename = "ipFamilies")]
    families: Option<Vec<String>>,
    ports: Vec<ServicePort>,
}

#[derive(Deserialize, Eq, PartialEq)]
#[serde(rename_all = "camelCase")]
struct ServicePort {
    name: Option<String>,
    port: u16,
    protocol: Option<String>,
    target_port: Option<TargetPort>,
}

#[derive(Deserialize, Eq, PartialEq)]
#[serde(untagged)]
enum TargetPort {
    Number(u16),
    Name(String),
}

#[derive(Deserialize, Eq, PartialEq)]
#[serde(rename_all = "camelCase")]
struct Slice {
    api_version: String,
    kind: String,
    metadata: Metadata,
    address_type: String,
    ports: Option<Vec<EndpointPort>>,
    endpoints: Vec<Endpoint>,
}

#[derive(Deserialize, Eq, PartialEq)]
struct EndpointPort {
    name: Option<String>,
    port: Option<u16>,
    protocol: Option<String>,
}

#[derive(Deserialize, Eq, PartialEq)]
#[serde(rename_all = "camelCase")]
struct Endpoint {
    addresses: Vec<IpAddr>,
    target_ref: Option<Reference>,
}

pub(super) fn missing(s: &str) -> bool {
    s.is_empty() || s.chars().any(char::is_whitespace)
}

fn valid(ip: IpAddr) -> bool {
    !ip.is_unspecified() && !ip.is_multicast() && !ip.is_loopback()
}

fn family(ip: IpAddr) -> &'static str {
    if ip.is_ipv4() {
        "IPv4"
    } else {
        "IPv6"
    }
}

impl Service {
    fn validate(&self, claimed: &mut BTreeSet<IpAddr>) -> Result<()> {
        let spec = &self.spec;
        if self.api_version != "v1"
            || self.kind != "Service"
            || spec.service_type.as_deref().unwrap_or("ClusterIP") != "ClusterIP"
            || spec.addresses.first().is_some_and(|&ip| ip != spec.primary)
            || spec.addresses.len() > 2
            || spec
                .addresses
                .get(1)
                .is_some_and(|ip| ip.is_ipv4() == spec.primary.is_ipv4())
        {
            return Err(InvalidInput);
        }
        let ips = std::iter::once(spec.primary).chain(spec.addresses.get(1).copied());
        if let Some(declared) = &spec.families {
            if ips
                .clone()
                .map(family)
                .ne(declared.iter().map(String::as_str))
            {
                return Err(InvalidInput);
            }
        }
        for ip in ips {
            if !valid(ip) {
                return Err(InvalidInput);
            }
            if !claimed.insert(ip) {
                return Err(AmbiguousHistory);
            }
        }
        Ok(())
    }
}

impl Slice {
    fn validate<'a>(&'a self, namespace: &str, pods: &mut BTreeSet<&'a str>) -> Result<()> {
        if self.api_version != "discovery.k8s.io/v1"
            || self.kind != "EndpointSlice"
            || !matches!(self.address_type.as_str(), "IPv4" | "IPv6")
        {
            return Err(InvalidInput);
        }
        for endpoint in &self.endpoints {
            if let Some(target) = &endpoint.target_ref {
                if target.namespace.as_deref().is_some_and(|n| n != namespace) {
                    return Err(ScopeMismatch);
                }
                if target.kind == "Pod" {
                    pods.insert(&target.uid);
                }
            }
            if endpoint
                .addresses
                .iter()
                .any(|&ip| !valid(ip) || family(ip) != self.address_type)
            {
                return Err(InvalidInput);
            }
        }
        Ok(())
    }
}

// A resourceVersion has meaning only for its own object. Reject contradictory
// replays even if two frames do not overlap. Never order opaque versions.
#[derive(Clone, Copy, Eq, PartialEq)]
enum Object<'a> {
    Service(&'a Service),
    Slice(&'a Slice),
}

pub(super) fn validate(owner: EntityScope<'_>, frames: &mut [Frame]) -> Result<()> {
    for frame in frames.iter_mut() {
        if frame.scope != owner.scope
            || Some(frame.cluster.as_str()) != owner.cluster
            || frame.namespace != owner.namespace
        {
            return Err(ScopeMismatch);
        }
        if !frame.complete_for_interval || frame.from_ms >= frame.until_ms {
            return Err(InvalidInput);
        }
        frame
            .services
            .sort_unstable_by(|a, b| a.metadata.uid.cmp(&b.metadata.uid));
        frame
            .endpoint_slices
            .sort_unstable_by(|a, b| a.metadata.uid.cmp(&b.metadata.uid));
    }

    let mut identities = BTreeMap::new();
    let mut versions = BTreeMap::new();
    let mut pod_uids = BTreeSet::new();
    for frame in frames.iter() {
        let mut names = BTreeSet::new();
        let mut ips = BTreeSet::new();
        let objects = frame
            .services
            .iter()
            .map(Object::Service)
            .chain(frame.endpoint_slices.iter().map(Object::Slice));
        for object in objects {
            let (kind, m) = match object {
                Object::Service(service) => {
                    service.validate(&mut ips)?;
                    ("Service", &service.metadata)
                }
                Object::Slice(slice) => {
                    slice.validate(owner.namespace, &mut pod_uids)?;
                    ("EndpointSlice", &slice.metadata)
                }
            };
            if m.namespace != owner.namespace {
                return Err(ScopeMismatch);
            }
            if missing(&m.uid) || missing(&m.name) || missing(&m.resource_version) {
                return Err(InvalidInput);
            }
            let identity = (kind, m.name.as_str());
            if !names.insert(identity)
                || identities
                    .insert(m.uid.as_str(), identity)
                    .is_some_and(|prior| prior != identity)
            {
                return Err(AmbiguousHistory);
            }
            let key = (m.uid.as_str(), m.resource_version.as_str());
            if versions
                .insert(key, object)
                .is_some_and(|prior| prior != object)
            {
                return Err(AmbiguousHistory);
            }
        }
    }
    if pod_uids.iter().any(|uid| identities.contains_key(uid)) {
        return Err(AmbiguousHistory);
    }
    Ok(())
}

fn tcp(protocol: &Option<String>) -> bool {
    protocol.as_deref().unwrap_or("TCP") == "TCP"
}

fn unique<T>(mut items: impl Iterator<Item = T>) -> Option<T> {
    let first = items.next()?;
    items.next().is_none().then_some(first)
}

impl ServicePort {
    fn backend_port(&self, slice: &Slice) -> Option<u16> {
        let selected = unique(slice.ports.as_ref()?.iter().filter(|p| {
            p.name.as_deref().unwrap_or_default() == self.name.as_deref().unwrap_or_default()
                && tcp(&p.protocol)
        }))?;
        let port = selected.port.filter(|&p| p != 0)?;
        // The Pod importer proves the named TCP container port "metrics".
        // No other named target can be verified from that projection.
        let matches = match &self.target_port {
            None => port == self.port,
            Some(TargetPort::Number(n)) => port == *n,
            Some(TargetPort::Name(name)) => name == "metrics",
        };
        matches.then_some(port)
    }
}

impl Frame {
    // Any unprovable member invalidates completeness for this VIP. In
    // particular, a matching label can make a slice relevant but cannot
    // authorize it. A stale Service UID never attaches to its successor.
    pub(super) fn evidence(
        &self,
        vip: SocketAddr,
        meter: &mut Meter,
    ) -> Result<Option<Evidence<'_>>> {
        meter.charge(self.services.len())?;
        let Some(service) = self
            .services
            .iter()
            .find(|s| s.spec.primary == vip.ip() || s.spec.addresses.contains(&vip.ip()))
        else {
            return Ok(None);
        };
        let s = &service.metadata;
        let ports = &service.spec.ports;
        meter.charge(ports.len())?;
        let Some(port) = unique(
            ports
                .iter()
                .filter(|p| p.port == vip.port() && tcp(&p.protocol)),
        ) else {
            return Ok(None);
        };
        if s.deletion_timestamp.is_some()
            || (ports.len() > 1 && port.name.as_deref().is_none_or(missing))
            || ports.iter().filter(|p| p.name == port.name).count() != 1
        {
            return Ok(None);
        }

        let mut slices = Vec::new();
        let mut backends = BTreeMap::new();
        let mut addresses = BTreeMap::new();
        for slice in &self.endpoint_slices {
            meter.charge(1)?;
            let m = &slice.metadata;
            let labelled = m.labels.service.as_ref() == Some(&s.name);
            if !labelled
                && !m
                    .owner_references
                    .iter()
                    .any(|r| r.uid == s.uid || (r.kind == "Service" && r.name == s.name))
            {
                continue;
            }
            let [owner] = m.owner_references.as_slice() else {
                return Ok(None);
            };
            if !labelled
                || owner.controller != Some(true)
                || owner.api_version.as_deref() != Some("v1")
                || owner.kind != "Service"
                || owner.namespace.is_some()
                || owner.uid != s.uid
                || owner.name != s.name
                || m.deletion_timestamp.is_some()
            {
                return Ok(None);
            }
            if slice.address_type != family(vip.ip()) {
                continue;
            }
            meter.charge(slice.ports.as_ref().map_or(0, Vec::len))?;
            let Some(number) = port.backend_port(slice) else {
                return Ok(None);
            };
            slices.push(m.uid.as_str());
            meter.fanout(slices.len())?;
            meter.charge(slice.endpoints.len())?;
            for endpoint in &slice.endpoints {
                // One PodPlacement certifies one socket, never extra addresses.
                let ([ip], Some(pod)) = (endpoint.addresses.as_slice(), &endpoint.target_ref)
                else {
                    return Ok(None);
                };
                if pod.kind != "Pod"
                    || pod.api_version.as_deref().is_some_and(|v| v != "v1")
                    || pod.namespace.as_ref() != Some(&self.namespace)
                    || missing(&pod.uid)
                    || missing(&pod.name)
                {
                    return Ok(None);
                }
                let backend = Backend {
                    pod_uid: &pod.uid,
                    pod: &pod.name,
                    instance: SocketAddr::new(*ip, number),
                };
                // A concurrent IP conflict is not temporal reuse, even when
                // named target ports differ between two Pod generations.
                if addresses
                    .insert(*ip, backend.pod_uid)
                    .is_some_and(|uid| uid != backend.pod_uid)
                    || backends
                        .insert(backend.pod_uid, backend)
                        .is_some_and(|prior| prior != backend)
                {
                    return Ok(None);
                }
                meter.fanout(backends.len())?;
            }
        }
        Ok((!slices.is_empty()).then(|| Evidence {
            service: &s.name,
            service_uid: &s.uid,
            inferred_via: "endpoint_slice",
            slice_uids: slices,
            backends: backends.into_values().collect(),
        }))
    }
}
