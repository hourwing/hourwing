// SPDX-License-Identifier: Apache-2.0
//! Strip native objects to the wire fields consumed by ServiceHistory.
//! No selector, address matching, owner resolution or traffic policy here.

use super::{Result, Source};
use hourwing_tablet_contract::series::entity::EntityError::{InvalidInput, ScopeMismatch};
use serde::{Deserialize, Serialize};
use std::net::IpAddr;

pub(super) const SERVICE: &str = "Service";
pub(super) const SLICE: &str = "EndpointSlice";

pub(super) fn identifier(s: &str) -> bool {
    (1..=253).contains(&s.len())
        && s.bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'-' | b'_'))
}

fn version(s: &str) -> bool {
    !s.is_empty() && !s.chars().any(char::is_whitespace)
}

fn api(kind: &str) -> &'static str {
    if kind == SERVICE {
        "v1"
    } else {
        "discovery.k8s.io/v1"
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Start {
    issuer: String,
    complete: bool,
    watch_from: String,
    pub list: List,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct List {
    api_version: String,
    kind: String,
    metadata: ListMeta,
    pub items: Vec<Object>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct ListMeta {
    resource_version: String,
    #[serde(rename = "continue")]
    next: Option<String>,
    remaining_item_count: Option<u64>,
}

impl Start {
    pub fn prepare(&mut self, source: Source<'_>, kind: &str) -> Result<()> {
        let list = &mut self.list;
        let meta = &list.metadata;
        if self.issuer != source.issuer {
            return Err(ScopeMismatch);
        }
        if !self.complete
            || list.kind.strip_suffix("List") != Some(kind)
            || list.api_version != api(kind)
            || !version(&meta.resource_version)
            || self.watch_from != meta.resource_version
            || meta.next.as_deref().is_some_and(|v| !v.is_empty())
            || meta.remaining_item_count.unwrap_or(0) != 0
        {
            return Err(InvalidInput);
        }
        for item in &mut list.items {
            // Native typed LISTs can omit TypeMeta on their members.
            if item.api_version.is_empty() {
                item.api_version.clone_from(&list.api_version);
            }
            if item.kind.is_empty() {
                item.kind = kind.to_owned();
            }
            item.check(source.owner.namespace, kind)?;
        }
        Ok(())
    }
}

#[derive(Deserialize)]
#[serde(tag = "type", content = "object", rename_all = "UPPERCASE")]
pub(super) enum Event {
    Added(Box<Object>),
    Modified(Box<Object>),
    Deleted(Box<Object>),
    Bookmark(Bookmark),
    Error(serde::de::IgnoredAny),
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct Bookmark {
    api_version: String,
    kind: String,
    metadata: BookmarkMeta,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct BookmarkMeta {
    resource_version: String,
    namespace: Option<String>,
}

impl Event {
    pub fn check(&self, namespace: &str, kind: &str) -> Result<()> {
        match self {
            Self::Added(o) | Self::Modified(o) | Self::Deleted(o) => o.check(namespace, kind),
            Self::Bookmark(b) => {
                if b.metadata
                    .namespace
                    .as_deref()
                    .is_some_and(|n| n != namespace)
                {
                    return Err(ScopeMismatch);
                }
                if b.kind != kind
                    || b.api_version != api(kind)
                    || !version(&b.metadata.resource_version)
                {
                    return Err(InvalidInput);
                }
                Ok(())
            }
            Self::Error(_) => Ok(()),
        }
    }
}

#[derive(Deserialize, Serialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub(super) struct Object {
    #[serde(default)]
    api_version: String,
    #[serde(default)]
    pub kind: String,
    pub metadata: Metadata,
    spec: Option<Spec>,
    address_type: Option<String>,
    ports: Option<Vec<Port>>,
    endpoints: Option<Vec<Endpoint>>,
}

#[derive(Deserialize, Serialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub(super) struct Metadata {
    namespace: String,
    pub name: String,
    pub uid: String,
    pub resource_version: String,
    pub deletion_timestamp: Option<String>,
    #[serde(default)]
    owner_references: Vec<Reference>,
    #[serde(default)]
    labels: Labels,
}

#[derive(Default, Deserialize, Serialize, PartialEq)]
struct Labels {
    #[serde(rename = "kubernetes.io/service-name")]
    service: Option<String>,
}

#[derive(Deserialize, Serialize, PartialEq)]
#[serde(rename_all = "camelCase")]
struct Reference {
    api_version: Option<String>,
    kind: String,
    namespace: Option<String>,
    name: String,
    uid: String,
    controller: Option<bool>,
}

#[derive(Deserialize, Serialize, PartialEq)]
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

#[derive(Deserialize, Serialize, PartialEq)]
#[serde(rename_all = "camelCase")]
struct Port {
    name: Option<String>,
    port: Option<u16>,
    protocol: Option<String>,
    target_port: Option<Target>,
}

#[derive(Deserialize, Serialize, PartialEq)]
#[serde(untagged)]
enum Target {
    Name(String),
    Number(u16),
}

#[derive(Deserialize, Serialize, PartialEq)]
#[serde(rename_all = "camelCase")]
struct Endpoint {
    addresses: Vec<IpAddr>,
    target_ref: Option<Reference>,
}

impl Object {
    fn check(&self, namespace: &str, kind: &str) -> Result<()> {
        let m = &self.metadata;
        if m.namespace != namespace {
            return Err(ScopeMismatch);
        }
        let targets = self
            .endpoints
            .iter()
            .flatten()
            .filter_map(|e| e.target_ref.as_ref());
        for r in m.owner_references.iter().chain(targets) {
            if r.namespace.as_deref().is_some_and(|n| n != namespace) {
                return Err(ScopeMismatch);
            }
            if !identifier(&r.uid) || !identifier(&r.name) {
                return Err(InvalidInput);
            }
        }
        if self.kind != kind
            || self.api_version != api(kind)
            || !identifier(&m.name)
            || !identifier(&m.uid)
            || !version(&m.resource_version)
        {
            return Err(InvalidInput);
        }
        // Narrow the accepted inventory. ServiceHistory retains the final
        // say on consistency, applicable ports, ownership and completeness.
        let ports = match (&self.spec, kind) {
            (Some(s), SERVICE)
                if s.service_type.as_deref().unwrap_or("ClusterIP") == "ClusterIP"
                    && self.endpoints.is_none()
                    && self.address_type.is_none()
                    && self.ports.is_none() =>
            {
                &s.ports[..]
            }
            (None, SLICE) if self.address_type.is_some() && self.endpoints.is_some() => {
                self.ports.as_deref().unwrap_or_default()
            }
            _ => return Err(InvalidInput),
        };
        if ports
            .iter()
            .any(|p| p.protocol.as_deref().unwrap_or("TCP") != "TCP")
        {
            return Err(InvalidInput);
        }
        Ok(())
    }
}
