// SPDX-License-Identifier: Apache-2.0
//! Native Kubernetes wire objects. The default projection ignores Pod phase.

use super::{Error, Result};
use hourwing_tablet_contract::series::entity::EntityError;
use serde::Deserialize;
use std::net::{IpAddr, SocketAddr};

use Error::Evidence;

pub(super) fn missing(text: &str) -> bool {
    text.is_empty() || text.chars().any(char::is_whitespace)
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct List<S: PodStatus> {
    api_version: String,
    kind: String,
    metadata: ListMeta,
    pub items: Vec<Object<S>>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct ListMeta {
    resource_version: String,
    #[serde(rename = "continue")]
    next: Option<String>,
    remaining_item_count: Option<u64>,
}

fn supported(api: &str, kind: &str) -> bool {
    matches!(
        (api, kind),
        ("v1", "Pod" | "Node") | ("apps/v1", "ReplicaSet" | "Deployment")
    )
}

impl<S: PodStatus> List<S> {
    pub fn prepare(&mut self, namespace: &str) -> Result<&str> {
        let kind = self
            .kind
            .strip_suffix("List")
            .ok_or(Evidence("expected a typed LIST"))?;
        if !supported(&self.api_version, kind)
            || missing(&self.metadata.resource_version)
            || self.metadata.next.as_deref().is_some_and(|v| !v.is_empty())
            || self.metadata.remaining_item_count.unwrap_or(0) != 0
        {
            return Err(Evidence("unsupported or incomplete LIST"));
        }
        for item in &mut self.items {
            // The API server can omit TypeMeta inside a typed list.
            if item.kind.is_empty() {
                item.kind = kind.to_owned();
            }
            if item.api_version.is_empty() {
                item.api_version.clone_from(&self.api_version);
            }
            if item.kind != kind || item.api_version != self.api_version {
                return Err(Evidence("object does not belong to this LIST"));
            }
            item.prepare(namespace)?;
        }
        Ok(kind)
    }
}

#[derive(Deserialize)]
#[serde(tag = "type", content = "object", rename_all = "UPPERCASE")]
pub(super) enum Event<S: PodStatus> {
    Added(Object<S>),
    Modified(Object<S>),
    Deleted(Object<S>),
    Bookmark(Bookmark),
    // Every Status error (including 410 Expired) breaks the evidence chain.
    Error(serde::de::IgnoredAny),
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct Bookmark {
    api_version: String,
    kind: String,
    metadata: ListMeta,
}

impl<S: PodStatus> Event<S> {
    pub fn prepare(&mut self, namespace: &str) -> Result<()> {
        match self {
            Self::Added(o) | Self::Modified(o) | Self::Deleted(o) => o.prepare(namespace),
            Self::Bookmark(b)
                if !supported(&b.api_version, &b.kind) || missing(&b.metadata.resource_version) =>
            {
                Err(Evidence("invalid BOOKMARK"))
            }
            Self::Bookmark(_) | Self::Error(_) => Ok(()),
        }
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct Object<S: PodStatus> {
    #[serde(default)]
    api_version: String,
    #[serde(default)]
    pub kind: String,
    pub metadata: Metadata,
    #[serde(default)]
    spec: Spec,
    #[serde(default)]
    status: S,
    #[serde(skip)]
    pub instance: Option<String>,
    #[serde(skip)]
    pub controller: Option<Reference>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct Metadata {
    pub name: String,
    namespace: Option<String>,
    pub uid: String,
    pub resource_version: String,
    deletion_timestamp: Option<String>,
    #[serde(default)]
    owner_references: Vec<Reference>,
}

#[derive(Default, Deserialize)]
#[serde(default, rename_all = "camelCase")]
struct Spec {
    node_name: String,
    host_network: bool,
    containers: Vec<Container>,
}

#[derive(Deserialize)]
struct Container {
    #[serde(default)]
    ports: Vec<Port>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Port {
    name: Option<String>,
    protocol: Option<String>,
    container_port: u16,
}

// Keep decoding opt-in too: a field outside the original projection must
// not invalidate a placement-only capture or affect its replay checks.
pub(super) trait PodStatus: Default {
    fn ip(&self) -> Option<IpAddr>;
    fn phase(&self) -> Option<&str> {
        None
    }
}

#[derive(Default, Deserialize)]
pub(super) struct Status {
    #[serde(rename = "podIP")]
    pod_ip: Option<IpAddr>,
}

impl PodStatus for Status {
    fn ip(&self) -> Option<IpAddr> {
        self.pod_ip
    }
}

#[derive(Default, Deserialize)]
pub(super) struct StatusWithPhase {
    #[serde(rename = "podIP")]
    pod_ip: Option<IpAddr>,
    phase: Option<String>,
}

impl PodStatus for StatusWithPhase {
    fn ip(&self) -> Option<IpAddr> {
        self.pod_ip
    }

    fn phase(&self) -> Option<&str> {
        self.phase.as_deref().filter(|s| !s.is_empty())
    }
}

#[derive(Deserialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub(super) struct Reference {
    kind: String,
    api_version: Option<String>,
    namespace: Option<String>,
    controller: Option<bool>,
    pub name: String,
    pub uid: Option<String>,
}

impl<S: PodStatus> Object<S> {
    fn prepare(&mut self, namespace: &str) -> Result<()> {
        let m = &self.metadata;
        if !supported(&self.api_version, &self.kind)
            || missing(&m.name)
            || missing(&m.uid)
            || missing(&m.resource_version)
        {
            return Err(Evidence("invalid object identity or version"));
        }
        if m.namespace.as_deref() != (self.kind != "Node").then_some(namespace) {
            return Err(Error::Entity(EntityError::ScopeMismatch));
        }
        self.instance = self.endpoint().map(|addr| addr.to_string());
        // Normalize once, including ambiguous controllers. Later cuts need
        // neither a scan of all references nor the original port lists.
        self.spec.containers = Vec::new();
        self.controller = self.take_controller();
        Ok(())
    }

    pub fn ip(&self) -> Option<IpAddr> {
        (self.kind == "Pod").then(|| self.status.ip()).flatten()
    }

    pub fn phase(&self) -> Option<&str> {
        (self.kind == "Pod").then(|| self.status.phase()).flatten()
    }

    fn endpoint(&self) -> Option<SocketAddr> {
        let ip = self.ip()?;
        let mut ports = self
            .spec
            .containers
            .iter()
            .flat_map(|c| &c.ports)
            .filter(|p| p.name.as_deref() == Some("metrics"));
        let port = ports.next()?;
        if ip.is_unspecified()
            || ip.is_multicast()
            || self.spec.host_network
            || ports.next().is_some()
            || port.container_port == 0
            || port.protocol.as_deref().unwrap_or("TCP") != "TCP"
        {
            return None;
        }
        Some(SocketAddr::new(ip, port.container_port))
    }

    pub fn deleting(&self) -> bool {
        self.metadata.deletion_timestamp.is_some()
    }

    fn take_controller(&mut self) -> Option<Reference> {
        let refs = std::mem::take(&mut self.metadata.owner_references);
        let kind = match self.kind.as_str() {
            "Pod" => "ReplicaSet",
            "ReplicaSet" => "Deployment",
            _ => return None,
        };
        let mut controllers = refs.into_iter().filter(|r| r.controller == Some(true));
        let r = controllers.next()?;
        (controllers.next().is_none()
            && r.kind == kind
            && r.namespace.is_none()
            && r.api_version.as_deref() == Some("apps/v1"))
        .then_some(r)
    }

    pub fn can_follow(&self, old: &Self) -> bool {
        // A stale update cannot revive a terminating UID.
        self.kind == old.kind
            && self.metadata.name == old.metadata.name
            && (!old.deleting() || self.deleting())
    }

    pub fn same_version(&self, other: &Self) -> bool {
        self.metadata.resource_version == other.metadata.resource_version
            && self.same_path(other)
            && self.phase() == other.phase()
    }

    pub fn same_path(&self, other: &Self) -> bool {
        self.kind == other.kind
            && self.metadata.name == other.metadata.name
            && self.deleting() == other.deleting()
            && self.controller == other.controller
            && self.spec.node_name == other.spec.node_name
            && self.ip() == other.ip()
            && self.instance == other.instance
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct Binding {
    api_version: String,
    kind: String,
    metadata: BindingMeta,
    pub target: Reference,
}

#[derive(Deserialize)]
struct BindingMeta {
    namespace: String,
    name: String,
    uid: Option<String>,
}

impl Binding {
    pub fn pod_uid(&self, namespace: &str) -> Result<Option<&str>> {
        if self.metadata.namespace != namespace {
            return Err(Error::Entity(EntityError::ScopeMismatch));
        }
        if self.api_version != "v1"
            || self.kind != "Binding"
            || self.target.kind != "Node"
            || self.target.namespace.is_some()
            || self
                .target
                .api_version
                .as_deref()
                .is_some_and(|v| v != "v1")
        {
            return Err(Evidence("unsupported confirmed Binding"));
        }
        // A successful request without BOTH UIDs cannot prove placement.
        Ok(self.metadata.uid.as_deref().filter(|uid| {
            !missing(uid) && self.target.uid.as_deref().is_some_and(|id| !missing(id))
        }))
    }

    pub fn matches<S: PodStatus>(&self, pod: &Object<S>) -> bool {
        self.metadata.name == pod.metadata.name && self.target.name == pod.spec.node_name
    }

    pub fn same_receipt(&self, other: &Self) -> bool {
        self.metadata.name == other.metadata.name
            && self.target.name == other.target.name
            && self.target.uid == other.target.uid
    }
}
