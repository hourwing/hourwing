// SPDX-License-Identifier: Apache-2.0
//! Import a trusted collector's local Kubernetes snapshots, one issuer per call.
//!
//! The issuer supplies the RouteKey's ScopeId, an immutable cluster label,
//! namespace and the request/response bounds of each group of fresh reads.
//! These bounds must include clock uncertainty relative to the sample clock.
//! The collector must exclude cached reads, restores and changes of issuer.
//! Only equality of opaque object resourceVersions is meaningful here.
//! The read_consistency marker and successful binding provenance are
//! assertions by that trusted issuer. This adapter cannot authenticate them.
//!
//! Each snapshot holds Kubernetes JSON objects and successful v1 Binding
//! requests exported by the scheduler or API audit collector. The latter
//! must carry both metadata.uid (Pod) and target.uid (Node). A nodeName,
//! an attempted binding, or a bare IP cannot substitute for this receipt.
//! Limit input to the tracked Deployment Pods and their referenced objects.
//! Only direct Pod IP scrapes on the named TCP port "metrics" are supported.
//! With a separate change budget, also project Pod status.phase. Do not
//! retain labels, annotations, container configuration or other status fields.

use hourwing_tablet_contract::entity_events::{
    PathVersions, PodAttributes, PodHistory, PodVersion,
};
use hourwing_tablet_contract::series::entity::{EntityError, EntityHistory, EntityScope};
use hourwing_tablet_contract::{ScopeId, TimeRange};
use serde::de::DeserializeOwned;
use serde::Deserialize;
use std::collections::{BTreeMap, BTreeSet};
use std::mem::size_of;
use std::net::{IpAddr, SocketAddr};

/// The decoded capture and its temporary indices are separate from the
/// retained history budget. Bound the source before allocating either.
pub const MAX_INPUT_BYTES: usize = 4 << 20;

#[derive(Debug, PartialEq)]
pub enum Error {
    Json { line: usize, column: usize },
    Evidence(&'static str),
    Entity(EntityError),
}

impl std::fmt::Display for Error {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Json { line, column } => write!(f, "invalid snapshot JSON at {line}:{column}"),
            Self::Evidence(reason) => f.write_str(reason),
            Self::Entity(error) => write!(f, "{error:?}"),
        }
    }
}

use Error::Evidence;
type Result<T> = std::result::Result<T, Error>;

#[derive(Deserialize, Eq, PartialEq)]
#[serde(
    deny_unknown_fields,
    bound(deserialize = "S: Deserialize<'de> + Default")
)]
struct Snapshot<S> {
    scope: ScopeId,
    cluster: String,
    namespace: String,
    read_consistency: String,
    requested_ms: i64,
    received_ms: i64,
    objects: Vec<Object<S>>,
    confirmed_bindings: Vec<Binding>,
}

// Project only the fields used as evidence. Extra native Kubernetes fields
// (including arbitrary workload configuration) do not enter the history.
#[derive(Deserialize, Eq, PartialEq)]
#[serde(rename_all = "camelCase")]
struct Object<S> {
    api_version: String,
    kind: String,
    metadata: Metadata,
    #[serde(default)]
    spec: Spec,
    #[serde(default)]
    status: S,
}

#[derive(Deserialize, Eq, PartialEq)]
#[serde(rename_all = "camelCase")]
struct Metadata {
    name: String,
    namespace: Option<String>,
    uid: String,
    resource_version: Option<String>,
    deletion_timestamp: Option<String>,
    #[serde(default)]
    owner_references: Vec<Reference>,
}

impl Metadata {
    fn version(&self) -> Result<&str> {
        self.resource_version
            .as_deref()
            .ok_or(Evidence("missing resourceVersion"))
    }
}

#[derive(Deserialize, Eq, PartialEq)]
#[serde(rename_all = "camelCase")]
struct Reference {
    kind: String,
    api_version: Option<String>,
    namespace: Option<String>,
    name: String,
    uid: String,
    controller: Option<bool>,
}

#[derive(Deserialize, Eq, PartialEq)]
#[serde(rename_all = "camelCase")]
struct Binding {
    api_version: String,
    kind: String,
    metadata: Metadata,
    target: Reference,
}

#[derive(Default, Deserialize, Eq, PartialEq)]
#[serde(default, rename_all = "camelCase")]
struct Spec {
    node_name: String,
    host_network: bool,
    containers: Vec<Container>,
}

#[derive(Deserialize, Eq, PartialEq)]
struct Container {
    #[serde(default)]
    ports: Vec<Port>,
}

#[derive(Deserialize, Eq, PartialEq)]
#[serde(rename_all = "camelCase")]
struct Port {
    name: Option<String>,
    protocol: Option<String>,
    container_port: u16,
}

#[derive(Default, Deserialize, Eq, PartialEq)]
struct Status {
    #[serde(rename = "podIP")]
    pod_ip: Option<IpAddr>,
}

// Preserve the original projection (including its equality and replay rules)
// for placement-only callers. Field decoding is opt-in too.
#[derive(Default, Deserialize, Eq, PartialEq)]
struct StatusWithPhase {
    #[serde(rename = "podIP")]
    pod_ip: Option<IpAddr>,
    phase: Option<String>,
}

trait PodStatus: Default + DeserializeOwned + Eq {
    fn pod_ip(&self) -> Option<IpAddr>;
    fn phase(&self) -> Option<&str>;
}

impl PodStatus for Status {
    fn pod_ip(&self) -> Option<IpAddr> {
        self.pod_ip
    }

    fn phase(&self) -> Option<&str> {
        None
    }
}

impl PodStatus for StatusWithPhase {
    fn pod_ip(&self) -> Option<IpAddr> {
        self.pod_ip
    }

    fn phase(&self) -> Option<&str> {
        self.phase.as_deref()
    }
}

fn missing(value: &str) -> bool {
    value.is_empty() || value.chars().any(char::is_whitespace)
}

type Objects<'a, S> = BTreeMap<&'a str, &'a Object<S>>;
type Versions<'a, S> = BTreeMap<(&'a str, &'a str), &'a Object<S>>;

fn resolve<'a, S>(
    objects: &Objects<'a, S>,
    reference: &Reference,
    kind: &str,
) -> Result<&'a Object<S>> {
    let &object = objects
        .get(reference.uid.as_str())
        .ok_or(Evidence("missing referenced UID"))?;
    if reference.kind != kind
        || object.kind != kind
        || object.metadata.name != reference.name
        || reference.namespace.is_some()
        || reference
            .api_version
            .as_deref()
            .is_some_and(|v| v != object.api_version.as_str())
    {
        return Err(Evidence("inconsistent reference"));
    }
    Ok(object)
}

impl<S: PodStatus> Object<S> {
    fn controller<'a>(&self, objects: &Objects<'a, S>, kind: &str) -> Result<&'a Object<S>> {
        let mut owners = self
            .metadata
            .owner_references
            .iter()
            .filter(|r| r.controller == Some(true));
        let owner = owners.next().ok_or(Evidence("missing controller"))?;
        if owners.next().is_some() || owner.api_version.as_deref() != Some("apps/v1") {
            return Err(Evidence("ambiguous or unsupported controller"));
        }
        resolve(objects, owner, kind)
    }

    fn instance(&self) -> Result<SocketAddr> {
        let ip = self.status.pod_ip().ok_or(Evidence("missing podIP"))?;
        let mut ports = self
            .spec
            .containers
            .iter()
            .flat_map(|c| &c.ports)
            .filter(|p| p.name.as_deref() == Some("metrics"));
        let port = ports.next().ok_or(Evidence("missing metrics port"))?;
        if self.spec.host_network
            || ip.is_unspecified()
            || ip.is_multicast()
            || ports.next().is_some()
            || port.container_port == 0
            || port.protocol.as_deref().unwrap_or("TCP") != "TCP"
        {
            return Err(Evidence("ambiguous or unsupported metrics endpoint"));
        }
        Ok(SocketAddr::new(ip, port.container_port))
    }
}

// Borrow the actual object versions until EntityHistory interns the paths.
#[derive(PartialEq)]
struct Observation<'a, S> {
    pod: &'a Object<S>,
    replica_set: &'a Object<S>,
    deployment: &'a Object<S>,
    node: &'a Object<S>,
    instance: String,
}

impl<S: PodStatus> Snapshot<S> {
    fn observations<'a>(
        &'a self,
        owner: EntityScope<'_>,
        versions: &mut Versions<'a, S>,
    ) -> Result<BTreeMap<&'a str, Observation<'a, S>>> {
        if self.scope != owner.scope
            || Some(self.cluster.as_str()) != owner.cluster
            || self.namespace != owner.namespace
        {
            return Err(Error::Entity(EntityError::ScopeMismatch));
        }
        if self.read_consistency != "MostRecent" || self.requested_ms > self.received_ms {
            return Err(Evidence("missing fresh read bounds"));
        }
        let mut objects = Objects::new();
        let mut names = BTreeSet::new();
        for object in &self.objects {
            let m = &object.metadata;
            let namespace = match (object.api_version.as_str(), object.kind.as_str()) {
                ("v1", "Node") => None,
                ("v1", "Pod") | ("apps/v1", "ReplicaSet" | "Deployment") => Some(owner.namespace),
                _ => return Err(Evidence("unsupported Kubernetes object")),
            };
            if m.namespace.as_deref() != namespace {
                return Err(Error::Entity(EntityError::ScopeMismatch));
            }
            let version = m.version()?;
            if missing(&m.uid) || missing(&m.name) || missing(version) {
                return Err(Evidence("missing object identity or version"));
            }
            if objects.insert(&m.uid, object).is_some() || !names.insert((&object.kind, &m.name)) {
                return Err(Evidence("conflicting object UID or name"));
            }
            if versions
                .insert((&m.uid, version), object)
                .is_some_and(|prev| prev != object)
            {
                return Err(Evidence("conflicting evidence for one object version"));
            }
        }

        let mut bindings = BTreeMap::new();
        for binding in &self.confirmed_bindings {
            let m = &binding.metadata;
            if binding.api_version != "v1"
                || binding.kind != "Binding"
                || missing(&m.uid)
                || m.namespace.as_deref() != Some(owner.namespace)
                || bindings.insert(m.uid.as_str(), binding).is_some()
            {
                return Err(Evidence("invalid or conflicting binding"));
            }
        }

        let mut observations = BTreeMap::new();
        let mut endpoints = BTreeSet::new();
        for (&uid, &pod) in &objects {
            if pod.kind != "Pod" {
                continue;
            }
            let replica_set = pod.controller(&objects, "ReplicaSet")?;
            let deployment = replica_set.controller(&objects, "Deployment")?;
            let binding = bindings
                .get(uid)
                .ok_or(Evidence("missing confirmed binding"))?;
            let node = resolve(&objects, &binding.target, "Node")?;
            if binding.metadata.name != pod.metadata.name
                || node.metadata.name != pod.spec.node_name
            {
                return Err(Evidence("binding does not match Pod"));
            }
            let endpoint = pod.instance()?;
            if !endpoints.insert(endpoint) {
                return Err(Error::Entity(EntityError::AmbiguousHistory));
            }
            // A deletion request is not a timestamp of final removal.
            if [pod, replica_set, deployment, node]
                .iter()
                .any(|o| o.metadata.deletion_timestamp.is_some())
            {
                continue;
            }
            observations.insert(
                uid,
                Observation {
                    pod,
                    replica_set,
                    deployment,
                    node,
                    instance: endpoint.to_string(),
                },
            );
        }
        Ok(observations)
    }
}

/// Missing or changed objects leave a gap, never an inferred deletion time.
/// Return no partial history on malformed evidence, ambiguity or budget failure.
pub fn import_snapshots(
    owner: EntityScope<'_>,
    input: &[u8],
    history_bytes: usize,
) -> Result<EntityHistory> {
    import_history(owner, input, history_bytes, None).map(|(history, _)| history)
}

/// Passing Some opts into a second, independently bounded index. Distinct
/// reads may establish observations and differences without certifying any
/// placements. Only that mode allows an empty EntityHistory in the result.
pub fn import_history(
    owner: EntityScope<'_>,
    input: &[u8],
    history_bytes: usize,
    change_bytes: Option<usize>,
) -> Result<(EntityHistory, Option<PodHistory>)> {
    if input.len() > MAX_INPUT_BYTES {
        return Err(Error::Entity(EntityError::Budget));
    }
    if owner.cluster.is_none_or(missing) || missing(owner.namespace) {
        return Err(Evidence("an explicit cluster and namespace are required"));
    }
    match change_bytes {
        None => load::<Status>(owner, input, history_bytes, None),
        Some(bytes) => load::<StatusWithPhase>(owner, input, history_bytes, Some(bytes)),
    }
}

fn load<S: PodStatus>(
    owner: EntityScope<'_>,
    input: &[u8],
    history_bytes: usize,
    mut change_bytes: Option<usize>,
) -> Result<(EntityHistory, Option<PodHistory>)> {
    let mut shots: Vec<Snapshot<S>> = serde_json::from_slice(input).map_err(|e| Error::Json {
        line: e.line(),
        column: e.column(),
    })?;
    // Replaying an export in a different object order adds no new witness.
    for shot in &mut shots {
        shot.objects
            .sort_unstable_by(|a, b| a.metadata.uid.cmp(&b.metadata.uid));
        shot.objects.dedup();
        shot.confirmed_bindings
            .sort_unstable_by(|a, b| a.metadata.uid.cmp(&b.metadata.uid));
        shot.confirmed_bindings.dedup();
    }
    shots.sort_unstable_by_key(|s| s.requested_ms);
    shots.dedup();
    if shots.len() < 2 {
        return Err(Evidence("need two distinct snapshots"));
    }
    let mut versions = Versions::new();
    let frames = shots
        .iter()
        .map(|s| s.observations(owner, &mut versions))
        .collect::<Result<Vec<_>>>()?;
    let mut observations = Vec::new();
    if let Some(budget) = &mut change_bytes {
        let count = frames.iter().map(BTreeMap::len).sum::<usize>();
        let bytes = count
            .checked_mul(size_of::<PodVersion<'_>>())
            .ok_or(Error::Entity(EntityError::Budget))?;
        *budget = budget
            .checked_sub(bytes)
            .ok_or(Error::Entity(EntityError::Budget))?;
        observations
            .try_reserve_exact(count)
            .map_err(|_| Error::Entity(EntityError::Budget))?;
    }
    let mut records = Vec::new();
    for (i, shot) in shots.iter().enumerate() {
        // The first response has completed and the next request has not
        // started. Do not assume a linearization point within either read.
        let next = shots.get(i + 1);
        if next.is_some_and(|right| shot.received_ms >= right.requested_ms) {
            return Err(Evidence("overlapping or conflicting snapshot times"));
        }
        for (&uid, path) in &frames[i] {
            // Equality includes each of the four immutable UIDs, resource
            // versions and projected fields. No comparing version numbers.
            let valid_until_ms = next
                .filter(|_| frames[i + 1].get(uid) == Some(path))
                .map(|right| right.requested_ms);
            let version = PodVersion {
                owner,
                pod_uid: uid,
                snapshot: i,
                read: TimeRange {
                    min_ts: shot.requested_ms,
                    max_ts: shot.received_ms,
                },
                attributes: PodAttributes {
                    pod: &path.pod.metadata.name,
                    instance: &path.instance,
                    node_uid: &path.node.metadata.uid,
                    replica_set_uid: &path.replica_set.metadata.uid,
                    deployment_uid: &path.deployment.metadata.uid,
                    phase: path.pod.status.phase(),
                },
                versions: PathVersions {
                    pod: path.pod.metadata.version()?,
                    node: path.node.metadata.version()?,
                    replica_set: path.replica_set.metadata.version()?,
                    deployment: path.deployment.metadata.version()?,
                },
                valid_until_ms,
            };
            records.extend(version.placement());
            if change_bytes.is_some() {
                observations.push(version);
            }
        }
    }
    if records.is_empty() && observations.is_empty() {
        return Err(Evidence("no continuously witnessed placement"));
    }
    let history = EntityHistory::build(owner, &records, history_bytes).map_err(Error::Entity)?;
    let changes = change_bytes
        .map(|bytes| PodHistory::build(owner, &observations, bytes))
        .transpose()
        .map_err(Error::Entity)?;
    Ok((history, changes))
}
