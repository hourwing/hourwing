// SPDX-License-Identifier: Apache-2.0
//! Look up a local Kubernetes endpoint in a pinned export of series definitions.
//!
//! From engine/, using the synthetic files beside this example:
//!
//!     d=crates/hourwing-cluster/examples/kube_entity_history
//!     cargo run --offline --locked -p hourwing-cluster --example kube_entity_history -- \
//!       2 east prod "$d/directory.json" http_requests_total 192.0.2.8:8080 19 < "$d/snapshots.json"
//!
//! Opt in to the Pod index with one of these argument lists, using the same stdin:
//!
//!     --pod-at 2 east prod pod-a 19
//!     --pod-observations 2 east prod pod-a 10 21
//!     --pod-changes 2 east prod pod-b 30 30
//!     --pod-owners 2 east prod direct-pod 192.0.2.8 8 42
//!     --pod-uid-history 2 east prod pod-a 8 42
//!
//! Only --pod-at, --pod-owners and --pod-uid-history require certified
//! intervals. --pod-owners uses a half-open [FROM_MS, UNTIL_MS) window for an
//! attested direct Pod IP or TCP metrics socket (never an untrusted `instance`
//! label) and emits explicit unknown gaps. --pod-uid-history uses a half-open
//! [FROM_MS, UNTIL_MS) window for one exact Pod UID, listing proven addresses,
//! nodes and valid intervals alongside explicit unknown gaps without exposing
//! other UIDs' details. The two lists filter by response time, inclusive. An
//! alias difference includes both observations and does not establish a
//! replacement time, even for consecutive reads.
//!
//! See import.rs for the required collector guarantees. The caller supplies
//! the expected scope independently of the capture. The directory file holds
//! SeriesDefs, tablet slots and a ReadWatermark from the same pinned read.
//! A hit identifies a matching series definition. Sample presence is separate.
//! To read samples, pass the returned history to visit_entity_series on the
//! actual selected read view, as in tests/kube_entity_history.rs.

#![forbid(unsafe_code)]
#![cfg_attr(not(test), deny(clippy::unwrap_used))]

mod import;
mod owners;
mod uid_history;

use hourwing_tablet_contract::entity_events::{ChangeKind, PodQuery, PodVersion};
use hourwing_tablet_contract::series::entity::{Entity, EntityQuery, EntityScope};
use hourwing_tablet_contract::{
    ReadWatermark, ReplicaSeriesDirectory, ScopeId, SeriesDef, SlotRange, TabletId, TimeRange,
};
use import::{import_history, import_snapshots, MAX_INPUT_BYTES};
use serde::Deserialize;
use serde_json::{json, Value};
use std::error::Error;
use std::fs::File;
use std::io::{self, Read, Write};

const BUDGET: usize = 8 << 20;

#[derive(Deserialize)]
struct Directory {
    tablet_id: TabletId,
    slots: [u16; 2],
    watermark: ReadWatermark,
    series: Vec<SeriesDef>,
}

fn read_bounded(reader: impl Read) -> Result<Vec<u8>, Box<dyn Error>> {
    let mut data = Vec::new();
    reader
        .take(MAX_INPUT_BYTES as u64 + 1)
        .read_to_end(&mut data)?;
    if data.len() > MAX_INPUT_BYTES {
        return Err("input exceeds 4 MiB".into());
    }
    Ok(data)
}

fn observation(v: PodVersion<'_>) -> Value {
    let a = v.attributes;
    json!({
        "scope": v.owner.scope, "cluster": v.owner.cluster, "namespace": v.owner.namespace,
        "pod_uid": v.pod_uid, "pod": a.pod, "phase": a.phase, "instance": a.instance,
        "node_uid": a.node_uid, "replica_set_uid": a.replica_set_uid, "deployment_uid": a.deployment_uid,
        "resource_versions": {
            "pod": v.versions.pod, "node": v.versions.node, "replica_set": v.versions.replica_set,
            "deployment": v.versions.deployment
        },
        "requested_ms": v.read.min_ts, "received_ms": v.read.max_ts,
        "valid_interval": v.valid_until_ms.map(|end| json!({"from_ms": v.read.max_ts, "until_ms": end}))
    })
}

fn pod_command(args: &[String]) -> Result<(), Box<dyn Error>> {
    let [mode, scope, cluster, namespace, uid, from, rest @ ..] = args else {
        return Err("expected MODE SCOPE CLUSTER NAMESPACE POD_UID FROM_MS [THROUGH_MS]".into());
    };
    let owner = EntityScope {
        scope: ScopeId(scope.parse()?),
        cluster: Some(cluster),
        namespace,
    };
    let query = PodQuery {
        owner,
        pod_uid: uid,
        max_bytes: BUDGET,
    };
    let start = from.parse()?;
    let end = match (mode.as_str(), rest) {
        ("--pod-at", []) => start,
        ("--pod-observations" | "--pod-changes", [last]) => last.parse()?,
        _ => return Err("expected one instant for --pod-at or two inclusive time bounds".into()),
    };
    let window = TimeRange::inclusive(start, end).map_err(|e| format!("invalid window: {e:?}"))?;
    let (_, index) = import_history(
        owner,
        &read_bounded(io::stdin().lock())?,
        BUDGET,
        Some(BUDGET),
    )
    .map_err(|e| format!("snapshot import failed: {e}"))?;
    let index = index.ok_or("missing Pod history")?;
    let failed = |e| format!("Pod query failed: {e:?}");
    match mode.as_str() {
        "--pod-at" => {
            let result = index.at(query, start).map_err(failed)?;
            let matched = result.map_or_else(|| json!("unknown"), observation);
            println!("{}", json!({"at_ms": start, "match": matched}));
        }
        "--pod-observations" => {
            for version in index.observations(query, window).map_err(failed)? {
                println!("{}", observation(version));
            }
        }
        _ => {
            for change in index.changes(query, window).map_err(failed)? {
                let kind = match change.kind {
                    ChangeKind::Attributes => "attributes",
                    ChangeKind::PodNameReused => "pod_name_reused",
                    ChangeKind::InstanceReused => "instance_reused",
                };
                println!(
                    "{}",
                    json!({
                        "kind": kind, "observed_ms": change.after.read.max_ts,
                        "skipped_snapshots": change.skipped_snapshots,
                        "before": observation(change.before), "after": observation(change.after)
                    })
                );
            }
        }
    }
    Ok(())
}

fn owners_command(args: &[String]) -> Result<(), Box<dyn Error>> {
    let [_, scope, cluster, namespace, rest @ ..] = args else {
        return Err(owners::USAGE.into());
    };
    let owner = EntityScope {
        scope: ScopeId(scope.parse()?),
        cluster: Some(cluster),
        namespace,
    };
    let query = owners::Query::parse(rest)?;
    let output = owners::report(owner, query, &read_bounded(io::stdin().lock())?, BUDGET)?;
    io::stdout().lock().write_all(&output)?;
    Ok(())
}

fn uid_history_command(args: &[String]) -> Result<(), Box<dyn Error>> {
    let [_, scope, cluster, namespace, rest @ ..] = args else {
        return Err(uid_history::USAGE.into());
    };
    let owner = EntityScope {
        scope: ScopeId(scope.parse()?),
        cluster: Some(cluster),
        namespace,
    };
    let query = uid_history::Query::parse(rest)?;
    let output = uid_history::report(owner, query, &read_bounded(io::stdin().lock())?, BUDGET)?;
    io::stdout().lock().write_all(&output)?;
    Ok(())
}

fn main() -> Result<(), Box<dyn Error>> {
    let args: Vec<_> = std::env::args().skip(1).collect();
    if args.first().map(String::as_str) == Some("--pod-owners") {
        return owners_command(&args);
    }
    if args.first().map(String::as_str) == Some("--pod-uid-history") {
        return uid_history_command(&args);
    }
    if matches!(
        args.first().map(String::as_str),
        Some("--pod-at" | "--pod-observations" | "--pod-changes")
    ) {
        return pod_command(&args);
    }
    let [scope, cluster, namespace, file, metric, instance, instant] = args.as_slice() else {
        return Err("usage: kube_entity_history SCOPE CLUSTER NAMESPACE DIRECTORY METRIC INSTANCE AT_MS < snapshots.json".into());
    };
    let owner = EntityScope {
        scope: ScopeId(scope.parse()?),
        cluster: Some(cluster),
        namespace,
    };
    let ts = instant.parse()?;
    let history = import_snapshots(owner, &read_bounded(io::stdin().lock())?, BUDGET)
        .map_err(|e| format!("snapshot import failed: {e}"))?;

    let export: Directory = serde_json::from_slice(&read_bounded(File::open(file)?)?)?;
    if !export.tablet_id.is_valid() || !export.watermark.epoch.is_nonzero() {
        return Err("invalid tablet or epoch".into());
    }
    let [start, end] = export.slots;
    let slots = SlotRange::new(start, end).map_err(|e| format!("invalid slots: {e:?}"))?;
    let mut directory = ReplicaSeriesDirectory::new(export.tablet_id, slots);
    for def in export.series {
        if def.scope_id != owner.scope {
            return Err("foreign scope in series export".into());
        }
        directory
            .apply_series_def(def)
            .map_err(|e| format!("invalid series: {e:?}"))?;
    }
    let query = EntityQuery {
        entity: Entity::Instance(instance),
        metric,
        labels: &[],
        max_bytes: BUDGET,
    };
    let window = TimeRange::inclusive(ts, ts).map_err(|e| format!("invalid instant: {e:?}"))?;
    let selection = history
        .select(
            &directory,
            owner.scope,
            export.watermark,
            None,
            window,
            query,
        )
        .map_err(|e| format!("entity selection failed: {e:?}"))?;
    if selection.ids().is_empty() {
        println!("{}", json!({"at_ms": ts, "match": "unknown"}));
    }
    for &id in selection.ids() {
        let p = selection
            .placement_at(id, ts)
            .ok_or("missing placement for selected series")?;
        println!(
            "{}",
            json!({
                "scope": p.owner.scope, "cluster": p.owner.cluster, "namespace": p.owner.namespace,
                "series_id": id, "at_ms": ts, "instance": p.instance, "pod": p.pod,
                "pod_uid": p.pod_uid, "node_uid": p.node_uid,
                "replica_set_uid": p.replica_set_uid, "deployment_uid": p.deployment_uid,
                "from_ms": p.from_ms, "until_ms": p.until_ms
            })
        );
    }
    Ok(())
}
