// SPDX-License-Identifier: Apache-2.0
//! Offline LIST/WATCH lookups. No API client, credentials, collector,
//! history file or server feature involved.
//!
//! From engine/, query exact Pod UIDs or an attested direct Pod IP/socket
//! over [from_ms, until_ms) using only a capture and the expected owner.
//! No directory or metric is required.
//!
//!     d=crates/hourwing-cluster/examples/kube_entity_watch
//!     cargo run --offline --locked -p hourwing-cluster --example kube_entity_watch -- \
//!       --pod-uid-history 2 east prod pod-a 8 42 < "$d/capture.json"
//!     cargo run --offline --locked -p hourwing-cluster --example kube_entity_watch -- \
//!       --pod-uids-history 2 east prod pod-b,pod-a 8 42 < "$d/capture.json"
//!     cargo run --offline --locked -p hourwing-cluster --example kube_entity_watch -- \
//!       --pod-owners 2 east prod direct-pod 192.0.2.8 8 42 < "$d/capture.json"
//!
//! --pod-uids-history accepts 1 to 100 distinct comma-separated UIDs, each
//! 1 to 253 ASCII letters, digits, dots, underscores or hyphens. It emits one
//! single-UID report per line in argument order after the whole batch succeeds.
//!
//! Like kube_entity_history, these report proven direct-Pod placements and
//! explicit unknown intervals. --pod-owners requires the explicit direct-pod
//! marker (never an untrusted `instance` label). An interruption requires a
//! fresh LIST and confirmed Binding. Reusing a name or IP never extends a
//! UID's history.
//!
//! From engine/, using the synthetic capture and the snapshot example's
//! directory, query at 19 (pod-a), 24 (unknown) or 39 (pod-b):
//!
//!     d=crates/hourwing-cluster/examples
//!     cargo run --offline --locked -p hourwing-cluster --example kube_entity_watch -- \
//!       2 east prod "$d/kube_entity_history/directory.json" http_requests_total \
//!       192.0.2.8:8080 19 < "$d/kube_entity_watch/capture.json"
//!
//! Stdin is a JSON array of independent collector segments, in capture
//! order. Each contains four native LISTs, then batches of unmodified JSON
//! WatchEvents and optional confirmed Binding bodies. See import.rs for
//! required provenance, common progress bounds and supported targets.
//! The expected owner is supplied separately. The lookup above identifies
//! a visible definition only. To resolve actual exported points, run:
//!
//!     cargo run --offline --locked -p hourwing-cluster --example kube_entity_watch -- \
//!       2 east prod "$directory" http_requests_total --export pod "$raw" < "$capture"
//!
//! For the same inputs, summarize one exact Deployment UID in a required
//! half-open window of original sample timestamps [from_ms, until_ms).
//!
//!     cargo run --offline --locked -p hourwing-cluster --example kube_entity_watch -- \
//!       2 east prod "$directory" http_requests_total --summary pod "$raw" \
//!       "$deployment_uid" "$from_ms" "$until_ms" < "$capture"
//!
//! Each contributor is a (Pod UID, Node UID) pair with at least one proven
//! sample. Different series at the same millisecond count separately. First
//! and last are observed sample times. These counts cannot tell how many
//! replicas existed or how long they ran. Points in the window partition
//! into matched, other-deployment (count only) and unresolved by reason,
//! including null values (NaNOrStale). Even out-of-window input must validate.
//!
//! To compare two adjacent half-open windows [from_ms, split_ms) and
//! [split_ms, until_ms) for one exact Deployment UID in a single pass over
//! the same export, run:
//!
//!     cargo run --offline --locked -p hourwing-cluster --example kube_entity_watch -- \
//!       2 east prod "$directory" http_requests_total --compare pod "$raw" \
//!       "$deployment_uid" "$from_ms" "$split_ms" "$until_ms" < "$capture"
//!
//! The comparison reports per-window matched, other-deployment (count only),
//! and unresolved/null counts, per-node and per-Pod UID sample counts and
//! deltas, and UIDs observed in only one window. Sample counts and deltas
//! reflect observed samples only and cannot infer scaling, migration,
//! replica inventory or runtime duration.
//!
//! Supply an already authorized single-tenant /api/v1/export float JSONL
//! response for this metric. Each exported label set may appear only once
//! and must be visible at the pinned tablet directory watermark.
//! Use the same issuer's LIST/WATCH capture with confirmed Pod and Node
//! UIDs in successful Bindings. Verify provenance and clock bounds offline.
//! JSONL has no tenant or watermark proof. It cannot grant access, prove
//! completeness or distinguish two tenants with identical labels.
//!
//! Both bindings require cluster and namespace, and trust pod_uid and pod
//! for this metric. Use "pod" for ordinary scrape targets, including VIPs.
//! Choose "direct-pod" only if the issuer guarantees every instance is a
//! direct Pod IP:port. --export follows input lines (one-based) and sample
//! order, with exact at_ms and half-open [from_ms, until_ms) evidence.
//! The paired version indexes require unchanged adjacent observations.
//! In the bundled capture they prove pod-a at [16,20) and pod-b at [30,40).
//! No lookback, interpolation or assumed handoff time across the gap.

#![forbid(unsafe_code)]
#![cfg_attr(not(test), deny(clippy::unwrap_used))]

mod export;
mod import;
mod owners;
mod uid_histories;
mod uid_history;

use export::USAGE;
use hourwing_tablet_contract::series::entity::{Entity, EntityQuery, EntityScope};
use hourwing_tablet_contract::{ScopeId, TimeRange};
use import::{import_watch, MAX_INPUT_BYTES};
use serde_json::json;
use std::error::Error;
use std::fs::File;
use std::io::{self, Read, Write};

const BUDGET: usize = 8 << 20;

fn read_bounded(reader: impl Read) -> Result<Vec<u8>, Box<dyn Error>> {
    let mut bytes = Vec::new();
    reader
        .take(MAX_INPUT_BYTES as u64 + 1)
        .read_to_end(&mut bytes)?;
    if bytes.len() > MAX_INPUT_BYTES {
        return Err("input exceeds 4 MiB".into());
    }
    Ok(bytes)
}

fn main() -> Result<(), Box<dyn Error>> {
    let args: Vec<_> = std::env::args().skip(1).collect();
    if let Some((owner, query)) = owners::parse(&args)? {
        let report = owners::report(owner, query, &read_bounded(io::stdin().lock())?, BUDGET)?;
        io::stdout().lock().write_all(&report)?;
        return Ok(());
    }
    if let Some((owner, query)) = uid_history::parse(&args)? {
        let report = uid_history::report(owner, query, &read_bounded(io::stdin().lock())?, BUDGET)?;
        io::stdout().lock().write_all(&report)?;
        return Ok(());
    }
    if let Some((owner, query)) = uid_histories::parse(&args)? {
        let capture = read_bounded(io::stdin().lock())?;
        let report = uid_histories::report(owner, query, &capture, BUDGET)?;
        io::stdout().lock().write_all(&report)?;
        return Ok(());
    }
    let [scope, cluster, namespace, file, metric, mode @ ..] = args.as_slice() else {
        return Err(USAGE.into());
    };
    let owner = EntityScope {
        scope: ScopeId(scope.parse()?),
        cluster: Some(cluster),
        namespace,
    };
    if mode
        .first()
        .is_some_and(|arg| matches!(arg.as_str(), "--export" | "--summary" | "--compare"))
    {
        let (query, raw) = export::Query::parse(mode)?;
        let report = export::report(
            owner,
            metric,
            query,
            &read_bounded(File::open(file)?)?,
            &read_bounded(io::stdin().lock())?,
            &read_bounded(File::open(raw)?)?,
            BUDGET,
        )?;
        io::stdout().lock().write_all(&report)?;
        return Ok(());
    }
    let [instance, instant] = mode else {
        return Err(USAGE.into());
    };
    let ts = instant.parse()?;
    let window = TimeRange::inclusive(ts, ts).map_err(|e| format!("invalid instant: {e:?}"))?;
    let history = import_watch(owner, &read_bounded(io::stdin().lock())?, BUDGET)
        .map_err(|e| format!("watch import failed: {e}"))?;

    let (directory, watermark) = export::directory(owner.scope, &read_bounded(File::open(file)?)?)?;
    let query = EntityQuery {
        entity: Entity::Instance(instance),
        metric,
        labels: &[],
        max_bytes: BUDGET,
    };
    let selection = history
        .select(&directory, owner.scope, watermark, None, window, query)
        .map_err(|e| format!("entity selection failed: {e:?}"))?;
    if selection.ids().is_empty() {
        println!("{}", json!({"at_ms": ts, "match": "unknown"}));
    }
    for &id in selection.ids() {
        let p = selection
            .placement_at(id, ts)
            .ok_or("missing selected placement")?;
        println!(
            "{}",
            json!({
                "scope": p.owner.scope, "cluster": p.owner.cluster, "namespace": p.owner.namespace,
                "at_ms": ts, "series_id": id, "instance": p.instance, "pod": p.pod,
                "pod_uid": p.pod_uid, "node_uid": p.node_uid, "replica_set_uid": p.replica_set_uid,
                "deployment_uid": p.deployment_uid, "from_ms": p.from_ms, "until_ms": p.until_ms
            })
        );
    }
    Ok(())
}
