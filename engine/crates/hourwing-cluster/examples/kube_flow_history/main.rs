// SPDX-License-Identifier: Apache-2.0
//! Offline, redacted TCP evidence. No sockets are opened. Supply trusted
//! local files and independent UID grants for callers, Services, slices and
//! backends, in that order. Use an empty argument for an empty grant.
//!
//! From engine/:
//!
//!     d=crates/hourwing-cluster/examples
//!     cargo run --offline --locked -p hourwing-cluster --example kube_flow_history -- \
//!       2 east prod export-a 10 40 pod-a,pod-b service-1 slice-1 pod-a,pod-b \
//!       "$d/kube_entity_history/snapshots.json" "$d/kube_service_history/history.json" \
//!       "$d/kube_flow_history/observations.json"
//!
//! The sibling fixture has one Pod per generation, so these are self-calls.
//! Only the registered TCP metrics endpoint is supported for Pod identity.
//! observation contains the original claims, including any contradicted UID.
//! api_membership describes declared endpoints, regardless of readiness.
//! observed_backend checks a direct observation independently, even across
//! API gaps. path describes what the combined evidence can establish at
//! that instant. No success, traffic share or route lifetime is implied.
//!
//! To summarize proven backends and unattributed observations for one explicit
//! Service UID (using the grant window or an optional half-open sub-window
//! [SUMMARY_FROM_MS, SUMMARY_UNTIL_MS) within the grant):
//!
//!     cargo run --offline --locked -p hourwing-cluster --example kube_flow_history -- \
//!       2 east prod export-a 10 40 pod-a,pod-b service-1 slice-1 pod-a,pod-b \
//!       "$d/kube_entity_history/snapshots.json" "$d/kube_service_history/history.json" \
//!       "$d/kube_flow_history/observations.json" --summary service-1
//!
//! To compare [FROM_MS, SPLIT_MS) and [SPLIT_MS, UNTIL_MS) for one Service
//! UID, supply a split strictly inside the grant. For each proven Pod UID,
//! delta_observations is after minus before. These counts cannot establish
//! request share, a traffic interruption or removal of a backend.
//!
//!     d=crates/hourwing-cluster/examples
//!     cargo run --offline --locked -p hourwing-cluster --example kube_flow_history -- \
//!       2 east prod export-a 10 40 pod-a,pod-b service-1 slice-1 pod-a,pod-b \
//!       "$d/kube_entity_history/snapshots.json" "$d/kube_service_history/history.json" \
//!       "$d/kube_flow_history/observations.json" --compare service-1 30
//!
//! To replay two offline LIST/WATCH captures instead of snapshots, pass
//! `--watch ISSUER SAMPLE_CLOCK` before the scope, grant and capture paths.
//! The host must attest one immutable issuer, scope and sample clock for all
//! three files; JSON labels cannot authenticate a capture or grant access.
//! Supports lookup, `--summary` and `--compare` with the same trailing flags:
//!
//!     d=crates/hourwing-cluster/examples
//!     cargo run --offline --locked -p hourwing-cluster --example kube_flow_history -- \
//!       --watch local tablet-clock 2 east prod export-a 8 42 \
//!       pod-a,pod-b svc-a,svc-b slice-a,slice-b pod-a,pod-b \
//!       "$d/kube_entity_watch/capture.json" "$d/kube_service_watch/capture.json" \
//!       /path/to/watch_observations.json [--summary svc-a | --compare svc-b 32]

#![forbid(unsafe_code)]
#![cfg_attr(not(test), deny(clippy::unwrap_used))]

pub mod compare;
pub mod history;
pub mod summary;
pub mod watch;

use history::{pods, services, Grant};
use hourwing_tablet_contract::series::entity::EntityScope;
use hourwing_tablet_contract::ScopeId;
use serde::Serialize;
use std::error::Error;
use std::fs::File;
use std::io::{self, Read, Write};
use summary::Mode;

const BYTES: usize = 8 << 20;

fn read(path: &str, max: usize) -> Result<Vec<u8>, Box<dyn Error>> {
    let mut input = Vec::new();
    File::open(path)?
        .take(max as u64 + 1)
        .read_to_end(&mut input)?;
    if input.len() > max {
        return Err("capture exceeds byte budget".into());
    }
    Ok(input)
}

fn roster(text: &str) -> Vec<&str> {
    if text.is_empty() {
        return Vec::new();
    }
    text.split(',').take(history::MAX_UIDS + 1).collect()
}

fn write_json(value: &impl Serialize) -> Result<(), Box<dyn Error>> {
    // No partial JSON on a failed grant, late contradiction or byte limit.
    let mut buffer = vec![0; BYTES];
    let mut writer = io::Cursor::new(buffer.as_mut_slice());
    serde_json::to_writer(&mut writer, value)?;
    writer.write_all(b"\n")?;
    let len = writer.position() as usize;
    io::stdout().lock().write_all(&buffer[..len])?;
    Ok(())
}

fn main() -> Result<(), Box<dyn Error>> {
    let args: Vec<_> = std::env::args().skip(1).collect();
    if args.first().map(String::as_str) == Some("--watch") {
        return watch::run(&args, io::stdout().lock());
    }
    let [scope, cluster, namespace, source, from, until, callers, service_uids, slices, backends, pod_file, service_file, events, mode @ ..] =
        args.as_slice()
    else {
        return Err(summary::USAGE.into());
    };
    let from_ms: i64 = from.parse()?;
    let until_ms: i64 = until.parse()?;
    let mode = Mode::parse(mode, from_ms, until_ms)?;
    let owner = EntityScope {
        scope: ScopeId(scope.parse()?),
        cluster: Some(cluster),
        namespace,
    };
    let grant = Grant {
        owner,
        source,
        from_ms,
        until_ms,
        callers: &roster(callers),
        services: &roster(service_uids),
        slices: &roster(slices),
        backends: &roster(backends),
    };
    let services =
        services::ServiceHistory::import(owner, &read(service_file, services::MAX_INPUT_BYTES)?)
            .map_err(|e| format!("Service import failed: {e:?}"))?;
    let (_, index) = pods::import_history(
        owner,
        &read(pod_file, pods::MAX_INPUT_BYTES)?,
        BYTES,
        Some(BYTES),
    )
    .map_err(|e| format!("Pod import failed: {e}"))?;
    let index = index.ok_or("missing Pod index")?;
    let event_bytes = read(events, history::MAX_INPUT_BYTES)?;
    match mode {
        Mode::Lookup => {
            let findings = history::resolve(grant, &services, &index, &event_bytes)
                .map_err(|e| format!("flow lookup failed: {e:?}"))?;
            write_json(&findings)?;
        }
        Mode::Summary(query) => {
            let report = summary::summarize(grant, query, &services, &index, &event_bytes)
                .map_err(|e| format!("flow summary failed: {e:?}"))?;
            write_json(&report)?;
        }
        Mode::Compare { query, split_ms } => {
            let report = compare::compare(grant, query, split_ms, &services, &index, &event_bytes)
                .map_err(|e| format!("flow comparison failed: {e:?}"))?;
            write_json(&report)?;
        }
    }
    Ok(())
}
