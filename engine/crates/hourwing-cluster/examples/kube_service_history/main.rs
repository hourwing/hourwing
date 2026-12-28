// SPDX-License-Identifier: Apache-2.0
//! Offline Service membership for a metric carrying only a TCP VIP.
//! Supply the authorized issuer independently of both trusted exports.
//! See history.rs for the continuous coverage contract and the sibling
//! kube_entity_history importer for the Pod read and binding requirements.
//!
//! From engine/:
//!
//!     d=crates/hourwing-cluster/examples/kube_service_history
//!     cargo run --offline --locked -p hourwing-cluster --example kube_service_history -- \
//!       2 east prod 10.96.0.42:80 8 42 "$d/../kube_entity_history/snapshots.json" < "$d/history.json"
//!
//! The same socket is certified for pod-a on [10,20) and pod-b on [30,40).
//! Other times are unknown. Membership includes declared, even unready,
//! endpoints. The output never attributes an individual request to a Pod.

#![forbid(unsafe_code)]
#![cfg_attr(not(test), deny(clippy::unwrap_used))]

mod history;
#[path = "../kube_entity_history/import.rs"]
pub mod pods;

use history::{Budget, Segment, ServiceHistory};
use hourwing_tablet_contract::series::entity::EntityScope;
use hourwing_tablet_contract::ScopeId;
use serde::Serialize;
use std::error::Error;
use std::fs::File;
use std::io::{self, Read, Write};
use std::net::SocketAddr;

const BYTES: usize = 8 << 20;

#[derive(Serialize)]
struct Report<'a> {
    scope: ScopeId,
    cluster: &'a str,
    namespace: &'a str,
    vip: SocketAddr,
    protocol: &'static str,
    segments: Vec<Segment<'a>>,
}

fn read(reader: impl Read, max: usize) -> Result<Vec<u8>, Box<dyn Error>> {
    let mut data = Vec::new();
    reader.take(max as u64 + 1).read_to_end(&mut data)?;
    if data.len() > max {
        return Err("capture exceeds byte budget".into());
    }
    Ok(data)
}

fn main() -> Result<(), Box<dyn Error>> {
    let args: Vec<_> = std::env::args().skip(1).collect();
    let [scope, cluster, namespace, vip, from, until, file] = args.as_slice() else {
        return Err("usage: kube_service_history SCOPE CLUSTER NAMESPACE TCP_VIP:PORT FROM_MS UNTIL_MS POD_SNAPSHOTS < history.json".into());
    };
    let owner = EntityScope {
        scope: ScopeId(scope.parse()?),
        cluster: Some(cluster),
        namespace,
    };
    let vip = vip.parse()?;
    let history =
        ServiceHistory::import(owner, &read(io::stdin().lock(), history::MAX_INPUT_BYTES)?)
            .map_err(|e| format!("Service import failed: {e:?}"))?;
    // Both indexes are built from the same validated PodPlacements. Use the
    // UID index here: a VIP-only source need not have any Pod series at all.
    let (_, index) = pods::import_history(
        owner,
        &read(File::open(file)?, pods::MAX_INPUT_BYTES)?,
        BYTES,
        Some(BYTES),
    )
    .map_err(|e| format!("Pod import failed: {e}"))?;
    let index = index.ok_or("missing Pod index")?;
    let segments = history
        .query(
            owner,
            &index,
            vip,
            from.parse()?,
            until.parse()?,
            Budget::MAX,
        )
        .map_err(|e| format!("Service lookup failed: {e:?}"))?;
    let report = Report {
        scope: owner.scope,
        cluster,
        namespace,
        vip,
        protocol: "TCP",
        segments,
    };
    // Bound serialized output too. A budget failure must never print a prefix.
    let mut buffer = vec![0; BYTES];
    let mut writer = io::Cursor::new(buffer.as_mut_slice());
    serde_json::to_writer(&mut writer, &report)?;
    writer.write_all(b"\n")?;
    let len = writer.position() as usize;
    io::stdout().lock().write_all(&buffer[..len])?;
    Ok(())
}
