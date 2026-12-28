// SPDX-License-Identifier: Apache-2.0
//! List proven direct-Pod owners and unknown gaps for one Pod IP or metrics
//! socket across a half-open window [from_ms, until_ms).
//!
//! Reuse the snapshot importer's issuer authorization and the real PodHistory
//! interval index (at + observations). Never scan milliseconds, extrapolate a
//! current IP backwards, or attribute an untrusted Prometheus `instance` label.

#[path = "owners/intervals.rs"]
mod intervals;

use super::import::import_history;
use hourwing_tablet_contract::series::entity::{EntityError, EntityScope};
use intervals::charge;
pub(super) use intervals::{Error, Query};
use serde::Deserialize;
use std::collections::BTreeSet;
use std::mem::size_of;
use std::net::IpAddr;

const SOURCE: &str = "snapshot";
pub(super) const USAGE: &str = "usage: kube_entity_history --pod-owners SCOPE CLUSTER NAMESPACE \
    direct-pod POD_IP_OR_SOCKET FROM_MS UNTIL_MS < snapshots.json";

#[derive(Deserialize)]
struct RawSnapshot {
    objects: Vec<RawObject>,
}

#[derive(Deserialize)]
struct RawObject {
    kind: String,
    metadata: RawMetadata,
    #[serde(default)]
    status: RawStatus,
}

#[derive(Deserialize)]
struct RawMetadata {
    uid: String,
}

#[derive(Default, Deserialize)]
struct RawStatus {
    #[serde(rename = "podIP")]
    pod_ip: Option<IpAddr>,
}

// Collect only candidate Pod UIDs that ever carried the target IP in the
// already-validated capture. Intervals, bindings and owners come solely from
// PodHistory below.
fn collect_candidate_uids(
    input: &[u8],
    target_ip: IpAddr,
    remaining: &mut usize,
) -> Result<BTreeSet<String>, Error> {
    let shots: Vec<RawSnapshot> =
        serde_json::from_slice(input).map_err(|_| Error::InvalidInput("invalid snapshot JSON"))?;
    let mut uids = BTreeSet::new();
    for shot in shots {
        for object in shot.objects {
            if object.kind == "Pod"
                && object.status.pod_ip == Some(target_ip)
                && !uids.contains(&object.metadata.uid)
            {
                let bytes = size_of::<String>()
                    .checked_add(object.metadata.uid.len())
                    .ok_or(Error::Entity(EntityError::Budget))?;
                charge(remaining, bytes)?;
                uids.insert(object.metadata.uid);
            }
        }
    }
    Ok(uids)
}

/// Build the complete JSON report (including trailing newline) in memory under
/// `max_bytes`, failing closed with no output on unauthorized scope, untrusted
/// instance, uncertified node/binding, ambiguity, or budget exhaustion.
pub(super) fn report(
    owner: EntityScope<'_>,
    query: Query,
    input: &[u8],
    max_bytes: usize,
) -> Result<Vec<u8>, Error> {
    intervals::report(
        owner,
        query,
        input,
        max_bytes,
        import_history,
        collect_candidate_uids,
    )
}
