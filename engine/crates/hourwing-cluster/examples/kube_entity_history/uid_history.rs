// SPDX-License-Identifier: Apache-2.0
//! List proven direct-Pod addresses, nodes and valid intervals alongside
//! explicit unknown gaps for one exact Pod UID across a half-open window
//! [from_ms, until_ms).
//!
//! Reuse the snapshot importer's issuer authorization and the real PodHistory
//! interval index (at + observations). Never scan milliseconds, extrapolate a
//! current IP backwards, fall back to a Pod name or IP lookup, double-count
//! coverage across multiple addresses, or expose other UIDs' details.

#[path = "uid_history/intervals.rs"]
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
pub(super) const USAGE: &str = "usage: kube_entity_history --pod-uid-history SCOPE CLUSTER \
    NAMESPACE POD_UID FROM_MS UNTIL_MS < snapshots.json";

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

// Collect only other Pod UIDs that ever carried one of the target UID's
// witnessed IPs in the already-validated capture, so concurrent same-IP
// collisions across distinct ports fail closed without leaking peer details.
fn collect_peer_uids(
    input: &[u8],
    target_uid: &str,
    target_ips: &BTreeSet<IpAddr>,
    remaining: &mut usize,
) -> Result<BTreeSet<String>, Error> {
    let shots: Vec<RawSnapshot> =
        serde_json::from_slice(input).map_err(|_| Error::InvalidInput("invalid snapshot JSON"))?;
    let mut uids = BTreeSet::new();
    for shot in shots {
        for object in shot.objects {
            if object.kind == "Pod"
                && object.metadata.uid != target_uid
                && object
                    .status
                    .pod_ip
                    .is_some_and(|ip| target_ips.contains(&ip))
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

pub(super) fn report(
    owner: EntityScope<'_>,
    query: Query<'_>,
    input: &[u8],
    max_bytes: usize,
) -> Result<Vec<u8>, Error> {
    intervals::report(
        owner,
        query,
        input,
        max_bytes,
        import_history,
        Some(collect_peer_uids),
    )
}
