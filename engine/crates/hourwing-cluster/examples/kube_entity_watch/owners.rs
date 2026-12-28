// SPDX-License-Identifier: Apache-2.0
//! Explicit direct-Pod IP or metrics socket ownership lookup from the paired
//! LIST/WATCH indexes, without requiring a metrics directory or known Pod UID.

#[path = "../kube_entity_history/owners/intervals.rs"]
mod intervals;

use super::import::import_watch_history;
use hourwing_tablet_contract::series::entity::{EntityError, EntityScope};
use hourwing_tablet_contract::ScopeId;
use intervals::charge;
pub(super) use intervals::{Error, Query};
use serde::Deserialize;
use std::collections::BTreeSet;
use std::mem::size_of;
use std::net::IpAddr;

const SOURCE: &str = "watch";
const USAGE: &str = "usage: kube_entity_watch --pod-owners SCOPE CLUSTER NAMESPACE \
    direct-pod POD_IP_OR_SOCKET FROM_MS UNTIL_MS < capture.json";

#[derive(Deserialize)]
struct RawSegment {
    lists: [RawList; 4],
    watch: Vec<RawBatch>,
}

#[derive(Deserialize)]
struct RawList {
    kind: String,
    items: Vec<RawObject>,
}

#[derive(Deserialize)]
struct RawBatch {
    events: Vec<RawEvent>,
}

#[derive(Deserialize)]
#[serde(tag = "type", content = "object", rename_all = "UPPERCASE")]
enum RawEvent {
    Added(RawObject),
    Modified(RawObject),
    Deleted(RawObject),
    Bookmark(serde::de::IgnoredAny),
    Error(serde::de::IgnoredAny),
}

#[derive(Deserialize)]
struct RawObject {
    #[serde(default)]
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

fn record_candidate(
    uids: &mut BTreeSet<String>,
    object: RawObject,
    target_ip: IpAddr,
    remaining: &mut usize,
) -> Result<(), Error> {
    if object.status.pod_ip == Some(target_ip) && !uids.contains(&object.metadata.uid) {
        let bytes = size_of::<String>()
            .checked_add(object.metadata.uid.len())
            .ok_or(Error::Entity(EntityError::Budget))?;
        charge(remaining, bytes)?;
        uids.insert(object.metadata.uid);
    }
    Ok(())
}

// Collect only candidate Pod UIDs that ever carried the target IP in the
// already-validated LIST/WATCH capture. Intervals, bindings, shared-IP
// exclusions and owners come solely from PodHistory below.
fn collect_candidate_uids(
    input: &[u8],
    target_ip: IpAddr,
    remaining: &mut usize,
) -> Result<BTreeSet<String>, Error> {
    let segments: Vec<RawSegment> =
        serde_json::from_slice(input).map_err(|_| Error::InvalidInput("invalid watch JSON"))?;
    let mut uids = BTreeSet::new();
    for segment in segments {
        for list in segment.lists {
            if list.kind == "PodList" {
                for object in list.items {
                    record_candidate(&mut uids, object, target_ip, remaining)?;
                }
            }
        }
        for batch in segment.watch {
            for event in batch.events {
                match event {
                    RawEvent::Added(object)
                    | RawEvent::Modified(object)
                    | RawEvent::Deleted(object)
                        if object.kind == "Pod" =>
                    {
                        record_candidate(&mut uids, object, target_ip, remaining)?;
                    }
                    RawEvent::Added(_)
                    | RawEvent::Modified(_)
                    | RawEvent::Deleted(_)
                    | RawEvent::Bookmark(_)
                    | RawEvent::Error(_) => {}
                }
            }
        }
    }
    Ok(uids)
}

pub(super) fn parse(args: &[String]) -> Result<Option<(EntityScope<'_>, Query)>, Error> {
    if args.first().map(String::as_str) != Some("--pod-owners") {
        return Ok(None);
    }
    let [_, scope, cluster, namespace, rest @ ..] = args else {
        return Err(Error::InvalidInput(USAGE));
    };
    let scope = scope
        .parse()
        .map_err(|_| Error::InvalidInput("invalid scope"))?;
    let owner = EntityScope {
        scope: ScopeId(scope),
        cluster: Some(cluster),
        namespace,
    };
    Ok(Some((owner, Query::parse(rest)?)))
}

pub(super) fn report(
    owner: EntityScope<'_>,
    query: Query,
    capture: &[u8],
    max_bytes: usize,
) -> Result<Vec<u8>, Error> {
    intervals::report(
        owner,
        query,
        capture,
        max_bytes,
        import_watch_history,
        collect_candidate_uids,
    )
}
