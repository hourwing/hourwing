// SPDX-License-Identifier: Apache-2.0
//! Ordered, exact Pod UID lookups against one paired LIST/WATCH import.

use super::import::import_watch_history;
use super::uid_history::{intervals, parse_owner, Error};
use hourwing_cluster::entity_context::ContextBudget;
use hourwing_tablet_contract::series::entity::{EntityError, EntityScope};

const USAGE: &str = "usage: kube_entity_watch --pod-uids-history SCOPE CLUSTER \
    NAMESPACE UID1,UID2 FROM_MS UNTIL_MS < capture.json";
pub(super) const MAX_UIDS: usize = ContextBudget::MAX.max_fanout;
const MAX_UID_BYTES: usize = 253;
const MAX_ARG_BYTES: usize = MAX_UIDS * (MAX_UID_BYTES + 1) - 1;

#[derive(Debug)]
pub(super) struct Batch<'a> {
    uids: &'a str,
    window: intervals::Window,
}

pub(super) fn parse(args: &[String]) -> Result<Option<(EntityScope<'_>, Batch<'_>)>, Error> {
    if args.first().map(String::as_str) != Some("--pod-uids-history") {
        return Ok(None);
    }
    let [_, scope, cluster, namespace, uids, from, until] = args else {
        return Err(Error::InvalidInput(USAGE));
    };
    let owner = parse_owner(scope, cluster, namespace)?;
    if uids.len() > MAX_ARG_BYTES {
        return Err(Error::Entity(EntityError::Budget));
    }
    // Match the entity timeline's exact identifier and fanout limits. The
    // small, bounded prefix check needs no extra roster or dedup allocation.
    for (i, uid) in uids.split(',').enumerate() {
        if i == MAX_UIDS {
            return Err(Error::Entity(EntityError::Budget));
        }
        if !(1..=MAX_UID_BYTES).contains(&uid.len())
            || !uid
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.'))
            || uids.split(',').take(i).any(|prior| uid == prior)
        {
            return Err(Error::InvalidInput("invalid or duplicate Pod UID"));
        }
    }
    let window = intervals::Window::parse(from, until)?;
    Ok(Some((owner, Batch { uids, window })))
}

pub(super) fn report(
    owner: EntityScope<'_>,
    batch: Batch<'_>,
    capture: &[u8],
    max_bytes: usize,
) -> Result<Vec<u8>, Error> {
    // The watch importer already excludes contested IPs across all ports.
    intervals::reports(
        owner,
        batch.uids.split(','),
        batch.window,
        capture,
        max_bytes,
        import_watch_history,
        None,
    )
}
