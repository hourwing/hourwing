// SPDX-License-Identifier: Apache-2.0
//! Exact Pod UID history from the paired LIST/WATCH indexes.

#[path = "../kube_entity_history/uid_history/intervals.rs"]
pub(super) mod intervals;

use super::import::import_watch_history;
use hourwing_tablet_contract::series::entity::EntityScope;
use hourwing_tablet_contract::ScopeId;
pub(super) use intervals::{Error, Query};

const SOURCE: &str = "watch";
const USAGE: &str = "usage: kube_entity_watch --pod-uid-history SCOPE CLUSTER \
    NAMESPACE POD_UID FROM_MS UNTIL_MS < capture.json";

pub(super) fn parse(args: &[String]) -> Result<Option<(EntityScope<'_>, Query<'_>)>, Error> {
    if args.first().map(String::as_str) != Some("--pod-uid-history") {
        return Ok(None);
    }
    let [_, scope, cluster, namespace, rest @ ..] = args else {
        return Err(Error::InvalidInput(USAGE));
    };
    let owner = parse_owner(scope, cluster, namespace)?;
    Ok(Some((owner, Query::parse(rest)?)))
}

pub(super) fn parse_owner<'a>(
    scope: &str,
    cluster: &'a str,
    namespace: &'a str,
) -> Result<EntityScope<'a>, Error> {
    let scope = scope
        .parse()
        .map_err(|_| Error::InvalidInput("invalid scope"))?;
    Ok(EntityScope {
        scope: ScopeId(scope),
        cluster: Some(cluster),
        namespace,
    })
}

pub(super) fn report(
    owner: EntityScope<'_>,
    query: Query<'_>,
    capture: &[u8],
    max_bytes: usize,
) -> Result<Vec<u8>, Error> {
    // Tracker::paths excludes contested IPs even across different ports.
    // Changed also invalidates transient collisions inside a watch batch.
    intervals::report(owner, query, capture, max_bytes, import_watch_history, None)
}
