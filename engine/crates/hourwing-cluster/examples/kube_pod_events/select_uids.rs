// SPDX-License-Identifier: Apache-2.0
//! Explicit bounded multi-UID selection (`--pod-uids UID1,UID2`) for
//! `kube_pod_events`, wired directly to `Capture::read_by_pod_uids`.
//!
//! Parsing enforces hard byte and fanout limits, rejects empty items,
//! invalid identifier characters, and duplicates, and never expands the
//! host's fixed `Grant`. Single-UID and full-window modes keep delegating
//! through `watch_example::read_selected`, while multi-UID selection goes
//! straight to one shared `Capture::read_by_pod_uids` call.

use super::events::{Budget, Capture, Grant, MAX_POD_UIDS};
use super::watch_example;
use hourwing_cluster::entity_context::{ContextError, Limit};
use hourwing_faultfs::Fs;
use hourwing_tablet_contract::series::entity::EntityScope;
use hourwing_tablet_contract::{Clock, TimeRange};
use hourwing_tablet_store::PersistentTabletPool;

/// Maximum length of a single Pod UID identifier (matches `events.rs`).
pub const MAX_UID_LEN: usize = 253;

/// Hard byte cap on a raw `--pod-uids` argument before splitting
/// (`MAX_POD_UIDS` max-length identifiers plus separating commas).
pub const MAX_ARG_BYTES: usize = MAX_POD_UIDS * MAX_UID_LEN + MAX_POD_UIDS.saturating_sub(1);

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum PodSelection<'a> {
    All,
    One(&'a str),
    Many(Vec<&'a str>),
}

fn is_valid_uid(s: &str) -> bool {
    (1..=MAX_UID_LEN).contains(&s.len())
        && s.bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.'))
}

/// Parse a bounded comma-separated list of distinct Pod UIDs for `--pod-uids`.
///
/// Preserves input order without deduplicating or sorting, and never adds
/// authorization: callers must still enforce the host's fixed `Grant` in
/// `Capture::read_by_pod_uids`.
pub fn parse_pod_uids(raw: &str) -> Result<Vec<&str>, ContextError> {
    if raw.len() > MAX_ARG_BYTES {
        return Err(ContextError::Budget(Limit::InputBytes));
    }
    let mut uids = Vec::new();
    for uid in raw.split(',') {
        if uids.len() == MAX_POD_UIDS {
            return Err(ContextError::Budget(Limit::Fanout));
        }
        uids.push(uid);
    }
    if uids
        .iter()
        .enumerate()
        .any(|(i, uid)| !is_valid_uid(uid) || uids[..i].contains(uid))
    {
        return Err(ContextError::InvalidInput);
    }
    Ok(uids)
}

/// Dispatch one authorized read against `capture` without CLI-side filtering
/// or per-UID looping.
pub fn read<F: Fs, C: Clock>(
    capture: &Capture<'_>,
    caller: EntityScope<'_>,
    grant: Grant<'_>,
    pool: &PersistentTabletPool<F, C>,
    selection: &PodSelection<'_>,
    window: TimeRange,
    budget: Budget,
) -> Result<Vec<u8>, ContextError> {
    match selection {
        PodSelection::All => {
            watch_example::read_selected(capture, caller, grant, pool, None, window, budget)
        }
        PodSelection::One(uid) => {
            watch_example::read_selected(capture, caller, grant, pool, Some(*uid), window, budget)
        }
        PodSelection::Many(uids) => {
            capture.read_by_pod_uids(caller, grant, pool, uids, window, budget)
        }
    }
}
