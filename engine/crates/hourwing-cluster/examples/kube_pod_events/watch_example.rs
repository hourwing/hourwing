// SPDX-License-Identifier: Apache-2.0
//! Explicit offline Watch input mode for `kube_pod_events`.
//!
//! Reuses the existing synthetic LIST/WATCH capture
//! (`kube_entity_watch/capture.json`) as the built-in runnable example and
//! allows a trusted local offline host to supply a bounded local Watch
//! capture file or byte slice through `PodInput::Watch` and
//! `Capture::read_by_pod_uid`.
//!
//! File contents never expand `owner`, `source_id`, `grant`, or allowed Pod
//! UIDs, and current addresses never infer historical Pod identity. Watch
//! disconnects, re-LISTs, unconfirmed bindings, same-name replacement, late
//! deliveries, and raw `note` redaction follow the underlying `Capture` rules.

use super::events::{pod_watch, Budget, Capture, Grant, PodInput};
use super::{native_example, EVENTS, OWNER, SOURCE};
use hourwing_cluster::entity_context::{ContextError, Limit};
use hourwing_faultfs::Fs;
use hourwing_tablet_contract::series::entity::EntityScope;
use hourwing_tablet_contract::{Clock, TimeRange};
use hourwing_tablet_store::PersistentTabletPool;
use std::error::Error;
use std::fs::File;
use std::io::Read;
use std::path::Path;

pub const WATCH: &[u8] = include_bytes!("../kube_entity_watch/capture.json");

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum WatchSource<'a> {
    Embedded,
    File(&'a Path),
}

pub fn read_file(path: &Path) -> Result<Vec<u8>, Box<dyn Error>> {
    let mut bytes = Vec::new();
    File::open(path)?
        .take(pod_watch::MAX_INPUT_BYTES as u64 + 1)
        .read_to_end(&mut bytes)?;
    if bytes.len() > pod_watch::MAX_INPUT_BYTES {
        let err = ContextError::Budget(Limit::InputBytes);
        return Err(format!("capture rejected: {err:?}").into());
    }
    Ok(bytes)
}

pub fn import_bytes(watch: &[u8], native: bool) -> Result<Capture<'static>, ContextError> {
    if native {
        native_example::import_with(PodInput::Watch(watch))
    } else {
        Capture::import_watch(OWNER, SOURCE, watch, EVENTS)
    }
}

pub fn import(native: bool) -> Result<Capture<'static>, ContextError> {
    import_bytes(WATCH, native)
}

pub fn import_source(
    source: WatchSource<'_>,
    native: bool,
) -> Result<Capture<'static>, Box<dyn Error>> {
    match source {
        WatchSource::Embedded => {
            import(native).map_err(|e| format!("capture rejected: {e:?}").into())
        }
        WatchSource::File(path) => {
            let bytes = read_file(path)?;
            import_bytes(&bytes, native).map_err(|e| format!("capture rejected: {e:?}").into())
        }
    }
}

pub fn read_selected<F: Fs, C: Clock>(
    capture: &Capture<'_>,
    caller: EntityScope<'_>,
    grant: Grant<'_>,
    pool: &PersistentTabletPool<F, C>,
    pod_uid: Option<&str>,
    window: TimeRange,
    budget: Budget,
) -> Result<Vec<u8>, ContextError> {
    match pod_uid {
        Some(uid) => capture.read_by_pod_uid(caller, grant, pool, uid, window, budget),
        None => capture.read(caller, grant, pool, window, budget),
    }
}
