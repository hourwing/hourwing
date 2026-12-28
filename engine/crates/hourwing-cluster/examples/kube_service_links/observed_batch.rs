// SPDX-License-Identifier: Apache-2.0
//! Offline opt-in batch entry for `ServiceLinks::observed_as_of(...).resolve_batch`.
//! Reuses the paired watch captures, disposable local tablet pool and committed
//! reads with built-in source-attested TCP flow records. No external requests
//! are issued, and selectors stay scoped to each observation's original millisecond.

use super::links::watch::{Export, Limits, Source};
use super::links::{Budget, Capture, FlowGrant, Grant};
use super::{new_pool, replay_samples, Pool, LOGS, OWNER, TABLET, TRACES};
use hourwing_cluster::entity_links::Signals;
use hourwing_tablet_contract::TimeRange;
use serde::Serialize;
use std::collections::{BTreeMap, BTreeSet};
use std::error::Error;
use std::io::Write;

pub const DEFAULT_AS_OF_MS: i64 = 32;
pub const DEFAULT_KEEP_ALIVE_SECONDS: u32 = 1;

pub const SERVICE_WATCH: &[u8] = include_bytes!("../kube_service_watch/capture.json");
pub const POD_WATCH: &[u8] = include_bytes!("../kube_entity_watch/capture.json");

pub const FLOW_GRANT: FlowGrant<'static> = FlowGrant {
    owner: OWNER,
    source: "export-a",
    from_ms: 8,
    until_ms: 1100,
    callers: &["pod-a", "pod-b"],
    services: &["svc-a", "svc-b"],
    slices: &["slice-a", "slice-b"],
    backends: &["pod-a", "pod-b"],
};

const OBS_SVC_A_16: &[u8] = br#"[{"scope":2,"cluster":"east","namespace":"prod","source":"export-a","event_id":"obs-svc-a-16","at_ms":16,"protocol":"TCP","caller":{"pod_uid":"pod-a","instance":"192.0.2.8:8080"},"service":{"vip":"10.96.0.42:80","service_uid":"svc-a"},"backend":{"pod_uid":"pod-a","instance":"192.0.2.8:8080"}}]"#;
const OBS_SVC_A_16_REPLAY: &[u8] = br#"[ { "scope": 2, "cluster": "east", "namespace": "prod", "source": "export-a", "event_id": "obs-svc-a-16", "at_ms": 16, "protocol": "TCP", "caller": { "pod_uid": "pod-a", "instance": "192.0.2.8:8080" }, "service": { "vip": "10.96.0.42:80", "service_uid": "svc-a" }, "backend": { "pod_uid": "pod-a", "instance": "192.0.2.8:8080" } } ]"#;
const OBS_SVC_B_30: &[u8] = br#"[{"scope":2,"cluster":"east","namespace":"prod","source":"export-a","event_id":"obs-svc-b-30","at_ms":30,"protocol":"TCP","caller":{"pod_uid":"pod-b","instance":"192.0.2.8:8080"},"service":{"vip":"10.96.0.42:80","service_uid":"svc-b"},"backend":{"pod_uid":"pod-b","instance":"192.0.2.8:8080"}}]"#;

/// Built-in source-attested records: an earlier observation with a replayed
/// duplicate (indices 0 and 1) followed by a newer generation's observation
/// (index 2). Deduplication attaches index 1 to the first entry without
/// refreshing its event clock, and `--revoke-last` revokes index 2's grant.
pub const OBSERVATIONS: [&[u8]; 3] = [OBS_SVC_A_16, OBS_SVC_A_16_REPLAY, OBS_SVC_B_30];

pub fn export(bytes: &[u8]) -> Export<'static, '_> {
    Export {
        source: Source {
            owner: OWNER,
            issuer: "local",
        },
        sample_clock: "tablet-clock",
        bytes,
    }
}

pub fn watch_grant(revoke_last: bool) -> Result<Grant<'static>, Box<dyn Error>> {
    let mut generations = BTreeMap::from([("svc-a", BTreeSet::from(["pod-a"]))]);
    if !revoke_last {
        generations.insert("svc-b", BTreeSet::from(["pod-b"]));
    }
    Ok(Grant {
        owner: OWNER,
        tablet: TABLET,
        window: TimeRange::half_open(8, 1100)?,
        service: "checkout",
        tcp_vip: "10.96.0.42:80".parse()?,
        generations,
        metric: "http_requests_total",
    })
}

/// Replay committed points across both Pod generations, including certified
/// non-observed instants (19, 32) and gap boundaries (20, 40), so selectors
/// prove they stay restricted to the original observation milliseconds (16, 30).
pub fn replay_observed(pool: &mut Pool) -> Result<(), Box<dyn Error>> {
    replay_samples(pool, &[10, 16, 19, 20, 30, 32, 39, 40])
}

const USAGE: &str = "usage: kube_service_links --enable --observed-batch [AS_OF_MS KEEP_ALIVE_SECONDS] [--revoke-last]";

pub(super) struct ObservedArgs {
    pub(super) as_of_ms: i64,
    pub(super) keep_alive_seconds: u32,
    pub(super) revoke_last: bool,
}

pub(super) fn parse_args(args: &[String], usage: &str) -> Result<ObservedArgs, Box<dyn Error>> {
    let (as_of_ms, keep_alive_seconds, revoke_last) = match args {
        [] => (DEFAULT_AS_OF_MS, DEFAULT_KEEP_ALIVE_SECONDS, false),
        [flag] if flag == "--revoke-last" => (DEFAULT_AS_OF_MS, DEFAULT_KEEP_ALIVE_SECONDS, true),
        [as_of, ttl] => (as_of.parse()?, ttl.parse()?, false),
        [as_of, ttl, flag] if flag == "--revoke-last" => (as_of.parse()?, ttl.parse()?, true),
        _ => return Err(usage.into()),
    };
    Ok(ObservedArgs {
        as_of_ms,
        keep_alive_seconds,
        revoke_last,
    })
}

pub(super) fn import_watch_capture() -> Result<Capture<'static>, Box<dyn Error>> {
    let capture = Capture::import_watch(export(SERVICE_WATCH), export(POD_WATCH), Limits::MAX)
        .map_err(|e| format!("watch capture rejected: {e:?}"))?;
    Ok(capture)
}

pub(super) fn open_observed_pool() -> Result<(tempfile::TempDir, Pool), Box<dyn Error>> {
    let root = tempfile::tempdir()?;
    let mut pool = new_pool(root.path())?;
    replay_observed(&mut pool)?;
    Ok((root, pool))
}

pub(super) fn write_json(
    value: &impl Serialize,
    mut out: impl Write,
) -> Result<(), Box<dyn Error>> {
    let mut encoded = serde_json::to_vec(value)?;
    encoded.push(b'\n');
    out.write_all(&encoded)?;
    Ok(())
}

pub fn run(args: &[String], out: impl Write) -> Result<(), Box<dyn Error>> {
    let parsed = parse_args(args, USAGE)?;
    let capture = import_watch_capture()?;
    let links = capture
        .register(&[LOGS, TRACES])
        .map_err(|e| format!("registration rejected: {e:?}"))?;
    let (_root, pool) = open_observed_pool()?;
    let batch = links
        .observed_as_of(parsed.as_of_ms, parsed.keep_alive_seconds)
        .resolve_batch(
            &watch_grant(parsed.revoke_last)?,
            FLOW_GRANT,
            &pool,
            &OBSERVATIONS,
            Signals::Both,
            Budget::MAX,
        )
        .map_err(|e| format!("observed batch planning failed: {e:?}"))?;
    write_json(&batch, out)
}
