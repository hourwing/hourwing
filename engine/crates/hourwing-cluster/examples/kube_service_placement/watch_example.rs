// SPDX-License-Identifier: Apache-2.0
//! Explicit offline Watch example mode (`--enable --watch-example`) for
//! `kube_service_placement`.
//!
//! Replays the existing Pod and Service LIST/WATCH captures through
//! `Capture::import_watch` and `Capture::read` against a disposable local
//! `PersistentTabletPool` populated from the existing directory labels and
//! committed sample fixture. After `Capture::read` authorizes the request,
//! candidate pods are annotated per `(Service UID, Pod UID)` and effective
//! interval intersection with explicit EndpointSlice `readiness`
//! (`ready`, `unready`, or `unknown`) derived from
//! `kube_service_watch/availability.rs` over the same imported Watch history.
//!
//! The host pins one fixed issuer, scope, common sample clock and explicit
//! per-generation `(Pod UID, Node UID)` grant. Capture bytes never grant
//! access, widen allowed generations, bridge gaps, or imply VIP traffic,
//! readiness when omitted/contradictory, or node health.

use super::placement::service_watch as import;
use super::placement::watch::{Export, Limits, Source};
use super::placement::{Budget, Capture, Grant, Principal};
use super::{fixture, open, CALLER, OWNER, TABLET};
use hourwing_cluster::entity_context::{ContextError, Limit};
use hourwing_faultfs::Fs;
use hourwing_tablet_contract::{Clock, ReadWatermark, ScopeId, SeriesId, TabletId, TimeRange};
use hourwing_tablet_store::PersistentTabletPool;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};
use std::error::Error;
use std::io::{Cursor, Write};
use std::net::SocketAddr;
use std::time::{Duration, Instant};

#[derive(Clone, Copy)]
pub struct Query {
    pub vip: SocketAddr,
    pub from_ms: i64,
    pub until_ms: i64,
}

#[path = "../kube_service_watch/availability.rs"]
mod availability;

pub const ISSUER: &str = "local";
pub const SAMPLE_CLOCK: &str = "tablet-ms";
pub const SERVICE_WATCH: &[u8] = include_bytes!("../kube_service_watch/capture.json");
pub const POD_WATCH: &[u8] = include_bytes!("../kube_entity_watch/capture.json");

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum PodReadiness {
    Ready,
    Unready,
    #[default]
    Unknown,
}

#[derive(Deserialize, Serialize)]
struct Report {
    scope: ScopeId,
    cluster: String,
    namespace: String,
    tablet: TabletId,
    watermark: ReadWatermark,
    service: String,
    tcp_vip: SocketAddr,
    metric: String,
    segments: Vec<Segment>,
}

#[derive(Deserialize, Serialize)]
struct Segment {
    from_ms: i64,
    until_ms: i64,
    #[serde(flatten)]
    membership: Distribution,
}

#[derive(Deserialize, Serialize)]
#[serde(tag = "status", rename_all = "snake_case")]
enum Distribution {
    Unknown,
    KnownEmpty {
        service_uid: String,
        inferred_via: String,
    },
    Candidates {
        service_uid: String,
        inferred_via: String,
        placement_via: String,
        nodes: Vec<Node>,
    },
}

#[derive(Deserialize, Serialize)]
struct Node {
    node_uid: String,
    pods: Vec<Pod>,
}

#[derive(Deserialize, Serialize)]
struct Pod {
    pod_uid: String,
    #[serde(skip_deserializing)]
    readiness: PodReadiness,
    #[serde(flatten)]
    metric: Evidence,
}

#[derive(Deserialize, Serialize)]
#[serde(tag = "evidence", rename_all = "snake_case")]
enum Evidence {
    NoMatchingSeries,
    NoCommittedSample,
    Witnessed {
        timestamp_ms: i64,
        series_id: SeriesId,
    },
}

/// Paired Watch capture binding `Capture::import_watch` to the exact
/// authenticated Service LIST/WATCH bytes used to derive EndpointSlice
/// readiness after `Capture::read` succeeds.
pub struct WatchCapture<'a, 'data> {
    capture: Capture<'a>,
    service_watch: &'data [u8],
}

fn remaining(started: Instant, budget: Budget) -> Result<Duration, ContextError> {
    budget
        .timeout
        .min(Budget::MAX.timeout)
        .checked_sub(started.elapsed())
        .filter(|d| !d.is_zero())
        .ok_or(ContextError::Budget(Limit::Timeout))
}

fn classify_in_segment(
    segment: &availability::AvailabilitySegment<'_>,
    pod_uid: &str,
) -> PodReadiness {
    let in_ready = segment.ready_backends.iter().any(|b| b.pod_uid == pod_uid);
    let in_unready = segment
        .unready_backends
        .iter()
        .any(|b| b.pod_uid == pod_uid);
    let in_unknown = segment
        .unknown_readiness_backends
        .iter()
        .any(|b| b.pod_uid == pod_uid);
    match (in_ready, in_unready, in_unknown) {
        (true, false, false) => PodReadiness::Ready,
        (false, true, false) => PodReadiness::Unready,
        _ => PodReadiness::Unknown,
    }
}

fn pod_readiness(
    summary: &availability::Report<'_>,
    service_uid: &str,
    from_ms: i64,
    until_ms: i64,
    pod_uid: &str,
) -> PodReadiness {
    if from_ms >= until_ms {
        return PodReadiness::Unknown;
    }
    let Some(service) = summary
        .services
        .iter()
        .find(|s| s.service_uid == service_uid)
    else {
        return PodReadiness::Unknown;
    };
    let mut cursor = from_ms;
    let mut combined: Option<PodReadiness> = None;
    for segment in &service.segments {
        if segment.until_ms <= from_ms {
            continue;
        }
        if segment.from_ms >= until_ms {
            break;
        }
        let lo = from_ms.max(segment.from_ms);
        let hi = until_ms.min(segment.until_ms);
        if lo > cursor || hi <= lo {
            return PodReadiness::Unknown;
        }
        let state = classify_in_segment(segment, pod_uid);
        combined = match combined {
            None => Some(state),
            Some(prev) if prev == state => Some(prev),
            Some(_) => return PodReadiness::Unknown,
        };
        cursor = hi;
        if cursor == until_ms {
            break;
        }
    }
    if cursor != until_ms {
        return PodReadiness::Unknown;
    }
    combined.unwrap_or(PodReadiness::Unknown)
}

impl<'a, 'data> WatchCapture<'a, 'data> {
    pub fn import(
        services: Export<'a, 'data>,
        pods: Export<'_, '_>,
        limits: Limits,
    ) -> Result<Self, ContextError> {
        let capture = Capture::import_watch(services, pods, limits)?;
        Ok(Self {
            capture,
            service_watch: services.bytes,
        })
    }

    pub fn read<F: Fs, C: Clock>(
        &self,
        caller: Principal<'_>,
        grant: &Grant<'_>,
        pool: &PersistentTabletPool<F, C>,
        bounds: (i64, i64),
        budget: Budget,
    ) -> Result<Vec<u8>, ContextError> {
        let started = Instant::now();
        let raw = self
            .capture
            .read(caller, grant, pool, bounds.0, bounds.1, budget)?;
        let timeout = remaining(started, budget)?;
        let segments = self.capture.service_segments(
            grant,
            bounds.0,
            bounds.1,
            Budget { timeout, ..budget },
        )?;
        let summary = availability::summarize(
            grant.principal.owner,
            Query {
                vip: grant.tcp_vip,
                from_ms: bounds.0,
                until_ms: bounds.1,
            },
            &segments,
            self.service_watch,
            import::Limits::MAX,
        )?;
        remaining(started, budget)?;

        let mut report: Report =
            serde_json::from_slice(&raw).map_err(|_| ContextError::InvalidInput)?;
        for segment in &mut report.segments {
            if let Distribution::Candidates {
                service_uid, nodes, ..
            } = &mut segment.membership
            {
                for node in nodes {
                    for pod in &mut node.pods {
                        pod.readiness = pod_readiness(
                            &summary,
                            service_uid,
                            segment.from_ms,
                            segment.until_ms,
                            &pod.pod_uid,
                        );
                    }
                }
            }
        }

        let max_output = budget.max_output_bytes.min(Budget::MAX.max_output_bytes);
        let mut buffer = vec![0; max_output];
        let mut writer = Cursor::new(buffer.as_mut_slice());
        serde_json::to_writer(&mut writer, &report)
            .map_err(|_| ContextError::Budget(Limit::OutputBytes))?;
        writer
            .write_all(b"\n")
            .map_err(|_| ContextError::Budget(Limit::OutputBytes))?;
        let len = writer.position() as usize;
        buffer.truncate(len);
        remaining(started, budget)?;
        Ok(buffer)
    }
}

pub fn export(bytes: &[u8]) -> Export<'static, '_> {
    Export {
        source: Source {
            owner: OWNER,
            issuer: ISSUER,
        },
        sample_clock: SAMPLE_CLOCK,
        bytes,
    }
}

pub fn grant() -> Result<Grant<'static>, Box<dyn Error>> {
    Ok(Grant {
        principal: CALLER,
        tablet: TABLET,
        window: TimeRange::half_open(8, 42)?,
        service: "checkout",
        tcp_vip: "10.96.0.42:80".parse()?,
        generations: BTreeMap::from([
            ("svc-a", BTreeSet::from([("pod-a", "node-a")])),
            ("svc-b", BTreeSet::from([("pod-b", "node-a")])),
        ]),
        metric: "http_requests_total",
    })
}

pub fn import() -> Result<WatchCapture<'static, 'static>, ContextError> {
    WatchCapture::import(export(SERVICE_WATCH), export(POD_WATCH), Limits::MAX)
}

pub fn write_read<F: Fs, C: Clock>(
    capture: &WatchCapture<'_, '_>,
    caller: Principal<'_>,
    grant: &Grant<'_>,
    pool: &PersistentTabletPool<F, C>,
    bounds: (i64, i64),
    mut out: impl Write,
) -> Result<(), Box<dyn Error>> {
    let bytes = capture
        .read(caller, grant, pool, bounds, Budget::MAX)
        .map_err(|e| format!("placement rejected: {e:?}"))?;
    out.write_all(&bytes)?;
    Ok(())
}

pub fn run(from: i64, until: i64, out: impl Write) -> Result<(), Box<dyn Error>> {
    let capture = import().map_err(|e| format!("watch capture rejected: {e:?}"))?;
    let root = tempfile::tempdir()?;
    let mut pool = open(root.path())?;
    fixture(&mut pool)?;
    write_read(&capture, CALLER, &grant()?, &pool, (from, until), out)
}
