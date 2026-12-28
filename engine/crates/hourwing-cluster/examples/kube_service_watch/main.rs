// SPDX-License-Identifier: Apache-2.0
//! Offline, opt-in TCP ClusterIP membership. From engine/ run
//!
//!     d=crates/hourwing-cluster/examples
//!     cargo run --offline --locked -p hourwing-cluster --example kube_service_watch -- \
//!       --enable local 2 east prod 10.96.0.42:80 8 42 \
//!       "$d/kube_entity_history/snapshots.json" < "$d/kube_service_watch/capture.json"
//!
//! To summarize ready candidates over time, proven no-ready durations/longest
//! continuous intervals, undecidable readiness and coverage gaps per Service
//! UID over the same authorized capture, add `--availability`:
//!
//!     d=crates/hourwing-cluster/examples
//!     cargo run --offline --locked -p hourwing-cluster --example kube_service_watch -- \
//!       --enable --availability local 2 east prod 10.96.0.42:80 8 42 \
//!       "$d/kube_entity_history/snapshots.json" < "$d/kube_service_watch/capture.json"
//!
//! To compare two adjacent half-open windows `[FROM_MS, SPLIT_MS)` and
//! `[SPLIT_MS, UNTIL_MS)` per Service UID from a single authorized availability
//! summary, add `--compare SPLIT_MS` (with `FROM_MS < SPLIT_MS < UNTIL_MS`):
//!
//!     d=crates/hourwing-cluster/examples
//!     cargo run --offline --locked -p hourwing-cluster --example kube_service_watch -- \
//!       --enable --compare 25 local 2 east prod 10.96.0.42:80 8 42 \
//!       "$d/kube_entity_history/snapshots.json" < "$d/kube_service_watch/capture.json"
//!
//! To import the last input file as a Pod LIST/WATCH capture instead of
//! periodic snapshots (while still reading the Service watch from stdin), add
//! `--pod-watch SAMPLE_CLOCK` where the trusted host explicitly declares the
//! shared sample clock for both captures (usable with lookup, `--availability`,
//! or `--compare SPLIT_MS`):
//!
//!     d=crates/hourwing-cluster/examples
//!     cargo run --offline --locked -p hourwing-cluster --example kube_service_watch -- \
//!       --enable --pod-watch tablet-ms [--availability | --compare 25] \
//!       local 2 east prod 10.96.0.42:80 8 42 \
//!       "$d/kube_entity_watch/capture.json" < "$d/kube_service_watch/capture.json"
//!
//! A trusted local host supplies the issuer, authorized scope, common sample
//! clock (in `--pod-watch` mode) and both authenticated exports. See import.rs
//! for the clock and delivery contract, kube_entity_history for periodic Pod
//! snapshots, and kube_entity_watch for Pod LIST/WATCH and successful Binding
//! requirements. The example reports declared candidates, including unready
//! endpoints. Neither membership, readiness conditions, gaps nor address reuse
//! proves actual traffic or client-observed disconnection.

#![forbid(unsafe_code)]
#![cfg_attr(not(test), deny(clippy::unwrap_used))]

#[path = "availability.rs"]
pub mod availability;
#[path = "compare.rs"]
pub mod compare;
#[path = "import.rs"]
pub mod import;
#[path = "pod_watch.rs"]
pub mod pod_watch;
#[path = "../kube_entity_history/import.rs"]
pub mod pods;

use hourwing_tablet_contract::entity_events::PodHistory;
use hourwing_tablet_contract::series::entity::{EntityError, EntityScope};
use hourwing_tablet_contract::ScopeId;
use import::history::{Budget, Segment};
use import::{encode, import_watch, Limits, Source};
use serde::Serialize;
use std::error::Error;
use std::fs::File;
use std::io::{Read, Write};
use std::net::SocketAddr;

const INDEX_BYTES: usize = 8 << 20;
const OUTPUT_BYTES: usize = 1 << 20;

#[derive(Clone, Copy)]
pub struct Query {
    pub vip: SocketAddr,
    pub from_ms: i64,
    pub until_ms: i64,
}

#[derive(Serialize)]
struct Report<'a> {
    scope: ScopeId,
    cluster: &'a str,
    namespace: &'a str,
    vip: SocketAddr,
    protocol: &'static str,
    segments: Vec<Segment<'a>>,
}

fn load_pods(owner: EntityScope<'_>, snapshots: &[u8]) -> Result<PodHistory, EntityError> {
    let (_, index) = pods::import_history(owner, snapshots, INDEX_BYTES, Some(INDEX_BYTES))
        .map_err(|e| match e {
            pods::Error::Entity(error) => error,
            _ => EntityError::InvalidInput,
        })?;
    index.ok_or(EntityError::InvalidInput)
}

/// Build both histories under the same host-supplied scope. Return nothing
/// to the writer until the entire authorized result fits.
pub fn lookup(
    source: Source<'_>,
    watch: &[u8],
    snapshots: &[u8],
    query: Query,
    output_bytes: usize,
) -> Result<Vec<u8>, EntityError> {
    let owner = source.owner;
    let history = import_watch(source, watch, Limits::MAX)?;
    let index = load_pods(owner, snapshots)?;
    let segments = history.query(
        owner,
        &index,
        query.vip,
        query.from_ms,
        query.until_ms,
        Budget::MAX,
    )?;
    let report = Report {
        scope: owner.scope,
        cluster: owner.cluster.ok_or(EntityError::InvalidInput)?,
        namespace: owner.namespace,
        vip: query.vip,
        protocol: "TCP",
        segments,
    };
    encode(&report, output_bytes.min(OUTPUT_BYTES))
}

/// Summarize ready candidates over time, proven no-ready intervals, undecidable
/// readiness and coverage gaps per Service UID under the same authorized scope.
/// Return nothing to the writer until the entire result fits.
pub fn availability_report(
    source: Source<'_>,
    watch: &[u8],
    snapshots: &[u8],
    query: Query,
    output_bytes: usize,
) -> Result<Vec<u8>, EntityError> {
    let owner = source.owner;
    let history = import_watch(source, watch, Limits::MAX)?;
    let index = load_pods(owner, snapshots)?;
    let segments = history.query(
        owner,
        &index,
        query.vip,
        query.from_ms,
        query.until_ms,
        Budget::MAX,
    )?;
    let report = availability::summarize(owner, query, &segments, watch, Limits::MAX)?;
    encode(&report, output_bytes.min(OUTPUT_BYTES))
}

/// Compare ready candidates, proven no-ready intervals, undecidable readiness
/// and coverage gaps across `[from_ms, split_ms)` and `[split_ms, until_ms)`
/// per Service UID under the same authorized scope, built from a single
/// availability summary. Return nothing to the writer until the entire result
/// fits.
pub fn compare_report(
    source: Source<'_>,
    watch: &[u8],
    snapshots: &[u8],
    query: Query,
    split_ms: i64,
    output_bytes: usize,
) -> Result<Vec<u8>, EntityError> {
    if query.from_ms >= split_ms || split_ms >= query.until_ms {
        return Err(EntityError::InvalidInput);
    }
    let owner = source.owner;
    let history = import_watch(source, watch, Limits::MAX)?;
    let index = load_pods(owner, snapshots)?;
    let segments = history.query(
        owner,
        &index,
        query.vip,
        query.from_ms,
        query.until_ms,
        Budget::MAX,
    )?;
    let summary = availability::summarize(owner, query, &segments, watch, Limits::MAX)?;
    let report = compare::compare(&summary, split_ms)?;
    encode(&report, output_bytes.min(OUTPUT_BYTES))
}

fn read(reader: impl Read, limit: usize) -> Result<Vec<u8>, Box<dyn Error>> {
    let mut bytes = Vec::new();
    reader.take(limit as u64 + 1).read_to_end(&mut bytes)?;
    if bytes.len() > limit {
        return Err("capture exceeds byte budget".into());
    }
    Ok(bytes)
}

const USAGE: &str = "usage: kube_service_watch --enable [--pod-watch SAMPLE_CLOCK] [--availability | --compare SPLIT_MS] ISSUER SCOPE CLUSTER NAMESPACE TCP_VIP:PORT FROM_MS UNTIL_MS POD_INPUT < capture.json";

enum Mode {
    Lookup,
    Availability,
    Compare(i64),
}

enum PodSource<'a> {
    Snapshots,
    Watch { sample_clock: &'a str },
}

fn map_error(error: EntityError) -> &'static str {
    match error {
        EntityError::Budget => "offline replay exceeds budget",
        EntityError::ScopeMismatch => "issuer or scope mismatch",
        EntityError::AmbiguousHistory => "conflicting offline evidence",
        _ => "invalid or unavailable offline evidence",
    }
}

pub fn run(args: &[String], watch: impl Read, mut out: impl Write) -> Result<(), Box<dyn Error>> {
    let Some((flag, mut rest)) = args.split_first() else {
        return Err(USAGE.into());
    };
    if flag != "--enable" {
        return Err("offline replay requires --enable".into());
    }
    let mut mode = None;
    let mut pod_watch_clock = None;
    while let Some((arg, tail)) = rest.split_first() {
        match arg.as_str() {
            "--availability" => {
                if mode.is_some() {
                    return Err(USAGE.into());
                }
                mode = Some(Mode::Availability);
                rest = tail;
            }
            "--compare" => {
                if mode.is_some() {
                    return Err(USAGE.into());
                }
                let Some((split, after)) = tail.split_first() else {
                    return Err(USAGE.into());
                };
                mode = Some(Mode::Compare(split.parse()?));
                rest = after;
            }
            "--pod-watch" => {
                if pod_watch_clock.is_some() {
                    return Err(USAGE.into());
                }
                let Some((clock, after)) = tail.split_first() else {
                    return Err(USAGE.into());
                };
                if clock.starts_with("--") || !pod_watch::valid_identifier(clock) {
                    return Err(USAGE.into());
                }
                pod_watch_clock = Some(clock.as_str());
                rest = after;
            }
            flag if flag.starts_with("--") => return Err(USAGE.into()),
            _ => break,
        }
    }
    let mode = mode.unwrap_or(Mode::Lookup);
    let pod_source = match pod_watch_clock {
        Some(sample_clock) => PodSource::Watch { sample_clock },
        None => PodSource::Snapshots,
    };
    let [issuer, scope, cluster, namespace, vip, from, until, file] = rest else {
        return Err(USAGE.into());
    };
    let source = Source {
        issuer,
        owner: EntityScope {
            scope: ScopeId(scope.parse()?),
            cluster: Some(cluster),
            namespace,
        },
    };
    let query = Query {
        vip: vip.parse()?,
        from_ms: from.parse()?,
        until_ms: until.parse()?,
    };
    let split_ms = match mode {
        Mode::Compare(split) => Some(split),
        Mode::Lookup | Mode::Availability => None,
    };
    if let PodSource::Watch { sample_clock } = pod_source {
        pod_watch::check_host_and_query(source, sample_clock, query, split_ms)
            .map_err(map_error)?;
    }
    let watch = read(watch, import::MAX_INPUT_BYTES)?;
    let pod_limit = match pod_source {
        PodSource::Snapshots => pods::MAX_INPUT_BYTES,
        PodSource::Watch { .. } => pod_watch::pods::MAX_INPUT_BYTES,
    };
    let pod_bytes = read(File::open(file)?, pod_limit)?;
    let result = match pod_source {
        PodSource::Snapshots => match mode {
            Mode::Lookup => lookup(source, &watch, &pod_bytes, query, OUTPUT_BYTES),
            Mode::Availability => {
                availability_report(source, &watch, &pod_bytes, query, OUTPUT_BYTES)
            }
            Mode::Compare(split_ms) => {
                compare_report(source, &watch, &pod_bytes, query, split_ms, OUTPUT_BYTES)
            }
        },
        PodSource::Watch { sample_clock } => {
            let services = pod_watch::Export {
                source,
                sample_clock,
                bytes: &watch,
            };
            let pods = pod_watch::Export {
                source,
                sample_clock,
                bytes: &pod_bytes,
            };
            match mode {
                Mode::Lookup => pod_watch::lookup(services, pods, query, pod_watch::Limits::MAX),
                Mode::Availability => {
                    pod_watch::availability_report(services, pods, query, pod_watch::Limits::MAX)
                }
                Mode::Compare(split_ms) => pod_watch::compare_report(
                    services,
                    pods,
                    query,
                    split_ms,
                    pod_watch::Limits::MAX,
                ),
            }
        }
    };
    let bytes = result.map_err(map_error)?;
    out.write_all(&bytes)?;
    Ok(())
}

#[cfg(not(test))]
fn main() -> Result<(), Box<dyn Error>> {
    use std::io;

    let args = std::env::args_os()
        .skip(1)
        .take(14)
        .map(|arg| arg.into_string().map_err(|_| "expected UTF-8 arguments"))
        .collect::<Result<Vec<_>, _>>()?;
    run(&args, io::stdin().lock(), io::stdout().lock())
}
