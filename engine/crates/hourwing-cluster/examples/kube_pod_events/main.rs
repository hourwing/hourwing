// SPDX-License-Identifier: Apache-2.0
//! From engine/:
//! cargo run --offline --locked -p hourwing-cluster --example kube_pod_events -- --enable 8 42
//! cargo run --offline --locked -p hourwing-cluster --example kube_pod_events -- --enable --native-example 8 42
//! cargo run --offline --locked -p hourwing-cluster --example kube_pod_events -- --enable --pod-uid pod-a 8 42
//! cargo run --offline --locked -p hourwing-cluster --example kube_pod_events -- --enable --pod-uids pod-b,pod-a 8 42
//! cargo run --offline --locked -p hourwing-cluster --example kube_pod_events -- --enable --watch-example --native-example --pod-uid pod-a 8 42
//! cargo run --offline --locked -p hourwing-cluster --example kube_pod_events -- --enable --watch-example --native-example --pod-uids pod-b,pod-a 8 42
//! cargo run --offline --locked -p hourwing-cluster --example kube_pod_events -- --enable --watch-file crates/hourwing-cluster/examples/kube_entity_watch/capture.json --native-example --pod-uid pod-a 8 42
//! cargo run --offline --locked -p hourwing-cluster --example kube_pod_events -- --enable --watch-file crates/hourwing-cluster/examples/kube_entity_watch/capture.json --native-example --pod-uids pod-b,pod-a 8 42
//!
//! Only synthetic, embedded captures (or an explicit bounded local Watch
//! capture file) and a disposable local tablet. The series has neither a Pod
//! UID nor a generation in its labels. Both Pods have the same name and
//! socket. A arrives late, after B has taken over.
//! `--native-example` replays built-in raw `events.k8s.io/v1` objects with
//! offset occurrence timestamps through `Capture::import_native` against the
//! chosen Pod input (snapshots by default, or Watch with `--watch-example` /
//! `--watch-file PATH`), discarding `note` text.
//! `--watch-example` reuses the embedded `kube_entity_watch/capture.json`,
//! and `--watch-file PATH` reads one bounded local offline Watch capture
//! without allowing file contents to expand the fixed owner, source, or grant.
//! In any mode `--pod-uid UID` selects one exact Pod UID and
//! `--pod-uids UID1,UID2` selects a bounded distinct set of exact Pod UIDs
//! from the fixed grant via `Capture::read_by_pod_uids` (mutually exclusive
//! with `--pod-uid`).
//! CLI bounds are half-open. All JSON *_ms ranges are inclusive. The
//! same_millisecond witness is one non-stale committed point in that bucket,
//! not an explanation for the Event or an assertion of exact simultaneity.
//! See events::Capture and watch_example for the offline host API and trusted input contract.

#![forbid(unsafe_code)]
#![cfg_attr(not(test), deny(clippy::unwrap_used))]

#[path = "events.rs"]
pub mod events;
#[path = "native_example.rs"]
pub mod native_example;
#[path = "select_uids.rs"]
pub mod select_uids;
#[path = "watch_example.rs"]
pub mod watch_example;

use events::{Budget, Capture, Grant};
use hourwing_cluster::entity_context::timeline::TimelineGrant;
use hourwing_faultfs::RealFs;
use hourwing_tablet_contract::series::entity::EntityScope;
use hourwing_tablet_contract::{
    CoverageManifest, Epoch, NodeWriteBatch, OriginSeq, SampleValue, ScopeGroupId, ScopeId,
    SeriesDef, SeriesId, SimClock, SlotId, SlotRange, SubBatchId, TabletId, TabletRegistration,
    TabletRole, TabletSeq, TabletStorageEngine, TabletWriteSubBatch, TimeRange,
};
use hourwing_tablet_store::{PersistentTabletPool, TabletPoolConfig};
use select_uids::PodSelection;
use serde::Deserialize;
use std::error::Error;
use std::io::Write;
use std::path::Path;
use std::sync::Arc;
use watch_example::WatchSource;

pub const OWNER: EntityScope<'static> = EntityScope {
    scope: ScopeId(2),
    cluster: Some("east"),
    namespace: "prod",
};
pub const SOURCE: u32 = 7;
pub const TABLET: TabletId = TabletId(1);
pub const PODS: &[u8] = include_bytes!("../kube_entity_history/snapshots.json");
pub const EVENTS: &[u8] = include_bytes!("events.json");

pub fn grant() -> Grant<'static> {
    Grant {
        source_id: SOURCE,
        timeline: TimelineGrant {
            owner: OWNER,
            tablet: TABLET,
            window: TimeRange {
                min_ts: 8,
                max_ts: 41,
            },
            metric: "http_requests_total",
            allowed_pods: &["pod-a", "pod-b"],
            allowed_nodes: &[],
        },
    }
}

// The CLI and integration tests replay samples through the normal local WAL.
// Never trust a series ID or watermark from the directory fixture.
pub type Pool = PersistentTabletPool<RealFs, SimClock>;

pub fn open(root: &Path) -> Result<Pool, Box<dyn Error>> {
    Ok(Pool::open(
        RealFs::default(),
        root,
        Arc::new(SimClock::new(1)),
        TabletPoolConfig::default(),
    )?)
}

pub fn submit(
    pool: &mut Pool,
    defs: Vec<SeriesDef>,
    rows: &[(SeriesId, i64, f64)],
) -> Result<TabletSeq, Box<dyn Error>> {
    let seq = pool
        .tablet_fence_state(TABLET)?
        .durable_seq
        .0
        .checked_add(1)
        .ok_or("sequence exhausted")?;
    let mut result = pool.submit_node_write_batch(NodeWriteBatch {
        sub_batches: vec![TabletWriteSubBatch {
            tablet_id: TABLET,
            epoch: Epoch::FIRST,
            scope_id: defs.first().map_or(OWNER.scope, |def| def.scope_id),
            sub_batch_id: SubBatchId(seq.into()),
            payload_sha256: [seq as u8; 32],
            series_defs: defs,
            samples: rows
                .iter()
                .map(|&(id, ms, value)| (id, ms, SampleValue::Float(value)))
                .collect(),
            exemplars: vec![],
        }],
    });
    Ok(result
        .results
        .pop()
        .ok_or("missing receipt")??
        .receipt
        .tablet_seq)
}

pub fn replay(pool: &mut Pool) -> Result<SeriesId, Box<dyn Error>> {
    let slots = SlotRange::new(0, 127)?;
    let group = ScopeGroupId::SHARED;
    pool.register_tablet(TabletRegistration::standard(
        group,
        TABLET,
        slots,
        Epoch::FIRST,
        TabletRole::Primary,
        CoverageManifest::new_full(group, TABLET, slots, Epoch::FIRST),
    ))?;
    #[derive(Deserialize)]
    struct Template {
        series: [SeriesDef; 1],
    }
    let Template { series: [template] } =
        serde_json::from_slice(include_bytes!("../kube_entity_history/directory.json"))?;
    let (def, _) = pool.allocate_series(
        TABLET,
        OWNER.scope,
        SlotId(1),
        template.canonical_labels,
        OriginSeq::ZERO,
    )?;
    let id = def.series_id;
    let rows = [10, 19, 20, 25, 30, 39, 40].map(|ms| (id, ms, ms as f64));
    let seq = submit(pool, vec![def], &rows)?;
    pool.advance_committed_seq(TABLET, Epoch::FIRST, seq)?;
    Ok(id)
}

const USAGE: &str = "usage: kube_pod_events --enable [--watch-example | --watch-file PATH] [--native-example] [--pod-uid UID | --pod-uids UID1,UID2] [FROM_MS UNTIL_MS]";

struct Cli<'a> {
    watch: Option<WatchSource<'a>>,
    native: bool,
    selection: PodSelection<'a>,
    window: TimeRange,
}

fn parse_args(args: &[String], default_window: TimeRange) -> Result<Cli<'_>, Box<dyn Error>> {
    let Some((first, mut rest)) = args.split_first() else {
        return Err(USAGE.into());
    };
    if first != "--enable" {
        return Err(USAGE.into());
    }
    let mut watch = None;
    let mut native = false;
    let mut selection = PodSelection::All;
    while let Some((flag, tail)) = rest.split_first() {
        match flag.as_str() {
            "--watch-example" => {
                if watch.is_some() {
                    return Err(USAGE.into());
                }
                watch = Some(WatchSource::Embedded);
                rest = tail;
            }
            "--watch-file" => {
                if watch.is_some() {
                    return Err(USAGE.into());
                }
                let Some((path, after)) = tail.split_first() else {
                    return Err(USAGE.into());
                };
                if path.is_empty() {
                    return Err(USAGE.into());
                }
                watch = Some(WatchSource::File(Path::new(path)));
                rest = after;
            }
            "--native-example" => {
                if native {
                    return Err(USAGE.into());
                }
                native = true;
                rest = tail;
            }
            "--pod-uid" => {
                if selection != PodSelection::All {
                    return Err(USAGE.into());
                }
                let Some((uid, after)) = tail.split_first() else {
                    return Err(USAGE.into());
                };
                selection = PodSelection::One(uid.as_str());
                rest = after;
            }
            "--pod-uids" => {
                if selection != PodSelection::All {
                    return Err(USAGE.into());
                }
                let Some((raw, after)) = tail.split_first() else {
                    return Err(USAGE.into());
                };
                let uids = select_uids::parse_pod_uids(raw)
                    .map_err(|e| format!("pod-uids rejected: {e:?}"))?;
                selection = PodSelection::Many(uids);
                rest = after;
            }
            arg if arg.starts_with("--") => return Err(USAGE.into()),
            _ => break,
        }
    }
    let window = match rest {
        [] => default_window,
        [from, until] => TimeRange::half_open(from.parse()?, until.parse()?)?,
        _ => return Err(USAGE.into()),
    };
    Ok(Cli {
        watch,
        native,
        selection,
        window,
    })
}

pub fn run(args: &[String], mut out: impl Write) -> Result<(), Box<dyn Error>> {
    let grant = grant();
    let cli = parse_args(args, grant.timeline.window)?;
    let capture = match cli.watch {
        Some(source) => watch_example::import_source(source, cli.native)?,
        None if cli.native => {
            native_example::import().map_err(|e| format!("capture rejected: {e:?}"))?
        }
        None => Capture::import(OWNER, SOURCE, PODS, EVENTS)
            .map_err(|e| format!("capture rejected: {e:?}"))?,
    };
    let root = tempfile::tempdir()?;
    let mut pool = open(root.path())?;
    replay(&mut pool)?;
    let result = select_uids::read(
        &capture,
        OWNER,
        grant,
        &pool,
        &cli.selection,
        cli.window,
        Budget::MAX,
    )
    .map_err(|e| format!("read rejected: {e:?}"))?;
    out.write_all(&result)?;
    Ok(())
}

#[cfg(not(test))]
fn main() -> Result<(), Box<dyn Error>> {
    let args: Vec<_> = std::env::args().skip(1).take(9).collect();
    run(&args, std::io::stdout().lock())
}
