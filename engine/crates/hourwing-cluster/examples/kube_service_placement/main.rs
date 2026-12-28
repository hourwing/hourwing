// SPDX-License-Identifier: Apache-2.0
//! From engine/ run
//! cargo run --offline --locked -p hourwing-cluster --example kube_service_placement -- --enable 8 42
//! cargo run --offline --locked -p hourwing-cluster --example kube_service_placement -- --enable --watch-example 8 42
//!
//! The CLI uses the existing offline exports and a disposable tablet only.
//! Try [19,31) to see one reused name, IP and series across a coverage gap.
//! `--watch-example` replays the existing Pod and Service LIST/WATCH captures
//! via `placement::Capture::import_watch` and `read` under a fixed host grant
//! and common sample clock, separating unready candidates, watch disconnects
//! and relists, same-IP generations, slice-change gaps and known-empty
//! intervals without bridging gaps, and annotating each authorized candidate
//! with explicit EndpointSlice readiness (`ready`, `unready`, or `unknown`)
//! via `kube_service_watch/availability.rs`. Snapshot output is unchanged.
//! A host calls placement::Capture::read on its immutable local pool. Only
//! candidate placements are reported, including unready endpoints. Nothing
//! here measures VIP traffic, node health, redundancy or success rates.

#![forbid(unsafe_code)]
#![cfg_attr(not(test), deny(clippy::unwrap_used))]

#[path = "placement.rs"]
pub mod placement;
#[path = "watch_example.rs"]
pub mod watch_example;

use hourwing_faultfs::RealFs;
use hourwing_tablet_contract::series::entity::EntityScope;
use hourwing_tablet_contract::{
    CoverageManifest, Epoch, NodeWriteBatch, OriginSeq, SampleValue, ScopeGroupId, ScopeId,
    SeriesDef, SeriesId, SimClock, SlotId, SlotRange, SubBatchId, TabletId, TabletRegistration,
    TabletRole, TabletSeq, TabletStorageEngine, TabletWriteSubBatch, TimeRange,
};
use hourwing_tablet_store::{PersistentTabletPool, TabletPoolConfig};
use placement::{Budget, Capture, Grant, Principal};
use serde::Deserialize;
use std::collections::{BTreeMap, BTreeSet};
use std::error::Error;
use std::io::Write;
use std::path::Path;
use std::sync::Arc;

pub const OWNER: EntityScope<'static> = EntityScope {
    scope: ScopeId(2),
    cluster: Some("east"),
    namespace: "prod",
};
pub const CALLER: Principal<'static> = Principal {
    subject: "checkout-reader",
    owner: OWNER,
};
pub const TABLET: TabletId = TabletId(1);
pub const SERVICES: &[u8] = include_bytes!("../kube_service_history/history.json");
pub const PODS: &[u8] = include_bytes!("../kube_entity_history/snapshots.json");

pub fn grant() -> Result<Grant<'static>, Box<dyn Error>> {
    Ok(Grant {
        principal: CALLER,
        tablet: TABLET,
        window: TimeRange::half_open(8, 42)?,
        service: "checkout",
        tcp_vip: "10.96.0.42:80".parse()?,
        generations: BTreeMap::from([(
            "service-1",
            BTreeSet::from([("pod-a", "node-a"), ("pod-b", "node-b")]),
        )]),
        metric: "http_requests_total",
    })
}

// Synthetic fixture shared with the regression tests. No external paths,
// IDs or writes are accepted by the CLI. Only reuse the directory's labels.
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
    let mut outcome = pool.submit_node_write_batch(NodeWriteBatch {
        sub_batches: vec![TabletWriteSubBatch {
            tablet_id: TABLET,
            epoch: Epoch::FIRST,
            scope_id: defs.first().map_or(OWNER.scope, |d| d.scope_id),
            sub_batch_id: SubBatchId(seq.into()),
            payload_sha256: [seq as u8; 32],
            series_defs: defs,
            samples: rows
                .iter()
                .map(|&(id, ms, v)| (id, ms, SampleValue::Float(v)))
                .collect(),
            exemplars: vec![],
        }],
    });
    Ok(outcome
        .results
        .pop()
        .ok_or("missing receipt")??
        .receipt
        .tablet_seq)
}

pub fn fixture(pool: &mut Pool) -> Result<SeriesId, Box<dyn Error>> {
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
    let rows = [10, 19, 20, 30, 39, 40].map(|ms| (id, ms, ms as f64));
    let seq = submit(pool, vec![def], &rows)?;
    pool.advance_committed_seq(TABLET, Epoch::FIRST, seq)?;
    Ok(id)
}

const USAGE: &str = "usage: kube_service_placement --enable [--watch-example] [FROM_MS UNTIL_MS]";

pub fn run(args: &[String], mut out: impl Write) -> Result<(), Box<dyn Error>> {
    let (watch_mode, from, until) = match args {
        [flag] if flag == "--enable" => (false, 8, 42),
        [flag, mode] if flag == "--enable" && mode == "--watch-example" => (true, 8, 42),
        [flag, mode, from, until] if flag == "--enable" && mode == "--watch-example" => {
            (true, from.parse()?, until.parse()?)
        }
        [flag, from, until] if flag == "--enable" && !from.starts_with("--") => {
            (false, from.parse()?, until.parse()?)
        }
        _ => return Err(USAGE.into()),
    };
    if watch_mode {
        return watch_example::run(from, until, out);
    }
    let capture =
        Capture::import(OWNER, SERVICES, PODS).map_err(|e| format!("capture rejected: {e:?}"))?;
    let root = tempfile::tempdir()?;
    let mut pool = open(root.path())?;
    fixture(&mut pool)?;
    let bytes = capture
        .read(CALLER, &grant()?, &pool, from, until, Budget::MAX)
        .map_err(|e| format!("placement rejected: {e:?}"))?;
    out.write_all(&bytes)?;
    Ok(())
}

#[cfg(not(test))]
fn main() -> Result<(), Box<dyn Error>> {
    let args = std::env::args_os()
        .skip(1)
        .take(5)
        .map(|arg| arg.into_string().map_err(|_| "expected UTF-8 arguments"))
        .collect::<Result<Vec<_>, _>>()?;
    run(&args, std::io::stdout().lock())
}
