// SPDX-License-Identifier: Apache-2.0
//! From engine/ run:
//! cargo run --offline --locked -p hourwing-cluster --example kube_service_links -- --enable 8 42
//!
//! For the offline source-attested batch entry (`observed_as_of(...).resolve_batch`):
//! cargo run --offline --locked -p hourwing-cluster --example kube_service_links -- --enable --observed-batch
//! Optionally pass `AS_OF_MS KEEP_ALIVE_SECONDS` and/or `--revoke-last` to
//! inspect expiry boundaries or fail-closed last-entry revocation.
//!
//! For the offline stdin observation-array entry (`observed_as_of(...).resolve_capture`):
//! cargo run --offline --locked -p hourwing-cluster --example kube_service_links -- \
//!   --enable --observed-capture < crates/hourwing-cluster/examples/kube_service_links/observations.json
//! Optionally pass `AS_OF_MS KEEP_ALIVE_SECONDS` and/or `--revoke-last`.
//!
//! Uses only the adjacent captures and a disposable local tablet. The same
//! series spans two Pod UIDs. Points at 20 and 40 are outside the certified
//! half-open lifetimes. The printed selectors use inclusive milliseconds.
//! A host with an existing pool only needs links::Capture and its own grant.

#![forbid(unsafe_code)]
#![cfg_attr(not(test), deny(clippy::unwrap_used))]

#[path = "links.rs"]
pub mod links;
#[path = "observed_batch.rs"]
pub mod observed_batch;
#[path = "observed_capture.rs"]
pub mod observed_capture;

use hourwing_cluster::entity_links::{DataLinkBinding, Severity, Signals};
use hourwing_faultfs::RealFs;
use hourwing_tablet_contract::series::entity::EntityScope;
use hourwing_tablet_contract::{
    CoverageManifest, Epoch, NodeWriteBatch, OriginSeq, SampleValue, ScopeGroupId, ScopeId,
    SeriesDef, SeriesId, SimClock, SlotId, SlotRange, SubBatchId, TabletId, TabletRegistration,
    TabletRole, TabletSeq, TabletStorageEngine, TabletWriteSubBatch, TimeRange,
};
use hourwing_tablet_store::{PersistentTabletPool, TabletPoolConfig};
use links::{Budget, Capture, Grant};
use serde::Deserialize;
use std::collections::{BTreeMap, BTreeSet};
use std::error::Error;
use std::io::{Read, Write};
use std::path::Path;
use std::sync::Arc;

pub const OWNER: EntityScope<'static> = EntityScope {
    scope: ScopeId(2),
    cluster: Some("east"),
    namespace: "prod",
};
pub const TABLET: TabletId = TabletId(1);
pub const SERVICES: &[u8] = include_bytes!("../kube_service_history/history.json");
pub const PODS: &[u8] = include_bytes!("../kube_entity_history/snapshots.json");
pub const LOGS: DataLinkBinding = DataLinkBinding::Logs {
    source_id: 3,
    severity_min: Severity::Warn,
    limit: 50,
};
pub const TRACES: DataLinkBinding = DataLinkBinding::Traces {
    source_id: 7,
    error_only: true,
    limit: 20,
};

pub fn grant() -> Result<Grant<'static>, Box<dyn Error>> {
    Ok(Grant {
        owner: OWNER,
        tablet: TABLET,
        window: TimeRange::half_open(8, 42)?,
        service: "checkout",
        tcp_vip: "10.96.0.42:80".parse()?,
        generations: BTreeMap::from([("service-1", BTreeSet::from(["pod-a", "pod-b"]))]),
        metric: "http_requests_total",
    })
}

// Shared with the integration tests. All writes are fixture setup only.
pub type Pool = PersistentTabletPool<RealFs, SimClock>;

pub fn new_pool(root: &Path) -> Result<Pool, Box<dyn Error>> {
    let mut pool = Pool::open(
        RealFs::default(),
        root,
        Arc::new(SimClock::new(1)),
        TabletPoolConfig::default(),
    )?;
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
    Ok(pool)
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
                .map(|&(id, ms, v)| (id, ms, SampleValue::Float(v)))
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

// Use only the original labels. The directory export cannot supply a
// committed watermark or a series ID for this fresh tablet.
pub fn replay_samples(pool: &mut Pool, timestamps: &[i64]) -> Result<(), Box<dyn Error>> {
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
    let rows: Vec<_> = timestamps
        .iter()
        .map(|&ms| (def.series_id, ms, ms as f64))
        .collect();
    let seq = submit(pool, vec![def], &rows)?;
    pool.advance_committed_seq(TABLET, Epoch::FIRST, seq)?;
    Ok(())
}

fn replay(pool: &mut Pool) -> Result<(), Box<dyn Error>> {
    replay_samples(pool, &[10, 19, 20, 30, 39, 40])
}

pub fn run_with_input(
    args: &[String],
    input: impl Read,
    mut out: impl Write,
) -> Result<(), Box<dyn Error>> {
    let (from, until) = match args {
        [enable, mode, rest @ ..] if enable == "--enable" && mode == "--observed-batch" => {
            return observed_batch::run(rest, out);
        }
        [enable, mode, rest @ ..] if enable == "--enable" && mode == "--observed-capture" => {
            return observed_capture::run(rest, input, out);
        }
        [enable] if enable == "--enable" => (8, 42),
        [enable, from, until] if enable == "--enable" => (from.parse()?, until.parse()?),
        _ => {
            return Err(
                "enable with kube_service_links --enable [FROM_MS UNTIL_MS | --observed-batch [AS_OF_MS KEEP_ALIVE_SECONDS] [--revoke-last] | --observed-capture [AS_OF_MS KEEP_ALIVE_SECONDS] [--revoke-last]]"
                    .into(),
            );
        }
    };
    let capture =
        Capture::import(OWNER, SERVICES, PODS).map_err(|e| format!("capture rejected: {e:?}"))?;
    let links = capture
        .register(&[LOGS, TRACES])
        .map_err(|e| format!("registration rejected: {e:?}"))?;
    let root = tempfile::tempdir()?;
    let mut pool = new_pool(root.path())?;
    replay(&mut pool)?;
    let plan = links
        .resolve(&grant()?, &pool, from, until, Signals::Both, Budget::MAX)
        .map_err(|e| format!("planning failed: {e:?}"))?;
    serde_json::to_writer(&mut out, &plan)?;
    out.write_all(b"\n")?;
    Ok(())
}

#[cfg(test)]
pub fn run(args: &[String], out: impl Write) -> Result<(), Box<dyn Error>> {
    run_with_input(args, std::io::empty(), out)
}

#[cfg(not(test))]
fn main() -> Result<(), Box<dyn Error>> {
    let args: Vec<_> = std::env::args().skip(1).take(6).collect();
    run_with_input(&args, std::io::stdin().lock(), std::io::stdout().lock())
}
