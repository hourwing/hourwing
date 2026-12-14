// SPDX-License-Identifier: Apache-2.0
//! cargo run --release -p hourwing-tablet-store --example small_parts -- --rounds 300 --scopes 4 --series 4
//! One visit per simulated 15 s scrape. JSON Lines on stdout. Each run owns a fresh tempdir.

use hourwing_faultfs::RealFs;
use hourwing_tablet_contract::{
    CanonicalLabel, CommittedReadView, CoverageManifest, Epoch, NodeWriteBatch, OriginSeq,
    ReadWatermark, SampleValue, ScopeGroupId, ScopeId, SimClock, SlotId, SlotRange, SubBatchId,
    TabletId, TabletRegistration, TabletRole, TabletSeq, TabletStorageEngine, TabletWriteSubBatch,
};
use hourwing_tablet_store::{
    l1_part_filename, plan_next_compaction, OnlineMaintenance, OnlineMaintenanceStep,
    PersistentTabletPool, TabletPoolConfig,
};
use parking_lot::Mutex;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::{collections::BTreeMap, fs, path::Path, sync::Arc};

type Pool = PersistentTabletPool<RealFs, SimClock>;
type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;
const TABLET: TabletId = TabletId(1);
const EPOCH: Epoch = Epoch(1);
const PERIOD_MS: i64 = 15_000;

#[derive(Default)]
struct Usage {
    files: usize,
    bytes: u64,
    blocks: u64,
}

impl Usage {
    fn add(&mut self, meta: &fs::Metadata) {
        self.files += 1;
        self.bytes += meta.len();
        #[cfg(unix)]
        {
            use std::os::unix::fs::MetadataExt;
            self.blocks += meta.blocks();
        }
    }

    fn json(&self) -> Value {
        let blocks = cfg!(unix).then_some(self.blocks);
        json!({
            "files": self.files, "logical_bytes": self.bytes,
            "blocks_512": blocks, "allocated_bytes": blocks.map(|n| n * 512)
        })
    }
}

// Count live parts by scope separately from physical files, including possible orphans.
fn snapshot(pool: &Pool, root: &Path, scopes: usize) -> Result<Value> {
    let mut live = BTreeMap::new();
    for part in pool.l1_parts(TABLET)? {
        live.insert(l1_part_filename(part.part_id), part.scope_id.0);
    }
    let mut by_scope: BTreeMap<_, _> = (2..2 + scopes as u32)
        .map(|id| (id, Usage::default()))
        .collect();
    let mut store = Usage::default();
    let mut l1 = Usage::default();
    for entry in fs::read_dir(root)? {
        let entry = entry?;
        let meta = entry.metadata()?;
        if !meta.is_file() {
            continue;
        }
        store.add(&meta);
        let name = entry.file_name();
        let name = name.to_string_lossy();
        if name.starts_with("l1-") && name.ends_with(".part") {
            l1.add(&meta);
            if let Some(scope) = live.remove(&*name) {
                let usage = by_scope.get_mut(&scope).ok_or("unexpected scope")?;
                usage.add(&meta);
            }
        }
    }
    assert!(live.is_empty(), "missing live L1+ files: {live:?}");
    let per_scope: BTreeMap<_, _> = by_scope.iter().map(|(id, u)| (*id, u.json())).collect();
    Ok(json!({
        "store": store.json(), "l1_on_disk": l1.json(),
        "l1_live_by_scope": per_scope, "l0_live": pool.l0_part_ids(TABLET)?.len()
    }))
}

fn value(round: usize, scope: ScopeId, index: usize) -> SampleValue {
    SampleValue::Float((round * 10_000 + scope.0 as usize * 100 + index) as f64)
}

fn main() -> Result<()> {
    let (mut rounds, mut scopes, mut series) = (300usize, 4usize, 4usize);
    let mut args = std::env::args().skip(1);
    while let Some(flag) = args.next() {
        let (target, max) = match flag.as_str() {
            "--rounds" => (&mut rounds, 2000),
            "--scopes" => (&mut scopes, 16),
            "--series" => (&mut series, 32),
            _ => return Err("usage: small_parts [--rounds N] [--scopes N] [--series N]".into()),
        };
        *target = args.next().ok_or("missing count")?.parse()?;
        if *target == 0 || *target > max {
            return Err(format!("{flag} must be in 1..={max}").into());
        }
    }
    let dir = tempfile::tempdir()?;
    let clock = Arc::new(SimClock::default());
    let config = TabletPoolConfig {
        max_wal_segment_bytes: 32 * 1024 * 1024,
        ..Default::default()
    };
    let mut pool = Pool::open(RealFs::default(), dir.path(), clock.clone(), config)?;
    pool.enable_catalog_v2();
    let slots = SlotRange::new(0, 63)?;
    let group = ScopeGroupId::SHARED;
    pool.register_tablet(TabletRegistration::standard(
        group,
        TABLET,
        slots,
        EPOCH,
        TabletRole::Primary,
        CoverageManifest::new_full(group, TABLET, slots, EPOCH),
    ))?;
    let mut defs = BTreeMap::new();
    for scope in (2..2 + scopes as u32).map(ScopeId) {
        let mut batch = Vec::new();
        for i in 0..series {
            let labels = vec![CanonicalLabel::new("__name__", format!("small_{i}"))?];
            let (def, _) =
                pool.allocate_series(TABLET, scope, SlotId(i as u16), labels, OriginSeq::ZERO)?;
            batch.push(def);
        }
        defs.insert(scope, batch);
    }

    let disk = Mutex::new(pool);
    let mut worker = OnlineMaintenance::default();
    let mut totals = OnlineMaintenanceStep::default();
    let mut seq = TabletSeq::ZERO;
    // Each split consumes at least one L0 and creates at most one part per scope.
    // Each merge retires at least one part. Allow a final idle visit and WAL cleanup.
    for visit in 1..=rounds + rounds * (scopes + 1) + 64 {
        let round = visit.min(rounds);
        let now = round as i64 * PERIOD_MS;
        if visit <= rounds {
            clock.advance_ns(PERIOD_MS as u64 * 1_000_000);
            let mut sub_batches = Vec::with_capacity(scopes);
            for (&scope, batch) in &defs {
                let id = ((round as u128) << 32) | u128::from(scope.0);
                let samples = batch
                    .iter()
                    .enumerate()
                    .map(|(i, def)| (def.series_id, now, value(round, scope, i)))
                    .collect();
                let series_defs = if round == 1 {
                    batch.clone()
                } else {
                    Vec::new()
                };
                sub_batches.push(TabletWriteSubBatch {
                    tablet_id: TABLET,
                    epoch: EPOCH,
                    scope_id: scope,
                    sub_batch_id: SubBatchId(id),
                    // The scrape, scope and series count identify this deterministic payload.
                    payload_sha256: Sha256::digest(format!("{id}/{series}").as_bytes()).into(),
                    series_defs,
                    samples,
                    exemplars: Vec::new(),
                });
            }
            let mut pool = disk.lock();
            let out = pool.submit_node_write_batch(NodeWriteBatch { sub_batches });
            assert_eq!(out.results.len(), scopes);
            for ack in out.results {
                seq = ack?.receipt.tablet_seq;
            }
            pool.advance_committed_seq(TABLET, EPOCH, seq)?;
        }

        let step = worker.step_at_wall_ms(&disk, now)?;
        assert!(!step.busy && step.tablets_examined == 1 && step.compactions <= 1);
        totals.checkpoint_parts += step.checkpoint_parts;
        totals.checkpoint_rows += step.checkpoint_rows;
        totals.l0_splits += step.l0_splits;
        totals.l1_merges += step.l1_merges;
        let report = |phase: &str, pool: &Pool| -> Result<()> {
            let files = snapshot(pool, dir.path(), scopes)?;
            let record = json!({
                "phase": phase, "round": round, "visits": visit, "scopes": scopes,
                "series_per_scope": series, "checkpoint_rows": totals.checkpoint_rows,
                "checkpoint_parts": totals.checkpoint_parts,
                "l0_splits": totals.l0_splits, "l1_merges": totals.l1_merges, "disk": files
            });
            println!("{record}");
            Ok(())
        };
        if visit <= rounds {
            assert_eq!(step.checkpoint_rows, scopes * series);
            if round % 100 == 0 || round == rounds {
                report("write", &disk.lock())?;
            }
            continue;
        }
        if step.compactions != 0 || step.manifest_published {
            continue;
        }
        report("drained", &disk.lock())?;
        drop(disk);
        let reopened = Pool::open(RealFs::default(), dir.path(), clock, config)?;
        report("reopened", &reopened)?;
        assert!(reopened.l0_part_ids(TABLET)?.is_empty());
        let parts = reopened.l1_parts(TABLET)?;
        let tiers = reopened.tier_classifier();
        assert!(plan_next_compaction(&[], &parts, tiers, None, config.planner_config)?.is_none());
        let wm = ReadWatermark::new(EPOCH, seq);
        for (&scope, batch) in &defs {
            let view = reopened.open_read_view(TABLET, scope, wm)?;
            for (i, def) in batch.iter().enumerate() {
                let rows = view.query_series_samples(def.series_id, CoverageManifest::ALL_TIME)?;
                assert_eq!(rows.len(), rounds, "{scope:?} series {i}");
                for (j, row) in rows.iter().enumerate() {
                    assert_eq!(row.series_id, def.series_id);
                    assert_eq!(row.timestamp_ms, (j + 1) as i64 * PERIOD_MS);
                    let expected = value(j + 1, scope, i);
                    assert_eq!(row.value, expected, "{scope:?} series {i} point {j}");
                }
            }
        }
        let points = rounds * scopes * series;
        println!("{}", json!({"phase": "verified", "points": points}));
        return Ok(());
    }
    Err("maintenance did not drain".into())
}
