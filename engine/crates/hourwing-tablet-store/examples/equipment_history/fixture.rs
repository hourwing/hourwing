// SPDX-License-Identifier: Apache-2.0
//! UTC milliseconds since midnight, with a deterministic clock for receipt times.

use crate::history::{interval, Asset, Binding, Fact, Interval, Pool, Record, Status, TABLET};
use hourwing_faultfs::RealFs;
use hourwing_tablet_contract::{
    CanonicalLabel, ContractError, CoverageManifest, Epoch, NodeWriteBatch, OriginSeq, Result,
    SampleValue, ScopeGroupId, ScopeId, SeriesId, SimClock, SlotId, SlotRange, SubBatchId,
    TabletRegistration, TabletRole, TabletSeq, TabletStorageEngine, TabletWriteSubBatch,
};
use hourwing_tablet_store::TabletPoolConfig;
use sha2::{Digest, Sha256};
use std::path::Path;
use std::sync::Arc;

pub const EPOCH: Epoch = Epoch(1);
pub const MINUTE: i64 = 60_000;
pub const NOON: i64 = 12 * 60 * MINUTE;
pub const WINDOW: Interval = interval(NOON - 5 * MINUTE, NOON + 5 * MINUTE);
const DAY: Interval = interval(0, 2 * NOON);
pub const C: Asset<'static> = Asset {
    scope: ScopeId(2),
    issuer: "factory-1",
    serial: "C",
};
pub const A: Asset<'static> = Asset { serial: "A", ..C };
pub const B: Asset<'static> = Asset { serial: "B", ..C };

pub const fn installed(pack: Asset<'static>, valid: Interval) -> Record<'static> {
    Record {
        cell: C,
        valid,
        fact: Fact::InstalledIn {
            pack,
            lifetime: DAY,
        },
    }
}

const BEFORE: Interval = interval(DAY.from_ms, NOON);
const AFTER: Interval = interval(NOON, DAY.until_ms);
pub const HISTORY: [Record<'static>; 4] = [
    installed(A, BEFORE),
    installed(B, AFTER),
    Record {
        cell: C,
        valid: BEFORE,
        fact: Fact::Inspection(Status::Pending),
    },
    Record {
        cell: C,
        valid: AFTER,
        fact: Fact::Inspection(Status::Cleared),
    },
];

/// Append one series to the real WAL. The caller controls when to commit it.
pub fn append(
    pool: &mut Pool,
    scope: ScopeId,
    labels: Vec<CanonicalLabel>,
    points: &[(i64, f64)],
) -> Result<(SeriesId, TabletSeq)> {
    let (def, fresh) = pool.allocate_series(TABLET, scope, SlotId(1), labels, OriginSeq::ZERO)?;
    let id = def.series_id;
    let next = u128::from(pool.tablet_fence_state(TABLET)?.durable_seq.0) + 1;
    let mut digest = Sha256::new();
    digest.update(scope.0.to_le_bytes());
    digest.update(id.0.to_le_bytes());
    for &(ts, value) in points {
        digest.update(ts.to_le_bytes());
        digest.update(value.to_le_bytes());
    }
    let batch = TabletWriteSubBatch {
        tablet_id: TABLET,
        epoch: EPOCH,
        scope_id: scope,
        sub_batch_id: SubBatchId(next),
        payload_sha256: digest.finalize().into(),
        series_defs: fresh.then_some(def).into_iter().collect(),
        samples: points
            .iter()
            .map(|&(ts, value)| (id, ts, SampleValue::Float(value)))
            .collect(),
        exemplars: Vec::new(),
    };
    let mut outcome = pool.submit_node_write_batch(NodeWriteBatch {
        sub_batches: vec![batch],
    });
    let ack = outcome
        .results
        .pop()
        .ok_or(ContractError::InvalidArgument("missing receipt"))??;
    Ok((id, ack.receipt.tablet_seq))
}

pub fn open(root: &Path, clock: Arc<SimClock>, config: TabletPoolConfig) -> Result<Pool> {
    Pool::open(RealFs::default(), root, clock, config)
}

pub fn replay(root: &Path) -> Result<(Pool, Binding<'static>)> {
    let clock = Arc::new(SimClock::default());
    let mut pool = open(root, clock.clone(), TabletPoolConfig::default())?;
    let group = ScopeGroupId::SHARED;
    let slots = SlotRange::new(0, 127)?;
    pool.register_tablet(TabletRegistration::standard(
        group,
        TABLET,
        slots,
        EPOCH,
        TabletRole::Primary,
        CoverageManifest::new_full(group, TABLET, slots, EPOCH),
    ))?;

    let mut receive = |at_ms: i64, points: &[(i64, f64)]| -> Result<SeriesId> {
        clock.set_ns(at_ms as u64 * 1_000_000)?;
        let (id, seq) = append(&mut pool, C.scope, C.temperature_labels()?, points)?;
        pool.advance_committed_seq(TABLET, EPOCH, seq)?;
        Ok(id)
    };
    let series_id = receive(
        NOON + MINUTE,
        &[
            (WINDOW.from_ms - 1, 19.0),
            (WINDOW.from_ms, 20.0),
            (NOON, 26.0),
            (NOON + MINUTE, 27.0),
        ],
    )?;
    // 11:59 arrives at 12:03. The 12:05 point proves the exclusive upper bound.
    let late = receive(NOON + 3 * MINUTE, &[(NOON - MINUTE, 25.0)])?;
    let end = receive(WINDOW.until_ms, &[(WINDOW.until_ms, 28.0)])?;
    if late != series_id || end != series_id {
        return Err(ContractError::InvalidArgument("cell changed series"));
    }
    Ok((
        pool,
        Binding {
            cell: C,
            series_id,
            valid: DAY,
        },
    ))
}
