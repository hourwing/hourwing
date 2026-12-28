// SPDX-License-Identifier: Apache-2.0
//! Exercise the runnable equipment example against a real temporary store.

#[path = "../examples/equipment_history/fixture.rs"]
mod fixture;
#[path = "../examples/equipment_history/history.rs"]
mod history;
#[path = "equipment_history/tiered.rs"]
mod tiered;

use fixture::{append, installed, open, replay, A, B, C, EPOCH, HISTORY, MINUTE, NOON, WINDOW};
use history::{
    interval, read, Asset, Binding, Budget, Fact, Pool, ReadError, Resolution::*, Status, LIMITS,
    TABLET,
};
use hourwing_tablet_contract::{
    CanonicalLabel, SampleValue, ScopeId, SimClock, SimStepEngine, TabletStorageEngine,
};
use hourwing_tablet_store::TabletPoolConfig;
use std::sync::Arc;

fn check_move(pool: &Pool, binding: Binding<'_>) {
    let segments = read(pool, binding, WINDOW, &HISTORY, LIMITS).unwrap();
    let [before, after] = segments.as_slice() else {
        panic!("expected exactly one transition: {segments:?}");
    };
    assert_eq!(before.valid, interval(WINDOW.from_ms, NOON));
    assert_eq!(before.pack, Known(A));
    assert_eq!(before.inspection, Known(Status::Pending));
    assert_eq!(before.samples.len(), 2);
    assert_eq!(after.valid, interval(NOON, WINDOW.until_ms));
    assert_eq!(after.pack, Known(B));
    assert_eq!(after.inspection, Known(Status::Cleared));
    assert_eq!(after.samples.len(), 2);

    // The later WAL batch belongs to the earlier interval. Both periods use
    // the primary's original ID and the noon point occurs exactly once.
    let points: Vec<_> = segments
        .iter()
        .flat_map(|segment| &segment.samples)
        .map(|row| {
            assert_eq!(row.series_id, binding.series_id);
            (row.timestamp_ms, row.value.clone(), row.origin.tablet_seq)
        })
        .collect();
    assert_eq!(
        points,
        [
            (WINDOW.from_ms, SampleValue::Float(20.0), 1),
            (NOON - MINUTE, SampleValue::Float(25.0), 2),
            (NOON, SampleValue::Float(26.0), 1),
            (NOON + MINUTE, SampleValue::Float(27.0), 1),
        ]
    );
    for segment in &segments {
        let part = read(pool, binding, segment.valid, &HISTORY, LIMITS).unwrap();
        assert_eq!(part.as_slice(), std::slice::from_ref(segment));
    }
    let end = WINDOW.until_ms;
    let next = read(pool, binding, interval(end, end + 1), &HISTORY, LIMITS).unwrap();
    assert_eq!(next[0].samples.len(), 1);
    assert_eq!(next[0].samples[0].timestamp_ms, end);
    assert_eq!(next[0].samples[0].value, SampleValue::Float(28.0));
}

#[test]
fn noon_move_survives_checkpoint_compaction_and_reopen() {
    let root = tempfile::tempdir().unwrap();
    let (mut pool, binding) = replay(root.path()).unwrap();
    assert_eq!(binding.cell, C);
    let (_, directory) = pool.primary_allocator_and_directory(TABLET).unwrap();
    assert_eq!(directory.len(), 1);
    let def = directory.get(binding.series_id).unwrap();
    let names: Vec<_> = def
        .canonical_labels
        .iter()
        .map(|l| l.name.as_str())
        .collect();
    assert_eq!(names, ["__name__", "cell_serial", "issuer"]);
    check_move(&pool, binding);
    let parts = pool.sim_step_checkpoint_l0().unwrap();
    assert!(!parts.is_empty());
    check_move(&pool, binding);
    for part in parts {
        pool.sim_step_compact_l0_to_l1(part.part_id).unwrap();
    }
    drop(pool);
    let reopened = open(
        root.path(),
        Arc::new(SimClock::default()),
        TabletPoolConfig::default(),
    )
    .unwrap();
    check_move(&reopened, binding);
}

#[test]
fn gaps_conflicts_and_late_inventory_corrections_keep_one_copy() {
    let root = tempfile::tempdir().unwrap();
    let (pool, binding) = replay(root.path()).unwrap();
    let mut gap = HISTORY;
    gap[0].valid.until_ms = NOON - 2 * MINUTE;
    let missing = read(&pool, binding, WINDOW, &gap, LIMITS).unwrap();
    assert_eq!(missing.len(), 3);
    assert_eq!(missing[1].valid, interval(NOON - 2 * MINUTE, NOON));
    assert_eq!(missing[1].pack, Unknown);
    assert_eq!(missing[1].inspection, Known(Status::Pending));
    assert_eq!(missing[1].samples.len(), 1);
    assert_eq!(missing[1].samples[0].timestamp_ms, NOON - MINUTE);
    assert_eq!(missing[1].samples[0].value, SampleValue::Float(25.0));

    // Two distinct pack claims at noon, plus repeated evidence for B.
    let mut conflict = HISTORY.to_vec();
    conflict.extend([installed(A, interval(NOON, NOON + MINUTE)), HISTORY[1]]);
    let result = read(&pool, binding, WINDOW, &conflict, LIMITS).unwrap();
    assert_eq!(result.len(), 3);
    assert_eq!(result[1].pack, Conflict);
    assert_eq!(result[1].inspection, Known(Status::Cleared));
    assert_eq!(result[1].samples.len(), 1);
    assert_eq!(result[1].samples[0].timestamp_ms, NOON);
    assert_eq!(result[2].pack, Known(B));
    assert_eq!(result.iter().map(|s| s.samples.len()).sum::<usize>(), 4);
    conflict.reverse();
    assert_eq!(
        read(&pool, binding, WINDOW, &conflict, LIMITS).unwrap(),
        result
    );

    // Replacing only the inventory restores the original result on the same WAL.
    check_move(&pool, binding);
    let empty = read(&pool, binding, WINDOW, &[], LIMITS).unwrap();
    assert_eq!(empty.len(), 1);
    assert_eq!((empty[0].pack, empty[0].inspection), (Unknown, Unknown));
    assert_eq!(empty[0].samples.len(), 4);
}

#[test]
fn pack_lifetime_and_inspection_have_independent_boundaries() {
    let root = tempfile::tempdir().unwrap();
    let (pool, binding) = replay(root.path()).unwrap();
    let mut records = HISTORY;
    records[1].fact = Fact::InstalledIn {
        pack: B,
        lifetime: interval(NOON + MINUTE, WINDOW.until_ms),
    };
    records[2].valid.until_ms = NOON + 1;
    let result = read(&pool, binding, WINDOW, &records, LIMITS).unwrap();
    assert_eq!(result[1].valid, interval(NOON, NOON + 1));
    assert_eq!((result[1].pack, result[1].inspection), (Unknown, Conflict));
    assert_eq!(result[1].samples[0].timestamp_ms, NOON);
    assert_eq!(result[2].valid, interval(NOON + 1, NOON + MINUTE));
    assert_eq!(result[2].inspection, Known(Status::Cleared));
    assert!(result[2].samples.is_empty());
    assert_eq!(result[3].pack, Known(B));
    assert_eq!(result[3].samples[0].timestamp_ms, NOON + MINUTE);
}

#[test]
fn durable_late_correction_only_wins_after_commit() {
    let root = tempfile::tempdir().unwrap();
    let (mut pool, binding) = replay(root.path()).unwrap();
    let ts = NOON - MINUTE;
    let (id, seq) = append(
        &mut pool,
        C.scope,
        C.temperature_labels().unwrap(),
        &[(ts, 31.0), (NOON, 32.0)],
    )
    .unwrap();
    assert_eq!(id, binding.series_id);
    assert!(pool.tablet_fence_state(TABLET).unwrap().committed_seq < seq);
    check_move(&pool, binding);
    pool.advance_committed_seq(TABLET, EPOCH, seq).unwrap();
    let result = read(&pool, binding, WINDOW, &HISTORY, LIMITS).unwrap();
    assert_eq!(result[0].pack, Known(A));
    assert_eq!(result[0].samples.len(), 2);
    assert_eq!(result[0].samples[1].value, SampleValue::Float(31.0));
    assert_eq!(result[1].pack, Known(B));
    assert_eq!(result[1].samples.len(), 2);
    assert_eq!(result[1].samples[0].value, SampleValue::Float(32.0));
}

#[test]
fn confirmed_identity_applies_to_both_endpoints_attributes_and_series() {
    let root = tempfile::tempdir().unwrap();
    let (mut pool, binding) = replay(root.path()).unwrap();
    let other_tenant = Asset {
        scope: ScopeId(3),
        ..C
    };
    let other_issuer = Asset {
        issuer: "factory-2",
        ..C
    };
    let other_cell = Asset { serial: "D", ..C };
    for cell in [other_tenant, other_issuer, other_cell] {
        let wrong_cell = Binding { cell, ..binding };
        assert_eq!(
            read(&pool, wrong_cell, WINDOW, &[], LIMITS),
            Err(ReadError::Series)
        );
        for index in [0, 3] {
            let mut records = HISTORY;
            records[index].cell = cell;
            assert_eq!(
                read(&pool, binding, WINDOW, &records, LIMITS),
                Err(ReadError::Identity)
            );
        }
        let (id, seq) = append(
            &mut pool,
            cell.scope,
            cell.temperature_labels().unwrap(),
            &[(NOON, 777.0)],
        )
        .unwrap();
        let pending = Binding {
            cell,
            series_id: id,
            ..binding
        };
        assert_eq!(
            read(&pool, pending, WINDOW, &[], LIMITS),
            Err(ReadError::Series)
        );
        pool.advance_committed_seq(TABLET, EPOCH, seq).unwrap();
        let wrong = Binding {
            series_id: id,
            ..binding
        };
        assert_eq!(
            read(&pool, wrong, WINDOW, &HISTORY, LIMITS),
            Err(ReadError::Series)
        );
    }
    for pack in [other_tenant, other_issuer] {
        let records = [installed(pack, WINDOW)];
        assert_eq!(
            read(&pool, binding, WINDOW, &records, LIMITS),
            Err(ReadError::Identity)
        );
    }
    let mut wrong_metric = C.temperature_labels().unwrap();
    wrong_metric[0].value = "cell_voltage_volts".into();
    let mut extra = C.temperature_labels().unwrap();
    extra.push(CanonicalLabel::new("probe", "second").unwrap());
    for labels in [wrong_metric, extra] {
        let (id, seq) = append(&mut pool, C.scope, labels, &[(NOON, 888.0)]).unwrap();
        pool.advance_committed_seq(TABLET, EPOCH, seq).unwrap();
        let wrong = Binding {
            series_id: id,
            ..binding
        };
        assert_eq!(
            read(&pool, wrong, WINDOW, &HISTORY, LIMITS),
            Err(ReadError::Series)
        );
    }
    check_move(&pool, binding);
    let narrow = Budget {
        candidates: 1,
        ..LIMITS
    };
    assert_eq!(
        read(&pool, binding, WINDOW, &HISTORY, narrow),
        Err(ReadError::Budget)
    );
}

#[test]
fn invalid_windows_over_budget_and_scan_fallback_fail_closed() {
    let root = tempfile::tempdir().unwrap();
    let (mut pool, binding) = replay(root.path()).unwrap();
    let exact = Budget {
        records: 4,
        candidates: 1,
        samples: 4,
    };
    assert_eq!(
        read(&pool, binding, WINDOW, &HISTORY, exact).unwrap().len(),
        2
    );
    for window in [
        interval(NOON, NOON),
        interval(NOON, NOON - 1),
        interval(-1, 1),
    ] {
        assert_eq!(
            read(&pool, binding, window, &HISTORY, LIMITS),
            Err(ReadError::Interval)
        );
    }
    let mut bad = HISTORY;
    bad[0].valid = interval(NOON, NOON);
    assert_eq!(
        read(&pool, binding, WINDOW, &bad, LIMITS),
        Err(ReadError::Interval)
    );
    let wide = interval(WINDOW.from_ms, WINDOW.until_ms + 1);
    assert_eq!(
        read(&pool, binding, wide, &HISTORY, LIMITS),
        Err(ReadError::Budget)
    );
    for budget in [
        Budget {
            records: 3,
            ..LIMITS
        },
        Budget {
            candidates: 0,
            ..LIMITS
        },
        Budget {
            samples: 3,
            ..LIMITS
        },
    ] {
        assert_eq!(
            read(&pool, binding, WINDOW, &HISTORY, budget),
            Err(ReadError::Budget)
        );
    }
    pool.sim_step_checkpoint_l0().unwrap();
    drop(pool);
    let config = TabletPoolConfig {
        label_cache_bytes: Some(1 << 20),
        ..Default::default()
    };
    let cached = open(root.path(), Arc::new(SimClock::default()), config).unwrap();
    assert_eq!(
        read(&cached, binding, WINDOW, &HISTORY, LIMITS),
        Err(ReadError::IndexRequired)
    );
}
