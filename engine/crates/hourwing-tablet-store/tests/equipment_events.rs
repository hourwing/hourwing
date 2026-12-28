// SPDX-License-Identifier: Apache-2.0
//! Exercise the offline example on the same real store as equipment_history.

#![forbid(unsafe_code)]

#[path = "../examples/equipment_events/events.rs"]
mod events;
#[path = "../examples/equipment_history/fixture.rs"]
mod fixture;
#[path = "../examples/equipment_history/history.rs"]
mod history;

use events::{read, Action, Error, Grant, Maintenance, PackGrant};
use fixture::{append, installed, open, replay, A, B, C, EPOCH, HISTORY, MINUTE, NOON, WINDOW};
use history::{
    interval, Asset, Binding, Fact, Pool, ReadError, Resolution::*, Status, LIMITS, TABLET,
};
use hourwing_tablet_contract::{
    SampleValue, ScopeId, SimClock, SimStepEngine, TabletStorageEngine,
};
use hourwing_tablet_store::TabletPoolConfig;
use std::sync::Arc;

const BEFORE: PackGrant<'static> = PackGrant {
    pack: A,
    valid: interval(WINDOW.from_ms - 1, NOON),
};
const AFTER: PackGrant<'static> = PackGrant {
    pack: B,
    valid: interval(NOON, WINDOW.until_ms + 1),
};
const GRANT: Grant<'static> = Grant {
    cell: C,
    valid: interval(WINDOW.from_ms - 1, WINDOW.until_ms + 1),
    sources: &["workshop", "lab"],
    packs: &[BEFORE, AFTER],
};
const MOVE: Maintenance<'static> = Maintenance {
    cell: C,
    source: "workshop",
    id: "work-2",
    action: Action::Inspection,
    occurred_ms: NOON,
    received_ms: NOON + MINUTE,
};
const LATE: Maintenance<'static> = Maintenance {
    id: "work-1",
    action: Action::Calibration,
    occurred_ms: NOON - MINUTE,
    received_ms: NOON + 3 * MINUTE,
    ..MOVE
};
const END: Maintenance<'static> = Maintenance {
    id: "end",
    occurred_ms: WINDOW.until_ms,
    received_ms: WINDOW.until_ms + MINUTE,
    ..MOVE
};

fn check_move(pool: &Pool, binding: Binding<'_>) {
    let start = Maintenance {
        id: "start",
        occurred_ms: WINDOW.from_ms,
        ..MOVE
    };
    let earlier = Maintenance {
        id: "earlier",
        occurred_ms: WINDOW.from_ms - 1,
        ..MOVE
    };
    let input = [END, MOVE, LATE, earlier, start, MOVE, LATE];
    let rows = read(pool, binding, WINDOW, &HISTORY, GRANT, &input).unwrap();
    let original = history::read(pool, binding, WINDOW, &HISTORY, LIMITS).unwrap();
    assert!(rows.iter().map(|r| &r.segment).eq(original.iter()));
    let [old, new] = rows.as_slice() else {
        panic!("expected two periods");
    };
    assert_eq!(old.segment.valid, interval(WINDOW.from_ms, NOON));
    assert_eq!(old.segment.pack, Known(A));
    assert_eq!(old.segment.inspection, Known(Status::Pending));
    assert_eq!(old.events, [start, LATE]);
    assert_eq!(new.segment.valid, interval(NOON, WINDOW.until_ms));
    assert_eq!(new.segment.pack, Known(B));
    assert_eq!(new.segment.inspection, Known(Status::Cleared));
    assert_eq!(new.events, [MOVE]);
    let points: Vec<_> = rows
        .iter()
        .flat_map(|r| &r.segment.samples)
        .map(|s| {
            assert_eq!(s.series_id, binding.series_id);
            (s.timestamp_ms, s.value.clone(), s.origin.tablet_seq)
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
    for row in &rows {
        let part = read(pool, binding, row.segment.valid, &HISTORY, GRANT, &input).unwrap();
        assert_eq!(part.as_slice(), std::slice::from_ref(row));
    }
    let end = WINDOW.until_ms;
    let next = read(
        pool,
        binding,
        interval(end, end + 1),
        &HISTORY,
        GRANT,
        &input,
    )
    .unwrap();
    assert_eq!(next[0].events, [END]);
    assert_eq!(next[0].segment.samples.len(), 1);
    assert_eq!(next[0].segment.samples[0].value, SampleValue::Float(28.0));
}

#[test]
fn committed_history_is_unchanged_across_reopen_and_pending_correction() {
    let root = tempfile::tempdir().unwrap();
    let (mut pool, binding) = replay(root.path()).unwrap();
    check_move(&pool, binding);
    pool.sim_step_checkpoint_l0().unwrap();
    drop(pool);
    let mut pool = open(
        root.path(),
        Arc::new(SimClock::default()),
        TabletPoolConfig::default(),
    )
    .unwrap();
    check_move(&pool, binding);
    let labels = C.temperature_labels().unwrap();
    let (id, seq) = append(&mut pool, C.scope, labels.clone(), &[(NOON, 32.125)]).unwrap();
    assert_eq!(id, binding.series_id);
    assert!(pool.tablet_fence_state(TABLET).unwrap().committed_seq < seq);
    check_move(&pool, binding);
    pool.advance_committed_seq(TABLET, EPOCH, seq).unwrap();
    let rows = read(&pool, binding, WINDOW, &HISTORY, GRANT, &[MOVE]).unwrap();
    assert_eq!(rows[1].events, [MOVE]);
    assert_eq!(rows[1].segment.samples.len(), 2);
    assert_eq!(rows[1].segment.samples[0].value, SampleValue::Float(32.125));
    let (_, directory) = pool.primary_allocator_and_directory(TABLET).unwrap();
    assert_eq!(directory.len(), 1);
    assert_eq!(directory.get(id).unwrap().canonical_labels, labels);
}

#[test]
fn source_local_ids_deduplicate_without_ordering_ties_or_hiding_conflicts() {
    let root = tempfile::tempdir().unwrap();
    let (pool, binding) = replay(root.path()).unwrap();
    let lab = Maintenance {
        source: "lab",
        ..MOVE
    };
    let other = Maintenance {
        id: "other",
        ..MOVE
    };
    let mut input = [lab, MOVE, other, MOVE, lab];
    let window = interval(NOON, NOON + 1);
    let rows = read(&pool, binding, window, &HISTORY, GRANT, &input).unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].segment.samples.len(), 1);
    assert_eq!(rows[0].segment.samples[0].timestamp_ms, NOON);
    assert_eq!(rows[0].events.len(), 3);
    for event in [lab, MOVE, other] {
        assert!(rows[0].events.contains(&event));
    }
    input.reverse();
    assert_eq!(
        read(&pool, binding, window, &HISTORY, GRANT, &input).unwrap(),
        rows
    );

    for changed in [
        Maintenance {
            occurred_ms: NOON - 1,
            ..MOVE
        },
        Maintenance {
            received_ms: NOON + 1,
            ..MOVE
        },
        Maintenance {
            action: Action::Calibration,
            ..MOVE
        },
    ] {
        for pair in [[changed, MOVE], [MOVE, changed]] {
            assert_eq!(
                read(&pool, binding, window, &HISTORY, GRANT, &pair),
                Err(Error::ConflictingEvent)
            );
        }
    }
}

#[test]
fn missing_or_conflicting_inventory_never_duplicates_or_fills_evidence() {
    let root = tempfile::tempdir().unwrap();
    let (pool, binding) = replay(root.path()).unwrap();
    let mut gap = HISTORY;
    gap[0].valid.until_ms = NOON - 2 * MINUTE;
    gap[1].fact = Fact::InstalledIn {
        pack: B,
        lifetime: interval(NOON + 1, WINDOW.until_ms),
    };
    gap[3].valid.from_ms = NOON + MINUTE;
    let solo = Maintenance {
        id: "solo",
        occurred_ms: NOON + 1,
        ..MOVE
    };
    let input = [LATE, MOVE, solo];
    let rows = read(&pool, binding, WINDOW, &gap, GRANT, &input).unwrap();
    let original = history::read(&pool, binding, WINDOW, &gap, LIMITS).unwrap();
    assert!(rows.iter().map(|r| &r.segment).eq(original.iter()));
    assert!(rows[0].events.is_empty());
    assert_eq!(rows[1].segment.pack, Unknown);
    assert_eq!(rows[1].events, [LATE]);
    assert_eq!(rows[1].segment.samples[0].timestamp_ms, LATE.occurred_ms);
    assert_eq!(rows[2].segment.valid, interval(NOON, NOON + 1));
    assert_eq!(rows[2].segment.pack, Unknown);
    assert_eq!(rows[2].segment.inspection, Unknown);
    assert_eq!(rows[2].events, [MOVE]);
    assert_eq!(rows[3].segment.valid, interval(NOON + 1, NOON + MINUTE));
    assert_eq!(rows[3].segment.pack, Known(B));
    assert_eq!(rows[3].segment.inspection, Unknown);
    assert!(rows[3].segment.samples.is_empty());
    assert_eq!(rows[3].events, [solo]);

    // The same interval also works as an isolated selected read with no
    // temperature in range and no inventory or inspection records at all.
    let part = read(&pool, binding, rows[3].segment.valid, &[], GRANT, &[solo]).unwrap();
    assert_eq!(part.len(), 1);
    assert_eq!(part[0].segment.pack, Unknown);
    assert_eq!(part[0].segment.inspection, Unknown);
    assert!(part[0].segment.samples.is_empty());
    assert_eq!(part[0].events, [solo]);

    let mut conflict = HISTORY.to_vec();
    conflict.push(installed(A, interval(NOON, NOON + 1)));
    // An unauthorized competing claim must not even reveal a conflict.
    assert_eq!(
        read(&pool, binding, WINDOW, &conflict, GRANT, &input),
        Err(Error::IncompleteGrant)
    );
    let grant = Grant {
        packs: &[
            PackGrant {
                pack: A,
                valid: WINDOW,
            },
            AFTER,
        ],
        ..GRANT
    };
    let rows = read(&pool, binding, WINDOW, &conflict, grant, &input).unwrap();
    assert_eq!(rows[1].segment.pack, Conflict);
    assert_eq!(rows[1].segment.inspection, Known(Status::Cleared));
    assert_eq!(rows[1].segment.samples.len(), 1);
    assert_eq!(rows[1].events, [MOVE]);
    assert_eq!(rows.iter().map(|r| r.events.len()).sum::<usize>(), 3);
    assert_eq!(
        rows.iter().map(|r| r.segment.samples.len()).sum::<usize>(),
        4
    );
    check_move(&pool, binding);
}

#[test]
fn the_same_serial_from_another_issuer_cannot_supply_a_series_or_event() {
    let root = tempfile::tempdir().unwrap();
    let (mut pool, binding) = replay(root.path()).unwrap();
    for cell in [
        Asset {
            scope: ScopeId(3),
            ..C
        },
        Asset {
            issuer: "factory-2",
            ..C
        },
        Asset { serial: "D", ..C },
    ] {
        let (series_id, seq) = append(
            &mut pool,
            cell.scope,
            cell.temperature_labels().unwrap(),
            &[(NOON, 777.0)],
        )
        .unwrap();
        pool.advance_committed_seq(TABLET, EPOCH, seq).unwrap();
        let wrong_series = Binding {
            series_id,
            ..binding
        };
        assert_eq!(
            read(&pool, wrong_series, WINDOW, &HISTORY, GRANT, &[MOVE]),
            Err(Error::History(ReadError::Series))
        );
        let wrong_grant = Grant { cell, ..GRANT };
        assert_eq!(
            read(&pool, binding, WINDOW, &HISTORY, wrong_grant, &[MOVE]),
            Err(Error::Unauthorized)
        );
        for event in [MOVE, END] {
            let wrong_event = Maintenance { cell, ..event };
            assert_eq!(
                read(
                    &pool,
                    binding,
                    WINDOW,
                    &HISTORY,
                    GRANT,
                    &[MOVE, wrong_event]
                ),
                Err(Error::Unauthorized)
            );
        }
        let mut unauthorized = HISTORY;
        unauthorized[3].cell = cell;
        assert_eq!(
            read(&pool, binding, WINDOW, &unauthorized, GRANT, &[MOVE]),
            Err(Error::Unauthorized)
        );
    }
    check_move(&pool, binding);
}

#[test]
fn a_one_millisecond_hole_in_any_required_grant_fails_closed() {
    let root = tempfile::tempdir().unwrap();
    let (pool, binding) = replay(root.path()).unwrap();
    for valid in [
        interval(WINDOW.from_ms + 1, WINDOW.until_ms),
        interval(WINDOW.from_ms, WINDOW.until_ms - 1),
    ] {
        let partial = Grant { valid, ..GRANT };
        assert_eq!(
            read(&pool, binding, WINDOW, &HISTORY, partial, &[]),
            Err(Error::IncompleteGrant)
        );
        let partial = Binding { valid, ..binding };
        assert_eq!(
            read(&pool, partial, WINDOW, &HISTORY, GRANT, &[MOVE]),
            Err(Error::IncompleteGrant)
        );
    }
    for pack in [
        Asset {
            issuer: "factory-2",
            ..B
        },
        Asset {
            scope: ScopeId(3),
            ..B
        },
    ] {
        let mut foreign = HISTORY;
        foreign[1] = installed(pack, AFTER.valid);
        assert_eq!(
            read(&pool, binding, WINDOW, &foreign, GRANT, &[MOVE]),
            Err(Error::Unauthorized)
        );
        let grant = Grant {
            packs: &[BEFORE, PackGrant { pack, ..AFTER }],
            ..GRANT
        };
        assert_eq!(
            read(&pool, binding, WINDOW, &HISTORY, grant, &[MOVE]),
            Err(Error::Unauthorized)
        );
    }
    let short = PackGrant {
        pack: B,
        valid: interval(NOON + 1, WINDOW.until_ms),
    };
    for grant in [
        Grant {
            sources: &[],
            ..GRANT
        },
        Grant {
            packs: &[BEFORE],
            ..GRANT
        },
        Grant {
            packs: &[BEFORE, short],
            ..GRANT
        },
    ] {
        assert_eq!(
            read(&pool, binding, WINDOW, &HISTORY, grant, &[MOVE]),
            Err(Error::IncompleteGrant)
        );
    }
    let exact = Grant {
        valid: WINDOW,
        ..GRANT
    };
    for event in [
        END,
        Maintenance {
            source: "other",
            ..MOVE
        },
    ] {
        assert_eq!(
            read(&pool, binding, WINDOW, &HISTORY, exact, &[event]),
            Err(Error::Unauthorized)
        );
    }
    let late = Maintenance {
        received_ms: WINDOW.until_ms + MINUTE,
        ..LATE
    };
    let rows = read(&pool, binding, WINDOW, &HISTORY, exact, &[late]).unwrap();
    assert_eq!(rows[0].events, [late]);
    for (event, error) in [
        (Maintenance { id: " ", ..MOVE }, Error::InvalidIdentity),
        (
            Maintenance {
                received_ms: NOON - 1,
                ..MOVE
            },
            Error::InvalidTime,
        ),
        (
            Maintenance {
                id: &"界".repeat(43),
                ..MOVE
            },
            Error::Budget,
        ),
    ] {
        assert_eq!(
            read(&pool, binding, WINDOW, &HISTORY, GRANT, &[event]),
            Err(error)
        );
    }
}

#[test]
fn all_inputs_consume_rows_and_bytes_before_filtering_and_deduplication() {
    let root = tempfile::tempdir().unwrap();
    let (pool, binding) = replay(root.path()).unwrap();
    // Four records, two pack grants and two sources leave 56 input rows.
    let rows = read(&pool, binding, WINDOW, &HISTORY, GRANT, &[END; 56]).unwrap();
    assert!(rows.iter().all(|r| r.events.is_empty()));
    assert_eq!(
        read(&pool, binding, WINDOW, &HISTORY, GRANT, &[END; 57]),
        Err(Error::Budget)
    );
    let source = "s".repeat(128);
    let id = "x".repeat(128);
    let grant = Grant {
        sources: &[&source],
        ..GRANT
    };
    let large = Maintenance {
        source: &source,
        id: &id,
        ..END
    };
    assert!(read(&pool, binding, WINDOW, &HISTORY, grant, &[large; 20]).is_ok());
    assert_eq!(
        read(&pool, binding, WINDOW, &HISTORY, grant, &[large; 40]),
        Err(Error::Budget)
    );
}

#[test]
fn output_bytes_are_shared_across_periods_and_include_borrowed_keys() {
    let root = tempfile::tempdir().unwrap();
    let (pool, binding) = replay(root.path()).unwrap();
    let source = "s".repeat(128);
    let grant = Grant {
        sources: &[&source],
        ..GRANT
    };
    let ids: Vec<_> = (0..28).map(|n| format!("{n:0128}")).collect();
    let input: Vec<_> = ids
        .iter()
        .enumerate()
        .map(|(i, id)| Maintenance {
            source: &source,
            id,
            ..if i < 14 { LATE } else { MOVE }
        })
        .collect();
    // Identical input size succeeds with a smaller result.
    assert!(read(&pool, binding, WINDOW, &HISTORY, grant, &[input[0]; 28]).is_ok());
    for part in [BEFORE.valid, AFTER.valid] {
        let rows = read(&pool, binding, part, &HISTORY, grant, &input).unwrap();
        assert_eq!(rows[0].events.len(), 14);
    }
    assert_eq!(
        read(&pool, binding, WINDOW, &HISTORY, grant, &input),
        Err(Error::Budget)
    );
}

#[test]
fn output_count_includes_the_original_samples_and_both_periods() {
    let root = tempfile::tempdir().unwrap();
    let (mut pool, binding) = replay(root.path()).unwrap();
    let extra: Vec<_> = (1..=56).rev().map(|i| (NOON - i, 21.0)).collect();
    let (_, seq) = append(&mut pool, C.scope, C.temperature_labels().unwrap(), &extra).unwrap();
    pool.advance_committed_seq(TABLET, EPOCH, seq).unwrap();
    let rows = read(&pool, binding, WINDOW, &HISTORY, GRANT, &[LATE, MOVE]).unwrap();
    assert_eq!(
        rows.iter().map(|r| r.segment.samples.len()).sum::<usize>(),
        60
    );
    let extra_event = Maintenance {
        id: "extra",
        ..MOVE
    };
    assert_eq!(
        read(
            &pool,
            binding,
            WINDOW,
            &HISTORY,
            GRANT,
            &[LATE, MOVE, extra_event]
        ),
        Err(Error::Budget)
    );
}
