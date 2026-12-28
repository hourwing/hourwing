// SPDX-License-Identifier: Apache-2.0
//! Join external observations against the reopened two-object store above.

#[path = "../../../examples/equipment_events/events.rs"]
mod maintenance;

use super::*;
use maintenance::{
    tiered::{self as joined, Error::Events, Error::Temperature},
    Action, Error as EventError, Grant, Maintenance, PackGrant as EventPack,
};

const GRANT: Grant<'static> = Grant {
    cell: C,
    valid: interval(WINDOW.from_ms, WINDOW.until_ms + 1),
    sources: &["workshop", "lab"],
    packs: &[
        EventPack {
            pack: A,
            valid: interval(WINDOW.from_ms, NOON),
        },
        EventPack {
            pack: B,
            valid: interval(NOON, WINDOW.until_ms),
        },
    ],
};
const MOVE: Maintenance<'static> = Maintenance {
    cell: C,
    source: "workshop",
    id: "move",
    action: Action::Inspection,
    occurred_ms: NOON,
    received_ms: NOON + MINUTE,
};
const LATE: Maintenance<'static> = Maintenance {
    id: "late",
    action: Action::Calibration,
    occurred_ms: NOON - 1,
    received_ms: WINDOW.until_ms + 2,
    ..MOVE
};

fn query<'a>(
    store: &mut Store,
    records: &[Record<'a>],
    grant: Grant<'_>,
    events: &[Maintenance<'a>],
    packs: &[PackGrant<'_>],
    limits: Limits,
) -> Result<joined::Reading<'a>, joined::Error> {
    joined::read(
        &store.pool,
        store.binding,
        WINDOW,
        records,
        grant,
        events,
        joined::Archive {
            packs,
            limits,
            tier: &mut store.tier,
            receipts: &store.receipts,
        },
    )
}

fn compare(
    store: &mut Store,
    records: &[Record<'static>],
    grant: Grant<'_>,
    events: &[Maintenance<'static>],
    packs: &[PackGrant<'_>],
) -> Vec<maintenance::Evidence<'static>> {
    let (cut, originals) = store.ordinary(WINDOW);
    let local = maintenance::read(
        &store.pool.lock(),
        store.binding,
        WINDOW,
        records,
        grant,
        events,
    )
    .unwrap();
    let result = query(store, records, grant, events, packs, STORAGE).unwrap();
    assert_eq!(result.watermark, cut);
    assert_eq!(result.evidence, local);
    assert!(result
        .evidence
        .iter()
        .flat_map(|row| &row.segment.samples)
        .eq(&originals));
    let stats = store.tier.cache_stats().unwrap();
    let bytes: usize = store.receipts.values().map(ArchivedPart::bytes).sum();
    assert_eq!((result.object_gets, result.l1.backfill_bytes), (2, bytes));
    assert_eq!((stats.object_gets, stats.successful_gets()), (2, 2));
    assert_eq!((stats.fetched_bytes, stats.total_hits()), (bytes as u64, 0));
    result.evidence
}

#[test]
fn late_work_and_corrections_follow_occurrence_and_observation_across_the_move() {
    let mut store = Store::new();
    let sealed = Maintenance {
        id: "sealed",
        occurred_ms: NOON - 2 * MINUTE,
        ..LATE
    };
    let lab = Maintenance {
        source: "lab",
        ..MOVE
    };
    let after = Maintenance {
        id: "after",
        occurred_ms: NOON + 1,
        ..MOVE
    };
    let input = [after, MOVE, LATE, lab, sealed, LATE];
    let rows = compare(&mut store, &HISTORY, GRANT, &input, &GRANTS);
    let [old, new] = rows.as_slice() else {
        panic!("expected one move");
    };
    assert_eq!((old.segment.pack, new.segment.pack), (Known(A), Known(B)));
    assert_eq!(old.events, [sealed, LATE]);
    assert_eq!(new.events, [lab, MOVE, after]);
    for (row, event, value, seq) in [
        (old, sealed, 22.0, 2),
        (old, LATE, 31.0, 4),
        (new, MOVE, 26.0, 3),
        (new, after, 27.0, 4),
    ] {
        let sample = row
            .segment
            .samples
            .iter()
            .find(|s| s.timestamp_ms == event.occurred_ms)
            .unwrap();
        assert_eq!(sample.value, SampleValue::Float(value));
        assert_eq!(sample.origin.tablet_seq, seq);
    }
}

#[test]
fn both_grants_must_cover_conflicting_claims_even_when_no_pack_is_resolved() {
    let mut store = Store::new();
    let mut facts = HISTORY.to_vec();
    facts[0].valid.until_ms = NOON - 1;
    facts[3].valid.until_ms = NOON + 2;
    let overlap = interval(NOON, NOON + 1);
    facts.push(installed(A, overlap));
    let no_sample = Maintenance {
        id: "empty",
        occurred_ms: NOON + 2,
        ..MOVE
    };
    let input = [LATE, MOVE, no_sample];
    let mut packs = GRANTS;
    packs[0].valid.until_ms = overlap.until_ms;
    let mut event_packs = [GRANT.packs[0], GRANT.packs[1]];
    event_packs[0].valid.until_ms = overlap.until_ms;
    let grant = Grant {
        packs: &event_packs,
        ..GRANT
    };
    assert_eq!(
        query(&mut store, &facts, GRANT, &input, &packs, STORAGE),
        Err(Events(EventError::IncompleteGrant))
    );
    assert_eq!(
        query(&mut store, &facts, grant, &input, &GRANTS, STORAGE),
        Err(Temperature(Error::UnauthorizedPack))
    );
    assert_eq!(store.tier.cache_stats().unwrap().object_gets, 0);

    let rows = compare(&mut store, &facts, grant, &input, &packs);
    let [old, gap, conflict, new, empty] = rows.as_slice() else {
        panic!("expected a gap and an overlap around noon");
    };
    assert_eq!(
        (gap.segment.pack, conflict.segment.pack),
        (Unknown, Conflict)
    );
    assert_eq!(gap.events, [LATE]);
    assert_eq!(conflict.events, [MOVE]);
    assert!(old.events.is_empty() && new.events.is_empty());
    assert!(empty.segment.samples.is_empty());
    assert_eq!(empty.events, [no_sample]);
}

#[test]
fn invalid_input_or_binding_rejects_the_batch_before_any_get() {
    let mut store = Store::new();
    let denied = Maintenance {
        source: "other",
        ..LATE
    };
    let wrong_cell = Maintenance { cell: A, ..LATE };
    let reversed = Maintenance {
        received_ms: NOON - 1,
        ..MOVE
    };
    // Authorized but outside the window, contradicting the in-window ID.
    let conflict = Maintenance {
        occurred_ms: WINDOW.until_ms,
        ..LATE
    };
    for (last, error) in [
        (denied, EventError::Unauthorized),
        (wrong_cell, EventError::Unauthorized),
        (reversed, EventError::InvalidTime),
        (conflict, EventError::ConflictingEvent),
    ] {
        let events = [MOVE, LATE, last];
        assert_eq!(
            query(&mut store, &HISTORY, GRANT, &events, &GRANTS, STORAGE),
            Err(Events(error))
        );
    }
    store.binding.series_id = SeriesId(store.binding.series_id.0 + 1);
    assert_eq!(
        query(&mut store, &HISTORY, GRANT, &[LATE], &GRANTS, STORAGE),
        Err(Temperature(Error::History(ReadError::Series)))
    );
    assert_eq!(store.tier.cache_stats().unwrap().object_gets, 0);
}

#[test]
fn one_budget_per_window_counts_replays_object_bytes_and_merged_evidence() {
    let mut store = Store::new();
    // Four facts, two sources and two grants leave 56 input rows before dedup.
    assert_eq!(
        query(&mut store, &HISTORY, GRANT, &[LATE; 57], &GRANTS, STORAGE),
        Err(Events(EventError::Budget))
    );
    let mut limits = STORAGE;
    let bytes: usize = store.receipts.values().map(ArchivedPart::bytes).sum();
    limits.window.max_backfill_bytes = bytes - 1;
    assert_eq!(
        query(&mut store, &HISTORY, GRANT, &[LATE, MOVE], &GRANTS, limits),
        Err(Temperature(Error::Cold(ColdWindowError::Read(
            WindowQueryError::Contract(ContractError::InvalidArgument("L1 window backfill limit"))
        ))))
    );
    assert_eq!(store.tier.cache_stats().unwrap().object_gets, 0);

    // With just the two installation facts, 57 distinct events fit the input.
    // The two periods and six temperatures leave only 56 output rows.
    let ids: Vec<_> = (0..57).map(|i| i.to_string()).collect();
    let events: Vec<_> = ids
        .iter()
        .enumerate()
        .map(|(i, id)| Maintenance {
            id,
            ..if i % 2 == 0 { LATE } else { MOVE }
        })
        .collect();
    limits.window.max_backfill_bytes = bytes;
    let facts = &HISTORY[..2];
    assert!(query(&mut store, facts, GRANT, &events[..56], &GRANTS, limits).is_ok());
    assert_eq!(
        query(&mut store, facts, GRANT, &events, &GRANTS, limits),
        Err(Events(EventError::Budget))
    );
    assert_eq!(store.tier.cache_stats().unwrap().successful_gets(), 4);
}

#[test]
fn corrupt_second_object_discards_all_events_and_temperatures() {
    let mut store = Store::new();
    let last = store.receipts.values().next_back().unwrap();
    let path = store.objects.path().join(last.object_name());
    let mut bytes = fs::read(&path).unwrap();
    bytes[0] ^= 1;
    fs::write(path, bytes).unwrap();
    assert!(matches!(
        query(&mut store, &HISTORY, GRANT, &[LATE, MOVE], &GRANTS, STORAGE),
        Err(Temperature(Error::Cold(ColdWindowError::Read(
            WindowQueryError::Contract(ContractError::CorruptFormat(_))
        ))))
    ));
    let stats = store.tier.cache_stats().unwrap();
    assert_eq!(
        (
            stats.object_gets,
            stats.successful_gets(),
            stats.verify_failures
        ),
        (2, 1, 1)
    );
    let first = store.receipts.values().next().unwrap();
    assert_eq!(stats.fetched_bytes, first.bytes() as u64);
}
