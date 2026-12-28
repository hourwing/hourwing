// SPDX-License-Identifier: Apache-2.0
//! From engine/ run `cargo run --offline --locked -p hourwing-tablet-store --example equipment_events`.
//! Temporary local store, §4.6 inventory and caller-supplied maintenance evidence.

#![forbid(unsafe_code)]
#![deny(clippy::unwrap_used)]

mod events;
#[path = "../equipment_history/fixture.rs"]
mod fixture;
#[path = "../equipment_history/history.rs"]
mod history;

use events::{Action, Grant, Maintenance, PackGrant};
use fixture::{replay, A, B, C, HISTORY, MINUTE, NOON, WINDOW};
use history::{interval, Resolution};
use hourwing_tablet_contract::SampleValue;

fn utc(ms: i64) -> String {
    format!(
        "{:02}:{:02}:{:02}.{:03}",
        ms / MINUTE / 60,
        ms / MINUTE % 60,
        ms / 1000 % 60,
        ms % 1000
    )
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let root = tempfile::tempdir()?;
    let (pool, binding) = replay(root.path())?;
    let grant = Grant {
        cell: C,
        valid: binding.valid,
        sources: &["workshop"],
        packs: &[
            PackGrant {
                pack: A,
                valid: interval(WINDOW.from_ms, NOON),
            },
            PackGrant {
                pack: B,
                valid: interval(NOON, WINDOW.until_ms),
            },
        ],
    };
    let noon = Maintenance {
        cell: C,
        source: "workshop",
        id: "work-2",
        action: Action::Inspection,
        occurred_ms: NOON,
        received_ms: NOON + MINUTE,
    };
    let late = Maintenance {
        id: "work-1",
        action: Action::Calibration,
        occurred_ms: NOON - MINUTE,
        received_ms: NOON + 3 * MINUTE,
        ..noon
    };
    let later = Maintenance {
        id: "work-3",
        occurred_ms: NOON + 2 * MINUTE,
        received_ms: NOON + 2 * MINUTE,
        ..noon
    };
    let evidence = events::read(
        &pool,
        binding,
        WINDOW,
        &HISTORY,
        grant,
        &[noon, late, noon, later],
    )
    .map_err(|error| format!("equipment events failed: {error:?}"))?;

    println!(
        "UTC, scope {}, issuer {}, cell {}, series {}. Ties imply no order.",
        C.scope.0, C.issuer, C.serial, binding.series_id.0
    );
    for row in evidence {
        let segment = row.segment;
        let pack = match segment.pack {
            Resolution::Known(pack) => pack.serial,
            Resolution::Unknown => "unknown",
            Resolution::Conflict => "conflict",
        };
        println!(
            "[{}, {})  inventory pack={pack}  inspection={:?}",
            utc(segment.valid.from_ms),
            utc(segment.valid.until_ms),
            segment.inspection
        );
        if segment.samples.is_empty() {
            println!("  No temperature samples in this period.");
        }
        for sample in &segment.samples {
            let SampleValue::Float(value) = sample.value else {
                return Err("expected a scalar temperature".into());
            };
            println!(
                "  Temperature {}  {value} °C  committed batch {}",
                utc(sample.timestamp_ms),
                sample.origin.tablet_seq
            );
        }
        if row.events.is_empty() {
            println!("  No maintenance evidence supplied for this period.");
        }
        for event in row.events {
            let coincidence = if segment
                .samples
                .iter()
                .any(|s| s.timestamp_ms == event.occurred_ms)
            {
                "sample at same millisecond"
            } else {
                "no sample at this millisecond"
            };
            println!(
                "  External {} / {}  {:?}  occurred {}  received {}  ({coincidence})",
                event.source,
                event.id,
                event.action,
                utc(event.occurred_ms),
                utc(event.received_ms)
            );
        }
    }
    Ok(())
}
