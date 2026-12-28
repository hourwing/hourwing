// SPDX-License-Identifier: Apache-2.0
//! From engine/ run `cargo run --offline --locked -p hourwing-tablet-store --example equipment_history`.
//! Replays §4.6 in a fresh temporary directory. No background service or device access.

#![forbid(unsafe_code)]
#![deny(clippy::unwrap_used)]

mod fixture;
mod history;

use fixture::{installed, replay, A, HISTORY, MINUTE, NOON, WINDOW};
use history::{interval, read, Binding, Pool, Record, Resolution, Status, LIMITS};
use hourwing_tablet_contract::SampleValue;

fn utc(ms: i64) -> String {
    format!("{:02}:{:02}", ms / MINUTE / 60, ms / MINUTE % 60)
}

fn show(
    pool: &Pool,
    binding: Binding<'_>,
    name: &str,
    records: &[Record<'_>],
) -> Result<(), Box<dyn std::error::Error>> {
    let segments = read(pool, binding, WINDOW, records, LIMITS)
        .map_err(|error| format!("equipment history failed: {error:?}"))?;
    println!("\n{name}");
    for segment in segments {
        let pack = match segment.pack {
            Resolution::Known(pack) => pack.serial,
            Resolution::Unknown => "unknown",
            Resolution::Conflict => "conflict",
        };
        let status = match segment.inspection {
            Resolution::Known(Status::Pending) => "pending",
            Resolution::Known(Status::Cleared) => "cleared",
            Resolution::Unknown => "unknown",
            Resolution::Conflict => "conflict",
        };
        println!(
            "[{}, {}) UTC  inventory pack={pack}  inspection={status}",
            utc(segment.valid.from_ms),
            utc(segment.valid.until_ms),
        );
        for row in segment.samples {
            let SampleValue::Float(celsius) = row.value else {
                return Err("expected a scalar temperature".into());
            };
            println!(
                "  {}  {celsius:.1} °C  committed batch {}",
                utc(row.timestamp_ms),
                row.origin.tablet_seq
            );
        }
    }
    Ok(())
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let root = tempfile::tempdir()?;
    let (pool, binding) = replay(root.path())?;
    let cell = binding.cell;
    println!(
        "Cell {} from {} in scope {}, series {}. The 11:59 reading arrived at 12:03 UTC.",
        cell.serial, cell.issuer, cell.scope.0, binding.series_id.0
    );
    show(&pool, binding, "Noon move", &HISTORY)?;
    let mut gap = HISTORY;
    gap[0].valid.until_ms = NOON - 2 * MINUTE;
    show(&pool, binding, "Missing assignment", &gap)?;
    let mut conflict = HISTORY.to_vec();
    conflict.push(installed(A, interval(NOON, NOON + MINUTE)));
    show(&pool, binding, "Conflicting assignments", &conflict)
}
