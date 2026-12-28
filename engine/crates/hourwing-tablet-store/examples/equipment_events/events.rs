// SPDX-License-Identifier: Apache-2.0
//! Offline join for one authorized cell. Only the temperatures come from storage.
//! The caller supplies authenticated source identities, grants and observations.
//! An event cannot select a series, name a pack or change an inspection result.

#[path = "events/tiered.rs"]
#[allow(dead_code)] // Opt-in only. Ordinary reads never need an archive.
pub mod tiered;

use crate::history::{self, Asset, Binding, Fact, Interval, Pool, ReadError, Record, Segment};
use hourwing_tablet_contract::equipment_history::Timeline;
use hourwing_tablet_contract::SampleValue;
use std::mem::{size_of, size_of_val};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Action {
    Inspection,
    Calibration,
}

/// Within this cell, (source, id) identifies one immutable observation.
/// The source supplies both times on one UTC clock in milliseconds. Its
/// receipt can follow occurrence by any delay and says nothing about storage.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Maintenance<'a> {
    pub cell: Asset<'a>,
    pub source: &'a str,
    pub id: &'a str,
    pub action: Action,
    pub occurred_ms: i64,
    pub received_ms: i64,
}

#[derive(Clone, Copy, Debug)]
pub struct PackGrant<'a> {
    pub pack: Asset<'a>,
    pub valid: Interval,
}

/// The independent event grant binds all listed sources to this exact cell
/// for the entire query. Pack authorization can be narrower at a move.
#[derive(Clone, Copy, Debug)]
pub struct Grant<'a> {
    pub cell: Asset<'a>,
    pub valid: Interval,
    pub sources: &'a [&'a str],
    pub packs: &'a [PackGrant<'a>],
}

#[derive(Debug, PartialEq)]
pub struct Evidence<'a> {
    pub segment: Segment<'a>,
    /// Separate from samples. Empty collections mean no evidence supplied/read.
    pub events: Vec<Maintenance<'a>>,
}

#[derive(Debug, PartialEq, Eq)]
pub enum Error {
    Unauthorized,
    IncompleteGrant,
    InvalidIdentity,
    InvalidTime,
    ConflictingEvent,
    NonScalar,
    Budget,
    History(ReadError),
}

// Count all rows and their inline bytes plus every referenced string, including
// duplicates and out-of-window input. Each side has a single allowance across
// all sources, packs and periods. The existing selected read has its own caps.
struct Remaining {
    rows: usize,
    bytes: usize,
}

impl Remaining {
    fn charge(&mut self, bytes: usize) -> Result<(), Error> {
        self.bytes = self.bytes.checked_sub(bytes).ok_or(Error::Budget)?;
        Ok(())
    }

    fn rows<T>(&mut self, values: &[T]) -> Result<(), Error> {
        self.rows = self.rows.checked_sub(values.len()).ok_or(Error::Budget)?;
        self.charge(size_of_val(values))
    }

    fn key(&mut self, value: &str) -> Result<(), Error> {
        if value.len() > 128 {
            return Err(Error::Budget);
        }
        self.charge(value.len())?;
        if value.trim().is_empty() || value.chars().any(char::is_control) {
            return Err(Error::InvalidIdentity);
        }
        Ok(())
    }

    fn asset(&mut self, asset: Asset<'_>) -> Result<(), Error> {
        self.key(asset.issuer)?;
        self.key(asset.serial)
    }

    fn event(&mut self, event: &Maintenance<'_>) -> Result<(), Error> {
        self.asset(event.cell)?;
        self.key(event.source)?;
        self.key(event.id)
    }
}

fn covers(grant: Interval, span: Interval) -> bool {
    grant.from_ms <= span.from_ms && span.until_ms <= grant.until_ms
}

fn same_issuer(pack: Asset<'_>, cell: Asset<'_>) -> bool {
    pack.scope == cell.scope && pack.issuer == cell.issuer
}

fn authorize(
    binding: Binding<'_>,
    window: Interval,
    records: &[Record<'_>],
    grant: Grant<'_>,
    events: &[Maintenance<'_>],
) -> Result<(), Error> {
    let mut input = Remaining {
        rows: 64,
        bytes: 12 * 1024,
    };
    input.charge(size_of_val(&binding) + size_of_val(&window) + size_of_val(&grant))?;
    input.rows(records)?;
    input.rows(grant.packs)?;
    input.rows(grant.sources)?;
    input.rows(events)?;
    input.asset(binding.cell)?;
    input.asset(grant.cell)?;
    if binding.cell != grant.cell || grant.cell.scope.is_reserved() {
        return Err(Error::Unauthorized);
    }
    if grant.sources.is_empty() || !covers(grant.valid, window) || !covers(binding.valid, window) {
        return Err(Error::IncompleteGrant);
    }
    for source in grant.sources {
        input.key(source)?;
    }
    for entry in grant.packs {
        input.asset(entry.pack)?;
        if !same_issuer(entry.pack, grant.cell) {
            return Err(Error::Unauthorized);
        }
        if entry.valid.from_ms >= entry.valid.until_ms {
            return Err(Error::IncompleteGrant);
        }
    }
    for record in records {
        input.asset(record.cell)?;
        if record.cell != grant.cell {
            return Err(Error::Unauthorized);
        }
        if let Fact::InstalledIn { pack, lifetime } = record.fact {
            input.asset(pack)?;
            if !same_issuer(pack, grant.cell) {
                return Err(Error::Unauthorized);
            }
            // Check every active claim, including both sides of a conflict.
            let valid = record.valid;
            let active = history::interval(
                valid.from_ms.max(lifetime.from_ms).max(window.from_ms),
                valid.until_ms.min(lifetime.until_ms).min(window.until_ms),
            );
            if active.from_ms < active.until_ms
                && !grant
                    .packs
                    .iter()
                    .any(|g| g.pack == pack && covers(g.valid, active))
            {
                return Err(Error::IncompleteGrant);
            }
        }
    }
    for event in events {
        input.event(event)?;
        if event.cell != grant.cell || !grant.sources.contains(&event.source) {
            return Err(Error::Unauthorized);
        }
        // Receipt may be after the query or the event grant has ended.
        if !(grant.valid.from_ms..grant.valid.until_ms).contains(&event.occurred_ms) {
            return Err(Error::Unauthorized);
        }
        if event.received_ms < event.occurred_ms {
            return Err(Error::InvalidTime);
        }
    }
    Ok(())
}

/// Validate the full input, including replays and out-of-window records.
/// All supplied events must be authorized at occurrence. An authorized event
/// outside the query is omitted. Any error rejects the whole result.
pub fn read<'a>(
    pool: &Pool,
    binding: Binding<'a>,
    window: Interval,
    records: &[Record<'a>],
    grant: Grant<'_>,
    events: &[Maintenance<'a>],
) -> Result<Vec<Evidence<'a>>, Error> {
    let (timeline, unique) = preflight(binding, window, records, grant, events)?;
    let segments =
        history::read(pool, binding, window, records, history::LIMITS).map_err(Error::History)?;
    merge(&timeline, unique, segments)
}

fn preflight<'a>(
    binding: Binding<'a>,
    window: Interval,
    records: &[Record<'a>],
    grant: Grant<'_>,
    events: &[Maintenance<'a>],
) -> Result<(Timeline<'a>, Vec<Maintenance<'a>>), Error> {
    authorize(binding, window, records, grant, events)?;
    // Detect contradictions before window filtering. A replay must agree on
    // the whole observation, including its original receipt and action.
    let mut unique = events.to_vec();
    unique.sort_unstable_by_key(|e| (e.source, e.id));
    unique.dedup();
    if unique
        .windows(2)
        .any(|pair| pair[0].source == pair[1].source && pair[0].id == pair[1].id)
    {
        return Err(Error::ConflictingEvent);
    }

    // Resolve the same inputs as the original read, using its exact period
    // indices. Keep every original segment, even with no temperature or event.
    let timeline = Timeline::resolve(binding.cell, binding.valid, window, records)
        .map_err(|error| Error::History(error.into()))?;
    Ok((timeline, unique))
}

fn merge<'a>(
    timeline: &Timeline<'a>,
    mut unique: Vec<Maintenance<'a>>,
    segments: Vec<Segment<'a>>,
) -> Result<Vec<Evidence<'a>>, Error> {
    let mut output = Remaining {
        rows: 64,
        bytes: 8 * 1024,
    };
    output.charge(size_of::<Vec<Evidence<'_>>>())?;
    let mut result = Vec::with_capacity(segments.len());
    for segment in segments {
        let row = Evidence {
            segment,
            events: Vec::new(),
        };
        output.rows(std::slice::from_ref(&row))?;
        if let history::Resolution::Known(pack) = row.segment.pack {
            output.asset(pack)?;
        }
        output.rows(&row.segment.samples)?;
        if row
            .segment
            .samples
            .iter()
            .any(|s| !matches!(s.value, SampleValue::Float(_)))
        {
            return Err(Error::NonScalar);
        }
        result.push(row);
    }

    // Stable sorting leaves ties in source/ID display order, with no claim
    // about execution order between simultaneous events or samples.
    unique.sort_by_key(|event| event.occurred_ms);
    for event in unique {
        if let Some((index, period)) = timeline.at(event.occurred_ms) {
            let row = result
                .get_mut(index)
                .filter(|row| row.segment.valid == period.valid)
                .ok_or(Error::History(ReadError::Interval))?;
            output.rows(std::slice::from_ref(&event))?;
            output.event(&event)?;
            row.events.push(event);
        }
    }
    Ok(result)
}
