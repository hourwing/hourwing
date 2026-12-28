// SPDX-License-Identifier: Apache-2.0
//! Opt in to archived temperatures for the same offline maintenance join.

use super::{Evidence, Grant, Maintenance};
use crate::history::{tiered, Binding, Interval, Record};
use hourwing_faultfs::RealFs;
use hourwing_tablet_contract::{ReadWatermark, SimClock};
use hourwing_tablet_store::{
    l1_part::cold::{ArchivedPart, ColdTier, PartObjects},
    store_pool::cold_index::window::ColdWindowAccess,
    SharedPoolLock,
};
use std::collections::BTreeMap;

/// The temperature reader's pack grants are independent of the event grant.
pub struct Archive<'a, S> {
    pub packs: &'a [tiered::PackGrant<'a>],
    pub limits: tiered::Limits,
    pub tier: &'a mut ColdTier<S>,
    pub receipts: &'a BTreeMap<u64, ArchivedPart>,
}

#[derive(Debug, PartialEq, Eq)]
pub enum Error {
    Events(super::Error),
    Temperature(tiered::Error),
}

#[derive(Debug, PartialEq)]
pub struct Reading<'a> {
    /// This committed cut applies to the temperatures only.
    pub watermark: ReadWatermark,
    pub object_gets: u64,
    pub l1: ColdWindowAccess,
    pub evidence: Vec<Evidence<'a>>,
}

/// Validate all maintenance input before authorizing one full-window read.
/// Events never select a series or a pack, even when a period has no samples.
pub fn read<'a, S: PartObjects>(
    pool: &impl SharedPoolLock<RealFs, SimClock>,
    binding: Binding<'a>,
    window: Interval,
    records: &[Record<'a>],
    grant: Grant<'_>,
    events: &[Maintenance<'a>],
    archive: Archive<'_, S>,
) -> Result<Reading<'a>, Error> {
    let (timeline, unique) =
        super::preflight(binding, window, records, grant, events).map_err(Error::Events)?;
    let history = tiered::prepare(
        pool,
        binding,
        window,
        records,
        archive.packs,
        archive.limits,
    )
    .and_then(|request| request.read(pool, archive.tier, archive.receipts))
    .map_err(Error::Temperature)?;
    Ok(Reading {
        watermark: history.watermark,
        object_gets: history.object_gets,
        l1: history.l1,
        evidence: super::merge(&timeline, unique, history.segments).map_err(Error::Events)?,
    })
}
