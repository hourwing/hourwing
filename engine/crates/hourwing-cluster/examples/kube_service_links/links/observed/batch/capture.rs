// SPDX-License-Identifier: Apache-2.0
//! Recover the original positions of one flow capture after strict resolution.

use super::{event_id, flow, prepare_event, Capture, EventId, FlowGrant, Grant, Prepared, Result};
use hourwing_cluster::entity_links::LinkError;
use std::collections::BTreeMap;
use std::time::Duration;

pub(super) fn prepare_capture<'a>(
    capture: &'a Capture<'a>,
    grant: &Grant<'_>,
    source: FlowGrant<'_>,
    input: &[u8],
    remaining: impl Fn() -> Result<Duration>,
) -> Result<Vec<Prepared<'a>>> {
    if input.len() > flow::MAX_INPUT_BYTES {
        return Err(LinkError::Budget);
    }
    if source.owner != capture.owner || grant.owner != capture.owner {
        return Err(LinkError::Forbidden);
    }
    remaining()?;
    // Pass the original bytes, including every duplicate field, to the flow
    // decoder. It checks MAX_EVENTS and authorizes every row before sorting,
    // rejects conflicting IDs and resolves only the distinct observations.
    let events = flow::resolve(source, &capture.services, &capture.pods, input)?;
    if events.is_empty() {
        return Err(LinkError::InvalidInput);
    }
    remaining()?;
    // Read only positions from the same validated bytes. No reconstructed
    // single-row arrays, and no inference from timestamps or socket pairs.
    let ids: Vec<EventId> = serde_json::from_slice(input).map_err(|_| LinkError::InvalidInput)?;
    let mut positions: BTreeMap<String, Vec<usize>> = BTreeMap::new();
    for (index, row) in ids.into_iter().enumerate() {
        positions.entry(row.event_id).or_default().push(index);
    }
    let mut members_left = flow::MAX_MEMBERS;
    let mut prepared = Vec::with_capacity(events.len());
    for event in events {
        remaining()?;
        let indices = positions
            .remove(&event_id(&event.observation)?)
            .ok_or(LinkError::Unknown)?;
        prepared.push(prepare_event(grant, event, indices, &mut members_left)?);
    }
    if !positions.is_empty() {
        return Err(LinkError::Unknown);
    }
    prepared.sort_unstable_by_key(|item| item.source_indices.first().copied());
    Ok(prepared)
}
