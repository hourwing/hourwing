// SPDX-License-Identifier: Apache-2.0
//! Offline opt-in stdin capture entry for `ServiceLinks::observed_as_of(...).resolve_capture`.
//! Reads one bounded raw `kube_flow_history` observation JSON array directly from
//! trusted local host stdin without re-encoding or supplementing grants, reusing
//! the paired watch captures, fixed grants and disposable local tablet pool from
//! `observed_batch`. No external requests are issued.

use super::links::Budget;
use super::observed_batch::{
    import_watch_capture, open_observed_pool, parse_args, watch_grant, write_json, FLOW_GRANT,
};
use super::{LOGS, TRACES};
use hourwing_cluster::entity_links::{LinkError, Signals};
use std::error::Error;
use std::io::{Read, Write};

pub const MAX_INPUT_BYTES: usize = 256 << 10;

const USAGE: &str = "usage: kube_service_links --enable --observed-capture [AS_OF_MS KEEP_ALIVE_SECONDS] [--revoke-last]";

fn read_bounded(reader: impl Read) -> Result<Vec<u8>, Box<dyn Error>> {
    let mut bytes = Vec::new();
    reader
        .take((MAX_INPUT_BYTES as u64).saturating_add(1))
        .read_to_end(&mut bytes)?;
    if bytes.len() > MAX_INPUT_BYTES {
        return Err(format!("observed capture rejected: {:?}", LinkError::Budget).into());
    }
    Ok(bytes)
}

pub fn run(args: &[String], input: impl Read, out: impl Write) -> Result<(), Box<dyn Error>> {
    let parsed = parse_args(args, USAGE)?;
    let raw = read_bounded(input)?;
    let capture = import_watch_capture()?;
    let links = capture
        .register(&[LOGS, TRACES])
        .map_err(|e| format!("registration rejected: {e:?}"))?;
    let (_root, pool) = open_observed_pool()?;
    let batch = links
        .observed_as_of(parsed.as_of_ms, parsed.keep_alive_seconds)
        .resolve_capture(
            &watch_grant(parsed.revoke_last)?,
            FLOW_GRANT,
            &pool,
            &raw,
            Signals::Both,
            Budget::MAX,
        )
        .map_err(|e| format!("observed capture planning failed: {e:?}"))?;
    write_json(&batch, out)
}
