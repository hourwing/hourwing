// SPDX-License-Identifier: Apache-2.0
//! Verify the tablets exercised by the 15-second HTTP 204 cohort of an R-22 run.

use hourwing_cluster::control_plane::{CpReplicatedCatalog, SerScopePlacement};
use hourwing_remote::{snappy_decompress, visit_series_and_metadata, ProtoError, SeriesBuf};
use hourwing_tablet_contract::{
    encode_canonical_label_bytes, route_shared_slot, select_shared_macro_subset,
    validate_canonical_labels, CanonicalLabel, ScopeId,
};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, BTreeSet};
use std::error::Error;
use std::fs::{self, File};
use std::io::{Read, Seek, SeekFrom};
use std::path::Path;

const TABLETS: u16 = 32;
const SLOTS_PER_TABLET: u16 = 128;
const WINDOW_NS: u64 = 15_000_000_000;

#[derive(Deserialize)]
struct Run {
    route_keys: Vec<String>,
    route_shared_k: u16,
}

#[derive(Deserialize)]
struct Replay {
    first_request: usize,
    requests_planned: usize,
    manifest_sha256: String,
    requests_ok: usize,
    status_counts: BTreeMap<String, usize>,
    r02_ack_ns_by_request: Vec<u64>,
}

#[derive(Deserialize)]
struct DiskState {
    catalog: CpReplicatedCatalog,
}

#[derive(Default, Serialize)]
struct Witness {
    timely_204_requests: usize,
    witness_request_indices: Vec<usize>,
    tablets: BTreeSet<u16>,
}

fn read_json<T: serde::de::DeserializeOwned>(path: &Path) -> Result<T, Box<dyn Error>> {
    Ok(serde_json::from_slice(&fs::read(path)?)?)
}

fn request_tablets(
    payloads: &mut File,
    index: &[u8],
    request: usize,
    scope: ScopeId,
    macro_segments: &[u16],
) -> Result<BTreeSet<u16>, Box<dyn Error>> {
    let start = request.checked_mul(16).ok_or("invalid request index")?;
    let entry = index
        .get(start..)
        .and_then(|tail| tail.get(..16))
        .ok_or("missing request")?;
    let offset = u64::from_le_bytes(entry[..8].try_into()?);
    let size = u32::from_le_bytes(entry[8..12].try_into()?);
    let mut buffer = vec![0; size as usize];
    payloads.seek(SeekFrom::Start(offset))?;
    let mut size_prefix = [0; 4];
    payloads.read_exact(&mut size_prefix)?;
    if u32::from_le_bytes(size_prefix) != size {
        return Err("request size differs from its corpus index".into());
    }
    payloads.read_exact(&mut buffer)?;
    let mut raw = Vec::new();
    snappy_decompress(&buffer, 64 << 20, &mut raw)?;

    let mut tablets = BTreeSet::new();
    visit_series_and_metadata(
        &raw,
        &mut SeriesBuf::default(),
        |series, _| {
            if series.samples.is_empty() && series.histograms.is_empty() {
                return Ok(());
            }
            let mut labels = series
                .labels
                .iter()
                .filter(|label| !label.value.is_empty())
                .map(|label| {
                    let name =
                        std::str::from_utf8(label.name).map_err(|_| ProtoError("non-UTF8 name"))?;
                    let value = std::str::from_utf8(label.value)
                        .map_err(|_| ProtoError("non-UTF8 value"))?;
                    Ok(CanonicalLabel {
                        name: name.to_owned(),
                        value: value.to_owned(),
                    })
                })
                .collect::<Result<Vec<_>, ProtoError>>()?;
            labels.sort_unstable_by(|a, b| a.name.cmp(&b.name));
            validate_canonical_labels(&labels)
                .map_err(|_| ProtoError("invalid canonical labels"))?;
            let slot = route_shared_slot(
                scope,
                &encode_canonical_label_bytes(&labels),
                macro_segments,
                SLOTS_PER_TABLET,
            )
            .map_err(|_| ProtoError("invalid shared route"))?;
            tablets.insert(slot.0 / SLOTS_PER_TABLET + 1);
            Ok(())
        },
        None,
    )?;
    Ok(tablets)
}

fn main() -> Result<(), Box<dyn Error>> {
    let args = std::env::args_os().skip(1).collect::<Vec<_>>();
    let [corpus, run] = args.as_slice() else {
        return Err("usage: r22_confirmed_tablets CORPUS_DIR ARM_DIR".into());
    };
    let corpus = Path::new(corpus);
    let run = Path::new(run);
    let config: Run = read_json(&run.join("aggregate.json"))?;
    if !(1..=2).contains(&config.route_keys.len()) {
        return Err("expected one or two measured RouteKeys".into());
    }
    let manifest: serde_json::Value = read_json(&corpus.join("manifest.json"))?;
    let per_round = manifest["requests_per_round"]
        .as_u64()
        .filter(|&count| count > 0)
        .ok_or("missing requests_per_round")? as usize;
    let series = manifest["active_series"]
        .as_u64()
        .ok_or("missing active_series")?;
    let size = run.join(series.to_string());
    let receipts: serde_json::Value = read_json(&size.join("rf2-end.json"))?;
    let nodes = receipts["nodes"]
        .as_object()
        .ok_or("missing node receipts")?;
    if nodes.len() != 3 {
        return Err("expected three Raft voters in the receipt".into());
    }
    let disks = (1..=3)
        .map(|node| {
            read_json::<DiskState>(
                &size
                    .join("processes")
                    .join(format!("data-{node}"))
                    .join("raft-state.json"),
            )
        })
        .collect::<Result<Vec<_>, _>>()?;
    let routes = config
        .route_keys
        .iter()
        .map(|key| {
            let id = nodes
                .get("1")
                .and_then(|node| node["raft"]["routes"][key].as_u64())
                .ok_or("measured RouteKey absent from Raft")?;
            if !nodes
                .values()
                .all(|node| node["raft"]["routes"][key].as_u64() == Some(id))
            {
                return Err("nodes disagree on the measured RouteKey".into());
            }
            let scope = ScopeId(u32::try_from(id)?);
            let applied = disks
                .first()
                .and_then(|disk| disk.catalog.scope_placements.get(&scope.0));
            let Some(&SerScopePlacement::Shared { k }) = applied else {
                return Err("Raft did not apply a shared width for the measured RouteKey".into());
            };
            if k != config.route_shared_k
                || !disks.iter().all(|disk| {
                    disk.catalog.route_key_to_scope.get(key) == Some(&scope.0)
                        && disk.catalog.scope_placements.get(&scope.0) == applied
                })
            {
                return Err(
                    "applied Raft placement differs from the measured RouteKey width".into(),
                );
            }
            let subset = select_shared_macro_subset(scope, TABLETS, k)?;
            Ok((scope, subset))
        })
        .collect::<Result<Vec<_>, Box<dyn Error>>>()?;
    let index = fs::read(corpus.join("index.bin"))?;
    let mut payloads = File::open(corpus.join("payloads.bin"))?;
    let mut hash = Sha256::new();
    std::io::copy(&mut payloads, &mut hash)?;
    let payload_sha256 = format!("{:x}", hash.finalize());
    if manifest["payloads_sha256"].as_str() != Some(payload_sha256.as_str()) {
        return Err("corpus payload hash differs from the manifest".into());
    }
    let mut windows = BTreeMap::new();
    for number in 1..=3 {
        let directory = size.join(format!("window-{number}"));
        let replay: Replay = read_json(&directory.join("replay.json"))?;
        if replay.first_request != number * per_round
            || replay.requests_planned != per_round
            || replay.r02_ack_ns_by_request.len() != per_round
            || replay.manifest_sha256 != payload_sha256
        {
            return Err("receipt does not cover the expected replay window and corpus".into());
        }
        if replay.status_counts.get("204").copied().unwrap_or(0) != replay.requests_ok
            || replay
                .r02_ack_ns_by_request
                .iter()
                .filter(|&&ack| ack > 0)
                .count()
                != replay.requests_ok
        {
            return Err("per-request ACKs do not match HTTP 204 counts".into());
        }
        let receipts: serde_json::Value = read_json(&directory.join("resources-and-acks.json"))?;
        let committed: BTreeSet<u16> =
            serde_json::from_value(receipts["wal_advanced_tablets"].clone())?;
        let mut witnesses = BTreeMap::<_, Witness>::new();
        for (index_in_round, ack) in replay.r02_ack_ns_by_request.into_iter().enumerate() {
            if ack == 0 || ack >= WINDOW_NS {
                continue;
            }
            let route = index_in_round % routes.len();
            let (scope, subset) = &routes[route];
            let witness = witnesses.entry(&config.route_keys[route]).or_default();
            witness.timely_204_requests += 1;
            if witness.tablets.len() < subset.len() {
                let request = replay.first_request + index_in_round;
                let tablets = request_tablets(&mut payloads, &index, request, *scope, subset)?;
                if !tablets.is_subset(&committed) {
                    return Err("an ACK cohort tablet did not advance its committed WAL".into());
                }
                if !tablets.is_subset(&witness.tablets) {
                    witness.witness_request_indices.push(request);
                    witness.tablets.extend(tablets);
                }
            }
        }
        windows.insert(number, witnesses);
    }
    println!("{}", serde_json::to_string_pretty(&windows)?);
    Ok(())
}
