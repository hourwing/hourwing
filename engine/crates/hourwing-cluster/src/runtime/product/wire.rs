// SPDX-License-Identifier: Apache-2.0
//! Compact binary codecs for high-throughput `PRIMARY_WRITE` and `REPLICATE` peer RPC bodies.
//!
//! Avoiding `serde_json` on the write hot path eliminates JSON key overhead and prevents
//! `serialize_bytes` from expanding binary sample encodings into JSON integer arrays.

use super::{PeerSeries, PeerView, ProductReadTicket, ReadReply, ReplicateWrite, TicketLease};
use crate::memory::{QueryBusy, QueryMemory, QueryReservation};
use crate::runtime::{
    histogram_bytes, label_bytes, reserve_one, ClusterHttpError, InspectionStats, StreamReadBudget,
};
use crate::runtime::{
    RoutedExemplar, RoutedSampleItem, RoutedSamples, RoutedSeriesBatch, RoutedTabletWrite,
};
use hourwing_encoding::varint::{put_len_bytes, put_uvarint, put_varint, Reader};
#[cfg(test)]
use hourwing_tablet_contract::{decode_packed_canonical_labels, TimedExemplar};
use hourwing_tablet_contract::{
    encode_canonical_label_bytes_into, validate_exemplar_labels, CanonicalLabel, Epoch,
    MonoInstant, NodeId, ReadExecutionTicket, ReadWatermark, ScopeGroupId, ScopeId, SeriesDef,
    SlotId, SubBatchId, TabletId, TabletSeq, TimeRange,
};
use hourwing_tablet_store::codec::{
    decode_replicate_samples, decode_sample_value, decode_timed_exemplar, decode_timed_sample,
    encode_compact_float_samples_limited, encode_sample_value, encode_timed_exemplar,
    encode_timed_sample, encode_timed_samples,
};
use hourwing_tablet_store::{ReplicateSamples, COMPACT_FLOAT_MAX_BATCH, COMPACT_FLOAT_MIN_BATCH};
use parking_lot::Mutex;
use serde::Deserialize;
use std::io;
use std::sync::Arc;

const PRIMARY_WRITE_MAGIC_V1: &[u8; 5] = b"HWPW\x01";
const PRIMARY_WRITE_MAGIC_V2: &[u8; 5] = b"HWPW\x02";
const PRIMARY_WRITE_MAGIC_V3: &[u8; 5] = b"HWPW\x03";
const REPLICATE_MAGIC: &[u8; 5] = b"HWRP\x01";
const REPLICATE_MAGIC_V2: &[u8; 5] = b"HWRP\x02";
const READ_REPLY_MAGIC: &[u8; 5] = b"HWRD\x01";
const INSPECTION_REPLY_MAGIC: &[u8; 5] = b"HWRD\x02";
const READ_BATCH_REPLY_MAGIC: &[u8; 5] = b"HWRB\x01";
const READ_BATCH_STATUS_OK: u8 = 0;
const READ_BATCH_STATUS_TABLET_ERR: u8 = 1;
const READ_BATCH_HEADER_LEN: usize = READ_BATCH_REPLY_MAGIC.len() + 2;
pub(super) const MAX_READ_BATCH_TARGETS: usize = 64;
const MAX_LABELS_PER_SERIES: usize = 512;

fn too_large() -> io::Error {
    io::Error::new(
        io::ErrorKind::FileTooLarge,
        "peer request exceeds frame limit",
    )
}

fn check_limit(buf: &[u8], start: usize, limit: usize) -> io::Result<()> {
    if buf.len().saturating_sub(start) > limit {
        return Err(too_large());
    }
    Ok(())
}

pub(super) fn is_binary_primary_write(bytes: &[u8]) -> bool {
    bytes.starts_with(PRIMARY_WRITE_MAGIC_V3)
        || bytes.starts_with(PRIMARY_WRITE_MAGIC_V2)
        || bytes.starts_with(PRIMARY_WRITE_MAGIC_V1)
}

pub(super) fn is_binary_replicate(bytes: &[u8]) -> bool {
    bytes.starts_with(REPLICATE_MAGIC_V2) || bytes.starts_with(REPLICATE_MAGIC)
}

pub(super) fn is_binary_read_reply(bytes: &[u8]) -> bool {
    bytes.starts_with(READ_REPLY_MAGIC) || bytes.starts_with(INSPECTION_REPLY_MAGIC)
}

pub(super) fn is_binary_read_batch_reply(bytes: &[u8]) -> bool {
    bytes.starts_with(READ_BATCH_REPLY_MAGIC)
}

pub(super) fn estimate_primary_writes_len(subs: &[RoutedTabletWrite]) -> usize {
    PRIMARY_WRITE_MAGIC_V2.len()
        + 16
        + subs
            .iter()
            .map(|sub| {
                // Capacity hint only. Probe at most 16 series across a large tablet
                // instead of walking every cache line twice for single-point writes.
                // Mixed batches can outgrow the hint. The encoder still checks the
                // actual bytes against the frame limit after every series.
                let series = &sub.series;
                let samples = if series.len() >= 256
                    && series
                        .iter()
                        .step_by(series.len().div_ceil(16))
                        .all(|s| s.samples.len() == 1)
                {
                    series.len()
                } else {
                    sub.sample_count()
                };
                128 + sub.label_arena.len()
                    + series.len().saturating_mul(12)
                    + samples.saturating_mul(24)
                    + sub.exemplars.len().saturating_mul(128)
            })
            .sum::<usize>()
}

pub(super) fn encode_primary_writes_into(
    subs: &[RoutedTabletWrite],
    out: &mut Vec<u8>,
    limit: usize,
) -> io::Result<()> {
    let start = out.len();
    let has_exemplars = subs.iter().any(|sub| !sub.exemplars.is_empty());
    out.extend_from_slice(if has_exemplars {
        PRIMARY_WRITE_MAGIC_V3
    } else {
        PRIMARY_WRITE_MAGIC_V2
    });
    put_uvarint(out, subs.len() as u64);
    for sub in subs {
        put_uvarint(out, u64::from(sub.scope_group.0));
        put_uvarint(out, sub.tablet_id.0);
        put_uvarint(out, sub.epoch.0);
        put_uvarint(out, sub.primary_node.0);
        match sub.secondary_node {
            Some(node) => {
                out.push(1);
                put_uvarint(out, node.0);
            }
            None => out.push(0),
        }
        put_uvarint(out, u64::from(sub.scope_id.0));
        out.extend_from_slice(&sub.sub_batch_id.0.to_le_bytes());
        out.extend_from_slice(&sub.payload_sha256);
        put_len_bytes(out, &sub.label_arena);
        check_limit(out, start, limit)?;
        put_uvarint(out, sub.series.len() as u64);
        for series in &sub.series {
            out.extend_from_slice(&series.slot.0.to_le_bytes());
            put_uvarint(out, u64::from(series.label_start));
            put_uvarint(out, u64::from(series.label_len));
            put_uvarint(out, series.samples.len() as u64);
            for sample in series.samples.iter() {
                put_varint(out, sample.timestamp_ms);
                put_varint(out, sample.start_timestamp_ms);
                encode_sample_value(out, &sample.value);
            }
            check_limit(out, start, limit)?;
        }
        if has_exemplars {
            put_uvarint(out, sub.exemplars.len() as u64);
            for ex in &sub.exemplars {
                put_uvarint(out, u64::from(ex.series_idx));
                put_varint(out, ex.timestamp_ms);
                out.extend_from_slice(&ex.value.to_bits().to_le_bytes());
                put_uvarint(out, ex.labels.len() as u64);
                for lbl in &ex.labels {
                    put_len_bytes(out, lbl.name.as_bytes());
                    put_len_bytes(out, lbl.value.as_bytes());
                }
                check_limit(out, start, limit)?;
            }
        }
        check_limit(out, start, limit)?;
    }
    check_limit(out, start, limit)?;
    Ok(())
}

#[cfg(test)]
pub(super) fn encode_primary_writes(
    subs: &[RoutedTabletWrite],
    limit: usize,
) -> io::Result<Vec<u8>> {
    let mut out =
        Vec::with_capacity(estimate_primary_writes_len(subs).min(limit.saturating_add(1)));
    encode_primary_writes_into(subs, &mut out, limit)?;
    Ok(out)
}

pub(super) fn decode_primary_writes(bytes: &[u8]) -> Result<Vec<RoutedTabletWrite>, String> {
    if let Some(body) = bytes.strip_prefix(PRIMARY_WRITE_MAGIC_V3) {
        return decode_primary_writes_v2_or_v3(body, true);
    }
    if let Some(body) = bytes.strip_prefix(PRIMARY_WRITE_MAGIC_V2) {
        return decode_primary_writes_v2_or_v3(body, false);
    }
    if let Some(body) = bytes.strip_prefix(PRIMARY_WRITE_MAGIC_V1) {
        return decode_primary_writes_v1(body);
    }
    Err("invalid binary primary write magic".to_owned())
}

fn decode_primary_writes_v2_or_v3(
    body: &[u8],
    with_exemplars: bool,
) -> Result<Vec<RoutedTabletWrite>, String> {
    let mut reader = Reader::new(body);
    let sub_count = read_count(&mut reader, "primary write count")?;
    let mut subs = Vec::with_capacity(sub_count.min(256));
    for _ in 0..sub_count {
        let scope_group = ScopeGroupId(read_u32_varint(&mut reader, "scope_group")?);
        let tablet_id = TabletId(read_u64_varint(&mut reader, "tablet_id")?);
        let epoch = Epoch(read_u64_varint(&mut reader, "epoch")?);
        let primary_node = NodeId(read_u64_varint(&mut reader, "primary_node")?);
        let secondary_node = match read_u8(&mut reader, "secondary flag")? {
            0 => None,
            1 => Some(NodeId(read_u64_varint(&mut reader, "secondary_node")?)),
            _ => return Err("invalid secondary node flag".to_owned()),
        };
        let scope_id = ScopeId(read_u32_varint(&mut reader, "scope_id")?);
        let id_bytes: [u8; 16] = reader
            .bytes(16)
            .map_err(|e| format!("sub_batch_id: {e}"))?
            .try_into()
            .map_err(|_| "sub_batch_id length".to_owned())?;
        let sub_batch_id = SubBatchId(u128::from_le_bytes(id_bytes));
        let payload_sha256: [u8; 32] = reader
            .bytes(32)
            .map_err(|e| format!("payload_sha256: {e}"))?
            .try_into()
            .map_err(|_| "payload_sha256 length".to_owned())?;
        let label_arena = reader
            .len_bytes()
            .map_err(|e| format!("label_arena: {e}"))?
            .to_vec();
        let arena_len = label_arena.len();
        let series_count = read_count(&mut reader, "series count")?;
        let mut series = Vec::with_capacity(series_count.min(4096));
        for _ in 0..series_count {
            let slot_bytes: [u8; 2] = reader
                .bytes(2)
                .map_err(|e| format!("slot: {e}"))?
                .try_into()
                .map_err(|_| "slot length".to_owned())?;
            let slot = SlotId::new(u16::from_le_bytes(slot_bytes))
                .map_err(|e| format!("invalid slot: {e}"))?;
            let label_start = read_u32_varint(&mut reader, "label_start")?;
            let label_len = read_u32_varint(&mut reader, "label_len")?;
            let end = (label_start as usize)
                .checked_add(label_len as usize)
                .ok_or_else(|| "label span overflow".to_owned())?;
            if label_len == 0 || end > arena_len {
                return Err("label span out of bounds".to_owned());
            }
            let sample_count = read_count(&mut reader, "sample count")?;
            let samples = if sample_count == 1 {
                let timestamp_ms = reader.varint().map_err(|e| format!("timestamp_ms: {e}"))?;
                let start_timestamp_ms = reader
                    .varint()
                    .map_err(|e| format!("start_timestamp_ms: {e}"))?;
                let value = decode_sample_value(&mut reader).map_err(|e| e.to_string())?;
                RoutedSamples::One(RoutedSampleItem {
                    timestamp_ms,
                    start_timestamp_ms,
                    value,
                })
            } else {
                let mut vec = Vec::with_capacity(sample_count.min(1024));
                for _ in 0..sample_count {
                    let timestamp_ms = reader.varint().map_err(|e| format!("timestamp_ms: {e}"))?;
                    let start_timestamp_ms = reader
                        .varint()
                        .map_err(|e| format!("start_timestamp_ms: {e}"))?;
                    let value = decode_sample_value(&mut reader).map_err(|e| e.to_string())?;
                    vec.push(RoutedSampleItem {
                        timestamp_ms,
                        start_timestamp_ms,
                        value,
                    });
                }
                RoutedSamples::Many(vec)
            };
            series.push(RoutedSeriesBatch {
                slot,
                label_start,
                label_len,
                samples,
            });
        }
        let exemplars = if with_exemplars {
            let ex_count = read_count(&mut reader, "exemplar count")?;
            let mut exs = Vec::with_capacity(ex_count.min(1024));
            for _ in 0..ex_count {
                let series_idx = read_u32_varint(&mut reader, "exemplar series_idx")?;
                if (series_idx as usize) >= series.len() {
                    return Err("exemplar series_idx out of bounds".to_owned());
                }
                let timestamp_ms = reader
                    .varint()
                    .map_err(|e| format!("exemplar timestamp_ms: {e}"))?;
                let val_bytes: [u8; 8] = reader
                    .bytes(8)
                    .map_err(|e| format!("exemplar value: {e}"))?
                    .try_into()
                    .map_err(|_| "exemplar value length".to_owned())?;
                let value = f64::from_le_bytes(val_bytes);
                let lbl_count = read_count(&mut reader, "exemplar label count")?;
                if lbl_count > hourwing_tablet_contract::MAX_EXEMPLAR_LABEL_RUNES {
                    return Err("exemplar label count out of bounds".to_owned());
                }
                let mut labels = Vec::with_capacity(lbl_count);
                for _ in 0..lbl_count {
                    let name = read_utf8(&mut reader, "exemplar label name")?;
                    let val = read_utf8(&mut reader, "exemplar label value")?;
                    labels.push(CanonicalLabel::new(name, val).map_err(|e| e.to_string())?);
                }
                validate_exemplar_labels(&labels).map_err(|e| e.to_string())?;
                exs.push(RoutedExemplar {
                    series_idx,
                    timestamp_ms,
                    value,
                    labels,
                });
            }
            exs
        } else {
            Vec::new()
        };
        subs.push(RoutedTabletWrite {
            scope_group,
            tablet_id,
            epoch,
            primary_node,
            secondary_node,
            scope_id,
            sub_batch_id,
            payload_sha256,
            label_arena,
            series,
            exemplars,
        });
    }
    if reader.remaining() != 0 {
        return Err("trailing bytes in binary primary write".to_owned());
    }
    Ok(subs)
}

fn decode_primary_writes_v1(body: &[u8]) -> Result<Vec<RoutedTabletWrite>, String> {
    let mut reader = Reader::new(body);
    let sub_count = read_count(&mut reader, "primary write count")?;
    let mut subs = Vec::with_capacity(sub_count.min(256));
    for _ in 0..sub_count {
        let scope_group = ScopeGroupId(read_u32_varint(&mut reader, "scope_group")?);
        let tablet_id = TabletId(read_u64_varint(&mut reader, "tablet_id")?);
        let epoch = Epoch(read_u64_varint(&mut reader, "epoch")?);
        let primary_node = NodeId(read_u64_varint(&mut reader, "primary_node")?);
        let secondary_node = match read_u8(&mut reader, "secondary flag")? {
            0 => None,
            1 => Some(NodeId(read_u64_varint(&mut reader, "secondary_node")?)),
            _ => return Err("invalid secondary node flag".to_owned()),
        };
        let scope_id = ScopeId(read_u32_varint(&mut reader, "scope_id")?);
        let id_bytes: [u8; 16] = reader
            .bytes(16)
            .map_err(|e| format!("sub_batch_id: {e}"))?
            .try_into()
            .map_err(|_| "sub_batch_id length".to_owned())?;
        let sub_batch_id = SubBatchId(u128::from_le_bytes(id_bytes));
        let payload_sha256: [u8; 32] = reader
            .bytes(32)
            .map_err(|e| format!("payload_sha256: {e}"))?
            .try_into()
            .map_err(|_| "payload_sha256 length".to_owned())?;
        let series_count = read_count(&mut reader, "series count")?;
        let mut label_arena = Vec::with_capacity(series_count.min(4096).saturating_mul(160));
        let mut series = Vec::with_capacity(series_count.min(4096));
        for _ in 0..series_count {
            let slot_bytes: [u8; 2] = reader
                .bytes(2)
                .map_err(|e| format!("slot: {e}"))?
                .try_into()
                .map_err(|_| "slot length".to_owned())?;
            let slot = SlotId::new(u16::from_le_bytes(slot_bytes))
                .map_err(|e| format!("invalid slot: {e}"))?;
            let label_count = read_count(&mut reader, "label count")?;
            if label_count == 0 || label_count > MAX_LABELS_PER_SERIES {
                return Err("label count out of bounds".to_owned());
            }
            let label_start =
                u32::try_from(label_arena.len()).map_err(|_| "label arena overflow".to_owned())?;
            for _ in 0..label_count {
                let name = read_utf8(&mut reader, "label name")?;
                let value = read_utf8(&mut reader, "label value")?;
                if name.is_empty() || value.is_empty() {
                    return Err("canonical label name and value must be non-empty".to_owned());
                }
                label_arena.extend_from_slice(name.as_bytes());
                label_arena.push(0xff);
                label_arena.extend_from_slice(value.as_bytes());
                label_arena.push(0xff);
            }
            let label_len = u32::try_from(label_arena.len())
                .map_err(|_| "label arena overflow".to_owned())?
                - label_start;
            let sample_count = read_count(&mut reader, "sample count")?;
            let mut samples = Vec::with_capacity(sample_count.min(1024));
            for _ in 0..sample_count {
                let timestamp_ms = reader.varint().map_err(|e| format!("timestamp_ms: {e}"))?;
                let start_timestamp_ms = reader
                    .varint()
                    .map_err(|e| format!("start_timestamp_ms: {e}"))?;
                let value = decode_sample_value(&mut reader).map_err(|e| e.to_string())?;
                samples.push(RoutedSampleItem {
                    timestamp_ms,
                    start_timestamp_ms,
                    value,
                });
            }
            series.push(RoutedSeriesBatch {
                slot,
                label_start,
                label_len,
                samples: RoutedSamples::from_vec(samples),
            });
        }
        subs.push(RoutedTabletWrite {
            scope_group,
            tablet_id,
            epoch,
            primary_node,
            secondary_node,
            scope_id,
            sub_batch_id,
            payload_sha256,
            label_arena,
            series,
            exemplars: Vec::new(),
        });
    }
    if reader.remaining() != 0 {
        return Err("trailing bytes in binary primary write".to_owned());
    }
    Ok(subs)
}

#[derive(Deserialize)]
#[cfg_attr(test, derive(serde::Serialize))]
struct LegacyRoutedSeriesBatch {
    slot: SlotId,
    canonical_labels: Vec<CanonicalLabel>,
    samples: Vec<RoutedSampleItem>,
}

#[derive(Deserialize)]
#[cfg_attr(test, derive(serde::Serialize))]
pub(super) struct LegacyRoutedTabletWrite {
    scope_group: ScopeGroupId,
    tablet_id: TabletId,
    epoch: Epoch,
    primary_node: NodeId,
    secondary_node: Option<NodeId>,
    scope_id: ScopeId,
    sub_batch_id: SubBatchId,
    payload_sha256: [u8; 32],
    series: Vec<LegacyRoutedSeriesBatch>,
}

#[cfg(test)]
pub(super) fn to_legacy_primary_writes(subs: &[RoutedTabletWrite]) -> Vec<LegacyRoutedTabletWrite> {
    subs.iter()
        .map(|sub| LegacyRoutedTabletWrite {
            scope_group: sub.scope_group,
            tablet_id: sub.tablet_id,
            epoch: sub.epoch,
            primary_node: sub.primary_node,
            secondary_node: sub.secondary_node,
            scope_id: sub.scope_id,
            sub_batch_id: sub.sub_batch_id,
            payload_sha256: sub.payload_sha256,
            series: sub
                .series
                .iter()
                .map(|s| {
                    let packed = &sub.label_arena
                        [s.label_start as usize..(s.label_start + s.label_len) as usize];
                    LegacyRoutedSeriesBatch {
                        slot: s.slot,
                        canonical_labels: decode_packed_canonical_labels(packed).unwrap(),
                        samples: s.samples.as_slice().to_vec(),
                    }
                })
                .collect(),
        })
        .collect()
}

pub(super) fn decode_legacy_primary_writes_json(
    bytes: &[u8],
) -> Result<Vec<RoutedTabletWrite>, String> {
    let legacy: Vec<LegacyRoutedTabletWrite> =
        serde_json::from_slice(bytes).map_err(|e| e.to_string())?;
    let mut out = Vec::with_capacity(legacy.len());
    for sub in legacy {
        let mut label_arena = Vec::new();
        let mut series = Vec::with_capacity(sub.series.len());
        for s in sub.series {
            let label_start =
                u32::try_from(label_arena.len()).map_err(|_| "label arena overflow".to_owned())?;
            encode_canonical_label_bytes_into(&s.canonical_labels, &mut label_arena);
            let label_len = u32::try_from(label_arena.len())
                .map_err(|_| "label arena overflow".to_owned())?
                - label_start;
            series.push(RoutedSeriesBatch {
                slot: s.slot,
                label_start,
                label_len,
                samples: RoutedSamples::from_vec(s.samples),
            });
        }
        out.push(RoutedTabletWrite {
            scope_group: sub.scope_group,
            tablet_id: sub.tablet_id,
            epoch: sub.epoch,
            primary_node: sub.primary_node,
            secondary_node: sub.secondary_node,
            scope_id: sub.scope_id,
            sub_batch_id: sub.sub_batch_id,
            payload_sha256: sub.payload_sha256,
            label_arena,
            series,
            exemplars: Vec::new(),
        });
    }
    Ok(out)
}

pub(super) fn estimate_replicate_writes_len(frames: &[&ReplicateWrite]) -> usize {
    REPLICATE_MAGIC_V2.len()
        + 16
        + frames
            .iter()
            .map(|f| {
                128 + f.definitions.len().saturating_mul(256)
                    + f.rows.len().saturating_mul(36)
                    + f.exemplars.len().saturating_mul(160)
            })
            .sum::<usize>()
}

pub(super) fn encode_replicate_writes_into(
    frames: &[&ReplicateWrite],
    out: &mut Vec<u8>,
    limit: usize,
) -> io::Result<()> {
    let start = out.len();
    let has_exemplars = frames.iter().any(|f| !f.exemplars.is_empty());
    out.extend_from_slice(if has_exemplars {
        REPLICATE_MAGIC_V2
    } else {
        REPLICATE_MAGIC
    });
    put_uvarint(out, frames.len() as u64);
    for frame in frames {
        put_uvarint(out, u64::from(frame.group.0));
        put_uvarint(out, frame.tablet.0);
        put_uvarint(out, frame.epoch.0);
        put_uvarint(out, u64::from(frame.scope.0));
        put_uvarint(out, frame.seq.0);
        out.extend_from_slice(&frame.id.0.to_le_bytes());
        out.extend_from_slice(&frame.digest);
        put_uvarint(out, frame.definitions.len() as u64);
        for def in &frame.definitions {
            def.encode(out);
            check_limit(out, start, limit)?;
        }
        put_uvarint(out, frame.rows.len() as u64);
        if let Some((ts, start_ts, origin, rows)) = frame.rows.compact_parts() {
            encode_compact_float_samples_limited(out, ts, start_ts, origin, rows, |body| {
                check_limit(body, start, limit)
            })?;
        } else {
            match &frame.rows {
                ReplicateSamples::Full(rows) => {
                    encode_timed_samples(
                        out,
                        rows,
                        |_| Ok(()),
                        |body| check_limit(body, start, limit),
                    )?;
                }
                other => {
                    let rows = other.to_timed_samples();
                    encode_timed_samples(
                        out,
                        &rows,
                        |_| Ok(()),
                        |body| check_limit(body, start, limit),
                    )?;
                }
            }
        }
        if has_exemplars {
            put_uvarint(out, frame.exemplars.len() as u64);
            for ex in &frame.exemplars {
                encode_timed_exemplar(out, ex);
                check_limit(out, start, limit)?;
            }
        }
        check_limit(out, start, limit)?;
    }
    check_limit(out, start, limit)?;
    Ok(())
}

pub(super) fn encode_replicate_writes(
    frames: &[&ReplicateWrite],
    limit: usize,
) -> io::Result<Vec<u8>> {
    let mut out =
        Vec::with_capacity(estimate_replicate_writes_len(frames).min(limit.saturating_add(1)));
    encode_replicate_writes_into(frames, &mut out, limit)?;
    Ok(out)
}

pub(super) fn decode_replicate_writes(bytes: &[u8]) -> Result<Vec<ReplicateWrite>, String> {
    let (body, with_exemplars) = if let Some(body) = bytes.strip_prefix(REPLICATE_MAGIC_V2) {
        (body, true)
    } else if let Some(body) = bytes.strip_prefix(REPLICATE_MAGIC) {
        (body, false)
    } else {
        return Err("invalid binary replicate magic".to_owned());
    };
    let mut reader = Reader::new(body);
    let frame_count = read_count(&mut reader, "replicate frame count")?;
    let mut frames = Vec::with_capacity(frame_count.min(256));
    for _ in 0..frame_count {
        let group = ScopeGroupId(read_u32_varint(&mut reader, "group")?);
        let tablet = TabletId(read_u64_varint(&mut reader, "tablet")?);
        let epoch = Epoch(read_u64_varint(&mut reader, "epoch")?);
        let scope = ScopeId(read_u32_varint(&mut reader, "scope")?);
        let seq = TabletSeq(read_u64_varint(&mut reader, "seq")?);
        let id_bytes: [u8; 16] = reader
            .bytes(16)
            .map_err(|e| format!("replicate id: {e}"))?
            .try_into()
            .map_err(|_| "replicate id length".to_owned())?;
        let id = SubBatchId(u128::from_le_bytes(id_bytes));
        let digest: [u8; 32] = reader
            .bytes(32)
            .map_err(|e| format!("replicate digest: {e}"))?
            .try_into()
            .map_err(|_| "replicate digest length".to_owned())?;
        let def_count = read_count(&mut reader, "definition count")?;
        let mut definitions = Vec::with_capacity(def_count.min(4096));
        for _ in 0..def_count {
            definitions.push(SeriesDef::decode(&mut reader).map_err(|e| e.to_string())?);
        }
        let row_count = read_count(&mut reader, "sample row count")?;
        let rows = decode_replicate_samples(
            &mut reader,
            row_count,
            COMPACT_FLOAT_MIN_BATCH,
            COMPACT_FLOAT_MAX_BATCH,
        )
        .map_err(|e| e.to_string())?;
        let exemplars = if with_exemplars {
            let ex_count = read_count(&mut reader, "exemplar row count")?;
            let mut exs = Vec::with_capacity(ex_count.min(1024));
            for _ in 0..ex_count {
                exs.push(decode_timed_exemplar(&mut reader).map_err(|e| e.to_string())?);
            }
            exs
        } else {
            Vec::new()
        };
        frames.push(ReplicateWrite {
            group,
            tablet,
            epoch,
            scope,
            seq,
            id,
            digest,
            definitions,
            rows,
            exemplars,
        });
    }
    if reader.remaining() != 0 {
        return Err("trailing bytes in binary replicate".to_owned());
    }
    Ok(frames)
}

// The inspection reply contains definitions but no samples. Reserve the
// whole payload once before encoding; growing after a large label is too late.
fn inspection_reply_len(reply: &ReadReply) -> io::Result<usize> {
    use hourwing_encoding::varint::{uvarint_len as u, varint_len as i};
    let text = |s: &str| u(s.len() as u64) + s.len();
    let t = &reply.lease.ticket;
    let mut len = INSPECTION_REPLY_MAGIC.len()
        + text(&t.generation)
        + u(t.group.0.into())
        + u(t.ticket.tablet_id.0)
        + u(t.ticket.watermark.epoch.0)
        + u(t.ticket.watermark.committed_seq.0)
        + u(t.ticket.deadline.0)
        + 1
        + t.rate_scope.map_or(0, |(scope, range)| {
            u(scope.0.into()) + i(range.min_ts) + i(range.max_ts)
        })
        + u(reply.lease.remaining_ns)
        + u(reply.lease.queued_ns)
        + 1
        + u(reply.views.len() as u64);
    for view in &reply.views {
        let stats = view.stats.ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::InvalidData,
                "mixed inspection and sample views",
            )
        })?;
        len += u(stats.chunk_count);
        if stats.chunk_count > 0 {
            len += i(stats.min_time) + i(stats.max_time);
        }
        len += u(view.scope.0.into())
            + u(view.watermark.epoch.0)
            + u(view.watermark.committed_seq.0)
            + u(view.series.len() as u64);
        for series in &view.series {
            if !series.rows.is_empty() {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "inspection contains rows",
                ));
            }
            let d = &series.definition;
            len += u(d.scope_id.0.into())
                + u(d.series_id.0)
                + u(d.first_origin.epoch)
                + u(d.first_origin.tablet_seq)
                + u(d.first_origin.ordinal.into())
                + u(d.canonical_labels.len() as u64)
                + 1; // zero row count
            for label in &d.canonical_labels {
                len += text(&label.name) + text(&label.value);
            }
        }
    }
    Ok(len)
}

/// Encodes a `ReadReply` into compact binary format (`HWRD\x01`), avoiding `serde_json`'s
/// byte-array expansion of binary `TimedSample` rows and repeated JSON field keys.
pub(super) fn encode_read_reply(
    reply: &ReadReply,
    held: &mut QueryReservation,
) -> io::Result<Vec<u8>> {
    let mut out = Vec::new();
    encode_read_reply_into(reply, &mut out, held)?;
    Ok(out)
}

pub(super) fn encode_read_reply_into(
    reply: &ReadReply,
    out: &mut Vec<u8>,
    held: &mut QueryReservation,
) -> io::Result<()> {
    let inspection = reply.views.first().is_some_and(|view| view.stats.is_some());
    if inspection {
        let bytes = inspection_reply_len(reply)?;
        let needed = out.len().saturating_add(bytes);
        held.resize(needed)?;
        out.reserve_exact(bytes);
    }
    out.extend_from_slice(if inspection {
        INSPECTION_REPLY_MAGIC
    } else {
        READ_REPLY_MAGIC
    });
    // TicketLease
    let t = &reply.lease.ticket;
    put_len_bytes(out, t.generation.as_bytes());
    put_uvarint(out, u64::from(t.group.0));
    put_uvarint(out, t.ticket.tablet_id.0);
    put_uvarint(out, t.ticket.watermark.epoch.0);
    put_uvarint(out, t.ticket.watermark.committed_seq.0);
    put_uvarint(out, t.ticket.deadline.0);
    match t.rate_scope {
        Some((scope, range)) => {
            out.push(1);
            put_uvarint(out, u64::from(scope.0));
            put_varint(out, range.min_ts);
            put_varint(out, range.max_ts);
        }
        None => out.push(0),
    }
    put_uvarint(out, reply.lease.remaining_ns);
    put_uvarint(out, reply.lease.queued_ns);
    out.push(u8::from(reply.has_label_aliases));
    put_uvarint(out, reply.views.len() as u64);
    for view in &reply.views {
        if inspection != view.stats.is_some() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "mixed inspection and sample views",
            ));
        }
        if let Some(stats) = view.stats {
            put_uvarint(out, stats.chunk_count);
            if stats.chunk_count > 0 {
                put_varint(out, stats.min_time);
                put_varint(out, stats.max_time);
            }
        }
        put_uvarint(out, u64::from(view.scope.0));
        put_uvarint(out, view.watermark.epoch.0);
        put_uvarint(out, view.watermark.committed_seq.0);
        put_uvarint(out, view.series.len() as u64);
        for series in &view.series {
            series.definition.encode(out);
            put_uvarint(out, series.rows.len() as u64);
            held.resize(out.capacity())?;
            for row in &series.rows {
                let previous = out.capacity();
                encode_timed_sample(out, row);
                if out.capacity() != previous {
                    held.resize(out.capacity())?;
                }
            }
        }
    }
    held.resize(out.capacity())?;
    Ok(())
}

pub(super) fn begin_read_batch_reply(held: &mut QueryReservation) -> Result<Vec<u8>, QueryBusy> {
    let mut out = Vec::with_capacity(256);
    held.resize(out.capacity())?;
    out.extend_from_slice(READ_BATCH_REPLY_MAGIC);
    out.push(READ_BATCH_STATUS_OK);
    // Count placeholder (always <= MAX_READ_BATCH_TARGETS = 64 < 128).
    out.push(0);
    debug_assert_eq!(out.len(), READ_BATCH_HEADER_LEN);
    Ok(out)
}

pub(super) fn append_read_batch_reply_entry(
    out: &mut Vec<u8>,
    reply: &ReadReply,
    held: &mut QueryReservation,
) -> io::Result<()> {
    let len_pos = out.len();
    out.extend_from_slice(&0u32.to_le_bytes());
    let payload_start = out.len();
    encode_read_reply_into(reply, out, held)?;
    let payload_len = out.len() - payload_start;
    let len_u32 = u32::try_from(payload_len).map_err(|_| too_large())?;
    out[len_pos..len_pos + 4].copy_from_slice(&len_u32.to_le_bytes());
    held.resize(out.capacity())?;
    Ok(())
}

pub(super) fn finish_read_batch_reply(out: &mut [u8], completed: usize) {
    debug_assert!(completed <= MAX_READ_BATCH_TARGETS && completed <= u8::MAX as usize);
    debug_assert!(out.len() >= READ_BATCH_HEADER_LEN);
    out[READ_BATCH_REPLY_MAGIC.len() + 1] = completed as u8;
}

pub(super) fn encode_read_batch_tablet_error(
    index: usize,
    message: &str,
    held: &mut QueryReservation,
) -> Result<Vec<u8>, QueryBusy> {
    let mut out = Vec::with_capacity(READ_BATCH_REPLY_MAGIC.len() + 16 + message.len());
    out.extend_from_slice(READ_BATCH_REPLY_MAGIC);
    out.push(READ_BATCH_STATUS_TABLET_ERR);
    put_uvarint(&mut out, index as u64);
    put_len_bytes(&mut out, message.as_bytes());
    held.resize(out.capacity())?;
    Ok(out)
}

pub(super) enum DecodedReadBatch {
    Replies(Vec<ReadReply>),
    TabletError { index: usize, message: String },
}

pub(super) fn decode_read_batch_reply(
    bytes: &[u8],
    max_expected: usize,
    memory: &Arc<QueryMemory>,
    inspection_budget: Option<&Mutex<StreamReadBudget>>,
) -> Result<DecodedReadBatch, ReadReplyError> {
    let body = bytes
        .strip_prefix(READ_BATCH_REPLY_MAGIC)
        .ok_or_else(|| "invalid binary read batch reply magic".to_owned())?;
    let mut reader = Reader::new(body);
    let status = read_u8(&mut reader, "read batch status")?;
    match status {
        READ_BATCH_STATUS_OK => {
            let count = usize::from(read_u8(&mut reader, "read batch count")?);
            if count > max_expected || count > MAX_READ_BATCH_TARGETS {
                return Err(
                    format!("read batch count {count} exceeds expected {max_expected}").into(),
                );
            }
            let mut replies = Vec::with_capacity(count);
            for _ in 0..count {
                let len_bytes: [u8; 4] = reader
                    .bytes(4)
                    .map_err(|e| format!("read batch entry length: {e}"))?
                    .try_into()
                    .map_err(|_| "read batch entry length".to_owned())?;
                let entry_len = u32::from_le_bytes(len_bytes) as usize;
                let entry = reader
                    .bytes(entry_len)
                    .map_err(|e| format!("read batch entry body: {e}"))?;
                let reply = decode_read_reply(entry, memory, inspection_budget)?;
                replies.push(reply);
            }
            if reader.remaining() != 0 {
                return Err("trailing bytes in binary read batch reply"
                    .to_owned()
                    .into());
            }
            Ok(DecodedReadBatch::Replies(replies))
        }
        READ_BATCH_STATUS_TABLET_ERR => {
            let index = usize::try_from(read_u64_varint(&mut reader, "read batch error index")?)
                .map_err(|_| "read batch error index overflow".to_owned())?;
            if index >= max_expected {
                return Err(format!(
                    "read batch error index {index} out of range for {max_expected}"
                )
                .into());
            }
            let message = read_utf8(&mut reader, "read batch error message")?.to_owned();
            if reader.remaining() != 0 {
                return Err("trailing bytes in binary read batch error"
                    .to_owned()
                    .into());
            }
            Ok(DecodedReadBatch::TabletError { index, message })
        }
        _ => Err(format!("invalid read batch status {status}").into()),
    }
}

#[derive(Debug)]
pub(super) enum ReadReplyError {
    Decode(String),
    Admission(ClusterHttpError),
}

impl From<String> for ReadReplyError {
    fn from(message: String) -> Self {
        Self::Decode(message)
    }
}

impl From<QueryBusy> for ReadReplyError {
    fn from(error: QueryBusy) -> Self {
        Self::Admission(error.into())
    }
}

pub(super) fn decode_read_reply(
    bytes: &[u8],
    memory: &Arc<QueryMemory>,
    inspection_budget: Option<&Mutex<StreamReadBudget>>,
) -> Result<ReadReply, ReadReplyError> {
    let inspection = bytes.starts_with(INSPECTION_REPLY_MAGIC);
    let body = bytes
        .strip_prefix(if inspection {
            INSPECTION_REPLY_MAGIC
        } else {
            READ_REPLY_MAGIC
        })
        .ok_or_else(|| "invalid binary read reply magic".to_owned())?;
    let mut reader = Reader::new(body);
    let generation = read_utf8(&mut reader, "ticket generation")?.to_owned();
    let group = ScopeGroupId(read_u32_varint(&mut reader, "ticket group")?);
    let tablet_id = TabletId(read_u64_varint(&mut reader, "ticket tablet_id")?);
    let epoch = Epoch(read_u64_varint(&mut reader, "ticket epoch")?);
    let committed_seq = TabletSeq(read_u64_varint(&mut reader, "ticket committed_seq")?);
    let deadline = MonoInstant(read_u64_varint(&mut reader, "ticket deadline")?);
    let rate_scope = match read_u8(&mut reader, "rate_scope flag")? {
        0 => None,
        1 => {
            let scope = ScopeId(read_u32_varint(&mut reader, "rate_scope id")?);
            let min_ts = reader
                .varint()
                .map_err(|e| format!("rate_scope min: {e}"))?;
            let max_ts = reader
                .varint()
                .map_err(|e| format!("rate_scope max: {e}"))?;
            Some((scope, TimeRange { min_ts, max_ts }))
        }
        _ => return Err("invalid rate_scope flag".to_owned().into()),
    };
    let remaining_ns = read_u64_varint(&mut reader, "remaining_ns")?;
    let queued_ns = read_u64_varint(&mut reader, "queued_ns")?;
    let has_label_aliases = match read_u8(&mut reader, "has_label_aliases")? {
        0 => false,
        1 => true,
        _ => return Err("invalid has_label_aliases flag".to_owned().into()),
    };
    let view_count = read_count(&mut reader, "view count")?;
    let mut views = Vec::with_capacity(view_count.min(256));
    for _ in 0..view_count {
        let stats = if inspection {
            let mut stats = InspectionStats::empty();
            stats.chunk_count = read_u64_varint(&mut reader, "inspection chunk count")?;
            if stats.chunk_count > 0 {
                stats.min_time = reader
                    .varint()
                    .map_err(|e| format!("inspection min: {e}"))?;
                stats.max_time = reader
                    .varint()
                    .map_err(|e| format!("inspection max: {e}"))?;
                if stats.min_time > stats.max_time {
                    return Err("invalid inspection time range".to_owned().into());
                }
            }
            Some(stats)
        } else {
            None
        };
        let scope = ScopeId(read_u32_varint(&mut reader, "view scope")?);
        let w_epoch = Epoch(read_u64_varint(&mut reader, "view epoch")?);
        let w_seq = TabletSeq(read_u64_varint(&mut reader, "view committed_seq")?);
        let series_count = read_count(&mut reader, "view series count")?;
        if stats.is_some_and(|s| s.chunk_count > series_count as u64) {
            return Err("invalid inspection chunk count".to_owned().into());
        }
        let mut held = memory.reservation();
        let initial = if let Some(budget) = inspection_budget {
            budget
                .lock()
                .charge_series_count(series_count as u64)
                .map_err(ReadReplyError::Admission)?;
            0
        } else {
            series_count.min(4096)
        };
        held.add(initial * size_of::<PeerSeries>())?;
        let mut series = Vec::with_capacity(initial);
        for _ in 0..series_count {
            if let Some(budget) = inspection_budget {
                // Reader is a copyable slice cursor. Validate and measure
                // before allocating even the first slot of a large response.
                let mut probe = reader;
                let (count, bytes) =
                    SeriesDef::read_validated_label_size(&mut probe).map_err(|e| e.to_string())?;
                budget
                    .lock()
                    .charge_label_bytes(bytes)
                    .map_err(ReadReplyError::Admission)?;
                held.add(count * size_of::<CanonicalLabel>() + bytes)?;
                if series.len() == series.capacity() {
                    let extra = series.len().max(1).min(series_count - series.len());
                    held.add(extra * size_of::<PeerSeries>())?;
                    series.reserve_exact(extra);
                }
            } else {
                reserve_one(&mut series, &mut held)?;
            }
            let definition = SeriesDef::decode(&mut reader).map_err(|e| e.to_string())?;
            if inspection_budget.is_none() {
                held.add(label_bytes(&definition.canonical_labels))?;
            }
            let row_count = read_count(&mut reader, "series row count")?;
            let initial = row_count.min(4096);
            held.add(initial * size_of::<hourwing_tablet_contract::TimedSample>())?;
            let mut rows = Vec::with_capacity(initial);
            for _ in 0..row_count {
                reserve_one(&mut rows, &mut held)?;
                let row = decode_timed_sample(&mut reader).map_err(|e| e.to_string())?;
                held.add(histogram_bytes(&row.value))?;
                rows.push(row);
            }
            series.push(PeerSeries { definition, rows });
        }
        views.push(PeerView {
            scope,
            stats,
            _retained: Some(held),
            watermark: ReadWatermark::new(w_epoch, w_seq),
            series,
        });
    }
    if reader.remaining() != 0 {
        return Err("trailing bytes in binary read reply".to_owned().into());
    }
    Ok(ReadReply {
        lease: TicketLease {
            ticket: ProductReadTicket {
                generation,
                group,
                ticket: ReadExecutionTicket {
                    tablet_id,
                    watermark: ReadWatermark::new(epoch, committed_seq),
                    deadline,
                },
                rate_scope,
            },
            remaining_ns,
            queued_ns,
        },
        views,
        has_label_aliases,
    })
}

fn read_u8(reader: &mut Reader<'_>, field: &str) -> Result<u8, String> {
    reader.u8().map_err(|e| format!("{field}: {e}"))
}

fn read_u64_varint(reader: &mut Reader<'_>, field: &str) -> Result<u64, String> {
    reader.uvarint().map_err(|e| format!("{field}: {e}"))
}

fn read_u32_varint(reader: &mut Reader<'_>, field: &str) -> Result<u32, String> {
    let raw = read_u64_varint(reader, field)?;
    u32::try_from(raw).map_err(|_| format!("{field} overflow"))
}

fn read_count(reader: &mut Reader<'_>, field: &str) -> Result<usize, String> {
    let raw = read_u64_varint(reader, field)?;
    let count = usize::try_from(raw).map_err(|_| format!("{field} overflow"))?;
    if count > reader.remaining() {
        return Err(format!("{field} exceeds remaining bytes"));
    }
    Ok(count)
}

fn read_utf8<'a>(reader: &mut Reader<'a>, field: &str) -> Result<&'a str, String> {
    let raw = reader.len_bytes().map_err(|e| format!("{field}: {e}"))?;
    std::str::from_utf8(raw).map_err(|e| format!("{field} UTF-8: {e}"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use hourwing_tablet_contract::{
        Histogram, HistogramCounts, OriginSeq, ResetHint, SampleValue, SeriesId, Span, TimedSample,
    };

    #[test]
    fn routed_primary_wire_matches_comparison_sort_and_checks_actual_size() {
        use crate::runtime::{
            compute_routed_sub_batch_digest, decode_and_route_write, write_test_snapshot,
            WriteProtocol,
        };
        use hourwing_remote::{encode_series, Sample};
        use hourwing_tablet_contract::{cmp_packed_canonical_labels, protocol_digest};

        let snapshot = write_test_snapshot();
        let scope = ScopeId::DEFAULT;
        let group = ScopeGroupId(1);
        let tablet = TabletId(2);
        let mut raw = Vec::new();
        let mut expected = RoutedTabletWrite {
            scope_group: group,
            tablet_id: tablet,
            epoch: Epoch(1),
            primary_node: NodeId(1),
            secondary_node: Some(NodeId(2)),
            scope_id: scope,
            sub_batch_id: SubBatchId(0),
            payload_sha256: [0; 32],
            label_arena: Vec::new(),
            series: Vec::new(),
            exemplars: Vec::new(),
        };
        // Build the reference in first-seen order, then apply the old comparator.
        for i in (0..20_000).rev() {
            let id = format!("{i:076}");
            let sample = Sample {
                timestamp: 100 + i,
                value: i as f64,
            };
            encode_series(&mut raw, &[("id", id.as_str())], &[sample]);
            let start = expected.label_arena.len();
            expected.label_arena.extend_from_slice(b"id\xff");
            expected.label_arena.extend_from_slice(id.as_bytes());
            expected.label_arena.push(0xff);
            let packed = &expected.label_arena[start..];
            assert_eq!(packed.len(), 80);
            let slot = snapshot
                .route_write_target(scope, packed, sample.timestamp)
                .unwrap()
                .slot;
            expected.series.push(RoutedSeriesBatch {
                slot,
                label_start: start as u32,
                label_len: 80,
                samples: RoutedSamples::One(RoutedSampleItem {
                    timestamp_ms: sample.timestamp,
                    start_timestamp_ms: 0,
                    value: SampleValue::Float(sample.value),
                }),
            });
        }
        let arena = &expected.label_arena;
        expected.series.sort_unstable_by(|a, b| {
            a.slot.cmp(&b.slot).then_with(|| {
                cmp_packed_canonical_labels(&arena[a.label_range()], &arena[b.label_range()])
            })
        });
        // Repeat a key after table growth, between the capacity probes. The
        // original arena offset and sample order must survive the merge.
        let repeated = &mut expected.series[1];
        let id = &arena[repeated.label_range()][3..79];
        let extra = Sample {
            timestamp: 200_000,
            value: -0.0,
        };
        encode_series(&mut raw, &[("id", id)], &vec![extra; 50_000]);
        let mut points = repeated.samples.as_slice().to_vec();
        points.resize(
            50_001,
            RoutedSampleItem {
                timestamp_ms: extra.timestamp,
                start_timestamp_ms: 0,
                value: SampleValue::Float(extra.value),
            },
        );
        repeated.samples = RoutedSamples::Many(points);
        expected.sub_batch_id = SubBatchId::derive(
            &protocol_digest(b"remote-write-request-body-v1", &raw),
            group,
            tablet,
        );
        expected.payload_sha256 = compute_routed_sub_batch_digest(
            scope,
            group,
            tablet,
            arena,
            &expected.series,
            &[],
            &mut Vec::new(),
        );
        let subs =
            decode_and_route_write(WriteProtocol::V1, &raw, &raw, scope, false, &snapshot, None)
                .unwrap()
                .tablet_batches;
        let reference = encode_primary_writes(&[expected], usize::MAX).unwrap();
        assert_eq!(
            encode_primary_writes(&subs, reference.len()).unwrap(),
            reference
        );

        // A multi-point series between probes can exceed the initial allocation.
        // The hint must never decide whether a frame fits.
        let hint = estimate_primary_writes_len(&subs);
        assert!(reference.len() > hint);
        let err = encode_primary_writes(&subs, reference.len() - 1).unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::FileTooLarge);
        assert_eq!(err.to_string(), "peer request exceeds frame limit");
    }

    #[test]
    fn binary_primary_write_roundtrips_floats_and_histograms_and_shrinks_json() {
        let hist = Histogram {
            schema: 2,
            zero_threshold: 0.001,
            sum: 42.5,
            reset_hint: ResetHint::No,
            positive_spans: vec![Span {
                offset: 0,
                length: 2,
            }],
            negative_spans: Vec::new(),
            custom_values: Vec::new(),
            counts: HistogramCounts::Integer {
                count: 5,
                zero_count: 1,
                positive_deltas: vec![2, 0],
                negative_deltas: Vec::new(),
            },
        };
        let mut sub = RoutedTabletWrite {
            scope_group: ScopeGroupId::SHARED,
            tablet_id: TabletId(7),
            epoch: Epoch(3),
            primary_node: NodeId(1),
            secondary_node: Some(NodeId(2)),
            scope_id: ScopeId(9),
            sub_batch_id: SubBatchId(0x1234_5678_9abc_def0_0102_0304_0506_0708),
            payload_sha256: [0xab; 32],
            label_arena: Vec::new(),
            series: Vec::new(),
            exemplars: Vec::new(),
        };
        sub.push_canonical_series(
            SlotId(12),
            &[
                CanonicalLabel::new("__name__", "http_requests_total").unwrap(),
                CanonicalLabel::new("namespace", "payments").unwrap(),
            ],
            vec![
                RoutedSampleItem {
                    timestamp_ms: 1_700_000_000_000,
                    start_timestamp_ms: 1_699_999_990_000,
                    value: SampleValue::Float(-0.0),
                },
                RoutedSampleItem {
                    timestamp_ms: 1_700_000_015_000,
                    start_timestamp_ms: 0,
                    value: SampleValue::Histogram(std::sync::Arc::new(hist)),
                },
            ],
        );

        let bin = encode_primary_writes(&[sub], 1 << 20).unwrap();
        assert!(bin.starts_with(PRIMARY_WRITE_MAGIC_V2));
        assert!(is_binary_primary_write(&bin));
        let mut decoded = decode_primary_writes(&bin).unwrap();
        assert_eq!(decoded.len(), 1);
        let item = &decoded[0];
        assert_eq!(item.tablet_id, TabletId(7));
        assert_eq!(item.secondary_node, Some(NodeId(2)));
        assert_eq!(item.series.len(), 1);
        assert_eq!(item.series[0].samples.len(), 2);
        assert!(item.exemplars.is_empty());
        match &item.series[0].samples.as_slice()[0].value {
            SampleValue::Float(v) => assert_eq!(v.to_bits(), (-0.0f64).to_bits()),
            other => panic!("expected float, got {other:?}"),
        }

        assert_eq!(
            encode_primary_writes(&decoded, bin.len() - 1)
                .unwrap_err()
                .kind(),
            io::ErrorKind::FileTooLarge
        );
        assert!(decode_primary_writes(&bin[..bin.len() - 1]).is_err());

        // Adding exemplars switches to V3 and roundtrips cleanly.
        decoded[0].exemplars.push(RoutedExemplar {
            series_idx: 0,
            timestamp_ms: 1_700_000_005_000,
            value: -0.0,
            labels: vec![
                CanonicalLabel::new("span_id", "abcd").unwrap(),
                CanonicalLabel::new("trace_id", "0123456789abcdef").unwrap(),
            ],
        });
        let bin_v3 = encode_primary_writes(&decoded, 1 << 20).unwrap();
        assert!(bin_v3.starts_with(PRIMARY_WRITE_MAGIC_V3));
        assert!(is_binary_primary_write(&bin_v3));
        let decoded_v3 = decode_primary_writes(&bin_v3).unwrap();
        assert_eq!(decoded_v3[0].exemplars.len(), 1);
        assert_eq!(decoded_v3[0].exemplars[0].series_idx, 0);
        assert_eq!(decoded_v3[0].exemplars[0].timestamp_ms, 1_700_000_005_000);
        assert_eq!(
            decoded_v3[0].exemplars[0].value.to_bits(),
            (-0.0f64).to_bits()
        );
        assert_eq!(
            decoded_v3[0].exemplars[0].labels,
            decoded[0].exemplars[0].labels
        );
        assert_eq!(
            encode_primary_writes(&decoded, bin_v3.len() - 1)
                .unwrap_err()
                .kind(),
            io::ErrorKind::FileTooLarge
        );
        assert!(decode_primary_writes(&bin_v3[..bin_v3.len() - 1]).is_err());
    }

    #[test]
    fn binary_replicate_roundtrips_and_enforces_bounds() {
        let def = SeriesDef::new(
            ScopeId(2),
            SeriesId::encode(SlotId(5), 42).unwrap(),
            vec![CanonicalLabel::new("__name__", "up").unwrap()],
            OriginSeq::new(Epoch(1), TabletSeq(3), 0),
        )
        .unwrap();
        let sample = TimedSample {
            series_id: def.series_id,
            timestamp_ms: 1_700_000_000_000,
            start_timestamp_ms: 1_699_999_000_000,
            value: SampleValue::Float(123.456),
            origin: OriginSeq::new(Epoch(1), TabletSeq(3), 0),
        };
        let full_rows = vec![
            sample.clone(),
            TimedSample {
                series_id: SeriesId::encode(SlotId(5), 43).unwrap(),
                value: SampleValue::Float(-0.0),
                ..sample
            },
            TimedSample {
                timestamp_ms: -1,
                start_timestamp_ms: -2,
                ..sample
            },
        ];
        let frame = ReplicateWrite {
            group: ScopeGroupId::SHARED,
            tablet: TabletId(2),
            epoch: Epoch(1),
            scope: ScopeId(2),
            seq: TabletSeq(3),
            id: SubBatchId(99),
            digest: [0x55; 32],
            definitions: vec![def.clone()],
            rows: ReplicateSamples::Full(full_rows.clone()),
            exemplars: Vec::new(),
        };
        let bin = encode_replicate_writes(&[&frame], 1 << 20).unwrap();
        assert!(bin.starts_with(REPLICATE_MAGIC));
        assert!(is_binary_replicate(&bin));
        let mut legacy_rows = Vec::new();
        for row in &full_rows {
            encode_timed_sample(&mut legacy_rows, row);
        }
        assert!(bin.ends_with(&legacy_rows));
        let decoded = decode_replicate_writes(&bin).unwrap();
        assert_eq!(decoded.len(), 1);
        assert_eq!(decoded[0].definitions, vec![def]);
        assert_eq!(decoded[0].rows.to_timed_samples(), full_rows);
        let mut next = decoded.into_iter().next().unwrap();
        let mut next_rows = next.rows.into_timed_samples();
        next_rows.truncate(2);
        for row in &mut next_rows {
            row.start_timestamp_ms = 0;
        }
        next.rows = ReplicateSamples::Full(next_rows.clone());
        let mut pair = encode_replicate_writes(&[&frame, &next], 1 << 20).unwrap();
        let decoded = decode_replicate_writes(&pair).unwrap();
        assert_eq!(decoded.len(), 2);
        assert_eq!(decoded[0].rows.to_timed_samples(), full_rows);
        assert_eq!(decoded[1].rows.to_timed_samples(), next_rows);
        // Zero-copy compact float representation must encode bit-for-bit identically to Full.
        let compact_pairs = vec![
            (next_rows[0].series_id, 123.456),
            (next_rows[1].series_id, -0.0),
        ];
        let compact_next = ReplicateWrite {
            rows: ReplicateSamples::CompactFloats(
                hourwing_tablet_store::CompactFloatSamples::from_floats(
                    ScopeId(2),
                    next_rows[0].timestamp_ms,
                    0,
                    next_rows[0].origin,
                    compact_pairs,
                ),
            ),
            definitions: next.definitions.clone(),
            exemplars: Vec::new(),
            ..next
        };
        let full_next_bin = encode_replicate_writes(&[&next], 1 << 20).unwrap();
        let compact_next_bin = encode_replicate_writes(&[&compact_next], 1 << 20).unwrap();
        assert_eq!(compact_next_bin, full_next_bin);
        assert_eq!(
            encode_replicate_writes(&[&compact_next], compact_next_bin.len() - 1)
                .unwrap_err()
                .kind(),
            io::ErrorKind::FileTooLarge
        );
        for end in 0..pair.len() {
            assert!(decode_replicate_writes(&pair[..end]).is_err());
        }
        pair.push(0);
        assert!(decode_replicate_writes(&pair).is_err());
        let mut out = vec![0xab];
        encode_replicate_writes_into(&[&frame], &mut out, bin.len()).unwrap();
        assert_eq!(&out[1..], bin.as_slice());
        // A hit that exceeds the limit must stop before the following row.
        let mut last = Vec::new();
        encode_timed_sample(&mut last, &full_rows[2]);
        let after_hit = bin.len() - last.len();
        out.truncate(1);
        assert_eq!(
            encode_replicate_writes_into(&[&frame], &mut out, after_hit - 1)
                .unwrap_err()
                .kind(),
            io::ErrorKind::FileTooLarge
        );
        assert_eq!(&out[1..], &bin[..after_hit]);
        assert_eq!(
            encode_replicate_writes(&[&frame], bin.len() - 1)
                .unwrap_err()
                .kind(),
            io::ErrorKind::FileTooLarge
        );

        let mut with_ex = frame;
        with_ex.exemplars.push(TimedExemplar {
            series_id: with_ex.definitions[0].series_id,
            timestamp_ms: 1_700_000_000_000,
            value: 0.42,
            labels: vec![CanonicalLabel::new("trace_id", "deadbeef").unwrap()],
            origin: OriginSeq::new(Epoch(1), TabletSeq(3), 0),
        });
        let bin_v2 = encode_replicate_writes(&[&with_ex], 1 << 20).unwrap();
        assert!(bin_v2.starts_with(REPLICATE_MAGIC_V2));
        assert!(is_binary_replicate(&bin_v2));
        let decoded_v2 = decode_replicate_writes(&bin_v2).unwrap();
        assert_eq!(decoded_v2[0].exemplars, with_ex.exemplars);
        assert_eq!(
            encode_replicate_writes(&[&with_ex], bin_v2.len() - 1)
                .unwrap_err()
                .kind(),
            io::ErrorKind::FileTooLarge
        );
        assert!(decode_replicate_writes(&bin_v2[..bin_v2.len() - 1]).is_err());
    }

    #[test]
    fn binary_read_reply_roundtrips_and_shrinks_json() {
        let def = SeriesDef::new(
            ScopeId(2),
            SeriesId::encode(SlotId(5), 42).unwrap(),
            vec![
                CanonicalLabel::new("__name__", "hourwing_g7_v1_gauge").unwrap(),
                CanonicalLabel::new("id", "00042").unwrap(),
            ],
            OriginSeq::new(Epoch(1), TabletSeq(3), 0),
        )
        .unwrap();
        let sample = TimedSample {
            series_id: def.series_id,
            timestamp_ms: 1_796_646_305_000,
            start_timestamp_ms: 0,
            value: SampleValue::Float(2.0),
            origin: OriginSeq::new(Epoch(1), TabletSeq(3), 0),
        };
        let reply = ReadReply {
            lease: TicketLease {
                ticket: ProductReadTicket {
                    generation: "gen-42".into(),
                    group: ScopeGroupId::SHARED,
                    ticket: ReadExecutionTicket {
                        tablet_id: TabletId(22),
                        watermark: ReadWatermark::new(Epoch(1), TabletSeq(350)),
                        deadline: MonoInstant(9_999_999),
                    },
                    rate_scope: None,
                },
                remaining_ns: 4_000_000_000,
                queued_ns: 0,
            },
            views: vec![PeerView {
                scope: ScopeId(2),
                stats: None,
                _retained: None,
                watermark: ReadWatermark::new(Epoch(1), TabletSeq(350)),
                series: vec![PeerSeries {
                    definition: def.clone(),
                    rows: vec![sample.clone()],
                }],
            }],
            has_label_aliases: true,
        };
        let memory = QueryMemory::new(4096);
        let mut wire = memory.reservation();
        let bin = encode_read_reply(&reply, &mut wire).unwrap();
        assert_eq!(memory.used(), bin.capacity());
        let tiny = QueryMemory::new(size_of::<PeerSeries>());
        assert!(matches!(
            decode_read_reply(&bin, &tiny, None),
            Err(ReadReplyError::Admission(err)) if err.error_type == "query_memory"
        ));
        assert_eq!(tiny.used(), 0);
        assert!(decode_read_reply(&bin[..bin.len() - 1], &memory, None).is_err());
        assert_eq!(memory.used(), bin.capacity());
        let json = serde_json::to_vec(&Ok::<_, String>(&reply)).unwrap();
        assert!(is_binary_read_reply(&bin));
        assert!(bin.len() * 2 < json.len());
        let decoded = decode_read_reply(&bin, &memory, None).unwrap();
        assert!(memory.used() > bin.capacity());
        assert_eq!(decoded.lease.ticket.generation, "gen-42");
        assert_eq!(decoded.lease.ticket.ticket.tablet_id, TabletId(22));
        assert_eq!(decoded.lease.remaining_ns, 4_000_000_000);
        assert!(decoded.has_label_aliases);
        assert_eq!(decoded.views.len(), 1);
        assert_eq!(decoded.views[0].series[0].definition, def);
        assert_eq!(decoded.views[0].series[0].rows, vec![sample]);
        let pinned = Arc::new(decoded.views.into_iter().next().unwrap());
        drop(wire);
        assert!(memory.used() > 0);
        drop(pinned);
        assert_eq!(memory.used(), 0);

        // A second tablet response shares the coordinator's counters. The
        // exact-fit first reply is released before decoding the second one.
        let mut reply = reply;
        reply.views[0].series[0].rows.clear();
        reply.views[0].stats = Some(InspectionStats {
            chunk_count: 1,
            min_time: -129,
            max_time: i64::MAX,
        });
        let wire_bytes = inspection_reply_len(&reply).unwrap();
        let short = QueryMemory::new(wire_bytes - 1);
        assert!(encode_read_reply(&reply, &mut short.reservation()).is_err());
        assert_eq!(short.used(), 0);
        let mut wire = memory.reservation();
        let bin = encode_read_reply(&reply, &mut wire).unwrap();
        assert_eq!(bin.len(), wire_bytes);
        assert_eq!(memory.used(), wire_bytes);
        let used = size_of::<PeerSeries>() + label_bytes(&def.canonical_labels);
        let exact = QueryMemory::new(used);
        let budget = Mutex::new(StreamReadBudget {
            remaining_series: 1,
            ..StreamReadBudget::new()
        });
        let decoded = decode_read_reply(&bin, &exact, Some(&budget)).unwrap();
        assert_eq!(decoded.views[0].series[0].definition, def);
        assert_eq!(decoded.views[0].stats.unwrap().min_time, -129);
        assert_eq!(exact.used(), used);
        drop(decoded);
        assert_eq!(exact.used(), 0);
        assert!(matches!(decode_read_reply(&bin, &exact, Some(&budget)),
            Err(ReadReplyError::Admission(e)) if e.error_type == "cost_limit"));
        let labels = Mutex::new(StreamReadBudget {
            remaining_label_bytes: 1,
            ..StreamReadBudget::new()
        });
        let no_slots = QueryMemory::new(1);
        assert!(matches!(decode_read_reply(&bin, &no_slots, Some(&labels)),
            Err(ReadReplyError::Admission(e)) if e.message.contains("labels")));
        assert_eq!(no_slots.used(), 0);
        assert_eq!(exact.used(), 0);
    }
}
