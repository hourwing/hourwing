// SPDX-License-Identifier: Apache-2.0
//! Node-wide shared WAL (`HWTBWAL1`) with coalesced single-`sync_data` group commit,
//! segment rotation, `WalSegmentSpan` tracking, and torn-tail-safe crash recovery
//! (Contract Item 1, D11, D12, H3).

#[cfg(test)]
use crate::codec::encode_wal_compact_float_pairs;
use crate::codec::{
    check_stored_value, decode_timed_exemplar, decode_timed_sample, decode_wal_compact_float_pairs,
    decode_wal_compact_float_rows, encode_timed_exemplar, encode_timed_samples,
    encode_wal_compact_float_rows,
};
#[cfg(test)]
use hourwing_encoding::varint::put_varint;
use hourwing_encoding::varint::{put_uvarint, Reader};
use hourwing_faultfs::latency::Histogram;
use hourwing_faultfs::{read_exact_at, write_all_at, File, Fs, Open};
use hourwing_tablet_contract::engine::{TimedExemplar, TimedSample};
use hourwing_tablet_contract::error::{ContractError, Result};
use hourwing_tablet_contract::fence::{NodeWalCheckpointTracker, WalSegmentSpan};
use hourwing_tablet_contract::format::{
    TabletWalHeader, TabletWalSegmentHeader, WalFrameKind, MAX_WAL_FRAME_PAYLOAD_BYTES,
    TABLET_WAL_HEADER_LEN, WAL_DEFINED_FLAGS_MASK, WAL_FLAG_COMPACT_FLOATS, WAL_FLAG_HAS_EXEMPLARS,
    WAL_FLAG_HAS_INLINE_SERIES_DEFS, WAL_SEGMENT_HEADER_LEN,
};
use hourwing_tablet_contract::ids::{
    Epoch, OriginSeq, ReadWatermark, ScopeId, SeriesId, SubBatchId, TabletId, TabletSeq,
};
use hourwing_tablet_contract::retry_ledger::{
    ExportedRetryLedgerEntry, MonoMillis, RetryLedgerKey, SubBatchReceipt,
};
use hourwing_tablet_contract::series::SeriesDef;
use parking_lot::{Condvar, Mutex, MutexGuard};
use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

/// Canonical shared WAL segment filename (`wal-<segment_seq:016x>.log`).
#[inline]
pub fn wal_segment_filename(segment_seq: u64) -> String {
    format!("wal-{segment_seq:016x}.log")
}

/// Parses `segment_seq` from `wal-<16 hex digits>.log`.
pub fn parse_wal_segment_filename(file_name: &str) -> Option<u64> {
    let rest = file_name.strip_prefix("wal-")?.strip_suffix(".log")?;
    if rest.len() != 16 {
        return None;
    }
    u64::from_str_radix(rest, 16).ok()
}

/// Typed logical payload carried inside a shared WAL frame.
#[derive(Clone, Debug, PartialEq)]
pub enum WalRecordPayload {
    PrimaryWrite {
        recorded_at: MonoMillis,
        sub_batch_id: SubBatchId,
        payload_sha256: [u8; 32],
        series_defs: Vec<SeriesDef>,
        samples: Vec<TimedSample>,
        exemplars: Vec<TimedExemplar>,
    },
    SecondaryReplicate {
        recorded_at: MonoMillis,
        sub_batch_id: SubBatchId,
        payload_sha256: [u8; 32],
        piggybacked_committed_seq: TabletSeq,
        inline_series_defs: Vec<SeriesDef>,
        samples: Vec<TimedSample>,
        exemplars: Vec<TimedExemplar>,
    },
    Fence {
        min_epoch: Epoch,
    },
    AdvanceCommitted {
        committed_seq: TabletSeq,
    },
    MarkRetainedSource {
        min_epoch: Epoch,
        donor_clamp: Option<ReadWatermark>,
    },
    PromoteLearnerToSecondary {
        epoch: Epoch,
    },
    PromoteToPrimary {
        new_epoch: Epoch,
    },
    AdvanceIncumbentEpoch {
        new_epoch: Epoch,
    },
    InstallPortableRetryLedger {
        target_now: MonoMillis,
        entries: Vec<ExportedRetryLedgerEntry>,
    },
}

const MAX_WAL_ITEMS: usize = 1 << 20;

pub(crate) fn check_item_count(count: usize) -> Result<()> {
    if count > MAX_WAL_ITEMS {
        return Err(ContractError::InvalidArgument(
            "WAL item count exceeds decoder limit",
        ));
    }
    Ok(())
}

fn append_samples(body: &mut Vec<u8>, samples: &[TimedSample]) -> Result<()> {
    put_uvarint(body, samples.len() as u64);
    encode_timed_samples(body, samples, check_stored_value, |_| Ok(()))
}

pub(crate) fn encode_portable_entries(out: &mut Vec<u8>, entries: &[ExportedRetryLedgerEntry]) {
    put_uvarint(out, entries.len() as u64);
    for e in entries {
        put_uvarint(out, u64::from(e.key.scope_id.0));
        out.extend_from_slice(&e.key.sub_batch_id.to_le_bytes());
        out.extend_from_slice(&e.payload_sha256);
        put_uvarint(out, e.receipt.epoch.0);
        put_uvarint(out, e.receipt.tablet_seq.0);
        put_uvarint(out, e.age_ms);
    }
}

pub(crate) fn decode_portable_entries(r: &mut Reader<'_>) -> Result<Vec<ExportedRetryLedgerEntry>> {
    let count = usize::try_from(
        r.uvarint()
            .map_err(|_| ContractError::CorruptFormat("WAL Ledger count"))?,
    )
    .map_err(|_| ContractError::CorruptFormat("WAL Ledger count overflow"))?;
    if count > MAX_WAL_ITEMS {
        return Err(ContractError::CorruptFormat(
            "WAL Ledger count out of bounds",
        ));
    }
    let mut entries = Vec::with_capacity(count.min(1024));
    for _ in 0..count {
        let scope_id = ScopeId(
            u32::try_from(
                r.uvarint()
                    .map_err(|_| ContractError::CorruptFormat("WAL Ledger scope_id"))?,
            )
            .map_err(|_| ContractError::CorruptFormat("WAL Ledger scope_id overflow"))?,
        );
        let sb_bytes = r
            .bytes(16)
            .map_err(|_| ContractError::CorruptFormat("WAL Ledger sub_batch_id"))?;
        let mut sb = [0u8; 16];
        sb.copy_from_slice(sb_bytes);
        let dig_bytes = r
            .bytes(32)
            .map_err(|_| ContractError::CorruptFormat("WAL Ledger payload_sha256"))?;
        let mut payload_sha256 = [0u8; 32];
        payload_sha256.copy_from_slice(dig_bytes);
        let ep = Epoch(
            r.uvarint()
                .map_err(|_| ContractError::CorruptFormat("WAL Ledger epoch"))?,
        );
        let sq = TabletSeq(
            r.uvarint()
                .map_err(|_| ContractError::CorruptFormat("WAL Ledger seq"))?,
        );
        let age_ms = r
            .uvarint()
            .map_err(|_| ContractError::CorruptFormat("WAL Ledger age_ms"))?;
        entries.push(ExportedRetryLedgerEntry {
            key: RetryLedgerKey::new(scope_id, SubBatchId::from_le_bytes(sb)),
            payload_sha256,
            receipt: SubBatchReceipt {
                epoch: ep,
                tablet_seq: sq,
            },
            age_ms,
        });
    }
    Ok(entries)
}

/// Decoded shared WAL frame tagged with its monotonic `node_lsn`.
#[derive(Clone, Debug, PartialEq)]
pub struct DecodedWalRecord {
    pub node_lsn: u64,
    pub header: TabletWalHeader,
    pub payload: WalRecordPayload,
}

impl DecodedWalRecord {
    pub(crate) fn verify_frame_sequence(&self) -> Result<()> {
        let (samples, exemplars) = match &self.payload {
            WalRecordPayload::PrimaryWrite {
                samples, exemplars, ..
            }
            | WalRecordPayload::SecondaryReplicate {
                samples, exemplars, ..
            } => (samples, exemplars),
            _ => return Ok(()),
        };
        // Retagged replication can legitimately carry an earlier epoch.
        // A different sequence cannot be preserved through a checkpoint.
        if samples
            .iter()
            .any(|row| row.origin.tablet_seq != self.header.tablet_seq.0)
            || exemplars
                .iter()
                .any(|row| row.origin.tablet_seq != self.header.tablet_seq.0)
        {
            return Err(ContractError::CorruptFormat(
                "sample sequence disagrees with WAL frame",
            ));
        }
        Ok(())
    }
}

impl WalRecordPayload {
    pub fn encode_with_lsn(
        &self,
        node_lsn: u64,
        tablet_id: TabletId,
        epoch: Epoch,
        tablet_seq: TabletSeq,
        scope_id: ScopeId,
    ) -> Result<(TabletWalHeader, Vec<u8>)> {
        let mut body = Vec::new();
        let header =
            self.encode_with_lsn_into(node_lsn, tablet_id, epoch, tablet_seq, scope_id, &mut body)?;
        Ok((header, body))
    }

    pub fn encode_with_lsn_into(
        &self,
        node_lsn: u64,
        tablet_id: TabletId,
        epoch: Epoch,
        tablet_seq: TabletSeq,
        scope_id: ScopeId,
        body: &mut Vec<u8>,
    ) -> Result<TabletWalHeader> {
        body.clear();
        self.append_body_with_lsn(node_lsn, tablet_id, epoch, tablet_seq, scope_id, body)
    }

    fn append_body_with_lsn(
        &self,
        node_lsn: u64,
        tablet_id: TabletId,
        epoch: Epoch,
        tablet_seq: TabletSeq,
        scope_id: ScopeId,
        body: &mut Vec<u8>,
    ) -> Result<TabletWalHeader> {
        let body_start = body.len();
        body.extend_from_slice(&node_lsn.to_le_bytes());

        let (kind, flags, ordinal_count) = match self {
            Self::PrimaryWrite {
                recorded_at,
                sub_batch_id,
                payload_sha256,
                series_defs,
                samples,
                exemplars,
            } => {
                check_item_count(series_defs.len())?;
                check_item_count(samples.len())?;
                check_item_count(exemplars.len())?;
                body.push(1u8);
                put_uvarint(body, recorded_at.0);
                body.extend_from_slice(&sub_batch_id.to_le_bytes());
                body.extend_from_slice(payload_sha256);
                put_uvarint(body, series_defs.len() as u64);
                for d in series_defs {
                    d.encode(body);
                }
                append_samples(body, samples)?;
                let mut flags = 0u8;
                let has_defs = !series_defs.is_empty();
                if has_defs {
                    flags |= WAL_FLAG_HAS_INLINE_SERIES_DEFS;
                }
                if !exemplars.is_empty() {
                    flags |= WAL_FLAG_HAS_EXEMPLARS;
                    put_uvarint(body, exemplars.len() as u64);
                    for ex in exemplars {
                        encode_timed_exemplar(body, ex);
                    }
                }
                (
                    if has_defs {
                        WalFrameKind::SamplesWithDefs
                    } else {
                        WalFrameKind::Samples
                    },
                    flags,
                    samples.len() as u32,
                )
            }
            Self::SecondaryReplicate {
                recorded_at,
                sub_batch_id,
                payload_sha256,
                piggybacked_committed_seq,
                inline_series_defs,
                samples,
                exemplars,
            } => {
                check_item_count(inline_series_defs.len())?;
                check_item_count(samples.len())?;
                check_item_count(exemplars.len())?;
                body.push(2u8);
                put_uvarint(body, recorded_at.0);
                body.extend_from_slice(&sub_batch_id.to_le_bytes());
                body.extend_from_slice(payload_sha256);
                put_uvarint(body, piggybacked_committed_seq.0);
                put_uvarint(body, inline_series_defs.len() as u64);
                for d in inline_series_defs {
                    d.encode(body);
                }
                append_samples(body, samples)?;
                let mut flags = 0u8;
                let has_defs = !inline_series_defs.is_empty();
                if has_defs {
                    flags |= WAL_FLAG_HAS_INLINE_SERIES_DEFS;
                }
                if !exemplars.is_empty() {
                    flags |= WAL_FLAG_HAS_EXEMPLARS;
                    put_uvarint(body, exemplars.len() as u64);
                    for ex in exemplars {
                        encode_timed_exemplar(body, ex);
                    }
                }
                (
                    if has_defs {
                        WalFrameKind::SamplesWithDefs
                    } else {
                        WalFrameKind::Samples
                    },
                    flags,
                    samples.len() as u32,
                )
            }
            Self::Fence { min_epoch } => {
                body.push(3u8);
                put_uvarint(body, min_epoch.0);
                (WalFrameKind::Fence, 0, 0)
            }
            Self::AdvanceCommitted { committed_seq } => {
                body.push(4u8);
                put_uvarint(body, committed_seq.0);
                (WalFrameKind::CommittedWatermark, 0, 0)
            }
            Self::MarkRetainedSource {
                min_epoch,
                donor_clamp,
            } => {
                body.push(5u8);
                put_uvarint(body, min_epoch.0);
                match donor_clamp {
                    None => body.push(0u8),
                    Some(wm) => {
                        body.push(1u8);
                        put_uvarint(body, wm.epoch.0);
                        put_uvarint(body, wm.committed_seq.0);
                    }
                }
                (WalFrameKind::CommittedWatermark, 0, 0)
            }
            Self::PromoteLearnerToSecondary { epoch: ep } => {
                body.push(6u8);
                put_uvarint(body, ep.0);
                (WalFrameKind::CommittedWatermark, 0, 0)
            }
            Self::PromoteToPrimary { new_epoch } => {
                body.push(7u8);
                put_uvarint(body, new_epoch.0);
                (WalFrameKind::CommittedWatermark, 0, 0)
            }
            Self::AdvanceIncumbentEpoch { new_epoch } => {
                body.push(8u8);
                put_uvarint(body, new_epoch.0);
                (WalFrameKind::CommittedWatermark, 0, 0)
            }
            Self::InstallPortableRetryLedger {
                target_now,
                entries,
            } => {
                check_item_count(entries.len())?;
                body.push(9u8);
                put_uvarint(body, target_now.0);
                encode_portable_entries(body, entries);
                (WalFrameKind::CommittedWatermark, 0, 0)
            }
        };

        TabletWalHeader::for_payload(
            tablet_id,
            epoch,
            tablet_seq,
            scope_id,
            kind,
            flags,
            ordinal_count,
            &body[body_start..],
        )
    }

    pub fn decode_with_lsn(
        header: TabletWalHeader,
        payload_bytes: &[u8],
    ) -> Result<DecodedWalRecord> {
        if header.kind == WalFrameKind::CoalescedBatch {
            return Err(ContractError::CorruptFormat(
                "coalesced WAL batch requires multi-record decoder",
            ));
        }
        let mut r = Reader::new(payload_bytes);
        let node_lsn = r
            .u64_le()
            .map_err(|_| ContractError::CorruptFormat("WAL payload node_lsn"))?;
        let tag = r
            .u8()
            .map_err(|_| ContractError::CorruptFormat("WAL payload subkind"))?;

        let payload = match tag {
            1 => {
                let recorded_at =
                    MonoMillis(r.uvarint().map_err(|_| {
                        ContractError::CorruptFormat("WAL PrimaryWrite recorded_at")
                    })?);
                let sb_raw = r
                    .bytes(16)
                    .map_err(|_| ContractError::CorruptFormat("WAL PrimaryWrite sub_batch_id"))?;
                let mut sb = [0u8; 16];
                sb.copy_from_slice(sb_raw);
                let dig_raw = r
                    .bytes(32)
                    .map_err(|_| ContractError::CorruptFormat("WAL PrimaryWrite payload_sha256"))?;
                let mut payload_sha256 = [0u8; 32];
                payload_sha256.copy_from_slice(dig_raw);

                let n_defs = usize::try_from(
                    r.uvarint()
                        .map_err(|_| ContractError::CorruptFormat("WAL PrimaryWrite n_defs"))?,
                )
                .map_err(|_| ContractError::CorruptFormat("WAL PrimaryWrite n_defs overflow"))?;
                if n_defs > MAX_WAL_ITEMS {
                    return Err(ContractError::CorruptFormat("WAL n_defs out of bounds"));
                }
                let mut series_defs = Vec::with_capacity(n_defs.min(256));
                for _ in 0..n_defs {
                    series_defs.push(SeriesDef::decode(&mut r)?);
                }

                let n_samples = usize::try_from(
                    r.uvarint()
                        .map_err(|_| ContractError::CorruptFormat("WAL PrimaryWrite n_samples"))?,
                )
                .map_err(|_| ContractError::CorruptFormat("WAL PrimaryWrite n_samples overflow"))?;
                if n_samples != header.ordinal_count as usize || n_samples > MAX_WAL_ITEMS {
                    return Err(ContractError::CorruptFormat(
                        "WAL PrimaryWrite ordinal_count mismatch",
                    ));
                }
                let samples = if header.flags & WAL_FLAG_COMPACT_FLOATS != 0 {
                    if n_samples == 0 {
                        return Err(ContractError::CorruptFormat(
                            "compact WAL PrimaryWrite requires at least one sample",
                        ));
                    }
                    decode_wal_compact_float_rows(&mut r, n_samples)?
                } else {
                    let mut samples = Vec::with_capacity(n_samples.min(1024));
                    for _ in 0..n_samples {
                        samples.push(decode_timed_sample(&mut r)?);
                    }
                    samples
                };
                let exemplars = if header.flags & WAL_FLAG_HAS_EXEMPLARS != 0 {
                    let n_exemplars = usize::try_from(r.uvarint().map_err(|_| {
                        ContractError::CorruptFormat("WAL PrimaryWrite n_exemplars")
                    })?)
                    .map_err(|_| {
                        ContractError::CorruptFormat("WAL PrimaryWrite n_exemplars overflow")
                    })?;
                    if n_exemplars == 0 || n_exemplars > MAX_WAL_ITEMS {
                        return Err(ContractError::CorruptFormat(
                            "WAL PrimaryWrite n_exemplars out of bounds",
                        ));
                    }
                    let mut out = Vec::with_capacity(n_exemplars.min(256));
                    for _ in 0..n_exemplars {
                        out.push(decode_timed_exemplar(&mut r)?);
                    }
                    out
                } else {
                    Vec::new()
                };
                WalRecordPayload::PrimaryWrite {
                    recorded_at,
                    sub_batch_id: SubBatchId::from_le_bytes(sb),
                    payload_sha256,
                    series_defs,
                    samples,
                    exemplars,
                }
            }
            2 => {
                let recorded_at = MonoMillis(r.uvarint().map_err(|_| {
                    ContractError::CorruptFormat("WAL SecondaryReplicate recorded_at")
                })?);
                let sb_raw = r.bytes(16).map_err(|_| {
                    ContractError::CorruptFormat("WAL SecondaryReplicate sub_batch_id")
                })?;
                let mut sb = [0u8; 16];
                sb.copy_from_slice(sb_raw);
                let dig_raw = r.bytes(32).map_err(|_| {
                    ContractError::CorruptFormat("WAL SecondaryReplicate payload_sha256")
                })?;
                let mut payload_sha256 = [0u8; 32];
                payload_sha256.copy_from_slice(dig_raw);
                let piggybacked_committed_seq =
                    TabletSeq(r.uvarint().map_err(|_| {
                        ContractError::CorruptFormat("WAL piggybacked_committed_seq")
                    })?);

                let n_defs =
                    usize::try_from(r.uvarint().map_err(|_| {
                        ContractError::CorruptFormat("WAL SecondaryReplicate n_defs")
                    })?)
                    .map_err(|_| {
                        ContractError::CorruptFormat("WAL SecondaryReplicate n_defs overflow")
                    })?;
                if n_defs > MAX_WAL_ITEMS {
                    return Err(ContractError::CorruptFormat("WAL n_defs out of bounds"));
                }
                let mut inline_series_defs = Vec::with_capacity(n_defs.min(256));
                for _ in 0..n_defs {
                    inline_series_defs.push(SeriesDef::decode(&mut r)?);
                }

                let n_samples = usize::try_from(r.uvarint().map_err(|_| {
                    ContractError::CorruptFormat("WAL SecondaryReplicate n_samples")
                })?)
                .map_err(|_| {
                    ContractError::CorruptFormat("WAL SecondaryReplicate n_samples overflow")
                })?;
                if n_samples != header.ordinal_count as usize || n_samples > MAX_WAL_ITEMS {
                    return Err(ContractError::CorruptFormat(
                        "WAL SecondaryReplicate ordinal_count mismatch",
                    ));
                }
                let samples = if header.flags & WAL_FLAG_COMPACT_FLOATS != 0 {
                    if n_samples == 0 {
                        return Err(ContractError::CorruptFormat(
                            "compact WAL SecondaryReplicate requires at least one sample",
                        ));
                    }
                    decode_wal_compact_float_rows(&mut r, n_samples)?
                } else {
                    let mut samples = Vec::with_capacity(n_samples.min(1024));
                    for _ in 0..n_samples {
                        samples.push(decode_timed_sample(&mut r)?);
                    }
                    samples
                };
                let exemplars = if header.flags & WAL_FLAG_HAS_EXEMPLARS != 0 {
                    let n_exemplars = usize::try_from(r.uvarint().map_err(|_| {
                        ContractError::CorruptFormat("WAL SecondaryReplicate n_exemplars")
                    })?)
                    .map_err(|_| {
                        ContractError::CorruptFormat("WAL SecondaryReplicate n_exemplars overflow")
                    })?;
                    if n_exemplars == 0 || n_exemplars > MAX_WAL_ITEMS {
                        return Err(ContractError::CorruptFormat(
                            "WAL SecondaryReplicate n_exemplars out of bounds",
                        ));
                    }
                    let mut out = Vec::with_capacity(n_exemplars.min(256));
                    for _ in 0..n_exemplars {
                        out.push(decode_timed_exemplar(&mut r)?);
                    }
                    out
                } else {
                    Vec::new()
                };
                WalRecordPayload::SecondaryReplicate {
                    recorded_at,
                    sub_batch_id: SubBatchId::from_le_bytes(sb),
                    payload_sha256,
                    piggybacked_committed_seq,
                    inline_series_defs,
                    samples,
                    exemplars,
                }
            }
            3 => {
                let min_epoch = Epoch(
                    r.uvarint()
                        .map_err(|_| ContractError::CorruptFormat("WAL Fence min_epoch"))?,
                );
                WalRecordPayload::Fence { min_epoch }
            }
            4 => {
                let committed_seq = TabletSeq(
                    r.uvarint()
                        .map_err(|_| ContractError::CorruptFormat("WAL AdvanceCommitted"))?,
                );
                WalRecordPayload::AdvanceCommitted { committed_seq }
            }
            5 => {
                let min_epoch =
                    Epoch(r.uvarint().map_err(|_| {
                        ContractError::CorruptFormat("WAL MarkRetainedSource epoch")
                    })?);
                let donor_clamp = match r
                    .u8()
                    .map_err(|_| ContractError::CorruptFormat("WAL donor_clamp tag"))?
                {
                    0 => None,
                    1 => {
                        let ep = Epoch(
                            r.uvarint()
                                .map_err(|_| ContractError::CorruptFormat("WAL clamp epoch"))?,
                        );
                        let sq = TabletSeq(
                            r.uvarint()
                                .map_err(|_| ContractError::CorruptFormat("WAL clamp seq"))?,
                        );
                        Some(ReadWatermark::new(ep, sq))
                    }
                    _ => return Err(ContractError::CorruptFormat("invalid WAL donor_clamp tag")),
                };
                WalRecordPayload::MarkRetainedSource {
                    min_epoch,
                    donor_clamp,
                }
            }
            6 => {
                let epoch = Epoch(
                    r.uvarint()
                        .map_err(|_| ContractError::CorruptFormat("WAL PromoteLearner epoch"))?,
                );
                WalRecordPayload::PromoteLearnerToSecondary { epoch }
            }
            7 => {
                let new_epoch = Epoch(
                    r.uvarint()
                        .map_err(|_| ContractError::CorruptFormat("WAL PromotePrimary epoch"))?,
                );
                WalRecordPayload::PromoteToPrimary { new_epoch }
            }
            8 => {
                let new_epoch = Epoch(r.uvarint().map_err(|_| {
                    ContractError::CorruptFormat("WAL AdvanceIncumbentEpoch epoch")
                })?);
                WalRecordPayload::AdvanceIncumbentEpoch { new_epoch }
            }
            9 => {
                let target_now = MonoMillis(
                    r.uvarint()
                        .map_err(|_| ContractError::CorruptFormat("WAL Ledger target_now"))?,
                );
                let entries = decode_portable_entries(&mut r)?;
                WalRecordPayload::InstallPortableRetryLedger {
                    target_now,
                    entries,
                }
            }
            _ => return Err(ContractError::CorruptFormat("unknown WAL payload subkind")),
        };

        if (header.flags & WAL_FLAG_COMPACT_FLOATS != 0) && !matches!(tag, 1 | 2) {
            return Err(ContractError::CorruptFormat(
                "WAL_FLAG_COMPACT_FLOATS invalid for non-sample record",
            ));
        }
        if !r.is_empty() {
            return Err(ContractError::CorruptFormat(
                "trailing bytes in WAL payload",
            ));
        }
        Ok(DecodedWalRecord {
            node_lsn,
            header,
            payload,
        })
    }

    /// Decodes either a single WAL frame or a multi-tablet [`WalFrameKind::CoalescedBatch`]
    /// super-frame starting at `expected_lsn`, pushing all logical [`DecodedWalRecord`]s in
    /// contiguous `node_lsn` order into `out` and returning the count of records decoded.
    pub fn decode_records_with_lsn(
        header: TabletWalHeader,
        payload_bytes: &[u8],
        expected_lsn: u64,
        out: &mut Vec<DecodedWalRecord>,
    ) -> Result<u64> {
        if header.kind != WalFrameKind::CoalescedBatch {
            let rec = Self::decode_with_lsn(header, payload_bytes)?;
            if rec.node_lsn != expected_lsn {
                return Err(ContractError::CorruptFormat(
                    "non-contiguous node_lsn inside WAL segment",
                ));
            }
            out.push(rec);
            return Ok(1);
        }
        if header.flags != WAL_FLAG_COMPACT_FLOATS {
            return Err(ContractError::CorruptFormat(
                "coalesced WAL batch requires WAL_FLAG_COMPACT_FLOATS",
            ));
        }
        let mut r = Reader::new(payload_bytes);
        let base_lsn = r
            .u64_le()
            .map_err(|_| ContractError::CorruptFormat("coalesced WAL base_node_lsn"))?;
        if base_lsn != expected_lsn {
            return Err(ContractError::CorruptFormat(
                "non-contiguous node_lsn inside WAL segment",
            ));
        }
        let subkind = r
            .u8()
            .map_err(|_| ContractError::CorruptFormat("coalesced WAL subkind"))?;
        if !matches!(subkind, 1 | 2) {
            return Err(ContractError::CorruptFormat(
                "unknown coalesced WAL subkind",
            ));
        }
        let record_count = usize::try_from(
            r.uvarint()
                .map_err(|_| ContractError::CorruptFormat("coalesced WAL record_count"))?,
        )
        .map_err(|_| ContractError::CorruptFormat("coalesced WAL record_count overflow"))?;
        if !(2..=MAX_WAL_ITEMS).contains(&record_count) {
            return Err(ContractError::CorruptFormat(
                "coalesced WAL record_count out of bounds",
            ));
        }
        let recorded_at = MonoMillis(
            r.uvarint()
                .map_err(|_| ContractError::CorruptFormat("coalesced WAL recorded_at"))?,
        );
        let timestamp_ms = r
            .varint()
            .map_err(|_| ContractError::CorruptFormat("coalesced WAL timestamp_ms"))?;
        let start_timestamp_ms = r
            .varint()
            .map_err(|_| ContractError::CorruptFormat("coalesced WAL start_timestamp_ms"))?;

        let mut decoded = Vec::with_capacity(record_count.min(256));
        let mut total_samples: usize = 0;
        for idx in 0..record_count {
            let node_lsn = base_lsn
                .checked_add(idx as u64)
                .ok_or(ContractError::CorruptFormat("WAL node_lsn overflow"))?;
            let tablet_id = TabletId(
                r.uvarint()
                    .map_err(|_| ContractError::CorruptFormat("coalesced WAL tablet_id"))?,
            );
            let epoch = Epoch(
                r.uvarint()
                    .map_err(|_| ContractError::CorruptFormat("coalesced WAL epoch"))?,
            );
            let tablet_seq = TabletSeq(
                r.uvarint()
                    .map_err(|_| ContractError::CorruptFormat("coalesced WAL tablet_seq"))?,
            );
            if !tablet_id.is_valid() || !epoch.is_nonzero() || tablet_seq == TabletSeq::ZERO {
                return Err(ContractError::CorruptFormat(
                    "invalid tablet/epoch/seq in coalesced WAL sub-record",
                ));
            }
            if idx == 0
                && (tablet_id != header.tablet_id
                    || epoch != header.epoch
                    || tablet_seq != header.tablet_seq)
            {
                return Err(ContractError::CorruptFormat(
                    "coalesced WAL first sub-record disagrees with outer header",
                ));
            }
            let (piggybacked_committed_seq, origin) = if subkind == 2 {
                let committed = TabletSeq(r.uvarint().map_err(|_| {
                    ContractError::CorruptFormat("coalesced WAL piggybacked_committed_seq")
                })?);
                let orig_epoch = Epoch(
                    r.uvarint()
                        .map_err(|_| ContractError::CorruptFormat("coalesced WAL origin epoch"))?,
                );
                let orig_seq = TabletSeq(
                    r.uvarint()
                        .map_err(|_| ContractError::CorruptFormat("coalesced WAL origin seq"))?,
                );
                (committed, OriginSeq::new(orig_epoch, orig_seq, 0))
            } else {
                (TabletSeq::ZERO, OriginSeq::new(epoch, tablet_seq, 0))
            };
            let sb_raw = r
                .bytes(16)
                .map_err(|_| ContractError::CorruptFormat("coalesced WAL sub_batch_id"))?;
            let mut sb = [0u8; 16];
            sb.copy_from_slice(sb_raw);
            let dig_raw = r
                .bytes(32)
                .map_err(|_| ContractError::CorruptFormat("coalesced WAL payload_sha256"))?;
            let mut payload_sha256 = [0u8; 32];
            payload_sha256.copy_from_slice(dig_raw);
            let n_samples = usize::try_from(
                r.uvarint()
                    .map_err(|_| ContractError::CorruptFormat("coalesced WAL n_samples"))?,
            )
            .map_err(|_| ContractError::CorruptFormat("coalesced WAL n_samples overflow"))?;
            if n_samples == 0 || n_samples > MAX_WAL_ITEMS {
                return Err(ContractError::CorruptFormat(
                    "coalesced WAL n_samples out of bounds",
                ));
            }
            total_samples =
                total_samples
                    .checked_add(n_samples)
                    .ok_or(ContractError::CorruptFormat(
                        "coalesced WAL total_samples overflow",
                    ))?;
            let samples = decode_wal_compact_float_pairs(
                &mut r,
                n_samples,
                timestamp_ms,
                start_timestamp_ms,
                origin,
            )?;
            let sub_header = TabletWalHeader {
                tablet_id,
                epoch,
                tablet_seq,
                scope_id: header.scope_id,
                kind: WalFrameKind::Samples,
                flags: WAL_FLAG_COMPACT_FLOATS,
                ordinal_count: n_samples as u32,
                payload_len: 0,
                payload_crc32c: 0,
            };
            let payload = if subkind == 1 {
                WalRecordPayload::PrimaryWrite {
                    recorded_at,
                    sub_batch_id: SubBatchId::from_le_bytes(sb),
                    payload_sha256,
                    series_defs: Vec::new(),
                    samples,
                    exemplars: Vec::new(),
                }
            } else {
                WalRecordPayload::SecondaryReplicate {
                    recorded_at,
                    sub_batch_id: SubBatchId::from_le_bytes(sb),
                    payload_sha256,
                    piggybacked_committed_seq,
                    inline_series_defs: Vec::new(),
                    samples,
                    exemplars: Vec::new(),
                }
            };
            decoded.push(DecodedWalRecord {
                node_lsn,
                header: sub_header,
                payload,
            });
        }
        if total_samples != header.ordinal_count as usize {
            return Err(ContractError::CorruptFormat(
                "coalesced WAL ordinal_count mismatch",
            ));
        }
        if !r.is_empty() {
            return Err(ContractError::CorruptFormat(
                "trailing bytes in coalesced WAL payload",
            ));
        }
        out.extend(decoded);
        Ok(record_count as u64)
    }
}

/// Metadata of one closed shared-WAL segment tracking both per-tablet data sequences and
/// segment-wide `max_node_lsn` (covering `tablet_seq == 0` control frames as well as data frames).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ClosedWalSegmentMeta {
    pub span: WalSegmentSpan,
    pub max_node_lsn: u64,
}

/// Result of scanning a single WAL segment file during cold recovery.
pub enum SegmentScanOutcome {
    /// Segment header itself was empty or torn before initial `sync_data`.
    TornSegmentHeader,
    /// Segment header is valid; contains `records` up to `valid_byte_len` (if `had_torn_tail`, bytes
    /// after `valid_byte_len` failed frame/payload decoding at the tail of the segment).
    Valid {
        seg_header: TabletWalSegmentHeader,
        records: Vec<DecodedWalRecord>,
        valid_byte_len: u64,
        had_torn_tail: bool,
    },
}

// Both on-disk header types end with a little-endian checksum over the preceding
// bytes. Only consult this on a decode failure, off the normal replay path.
fn intact_header(bytes: &[u8]) -> bool {
    let (body, checksum) = bytes.split_at(bytes.len() - 4);
    crc32c::crc32c(body).to_le_bytes() == checksum
}

/// Checks whether `tail` (strictly past the first failing byte offset) contains at least one
/// intact, CRC-verified WAL frame whose embedded `node_lsn` is strictly greater than
/// `expected_lsn` and decodes as a valid WAL record. Runs only off the normal replay path when
/// frame decoding failed, distinguishing mid-segment corruption from a genuine torn tail.
fn has_valid_successor_frame(tail: &[u8], expected_lsn: u64) -> bool {
    if tail.len() < TABLET_WAL_HEADER_LEN {
        return false;
    }
    let last_start = tail.len() - TABLET_WAL_HEADER_LEN;
    let mut scratch = Vec::new();
    for off in 0..=last_start {
        let cand = &tail[off..];
        let kind = cand[28];
        let flags = cand[29];
        if !(1..=6).contains(&kind)
            || (flags & !WAL_DEFINED_FLAGS_MASK) != 0
            || cand[30] != 0
            || cand[31] != 0
        {
            continue;
        }
        let payload_len = u32::from_le_bytes([cand[36], cand[37], cand[38], cand[39]]) as usize;
        if payload_len < 8 || payload_len > MAX_WAL_FRAME_PAYLOAD_BYTES as usize {
            continue;
        }
        let Some(frame_len) = TABLET_WAL_HEADER_LEN.checked_add(payload_len) else {
            continue;
        };
        if frame_len > cand.len() {
            continue;
        }
        let Ok((hdr, payload, _)) = TabletWalHeader::decode_frame(cand) else {
            continue;
        };
        let rec_lsn = u64::from_le_bytes([
            payload[0], payload[1], payload[2], payload[3], payload[4], payload[5], payload[6],
            payload[7],
        ]);
        if rec_lsn <= expected_lsn {
            continue;
        }
        scratch.clear();
        if WalRecordPayload::decode_records_with_lsn(hdr, payload, rec_lsn, &mut scratch).is_ok() {
            return true;
        }
    }
    false
}

/// Scans `path` and decodes CRC-verified WAL frames, enforcing contiguous `node_lsn` starting at
/// `seg_header.first_node_lsn`.
pub fn scan_wal_segment<F: Fs>(fs: &F, path: &Path) -> Result<SegmentScanOutcome> {
    let file = fs
        .open(path, Open::READ)
        .map_err(|e| ContractError::StorageIo(format!("open WAL {}: {e}", path.display())))?;
    let file_len = usize::try_from(
        file.metadata()
            .map_err(|e| ContractError::StorageIo(format!("stat WAL {}: {e}", path.display())))?
            .len,
    )
    .map_err(|_| ContractError::CorruptFormat("WAL segment size overflow"))?;

    if file_len < WAL_SEGMENT_HEADER_LEN {
        return Ok(SegmentScanOutcome::TornSegmentHeader);
    }

    let mut bytes = vec![0u8; file_len];
    read_exact_at(&file, &mut bytes, 0)
        .map_err(|e| ContractError::StorageIo(format!("read WAL {}: {e}", path.display())))?;

    let mut seg_hdr_bytes = [0u8; WAL_SEGMENT_HEADER_LEN];
    seg_hdr_bytes.copy_from_slice(&bytes[..WAL_SEGMENT_HEADER_LEN]);
    let seg_header = match TabletWalSegmentHeader::decode(&seg_hdr_bytes) {
        Ok(header) => header,
        // The header is synced before any record can be appended.
        Err(_) if file_len == WAL_SEGMENT_HEADER_LEN && !intact_header(&seg_hdr_bytes) => {
            return Ok(SegmentScanOutcome::TornSegmentHeader);
        }
        Err(error) => return Err(error),
    };

    let mut cursor = WAL_SEGMENT_HEADER_LEN;
    let mut records = Vec::new();
    let mut had_torn_tail = false;
    let mut expected_lsn = seg_header.first_node_lsn;

    while cursor < bytes.len() {
        match TabletWalHeader::decode_frame(&bytes[cursor..]) {
            Ok((hdr, payload_slice, consumed)) => {
                // Both CRCs passed. An unsupported payload can precede acknowledged
                // records. Fail the open without truncating any of this segment.
                let decoded_count = WalRecordPayload::decode_records_with_lsn(
                    hdr,
                    payload_slice,
                    expected_lsn,
                    &mut records,
                )?;
                expected_lsn = expected_lsn
                    .checked_add(decoded_count)
                    .ok_or(ContractError::CorruptFormat("WAL node_lsn overflow"))?;
                cursor += consumed;
            }
            Err(frame_err) => {
                let remaining = &bytes[cursor..];
                // A valid header checksum with unknown flags or kind is a format error.
                // A recognized header with a full-length corrupted payload that is followed
                // by trailing bytes, or any broken header followed by a valid successor
                // frame, is mid-segment corruption rather than a torn tail: fail closed
                // without truncating any subsequent confirmed frames.
                if let Some(header) = remaining.first_chunk::<TABLET_WAL_HEADER_LEN>() {
                    if intact_header(header) {
                        let hdr = TabletWalHeader::decode(header)?;
                        let frame_len = TABLET_WAL_HEADER_LEN
                            .checked_add(hdr.payload_len as usize)
                            .ok_or(ContractError::CorruptFormat("WAL frame length overflow"))?;
                        if remaining.len() > frame_len {
                            return Err(frame_err);
                        }
                    } else if remaining.len() > TABLET_WAL_HEADER_LEN
                        && has_valid_successor_frame(&remaining[1..], expected_lsn)
                    {
                        return Err(frame_err);
                    }
                }
                had_torn_tail = true;
                break;
            }
        }
    }

    Ok(SegmentScanOutcome::Valid {
        seg_header,
        records,
        valid_byte_len: cursor as u64,
        had_torn_tail,
    })
}

/// A valid CRC can describe a write whose sync failed in the previous process.
/// Adopt the validated suffix in LSN order, truncating only a torn final frame.
pub(crate) fn stabilize_recovered_wal<F: Fs>(
    fs: &F,
    dir: &Path,
    segments: &[(PathBuf, Option<u64>)],
) -> Result<()> {
    if segments.is_empty() {
        // The initial segment will be created with its own file and directory barriers.
        return Ok(());
    }
    for (path, truncate_to) in segments {
        let file = fs.open(path, Open::RW).map_err(|e| {
            ContractError::StorageIo(format!("open recovered WAL {}: {e}", path.display()))
        })?;
        if let Some(len) = truncate_to {
            file.set_len(*len)
                .map_err(|e| ContractError::StorageIo(format!("set_len WAL torn tail: {e}")))?;
        }
        file.sync_all().map_err(|e| {
            ContractError::StorageIo(format!("sync_all recovered WAL {}: {e}", path.display()))
        })?;
    }
    // A restart may see a newly created segment before its name was persisted.
    // In particular, initial creation can fail before there is any MANIFEST.
    fs.sync_dir(dir)
        .map_err(|e| ContractError::StorageIo(format!("sync_dir recovered WAL: {e}")))
}

impl ClosedWalSegmentMeta {
    pub(crate) fn can_reclaim_at(
        &self,
        active_segment: u64,
        manifest_node_lsn: u64,
        tracker: &NodeWalCheckpointTracker,
    ) -> bool {
        self.span.segment_seq != active_segment
            && self.max_node_lsn <= manifest_node_lsn
            && tracker.can_reclaim_closed_segment(&self.span)
    }
}

/// Active shared WAL writer managing segment files, single-`sync_data` group commits, and
/// [`ClosedWalSegmentMeta`] reclamation barriers.
pub struct SharedWalWriter<F: Fs> {
    dir: PathBuf,
    max_segment_bytes: u64,
    active_segment_seq: u64,
    active_file: F::File,
    active_offset: u64,
    active_tablet_max_seq: hashbrown::HashMap<TabletId, TabletSeq>,
    active_max_node_lsn: u64,
    closed_segments: Vec<ClosedWalSegmentMeta>,
    next_node_lsn: u64,
    total_syncs: u64,
    /// Reusable scratch buffers for coalesced multi-batch writes to avoid per-flush glibc
    /// `mmap`/`munmap` TLB shootdowns when group commits exceed `M_MMAP_THRESHOLD` (128 KiB).
    merge_buf: Vec<u8>,
    merge_seqs: Vec<(TabletId, TabletSeq)>,
}

impl<F: Fs> SharedWalWriter<F> {
    /// Opens or creates the active segment after recovery.
    #[allow(clippy::too_many_arguments)]
    pub fn open_recovered(
        fs: &F,
        dir: PathBuf,
        max_segment_bytes: u64,
        active_segment_seq: u64,
        next_node_lsn: u64,
        active_tablet_max_seq: BTreeMap<TabletId, TabletSeq>,
        active_max_node_lsn: u64,
        closed_segments: Vec<ClosedWalSegmentMeta>,
    ) -> Result<Self> {
        if closed_segments
            .iter()
            .any(|s| s.span.segment_seq == active_segment_seq)
        {
            return Err(ContractError::CorruptFormat(
                "active WAL segment_seq cannot appear in closed_segments",
            ));
        }

        let seg_path = dir.join(wal_segment_filename(active_segment_seq));
        let (active_file, active_offset) = match fs.open(&seg_path, Open::RW) {
            Ok(f) => {
                let len = f
                    .metadata()
                    .map_err(|e| ContractError::StorageIo(format!("stat active WAL: {e}")))?
                    .len;
                if len < WAL_SEGMENT_HEADER_LEN as u64 {
                    let hdr = TabletWalSegmentHeader {
                        segment_seq: active_segment_seq,
                        first_node_lsn: next_node_lsn.max(1),
                        format_version: TabletWalSegmentHeader::CURRENT_VERSION,
                    };
                    hdr.write_durable(&f)?;
                    fs.sync_dir(&dir)
                        .map_err(|e| ContractError::StorageIo(format!("sync_dir WAL: {e}")))?;
                    (f, WAL_SEGMENT_HEADER_LEN as u64)
                } else {
                    (f, len)
                }
            }
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                let f = fs
                    .open(&seg_path, Open::NEW)
                    .map_err(|e2| ContractError::StorageIo(format!("create active WAL: {e2}")))?;
                let hdr = TabletWalSegmentHeader {
                    segment_seq: active_segment_seq,
                    first_node_lsn: next_node_lsn.max(1),
                    format_version: TabletWalSegmentHeader::CURRENT_VERSION,
                };
                hdr.write_durable(&f)?;
                fs.sync_dir(&dir)
                    .map_err(|e2| ContractError::StorageIo(format!("sync_dir WAL: {e2}")))?;
                (f, WAL_SEGMENT_HEADER_LEN as u64)
            }
            Err(e) => {
                return Err(ContractError::StorageIo(format!(
                    "open active WAL {}: {e}",
                    seg_path.display()
                )))
            }
        };

        Ok(Self {
            dir,
            max_segment_bytes: max_segment_bytes.max(4096),
            active_segment_seq,
            active_file,
            active_offset,
            active_tablet_max_seq: active_tablet_max_seq.into_iter().collect(),
            active_max_node_lsn,
            closed_segments,
            next_node_lsn: next_node_lsn.max(1),
            total_syncs: 0,
            merge_buf: Vec::new(),
            merge_seqs: Vec::new(),
        })
    }

    #[inline]
    pub const fn active_segment_seq(&self) -> u64 {
        self.active_segment_seq
    }

    #[inline]
    pub const fn last_durable_node_lsn(&self) -> u64 {
        self.next_node_lsn.saturating_sub(1)
    }

    #[inline]
    pub const fn next_node_lsn(&self) -> u64 {
        self.next_node_lsn
    }

    #[inline]
    pub const fn total_syncs(&self) -> u64 {
        self.total_syncs
    }

    #[inline]
    pub fn closed_segments(&self) -> &[ClosedWalSegmentMeta] {
        &self.closed_segments
    }

    /// Rotates the active WAL segment if it contains at least one frame so closed segments can be GC'd.
    pub fn rotate_if_non_empty(&mut self, fs: &F) -> Result<bool> {
        if self.active_offset <= WAL_SEGMENT_HEADER_LEN as u64 {
            return Ok(false);
        }
        let next_seq = self
            .active_segment_seq
            .checked_add(1)
            .ok_or(ContractError::InvalidArgument("WAL segment_seq overflow"))?;
        let new_path = self.dir.join(wal_segment_filename(next_seq));
        let new_file = fs
            .open(&new_path, Open::NEW)
            .map_err(|e| ContractError::StorageIo(format!("create rotated WAL: {e}")))?;
        let hdr = TabletWalSegmentHeader {
            segment_seq: next_seq,
            first_node_lsn: self.next_node_lsn,
            format_version: TabletWalSegmentHeader::CURRENT_VERSION,
        };
        hdr.write_durable(&new_file)?;
        fs.sync_dir(&self.dir)
            .map_err(|e| ContractError::StorageIo(format!("sync_dir rotated WAL: {e}")))?;

        let closed_map: BTreeMap<TabletId, TabletSeq> =
            std::mem::take(&mut self.active_tablet_max_seq)
                .into_iter()
                .collect();
        let closed_max_lsn = self.active_max_node_lsn.max(self.last_durable_node_lsn());
        self.closed_segments.push(ClosedWalSegmentMeta {
            span: WalSegmentSpan {
                segment_seq: self.active_segment_seq,
                per_tablet_max_seq: closed_map,
            },
            max_node_lsn: closed_max_lsn,
        });
        self.active_segment_seq = next_seq;
        self.active_file = new_file;
        self.active_offset = WAL_SEGMENT_HEADER_LEN as u64;
        self.active_max_node_lsn = 0;
        Ok(true)
    }

    /// Computes closed segment IDs safe to reclaim ONCE a `MANIFEST` with `manifest_node_lsn >=
    /// durable_manifest_node_lsn` is durably persisted:
    /// 1. `segment_seq != active_segment_seq`,
    /// 2. `seg.max_node_lsn <= durable_manifest_node_lsn` (protects `tablet_seq == 0` control frames!),
    /// 3. `tracker.can_reclaim_closed_segment(&seg.span)` (protects uncheckpointed data samples).
    pub fn reclaimable_closed_segment_seqs(
        &self,
        tracker: &NodeWalCheckpointTracker,
        durable_manifest_node_lsn: u64,
    ) -> Vec<u64> {
        self.closed_segments
            .iter()
            .filter(|seg| {
                seg.can_reclaim_at(self.active_segment_seq, durable_manifest_node_lsn, tracker)
            })
            .map(|seg| seg.span.segment_seq)
            .collect()
    }

    /// Returns file paths for `segment_seqs` (strictly excluding `active_segment_seq`).
    pub fn closed_segment_paths_for(&self, segment_seqs: &[u64]) -> Vec<PathBuf> {
        self.closed_segments
            .iter()
            .filter(|seg| {
                seg.span.segment_seq != self.active_segment_seq
                    && segment_seqs.contains(&seg.span.segment_seq)
            })
            .map(|seg| self.dir.join(wal_segment_filename(seg.span.segment_seq)))
            .collect()
    }

    /// Commits removal of already-reclaimed closed segment metadata after `MANIFEST` publication succeeded.
    pub fn commit_reclaimed_closed_segments(&mut self, reclaimed_seqs: &[u64]) {
        if reclaimed_seqs.is_empty() {
            return;
        }
        self.closed_segments.retain(|seg| {
            seg.span.segment_seq == self.active_segment_seq
                || !reclaimed_seqs.contains(&seg.span.segment_seq)
        });
    }

    /// Persists pre-encoded contiguous WAL frames ending at `end_lsn` in ONE `write_all_at` +
    /// ONE `sync_data` group commit. Caller must ensure frames start at `self.next_node_lsn`.
    pub fn append_encoded_durable(
        &mut self,
        fs: &F,
        encoded_batch: &[u8],
        end_lsn: u64,
        seq_updates: &[(TabletId, TabletSeq)],
    ) -> Result<()> {
        self.append_with_late_batch(fs, encoded_batch, end_lsn, seq_updates, None)
    }

    fn append_with_late_batch(
        &mut self,
        fs: &F,
        encoded_batch: &[u8],
        end_lsn: u64,
        seq_updates: &[(TabletId, TabletSeq)],
        coord: Option<&Mutex<WalIoCoord>>,
    ) -> Result<()> {
        if encoded_batch.is_empty() {
            return Ok(());
        }
        #[cfg(not(test))]
        reject_coalesced_frames_in_encoded_batch(encoded_batch)?;
        let mut next_lsn = end_lsn
            .checked_add(1)
            .ok_or(ContractError::InvalidArgument("node_lsn overflow"))?;
        if self.active_offset > WAL_SEGMENT_HEADER_LEN as u64
            && self
                .active_offset
                .saturating_add(encoded_batch.len() as u64)
                > self.max_segment_bytes
        {
            self.rotate_if_non_empty(fs)?;
        }

        let len = encoded_batch.len() as u64;
        let mut offset = self
            .active_offset
            .checked_add(len)
            .ok_or(ContractError::InvalidArgument("WAL offset overflow"))?;
        write_all_at(&self.active_file, encoded_batch, self.active_offset)
            .map_err(|e| ContractError::StorageIo(format!("write WAL batch: {e}")))?;

        // Only this flusher owns the writer. At most one contiguous batch that
        // became ready during the write can still share this barrier, without
        // rotating or waiting.
        let mut late = coord.and_then(|c| {
            try_take_late(
                c,
                next_lsn,
                len,
                self.max_segment_bytes.saturating_sub(offset),
            )
        });
        if let Some(batch) = &late {
            #[cfg(not(test))]
            reject_coalesced_frames_in_encoded_batch(&batch.bytes)?;
            write_all_at(&self.active_file, &batch.bytes, offset)
                .map_err(|e| ContractError::StorageIo(format!("write late WAL batch: {e}")))?;
            offset += batch.bytes.len() as u64;
            next_lsn = batch.end_lsn + 1;
        }
        self.active_file
            .sync_data()
            .map_err(|e| ContractError::StorageIo(format!("sync_data WAL batch: {e}")))?;

        self.active_offset = offset;
        self.next_node_lsn = next_lsn;
        self.active_max_node_lsn = self.active_max_node_lsn.max(next_lsn - 1);
        self.total_syncs += 1;
        let late_seqs = late.take().map_or_else(Vec::new, |batch| batch.seq_updates);
        for &(tid, seq) in seq_updates.iter().chain(late_seqs.iter()) {
            let entry = self
                .active_tablet_max_seq
                .entry(tid)
                .or_insert(TabletSeq::ZERO);
            if seq > *entry {
                *entry = seq;
            }
        }
        Ok(())
    }

    /// Coalesces and persists `records` in ONE `write_all_at` + ONE `sync_data` group commit!
    pub fn append_batch_durable(
        &mut self,
        fs: &F,
        records: &[(TabletId, Epoch, TabletSeq, ScopeId, WalRecordPayload)],
    ) -> Result<()> {
        if records.is_empty() {
            return Ok(());
        }
        let (encoded_batch, end_lsn, seq_updates) = encode_wal_batch(self.next_node_lsn, records)?;
        self.append_encoded_durable(fs, &encoded_batch, end_lsn, &seq_updates)
    }

    pub(crate) fn flush_meta(&self) -> WalFlushMeta {
        WalFlushMeta {
            flushed_lsn: self.last_durable_node_lsn(),
            active_segment_seq: self.active_segment_seq,
            closed_segments: self.closed_segments.clone(),
            total_syncs: self.total_syncs,
        }
    }
}

/// Rejects any pre-encoded WAL buffer containing a legacy `WalFrameKind::CoalescedBatch`
/// (kind 6) frame in non-test builds before touching disk.
#[cfg(not(test))]
fn reject_coalesced_frames_in_encoded_batch(encoded_batch: &[u8]) -> Result<()> {
    let mut offset = 0usize;
    while offset < encoded_batch.len() {
        let rest = &encoded_batch[offset..];
        if rest.len() < TABLET_WAL_HEADER_LEN {
            return Err(ContractError::InvalidArgument(
                "truncated WAL frame header in encoded batch",
            ));
        }
        if rest[28] == WalFrameKind::CoalescedBatch as u8 {
            return Err(ContractError::InvalidArgument(
                "coalesced kind-6 WAL frame encoding is disabled in v0.1.0",
            ));
        }
        let payload_len = u32::from_le_bytes([rest[36], rest[37], rest[38], rest[39]]) as usize;
        let frame_len = TABLET_WAL_HEADER_LEN
            .checked_add(payload_len)
            .ok_or(ContractError::InvalidArgument("WAL frame length overflow"))?;
        if frame_len > rest.len() {
            return Err(ContractError::InvalidArgument(
                "truncated WAL frame payload in encoded batch",
            ));
        }
        offset += frame_len;
    }
    Ok(())
}

/// Encoded contiguous WAL bytes, inclusive `end_lsn`, and per-tablet `tablet_seq` updates.
pub type EncodedWalBatch = (Vec<u8>, u64, Vec<(TabletId, TabletSeq)>);

/// Appends one `WalRecordPayload` frame (header + body) into `out` at `node_lsn`.
#[inline]
pub(crate) fn append_wal_frame_into(
    out: &mut Vec<u8>,
    node_lsn: u64,
    tablet_id: TabletId,
    epoch: Epoch,
    tablet_seq: TabletSeq,
    scope_id: ScopeId,
    payload: &WalRecordPayload,
) -> Result<()> {
    let frame_start = out.len();
    let body_start = frame_start + TABLET_WAL_HEADER_LEN;
    out.resize(body_start, 0);
    let hdr =
        payload.append_body_with_lsn(node_lsn, tablet_id, epoch, tablet_seq, scope_id, out)?;
    out[frame_start..body_start].copy_from_slice(&hdr.encode()?);
    Ok(())
}

/// Appends one `PrimaryWrite` frame for validated homogeneous float rows (no inline defs or
/// exemplars) using compact `WAL_FLAG_COMPACT_FLOATS` encoding (shared timestamp/origin header
/// + `(slot: u16, local: uvarint, f64)` per row).
#[allow(clippy::too_many_arguments)]
pub(crate) fn append_compact_primary_floats_frame_into(
    out: &mut Vec<u8>,
    node_lsn: u64,
    tablet_id: TabletId,
    epoch: Epoch,
    tablet_seq: TabletSeq,
    scope_id: ScopeId,
    recorded_at: MonoMillis,
    sub_batch_id: SubBatchId,
    payload_sha256: &[u8; 32],
    timestamp_ms: i64,
    start_timestamp_ms: i64,
    origin: OriginSeq,
    rows: &[(SeriesId, f64)],
) -> Result<()> {
    check_item_count(rows.len())?;
    if rows.is_empty() {
        return Err(ContractError::InvalidArgument(
            "compact primary float WAL frame requires at least one row",
        ));
    }
    let frame_start = out.len();
    let body_start = frame_start + TABLET_WAL_HEADER_LEN;
    out.resize(body_start, 0);
    out.extend_from_slice(&node_lsn.to_le_bytes());
    out.push(1u8);
    put_uvarint(out, recorded_at.0);
    out.extend_from_slice(&sub_batch_id.to_le_bytes());
    out.extend_from_slice(payload_sha256);
    put_uvarint(out, 0u64); // series_defs.len() == 0
    put_uvarint(out, rows.len() as u64);
    encode_wal_compact_float_rows(out, timestamp_ms, start_timestamp_ms, origin, rows);
    let hdr = TabletWalHeader::for_payload(
        tablet_id,
        epoch,
        tablet_seq,
        scope_id,
        WalFrameKind::Samples,
        WAL_FLAG_COMPACT_FLOATS,
        rows.len() as u32,
        &out[body_start..],
    )?;
    let hdr_dst: &mut [u8; TABLET_WAL_HEADER_LEN] = (&mut out[frame_start..body_start])
        .try_into()
        .expect("WAL header slice length");
    hdr.encode_validated_into(hdr_dst);
    Ok(())
}

/// Appends one `SecondaryReplicate` frame for validated homogeneous float rows (no inline defs or
/// exemplars) using compact `WAL_FLAG_COMPACT_FLOATS` encoding.
#[allow(clippy::too_many_arguments)]
pub(crate) fn append_compact_secondary_floats_frame_into(
    out: &mut Vec<u8>,
    node_lsn: u64,
    tablet_id: TabletId,
    epoch: Epoch,
    tablet_seq: TabletSeq,
    scope_id: ScopeId,
    recorded_at: MonoMillis,
    sub_batch_id: SubBatchId,
    payload_sha256: &[u8; 32],
    piggybacked_committed_seq: TabletSeq,
    timestamp_ms: i64,
    start_timestamp_ms: i64,
    origin: OriginSeq,
    rows: &[(SeriesId, f64)],
) -> Result<()> {
    check_item_count(rows.len())?;
    if rows.is_empty() {
        return Err(ContractError::InvalidArgument(
            "compact secondary float WAL frame requires at least one row",
        ));
    }
    let frame_start = out.len();
    let body_start = frame_start + TABLET_WAL_HEADER_LEN;
    out.resize(body_start, 0);
    out.extend_from_slice(&node_lsn.to_le_bytes());
    out.push(2u8);
    put_uvarint(out, recorded_at.0);
    out.extend_from_slice(&sub_batch_id.to_le_bytes());
    out.extend_from_slice(payload_sha256);
    put_uvarint(out, piggybacked_committed_seq.0);
    put_uvarint(out, 0u64); // inline_series_defs.len() == 0
    put_uvarint(out, rows.len() as u64);
    encode_wal_compact_float_rows(out, timestamp_ms, start_timestamp_ms, origin, rows);
    let hdr = TabletWalHeader::for_payload(
        tablet_id,
        epoch,
        tablet_seq,
        scope_id,
        WalFrameKind::Samples,
        WAL_FLAG_COMPACT_FLOATS,
        rows.len() as u32,
        &out[body_start..],
    )?;
    let hdr_dst: &mut [u8; TABLET_WAL_HEADER_LEN] = (&mut out[frame_start..body_start])
        .try_into()
        .expect("WAL header slice length");
    hdr.encode_validated_into(hdr_dst);
    Ok(())
}

/// One primary tablet sub-batch encoded inside a [`WalFrameKind::CoalescedBatch`] super-frame.
/// Test-only helper for read/recovery compatibility fixtures; production writes never emit kind 6.
#[cfg(test)]
pub(crate) struct CompactPrimaryEntry<'a> {
    pub tablet_id: TabletId,
    pub epoch: Epoch,
    pub tablet_seq: TabletSeq,
    pub sub_batch_id: SubBatchId,
    pub payload_sha256: &'a [u8; 32],
    pub rows: &'a [(SeriesId, f64)],
}

/// One secondary tablet sub-batch encoded inside a [`WalFrameKind::CoalescedBatch`] super-frame.
/// Test-only helper for read/recovery compatibility fixtures; production writes never emit kind 6.
#[cfg(test)]
pub(crate) struct CompactSecondaryEntry<'a> {
    pub tablet_id: TabletId,
    pub epoch: Epoch,
    pub tablet_seq: TabletSeq,
    pub piggybacked_committed_seq: TabletSeq,
    pub origin_epoch: Epoch,
    pub origin_seq: TabletSeq,
    pub sub_batch_id: SubBatchId,
    pub payload_sha256: &'a [u8; 32],
    pub rows: &'a [(SeriesId, f64)],
}

/// Test-only encoder for a legacy `WalFrameKind::CoalescedBatch` (kind 6) 48-byte header so
/// unit tests can construct on-disk compatibility fixtures even though `hourwing-tablet-contract`
/// rejects kind-6 encoding in non-test builds.
#[cfg(test)]
#[allow(clippy::too_many_arguments)]
fn encode_legacy_coalesced_header_into(
    out: &mut [u8; TABLET_WAL_HEADER_LEN],
    tablet_id: TabletId,
    epoch: Epoch,
    tablet_seq: TabletSeq,
    scope_id: ScopeId,
    flags: u8,
    ordinal_count: u32,
    payload: &[u8],
) -> Result<()> {
    let payload_len = u32::try_from(payload.len())
        .map_err(|_| ContractError::InvalidArgument("WAL payload exceeds u32"))?;
    let hdr = TabletWalHeader {
        tablet_id,
        epoch,
        tablet_seq,
        scope_id,
        kind: WalFrameKind::CoalescedBatch,
        flags,
        ordinal_count,
        payload_len,
        payload_crc32c: crc32c::crc32c(payload),
    };
    hdr.validate()?;
    out[0..8].copy_from_slice(&hdr.tablet_id.0.to_le_bytes());
    out[8..16].copy_from_slice(&hdr.epoch.0.to_le_bytes());
    out[16..24].copy_from_slice(&hdr.tablet_seq.0.to_le_bytes());
    out[24..28].copy_from_slice(&hdr.scope_id.0.to_le_bytes());
    out[28] = WalFrameKind::CoalescedBatch as u8;
    out[29] = hdr.flags;
    out[30..32].copy_from_slice(&0u16.to_le_bytes());
    out[32..36].copy_from_slice(&hdr.ordinal_count.to_le_bytes());
    out[36..40].copy_from_slice(&hdr.payload_len.to_le_bytes());
    out[40..44].copy_from_slice(&hdr.payload_crc32c.to_le_bytes());
    let header_crc = crc32c::crc32c(&out[0..44]);
    out[44..48].copy_from_slice(&header_crc.to_le_bytes());
    Ok(())
}

/// Appends one multi-tablet [`WalFrameKind::CoalescedBatch`] super-frame carrying `>= 2`
/// contiguous primary compact-float records (`node_lsn = base_node_lsn + i`) under one
/// 48-byte `TabletWalHeader` and CRC32C pair.
///
/// Gated to `#[cfg(test)]` so production write paths cannot emit kind-6 frames in `v0.1.0`.
#[cfg(test)]
pub(crate) fn append_coalesced_primary_floats_super_frame_into(
    out: &mut Vec<u8>,
    base_node_lsn: u64,
    scope_id: ScopeId,
    recorded_at: MonoMillis,
    timestamp_ms: i64,
    start_timestamp_ms: i64,
    entries: &[CompactPrimaryEntry<'_>],
) -> Result<()> {
    if entries.len() < 2 {
        return Err(ContractError::InvalidArgument(
            "coalesced WAL super-frame requires at least two entries",
        ));
    }
    check_item_count(entries.len())?;
    base_node_lsn
        .checked_add((entries.len() - 1) as u64)
        .ok_or(ContractError::InvalidArgument("WAL node_lsn overflow"))?;
    let frame_start = out.len();
    let body_start = frame_start + TABLET_WAL_HEADER_LEN;
    out.resize(body_start, 0);
    out.extend_from_slice(&base_node_lsn.to_le_bytes());
    out.push(1u8);
    put_uvarint(out, entries.len() as u64);
    put_uvarint(out, recorded_at.0);
    put_varint(out, timestamp_ms);
    put_varint(out, start_timestamp_ms);
    let mut total_samples: usize = 0;
    for entry in entries {
        if !entry.tablet_id.is_valid()
            || !entry.epoch.is_nonzero()
            || entry.tablet_seq == TabletSeq::ZERO
        {
            return Err(ContractError::InvalidArgument(
                "coalesced primary float entry requires valid tablet_id, epoch, and seq",
            ));
        }
        if entry.rows.is_empty() {
            return Err(ContractError::InvalidArgument(
                "coalesced primary float entry requires at least one row",
            ));
        }
        check_item_count(entry.rows.len())?;
        total_samples =
            total_samples
                .checked_add(entry.rows.len())
                .ok_or(ContractError::InvalidArgument(
                    "coalesced WAL sample count overflow",
                ))?;
        put_uvarint(out, entry.tablet_id.0);
        put_uvarint(out, entry.epoch.0);
        put_uvarint(out, entry.tablet_seq.0);
        out.extend_from_slice(&entry.sub_batch_id.to_le_bytes());
        out.extend_from_slice(entry.payload_sha256);
        put_uvarint(out, entry.rows.len() as u64);
        encode_wal_compact_float_pairs(out, entry.rows);
    }
    let total_samples_u32 = u32::try_from(total_samples)
        .map_err(|_| ContractError::InvalidArgument("coalesced WAL sample count exceeds u32"))?;
    let first = &entries[0];
    let (hdr_slice, body_slice) = out[frame_start..].split_at_mut(TABLET_WAL_HEADER_LEN);
    let hdr_dst: &mut [u8; TABLET_WAL_HEADER_LEN] =
        hdr_slice.try_into().expect("WAL header slice length");
    encode_legacy_coalesced_header_into(
        hdr_dst,
        first.tablet_id,
        first.epoch,
        first.tablet_seq,
        scope_id,
        WAL_FLAG_COMPACT_FLOATS,
        total_samples_u32,
        body_slice,
    )?;
    Ok(())
}

/// Appends one multi-tablet [`WalFrameKind::CoalescedBatch`] super-frame carrying `>= 2`
/// contiguous secondary compact-float records (`node_lsn = base_node_lsn + i`) under one
/// 48-byte `TabletWalHeader` and CRC32C pair.
///
/// Gated to `#[cfg(test)]` so production write paths cannot emit kind-6 frames in `v0.1.0`.
#[cfg(test)]
pub(crate) fn append_coalesced_secondary_floats_super_frame_into(
    out: &mut Vec<u8>,
    base_node_lsn: u64,
    scope_id: ScopeId,
    recorded_at: MonoMillis,
    timestamp_ms: i64,
    start_timestamp_ms: i64,
    entries: &[CompactSecondaryEntry<'_>],
) -> Result<()> {
    if entries.len() < 2 {
        return Err(ContractError::InvalidArgument(
            "coalesced WAL super-frame requires at least two entries",
        ));
    }
    check_item_count(entries.len())?;
    base_node_lsn
        .checked_add((entries.len() - 1) as u64)
        .ok_or(ContractError::InvalidArgument("WAL node_lsn overflow"))?;
    let frame_start = out.len();
    let body_start = frame_start + TABLET_WAL_HEADER_LEN;
    out.resize(body_start, 0);
    out.extend_from_slice(&base_node_lsn.to_le_bytes());
    out.push(2u8);
    put_uvarint(out, entries.len() as u64);
    put_uvarint(out, recorded_at.0);
    put_varint(out, timestamp_ms);
    put_varint(out, start_timestamp_ms);
    let mut total_samples: usize = 0;
    for entry in entries {
        if !entry.tablet_id.is_valid()
            || !entry.epoch.is_nonzero()
            || entry.tablet_seq == TabletSeq::ZERO
        {
            return Err(ContractError::InvalidArgument(
                "coalesced secondary float entry requires valid tablet_id, epoch, and seq",
            ));
        }
        if entry.rows.is_empty() {
            return Err(ContractError::InvalidArgument(
                "coalesced secondary float entry requires at least one row",
            ));
        }
        check_item_count(entry.rows.len())?;
        total_samples =
            total_samples
                .checked_add(entry.rows.len())
                .ok_or(ContractError::InvalidArgument(
                    "coalesced WAL sample count overflow",
                ))?;
        put_uvarint(out, entry.tablet_id.0);
        put_uvarint(out, entry.epoch.0);
        put_uvarint(out, entry.tablet_seq.0);
        put_uvarint(out, entry.piggybacked_committed_seq.0);
        put_uvarint(out, entry.origin_epoch.0);
        put_uvarint(out, entry.origin_seq.0);
        out.extend_from_slice(&entry.sub_batch_id.to_le_bytes());
        out.extend_from_slice(entry.payload_sha256);
        put_uvarint(out, entry.rows.len() as u64);
        encode_wal_compact_float_pairs(out, entry.rows);
    }
    let total_samples_u32 = u32::try_from(total_samples)
        .map_err(|_| ContractError::InvalidArgument("coalesced WAL sample count exceeds u32"))?;
    let first = &entries[0];
    let (hdr_slice, body_slice) = out[frame_start..].split_at_mut(TABLET_WAL_HEADER_LEN);
    let hdr_dst: &mut [u8; TABLET_WAL_HEADER_LEN] =
        hdr_slice.try_into().expect("WAL header slice length");
    encode_legacy_coalesced_header_into(
        hdr_dst,
        first.tablet_id,
        first.epoch,
        first.tablet_seq,
        scope_id,
        WAL_FLAG_COMPACT_FLOATS,
        total_samples_u32,
        body_slice,
    )?;
    Ok(())
}

/// Pure-CPU WAL frame encoding starting at `start_lsn`, suitable for execution outside the pool lock.
pub fn encode_wal_batch(
    start_lsn: u64,
    records: &[(TabletId, Epoch, TabletSeq, ScopeId, WalRecordPayload)],
) -> Result<EncodedWalBatch> {
    if records.is_empty() {
        return Ok((Vec::new(), start_lsn.saturating_sub(1), Vec::new()));
    }
    let approx_bytes: usize = records
        .iter()
        .map(|(_, _, _, _, payload)| match payload {
            WalRecordPayload::PrimaryWrite {
                series_defs,
                samples,
                exemplars,
                ..
            } => 128 + series_defs.len() * 256 + samples.len() * 36 + exemplars.len() * 96,
            WalRecordPayload::SecondaryReplicate {
                inline_series_defs,
                samples,
                exemplars,
                ..
            } => 128 + inline_series_defs.len() * 256 + samples.len() * 36 + exemplars.len() * 96,
            _ => 96,
        })
        .sum();
    let mut encoded_batch = Vec::with_capacity(approx_bytes);
    let mut lsn_cursor = start_lsn;
    let mut seq_updates: Vec<(TabletId, TabletSeq)> = Vec::with_capacity(records.len());

    for (tid, ep, seq, scope, payload) in records {
        append_wal_frame_into(
            &mut encoded_batch,
            lsn_cursor,
            *tid,
            *ep,
            *seq,
            *scope,
            payload,
        )?;
        if seq.0 > 0 {
            seq_updates.push((*tid, *seq));
        }
        lsn_cursor = lsn_cursor
            .checked_add(1)
            .ok_or(ContractError::InvalidArgument("node_lsn overflow"))?;
    }
    Ok((encoded_batch, lsn_cursor.saturating_sub(1), seq_updates))
}

/// Durable WAL metadata snapshot returned after a flush or rotation so the pool can publish
/// without acquiring the WAL I/O writer mutex.
#[derive(Clone, Debug)]
pub struct WalFlushMeta {
    pub flushed_lsn: u64,
    pub active_segment_seq: u64,
    pub closed_segments: Vec<ClosedWalSegmentMeta>,
    pub total_syncs: u64,
}

struct ReadyWalBatch {
    end_lsn: u64,
    bytes: Vec<u8>,
    seq_updates: Vec<(TabletId, TabletSeq)>,
}

struct WalIoCoord {
    flushed_lsn: u64,
    late_coalesced_batches: u64,
    ready: BTreeMap<u64, ReadyWalBatch>,
    flushing: bool,
    poisoned: Option<ContractError>,
    pending_reclaimed: BTreeSet<u64>,
    last_meta: WalFlushMeta,
}

// Cap the combined bytes only when extending. Never split the original prefix.
const MAX_LATE_GROUP_BYTES: u64 = 1 << 20;

fn try_take_late(
    coord: &Mutex<WalIoCoord>,
    next_lsn: u64,
    first_bytes: u64,
    segment_left: u64,
) -> Option<ReadyWalBatch> {
    let room = segment_left.min(MAX_LATE_GROUP_BYTES.saturating_sub(first_bytes));
    if room == 0 {
        return None;
    }
    // Called with the writer locked. Never block on coord or hold it across I/O.
    let mut coord = coord.try_lock()?;
    if coord.poisoned.is_some() || !coord.flushing {
        return None;
    }
    let batch = coord.ready.get(&next_lsn)?;
    let len = batch.bytes.len() as u64;
    if len == 0 || len > room || batch.end_lsn < next_lsn || batch.end_lsn == u64::MAX {
        return None;
    }
    coord.ready.remove(&next_lsn)
}

/// One sample per call that waited for a contiguous WAL prefix, including
/// duplicate waiters and callers woken by a failure. Includes mutex reacquisition.
pub static WAL_PREFIX_WAIT: Histogram = Histogram::new();

#[derive(Default)]
struct PrefixWait {
    elapsed: Option<Duration>,
}

impl PrefixWait {
    fn wait(&mut self, ready: &Condvar, coord: &mut MutexGuard<'_, WalIoCoord>) {
        // A waiter can become the flusher after a wakeup. Accumulate only
        // time inside wait(), excluding any I/O it subsequently performs.
        let start = Instant::now();
        ready.wait(coord);
        *self.elapsed.get_or_insert(Duration::ZERO) += start.elapsed();
    }
}

impl Drop for PrefixWait {
    fn drop(&mut self) {
        if let Some(elapsed) = self.elapsed {
            WAL_PREFIX_WAIT.observe(elapsed);
        }
    }
}

/// Shared WAL I/O coordinator that runs `write_all_at` + `sync_data` completely outside the
/// tablet pool mutex while enforcing strict contiguous `node_lsn` order, coalescing concurrent
/// ready batches into a single `fsync`, and fail-stop poisoning all waiters on any disk error.
pub struct WalIo<F: Fs> {
    coord: Mutex<WalIoCoord>,
    ready_cv: Condvar,
    writer: Mutex<SharedWalWriter<F>>,
    // A prepared flush can still write at the old offset after its pool
    // drops. Release the directory only after the last writer is gone.
    _product_lock: Option<hourwing_faultfs::LockGuard>,
}

impl<F: Fs> WalIo<F> {
    pub fn new(writer: SharedWalWriter<F>) -> Self {
        Self::with_product_lock(writer, None)
    }

    pub(crate) fn with_product_lock(
        writer: SharedWalWriter<F>,
        product_lock: Option<hourwing_faultfs::LockGuard>,
    ) -> Self {
        let last_meta = writer.flush_meta();
        let flushed_lsn = last_meta.flushed_lsn;
        Self {
            coord: Mutex::new(WalIoCoord {
                flushed_lsn,
                late_coalesced_batches: 0,
                ready: BTreeMap::new(),
                flushing: false,
                poisoned: None,
                pending_reclaimed: BTreeSet::new(),
                last_meta,
            }),
            ready_cv: Condvar::new(),
            writer: Mutex::new(writer),
            _product_lock: product_lock,
        }
    }

    pub fn lock_writer(&self) -> MutexGuard<'_, SharedWalWriter<F>> {
        self.writer.lock()
    }

    #[inline]
    pub fn total_syncs(&self) -> u64 {
        self.coord.lock().last_meta.total_syncs
    }

    /// Additional batches picked up after the first write and synced successfully.
    pub fn late_coalesced_batches(&self) -> u64 {
        self.coord.lock().late_coalesced_batches
    }

    #[inline]
    pub fn next_node_lsn(&self) -> u64 {
        self.coord.lock().flushed_lsn.saturating_add(1)
    }

    #[inline]
    pub fn last_durable_node_lsn(&self) -> u64 {
        self.coord.lock().flushed_lsn
    }

    /// Permanently poisons the WAL I/O coordinator and wakes all waiting writers.
    pub fn poison(&self, err: ContractError) {
        let mut coord = self.coord.lock();
        coord.ready.clear();
        if coord.poisoned.is_none() {
            coord.poisoned = Some(err);
        }
        self.ready_cv.notify_all();
    }

    /// Records closed segments already unlinked/retired by online maintenance without blocking
    /// on an active `sync_data`.
    pub fn mark_reclaimed_closed_segments(&self, segment_seqs: &[u64]) {
        if segment_seqs.is_empty() {
            return;
        }
        let mut coord = self.coord.lock();
        coord.pending_reclaimed.extend(segment_seqs.iter().copied());
        let active = coord.last_meta.active_segment_seq;
        coord.last_meta.closed_segments.retain(|seg| {
            seg.span.segment_seq == active || !segment_seqs.contains(&seg.span.segment_seq)
        });
    }

    /// Waits until `target_lsn` is durably flushed on disk (used when a concurrent duplicate
    /// request hits an entry still in flight in `pending_tablets`).
    pub fn wait_flushed(&self, target_lsn: u64) -> Result<WalFlushMeta> {
        let mut prefix_wait = PrefixWait::default();
        let mut coord = self.coord.lock();
        loop {
            if let Some(err) = &coord.poisoned {
                return Err(err.clone());
            }
            if coord.flushed_lsn >= target_lsn {
                return Ok(coord.last_meta.clone());
            }
            prefix_wait.wait(&self.ready_cv, &mut coord);
        }
    }

    /// Submits a pre-encoded contiguous batch `[start_lsn..=end_lsn]` and blocks until at least
    /// `end_lsn` is durably synced on disk. The ready prefix and at most one
    /// late contiguous batch share a single `sync_data`.
    pub fn flush_encoded_batch(
        &self,
        fs: &F,
        start_lsn: u64,
        end_lsn: u64,
        bytes: Vec<u8>,
        seq_updates: Vec<(TabletId, TabletSeq)>,
    ) -> Result<WalFlushMeta> {
        self.flush_ready(fs, start_lsn, end_lsn, bytes, seq_updates, None)
    }

    pub(crate) fn flush_ready(
        &self,
        fs: &F,
        start_lsn: u64,
        end_lsn: u64,
        bytes: Vec<u8>,
        seq_updates: Vec<(TabletId, TabletSeq)>,
        collect_until: Option<Instant>,
    ) -> Result<WalFlushMeta> {
        #[cfg(not(test))]
        reject_coalesced_frames_in_encoded_batch(&bytes)?;
        let mut prefix_wait = PrefixWait::default();
        let mut coord = self.coord.lock();
        if let Some(err) = &coord.poisoned {
            return Err(err.clone());
        }
        coord.ready.insert(
            start_lsn,
            ReadyWalBatch {
                end_lsn,
                bytes,
                seq_updates,
            },
        );
        // While a flusher already holds `coord.flushing`, waiters parked on `ready_cv`
        // cannot start a flush or observe durable completion until the active `sync_data`
        // finishes. Skip waking them to avoid a thundering herd on `coord.lock()`.
        // Tests in `wait_tests` synchronize on `ready_cv` during `coord.flushing`.
        if !coord.flushing || cfg!(test) {
            self.ready_cv.notify_all();
        }

        // One notification (including a spurious wakeup) ends collection.
        // With no writer or pool lock held, a second submitter can become
        // the flusher immediately. Durable visibility still follows only
        // the shared sync, including on poison and rotation.
        if let Some(deadline) = collect_until {
            if !coord.flushing
                && coord.ready.len() == 1
                && coord.flushed_lsn.checked_add(1) == Some(start_lsn)
                && deadline > Instant::now()
            {
                self.ready_cv.wait_until(&mut coord, deadline);
            }
        }

        loop {
            if let Some(err) = &coord.poisoned {
                return Err(err.clone());
            }
            if coord.flushed_lsn >= end_lsn {
                return Ok(coord.last_meta.clone());
            }
            let next_expected = coord.flushed_lsn.saturating_add(1);
            if !coord.flushing && coord.ready.contains_key(&next_expected) {
                coord.flushing = true;
                let mut cursor = next_expected;
                let mut batch_end = coord.flushed_lsn;
                let mut batches = Vec::new();
                while let Some(item) = coord.ready.remove(&cursor) {
                    batch_end = item.end_lsn;
                    cursor = item.end_lsn.saturating_add(1);
                    batches.push(item);
                }
                let pending_reclaimed: Vec<u64> = std::mem::take(&mut coord.pending_reclaimed)
                    .into_iter()
                    .collect();
                drop(coord);

                let io_res = (|| -> Result<WalFlushMeta> {
                    let mut writer = self.writer.lock();
                    if !pending_reclaimed.is_empty() {
                        writer.commit_reclaimed_closed_segments(&pending_reclaimed);
                    }
                    if batches.len() == 1 {
                        let item = &batches[0];
                        writer.append_with_late_batch(
                            fs,
                            &item.bytes,
                            item.end_lsn,
                            &item.seq_updates,
                            Some(&self.coord),
                        )?;
                    } else {
                        let total_len: usize = batches.iter().map(|b| b.bytes.len()).sum();
                        let total_seqs: usize = batches.iter().map(|b| b.seq_updates.len()).sum();
                        let mut merged = std::mem::take(&mut writer.merge_buf);
                        let mut merged_seqs = std::mem::take(&mut writer.merge_seqs);
                        merged.clear();
                        merged_seqs.clear();
                        if merged.capacity() < total_len {
                            merged.reserve(total_len - merged.len());
                        }
                        if merged_seqs.capacity() < total_seqs {
                            merged_seqs.reserve(total_seqs - merged_seqs.len());
                        }
                        for item in batches {
                            merged.extend_from_slice(&item.bytes);
                            merged_seqs.extend(item.seq_updates);
                        }
                        let res = writer.append_with_late_batch(
                            fs,
                            &merged,
                            batch_end,
                            &merged_seqs,
                            Some(&self.coord),
                        );
                        // Keep scratch bounded (<= 4 MiB) so steady-state group commits avoid
                        // repeated glibc mmap/munmap while huge spikes still release memory.
                        if merged.capacity() <= 4 << 20 {
                            writer.merge_buf = merged;
                        }
                        if merged_seqs.capacity() <= 16_384 {
                            writer.merge_seqs = merged_seqs;
                        }
                        res?;
                    }
                    Ok(writer.flush_meta())
                })();

                coord = self.coord.lock();
                coord.flushing = false;
                match io_res {
                    Ok(mut meta) => {
                        if meta.flushed_lsn > batch_end {
                            coord.late_coalesced_batches += 1;
                        }
                        if !coord.pending_reclaimed.is_empty() {
                            let active = meta.active_segment_seq;
                            meta.closed_segments.retain(|seg| {
                                seg.span.segment_seq == active
                                    || !coord.pending_reclaimed.contains(&seg.span.segment_seq)
                            });
                        }
                        coord.flushed_lsn = meta.flushed_lsn;
                        coord.last_meta = meta;
                        self.ready_cv.notify_all();
                    }
                    Err(err) => {
                        coord.ready.clear();
                        coord.poisoned = Some(err.clone());
                        self.ready_cv.notify_all();
                        return Err(err);
                    }
                }
                continue;
            }
            prefix_wait.wait(&self.ready_cv, &mut coord);
        }
    }

    /// Synchronous append used by exclusive control/admin/simulation paths when no async WAL
    /// flushes are in flight.
    pub fn append_batch_durable_sync(
        &self,
        fs: &F,
        records: &[(TabletId, Epoch, TabletSeq, ScopeId, WalRecordPayload)],
    ) -> Result<WalFlushMeta> {
        let pending_reclaimed = {
            let mut coord = self.coord.lock();
            if let Some(err) = &coord.poisoned {
                return Err(err.clone());
            }
            std::mem::take(&mut coord.pending_reclaimed)
                .into_iter()
                .collect::<Vec<_>>()
        };
        let io_res = (|| -> Result<WalFlushMeta> {
            let mut writer = self.writer.lock();
            if !pending_reclaimed.is_empty() {
                writer.commit_reclaimed_closed_segments(&pending_reclaimed);
            }
            writer.append_batch_durable(fs, records)?;
            Ok(writer.flush_meta())
        })();
        let mut coord = self.coord.lock();
        match io_res {
            Ok(mut meta) => {
                if !coord.pending_reclaimed.is_empty() {
                    let active = meta.active_segment_seq;
                    meta.closed_segments.retain(|seg| {
                        seg.span.segment_seq == active
                            || !coord.pending_reclaimed.contains(&seg.span.segment_seq)
                    });
                }
                coord.flushed_lsn = meta.flushed_lsn;
                coord.last_meta = meta.clone();
                self.ready_cv.notify_all();
                Ok(meta)
            }
            Err(err) => {
                coord.ready.clear();
                coord.poisoned = Some(err.clone());
                self.ready_cv.notify_all();
                Err(err)
            }
        }
    }

    /// Synchronous segment rotation used when no async WAL flushes are in flight.
    pub fn rotate_if_non_empty_sync(&self, fs: &F) -> Result<WalFlushMeta> {
        self.rotate_if_sync(fs, |_| Ok(true))
    }

    /// Only pay for segment creation under the pool lock when this checkpoint
    /// can reclaim the entire segment. The append limit still forces rotation
    /// independently of checkpoint progress.
    pub(crate) fn rotate_for_checkpoint_sync(
        &self,
        fs: &F,
        cuts: &NodeWalCheckpointTracker,
        published_lsn: u64,
    ) -> Result<WalFlushMeta> {
        self.rotate_if_sync(fs, |writer| {
            if writer.last_durable_node_lsn() != published_lsn {
                return Err(ContractError::CorruptFormat(
                    "checkpoint and WAL disagree on the published node LSN",
                ));
            }
            let active_map: BTreeMap<TabletId, TabletSeq> = writer
                .active_tablet_max_seq
                .iter()
                .map(|(&k, &v)| (k, v))
                .collect();
            Ok(cuts.covers_tablet_sequences(&active_map))
        })
    }

    fn rotate_if_sync(
        &self,
        fs: &F,
        should_rotate: impl FnOnce(&SharedWalWriter<F>) -> Result<bool>,
    ) -> Result<WalFlushMeta> {
        let pending_reclaimed = {
            let mut coord = self.coord.lock();
            if let Some(err) = &coord.poisoned {
                return Err(err.clone());
            }
            std::mem::take(&mut coord.pending_reclaimed)
                .into_iter()
                .collect::<Vec<_>>()
        };
        let io_res = (|| -> Result<WalFlushMeta> {
            let mut writer = self.writer.lock();
            if !pending_reclaimed.is_empty() {
                writer.commit_reclaimed_closed_segments(&pending_reclaimed);
            }
            if should_rotate(&writer)? {
                writer.rotate_if_non_empty(fs)?;
            }
            Ok(writer.flush_meta())
        })();
        let mut coord = self.coord.lock();
        match io_res {
            Ok(mut meta) => {
                if !coord.pending_reclaimed.is_empty() {
                    let active = meta.active_segment_seq;
                    meta.closed_segments.retain(|seg| {
                        seg.span.segment_seq == active
                            || !coord.pending_reclaimed.contains(&seg.span.segment_seq)
                    });
                }
                coord.flushed_lsn = meta.flushed_lsn;
                coord.last_meta = meta.clone();
                Ok(meta)
            }
            Err(err) => {
                coord.ready.clear();
                coord.poisoned = Some(err.clone());
                self.ready_cv.notify_all();
                Err(err)
            }
        }
    }
}

#[cfg(test)]
mod encoding_tests {
    use super::*;
    use hourwing_tablet_contract::ids::{OriginSeq, SeriesId};
    use hourwing_tablet_contract::series::CanonicalLabel;
    use hourwing_tablet_contract::SampleValue;

    #[test]
    fn wal_batch_matches_checked_frames_byte_for_byte() {
        let scope = ScopeId::DEFAULT;
        let epoch = Epoch(3);
        let seq = TabletSeq(150);
        let origin = OriginSeq::new(epoch, seq, 0);
        let labels = vec![CanonicalLabel::new("__name__", "requests_total").unwrap()];
        let def = SeriesDef::new(scope, SeriesId(200), labels, origin).unwrap();
        let sample = TimedSample {
            series_id: def.series_id,
            timestamp_ms: 1_700_000_000_000,
            start_timestamp_ms: 0,
            value: SampleValue::Float(42.5),
            origin,
        };
        let samples = vec![
            sample.clone(),
            TimedSample {
                series_id: SeriesId(201),
                value: SampleValue::Float(-0.0),
                ..sample
            },
        ];
        let mut legacy_rows = Vec::new();
        put_uvarint(&mut legacy_rows, samples.len() as u64);
        for row in &samples {
            crate::codec::encode_timed_sample(&mut legacy_rows, row);
        }
        let primary = WalRecordPayload::PrimaryWrite {
            recorded_at: MonoMillis(5000),
            sub_batch_id: SubBatchId(1),
            payload_sha256: [1; 32],
            series_defs: vec![def.clone()],
            samples: samples.clone(),
            exemplars: Vec::new(),
        };
        let secondary = WalRecordPayload::SecondaryReplicate {
            recorded_at: MonoMillis(5001),
            sub_batch_id: SubBatchId(2),
            payload_sha256: [2; 32],
            piggybacked_committed_seq: TabletSeq(149),
            inline_series_defs: vec![def],
            samples,
            exemplars: Vec::new(),
        };
        let fence = WalRecordPayload::Fence { min_epoch: epoch };
        let records = [
            (TabletId(1), epoch, seq, scope, primary),
            (TabletId(2), epoch, seq, scope, secondary),
            (TabletId(1), epoch, TabletSeq::ZERO, scope, fence),
        ];
        let mut expected = Vec::new();
        for (lsn, (id, ep, sq, sc, payload)) in (127..).zip(&records) {
            let (header, body) = payload.encode_with_lsn(lsn, *id, *ep, *sq, *sc).unwrap();
            if *sq != TabletSeq::ZERO {
                assert!(body.ends_with(&legacy_rows));
            }
            header.encode_frame(&body, &mut expected).unwrap();
        }
        let (bytes, end, updates) = encode_wal_batch(127, &records).unwrap();
        assert_eq!(bytes, expected);
        assert_eq!(end, 129);
        assert_eq!(updates, [(TabletId(1), seq), (TabletId(2), seq)]);
    }

    #[test]
    fn golden_bytes_direct_decode_legacy_full_compact_and_coalesced_frames() {
        use hourwing_tablet_contract::ids::SlotId;

        // Hardcoded wire-format golden vectors (decoded directly without self-encoding).
        const GOLDEN_LEGACY_FULL_PRIMARY: &[u8] = &[
            0x01, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x01, 0x00, 0x00, 0x00, 0x00, 0x00,
            0x00, 0x00, 0x01, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x02, 0x00, 0x00, 0x00,
            0x02, 0x00, 0x00, 0x00, 0x01, 0x00, 0x00, 0x00, 0x4d, 0x00, 0x00, 0x00, 0xc2, 0xd1,
            0xee, 0xec, 0x86, 0xc8, 0x8c, 0xe9, 0x01, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
            0x01, 0xe8, 0x07, 0x01, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
            0x00, 0x00, 0x00, 0x00, 0x00, 0xa1, 0xa1, 0xa1, 0xa1, 0xa1, 0xa1, 0xa1, 0xa1, 0xa1,
            0xa1, 0xa1, 0xa1, 0xa1, 0xa1, 0xa1, 0xa1, 0xa1, 0xa1, 0xa1, 0xa1, 0xa1, 0xa1, 0xa1,
            0xa1, 0xa1, 0xa1, 0xa1, 0xa1, 0xa1, 0xa1, 0xa1, 0xa1, 0x00, 0x01, 0x01, 0xd0, 0x0f,
            0x00, 0x01, 0x01, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x40, 0x45, 0x40,
        ];
        const GOLDEN_LEGACY_COMPACT_PRIMARY: &[u8] = &[
            0x01, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x01, 0x00, 0x00, 0x00, 0x00, 0x00,
            0x00, 0x00, 0x02, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x02, 0x00, 0x00, 0x00,
            0x02, 0x04, 0x00, 0x00, 0x02, 0x00, 0x00, 0x00, 0x59, 0x00, 0x00, 0x00, 0x9b, 0x2c,
            0x2f, 0x7e, 0x1c, 0x20, 0x3c, 0xb4, 0x02, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
            0x01, 0xd0, 0x0f, 0x02, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
            0x00, 0x00, 0x00, 0x00, 0x00, 0xb2, 0xb2, 0xb2, 0xb2, 0xb2, 0xb2, 0xb2, 0xb2, 0xb2,
            0xb2, 0xb2, 0xb2, 0xb2, 0xb2, 0xb2, 0xb2, 0xb2, 0xb2, 0xb2, 0xb2, 0xb2, 0xb2, 0xb2,
            0xb2, 0xb2, 0xb2, 0xb2, 0xb2, 0xb2, 0xb2, 0xb2, 0xb2, 0x00, 0x02, 0xa0, 0x1f, 0x00,
            0x01, 0x02, 0x00, 0x00, 0x00, 0x01, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x80,
            0x00, 0x00, 0x02, 0x00, 0x00, 0x00, 0x00, 0x00, 0x80, 0x28, 0x40,
        ];
        const GOLDEN_LEGACY_COMPACT_SECONDARY: &[u8] = &[
            0x02, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x03, 0x00, 0x00, 0x00, 0x00, 0x00,
            0x00, 0x00, 0x05, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x02, 0x00, 0x00, 0x00,
            0x02, 0x04, 0x00, 0x00, 0x02, 0x00, 0x00, 0x00, 0x5b, 0x00, 0x00, 0x00, 0x0b, 0x8d,
            0x78, 0x33, 0x70, 0x22, 0x78, 0xb1, 0x03, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
            0x02, 0xb8, 0x17, 0x03, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
            0x00, 0x00, 0x00, 0x00, 0x00, 0xc3, 0xc3, 0xc3, 0xc3, 0xc3, 0xc3, 0xc3, 0xc3, 0xc3,
            0xc3, 0xc3, 0xc3, 0xc3, 0xc3, 0xc3, 0xc3, 0xc3, 0xc3, 0xc3, 0xc3, 0xc3, 0xc3, 0xc3,
            0xc3, 0xc3, 0xc3, 0xc3, 0xc3, 0xc3, 0xc3, 0xc3, 0xc3, 0x04, 0x00, 0x02, 0xf0, 0x2e,
            0xe8, 0x07, 0x02, 0x05, 0x00, 0x10, 0x00, 0x01, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
            0x1e, 0x40, 0x10, 0x00, 0x02, 0x00, 0x00, 0x00, 0x00, 0x00, 0x80, 0x20, 0x40,
        ];
        const GOLDEN_COALESCED_PRIMARY: &[u8] = &[
            0x01, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x01, 0x00, 0x00, 0x00, 0x00, 0x00,
            0x00, 0x00, 0x03, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x02, 0x00, 0x00, 0x00,
            0x06, 0x04, 0x00, 0x00, 0x02, 0x00, 0x00, 0x00, 0x8d, 0x00, 0x00, 0x00, 0xd6, 0x21,
            0x84, 0x74, 0x45, 0x24, 0x55, 0xe5, 0x0a, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
            0x01, 0x02, 0x88, 0x27, 0xc0, 0x3e, 0x00, 0x01, 0x01, 0x03, 0x0a, 0x00, 0x00, 0x00,
            0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0xd1, 0xd1,
            0xd1, 0xd1, 0xd1, 0xd1, 0xd1, 0xd1, 0xd1, 0xd1, 0xd1, 0xd1, 0xd1, 0xd1, 0xd1, 0xd1,
            0xd1, 0xd1, 0xd1, 0xd1, 0xd1, 0xd1, 0xd1, 0xd1, 0xd1, 0xd1, 0xd1, 0xd1, 0xd1, 0xd1,
            0xd1, 0xd1, 0x01, 0x00, 0x00, 0x01, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0xf4, 0x3f,
            0x02, 0x01, 0x04, 0x0b, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
            0x00, 0x00, 0x00, 0x00, 0x00, 0xd2, 0xd2, 0xd2, 0xd2, 0xd2, 0xd2, 0xd2, 0xd2, 0xd2,
            0xd2, 0xd2, 0xd2, 0xd2, 0xd2, 0xd2, 0xd2, 0xd2, 0xd2, 0xd2, 0xd2, 0xd2, 0xd2, 0xd2,
            0xd2, 0xd2, 0xd2, 0xd2, 0xd2, 0xd2, 0xd2, 0xd2, 0xd2, 0x01, 0x10, 0x00, 0x01, 0x00,
            0x00, 0x00, 0x00, 0x00, 0x00, 0x04, 0x40,
        ];
        const GOLDEN_COALESCED_SECONDARY: &[u8] = &[
            0x01, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x03, 0x00, 0x00, 0x00, 0x00, 0x00,
            0x00, 0x00, 0x05, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x02, 0x00, 0x00, 0x00,
            0x06, 0x04, 0x00, 0x00, 0x02, 0x00, 0x00, 0x00, 0x94, 0x00, 0x00, 0x00, 0x3e, 0xc7,
            0xcc, 0x81, 0x26, 0xe7, 0xb8, 0xcf, 0x14, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
            0x02, 0x02, 0xf0, 0x2e, 0x90, 0x4e, 0xd0, 0x0f, 0x01, 0x03, 0x05, 0x04, 0x02, 0x05,
            0x14, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
            0x00, 0x00, 0xe1, 0xe1, 0xe1, 0xe1, 0xe1, 0xe1, 0xe1, 0xe1, 0xe1, 0xe1, 0xe1, 0xe1,
            0xe1, 0xe1, 0xe1, 0xe1, 0xe1, 0xe1, 0xe1, 0xe1, 0xe1, 0xe1, 0xe1, 0xe1, 0xe1, 0xe1,
            0xe1, 0xe1, 0xe1, 0xe1, 0xe1, 0xe1, 0x01, 0x00, 0x00, 0x01, 0x00, 0x00, 0x00, 0x00,
            0x00, 0x00, 0x0e, 0x40, 0x02, 0x03, 0x06, 0x06, 0x03, 0x06, 0x15, 0x00, 0x00, 0x00,
            0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0xe2, 0xe2,
            0xe2, 0xe2, 0xe2, 0xe2, 0xe2, 0xe2, 0xe2, 0xe2, 0xe2, 0xe2, 0xe2, 0xe2, 0xe2, 0xe2,
            0xe2, 0xe2, 0xe2, 0xe2, 0xe2, 0xe2, 0xe2, 0xe2, 0xe2, 0xe2, 0xe2, 0xe2, 0xe2, 0xe2,
            0xe2, 0xe2, 0x01, 0x10, 0x00, 0x01, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x11, 0x40,
        ];

        // 1. Legacy full-row PrimaryWrite frame.
        let (hdr, body, consumed) =
            TabletWalHeader::decode_frame(GOLDEN_LEGACY_FULL_PRIMARY).unwrap();
        assert_eq!(consumed, GOLDEN_LEGACY_FULL_PRIMARY.len());
        assert_eq!(hdr.kind, WalFrameKind::Samples);
        assert_eq!(hdr.flags, 0);
        let mut out = Vec::new();
        assert_eq!(
            WalRecordPayload::decode_records_with_lsn(hdr, body, 1, &mut out).unwrap(),
            1
        );
        assert_eq!(out[0].node_lsn, 1);
        assert_eq!(out[0].header.tablet_id, TabletId(1));
        assert_eq!(out[0].header.epoch, Epoch(1));
        assert_eq!(out[0].header.tablet_seq, TabletSeq(1));
        assert_eq!(out[0].header.scope_id, ScopeId(2));
        assert_eq!(
            out[0].payload,
            WalRecordPayload::PrimaryWrite {
                recorded_at: MonoMillis(1_000),
                sub_batch_id: SubBatchId(1),
                payload_sha256: [0xA1; 32],
                series_defs: Vec::new(),
                samples: vec![TimedSample {
                    series_id: SeriesId::encode(SlotId(0), 1).unwrap(),
                    timestamp_ms: 1_000,
                    start_timestamp_ms: 0,
                    value: SampleValue::Float(42.5),
                    origin: OriginSeq::new(Epoch(1), TabletSeq(1), 0),
                }],
                exemplars: Vec::new(),
            }
        );

        // 2. Legacy compact float PrimaryWrite frame (including -0.0 sign bit).
        let (hdr, body, consumed) =
            TabletWalHeader::decode_frame(GOLDEN_LEGACY_COMPACT_PRIMARY).unwrap();
        assert_eq!(consumed, GOLDEN_LEGACY_COMPACT_PRIMARY.len());
        assert_eq!(hdr.kind, WalFrameKind::Samples);
        assert_eq!(hdr.flags, WAL_FLAG_COMPACT_FLOATS);
        let rec = WalRecordPayload::decode_with_lsn(hdr, body).unwrap();
        assert_eq!(rec.node_lsn, 2);
        let WalRecordPayload::PrimaryWrite {
            recorded_at,
            sub_batch_id,
            payload_sha256,
            samples,
            ..
        } = rec.payload
        else {
            panic!("expected PrimaryWrite");
        };
        assert_eq!(recorded_at, MonoMillis(2_000));
        assert_eq!(sub_batch_id, SubBatchId(2));
        assert_eq!(payload_sha256, [0xB2; 32]);
        assert_eq!(samples.len(), 2);
        assert_eq!(
            samples[0].series_id,
            SeriesId::encode(SlotId(0), 1).unwrap()
        );
        assert_eq!(samples[0].timestamp_ms, 2_000);
        assert_eq!(samples[0].origin, OriginSeq::new(Epoch(1), TabletSeq(2), 0));
        let SampleValue::Float(neg_zero) = samples[0].value else {
            panic!("expected Float");
        };
        assert_eq!(neg_zero.to_bits(), (-0.0f64).to_bits());
        assert_eq!(
            samples[1].series_id,
            SeriesId::encode(SlotId(0), 2).unwrap()
        );
        assert_eq!(samples[1].value, SampleValue::Float(12.25));

        // 3. Legacy compact float SecondaryReplicate frame with retagged older origin_epoch.
        let (hdr, body, consumed) =
            TabletWalHeader::decode_frame(GOLDEN_LEGACY_COMPACT_SECONDARY).unwrap();
        assert_eq!(consumed, GOLDEN_LEGACY_COMPACT_SECONDARY.len());
        assert_eq!(hdr.kind, WalFrameKind::Samples);
        assert_eq!(hdr.flags, WAL_FLAG_COMPACT_FLOATS);
        let rec = WalRecordPayload::decode_with_lsn(hdr, body).unwrap();
        assert_eq!(rec.node_lsn, 3);
        assert_eq!(rec.header.tablet_id, TabletId(2));
        assert_eq!(rec.header.epoch, Epoch(3));
        assert_eq!(rec.header.tablet_seq, TabletSeq(5));
        assert_eq!(
            rec.payload,
            WalRecordPayload::SecondaryReplicate {
                recorded_at: MonoMillis(3_000),
                sub_batch_id: SubBatchId(3),
                payload_sha256: [0xC3; 32],
                piggybacked_committed_seq: TabletSeq(4),
                inline_series_defs: Vec::new(),
                samples: vec![
                    TimedSample {
                        series_id: SeriesId::encode(SlotId(16), 1).unwrap(),
                        timestamp_ms: 3_000,
                        start_timestamp_ms: 500,
                        value: SampleValue::Float(7.5),
                        origin: OriginSeq::new(Epoch(2), TabletSeq(5), 0),
                    },
                    TimedSample {
                        series_id: SeriesId::encode(SlotId(16), 2).unwrap(),
                        timestamp_ms: 3_000,
                        start_timestamp_ms: 500,
                        value: SampleValue::Float(8.25),
                        origin: OriginSeq::new(Epoch(2), TabletSeq(5), 0),
                    },
                ],
                exemplars: Vec::new(),
            }
        );

        // 4. Kind 6 CoalescedBatch primary super-frame.
        let (hdr, body, consumed) =
            TabletWalHeader::decode_frame(GOLDEN_COALESCED_PRIMARY).unwrap();
        assert_eq!(consumed, GOLDEN_COALESCED_PRIMARY.len());
        assert_eq!(hdr.kind, WalFrameKind::CoalescedBatch);
        assert_eq!(hdr.flags, WAL_FLAG_COMPACT_FLOATS);
        assert_eq!(hdr.ordinal_count, 2);
        assert!(WalRecordPayload::decode_with_lsn(hdr, body).is_err());
        out.clear();
        assert_eq!(
            WalRecordPayload::decode_records_with_lsn(hdr, body, 10, &mut out).unwrap(),
            2
        );
        assert_eq!(out.len(), 2);
        assert_eq!(out[0].node_lsn, 10);
        assert_eq!(out[0].header.tablet_id, TabletId(1));
        assert_eq!(out[0].header.tablet_seq, TabletSeq(3));
        assert_eq!(
            out[0].payload,
            WalRecordPayload::PrimaryWrite {
                recorded_at: MonoMillis(5_000),
                sub_batch_id: SubBatchId(10),
                payload_sha256: [0xD1; 32],
                series_defs: Vec::new(),
                samples: vec![TimedSample {
                    series_id: SeriesId::encode(SlotId(0), 1).unwrap(),
                    timestamp_ms: 4_000,
                    start_timestamp_ms: 0,
                    value: SampleValue::Float(1.25),
                    origin: OriginSeq::new(Epoch(1), TabletSeq(3), 0),
                }],
                exemplars: Vec::new(),
            }
        );
        assert_eq!(out[1].node_lsn, 11);
        assert_eq!(out[1].header.tablet_id, TabletId(2));
        assert_eq!(out[1].header.tablet_seq, TabletSeq(4));
        assert_eq!(
            out[1].payload,
            WalRecordPayload::PrimaryWrite {
                recorded_at: MonoMillis(5_000),
                sub_batch_id: SubBatchId(11),
                payload_sha256: [0xD2; 32],
                series_defs: Vec::new(),
                samples: vec![TimedSample {
                    series_id: SeriesId::encode(SlotId(16), 1).unwrap(),
                    timestamp_ms: 4_000,
                    start_timestamp_ms: 0,
                    value: SampleValue::Float(2.5),
                    origin: OriginSeq::new(Epoch(1), TabletSeq(4), 0),
                }],
                exemplars: Vec::new(),
            }
        );

        // 5. Kind 6 CoalescedBatch secondary super-frame with retagged older origin_epoch.
        let (hdr, body, consumed) =
            TabletWalHeader::decode_frame(GOLDEN_COALESCED_SECONDARY).unwrap();
        assert_eq!(consumed, GOLDEN_COALESCED_SECONDARY.len());
        assert_eq!(hdr.kind, WalFrameKind::CoalescedBatch);
        assert_eq!(hdr.flags, WAL_FLAG_COMPACT_FLOATS);
        assert_eq!(hdr.ordinal_count, 2);
        out.clear();
        assert_eq!(
            WalRecordPayload::decode_records_with_lsn(hdr, body, 20, &mut out).unwrap(),
            2
        );
        assert_eq!(out.len(), 2);
        assert_eq!(out[0].node_lsn, 20);
        assert_eq!(out[0].header.tablet_id, TabletId(1));
        assert_eq!(out[0].header.epoch, Epoch(3));
        assert_eq!(out[0].header.tablet_seq, TabletSeq(5));
        assert_eq!(
            out[0].payload,
            WalRecordPayload::SecondaryReplicate {
                recorded_at: MonoMillis(6_000),
                sub_batch_id: SubBatchId(20),
                payload_sha256: [0xE1; 32],
                piggybacked_committed_seq: TabletSeq(4),
                inline_series_defs: Vec::new(),
                samples: vec![TimedSample {
                    series_id: SeriesId::encode(SlotId(0), 1).unwrap(),
                    timestamp_ms: 5_000,
                    start_timestamp_ms: 1_000,
                    value: SampleValue::Float(3.75),
                    origin: OriginSeq::new(Epoch(2), TabletSeq(5), 0),
                }],
                exemplars: Vec::new(),
            }
        );
        assert_eq!(out[1].node_lsn, 21);
        assert_eq!(out[1].header.tablet_id, TabletId(2));
        assert_eq!(out[1].header.epoch, Epoch(3));
        assert_eq!(out[1].header.tablet_seq, TabletSeq(6));
        assert_eq!(
            out[1].payload,
            WalRecordPayload::SecondaryReplicate {
                recorded_at: MonoMillis(6_000),
                sub_batch_id: SubBatchId(21),
                payload_sha256: [0xE2; 32],
                piggybacked_committed_seq: TabletSeq(6),
                inline_series_defs: Vec::new(),
                samples: vec![TimedSample {
                    series_id: SeriesId::encode(SlotId(16), 1).unwrap(),
                    timestamp_ms: 5_000,
                    start_timestamp_ms: 1_000,
                    value: SampleValue::Float(4.25),
                    origin: OriginSeq::new(Epoch(3), TabletSeq(6), 0),
                }],
                exemplars: Vec::new(),
            }
        );

        // 6. Lock encoder output byte-for-byte against all 5 hardcoded golden vectors.
        let mut enc = Vec::new();
        append_wal_frame_into(
            &mut enc,
            1,
            TabletId(1),
            Epoch(1),
            TabletSeq(1),
            ScopeId(2),
            &WalRecordPayload::PrimaryWrite {
                recorded_at: MonoMillis(1_000),
                sub_batch_id: SubBatchId(1),
                payload_sha256: [0xA1; 32],
                series_defs: Vec::new(),
                samples: vec![TimedSample {
                    series_id: SeriesId::encode(SlotId(0), 1).unwrap(),
                    timestamp_ms: 1_000,
                    start_timestamp_ms: 0,
                    value: SampleValue::Float(42.5),
                    origin: OriginSeq::new(Epoch(1), TabletSeq(1), 0),
                }],
                exemplars: Vec::new(),
            },
        )
        .unwrap();
        assert_eq!(enc.as_slice(), GOLDEN_LEGACY_FULL_PRIMARY);

        enc.clear();
        append_compact_primary_floats_frame_into(
            &mut enc,
            2,
            TabletId(1),
            Epoch(1),
            TabletSeq(2),
            ScopeId(2),
            MonoMillis(2_000),
            SubBatchId(2),
            &[0xB2; 32],
            2_000,
            0,
            OriginSeq::new(Epoch(1), TabletSeq(2), 0),
            &[
                (SeriesId::encode(SlotId(0), 1).unwrap(), -0.0),
                (SeriesId::encode(SlotId(0), 2).unwrap(), 12.25),
            ],
        )
        .unwrap();
        assert_eq!(enc.as_slice(), GOLDEN_LEGACY_COMPACT_PRIMARY);

        enc.clear();
        append_compact_secondary_floats_frame_into(
            &mut enc,
            3,
            TabletId(2),
            Epoch(3),
            TabletSeq(5),
            ScopeId(2),
            MonoMillis(3_000),
            SubBatchId(3),
            &[0xC3; 32],
            TabletSeq(4),
            3_000,
            500,
            OriginSeq::new(Epoch(2), TabletSeq(5), 0),
            &[
                (SeriesId::encode(SlotId(16), 1).unwrap(), 7.5),
                (SeriesId::encode(SlotId(16), 2).unwrap(), 8.25),
            ],
        )
        .unwrap();
        assert_eq!(enc.as_slice(), GOLDEN_LEGACY_COMPACT_SECONDARY);

        enc.clear();
        let sha_d1 = [0xD1; 32];
        let sha_d2 = [0xD2; 32];
        let p_rows_0 = [(SeriesId::encode(SlotId(0), 1).unwrap(), 1.25)];
        let p_rows_1 = [(SeriesId::encode(SlotId(16), 1).unwrap(), 2.5)];
        append_coalesced_primary_floats_super_frame_into(
            &mut enc,
            10,
            ScopeId(2),
            MonoMillis(5_000),
            4_000,
            0,
            &[
                CompactPrimaryEntry {
                    tablet_id: TabletId(1),
                    epoch: Epoch(1),
                    tablet_seq: TabletSeq(3),
                    sub_batch_id: SubBatchId(10),
                    payload_sha256: &sha_d1,
                    rows: &p_rows_0,
                },
                CompactPrimaryEntry {
                    tablet_id: TabletId(2),
                    epoch: Epoch(1),
                    tablet_seq: TabletSeq(4),
                    sub_batch_id: SubBatchId(11),
                    payload_sha256: &sha_d2,
                    rows: &p_rows_1,
                },
            ],
        )
        .unwrap();
        assert_eq!(enc.as_slice(), GOLDEN_COALESCED_PRIMARY);

        enc.clear();
        let sha_e1 = [0xE1; 32];
        let sha_e2 = [0xE2; 32];
        let s_rows_0 = [(SeriesId::encode(SlotId(0), 1).unwrap(), 3.75)];
        let s_rows_1 = [(SeriesId::encode(SlotId(16), 1).unwrap(), 4.25)];
        append_coalesced_secondary_floats_super_frame_into(
            &mut enc,
            20,
            ScopeId(2),
            MonoMillis(6_000),
            5_000,
            1_000,
            &[
                CompactSecondaryEntry {
                    tablet_id: TabletId(1),
                    epoch: Epoch(3),
                    tablet_seq: TabletSeq(5),
                    piggybacked_committed_seq: TabletSeq(4),
                    origin_epoch: Epoch(2),
                    origin_seq: TabletSeq(5),
                    sub_batch_id: SubBatchId(20),
                    payload_sha256: &sha_e1,
                    rows: &s_rows_0,
                },
                CompactSecondaryEntry {
                    tablet_id: TabletId(2),
                    epoch: Epoch(3),
                    tablet_seq: TabletSeq(6),
                    piggybacked_committed_seq: TabletSeq(6),
                    origin_epoch: Epoch(3),
                    origin_seq: TabletSeq(6),
                    sub_batch_id: SubBatchId(21),
                    payload_sha256: &sha_e2,
                    rows: &s_rows_1,
                },
            ],
        )
        .unwrap();
        assert_eq!(enc.as_slice(), GOLDEN_COALESCED_SECONDARY);
    }
}

#[cfg(test)]
mod wait_tests {
    use super::*;
    use hourwing_faultfs::{latency::BOUNDS_US, Action, CrashFs, FaultFs, Op, PathMatch, Rule};

    fn open_wal<F: Fs>(fs: &F) -> WalIo<F> {
        WalIo::new(
            SharedWalWriter::open_recovered(
                fs,
                PathBuf::from("/"),
                4096,
                1,
                1,
                BTreeMap::new(),
                0,
                Vec::new(),
            )
            .unwrap(),
        )
    }

    #[test]
    fn wal_batch_invalid_second_frame_never_writes_the_prefix() {
        let fs = CrashFs::new();
        let wal = open_wal(&fs);
        let mut writer = wal.lock_writer();
        let epoch = Epoch(1);
        let fence = WalRecordPayload::Fence { min_epoch: epoch };
        let scope = ScopeId::DEFAULT;
        let seq = TabletSeq::ZERO;
        let records = [
            (TabletId(1), epoch, seq, scope, fence.clone()),
            (TabletId(2), Epoch(0), seq, scope, fence),
        ];
        fs.start_recording(8).unwrap();
        assert_eq!(
            writer.append_batch_durable(&fs, &records),
            Err(ContractError::CorruptFormat("epoch in WAL header is 0"))
        );
        assert_eq!(fs.steps().len(), 1); // Only the initial checkpoint.
        assert_eq!(writer.next_node_lsn(), 1);
        assert_eq!(writer.total_syncs(), 0);
        writer.append_batch_durable(&fs, &records[..1]).unwrap();
        assert_eq!(writer.last_durable_node_lsn(), 1);
    }

    fn batch(start: u64, end: u64) -> EncodedWalBatch {
        let records: Vec<_> = (start..=end)
            .map(|n| {
                (
                    TabletId(1),
                    Epoch(1),
                    TabletSeq(n),
                    ScopeId::DEFAULT,
                    WalRecordPayload::PrimaryWrite {
                        recorded_at: MonoMillis(1),
                        sub_batch_id: SubBatchId(n.into()),
                        payload_sha256: [0; 32],
                        series_defs: vec![],
                        samples: vec![],
                        exemplars: vec![],
                    },
                )
            })
            .collect();
        encode_wal_batch(start, &records).unwrap()
    }

    // Hold the writer until the first flusher has drained ready and the second
    // submitter has parked. No sleeps or test-only hooks in the write path.
    fn flush_pair<F: Fs>(wal: &WalIo<F>, fs: &F) -> (Result<WalFlushMeta>, Result<WalFlushMeta>) {
        let submit = |start, end| {
            let (bytes, last, seqs) = batch(start, end);
            wal.flush_encoded_batch(fs, start, last, bytes, seqs)
        };
        std::thread::scope(|scope| {
            let writer = wal.lock_writer();
            let mut coord = wal.coord.lock();
            let first = scope.spawn(|| submit(1, 1));
            let timeout = Duration::from_secs(5);
            assert!(!wal.ready_cv.wait_for(&mut coord, timeout).timed_out());
            assert!(coord.flushing && coord.ready.is_empty());
            let second = scope.spawn(|| submit(2, 3));
            assert!(!wal.ready_cv.wait_for(&mut coord, timeout).timed_out());
            assert!(coord.ready.contains_key(&2));
            assert_eq!(coord.flushed_lsn, 0);
            drop(coord);
            drop(writer);
            (first.join().unwrap(), second.join().unwrap())
        })
    }

    fn submit_together<F: Fs>(
        wal: &WalIo<F>,
        fs: &F,
    ) -> (Result<WalFlushMeta>, Result<WalFlushMeta>) {
        std::thread::scope(|scope| {
            let mut coord = wal.coord.lock();
            let timeout = Duration::from_secs(5);
            let first = scope.spawn(move || {
                let (bytes, last, seqs) = batch(1, 1);
                wal.flush_ready(fs, 1, last, bytes, seqs, Some(Instant::now() + timeout))
            });
            assert!(!wal.ready_cv.wait_for(&mut coord, timeout).timed_out());
            assert!(!coord.flushing && coord.ready.contains_key(&1));
            assert_eq!(coord.flushed_lsn, 0);
            drop(coord);
            let (bytes, last, seqs) = batch(2, 3);
            let second = wal.flush_ready(fs, 2, last, bytes, seqs, Some(Instant::now() + timeout));
            (first.join().unwrap(), second)
        })
    }

    #[test]
    fn collecting_a_successor_waits_for_one_durable_barrier_and_propagates_sync_failure() {
        let disk = CrashFs::new();
        let wal = open_wal(&disk);
        let (first, second) = submit_together(&wal, &disk);
        assert_eq!(first.unwrap().flushed_lsn, 3);
        assert_eq!(second.unwrap().flushed_lsn, 3);
        assert_eq!(wal.total_syncs(), 1);
        let (bytes, end, updates) = batch(4, 4);
        let meta = wal
            .flush_ready(&disk, 4, end, bytes, updates, Some(Instant::now()))
            .unwrap();
        assert_eq!((meta.flushed_lsn, wal.total_syncs()), (4, 2));

        let disk = CrashFs::new();
        drop(open_wal(&disk));
        let rule = Rule::once(Op::SyncData, PathMatch::Any, Action::SyncFailure);
        let fs = FaultFs::new(disk, 1, vec![rule]).unwrap();
        let wal = open_wal(&fs);
        let (first, second) = submit_together(&wal, &fs);
        assert!(first.is_err() && second.is_err());
        assert!(wal.wait_flushed(1).is_err());
        assert_eq!(wal.last_durable_node_lsn(), 0);
        assert_eq!(fs.faults().len(), 1);
    }

    #[test]
    fn late_batch_shares_one_barrier_and_recovers_the_whole_prefix() {
        let fs = CrashFs::new();
        let wal = open_wal(&fs);
        fs.start_recording(8).unwrap();
        let (a, b) = flush_pair(&wal, &fs);
        for meta in [a.unwrap(), b.unwrap(), wal.wait_flushed(3).unwrap()] {
            assert_eq!((meta.flushed_lsn, meta.total_syncs), (3, 1));
        }
        assert_eq!(wal.late_coalesced_batches(), 1);
        let steps = fs.steps();
        assert_eq!(
            steps.iter().map(|s| s.op).collect::<Vec<_>>(),
            [Op::Checkpoint, Op::WriteAt, Op::WriteAt, Op::SyncData]
        );
        let path = Path::new("/").join(wal_segment_filename(1));
        assert_eq!(
            steps[2].durable_image().files()[&path].len(),
            WAL_SEGMENT_HEADER_LEN
        );
        let recovered = fs.crash_image().recover();
        let SegmentScanOutcome::Valid {
            records,
            valid_byte_len,
            had_torn_tail,
            ..
        } = scan_wal_segment(&recovered, &path).unwrap()
        else {
            panic!("lost WAL header")
        };
        assert!(!had_torn_tail);
        assert_eq!(
            records.iter().map(|r| r.node_lsn).collect::<Vec<_>>(),
            [1, 2, 3]
        );
        let writer = wal.lock_writer();
        assert_eq!(writer.active_offset, valid_byte_len);
        assert_eq!(writer.active_max_node_lsn, 3);
        assert_eq!(writer.active_tablet_max_seq[&TabletId(1)], TabletSeq(3));
    }

    #[test]
    fn partial_checkpoint_does_not_rotate_a_half_full_segment() {
        let fs = CrashFs::new();
        let wal = open_wal(&fs);
        let (bytes, last, seqs) = batch(1, 3);
        let used = (WAL_SEGMENT_HEADER_LEN + bytes.len()) as u64;
        wal.lock_writer().max_segment_bytes = used * 2;
        wal.flush_encoded_batch(&fs, 1, last, bytes, seqs).unwrap();
        let mut cuts = NodeWalCheckpointTracker::new();
        cuts.upsert_tablet_cut(TabletId(1), TabletSeq(2)).unwrap();
        let partial = wal.rotate_for_checkpoint_sync(&fs, &cuts, last).unwrap();
        assert!(partial.closed_segments.is_empty());
        assert_eq!(wal.lock_writer().active_offset, used);
        cuts.upsert_tablet_cut(TabletId(1), TabletSeq(3)).unwrap();
        let complete = wal.rotate_for_checkpoint_sync(&fs, &cuts, last).unwrap();
        assert_eq!(complete.closed_segments.len(), 1);
        let closed = &complete.closed_segments[0];
        assert_eq!(closed.max_node_lsn, last);
        assert!(closed.can_reclaim_at(closed.span.segment_seq + 1, last, &cuts));
    }

    #[test]
    fn late_batch_respects_segment_boundary_and_normal_rotation() {
        for short in [0, 1] {
            let fs = CrashFs::new();
            let wal = open_wal(&fs);
            let exact = WAL_SEGMENT_HEADER_LEN + batch(1, 1).0.len() + batch(2, 3).0.len();
            wal.lock_writer().max_segment_bytes = (exact - short) as u64;
            let (a, b) = flush_pair(&wal, &fs);
            let a = a.unwrap();
            let b = b.unwrap();
            assert_eq!(b.flushed_lsn, 3);
            if short == 0 {
                assert_eq!(
                    (a.flushed_lsn, b.active_segment_seq, b.total_syncs),
                    (3, 1, 1)
                );
            } else {
                assert_eq!(
                    (a.flushed_lsn, b.active_segment_seq, b.total_syncs),
                    (1, 2, 2)
                );
                assert_eq!(b.closed_segments[0].max_node_lsn, 1);
                assert_eq!(wal.late_coalesced_batches(), 0);
            }
        }
    }

    #[test]
    fn late_pickup_requires_an_uncontended_lock_and_one_bounded_successor() {
        let wal = open_wal(&CrashFs::new());
        let mut coord = wal.coord.lock();
        coord.flushing = true;
        for n in [3, 4] {
            let (bytes, end_lsn, seq_updates) = batch(n, n);
            coord.ready.insert(
                n,
                ReadyWalBatch {
                    end_lsn,
                    bytes,
                    seq_updates,
                },
            );
        }
        let len = coord.ready[&3].bytes.len() as u64;
        let take = |next, first| try_take_late(&wal.coord, next, first, u64::MAX);
        assert!(take(3, 1).is_none()); // coord busy
        drop(coord);
        assert!(take(2, 1).is_none()); // missing LSN
        assert!(take(3, MAX_LATE_GROUP_BYTES).is_none());
        assert!(take(3, MAX_LATE_GROUP_BYTES - len + 1).is_none());
        assert_eq!(take(3, MAX_LATE_GROUP_BYTES - len).unwrap().end_lsn, 3);
        wal.coord.lock().ready.get_mut(&4).unwrap().end_lsn = u64::MAX;
        assert!(take(4, 1).is_none()); // no representable successor LSN
        assert!(wal.coord.lock().ready.contains_key(&4));
    }

    #[test]
    fn either_write_or_shared_sync_failure_poisons_both_submitters() {
        for (op, nth, action) in [
            (Op::WriteAt, 1, Action::Eio),
            (Op::WriteAt, 2, Action::Eio),
            (Op::WriteAt, 2, Action::TornWrite(1)),
            (Op::SyncData, 1, Action::SyncFailure),
        ] {
            let disk = CrashFs::new();
            drop(open_wal(&disk)); // Create the durable header before arming faults.
            let mut rule = Rule::once(op, PathMatch::Any, action);
            rule.nth = Some(nth);
            let fs = FaultFs::new(disk, 1, vec![rule]).unwrap();
            let wal = open_wal(&fs);
            let (a, b) = flush_pair(&wal, &fs);
            assert!(a.is_err() && b.is_err());
            assert_eq!(fs.faults().len(), 1);
            assert!(wal.wait_flushed(1).is_err());
            assert!(wal.wait_flushed(3).is_err());
            assert_eq!(wal.last_durable_node_lsn(), 0);
            assert_eq!((wal.total_syncs(), wal.late_coalesced_batches()), (0, 0));
            let writer = wal.lock_writer();
            assert_eq!(writer.active_offset, WAL_SEGMENT_HEADER_LEN as u64);
            assert_eq!(writer.next_node_lsn(), 1);
            assert!(writer.active_tablet_max_seq.is_empty());
        }
    }

    #[test]
    fn missing_prefix_records_wait_on_both_group_flush_and_poison() {
        for poison in [false, true] {
            let fs = CrashFs::new();
            let wal = open_wal(&fs);
            let submit = |lsn| {
                let records = [(
                    TabletId(lsn),
                    Epoch(1),
                    TabletSeq::ZERO,
                    ScopeId::DEFAULT,
                    WalRecordPayload::Fence {
                        min_epoch: Epoch(2),
                    },
                )];
                let (bytes, end, updates) = encode_wal_batch(lsn, &records).unwrap();
                wal.flush_encoded_batch(&fs, lsn, end, bytes, updates)
            };
            let before = WAL_PREFIX_WAIT.cumulative()[BOUNDS_US.len()];
            std::thread::scope(|scope| {
                // The submitter notifies under this mutex, then releases it
                // in wait(). No sleeps or order assumptions between threads.
                let mut coord = wal.coord.lock();
                let second = scope.spawn(|| submit(2));
                wal.ready_cv.wait_for(&mut coord, Duration::from_secs(5));
                let blocked = coord.ready.contains_key(&2) && coord.flushed_lsn == 0;
                drop(coord);

                if poison {
                    wal.poison(ContractError::StorageIo("prefix failed".into()));
                    assert!(second.join().unwrap().is_err());
                    assert_eq!(wal.last_durable_node_lsn(), 0);
                    assert_eq!(wal.total_syncs(), 0);
                } else {
                    let first = submit(1).unwrap();
                    assert_eq!(first.flushed_lsn, 2);
                    assert_eq!(second.join().unwrap().unwrap().flushed_lsn, 2);
                    assert_eq!(wal.total_syncs(), 1);
                    assert_eq!(wal.wait_flushed(2).unwrap().flushed_lsn, 2);
                }
                assert_eq!(wal.late_coalesced_batches(), 0);
                assert!(blocked);
            });
            // Other tests may use the process histogram concurrently.
            assert!(WAL_PREFIX_WAIT.cumulative()[BOUNDS_US.len()] > before);
        }
    }

    #[test]
    fn compact_primary_floats_frame_roundtrips_losslessly_and_shrinks() {
        let tid = TabletId(7);
        let ep = Epoch(3);
        let seq = TabletSeq(42);
        let scope = ScopeId(2);
        let now = MonoMillis(98_765);
        let sb = SubBatchId(0x1234_5678_9abc_def0);
        let sha = [0xABu8; 32];
        let ts = 1_700_000_123_000i64;
        let start_ts = 0i64;
        let origin = OriginSeq::new(ep, seq, 0);
        let mut rows: Vec<(SeriesId, f64)> = (1..=64u64)
            .map(|i| {
                (
                    SeriesId::encode(hourwing_tablet_contract::SlotId((i % 128) as u16), i)
                        .unwrap(),
                    i as f64 * 0.25,
                )
            })
            .collect();
        // Verify IEEE-754 bit-losslessness including -0.0 and custom NaN payload.
        rows[0].1 = -0.0;
        rows[1].1 = f64::from_bits(0x7ff8_0000_0000_1234);
        let samples: Vec<TimedSample> = rows
            .iter()
            .map(|&(series_id, v)| TimedSample {
                series_id,
                timestamp_ms: ts,
                start_timestamp_ms: start_ts,
                value: hourwing_tablet_contract::SampleValue::Float(v),
                origin,
            })
            .collect();
        let payload = WalRecordPayload::PrimaryWrite {
            recorded_at: now,
            sub_batch_id: sb,
            payload_sha256: sha,
            series_defs: Vec::new(),
            samples: samples.clone(),
            exemplars: Vec::new(),
        };
        let mut legacy = Vec::new();
        append_wal_frame_into(&mut legacy, 99, tid, ep, seq, scope, &payload).unwrap();
        let mut compact = Vec::new();
        append_compact_primary_floats_frame_into(
            &mut compact,
            99,
            tid,
            ep,
            seq,
            scope,
            now,
            sb,
            &sha,
            ts,
            start_ts,
            origin,
            &rows,
        )
        .unwrap();
        assert!(compact.len() * 2 < legacy.len());
        let (hdr, body, consumed) = TabletWalHeader::decode_frame(&compact).unwrap();
        assert_eq!(consumed, compact.len());
        assert_eq!(hdr.flags, WAL_FLAG_COMPACT_FLOATS);
        let decoded = WalRecordPayload::decode_with_lsn(hdr, body).unwrap();
        assert_eq!(decoded.node_lsn, 99);
        let WalRecordPayload::PrimaryWrite {
            samples: decoded_samples,
            ..
        } = decoded.payload
        else {
            panic!("expected PrimaryWrite");
        };
        assert_eq!(decoded_samples.len(), samples.len());
        for (a, b) in decoded_samples.iter().zip(&samples) {
            assert_eq!(a.series_id, b.series_id);
            assert_eq!(a.timestamp_ms, b.timestamp_ms);
            assert_eq!(a.start_timestamp_ms, b.start_timestamp_ms);
            assert_eq!(a.origin, b.origin);
            match (&a.value, &b.value) {
                (
                    hourwing_tablet_contract::SampleValue::Float(fa),
                    hourwing_tablet_contract::SampleValue::Float(fb),
                ) => assert_eq!(fa.to_bits(), fb.to_bits()),
                _ => panic!("expected Float"),
            }
        }
        // Reject truncated compact payload fail-closed.
        assert!(WalRecordPayload::decode_with_lsn(hdr, &body[..body.len() - 1]).is_err());
    }

    #[test]
    fn compact_secondary_floats_frame_roundtrips_losslessly_and_shrinks() {
        let tid = TabletId(9);
        let ep = Epoch(4);
        let seq = TabletSeq(77);
        let scope = ScopeId(2);
        let now = MonoMillis(123_456);
        let sb = SubBatchId(0xfeed_face_cafe_babe);
        let sha = [0xCDu8; 32];
        let ts = 1_700_000_555_000i64;
        let start_ts = 0i64;
        let origin = OriginSeq::new(ep, seq, 0);
        let rows: Vec<(SeriesId, f64)> = (1..=64u64)
            .map(|i| {
                (
                    SeriesId::encode(hourwing_tablet_contract::SlotId((i % 128) as u16), i)
                        .unwrap(),
                    i as f64 * 0.5,
                )
            })
            .collect();
        let samples: Vec<TimedSample> = rows
            .iter()
            .map(|&(series_id, v)| TimedSample {
                series_id,
                timestamp_ms: ts,
                start_timestamp_ms: start_ts,
                value: hourwing_tablet_contract::SampleValue::Float(v),
                origin,
            })
            .collect();
        let payload = WalRecordPayload::SecondaryReplicate {
            recorded_at: now,
            sub_batch_id: sb,
            payload_sha256: sha,
            piggybacked_committed_seq: seq,
            inline_series_defs: Vec::new(),
            samples,
            exemplars: Vec::new(),
        };
        let mut legacy = Vec::new();
        append_wal_frame_into(&mut legacy, 105, tid, ep, seq, scope, &payload).unwrap();
        let mut compact = Vec::new();
        append_compact_secondary_floats_frame_into(
            &mut compact,
            105,
            tid,
            ep,
            seq,
            scope,
            now,
            sb,
            &sha,
            seq,
            ts,
            start_ts,
            origin,
            &rows,
        )
        .unwrap();
        assert!(compact.len() * 2 < legacy.len());
        let (hdr, body, consumed) = TabletWalHeader::decode_frame(&compact).unwrap();
        assert_eq!(consumed, compact.len());
        assert_eq!(hdr.flags, WAL_FLAG_COMPACT_FLOATS);
        let decoded = WalRecordPayload::decode_with_lsn(hdr, body).unwrap();
        assert_eq!(decoded.node_lsn, 105);
        assert_eq!(decoded.payload, payload);
    }

    #[test]
    fn coalesced_primary_floats_super_frame_roundtrips_and_shrinks_32_tablets() {
        let scope = ScopeId(2);
        let now = MonoMillis(55_000);
        let ts = 1_700_000_000_000i64;
        let start_ts = 0i64;
        type TabletBatchSpec = (
            TabletId,
            Epoch,
            TabletSeq,
            SubBatchId,
            [u8; 32],
            Vec<(SeriesId, f64)>,
        );
        let tablet_rows: Vec<TabletBatchSpec> = (1..=32u64)
            .map(|t| {
                let rows = (0..64u64)
                    .map(|j| {
                        let slot = ((t - 1) * 16 + (j / 4)) as u16;
                        let sid =
                            SeriesId::encode(hourwing_tablet_contract::SlotId(slot), (j % 4) + 1)
                                .unwrap();
                        (sid, (t * 100 + j) as f64 * 0.25)
                    })
                    .collect();
                let sb = SubBatchId(u128::from(t) | (1u128 << 96));
                let sha = [t as u8; 32];
                (TabletId(t), Epoch(1), TabletSeq(t + 10), sb, sha, rows)
            })
            .collect();

        let mut single_frames = Vec::new();
        for (i, (tid, ep, seq, sb, sha, rows)) in tablet_rows.iter().enumerate() {
            append_compact_primary_floats_frame_into(
                &mut single_frames,
                100 + i as u64,
                *tid,
                *ep,
                *seq,
                scope,
                now,
                *sb,
                sha,
                ts,
                start_ts,
                OriginSeq::new(*ep, *seq, 0),
                rows,
            )
            .unwrap();
        }

        let entries: Vec<CompactPrimaryEntry<'_>> = tablet_rows
            .iter()
            .map(|(tid, ep, seq, sb, sha, rows)| CompactPrimaryEntry {
                tablet_id: *tid,
                epoch: *ep,
                tablet_seq: *seq,
                sub_batch_id: *sb,
                payload_sha256: sha,
                rows,
            })
            .collect();
        let mut super_frame = Vec::new();
        append_coalesced_primary_floats_super_frame_into(
            &mut super_frame,
            100,
            scope,
            now,
            ts,
            start_ts,
            &entries,
        )
        .unwrap();

        // 32 tablets x 64 samples = 2,048 samples: super-frame drops 31 headers & CRCs (>2 KiB).
        assert!(
            super_frame.len() + 2000 < single_frames.len(),
            "expected >2 KiB savings: super={} single={}",
            super_frame.len(),
            single_frames.len()
        );
        assert!(
            (super_frame.len() as f64 / 2048.0) < 12.0,
            "expected <12.0 B/sample, got {:.2}",
            super_frame.len() as f64 / 2048.0
        );

        let (hdr, body, consumed) = TabletWalHeader::decode_frame(&super_frame).unwrap();
        assert_eq!(consumed, super_frame.len());
        assert_eq!(hdr.kind, WalFrameKind::CoalescedBatch);
        assert_eq!(hdr.flags, WAL_FLAG_COMPACT_FLOATS);
        assert_eq!(hdr.ordinal_count, 2048);

        // Single-record decoder rejects CoalescedBatch fail-closed.
        assert!(WalRecordPayload::decode_with_lsn(hdr, body).is_err());

        let mut decoded = Vec::new();
        let count =
            WalRecordPayload::decode_records_with_lsn(hdr, body, 100, &mut decoded).unwrap();
        assert_eq!(count, 32);
        assert_eq!(decoded.len(), 32);
        for (i, (rec, (tid, ep, seq, sb, sha, rows))) in
            decoded.iter().zip(&tablet_rows).enumerate()
        {
            assert_eq!(rec.node_lsn, 100 + i as u64);
            assert_eq!(rec.header.tablet_id, *tid);
            assert_eq!(rec.header.epoch, *ep);
            assert_eq!(rec.header.tablet_seq, *seq);
            assert_eq!(rec.header.scope_id, scope);
            assert_eq!(rec.header.kind, WalFrameKind::Samples);
            assert_eq!(rec.header.ordinal_count, 64);
            let WalRecordPayload::PrimaryWrite {
                recorded_at,
                sub_batch_id,
                payload_sha256,
                series_defs,
                samples,
                exemplars,
            } = &rec.payload
            else {
                panic!("expected PrimaryWrite");
            };
            assert_eq!(*recorded_at, now);
            assert_eq!(*sub_batch_id, *sb);
            assert_eq!(payload_sha256, sha);
            assert!(series_defs.is_empty());
            assert!(exemplars.is_empty());
            assert_eq!(samples.len(), rows.len());
            for (sample, &(sid, val)) in samples.iter().zip(rows) {
                assert_eq!(sample.series_id, sid);
                assert_eq!(sample.timestamp_ms, ts);
                assert_eq!(sample.start_timestamp_ms, start_ts);
                assert_eq!(sample.origin, OriginSeq::new(*ep, *seq, 0));
                assert_eq!(
                    sample.value,
                    hourwing_tablet_contract::SampleValue::Float(val)
                );
            }
        }

        // Fail-closed checks: wrong expected_lsn, trailing byte, ordinal_count mismatch leave `out` untouched.
        let mut scratch = Vec::new();
        assert!(WalRecordPayload::decode_records_with_lsn(hdr, body, 101, &mut scratch).is_err());
        assert!(scratch.is_empty());

        let mut with_trailing = body.to_vec();
        with_trailing.push(0xAA);
        assert!(
            WalRecordPayload::decode_records_with_lsn(hdr, &with_trailing, 100, &mut scratch)
                .is_err()
        );
        assert!(scratch.is_empty());

        let mut bad_hdr = hdr;
        bad_hdr.ordinal_count -= 1;
        assert!(
            WalRecordPayload::decode_records_with_lsn(bad_hdr, body, 100, &mut scratch).is_err()
        );
        assert!(scratch.is_empty());
    }

    #[test]
    fn coalesced_secondary_floats_super_frame_and_segment_scan_handle_interleaving_and_torn_tail() {
        let fs = CrashFs::new();
        let dir = Path::new("/wal-coalesced-scan");
        hourwing_faultfs::protocol::ensure_dir_durable(&fs, dir).unwrap();
        let seg_path = dir.join(wal_segment_filename(1));
        let f = fs.open(&seg_path, Open::NEW).unwrap();
        let seg_hdr = TabletWalSegmentHeader {
            segment_seq: 1,
            first_node_lsn: 1,
            format_version: TabletWalSegmentHeader::CURRENT_VERSION,
        };
        seg_hdr.write_durable(&f).unwrap();

        let scope = ScopeId(3);
        let now = MonoMillis(9_000);
        let ts = 1_700_001_000_000i64;
        let start_ts = 1_700_000_000_000i64;
        let mut bytes = Vec::new();
        // LSN 1: regular control frame.
        append_wal_frame_into(
            &mut bytes,
            1,
            TabletId(1),
            Epoch(2),
            TabletSeq::ZERO,
            ScopeId::DEFAULT,
            &WalRecordPayload::Fence {
                min_epoch: Epoch(2),
            },
        )
        .unwrap();

        // LSN 2..=3: coalesced secondary super-frame across 2 tablets with distinct piggyback/origin.
        let rows_a = vec![
            (
                SeriesId::encode(hourwing_tablet_contract::SlotId(0), 1).unwrap(),
                1.5,
            ),
            (
                SeriesId::encode(hourwing_tablet_contract::SlotId(0), 2).unwrap(),
                2.5,
            ),
        ];
        let rows_b = vec![
            (
                SeriesId::encode(hourwing_tablet_contract::SlotId(1), 1).unwrap(),
                3.5,
            ),
            (
                SeriesId::encode(hourwing_tablet_contract::SlotId(1), 2).unwrap(),
                4.5,
            ),
        ];
        let sha_a = [0x11u8; 32];
        let sha_b = [0x22u8; 32];
        let sec_entries = [
            CompactSecondaryEntry {
                tablet_id: TabletId(1),
                epoch: Epoch(2),
                tablet_seq: TabletSeq(5),
                piggybacked_committed_seq: TabletSeq(4),
                origin_epoch: Epoch(1),
                origin_seq: TabletSeq(9),
                sub_batch_id: SubBatchId(101),
                payload_sha256: &sha_a,
                rows: &rows_a,
            },
            CompactSecondaryEntry {
                tablet_id: TabletId(2),
                epoch: Epoch(2),
                tablet_seq: TabletSeq(6),
                piggybacked_committed_seq: TabletSeq(6),
                origin_epoch: Epoch(2),
                origin_seq: TabletSeq(6),
                sub_batch_id: SubBatchId(102),
                payload_sha256: &sha_b,
                rows: &rows_b,
            },
        ];
        append_coalesced_secondary_floats_super_frame_into(
            &mut bytes,
            2,
            scope,
            now,
            ts,
            start_ts,
            &sec_entries,
        )
        .unwrap();

        // LSN 4: regular control frame following the super-frame.
        append_wal_frame_into(
            &mut bytes,
            4,
            TabletId(2),
            Epoch(2),
            TabletSeq::ZERO,
            ScopeId::DEFAULT,
            &WalRecordPayload::AdvanceCommitted {
                committed_seq: TabletSeq(6),
            },
        )
        .unwrap();
        let valid_end = WAL_SEGMENT_HEADER_LEN as u64 + bytes.len() as u64;

        // Append a torn second super-frame (truncated halfway through body) as tail.
        let mut torn = Vec::new();
        append_coalesced_secondary_floats_super_frame_into(
            &mut torn,
            5,
            scope,
            now,
            ts + 1000,
            start_ts,
            &sec_entries,
        )
        .unwrap();
        bytes.extend_from_slice(&torn[..torn.len() / 2]);

        write_all_at(&f, &bytes, WAL_SEGMENT_HEADER_LEN as u64).unwrap();
        f.sync_data().unwrap();

        let SegmentScanOutcome::Valid {
            records,
            valid_byte_len,
            had_torn_tail,
            ..
        } = scan_wal_segment(&fs, &seg_path).unwrap()
        else {
            panic!("expected Valid segment");
        };
        assert!(had_torn_tail);
        assert_eq!(valid_byte_len, valid_end);
        assert_eq!(records.len(), 4);
        assert_eq!(
            records.iter().map(|r| r.node_lsn).collect::<Vec<_>>(),
            vec![1, 2, 3, 4]
        );
        match &records[1].payload {
            WalRecordPayload::SecondaryReplicate {
                piggybacked_committed_seq,
                samples,
                ..
            } => {
                assert_eq!(*piggybacked_committed_seq, TabletSeq(4));
                assert_eq!(samples[0].origin, OriginSeq::new(Epoch(1), TabletSeq(9), 0));
                assert_eq!(samples[0].start_timestamp_ms, start_ts);
            }
            other => panic!("unexpected record 1: {other:?}"),
        }
        match &records[2].payload {
            WalRecordPayload::SecondaryReplicate {
                piggybacked_committed_seq,
                samples,
                ..
            } => {
                assert_eq!(*piggybacked_committed_seq, TabletSeq(6));
                assert_eq!(
                    samples[1].value,
                    hourwing_tablet_contract::SampleValue::Float(4.5)
                );
            }
            other => panic!("unexpected record 2: {other:?}"),
        }
    }
}
