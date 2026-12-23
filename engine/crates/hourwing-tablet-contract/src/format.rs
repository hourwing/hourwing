// SPDX-License-Identifier: Apache-2.0
//! Format magic numbers, protocol hash domain, and fixed-length little-endian `TabletWalHeader` codec.

use crate::error::{ContractError, Result};
use crate::ids::{Epoch, ScopeId, TabletId, TabletSeq};
use hourwing_faultfs::{read_exact_at, write_all_at, File};
use ring::digest::{Context, SHA256};

/// Shared Node Tablet WAL segment header magic (D11 / D12).
pub const WAL_MAGIC: &[u8; 8] = b"HWTBWAL1";
/// Node multi-tablet atomic manifest magic (D11 / D12).
pub const MANIFEST_MAGIC: &[u8; 8] = b"HWTBMAN1";
/// Checkpoint-produced L0 multi-scope segmented part footer magic (§5.1 / H4).
pub const L0_PART_MAGIC: &[u8; 8] = b"HWTBL0P1";
/// L1+ single-scope immutable part footer magic.
pub const PART_MAGIC: &[u8; 8] = b"HWPART01";
/// Legacy part footer magic retained strictly for read-only upgrade compatibility (D11 ①).
pub const LEGACY_PART_MAGIC: &[u8; 8] = b"CDBPART1";
/// Domain separator for PacificA tablet protocol digests and `SubBatchId` derivation (D11 ③).
pub const PROTOCOL_DOMAIN: &[u8] = b"hourwing-tablet-pacifica-v1";

/// Fixed byte length of [`TabletWalSegmentHeader`].
pub const WAL_SEGMENT_HEADER_LEN: usize = 32;
/// Fixed byte length of [`TabletWalHeader`].
pub const TABLET_WAL_HEADER_LEN: usize = 48;
/// Maximum allowed payload size of one shared WAL logical frame (`16 MiB`).
pub const MAX_WAL_FRAME_PAYLOAD_BYTES: u32 = 16 << 20;

/// Flag bit 0 in [`TabletWalHeader::flags`]: payload starts with inline `SeriesDef` records (M1).
pub const WAL_FLAG_HAS_INLINE_SERIES_DEFS: u8 = 1 << 0;
/// Flag bit 1 in [`TabletWalHeader::flags`]: payload carries trailing durable exemplars.
pub const WAL_FLAG_HAS_EXEMPLARS: u8 = 1 << 1;
/// Flag bit 2 in [`TabletWalHeader::flags`]: homogeneous float samples share one `(timestamp_ms, start_timestamp_ms, origin)` header followed by `(slot: u16, local: uvarint, value: f64)` pairs.
pub const WAL_FLAG_COMPACT_FLOATS: u8 = 1 << 2;
/// Bitmask of all currently defined [`TabletWalHeader::flags`] bits.
pub const WAL_DEFINED_FLAGS_MASK: u8 =
    WAL_FLAG_HAS_INLINE_SERIES_DEFS | WAL_FLAG_HAS_EXEMPLARS | WAL_FLAG_COMPACT_FLOATS;

/// Logical frame kind carried inside the node-wide shared WAL.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
#[repr(u8)]
pub enum WalFrameKind {
    /// Standalone primary-allocated `SeriesDef` batch.
    SeriesDef = 1,
    /// Typed sample batch referencing already-durable `SeriesId`s.
    Samples = 2,
    /// Durable epoch fence barrier (`fenced_epoch = header.epoch`, `tablet_seq` may be `0`).
    Fence = 3,
    /// Backfill-period sample batch preceded by inline `SeriesDef`s for potentially unknown series (M1).
    SamplesWithDefs = 4,
    /// Explicit durable commit-watermark / retry-ledger / checkpoint marker.
    CommittedWatermark = 5,
    /// Multi-tablet coalesced super-frame sharing one 48-byte `TabletWalHeader`, CRC32C pair,
    /// and common `(scope_id, recorded_at, timestamp_ms, start_timestamp_ms)` across `>= 2`
    /// contiguous compact-float tablet sub-batches (`node_lsn = base_lsn + i`).
    CoalescedBatch = 6,
}

impl WalFrameKind {
    pub fn from_u8(raw: u8) -> Result<Self> {
        match raw {
            1 => Ok(Self::SeriesDef),
            2 => Ok(Self::Samples),
            3 => Ok(Self::Fence),
            4 => Ok(Self::SamplesWithDefs),
            5 => Ok(Self::CommittedWatermark),
            6 => Ok(Self::CoalescedBatch),
            _ => Err(ContractError::UnsupportedFormat {
                format: "HWTBWAL1 WalFrameKind",
                found: u32::from(raw),
            }),
        }
    }

    #[inline]
    pub const fn requires_nonzero_seq(self) -> bool {
        matches!(
            self,
            Self::SeriesDef | Self::Samples | Self::SamplesWithDefs | Self::CoalescedBatch
        )
    }
}

/// 32-byte header at offset 0 of every shared WAL segment file (`HWTBWAL1`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct TabletWalSegmentHeader {
    pub segment_seq: u64,
    pub first_node_lsn: u64,
    pub format_version: u32,
}

impl TabletWalSegmentHeader {
    pub const CURRENT_VERSION: u32 = 1;

    pub fn encode(&self) -> [u8; WAL_SEGMENT_HEADER_LEN] {
        let mut out = [0u8; WAL_SEGMENT_HEADER_LEN];
        out[0..8].copy_from_slice(WAL_MAGIC);
        out[8..16].copy_from_slice(&self.segment_seq.to_le_bytes());
        out[16..24].copy_from_slice(&self.first_node_lsn.to_le_bytes());
        out[24..28].copy_from_slice(&self.format_version.to_le_bytes());
        let crc = crc32c::crc32c(&out[0..28]);
        out[28..32].copy_from_slice(&crc.to_le_bytes());
        out
    }

    pub fn decode(bytes: &[u8; WAL_SEGMENT_HEADER_LEN]) -> Result<Self> {
        if &bytes[0..8] != WAL_MAGIC {
            return Err(ContractError::CorruptFormat(
                "invalid HWTBWAL1 segment magic",
            ));
        }
        let expected_crc = u32::from_le_bytes([bytes[28], bytes[29], bytes[30], bytes[31]]);
        let actual_crc = crc32c::crc32c(&bytes[0..28]);
        if expected_crc != actual_crc {
            return Err(ContractError::CorruptFormat(
                "WAL segment header CRC32C mismatch",
            ));
        }
        let version = u32::from_le_bytes([bytes[24], bytes[25], bytes[26], bytes[27]]);
        if version != Self::CURRENT_VERSION {
            return Err(ContractError::UnsupportedFormat {
                format: "HWTBWAL1 WAL segment format_version",
                found: version,
            });
        }
        Ok(Self {
            segment_seq: u64::from_le_bytes([
                bytes[8], bytes[9], bytes[10], bytes[11], bytes[12], bytes[13], bytes[14],
                bytes[15],
            ]),
            first_node_lsn: u64::from_le_bytes([
                bytes[16], bytes[17], bytes[18], bytes[19], bytes[20], bytes[21], bytes[22],
                bytes[23],
            ]),
            format_version: version,
        })
    }

    /// Writes and `sync_data`s this 32-byte segment header at offset 0 of a `hourwing-faultfs` [`File`].
    pub fn write_durable<F: File>(&self, file: &F) -> Result<()> {
        let bytes = self.encode();
        write_all_at(file, &bytes, 0).map_err(|e| ContractError::StorageIo(e.to_string()))?;
        file.sync_data()
            .map_err(|e| ContractError::StorageIo(e.to_string()))
    }

    /// Reads and validates the 32-byte `HWTBWAL1` segment header from offset 0 of `file`.
    pub fn read_from<F: File>(file: &F) -> Result<Self> {
        let mut buf = [0u8; WAL_SEGMENT_HEADER_LEN];
        read_exact_at(file, &mut buf, 0).map_err(|e| ContractError::StorageIo(e.to_string()))?;
        Self::decode(&buf)
    }
}

/// 48-byte fixed-size little-endian shared WAL logical frame header protected by dual CRC32Cs (D12).
///
/// Layout (`48` bytes):
/// - `0..8`:   `tablet_id: u64` LE (`>= 1`)
/// - `8..16`:  `epoch: u64` LE (`>= 1`)
/// - `16..24`: `tablet_seq: u64` LE (`>= 1` for data frames; `0` permitted for `Fence`/`CommittedWatermark`)
/// - `24..28`: `scope_id: u32` LE
/// - `28`:     `kind: u8` ([`WalFrameKind`])
/// - `29`:     `flags: u8`
/// - `30..32`: `reserved: u16` LE (`0`)
/// - `32..36`: `ordinal_count: u32` LE
/// - `36..40`: `payload_len: u32` LE (`<= MAX_WAL_FRAME_PAYLOAD_BYTES`)
/// - `40..44`: `payload_crc32c: u32` LE (`crc32c(payload)`)
/// - `44..48`: `header_crc32c: u32` LE (`crc32c(bytes[0..44])`)
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct TabletWalHeader {
    pub tablet_id: TabletId,
    pub epoch: Epoch,
    pub tablet_seq: TabletSeq,
    pub scope_id: ScopeId,
    pub kind: WalFrameKind,
    pub flags: u8,
    pub ordinal_count: u32,
    pub payload_len: u32,
    pub payload_crc32c: u32,
}

/// Error message returned by non-test builds when any caller attempts to encode
/// a legacy `WalFrameKind::CoalescedBatch` (kind 6) WAL frame.
#[cfg(not(test))]
const COALESCED_WAL_ENCODING_DISABLED: &str =
    "coalesced kind-6 WAL frame encoding is disabled in v0.1.0";

impl TabletWalHeader {
    /// Constructs a validated header for `payload`.
    #[allow(clippy::too_many_arguments)]
    pub fn for_payload(
        tablet_id: TabletId,
        epoch: Epoch,
        tablet_seq: TabletSeq,
        scope_id: ScopeId,
        kind: WalFrameKind,
        flags: u8,
        ordinal_count: u32,
        payload: &[u8],
    ) -> Result<Self> {
        #[cfg(not(test))]
        if kind == WalFrameKind::CoalescedBatch {
            return Err(ContractError::InvalidArgument(
                COALESCED_WAL_ENCODING_DISABLED,
            ));
        }
        let payload_len = u32::try_from(payload.len())
            .map_err(|_| ContractError::InvalidArgument("WAL payload exceeds u32"))?;
        let hdr = Self {
            tablet_id,
            epoch,
            tablet_seq,
            scope_id,
            kind,
            flags,
            ordinal_count,
            payload_len,
            payload_crc32c: crc32c::crc32c(payload),
        };
        hdr.validate()?;
        Ok(hdr)
    }

    /// Validates structural invariants of the header fields.
    pub fn validate(&self) -> Result<()> {
        if !self.tablet_id.is_valid() {
            return Err(ContractError::CorruptFormat("tablet_id in WAL header is 0"));
        }
        if !self.epoch.is_nonzero() {
            return Err(ContractError::CorruptFormat("epoch in WAL header is 0"));
        }
        if self.kind.requires_nonzero_seq() && self.tablet_seq == TabletSeq::ZERO {
            return Err(ContractError::CorruptFormat(
                "data WAL frame requires tablet_seq >= 1",
            ));
        }
        if (self.flags & !WAL_DEFINED_FLAGS_MASK) != 0 {
            return Err(ContractError::CorruptFormat(
                "unknown reserved flag bit in TabletWalHeader",
            ));
        }
        if self.payload_len > MAX_WAL_FRAME_PAYLOAD_BYTES {
            return Err(ContractError::CorruptFormat(
                "WAL frame payload_len exceeds MAX_WAL_FRAME_PAYLOAD_BYTES",
            ));
        }
        Ok(())
    }

    /// Encodes this header into 48 little-endian bytes with trailing `header_crc32c`.
    pub fn encode(&self) -> Result<[u8; TABLET_WAL_HEADER_LEN]> {
        #[cfg(not(test))]
        if self.kind == WalFrameKind::CoalescedBatch {
            return Err(ContractError::InvalidArgument(
                COALESCED_WAL_ENCODING_DISABLED,
            ));
        }
        self.validate()?;
        let mut out = [0u8; TABLET_WAL_HEADER_LEN];
        self.encode_validated_into(&mut out);
        Ok(out)
    }

    /// Writes an already-validated header directly into `out` without an intermediate copy.
    #[inline]
    pub fn encode_validated_into(&self, out: &mut [u8; TABLET_WAL_HEADER_LEN]) {
        #[cfg(not(test))]
        assert!(
            self.kind != WalFrameKind::CoalescedBatch,
            "{COALESCED_WAL_ENCODING_DISABLED}"
        );
        out[0..8].copy_from_slice(&self.tablet_id.0.to_le_bytes());
        out[8..16].copy_from_slice(&self.epoch.0.to_le_bytes());
        out[16..24].copy_from_slice(&self.tablet_seq.0.to_le_bytes());
        out[24..28].copy_from_slice(&self.scope_id.0.to_le_bytes());
        out[28] = self.kind as u8;
        out[29] = self.flags;
        out[30..32].copy_from_slice(&0u16.to_le_bytes());
        out[32..36].copy_from_slice(&self.ordinal_count.to_le_bytes());
        out[36..40].copy_from_slice(&self.payload_len.to_le_bytes());
        out[40..44].copy_from_slice(&self.payload_crc32c.to_le_bytes());
        let header_crc = crc32c::crc32c(&out[0..44]);
        out[44..48].copy_from_slice(&header_crc.to_le_bytes());
    }

    /// Decodes and verifies a 48-byte little-endian `TabletWalHeader` including `header_crc32c`.
    pub fn decode(bytes: &[u8; TABLET_WAL_HEADER_LEN]) -> Result<Self> {
        let expected_crc = u32::from_le_bytes([bytes[44], bytes[45], bytes[46], bytes[47]]);
        let actual_crc = crc32c::crc32c(&bytes[0..44]);
        if expected_crc != actual_crc {
            return Err(ContractError::CorruptFormat(
                "TabletWalHeader CRC32C mismatch",
            ));
        }
        let reserved = u16::from_le_bytes([bytes[30], bytes[31]]);
        if reserved != 0 {
            return Err(ContractError::CorruptFormat(
                "non-zero reserved bytes in TabletWalHeader",
            ));
        }
        let kind = WalFrameKind::from_u8(bytes[28])?;
        let hdr = Self {
            tablet_id: TabletId(u64::from_le_bytes([
                bytes[0], bytes[1], bytes[2], bytes[3], bytes[4], bytes[5], bytes[6], bytes[7],
            ])),
            epoch: Epoch(u64::from_le_bytes([
                bytes[8], bytes[9], bytes[10], bytes[11], bytes[12], bytes[13], bytes[14],
                bytes[15],
            ])),
            tablet_seq: TabletSeq(u64::from_le_bytes([
                bytes[16], bytes[17], bytes[18], bytes[19], bytes[20], bytes[21], bytes[22],
                bytes[23],
            ])),
            scope_id: ScopeId(u32::from_le_bytes([
                bytes[24], bytes[25], bytes[26], bytes[27],
            ])),
            kind,
            flags: bytes[29],
            ordinal_count: u32::from_le_bytes([bytes[32], bytes[33], bytes[34], bytes[35]]),
            payload_len: u32::from_le_bytes([bytes[36], bytes[37], bytes[38], bytes[39]]),
            payload_crc32c: u32::from_le_bytes([bytes[40], bytes[41], bytes[42], bytes[43]]),
        };
        hdr.validate()?;
        Ok(hdr)
    }

    /// Encodes a complete WAL logical frame (`48-byte header || payload`) into `out`.
    pub fn encode_frame(&self, payload: &[u8], out: &mut Vec<u8>) -> Result<()> {
        #[cfg(not(test))]
        if self.kind == WalFrameKind::CoalescedBatch {
            return Err(ContractError::InvalidArgument(
                COALESCED_WAL_ENCODING_DISABLED,
            ));
        }
        if payload.len() != self.payload_len as usize {
            return Err(ContractError::InvalidArgument(
                "payload length does not match TabletWalHeader.payload_len",
            ));
        }
        if crc32c::crc32c(payload) != self.payload_crc32c {
            return Err(ContractError::CorruptFormat(
                "payload CRC32C does not match TabletWalHeader.payload_crc32c",
            ));
        }
        let header_bytes = self.encode()?;
        out.reserve(TABLET_WAL_HEADER_LEN + payload.len());
        out.extend_from_slice(&header_bytes);
        out.extend_from_slice(payload);
        Ok(())
    }

    /// Decodes one complete WAL logical frame from `buf`, returning `(header, payload_slice, consumed_bytes)`.
    pub fn decode_frame(buf: &[u8]) -> Result<(Self, &[u8], usize)> {
        if buf.len() < TABLET_WAL_HEADER_LEN {
            return Err(ContractError::CorruptFormat(
                "truncated TabletWalHeader prefix",
            ));
        }
        let mut hdr_bytes = [0u8; TABLET_WAL_HEADER_LEN];
        hdr_bytes.copy_from_slice(&buf[..TABLET_WAL_HEADER_LEN]);
        let hdr = Self::decode(&hdr_bytes)?;
        let total_len = TABLET_WAL_HEADER_LEN + hdr.payload_len as usize;
        if buf.len() < total_len {
            return Err(ContractError::CorruptFormat(
                "truncated TabletWalHeader payload",
            ));
        }
        let payload = &buf[TABLET_WAL_HEADER_LEN..total_len];
        if crc32c::crc32c(payload) != hdr.payload_crc32c {
            return Err(ContractError::CorruptFormat(
                "WAL frame payload CRC32C mismatch",
            ));
        }
        Ok((hdr, payload, total_len))
    }
}

/// Computes a domain-separated SHA-256 digest `SHA256(PROTOCOL_DOMAIN || 0x00 || tag || 0x00 || payload)`.
pub fn protocol_digest(tag: &[u8], payload: &[u8]) -> [u8; 32] {
    let mut hasher = ProtocolDigest::new(tag);
    hasher.update(payload);
    hasher.finalize()
}

/// Incremental form of [`protocol_digest`]: feeding the payload in pieces yields the
/// same digest as one call over their concatenation, without materializing it.
pub struct ProtocolDigest(Context);

impl ProtocolDigest {
    pub fn new(tag: &[u8]) -> Self {
        let mut hasher = Context::new(&SHA256);
        hasher.update(PROTOCOL_DOMAIN);
        hasher.update(&[0u8]);
        hasher.update(tag);
        hasher.update(&[0u8]);
        Self(hasher)
    }

    pub fn update(&mut self, bytes: &[u8]) {
        self.0.update(bytes);
    }

    pub fn finalize(self) -> [u8; 32] {
        let mut bytes = [0; 32];
        bytes.copy_from_slice(self.0.finish().as_ref());
        bytes
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn protocol_and_retry_ids_match_the_reference_across_block_boundaries() {
        use crate::ids::{ScopeGroupId, SubBatchId, TabletId};
        use sha2::{Digest, Sha256};

        let payload: Vec<_> = (0..=255u8).cycle().take(2 << 20).collect();
        let group = ScopeGroupId(0xfedc_ba98);
        let tablet = TabletId(0x7654_3210_89ab_cdef);
        for tag in [
            b"remote-write-request-body-v1".as_slice(),
            b"remote-write-request-body-v2",
            b"backfill-page-v2",
            b"",
        ] {
            for len in [
                0,
                1,
                55,
                56,
                63,
                64,
                65,
                127,
                128,
                129,
                16_384,
                payload.len(),
            ] {
                let data = &payload[..len];
                let expected: [u8; 32] = Sha256::new()
                    .chain_update(b"hourwing-tablet-pacifica-v1\0")
                    .chain_update(tag)
                    .chain_update([0])
                    .chain_update(data)
                    .finalize()
                    .into();
                assert_eq!(protocol_digest(tag, data), expected);
                let mut streaming = ProtocolDigest::new(tag);
                for chunk in data.chunks(97) {
                    streaming.update(chunk);
                }
                assert_eq!(streaming.finalize(), expected);
                let sub_batch = Sha256::new()
                    .chain_update(b"hourwing-tablet-pacifica-v1:sub-batch-id:")
                    .chain_update(expected)
                    .chain_update(group.0.to_le_bytes())
                    .chain_update(tablet.0.to_le_bytes())
                    .finalize();
                assert_eq!(
                    SubBatchId::derive(&expected, group, tablet).0.to_le_bytes(),
                    sub_batch[..16],
                );
            }
        }
    }

    #[test]
    fn magic_constants_follow_d11_hw_naming() {
        assert_eq!(WAL_MAGIC, b"HWTBWAL1");
        assert_eq!(MANIFEST_MAGIC, b"HWTBMAN1");
        assert_eq!(L0_PART_MAGIC, b"HWTBL0P1");
        assert_eq!(PART_MAGIC, b"HWPART01");
        assert_eq!(PROTOCOL_DOMAIN, b"hourwing-tablet-pacifica-v1");
    }

    #[test]
    fn wal_segment_header_roundtrip_and_crc_detection() {
        let seg = TabletWalSegmentHeader {
            segment_seq: 7,
            first_node_lsn: 4096,
            format_version: TabletWalSegmentHeader::CURRENT_VERSION,
        };
        let mut encoded = seg.encode();
        assert_eq!(TabletWalSegmentHeader::decode(&encoded), Ok(seg));

        encoded[10] ^= 0x01;
        assert_eq!(
            TabletWalSegmentHeader::decode(&encoded),
            Err(ContractError::CorruptFormat(
                "WAL segment header CRC32C mismatch"
            ))
        );

        // Verify durable write/read over hourwing-faultfs CrashFs
        use hourwing_faultfs::{CrashFs, Fs, Open};
        use std::path::Path;
        let fs = CrashFs::new();
        let path = Path::new("/wal-000007.log");
        let file = fs.open(path, Open::NEW).expect("open");
        seg.write_durable(&file).expect("write_durable");
        fs.sync_dir(Path::new("/")).expect("sync_dir");
        let crashed = fs.crash_image().recover();
        let reopened = crashed.open(path, Open::READ).expect("reopen");
        assert_eq!(TabletWalSegmentHeader::read_from(&reopened), Ok(seg));
    }

    #[test]
    fn tablet_wal_header_and_frame_roundtrip_and_corruption_checks() {
        let payload = b"sample-batch-payload-bytes";
        let hdr = TabletWalHeader::for_payload(
            TabletId(12),
            Epoch(3),
            TabletSeq(99),
            ScopeId(5),
            WalFrameKind::SamplesWithDefs,
            WAL_FLAG_HAS_INLINE_SERIES_DEFS,
            4,
            payload,
        )
        .expect("valid header");

        let mut frame = Vec::new();
        hdr.encode_frame(payload, &mut frame).expect("encode frame");
        assert_eq!(frame.len(), TABLET_WAL_HEADER_LEN + payload.len());

        let (decoded_hdr, decoded_payload, consumed) =
            TabletWalHeader::decode_frame(&frame).expect("decode frame");
        assert_eq!(decoded_hdr, hdr);
        assert_eq!(decoded_payload, payload);
        assert_eq!(consumed, frame.len());

        // Flip bit in header -> header CRC32C catches it
        let mut bad_hdr = frame.clone();
        bad_hdr[16] ^= 0x80;
        assert_eq!(
            TabletWalHeader::decode_frame(&bad_hdr),
            Err(ContractError::CorruptFormat(
                "TabletWalHeader CRC32C mismatch"
            ))
        );

        // Flip bit in payload -> payload CRC32C catches it
        let mut bad_payload = frame.clone();
        let last = bad_payload.len() - 1;
        bad_payload[last] ^= 0x01;
        assert_eq!(
            TabletWalHeader::decode_frame(&bad_payload),
            Err(ContractError::CorruptFormat(
                "WAL frame payload CRC32C mismatch"
            ))
        );

        // Fence frame allows tablet_seq == 0, whereas Samples frame rejects tablet_seq == 0
        assert!(TabletWalHeader::for_payload(
            TabletId(1),
            Epoch(2),
            TabletSeq::ZERO,
            ScopeId::DEFAULT,
            WalFrameKind::Fence,
            0,
            0,
            b""
        )
        .is_ok());
        assert!(TabletWalHeader::for_payload(
            TabletId(1),
            Epoch(2),
            TabletSeq::ZERO,
            ScopeId::DEFAULT,
            WalFrameKind::Samples,
            0,
            1,
            b"x"
        )
        .is_err());
    }

    #[test]
    fn unknown_wal_segment_versions_report_actual_number_without_truncating_file() {
        use hourwing_faultfs::{CrashFs, Fs, Open};
        use std::path::Path;

        for unknown_version in [TabletWalSegmentHeader::CURRENT_VERSION + 1, 99u32] {
            let seg = TabletWalSegmentHeader {
                segment_seq: 7,
                first_node_lsn: 1,
                format_version: unknown_version,
            };
            let encoded = seg.encode();
            let err = TabletWalSegmentHeader::decode(&encoded)
                .expect_err("unknown segment format_version must fail closed");
            assert_eq!(
                err,
                ContractError::UnsupportedFormat {
                    format: "HWTBWAL1 WAL segment format_version",
                    found: unknown_version,
                }
            );
            let msg = err.to_string();
            assert!(
                msg.contains("HWTBWAL1") && msg.contains(&unknown_version.to_string()),
                "error message must name format and version {unknown_version}: {msg}"
            );

            let fs = CrashFs::new();
            let path = Path::new("/wal-unknown-version.log");
            let file = fs.open(path, Open::NEW).expect("open");
            seg.write_durable(&file).expect("write_durable");
            fs.sync_dir(Path::new("/")).expect("sync_dir");
            drop(file);

            let recovered = fs.crash_image().recover();
            let reopened = recovered.open(path, Open::READ).expect("reopen");
            let read_err = TabletWalSegmentHeader::read_from(&reopened)
                .expect_err("read_from must reject unknown segment version");
            assert_eq!(read_err, err);
            assert_eq!(
                recovered.metadata(path).expect("metadata").len,
                WAL_SEGMENT_HEADER_LEN as u64,
                "unknown segment file must not be truncated"
            );
            let mut preserved = [0u8; WAL_SEGMENT_HEADER_LEN];
            read_exact_at(&reopened, &mut preserved, 0).expect("read preserved bytes");
            assert_eq!(preserved, encoded);
        }
    }

    #[test]
    fn unknown_wal_frame_kinds_report_actual_number() {
        let payload = b"future-kind-payload";
        let base_hdr = TabletWalHeader::for_payload(
            TabletId(3),
            Epoch(1),
            TabletSeq(1),
            ScopeId(2),
            WalFrameKind::Samples,
            0,
            1,
            payload,
        )
        .expect("base header");
        let mut base_frame = Vec::new();
        base_hdr
            .encode_frame(payload, &mut base_frame)
            .expect("encode base frame");

        for unknown_kind in [7u8, 255u8] {
            let direct_err =
                WalFrameKind::from_u8(unknown_kind).expect_err("unknown kind must fail closed");
            assert_eq!(
                direct_err,
                ContractError::UnsupportedFormat {
                    format: "HWTBWAL1 WalFrameKind",
                    found: u32::from(unknown_kind),
                }
            );
            let direct_msg = direct_err.to_string();
            assert!(
                direct_msg.contains("WalFrameKind")
                    && direct_msg.contains(&unknown_kind.to_string()),
                "error message must name WalFrameKind and value {unknown_kind}: {direct_msg}"
            );

            let mut frame = base_frame.clone();
            frame[28] = unknown_kind;
            let crc = crc32c::crc32c(&frame[0..44]);
            frame[44..48].copy_from_slice(&crc.to_le_bytes());

            let frame_err = TabletWalHeader::decode_frame(&frame)
                .expect_err("checksum-valid unknown kind frame must fail closed");
            assert_eq!(frame_err, direct_err);
            assert!(
                frame_err.to_string().contains(&unknown_kind.to_string()),
                "decode_frame error must contain kind {unknown_kind}: {frame_err}"
            );
        }
    }
}
