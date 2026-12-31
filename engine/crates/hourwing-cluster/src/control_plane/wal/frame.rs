// SPDX-License-Identifier: Apache-2.0
//! The fixed-width frame header binds the sequence, preceding checksum, payload
//! length and payload CRC. Verify the header before interpreting a short payload
//! as a torn tail. A complete frame with a bad checksum is always corruption.

use super::*;
use crc32c::crc32c;

const FRAME: usize = 32;
const PREFIX: usize = 16;

#[derive(Clone, Copy)]
pub(super) struct Cursor {
    pub(super) offset: u64,
    pub(super) records: u64,
    chain: u32,
}

impl Cursor {
    pub(super) fn new(header: &[u8; HEADER]) -> Self {
        Self {
            offset: HEADER as u64,
            records: 0,
            chain: crc32c(&header[..28]),
        }
    }

    fn prefix(self) -> [u8; PREFIX] {
        let mut bytes = [0; PREFIX];
        bytes[..4].copy_from_slice(b"HWR1");
        bytes[4..12].copy_from_slice(&self.records.to_le_bytes());
        bytes[12..].copy_from_slice(&self.chain.to_le_bytes());
        bytes
    }

    fn advance(self, len: u64, chain: u32) -> io::Result<Self> {
        Ok(Self {
            offset: self
                .offset
                .checked_add(FRAME as u64)
                .and_then(|n| n.checked_add(len))
                .ok_or_else(|| invalid("Raft WAL frame length overflow"))?,
            records: self.records + 1,
            chain,
        })
    }

    pub(super) fn encode(self, record: &Record) -> io::Result<(Vec<u8>, Self)> {
        let mut bytes = vec![0; FRAME];
        serde_json::to_writer(&mut bytes, record)?;
        let len = (bytes.len() - FRAME) as u64;
        let checksum = crc32c(&bytes[FRAME..]);
        bytes[..PREFIX].copy_from_slice(&self.prefix());
        bytes[16..24].copy_from_slice(&len.to_le_bytes());
        bytes[24..28].copy_from_slice(&checksum.to_le_bytes());
        let chain = crc32c(&bytes[..28]);
        bytes[28..FRAME].copy_from_slice(&chain.to_le_bytes());
        Ok((bytes, self.advance(len, chain)?))
    }

    pub(super) fn replay(
        &mut self,
        file: &impl File,
        end: u64,
        store: &CpRaftStore,
        state: &mut CpStoreInner,
    ) -> io::Result<()> {
        while self.offset < end {
            let mut header = [0; FRAME];
            let n = (end - self.offset).min(FRAME as u64) as usize;
            read_exact_at(file, &mut header[..n], self.offset)?;
            let prefix = n.min(PREFIX);
            if header[..prefix] != self.prefix()[..prefix] {
                return Err(invalid("Raft WAL sequence or checksum chain mismatch"));
            }
            if n < FRAME {
                break;
            }
            let chain = crc32c(&header[..28]);
            if header[28..] != chain.to_le_bytes() {
                return Err(invalid("Raft WAL frame header checksum mismatch"));
            }
            let len = u64::from_le_bytes(header[16..24].try_into().expect("fixed-width length"));
            let next = self.advance(len, chain)?;
            if next.offset > end {
                break;
            }
            let payload = read_bytes(file, self.offset + FRAME as u64, len)?;
            if header[24..28] != crc32c(&payload).to_le_bytes() {
                return Err(invalid("Raft WAL payload checksum mismatch"));
            }
            let record: Record = serde_json::from_slice(&payload)?;
            record.execute(state, store)?;
            // A durable election blank may have been published without another
            // write. The next builder's recorded position remains authoritative.
            state.last_applied_log = state.durable_applied();
            state.durable_term_blank = None;
            state
                .plan_tracker
                .sync_cursor(state.last_applied_log, state.catalog.catalog_version);
            *self = next;
        }
        Ok(())
    }
}
