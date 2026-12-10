// SPDX-License-Identifier: Apache-2.0

use super::super::*;
use hourwing_faultfs::write_all_at;

const MAGIC: &[u8; 8] = b"HWMCAT02";
const HEADER_LEN: u64 = 53;
const TARGET_PACK_BYTES: u64 = 32 << 20;
pub(super) const MAX_FRAME_BYTES: usize = MAX_DECOMPRESSED_META_BYTES + (1 << 20);
pub(super) const MAX_PACKS: usize = 1 << 16;
pub(super) const TARGET_RAW_BYTES: usize = 256 << 10;

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub(super) struct PackId {
    pub generation: u64,
    ordinal: u64,
}

impl PackId {
    pub fn filename(self) -> String {
        format!("catalog-{:016x}-{:016x}.hwc", self.generation, self.ordinal)
    }

    pub fn encode(self, out: &mut Vec<u8>) {
        out.extend_from_slice(&self.generation.to_le_bytes());
        out.extend_from_slice(&self.ordinal.to_le_bytes());
    }

    pub fn decode(r: &mut Reader<'_>, generation: u64) -> Result<Self> {
        let id = Self {
            generation: r.u64_le().map_err(|_| corrupt("catalog pack generation"))?,
            ordinal: r.u64_le().map_err(|_| corrupt("catalog pack ordinal"))?,
        };
        if id.generation == 0 || id.generation > generation || id.ordinal == 0 {
            return Err(corrupt("catalog pack ID out of bounds"));
        }
        Ok(id)
    }
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub(super) struct PackState {
    pub len: u64,
    pub count: u64,
}

pub(super) type Packs = BTreeMap<PackId, PackState>;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) struct FileRef {
    pub pack: PackId,
    pub offset: u64,
    len: u64,
}

impl FileRef {
    pub fn encode(self, out: &mut Vec<u8>) {
        self.pack.encode(out);
        out.extend_from_slice(&self.offset.to_le_bytes());
        out.extend_from_slice(&self.len.to_le_bytes());
    }

    pub fn decode(r: &mut Reader<'_>, generation: u64) -> Result<Self> {
        let reference = Self {
            pack: PackId::decode(r, generation)?,
            offset: r.u64_le().map_err(|_| corrupt("catalog object offset"))?,
            len: r.u64_le().map_err(|_| corrupt("catalog object length"))?,
        };
        if reference.len <= HEADER_LEN {
            return Err(corrupt("catalog object length out of bounds"));
        }
        reference.end()?;
        Ok(reference)
    }

    fn end(self) -> Result<u64> {
        self.offset
            .checked_add(self.len)
            .ok_or(corrupt("catalog object end overflow"))
    }

    pub fn validate_pack(self, packs: &Packs) -> Result<()> {
        let end = self.end()?;
        if packs.get(&self.pack).is_none_or(|pack| pack.len < end) {
            return Err(corrupt("catalog object is outside a referenced pack"));
        }
        Ok(())
    }
}

pub(crate) fn is_catalog_file_name(name: &str) -> bool {
    let Some(ids) = name
        .strip_prefix("catalog-")
        .and_then(|s| s.strip_suffix(".hwc"))
    else {
        return false;
    };
    let Some((generation, ordinal)) = ids.split_once('-') else {
        return false;
    };
    [generation, ordinal].iter().all(|id| {
        id.len() == 16
            && id
                .bytes()
                .all(|ch| ch.is_ascii_digit() || (b'a'..=b'f').contains(&ch))
            && *id != "0000000000000000"
    })
}

pub(super) fn corrupt(message: &'static str) -> ContractError {
    ContractError::CorruptFormat(message)
}

fn storage(action: &str, error: std::io::Error) -> ContractError {
    ContractError::StorageIo(format!("{action}: {error}"))
}

#[derive(Clone, Copy)]
pub(super) struct FileKey {
    pub kind: u8,
    pub tablet: TabletId,
    pub key: u64,
}

fn header(reference: FileRef, key: FileKey) -> Vec<u8> {
    let mut bytes = Vec::with_capacity(HEADER_LEN as usize);
    bytes.extend_from_slice(MAGIC);
    reference.pack.encode(&mut bytes);
    bytes.extend_from_slice(&reference.offset.to_le_bytes());
    bytes.extend_from_slice(&key.tablet.0.to_le_bytes());
    bytes.extend_from_slice(&key.key.to_le_bytes());
    bytes.push(key.kind);
    let checksum = crc32c::crc32c(&bytes);
    bytes.extend_from_slice(&checksum.to_le_bytes());
    bytes
}

struct OpenPack<F> {
    id: PackId,
    file: F,
    end: u64,
}

pub(super) struct OutputFiles<'a, F: Fs> {
    pub fs: &'a F,
    pub dir: &'a Path,
    pub generation: u64,
    pub zstd_level: i32,
    ordinal: u64,
    current: Option<OpenPack<F::File>>,
    pub packs: Packs,
}

impl<'a, F: Fs> OutputFiles<'a, F> {
    pub fn new(fs: &'a F, dir: &'a Path, generation: u64, zstd_level: i32, packs: Packs) -> Self {
        Self {
            fs,
            dir,
            generation,
            zstd_level,
            ordinal: 0,
            current: None,
            packs,
        }
    }

    pub fn seal(&mut self) -> Result<()> {
        if let Some(pack) = self.current.take() {
            pack.file
                .sync_all()
                .map_err(|e| storage("sync catalog pack", e))?;
            let entry = self
                .packs
                .get_mut(&pack.id)
                .ok_or(corrupt("catalog pack not tracked"))?;
            entry.len = pack.end;
        }
        Ok(())
    }

    pub fn retire(&mut self, reference: FileRef) -> Result<()> {
        reference.validate_pack(&self.packs)?;
        let entry = self
            .packs
            .get_mut(&reference.pack)
            .ok_or(corrupt("retired catalog pack missing"))?;
        entry.count = entry
            .count
            .checked_sub(1)
            .ok_or(corrupt("catalog pack count underflow"))?;
        if entry.count == 0 {
            self.packs.remove(&reference.pack);
        }
        Ok(())
    }

    pub fn create(&mut self, key: FileKey) -> Result<BlockWriter<'_, F::File>> {
        if self
            .current
            .as_ref()
            .is_some_and(|pack| pack.end >= TARGET_PACK_BYTES)
        {
            self.seal()?;
        }
        if self.current.is_none() {
            if self.packs.len() >= MAX_PACKS {
                return Err(ContractError::InvalidArgument(
                    "V2 pack descriptor budget exceeded",
                ));
            }
            self.ordinal = self
                .ordinal
                .checked_add(1)
                .ok_or(corrupt("catalog pack ordinal overflow"))?;
            let id = PackId {
                generation: self.generation,
                ordinal: self.ordinal,
            };
            let file = self
                .fs
                .open(&self.dir.join(id.filename()), Open::NEW)
                .map_err(|e| storage("create catalog pack", e))?;
            self.packs.insert(id, PackState::default());
            self.current = Some(OpenPack { id, file, end: 0 });
        }
        let pack = self
            .current
            .as_mut()
            .ok_or(corrupt("catalog pack not open"))?;
        let entry = self
            .packs
            .get_mut(&pack.id)
            .ok_or(corrupt("catalog pack not tracked"))?;
        entry.count = entry
            .count
            .checked_add(1)
            .ok_or(corrupt("catalog pack count overflow"))?;
        let reference = FileRef {
            pack: pack.id,
            offset: pack.end,
            len: HEADER_LEN,
        };
        write_all_at(&pack.file, &header(reference, key), pack.end)
            .map_err(|e| storage("write catalog header", e))?;
        Ok(BlockWriter {
            file: &pack.file,
            pack_end: &mut pack.end,
            reference,
            zstd_level: self.zstd_level,
        })
    }
}

pub(super) struct BlockWriter<'a, F> {
    file: &'a F,
    pack_end: &'a mut u64,
    reference: FileRef,
    zstd_level: i32,
}

impl<F: File> BlockWriter<'_, F> {
    pub fn frame(&mut self, raw: &[u8]) -> Result<()> {
        if raw.is_empty() {
            return Err(ContractError::InvalidArgument("empty catalog frame"));
        }
        let frame = compress_framed_block(raw, self.zstd_level)?;
        let length =
            u32::try_from(frame.len()).map_err(|_| corrupt("catalog frame length overflow"))?;
        if frame.len() > MAX_FRAME_BYTES {
            return Err(ContractError::InvalidArgument("catalog frame too large"));
        }
        let at = self.reference.end()?;
        let body_at = at
            .checked_add(4)
            .ok_or(corrupt("catalog file offset overflow"))?;
        let end = body_at
            .checked_add(u64::from(length))
            .ok_or(corrupt("catalog file offset overflow"))?;
        write_all_at(self.file, &length.to_le_bytes(), at)
            .and_then(|()| write_all_at(self.file, &frame, body_at))
            .map_err(|e| storage("write catalog frame", e))?;
        self.reference.len = end - self.reference.offset;
        Ok(())
    }

    pub fn finish(self) -> Result<FileRef> {
        if self.reference.len == HEADER_LEN {
            return Err(ContractError::InvalidArgument("empty catalog file"));
        }
        *self.pack_end = self.reference.end()?;
        Ok(self.reference)
    }
}

pub(super) struct BlockReader<F> {
    file: F,
    end: u64,
    offset: u64,
}

impl<F: File> BlockReader<F> {
    pub fn open<S: Fs<File = F>>(
        fs: &S,
        dir: &Path,
        reference: FileRef,
        key: FileKey,
    ) -> Result<Self> {
        let file = fs
            .open(&dir.join(reference.pack.filename()), Open::READ)
            .map_err(|e| storage("open referenced catalog file", e))?;
        let end = reference.end()?;
        if file
            .metadata()
            .map_err(|e| storage("stat catalog pack", e))?
            .len
            < end
        {
            return Err(corrupt("catalog object exceeds pack length"));
        }
        let mut actual = [0; HEADER_LEN as usize];
        read_exact_at(&file, &mut actual, reference.offset)
            .map_err(|e| storage("read catalog header", e))?;
        if actual.as_slice() != header(reference, key).as_slice() {
            return Err(corrupt("catalog file header mismatch"));
        }
        Ok(Self {
            file,
            end,
            offset: reference.offset + HEADER_LEN,
        })
    }

    pub fn frame(&mut self, max_raw: usize) -> Result<Option<Vec<u8>>> {
        if self.offset == self.end {
            return Ok(None);
        }
        if self.end - self.offset < 4 {
            return Err(corrupt("truncated catalog frame length"));
        }
        let mut len = [0; 4];
        read_exact_at(&self.file, &mut len, self.offset)
            .map_err(|e| storage("read catalog frame length", e))?;
        let len = u32::from_le_bytes(len) as usize;
        let body = self.offset + 4;
        if !(8..=MAX_FRAME_BYTES).contains(&len) || len as u64 > self.end - body {
            return Err(corrupt("catalog frame length mismatch"));
        }
        let mut raw_len = [0; 4];
        read_exact_at(&self.file, &mut raw_len, body)
            .map_err(|e| storage("read catalog raw length", e))?;
        let raw_len = u32::from_le_bytes(raw_len) as usize;
        // The writer emits one standard zstd frame. Its worst-case expansion is
        // less than one MiB at the existing 64 MiB raw cap.
        if raw_len == 0 || raw_len > max_raw || len > raw_len + (raw_len >> 8) + 1024 {
            return Err(corrupt("catalog frame raw length out of bounds"));
        }
        let mut frame = vec![0; len];
        read_exact_at(&self.file, &mut frame, body)
            .map_err(|e| storage("read catalog frame", e))?;
        let decoded = decompress_framed_block(&frame)?;
        if decoded.len() != raw_len {
            return Err(corrupt("catalog frame raw length mismatch"));
        }
        self.offset = body + len as u64;
        Ok(Some(decoded))
    }

    pub fn required(&mut self, max_raw: usize) -> Result<Vec<u8>> {
        self.frame(max_raw)?.ok_or(corrupt("catalog frame missing"))
    }

    pub fn finish(&self) -> Result<()> {
        if self.offset != self.end {
            return Err(corrupt("trailing catalog frames"));
        }
        Ok(())
    }
}
