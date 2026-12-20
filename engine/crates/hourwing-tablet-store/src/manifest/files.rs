// SPDX-License-Identifier: Apache-2.0

use super::super::*;
use crate::codec::FramedBlockCompressor;
use hourwing_faultfs::write_all_at;
use std::cell::RefCell;
use std::rc::Rc;

const MAGIC: &[u8; 8] = b"HWMCAT02";
const HEADER_LEN: u64 = 53;
const HEADER_KIND_OFFSET: usize = 48;
const TARGET_PACK_BYTES: u64 = 32 << 20;
pub(super) const ADAPTIVE_LEAF_KIND_BASE: u8 = 16;
pub(super) const MAX_FRAME_BYTES: usize = MAX_DECOMPRESSED_META_BYTES + (1 << 20);
pub(super) const MAX_PACKS: usize = 1 << 16;
pub(super) const TARGET_RAW_BYTES: usize = 256 << 10;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum NodeKind {
    Leaf,
    Branch,
}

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
    pub len: u64,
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
    written: u64,
    pending: Vec<u8>,
}

// A depth-seven radix path has many small objects. Keep one bounded sequential
// buffer for the open output. The durable publication order stays unchanged.
const PACK_WINDOW: usize = 64 << 10;

impl<F: File> OpenPack<F> {
    fn flush(&mut self) -> Result<()> {
        write_all_at(&self.file, &self.pending, self.written)
            .map_err(|error| storage("write buffered catalog objects", error))?;
        self.written += self.pending.len() as u64;
        self.pending.clear();
        Ok(())
    }

    fn append(&mut self, offset: u64, bytes: &[u8]) -> Result<()> {
        if self.written.checked_add(self.pending.len() as u64) != Some(offset) {
            return Err(corrupt("non-contiguous catalog write"));
        }
        if self.pending.len() + bytes.len() > PACK_WINDOW {
            self.flush()?;
        }
        if bytes.len() >= PACK_WINDOW {
            write_all_at(&self.file, bytes, offset)
                .map_err(|error| storage("write large catalog object", error))?;
            self.written += bytes.len() as u64;
        } else {
            self.pending.extend_from_slice(bytes);
        }
        Ok(())
    }
}

pub(super) struct OutputFiles<'a, F: Fs> {
    pub fs: &'a F,
    pub dir: &'a Path,
    pub generation: u64,
    ordinal: u64,
    current: Option<OpenPack<F::File>>,
    packs: Packs,
    retiring: Option<Packs>,
    pub recent: Option<super::repack::Batch>,
    before_sync: &'a mut dyn FnMut(),
    compressor: FramedBlockCompressor,
    frame_buf: Vec<u8>,
}

impl<'a, F: Fs> OutputFiles<'a, F> {
    pub fn new(
        fs: &'a F,
        dir: &'a Path,
        generation: u64,
        zstd_level: i32,
        packs: Packs,
        before_sync: &'a mut dyn FnMut(),
    ) -> Self {
        Self {
            fs,
            dir,
            generation,
            ordinal: 0,
            current: None,
            packs,
            retiring: None,
            recent: None,
            before_sync,
            compressor: FramedBlockCompressor::new(zstd_level),
            frame_buf: Vec::new(),
        }
    }

    pub fn set_zstd_level(&mut self, zstd_level: i32) {
        self.compressor.set_level(zstd_level);
    }

    pub fn seal(&mut self) -> Result<()> {
        if let Some(mut pack) = self.current.take() {
            pack.flush()?;
            if pack.written != pack.end {
                return Err(corrupt("incomplete catalog pack"));
            }
            (self.before_sync)();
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

    // A full rewrite must be able to start even with MAX_PACKS old descriptors.
    // Keep checking every old reference, independently of the new root's budget.
    pub fn begin_full_repack(&mut self) {
        self.retiring = Some(std::mem::take(&mut self.packs));
    }

    pub fn finish(mut self) -> Result<Packs> {
        self.seal()?;
        if self.retiring.is_some_and(|packs| !packs.is_empty()) {
            return Err(corrupt("full catalog repack left old references"));
        }
        Ok(self.packs)
    }

    pub fn retire(&mut self, reference: FileRef) -> Result<()> {
        let packs = self.retiring.as_mut().unwrap_or(&mut self.packs);
        reference.validate_pack(packs)?;
        let entry = packs
            .get_mut(&reference.pack)
            .ok_or(corrupt("retired catalog pack missing"))?;
        entry.count = entry
            .count
            .checked_sub(1)
            .ok_or(corrupt("catalog pack count underflow"))?;
        if entry.count == 0 {
            packs.remove(&reference.pack);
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
            self.current = Some(OpenPack {
                id,
                file,
                end: 0,
                written: 0,
                pending: Vec::with_capacity(PACK_WINDOW),
            });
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
        pack.append(pack.end, &header(reference, key))?;
        Ok(BlockWriter {
            pack,
            reference,
            compressor: &mut self.compressor,
            frame_buf: &mut self.frame_buf,
        })
    }
}

pub(super) struct BlockWriter<'a, F> {
    pack: &'a mut OpenPack<F>,
    reference: FileRef,
    compressor: &'a mut FramedBlockCompressor,
    frame_buf: &'a mut Vec<u8>,
}

impl<F: File> BlockWriter<'_, F> {
    pub fn frame(&mut self, raw: &[u8]) -> Result<()> {
        if raw.is_empty() {
            return Err(ContractError::InvalidArgument("empty catalog frame"));
        }
        self.compressor.compress_into(raw, self.frame_buf)?;
        let length = u32::try_from(self.frame_buf.len())
            .map_err(|_| corrupt("catalog frame length overflow"))?;
        if self.frame_buf.len() > MAX_FRAME_BYTES {
            return Err(ContractError::InvalidArgument("catalog frame too large"));
        }
        let at = self.reference.end()?;
        let body_at = at
            .checked_add(4)
            .ok_or(corrupt("catalog file offset overflow"))?;
        let end = body_at
            .checked_add(u64::from(length))
            .ok_or(corrupt("catalog file offset overflow"))?;
        self.pack.append(at, &length.to_le_bytes())?;
        self.pack.append(body_at, self.frame_buf)?;
        self.reference.len = end - self.reference.offset;
        Ok(())
    }

    pub fn finish(self) -> Result<FileRef> {
        if self.reference.len == HEADER_LEN {
            return Err(ContractError::InvalidArgument("empty catalog file"));
        }
        self.pack.end = self.reference.end()?;
        Ok(self.reference)
    }
}

// Packs are immutable. A traversal owns its handles and drops them before
// cleanup. It never caches successful validation, decoded objects or errors.
const OPEN_PACK_LIMIT: usize = 8;

struct ReadPack<F> {
    file: F,
    len: u64,
    window: RefCell<(u64, Vec<u8>)>,
}

impl<F: File> ReadPack<F> {
    fn read(&self, output: &mut [u8], offset: u64) -> std::io::Result<()> {
        let base = offset / PACK_WINDOW as u64 * PACK_WINDOW as u64;
        let start = (offset - base) as usize;
        let available = self.len.saturating_sub(base).min(PACK_WINDOW as u64) as usize;
        if start + output.len() > available {
            return read_exact_at(&self.file, output, offset);
        }
        let mut window = self.window.borrow_mut();
        if window.0 != base || window.1.is_empty() {
            let mut bytes = vec![0; available];
            read_exact_at(&self.file, &mut bytes, base)?;
            *window = (base, bytes);
        }
        output.copy_from_slice(&window.1[start..start + output.len()]);
        Ok(())
    }
}

pub(super) struct PackReaders<'a, F: Fs> {
    fs: &'a F,
    dir: &'a Path,
    handles: Vec<(PackId, Rc<ReadPack<F::File>>)>,
}

impl<'a, F: Fs> PackReaders<'a, F> {
    pub fn new(fs: &'a F, dir: &'a Path) -> Self {
        Self {
            fs,
            dir,
            handles: Vec::new(),
        }
    }

    fn pack(&mut self, id: PackId) -> Result<Rc<ReadPack<F::File>>> {
        let pack = if let Some(index) = self.handles.iter().position(|(known, _)| *known == id) {
            self.handles.remove(index).1
        } else {
            if self.handles.len() == OPEN_PACK_LIMIT {
                self.handles.remove(0);
            }
            let file = self
                .fs
                .open(&self.dir.join(id.filename()), Open::READ)
                .map_err(|error| storage("open referenced catalog file", error))?;
            let len = file
                .metadata()
                .map_err(|error| storage("stat catalog pack", error))?
                .len;
            Rc::new(ReadPack {
                file,
                len,
                window: RefCell::default(),
            })
        };
        self.handles.push((id, pack.clone()));
        Ok(pack)
    }

    pub fn open(&mut self, reference: FileRef, key: FileKey) -> Result<BlockReader<F::File>> {
        let pack = self.pack(reference.pack)?;
        BlockReader::from_pack(pack, reference, key)
    }

    pub fn open_catalog_node(
        &mut self,
        reference: FileRef,
        tablet: TabletId,
        depth: u8,
        prefix: u64,
    ) -> Result<(NodeKind, BlockReader<F::File>)> {
        let pack = self.pack(reference.pack)?;
        BlockReader::from_pack_node(pack, reference, tablet, depth, prefix)
    }
}

pub(super) struct BlockReader<F> {
    pack: Rc<ReadPack<F>>,
    end: u64,
    offset: u64,
}

impl<F: File> BlockReader<F> {
    fn from_pack(pack: Rc<ReadPack<F>>, reference: FileRef, key: FileKey) -> Result<Self> {
        let end = reference.end()?;
        if pack.len < end {
            return Err(corrupt("catalog object exceeds pack length"));
        }
        let mut actual = [0; HEADER_LEN as usize];
        pack.read(&mut actual, reference.offset)
            .map_err(|e| storage("read catalog header", e))?;
        if actual.as_slice() != header(reference, key).as_slice() {
            return Err(corrupt("catalog file header mismatch"));
        }
        Ok(Self {
            pack,
            end,
            offset: reference.offset + HEADER_LEN,
        })
    }

    fn from_pack_node(
        pack: Rc<ReadPack<F>>,
        reference: FileRef,
        tablet: TabletId,
        depth: u8,
        prefix: u64,
    ) -> Result<(NodeKind, Self)> {
        let end = reference.end()?;
        if pack.len < end {
            return Err(corrupt("catalog object exceeds pack length"));
        }
        let mut actual = [0; HEADER_LEN as usize];
        pack.read(&mut actual, reference.offset)
            .map_err(|e| storage("read catalog header", e))?;
        let actual_kind = actual[HEADER_KIND_OFFSET];
        let (node_kind, expected_kind) = if depth == 0 {
            if actual_kind != 0 {
                return Err(corrupt("catalog file header mismatch"));
            }
            (NodeKind::Leaf, 0)
        } else if actual_kind == depth {
            (NodeKind::Branch, depth)
        } else if actual_kind == ADAPTIVE_LEAF_KIND_BASE + depth {
            (NodeKind::Leaf, actual_kind)
        } else {
            return Err(corrupt("catalog file header mismatch"));
        };
        let key = FileKey {
            kind: expected_kind,
            tablet,
            key: prefix,
        };
        if actual.as_slice() != header(reference, key).as_slice() {
            return Err(corrupt("catalog file header mismatch"));
        }
        Ok((
            node_kind,
            Self {
                pack,
                end,
                offset: reference.offset + HEADER_LEN,
            },
        ))
    }

    // Share the framing checks with the repack cost probe. Only the normal
    // reader validates the payload, and every selected leaf still goes
    // through that reader before it can be published.
    fn frame_header(&self, max_raw: usize) -> Result<Option<(u64, usize, usize)>> {
        if self.offset == self.end {
            return Ok(None);
        }
        if self.end - self.offset < 4 {
            return Err(corrupt("truncated catalog frame length"));
        }
        let mut len = [0; 4];
        self.pack
            .read(&mut len, self.offset)
            .map_err(|e| storage("read catalog frame length", e))?;
        let len = u32::from_le_bytes(len) as usize;
        let body = self.offset + 4;
        if !(8..=MAX_FRAME_BYTES).contains(&len) || len as u64 > self.end - body {
            return Err(corrupt("catalog frame length mismatch"));
        }
        let mut raw_len = [0; 4];
        self.pack
            .read(&mut raw_len, body)
            .map_err(|e| storage("read catalog raw length", e))?;
        let raw_len = u32::from_le_bytes(raw_len) as usize;
        // The writer emits one standard zstd frame. Its worst-case expansion is
        // less than one MiB at the existing 64 MiB raw cap.
        if raw_len == 0 || raw_len > max_raw || len > raw_len + (raw_len >> 8) + 1024 {
            return Err(corrupt("catalog frame raw length out of bounds"));
        }
        Ok(Some((body, len, raw_len)))
    }

    pub fn leaf_raw_bytes(mut self) -> Result<u64> {
        let mut total = 0u64;
        let mut frames = 0;
        while let Some((body, len, raw_len)) = self.frame_header(MAX_DECOMPRESSED_META_BYTES)? {
            // Every frame contains at least one definition in a 256-ID leaf.
            frames += 1;
            if frames > 256 {
                return Err(corrupt("too many catalog leaf frames"));
            }
            total += raw_len as u64;
            self.offset = body + len as u64;
        }
        Ok(total)
    }

    pub fn frame(&mut self, max_raw: usize) -> Result<Option<Vec<u8>>> {
        let Some((body, len, raw_len)) = self.frame_header(max_raw)? else {
            return Ok(None);
        };
        let mut frame = vec![0; len];
        self.pack
            .read(&mut frame, body)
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
