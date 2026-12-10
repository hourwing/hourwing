//! Immutable parts: sorted, deduplicated samples of one UTC day (DESIGN.md 5.2-5.3).
//!
//! ```text
//! file   = page bodies | index blocks | meta | footer
//! footer = meta_off u64 | meta_len u32 | meta_crc u32 | magic "HWPART01" | reserved u32 0 | crc32c(prev 28) u32
//! index block = zstd( n u32 | n x (PageHeader delta-encoded, body crc u32) )
//! ```
//! The same bytes are used for in-memory parts and part files (legacy footer
//! magic `"CDBPART1"` is also accepted on read). Version 1 uses
//! columnar float pages. Version 2 adds a histogram count to the part metadata
//! and permits typed pages (codec 2). A typed page holds one series with sorted
//! timestamps. Its body has exactly the header's sample count of tagged records
//! (see `typed.rs`). Version 3 adds a count of nonzero start timestamps and
//! permits the two record tags that carry them. Versions share the footer,
//! checksums and index layout.

use crate::error::{Error, Result};
use crate::typed::{put_sample, read_sample, read_sample_timestamp, StoredValue};
use crate::wal::MAX_FORMAT_BODY;
use hourwing_encoding::page::{DecodedPage, PageDecoder, PageEncoder, PageHeader, RunRef};
use hourwing_encoding::varint::{put_uvarint, put_varint, Reader};
use hourwing_faultfs::{read_exact_at, write_all_at, File};
use hourwing_remote::histogram::SampleValue;
use std::ops::RangeInclusive;
use std::sync::Arc;

pub const PART_MAGIC: &[u8; 8] = b"HWPART01";
pub const LEGACY_PART_MAGIC: &[u8; 8] = b"CDBPART1";
pub const FOOTER_LEN: usize = 32;
pub const PAGE_MAX_SAMPLES: usize = 8192;
pub const PAGE_MAX_RUNS: usize = 2048;
const INDEX_BLOCK_PAGES: usize = 256;
const FORMAT_VERSION: u64 = 1;
const TYPED_FORMAT_VERSION: u64 = 2;
const START_TIMESTAMPS_FORMAT_VERSION: u64 = 3;
const CODEC_TYPED: u8 = 2;
const TARGET_TYPED_PAGE_BYTES: usize = 1 << 20;

pub const MS_PER_DAY: i64 = 86_400_000;

#[inline]
pub fn day_of(ts: i64) -> i32 {
    ts.div_euclid(MS_PER_DAY) as i32
}

/// Where part bytes go while building.
pub trait PartSink {
    fn write(&mut self, b: &[u8]) -> Result<()>;
    fn offset(&self) -> u64;
}

impl PartSink for Vec<u8> {
    fn write(&mut self, b: &[u8]) -> Result<()> {
        self.extend_from_slice(b);
        Ok(())
    }
    fn offset(&self) -> u64 {
        self.len() as u64
    }
}

/// Buffered positional writer to a file.
pub struct FileSink<'a, Fl: File> {
    pub file: &'a Fl,
    buf: Vec<u8>,
    written: u64,
}

impl<'a, Fl: File> FileSink<'a, Fl> {
    pub fn new(file: &'a Fl) -> Self {
        FileSink {
            file,
            buf: Vec::with_capacity(4 << 20),
            written: 0,
        }
    }
    pub fn flush(&mut self) -> Result<()> {
        if !self.buf.is_empty() {
            write_all_at(self.file, &self.buf, self.written)
                .map_err(|e| Error::io("write part", e))?;
            self.written += self.buf.len() as u64;
            self.buf.clear();
        }
        Ok(())
    }
}

impl<Fl: File> PartSink for FileSink<'_, Fl> {
    fn write(&mut self, b: &[u8]) -> Result<()> {
        self.buf.extend_from_slice(b);
        if self.buf.len() >= 4 << 20 {
            self.flush()?;
        }
        Ok(())
    }
    fn offset(&self) -> u64 {
        self.written + self.buf.len() as u64
    }
}

/// Summary of an index block, kept in RAM.
#[derive(Clone, Debug, Default)]
pub struct IndexEntry {
    pub first_sid: u64,
    pub last_sid: u64,
    pub min_ts: i64,
    pub max_ts: i64,
    pub offset: u64,
    pub len: u32,
    pub n_pages: u32,
    pub crc: u32,
}

#[derive(Clone, Debug, Default)]
pub struct PartMeta {
    pub day: i32,
    pub gen_lo: u64,
    pub gen_hi: u64,
    pub n_samples: u64,
    pub n_histograms: u64,
    pub n_start_timestamps: u64,
    pub n_runs: u64,
    pub min_ts: i64,
    pub max_ts: i64,
    pub first_sid: u64,
    pub last_sid: u64,
    pub index: Vec<IndexEntry>,
}

impl PartMeta {
    /// Encoded columnar pages, including pages shared by multiple series.
    pub(crate) fn page_count(&self) -> u64 {
        self.index
            .iter()
            .map(|block| u64::from(block.n_pages))
            .sum()
    }

    pub(crate) fn version(&self) -> u64 {
        if self.n_start_timestamps != 0 {
            START_TIMESTAMPS_FORMAT_VERSION
        } else if self.n_histograms != 0 {
            TYPED_FORMAT_VERSION
        } else {
            FORMAT_VERSION
        }
    }

    fn encode(&self, out: &mut Vec<u8>) {
        let version = self.version();
        put_uvarint(out, version);
        put_varint(out, i64::from(self.day));
        put_uvarint(out, self.gen_lo);
        put_uvarint(out, self.gen_hi);
        put_uvarint(out, self.n_samples);
        if version >= TYPED_FORMAT_VERSION {
            put_uvarint(out, self.n_histograms);
        }
        if version == START_TIMESTAMPS_FORMAT_VERSION {
            put_uvarint(out, self.n_start_timestamps);
        }
        put_uvarint(out, self.n_runs);
        put_varint(out, self.min_ts);
        put_varint(out, self.max_ts);
        put_uvarint(out, self.first_sid);
        put_uvarint(out, self.last_sid);
        put_uvarint(out, self.index.len() as u64);
        for e in &self.index {
            put_uvarint(out, e.first_sid);
            put_uvarint(out, e.last_sid);
            put_varint(out, e.min_ts);
            put_varint(out, e.max_ts);
            put_uvarint(out, e.offset);
            put_uvarint(out, u64::from(e.len));
            put_uvarint(out, u64::from(e.n_pages));
            out.extend_from_slice(&e.crc.to_le_bytes());
        }
    }

    fn decode(b: &[u8]) -> Result<PartMeta> {
        let mut r = Reader::new(b);
        let version = r.uvarint()?;
        if !matches!(
            version,
            FORMAT_VERSION | TYPED_FORMAT_VERSION | START_TIMESTAMPS_FORMAT_VERSION
        ) {
            return Err(Error::corrupt("unknown part format version"));
        }
        let day = i32::try_from(r.varint()?).map_err(|_| Error::corrupt("part day"))?;
        let mut m = PartMeta {
            day,
            gen_lo: r.uvarint()?,
            gen_hi: r.uvarint()?,
            n_samples: r.uvarint()?,
            n_histograms: if version >= TYPED_FORMAT_VERSION {
                r.uvarint()?
            } else {
                0
            },
            n_start_timestamps: if version == START_TIMESTAMPS_FORMAT_VERSION {
                r.uvarint()?
            } else {
                0
            },
            n_runs: r.uvarint()?,
            min_ts: r.varint()?,
            max_ts: r.varint()?,
            first_sid: r.uvarint()?,
            last_sid: r.uvarint()?,
            index: Vec::new(),
        };
        if m.n_histograms > m.n_samples || (version == TYPED_FORMAT_VERSION && m.n_histograms == 0)
        {
            return Err(Error::corrupt("invalid part histogram count"));
        }
        if version == START_TIMESTAMPS_FORMAT_VERSION
            && !(1..=m.n_samples).contains(&m.n_start_timestamps)
        {
            return Err(Error::corrupt("invalid part start timestamp count"));
        }
        let n = r.uvarint()? as usize;
        if n > b.len() {
            return Err(Error::corrupt("part index count"));
        }
        for _ in 0..n {
            m.index.push(IndexEntry {
                first_sid: r.uvarint()?,
                last_sid: r.uvarint()?,
                min_ts: r.varint()?,
                max_ts: r.varint()?,
                offset: r.uvarint()?,
                len: u32::try_from(r.uvarint()?).map_err(|_| Error::corrupt("index len"))?,
                n_pages: u32::try_from(r.uvarint()?).map_err(|_| Error::corrupt("index pages"))?,
                crc: r.u32_le()?,
            });
        }
        if !r.is_empty() {
            return Err(Error::corrupt("trailing bytes in part meta"));
        }
        Ok(m)
    }
}

/// Builds a part from runs given in strictly increasing series id order.
pub struct PartBuilder {
    enc: PageEncoder,
    meta: PartMeta,
    // pending page
    sids: Vec<u64>,
    starts: Vec<usize>,
    ts: Vec<i64>,
    vals: Vec<f64>,
    // pending index block
    block: Vec<u8>,
    block_pages: u32,
    block_first_sid: u64,
    block_last_sid: u64,
    block_min_ts: i64,
    block_max_ts: i64,
    prev_header: PageHeader,
    index_blocks: Vec<(IndexEntry, Vec<u8>)>,
    page_buf: Vec<u8>,
    last_sid: Option<u64>,
    typed_page: Vec<u8>,
    typed_sample: Vec<u8>,
    histogram_wire: Vec<u8>,
    float_scratch: Vec<f64>,
    zstd_level: i32,
}

impl PartBuilder {
    pub fn new(day: i32, gen_lo: u64, gen_hi: u64, zstd_level: i32) -> Self {
        PartBuilder {
            enc: PageEncoder::new(zstd_level),
            meta: PartMeta {
                day,
                gen_lo,
                gen_hi,
                min_ts: i64::MAX,
                max_ts: i64::MIN,
                first_sid: u64::MAX,
                ..Default::default()
            },
            sids: Vec::new(),
            starts: Vec::new(),
            ts: Vec::new(),
            vals: Vec::new(),
            block: Vec::new(),
            block_pages: 0,
            block_first_sid: 0,
            block_last_sid: 0,
            block_min_ts: i64::MAX,
            block_max_ts: i64::MIN,
            prev_header: PageHeader::default(),
            index_blocks: Vec::new(),
            page_buf: Vec::new(),
            last_sid: None,
            typed_page: Vec::new(),
            typed_sample: Vec::new(),
            histogram_wire: Vec::new(),
            float_scratch: Vec::new(),
            zstd_level,
        }
    }

    pub fn n_samples(&self) -> u64 {
        self.meta.n_samples + self.ts.len() as u64
    }

    /// Adds the complete run of one series. `ts` must be strictly increasing.
    pub fn add_run<S: PartSink>(
        &mut self,
        sink: &mut S,
        sid: u64,
        ts: &[i64],
        vals: &[f64],
    ) -> Result<()> {
        assert_eq!(ts.len(), vals.len());
        assert!(!ts.is_empty());
        assert!(
            self.last_sid.is_none_or(|l| sid > l),
            "series ids must increase"
        );
        self.last_sid = Some(sid);
        self.meta.n_runs += 1;
        let fits = self.ts.len() + ts.len() <= PAGE_MAX_SAMPLES && self.sids.len() < PAGE_MAX_RUNS;
        if !fits {
            self.flush_page(sink)?;
        }
        // A run longer than a page is split into full pages; the last piece stays pending.
        let mut a = 0;
        while ts.len() - a > PAGE_MAX_SAMPLES {
            self.push_run(
                sid,
                &ts[a..a + PAGE_MAX_SAMPLES],
                &vals[a..a + PAGE_MAX_SAMPLES],
            );
            self.flush_page(sink)?;
            a += PAGE_MAX_SAMPLES;
        }
        self.push_run(sid, &ts[a..], &vals[a..]);
        Ok(())
    }

    /// Unstarted float-only runs retain the original columnar encoding.
    /// A typed page carries one run (or part of a long run), bounded by rows and bytes.
    pub(crate) fn add_typed_run<S: PartSink>(
        &mut self,
        sink: &mut S,
        sid: u64,
        ts: &[i64],
        vals: &[StoredValue],
    ) -> Result<()> {
        let histograms = vals
            .iter()
            .filter(|v| matches!(v.value, SampleValue::Histogram(_)))
            .count();
        let starts = vals.iter().filter(|v| v.start_timestamp != 0).count();
        if histograms == 0 && starts == 0 {
            let mut floats = std::mem::take(&mut self.float_scratch);
            floats.clear();
            floats.extend(vals.iter().map(|v| match v.value {
                SampleValue::Float(v) => v,
                SampleValue::Histogram(_) => unreachable!(),
            }));
            let result = self.add_run(sink, sid, ts, &floats);
            self.float_scratch = floats;
            return result;
        }
        assert_eq!(ts.len(), vals.len());
        assert!(self.last_sid.is_none_or(|last| sid > last));
        self.last_sid = Some(sid);
        self.meta.n_runs += 1;
        self.meta.n_histograms += histograms as u64;
        self.meta.n_start_timestamps += starts as u64;
        self.flush_page(sink)?;

        let mut start = 0;
        for (i, (&timestamp, value)) in ts.iter().zip(vals).enumerate() {
            self.typed_sample.clear();
            put_sample(
                &mut self.typed_sample,
                &mut self.histogram_wire,
                timestamp,
                value,
            );
            if self.typed_sample.len() > MAX_FORMAT_BODY {
                return Err(Error::corrupt("typed sample exceeds page bound"));
            }
            if i != start
                && (i - start == PAGE_MAX_SAMPLES
                    || self.typed_page.len() + self.typed_sample.len() > TARGET_TYPED_PAGE_BYTES)
            {
                self.flush_typed_page(sink, sid, &ts[start..i])?;
                start = i;
            }
            self.typed_page.extend_from_slice(&self.typed_sample);
        }
        self.flush_typed_page(sink, sid, &ts[start..])
    }

    fn flush_typed_page<S: PartSink>(&mut self, sink: &mut S, sid: u64, ts: &[i64]) -> Result<()> {
        let h = PageHeader {
            first_sid: sid,
            last_sid: sid,
            min_ts: ts[0],
            max_ts: ts[ts.len() - 1],
            n_runs: 1,
            n_samples: ts.len() as u32,
            offset: sink.offset(),
            len: self.typed_page.len() as u32,
            codec: CODEC_TYPED,
        };
        let crc = crc32c::crc32c(&self.typed_page);
        sink.write(&self.typed_page)?;
        self.typed_page.clear();
        self.record_page(h, crc);
        Ok(())
    }

    fn push_run(&mut self, sid: u64, ts: &[i64], vals: &[f64]) {
        self.sids.push(sid);
        self.starts.push(self.ts.len());
        self.ts.extend_from_slice(ts);
        self.vals.extend_from_slice(vals);
    }

    fn flush_page<S: PartSink>(&mut self, sink: &mut S) -> Result<()> {
        if self.sids.is_empty() {
            return Ok(());
        }
        self.starts.push(self.ts.len());
        let runs: Vec<RunRef<'_>> = (0..self.sids.len())
            .map(|i| RunRef {
                sid: self.sids[i],
                ts: &self.ts[self.starts[i]..self.starts[i + 1]],
                vals: &self.vals[self.starts[i]..self.starts[i + 1]],
            })
            .collect();
        self.page_buf.clear();
        let mut h = self.enc.encode(&runs, &mut self.page_buf);
        let crc = crc32c::crc32c(&self.page_buf);
        h.offset = sink.offset();
        sink.write(&self.page_buf)?;
        self.record_page(h, crc);
        self.sids.clear();
        self.starts.clear();
        self.ts.clear();
        self.vals.clear();
        Ok(())
    }

    fn record_page(&mut self, h: PageHeader, crc: u32) {
        let m = &mut self.meta;
        m.n_samples += u64::from(h.n_samples);
        m.min_ts = m.min_ts.min(h.min_ts);
        m.max_ts = m.max_ts.max(h.max_ts);
        m.first_sid = m.first_sid.min(h.first_sid);
        m.last_sid = h.last_sid;
        if self.block_pages == 0 {
            self.block_first_sid = h.first_sid;
            self.block_min_ts = i64::MAX;
            self.block_max_ts = i64::MIN;
            self.prev_header = PageHeader::default();
        }
        self.block_last_sid = h.last_sid;
        self.block_min_ts = self.block_min_ts.min(h.min_ts);
        self.block_max_ts = self.block_max_ts.max(h.max_ts);
        h.encode(&mut self.block, &self.prev_header);
        self.block.extend_from_slice(&crc.to_le_bytes());
        self.prev_header = h;
        self.block_pages += 1;
        if self.block_pages as usize == INDEX_BLOCK_PAGES {
            self.finish_block();
        }
    }

    fn finish_block(&mut self) {
        if self.block_pages == 0 {
            return;
        }
        let mut raw = Vec::with_capacity(self.block.len() + 4);
        raw.extend_from_slice(&self.block_pages.to_le_bytes());
        raw.extend_from_slice(&self.block);
        let z = zstd::bulk::compress(&raw, self.zstd_level.max(1)).expect("zstd");
        let e = IndexEntry {
            first_sid: self.block_first_sid,
            last_sid: self.block_last_sid,
            min_ts: self.block_min_ts,
            max_ts: self.block_max_ts,
            offset: 0,
            len: z.len() as u32,
            n_pages: self.block_pages,
            crc: crc32c::crc32c(&z),
        };
        self.index_blocks.push((e, z));
        self.block.clear();
        self.block_pages = 0;
    }

    /// Writes index blocks, meta and footer. Returns the meta and total size.
    pub fn finish<S: PartSink>(mut self, sink: &mut S) -> Result<(PartMeta, u64)> {
        self.flush_page(sink)?;
        self.finish_block();
        if self.meta.n_samples == 0 {
            return Err(Error::invalid("empty part"));
        }
        let mut meta = std::mem::take(&mut self.meta);
        for (mut e, z) in std::mem::take(&mut self.index_blocks) {
            e.offset = sink.offset();
            sink.write(&z)?;
            meta.index.push(e);
        }
        let mut mb = Vec::new();
        meta.encode(&mut mb);
        let meta_off = sink.offset();
        sink.write(&mb)?;
        let mut f = [0u8; FOOTER_LEN];
        f[0..8].copy_from_slice(&meta_off.to_le_bytes());
        f[8..12].copy_from_slice(&(mb.len() as u32).to_le_bytes());
        f[12..16].copy_from_slice(&crc32c::crc32c(&mb).to_le_bytes());
        f[16..24].copy_from_slice(PART_MAGIC);
        let crc = crc32c::crc32c(&f[0..28]);
        f[28..32].copy_from_slice(&crc.to_le_bytes());
        sink.write(&f)?;
        Ok((meta, sink.offset()))
    }
}

/// Backing bytes of a part.
pub enum PartData<Fl: File> {
    Mem(Vec<u8>),
    File(Fl),
}

/// An open part (in memory or on disk). Only meta is held in RAM for file parts.
pub struct Part<Fl: File> {
    pub meta: PartMeta,
    pub size: u64,
    /// File sequence number for disk parts.
    pub seq: Option<u64>,
    pub data: PartData<Fl>,
}

impl<Fl: File> Part<Fl> {
    pub fn from_mem(bytes: Vec<u8>) -> Result<Self> {
        let size = bytes.len() as u64;
        let meta = parse_footer_meta(
            &bytes[bytes.len().saturating_sub(FOOTER_LEN)..],
            |off, len| {
                let (o, l) = (off as usize, len);
                bytes
                    .get(o..o + l)
                    .map(|s| s.to_vec())
                    .ok_or_else(|| Error::corrupt("part meta out of range"))
            },
            size,
        )?;
        Ok(Part {
            meta,
            size,
            seq: None,
            data: PartData::Mem(bytes),
        })
    }

    pub fn open_file(file: Fl, seq: u64, expected_size: Option<u64>) -> Result<Self> {
        let size = file.metadata().map_err(|e| Error::io("stat part", e))?.len;
        if let Some(s) = expected_size {
            if s != size {
                return Err(Error::corrupt(format!(
                    "part {seq:016x} has {size} bytes, manifest says {s}"
                )));
            }
        }
        if size < FOOTER_LEN as u64 {
            return Err(Error::corrupt(format!("part {seq:016x} too short")));
        }
        let mut footer = [0u8; FOOTER_LEN];
        read_exact_at(&file, &mut footer, size - FOOTER_LEN as u64)
            .map_err(|e| Error::io("read part footer", e))?;
        let meta = parse_footer_meta(
            &footer,
            |off, len| {
                let mut b = vec![0u8; len];
                read_exact_at(&file, &mut b, off).map_err(|e| Error::io("read part meta", e))?;
                Ok(b)
            },
            size,
        )?;
        Ok(Part {
            meta,
            size,
            seq: Some(seq),
            data: PartData::File(file),
        })
    }

    fn read<'a>(&'a self, off: u64, len: usize, out: &'a mut Vec<u8>) -> Result<&'a [u8]> {
        if off.checked_add(len as u64).is_none_or(|e| e > self.size) {
            return Err(Error::corrupt("part read out of range"));
        }
        match &self.data {
            PartData::Mem(b) => Ok(&b[off as usize..off as usize + len]),
            PartData::File(f) => {
                out.resize(len, 0);
                read_exact_at(f, out, off).map_err(|e| Error::io("read part", e))?;
                Ok(out)
            }
        }
    }

    /// Decodes the page headers (and body crcs) of index block `i`.
    pub fn index_block(&self, i: usize, scratch: &mut Vec<u8>) -> Result<Vec<(PageHeader, u32)>> {
        let e = &self.meta.index[i];
        let body = self.read(e.offset, e.len as usize, scratch)?;
        if crc32c::crc32c(body) != e.crc {
            return Err(Error::corrupt("part index block checksum mismatch"));
        }
        let cap = e.n_pages as usize * 80 + 16;
        let raw = zstd::bulk::decompress(body, cap)
            .map_err(|_| Error::corrupt("part index block zstd"))?;
        let mut r = Reader::new(&raw);
        let n = r.u32_le()?;
        if n != e.n_pages {
            return Err(Error::corrupt("part index block page count"));
        }
        let mut prev = PageHeader::default();
        let mut out = Vec::with_capacity(n as usize);
        for _ in 0..n {
            let h = PageHeader::decode(&mut r, &prev)?;
            let crc = r.u32_le()?;
            out.push((h, crc));
            prev = h;
        }
        if !r.is_empty() {
            return Err(Error::corrupt("trailing bytes in index block"));
        }
        Ok(out)
    }

    fn page_body<'a>(
        &'a self,
        h: &PageHeader,
        crc: u32,
        scratch: &'a mut Vec<u8>,
    ) -> Result<&'a [u8]> {
        let body = self.read(h.offset, h.len as usize, scratch)?;
        if crc32c::crc32c(body) != crc {
            return Err(Error::corrupt(if h.codec == CODEC_TYPED {
                "typed page checksum mismatch"
            } else {
                "page checksum mismatch"
            }));
        }
        Ok(body)
    }

    fn typed_page_has_starts(&self, h: &PageHeader) -> Result<bool> {
        let has_starts = self.meta.n_start_timestamps != 0;
        if (!has_starts && self.meta.n_histograms == 0)
            || h.n_runs != 1
            || h.first_sid != h.last_sid
            || !(1..=PAGE_MAX_SAMPLES).contains(&(h.n_samples as usize))
            || !(1..=MAX_FORMAT_BODY).contains(&(h.len as usize))
        {
            return Err(Error::corrupt("invalid typed page header"));
        }
        Ok(has_starts)
    }

    /// Reads, checks and decodes one page.
    pub fn page(
        &self,
        h: &PageHeader,
        crc: u32,
        dec: &mut PageDecoder,
        scratch: &mut Vec<u8>,
        out: &mut DecodedPage,
    ) -> Result<()> {
        dec.decode(h, self.page_body(h, crc, scratch)?, out)?;
        Ok(())
    }

    /// Verifies every index block and page checksum and decodes every page.
    pub fn verify(&self) -> Result<u64> {
        self.verify_with_series(|_| Ok(()))
    }

    /// Also validate each decoded run's series ID against the caller's catalog.
    pub fn verify_with_series(
        &self,
        mut check_series: impl FnMut(u64) -> Result<()>,
    ) -> Result<u64> {
        let mut c = PartCursor::new(self);
        let (mut n, mut histograms, mut starts) = (0u64, 0u64, 0u64);
        while let Some((sid, ts, values)) = c.next_values()? {
            check_series(sid)?;
            n += ts.len() as u64;
            if let RunValues::Typed(values) = values {
                histograms += values
                    .iter()
                    .filter(|v| matches!(v.value, SampleValue::Histogram(_)))
                    .count() as u64;
                starts += values.iter().filter(|v| v.start_timestamp != 0).count() as u64;
            }
        }
        if n != self.meta.n_samples
            || histograms != self.meta.n_histograms
            || starts != self.meta.n_start_timestamps
        {
            return Err(Error::corrupt("part sample count mismatch"));
        }
        Ok(n)
    }

    /// Verify decoded sample bounds and the index used by bounded readers.
    pub fn verify_bounds_with_series(
        &self,
        mut check_series: impl FnMut(u64) -> Result<()>,
    ) -> Result<(i64, i64)> {
        let mut decoder = PageDecoder::new();
        let mut decoded = DecodedPage::default();
        let mut scratch = Vec::new();
        let (mut n, mut histograms, mut starts, mut runs) = (0, 0, 0, 0);
        let (mut min, mut max) = (i64::MAX, i64::MIN);
        let mut first_sid = None;
        let mut previous = None;
        for (i, block) in self.meta.index.iter().enumerate() {
            if !(1..=INDEX_BLOCK_PAGES).contains(&(block.n_pages as usize)) {
                return Err(Error::corrupt("invalid part index block size"));
            }
            let pages = self.index_block(i, &mut scratch)?;
            let (mut block_min, mut block_max) = (i64::MAX, i64::MIN);
            for (header, crc) in &pages {
                let (mut page_min, mut page_max) = (i64::MAX, i64::MIN);
                let mut row = |sid, ts| {
                    if day_of(ts) != self.meta.day
                        || previous
                            .is_some_and(|(prev_sid, prev_ts)| (sid, ts) <= (prev_sid, prev_ts))
                    {
                        return Err(Error::corrupt("invalid history sample day or ordering"));
                    }
                    if previous.is_none_or(|(prev_sid, _)| sid != prev_sid) {
                        check_series(sid)?;
                        runs += 1;
                    }
                    first_sid.get_or_insert(sid);
                    previous = Some((sid, ts));
                    page_min = page_min.min(ts);
                    page_max = page_max.max(ts);
                    n += 1;
                    Ok(())
                };
                if header.codec == CODEC_TYPED {
                    let has_starts = self.typed_page_has_starts(header)?;
                    let mut result = Ok(());
                    visit_typed_page(
                        header,
                        self.page_body(header, *crc, &mut scratch)?,
                        |reader| read_sample(reader, has_starts),
                        |ts, sample| {
                            histograms +=
                                u64::from(matches!(sample.value, SampleValue::Histogram(_)));
                            starts += u64::from(sample.start_timestamp != 0);
                            if result.is_ok() {
                                result = row(header.first_sid, ts);
                            }
                        },
                    )?;
                    result?;
                } else {
                    self.page(header, *crc, &mut decoder, &mut scratch, &mut decoded)?;
                    if decoded.sids.first() != Some(&header.first_sid) {
                        return Err(Error::corrupt("part page first series differs from index"));
                    }
                    for i in 0..decoded.n_runs() {
                        let run = decoded.run(i);
                        for &timestamp in run.ts {
                            row(run.sid, timestamp)?;
                        }
                    }
                }
                if (page_min, page_max) != (header.min_ts, header.max_ts) {
                    return Err(Error::corrupt(
                        "part page bounds differ from decoded samples",
                    ));
                }
                block_min = block_min.min(page_min);
                block_max = block_max.max(page_max);
            }
            if (block_min, block_max) != (block.min_ts, block.max_ts)
                || pages.first().map(|p| p.0.first_sid) != Some(block.first_sid)
                || pages.last().map(|p| p.0.last_sid) != Some(block.last_sid)
            {
                return Err(Error::corrupt(
                    "part index bounds differ from decoded pages",
                ));
            }
            min = min.min(block_min);
            max = max.max(block_max);
        }
        let m = &self.meta;
        if n == 0
            || (n, histograms, starts, runs)
                != (m.n_samples, m.n_histograms, m.n_start_timestamps, m.n_runs)
            || (min, max) != (m.min_ts, m.max_ts)
            || first_sid != Some(m.first_sid)
            || previous.map(|(sid, _)| sid) != Some(m.last_sid)
        {
            return Err(Error::corrupt("part metadata differs from decoded samples"));
        }
        Ok((min, max))
    }
}

fn parse_footer_meta(
    footer: &[u8],
    read: impl FnOnce(u64, usize) -> Result<Vec<u8>>,
    size: u64,
) -> Result<PartMeta> {
    if footer.len() != FOOTER_LEN {
        return Err(Error::corrupt("part too short"));
    }
    if (&footer[16..24] != PART_MAGIC && &footer[16..24] != LEGACY_PART_MAGIC)
        || footer[24..28] != [0; 4]
        || u32::from_le_bytes(footer[28..32].try_into().unwrap()) != crc32c::crc32c(&footer[0..28])
    {
        return Err(Error::corrupt("bad part footer"));
    }
    let off = u64::from_le_bytes(footer[0..8].try_into().unwrap());
    let len = u32::from_le_bytes(footer[8..12].try_into().unwrap()) as usize;
    let crc = u32::from_le_bytes(footer[12..16].try_into().unwrap());
    if off.checked_add(len as u64) != size.checked_sub(FOOTER_LEN as u64) {
        return Err(Error::corrupt("part meta range"));
    }
    let mb = read(off, len)?;
    if crc32c::crc32c(&mb) != crc {
        return Err(Error::corrupt("part meta checksum mismatch"));
    }
    PartMeta::decode(&mb)
}

pub(crate) enum RunValues<'a> {
    Float(&'a [f64]),
    Typed(&'a [StoredValue]),
}

impl RunValues<'_> {
    pub(crate) fn get(&self, i: usize) -> StoredValue {
        match self {
            Self::Float(values) => StoredValue::from(values[i]),
            Self::Typed(values) => values[i].clone(),
        }
    }
}

/// Iterates the runs of a part in series-id order. A series that spans pages yields several
/// consecutive runs with the same id.
pub struct PartCursor<'a, Fl: File> {
    part: &'a Part<Fl>,
    block: usize,
    headers: Vec<(PageHeader, u32)>,
    page: usize,
    run: usize,
    dec: PageDecoder,
    decoded: DecodedPage,
    typed_sid: u64,
    typed_ts: Vec<i64>,
    typed_values: Vec<StoredValue>,
    scratch: Vec<u8>,
    /// Only pages overlapping these bounds are read.
    sid_lo: u64,
    sid_hi: u64,
    ts_lo: i64,
    ts_hi: i64,
}

impl<'a, Fl: File> PartCursor<'a, Fl> {
    pub fn new(part: &'a Part<Fl>) -> Self {
        Self::bounded(part, 0, u64::MAX, i64::MIN, i64::MAX)
    }

    pub fn bounded(part: &'a Part<Fl>, sid_lo: u64, sid_hi: u64, ts_lo: i64, ts_hi: i64) -> Self {
        PartCursor {
            part,
            block: 0,
            headers: Vec::new(),
            page: 0,
            run: 0,
            dec: PageDecoder::new(),
            decoded: DecodedPage::default(),
            typed_sid: 0,
            typed_ts: Vec::new(),
            typed_values: Vec::new(),
            scratch: Vec::new(),
            sid_lo,
            sid_hi,
            ts_lo,
            ts_hi,
        }
    }

    /// Returns the next run as (sid, timestamps, values).
    #[allow(clippy::type_complexity)]
    pub fn next_run(&mut self) -> Result<Option<(u64, &[i64], &[f64])>> {
        match self.next_values()? {
            None => Ok(None),
            Some((sid, ts, RunValues::Float(values))) => Ok(Some((sid, ts, values))),
            Some((_, _, RunValues::Typed(_))) => {
                Err(Error::invalid("typed part requires a typed cursor"))
            }
        }
    }

    #[allow(clippy::type_complexity)]
    pub(crate) fn next_values(&mut self) -> Result<Option<(u64, &[i64], RunValues<'_>)>> {
        loop {
            if self.run == 0 && !self.typed_ts.is_empty() {
                self.run = 1;
                return Ok(Some((
                    self.typed_sid,
                    &self.typed_ts,
                    RunValues::Typed(&self.typed_values),
                )));
            }
            if self.run < self.decoded.n_runs() {
                let i = self.run;
                self.run += 1;
                let r = self.decoded.run(i);
                return Ok(Some((r.sid, r.ts, RunValues::Float(r.vals))));
            }
            let Some((h, crc)) = self.next_page()? else {
                return Ok(None);
            };
            self.run = 0;
            self.decoded.clear();
            self.typed_ts.clear();
            self.typed_values.clear();
            if h.codec == CODEC_TYPED {
                self.read_typed_page(&h, crc)?;
            } else {
                self.part
                    .page(&h, crc, &mut self.dec, &mut self.scratch, &mut self.decoded)?;
            }
        }
    }
    fn next_page(&mut self) -> Result<Option<(PageHeader, u32)>> {
        loop {
            while self.page >= self.headers.len() {
                if self.block >= self.part.meta.index.len() {
                    return Ok(None);
                }
                let e = &self.part.meta.index[self.block];
                let skip = e.last_sid < self.sid_lo
                    || e.first_sid > self.sid_hi
                    || e.max_ts < self.ts_lo
                    || e.min_ts > self.ts_hi;
                self.block += 1;
                self.headers.clear();
                self.page = 0;
                if !skip {
                    self.headers = self.part.index_block(self.block - 1, &mut self.scratch)?;
                }
            }
            let (h, crc) = self.headers[self.page];
            self.page += 1;
            if h.last_sid >= self.sid_lo
                && h.first_sid <= self.sid_hi
                && h.max_ts >= self.ts_lo
                && h.min_ts <= self.ts_hi
            {
                return Ok(Some((h, crc)));
            }
        }
    }

    fn read_typed_page(&mut self, h: &PageHeader, crc: u32) -> Result<()> {
        let has_starts = self.part.typed_page_has_starts(h)?;
        let body = self.part.page_body(h, crc, &mut self.scratch)?;
        visit_typed_page(
            h,
            body,
            |reader| read_sample(reader, has_starts),
            |ts, sample| {
                self.typed_ts.push(ts);
                self.typed_values.push(sample);
            },
        )?;
        self.typed_sid = h.first_sid;
        Ok(())
    }

    /// Scan complete overlapping runs in cursor order. Charge rows before
    /// decoding their timestamps and stop when the caller has all it needs.
    pub(crate) fn scan_presence(
        part: &'a Part<Fl>,
        sid_lo: u64,
        sid_hi: u64,
        range: &RangeInclusive<i64>,
        mut charge: impl FnMut(usize) -> Result<()>,
        mut found: impl FnMut(u64) -> bool,
    ) -> Result<()> {
        let (ts_lo, ts_hi) = (*range.start(), *range.end());
        if part.meta.last_sid < sid_lo
            || part.meta.first_sid > sid_hi
            || part.meta.max_ts < ts_lo
            || part.meta.min_ts > ts_hi
        {
            return Ok(());
        }
        let mut cursor = Self::bounded(part, sid_lo, sid_hi, ts_lo, ts_hi);
        while let Some((h, crc)) = cursor.next_page()? {
            let has_starts = if h.codec == CODEC_TYPED {
                Some(part.typed_page_has_starts(&h)?)
            } else {
                None
            };
            let one_run = h.n_runs == 1;
            if one_run {
                if has_starts.is_none() {
                    h.validate_columnar()?;
                }
                charge(h.n_samples as usize)?;
            }
            let body = part.page_body(&h, crc, &mut cursor.scratch)?;
            // A single-series page's endpoints are real samples. Keep the
            // complete run charge and checksum while skipping its body decoder.
            if one_run
                && h.first_sid == h.last_sid
                && (range.contains(&h.min_ts) || range.contains(&h.max_ts))
            {
                if !found(h.first_sid) {
                    break;
                }
            } else if let Some(has_starts) = has_starts {
                let mut present = false;
                visit_typed_page(
                    &h,
                    body,
                    |reader| Ok((read_sample_timestamp(reader, has_starts)?, ())),
                    |ts, ()| present |= range.contains(&ts),
                )?;
                if present && !found(h.first_sid) {
                    break;
                }
            } else if !cursor.dec.scan_presence(
                &h,
                body,
                range,
                |rows| if one_run { Ok(()) } else { charge(rows) },
                &mut found,
            )? {
                break;
            }
        }
        Ok(())
    }
}

fn visit_typed_page<T>(
    h: &PageHeader,
    body: &[u8],
    mut decode: impl FnMut(&mut Reader<'_>) -> Result<(i64, T)>,
    mut visit: impl FnMut(i64, T),
) -> Result<()> {
    let mut reader = Reader::new(body);
    let mut first = None;
    let mut previous = None;
    for _ in 0..h.n_samples {
        let (ts, sample) = decode(&mut reader)?;
        if previous.is_some_and(|last| last >= ts) {
            return Err(Error::corrupt("unordered typed page timestamps"));
        }
        first.get_or_insert(ts);
        visit(ts, sample);
        previous = Some(ts);
    }
    if !reader.is_empty() || first != Some(h.min_ts) || previous != Some(h.max_ts) {
        return Err(Error::corrupt("invalid typed page bounds"));
    }
    Ok(())
}

/// Merges parts of one day (ordered oldest generation first) into `builder`. For equal
/// (series, timestamp) the sample from the later input wins.
pub fn merge_into<Fl: File, S: PartSink>(
    inputs: &[Arc<Part<Fl>>],
    builder: &mut PartBuilder,
    sink: &mut S,
) -> Result<()> {
    if inputs
        .iter()
        .any(|part| part.meta.version() >= TYPED_FORMAT_VERSION)
    {
        merge_runs::<_, _, StoredValue>(inputs, builder, sink, PartBuilder::add_typed_run)
    } else {
        merge_runs::<_, _, f64>(inputs, builder, sink, PartBuilder::add_run)
    }
}

trait MergeValue: Clone {
    fn append_run(into: &mut Vec<Self>, run: RunValues<'_>) -> Result<()>;
}

impl MergeValue for f64 {
    fn append_run(into: &mut Vec<Self>, run: RunValues<'_>) -> Result<()> {
        match run {
            RunValues::Float(v) => into.extend_from_slice(v),
            RunValues::Typed(_) => return Err(Error::corrupt("typed page in float merge")),
        }
        Ok(())
    }
}

impl MergeValue for StoredValue {
    fn append_run(into: &mut Vec<Self>, run: RunValues<'_>) -> Result<()> {
        match run {
            RunValues::Float(v) => into.extend(v.iter().copied().map(StoredValue::from)),
            RunValues::Typed(v) => into.extend_from_slice(v),
        }
        Ok(())
    }
}

fn merge_runs<Fl: File, S: PartSink, V: MergeValue>(
    inputs: &[Arc<Part<Fl>>],
    builder: &mut PartBuilder,
    sink: &mut S,
    add: impl Fn(&mut PartBuilder, &mut S, u64, &[i64], &[V]) -> Result<()>,
) -> Result<()> {
    struct Pending<V> {
        sid: u64,
        ts: Vec<i64>,
        vals: Vec<V>,
    }
    impl<V: MergeValue> Pending<V> {
        fn extend(&mut self, ts: &[i64], values: RunValues<'_>) -> Result<()> {
            self.ts.extend_from_slice(ts);
            V::append_run(&mut self.vals, values)
        }
    }
    fn fill<Fl: File, V: MergeValue>(
        c: &mut PartCursor<'_, Fl>,
        ahead: &mut Option<Pending<V>>,
    ) -> Result<Option<Pending<V>>> {
        let mut cur = ahead.take();
        while let Some((sid, ts, vals)) = c.next_values()? {
            match &mut cur {
                Some(p) if p.sid == sid => p.extend(ts, vals)?,
                _ => {
                    let mut pending = Pending {
                        sid,
                        ts: Vec::new(),
                        vals: Vec::new(),
                    };
                    pending.extend(ts, vals)?;
                    if cur.is_some() {
                        *ahead = Some(pending);
                        break;
                    }
                    cur = Some(pending);
                }
            }
        }
        Ok(cur)
    }
    let mut cursors: Vec<_> = inputs.iter().map(|p| PartCursor::new(p)).collect();
    let mut lookahead: Vec<Option<Pending<V>>> = (0..cursors.len()).map(|_| None).collect();
    let mut heads = cursors
        .iter_mut()
        .zip(&mut lookahead)
        .map(|(c, ahead)| fill(c, ahead))
        .collect::<Result<Vec<_>>>()?;
    let mut merged = Vec::new();
    let (mut ots, mut ovals) = (Vec::new(), Vec::new());
    while let Some(sid) = heads.iter().filter_map(|h| h.as_ref().map(|p| p.sid)).min() {
        merged.clear();
        let mut sources = 0;
        for (i, h) in heads.iter_mut().enumerate() {
            if h.as_ref().is_some_and(|p| p.sid == sid) {
                let p = h.take().unwrap();
                sources += 1;
                merged.extend(p.ts.into_iter().zip(p.vals).map(|(t, v)| (t, i, v)));
                *h = fill(&mut cursors[i], &mut lookahead[i])?;
            }
        }
        ots.clear();
        ovals.clear();
        if sources > 1 {
            merged.sort_unstable_by(|a, b| (a.0, a.1).cmp(&(b.0, b.1)));
        }
        for (k, (ts, _, value)) in merged.iter().enumerate() {
            if merged.get(k + 1).is_some_and(|next| next.0 == *ts) {
                continue; // a later input has the same timestamp
            }
            ots.push(*ts);
            ovals.push(value.clone());
        }
        add(builder, sink, sid, &ots, &ovals)?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use hourwing_faultfs::RealFile;
    use std::collections::BTreeMap;

    type P = Part<RealFile>;

    fn build(runs: &BTreeMap<u64, Vec<(i64, f64)>>, gen: u64) -> P {
        let mut sink: Vec<u8> = Vec::new();
        let mut b = PartBuilder::new(0, gen, gen, 1);
        for (sid, s) in runs {
            let ts: Vec<i64> = s.iter().map(|x| x.0).collect();
            let v: Vec<f64> = s.iter().map(|x| x.1).collect();
            b.add_run(&mut sink, *sid, &ts, &v).unwrap();
        }
        let (_m, size) = b.finish(&mut sink).unwrap();
        assert_eq!(size as usize, sink.len());
        P::from_mem(sink).unwrap()
    }

    fn read_all(p: &P) -> BTreeMap<u64, Vec<(i64, f64)>> {
        let mut c = PartCursor::new(p);
        let mut out: BTreeMap<u64, Vec<(i64, f64)>> = BTreeMap::new();
        while let Some((sid, ts, vals)) = c.next_run().unwrap() {
            out.entry(sid)
                .or_default()
                .extend(ts.iter().copied().zip(vals.iter().copied()));
        }
        out
    }

    fn gen_runs(seed: u64, n_series: u64, max_len: usize) -> BTreeMap<u64, Vec<(i64, f64)>> {
        let mut x = seed;
        let mut next = || {
            x = x
                .wrapping_mul(6364136223846793005)
                .wrapping_add(1442695040888963407);
            x >> 33
        };
        let mut m = BTreeMap::new();
        for s in 0..n_series {
            let sid = s * 3 + (next() % 3);
            let len = 1 + (next() as usize % max_len);
            let mut t = 1_700_000_000_000 + (next() % 1000) as i64;
            let mut v = Vec::new();
            for _ in 0..len {
                t += 1 + (next() % 30_000) as i64;
                v.push((t, (next() % 100) as f64));
            }
            m.insert(sid, v);
        }
        m
    }

    #[test]
    fn roundtrip_many_pages_and_long_runs() {
        let mut runs = gen_runs(1, 3000, 50);
        // One run longer than a page, and a run right after it.
        runs.insert(
            10_000,
            (0..20_000).map(|i| (i as i64 * 15_000, i as f64)).collect(),
        );
        runs.insert(10_001, vec![(5, 1.5)]);
        let p = build(&runs, 1);
        assert_eq!(read_all(&p), runs);
        let pages: u32 = p.meta.index.iter().map(|e| e.n_pages).sum();
        assert!(pages >= 4, "pages {pages}");
        assert_eq!(
            p.verify().unwrap(),
            runs.values().map(|v| v.len() as u64).sum::<u64>()
        );
    }

    #[test]
    fn many_index_blocks() {
        // 300k one-sample series -> ~147 pages of 2048 runs; force > 256 pages with long runs.
        let runs: BTreeMap<u64, Vec<(i64, f64)>> = (0..600u64)
            .map(|s| {
                (
                    s,
                    (0..5000)
                        .map(|i| (i as i64 * 1000, (s + i) as f64))
                        .collect(),
                )
            })
            .collect();
        let p = build(&runs, 1);
        assert!(
            p.meta.index.len() >= 2,
            "index blocks {}",
            p.meta.index.len()
        );
        assert_eq!(read_all(&p), runs);
    }

    #[test]
    fn bounded_cursor_skips_pages() {
        let runs = gen_runs(2, 50_000, 3);
        let p = build(&runs, 1);
        let mut c = PartCursor::bounded(&p, 30_000, 30_010, i64::MIN, i64::MAX);
        let mut got = BTreeMap::new();
        while let Some((sid, ts, vals)) = c.next_run().unwrap() {
            if (30_000..=30_010).contains(&sid) {
                got.insert(
                    sid,
                    ts.iter()
                        .copied()
                        .zip(vals.iter().copied())
                        .collect::<Vec<_>>(),
                );
            }
        }
        let want: BTreeMap<u64, Vec<(i64, f64)>> = runs
            .range(30_000..=30_010)
            .map(|(k, v)| (*k, v.clone()))
            .collect();
        assert_eq!(got, want);
    }

    #[test]
    fn merge_later_input_wins_ties() {
        let a = gen_runs(3, 500, 20);
        let mut b = gen_runs(4, 500, 20);
        // Overlap: copy some timestamps of a into b with different values.
        for (sid, s) in a.iter().take(100) {
            let e = b.entry(*sid).or_default();
            for &(t, v) in s.iter().take(3) {
                e.push((t, v + 1000.0));
            }
            e.sort_by_key(|x| x.0);
            e.dedup_by_key(|x| x.0);
        }
        let pa = Arc::new(build(&a, 1));
        let pb = Arc::new(build(&b, 2));
        let mut sink: Vec<u8> = Vec::new();
        let mut builder = PartBuilder::new(0, 1, 2, 3);
        merge_into(&[pa, pb], &mut builder, &mut sink).unwrap();
        builder.finish(&mut sink).unwrap();
        let merged = read_all(&P::from_mem(sink).unwrap());
        let mut want: BTreeMap<u64, BTreeMap<i64, f64>> = BTreeMap::new();
        for (sid, s) in a.iter().chain(b.iter()) {
            let e = want.entry(*sid).or_default();
            for &(t, v) in s {
                e.insert(t, v); // b inserted after a, so b wins
            }
        }
        let want: BTreeMap<u64, Vec<(i64, f64)>> = want
            .into_iter()
            .map(|(k, v)| (k, v.into_iter().collect()))
            .collect();
        assert_eq!(merged, want);
    }

    #[test]
    fn corruption_is_detected() {
        let runs = gen_runs(5, 2000, 10);
        let mut sink: Vec<u8> = Vec::new();
        let mut b = PartBuilder::new(0, 1, 1, 1);
        for (sid, s) in &runs {
            let ts: Vec<i64> = s.iter().map(|x| x.0).collect();
            let v: Vec<f64> = s.iter().map(|x| x.1).collect();
            b.add_run(&mut sink, *sid, &ts, &v).unwrap();
        }
        b.finish(&mut sink).unwrap();
        for at in [10usize, sink.len() / 2, sink.len() - 40, sink.len() - 5] {
            let mut bad = sink.clone();
            bad[at] ^= 0x10;
            let ok = P::from_mem(bad).and_then(|p| p.verify());
            assert!(ok.is_err(), "flip at {at} not detected");
        }
    }

    #[test]
    fn part_magic_writes_hwpart01_reads_legacy_cdbpart1_and_rejects_bad_magic() {
        use hourwing_faultfs::{Fs, Open, RealFs};

        let runs = gen_runs(7, 128, 12);
        let mut sink: Vec<u8> = Vec::new();
        let mut b = PartBuilder::new(day_of(1_700_000_000_000), 1, 1, 1);
        for (sid, s) in &runs {
            let ts: Vec<i64> = s.iter().map(|x| x.0).collect();
            let v: Vec<f64> = s.iter().map(|x| x.1).collect();
            b.add_run(&mut sink, *sid, &ts, &v).unwrap();
        }
        let (_meta, size) = b.finish(&mut sink).unwrap();
        let footer_at = sink.len() - FOOTER_LEN;
        assert_eq!(&sink[footer_at + 16..footer_at + 24], b"HWPART01");
        assert_eq!(&sink[footer_at + 16..footer_at + 24], PART_MAGIC);

        let retag_footer = |magic: &[u8; 8]| {
            let mut bytes = sink.clone();
            bytes[footer_at + 16..footer_at + 24].copy_from_slice(magic);
            let crc = crc32c::crc32c(&bytes[footer_at..footer_at + 28]);
            bytes[footer_at + 28..footer_at + 32].copy_from_slice(&crc.to_le_bytes());
            bytes
        };

        let legacy_bytes = retag_footer(LEGACY_PART_MAGIC);
        assert_eq!(&legacy_bytes[footer_at + 16..footer_at + 24], b"CDBPART1");
        let mem_part = P::from_mem(legacy_bytes.clone()).unwrap();
        assert_eq!(read_all(&mem_part), runs);
        assert_eq!(
            mem_part.verify().unwrap(),
            runs.values().map(|v| v.len() as u64).sum::<u64>()
        );

        let td = tempfile::tempdir().unwrap();
        let fs = RealFs::default();
        let path = td.path().join("legacy.cdp");
        std::fs::write(&path, &legacy_bytes).unwrap();
        let file_part =
            Part::open_file(fs.open(&path, Open::READ).unwrap(), 0, Some(size)).unwrap();
        assert_eq!(read_all(&file_part), runs);
        assert_eq!(file_part.verify().unwrap(), mem_part.meta.n_samples);

        for bad_magic in [b"HWPART0\0", b"CDBPART\0", b"HWPART02", b"CDBPART2"] {
            let bad = retag_footer(bad_magic);
            assert!(
                P::from_mem(bad.clone()).is_err(),
                "mem bad magic {bad_magic:?}"
            );
            std::fs::write(&path, &bad).unwrap();
            assert!(
                Part::open_file(fs.open(&path, Open::READ).unwrap(), 0, Some(size)).is_err(),
                "file bad magic {bad_magic:?}"
            );
        }
    }

    #[test]
    fn float_v1_legacy_fixture_upgrades_to_hw_magics_and_preserves_all_samples() {
        use crate::store::{Batch, ExportBudget, Store, StoreConfig};
        use hourwing_faultfs::RealFs;

        type OwnedLabels = Vec<(Vec<u8>, Vec<u8>)>;
        let export_bits = |store: &Store<RealFs>| -> BTreeMap<OwnedLabels, BTreeMap<i64, u64>> {
            let mut out = BTreeMap::new();
            let mut budget = ExportBudget::new(u64::MAX, usize::MAX);
            store
                .export_bounded(&[], i64::MIN, i64::MAX, &mut budget, |series, ts, vals| {
                    let mut labels = Vec::new();
                    series.labels(&mut labels);
                    let owned: OwnedLabels = labels
                        .into_iter()
                        .map(|(k, v)| (k.to_vec(), v.to_vec()))
                        .collect();
                    let samples = ts
                        .iter()
                        .copied()
                        .zip(vals.iter().map(|v| v.to_bits()))
                        .collect();
                    assert!(out.insert(owned, samples).is_none());
                    Ok(())
                })
                .unwrap();
            out
        };

        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path();
        std::fs::create_dir(root.join("data")).unwrap();
        std::fs::create_dir(root.join("wal")).unwrap();
        let write_fixture =
            |rel: &str, bytes: &[u8]| std::fs::write(root.join(rel), bytes).unwrap();
        write_fixture(
            "MANIFEST",
            include_bytes!("../tests/fixtures/float-v1/MANIFEST"),
        );
        write_fixture(
            "data/cat-0000000000000001.cdc",
            include_bytes!("../tests/fixtures/float-v1/data/cat-0000000000000001.cdc"),
        );
        write_fixture(
            "data/part-0000000000000000.cdp",
            include_bytes!("../tests/fixtures/float-v1/data/part-0000000000000000.cdp"),
        );
        write_fixture(
            "wal/0000000000000001.wal",
            include_bytes!("../tests/fixtures/float-v1/wal/0000000000000001.wal"),
        );

        // Confirm the untouched fixture starts on legacy CDB* disk magics.
        assert_eq!(
            &std::fs::read(root.join("MANIFEST")).unwrap()[..8],
            crate::manifest::LEGACY_MAGIC
        );
        let cat0 = std::fs::read(root.join("data/cat-0000000000000001.cdc")).unwrap();
        assert_eq!(&cat0[..8], crate::catalog::LEGACY_MAGIC);
        assert_eq!(
            &cat0[cat0.len() - 16..cat0.len() - 8],
            crate::catalog::LEGACY_FOOTER_MAGIC
        );
        let part0 = std::fs::read(root.join("data/part-0000000000000000.cdp")).unwrap();
        assert_eq!(&part0[part0.len() - 16..part0.len() - 8], LEGACY_PART_MAGIC);
        assert_eq!(
            &std::fs::read(root.join("wal/0000000000000001.wal")).unwrap()[..8],
            crate::wal::LEGACY_MAGIC
        );

        let cfg = || StoreConfig {
            background: false,
            ..Default::default()
        };
        let store = Store::open(RealFs::default(), root, cfg()).unwrap();
        let initial = export_bits(&store);
        assert_eq!(initial.len(), 1);
        let (pilot_labels, pilot_rows) = initial.iter().next().unwrap();
        let pilot_labels = pilot_labels.clone();
        let t = 1_795_488_000_000_i64;
        assert_eq!(
            *pilot_rows,
            BTreeMap::from([
                (t, (-0.0_f64).to_bits()),
                (t + 1000, 1.0000000000000002_f64.to_bits()),
            ])
        );

        let upgraded_labels: OwnedLabels = vec![
            (b"__name__".to_vec(), b"hourwing_upgraded_metric".to_vec()),
            (b"env".to_vec(), b"prod".to_vec()),
        ];
        let mut batch = Batch::default();
        let pilot_refs: Vec<(&[u8], &[u8])> = pilot_labels
            .iter()
            .map(|(k, v)| (k.as_slice(), v.as_slice()))
            .collect();
        let upgraded_refs: Vec<(&[u8], &[u8])> = upgraded_labels
            .iter()
            .map(|(k, v)| (k.as_slice(), v.as_slice()))
            .collect();
        batch.push_series(pilot_refs, [(t + 2000, 42.5)]);
        batch.push_series(upgraded_refs.clone(), [(t + 3000, 7.25)]);
        let lsn = store.ingest(&mut batch).unwrap().unwrap();
        store.wait_durable(lsn).unwrap();
        assert!(store.checkpoint().unwrap());

        // Also leave one durable sample in the new HWWAL001 segment before reopen.
        batch.clear();
        batch.push_series(upgraded_refs, [(t + 4000, 99.0)]);
        let wal_lsn = store.ingest(&mut batch).unwrap().unwrap();
        store.wait_durable(wal_lsn).unwrap();
        drop(store);

        // Verify newly emitted manifest, catalog, part, and WAL segment all use HW* magics.
        assert_eq!(
            &std::fs::read(root.join("MANIFEST")).unwrap()[..8],
            crate::manifest::MAGIC
        );
        let mut saw_new_cat = false;
        let mut saw_new_part = false;
        for entry in std::fs::read_dir(root.join("data")).unwrap() {
            let path = entry.unwrap().path();
            let name = path.file_name().unwrap().to_str().unwrap();
            let bytes = std::fs::read(&path).unwrap();
            if name == "cat-0000000000000001.cdc" {
                assert_eq!(&bytes[..8], crate::catalog::LEGACY_MAGIC);
            } else if name.starts_with("cat-") {
                saw_new_cat = true;
                assert_eq!(&bytes[..8], crate::catalog::MAGIC);
                assert_eq!(
                    &bytes[bytes.len() - 16..bytes.len() - 8],
                    crate::catalog::FOOTER_MAGIC
                );
            } else if name == "part-0000000000000000.cdp" {
                assert_eq!(&bytes[bytes.len() - 16..bytes.len() - 8], LEGACY_PART_MAGIC);
            } else if name.starts_with("part-") {
                saw_new_part = true;
                assert_eq!(&bytes[bytes.len() - 16..bytes.len() - 8], PART_MAGIC);
            }
        }
        assert!(saw_new_cat, "checkpoint must write a new HWCAT001 catalog");
        assert!(saw_new_part, "checkpoint must write a new HWPART01 part");

        let mut wal_segs: Vec<_> = std::fs::read_dir(root.join("wal"))
            .unwrap()
            .map(|e| e.unwrap().path())
            .collect();
        wal_segs.sort();
        assert!(!wal_segs.is_empty());
        assert_eq!(
            &std::fs::read(wal_segs.last().unwrap()).unwrap()[..8],
            crate::wal::MAGIC
        );

        let expected = BTreeMap::from([
            (
                pilot_labels,
                BTreeMap::from([
                    (t, (-0.0_f64).to_bits()),
                    (t + 1000, 1.0000000000000002_f64.to_bits()),
                    (t + 2000, 42.5_f64.to_bits()),
                ]),
            ),
            (
                upgraded_labels,
                BTreeMap::from([
                    (t + 3000, 7.25_f64.to_bits()),
                    (t + 4000, 99.0_f64.to_bits()),
                ]),
            ),
        ]);

        // Reopen across mixed CDB* + HW* files and HWWAL001 WAL suffix, then compact to HWPART01.
        let store = Store::open(RealFs::default(), root, cfg()).unwrap();
        assert_eq!(export_bits(&store), expected);
        assert!(store.checkpoint().unwrap());
        assert!(store.merge(true).unwrap() >= 1);
        store.close().unwrap();
        drop(store);

        for entry in std::fs::read_dir(root.join("data")).unwrap() {
            let path = entry.unwrap().path();
            if path.extension().and_then(|s| s.to_str()) == Some("cdp") {
                let bytes = std::fs::read(&path).unwrap();
                assert_eq!(&bytes[bytes.len() - 16..bytes.len() - 8], PART_MAGIC);
            }
        }
        let reopened = Store::open(RealFs::default(), root, cfg()).unwrap();
        assert_eq!(export_bits(&reopened), expected);
    }
}
