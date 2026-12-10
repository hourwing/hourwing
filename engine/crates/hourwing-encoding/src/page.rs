//! Columnar multi-series pages.
//!
//! A page holds runs for strictly increasing series ids; each run is the samples of one series
//! with strictly increasing timestamps. Three byte streams are built (run metadata, timestamps,
//! values), concatenated after a small length prefix, and the whole body is zstd-compressed when
//! that saves at least 10%.
//!
//! Run metadata per run: `sid delta (uvarint)`, `count (uvarint)`, `modes (u8)`, and for decimal
//! value modes `exponent (varint)`. `modes = ts_mode | (val_mode << 3)`.
//! Timestamps per run: [`ints::encode_run`] with base = first timestamp of the previous run
//! (page `min_ts` for the first run), or nothing for [`ints::MODE_SAME_PREV`].
//! Values per run: decimal mantissas via [`ints::encode_run`] (base 0) or XOR floats.

use crate::varint::{put_uvarint, put_varint, Reader};
use crate::{decimal, ints, xor, DecodeError};
use std::ops::RangeInclusive;

pub const CODEC_RAW: u8 = 0;
pub const CODEC_ZSTD: u8 = 1;

const VAL_XOR: u8 = 7;
/// Mantissas above this size make the encoder also try XOR and keep the smaller encoding.
const WIDE_MANTISSA: u64 = 1 << 32;

/// Hard limits that make decoding of corrupt input bounded.
pub const MAX_PAGE_SAMPLES: usize = 1 << 16;
pub const MAX_PAGE_RUNS: usize = 1 << 16;

/// One series' samples inside a page.
#[derive(Clone, Copy, Debug)]
pub struct RunRef<'a> {
    pub sid: u64,
    pub ts: &'a [i64],
    pub vals: &'a [f64],
}

/// Describes an encoded page; stored in the part index.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Default)]
pub struct PageHeader {
    pub first_sid: u64,
    pub last_sid: u64,
    pub min_ts: i64,
    pub max_ts: i64,
    pub n_runs: u32,
    pub n_samples: u32,
    pub offset: u64,
    pub len: u32,
    pub codec: u8,
}

impl PageHeader {
    /// Validate counts and codec for a columnar page.
    pub fn validate_columnar(&self) -> Result<(), DecodeError> {
        let (runs, samples) = (self.n_runs as usize, self.n_samples as usize);
        if runs == 0 || runs > MAX_PAGE_RUNS || samples > MAX_PAGE_SAMPLES || samples < runs {
            return Err(DecodeError::new("bad page counts"));
        }
        if !matches!(self.codec, CODEC_RAW | CODEC_ZSTD) {
            return Err(DecodeError::new("unknown page codec"));
        }
        Ok(())
    }

    pub fn encode(&self, out: &mut Vec<u8>, prev: &PageHeader) {
        put_varint(out, self.first_sid.wrapping_sub(prev.last_sid) as i64);
        put_uvarint(out, self.last_sid - self.first_sid);
        put_varint(out, self.min_ts.wrapping_sub(prev.min_ts));
        put_uvarint(out, self.max_ts.wrapping_sub(self.min_ts) as u64);
        put_uvarint(out, u64::from(self.n_runs));
        put_uvarint(out, u64::from(self.n_samples));
        put_varint(
            out,
            self.offset.wrapping_sub(prev.offset + u64::from(prev.len)) as i64,
        );
        put_uvarint(out, u64::from(self.len));
        out.push(self.codec);
    }

    pub fn decode(r: &mut Reader<'_>, prev: &PageHeader) -> Result<PageHeader, DecodeError> {
        let first_sid = prev.last_sid.wrapping_add(r.varint()? as u64);
        let last_sid = first_sid
            .checked_add(r.uvarint()?)
            .ok_or(DecodeError::new("sid overflow"))?;
        let min_ts = prev.min_ts.wrapping_add(r.varint()?);
        let max_ts = min_ts.wrapping_add(r.uvarint()? as i64);
        let n_runs = u32::try_from(r.uvarint()?).map_err(|_| DecodeError::new("n_runs"))?;
        let n_samples = u32::try_from(r.uvarint()?).map_err(|_| DecodeError::new("n_samples"))?;
        let offset = (prev.offset + u64::from(prev.len)).wrapping_add(r.varint()? as u64);
        let len = u32::try_from(r.uvarint()?).map_err(|_| DecodeError::new("len"))?;
        let codec = r.u8()?;
        Ok(PageHeader {
            first_sid,
            last_sid,
            min_ts,
            max_ts,
            n_runs,
            n_samples,
            offset,
            len,
            codec,
        })
    }
}

/// Reusable page encoder.
pub struct PageEncoder {
    meta: Vec<u8>,
    ts: Vec<u8>,
    vals: Vec<u8>,
    body: Vec<u8>,
    mant: Vec<i64>,
    exps: Vec<i16>,
    xor_tmp: Vec<u8>,
    zstd_level: i32,
    zctx: zstd::bulk::Compressor<'static>,
}

impl PageEncoder {
    pub fn new(zstd_level: i32) -> Self {
        PageEncoder {
            meta: Vec::new(),
            ts: Vec::new(),
            vals: Vec::new(),
            body: Vec::new(),
            mant: Vec::new(),
            exps: Vec::new(),
            xor_tmp: Vec::new(),
            zstd_level,
            zctx: zstd::bulk::Compressor::new(zstd_level).expect("zstd compressor"),
        }
    }

    pub fn set_level(&mut self, level: i32) {
        if level != self.zstd_level {
            self.zstd_level = level;
            self.zctx = zstd::bulk::Compressor::new(level).expect("zstd compressor");
        }
    }

    /// Encodes `runs` and appends the page body to `out`. `runs` must be non-empty, sorted by
    /// strictly increasing sid, each run non-empty with strictly increasing timestamps.
    /// Returns the header with `offset` set to the position in `out` where the body starts.
    pub fn encode(&mut self, runs: &[RunRef<'_>], out: &mut Vec<u8>) -> PageHeader {
        assert!(!runs.is_empty(), "empty page");
        self.meta.clear();
        self.ts.clear();
        self.vals.clear();
        let mut min_ts = i64::MAX;
        let mut max_ts = i64::MIN;
        let mut n_samples = 0usize;
        for r in runs {
            assert!(!r.ts.is_empty() && r.ts.len() == r.vals.len(), "bad run");
            min_ts = min_ts.min(r.ts[0]);
            max_ts = max_ts.max(*r.ts.last().unwrap());
            n_samples += r.ts.len();
        }
        assert!(n_samples <= MAX_PAGE_SAMPLES && runs.len() <= MAX_PAGE_RUNS);
        let first_sid = runs[0].sid;
        let mut prev_sid = first_sid;
        let mut prev_ts: &[i64] = &[];
        let mut ts_base = min_ts;
        for (i, r) in runs.iter().enumerate() {
            debug_assert!(i == 0 || r.sid > prev_sid, "sids must increase");
            debug_assert!(
                r.ts.windows(2).all(|w| w[0] < w[1]),
                "timestamps must increase"
            );
            put_uvarint(&mut self.meta, r.sid - prev_sid);
            prev_sid = r.sid;
            put_uvarint(&mut self.meta, r.ts.len() as u64);

            let ts_mode = if r.ts == prev_ts {
                ints::MODE_SAME_PREV
            } else {
                ints::encode_run(r.ts, ts_base, &mut self.ts)
            };
            ts_base = r.ts[0];
            prev_ts = r.ts;

            let start = self.vals.len();
            match self.decimal_run(r.vals) {
                Some(exp) => {
                    let vm = ints::encode_run(&self.mant, 0, &mut self.vals);
                    let wide = self.mant.iter().any(|m| m.unsigned_abs() > WIDE_MANTISSA);
                    let mut use_xor = false;
                    if wide {
                        // Long mantissas (e.g. 0.3333333333333333) can be larger than XOR.
                        self.xor_tmp.clear();
                        xor::encode(r.vals, &mut self.xor_tmp);
                        use_xor = self.xor_tmp.len() < self.vals.len() - start;
                    }
                    if use_xor {
                        self.vals.truncate(start);
                        self.vals.extend_from_slice(&self.xor_tmp);
                        self.meta.push(ts_mode | (VAL_XOR << 3));
                    } else {
                        self.meta.push(ts_mode | (vm << 3));
                        put_varint(&mut self.meta, i64::from(exp));
                    }
                }
                None => {
                    xor::encode(r.vals, &mut self.vals);
                    self.meta.push(ts_mode | (VAL_XOR << 3));
                }
            }
        }

        self.body.clear();
        put_uvarint(&mut self.body, self.meta.len() as u64);
        put_uvarint(&mut self.body, self.ts.len() as u64);
        put_uvarint(&mut self.body, self.vals.len() as u64);
        self.body.extend_from_slice(&self.meta);
        self.body.extend_from_slice(&self.ts);
        self.body.extend_from_slice(&self.vals);

        let offset = out.len();
        let mut codec = CODEC_RAW;
        if self.body.len() >= 64 {
            let compressed = self.zctx.compress(&self.body).expect("zstd compress");
            if (compressed.len() as f64) < 0.9 * self.body.len() as f64 {
                out.extend_from_slice(&compressed);
                codec = CODEC_ZSTD;
            }
        }
        if codec == CODEC_RAW {
            out.extend_from_slice(&self.body);
        }
        PageHeader {
            first_sid,
            last_sid: prev_sid,
            min_ts,
            max_ts,
            n_runs: runs.len() as u32,
            n_samples: n_samples as u32,
            offset: offset as u64,
            len: (out.len() - offset) as u32,
            codec,
        }
    }

    /// Fills `self.mant` with exact mantissas at a common exponent, or returns None.
    fn decimal_run(&mut self, vals: &[f64]) -> Option<i16> {
        self.exps.clear();
        self.mant.clear();
        let mut min_e = i16::MAX;
        for &v in vals {
            let (m, e) = decimal::to_decimal(v)?;
            self.mant.push(m);
            self.exps.push(e);
            min_e = min_e.min(e);
        }
        for (m, &e) in self.mant.iter_mut().zip(&self.exps) {
            if e != min_e {
                *m = decimal::rescale(*m, e, min_e)?;
            }
        }
        // Verify bit-exactness (cheap compared to zstd; guards against any conversion bug).
        for (&m, &v) in self.mant.iter().zip(vals) {
            if decimal::decode(m, min_e).to_bits() != v.to_bits() {
                return None;
            }
        }
        Some(min_e)
    }
}

/// A fully decoded page.
#[derive(Default, Debug, Clone)]
pub struct DecodedPage {
    pub sids: Vec<u64>,
    /// `starts[i]..starts[i+1]` indexes `ts`/`vals` for run `i`; `starts.len() == sids.len()+1`.
    pub starts: Vec<u32>,
    pub ts: Vec<i64>,
    pub vals: Vec<f64>,
}

impl DecodedPage {
    pub fn clear(&mut self) {
        self.sids.clear();
        self.starts.clear();
        self.ts.clear();
        self.vals.clear();
    }

    pub fn n_runs(&self) -> usize {
        self.sids.len()
    }

    pub fn run(&self, i: usize) -> RunRef<'_> {
        let (a, b) = (self.starts[i] as usize, self.starts[i + 1] as usize);
        RunRef {
            sid: self.sids[i],
            ts: &self.ts[a..b],
            vals: &self.vals[a..b],
        }
    }
}

struct PageColumns<'a> {
    meta: Reader<'a>,
    times: Reader<'a>,
    values: Reader<'a>,
}

struct RunHeader {
    sid: u64,
    count: usize,
    ts_mode: u8,
    val_mode: u8,
    exponent: i16,
}

impl<'a> PageColumns<'a> {
    fn open(
        h: &PageHeader,
        body: &'a [u8],
        buf: &'a mut Vec<u8>,
        dctx: &mut zstd::bulk::Decompressor<'_>,
    ) -> Result<Self, DecodeError> {
        h.validate_columnar()?;
        let raw = if h.codec == CODEC_ZSTD {
            // At most 20 bytes per sample, 41 per run, and a short prefix.
            let cap = h.n_samples as usize * 20 + h.n_runs as usize * 41 + 64;
            buf.clear();
            buf.reserve(cap);
            dctx.decompress_to_buffer(body, buf)
                .map_err(|_| DecodeError::new("zstd decompress failed"))?;
            buf.as_slice()
        } else {
            body
        };
        let mut r = Reader::new(raw);
        let ml = r.uvarint()? as usize;
        let tl = r.uvarint()? as usize;
        let vl = r.uvarint()? as usize;
        let meta = Reader::new(r.bytes(ml)?);
        let times = Reader::new(r.bytes(tl)?);
        let values = Reader::new(r.bytes(vl)?);
        if !r.is_empty() {
            return Err(DecodeError::new("trailing page bytes"));
        }
        Ok(Self {
            meta,
            times,
            values,
        })
    }

    fn run(
        &mut self,
        previous_sid: u64,
        previous_count: usize,
        remaining: usize,
    ) -> Result<RunHeader, DecodeError> {
        let delta = self.meta.uvarint()?;
        if previous_count != 0 && delta == 0 {
            return Err(DecodeError::new("non-increasing sid"));
        }
        let sid = previous_sid
            .checked_add(delta)
            .ok_or(DecodeError::new("sid overflow"))?;
        let count = self.meta.uvarint()? as usize;
        if count == 0 || count > remaining {
            return Err(DecodeError::new("bad run count"));
        }
        let modes = self.meta.u8()?;
        let ts_mode = modes & 7;
        let val_mode = modes >> 3;
        if ts_mode > ints::MODE_SAME_PREV || (val_mode > ints::MODE_DOD && val_mode != VAL_XOR) {
            return Err(DecodeError::new("bad int mode"));
        }
        if ts_mode == ints::MODE_SAME_PREV && count != previous_count {
            return Err(DecodeError::new("bad same-prev run"));
        }
        let mut exponent = 0;
        if val_mode != VAL_XOR {
            let e = self.meta.varint()?;
            let max = i64::from(decimal::MAX_EXP);
            if !(-max..=max).contains(&e) {
                return Err(DecodeError::new("bad decimal exponent"));
            }
            exponent = e as i16;
        }
        Ok(RunHeader {
            sid,
            count,
            ts_mode,
            val_mode,
            exponent,
        })
    }

    fn finish(
        &self,
        h: &PageHeader,
        sid: u64,
        remaining: usize,
        read_times: bool,
        read_values: bool,
    ) -> Result<(), DecodeError> {
        if remaining != 0
            || sid != h.last_sid
            || !self.meta.is_empty()
            || (read_times && !self.times.is_empty())
            || (read_values && !self.values.is_empty())
        {
            return Err(DecodeError::new("page totals mismatch"));
        }
        Ok(())
    }
}

/// Reusable page decoder.
pub struct PageDecoder {
    buf: Vec<u8>,
    mant: Vec<i64>,
    timestamps: Vec<i64>,
    dctx: zstd::bulk::Decompressor<'static>,
}

impl Default for PageDecoder {
    fn default() -> Self {
        Self::new()
    }
}

impl PageDecoder {
    pub fn new() -> Self {
        PageDecoder {
            buf: Vec::new(),
            mant: Vec::new(),
            timestamps: Vec::new(),
            dctx: zstd::bulk::Decompressor::new().expect("zstd decompressor"),
        }
    }

    /// Decodes a page body described by `h` into `out` (cleared first).
    pub fn decode(
        &mut self,
        h: &PageHeader,
        body: &[u8],
        out: &mut DecodedPage,
    ) -> Result<(), DecodeError> {
        out.clear();
        let mut columns = PageColumns::open(h, body, &mut self.buf, &mut self.dctx)?;
        let n_runs = h.n_runs as usize;
        let n_samples = h.n_samples as usize;
        out.sids.reserve(n_runs);
        out.starts.reserve(n_runs + 1);
        out.ts.reserve(n_samples);
        out.vals.reserve(n_samples);
        out.starts.push(0);
        let mut sid = h.first_sid;
        let mut ts_base = h.min_ts;
        let mut prev_start = 0;
        let mut prev_len = 0;
        for _ in 0..n_runs {
            let run = columns.run(sid, prev_len, n_samples - out.ts.len())?;
            sid = run.sid;
            let start = out.ts.len();
            if run.ts_mode == ints::MODE_SAME_PREV {
                out.ts.extend_from_within(prev_start..prev_start + prev_len);
            } else {
                ints::decode_run(
                    &mut columns.times,
                    run.ts_mode,
                    run.count,
                    ts_base,
                    &mut out.ts,
                )?;
                if out.ts.len() - start != run.count {
                    return Err(DecodeError::new("bad timestamp count"));
                }
            }
            ts_base = out.ts[start];
            if run.val_mode == VAL_XOR {
                xor::decode(&mut columns.values, run.count, &mut out.vals)?;
            } else {
                self.mant.clear();
                ints::decode_run(
                    &mut columns.values,
                    run.val_mode,
                    run.count,
                    0,
                    &mut self.mant,
                )?;
                out.vals
                    .extend(self.mant.iter().map(|&m| decimal::decode(m, run.exponent)));
            }
            out.sids.push(sid);
            out.starts.push(out.ts.len() as u32);
            prev_start = start;
            prev_len = run.count;
        }
        columns.finish(h, sid, n_samples - out.ts.len(), true, true)
    }

    /// Charge each visited run before decoding its timestamps, and call
    /// `found` for runs with a timestamp in range. A false callback stops the
    /// scan before visiting another run. Sample values remain encoded.
    pub fn scan_presence<E: From<DecodeError>>(
        &mut self,
        h: &PageHeader,
        body: &[u8],
        range: &RangeInclusive<i64>,
        mut charge: impl FnMut(usize) -> Result<(), E>,
        mut found: impl FnMut(u64) -> bool,
    ) -> Result<bool, E> {
        let mut columns = PageColumns::open(h, body, &mut self.buf, &mut self.dctx)?;
        let covered = range.contains(&h.min_ts) && range.contains(&h.max_ts);
        let mut sid = h.first_sid;
        let mut ts_base = h.min_ts;
        let mut remaining = h.n_samples as usize;
        let mut prev_len = 0;
        for _ in 0..h.n_runs {
            let run = columns.run(sid, prev_len, remaining)?;
            charge(run.count)?;
            if !covered && run.ts_mode != ints::MODE_SAME_PREV {
                self.timestamps.clear();
                ints::decode_run(
                    &mut columns.times,
                    run.ts_mode,
                    run.count,
                    ts_base,
                    &mut self.timestamps,
                )?;
                if self.timestamps.len() != run.count {
                    return Err(DecodeError::new("bad timestamp count").into());
                }
                ts_base = self.timestamps[0];
            }
            if (covered || timestamps_overlap(&self.timestamps, range)) && !found(run.sid) {
                return Ok(false);
            }
            sid = run.sid;
            prev_len = run.count;
            remaining -= run.count;
        }
        columns.finish(h, sid, remaining, !covered, false)?;
        Ok(true)
    }
}

fn timestamps_overlap(timestamps: &[i64], range: &RangeInclusive<i64>) -> bool {
    let first = timestamps[0];
    let last = *timestamps.last().unwrap();
    range.contains(&first)
        || range.contains(&last)
        || (first < *range.start()
            && last > *range.end()
            && timestamps
                .get(timestamps.partition_point(|ts| ts < range.start()))
                .is_some_and(|ts| range.contains(ts)))
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;

    fn roundtrip(runs: &[(u64, Vec<i64>, Vec<f64>)], level: i32) -> usize {
        let refs: Vec<RunRef<'_>> = runs
            .iter()
            .map(|(s, t, v)| RunRef {
                sid: *s,
                ts: t,
                vals: v,
            })
            .collect();
        let mut enc = PageEncoder::new(level);
        let mut out = vec![0xAA; 3];
        let h = enc.encode(&refs, &mut out);
        assert_eq!(h.offset, 3);
        let body = &out[h.offset as usize..(h.offset + h.len as u64) as usize];
        let mut dec = PageDecoder::new();
        let mut p = DecodedPage::default();
        dec.decode(&h, body, &mut p).unwrap();
        assert_eq!(p.n_runs(), runs.len());
        for (i, (s, t, v)) in runs.iter().enumerate() {
            let r = p.run(i);
            assert_eq!(r.sid, *s);
            assert_eq!(r.ts, &t[..]);
            let a: Vec<u64> = r.vals.iter().map(|x| x.to_bits()).collect();
            let b: Vec<u64> = v.iter().map(|x| x.to_bits()).collect();
            assert_eq!(a, b);
        }
        // Header round-trip.
        let prev = PageHeader {
            last_sid: 1,
            min_ts: -5,
            offset: 0,
            len: 1,
            ..Default::default()
        };
        let mut hb = Vec::new();
        h.encode(&mut hb, &prev);
        let h2 = PageHeader::decode(&mut Reader::new(&hb), &prev).unwrap();
        assert_eq!(h, h2);
        // Corrupting any byte must not panic.
        for i in 0..body.len().min(64) {
            let mut bad = body.to_vec();
            bad[i] ^= 0x5A;
            let _ = dec.decode(&h, &bad, &mut p);
        }
        h.len as usize
    }

    #[test]
    fn presence_matches_full_decoder_for_raw_and_compressed_same_prev_runs() {
        let times = [[-96, -7, 0, 192], [-86, -6, 7, 200]];
        let vals = [1.0, -0.0, 2.0, f64::NAN];
        let runs: Vec<_> = (0..64)
            .map(|sid| RunRef {
                sid,
                // Pairs of runs repeat the preceding timestamps (SAME_PREV).
                ts: &times[(sid as usize / 2) % times.len()],
                vals: &vals,
            })
            .collect();
        let mut compressed = Vec::new();
        let header = PageEncoder::new(1).encode(&runs, &mut compressed);
        assert_eq!(header.codec, CODEC_ZSTD);
        let raw = zstd::bulk::decompress(&compressed, 16 * 1024).unwrap();
        let raw_header = PageHeader {
            codec: CODEC_RAW,
            len: raw.len() as u32,
            ..header
        };
        let mut decoder = PageDecoder::new();
        let mut full = DecodedPage::default();
        for (header, body) in [
            (&header, compressed.as_slice()),
            (&raw_header, raw.as_slice()),
        ] {
            decoder.decode(header, body, &mut full).unwrap();
            for range in [
                -96..=-96,
                -90..=-86,
                -7..=-6,
                -5..=-1,
                0..=0,
                7..=7,
                192..=192,
                200..=200,
                -96..=200,
            ] {
                let expected: Vec<_> = (0..full.n_runs())
                    .filter_map(|i| {
                        let run = full.run(i);
                        run.ts.iter().any(|t| range.contains(t)).then_some(run.sid)
                    })
                    .collect();
                let mut found = Vec::new();
                let mut charged = 0;
                assert!(decoder
                    .scan_presence::<DecodeError>(
                        header,
                        body,
                        &range,
                        |rows| {
                            charged += rows;
                            Ok(())
                        },
                        |sid| {
                            found.push(sid);
                            true
                        }
                    )
                    .unwrap());
                assert_eq!(found, expected, "{range:?}");
                assert_eq!(charged, full.ts.len());
            }
            let mut charged = 0;
            assert!(!decoder
                .scan_presence::<DecodeError>(
                    header,
                    body,
                    &(-96..=-96),
                    |rows| {
                        charged += rows;
                        assert_eq!(charged, 4, "must stop after the first run");
                        Ok(())
                    },
                    |sid| {
                        assert_eq!(sid, 0);
                        false
                    }
                )
                .unwrap());
        }
    }

    #[test]
    fn mixed_page() {
        let ts: Vec<i64> = (0..120).map(|i| 1_700_000_000_000 + i * 15_000).collect();
        let runs = vec![
            (10, ts.clone(), (0..120).map(|i| (i % 7) as f64).collect()),
            (
                11,
                ts.clone(),
                (0..120).map(|i| (i * 13) as f64 * 0.25).collect(),
            ),
            (13, ts.clone(), vec![1.0; 120]),
            (
                14,
                ts.clone(),
                (0..120).map(|i| (i as f64).sqrt()).collect(),
            ),
            (15, vec![5, 6, 9], vec![f64::NAN, f64::INFINITY, -0.0]),
            (
                1 << 40,
                vec![i64::MIN, 0, i64::MAX],
                vec![1e300, -1e-300, f64::from_bits(0x7ff8_0000_0000_0002)],
            ),
        ];
        roundtrip(&runs, 1);
        roundtrip(&runs, 3);
    }

    #[test]
    fn single_samples() {
        let runs: Vec<_> = (0..2000u64)
            .map(|i| (i * 3 + 7, vec![1_700_000_000_000], vec![(i % 100) as f64]))
            .collect();
        let bytes = roundtrip(&runs, 1);
        assert!(
            bytes < 2000 * 4,
            "one-sample runs should cost < 4 bytes each, got {bytes}"
        );
    }

    fn arb_runs() -> impl Strategy<Value = Vec<(u64, Vec<i64>, Vec<f64>)>> {
        proptest::collection::vec(
            (
                1u64..1000,
                proptest::collection::btree_set(any::<i64>(), 1..40),
                any::<bool>(),
                any::<u64>(),
            ),
            1..30,
        )
        .prop_map(|v| {
            let mut sid = 0u64;
            v.into_iter()
                .map(|(d, ts, decimalish, seed)| {
                    sid += d;
                    let ts: Vec<i64> = ts.into_iter().collect();
                    let mut x = seed;
                    let vals = ts
                        .iter()
                        .map(|_| {
                            x = x
                                .wrapping_mul(6364136223846793005)
                                .wrapping_add(1442695040888963407);
                            if decimalish {
                                ((x >> 40) % 10_000) as f64 / 100.0
                            } else {
                                f64::from_bits(x)
                            }
                        })
                        .collect();
                    (sid, ts, vals)
                })
                .collect()
        })
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(200))]
        #[test]
        fn prop_roundtrip(runs in arb_runs()) {
            roundtrip(&runs, 1);
        }
    }

    #[test]
    fn p1_common_exponent_and_raw_fallback_keep_bits() {
        let mut encoder = PageEncoder::new(1);
        let decimal = [10.0, 0.5];
        assert_eq!(
            encoder.decimal_run(&decimal),
            Some(-1),
            "lossless common exponent"
        );
        let fallback = [-0.0, f64::from_bits(0x7ff8_0000_0000_0042)];
        assert_eq!(encoder.decimal_run(&fallback), None);
        let ts = [10, 20];
        let runs = [
            RunRef {
                sid: 1,
                ts: &ts,
                vals: &decimal,
            },
            RunRef {
                sid: 2,
                ts: &ts,
                vals: &fallback,
            },
        ];
        let mut data = Vec::new();
        let header = encoder.encode(&runs, &mut data);
        let mut page = DecodedPage::default();
        PageDecoder::new()
            .decode(&header, &data, &mut page)
            .unwrap();
        assert_eq!(
            page.vals.iter().map(|v| v.to_bits()).collect::<Vec<_>>(),
            decimal
                .into_iter()
                .chain(fallback)
                .map(f64::to_bits)
                .collect::<Vec<_>>()
        );
    }
}
