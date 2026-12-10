//! Catalog segments: durable series definitions (series id + canonical labels).
//!
//! ```text
//! file   = magic "HWCAT001" | block* | footer   (legacy pair "CDBCAT01" / "CDBCATF1" on read)
//! block  = raw_len u32 | z_len u32 | crc32c(z) u32 | z = zstd(n uvarint | n x (id uvarint, labels))
//! footer = n_series u64 | n_blocks u64 | magic "HWCATF01" | reserved u32 0 | crc32c(prev 28) u32
//! ```

use crate::error::{Error, Result};
use crate::labels::{decode, encode_borrowed, Label};
use crate::part::{FileSink, PartSink};
use hourwing_encoding::varint::{put_uvarint, Reader};
use hourwing_faultfs::{read_exact_at, File};

pub const MAGIC: &[u8; 8] = b"HWCAT001";
pub const FOOTER_MAGIC: &[u8; 8] = b"HWCATF01";
pub const LEGACY_MAGIC: &[u8; 8] = b"CDBCAT01";
pub const LEGACY_FOOTER_MAGIC: &[u8; 8] = b"CDBCATF1";
const FOOTER_LEN: usize = 32;
const BLOCK_SERIES: usize = 4096;
/// A block is flushed once its raw size reaches this; one series is at most ~9 MiB
/// (512 labels x (1 KiB + 16 KiB)), so a raw block never exceeds `MAX_RAW_BLOCK`.
const BLOCK_BYTES: usize = 8 << 20;
const MAX_RAW_BLOCK: usize = 32 << 20;

pub struct CatalogWriter<'a, Fl: File> {
    sink: FileSink<'a, Fl>,
    raw: Vec<u8>,
    in_block: usize,
    n_series: u64,
    n_blocks: u64,
    level: i32,
}

impl<'a, Fl: File> CatalogWriter<'a, Fl> {
    pub fn new(file: &'a Fl, level: i32) -> Result<Self> {
        let mut sink = FileSink::new(file);
        sink.write(MAGIC)?;
        Ok(CatalogWriter {
            sink,
            raw: Vec::new(),
            in_block: 0,
            n_series: 0,
            n_blocks: 0,
            level,
        })
    }

    pub fn add(&mut self, id: u64, labels: &[Label<'_>]) -> Result<()> {
        put_uvarint(&mut self.raw, id);
        encode_borrowed(labels, &mut self.raw);
        self.in_block += 1;
        self.n_series += 1;
        if self.in_block == BLOCK_SERIES || self.raw.len() >= BLOCK_BYTES {
            self.flush_block()?;
        }
        Ok(())
    }

    fn flush_block(&mut self) -> Result<()> {
        if self.in_block == 0 {
            return Ok(());
        }
        let mut body = Vec::with_capacity(self.raw.len() + 8);
        put_uvarint(&mut body, self.in_block as u64);
        body.extend_from_slice(&self.raw);
        let z = zstd::bulk::compress(&body, self.level).expect("zstd");
        let mut h = [0u8; 12];
        h[0..4].copy_from_slice(&(body.len() as u32).to_le_bytes());
        h[4..8].copy_from_slice(&(z.len() as u32).to_le_bytes());
        h[8..12].copy_from_slice(&crc32c::crc32c(&z).to_le_bytes());
        self.sink.write(&h)?;
        self.sink.write(&z)?;
        self.raw.clear();
        self.in_block = 0;
        self.n_blocks += 1;
        Ok(())
    }

    /// Writes the footer and flushes; returns (size, n_series). The caller syncs the file.
    pub fn finish(mut self) -> Result<(u64, u64)> {
        self.flush_block()?;
        let mut f = [0u8; FOOTER_LEN];
        f[0..8].copy_from_slice(&self.n_series.to_le_bytes());
        f[8..16].copy_from_slice(&self.n_blocks.to_le_bytes());
        f[16..24].copy_from_slice(FOOTER_MAGIC);
        let crc = crc32c::crc32c(&f[0..28]);
        f[28..32].copy_from_slice(&crc.to_le_bytes());
        self.sink.write(&f)?;
        self.sink.flush()?;
        Ok((self.sink.offset(), self.n_series))
    }
}

/// Reads every definition in a catalog segment, validating all checksums and counts.
pub fn read_all<Fl: File>(
    file: &Fl,
    expected_size: u64,
    mut f: impl FnMut(u64, &[Label<'_>]) -> Result<()>,
) -> Result<u64> {
    let size = file
        .metadata()
        .map_err(|e| Error::io("stat catalog", e))?
        .len;
    if size != expected_size {
        return Err(Error::corrupt(format!(
            "catalog has {size} bytes, manifest says {expected_size}"
        )));
    }
    if size < (MAGIC.len() + FOOTER_LEN) as u64 {
        return Err(Error::corrupt("catalog too short"));
    }
    let mut head = [0u8; 8];
    read_exact_at(file, &mut head, 0).map_err(|e| Error::io("read catalog", e))?;
    let expected_footer_magic = if &head == MAGIC {
        FOOTER_MAGIC
    } else if &head == LEGACY_MAGIC {
        LEGACY_FOOTER_MAGIC
    } else {
        return Err(Error::corrupt("bad catalog magic"));
    };
    let mut footer = [0u8; FOOTER_LEN];
    let footer_at = size - FOOTER_LEN as u64;
    read_exact_at(file, &mut footer, footer_at).map_err(|e| Error::io("read catalog footer", e))?;
    if &footer[16..24] != expected_footer_magic
        || footer[24..28] != [0; 4]
        || u32::from_le_bytes(footer[28..32].try_into().unwrap()) != crc32c::crc32c(&footer[0..28])
    {
        return Err(Error::corrupt("bad catalog footer"));
    }
    let n_series = u64::from_le_bytes(footer[0..8].try_into().unwrap());
    let n_blocks = u64::from_le_bytes(footer[8..16].try_into().unwrap());
    let mut pos = MAGIC.len() as u64;
    let (mut seen_series, mut seen_blocks) = (0u64, 0u64);
    let mut z = Vec::new();
    while pos < footer_at {
        if footer_at - pos < 12 {
            return Err(Error::corrupt("truncated catalog block header"));
        }
        let mut h = [0u8; 12];
        read_exact_at(file, &mut h, pos).map_err(|e| Error::io("read catalog block", e))?;
        let raw_len = u32::from_le_bytes(h[0..4].try_into().unwrap()) as usize;
        let z_len = u32::from_le_bytes(h[4..8].try_into().unwrap()) as u64;
        let crc = u32::from_le_bytes(h[8..12].try_into().unwrap());
        pos += 12;
        if z_len > footer_at - pos || raw_len > MAX_RAW_BLOCK {
            return Err(Error::corrupt("catalog block out of range"));
        }
        z.resize(z_len as usize, 0);
        read_exact_at(file, &mut z, pos).map_err(|e| Error::io("read catalog block", e))?;
        pos += z_len;
        if crc32c::crc32c(&z) != crc {
            return Err(Error::corrupt("catalog block checksum mismatch"));
        }
        let raw = zstd::bulk::decompress(&z, raw_len)
            .map_err(|_| Error::corrupt("catalog block zstd"))?;
        if raw.len() != raw_len {
            return Err(Error::corrupt("catalog block length"));
        }
        let mut r = Reader::new(&raw);
        let mut labels: Vec<Label<'_>> = Vec::new();
        let n = r.uvarint()?;
        for _ in 0..n {
            let id = r.uvarint()?;
            decode(&mut r, &mut labels)?;
            f(id, &labels)?;
        }
        if !r.is_empty() {
            return Err(Error::corrupt("trailing bytes in catalog block"));
        }
        seen_series += n;
        seen_blocks += 1;
    }
    if pos != footer_at || seen_series != n_series || seen_blocks != n_blocks {
        return Err(Error::corrupt("catalog counts do not match footer"));
    }
    Ok(n_series)
}

#[cfg(test)]
mod tests {
    use super::*;
    use hourwing_faultfs::{Fs, Open, RealFs};

    #[test]
    fn catalog_splits_on_bytes_before_series_limit() {
        let dir = tempfile::tempdir().unwrap();
        let file = RealFs::default()
            .open(&dir.path().join("catalog"), Open::NEW)
            .unwrap();
        let mut writer = CatalogWriter::new(&file, 1).unwrap();
        let value = [b'x'; 8192];
        for id in 0..1025 {
            let tag = id.to_string();
            writer
                .add(
                    id,
                    &[
                        (b"__name__", b"m"),
                        (b"id", tag.as_bytes()),
                        (b"payload", &value),
                    ],
                )
                .unwrap();
        }
        let (size, count) = writer.finish().unwrap();
        assert_eq!(count, 1025);
        let mut next = 0u64;
        read_all(&file, size, |id, labels| {
            let tag = next.to_string();
            let expected: &[Label<'_>] = &[
                (b"__name__", b"m"),
                (b"id", tag.as_bytes()),
                (b"payload", &value),
            ];
            assert_eq!(id, next);
            assert_eq!(labels, expected);
            next += 1;
            Ok(())
        })
        .unwrap();
        assert_eq!(next, 1025);
        let mut footer = [0; FOOTER_LEN];
        read_exact_at(&file, &mut footer, size - FOOTER_LEN as u64).unwrap();
        let blocks = u64::from_le_bytes(footer[8..16].try_into().unwrap());
        assert_eq!(blocks, 2, "byte-limited persisted blocks");
    }

    #[test]
    fn roundtrip_and_corruption() {
        let td = tempfile::tempdir().unwrap();
        let fs = RealFs::default();
        let path = td.path().join("c");
        let file = fs.open(&path, Open::NEW).unwrap();
        let mut w = CatalogWriter::new(&file, 3).unwrap();
        let mut want = Vec::new();
        for i in 0..10_000u64 {
            let n = format!("m{}", i % 13);
            let v = format!("{i}");
            want.push((
                i * 2 + 1,
                vec![
                    (b"__name__".to_vec(), n.into_bytes()),
                    (b"id".to_vec(), v.into_bytes()),
                ],
            ));
        }
        for (id, l) in &want {
            let b: Vec<Label<'_>> = l.iter().map(|(a, b)| (&a[..], &b[..])).collect();
            w.add(*id, &b).unwrap();
        }
        let (size, n) = w.finish().unwrap();
        assert_eq!(n, 10_000);
        let mut got = Vec::new();
        read_all(&file, size, |id, l| {
            got.push((
                id,
                l.iter()
                    .map(|(a, b)| (a.to_vec(), b.to_vec()))
                    .collect::<Vec<_>>(),
            ));
            Ok(())
        })
        .unwrap();
        assert_eq!(got, want);
        drop(file);
        let orig = std::fs::read(&path).unwrap();
        assert_eq!(&orig[..8], b"HWCAT001");
        assert_eq!(&orig[orig.len() - 16..orig.len() - 8], b"HWCATF01");
        for at in [3usize, 20, orig.len() / 2, orig.len() - 3, orig.len() - 20] {
            let mut bad = orig.clone();
            bad[at] ^= 0x08;
            std::fs::write(&path, &bad).unwrap();
            let f = fs.open(&path, Open::READ).unwrap();
            assert!(read_all(&f, size, |_, _| Ok(())).is_err(), "flip at {at}");
        }
    }

    #[test]
    fn paired_legacy_magic_accepted_and_mixed_generations_rejected() {
        let td = tempfile::tempdir().unwrap();
        let fs = RealFs::default();
        let path = td.path().join("c");
        let file = fs.open(&path, Open::NEW).unwrap();
        let mut w = CatalogWriter::new(&file, 1).unwrap();
        let want = vec![
            (
                1u64,
                vec![
                    (b"__name__".to_vec(), b"up".to_vec()),
                    (b"job".to_vec(), b"a".to_vec()),
                ],
            ),
            (
                5u64,
                vec![
                    (b"__name__".to_vec(), b"up".to_vec()),
                    (b"job".to_vec(), b"b".to_vec()),
                ],
            ),
        ];
        for (id, l) in &want {
            let b: Vec<Label<'_>> = l.iter().map(|(a, b)| (&a[..], &b[..])).collect();
            w.add(*id, &b).unwrap();
        }
        let (size, n) = w.finish().unwrap();
        assert_eq!(n, 2);
        drop(file);
        let orig = std::fs::read(&path).unwrap();

        let retag = |head_magic: &[u8; 8], footer_magic: &[u8; 8]| {
            let mut out = orig.clone();
            out[..8].copy_from_slice(head_magic);
            let footer_at = out.len() - FOOTER_LEN;
            out[footer_at + 16..footer_at + 24].copy_from_slice(footer_magic);
            let crc = crc32c::crc32c(&out[footer_at..footer_at + 28]);
            out[footer_at + 28..footer_at + 32].copy_from_slice(&crc.to_le_bytes());
            out
        };

        for (h_magic, f_magic) in [(MAGIC, FOOTER_MAGIC), (LEGACY_MAGIC, LEGACY_FOOTER_MAGIC)] {
            std::fs::write(&path, retag(h_magic, f_magic)).unwrap();
            let f = fs.open(&path, Open::READ).unwrap();
            let mut got = Vec::new();
            let count = read_all(&f, size, |id, l| {
                got.push((
                    id,
                    l.iter()
                        .map(|(a, b)| (a.to_vec(), b.to_vec()))
                        .collect::<Vec<_>>(),
                ));
                Ok(())
            })
            .unwrap();
            assert_eq!(count, 2);
            assert_eq!(got, want);
        }

        // Cross-generation head/footer mix (and invalid magics) must fail even with valid CRC32C.
        for (h_magic, f_magic) in [
            (MAGIC, LEGACY_FOOTER_MAGIC),
            (LEGACY_MAGIC, FOOTER_MAGIC),
            (b"HWCAT00\0", FOOTER_MAGIC),
            (b"CDBCAT0\0", LEGACY_FOOTER_MAGIC),
            (MAGIC, b"HWCATF0\0"),
            (LEGACY_MAGIC, b"CDBCATF\0"),
        ] {
            std::fs::write(&path, retag(h_magic, f_magic)).unwrap();
            let f = fs.open(&path, Open::READ).unwrap();
            assert!(
                read_all(&f, size, |_, _| Ok(())).is_err(),
                "pair ({h_magic:?}, {f_magic:?}) must be rejected"
            );
        }
    }
}
