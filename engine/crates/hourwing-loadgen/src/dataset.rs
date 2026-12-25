//! A generated data set on disk: manifest + memory-mapped payloads + request index.

use crate::workload::{Churn, Shape, Workload, SCRAPE_INTERVAL_MS};
use memmap2::{Advice, Mmap};
use sha2::{Digest, Sha256};
use std::fs::File;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Instant;

#[derive(Clone, Copy, Debug)]
pub struct Entry {
    /// Offset of the body (after the u32 length prefix) in `payloads.bin`.
    pub off: u64,
    pub len: u32,
    pub samples: u32,
}

pub struct Dataset {
    pub dir: PathBuf,
    pub manifest: serde_json::Value,
    pub map: Arc<Mmap>,
    pub entries: Vec<Entry>,
}

/// A `Bytes` owner for a slice of the mapped payload file (zero-copy request bodies).
pub struct MapSlice {
    pub map: Arc<Mmap>,
    pub off: usize,
    pub len: usize,
}

impl AsRef<[u8]> for MapSlice {
    fn as_ref(&self) -> &[u8] {
        &self.map[self.off..self.off + self.len]
    }
}

pub fn page_size() -> usize {
    // SAFETY: sysconf has no preconditions.
    let p = unsafe { libc::sysconf(libc::_SC_PAGESIZE) };
    if p > 0 {
        p as usize
    } else {
        16384
    }
}

/// Number of pages of `[off, off+len)` of the map that are not resident in memory.
pub fn nonresident_pages(map: &Mmap, off: usize, len: usize) -> usize {
    if len == 0 {
        return 0;
    }
    let ps = page_size();
    let start = off / ps * ps;
    let end = (off + len).min(map.len());
    let pages = (end - start).div_ceil(ps);
    let mut vec = vec![0u8; pages];
    // SAFETY: the range lies within the live mapping, `start` is page aligned and `vec` has one
    // byte per page as mincore requires. Linux uses unsigned char and Apple/BSD use char;
    // the inferred pointer cast preserves the one-byte representation for either ABI.
    let rc = unsafe {
        libc::mincore(
            map.as_ptr().add(start) as *mut libc::c_void,
            end - start,
            vec.as_mut_ptr().cast(),
        )
    };
    if rc != 0 {
        return pages;
    }
    vec.iter().filter(|&&b| b & 1 == 0).count()
}

pub fn workload_from_manifest(m: &serde_json::Value) -> Result<Workload, String> {
    let u = |k: &str| {
        m[k].as_u64()
            .ok_or_else(|| format!("manifest: missing {k}"))
    };
    let churn = match &m["churn"] {
        serde_json::Value::Null => None,
        c => Some(Churn {
            every: c["every_rounds"]
                .as_u64()
                .ok_or("manifest: churn.every_rounds")? as u32,
            fraction: c["fraction"].as_f64().ok_or("manifest: churn.fraction")?,
        }),
    };
    let round_offset = match m.get("round_offset") {
        None => 0,
        Some(_) => {
            u32::try_from(u("round_offset")?).map_err(|_| "manifest: round_offset out of range")?
        }
    };
    let scrape_interval_ms = match m.get("scrape_interval_ms") {
        None => SCRAPE_INTERVAL_MS,
        Some(v) => v.as_i64().ok_or("manifest: scrape_interval_ms")?,
    };
    let w = Workload {
        shape: Shape {
            targets: u("targets")? as u32,
            gauges: u("gauges")? as u32,
            counters: u("counters")? as u32,
            series_per_metric: u("series_per_metric")? as u32,
        },
        round_offset,
        rounds: u("rounds")? as u32,
        start_ms: m["start_ms"].as_i64().ok_or("manifest: start_ms")?,
        scrape_interval_ms,
        seed: u("seed")?,
        batch: u("batch")? as u32,
        churn,
    };
    w.validate()?;
    Ok(w)
}

impl Dataset {
    pub fn open(dir: &str) -> Result<Dataset, String> {
        let dir = PathBuf::from(dir);
        let manifest: serde_json::Value = serde_json::from_slice(
            &std::fs::read(dir.join("manifest.json"))
                .map_err(|e| format!("{}/manifest.json: {e}", dir.display()))?,
        )
        .map_err(|e| format!("manifest.json: {e}"))?;
        // Both hourwing-loadgen/1 and cdb-loadgen/1 use these same manifest fields
        // and payload/index layouts. Validate those directly.
        let f = File::open(dir.join("payloads.bin")).map_err(|e| format!("payloads.bin: {e}"))?;
        // SAFETY: the file is only read; generation writes to a temp name and renames, so a
        // completed data set is never modified in place.
        let map = unsafe { Mmap::map(&f) }.map_err(|e| format!("mmap payloads.bin: {e}"))?;
        if Some(map.len() as u64) != manifest["payload_file_bytes"].as_u64() {
            return Err(format!(
                "payloads.bin is {} bytes, manifest says {}",
                map.len(),
                manifest["payload_file_bytes"]
            ));
        }
        let entries = match std::fs::read(dir.join("index.bin")) {
            Ok(ix) => parse_index(&ix, &map)?,
            Err(_) => scan_payloads(&map)?,
        };
        if Some(entries.len() as u64) != manifest["requests"].as_u64() {
            return Err(format!(
                "{} requests in payloads, manifest says {}",
                entries.len(),
                manifest["requests"]
            ));
        }
        Ok(Dataset {
            dir,
            manifest,
            map: Arc::new(map),
            entries,
        })
    }

    pub fn sha256(&self) -> &str {
        self.manifest["payloads_sha256"].as_str().unwrap_or("")
    }

    /// Reads every page of the payload file (bringing it into the page cache) while hashing it.
    /// Returns (seconds, sha256 matches manifest).
    pub fn preload_and_verify(&self) -> (f64, bool) {
        let t = Instant::now();
        let _ = self.map.advise(Advice::Sequential);
        let _ = self.map.advise(Advice::WillNeed);
        let mut h = Sha256::new();
        for c in self.map.chunks(8 << 20) {
            h.update(c);
        }
        let ok = crate::util::hex(&h.finalize()) == self.sha256();
        let _ = self.map.advise(Advice::Normal);
        (t.elapsed().as_secs_f64(), ok)
    }

    pub fn path(&self) -> &Path {
        &self.dir
    }
}

fn parse_index(ix: &[u8], map: &Mmap) -> Result<Vec<Entry>, String> {
    if ix.len() % 16 != 0 {
        return Err("index.bin: bad length".into());
    }
    let mut v = Vec::with_capacity(ix.len() / 16);
    for e in ix.chunks_exact(16) {
        let off = u64::from_le_bytes(e[0..8].try_into().unwrap());
        let len = u32::from_le_bytes(e[8..12].try_into().unwrap());
        let samples = u32::from_le_bytes(e[12..16].try_into().unwrap());
        let o = off as usize;
        if o + 4 + len as usize > map.len()
            || u32::from_le_bytes(map[o..o + 4].try_into().unwrap()) != len
        {
            return Err(format!(
                "index.bin entry at offset {off} does not match payloads.bin"
            ));
        }
        v.push(Entry {
            off: off + 4,
            len,
            samples,
        });
    }
    Ok(v)
}

/// Fallback when `index.bin` is missing: walk the length prefixes and count series per request.
fn scan_payloads(map: &Mmap) -> Result<Vec<Entry>, String> {
    let mut v = Vec::new();
    let mut off = 0usize;
    let mut raw = Vec::new();
    while off < map.len() {
        if off + 4 > map.len() {
            return Err("payloads.bin: truncated length prefix".into());
        }
        let len = u32::from_le_bytes(map[off..off + 4].try_into().unwrap()) as usize;
        let body = map
            .get(off + 4..off + 4 + len)
            .ok_or("payloads.bin: truncated body")?;
        hourwing_remote::snappy_decompress(body, 1 << 30, &mut raw).map_err(|e| e.to_string())?;
        let mut n = 0u32;
        let mut scratch = hourwing_remote::SeriesBuf::default();
        hourwing_remote::for_each_series(&raw, &mut scratch, |s| {
            n += s.samples.len() as u32;
            Ok(())
        })
        .map_err(|e| e.to_string())?;
        v.push(Entry {
            off: (off + 4) as u64,
            len: len as u32,
            samples: n,
        });
        off += 4 + len;
    }
    Ok(v)
}
