//! Fixed-memory overflow routing; all code in this module is offline measurement code.
use super::batch::{Key, Matches};
use super::*;
use std::collections::BTreeSet;
use std::fmt::Write;
use std::time::Instant;

#[derive(Clone, Copy, PartialEq)]
pub(super) enum Policy {
    Scan,
    Span32,
}

impl Policy {
    // Catalogs are built in increasing block order. On the fifth distinct block,
    // reuse the four u16s as [marker, low bits, high bits, first block]. EMPTY as
    // the base means the span was exceeded: no partial mask can answer the query.
    pub(super) fn insert(self, bucket: &mut Bucket, block: u16) {
        if bucket[0] != OVERFLOW {
            if bucket.contains(&block) {
                return;
            }
            if let Some(free) = bucket.iter_mut().find(|id| **id == EMPTY) {
                *free = block;
                return;
            }
            let base = bucket[0];
            if self == Self::Scan || block - base >= 32 {
                *bucket = [OVERFLOW, 0, 0, EMPTY];
                return;
            }
            let mask = bucket
                .iter()
                .fold(0u32, |bits, &b| bits | (1 << (b - base)));
            *bucket = [OVERFLOW, mask as u16, (mask >> 16) as u16, base];
        }
        let base = bucket[3];
        if base == EMPTY {
            return;
        }
        let delta = block - base;
        if delta >= 32 {
            bucket[3] = EMPTY;
        } else {
            bucket[1 + usize::from(delta / 16)] |= 1 << (delta % 16);
        }
    }
}

fn collect(bucket: &Bucket, blocks: &mut BTreeSet<u16>) -> bool {
    if bucket[0] != OVERFLOW {
        blocks.extend(bucket.iter().copied().take_while(|&b| b != EMPTY));
        return true;
    }
    let base = bucket[3];
    if base == EMPTY {
        return false;
    }
    let mut mask = u32::from(bucket[1]) | (u32::from(bucket[2]) << 16);
    while mask != 0 {
        blocks.insert(base + mask.trailing_zeros() as u16);
        mask &= mask - 1;
    }
    true
}

// Four deterministic SplitMix64 words, printed as 64 lowercase hex characters.
fn sensor(id: usize) -> String {
    let mut state = id as u64;
    let mut out = String::with_capacity(64);
    for _ in 0..4 {
        state = state.wrapping_add(0x9e3779b97f4a7c15);
        let mut z = state;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58476d1ce4e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d049bb133111eb);
        write!(out, "{:016x}", z ^ (z >> 31)).unwrap();
    }
    out
}

fn build(cats: &[Catalog], policy: Policy, name: &str, rep: usize) -> Index {
    let start = Instant::now();
    let (index, cost) = Index::build_with(cats, policy);
    let us = start.elapsed().as_micros();
    let owned = size_of_val(&*index.buckets) + size_of_val(&*index.blocks) + size_of::<Index>();
    #[cfg(target_os = "macos")]
    let resident = {
        // SAFETY: both nonempty boxes are live allocations from System.
        unsafe {
            libc::malloc_size(index.buckets.as_ptr().cast())
                + libc::malloc_size(index.blocks.as_ptr().cast())
                + size_of::<Index>()
        }
    };
    #[cfg(not(target_os = "macos"))]
    let resident = owned; // allocation payload plus owner; allocator rounding unknown
    let overflow = index.buckets.iter().filter(|b| b[0] == OVERFLOW).count();
    let exhausted = index
        .buckets
        .iter()
        .filter(|b| b[0] == OVERFLOW && b[3] == EMPTY)
        .count();
    eprintln!(
        "build,{},{name},{rep},{us},{},{},{},{owned},{resident},{overflow},{exhausted}",
        cats.len(),
        cost.bytes,
        cost.blocks,
        cost.files
    );
    index
}

fn probe(cats: &[Catalog], index: Option<&Index>, keys: &[Key]) -> (Cost, bool, Vec<Option<u64>>) {
    let mut m = Matches::new(keys);
    let mut blocks = BTreeSet::new();
    if let Some(index) = index {
        if keys
            .iter()
            .all(|k| collect(&index.buckets[k.hash as usize % BUCKETS], &mut blocks))
        {
            let cost = index.read_blocks(cats, blocks, |id, row| m.observe(id, row));
            return (cost, false, m.ids);
        }
    }
    let cost = scan_each(cats, |id, row| m.observe(id, row));
    (cost, index.is_some(), m.ids)
}

// Measure zstd payload bytes against the uncompressed lengths stored in actual block headers.
fn compression(cats: &[Catalog], fixture: &str) -> (u64, u64) {
    let (mut raw, mut compressed) = (0u64, 0u64);
    for cat in cats {
        let mut f = File::open(&cat.path).unwrap();
        let mut offset = 8;
        for _ in 0..cat.blocks {
            f.seek(SeekFrom::Start(offset)).unwrap();
            let mut header = [0; 12];
            f.read_exact(&mut header).unwrap();
            raw += u64::from(u32::from_le_bytes(header[..4].try_into().unwrap()));
            let zlen = u64::from(u32::from_le_bytes(header[4..8].try_into().unwrap()));
            compressed += zlen;
            offset += 12 + zlen;
        }
        assert_eq!(offset + 32, cat.size);
    }
    eprintln!("fixture,{},{fixture},{raw},{compressed}", cats.len());
    (compressed, raw)
}

pub(super) fn run() {
    println!("files,cohort,batch,rep,method,overflow_old,overflow_new,fallback,bytes,blocks,opens,elapsed_ns");
    for files in [32, 64] {
        let dir = tempfile::tempdir().unwrap();
        let cats = generate_with(dir.path(), files, sensor);
        let (z, raw) = compression(&cats, "hex");
        {
            let control = tempfile::tempdir().unwrap();
            let (z0, raw0) = compression(&generate(control.path(), files), "sequential");
            assert!(z * raw0 > z0 * raw, "fixture must be less compressible");
        }
        let bytes = cats.iter().map(|c| c.size).sum::<u64>();
        // Warm the scan and filesystem cache before any recorded builds or probes.
        assert_eq!(scan_each(&cats, |_, _| ()).bytes, bytes);
        // Reverse construction order on alternate rounds; exclude index drops from build timing.
        let mut last = None;
        for rep in 0..4 {
            drop(last.take());
            let (basic, span) = if rep % 2 == 0 {
                (
                    build(&cats, Policy::Scan, "four", rep),
                    build(&cats, Policy::Span32, "span", rep),
                )
            } else {
                let span = build(&cats, Policy::Span32, "span", rep);
                (build(&cats, Policy::Scan, "four", rep), span)
            };
            last = Some((basic, span));
        }
        let (basic, span) = last.unwrap();
        for (i, b) in basic.buckets.iter().enumerate() {
            assert_eq!(b[0] == OVERFLOW, span.buckets[i][0] == OVERFLOW);
        }
        let methods = [
            ("scan", None),
            ("four", Some(&basic)),
            ("span", Some(&span)),
        ];
        // Force a full hash collision in a bucket represented by the bounded span.
        // Both keys must route to it, but only the complete stored labels can match.
        let present = (0..SERIES)
            .map(|id| Key::from_sensor(id, sensor(id)))
            .find(|key| {
                let b = span.buckets[key.hash as usize % BUCKETS];
                b[0] == OVERFLOW && b[3] != EMPTY
            })
            .expect("fixture needs a representable overflowing bucket");
        let mut absent = Key::from_sensor(SERIES, sensor(SERIES));
        absent.hash = present.hash;
        let expected = [present.expected, None];
        let (_, fallback, actual) = probe(&cats, Some(&span), &[present, absent]);
        assert!(!fallback);
        assert_eq!(actual, expected);

        for batch in 0..18 {
            for (c, cohort) in ["old", "new", "mixed"].iter().enumerate() {
                let keys: Vec<_> = (0..16)
                    .map(|i| {
                        let base = ((batch * 16 + i) * 1009 + 173) % SERIES;
                        let new = c == 1 || (c == 2 && i % 2 == 1);
                        let id = if new { SERIES + base } else { base };
                        Key::from_sensor(id, sensor(id))
                    })
                    .collect();
                let expected: Vec<_> = keys.iter().map(|k| k.expected).collect();
                let mut overflow_old = 0;
                let mut overflow_new = 0;
                for key in &keys {
                    if basic.buckets[key.hash as usize % BUCKETS][0] == OVERFLOW {
                        if key.expected.is_some() {
                            overflow_old += 1;
                        } else {
                            overflow_new += 1;
                        }
                    }
                }
                for rep in 0..3 {
                    for turn in 0..3 {
                        let (name, index) = methods[(turn + rep + batch + c) % 3];
                        let start = Instant::now();
                        let (cost, fallback, ids) = probe(&cats, index, &keys);
                        let ns = start.elapsed().as_nanos();
                        assert_eq!(ids, expected);
                        if name == "four" {
                            assert_eq!(fallback, overflow_old + overflow_new > 0);
                        }
                        if name == "scan" || fallback {
                            assert_eq!(
                                (cost.bytes, cost.blocks, cost.files),
                                (bytes, span.blocks.len(), files)
                            );
                        } else {
                            assert!(cost.blocks <= span.blocks.len() && cost.files <= files);
                        }
                        println!("{files},{cohort},{batch},{rep},{name},{overflow_old},{overflow_new},{},{},{},{},{ns}",u8::from(fallback),cost.bytes,cost.blocks,cost.files);
                    }
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn last_bit_and_exhaustion_preserve_routing() {
        let mut bucket = [EMPTY; 4];
        for b in [100, 100, 101, 110, 116, 131, 131] {
            Policy::Span32.insert(&mut bucket, b);
        }
        let mut ids = BTreeSet::new();
        assert!(collect(&bucket, &mut ids));
        assert_eq!(ids, BTreeSet::from([100, 101, 110, 116, 131]));
        Policy::Span32.insert(&mut bucket, 132);
        Policy::Span32.insert(&mut bucket, 133);
        assert!(!collect(&bucket, &mut BTreeSet::new()));
    }
}
