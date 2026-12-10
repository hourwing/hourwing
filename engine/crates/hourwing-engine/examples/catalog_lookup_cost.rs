//! Offline HWCAT001 (legacy CDBCAT01) routing experiment. Run with cargo run -p hourwing-engine --example catalog_lookup_cost.
#[path = "catalog_lookup_cost/batch.rs"]
mod batch;
#[path = "catalog_lookup_cost/overflow.rs"]
mod overflow;

use hourwing_encoding::varint::Reader;
use hourwing_engine::catalog::{self, CatalogWriter};
use hourwing_engine::labels::{self, Label};
use hourwing_faultfs::{File as DbFile, Fs, Metadata, Open, RealFile, RealFs};
use std::fs::File;
use std::io::{self, Read, Seek, SeekFrom};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};

// Allows attributing malloc_size to the two live index allocations on macOS.
#[cfg(target_os = "macos")]
#[global_allocator]
static ALLOC: std::alloc::System = std::alloc::System;

const SERIES: usize = 32_768;
const BUCKETS: usize = 16_384;
const EMPTY: u16 = u16::MAX;
const OVERFLOW: u16 = EMPTY - 1;
type Bucket = [u16; 4];

fn metric(id: usize) -> String {
    format!("sensor-{id:08}")
}
fn tags(sensor: &str) -> [Label<'_>; 2] {
    [
        (b"__name__", b"temperature"),
        (b"sensor", sensor.as_bytes()),
    ]
}
fn slot(labels: &[Label<'_>]) -> usize {
    labels::hash(labels.iter().copied()) as usize % BUCKETS
}

#[derive(Default, Debug, PartialEq, Eq)]
struct Cost {
    bytes: u64,
    blocks: usize,
    files: usize,
}

// Count successful application-level read_at bytes for the unmodified sequential reader.
struct Meter(RealFile, AtomicU64);
impl DbFile for Meter {
    fn read_at(&self, buf: &mut [u8], offset: u64) -> io::Result<usize> {
        let n = self.0.read_at(buf, offset)?;
        self.1.fetch_add(n as u64, Relaxed);
        Ok(n)
    }
    fn metadata(&self) -> io::Result<Metadata> {
        self.0.metadata()
    }
    fn write_at(&self, _: &[u8], _: u64) -> io::Result<usize> {
        unreachable!()
    }
    fn append(&self, _: &[u8]) -> io::Result<usize> {
        unreachable!()
    }
    fn set_len(&self, _: u64) -> io::Result<()> {
        unreachable!()
    }
    fn fallocate(&self, _: u64, _: u64) -> io::Result<()> {
        unreachable!()
    }
    fn sync_data(&self) -> io::Result<()> {
        unreachable!()
    }
    fn sync_all(&self) -> io::Result<()> {
        unreachable!()
    }
}

struct Catalog {
    path: PathBuf,
    size: u64,
    blocks: usize,
}

fn generate(dir: &Path, files: usize) -> Vec<Catalog> {
    generate_with(dir, files, metric)
}

fn generate_with(dir: &Path, files: usize, value: fn(usize) -> String) -> Vec<Catalog> {
    (0..files)
        .map(|f| {
            let path = dir.join(format!("{f}.cdc"));
            let file = RealFs::default().open(&path, Open::NEW).unwrap();
            let mut writer = CatalogWriter::new(&file, 1).unwrap();
            for id in f * SERIES / files..(f + 1) * SERIES / files {
                writer.add(id as u64, &tags(&value(id))).unwrap();
            }
            let (size, count) = writer.finish().unwrap();
            assert_eq!(count as usize, SERIES / files);
            let mut footer = [0; 32];
            hourwing_faultfs::read_exact_at(&file, &mut footer, size - 32).unwrap();
            let blocks = u64::from_le_bytes(footer[8..16].try_into().unwrap()) as usize;
            Catalog { path, size, blocks }
        })
        .collect()
}

fn scan(catalogs: &[Catalog], target: &[Label<'_>]) -> (Option<u64>, Cost) {
    let mut found = None;
    let hash = labels::hash(target.iter().copied());
    let cost = scan_each(catalogs, |id, stored| {
        if labels::hash(stored.iter().copied()) == hash && stored == target {
            assert!(found.replace(id).is_none());
        }
    });
    (found, cost)
}

fn scan_each(catalogs: &[Catalog], mut row: impl FnMut(u64, &[Label<'_>])) -> Cost {
    let mut cost = Cost::default();
    for cat in catalogs {
        let file = Meter(
            RealFs::default().open(&cat.path, Open::READ).unwrap(),
            AtomicU64::new(0),
        );
        catalog::read_all(&file, cat.size, |id, stored| {
            row(id, stored);
            Ok(())
        })
        .unwrap();
        cost.bytes += file.1.load(Relaxed);
        cost.blocks += cat.blocks; // read_all validates the actual block count against the footer.
        cost.files += 1;
    }
    cost
}

#[derive(Clone, Copy)]
struct Block {
    file: u16,
    offset: u64,
}
struct Index {
    buckets: Box<[Bucket]>,
    blocks: Box<[Block]>,
}

fn read(file: &mut File, bytes: &mut [u8], cost: &mut Cost) {
    file.read_exact(bytes).unwrap();
    cost.bytes += bytes.len() as u64;
}

// For these self-generated files only. The engine's full reader independently checks each
// fixture. Re-read the real block header and payload, check the CRC and compare decoded labels.
fn visit(
    file: &mut File,
    offset: u64,
    cost: &mut Cost,
    mut row: impl FnMut(u64, &[Label<'_>]),
) -> u64 {
    file.seek(SeekFrom::Start(offset)).unwrap();
    let mut h = [0; 12];
    read(file, &mut h, cost);
    let word = |i| u32::from_le_bytes(h[i..i + 4].try_into().unwrap());
    let (raw_len, z_len) = (word(0) as usize, word(4) as usize);
    assert!(raw_len <= 32 << 20 && z_len <= 32 << 20);
    let mut z = vec![0; z_len];
    read(file, &mut z, cost);
    assert_eq!(crc32c::crc32c(&z), word(8));
    let raw = zstd::bulk::decompress(&z, raw_len).unwrap();
    assert_eq!(raw.len(), raw_len);
    let mut r = Reader::new(&raw);
    let mut labels = Vec::new();
    for _ in 0..r.uvarint().unwrap() {
        let id = r.uvarint().unwrap();
        labels::decode(&mut r, &mut labels).unwrap();
        row(id, &labels);
    }
    assert!(r.is_empty());
    cost.blocks += 1;
    offset + 12 + z_len as u64
}

impl Index {
    fn build(catalogs: &[Catalog]) -> (Self, Cost) {
        Self::build_with(catalogs, overflow::Policy::Scan)
    }
    fn build_with(catalogs: &[Catalog], policy: overflow::Policy) -> (Self, Cost) {
        let mut blocks = Vec::new();
        let mut buckets = vec![[EMPTY; 4]; BUCKETS].into_boxed_slice();
        let mut cost = Cost::default();
        for (i, cat) in catalogs.iter().enumerate() {
            let mut f = File::open(&cat.path).unwrap();
            cost.files += 1;
            let mut magic = [0; 8];
            read(&mut f, &mut magic, &mut cost);
            let expected_footer = if &magic == catalog::MAGIC {
                catalog::FOOTER_MAGIC
            } else if &magic == catalog::LEGACY_MAGIC {
                catalog::LEGACY_FOOTER_MAGIC
            } else {
                panic!("unexpected catalog magic: {magic:?}");
            };
            let mut footer = [0; 32];
            f.seek(SeekFrom::End(-32)).unwrap();
            read(&mut f, &mut footer, &mut cost);
            assert_eq!(&footer[16..24], expected_footer);
            assert_eq!(
                crc32c::crc32c(&footer[..28]),
                u32::from_le_bytes(footer[28..].try_into().unwrap())
            );
            let count =
                usize::try_from(u64::from_le_bytes(footer[8..16].try_into().unwrap())).unwrap();
            assert!(count <= OVERFLOW as usize - blocks.len());
            blocks.reserve_exact(count);
            let mut offset = 8;
            for _ in 0..count {
                let block = blocks.len() as u16;
                blocks.push(Block {
                    file: i.try_into().unwrap(),
                    offset,
                });
                offset = visit(&mut f, offset, &mut cost, |_, labels| {
                    let b = &mut buckets[slot(labels)];
                    policy.insert(b, block);
                });
            }
            assert_eq!(offset + 32, cat.size);
        }
        (
            Self {
                buckets,
                blocks: blocks.into_boxed_slice(),
            },
            cost,
        )
    }

    fn probe(&self, catalogs: &[Catalog], target: &[Label<'_>]) -> (Option<u64>, Cost) {
        let bucket = &self.buckets[slot(target)];
        if bucket[0] == OVERFLOW {
            return scan(catalogs, target);
        }
        let mut found = None;
        let ids = bucket.iter().copied().take_while(|&id| id != EMPTY);
        let cost = self.read_blocks(catalogs, ids, |id, stored| {
            if stored == target {
                assert!(found.replace(id).is_none());
            }
        });
        (found, cost)
    }

    // Block ordinals must be unique and sorted in build order (file, then offset).
    fn read_blocks(
        &self,
        catalogs: &[Catalog],
        ids: impl IntoIterator<Item = u16>,
        mut row: impl FnMut(u64, &[Label<'_>]),
    ) -> Cost {
        let mut open = None;
        let mut cost = Cost::default();
        for id in ids {
            let block = self.blocks[usize::from(id)];
            if open.as_ref().map(|(id, _)| *id) != Some(block.file) {
                open = Some((
                    block.file,
                    File::open(&catalogs[usize::from(block.file)].path).unwrap(),
                ));
                cost.files += 1;
            }
            visit(
                &mut open.as_mut().unwrap().1,
                block.offset,
                &mut cost,
                &mut row,
            );
        }
        cost
    }

    fn class(&self, id: usize) -> &'static str {
        let bucket = self.buckets[slot(&tags(&metric(id)))];
        if bucket[0] == OVERFLOW {
            "overflow"
        } else if bucket[0] == EMPTY {
            "empty"
        } else if bucket[1] == EMPTY {
            "one"
        } else if bucket[3] != EMPTY {
            "full"
        } else {
            "multiple"
        }
    }
}

fn main() {
    if let Some(arg) = std::env::args().nth(1) {
        if arg == "--overflow" {
            return overflow::run();
        }
        assert_eq!(arg, "--batch");
        return batch::run();
    }
    println!("files,case,id,expected,scan_bytes,scan_blocks,scan_files,index_bytes,index_blocks,index_files");
    for files in [1, 4, 8, 32] {
        let dir = tempfile::tempdir().unwrap();
        let catalogs = generate(dir.path(), files);
        let (index, build) = Index::build(&catalogs);
        let bytes = size_of_val(&*index.buckets) + size_of_val(&*index.blocks) + size_of::<Index>();
        let overflow = index.buckets.iter().filter(|b| b[0] == OVERFLOW).count();
        eprintln!("files={files} series={SERIES} rebuild_read_bytes={} blocks={} index_owned_bytes={bytes} overflow_buckets={overflow}/{BUCKETS}", build.bytes, build.blocks);
        #[cfg(target_os = "macos")]
        {
            // SAFETY: these pointers are the starts of live, nonempty System allocations.
            let heap = unsafe {
                libc::malloc_size(index.buckets.as_ptr().cast())
                    + libc::malloc_size(index.blocks.as_ptr().cast())
            };
            eprintln!(
                "files={files} live_allocator_bytes={heap} index_owner_bytes={}",
                size_of::<Index>()
            );
        }
        // Deterministic labelled cases, including a real occupied/overflowing bucket on a miss.
        // Both paths get the identical key. The distribution sample below is not class-selected.
        let cases = [
            ("hit", 0..SERIES, "one"),
            ("miss", SERIES..2 * SERIES, "empty"),
            ("collision_miss", SERIES..2 * SERIES, "multiple"),
            ("full_miss", SERIES..2 * SERIES, "full"),
            ("overflow_miss", SERIES..2 * SERIES, "overflow"),
            ("overflow_hit", 0..SERIES, "overflow"),
        ];
        let compare = |case, id| {
            let value = metric(id);
            let target = tags(&value);
            let (a, s) = scan(&catalogs, &target);
            let (b, p) = index.probe(&catalogs, &target);
            let expected = (id < SERIES).then_some(id as u64);
            assert_eq!(a, expected);
            assert_eq!(b, expected);
            println!(
                "{files},{case},{id},{},{},{},{},{},{},{}",
                a.is_some(),
                s.bytes,
                s.blocks,
                s.files,
                p.bytes,
                p.blocks,
                p.files
            );
        };
        for (case, mut ids, class) in cases {
            let id = ids
                .find(|&id| index.class(id) == class)
                .expect("required bucket class absent from fixture");
            compare(case, id);
        }
        for i in 0..32 {
            let id = (i * 1009 + 173) % SERIES;
            compare("sample_hit", id);
            compare("sample_miss", SERIES + id);
        }
    }
}
