//! A batch of cold misses is one scan in 96fa8af, regardless of key count.
use super::*;
use std::collections::{BTreeSet, HashMap};

pub(super) struct Key {
    sensor: String,
    pub(super) hash: u64,
    pub(super) expected: Option<u64>,
}
impl Key {
    fn new(id: usize) -> Self {
        Self::from_sensor(id, metric(id))
    }
    pub(super) fn from_sensor(id: usize, sensor: String) -> Self {
        let hash = labels::hash(tags(&sensor));
        Self {
            sensor,
            hash,
            expected: (id < SERIES).then_some(id as u64),
        }
    }
}

pub(super) struct Matches<'a> {
    keys: &'a [Key],
    positions: HashMap<u64, Vec<usize>>,
    pub(super) ids: Vec<Option<u64>>,
    rejected: usize,
}
impl<'a> Matches<'a> {
    pub(super) fn new(keys: &'a [Key]) -> Self {
        let mut positions = HashMap::<_, Vec<_>>::new();
        for (i, k) in keys.iter().enumerate() {
            positions.entry(k.hash).or_default().push(i);
        }
        Self {
            keys,
            positions,
            ids: vec![None; keys.len()],
            rejected: 0,
        }
    }

    pub(super) fn observe(&mut self, id: u64, stored: &[Label<'_>]) {
        if let Some(indices) = self.positions.get(&labels::hash(stored.iter().copied())) {
            for &i in indices {
                if stored == tags(&self.keys[i].sensor) {
                    assert!(
                        self.ids[i].replace(id).is_none(),
                        "duplicate durable definition"
                    );
                } else {
                    self.rejected += 1;
                }
            }
        }
    }
}

fn compare(catalogs: &[Catalog], index: &Index, case: &str, batch: usize, keys: &[Key]) {
    let mut baseline = Matches::new(keys);
    let scan = scan_each(catalogs, |id, row| baseline.observe(id, row));
    let mut union = BTreeSet::new();
    let mut references = 0;
    let mut overflow = 0;
    for key in keys {
        let bucket = &index.buckets[key.hash as usize % BUCKETS];
        if bucket[0] == OVERFLOW {
            overflow += 1;
        } else {
            for &block in bucket.iter().take_while(|&&id| id != EMPTY) {
                references += 1;
                union.insert(block);
            }
        }
    }

    let mut indexed = Matches::new(keys);
    let cost = if overflow > 0 {
        // Decide before any candidate I/O. Even many overflow keys share this traversal.
        scan_each(catalogs, |id, row| indexed.observe(id, row))
    } else {
        index.read_blocks(catalogs, union.iter().copied(), |id, row| {
            indexed.observe(id, row)
        })
    };
    assert_eq!(
        baseline.ids,
        keys.iter().map(|k| k.expected).collect::<Vec<_>>()
    );
    assert_eq!(indexed.ids, baseline.ids);
    if overflow > 0 {
        assert_eq!(cost, scan);
    } else {
        assert_eq!(cost.blocks, union.len());
        let files: BTreeSet<_> = union
            .iter()
            .map(|id| index.blocks[*id as usize].file)
            .collect();
        assert_eq!(cost.files, files.len());
    }
    match case {
        "shared" => assert!(references >= 4 && cost.blocks == 1 && cost.files == 1),
        "empty" => assert_eq!(cost, Cost::default()),
        "collision" => assert!(baseline.rejected > 0 && indexed.rejected > 0 && overflow == 0),
        "multi_overflow" => assert!(overflow >= 2 && !union.is_empty()),
        _ => (),
    }
    let n = keys.len() as f64;
    println!("{},{case},{batch},{},{overflow},{references},{},{},{},{},{},{},{},{:.2},{:.3},{:.3},{:.2},{:.3},{:.3}",
        catalogs.len(), keys.len(), union.len(), scan.bytes, scan.blocks, scan.files, cost.bytes, cost.blocks, cost.files,
        scan.bytes as f64/n, scan.blocks as f64/n, scan.files as f64/n, cost.bytes as f64/n, cost.blocks as f64/n, cost.files as f64/n);
}

pub(super) fn run() {
    println!("files,case,batch,keys,overflow_keys,ordinary_block_refs,ordinary_unique_blocks,scan_bytes,scan_blocks,scan_opens,index_bytes,index_blocks,index_opens,scan_bytes_per_key,scan_blocks_per_key,scan_opens_per_key,index_bytes_per_key,index_blocks_per_key,index_opens_per_key");
    for files in [4, 32] {
        let temp = tempfile::tempdir().unwrap();
        let catalogs = generate(temp.path(), files);
        let (index, _) = Index::build(&catalogs);
        let shared: Vec<_> = (0..SERIES)
            .map(Key::new)
            .filter(|k| index.buckets[k.hash as usize % BUCKETS] == [0, EMPTY, EMPTY, EMPTY])
            .take(8)
            .collect();
        assert_eq!(shared.len(), 8);
        compare(&catalogs, &index, "shared", 0, &shared);
        let empty: Vec<_> = (SERIES..2 * SERIES)
            .filter(|&id| index.class(id) == "empty")
            .take(4)
            .map(Key::new)
            .collect();
        assert_eq!(empty.len(), 4);
        compare(&catalogs, &index, "empty", 0, &empty);
        // Deliberately assign an absent key the entire hash of a present key on both paths.
        let mut shared = shared.into_iter();
        let present = shared.next().unwrap();
        let absent = Key {
            hash: present.hash,
            ..Key::new(SERIES)
        };
        compare(&catalogs, &index, "collision", 0, &[present, absent]);
        let mut used = BTreeSet::new();
        let mut mixed = vec![empty.into_iter().next().unwrap(), shared.next().unwrap()];
        for range in [0..SERIES, SERIES..2 * SERIES] {
            let id = range
                .into_iter()
                .find(|&id| index.class(id) == "overflow" && used.insert(slot(&tags(&metric(id)))))
                .unwrap();
            mixed.push(Key::new(id));
        }
        compare(&catalogs, &index, "multi_overflow", 0, &mixed);

        // Dispersed 50:50 hit/miss fixture, independent of bucket contents.
        for n in [4, 16, 64] {
            for batch in 0..16 {
                let keys: Vec<_> = (0..n)
                    .map(|i| {
                        let id = ((batch * n + i) * 1009 + 173) % SERIES;
                        Key::new(id + if i % 2 == 0 { 0 } else { SERIES })
                    })
                    .collect();
                compare(&catalogs, &index, "dispersed", batch, &keys);
            }
        }
    }
}
