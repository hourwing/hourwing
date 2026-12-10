//! In-memory head: interned labels, the series table and resident postings (DESIGN.md 3).
//!
//! Readers (series lookup and label decoding) take no global lock: strings, pairs, label sets and
//! records live in append-only structures. Creation is serialized per head shard (series table)
//! and per interning shard.

use crate::appendvec::{AppendVec, ByteArena};
use crate::labels::Label;
use hashbrown::HashTable;
use hourwing_encoding::varint::{put_varint, Reader};
use parking_lot::{Mutex, RwLock, RwLockReadGuard};
use roaring::RoaringBitmap;
use std::collections::BTreeMap;
use std::sync::atomic::{AtomicU64, Ordering};
use xxhash_rust::xxh3::xxh3_64;

const SERIES_SHARDS: usize = 256;
const INTERN_SHARDS: usize = 64;
const POSTING_SHARDS: usize = 64;

/// Fixed-size series record (24 bytes).
#[derive(Clone, Copy, Debug)]
pub struct Record {
    pub series_id: u64,
    pub label_hash: u64,
    /// Reference into the label-set arena.
    labels_ref: u64,
}

#[inline]
fn series_shard(h: u64) -> usize {
    (h.wrapping_mul(0x9E37_79B9_7F4A_7C15) >> 56) as usize
}

#[inline]
fn intern_shard(h: u64) -> usize {
    (h.wrapping_mul(0x9E37_79B9_7F4A_7C15) >> 58) as usize
}

#[inline]
fn pair_hash(name: u32, value: u32) -> u64 {
    let x = (u64::from(name) << 32) | u64::from(value);
    // splitmix64 finalizer
    let mut z = x.wrapping_add(0x9E37_79B9_7F4A_7C15);
    z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    z ^ (z >> 31)
}

pub struct Head {
    strings: ByteArena,
    syms: AppendVec<u64>,
    sym_index: Box<[Mutex<HashTable<u32>>]>,
    pairs: AppendVec<[u32; 2]>,
    pair_index: Box<[Mutex<HashTable<u32>>]>,
    /// name sym -> pairs with that name, in creation order.
    name_values: Mutex<BTreeMap<u32, Vec<u32>>>,
    label_sets: ByteArena,
    records: AppendVec<Record>,
    series: Box<[RwLock<HashTable<u32>>]>,
    postings: Box<[Mutex<Vec<RoaringBitmap>>]>,
    next_local: AtomicU64,
}

/// Result of resolving one series.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Resolved {
    pub head_ref: u32,
    pub series_id: u64,
}

impl Default for Head {
    fn default() -> Self {
        Self::new()
    }
}

impl Head {
    pub fn new() -> Self {
        Head {
            strings: ByteArena::new(),
            syms: AppendVec::new(),
            sym_index: (0..INTERN_SHARDS)
                .map(|_| Mutex::new(HashTable::new()))
                .collect(),
            pairs: AppendVec::new(),
            pair_index: (0..INTERN_SHARDS)
                .map(|_| Mutex::new(HashTable::new()))
                .collect(),
            name_values: Mutex::new(BTreeMap::new()),
            label_sets: ByteArena::new(),
            records: AppendVec::new(),
            series: (0..SERIES_SHARDS)
                .map(|_| RwLock::new(HashTable::new()))
                .collect(),
            postings: (0..POSTING_SHARDS)
                .map(|_| Mutex::new(Vec::new()))
                .collect(),
            next_local: AtomicU64::new(0),
        }
    }

    pub fn num_series(&self) -> usize {
        self.records.len()
    }

    pub(crate) fn num_label_pairs(&self) -> usize {
        self.pairs.len()
    }

    pub(crate) fn posting_count_through(&self, pair: u32, last_ref: u32) -> u64 {
        let postings = self.postings[pair as usize % POSTING_SHARDS].lock();
        postings
            .get(pair as usize / POSTING_SHARDS)
            .map_or(0, |p| p.rank(last_ref))
    }

    pub fn record(&self, head_ref: u32) -> Record {
        self.records
            .get(head_ref as usize)
            .expect("head_ref out of range")
    }

    pub fn next_local(&self) -> u64 {
        self.next_local.load(Ordering::SeqCst)
    }

    /// Ensures future ids are at least `n`.
    pub fn bump_next_local(&self, n: u64) {
        self.next_local.fetch_max(n, Ordering::SeqCst);
    }

    #[inline]
    pub fn sym_bytes(&self, sym: u32) -> &[u8] {
        let r = self.syms.get(sym as usize).expect("sym");
        // SAFETY: `r` was pushed to `strings` before being published in `syms` (AppendVec
        // publishes with release ordering and `get` reads with acquire).
        unsafe { self.strings.get(r) }
    }

    #[inline]
    pub fn pair(&self, p: u32) -> [u32; 2] {
        self.pairs.get(p as usize).expect("pair")
    }

    #[inline]
    fn label_set_bytes(&self, rec: &Record) -> &[u8] {
        // SAFETY: `labels_ref` was pushed to `label_sets` before the record was published in
        // `records` (release/acquire through AppendVec).
        unsafe { self.label_sets.get(rec.labels_ref) }
    }

    /// Decodes the pair ids of a series' labels (canonical order) into `out`.
    pub fn pair_ids(&self, head_ref: u32, out: &mut Vec<u32>) {
        let rec = self.record(head_ref);
        decode_pair_ids(self.label_set_bytes(&rec), out);
    }

    /// Appends the series' labels to `out` as (name, value) slices borrowed from the head.
    pub fn labels<'a>(&'a self, head_ref: u32, out: &mut Vec<Label<'a>>) {
        let rec = self.record(head_ref);
        let mut r = Reader::new(self.label_set_bytes(&rec));
        let mut prev = 0i64;
        while !r.is_empty() {
            prev += r.varint().expect("label set encoding");
            let [n, v] = self.pair(prev as u32);
            out.push((self.sym_bytes(n), self.sym_bytes(v)));
        }
    }

    fn matches(&self, rec: &Record, labels: &[Label<'_>]) -> bool {
        let mut r = Reader::new(self.label_set_bytes(rec));
        let mut prev = 0i64;
        for (n, v) in labels {
            if r.is_empty() {
                return false;
            }
            prev += r.varint().expect("label set encoding");
            let [ns, vs] = self.pair(prev as u32);
            if self.sym_bytes(ns) != *n || self.sym_bytes(vs) != *v {
                return false;
            }
        }
        r.is_empty()
    }

    /// Looks up a canonical label set.
    pub fn get(&self, labels: &[Label<'_>], hash: u64) -> Option<Resolved> {
        let shard = self.series[series_shard(hash)].read();
        self.find_in(&shard, labels, hash)
    }

    fn find_in(&self, table: &HashTable<u32>, labels: &[Label<'_>], hash: u64) -> Option<Resolved> {
        table
            .find(hash, |&hr| {
                let rec = self.record(hr);
                rec.label_hash == hash && self.matches(&rec, labels)
            })
            .map(|&hr| Resolved {
                head_ref: hr,
                series_id: self.record(hr).series_id,
            })
    }

    /// Looks up or creates a series. On creation `on_create(series_id)` runs while the shard is
    /// locked, before the series becomes visible to any other lookup; it must durably order the
    /// definition (append the `SeriesDef` WAL frame). `id` chooses the series id: `None`
    /// allocates the next local id.
    pub fn get_or_create<E>(
        &self,
        labels: &[Label<'_>],
        hash: u64,
        id: Option<u64>,
        on_create: impl FnOnce(u64) -> Result<(), E>,
    ) -> Result<(Resolved, bool), E> {
        if let Some(r) = self.get(labels, hash) {
            return Ok((r, false));
        }
        let mut shard = self.series[series_shard(hash)].write();
        if let Some(r) = self.find_in(&shard, labels, hash) {
            return Ok((r, false));
        }
        let series_id = match id {
            Some(id) => {
                self.bump_next_local(id + 1);
                id
            }
            None => self.next_local.fetch_add(1, Ordering::SeqCst),
        };
        on_create(series_id)?;
        let mut pair_ids: Vec<u32> = Vec::with_capacity(labels.len());
        for (n, v) in labels {
            let ns = self.intern(n);
            let vs = self.intern(v);
            pair_ids.push(self.intern_pair(ns, vs));
        }
        let mut enc = Vec::with_capacity(labels.len() * 2);
        let mut prev = 0i64;
        for &p in &pair_ids {
            put_varint(&mut enc, i64::from(p) - prev);
            prev = i64::from(p);
        }
        let labels_ref = self.label_sets.push(&enc);
        let head_ref = self.records.writer().push(Record {
            series_id,
            label_hash: hash,
            labels_ref,
        });
        let head_ref = u32::try_from(head_ref).expect("more than 2^32 series in the head");
        // Postings first, then the hash table: once another writer can resolve this series (and
        // get its samples acknowledged), selectors already find it.
        for &p in &pair_ids {
            let mut ps = self.postings[p as usize % POSTING_SHARDS].lock();
            let slot = p as usize / POSTING_SHARDS;
            if ps.len() <= slot {
                ps.resize_with(slot + 1, RoaringBitmap::new);
            }
            ps[slot].insert(head_ref);
        }
        shard.insert_unique(hash, head_ref, |&hr| self.record(hr).label_hash);
        drop(shard);
        Ok((
            Resolved {
                head_ref,
                series_id,
            },
            true,
        ))
    }

    fn intern(&self, b: &[u8]) -> u32 {
        let h = xxh3_64(b);
        let mut idx = self.sym_index[intern_shard(h)].lock();
        if let Some(&s) = idx.find(h, |&s| self.sym_bytes(s) == b) {
            return s;
        }
        let r = self.strings.push(b);
        let sym = u32::try_from(self.syms.writer().push(r)).expect("more than 2^32 strings");
        idx.insert_unique(h, sym, |&s| xxh3_64(self.sym_bytes(s)));
        sym
    }

    /// Returns the sym of an existing string.
    pub fn find_sym(&self, b: &[u8]) -> Option<u32> {
        let h = xxh3_64(b);
        let idx = self.sym_index[intern_shard(h)].lock();
        idx.find(h, |&s| self.sym_bytes(s) == b).copied()
    }

    fn intern_pair(&self, n: u32, v: u32) -> u32 {
        let h = pair_hash(n, v);
        let mut idx = self.pair_index[intern_shard(h)].lock();
        if let Some(&p) = idx.find(h, |&p| self.pair(p) == [n, v]) {
            return p;
        }
        let p = u32::try_from(self.pairs.writer().push([n, v])).expect("more than 2^32 pairs");
        // Register the value under its name before the pair becomes findable, so a regex over
        // the name's values sees every pair another writer can reuse.
        self.name_values.lock().entry(n).or_default().push(p);
        idx.insert_unique(h, p, |&p| {
            let [a, b] = self.pair(p);
            pair_hash(a, b)
        });
        drop(idx);
        p
    }

    pub fn find_pair(&self, name: &[u8], value: &[u8]) -> Option<u32> {
        let n = self.find_sym(name)?;
        let v = self.find_sym(value)?;
        let h = pair_hash(n, v);
        let idx = self.pair_index[intern_shard(h)].lock();
        idx.find(h, |&p| self.pair(p) == [n, v]).copied()
    }

    /// Postings (head refs) of one pair.
    pub fn postings(&self, pair: u32) -> RoaringBitmap {
        let ps = self.postings[pair as usize % POSTING_SHARDS].lock();
        ps.get(pair as usize / POSTING_SHARDS)
            .cloned()
            .unwrap_or_default()
    }

    /// Pairs whose name is `name`.
    pub fn pairs_of_name(&self, name: &[u8]) -> Vec<u32> {
        match self.find_sym(name) {
            Some(n) => self.name_values.lock().get(&n).cloned().unwrap_or_default(),
            None => Vec::new(),
        }
    }

    /// All label names that occur in the head.
    pub fn label_names(&self) -> Vec<Vec<u8>> {
        let syms: Vec<u32> = self.name_values.lock().keys().copied().collect();
        let mut v: Vec<Vec<u8>> = syms
            .into_iter()
            .map(|s| self.sym_bytes(s).to_vec())
            .collect();
        v.sort();
        v
    }

    /// All head refs.
    pub fn all(&self) -> RoaringBitmap {
        let n = self.records.len() as u32;
        let mut b = RoaringBitmap::new();
        if n > 0 {
            b.insert_range(0..n);
        }
        b
    }

    /// Shared read guard over one series shard (for tests of lock behaviour).
    pub fn shard_guard(&self, hash: u64) -> RwLockReadGuard<'_, HashTable<u32>> {
        self.series[series_shard(hash)].read()
    }

    /// Approximate bytes allocated by head structures (excluding hash-table internals).
    pub fn allocated_bytes(&self) -> usize {
        let mut n = self.strings.allocated_bytes()
            + self.syms.allocated_bytes()
            + self.pairs.allocated_bytes()
            + self.label_sets.allocated_bytes()
            + self.records.allocated_bytes();
        for s in self.series.iter() {
            n += s.read().capacity() * 5;
        }
        for p in self.postings.iter() {
            n += p.lock().iter().map(|b| b.serialized_size()).sum::<usize>();
        }
        n
    }
}

fn decode_pair_ids(enc: &[u8], out: &mut Vec<u32>) {
    out.clear();
    let mut r = Reader::new(enc);
    let mut prev = 0i64;
    while !r.is_empty() {
        prev += r.varint().expect("label set encoding");
        out.push(prev as u32);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::labels::{canonicalize, hash};
    use std::sync::Arc;

    fn ls(pairs: &[(&'static str, String)]) -> Vec<(Vec<u8>, Vec<u8>)> {
        pairs
            .iter()
            .map(|(n, v)| (n.as_bytes().to_vec(), v.as_bytes().to_vec()))
            .collect()
    }

    fn borrow(v: &[(Vec<u8>, Vec<u8>)]) -> Vec<Label<'_>> {
        let mut l: Vec<Label<'_>> = v.iter().map(|(n, v)| (&n[..], &v[..])).collect();
        canonicalize(&mut l).unwrap();
        l
    }

    #[test]
    fn create_lookup_decode_postings() {
        let h = Head::new();
        let mut created = Vec::new();
        for i in 0..2000u32 {
            let owned = ls(&[
                ("__name__", format!("m{}", i % 7)),
                ("job", "j".into()),
                ("series_id", format!("{i}")),
            ]);
            let l = borrow(&owned);
            let hh = hash(l.iter().copied());
            let (r, new) = h.get_or_create::<()>(&l, hh, None, |_| Ok(())).unwrap();
            assert!(new);
            assert_eq!(r.series_id, i as u64);
            let (r2, new2) = h
                .get_or_create::<()>(&l, hh, None, |_| panic!("no second create"))
                .unwrap();
            assert!(!new2);
            assert_eq!(r, r2);
            created.push((owned, r));
        }
        for (owned, r) in &created {
            let l = borrow(owned);
            assert_eq!(h.get(&l, hash(l.iter().copied())), Some(*r));
            let mut out = Vec::new();
            h.labels(r.head_ref, &mut out);
            assert_eq!(out, l);
        }
        // A label set that differs only in a value is a different series.
        let owned = ls(&[
            ("__name__", "m1".into()),
            ("job", "j".into()),
            ("series_id", "x".into()),
        ]);
        let l = borrow(&owned);
        assert_eq!(h.get(&l, hash(l.iter().copied())), None);
        // Forced hash collision: same hash, different labels must not match.
        let l1 = borrow(&created[0].0);
        assert_eq!(
            h.get(&l1, hash(borrow(&created[1].0).iter().copied())),
            None
        );
        let job = h.find_pair(b"job", b"j").unwrap();
        assert_eq!(h.postings(job).len(), 2000);
        let m3 = h.find_pair(b"__name__", b"m3").unwrap();
        assert_eq!(
            h.postings(m3).len(),
            (0..2000).filter(|i| i % 7 == 3).count() as u64
        );
        assert_eq!(h.pairs_of_name(b"__name__").len(), 7);
        assert_eq!(
            h.label_names(),
            vec![b"__name__".to_vec(), b"job".to_vec(), b"series_id".to_vec()]
        );
    }

    #[test]
    fn concurrent_get_or_create_creates_each_series_once() {
        let h = Arc::new(Head::new());
        let creates = Arc::new(AtomicU64::new(0));
        let mut ts = Vec::new();
        for t in 0..8 {
            let h = h.clone();
            let creates = creates.clone();
            ts.push(std::thread::spawn(move || {
                for k in 0..5000u32 {
                    let i = (k * 7 + t * 13) % 5000;
                    let owned = ls(&[("a", format!("{}", i % 10)), ("b", format!("{i}"))]);
                    let l = borrow(&owned);
                    let (r, _) = h
                        .get_or_create::<()>(&l, hash(l.iter().copied()), None, |_| {
                            creates.fetch_add(1, Ordering::SeqCst);
                            Ok(())
                        })
                        .unwrap();
                    let mut out = Vec::new();
                    h.labels(r.head_ref, &mut out);
                    assert_eq!(out, l);
                }
            }));
        }
        for t in ts {
            t.join().unwrap();
        }
        assert_eq!(creates.load(Ordering::SeqCst), 5000);
        assert_eq!(h.num_series(), 5000);
    }
}
