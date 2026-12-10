use super::{part_name, DiscoveryBudget, DiskParts, Head, Matcher, MetadataSelection, Store};
use crate::Result;
use hourwing_faultfs::{File, Fs};
use std::ops::RangeInclusive;
use std::sync::Arc;

/// The resident index and sample bounds of one published read view.
pub struct HeadStatus {
    head: Arc<Head>,
    pub num_series: usize,
    last_ref: Option<u32>,
    pair_count: usize,
    pub page_count: u64,
    pub min_time: i64,
    pub max_time: i64,
}

impl HeadStatus {
    pub(super) fn new(head: Arc<Head>, num_series: usize, pair_count: usize) -> Self {
        Self {
            head,
            num_series,
            last_ref: num_series.checked_sub(1).map(|last| last as u32),
            pair_count,
            page_count: 0,
            min_time: i64::MAX,
            max_time: i64::MIN,
        }
    }

    /// One entry per label pair, with the number of series at the snapshot cut.
    pub fn postings(&self) -> impl Iterator<Item = (&[u8], &[u8], u64)> {
        (0..self.pair_count).map(move |pair| {
            let pair = pair as u32;
            let [name, value] = self.head.pair(pair);
            (
                self.head.sym_bytes(name),
                self.head.sym_bytes(value),
                self.posting_count_at(pair),
            )
        })
    }

    /// Number of resident series with this label pair at the snapshot cut.
    pub fn posting_count(&self, name: &[u8], value: &[u8]) -> u64 {
        if self.pair_count == 0 || name.is_empty() || value.is_empty() {
            return 0;
        }
        self.head
            .find_pair(name, value)
            .map_or(0, |pair| self.posting_count_at(pair))
    }

    fn posting_count_at(&self, pair: u32) -> u64 {
        // Later ingests append local series references and pairs to the pinned head.
        if pair as usize >= self.pair_count {
            return 0;
        }
        self.last_ref
            .map_or(0, |last| self.head.posting_count_through(pair, last))
    }

    pub(super) fn include_times(&mut self, min: i64, max: i64) {
        self.min_time = self.min_time.min(min);
        self.max_time = self.max_time.max(max);
    }
}

/// One manifest-published part. Times are inclusive millisecond sample bounds.
pub struct PersistedPart {
    pub id: String,
    pub seq: u64,
    pub version: u64,
    pub min_time: i64,
    pub max_time: i64,
    pub gen_lo: u64,
    pub gen_hi: u64,
    pub num_series: u64,
    pub num_samples: u64,
    pub num_float_samples: u64,
    pub num_histogram_samples: u64,
    pub page_count: u64,
    pub size_bytes: u64,
}

/// Pins the parts published by one manifest, in day and generation order.
pub struct PersistedPartView<Fl: File> {
    parts: Arc<DiskParts<Fl>>,
}

impl<Fl: File> PersistedPartView<Fl> {
    /// Read and verify every published index block and sample page.
    pub fn verify(&self) -> Result<()> {
        for part in self.parts.values().flatten() {
            part.verify()?;
        }
        Ok(())
    }

    pub fn iter(&self) -> impl Iterator<Item = PersistedPart> + '_ {
        self.parts.values().flatten().map(|p| {
            let seq = p.seq.expect("disk part has a sequence");
            PersistedPart {
                id: part_name(seq),
                seq,
                version: p.meta.version(),
                min_time: p.meta.min_ts,
                max_time: p.meta.max_ts,
                gen_lo: p.meta.gen_lo,
                gen_hi: p.meta.gen_hi,
                // A builder counts one run per distinct series before splitting it across pages.
                num_series: p.meta.n_runs,
                num_samples: p.meta.n_samples,
                num_float_samples: p.meta.n_samples - p.meta.n_histograms,
                num_histogram_samples: p.meta.n_histograms,
                page_count: p.meta.page_count(),
                size_bytes: p.size,
            }
        })
    }
}

impl<F: Fs + Clone + 'static> Store<F> {
    /// The installed seed's exclusive WAL cut, preserved across later checkpoints.
    pub fn successor_seed_cut(&self) -> Option<u64> {
        let state = self.inner.state.lock();
        state
            .manifest
            .successor
            .map(|_| state.manifest.successor_seed_cut)
    }

    pub fn head_status(&self) -> HeadStatus {
        self.read_view().head_status()
    }

    /// Capture the currently published parts for iteration outside the state lock.
    pub fn persisted_part_view(&self) -> PersistedPartView<F::File> {
        PersistedPartView {
            parts: self.inner.state.lock().disk.clone(),
        }
    }

    pub fn persisted_parts(&self) -> Vec<PersistedPart> {
        self.persisted_part_view().iter().collect()
    }

    /// Selects published series with at least one real sample in the inclusive range.
    pub fn discover_metadata(
        &self,
        selectors: &[Vec<Matcher>],
        range: RangeInclusive<i64>,
        max_series: u64,
        scan_rows: usize,
    ) -> Result<MetadataSelection> {
        self.read_view().discover_metadata(
            selectors,
            range,
            &mut DiscoveryBudget::new(max_series, scan_rows),
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::part::MS_PER_DAY;
    use crate::store::{encode_series_def, Batch, StoreConfig, KIND_SERIES_DEF};
    use crate::Error;
    use hourwing_faultfs::RealFs;

    #[test]
    fn persisted_part_view_keeps_manifest_order_across_checkpoint_merge_and_reopen() {
        let dir = tempfile::tempdir().unwrap();
        let cfg = StoreConfig {
            background: false,
            ..StoreConfig::default()
        };
        let store = Store::open(RealFs::default(), dir.path(), cfg.clone()).unwrap();
        let ingest = |times: &[i64]| {
            let mut batch = Batch::default();
            batch.push_series(
                [(b"job".as_slice(), b"api".as_slice())],
                times.iter().map(|&ts| (ts, 1.0)),
            );
            store.ingest(&mut batch).unwrap();
        };
        ingest(&[MS_PER_DAY]);
        assert!(store.seal().unwrap());
        let empty = store.persisted_part_view();
        assert!(store.checkpoint().unwrap());
        let first = store.persisted_part_view();
        let head = store.head_status();

        ingest(&[-1, 2, MS_PER_DAY + 1]);
        assert!(store.checkpoint().unwrap());
        let before_merge = store.persisted_part_view();
        let times = |view: &PersistedPartView<_>| {
            view.iter()
                .map(|p| (p.min_time, p.max_time))
                .collect::<Vec<_>>()
        };
        assert_eq!(store.merge(true).unwrap(), 1);
        store.close().unwrap();
        drop(store);

        let reopened = Store::open(RealFs::default(), dir.path(), cfg).unwrap();
        assert_eq!(empty.iter().count(), 0);
        assert_eq!(times(&first), [(MS_PER_DAY, MS_PER_DAY)]);
        assert_eq!(
            times(&before_merge),
            [
                (-1, -1),
                (2, 2),
                (MS_PER_DAY, MS_PER_DAY),
                (MS_PER_DAY + 1, MS_PER_DAY + 1)
            ]
        );
        assert_eq!(
            times(&reopened.persisted_part_view()),
            [(-1, -1), (2, 2), (MS_PER_DAY, MS_PER_DAY + 1)]
        );
        assert_eq!(head.posting_count(b"job", b"api"), 1);
        assert_eq!((head.min_time, head.max_time), (MS_PER_DAY, MS_PER_DAY));
        let head = reopened.head_status();
        assert_eq!((head.min_time, head.max_time), (-1, MS_PER_DAY + 1));
    }

    #[test]
    fn discovery_requires_samples_even_for_a_replayed_definition() {
        let dir = tempfile::tempdir().unwrap();
        let cfg = StoreConfig {
            background: false,
            ..StoreConfig::default()
        };
        let store = Store::open(RealFs::default(), dir.path(), cfg.clone()).unwrap();
        let mut payload = Vec::new();
        let orphan = [(b"__name__".as_slice(), b"orphan".as_slice())];
        encode_series_def(0, &orphan, &mut payload);
        let lsn = store
            .inner
            .wal
            .append_payload(KIND_SERIES_DEF, 0, 0, &payload)
            .unwrap();
        store.wait_durable(lsn).unwrap();
        drop(store);
        let store = Store::open(RealFs::default(), dir.path(), cfg).unwrap();
        assert_eq!(store.head_status().num_series, 1);
        let all = i64::MIN..=i64::MAX;
        assert!(store
            .discover_metadata(&[], all.clone(), 1, 0)
            .unwrap()
            .iter()
            .next()
            .is_none());

        let mut batch = Batch::default();
        batch.push_series(orphan, [(1001, 1.0)]);
        store
            .wait_durable(store.ingest(&mut batch).unwrap().unwrap())
            .unwrap();
        assert!(matches!(
            store.discover_metadata(&[], all.clone(), 0, 1),
            Err(Error::ReadLimit(_))
        ));
        assert!(matches!(
            store.discover_metadata(&[], all.clone(), 1, 0),
            Err(Error::ReadLimit(_))
        ));
        assert_eq!(
            store
                .discover_metadata(&[], all, 1, 1)
                .unwrap()
                .iter()
                .count(),
            1
        );
    }
}
