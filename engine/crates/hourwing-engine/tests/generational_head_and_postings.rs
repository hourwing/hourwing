// SPDX-License-Identifier: Apache-2.0
//! Empirical integration, high-churn memory convergence, single-partition `pread` spy,
//! `FaultFs`/`CrashFs` crash recovery, and full in-memory oracle differential tests for
//! [`hourwing_engine::generational_head`] and [`hourwing_engine::chunked_postings`].

use hourwing_engine::chunked_postings::{
    ChunkedPostingsConfig, ChunkedPostingsIndex, RegexMatcherPlan, RegexPlanKind,
};
use hourwing_engine::error::Error;
use hourwing_engine::generational_head::{
    GenerationalHead, GenerationalHeadConfig, ResolutionSource,
};
use hourwing_engine::labels::{canonicalize, Label};
use hourwing_engine::query::{parse_discovery_selector, parse_selector, Matcher, Op};
use hourwing_faultfs::{
    protocol::ensure_dir_durable, Action, CrashFs, DirEntry, FaultFs, File, Fs, LockGuard,
    Metadata, Op as FsOp, Open, PathMatch, RealFs, Rule,
};
use hourwing_tablet_contract::{SeriesId, SlotId, SlotRange};
use parking_lot::Mutex;
use std::collections::{BTreeMap, BTreeSet};
use std::io;
use std::path::{Path, PathBuf};
use std::sync::Arc;

// ============================================================================
// Spy Filesystem Wrapper: Records Per-File pread Calls & Bytes Read
// ============================================================================

#[derive(Default, Debug)]
struct ReadSpyState {
    reads_by_file: BTreeMap<String, (u64, u64)>, // file_name -> (read_calls, bytes_read)
}

impl ReadSpyState {
    fn clear(&mut self) {
        self.reads_by_file.clear();
    }

    fn record(&mut self, file_name: &str, bytes: usize) {
        let entry = self
            .reads_by_file
            .entry(file_name.to_string())
            .or_insert((0, 0));
        entry.0 += 1;
        entry.1 += bytes as u64;
    }

    fn partition_reads(&self) -> Vec<(String, u64, u64)> {
        self.reads_by_file
            .iter()
            .filter(|(name, &(_, bytes))| name.starts_with("idpart-") && bytes > 0)
            .map(|(n, &(calls, bytes))| (n.clone(), calls, bytes))
            .collect()
    }
}

#[derive(Clone)]
struct ReadSpyFs<F: Fs + Clone> {
    inner: F,
    spy: Arc<Mutex<ReadSpyState>>,
}

impl<F: Fs + Clone> ReadSpyFs<F> {
    fn new(inner: F) -> (Self, Arc<Mutex<ReadSpyState>>) {
        let spy = Arc::new(Mutex::new(ReadSpyState::default()));
        (
            Self {
                inner,
                spy: spy.clone(),
            },
            spy,
        )
    }
}

struct ReadSpyFile<Fl: File> {
    inner: Fl,
    file_name: String,
    spy: Arc<Mutex<ReadSpyState>>,
}

impl<Fl: File> File for ReadSpyFile<Fl> {
    fn read_at(&self, buf: &mut [u8], offset: u64) -> io::Result<usize> {
        let n = self.inner.read_at(buf, offset)?;
        self.spy.lock().record(&self.file_name, n);
        Ok(n)
    }

    fn write_at(&self, buf: &[u8], offset: u64) -> io::Result<usize> {
        self.inner.write_at(buf, offset)
    }

    fn append(&self, buf: &[u8]) -> io::Result<usize> {
        self.inner.append(buf)
    }

    fn set_len(&self, len: u64) -> io::Result<()> {
        self.inner.set_len(len)
    }

    fn fallocate(&self, offset: u64, len: u64) -> io::Result<()> {
        self.inner.fallocate(offset, len)
    }

    fn sync_data(&self) -> io::Result<()> {
        self.inner.sync_data()
    }

    fn sync_all(&self) -> io::Result<()> {
        self.inner.sync_all()
    }

    fn metadata(&self) -> io::Result<Metadata> {
        self.inner.metadata()
    }

    fn persist_torn(&self, prefix: &[u8], offset: Option<u64>) -> io::Result<()> {
        self.inner.persist_torn(prefix, offset)
    }
}

impl<F: Fs + Clone> Fs for ReadSpyFs<F> {
    type File = ReadSpyFile<F::File>;

    fn open(&self, path: &Path, flags: Open) -> io::Result<Self::File> {
        let inner = self.inner.open(path, flags)?;
        let file_name = path
            .file_name()
            .and_then(|n| n.to_str())
            .unwrap_or("")
            .to_string();
        Ok(ReadSpyFile {
            inner,
            file_name,
            spy: self.spy.clone(),
        })
    }

    fn rename(&self, from: &Path, to: &Path) -> io::Result<()> {
        self.inner.rename(from, to)
    }

    fn unlink(&self, path: &Path) -> io::Result<()> {
        self.inner.unlink(path)
    }

    fn mkdir(&self, path: &Path) -> io::Result<()> {
        self.inner.mkdir(path)
    }

    fn read_dir(&self, path: &Path) -> io::Result<Vec<DirEntry>> {
        self.inner.read_dir(path)
    }

    fn sync_dir(&self, path: &Path) -> io::Result<()> {
        self.inner.sync_dir(path)
    }

    fn metadata(&self, path: &Path) -> io::Result<Metadata> {
        self.inner.metadata(path)
    }

    fn lock_exclusive(&self, path: &Path) -> io::Result<LockGuard> {
        self.inner.lock_exclusive(path)
    }
}

fn build_churn_labels(idx: usize) -> Vec<(Vec<u8>, Vec<u8>)> {
    vec![
        (
            b"__name__".to_vec(),
            b"hw_pod_cpu_usage_seconds_total".to_vec(),
        ),
        (
            b"cluster".to_vec(),
            format!("cls-{:02}", idx % 8).into_bytes(),
        ),
        (
            b"namespace".to_vec(),
            format!("ns-{:02}", idx % 32).into_bytes(),
        ),
        (b"pod".to_vec(), format!("pod-worker-{idx:06}").into_bytes()),
        (
            b"service".to_vec(),
            format!("svc-{:02}", idx % 16).into_bytes(),
        ),
    ]
}

fn as_borrowed(owned: &[(Vec<u8>, Vec<u8>)]) -> Vec<Label<'_>> {
    owned
        .iter()
        .map(|(k, v)| (k.as_slice(), v.as_slice()))
        .collect()
}

// ============================================================================
// Test 1 & 2: 10-Window High-Churn Memory Convergence + 1,000 Cold Returns
// ============================================================================

#[test]
fn ten_windows_high_churn_memory_converges_and_thousand_cold_series_probe_single_partition() {
    let td = tempfile::tempdir().expect("tempdir");
    let head_dir = td.path().join("gen_head");
    let (spy_fs, spy) = ReadSpyFs::new(RealFs::default());

    let cfg = GenerationalHeadConfig {
        partition_count: 64,
        slot_range: SlotRange::new(0, 511).expect("slot range"),
    };
    let head = GenerationalHead::open(spy_fs, &head_dir, cfg).expect("open GenerationalHead");

    let window_span_ms = 3_600_000i64;
    let active_per_window = 5_000usize;
    let churn_per_window = 2_500usize;
    let num_windows = 10usize;

    let mut assigned_ids: BTreeMap<(u32, usize), SeriesId> = BTreeMap::new();
    let mut post_evict_bytes: Vec<usize> = Vec::with_capacity(num_windows);

    for w in 0..num_windows {
        let ts_ms = (w as i64 + 1) * window_span_ms;
        let start_idx = w * churn_per_window;
        let end_idx = start_idx + active_per_window;

        for idx in start_idx..end_idx {
            // Split across two scopes (`2` and `3`) to verify multi-scope generational eviction too.
            let scope_id = if idx % 5 == 0 { 3u32 } else { 2u32 };
            let owned = build_churn_labels(idx);
            let borrowed = as_borrowed(&owned);
            let res = head
                .resolve_or_allocate(scope_id, None, &borrowed, ts_ms)
                .expect("resolve_or_allocate");

            if w > 0 && idx < w * churn_per_window + (active_per_window - churn_per_window) {
                let prev_sid = assigned_ids[&(scope_id, idx)];
                assert_eq!(res.series_id, prev_sid, "active series must keep SeriesId");
                assert_eq!(res.source, ResolutionSource::HotHit);
            } else {
                assert!(matches!(
                    res.source,
                    ResolutionSource::NewlyAllocated { .. }
                ));
                assert!(assigned_ids
                    .insert((scope_id, idx), res.series_id)
                    .is_none());
            }
        }

        if w > 0 {
            // Before eviction, hot table temporarily holds 5,000 + 2,500 = 7,500 series.
            assert_eq!(
                head.active_series_count(),
                active_per_window + churn_per_window
            );
        } else {
            assert_eq!(head.active_series_count(), active_per_window);
        }

        let report = head
            .rotate_and_evict_before(ts_ms)
            .expect("rotate_and_evict_before");
        if w == 0 {
            assert_eq!(report.evicted_series, 0);
        } else {
            assert_eq!(report.evicted_series, churn_per_window);
            assert!(
                report.resident_bytes_after < report.resident_bytes_before,
                "window {w}: eviction must shrink resident memory ({} -> {})",
                report.resident_bytes_before,
                report.resident_bytes_after
            );
        }
        assert_eq!(report.retained_active_series, active_per_window);
        assert_eq!(head.active_series_count(), active_per_window);

        post_evict_bytes.push(head.resident_memory_bytes());
    }

    // Cumulative historical unique series = 5,000 + 9 * 2,500 = 27,500 (5.5x active 5,000!).
    let total_historical = active_per_window + (num_windows - 1) * churn_per_window;
    assert_eq!(total_historical, 27_500);
    assert_eq!(assigned_ids.len(), 27_500);
    assert_eq!(head.cold_indexed_series_count(), 22_500);
    assert_eq!(head.active_series_count(), 5_000);

    let min_mem = *post_evict_bytes.iter().min().expect("non-empty");
    let max_mem = *post_evict_bytes.iter().max().expect("non-empty");
    let fluctuation = (max_mem - min_mem) as f64 / (min_mem as f64);
    println!(
        "10-window churn convergence (active=5000, cumulative=27500): min={min_mem} B, max={max_mem} B, fluctuation={:.2}%, curve={post_evict_bytes:?}",
        fluctuation * 100.0
    );
    assert!(
        fluctuation <= 0.15,
        "resident_memory_bytes across 10 churn windows (5.5x cumulative series) must fluctuate <= 15%, got {:.2}%: {post_evict_bytes:?}",
        fluctuation * 100.0
    );

    // Cross-tenant isolation check on identical labels before cold return probe:
    // Scope 99 with identical labels to `idx = 0` must NOT steal Scope 3's cold `SeriesId`!
    let tenant_labels = build_churn_labels(0);
    let tenant_res = head
        .resolve_or_allocate(99, None, &as_borrowed(&tenant_labels), 99_000_000)
        .expect("tenant 99 allocate");
    assert!(matches!(
        tenant_res.source,
        ResolutionSource::NewlyAllocated { .. }
    ));
    assert_ne!(tenant_res.series_id, assigned_ids[&(3, 0)]);

    // 1,000 evicted historical series spanning all 9 evicted generations (indices `0..22,500`)
    // return to ingest: verify 100% recover exact original `SeriesId` AND each cold probe reads
    // ONLY 1 hash partition file (`0` bytes from all other 63 partitions!).
    let return_ts = 50 * window_span_ms;
    let mut recovered_count = 0usize;
    for k in 0..1_000usize {
        // Spread evenly across `0..22,500` covering every evicted generation `w = 0..8`.
        let idx = k * 22 + (k % 17);
        assert!(idx < 22_500);
        let scope_id = if idx % 5 == 0 { 3u32 } else { 2u32 };
        let expected_sid = assigned_ids[&(scope_id, idx)];
        let owned = build_churn_labels(idx);
        let borrowed = as_borrowed(&owned);

        spy.lock().clear();
        let res = head
            .resolve_or_allocate(scope_id, None, &borrowed, return_ts)
            .expect("cold return resolve");
        assert_eq!(
            res.series_id, expected_sid,
            "evicted series idx={idx} in scope={scope_id} must recover original SeriesId"
        );
        let part_id = match res.source {
            ResolutionSource::ColdRecovered { partition_id } => partition_id,
            other => panic!("expected ColdRecovered for idx={idx}, got {other:?}"),
        };

        let part_reads = spy.lock().partition_reads();
        assert_eq!(
            part_reads.len(),
            1,
            "cold probe for idx={idx} must read at most 1 partition file, got {part_reads:?}"
        );
        let expected_prefix = format!("idpart-{part_id:03}-");
        assert!(
            part_reads[0].0.starts_with(&expected_prefix),
            "expected read on {expected_prefix}*, got {}",
            part_reads[0].0
        );
        recovered_count += 1;
    }
    assert_eq!(recovered_count, 1_000);

    // Subsequent hot hit on a recovered series performs ZERO disk reads!
    spy.lock().clear();
    let hot_again = head
        .resolve_or_allocate(
            3,
            None,
            &as_borrowed(&build_churn_labels(0)),
            return_ts + 1_000,
        )
        .expect("hot hit");
    assert_eq!(hot_again.source, ResolutionSource::HotHit);
    assert_eq!(hot_again.series_id, assigned_ids[&(3, 0)]);
    assert!(spy.lock().reads_by_file.is_empty());

    // Brand-new series probe reads at most 1 partition file and allocates `max_local_id + 1`.
    let persisted_max_slot7 = head.max_local_id(SlotId(7));
    spy.lock().clear();
    let brand_new = head
        .resolve_or_allocate(
            2,
            Some(SlotId(7)),
            &as_borrowed(&build_churn_labels(999_999)),
            return_ts,
        )
        .expect("brand new");
    assert!(matches!(
        brand_new.source,
        ResolutionSource::NewlyAllocated { .. }
    ));
    assert_eq!(brand_new.series_id.local(), persisted_max_slot7 + 1);
    assert!(spy.lock().partition_reads().len() <= 1);
    drop(head);

    // Cold reopen with 256-partition mismatch must fail, while matching 64-partition config succeeds
    // and preserves both cold identities and persisted per-slot `max_local_id` watermarks!
    assert!(GenerationalHead::open(
        RealFs::default(),
        &head_dir,
        GenerationalHeadConfig {
            partition_count: 256,
            slot_range: cfg.slot_range,
        }
    )
    .is_err());

    let reopened =
        GenerationalHead::open(RealFs::default(), &head_dir, cfg).expect("cold reopen head");
    assert_eq!(reopened.cold_indexed_series_count(), 22_500);
    assert_eq!(reopened.max_local_id(SlotId(7)), persisted_max_slot7);

    // Re-evicting already-cold series after cold reopen deduplicates cleanly without bloating cold count!
    let r_probe = reopened
        .resolve_or_allocate(2, None, &as_borrowed(&build_churn_labels(1)), return_ts)
        .expect("cold probe after reopen");
    assert_eq!(r_probe.series_id, assigned_ids[&(2, 1)]);
    assert!(matches!(
        r_probe.source,
        ResolutionSource::ColdRecovered { .. }
    ));
    reopened
        .rotate_and_evict_before(return_ts + 1)
        .expect("re-evict");
    assert_eq!(reopened.cold_indexed_series_count(), 22_500);
}

// ============================================================================
// Test 3: CrashFs Power-Loss Enumeration & FaultFs / Corruption Rejection
// ============================================================================

#[test]
fn crashfs_and_faultfs_recovery_preserves_cold_identities_and_sealed_postings() {
    let crash = CrashFs::new();
    let root = Path::new("/tablet");
    ensure_dir_durable(&crash, root).expect("ensure root");
    let head_dir = root.join("id_index");
    let post_dir = root.join("postings");

    let head_cfg = GenerationalHeadConfig {
        partition_count: 256,
        slot_range: SlotRange::new(0, 127).expect("range"),
    };
    let post_cfg = ChunkedPostingsConfig {
        window_span_ms: 60_000,
        max_cache_bytes: 64 << 10,
    };

    let head = GenerationalHead::open(crash.clone(), &head_dir, head_cfg).expect("open head");
    let postings =
        ChunkedPostingsIndex::open(crash.clone(), &post_dir, post_cfg).expect("open postings");

    crash.start_recording(128).expect("start_recording");

    // Choose 4 series in w0 (`<= 4` partition creations per flush keeps `2^k` CrashFs namespace
    // combinations comfortably within `CrashFs`'s 128-step / 4096-image model).
    let mut w0_series = Vec::new();
    for i in 0..4usize {
        let owned = build_churn_labels(i);
        let borrowed = as_borrowed(&owned);
        let res = head
            .resolve_or_allocate(2, Some(SlotId((i % 16) as u16)), &borrowed, 10_000)
            .expect("alloc w0");
        postings
            .record_series_at_timestamp(2, 10_000, res.series_id, &borrowed)
            .expect("rec post w0");
        w0_series.push((owned, res.series_id));
    }
    head.rotate_and_evict_before(60_000).expect("evict w0");
    let evict_w0_done_step = crash.steps().len();

    postings.seal_window(2, 0).expect("seal w0");
    let seal_w0_done_step = crash.steps().len();

    // Window 1: pick 2 series landing in the exact same hash partitions as w0 (exercising merge +
    // unlink of superseded `idpart-*` files!) plus 2 additional series, and re-seal postings!
    let target_part = hourwing_engine::generational_head::partition_for_hash(
        hourwing_engine::generational_head::encode_and_hash_canonical(
            &as_borrowed(&w0_series[0].0),
            &mut Vec::new(),
        ),
        head_cfg.partition_count,
    );
    let mut w1_indices = vec![4usize, 5usize];
    for cand in 6..5_000usize {
        let p = hourwing_engine::generational_head::partition_for_hash(
            hourwing_engine::generational_head::encode_and_hash_canonical(
                &as_borrowed(&build_churn_labels(cand)),
                &mut Vec::new(),
            ),
            head_cfg.partition_count,
        );
        if p == target_part {
            w1_indices.push(cand);
            if w1_indices.len() == 4 {
                break;
            }
        }
    }
    for &i in &w1_indices {
        let owned = build_churn_labels(i);
        let borrowed = as_borrowed(&owned);
        let res = head
            .resolve_or_allocate(2, Some(SlotId((i % 16) as u16)), &borrowed, 70_000)
            .expect("alloc w1");
        postings
            .record_series_at_timestamp(2, 70_000, res.series_id, &borrowed)
            .expect("rec post w1");
    }
    head.rotate_and_evict_before(120_000).expect("evict w1");
    postings.seal_window(2, 1).expect("seal w1");

    let steps = crash.steps();
    let mut tested_images = 0usize;
    let w0_expected_ids: Vec<SeriesId> = {
        let mut v: Vec<SeriesId> = w0_series.iter().map(|&(_, s)| s).collect();
        v.sort_unstable();
        v
    };
    let sel_all = parse_selector("hw_pod_cpu_usage_seconds_total").expect("parse selector");

    for (step_idx, step) in steps.iter().enumerate() {
        for img in step.crash_images(4096).expect("crash_images") {
            tested_images += 1;
            let fs_rec = img.recover();
            let r_head = GenerationalHead::open(fs_rec.clone(), &head_dir, head_cfg)
                .unwrap_or_else(|e| panic!("head recovery failed at step {step_idx}: {e}"));
            let r_post = ChunkedPostingsIndex::open(fs_rec, &post_dir, post_cfg)
                .unwrap_or_else(|e| panic!("postings recovery failed at step {step_idx}: {e}"));

            if step_idx >= evict_w0_done_step {
                assert!(r_head.cold_indexed_series_count() >= 4);
                for (owned, want_sid) in &w0_series {
                    let got = r_head
                        .resolve_or_allocate(2, None, &as_borrowed(owned), 200_000)
                        .expect("recover cold id");
                    assert_eq!(got.series_id, *want_sid);
                }
            }
            if step_idx >= seal_w0_done_step {
                let (got_w0, _) = r_post
                    .select_window_with_stats(2, 0, &sel_all)
                    .expect("query w0 after crash");
                assert_eq!(got_w0, w0_expected_ids);
            }
        }
    }
    assert!(
        tested_images > 40,
        "expected >40 CrashFs images, got {tested_images}"
    );

    // FaultFs SyncFailure injection + corruption detection on RealFs.
    let td = tempfile::tempdir().expect("tempdir");
    let f_head_dir = td.path().join("f_head");
    let f_post_dir = td.path().join("f_post");

    // Seed generation 1 cleanly on RealFs, then inject SyncFailure during generation 2.
    {
        let h = GenerationalHead::open(
            RealFs::default(),
            &f_head_dir,
            GenerationalHeadConfig::default(),
        )
        .expect("open h");
        for i in 0..20usize {
            h.resolve_or_allocate(
                2,
                Some(SlotId(1)),
                &as_borrowed(&build_churn_labels(i)),
                1_000,
            )
            .expect("seed");
        }
        h.rotate_and_evict_before(5_000).expect("seed evict");

        let p =
            ChunkedPostingsIndex::open(RealFs::default(), &f_post_dir, post_cfg).expect("open p");
        for i in 0..20usize {
            let sid = SeriesId::encode(SlotId(1), i as u64 + 1).expect("sid");
            p.record_series_in_window(2, 0, sid, &as_borrowed(&build_churn_labels(i)))
                .expect("rec");
        }
        p.seal_window(2, 0).expect("seed seal");
    }

    // Inject SyncAll failure on next flush -> fail-stop without corrupting generation 1!
    let fail_fs = FaultFs::new(
        RealFs::default(),
        19,
        vec![Rule {
            op: FsOp::SyncAll,
            path: PathMatch::Prefix(f_head_dir.clone()),
            action: Action::SyncFailure,
            nth: Some(66), // after open stabilization syncs, hit new partition write sync
            one_in: 1,
        }],
    )
    .expect("faultfs");
    let h_fail = GenerationalHead::open(fail_fs, &f_head_dir, GenerationalHeadConfig::default())
        .expect("open");
    for i in 100..200usize {
        h_fail
            .resolve_or_allocate(
                2,
                Some(SlotId(1)),
                &as_borrowed(&build_churn_labels(i)),
                6_000,
            )
            .expect("add");
    }
    let _ = h_fail.rotate_and_evict_before(10_000);
    drop(h_fail);

    let h_after = GenerationalHead::open(
        RealFs::default(),
        &f_head_dir,
        GenerationalHeadConfig::default(),
    )
    .expect("reopen after fault");
    assert!(h_after.cold_indexed_series_count() >= 20);
    drop(h_after);

    // Bit-flip corruption checks on `HWTPOST1` segment (header, middle payload/dict, footer).
    let seg_files: Vec<PathBuf> = std::fs::read_dir(&f_post_dir)
        .expect("read_dir")
        .map(|e| e.expect("entry").path())
        .filter(|p| {
            p.file_name()
                .and_then(|n| n.to_str())
                .is_some_and(|n| n.ends_with(".seg"))
        })
        .collect();
    assert_eq!(seg_files.len(), 1);
    let orig_seg = std::fs::read(&seg_files[0]).expect("read seg");
    for flip in [4usize, 50, orig_seg.len() / 2, orig_seg.len() - 3] {
        let mut bad = orig_seg.clone();
        bad[flip] ^= 0x20;
        std::fs::write(&seg_files[0], &bad).expect("write corrupt seg");
        let err = ChunkedPostingsIndex::open(RealFs::default(), &f_post_dir, post_cfg)
            .err()
            .expect("corrupt segment must fail open");
        assert!(
            matches!(err, Error::Corrupt(_)),
            "expected Corrupt, got {err}"
        );
    }
    std::fs::write(&seg_files[0], &orig_seg).expect("restore seg");

    // Bit-flip corruption check on `HWIDIDX1` partition file.
    let part_files: Vec<PathBuf> = std::fs::read_dir(&f_head_dir)
        .expect("read_dir")
        .map(|e| e.expect("entry").path())
        .filter(|p| {
            p.file_name()
                .and_then(|n| n.to_str())
                .is_some_and(|n| n.ends_with(".idx"))
        })
        .collect();
    assert!(!part_files.is_empty());
    let orig_part = std::fs::read(&part_files[0]).expect("read part");
    for flip in [2usize, orig_part.len() / 2, orig_part.len() - 2] {
        let mut bad = orig_part.clone();
        bad[flip] ^= 0x40;
        std::fs::write(&part_files[0], &bad).expect("write corrupt part");
        let err = GenerationalHead::open(
            RealFs::default(),
            &f_head_dir,
            GenerationalHeadConfig::default(),
        )
        .err()
        .expect("corrupt HWIDIDX1 must fail open");
        assert!(
            matches!(err, Error::Corrupt(_)),
            "expected Corrupt, got {err}"
        );
    }
    std::fs::write(&part_files[0], &orig_part).expect("restore part");
}

// ============================================================================
// Test 4: Chunked Postings + Bounded Cache + Regex Plans + Oracle Differential
// ============================================================================

struct OracleEntry {
    scope_id: u32,
    window_id: i64,
    series_id: SeriesId,
    labels: BTreeMap<Vec<u8>, Vec<u8>>,
}

struct PostingsOracle {
    entries: Vec<OracleEntry>,
}

impl PostingsOracle {
    fn new() -> Self {
        Self {
            entries: Vec::new(),
        }
    }

    fn record(
        &mut self,
        scope_id: u32,
        window_id: i64,
        series_id: SeriesId,
        raw_labels: &[Label<'_>],
    ) {
        let mut canon = raw_labels.to_vec();
        canonicalize(&mut canon).expect("valid oracle labels");
        let map: BTreeMap<Vec<u8>, Vec<u8>> = canon
            .into_iter()
            .map(|(k, v)| (k.to_vec(), v.to_vec()))
            .collect();
        self.entries.push(OracleEntry {
            scope_id,
            window_id,
            series_id,
            labels: map,
        });
    }

    fn select_window(&self, scope_id: u32, window_id: i64, matchers: &[Matcher]) -> Vec<SeriesId> {
        let mut set = BTreeSet::new();
        for e in &self.entries {
            if e.scope_id != scope_id || e.window_id != window_id {
                continue;
            }
            if matchers.iter().all(|m| {
                let val = e.labels.get(&m.name).map(Vec::as_slice).unwrap_or(b"");
                m.matches(val)
            }) {
                set.insert(e.series_id);
            }
        }
        set.into_iter().collect()
    }

    fn select_range(
        &self,
        scope_id: u32,
        start_wid: i64,
        end_wid: i64,
        matchers: &[Matcher],
    ) -> Vec<SeriesId> {
        let mut set = BTreeSet::new();
        for e in &self.entries {
            if e.scope_id != scope_id || e.window_id < start_wid || e.window_id > end_wid {
                continue;
            }
            if matchers.iter().all(|m| {
                let val = e.labels.get(&m.name).map(Vec::as_slice).unwrap_or(b"");
                m.matches(val)
            }) {
                set.insert(e.series_id);
            }
        }
        set.into_iter().collect()
    }
}

#[test]
fn chunked_postings_bounded_cache_regex_plans_and_oracle_differential_check() {
    // 1. Verify all 4 RegexMatcherPlan strategies explicitly!
    let p_exact = RegexMatcherPlan::compile(b"api-gateway").expect("compile exact");
    assert_eq!(
        p_exact.kind(),
        &RegexPlanKind::ExactLiteral(b"api-gateway".to_vec())
    );

    let p_quoted = RegexMatcherPlan::compile(br"\Qsvc.v1+prod\E").expect("compile quoted");
    assert_eq!(
        p_quoted.kind(),
        &RegexPlanKind::ExactLiteral(b"svc.v1+prod".to_vec())
    );

    let p_multi = RegexMatcherPlan::compile(b"env-(prod|stage|dev)").expect("compile multi");
    assert_eq!(
        p_multi.kind(),
        &RegexPlanKind::MultiLiteral(vec![
            b"env-dev".to_vec(),
            b"env-prod".to_vec(),
            b"env-stage".to_vec(),
        ])
    );

    let p_class = RegexMatcherPlan::compile(b"az-[1-3]").expect("compile class");
    assert_eq!(
        p_class.kind(),
        &RegexPlanKind::MultiLiteral(vec![b"az-1".to_vec(), b"az-2".to_vec(), b"az-3".to_vec(),])
    );

    let p_prefix = RegexMatcherPlan::compile(b"payment-(eu|us)-.*").expect("compile prefix");
    assert_eq!(
        p_prefix.kind(),
        &RegexPlanKind::PrefixRange {
            prefix: b"payment-".to_vec()
        }
    );

    let p_prefix_lcp =
        RegexMatcherPlan::compile(b"svc-(prod|preview)-[0-9]+").expect("compile lcp prefix");
    assert_eq!(
        p_prefix_lcp.kind(),
        &RegexPlanKind::PrefixRange {
            prefix: b"svc-pr".to_vec()
        }
    );

    let p_scan = RegexMatcherPlan::compile(b".*-canary").expect("compile scan");
    assert_eq!(p_scan.kind(), &RegexPlanKind::LabelNameScan);

    let p_case_insensitive = RegexMatcherPlan::compile(b"(?i)prod.*").expect("compile (?i)");
    assert_eq!(p_case_insensitive.kind(), &RegexPlanKind::LabelNameScan);

    // 2. Build multi-scope, multi-window dataset with optional/missing labels and Unicode values,
    //    using a tight 1,536-byte BoundedPostingsCache budget to exercise Clock eviction + hits.
    let td = tempfile::tempdir().expect("tempdir");
    let post_dir = td.path().join("chunked_postings");
    let window_span_ms = 3_600_000i64;
    let max_cache_bytes = 1_536usize;
    let cfg = ChunkedPostingsConfig {
        window_span_ms,
        max_cache_bytes,
    };

    let postings = ChunkedPostingsIndex::open(RealFs::default(), &post_dir, cfg).expect("open");
    let mut oracle = PostingsOracle::new();

    let metrics = [
        "http_requests_total",
        "rpc_duration_seconds",
        "db_pool_connections",
    ];
    let envs = ["prod", "stage", "dev", "preview"];
    let regions = ["us-east-1", "us-west-2", "eu-central-1", "ap-east-1"];
    let tiers = [
        "frontend",
        "payment-api",
        "payment-worker",
        "search-idx",
        "٧-unicode",
    ];

    for &scope_id in &[2u32, 3u32, 7u32] {
        for wid in 0..6i64 {
            for i in 0..90usize {
                let slot = SlotId(((scope_id as usize * 37 + i) % 256) as u16);
                let local = (wid as u64) * 1_000 + (i as u64) + 1 + u64::from(scope_id) * 100_000;
                let sid = SeriesId::encode(slot, local).expect("sid");

                let m_name = metrics[(i + wid as usize) % metrics.len()];
                let env = envs[(i * 3 + scope_id as usize) % envs.len()];
                let region = regions[(i + scope_id as usize) % regions.len()];
                let tier = tiers[(i * 7 + wid as usize) % tiers.len()];
                let pod = format!("pod-{env}-{i:03}");

                let mut owned: Vec<(Vec<u8>, Vec<u8>)> = vec![
                    (b"__name__".to_vec(), m_name.as_bytes().to_vec()),
                    (b"env".to_vec(), env.as_bytes().to_vec()),
                    (b"pod".to_vec(), pod.into_bytes()),
                    (b"region".to_vec(), region.as_bytes().to_vec()),
                ];
                // Omit `tier` on every 3rd series and `canary` on most series to test `l=""`, `!=`, `!~`!
                if i % 3 != 0 {
                    owned.push((b"tier".to_vec(), tier.as_bytes().to_vec()));
                }
                if i % 9 == 0 {
                    owned.push((b"canary".to_vec(), b"true".to_vec()));
                } else if i % 9 == 1 {
                    owned.push((b"canary".to_vec(), b"shadow".to_vec()));
                }

                let borrowed = as_borrowed(&owned);
                postings
                    .record_series_in_window(scope_id, wid, sid, &borrowed)
                    .expect("record series");
                oracle.record(scope_id, wid, sid, &borrowed);
            }
        }
    }

    // Seal windows 0..4 to `HWTPOST1` on disk, keeping windows 4..6 hot in memory!
    let sealed = postings.seal_windows_before(4).expect("seal 0..4");
    assert_eq!(sealed.len(), 3 * 4);
    assert_eq!(postings.sealed_segment_count(), 12);
    assert_eq!(postings.hot_window_count(), 6);

    // Late out-of-order write into already-sealed `(scope_id = 2, wid = 1)` — verify both hybrid
    // hot+sealed query AND re-sealing merge preserve 100% of series!
    let late_sid = SeriesId::encode(SlotId(5), 999_999).expect("late sid");
    let late_labels: Vec<Label<'_>> = vec![
        (b"__name__", b"http_requests_total"),
        (b"env", b"prod"),
        (b"pod", b"pod-prod-late"),
        (b"region", b"eu-central-1"),
    ];
    postings
        .record_series_in_window(2, 1, late_sid, &late_labels)
        .expect("late record");
    oracle.record(2, 1, late_sid, &late_labels);
    postings.seal_window(2, 1).expect("re-seal merged window 1");

    // Verify dictionary binary-search / prefix-range selectivity on sealed `HWTPOST1` (`wid = 0`, 90 distinct pods!):
    let m_exact_pod = parse_selector(r#"http_requests_total{pod=~"pod-prod-003"}"#).expect("sel");
    let (res_ex, st_ex) = postings
        .select_window_with_stats(2, 0, &m_exact_pod)
        .expect("exact pod");
    assert_eq!(res_ex, oracle.select_window(2, 0, &m_exact_pod));
    assert!(
        st_ex.terms_inspected <= 2,
        "ExactLiteral + metric Eq must inspect <= 2 dictionary terms, got {}",
        st_ex.terms_inspected
    );

    let m_prefix_pod =
        parse_selector(r#"http_requests_total{pod=~"pod-preview-0[0-2][0-9]"}"#).expect("sel");
    let (res_pf, st_pf) = postings
        .select_window_with_stats(2, 0, &m_prefix_pod)
        .expect("prefix pod");
    assert_eq!(res_pf, oracle.select_window(2, 0, &m_prefix_pod));
    // Only ~22 of the 90 pods start with `pod-preview-0`, so `PrefixRange` inspects far fewer than 90 pod terms!
    assert!(
        st_pf.terms_inspected < 35,
        "PrefixRange must avoid full 90-term pod scan, inspected {}",
        st_pf.terms_inspected
    );

    // Second execution of `m_exact_pod` hits BoundedPostingsCache (`0` bitmap preads)!
    let (res_ex2, st_ex2) = postings
        .select_window_with_stats(2, 0, &m_exact_pod)
        .expect("cached pod");
    assert_eq!(res_ex2, res_ex);
    assert_eq!(st_ex2.bitmap_pread_loads, 0);
    assert!(st_ex2.bitmap_cache_hits >= 1);

    // 3. Comprehensive selector suite (covering `=`, `!=`, `=~`, `!~`, `l=""`, `l!=""`,
    //    nullable regex `a|`, negated prefix `!~"payment-.*"`, Unicode vs ASCII `\d`, etc.)
    let selector_strings = [
        r#"http_requests_total"#,
        r#"http_requests_total{env="prod"}"#,
        r#"http_requests_total{env!="prod"}"#,
        r#"http_requests_total{tier=""}"#,
        r#"http_requests_total{tier!=""}"#,
        r#"http_requests_total{canary="", tier!="payment-api"}"#,
        r#"http_requests_total{canary!="", env=~"prod|stage"}"#,
        r#"rpc_duration_seconds{tier=~"payment-.*"}"#,
        r#"rpc_duration_seconds{tier!~"payment-.*"}"#,
        r#"rpc_duration_seconds{tier=~"payment-api|"}"#,
        r#"rpc_duration_seconds{tier!~"payment-api|"}"#,
        r#"db_pool_connections{region=~"us-(east|west)-[12]", canary!~"true"}"#,
        r#"db_pool_connections{pod=~".*-01[0-5]", tier=""}"#,
        r#"http_requests_total{absent_label="", env=~"(?i)PROD|stage"}"#,
        r#"http_requests_total{absent_label!="foo", region!~"eu-.*"}"#,
        r#"{__name__=~"http_requests_total|rpc_duration_seconds", tier=~".*worker|frontend"}"#,
        r#"{__name__!~"db_.*", canary="true"}"#,
    ];

    let mut parsed_sets: Vec<Vec<Matcher>> = selector_strings
        .iter()
        .map(|s| parse_selector(s).expect("parse_selector"))
        .collect();
    // Also test `parse_discovery_selector` (`Matcher::remote_read` ASCII `\d` vs `Matcher::new` Unicode `\d` on `"٧-unicode"`!)
    parsed_sets.push(vec![
        Matcher::new(b"__name__", Op::Eq, b"http_requests_total").expect("m"),
        Matcher::new(b"tier", Op::Re, br"\d-unicode").expect("unicode \\d"),
    ]);
    parsed_sets.push(
        parse_discovery_selector(r#"http_requests_total{tier=~`\d-unicode`}"#, 8)
            .expect("ascii \\d"),
    );

    for &scope_id in &[2u32, 3u32, 7u32, 404u32] {
        for q_matchers in &parsed_sets {
            for wid in 0..6i64 {
                let (got, _) = postings
                    .select_window_with_stats(scope_id, wid, q_matchers)
                    .expect("select_window");
                let want = oracle.select_window(scope_id, wid, q_matchers);
                assert_eq!(
                    got, want,
                    "mismatch on scope={scope_id} wid={wid} matchers={q_matchers:?}"
                );
                assert!(
                    postings.cache().used_bytes() <= max_cache_bytes,
                    "BoundedPostingsCache exceeded budget: {} > {max_cache_bytes}",
                    postings.cache().used_bytes()
                );
            }

            // Cross-window time-range query spanning sealed windows `1..=3` and hot windows `4..=5`:
            let min_ts = window_span_ms + 500;
            let max_ts = 5 * window_span_ms + 1_000;
            let got_range = postings
                .select_time_range(scope_id, min_ts, max_ts, q_matchers)
                .expect("select_time_range");
            let want_range = oracle.select_range(scope_id, 1, 5, q_matchers);
            assert_eq!(
                got_range, want_range,
                "range mismatch on scope={scope_id} matchers={q_matchers:?}"
            );
            assert!(postings.cache().used_bytes() <= max_cache_bytes);
        }
    }

    let cstats = postings.cache().stats();
    assert!(
        cstats.hits > 0,
        "expected positive cache hits, got {cstats:?}"
    );
    assert!(
        cstats.evictions > 0,
        "expected Clock evictions under 1.5 KiB budget, got {cstats:?}"
    );
    assert!(cstats.used_bytes <= max_cache_bytes);

    // Scope invalidation purges only scope 2 without breaking scope 3 queries.
    postings.cache().invalidate_scope(2);
    assert!(postings.cache().used_bytes() <= max_cache_bytes);

    // Cold reopen preserves all sealed windows 0..4 and matches oracle 100%!
    drop(postings);
    let reopened =
        ChunkedPostingsIndex::open(RealFs::default(), &post_dir, cfg).expect("cold reopen");
    assert_eq!(reopened.sealed_segment_count(), 12);
    for &scope_id in &[2u32, 3u32, 7u32] {
        for q_matchers in &parsed_sets {
            let got = reopened
                .select_time_range(scope_id, 0, 4 * window_span_ms - 1, q_matchers)
                .expect("cold range query");
            let want = oracle.select_range(scope_id, 0, 3, q_matchers);
            assert_eq!(got, want);
        }
    }
}

#[test]
fn generational_head_256_partitions_hot_selectors_and_replica_known_series() {
    let td = tempfile::tempdir().expect("tempdir");
    let head_dir = td.path().join("head_256");
    let cfg = GenerationalHeadConfig {
        partition_count: 256,
        slot_range: SlotRange::new(10, 30).expect("slot_range"),
    };
    let head = GenerationalHead::open(RealFs::default(), &head_dir, cfg).expect("open 256");
    assert_eq!(head.config().partition_count, 256);

    let s1 = SeriesId::encode(SlotId(12), 5).expect("s1");
    let l1 = build_churn_labels(42);
    let r1 = head
        .register_known_series(5, s1, &as_borrowed(&l1), 1_000)
        .expect("reg s1");
    assert_eq!(r1.series_id, s1);
    assert_eq!(head.labels_of(5, r1.head_ref).expect("labels_of"), l1);
    assert_eq!(
        head.labels_by_series_id(5, s1).expect("by_sid"),
        Some(l1.clone())
    );
    assert!(head.record_activity(5, s1, 5_000));

    let sel = parse_selector(r#"hw_pod_cpu_usage_seconds_total{pod="pod-worker-000042"}"#)
        .expect("parse");
    assert_eq!(head.select_hot_series(5, &sel).expect("hot sel"), vec![s1]);
    assert!(head
        .select_hot_series(6, &sel)
        .expect("other scope")
        .is_empty());

    let exported = head.export_scope_postings(5).expect("export");
    assert_eq!(exported.series_ids, vec![s1]);
    assert_eq!(exported.terms.len(), l1.len());

    // Evict and recover from 256-partition cold index.
    let rep = head.rotate_and_evict_before(10_000).expect("evict");
    assert_eq!(rep.evicted_series, 1);
    assert_eq!(head.scope_active_series_count(5), 0);

    let r_back = head
        .resolve_or_allocate(5, None, &as_borrowed(&l1), 20_000)
        .expect("recover 256");
    assert_eq!(r_back.series_id, s1);
    assert!(matches!(
        r_back.source,
        ResolutionSource::ColdRecovered { .. }
    ));
}

// ============================================================================
// Regression Suite for CP-1 (\Q...\E + quantifiers), CP-2 (nested/set-op/leading-]
// character classes), and CP-3 (octal escapes \141) against PostingsOracle
// ============================================================================

#[test]
fn cp1_cp2_cp3_regex_edge_cases_match_oracle_in_hot_and_sealed_windows() {
    // --- 1. Direct planner AST & strategy verification ---
    // CP-1: `\Q...\E` followed by quantifiers binds strictly to the final Unicode scalar char.
    let p_q_opt = RegexMatcherPlan::compile(br"\Qabc\E?").expect("compile \\Qabc\\E?");
    assert_eq!(
        p_q_opt.kind(),
        &RegexPlanKind::MultiLiteral(vec![b"ab".to_vec(), b"abc".to_vec()])
    );
    assert!(p_q_opt.is_match(b"ab"));
    assert!(p_q_opt.is_match(b"abc"));
    assert!(!p_q_opt.is_match(b""));

    let p_q_rep2 = RegexMatcherPlan::compile(br"\Qabc\E{2}").expect("compile \\Qabc\\E{2}");
    assert_eq!(
        p_q_rep2.kind(),
        &RegexPlanKind::ExactLiteral(b"abcc".to_vec())
    );

    let p_q_pref = RegexMatcherPlan::compile(br"\Qabc\E{2}.*").expect("compile \\Qabc\\E{2}.*");
    assert_eq!(
        p_q_pref.kind(),
        &RegexPlanKind::PrefixRange {
            prefix: b"abcc".to_vec()
        }
    );

    let p_q_utf8 = RegexMatcherPlan::compile(r"\Q中\E{2}".as_bytes()).expect("compile \\Q中\\E{2}");
    assert_eq!(
        p_q_utf8.kind(),
        &RegexPlanKind::ExactLiteral("中中".as_bytes().to_vec())
    );

    let p_q_meta = RegexMatcherPlan::compile(br"\Qa.b\E?").expect("compile \\Qa.b\\E?");
    assert_eq!(
        p_q_meta.kind(),
        &RegexPlanKind::MultiLiteral(vec![b"a.".to_vec(), b"a.b".to_vec()])
    );

    let p_q_empty = RegexMatcherPlan::compile(br"\Q\E").expect("compile \\Q\\E");
    assert!(p_q_empty.matches_empty());

    // CP-2: Nested classes, set operators (`&&`, `--`, `~~`), and leading `']'`.
    let p_nested = RegexMatcherPlan::compile(b"[a[b]]").expect("compile [a[b]]");
    assert_eq!(p_nested.kind(), &RegexPlanKind::LabelNameScan);

    let p_nested_pref = RegexMatcherPlan::compile(b"svc-[1[2]]").expect("compile svc-[1[2]]");
    assert_eq!(
        p_nested_pref.kind(),
        &RegexPlanKind::PrefixRange {
            prefix: b"svc-".to_vec()
        }
    );

    let p_symdiff = RegexMatcherPlan::compile(b"[ab~~bc]").expect("compile [ab~~bc]");
    assert_eq!(p_symdiff.kind(), &RegexPlanKind::LabelNameScan);

    let p_lead_rbrack = RegexMatcherPlan::compile(b"[]a]").expect("compile []a]");
    assert_eq!(
        p_lead_rbrack.kind(),
        &RegexPlanKind::MultiLiteral(vec![b"]".to_vec(), b"a".to_vec()])
    );

    let p_neg_rbrack = RegexMatcherPlan::compile(b"[^]a]").expect("compile [^]a]");
    assert_eq!(p_neg_rbrack.kind(), &RegexPlanKind::LabelNameScan);

    // CP-3: Octal escape compilation (`\141` == `'a'`).
    let p_octal = RegexMatcherPlan::compile(br"\141").expect("compile \\141");
    assert!(p_octal.is_match(b"a"));
    assert!(!p_octal.is_match(b"141"));

    let p_octal_pref = RegexMatcherPlan::compile(br"svc-\141").expect("compile svc-\\141");
    assert_eq!(
        p_octal_pref.kind(),
        &RegexPlanKind::PrefixRange {
            prefix: b"svc-".to_vec()
        }
    );
    assert!(p_octal_pref.is_match(b"svc-a"));

    // --- 2. End-to-end hot + sealed + cold-reopen differential verification ---
    let td = tempfile::tempdir().expect("tempdir");
    let post_dir = td.path().join("cp123_postings");
    let cfg = ChunkedPostingsConfig {
        window_span_ms: 60_000,
        max_cache_bytes: 512,
    };
    let postings = ChunkedPostingsIndex::open(RealFs::default(), &post_dir, cfg).expect("open");
    let mut oracle = PostingsOracle::new();

    let tricky_values: &[Option<&str>] = &[
        None, // absent label `v`
        Some("a"),
        Some("b"),
        Some("c"),
        Some("d"),
        Some("ab"),
        Some("abc"),
        Some("abcc"),
        Some("abccc"),
        Some("abcabc"),
        Some("abcc-tail"),
        Some("a."),
        Some("a.b"),
        Some("axb"),
        Some("中"),
        Some("中中"),
        Some("中中中"),
        Some("]"),
        Some("["),
        Some("a]"),
        Some("b]"),
        Some("[]"),
        Some("svc-1"),
        Some("svc-2"),
        Some("svc-3"),
        Some("svc-a"),
        Some("svc-["),
        Some("svc-1]"),
        Some("141"),
        Some("foo-ab"),
    ];

    // Populate identical corpus into `wid = 0` (will be sealed to HWTPOST1) and `wid = 1` (stays hot).
    for wid in [0i64, 1i64] {
        for (idx, val_opt) in tricky_values.iter().enumerate() {
            let sid = SeriesId::encode(SlotId(3), (wid as u64) * 1_000 + idx as u64 + 1)
                .expect("encode sid");
            let mut owned = vec![(b"__name__".to_vec(), b"m".to_vec())];
            if let Some(v) = val_opt {
                owned.push((b"v".to_vec(), v.as_bytes().to_vec()));
            }
            let borrowed = as_borrowed(&owned);
            postings
                .record_series_in_window(2, wid, sid, &borrowed)
                .expect("record");
            oracle.record(2, wid, sid, &borrowed);
        }
    }
    postings.seal_window(2, 0).expect("seal wid 0");

    let discovery_selectors = [
        // CP-1 cases (`=~` and `!~`)
        r#"m{v=~`\Qabc\E?`}"#,
        r#"m{v!~`\Qabc\E?`}"#,
        r#"m{v=~`\Qabc\E*`}"#,
        r#"m{v!~`\Qabc\E*`}"#,
        r#"m{v=~`\Qabc\E+`}"#,
        r#"m{v!~`\Qabc\E+`}"#,
        r#"m{v=~`\Qabc\E{2}`}"#,
        r#"m{v!~`\Qabc\E{2}`}"#,
        r#"m{v=~`\Qabc\E{2}.*`}"#,
        r#"m{v!~`\Qabc\E{2}.*`}"#,
        r#"m{v=~`\Q中\E{2}`}"#,
        r#"m{v!~`\Q中\E{2}`}"#,
        r#"m{v=~`\Qa.b\E?`}"#,
        r#"m{v!~`\Qa.b\E?`}"#,
        r#"m{v=~`\Q\E`}"#,
        r#"m{v!~`\Q\E`}"#,
        r#"m{v=~`(\Qabc\E)?`}"#,
        r#"m{v!~`(\Qabc\E)?`}"#,
        r#"m{v=~`a\Q\Eb`}"#,
        r#"m{v!~`a\Q\Eb`}"#,
        // CP-2 cases (`=~` and `!~`)
        r#"m{v=~`[a[b]]`}"#,
        r#"m{v!~`[a[b]]`}"#,
        r#"m{v=~`svc-[1[2]]`}"#,
        r#"m{v!~`svc-[1[2]]`}"#,
        r#"m{v=~`[ab~~bc]`}"#,
        r#"m{v!~`[ab~~bc]`}"#,
        r#"m{v=~`[ab&&bc]`}"#,
        r#"m{v!~`[ab&&bc]`}"#,
        r#"m{v=~`[a-d--b-c]`}"#,
        r#"m{v!~`[a-d--b-c]`}"#,
        r#"m{v=~`[^]a]`}"#,
        r#"m{v!~`[^]a]`}"#,
        r#"m{v=~`[]a]`}"#,
        r#"m{v!~`[]a]`}"#,
        r#"m{v=~`svc-[[:digit:]]`}"#,
        r#"m{v!~`svc-[[:digit:]]`}"#,
        // CP-3 octal cases (`=~` and `!~`)
        r#"m{v=~`\141`}"#,
        r#"m{v!~`\141`}"#,
        r#"m{v=~`svc-\141`}"#,
        r#"m{v!~`svc-\141`}"#,
        r#"m{v=~`foo-\141\142`}"#,
        r#"m{v!~`foo-\141\142`}"#,
    ];

    let mut matcher_sets: Vec<(String, Vec<Matcher>)> = discovery_selectors
        .iter()
        .map(|&s| {
            (
                format!("discovery:{s}"),
                parse_discovery_selector(s, 8).unwrap_or_else(|e| panic!("parse {s}: {e}")),
            )
        })
        .collect();

    // Also run CP-2 patterns through `parse_selector` (`Matcher::new` native Rust regex)!
    for raw_sel in [
        r#"m{v=~"[a[b]]"}"#,
        r#"m{v!~"[a[b]]"}"#,
        r#"m{v=~"svc-[1[2]]"}"#,
        r#"m{v!~"svc-[1[2]]"}"#,
        r#"m{v=~"[ab~~bc]"}"#,
        r#"m{v!~"[ab~~bc]"}"#,
        r#"m{v=~"[ab&&bc]"}"#,
        r#"m{v!~"[ab&&bc]"}"#,
        r#"m{v=~"[a-d--b-c]"}"#,
        r#"m{v!~"[a-d--b-c]"}"#,
        r#"m{v=~"[^]a]"}"#,
        r#"m{v!~"[^]a]"}"#,
        r#"m{v=~"[]a]"}"#,
        r#"m{v!~"[]a]"}"#,
    ] {
        matcher_sets.push((
            format!("native:{raw_sel}"),
            parse_selector(raw_sel).unwrap_or_else(|e| panic!("parse_selector {raw_sel}: {e}")),
        ));
    }

    for (label, ms) in &matcher_sets {
        for wid in [0i64, 1i64] {
            let (got, _) = postings
                .select_window_with_stats(2, wid, ms)
                .unwrap_or_else(|e| panic!("{label} failed on wid={wid}: {e}"));
            let want = oracle.select_window(2, wid, ms);
            assert_eq!(got, want, "mismatch for {label} on wid={wid}");
        }
    }

    drop(postings);
    let reopened =
        ChunkedPostingsIndex::open(RealFs::default(), &post_dir, cfg).expect("reopen cp123");
    for (label, ms) in &matcher_sets {
        let (got, _) = reopened
            .select_window_with_stats(2, 0, ms)
            .unwrap_or_else(|e| panic!("reopened {label} failed: {e}"));
        let want = oracle.select_window(2, 0, ms);
        assert_eq!(got, want, "reopened mismatch for {label}");
    }
}

// ============================================================================
// Regression Suite for CP-4: Concurrent select_window_with_stats vs seal_window
// Unlinking Superseded .seg File (Deterministic Barrier + Multi-Thread Stress)
// ============================================================================

#[test]
fn cp4_concurrent_select_and_reseal_unlink_never_races_with_enoent() {
    let td = tempfile::tempdir().expect("tempdir");
    let sel_all = parse_selector("hw_pod_cpu_usage_seconds_total").expect("parse_selector");

    // --- Part A: Deterministic two-thread barrier proving `pread` succeeds after `unlink` ---
    let tid_barrier = Arc::new((
        std::sync::Mutex::new((None::<std::thread::ThreadId>, false, false)),
        std::sync::Condvar::new(),
    ));
    let p_race_dir = td.path().join("cp4_tid_race");
    let race_postings = Arc::new(
        ChunkedPostingsIndex::open(
            TidBarrierFs {
                inner: RealFs::default(),
                state: Arc::clone(&tid_barrier),
            },
            &p_race_dir,
            ChunkedPostingsConfig {
                window_span_ms: 60_000,
                max_cache_bytes: 0, // force every bitmap lookup to pread from the open handle!
            },
        )
        .expect("open race_postings"),
    );

    let mut gen1_expected = Vec::new();
    for i in 0..10u64 {
        let sid = SeriesId::encode(SlotId(2), i + 1).expect("sid");
        let owned = build_churn_labels(i as usize);
        race_postings
            .record_series_in_window(2, 0, sid, &as_borrowed(&owned))
            .expect("record");
        gen1_expected.push(sid);
    }
    gen1_expected.sort_unstable();
    let info1 = race_postings
        .seal_window(2, 0)
        .expect("seal gen1")
        .expect("info1");
    assert_eq!(info1.segment_gen, 1);

    let race_gen1_file = p_race_dir.join("tpost-00000002-0000000000000000-0000000000000001.seg");
    assert!(race_gen1_file.exists());

    let p_r2 = Arc::clone(&race_postings);
    let tb_r2 = Arc::clone(&tid_barrier);
    let sel_r2 = sel_all.clone();
    let race_jh = std::thread::spawn(move || {
        {
            let mut g = tb_r2.0.lock().expect("lock");
            g.0 = Some(std::thread::current().id());
        }
        p_r2.select_window_with_stats(2, 0, &sel_r2)
    });

    // Wait until `race_jh` has exited `state.read()` and paused BEFORE executing `inner.read_at`.
    {
        let (lock, cv) = &*tid_barrier;
        let mut g = lock.lock().expect("lock");
        while !g.1 {
            g = cv.wait(g).expect("wait reader hit");
        }
    }

    // Writer appends series 10..20 and re-seals `(2, 0)`, unlinking `race_gen1_file` on disk!
    let mut gen2_expected = gen1_expected.clone();
    for i in 10..20u64 {
        let sid = SeriesId::encode(SlotId(2), i + 1).expect("sid");
        let owned = build_churn_labels(i as usize);
        race_postings
            .record_series_in_window(2, 0, sid, &as_borrowed(&owned))
            .expect("record gen2");
        gen2_expected.push(sid);
    }
    gen2_expected.sort_unstable();
    let info2 = race_postings
        .seal_window(2, 0)
        .expect("seal gen2 while reader paused")
        .expect("info2");
    assert_eq!(info2.segment_gen, 2);
    assert!(
        !race_gen1_file.exists(),
        "gen-1 segment path must already be unlinked on disk before reader resumes"
    );

    // Release reader: its `pread`s execute on the already-unlinked open fd with ZERO `ENOENT`!
    {
        let (lock, cv) = &*tid_barrier;
        let mut g = lock.lock().expect("lock");
        g.2 = true;
        cv.notify_all();
    }
    let (got_unlinked_snap, _) = race_jh
        .join()
        .expect("join race reader")
        .expect("reader must succeed without ENOENT after unlink");
    assert_eq!(got_unlinked_snap, gen1_expected);

    let (got_after_reseal, _) = race_postings
        .select_window_with_stats(2, 0, &sel_all)
        .expect("query gen2");
    assert_eq!(got_after_reseal, gen2_expected);

    // --- Part B: Multi-threaded high-contention stress (`4` readers x `80` reseal+unlink rounds) ---
    let stress_dir = td.path().join("cp4_stress");
    let stress_postings = Arc::new(
        ChunkedPostingsIndex::open(
            RealFs::default(),
            &stress_dir,
            ChunkedPostingsConfig {
                window_span_ms: 60_000,
                max_cache_bytes: 128,
            },
        )
        .expect("open stress postings"),
    );
    let base_sid = SeriesId::encode(SlotId(1), 1).expect("base sid");
    stress_postings
        .record_series_in_window(2, 0, base_sid, &as_borrowed(&build_churn_labels(0)))
        .expect("seed stress");
    stress_postings.seal_window(2, 0).expect("initial seal");

    let done = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let mut readers = Vec::new();
    for _ in 0..4 {
        let sp = Arc::clone(&stress_postings);
        let done_flag = Arc::clone(&done);
        let q = sel_all.clone();
        readers.push(std::thread::spawn(move || {
            let mut prev_len = 1usize;
            let mut queries = 0usize;
            while !done_flag.load(std::sync::atomic::Ordering::Acquire) || queries < 50 {
                let (ids, _) = sp
                    .select_window_with_stats(2, 0, &q)
                    .expect("concurrent select_window_with_stats must never fail with ENOENT");
                assert!(
                    ids.len() >= prev_len,
                    "series count in window must be monotonic ({} < {})",
                    ids.len(),
                    prev_len
                );
                prev_len = ids.len();
                let range_ids = sp
                    .select_time_range(2, 0, 30_000, &q)
                    .expect("concurrent select_time_range must never fail");
                assert!(range_ids.len() >= prev_len);
                queries += 1;
            }
            queries
        }));
    }

    for round in 1..=80u64 {
        let sid = SeriesId::encode(SlotId(1), round + 1).expect("sid");
        stress_postings
            .record_series_in_window(2, 0, sid, &as_borrowed(&build_churn_labels(round as usize)))
            .expect("stress record");
        stress_postings
            .seal_window(2, 0)
            .expect("stress seal + unlink superseded .seg");
    }
    done.store(true, std::sync::atomic::Ordering::Release);

    let mut total_queries = 0usize;
    for r in readers {
        total_queries += r.join().expect("reader panicked");
    }
    assert!(total_queries >= 200);
    let (final_ids, _) = stress_postings
        .select_window_with_stats(2, 0, &sel_all)
        .expect("final check");
    assert_eq!(final_ids.len(), 81);
}

type TidGate = (
    std::sync::Mutex<(Option<std::thread::ThreadId>, bool, bool)>,
    std::sync::Condvar,
);

#[derive(Clone)]
struct TidBarrierFs {
    inner: RealFs,
    state: Arc<TidGate>,
}

struct TidBarrierFile {
    inner: hourwing_faultfs::RealFile,
    state: Arc<TidGate>,
}

impl File for TidBarrierFile {
    fn read_at(&self, buf: &mut [u8], offset: u64) -> io::Result<usize> {
        {
            let (lock, cv) = &*self.state;
            let mut g = lock.lock().expect("lock tid gate");
            if g.0 == Some(std::thread::current().id()) && !g.2 {
                g.1 = true;
                cv.notify_all();
                while !g.2 {
                    g = cv.wait(g).expect("wait tid proceed");
                }
            }
        }
        self.inner.read_at(buf, offset)
    }

    fn write_at(&self, buf: &[u8], offset: u64) -> io::Result<usize> {
        self.inner.write_at(buf, offset)
    }

    fn append(&self, buf: &[u8]) -> io::Result<usize> {
        self.inner.append(buf)
    }

    fn set_len(&self, len: u64) -> io::Result<()> {
        self.inner.set_len(len)
    }

    fn fallocate(&self, offset: u64, len: u64) -> io::Result<()> {
        self.inner.fallocate(offset, len)
    }

    fn sync_data(&self) -> io::Result<()> {
        self.inner.sync_data()
    }

    fn sync_all(&self) -> io::Result<()> {
        self.inner.sync_all()
    }

    fn metadata(&self) -> io::Result<Metadata> {
        self.inner.metadata()
    }

    fn persist_torn(&self, prefix: &[u8], offset: Option<u64>) -> io::Result<()> {
        self.inner.persist_torn(prefix, offset)
    }
}

impl Fs for TidBarrierFs {
    type File = TidBarrierFile;

    fn open(&self, path: &Path, flags: Open) -> io::Result<Self::File> {
        let inner = self.inner.open(path, flags)?;
        Ok(TidBarrierFile {
            inner,
            state: Arc::clone(&self.state),
        })
    }

    fn rename(&self, from: &Path, to: &Path) -> io::Result<()> {
        self.inner.rename(from, to)
    }

    fn unlink(&self, path: &Path) -> io::Result<()> {
        self.inner.unlink(path)
    }

    fn mkdir(&self, path: &Path) -> io::Result<()> {
        self.inner.mkdir(path)
    }

    fn read_dir(&self, path: &Path) -> io::Result<Vec<DirEntry>> {
        self.inner.read_dir(path)
    }

    fn sync_dir(&self, path: &Path) -> io::Result<()> {
        self.inner.sync_dir(path)
    }

    fn metadata(&self, path: &Path) -> io::Result<Metadata> {
        self.inner.metadata(path)
    }

    fn lock_exclusive(&self, path: &Path) -> io::Result<LockGuard> {
        self.inner.lock_exclusive(path)
    }
}

/// Sealed `HWTPOST1` lookups over a 60k-series window: rare far-apart, scattered, clustered and
/// match-all selectors must return the same ids as an oracle after reopen, and a zeroed `SeriesId`
/// table entry must fail closed. Guards any change to how sealed lookups read the series table.
#[test]
fn sealed_lookup_matches_oracle_and_fails_closed_on_series_table_corruption() {
    let td = tempfile::tempdir().expect("tempdir");
    let dir = td.path().join("postings");
    let cfg = ChunkedPostingsConfig {
        window_span_ms: 1_000,
        max_cache_bytes: 1 << 20,
    };
    let total = 60_000u64;
    let mut oracle: BTreeMap<(String, String), Vec<SeriesId>> = BTreeMap::new();
    {
        let postings = ChunkedPostingsIndex::open(RealFs::default(), &dir, cfg).expect("open");
        for gid in 0..total {
            let sid = SeriesId::try_from_raw(gid * 3 + 7).expect("sid");
            let ns = format!("ns-{:02}", gid % 64);
            let block = format!("b-{:03}", gid / 500);
            let rare = if gid % 20_000 < 3 { "yes" } else { "no" };
            let labels: [Label<'_>; 4] = [
                (b"__name__", b"m"),
                (b"block", block.as_bytes()),
                (b"ns", ns.as_bytes()),
                (b"rare", rare.as_bytes()),
            ];
            postings
                .record_series_in_window(2, 0, sid, &labels)
                .expect("record");
            oracle.entry(("ns".into(), ns)).or_default().push(sid);
            oracle.entry(("block".into(), block)).or_default().push(sid);
            oracle
                .entry(("rare".into(), rare.into()))
                .or_default()
                .push(sid);
        }
        postings.seal_window(2, 0).expect("seal");
    }

    let check = |postings: &ChunkedPostingsIndex<RealFs>| {
        for (sel, name, value) in [
            (r#"m{ns="ns-07"}"#, "ns", "ns-07"),
            (r#"m{block="b-013"}"#, "block", "b-013"),
            (r#"m{rare="yes"}"#, "rare", "yes"),
        ] {
            let got = postings
                .select_time_range(2, 0, 999, &parse_selector(sel).expect("selector"))
                .expect("select");
            assert_eq!(got, oracle[&(name.to_string(), value.to_string())], "{sel}");
        }
        let all = postings
            .select_time_range(2, 0, 999, &parse_selector("m").expect("selector"))
            .expect("select all");
        assert_eq!(all.len() as u64, total);
    };
    check(&ChunkedPostingsIndex::open(RealFs::default(), &dir, cfg).expect("reopen"));

    let seg = std::fs::read_dir(&dir)
        .expect("read dir")
        .map(|e| e.expect("entry").path())
        .find(|p| p.file_name().is_some_and(|n| n != "MANIFEST"))
        .expect("segment file");
    let postings = ChunkedPostingsIndex::open(RealFs::default(), &dir, cfg).expect("reopen");
    check(&postings);
    let mut bytes = std::fs::read(&seg).expect("read segment");
    let series_table_offset = 48usize;
    let ord = 7usize;
    bytes[series_table_offset + ord * 8..series_table_offset + ord * 8 + 8].fill(0);
    std::fs::write(&seg, &bytes).expect("corrupt segment");
    let err = postings
        .select_time_range(
            2,
            0,
            999,
            &parse_selector(r#"m{ns="ns-07"}"#).expect("selector"),
        )
        .expect_err("corrupted series table entry must fail closed");
    assert!(matches!(err, Error::Corrupt(_)), "{err}");
}

#[test]
fn p1_quoted_optional_suffix() {
    let plan = RegexMatcherPlan::compile(br"\Qabc\E?").expect("valid selector");
    assert_eq!(
        plan.kind(),
        &RegexPlanKind::MultiLiteral(vec![b"ab".to_vec(), b"abc".to_vec()])
    );
    assert!(plan.is_match(b"ab"));
    assert!(!plan.is_match(b"abcabc"));
}

#[test]
fn p1_nested_digit_class() {
    let plan = RegexMatcherPlan::compile(br"svc-[1[2]]").expect("valid selector");
    assert_eq!(
        plan.kind(),
        &RegexPlanKind::PrefixRange {
            prefix: b"svc-".to_vec()
        }
    );
    assert!(plan.is_match(b"svc-2"));
    assert!(!plan.is_match(b"svc-3"));
}

#[test]
fn p1_octal_literal() {
    let matcher = Matcher::remote_read(b"v", Op::Re, br"svc-\141", 256 << 10).unwrap();
    let plan = RegexMatcherPlan::from_matcher(&matcher)
        .expect("valid octal matcher")
        .expect("regex plan");
    assert!(plan.is_match(b"svc-a"));
    assert!(!plan.is_match(b"svc-141"));
}

#[test]
fn p1_pinned_reader_survives_one_reseal() {
    let td = tempfile::tempdir().expect("tempdir");
    let sel_all = parse_selector("hw_pod_cpu_usage_seconds_total").expect("parse_selector");

    // --- Part A: Deterministic two-thread barrier proving `pread` succeeds after `unlink` ---
    let tid_barrier = Arc::new((
        std::sync::Mutex::new((None::<std::thread::ThreadId>, false, false)),
        std::sync::Condvar::new(),
    ));
    let p_race_dir = td.path().join("cp4_tid_race");
    let race_postings = Arc::new(
        ChunkedPostingsIndex::open(
            TidBarrierFs {
                inner: RealFs::default(),
                state: Arc::clone(&tid_barrier),
            },
            &p_race_dir,
            ChunkedPostingsConfig {
                window_span_ms: 60_000,
                max_cache_bytes: 0, // force every bitmap lookup to pread from the open handle!
            },
        )
        .expect("open race_postings"),
    );

    let mut gen1_expected = Vec::new();
    for i in 0..10u64 {
        let sid = SeriesId::encode(SlotId(2), i + 1).expect("sid");
        let owned = build_churn_labels(i as usize);
        race_postings
            .record_series_in_window(2, 0, sid, &as_borrowed(&owned))
            .expect("record");
        gen1_expected.push(sid);
    }
    gen1_expected.sort_unstable();
    let info1 = race_postings
        .seal_window(2, 0)
        .expect("seal gen1")
        .expect("info1");
    assert_eq!(info1.segment_gen, 1);

    let race_gen1_file = p_race_dir.join("tpost-00000002-0000000000000000-0000000000000001.seg");
    assert!(race_gen1_file.exists());

    let p_r2 = Arc::clone(&race_postings);
    let tb_r2 = Arc::clone(&tid_barrier);
    let sel_r2 = sel_all.clone();
    let race_jh = std::thread::spawn(move || {
        {
            let mut g = tb_r2.0.lock().expect("lock");
            g.0 = Some(std::thread::current().id());
        }
        p_r2.select_window_with_stats(2, 0, &sel_r2)
    });

    // Wait until `race_jh` has exited `state.read()` and paused BEFORE executing `inner.read_at`.
    {
        let (lock, cv) = &*tid_barrier;
        let g = lock.lock().expect("lock");
        let (g, _) = cv
            .wait_timeout_while(g, std::time::Duration::from_secs(10), |s| !s.1)
            .expect("wait reader hit");
        assert!(g.1, "reader must reach the pinned handle");
    }

    // Writer appends series 10..20 and re-seals `(2, 0)`, unlinking `race_gen1_file` on disk!
    let mut gen2_expected = gen1_expected.clone();
    for i in 10..20u64 {
        let sid = SeriesId::encode(SlotId(2), i + 1).expect("sid");
        let owned = build_churn_labels(i as usize);
        race_postings
            .record_series_in_window(2, 0, sid, &as_borrowed(&owned))
            .expect("record gen2");
        gen2_expected.push(sid);
    }
    gen2_expected.sort_unstable();
    let info2 = race_postings
        .seal_window(2, 0)
        .expect("seal gen2 while reader paused")
        .expect("info2");
    assert_eq!(info2.segment_gen, 2);
    assert!(
        !race_gen1_file.exists(),
        "gen-1 segment path must already be unlinked on disk before reader resumes"
    );

    // Release reader: its `pread`s execute on the already-unlinked open fd with ZERO `ENOENT`!
    {
        let (lock, cv) = &*tid_barrier;
        let mut g = lock.lock().expect("lock");
        g.2 = true;
        cv.notify_all();
    }
    let (got_unlinked_snap, _) = race_jh
        .join()
        .expect("join race reader")
        .expect("reader must succeed without ENOENT after unlink");
    assert_eq!(got_unlinked_snap, gen1_expected);

    let (got_after_reseal, _) = race_postings
        .select_window_with_stats(2, 0, &sel_all)
        .expect("query gen2");
    assert_eq!(got_after_reseal, gen2_expected);
}
