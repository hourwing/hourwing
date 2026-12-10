//! Sealed `HWTPOST1` selector latency versus series per window.
//!
//! Builds one `ChunkedPostingsIndex` with `--windows` sealed windows of `--series` series each
//! (10% churn between windows, the same label shape as the M1-P1 probe), then times
//! `select_time_range` for `http_requests_total{namespace="ns-07", service=~"svc-(01|02)"}`.
//! `--evict-page-cache 1` drops the segment files from the OS page cache before the first query
//! (Linux only, through `python3 os.posix_fadvise`), so `first` is a cold-disk read.
//! Run with `cargo run --release -p hourwing-engine --example postings_select_bench -- --series 62500`.

use hourwing_engine::chunked_postings::{ChunkedPostingsConfig, ChunkedPostingsIndex};
use hourwing_engine::labels::Label;
use hourwing_engine::query::parse_selector;
use hourwing_faultfs::RealFs;
use hourwing_tablet_contract::SeriesId;
use std::time::Instant;

const SCOPE: u32 = 2;
const WINDOW_MS: i64 = 3_600_000;
const SELECTOR: &str = r#"http_requests_total{namespace="ns-07", service=~"svc-(01|02)"}"#;

fn arg(name: &str, default: usize) -> usize {
    let args: Vec<String> = std::env::args().collect();
    args.iter()
        .position(|a| a == name)
        .and_then(|i| args.get(i + 1))
        .map_or(default, |v| v.parse().expect("numeric argument"))
}

fn main() {
    let series = arg("--series", 62_500);
    let windows = arg("--windows", 7);
    let cache = arg("--cache-bytes", 1 << 20);
    let iters = arg("--iters", 5);

    let dir = tempfile::tempdir().expect("tempdir");
    let index = ChunkedPostingsIndex::open(
        RealFs::default(),
        dir.path(),
        ChunkedPostingsConfig {
            window_span_ms: WINDOW_MS,
            max_cache_bytes: cache,
        },
    )
    .expect("open index");

    let namespaces: Vec<String> = (0..64).map(|i| format!("ns-{i:02}")).collect();
    let services: Vec<String> = (0..32).map(|i| format!("svc-{i:02}")).collect();
    let build_t0 = Instant::now();
    for w in 0..windows {
        let start = (w * series / 10) as u64;
        for gid in start..start + series as u64 {
            let pod = format!("pod-{gid:08}");
            let inst = format!("10.0.{}.{}:8080", (gid >> 8) & 0xff, gid & 0xff);
            let labels: [Label<'_>; 5] = [
                (b"__name__", b"http_requests_total"),
                (b"instance", inst.as_bytes()),
                (b"namespace", namespaces[(gid as usize) & 63].as_bytes()),
                (b"pod", pod.as_bytes()),
                (b"service", services[((gid >> 6) as usize) & 31].as_bytes()),
            ];
            let sid = SeriesId::try_from_raw(gid + 1).expect("series id");
            index
                .record_series_in_window(SCOPE, w as i64, sid, &labels)
                .expect("record");
        }
        index.seal_window(SCOPE, w as i64).expect("seal");
    }
    let build_s = build_t0.elapsed().as_secs_f64();

    if arg("--evict-page-cache", 0) == 1 {
        let files: Vec<String> = std::fs::read_dir(dir.path())
            .expect("read dir")
            .map(|e| e.expect("dir entry").path().display().to_string())
            .collect();
        let status = std::process::Command::new("python3")
            .arg("-c")
            .arg("import os,sys\nfor p in sys.argv[1:]:\n fd=os.open(p,os.O_RDONLY); os.posix_fadvise(fd,0,0,os.POSIX_FADV_DONTNEED); os.close(fd)")
            .args(&files)
            .status()
            .expect("run python3");
        assert!(status.success(), "page cache eviction failed");
    }

    let matchers = parse_selector(SELECTOR).expect("selector");
    let max_ts = windows as i64 * WINDOW_MS - 1;
    let mut samples = Vec::with_capacity(iters);
    let mut matched = 0;
    for _ in 0..iters {
        let t0 = Instant::now();
        matched = index
            .select_time_range(SCOPE, 0, max_ts, &matchers)
            .expect("select")
            .len();
        samples.push(t0.elapsed().as_secs_f64() * 1_000.0);
    }
    let mut loads = 0;
    let mut hits = 0;
    for w in 0..windows {
        let (_, stats) = index
            .select_window_with_stats(SCOPE, w as i64, &matchers)
            .expect("select window");
        loads += stats.bitmap_pread_loads;
        hits += stats.bitmap_cache_hits;
    }
    let first = samples[0];
    samples.sort_by(f64::total_cmp);
    println!(
        "series/window={series} windows={windows} cache={cache} build={build_s:.1}s matched={matched} \
         first={:.2}ms min={:.2}ms median={:.2}ms max={:.2}ms bitmap_loads={loads} cache_hits={hits} cache_used={}",
        first,
        samples[0],
        samples[samples.len() / 2],
        samples[samples.len() - 1],
        index.cache().used_bytes()
    );
}
