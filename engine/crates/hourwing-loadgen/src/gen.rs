//! `gen`: pre-generate remote-write payloads to disk.
//!
//! Files written to `--out DIR`:
//! - `payloads.bin`: `[u32 LE length][snappy-compressed WriteRequest]` per request, in send order.
//! - `index.bin`: per request `[u64 LE offset of the length prefix][u32 LE body length][u32 LE samples]`.
//! - `counter-state.bin` (with `--counter-state`): counter sums for the last round.
//! - `manifest.json`: parameters, counts, sizes, sha256 of `payloads.bin`, generator revision.
//!
//! Files are written under temporary names and renamed at the end, manifest last, so a directory
//! with a `manifest.json` is always complete.

use crate::args::Args;
use crate::counter_state::CounterState;
use crate::util;
use crate::workload::{Churn, LabelTable, Shape, Workload, SCRAPE_INTERVAL_MS};
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;
use std::fs::{self, File};
use std::io::{BufWriter, Write};
use std::ops::Range;
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::mpsc;
use std::time::Instant;

const CHUNK_REQUESTS: u64 = 32;

pub fn workload_from_args(a: &Args) -> Result<Workload, String> {
    let gauges = a.get_or("gauges", Shape::DEFAULT_GAUGES)?;
    let counters = a.get_or("counters", Shape::DEFAULT_COUNTERS)?;
    let spm = a.get_or("series-per-metric", Shape::DEFAULT_SERIES_PER_METRIC)?;
    let per_target = u64::from(gauges + counters) * u64::from(spm);
    if per_target == 0 {
        return Err("gauges+counters and series-per-metric must be > 0".into());
    }
    let series: Option<u64> = a.get("series")?;
    let targets: Option<u32> = a.get("targets")?;
    let targets = match (series, targets) {
        (Some(n), None) => {
            if n % per_target != 0 {
                return Err(format!(
                    "--series {n} is not a multiple of (gauges+counters)*series-per-metric = {per_target}; \
                     use --targets or adjust"
                ));
            }
            u32::try_from(n / per_target).map_err(|_| "too many targets")?
        }
        (None, Some(t)) => t,
        (Some(n), Some(t)) => {
            if u64::from(t) * per_target != n {
                return Err(format!("--series {n} != --targets {t} * {per_target}"));
            }
            t
        }
        (None, None) => return Err("--series or --targets is required".into()),
    };
    let rounds: u32 = a.get("rounds")?.ok_or("--rounds is required")?;
    let round_offset = a.get_or("round-offset", 0u32)?;
    let scrape_interval_ms = a.get_or("step-ms", SCRAPE_INTERVAL_MS)?;
    if scrape_interval_ms <= 0 {
        return Err("--step-ms must be > 0".into());
    }
    let start_ms = match a.get::<i64>("start-ms")? {
        Some(s) => s
            .checked_add(
                i64::from(round_offset)
                    .checked_mul(scrape_interval_ms)
                    .ok_or("window start timestamp overflows i64")?,
            )
            .ok_or("window start timestamp overflows i64")?,
        None if round_offset != 0 => return Err("nonzero --round-offset needs --start-ms".into()),
        None => {
            util::now_unix_ms() / scrape_interval_ms * scrape_interval_ms
                - i64::from(rounds) * scrape_interval_ms
        }
    };
    let churn = match a.get::<u32>("churn-every")? {
        None => {
            if a.str("churn").is_some() {
                return Err("--churn needs --churn-every".into());
            }
            None
        }
        Some(every) => Some(Churn {
            every,
            fraction: a.get_or("churn", 1.0f64)?,
        }),
    };
    let w = Workload {
        shape: Shape {
            targets,
            gauges,
            counters,
            series_per_metric: spm,
        },
        round_offset,
        rounds,
        start_ms,
        scrape_interval_ms,
        seed: a.get_or("seed", 1u64)?,
        batch: a.get_or("batch", 2000u32)?,
        churn,
    };
    w.validate()?;
    Ok(w)
}

struct Chunk {
    idx: u64,
    data: Vec<u8>,
    /// (body len, samples) per request.
    entries: Vec<(u32, u32)>,
    raw_bytes: u64,
}

fn generate_requests(
    requests: Range<u64>,
    threads: usize,
    encode: impl Fn(u64, &mut Vec<u8>) -> u32 + Sync,
    mut write_chunk: impl FnMut(Chunk) -> Result<(), String>,
) -> Result<(), String> {
    let next_chunk = AtomicU64::new(0);
    let chunks = (requests.end - requests.start).div_ceil(CHUNK_REQUESTS);
    std::thread::scope(|sc| {
        let (tx, rx) = mpsc::sync_channel::<Chunk>(threads * 2);
        for _ in 0..threads {
            let tx = tx.clone();
            let (next_chunk, encode, requests) = (&next_chunk, &encode, &requests);
            sc.spawn(move || {
                let mut raw = Vec::with_capacity(1 << 20);
                loop {
                    let c = next_chunk.fetch_add(1, Ordering::Relaxed);
                    if c >= chunks {
                        break;
                    }
                    let r0 = requests.start + c * CHUNK_REQUESTS;
                    let r1 = r0 + (requests.end - r0).min(CHUNK_REQUESTS);
                    let mut chunk = Chunk {
                        idx: c,
                        data: Vec::new(),
                        entries: Vec::new(),
                        raw_bytes: 0,
                    };
                    for i in r0..r1 {
                        raw.clear();
                        let n = encode(i, &mut raw);
                        let body = hourwing_remote::snappy_compress(&raw);
                        chunk.raw_bytes += raw.len() as u64;
                        chunk
                            .data
                            .extend_from_slice(&(body.len() as u32).to_le_bytes());
                        chunk.data.extend_from_slice(&body);
                        chunk.entries.push((body.len() as u32, n));
                    }
                    if tx.send(chunk).is_err() {
                        break;
                    }
                }
            });
        }
        drop(tx);

        let mut pending = BTreeMap::new();
        let mut want = 0;
        for chunk in rx {
            pending.insert(chunk.idx, chunk);
            while let Some(chunk) = pending.remove(&want) {
                write_chunk(chunk)?;
                want += 1;
            }
        }
        if want != chunks {
            return Err(format!(
                "generator threads exited early ({want}/{chunks} chunks)"
            ));
        }
        Ok(())
    })
}

pub fn run(raw: &[String]) -> Result<(), String> {
    let a = Args::parse(raw, &["force", "counter-state"])?;
    let w = workload_from_args(&a)?;
    let windowed = a.str("round-offset").is_some();
    let out = a.req_str("out")?;
    let threads = a.get_or("threads", util::cores())?.max(1);
    let force = a.switch("force")?;
    let rolling = a.switch("counter-state")?;
    let previous = a.str("previous-window");
    a.finish()?;

    let dir = Path::new(&out);
    let previous = previous.as_deref().map(Path::new);
    let mut counter_state = if rolling {
        if !windowed {
            return Err("--counter-state needs an explicit --round-offset".into());
        }
        if let Some(previous) = previous.filter(|_| dir.exists()) {
            let output_path = fs::canonicalize(dir).map_err(|e| format!("{out}: {e}"))?;
            let previous_path =
                fs::canonicalize(previous).map_err(|e| format!("{}: {e}", previous.display()))?;
            if output_path == previous_path {
                return Err("--out and --previous-window must be different directories".into());
            }
        }
        Some(CounterState::open(&w, previous)?)
    } else if previous.is_some() {
        return Err("--previous-window needs --counter-state".into());
    } else {
        None
    };
    fs::create_dir_all(dir).map_err(|e| format!("mkdir {out}: {e}"))?;
    let manifest_path = dir.join("manifest.json");
    if manifest_path.exists() {
        if !force {
            return Err(format!(
                "{} exists; pass --force to overwrite",
                manifest_path.display()
            ));
        }
        fs::remove_file(&manifest_path).map_err(|e| format!("{}: {e}", manifest_path.display()))?;
    }

    let crosses_day = w.start_ms.div_euclid(86_400_000) != w.end_ms().div_euclid(86_400_000);
    if crosses_day {
        eprintln!("warning: data crosses a UTC day boundary; per-day index costs differ from a single-day run");
    }

    let total = w.total_requests();
    eprintln!(
        "gen: {} active series ({} targets x {} metrics x {} series), rounds [{}..{}) ({} rounds), {} requests, {} samples, {} threads",
        w.shape.active_series(),
        w.shape.targets,
        w.shape.metrics(),
        w.shape.series_per_metric,
        w.round_offset,
        w.round_offset + w.rounds,
        w.rounds,
        total,
        w.total_samples(),
        threads
    );

    let t0 = Instant::now();
    let table = LabelTable::new(&w);
    let payload_tmp = dir.join("payloads.bin.tmp");
    let index_tmp = dir.join("index.bin.tmp");

    let mut pw = BufWriter::with_capacity(
        8 << 20,
        File::create(&payload_tmp).map_err(|e| e.to_string())?,
    );
    let mut iw = BufWriter::with_capacity(
        1 << 20,
        File::create(&index_tmp).map_err(|e| e.to_string())?,
    );
    let mut hasher = Sha256::new();
    let (mut payload_bytes, mut raw_bytes, mut samples) = (0u64, 0u64, 0u64);
    let mut last_report = Instant::now();
    let mut write_chunk = |chunk: Chunk| -> Result<(), String> {
        pw.write_all(&chunk.data)
            .map_err(|e| format!("write payloads: {e}"))?;
        hasher.update(&chunk.data);
        for (len, n) in chunk.entries {
            iw.write_all(&payload_bytes.to_le_bytes())
                .map_err(|e| e.to_string())?;
            iw.write_all(&len.to_le_bytes())
                .map_err(|e| e.to_string())?;
            iw.write_all(&n.to_le_bytes()).map_err(|e| e.to_string())?;
            payload_bytes += 4 + u64::from(len);
            samples += u64::from(n);
        }
        raw_bytes += chunk.raw_bytes;
        if last_report.elapsed().as_secs_f64() >= 5.0 {
            last_report = Instant::now();
            eprintln!(
                "gen: {:.1}% ({} MiB written)",
                100.0 * samples as f64 / w.total_samples() as f64,
                payload_bytes >> 20
            );
        }
        Ok(())
    };
    if let Some(state) = &mut counter_state {
        let per_round = w.requests_per_round();
        for round in 0..w.rounds {
            state.advance(&w, round);
            let first = u64::from(round) * per_round;
            generate_requests(
                first..first + per_round,
                threads,
                |i, raw| {
                    w.encode_request_with_values(&table, i, raw, |t, m, s, k| {
                        state.value(&w, t, m, s, k)
                    })
                },
                &mut write_chunk,
            )?;
        }
    } else {
        generate_requests(
            0..total,
            threads,
            |i, raw| w.encode_request(&table, i, raw),
            write_chunk,
        )?;
    }
    pw.into_inner()
        .map_err(|e| e.to_string())?
        .sync_all()
        .map_err(|e| e.to_string())?;
    iw.into_inner()
        .map_err(|e| e.to_string())?
        .sync_all()
        .map_err(|e| e.to_string())?;
    let sha = util::hex(&hasher.finalize());
    let gen_seconds = t0.elapsed().as_secs_f64();
    if samples != w.total_samples() {
        return Err(format!(
            "internal error: wrote {samples} samples, expected {}",
            w.total_samples()
        ));
    }

    fs::rename(&payload_tmp, dir.join("payloads.bin")).map_err(|e| e.to_string())?;
    fs::rename(&index_tmp, dir.join("index.bin")).map_err(|e| e.to_string())?;

    let (rev, dirty) = util::git_info();
    let (cpu_user, cpu_sys, max_rss) = util::rusage();
    let mut manifest = serde_json::json!({
        "format": "hourwing-loadgen/1",
        "workload": "avalanche-v0.7.0-scraped",
        "payload_format": "payloads.bin: [u32 LE len][snappy(WriteRequest)]*; index.bin: [u64 LE offset][u32 LE len][u32 LE samples]* per request",
        "targets": w.shape.targets,
        "gauges": w.shape.gauges,
        "counters": w.shape.counters,
        "series_per_metric": w.shape.series_per_metric,
        "label_count": crate::workload::LABEL_COUNT,
        "labels_per_series": crate::workload::LABELS_PER_SERIES,
        "active_series": w.shape.active_series(),
        "unique_series": w.unique_series(),
        "rounds": w.rounds,
        "scrape_interval_ms": w.scrape_interval_ms,
        "target_offset_step_ms": w.offset_step_ms(),
        "start_ms": w.start_ms,
        "end_ms": w.end_ms(),
        "crosses_utc_day": crosses_day,
        "seed": w.seed,
        "batch": w.batch,
        "churn": w.churn.map(|c| serde_json::json!({"every_rounds": c.every, "fraction": c.fraction, "churning_series_per_metric": w.churning_per_metric(), "cycles": w.cycles()})),
        "requests": total,
        "requests_per_round": w.requests_per_round(),
        "total_samples": samples,
        "payload_file_bytes": payload_bytes,
        "payload_raw_protobuf_bytes": raw_bytes,
        "payload_bytes_per_sample": util::r3(payload_bytes as f64 / samples as f64),
        "payloads_sha256": sha,
        "generated_at_unix_ms": util::now_unix_ms(),
        "generation_seconds": util::r3(gen_seconds),
        "generation_threads": threads,
        "generation_cpu_seconds": util::r3(cpu_user + cpu_sys),
        "generation_max_rss_bytes": max_rss,
        "generator": {"crate": env!("CARGO_PKG_NAME"), "version": env!("CARGO_PKG_VERSION"), "git_rev": rev, "git_dirty": dirty},
        "command": std::env::args().collect::<Vec<_>>(),
    });
    if windowed {
        manifest["round_offset"] = serde_json::json!(w.round_offset);
    }
    if let Some(state) = &counter_state {
        manifest["counter_state"] = state.publish(&w, dir)?;
    }
    let tmp = dir.join("manifest.json.tmp");
    fs::write(
        &tmp,
        serde_json::to_string_pretty(&manifest).map_err(|e| e.to_string())? + "\n",
    )
    .map_err(|e| e.to_string())?;
    fs::rename(&tmp, &manifest_path).map_err(|e| e.to_string())?;
    eprintln!(
        "gen: done in {:.2} s: {} requests, {} samples, payloads.bin {} bytes ({:.1} MiB, {:.2} B/sample, raw protobuf {:.1} MiB), sha256 {}",
        gen_seconds,
        total,
        samples,
        payload_bytes,
        payload_bytes as f64 / 1048576.0,
        payload_bytes as f64 / samples as f64,
        raw_bytes as f64 / 1048576.0,
        manifest["payloads_sha256"].as_str().unwrap_or("")
    );
    println!(
        "{}",
        serde_json::to_string(&manifest).map_err(|e| e.to_string())?
    );
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn v(s: &[&str]) -> Vec<String> {
        s.iter().map(|x| x.to_string()).collect()
    }

    fn churn_args(out: &Path, offset: Option<u32>, rounds: u32) -> Vec<String> {
        let mut args = v(&[
            "--targets=2",
            "--gauges=1",
            "--counters=1",
            "--series-per-metric=10",
            "--seed=42",
            "--batch=7",
            "--churn-every=3",
            "--churn=0.1",
            "--start-ms=1700000000000",
            "--threads=2",
            "--out",
            out.to_str().unwrap(),
        ]);
        args.push(format!("--rounds={rounds}"));
        if let Some(offset) = offset {
            args.push(format!("--round-offset={offset}"));
        }
        args
    }

    fn rolling_args(out: &Path, offset: u32, rounds: u32, previous: Option<&Path>) -> Vec<String> {
        let mut args = churn_args(out, Some(offset), rounds);
        args.push("--counter-state".into());
        if let Some(previous) = previous {
            args.extend(v(&["--previous-window", previous.to_str().unwrap()]));
        }
        args
    }

    #[test]
    fn series_flag_picks_targets() {
        let a = Args::parse(
            &v(&["--series", "1000000", "--rounds", "40", "--start-ms", "0"]),
            &[],
        )
        .unwrap();
        let w = workload_from_args(&a).unwrap();
        assert_eq!(w.shape.targets, 20);
        assert_eq!(w.shape.active_series(), 1_000_000);
        let a = Args::parse(&v(&["--series", "1000", "--rounds", "1"]), &[]).unwrap();
        assert!(workload_from_args(&a).is_err(), "not divisible by 50000");
        let a = Args::parse(
            &v(&[
                "--series",
                "1000",
                "--rounds",
                "1",
                "--gauges",
                "8",
                "--counters",
                "2",
                "--series-per-metric",
                "10",
            ]),
            &[],
        )
        .unwrap();
        assert_eq!(workload_from_args(&a).unwrap().shape.targets, 10);
    }

    #[test]
    fn default_start_is_aligned_and_ends_near_now() {
        let a = Args::parse(&v(&["--series", "50000", "--rounds", "4"]), &[]).unwrap();
        let w = workload_from_args(&a).unwrap();
        assert_eq!(w.start_ms % SCRAPE_INTERVAL_MS, 0);
        let now = util::now_unix_ms();
        assert!(w.end_ms() <= now && w.end_ms() > now - 4 * SCRAPE_INTERVAL_MS);
    }

    #[test]
    fn consecutive_windows_match_monolithic_payloads_across_churn() {
        use crate::dataset::{workload_from_manifest, Dataset};

        let generate = |offset: Option<u32>, rounds: u32| {
            let dir = tempfile::tempdir().unwrap();
            run(&churn_args(dir.path(), offset, rounds)).unwrap();
            let dataset = Dataset::open(dir.path().to_str().unwrap()).unwrap();
            (dir, dataset)
        };

        let (_full_dir, full) = generate(None, 10);
        assert!(full.manifest.get("round_offset").is_none());
        let full_workload = workload_from_manifest(&full.manifest).unwrap();
        let mut byte_offset = 0;
        let mut sample_count = 0;
        let mut previous_end = None;
        // Split at a churn boundary and inside an existing cycle. Both later windows also cross
        // a churn boundary internally, and the final request of each round is short.
        for (offset, rounds, cycles) in [(0, 3, 1), (3, 4, 2), (7, 3, 2)] {
            let (_dir, window) = generate(Some(offset), rounds);
            let workload = workload_from_manifest(&window.manifest).unwrap();
            assert_eq!(
                window.manifest["round_offset"].as_u64(),
                Some(u64::from(offset))
            );
            assert_eq!(workload.round_offset, offset);
            assert_eq!(workload.rounds, rounds);
            assert_eq!(workload.start_ms, full_workload.timestamp(0, offset));
            assert_eq!(
                workload.end_ms(),
                full_workload.timestamp(1, offset + rounds - 1)
            );
            assert_eq!(window.manifest["end_ms"], workload.end_ms());
            assert_eq!(window.manifest["churn"]["cycles"], cycles);
            assert_eq!(window.manifest["unique_series"], 36 + 4 * cycles);
            assert_eq!(window.entries.len(), (6 * rounds) as usize);
            assert!(window.preload_and_verify().1);
            if let Some(end) = previous_end {
                assert_eq!(workload.start_ms, end + workload.offset_step_ms());
            }
            previous_end = Some(workload.end_ms());

            let byte_end = byte_offset + window.map.len();
            assert!(
                window.map[..] == full.map[byte_offset..byte_end],
                "payloads differ in the window starting at round {offset}"
            );
            byte_offset = byte_end;
            let window_samples = window.manifest["total_samples"].as_u64().unwrap();
            assert_eq!(window_samples, 40 * u64::from(rounds));
            sample_count += window_samples;

            for key in crate::verify::pick_series(&workload, 10, 42) {
                let expected: Vec<_> = full_workload
                    .expected_samples(key)
                    .into_iter()
                    .filter(|(ts, _)| (workload.start_ms..=workload.end_ms()).contains(ts))
                    .collect();
                assert!(!expected.is_empty(), "{key:?} must exist in this window");
                assert_eq!(workload.expected_samples(key), expected, "{key:?}");
            }
        }
        assert_eq!(byte_offset, full.map.len());
        assert_eq!(sample_count, full_workload.total_samples());
    }

    #[test]
    fn rolling_counters_match_monolithic_at_churn_and_epoch_boundaries() {
        let root = tempfile::tempdir().unwrap();
        let full = root.path().join("full");
        run(&churn_args(&full, None, 10)).unwrap();
        let full_payloads = fs::read(full.join("payloads.bin")).unwrap();
        let mut byte_offset = 0;
        let mut previous: Option<std::path::PathBuf> = None;
        // Starts at odd and even churn boundaries, and continues a cycle on both parities.
        for (offset, rounds) in [(0, 3), (3, 1), (4, 2), (6, 1), (7, 3)] {
            let dir = root.path().join(offset.to_string());
            run(&rolling_args(&dir, offset, rounds, previous.as_deref())).unwrap();
            let body = fs::read(dir.join("payloads.bin")).unwrap();
            let end = byte_offset + body.len();
            assert!(
                body[..] == full_payloads[byte_offset..end],
                "window at round {offset}"
            );
            byte_offset = end;

            let manifest: serde_json::Value =
                serde_json::from_slice(&fs::read(dir.join("manifest.json")).unwrap()).unwrap();
            let checkpoint = &manifest["counter_state"];
            assert_eq!(checkpoint["format"], "hourwing-counter-state/1");
            assert_eq!(checkpoint["through_round"], offset + rounds - 1);
            let bytes = fs::read(dir.join("counter-state.bin")).unwrap();
            assert_eq!(bytes.len(), 2 * 10 * 8);
            assert_eq!(checkpoint["file_bytes"].as_u64(), Some(bytes.len() as u64));
            assert_eq!(
                checkpoint["sha256"].as_str().unwrap(),
                util::sha256_hex(&bytes)
            );
            fs::remove_file(dir.join("payloads.bin")).unwrap();
            fs::remove_file(dir.join("index.bin")).unwrap();
            previous = Some(dir);
        }
        assert_eq!(byte_offset, full_payloads.len());
    }

    #[test]
    fn rolling_counters_refuse_missing_mismatched_and_corrupt_state() {
        let root = tempfile::tempdir().unwrap();
        let prev = root.path().join("previous");
        let next = root.path().join("next");
        run(&rolling_args(&prev, 0, 3, None)).unwrap();

        let err = run(&rolling_args(&next, 3, 1, None)).unwrap_err();
        assert!(err.contains("needs --previous-window"), "{err}");
        let err = run(&rolling_args(&next, 4, 1, Some(&prev))).unwrap_err();
        assert!(err.contains("contiguous"), "{err}");
        let mut wrong_seed = rolling_args(&next, 3, 1, Some(&prev));
        *wrong_seed
            .iter_mut()
            .find(|arg| arg.as_str() == "--seed=42")
            .unwrap() = "--seed=43".into();
        let err = run(&wrong_seed).unwrap_err();
        assert!(err.contains("metadata does not match"), "{err}");

        let path = prev.join("counter-state.bin");
        let mut bytes = fs::read(&path).unwrap();
        bytes[0] ^= 1;
        fs::write(&path, &bytes).unwrap();
        let err = run(&rolling_args(&next, 3, 1, Some(&prev))).unwrap_err();
        assert!(err.contains("SHA-256 mismatch"), "{err}");
        bytes.pop().unwrap();
        fs::write(&path, &bytes).unwrap();
        let err = run(&rolling_args(&next, 3, 1, Some(&prev))).unwrap_err();
        assert!(err.contains("bytes, got"), "{err}");
        assert!(!next.exists());
    }

    #[test]
    fn writes_complete_dataset() {
        let dir = tempfile::tempdir().unwrap();
        let out = dir.path().to_str().unwrap().to_string();
        let args = v(&[
            "--targets",
            "3",
            "--gauges",
            "3",
            "--counters",
            "2",
            "--series-per-metric",
            "7",
            "--rounds",
            "5",
            "--batch",
            "20",
            "--start-ms",
            "1700000000000",
            "--threads",
            "3",
            "--out",
            &out,
        ]);
        run(&args).unwrap();
        assert!(run(&args).is_err(), "refuses to overwrite without --force");
        let m: serde_json::Value =
            serde_json::from_slice(&fs::read(dir.path().join("manifest.json")).unwrap()).unwrap();
        // 3*5*7 = 105 series/round, batch 20 -> 6 requests/round.
        assert_eq!(m["format"], "hourwing-loadgen/1");
        assert_eq!(m["generator"]["crate"], "hourwing-loadgen");
        assert_eq!(m["requests"], 30);
        assert_eq!(m["total_samples"], 525);
        let payloads = fs::read(dir.path().join("payloads.bin")).unwrap();
        assert_eq!(m["payloads_sha256"], util::sha256_hex(&payloads));
        let index = fs::read(dir.path().join("index.bin")).unwrap();
        assert_eq!(index.len(), 30 * 16);
        let mut off = 0usize;
        let mut samples = 0u64;
        let mut dec = Vec::new();
        for e in index.chunks(16) {
            let o = u64::from_le_bytes(e[0..8].try_into().unwrap()) as usize;
            let len = u32::from_le_bytes(e[8..12].try_into().unwrap()) as usize;
            let n = u32::from_le_bytes(e[12..16].try_into().unwrap());
            assert_eq!(o, off);
            assert_eq!(
                u32::from_le_bytes(payloads[o..o + 4].try_into().unwrap()) as usize,
                len
            );
            hourwing_remote::snappy_decompress(&payloads[o + 4..o + 4 + len], 1 << 30, &mut dec)
                .unwrap();
            let mut scratch = hourwing_remote::SeriesBuf::default();
            let mut cnt = 0;
            hourwing_remote::for_each_series(&dec, &mut scratch, |_| {
                cnt += 1;
                Ok(())
            })
            .unwrap();
            assert_eq!(cnt, n);
            samples += u64::from(n);
            off = o + 4 + len;
        }
        assert_eq!(off, payloads.len());
        assert_eq!(samples, 525);
        // Same parameters, different thread count -> identical bytes.
        let dir2 = tempfile::tempdir().unwrap();
        let mut args2 = args.clone();
        let n = args2.len();
        args2[n - 1] = dir2.path().to_str().unwrap().to_string();
        args2[n - 3] = "1".to_string();
        run(&args2).unwrap();
        assert_eq!(
            fs::read(dir2.path().join("payloads.bin")).unwrap(),
            payloads
        );

        let current = crate::dataset::Dataset::open(&out).unwrap();
        assert_eq!(current.entries.len(), 30);
        assert!(current.preload_and_verify().1);
        let mut legacy = m;
        legacy["format"] = serde_json::json!("cdb-loadgen/1");
        legacy["generator"]["crate"] = serde_json::json!("cdb-loadgen");
        fs::write(
            dir.path().join("manifest.json"),
            serde_json::to_vec(&legacy).unwrap(),
        )
        .unwrap();
        let legacy = crate::dataset::Dataset::open(&out).unwrap();
        assert_eq!(legacy.entries.len(), current.entries.len());
        assert_eq!(legacy.sha256(), current.sha256());
        assert!(legacy.preload_and_verify().1);
        let legacy_workload = crate::dataset::workload_from_manifest(&legacy.manifest).unwrap();
        assert_eq!(legacy_workload.round_offset, 0);
        assert_eq!(legacy_workload.rounds, 5);
    }
}
