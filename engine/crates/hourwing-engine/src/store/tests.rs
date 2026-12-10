//! Store acceptance tests (DESIGN.md 11.3-11.6).

use super::*;
use crate::part::MS_PER_DAY;
use crate::query::parse_selector;
use hourwing_faultfs::{Action, CrashFs, FaultFs, Op, PathMatch, RealFs, Rule};
use std::collections::BTreeMap;
use std::sync::atomic::AtomicBool;

mod histograms;
mod lock_lifecycle;
mod metric_metadata;
mod read_views;

type Oracle = BTreeMap<Vec<(Vec<u8>, Vec<u8>)>, BTreeMap<i64, u64>>;

fn cfg_manual() -> StoreConfig {
    StoreConfig {
        wal: WalConfig {
            segment_bytes: 4096,
            ..WalConfig::default()
        },
        background: false,
        max_parts_per_day: 2,
        staging_shards: 4,
        zstd_level: 1,
        ..StoreConfig::default()
    }
}

fn labels_of(i: u32) -> Vec<(Vec<u8>, Vec<u8>)> {
    vec![
        (b"__name__".to_vec(), format!("m{}", i % 3).into_bytes()),
        (b"job".to_vec(), b"j".to_vec()),
        (b"series_id".to_vec(), format!("{i}").into_bytes()),
    ]
}

/// Writes `samples` (series index, ts, value) as one request and waits for durability.
fn write<F: Fs + Clone + 'static>(
    s: &Store<F>,
    samples: &[(u32, i64, f64)],
    oracle: &mut Oracle,
) -> Result<()> {
    let owned: Vec<Vec<(Vec<u8>, Vec<u8>)>> = samples.iter().map(|x| labels_of(x.0)).collect();
    let mut b = Batch::default();
    for (k, &(_, ts, v)) in samples.iter().enumerate() {
        b.push_series(owned[k].iter().map(|(n, v)| (&n[..], &v[..])), [(ts, v)]);
    }
    let lsn = s.ingest(&mut b)?;
    if let Some(l) = lsn {
        s.wait_durable(l)?;
    }
    for &(i, ts, v) in samples {
        oracle
            .entry(labels_of(i))
            .or_default()
            .insert(ts, v.to_bits());
    }
    Ok(())
}

fn read_all<F: Fs + Clone + 'static>(s: &Store<F>) -> Oracle {
    let m = parse_selector(r#"{job="j"}"#).unwrap();
    let mut out = Oracle::new();
    s.export(&m, i64::MIN, i64::MAX, |series, ts, vals| {
        let mut l = Vec::new();
        series.labels(&mut l);
        let key: Vec<(Vec<u8>, Vec<u8>)> =
            l.iter().map(|(a, b)| (a.to_vec(), b.to_vec())).collect();
        let e = out.entry(key).or_default();
        for (&t, &v) in ts.iter().zip(vals) {
            assert!(
                e.insert(t, v.to_bits()).is_none(),
                "duplicate timestamp in export"
            );
        }
        Ok(())
    })
    .unwrap();
    out
}

#[test]
fn store_rejects_zero_thresholds_before_creating_files_and_accepts_one() {
    for (seal_rows, checkpoint_bytes) in [(0, 1), (1, 0), (0, 0), (1, 1)] {
        let td = tempfile::tempdir().unwrap();
        let root = td.path().join("db");
        let cfg = StoreConfig {
            seal_rows,
            checkpoint_bytes,
            ..cfg_manual()
        };
        let result = Store::open(RealFs::default(), &root, cfg);
        if seal_rows == 0 || checkpoint_bytes == 0 {
            assert!(matches!(result, Err(Error::Invalid(_))));
            assert!(!root.exists());
        } else {
            let store = result.unwrap();
            assert!(root.join("MANIFEST").is_file());
            drop(store);
        }
    }
}

#[test]
fn bounded_export_charges_versions_before_materializing_the_result() {
    let dir = tempfile::tempdir().unwrap();
    let store = Store::open(RealFs::default(), dir.path(), cfg_manual()).unwrap();
    let mut oracle = Oracle::new();
    write(&store, &[(0, T0, 1.0), (1, T0, 2.0)], &mut oracle).unwrap();
    store.checkpoint().unwrap();
    write(&store, &[(0, T0, 3.0)], &mut oracle).unwrap();
    let selector = parse_selector("m0").unwrap();

    let result = store.export_bounded(
        &selector,
        T0,
        T0,
        &mut ExportBudget::new(2, 1),
        |_, _, _| {
            panic!("one output sample still needed two stored rows");
        },
    );
    assert!(matches!(
        result,
        Err(Error::ReadLimit(
            "too many sample rows in the selected range"
        ))
    ));

    let mut budget = ExportBudget::new(1, 2);
    let mut actual = Vec::new();
    store
        .export_bounded(&selector, T0, T0, &mut budget, |_, times, values| {
            actual.extend(times.iter().copied().zip(values.iter().copied()));
            Ok(())
        })
        .unwrap();
    assert_eq!(actual, [(T0, 3.0)]);
    assert!(matches!(
        store.export_bounded(&selector, T0, T0, &mut budget, |_, _, _| unreachable!()),
        Err(Error::ReadLimit("too many selected series"))
    ));
    assert_eq!(read_all(&store), oracle);
}

/// `got` contains every acknowledged sample with its acknowledged value (A ⊆ R).
fn assert_contains(got: &Oracle, acked: &Oracle, what: &str) {
    for (k, samples) in acked {
        let g = got
            .get(k)
            .unwrap_or_else(|| panic!("{what}: series {k:?} missing"));
        for (t, v) in samples {
            assert_eq!(g.get(t), Some(v), "{what}: series {k:?} ts {t}");
        }
    }
}

const T0: i64 = 1_700_000_000_000 - 1_700_000_000_000 % MS_PER_DAY + MS_PER_DAY - 60_000;

fn workload(round: u32, n: u32) -> Vec<(u32, i64, f64)> {
    (0..n)
        .map(|i| {
            (
                i,
                T0 + round as i64 * 15_000,
                ((i * 7 + round * 13) % 100) as f64,
            )
        })
        .collect()
}

#[test]
fn roundtrip_through_every_stage_and_restart() {
    let td = tempfile::tempdir().unwrap();
    let root = td.path().join("db");
    let mut oracle = Oracle::new();
    {
        let s = Store::open(RealFs::default(), &root, cfg_manual()).unwrap();
        for r in 0..3 {
            write(&s, &workload(r, 50), &mut oracle).unwrap();
        }
        assert_eq!(read_all(&s), oracle, "staging");
        assert!(s.seal().unwrap());
        assert_eq!(read_all(&s), oracle, "sealed");
        write(&s, &[(500, T0, 1.0), (501, T0, 2.0)], &mut oracle).unwrap(); // new series, gen 2
        for r in 3..6 {
            // Rounds 4.. cross midnight: two days.
            write(&s, &workload(r, 50), &mut oracle).unwrap();
        }
        assert!(s.checkpoint().unwrap());
        assert_eq!(read_all(&s), oracle, "checkpointed");
        for r in 6..12 {
            write(&s, &workload(r, 50), &mut oracle).unwrap();
            s.checkpoint().unwrap();
        }
        let st = s.stats();
        assert!(st.disk_parts > 4, "{st:?}");
        assert!(s.merge(false).unwrap() > 0);
        assert_eq!(read_all(&s), oracle, "merged");
        // Unflushed tail, then a crash-like drop (no close): replay must restore it.
        write(&s, &workload(12, 50), &mut oracle).unwrap();
    }
    let s = Store::open(RealFs::default(), &root, cfg_manual()).unwrap();
    assert_eq!(read_all(&s), oracle, "after reopen with WAL replay");
    assert_eq!(s.stats().series, 52);
    s.merge(true).unwrap();
    let st = s.stats();
    assert_eq!(
        st.disk_parts, 2,
        "one part per day after a full merge: {st:?}"
    );
    s.close().unwrap();
    drop(s);
    // Delete the WAL entirely after a graceful close: the manifest alone must be complete.
    std::fs::remove_dir_all(root.join("wal")).unwrap();
    let s = Store::open(RealFs::default(), &root, cfg_manual()).unwrap();
    assert_eq!(read_all(&s), oracle, "after graceful close, without WAL");
    assert_eq!(
        s.stats().staged_rows,
        0,
        "graceful close leaves nothing to replay"
    );
}

/// DESIGN 11.6: the value written last (highest WAL position) wins after seal, checkpoint, merge
/// and restart, including duplicates inside one request and across concurrent writers.
#[test]
fn conflicting_writes_resolve_by_wal_order() {
    let td = tempfile::tempdir().unwrap();
    let root = td.path().join("db");
    let mut oracle = Oracle::new();
    let s = Store::open(RealFs::default(), &root, cfg_manual()).unwrap();
    write(&s, &[(1, T0, 1.0), (1, T0, 2.0)], &mut oracle).unwrap(); // in-request duplicate
    s.seal().unwrap();
    write(&s, &[(1, T0, 3.0)], &mut oracle).unwrap(); // newer generation
    s.checkpoint().unwrap();
    write(&s, &[(1, T0, 4.0)], &mut oracle).unwrap();
    s.checkpoint().unwrap();
    write(&s, &[(1, T0, 5.0)], &mut oracle).unwrap();
    s.checkpoint().unwrap();
    s.merge(true).unwrap();
    write(&s, &[(1, T0, 6.0)], &mut oracle).unwrap(); // staging beats disk
    assert_eq!(read_all(&s), oracle);
    // Concurrent writers to the same (series, ts): the final value is the one with the highest
    // LSN, which is whatever was appended last; check reads agree before and after restart.
    let s = Arc::new(s);
    let mut hs = Vec::new();
    for t in 0..4 {
        let s = s.clone();
        hs.push(std::thread::spawn(move || {
            let mut o = Oracle::new();
            for k in 0..50 {
                write(&s, &[(2, T0, (t * 1000 + k) as f64)], &mut o).unwrap();
                if k % 10 == 0 {
                    s.seal().unwrap();
                }
            }
        }));
    }
    for h in hs {
        h.join().unwrap();
    }
    let before = read_all(&s);
    s.checkpoint().unwrap();
    s.merge(true).unwrap();
    assert_eq!(read_all(&s), before);
    let s = Arc::try_unwrap(s).ok().unwrap();
    s.close().unwrap();
    drop(s);
    let s = Store::open(RealFs::default(), &root, cfg_manual()).unwrap();
    assert_eq!(read_all(&s), before);
    assert_eq!(before[&labels_of(1)][&T0], 6.0f64.to_bits());
}

/// DESIGN 11.4 and 11.5: crash images at every step of ingest -> seal -> checkpoint (a request
/// spanning two days and creating series) -> merge -> reclaim recover every acknowledged sample.
#[test]
fn crash_images_never_lose_acknowledged_samples() {
    let crash = CrashFs::new();
    let root = Path::new("/db");
    let cfg = StoreConfig {
        wal: WalConfig {
            segment_bytes: 300,
            ..WalConfig::default()
        },
        ..cfg_manual()
    };
    let s = Store::open(crash.clone(), root, cfg.clone()).unwrap();
    crash.start_recording(128).unwrap();
    // acked oracle snapshot per recorded step count
    let mut acked: Vec<(usize, Oracle)> = vec![(crash.steps().len(), Oracle::new())];
    let mut oracle = Oracle::new();
    type Step = Box<dyn Fn(&Store<CrashFs>, &mut Oracle)>;
    let script: Vec<Step> = vec![
        Box::new(|s, o| write(s, &workload(0, 3), o).unwrap()),
        Box::new(|s, o| write(s, &workload(5, 3), o).unwrap()), // next day
        Box::new(|s, _| {
            s.checkpoint().unwrap();
        }),
        Box::new(|s, o| write(s, &[(3, T0, 9.0), (0, T0 + MS_PER_DAY, 8.0)], o).unwrap()), // two days, new series
        Box::new(|s, _| {
            s.checkpoint().unwrap();
        }),
        Box::new(|s, o| write(s, &workload(1, 4), o).unwrap()),
        Box::new(|s, _| {
            s.seal().unwrap();
        }),
        // New series created in the second generation of a two-generation checkpoint.
        Box::new(|s, o| write(s, &[(20, T0 + 1, 1.0), (21, T0 + 2, 2.0)], o).unwrap()),
        Box::new(|s, _| {
            s.checkpoint().unwrap();
        }),
        Box::new(|s, _| {
            s.merge(true).unwrap();
        }),
        Box::new(|s, o| write(s, &workload(2, 4), o).unwrap()),
    ];
    for step in &script {
        step(&s, &mut oracle);
        acked.push((crash.steps().len(), oracle.clone()));
    }
    let steps = crash.steps();
    assert!(
        steps.len() < 128,
        "recording bound reached ({}); shrink the script",
        steps.len()
    );
    // The script must actually reclaim WAL segments (otherwise reclamation order is untested).
    let wal_files = crash.read_dir(&root.join("wal")).unwrap();
    assert!(
        !wal_files
            .iter()
            .any(|e| e.path.ends_with("0000000000000000.wal")),
        "segment 0 was never reclaimed"
    );
    eprintln!(
        "crash test: {} steps, {} wal files",
        steps.len(),
        wal_files.len()
    );
    let mut images = 0;
    for (k, step) in steps.iter().enumerate() {
        // Everything acknowledged at or before step k must survive.
        // acked[i].0 is the number of steps recorded when the ack was observed; step index k is
        // the state after k+1 recorded calls, so an ack is covered from k = count - 1 on.
        let must = acked
            .iter()
            .rev()
            .find(|(c, _)| *c <= k + 1)
            .map(|x| x.1.clone())
            .unwrap_or_default();
        for image in step.crash_images(4096).unwrap() {
            images += 1;
            let fs = image.recover();
            let r = Store::open(fs, root, cfg.clone())
                .unwrap_or_else(|e| panic!("step {k} ({:?}): recovery failed: {e}", step.op));
            assert_contains(
                &read_all(&r),
                &must,
                &format!("step {k} {:?} {:?}", step.op, step.path),
            );
        }
    }
    assert!(images > 200, "expected many crash images, got {images}");
    // The final acknowledged write must be required by at least the last step.
    assert!(
        acked.last().unwrap().0 <= steps.len(),
        "final ack not covered by any step"
    );
}

/// DESIGN 11.3: injected I/O failures in checkpoints and merges fail-stop the store without a
/// false acknowledgement, and a fresh session recovers every acknowledged sample.
#[test]
fn injected_failures_fail_stop_and_recover() {
    let cases: Vec<(Op, Action, &str)> = vec![
        (Op::WriteAt, Action::Eio, "data"),
        (Op::WriteAt, Action::Enospc, "data"),
        (Op::SyncAll, Action::SyncFailure, "data"),
        (Op::SyncDir, Action::SyncFailure, "data"),
        (Op::Open, Action::Enospc, "data"),
        (Op::Rename, Action::Eio, ""),
        (Op::SyncAll, Action::SyncFailure, "MANIFEST.tmp"),
        (Op::Unlink, Action::Eio, "data"),
        (Op::Unlink, Action::Eio, "wal"),
        (Op::SyncData, Action::SyncFailure, "wal"),
        (Op::WriteAt, Action::TornWrite(5), "wal"),
    ];
    for (op, action, sub) in cases {
        for nth in 1..=3u64 {
            let td = tempfile::tempdir().unwrap();
            let root = td.path().join("db");
            std::fs::create_dir_all(root.join("data")).unwrap();
            let path = if sub.is_empty() {
                PathMatch::Prefix(root.clone())
            } else {
                PathMatch::Prefix(root.join(sub))
            };
            let mut oracle = Oracle::new();
            let mut acked = Oracle::new();
            {
                // Open cleanly, then install the fault for the rest of the session.
                drop(Store::open(RealFs::default(), &root, cfg_manual()).unwrap());
                let rules = vec![Rule {
                    op,
                    path: path.clone(),
                    action: action.clone(),
                    nth: Some(nth),
                    one_in: 1,
                }];
                let fs = FaultFs::new(RealFs::default(), 11, rules).unwrap();
                let s = match Store::open(fs, &root, cfg_manual()) {
                    Ok(s) => s,
                    Err(_) => continue, // the fault hit recovery itself: nothing was acknowledged
                };
                for r in 0..8 {
                    let mut o = oracle.clone();
                    match write(&s, &workload(r, 5), &mut o) {
                        Ok(()) => {
                            oracle = o;
                            acked = oracle.clone();
                        }
                        Err(_) => break,
                    }
                    if s.checkpoint().is_err() || s.merge(false).is_err() {
                        // fail-stop: everything after must fail
                        assert!(
                            write(&s, &workload(100, 1), &mut Oracle::new()).is_err(),
                            "{op:?} {action:?} {nth}: write after fail-stop"
                        );
                        break;
                    }
                }
            }
            let s = Store::open(RealFs::default(), &root, cfg_manual()).unwrap_or_else(|e| {
                panic!("{op:?} {action:?} {sub} nth {nth}: recovery refused: {e}")
            });
            assert_contains(
                &read_all(&s),
                &acked,
                &format!("{op:?} {action:?} {sub} nth {nth}"),
            );
        }
    }
}

#[test]
fn rejects_bad_input_without_side_effects() {
    let td = tempfile::tempdir().unwrap();
    let s = Store::open(RealFs::default(), &td.path().join("db"), cfg_manual()).unwrap();
    let mut b = Batch::default();
    b.push_series([(&b"a"[..], &b"1"[..]), (&b"a"[..], &b"2"[..])], [(1, 1.0)]);
    assert!(s.ingest(&mut b).unwrap_err().is_invalid());
    let oversized_name = "名".repeat(labels::MAX_NAME_LEN / "名".len() + 1);
    let oversized_value = vec![b'x'; labels::MAX_VALUE_LEN + 1];
    for (name, value) in [
        (&[0xff][..], &b"1"[..]),
        (&b""[..], &b"1"[..]),
        (oversized_name.as_bytes(), &b"1"[..]),
        (&b"job"[..], &[0xff][..]),
        (&b"job"[..], oversized_value.as_slice()),
    ] {
        let mut b = Batch::default();
        b.push_series([(name, value)], [(1, 1.0)]);
        assert!(s.ingest(&mut b).unwrap_err().is_invalid());
    }
    assert_eq!(s.stats().series, 0);
    assert_eq!(s.stats().next_lsn, 0);
}

#[test]
fn refuses_unknown_files_and_missing_manifest() {
    let td = tempfile::tempdir().unwrap();
    let root = td.path().join("db");
    {
        let s = Store::open(RealFs::default(), &root, cfg_manual()).unwrap();
        write(&s, &workload(0, 3), &mut Oracle::new()).unwrap();
        s.close().unwrap();
    }
    std::fs::write(root.join("data/junk"), b"x").unwrap();
    assert!(Store::open(RealFs::default(), &root, cfg_manual()).is_err());
    std::fs::remove_file(root.join("data/junk")).unwrap();
    std::fs::rename(root.join("MANIFEST"), root.join("M.bak")).unwrap();
    assert!(
        Store::open(RealFs::default(), &root, cfg_manual()).is_err(),
        "unknown root entry"
    );
    std::fs::remove_file(root.join("M.bak")).unwrap();
    assert!(
        Store::open(RealFs::default(), &root, cfg_manual()).is_err(),
        "data without a manifest"
    );
}

/// Requests larger than one WAL frame are split; acknowledgement covers every frame.
#[test]
fn large_request_is_split_into_frames() {
    let td = tempfile::tempdir().unwrap();
    let root = td.path().join("db");
    let s = Store::open(RealFs::default(), &root, cfg_manual()).unwrap();
    let mut oracle = Oracle::new();
    let n = MAX_SAMPLES_PER_FRAME + 1000;
    let samples: Vec<(u32, i64, f64)> = (0..n)
        .map(|k| ((k % 7) as u32, T0 + k as i64, k as f64))
        .collect();
    let before = s.stats().next_lsn;
    write(&s, &samples, &mut oracle).unwrap();
    assert!(
        s.stats().next_lsn - before >= 2 + 7,
        "split into at least two sample frames"
    );
    drop(s);
    let s = Store::open(RealFs::default(), &root, cfg_manual()).unwrap();
    assert_eq!(read_all(&s), oracle);
}

/// A graceful close reclaims the WAL even before the next open.
#[test]
fn close_reclaims_wal_below_the_manifest_cut() {
    let td = tempfile::tempdir().unwrap();
    let root = td.path().join("db");
    let mut oracle = Oracle::new();
    {
        let s = Store::open(
            RealFs::default(),
            &root,
            StoreConfig {
                background: false,
                ..StoreConfig::default()
            },
        )
        .unwrap();
        for r in 0..20 {
            write(&s, &workload(r, 20), &mut oracle).unwrap();
        }
        let original = root.join("wal/0000000000000000.wal");
        assert!(std::fs::metadata(&original).unwrap().len() > crate::wal::HEADER_LEN as u64);
        s.close().unwrap();
        assert!(!original.exists());
        let replacement = root.join("wal/0000000000000001.wal");
        assert_eq!(
            std::fs::metadata(&replacement).unwrap().len(),
            crate::wal::HEADER_LEN as u64
        );
    }
    let s = Store::open(RealFs::default(), &root, cfg_manual()).unwrap();
    assert_eq!(s.stats().wal_segments, 1);
    assert_eq!(std::fs::read_dir(root.join("wal")).unwrap().count(), 1);
    assert_eq!(read_all(&s), oracle);
}

/// Store review (gpt-6.1-sol): a controlled two-writer/sealer schedule with an independent LSN
/// oracle. Writer A appends first (lower LSN) and pauses before publishing to staging; writer B
/// appends the same (series, ts) with a higher LSN, stages and is acknowledged; a checkpoint is
/// requested while A is paused; then A is released. B's value must win in every view.
#[test]
fn paused_lower_lsn_writer_does_not_win() {
    use std::sync::mpsc;
    let td = tempfile::tempdir().unwrap();
    let root = td.path().join("db");
    let s = Arc::new(Store::open(RealFs::default(), &root, cfg_manual()).unwrap());
    // Create the series first so neither request defines it.
    write(&s, &[(7, T0 - 1, 0.0)], &mut Oracle::new()).unwrap();
    let (paused_tx, paused_rx) = mpsc::channel::<()>();
    let (release_tx, release_rx) = mpsc::channel::<()>();
    let release_rx = Arc::new(Mutex::new(release_rx));
    let fired = Arc::new(AtomicBool::new(false));
    // Only writer A's thread pauses (other tests may ingest concurrently in this process).
    let target: Arc<Mutex<Option<std::thread::ThreadId>>> = Arc::new(Mutex::new(None));
    {
        let fired = fired.clone();
        let target = target.clone();
        let paused_tx = Mutex::new(paused_tx);
        let release_rx = release_rx.clone();
        *AFTER_APPEND_HOOK.lock() = Some(Arc::new(move || {
            if *target.lock() == Some(std::thread::current().id())
                && !fired.swap(true, Ordering::SeqCst)
            {
                paused_tx.lock().send(()).unwrap();
                release_rx.lock().recv().unwrap();
            }
        }));
    }
    let lsn_before = s.stats().next_lsn;
    let sa = s.clone();
    let ta = target.clone();
    let a = std::thread::spawn(move || {
        *ta.lock() = Some(std::thread::current().id());
        write(&sa, &[(7, T0, 1.0)], &mut Oracle::new()).unwrap()
    });
    paused_rx.recv().unwrap();
    let a_lsn = lsn_before; // A's frame is the only one appended so far
    assert_eq!(s.stats().next_lsn, a_lsn + 1);
    // B: higher LSN, same (series, ts); acknowledged while A is paused.
    write(&s, &[(7, T0, 2.0)], &mut Oracle::new()).unwrap();
    assert_eq!(s.stats().next_lsn, a_lsn + 2, "B got the higher LSN");
    // Request a checkpoint while A is paused (it must wait for A to publish).
    let sc = s.clone();
    let ck = std::thread::spawn(move || sc.checkpoint().unwrap());
    std::thread::sleep(Duration::from_millis(100));
    release_tx.send(()).unwrap();
    a.join().unwrap();
    ck.join().unwrap();
    *AFTER_APPEND_HOOK.lock() = None;
    let want = 2.0f64.to_bits();
    assert_eq!(read_all(&s)[&labels_of(7)][&T0], want, "after checkpoint");
    s.merge(true).unwrap();
    assert_eq!(read_all(&s)[&labels_of(7)][&T0], want, "after merge");
    let s = Arc::try_unwrap(s).ok().unwrap();
    drop(s); // crash-like: no close
    let s = Store::open(RealFs::default(), &root, cfg_manual()).unwrap();
    assert_eq!(read_all(&s)[&labels_of(7)][&T0], want, "after recovery");
}

/// Store review: recovery replays a long WAL suffix in bounded generations and installs it.
#[test]
fn long_replay_is_bounded_and_installed() {
    let td = tempfile::tempdir().unwrap();
    let root = td.path().join("db");
    let cfg = StoreConfig {
        seal_rows: 100,
        ..cfg_manual()
    };
    let mut oracle = Oracle::new();
    {
        let s = Store::open(RealFs::default(), &root, cfg.clone()).unwrap();
        for r in 0..30 {
            write(&s, &workload(r, 40), &mut oracle).unwrap();
        }
        // no seal, no checkpoint, no close
    }
    let s = Store::open(RealFs::default(), &root, cfg).unwrap();
    let st = s.stats();
    assert_eq!(st.staged_rows, 0, "{st:?}");
    assert!(st.disk_parts >= 1 && st.checkpoints >= 1, "{st:?}");
    assert_eq!(read_all(&s), oracle);
}

/// Store review: a store that fail-stopped refuses merges and checkpoints.
#[test]
fn no_merge_or_checkpoint_after_fail_stop() {
    let td = tempfile::tempdir().unwrap();
    let root = td.path().join("db");
    std::fs::create_dir_all(root.join("data")).unwrap();
    drop(Store::open(RealFs::default(), &root, cfg_manual()).unwrap());
    // Fail the 3rd part-file creation (checkpoints 1 and 2 succeed, 3 fails).
    let rules = vec![Rule {
        op: Op::Open,
        path: PathMatch::Prefix(root.join("data")),
        action: Action::Enospc,
        nth: Some(5),
        one_in: 1,
    }];
    let fs = FaultFs::new(RealFs::default(), 12, rules).unwrap();
    let s = Store::open(fs, &root, cfg_manual()).unwrap();
    let mut oracle = Oracle::new();
    let mut failed = false;
    for r in 0..6 {
        write(&s, &workload(r, 3), &mut oracle).unwrap();
        if s.checkpoint().is_err() {
            failed = true;
            break;
        }
    }
    assert!(failed, "fault must hit a checkpoint");
    let installed = s.inner.state.lock().manifest.checkpoint;
    assert!(installed > 0, "fixture requires an installed checkpoint");
    let parts_before = std::fs::read_dir(root.join("data")).unwrap().count();
    assert!(s.merge(true).is_err());
    assert!(s.checkpoint().is_err());
    assert_eq!(
        std::fs::read_dir(root.join("data")).unwrap().count(),
        parts_before,
        "no files touched after fail-stop"
    );
    drop(s);
    let s = Store::open(RealFs::default(), &root, cfg_manual()).unwrap();
    assert_contains(&read_all(&s), &oracle, "after fail-stop");
    assert!(
        s.stats().checkpoints >= installed,
        "recovered store reports its installed checkpoint"
    );
}

#[test]
fn second_opener_is_refused() {
    let td = tempfile::tempdir().unwrap();
    let root = td.path().join("db");
    let s = Store::open(RealFs::default(), &root, cfg_manual()).unwrap();
    assert!(Store::open(RealFs::default(), &root, cfg_manual()).is_err());
    drop(s);
    assert!(Store::open(RealFs::default(), &root, cfg_manual()).is_ok());
}

/// A successful rename is not a publication receipt until the parent barrier succeeds.
/// This exercises process-reopen recovery, not power loss or head rotation.
#[test]
fn checkpoint_recovers_from_postrename_directory_sync_failure() {
    let td = tempfile::tempdir().unwrap();
    let root = td.path();
    let manifest_path = root.join("MANIFEST");
    let mut expected = Oracle::new();
    let seed = Store::open(RealFs::default(), root, cfg_manual()).unwrap();
    write(&seed, &[(0, T0, 10.0)], &mut expected).unwrap();
    assert!(seed.checkpoint().unwrap());
    drop(seed);
    let committed = std::fs::read(&manifest_path).unwrap();
    let prefix = Manifest::decode(&committed).unwrap().replay_from;

    // Existing-store open syncs root for data-dir ensure, MANIFEST stabilization,
    // and WAL-dir ensure. The fourth root sync follows the publication rename.
    // The namespace and cut assertions below reject an incorrectly placed fault.
    let mut fault = Rule::once(
        Op::SyncDir,
        PathMatch::Exact(root.to_path_buf()),
        Action::Eio,
    );
    fault.nth = Some(4);
    let fs = FaultFs::new(RealFs::default(), 1, vec![fault]).unwrap();
    let db = Store::open(fs.clone(), root, cfg_manual()).unwrap();
    write(
        &db,
        &[(0, T0 + 1, 11.0), (1, T0 + 2, 12.0), (2, T0 + 3, 13.0)],
        &mut expected,
    )
    .unwrap();
    let cut = db.inner.wal.next_lsn();
    assert!(cut > prefix);
    assert!(fs.faults().is_empty());
    let wal_inventory = || {
        let mut files = std::fs::read_dir(root.join("wal"))
            .unwrap()
            .map(|entry| {
                let path = entry.unwrap().path();
                (
                    path.file_name().unwrap().to_owned(),
                    std::fs::read(&path).unwrap(),
                )
            })
            .collect::<Vec<_>>();
        files.sort_by(|a, b| a.0.cmp(&b.0));
        files
    };
    let confirmed_wal = wal_inventory();
    let error = db.checkpoint().unwrap_err();
    assert!(error.to_string().contains("publish MANIFEST"), "{error}");
    let faults = fs.faults();
    assert_eq!(faults.len(), 1);
    assert!(matches!(
        (&faults[0].op, &faults[0].action),
        (Op::SyncDir, Action::Eio)
    ));
    assert_eq!(faults[0].path, root);
    assert!(
        !root.join("MANIFEST.tmp").exists(),
        "rename must have succeeded"
    );
    let published = std::fs::read(&manifest_path).unwrap();
    assert_ne!(published, committed);
    let candidate = Manifest::decode(&published).unwrap();
    assert_eq!((candidate.replay_from, candidate.next_local), (cut, 3));
    assert_eq!(db.stats().replay_from, prefix);
    assert!(db.stats().failed.is_some());
    assert_eq!(read_all(&db), expected);
    assert_eq!(
        wal_inventory(),
        confirmed_wal,
        "failed publication cannot reclaim confirmed WAL"
    );
    let key = labels_of(3);
    let mut rejected = Batch::default();
    rejected.push_series(key.iter().map(|(k, v)| (&k[..], &v[..])), [(T0 + 4, 14.0)]);
    assert!(db.ingest(&mut rejected).is_err());
    assert_eq!(db.inner.wal.next_lsn(), cut);
    drop(db);

    let recovered = Store::open(RealFs::default(), root, cfg_manual()).unwrap();
    assert_eq!(
        (recovered.stats().replay_from, recovered.stats().staged_rows),
        (cut, 0)
    );
    assert_eq!(read_all(&recovered), expected);
    // Reenter the same canonical identity and exercise a new successful checkpoint.
    write(&recovered, &[(1, T0 + 5, 15.0)], &mut expected).unwrap();
    let end = recovered.inner.wal.next_lsn();
    assert!(end > cut);
    assert!(recovered.checkpoint().unwrap());
    drop(recovered);

    let reopened = Store::open(RealFs::default(), root, cfg_manual()).unwrap();
    let manifest = Manifest::decode(&std::fs::read(manifest_path).unwrap()).unwrap();
    assert_eq!((manifest.replay_from, manifest.next_local), (end, 3));
    let mut definitions = Vec::new();
    for entry in &manifest.catalogs {
        let file = reopened
            .inner
            .fs
            .open(&reopened.inner.data.join(cat_name(entry.seq)), Open::READ)
            .unwrap();
        catalog::read_all(&file, entry.size, |id, labels| {
            definitions.push((
                id,
                labels
                    .iter()
                    .map(|(k, v)| (k.to_vec(), v.to_vec()))
                    .collect::<Vec<_>>(),
            ));
            Ok(())
        })
        .unwrap();
    }
    definitions.sort();
    assert_eq!(
        definitions,
        [(0, labels_of(0)), (1, labels_of(1)), (2, labels_of(2))]
    );
    assert_eq!(read_all(&reopened), expected);
    assert_eq!(reopened.stats().staged_rows, 0);
    println!("postrename_sync_faults=1 old_cut={prefix} visible_cut={cut} retry_cut={end} stable_ids=[0,1,2] exact_samples=5");
}

#[test]
fn export_callback_retains_labels_and_snapshot_across_checkpoint_and_merge() {
    use std::sync::mpsc;
    let td = tempfile::tempdir().unwrap();
    let root = td.path().join("db");
    let store = Store::open(RealFs::default(), &root, cfg_manual()).unwrap();
    let mut oracle = Oracle::new();
    write(&store, &[(0, T0, 11.0)], &mut oracle).unwrap();
    assert!(store.checkpoint().unwrap());
    let key = labels_of(0);
    let labels: Vec<_> = key.iter().map(|(k, v)| (&k[..], &v[..])).collect();
    let identity = 0;
    let (captured, entered) = mpsc::channel();
    let (published, resume) = mpsc::channel();
    let wait = Duration::from_secs(30);
    std::thread::scope(|scope| {
        let db = &store;
        let reader = scope.spawn(move || {
            let mut callbacks = 0;
            let selector = parse_selector(r#"{series_id="0"}"#).unwrap();
            db.export(&selector, i64::MIN, i64::MAX, |series, ts, vals| {
                callbacks += 1;
                let mut borrowed = Vec::new();
                series.labels(&mut borrowed);
                captured.send(series.id()).unwrap();
                resume
                    .recv_timeout(wait)
                    .expect("maintenance must complete while export callback is live");
                // Both a previously borrowed slice and a fresh dereference of the returned ref matter.
                let mut again = Vec::new();
                series.labels(&mut again);
                assert_eq!(borrowed, labels);
                assert_eq!(again, labels);
                assert_eq!(series.id(), identity);
                assert_eq!(ts, &[T0]);
                assert_eq!(vals, &[11.0]);
                println!("reader resumed sid={identity} snapshot={ts:?}/{vals:?}");
                Ok(())
            })
            .unwrap();
            assert_eq!(callbacks, 1);
        });
        assert_eq!(entered.recv_timeout(wait).unwrap(), identity);
        write(&store, &[(0, T0 + 1, 22.0), (1, T0 + 2, 33.0)], &mut oracle).unwrap();
        assert!(store.checkpoint().unwrap());
        let merges = store.merge(true).unwrap();
        assert_eq!(merges, 1);
        assert_eq!(read_all(&store), oracle);
        println!(
            "writer published catalogs={} merges={merges} samples={}",
            store.stats().catalogs,
            store.stats().disk_samples
        );
        published.send(()).unwrap();
        reader.join().unwrap();
    });
    drop(store);
    let reopened = Store::open(RealFs::default(), &root, cfg_manual()).unwrap();
    assert_eq!(read_all(&reopened), oracle);
    assert_eq!(
        reopened
            .select_metadata(&[parse_selector(r#"{series_id="0"}"#).unwrap()])
            .unwrap()
            .iter()
            .next()
            .unwrap()
            .id(),
        identity
    );
}

#[test]
fn selection_pins_owner_until_last_consumer_drops() {
    let td = tempfile::tempdir().unwrap();
    let store = Store::open(RealFs::default(), td.path(), cfg_manual()).unwrap();
    let mut oracle = Oracle::new();
    write(&store, &[(0, T0, 11.0)], &mut oracle).unwrap();
    let selection = store
        .select_metadata(&[parse_selector(r#"{series_id="0"}"#).unwrap()])
        .unwrap();
    let weak = Arc::downgrade(&selection.head);
    drop(store);
    assert!(weak.upgrade().is_some());
    let mut seen = Vec::new();
    for series in selection.iter() {
        let mut labels = Vec::new();
        series.labels(&mut labels);
        seen.push((
            series.id(),
            labels
                .into_iter()
                .map(|(k, v)| (k.to_vec(), v.to_vec()))
                .collect::<Vec<_>>(),
        ));
    }
    assert_eq!(seen, vec![(0, labels_of(0))]);
    drop(selection);
    assert!(weak.upgrade().is_none());
}

#[test]
fn checkpoint_resolves_each_generations_offsets_through_its_owner() {
    let fs = CrashFs::new();
    let root = Path::new("/db");
    let cfg = StoreConfig {
        wal: WalConfig {
            segment_bytes: 48,
            ..WalConfig::default()
        },
        ..cfg_manual()
    };
    let store = Store::open(fs.clone(), root, cfg.clone()).unwrap();
    let mut oracle = Oracle::new();
    write(&store, &[(0, T0, 11.0)], &mut oracle).unwrap();
    let reader = store.select_metadata(&[]).unwrap();
    let old_head = Arc::downgrade(&reader.head);
    assert!(store.seal().unwrap());

    // Test-only dictionary replacement: reuse offset zero for a different series after the cut.
    // Production continues writing to one head. Only new label sets are written after this point.
    {
        let mut active = store.inner.gate.write();
        assert!(active.pending_new.get_mut().is_empty());
        let next = Arc::new(Head::new());
        next.bump_next_local(active.head.next_local());
        active.head = next;
    }
    write(&store, &[(1, T0 + 1, 22.0)], &mut oracle).unwrap();
    write(&store, &[(2, T0 + 2, 33.0)], &mut oracle).unwrap();

    // Record only the checkpoint so every image must recover the same acknowledged writes.
    let wal = root.join("wal");
    let mut segments: Vec<_> = fs
        .read_dir(&wal)
        .unwrap()
        .into_iter()
        .map(|e| e.path)
        .collect();
    segments.sort();
    assert!(segments.len() >= 3);
    fs.start_recording(128).unwrap();
    assert!(store.checkpoint().unwrap());
    let steps = fs.steps();
    assert!(steps.len() < 128);
    let unlinks: Vec<_> = steps
        .iter()
        .filter(|s| s.op == Op::Unlink && s.path.starts_with(&wal))
        .map(|s| s.path.clone())
        .collect();
    assert_eq!(unlinks, segments);
    let remaining = fs.read_dir(&wal).unwrap();
    assert_eq!(remaining.len(), 1);
    assert!(!segments.contains(&remaining[0].path));
    let series = reader.iter().next().unwrap();
    let mut labels = Vec::new();
    series.labels(&mut labels);
    assert_eq!(series.id(), 0);
    assert_eq!(
        labels,
        labels_of(0)
            .iter()
            .map(|(k, v)| (&k[..], &v[..]))
            .collect::<Vec<_>>()
    );
    drop(reader);
    assert!(old_head.upgrade().is_none());

    let mut images = 0;
    for (k, step) in steps.iter().enumerate() {
        for image in step.crash_images(4096).unwrap() {
            let recovered = Store::open(image.recover(), root, cfg.clone()).unwrap();
            assert_eq!(read_all(&recovered), oracle, "step {k} {:?}", step.op);
            // A new definition must allocate beyond all three recovered IDs.
            write(&recovered, &[(3, T0 + 3, 44.0)], &mut Oracle::new()).unwrap();
            let all = recovered.select_metadata(&[]).unwrap();
            assert_eq!(
                all.iter()
                    .map(|s| s.id())
                    .collect::<std::collections::BTreeSet<_>>(),
                [0, 1, 2, 3].into()
            );
            for series in all.iter() {
                let mut labels = Vec::new();
                series.labels(&mut labels);
                let expected = labels_of(u32::try_from(series.id()).unwrap());
                assert_eq!(
                    labels,
                    expected
                        .iter()
                        .map(|(k, v)| (&k[..], &v[..]))
                        .collect::<Vec<_>>()
                );
            }
            images += 1;
        }
    }
    assert!(images >= steps.len());
    println!(
        "checkpoint: {} retired WAL segments, {} boundaries, {images} crash images",
        unlinks.len(),
        steps.len()
    );
}

// Only tests retire a head. All its identities must already be in the manifest.
fn evict_checkpointed_head(store: &Store<CrashFs>) {
    let mut active = store.inner.gate.write();
    let state = store.inner.state.lock();
    assert_eq!(state.manifest.replay_from, store.inner.wal.next_lsn());
    assert!(active.pending_new.get_mut().is_empty());
    active.cold_catalogs = Some(state.manifest.catalogs.clone().into());
    let fresh = Arc::new(Head::new());
    fresh.bump_next_local(state.manifest.next_local);
    active.head = fresh;
}

#[test]
fn concurrent_cold_reentry_keeps_one_durable_definition() {
    use std::sync::mpsc;
    let fs = CrashFs::new();
    let root = Path::new("/db");
    let cfg = StoreConfig {
        wal: WalConfig {
            segment_bytes: 48,
            ..WalConfig::default()
        },
        ..cfg_manual()
    };
    let store = Store::open(fs.clone(), root, cfg.clone()).unwrap();
    let mut oracle = Oracle::new();
    write(&store, &[(0, T0, 11.0)], &mut oracle).unwrap();
    let original = store
        .select_metadata(&[])
        .unwrap()
        .iter()
        .next()
        .unwrap()
        .id();
    assert!(store.checkpoint().unwrap());
    evict_checkpointed_head(&store);
    assert_eq!(store.stats().series, 0);

    // Deliberately send B to the same candidate bucket as A. Both have a sample;
    // only the complete labels of A match the stored definition.
    let (a, b) = (labels_of(0), labels_of(1));
    let mut probe = Batch::default();
    for labels in [&a, &b] {
        probe.push_series(labels.iter().map(|(k, v)| (&k[..], &v[..])), [(T0, 0.0)]);
    }
    let hash_a = labels::hash(a.iter().map(|(k, v)| (&k[..], &v[..])));
    let (head, catalogs) = {
        let active = store.inner.gate.read();
        (active.head.clone(), active.cold_catalogs.clone().unwrap())
    };
    assert_eq!(
        lookup_cold_series(&store.inner, &catalogs, &head, &probe, &[hash_a, hash_a]).unwrap(),
        [Some(original), None]
    );
    let cut = store.stats().next_lsn;
    let wait = Duration::from_secs(10);
    std::thread::scope(|scope| {
        let (entered, ready) = mpsc::channel();
        let mut writers = Vec::new();
        let mut releases = Vec::new();
        for i in 1..=2 {
            let (release, resume) = mpsc::channel();
            let entered = entered.clone();
            let db = &store;
            releases.push(release);
            writers.push(scope.spawn(move || {
                BEFORE_COLD_SCAN.set(Some(Box::new(move || {
                    entered.send(()).unwrap();
                    resume.recv_timeout(wait).expect("release cold reader");
                })));
                let mut acknowledged = Oracle::new();
                write(
                    db,
                    &[(0, T0 + i, 20.0), (1, T0 + i, 30.0)],
                    &mut acknowledged,
                )
                .unwrap();
                acknowledged
            }));
        }
        for _ in 0..2 {
            ready
                .recv_timeout(wait)
                .expect("both writers saw a cold miss");
        }
        // Checkpoint/seal can take the exclusive gate while both lookups are outstanding.
        assert!(store.inner.gate.try_write_for(wait).is_some());
        for release in releases {
            release.send(()).unwrap();
        }
        for writer in writers {
            for (key, samples) in writer.join().unwrap() {
                oracle.entry(key).or_default().extend(samples);
            }
        }
    });
    assert_eq!(
        store.stats().next_lsn - cut,
        3,
        "two sample frames and only B's definition"
    );
    assert_eq!(read_all(&store), oracle);
    let wal = root.join("wal");
    let mut segments: Vec<_> = fs
        .read_dir(&wal)
        .unwrap()
        .into_iter()
        .map(|e| e.path)
        .collect();
    segments.sort();
    fs.start_recording(128).unwrap();
    assert!(store.checkpoint().unwrap());
    let reclaimed: Vec<_> = fs
        .steps()
        .into_iter()
        .filter(|s| s.op == Op::Unlink && s.path.starts_with(&wal))
        .map(|s| s.path)
        .collect();
    assert_eq!(reclaimed, segments);
    let remaining = fs.read_dir(&wal).unwrap();
    assert_eq!(remaining.len(), 1);
    assert!(!segments.contains(&remaining[0].path));
    drop(store);

    let reopened = Store::open(fs.crash_image().recover(), root, cfg).unwrap();
    assert_eq!(read_all(&reopened), oracle);
    let catalog_entries = reopened.inner.state.lock().manifest.catalogs.clone();
    let mut definitions = Vec::new();
    for c in &catalog_entries {
        let f = reopened
            .inner
            .fs
            .open(&reopened.inner.data.join(cat_name(c.seq)), Open::READ)
            .unwrap();
        catalog::read_all(&f, c.size, |id, labels| {
            definitions.push((
                id,
                labels
                    .iter()
                    .map(|(k, v)| (k.to_vec(), v.to_vec()))
                    .collect::<Vec<_>>(),
            ));
            Ok(())
        })
        .unwrap();
    }
    assert_eq!(definitions, [(original, a), (original + 1, b)]);
    println!(
        "A={original}, B={}, WAL delta=3, reclaimed={}, recovered samples=5, catalog definitions=2",
        original + 1,
        reclaimed.len()
    );
}

#[test]
fn cold_miss_is_retried_if_the_head_changes_before_wal_append() {
    use std::sync::mpsc;
    let root = Path::new("/db");
    let store = Store::open(CrashFs::new(), root, cfg_manual()).unwrap();
    write(&store, &[(0, T0, 1.0)], &mut Oracle::new()).unwrap();
    store.checkpoint().unwrap();
    evict_checkpointed_head(&store);
    let (entered, ready) = mpsc::channel();
    let (release, resume) = mpsc::channel();
    let wait = Duration::from_secs(10);
    std::thread::scope(|scope| {
        let db = &store;
        let writer = scope.spawn(move || {
            BEFORE_COLD_SCAN.set(Some(Box::new(move || {
                entered.send(()).unwrap();
                resume.recv_timeout(wait).unwrap();
            })));
            write(db, &[(1, T0 + 2, 3.0)], &mut Oracle::new()).unwrap();
        });
        ready.recv_timeout(wait).unwrap();
        // The paused writer's catalog prefix contains A only. B becomes durable
        // and is evicted before that writer can use the result of its lookup.
        write(&store, &[(1, T0 + 1, 2.0)], &mut Oracle::new()).unwrap();
        store.checkpoint().unwrap();
        evict_checkpointed_head(&store);
        let next_lsn = store.stats().next_lsn;
        release.send(()).unwrap();
        writer.join().unwrap();
        assert_eq!(
            store.stats().next_lsn,
            next_lsn + 1,
            "reentry appends just the samples"
        );
    });
    assert_eq!(
        store
            .select_metadata(&[])
            .unwrap()
            .iter()
            .next()
            .unwrap()
            .id(),
        1
    );
    assert_eq!(read_all(&store)[&labels_of(1)].len(), 2);
}

const STREAM: u32 = 11;
const INSTALLED: u64 = 7;
const FENCED: u64 = INSTALLED + (1u64 << 32);

fn stream_sample<F: Fs + Clone + 'static>(
    db: &Store<F>,
    epoch: u64,
    id: u32,
    ts: i64,
    value: f64,
) -> Result<()> {
    let labels = labels_of(id);
    let mut batch = Batch::default();
    batch.push_series(labels.iter().map(|(n, v)| (&n[..], &v[..])), [(ts, value)]);
    let lsn = db
        .ingest_stream(&mut batch, STREAM, epoch)?
        .expect("one sample");
    db.wait_durable(lsn)
}

fn assert_fenced<F: Fs + Clone + 'static>(db: &Store<F>) {
    let next = db.stats().next_lsn;
    assert_eq!(db.inner.gate.read().stream_epoch.unwrap().minimum, FENCED);
    for epoch in [INSTALLED, FENCED, FENCED + 1] {
        assert!(matches!(
            stream_sample(db, epoch, 2, T0 + 2, 42.0),
            Err(Error::Invalid(_))
        ));
    }
    assert!(db.ingest(&mut Batch::default()).is_err());
    assert!(db.fence_stream(STREAM, FENCED - 1).is_err());
    db.fence_stream(STREAM, FENCED).unwrap();
    assert_eq!(db.stats().next_lsn, next);
}

#[test]
fn fence_excludes_a_paused_cold_writer_and_survives_segment_reclamation() {
    use std::sync::mpsc;
    let fs = CrashFs::new();
    let root = Path::new("/db");
    let cfg = StoreConfig {
        wal: WalConfig {
            segment_bytes: 48,
            ..WalConfig::default()
        },
        ..cfg_manual()
    };
    let db = Store::open_stream(fs.clone(), root, cfg.clone(), STREAM, INSTALLED).unwrap();
    let expected = BTreeMap::from([(
        labels_of(0),
        BTreeMap::from([(T0, 1.0f64.to_bits()), (T0 + 1, (-0.0f64).to_bits())]),
    )]);
    stream_sample(&db, INSTALLED, 0, T0, 1.0).unwrap();
    assert!(db.checkpoint().unwrap());
    evict_checkpointed_head(&db);
    // This second write remains in staging when the fence is issued.
    stream_sample(&db, INSTALLED, 0, T0 + 1, -0.0).unwrap();
    let head = db.inner.gate.read().head.clone();
    let (entered, ready) = mpsc::channel();
    let (release, resume) = mpsc::channel();
    let wait = Duration::from_secs(10);
    let fence_lsn = std::thread::scope(|scope| {
        let store = &db;
        let paused = scope.spawn(move || {
            BEFORE_COLD_SCAN.set(Some(Box::new(move || {
                entered.send(()).unwrap();
                resume.recv_timeout(wait).unwrap();
            })));
            stream_sample(store, INSTALLED, 1, T0 + 2, 4.0)
        });
        ready.recv_timeout(wait).unwrap();
        let lsn = db.stats().next_lsn;
        db.fence_stream(STREAM, FENCED).unwrap();
        assert!(Arc::ptr_eq(&head, &db.inner.gate.read().head));
        release.send(()).unwrap();
        assert!(matches!(paused.join().unwrap(), Err(Error::Invalid(_))));
        assert_eq!(db.stats().next_lsn, lsn + 1);
        lsn
    });

    // The fence was the final synced frame in the current segment. Recovery starts
    // a new segment, so this exact file must be eligible after the next checkpoint.
    let wal = root.join("wal");
    let fence_file = fs
        .read_dir(&wal)
        .unwrap()
        .into_iter()
        .map(|d| d.path)
        .max()
        .unwrap();
    let replay = fs.crash_image().recover();
    let reopened =
        Store::open_stream(replay.clone(), root, cfg.clone(), STREAM, INSTALLED).unwrap();
    assert_fenced(&reopened);
    assert_eq!(read_all(&reopened), expected);
    replay.start_recording(128).unwrap();
    assert!(reopened.checkpoint().unwrap());
    assert!(reopened.stats().replay_from > fence_lsn);
    let steps = replay.steps();
    assert!(steps.len() < 128);
    assert!(steps
        .iter()
        .any(|s| s.op == Op::Unlink && s.path == fence_file));
    assert!(!replay
        .read_dir(&wal)
        .unwrap()
        .iter()
        .any(|e| e.path == fence_file));
    let mut count = 0;
    for step in steps {
        for image in step.crash_images(4096).unwrap() {
            let recovered =
                Store::open_stream(image.recover(), root, cfg.clone(), STREAM, INSTALLED).unwrap();
            assert_fenced(&recovered);
            assert_eq!(read_all(&recovered), expected);
            count += 1;
        }
    }
    assert!(count > 0);
    println!(
        "reopened {count} checkpoint crash images, fence LSN {fence_lsn}, removed {fence_file:?}"
    );
}

#[test]
fn fence_only_tail_replays_without_a_generation_and_cannot_rebind_the_directory() {
    let fs = CrashFs::new();
    let root = Path::new("/db");
    let db = Store::open_stream(fs.clone(), root, cfg_manual(), STREAM, INSTALLED).unwrap();
    assert!(db.fence_stream(STREAM + 1, FENCED).is_err());
    db.fence_stream(STREAM, FENCED - 1).unwrap();
    db.fence_stream(STREAM, FENCED).unwrap();
    assert!(!db.checkpoint().unwrap());
    let image = fs.crash_image();
    assert!(Store::open(image.recover(), root, cfg_manual()).is_err());
    assert!(
        Store::open_stream(image.recover(), root, cfg_manual(), STREAM + 1, INSTALLED).is_err()
    );
    assert!(Store::open_stream(image.recover(), root, cfg_manual(), STREAM, FENCED).is_err());
    let replay =
        Store::open_stream(image.recover(), root, cfg_manual(), STREAM, INSTALLED).unwrap();
    assert_fenced(&replay);

    let local = CrashFs::new();
    let _local = Store::open(local.clone(), root, cfg_manual()).unwrap();
    assert!(Store::open_stream(
        local.crash_image().recover(),
        root,
        cfg_manual(),
        STREAM,
        INSTALLED
    )
    .is_err());
}

#[test]
fn fence_sync_failure_returns_no_receipt() {
    let root = Path::new("/db");
    let crash = CrashFs::new();
    let seed = Store::open_stream(crash.clone(), root, cfg_manual(), STREAM, INSTALLED).unwrap();
    stream_sample(&seed, INSTALLED, 0, T0, 1.0).unwrap();
    let expected = read_all(&seed);
    let fs = crash.crash_image().recover();
    let mut rule = Rule::once(
        Op::SyncData,
        PathMatch::Prefix(root.join("wal")),
        Action::SyncFailure,
    );
    rule.nth = Some(2); // header of the new segment, then its first data group (the fence)
    let faulty = FaultFs::new(fs.clone(), 0, vec![rule]).unwrap();
    let db = Store::open_stream(faulty.clone(), root, cfg_manual(), STREAM, INSTALLED).unwrap();
    assert!(faulty.faults().is_empty());
    assert!(db.fence_stream(STREAM, FENCED).is_err());
    assert_eq!(faulty.faults().len(), 1);
    assert!(db.fence_stream(STREAM, FENCED).is_err());
    assert!(stream_sample(&db, INSTALLED, 1, T0 + 1, 2.0).is_err());
    let recovered = Store::open_stream(
        fs.crash_image().recover(),
        root,
        cfg_manual(),
        STREAM,
        INSTALLED,
    )
    .unwrap();
    assert_eq!(read_all(&recovered), expected);
}

#[test]
fn acknowledged_fence_survives_checkpoint_directory_sync_failure() {
    let root = Path::new("/db");
    let crash = CrashFs::new();
    let seed = Store::open_stream(crash.clone(), root, cfg_manual(), STREAM, INSTALLED).unwrap();
    stream_sample(&seed, INSTALLED, 0, T0, 1.0).unwrap();
    seed.fence_stream(STREAM, FENCED).unwrap();
    let expected = read_all(&seed);
    let fs = crash.crash_image().recover();
    let mut rule = Rule::once(
        Op::SyncDir,
        PathMatch::Exact(root.into()),
        Action::SyncFailure,
    );
    rule.nth = Some(4); // root stabilization at reopen precedes checkpoint's rename barrier
    let faulty = FaultFs::new(fs.clone(), 0, vec![rule]).unwrap();
    let db = Store::open_stream(faulty.clone(), root, cfg_manual(), STREAM, INSTALLED).unwrap();
    assert!(faulty.faults().is_empty());
    fs.start_recording(128).unwrap();
    assert!(db.checkpoint().is_err());
    assert_eq!(faulty.faults().len(), 1);
    let steps = fs.steps();
    assert!(steps.len() < 128);
    let rename = steps
        .iter()
        .find(|step| step.op == Op::Rename)
        .expect("manifest rename reached");
    assert!(!steps
        .iter()
        .any(|step| step.op == Op::Unlink && step.path.starts_with(root.join("wal"))));
    for image in rename.crash_images(4096).unwrap() {
        let recovered =
            Store::open_stream(image.recover(), root, cfg_manual(), STREAM, INSTALLED).unwrap();
        assert_fenced(&recovered);
        assert_eq!(read_all(&recovered), expected);
    }
}

#[test]
fn checkpoint_before_fence_keeps_the_old_floor_at_its_exact_cut() {
    let fs = CrashFs::new();
    let root = Path::new("/db");
    let db = Store::open_stream(fs.clone(), root, cfg_manual(), STREAM, INSTALLED).unwrap();
    stream_sample(&db, INSTALLED, 0, T0, 1.0).unwrap();
    assert!(db.seal().unwrap());
    let cut = db.stats().next_lsn;
    db.fence_stream(STREAM, FENCED).unwrap();
    // Only the earlier generation is eligible. A checkpoint of the current
    // floor here would make replay encounter the same supposedly new fence twice.
    assert!(db.checkpoint().unwrap());
    let m = db.inner.state.lock().manifest.clone();
    assert_eq!(m.replay_from, cut);
    assert_eq!(m.stream_epoch.unwrap().minimum, INSTALLED);
    let replay = Store::open_stream(
        fs.crash_image().recover(),
        root,
        cfg_manual(),
        STREAM,
        INSTALLED,
    )
    .unwrap();
    assert_fenced(&replay);
    assert_eq!(read_all(&replay), read_all(&db));
}

mod replica;

#[test]
fn p1_export_keeps_one_cut_for_two_existing_series() {
    let td = tempfile::tempdir().unwrap();
    let db = Store::open(RealFs::default(), td.path(), cfg_manual()).unwrap();
    let mut oracle = Oracle::new();
    // Choose two ordinary writer routes on short-lived threads; ingest and wait normally.
    for (shard, row) in [(0, (0, T0, 11.0)), (1, (1, T0, 12.0))] {
        std::thread::scope(|scope| {
            scope
                .spawn(|| {
                    SHARD_HINT.with(|hint| hint.set(shard));
                    write(&db, &[row], &mut oracle)
                })
                .join()
                .unwrap()
                .unwrap();
        });
    }
    let before = oracle.clone();
    let mut rows = Oracle::new();
    let selector = parse_selector(r#"{job="j"}"#).unwrap();
    db.export(&selector, i64::MIN, i64::MAX, |series, ts, values| {
        if rows.is_empty() {
            write(&db, &[(0, T0 + 1, 21.0), (1, T0 + 1, 22.0)], &mut oracle)?;
        }
        let mut labels = Vec::new();
        series.labels(&mut labels);
        let key = labels
            .into_iter()
            .map(|(name, value)| (name.to_vec(), value.to_vec()))
            .collect();
        let entries = rows.entry(key).or_default();
        for (&t, &v) in ts.iter().zip(values) {
            assert!(entries.insert(t, v.to_bits()).is_none());
        }
        Ok(())
    })
    .expect("export across a later write");
    assert_eq!(rows, before, "snapshot cut by series");
    assert_eq!(read_all(&db), oracle);
}
