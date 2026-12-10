//! WAL acceptance tests. The `contract_*` tests are the five recovery/fail-stop contracts from
//! `codex/cx-review-wal` (DESIGN.md 11.1); the rest cover group commit, framing and crash images.

use super::*;
use hourwing_faultfs::{
    protocol::ensure_dir_durable, Action, CrashFs, FaultFs, Op, PathMatch, RealFs, Rule,
};
use std::time::Instant;

fn cfg_small() -> WalConfig {
    WalConfig {
        segment_bytes: 1024,
        max_buffer_bytes: 1 << 20,
        max_body_bytes: 1 << 16,
        max_group_wait: Duration::ZERO,
    }
}

fn payload(i: u64) -> Vec<u8> {
    let n = 5 + (i as usize * 37) % 300;
    (0..n)
        .map(|j| (i as u8).wrapping_mul(31).wrapping_add(j as u8))
        .collect()
}

/// Opens and collects every replayed frame as (lsn, kind, payload).
type Collected = Vec<(u64, u8, Vec<u8>)>;

fn open_collect<F: Fs + Clone + 'static>(
    fs: F,
    dir: &Path,
    cfg: WalConfig,
    from: u64,
) -> Result<(Wal<F>, Collected)> {
    let mut got = Vec::new();
    let wal = Wal::open(fs, dir, cfg, from, |f| {
        got.push((f.lsn, f.kind, f.payload.to_vec()));
        Ok(())
    })?;
    Ok((wal, got))
}

fn write_n<F: Fs + Clone + 'static>(wal: &Wal<F>, from: u64, n: u64) {
    for i in from..from + n {
        let lsn = wal.append_payload(KIND_SAMPLES, 0, 0, &payload(i)).unwrap();
        assert_eq!(lsn, i);
        wal.wait_durable(lsn).unwrap();
    }
}

fn check_frames(got: &[(u64, u8, Vec<u8>)], from: u64, n: u64) {
    assert_eq!(got.len() as u64, n, "frame count");
    for (k, (lsn, kind, p)) in got.iter().enumerate() {
        let i = from + k as u64;
        assert_eq!(*lsn, i);
        assert_eq!(*kind, KIND_SAMPLES);
        assert_eq!(p, &payload(i), "payload of frame {i}");
    }
}

fn tmpdir() -> tempfile::TempDir {
    tempfile::tempdir().unwrap()
}

fn segment_files(dir: &Path) -> Vec<PathBuf> {
    let mut v: Vec<PathBuf> = std::fs::read_dir(dir)
        .unwrap()
        .map(|e| e.unwrap().path())
        .collect();
    v.sort();
    v
}

#[test]
fn roundtrip_with_rotation_and_both_append_apis() {
    let td = tmpdir();
    let dir = td.path().join("wal");
    let (wal, got) = open_collect(RealFs::default(), &dir, cfg_small(), 0).unwrap();
    assert!(got.is_empty());
    for i in 0..60u64 {
        let lsn = if i % 2 == 0 {
            wal.append_payload(KIND_SAMPLES, 0, 0, &payload(i)).unwrap()
        } else {
            wal.append(KIND_SAMPLES, 0, 0, |b| b.extend_from_slice(&payload(i)))
                .unwrap()
                .0
        };
        assert_eq!(lsn, i);
        if i % 5 == 4 {
            wal.wait_durable(lsn).unwrap();
        }
    }
    wal.wait_durable(59).unwrap();
    assert!(wal.segment_count() > 2, "rotation expected");
    wal.close().unwrap();
    drop(wal);
    let (wal, got) = open_collect(RealFs::default(), &dir, cfg_small(), 0).unwrap();
    check_frames(&got, 0, 60);
    // Partial replay from a cut.
    drop(wal);
    let (wal, got) = open_collect(RealFs::default(), &dir, cfg_small(), 25).unwrap();
    check_frames(&got, 25, 35);
    // Reclaim below 40, reopen from 40.
    let removed = wal.remove_segments_below(40).unwrap();
    assert!(removed > 0);
    drop(wal);
    let (_wal, got) = open_collect(RealFs::default(), &dir, cfg_small(), 40).unwrap();
    check_frames(&got, 40, 20);
    // A cut below the oldest remaining frame is refused, never silently skipped.
    drop(_wal);
    assert!(open_collect(RealFs::default(), &dir, cfg_small(), 0).is_err());
}

#[test]
fn concurrent_appenders_are_all_durable_in_lsn_order() {
    let td = tmpdir();
    let dir = td.path().join("wal");
    let (wal, _) = open_collect(RealFs::default(), &dir, WalConfig::default(), 0).unwrap();
    let wal = Arc::new(wal);
    let mut hs = Vec::new();
    for t in 0..8u64 {
        let w = wal.clone();
        hs.push(std::thread::spawn(move || {
            let mut mine = Vec::new();
            for i in 0..50u64 {
                let tag = t * 1000 + i;
                let lsn = w
                    .append_payload(KIND_SAMPLES, 0, 0, &tag.to_le_bytes())
                    .unwrap();
                w.wait_durable(lsn).unwrap();
                assert!(w.durable().durable_lsn > lsn);
                mine.push((lsn, tag));
            }
            mine
        }));
    }
    let mut all: Vec<(u64, u64)> = hs.into_iter().flat_map(|h| h.join().unwrap()).collect();
    all.sort();
    let groups = wal.groups();
    assert!(
        groups < 400,
        "group commit should batch: {groups} groups for 400 frames"
    );
    wal.close().unwrap();
    drop(wal);
    let (_w, got) = open_collect(RealFs::default(), &dir, WalConfig::default(), 0).unwrap();
    assert_eq!(got.len(), 400);
    for ((lsn, tag), (glsn, _, p)) in all.iter().zip(&got) {
        assert_eq!(lsn, glsn);
        assert_eq!(&tag.to_le_bytes()[..], &p[..]);
    }
}

/// DESIGN 11.2: a frame appended while a sync is in flight is not acknowledged by that sync.
#[test]
fn group_commit_does_not_cover_frames_appended_during_sync() {
    let td = tmpdir();
    let dir = td.path().join("wal");
    std::fs::create_dir_all(td.path()).unwrap();
    let rules = vec![Rule {
        op: Op::SyncData,
        path: PathMatch::Prefix(dir.clone()),
        action: Action::Delay(Duration::from_millis(300)),
        nth: None,
        one_in: 1,
    }];
    let fs = FaultFs::new(RealFs::default(), 1, rules).unwrap();
    let (wal, _) = open_collect(fs, &dir, WalConfig::default(), 0).unwrap();
    let a = wal.append_payload(KIND_SAMPLES, 0, 0, b"a").unwrap();
    // Wait until the committer has taken frame a into a group (buffer empty again).
    let t0 = Instant::now();
    while !wal.shared.inner.lock().buf.is_empty() {
        assert!(t0.elapsed() < Duration::from_secs(5));
        std::thread::sleep(Duration::from_millis(1));
    }
    let b = wal.append_payload(KIND_SAMPLES, 0, 0, b"b").unwrap();
    wal.wait_durable(a).unwrap();
    // a's group ended before b was appended: b must not be durable yet (its own sync is delayed).
    assert_eq!(wal.durable().durable_lsn, a + 1);
    wal.wait_durable(b).unwrap();
    assert_eq!(wal.durable().durable_lsn, b + 1);
}

/// Contract 4 (queued_request_must_be_rejected_after_failstop): after a failed sync, the failed
/// group, appenders already queued in the next group, appenders blocked on buffer space (sync and
/// async waiters), and every later append/wait get an error.
#[test]
fn contract_failstop_completes_every_waiter() {
    let td = tmpdir();
    let dir = td.path().join("wal");
    // The first group's write (WriteAt #2; #1 is the segment header) is delayed so later appenders
    // queue in the buffer and block on space; its sync (SyncData #2; #1 is the header) then fails.
    let rules = vec![
        Rule {
            op: Op::WriteAt,
            path: PathMatch::Prefix(dir.clone()),
            action: Action::Delay(Duration::from_millis(400)),
            nth: Some(2),
            one_in: 1,
        },
        Rule {
            op: Op::SyncData,
            path: PathMatch::Prefix(dir.clone()),
            action: Action::SyncFailure,
            nth: Some(2),
            one_in: 1,
        },
    ];
    let fs = FaultFs::new(RealFs::default(), 2, rules).unwrap();
    let cfg = WalConfig {
        max_buffer_bytes: 256,
        ..WalConfig::default()
    };
    let (wal, _) = open_collect(fs, &dir, cfg, 0).unwrap();
    let wal = Arc::new(wal);
    let first = wal.append_payload(KIND_SAMPLES, 0, 0, &[1u8; 100]).unwrap();
    // Wait until the committer took the first group (buffer empty), so it is in the slow write.
    let t0 = Instant::now();
    while !wal.shared.inner.lock().buf.is_empty() {
        assert!(t0.elapsed() < Duration::from_secs(5));
        std::thread::sleep(Duration::from_millis(1));
    }
    // Queued: fits in the buffer, appended while the failing group is in flight.
    // 240 + 32 bytes of framing puts the buffer over its 256-byte budget.
    let queued = wal.append_payload(KIND_SAMPLES, 0, 0, &[2u8; 240]).unwrap();
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();
    let w = wal.clone();
    let async_waiter = rt.spawn(async move { w.wait_durable_async(queued).await });
    // Blocked: the buffer is over budget, so these wait for space.
    let mut hs = Vec::new();
    for _ in 0..4 {
        let w = wal.clone();
        hs.push(std::thread::spawn(move || {
            match w.append_payload(KIND_SAMPLES, 0, 0, &[3u8; 200]) {
                Ok(lsn) => w.wait_durable(lsn),
                Err(e) => Err(e),
            }
        }));
    }
    let t0 = Instant::now();
    while wal.space_waiters() < 4 {
        assert!(
            t0.elapsed() < Duration::from_millis(350),
            "appenders must be blocked before the failure"
        );
        std::thread::sleep(Duration::from_millis(1));
    }
    assert!(
        wal.wait_durable(first).is_err(),
        "failed group must not be acknowledged"
    );
    assert!(
        wal.wait_durable(queued).is_err(),
        "queued frame must not be acknowledged"
    );
    let async_result = rt.block_on(async_waiter).unwrap();
    assert!(matches!(async_result, Err(Error::Failed(_))));
    let group_failure = wal.wait_durable(first).unwrap_err().to_string();
    assert_eq!(
        async_result.unwrap_err().to_string(),
        group_failure,
        "queued wait reports the original group failure"
    );
    for h in hs {
        let r = h.join().unwrap();
        assert!(
            matches!(r, Err(Error::Failed(_))),
            "every blocked writer gets an error: {r:?}"
        );
    }
    assert_eq!(
        wal.durable().durable_lsn,
        0,
        "durable_lsn never advances after failure"
    );
    assert!(wal.append_payload(KIND_SAMPLES, 0, 0, b"later").is_err());
    assert!(wal.wait_durable(0).is_err());
    assert!(rt.block_on(wal.wait_durable_async(0)).is_err());
}

/// After fail-stop even already-durable LSNs report the failure (no success after fail-stop).
#[test]
fn poison_after_durable_still_fails_waiters() {
    let td = tmpdir();
    let dir = td.path().join("wal");
    let (wal, _) = open_collect(RealFs::default(), &dir, cfg_small(), 0).unwrap();
    write_n(&wal, 0, 3);
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    rt.block_on(wal.wait_durable_async(0))
        .expect("repeat wait before poison");
    wal.poison("test");
    assert!(wal.wait_durable(0).is_err());
    assert!(rt.block_on(wal.wait_durable_async(2)).is_err());
    assert!(wal.append_payload(KIND_SAMPLES, 0, 0, b"x").is_err());
}

/// A short positional write of a group is terminal, not completed by a retry.
#[test]
fn short_group_write_is_terminal() {
    let td = tmpdir();
    let dir = td.path().join("wal");
    let rules = vec![Rule {
        op: Op::WriteAt,
        path: PathMatch::Prefix(dir.clone()),
        action: Action::ShortWrite(1),
        nth: Some(2),
        one_in: 1,
    }];
    let fs = FaultFs::new(RealFs::default(), 9, rules).unwrap();
    let (wal, _) = open_collect(fs, &dir, cfg_small(), 0).unwrap();
    let lsn = wal.append_payload(KIND_SAMPLES, 0, 0, &payload(0)).unwrap();
    assert!(wal.wait_durable(lsn).is_err());
    assert!(wal.append_payload(KIND_SAMPLES, 0, 0, &payload(1)).is_err());
    let report = wal.durable();
    assert!(
        report
            .failed
            .as_deref()
            .unwrap()
            .contains("short WAL write"),
        "terminal snapshot identifies the short group write"
    );
}

#[test]
fn reopen_checks_lsn_and_segment_number_boundaries() {
    let limit = u64::MAX / 2;
    for (seq, first_lsn, expected_error) in [
        (u64::MAX - 1, limit, None),
        (u64::MAX, 0, Some("WAL segment sequence exhausted")),
        (0, limit + 1, Some("WAL LSN space exhausted")),
    ] {
        let td = tmpdir();
        let dir = td.path();
        let fs = RealFs::default();
        drop(create_segment(&fs, dir, seq, first_lsn).unwrap());
        let header = dir.join(seg_name(seq));
        let original = std::fs::read(&header).unwrap();
        let result = open_collect(fs, dir, cfg_small(), first_lsn);
        match expected_error {
            None => {
                let (wal, frames) = result.unwrap();
                assert!(frames.is_empty());
                assert_eq!(wal.next_lsn(), first_lsn);
                assert!(dir.join(seg_name(u64::MAX)).is_file());
                wal.close().unwrap();
            }
            Some(expected) => {
                assert!(matches!(result, Err(Error::Corrupt(message)) if message == expected));
                assert_eq!(segment_files(dir), vec![header.clone()]);
                assert_eq!(std::fs::read(header).unwrap(), original);
            }
        }
    }
}

#[test]
fn invalid_config_is_rejected() {
    let td = tmpdir();
    let dir = td.path().join("wal");
    for cfg in [
        WalConfig {
            max_buffer_bytes: 0,
            ..WalConfig::default()
        },
        WalConfig {
            max_body_bytes: MAX_FORMAT_BODY + 1,
            ..WalConfig::default()
        },
        WalConfig {
            segment_bytes: 0,
            ..WalConfig::default()
        },
    ] {
        assert!(open_collect(RealFs::default(), &dir, cfg, 0).is_err());
    }
    let (wal, _) = open_collect(
        RealFs::default(),
        &dir,
        WalConfig {
            max_body_bytes: 1024,
            ..WalConfig::default()
        },
        0,
    )
    .unwrap();
    assert!(wal
        .append_payload(KIND_SAMPLES, 0, 0, &[0u8; 2000])
        .unwrap_err()
        .is_invalid());
}

/// The review's double-crash witness: a group is written but its sync fails; the process
/// restarts (page cache keeps the bytes), recovery must make them durable before declaring them
/// durable, so a power loss after a later acknowledged frame loses nothing acknowledged.
#[test]
fn double_crash_recovered_frames_are_synced_before_use() {
    let crash = CrashFs::new();
    let root = Path::new("/db");
    ensure_dir_durable(&crash, root).unwrap();
    let dir = root.join("wal");
    let rules = vec![Rule {
        op: Op::SyncData,
        path: PathMatch::Prefix(dir.clone()),
        action: Action::SyncFailure,
        nth: Some(2),
        one_in: 1,
    }];
    let fs = FaultFs::new(crash.clone(), 10, rules).unwrap();
    let (wal, _) = open_collect(fs, &dir, cfg_small(), 0).unwrap();
    let lsn = wal.append_payload(KIND_SAMPLES, 0, 0, &payload(0)).unwrap();
    assert!(wal.wait_durable(lsn).is_err());
    drop(wal);
    let restarted = crash.process_restart();
    let (wal, got) = open_collect(restarted.clone(), &dir, cfg_small(), 0).unwrap();
    assert_eq!(
        got.len(),
        1,
        "the written but unsynced frame is visible after a process restart"
    );
    let lsn = wal.append_payload(KIND_SAMPLES, 0, 0, &payload(1)).unwrap();
    wal.wait_durable(lsn).unwrap();
    let image = restarted.crash_image();
    drop(wal);
    let (_w, got) =
        open_collect(image.recover(), &dir, cfg_small(), 0).expect("power-loss image must recover");
    check_frames(&got, 0, 2);
}

/// Contract 1 (header_eio_must_be_fatal): an EIO while reading a segment is fatal; the segment
/// is not removed or truncated.
#[test]
fn contract_header_read_eio_is_fatal() {
    let td = tmpdir();
    let dir = td.path().join("wal");
    let (wal, _) = open_collect(RealFs::default(), &dir, cfg_small(), 0).unwrap();
    write_n(&wal, 0, 10);
    wal.close().unwrap();
    drop(wal);
    let before: Vec<(PathBuf, Vec<u8>)> = segment_files(&dir)
        .into_iter()
        .map(|p| (p.clone(), std::fs::read(&p).unwrap()))
        .collect();
    for victim in &before {
        let rules = vec![Rule::once(
            Op::ReadAt,
            PathMatch::Exact(victim.0.clone()),
            Action::Eio,
        )];
        let fs = FaultFs::new(RealFs::default(), 3, rules).unwrap();
        let r = open_collect(fs, &dir, cfg_small(), 0);
        assert!(
            r.is_err(),
            "EIO reading {} must be fatal",
            victim.0.display()
        );
        // Nothing was deleted or changed (the failed open did not create a new segment either).
        let after: Vec<(PathBuf, Vec<u8>)> = segment_files(&dir)
            .into_iter()
            .map(|p| (p.clone(), std::fs::read(&p).unwrap()))
            .collect();
        assert_eq!(before, after);
    }
    let (_w, got) =
        open_collect(RealFs::default(), &dir, cfg_small(), 0).expect("readable headers after EIO");
    check_frames(&got, 0, 10);
}

/// Contract 2 (directory_entry_eio_must_be_fatal): an error on any directory entry aborts recovery.
#[test]
fn contract_directory_entry_eio_is_fatal() {
    let td = tmpdir();
    let dir = td.path().join("wal");
    let (wal, _) = open_collect(RealFs::default(), &dir, cfg_small(), 0).unwrap();
    write_n(&wal, 0, 30);
    let nseg = wal.segment_count();
    wal.close().unwrap();
    drop(wal);
    assert!(nseg >= 3);
    for nth in 1..=nseg as u64 {
        let rules = vec![Rule {
            op: Op::ReadDirEntry,
            path: PathMatch::Any,
            action: Action::Eio,
            nth: Some(nth),
            one_in: 1,
        }];
        let fs = FaultFs::new(RealFs::default(), 4, rules).unwrap();
        assert!(
            open_collect(fs, &dir, cfg_small(), 0).is_err(),
            "entry {nth}"
        );
    }
    let rules = vec![Rule::once(Op::ReadDir, PathMatch::Any, Action::Eio)];
    let fs = FaultFs::new(RealFs::default(), 5, rules).unwrap();
    assert!(open_collect(fs, &dir, cfg_small(), 0).is_err());
    let (_w, got) = open_collect(RealFs::default(), &dir, cfg_small(), 0)
        .expect("complete directory after EIO");
    check_frames(&got, 0, 30);
}

/// Contract 3 (short_zero_padding_must_recover): zero suffixes of length 1..=7 and longer reopen
/// with every frame intact, in the newest segment (where they are truncated) and in a sealed
/// segment (where they are legal padding); a nonzero byte after padding is fatal in both.
#[test]
fn contract_zero_padding_recovers() {
    for pad in [1usize, 2, 3, 4, 5, 6, 7, 8, 100, 5000] {
        for sealed in [false, true] {
            let td = tmpdir();
            let dir = td.path().join("wal");
            let (wal, _) = open_collect(RealFs::default(), &dir, cfg_small(), 0).unwrap();
            write_n(&wal, 0, 20);
            wal.close().unwrap();
            drop(wal);
            let files = segment_files(&dir);
            assert!(files.len() >= 3, "need sealed segments");
            // Without reopening in between, the last file is the newest (it holds frames).
            let target = if sealed {
                files[0].clone()
            } else {
                files[files.len() - 1].clone()
            };
            let orig_len = std::fs::read(&target).unwrap().len();
            let mut bytes = std::fs::read(&target).unwrap();
            bytes.extend(std::iter::repeat_n(0u8, pad));
            let mut bad = bytes.clone();
            bad.push(0x01);
            // Nonzero byte after padding: fatal, and the file is not modified. Exception: in the
            // newest segment, 1-3 zero bytes followed by 0x01 are a legal torn length prefix
            // (e.g. 00 01 = body length 256), like cx-wal-fix; 4 zero bytes are an impossible
            // length and therefore unambiguous padding.
            std::fs::write(&target, &bad).unwrap();
            let r = open_collect(RealFs::default(), &dir, cfg_small(), 0);
            if !sealed && pad < 4 {
                let (w, got) = r.unwrap();
                check_frames(&got, 0, 20);
                drop(w);
                for f in segment_files(&dir) {
                    if f > target {
                        std::fs::remove_file(f).unwrap();
                    }
                }
            } else {
                assert!(r.is_err(), "pad {pad} sealed {sealed}");
                assert_eq!(std::fs::read(&target).unwrap(), bad);
            }
            std::fs::write(&target, &bytes).unwrap();
            let (w, got) = open_collect(RealFs::default(), &dir, cfg_small(), 0).unwrap();
            check_frames(&got, 0, 20);
            drop(w);
            let after = std::fs::read(&target).unwrap().len();
            if sealed {
                assert_eq!(after, bytes.len(), "sealed padding is left in place");
            } else {
                assert_eq!(after, orig_len, "newest-segment padding is truncated");
            }
        }
    }
}

/// Contract 5 (retry_must_resync_wal_parent): when the first open fails at the parent barrier,
/// a retry in a new session (the directory now exists) must still sync the parent, so that an
/// acknowledged frame is in the durable image.
#[test]
fn contract_init_retry_resyncs_parent() {
    let crash = CrashFs::new();
    let root = Path::new("/db");
    ensure_dir_durable(&crash, root).unwrap();
    let dir = root.join("wal");
    let rules = vec![Rule::once(
        Op::SyncDir,
        PathMatch::Exact(root.to_path_buf()),
        Action::SyncFailure,
    )];
    let fs = FaultFs::new(crash.clone(), 6, rules).unwrap();
    assert!(open_collect(fs, &dir, cfg_small(), 0).is_err());
    // New session over the same live state (process restart): the directory already exists.
    let restarted = crash.process_restart();
    let (wal, _) = open_collect(restarted.clone(), &dir, cfg_small(), 0)
        .expect("retry existing empty WAL directory");
    write_n(&wal, 0, 3);
    // Power loss now: every acknowledged frame must be recoverable.
    let image = restarted.crash_image();
    drop(wal);
    let (_w, got) = open_collect(image.recover(), &dir, cfg_small(), 0).unwrap();
    check_frames(&got, 0, 3);
}

#[test]
fn torn_final_frame_is_truncated_but_corruption_is_fatal() {
    let td = tmpdir();
    let dir = td.path().join("wal");
    let (wal, _) = open_collect(RealFs::default(), &dir, cfg_small(), 0).unwrap();
    write_n(&wal, 0, 5);
    wal.close().unwrap();
    drop(wal);
    let files = segment_files(&dir);
    assert_eq!(files.len(), 1, "5 small frames fit in one segment");
    let target = files[0].clone();
    let orig = std::fs::read(&target).unwrap();
    let last_len = FRAME_OVERHEAD + payload(4).len();
    let last_start = orig.len() - last_len;
    // Torn: keep a prefix of the last frame (an interrupted append whose sync never returned).
    for keep in [1usize, 3, 4, 6, 8, 12, 27, last_len - 2, last_len - 1] {
        std::fs::write(&target, &orig[..last_start + keep]).unwrap();
        let (w, got) = open_collect(RealFs::default(), &dir, cfg_small(), 0)
            .unwrap_or_else(|e| panic!("keep {keep}: {e}"));
        check_frames(&got, 0, 4);
        drop(w);
        assert_eq!(
            std::fs::read(&target).unwrap().len(),
            last_start,
            "keep {keep}: truncated to the last complete frame"
        );
        for f in segment_files(&dir) {
            if f != target {
                std::fs::remove_file(f).unwrap();
            }
        }
    }
    // A torn tail whose present bytes contradict the frame (bad length CRC prefix, wrong LSN,
    // unknown kind, bad partial CRC) is corruption, not a torn append.
    for (keep, at) in [
        (6usize, 4usize),
        (12, 8),
        (17, 16),
        (last_len - 1, last_len - 2),
    ] {
        let mut bad = orig[..last_start + keep].to_vec();
        bad[last_start + at] ^= 0x20;
        std::fs::write(&target, &bad).unwrap();
        assert!(
            open_collect(RealFs::default(), &dir, cfg_small(), 0).is_err(),
            "keep {keep} flip {at}"
        );
        assert_eq!(
            std::fs::read(&target).unwrap(),
            bad,
            "no repair on corruption"
        );
    }
    // Corruption of a complete frame (body CRC), of the length checksum, of an interior frame,
    // and a 2-byte nonzero tail: fatal, and the file is not modified.
    let flips = [
        orig.len() - 2,
        last_start + 1,
        last_start + 10,
        HEADER_LEN + 3,
        HEADER_LEN + 12,
    ];
    for at in flips {
        let mut bad = orig.clone();
        bad[at] ^= 0x40;
        std::fs::write(&target, &bad).unwrap();
        assert!(
            open_collect(RealFs::default(), &dir, cfg_small(), 0).is_err(),
            "flip at {at}"
        );
        assert_eq!(
            std::fs::read(&target).unwrap(),
            bad,
            "no repair on corruption"
        );
    }
    // Short tails with no legal completion: 05 00 00 (length 5 or 5 + 2^24, both out of
    // bounds) and 00 00 00 00 01 (zero length = padding, then a nonzero byte).
    for tail in [&[0x05u8, 0x00, 0x00][..], &[0, 0, 0, 0, 1][..]] {
        let mut bad = orig.clone();
        bad.extend_from_slice(tail);
        std::fs::write(&target, &bad).unwrap();
        assert!(
            open_collect(RealFs::default(), &dir, cfg_small(), 0).is_err(),
            "tail {tail:?}"
        );
        assert_eq!(std::fs::read(&target).unwrap(), bad);
    }
    // A full 32-byte header with a bad checksum in the newest file is corruption.
    std::fs::write(&target, &orig).unwrap();
    let next = dir.join(seg_name(1));
    let mut h = encode_header(1, 5).to_vec();
    h[30] ^= 1;
    std::fs::write(&next, &h).unwrap();
    assert!(
        open_collect(RealFs::default(), &dir, cfg_small(), 0).is_err(),
        "bad full header"
    );
    std::fs::remove_file(&next).unwrap();
    let (_w, got) = open_collect(RealFs::default(), &dir, cfg_small(), 0).unwrap();
    check_frames(&got, 0, 5);
}

#[test]
fn sealed_segment_truncation_and_gaps_are_fatal() {
    let td = tmpdir();
    let dir = td.path().join("wal");
    let (wal, _) = open_collect(RealFs::default(), &dir, cfg_small(), 0).unwrap();
    write_n(&wal, 0, 30);
    wal.close().unwrap();
    drop(wal);
    let files = segment_files(&dir);
    assert!(files.len() >= 4);
    // Truncated sealed segment.
    let orig = std::fs::read(&files[0]).unwrap();
    std::fs::write(&files[0], &orig[..orig.len() - 3]).unwrap();
    assert!(open_collect(RealFs::default(), &dir, cfg_small(), 0).is_err());
    std::fs::write(&files[0], &orig).unwrap();
    // Missing middle segment.
    let mid = std::fs::read(&files[1]).unwrap();
    std::fs::remove_file(&files[1]).unwrap();
    assert!(open_collect(RealFs::default(), &dir, cfg_small(), 0).is_err());
    std::fs::write(&files[1], &mid).unwrap();
    // Unknown file in the WAL directory.
    std::fs::write(dir.join("junk"), b"x").unwrap();
    assert!(open_collect(RealFs::default(), &dir, cfg_small(), 0).is_err());
    std::fs::remove_file(dir.join("junk")).unwrap();
    let (_w, got) = open_collect(RealFs::default(), &dir, cfg_small(), 0).unwrap();
    check_frames(&got, 0, 30);
}

#[test]
fn interrupted_segment_creation_is_removed_only_when_newest() {
    let td = tmpdir();
    let dir = td.path().join("wal");
    let (wal, _) = open_collect(RealFs::default(), &dir, cfg_small(), 0).unwrap();
    write_n(&wal, 0, 5);
    wal.close().unwrap();
    drop(wal);
    // Reopen once so the newest segment is an empty one created at open.
    drop(open_collect(RealFs::default(), &dir, cfg_small(), 0).unwrap());
    let files = segment_files(&dir);
    let newest = files.last().unwrap().clone();
    for content in [
        vec![],
        vec![0u8; 10],
        b"HWWAL00".to_vec(),
        b"CDBWAL0".to_vec(),
        vec![0u8; 200],
        b"HWWAL001\x01\x00".to_vec(),
        b"CDBWAL01\x01\x00".to_vec(),
    ] {
        std::fs::write(&newest, &content).unwrap();
        let (w, got) = open_collect(RealFs::default(), &dir, cfg_small(), 0).unwrap();
        check_frames(&got, 0, 5);
        drop(w);
    }
    // A header-less file that is not the newest is fatal.
    let files = segment_files(&dir);
    std::fs::write(&files[files.len() - 2], vec![0u8; 10]).unwrap();
    assert!(open_collect(RealFs::default(), &dir, cfg_small(), 0).is_err());
}

#[test]
fn injected_errors_at_every_write_path_call_never_ack() {
    // For each I/O op on the append path, fail its first occurrence after open and check that no
    // frame is acknowledged without being recoverable.
    for (op, action) in [
        (Op::WriteAt, Action::Eio),
        (Op::WriteAt, Action::Enospc),
        (Op::WriteAt, Action::TornWrite(7)),
        (Op::SyncData, Action::SyncFailure),
        (Op::SyncDir, Action::SyncFailure),
        (Op::Open, Action::Enospc),
    ] {
        for nth in 1..=6u64 {
            let td = tmpdir();
            let dir = td.path().join("wal");
            std::fs::create_dir_all(&dir).unwrap();
            let rules = vec![Rule {
                op,
                path: PathMatch::Prefix(dir.clone()),
                action: action.clone(),
                nth: Some(nth),
                one_in: 1,
            }];
            let fs = FaultFs::new(RealFs::default(), 7, rules).unwrap();
            let mut acked = 0u64;
            if let Ok((wal, _)) = open_collect(fs, &dir, cfg_small(), 0) {
                for i in 0..40u64 {
                    let Ok(lsn) = wal.append_payload(KIND_SAMPLES, 0, 0, &payload(i)) else {
                        break;
                    };
                    if wal.wait_durable(lsn).is_err() {
                        break;
                    }
                    acked = i + 1;
                }
                drop(wal);
            }
            // Recovery in a fresh session: either it succeeds with a prefix that includes every
            // acknowledged frame, or it refuses (never a silent loss).
            match open_collect(RealFs::default(), &dir, cfg_small(), 0) {
                Ok((_w, got)) => {
                    assert!(
                        got.len() as u64 >= acked,
                        "{op:?} {action:?} nth {nth}: {} < {acked}",
                        got.len()
                    );
                    check_frames(&got, 0, got.len() as u64);
                }
                Err(e) => {
                    panic!("{op:?} {action:?} nth {nth}: recovery refused: {e} (acked {acked})")
                }
            }
        }
    }
}

/// DESIGN 11.4 for the WAL alone: every crash image at every recorded step recovers, from the
/// checkpoint cut that is durable in that image, a contiguous run of frames that contains every
/// frame acknowledged before that step; the reclamation of several segments is covered.
#[test]
fn crash_images_never_lose_acknowledged_frames() {
    let crash = CrashFs::new();
    let root = Path::new("/db");
    ensure_dir_durable(&crash, root).unwrap();
    let dir = root.join("wal");
    let cfg = WalConfig {
        segment_bytes: 200,
        ..cfg_small()
    };
    let (wal, _) = open_collect(crash.clone(), &dir, cfg.clone(), 0).unwrap();
    crash.start_recording(128).unwrap();
    let mut acked_at: Vec<usize> = Vec::new();
    let mut reclaim_step = usize::MAX;
    for i in 0..9u64 {
        let lsn = wal.append_payload(KIND_SAMPLES, 0, 0, &payload(i)).unwrap();
        wal.wait_durable(lsn).unwrap();
        acked_at.push(crash.steps().len());
        if i == 6 {
            // The test treats replay_from = 5 as a checkpoint that became durable right here.
            reclaim_step = crash.steps().len();
            let removed = wal.remove_segments_below(5).unwrap();
            assert!(removed >= 2, "need several deletions, got {removed}");
        }
    }
    wal.close().unwrap();
    let steps = crash.steps();
    assert!(
        steps.len() < 128,
        "recording must not hit its bound ({})",
        steps.len()
    );
    let mut images = 0usize;
    for (k, step) in steps.iter().enumerate() {
        let must: u64 = acked_at.iter().filter(|&&c| c <= k).count() as u64;
        // The durable checkpoint cut in this image: 0 before reclamation started, 5 after.
        let from = if k >= reclaim_step { 5 } else { 0 };
        for image in step.crash_images(4096).unwrap() {
            images += 1;
            let (_w, got) = open_collect(image.recover(), &dir, cfg.clone(), from)
                .unwrap_or_else(|e| panic!("step {k} from {from}: {e}"));
            let n = got.len() as u64;
            assert!(
                from + n >= must,
                "step {k}: recovered {n} from {from}, {must} acknowledged"
            );
            check_frames(&got, from, n);
        }
    }
    assert!(images > 100, "expected many crash images, got {images}");
}

/// Design review rev 2, P1-1: the active segment is never reclaimed, even when every frame in it
/// is below the cut, so a frame appended after the checkpoint through the open handle is never
/// written to an unlinked inode.
#[test]
fn active_segment_is_never_reclaimed() {
    let crash = CrashFs::new();
    let root = Path::new("/db");
    ensure_dir_durable(&crash, root).unwrap();
    let dir = root.join("wal");
    let cfg = WalConfig {
        segment_bytes: 1 << 20,
        ..cfg_small()
    };
    let (wal, _) = open_collect(crash.clone(), &dir, cfg.clone(), 0).unwrap();
    write_n(&wal, 0, 5);
    assert_eq!(wal.segment_count(), 1);
    // Checkpoint cut 5: every frame of the active segment is below it.
    assert_eq!(wal.remove_segments_below(5).unwrap(), 0);
    assert_eq!(wal.remove_segments_below(u64::MAX).unwrap(), 0);
    write_n(&wal, 5, 1);
    let image = crash.crash_image();
    drop(wal);
    let (_w, got) = open_collect(image.recover(), &dir, cfg, 5).unwrap();
    check_frames(&got, 5, 1);
}

#[test]
fn checkpoint_rotation_keeps_live_suffix_and_accepts_new_writes() {
    let td = tmpdir();
    let dir = td.path().join("wal");
    let cfg = WalConfig {
        segment_bytes: 1 << 20,
        ..cfg_small()
    };
    let (wal, _) = open_collect(RealFs::default(), &dir, cfg.clone(), 0).unwrap();
    write_n(&wal, 0, 6);
    assert_eq!(wal.reclaim_checkpointed_segments(5).unwrap(), 0);
    assert_eq!(segment_files(&dir), vec![dir.join(seg_name(0))]);

    assert_eq!(wal.reclaim_checkpointed_segments(6).unwrap(), 1);
    assert_eq!(segment_files(&dir), vec![dir.join(seg_name(1))]);
    assert_eq!(wal.reclaim_checkpointed_segments(6).unwrap(), 0);
    write_n(&wal, 6, 1);
    drop(wal);

    let (_, got) = open_collect(RealFs::default(), &dir, cfg, 6).unwrap();
    check_frames(&got, 6, 1);
}

#[test]
fn magic_writes_hwwal001_reads_legacy_cdbwal01_and_rejects_bad_magic() {
    let td = tmpdir();
    let dir = td.path().join("wal");
    let (wal, _) = open_collect(RealFs::default(), &dir, cfg_small(), 0).unwrap();
    write_n(&wal, 0, 20);
    wal.close().unwrap();
    drop(wal);

    let files = segment_files(&dir);
    assert!(files.len() >= 3);
    for f in &files {
        let bytes = std::fs::read(f).unwrap();
        assert_eq!(&bytes[..8], b"HWWAL001");
        assert_eq!(&bytes[..8], MAGIC);
    }

    // Rewrite every segment header to legacy CDBWAL01 and recompute the header CRC32C.
    for f in &files {
        let mut bytes = std::fs::read(f).unwrap();
        bytes[..8].copy_from_slice(LEGACY_MAGIC);
        let crc = crc32c::crc32c(&bytes[..28]);
        bytes[28..32].copy_from_slice(&crc.to_le_bytes());
        std::fs::write(f, &bytes).unwrap();
    }

    // Reopen replays all legacy CDBWAL01 segments and starts a new HWWAL001 active segment.
    let (wal, got) = open_collect(RealFs::default(), &dir, cfg_small(), 0).unwrap();
    check_frames(&got, 0, 20);
    write_n(&wal, 20, 5);
    wal.close().unwrap();
    drop(wal);

    let mixed_files = segment_files(&dir);
    assert!(mixed_files.len() > files.len());
    assert_eq!(&std::fs::read(&mixed_files[0]).unwrap()[..8], b"CDBWAL01");
    assert_eq!(
        &std::fs::read(mixed_files.last().unwrap()).unwrap()[..8],
        b"HWWAL001"
    );

    // Reopen across mixed legacy + new segments replays all 25 frames.
    let (wal, got) = open_collect(RealFs::default(), &dir, cfg_small(), 0).unwrap();
    check_frames(&got, 0, 25);
    drop(wal);

    // Invalid 32-byte headers (even with a valid CRC32C over 0..28) are rejected, both in a
    // sealed segment and in the newest segment.
    let all_files = segment_files(&dir);
    for target in [&all_files[0], all_files.last().unwrap()] {
        let orig = std::fs::read(target).unwrap();
        for bad_magic in [
            b"HWWAL00\0",
            b"CDBWAL0\0",
            b"HWWAL002",
            b"CDBWAL02",
            b"BADMAGIC",
        ] {
            let mut bad = orig.clone();
            bad[..8].copy_from_slice(bad_magic);
            let crc = crc32c::crc32c(&bad[..28]);
            bad[28..32].copy_from_slice(&crc.to_le_bytes());
            std::fs::write(target, &bad).unwrap();
            assert!(
                open_collect(RealFs::default(), &dir, cfg_small(), 0).is_err(),
                "bad magic {bad_magic:?} in {} must fail",
                target.display()
            );
        }
        std::fs::write(target, &orig).unwrap();
    }

    // Truncated 7-byte magic prefixes in a non-newest segment are also fatal.
    let orig_first = std::fs::read(&all_files[0]).unwrap();
    for short in [&b"HWWAL00"[..], &b"CDBWAL0"[..]] {
        std::fs::write(&all_files[0], short).unwrap();
        assert!(open_collect(RealFs::default(), &dir, cfg_small(), 0).is_err());
    }
    std::fs::write(&all_files[0], &orig_first).unwrap();
    let (_wal, got) = open_collect(RealFs::default(), &dir, cfg_small(), 0).unwrap();
    check_frames(&got, 0, 25);
}

#[test]
fn p1_short_zero_suffix_keeps_acknowledged_frame() {
    let td = tmpdir();
    let dir = td.path().join("wal");
    let (wal, _) = open_collect(RealFs::default(), &dir, cfg_small(), 0).unwrap();
    write_n(&wal, 0, 1);
    wal.close().unwrap();
    drop(wal);
    let file = segment_files(&dir).pop().unwrap();
    let original = std::fs::read(&file).unwrap();
    let mut padded = original.clone();
    padded.extend_from_slice(&[0; 3]);
    std::fs::write(&file, padded).unwrap();
    let (_wal, frames) =
        open_collect(RealFs::default(), &dir, cfg_small(), 0).expect("legal WAL padding");
    check_frames(&frames, 0, 1);
    assert_eq!(std::fs::read(file).unwrap(), original);
}

#[test]
fn p1_interrupted_append_keeps_only_complete_predecessor() {
    let td = tmpdir();
    let dir = td.path().join("wal");
    let (wal, _) = open_collect(RealFs::default(), &dir, cfg_small(), 0).unwrap();
    write_n(&wal, 0, 1);
    wal.close().unwrap();
    drop(wal);
    let file = segment_files(&dir).pop().unwrap();
    let original = std::fs::read(&file).unwrap();
    // Only the length's first two bytes reached disk for the next ordinary frame.
    let next_len = (BODY_HEADER_LEN + payload(1).len()) as u32;
    let mut interrupted = original.clone();
    interrupted.extend_from_slice(&next_len.to_le_bytes()[..2]);
    std::fs::write(&file, interrupted).unwrap();
    let (_wal, frames) =
        open_collect(RealFs::default(), &dir, cfg_small(), 0).expect("recover interrupted append");
    check_frames(&frames, 0, 1);
    assert_eq!(std::fs::read(file).unwrap(), original);
}

#[test]
fn p1_terminal_writer_preserves_last_published_cut() {
    let td = tmpdir();
    let dir = td.path().join("wal");
    let (wal, _) = open_collect(RealFs::default(), &dir, cfg_small(), 0).unwrap();
    write_n(&wal, 0, 1);
    let writer = wal.shared.writer.lock();
    let next = wal.append_payload(KIND_SAMPLES, 0, 0, b"two").unwrap();
    let start = Instant::now();
    while !wal.shared.inner.lock().buf.is_empty() {
        assert!(
            start.elapsed() < Duration::from_secs(5),
            "committer must take the group"
        );
        std::thread::yield_now();
    }
    wal.poison("stop before next group");
    drop(writer);
    assert!(wal.wait_durable(next).is_err());
    assert!(wal.close().is_err()); // joins the committer
    assert_eq!(wal.durable().durable_lsn, 1, "last acknowledged prefix");
}

#[test]
fn p1_recovery_uses_format_limit_for_preexisting_frames() {
    let td = tmpdir();
    let dir = td.path().join("wal");
    let (wal, _) = open_collect(RealFs::default(), &dir, cfg_small(), 0).unwrap();
    let body = vec![17; 200];
    let lsn = wal.append_payload(KIND_SAMPLES, 0, 0, &body).unwrap();
    wal.wait_durable(lsn).unwrap();
    drop(wal);
    let small = WalConfig {
        max_body_bytes: 64,
        ..cfg_small()
    };
    let (wal, recovered) =
        open_collect(RealFs::default(), &dir, small, 0).expect("previous format-valid frame");
    assert_eq!(recovered, vec![(lsn, KIND_SAMPLES, body.clone())]);
    assert!(wal
        .append_payload(KIND_SAMPLES, 0, 0, &body)
        .unwrap_err()
        .is_invalid());
}
