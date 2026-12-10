// SPDX-License-Identifier: Apache-2.0
//! Comprehensive unit & fault-injection tests for [`SharedWal`]:
//! - 16 / 32 tablet coalesced & concurrent group-commit roundtrips (`RealFs`)
//! - `FaultFs` fail-stop (`EIO`, `ENOSPC`, `ShortWrite`, `TornWrite`, `SyncFailure`) with zero false acks
//! - 5 WAL recovery contracts (read/dir `EIO`, zero-padding, torn tail vs mid-file corruption, parent resync, double-crash)
//! - `CrashFs` enumerated crash images across torn multi-tablet frames & segment reclamation
//! - Durable `Fence` (`tablet_seq = 0`) & `CommittedWatermark` across power-loss recovery blocking stale epochs
//! - Per-tablet `checkpoint_cut_seq` segment GC & `unregister_tablet` unblocking slow tablets
//! - `SharedWalMode::ManualStep` deterministic threadless simulation stepping

use super::*;
use hourwing_faultfs::{
    protocol::ensure_dir_durable, Action, CrashFs, FaultFs, Op, PathMatch, RealFs, Rule,
};
use hourwing_tablet_contract::WAL_MAGIC;
use std::time::Instant;

/// Regression for 38a7e9f: `groups()` must already count a group when its waiters wake.
/// The committer used to bump the counter after `notify_all`, so a sequential writer
/// could read one group short right after its own `append_frame` returned. A spinning
/// observer widens the race: with one frame per group, groups can never trail frames.
#[test]
fn groups_counted_before_durable_waiters_wake() {
    let crash = CrashFs::new();
    let root = Path::new("/node");
    ensure_dir_durable(&crash, root).expect("ensure root");
    let cfg = SharedWalConfig {
        segment_bytes: 16 << 10,
        ..cfg_small()
    };
    let (wal, _) = open_collect(
        crash,
        &root.join("shared_wal"),
        cfg,
        SharedWalMode::BackgroundGroupCommit,
    )
    .expect("open");
    wal.register_tablet(TabletId(1), Epoch(1), TabletSeq::ZERO)
        .expect("register");
    let base_groups = wal.groups();
    let base_frames = wal.durable_snapshot().durable_frame_seq;
    let wal = Arc::new(wal);

    let done = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let observer = {
        let wal = Arc::clone(&wal);
        let done = Arc::clone(&done);
        std::thread::spawn(move || {
            let mut lagged = 0u64;
            while !done.load(std::sync::atomic::Ordering::Acquire) {
                let frames = wal.durable_snapshot().durable_frame_seq - base_frames;
                let groups = wal.groups() - base_groups;
                if groups < frames {
                    lagged += 1;
                }
            }
            lagged
        })
    };

    let payload = make_payload(1, 1);
    for expected in 1..=2_000u64 {
        wal.append_frame(SharedWalWrite::data(
            TabletId(1),
            Epoch(1),
            TabletSeq(expected),
            ScopeId(2),
            WalFrameKind::Samples,
            0,
            1,
            &payload,
        ))
        .expect("append_frame");
        assert_eq!(
            wal.groups() - base_groups,
            expected,
            "groups() lagged its own ack"
        );
    }
    done.store(true, std::sync::atomic::Ordering::Release);
    let lagged = observer.join().expect("observer");
    assert_eq!(lagged, 0, "observer saw durable frames ahead of groups()");
}

fn cfg_small() -> SharedWalConfig {
    SharedWalConfig {
        segment_bytes: 1024,
        max_buffer_bytes: 1 << 20,
        max_frame_payload_bytes: 1 << 16,
        max_group_wait: Duration::ZERO,
    }
}

fn make_payload(tablet: u64, seq: u64) -> Vec<u8> {
    let len = 16 + ((tablet as usize * 13 + seq as usize * 29) % 96);
    let mut out = Vec::with_capacity(len);
    out.extend_from_slice(&tablet.to_le_bytes());
    out.extend_from_slice(&seq.to_le_bytes());
    for i in 16..len {
        out.push(
            (tablet as u8)
                .wrapping_mul(31)
                .wrapping_add(seq as u8)
                .wrapping_add(i as u8),
        );
    }
    out
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct ReplayedItem {
    frame_seq: u64,
    segment_seq: u64,
    header: TabletWalHeader,
    payload: Vec<u8>,
}

fn open_collect<F: Fs + Clone + 'static>(
    fs: F,
    dir: &Path,
    cfg: SharedWalConfig,
    mode: SharedWalMode,
) -> Result<(SharedWal<F>, Vec<ReplayedItem>)> {
    let mut items = Vec::new();
    let wal = SharedWal::open(fs, dir, cfg, mode, |f| {
        items.push(ReplayedItem {
            frame_seq: f.frame_seq,
            segment_seq: f.segment_seq,
            header: f.header,
            payload: f.payload.to_vec(),
        });
        Ok(())
    })?;
    Ok((wal, items))
}

fn segment_files(dir: &Path) -> Vec<PathBuf> {
    let mut v: Vec<PathBuf> = std::fs::read_dir(dir)
        .expect("read_dir")
        .map(|e| e.expect("entry").path())
        .collect();
    v.sort();
    v
}

#[test]
fn node_coalesced_16_and_32_tablets_roundtrip_and_segment_rotation() {
    for num_tablets in [16u64, 32u64] {
        let td = tempfile::tempdir().expect("tempdir");
        let dir = td.path().join(format!("wal-{num_tablets}"));
        let cfg = SharedWalConfig {
            segment_bytes: 2048,
            ..cfg_small()
        };
        let (wal, initial) = open_collect(
            RealFs::default(),
            &dir,
            cfg.clone(),
            SharedWalMode::BackgroundGroupCommit,
        )
        .expect("open");
        assert!(initial.is_empty());

        for t in 1..=num_tablets {
            wal.register_tablet(TabletId(t), Epoch(1), TabletSeq::ZERO)
                .expect("register");
        }

        let rounds = 12u64;
        for seq in 1..=rounds {
            let payloads: Vec<Vec<u8>> = (1..=num_tablets).map(|t| make_payload(t, seq)).collect();
            let writes: Vec<SharedWalWrite<'_>> = (1..=num_tablets)
                .zip(payloads.iter())
                .map(|(t, p)| {
                    SharedWalWrite::data(
                        TabletId(t),
                        Epoch(1),
                        TabletSeq(seq),
                        ScopeId(2),
                        WalFrameKind::Samples,
                        0,
                        4,
                        p,
                    )
                })
                .collect();

            if seq % 2 == 1 {
                let outcomes = wal.submit_node_batch(&writes).expect("submit_node_batch");
                assert_eq!(outcomes.len() as u64, num_tablets);
                for (idx, res) in outcomes.into_iter().enumerate() {
                    let r = res.expect("sub-batch ok");
                    assert_eq!(r.tablet_id, TabletId(idx as u64 + 1));
                    assert_eq!(r.tablet_seq, TabletSeq(seq));
                    assert!(r.durable_seq >= TabletSeq(seq));
                }
            } else {
                let receipts = wal
                    .submit_atomic_batch(&writes)
                    .expect("submit_atomic_batch");
                assert_eq!(receipts.len() as u64, num_tablets);
                for (idx, r) in receipts.into_iter().enumerate() {
                    assert_eq!(r.tablet_id, TabletId(idx as u64 + 1));
                    assert_eq!(r.tablet_seq, TabletSeq(seq));
                    assert!(r.durable_seq >= TabletSeq(seq));
                }
            }
        }

        // One group commit per coalesced request.
        assert_eq!(wal.groups(), rounds);
        assert!(wal.segment_count() >= 4, "expected segment rotation");

        // Mixed batch check: atomic batch rejects all on one bad seq, whereas node_batch commits valid siblings.
        let bad_atomic = vec![
            SharedWalWrite::data(
                TabletId(1),
                Epoch(1),
                TabletSeq(rounds + 1),
                ScopeId(2),
                WalFrameKind::Samples,
                0,
                1,
                b"ok",
            ),
            SharedWalWrite::data(
                TabletId(2),
                Epoch(1),
                TabletSeq(rounds + 99),
                ScopeId(2),
                WalFrameKind::Samples,
                0,
                1,
                b"gap",
            ),
        ];
        assert!(wal.submit_atomic_batch(&bad_atomic).is_err());
        assert_eq!(
            wal.tablet_durable_state(TabletId(1)).expect("state"),
            Some(TabletDurableState {
                fenced_epoch: Epoch(1),
                durable_seq: TabletSeq(rounds),
            })
        );

        let mixed_outcomes = wal
            .submit_node_batch(&bad_atomic)
            .expect("mixed node batch");
        assert!(mixed_outcomes[0].is_ok());
        assert!(matches!(
            mixed_outcomes[1],
            Err(ContractError::NonContiguousTabletSeq {
                tablet_id: TabletId(2),
                expected_next,
                actual: TabletSeq(x),
            }) if expected_next == TabletSeq(rounds + 1) && x == rounds + 99
        ));

        wal.close().expect("close");
        drop(wal);

        for f in segment_files(&dir) {
            let raw = std::fs::read(&f).expect("read seg");
            assert_eq!(&raw[..8], WAL_MAGIC);
        }

        let (reopened, replayed) =
            open_collect(RealFs::default(), &dir, cfg, SharedWalMode::ManualStep).expect("reopen");
        assert_eq!(replayed.len() as u64, num_tablets * rounds + 1);
        let states = reopened.all_tablet_durable_states().expect("states");
        assert_eq!(states[&TabletId(1)].durable_seq, TabletSeq(rounds + 1));
        for t in 2..=num_tablets {
            assert_eq!(states[&TabletId(t)].durable_seq, TabletSeq(rounds));
        }
    }
}

#[test]
fn concurrent_appenders_across_32_tablets_coalesce_in_group_commit() {
    let td = tempfile::tempdir().expect("tempdir");
    let dir = td.path().join("wal");
    let (wal, _) = open_collect(
        RealFs::default(),
        &dir,
        SharedWalConfig::default(),
        SharedWalMode::BackgroundGroupCommit,
    )
    .expect("open");
    for t in 1..=32u64 {
        wal.register_tablet(TabletId(t), Epoch(1), TabletSeq::ZERO)
            .expect("register");
    }
    let wal = Arc::new(wal);

    let mut handles = Vec::new();
    for worker in 0..8u64 {
        let w = wal.clone();
        handles.push(std::thread::spawn(move || {
            let mut acks = Vec::new();
            for step in 0..40u64 {
                // Each worker owns 4 distinct tablets, plus shared contention via AssignNext.
                let tid = TabletId((worker * 4 + (step % 4)) + 1);
                let payload = make_payload(tid.0, step + 1);
                let receipt = w
                    .append_frame(SharedWalWrite::data_next_seq(
                        tid,
                        Epoch(1),
                        ScopeId(3),
                        WalFrameKind::Samples,
                        0,
                        2,
                        &payload,
                    ))
                    .expect("append_frame");
                acks.push((receipt.frame_seq, tid, receipt.tablet_seq, payload));
            }
            acks
        }));
    }

    let mut all_acks: Vec<(u64, TabletId, TabletSeq, Vec<u8>)> = handles
        .into_iter()
        .flat_map(|h| h.join().expect("join"))
        .collect();
    all_acks.sort_by_key(|x| x.0);
    assert_eq!(all_acks.len(), 320);
    assert!(
        wal.groups() < 320,
        "expected group commit coalescing across concurrent threads, got {} groups for 320 frames",
        wal.groups()
    );

    wal.close().expect("close");
    drop(wal);

    let (reopened, got) = open_collect(
        RealFs::default(),
        &dir,
        SharedWalConfig::default(),
        SharedWalMode::ManualStep,
    )
    .expect("reopen");
    assert_eq!(got.len(), 320);
    for ((fseq, tid, tseq, payload), item) in all_acks.iter().zip(&got) {
        assert_eq!(*fseq, item.frame_seq);
        assert_eq!(*tid, item.header.tablet_id);
        assert_eq!(*tseq, item.header.tablet_seq);
        assert_eq!(payload.as_slice(), item.payload.as_slice());
    }
    for t in 1..=32u64 {
        assert_eq!(
            reopened
                .tablet_durable_state(TabletId(t))
                .expect("st")
                .expect("present")
                .durable_seq,
            TabletSeq(10)
        );
    }
}

#[test]
fn group_commit_does_not_publish_frames_appended_during_inflight_sync() {
    let td = tempfile::tempdir().expect("tempdir");
    let dir = td.path().join("wal");
    std::fs::create_dir_all(td.path()).expect("mkdir");
    let rules = vec![Rule {
        op: Op::SyncData,
        path: PathMatch::Prefix(dir.clone()),
        action: Action::Delay(Duration::from_millis(250)),
        nth: None,
        one_in: 1,
    }];
    let fs = FaultFs::new(RealFs::default(), 1, rules).expect("faultfs");
    let (wal, _) = open_collect(
        fs,
        &dir,
        SharedWalConfig::default(),
        SharedWalMode::BackgroundGroupCommit,
    )
    .expect("open");
    wal.register_tablet(TabletId(1), Epoch(1), TabletSeq::ZERO)
        .expect("reg");

    let t_a = wal
        .enqueue_frame(SharedWalWrite::data(
            TabletId(1),
            Epoch(1),
            TabletSeq(1),
            ScopeId(0),
            WalFrameKind::Samples,
            0,
            1,
            b"frame-a",
        ))
        .expect("enqueue a");

    let start = Instant::now();
    while !wal.shared.inner.lock().buf.is_empty() {
        assert!(start.elapsed() < Duration::from_secs(5));
        std::thread::sleep(Duration::from_millis(1));
    }

    let t_b = wal
        .enqueue_frame(SharedWalWrite::data(
            TabletId(1),
            Epoch(1),
            TabletSeq(2),
            ScopeId(0),
            WalFrameKind::Samples,
            0,
            1,
            b"frame-b",
        ))
        .expect("enqueue b");

    wal.wait_durable(t_a.frame_seq).expect("wait a");
    assert_eq!(wal.durable_snapshot().durable_frame_seq, t_a.frame_seq + 1);
    assert_eq!(
        wal.tablet_durable_state(TabletId(1))
            .expect("state")
            .expect("t1")
            .durable_seq,
        TabletSeq(1),
        "frame b appended during in-flight sync must not be published early"
    );

    wal.wait_durable(t_b.frame_seq).expect("wait b");
    assert_eq!(
        wal.tablet_durable_state(TabletId(1))
            .expect("state")
            .expect("t1")
            .durable_seq,
        TabletSeq(2)
    );
}

#[test]
fn faultfs_failstop_completes_every_waiter_and_never_false_acks() {
    // Part A: Queued, space-blocked, sync, and async waiters all fail immediately on SyncData failure.
    let td = tempfile::tempdir().expect("tempdir");
    let dir = td.path().join("wal");
    // Open uses SyncAll (#1) on header, so SyncData #1 is the first group commit!
    // WriteAt #1 is segment header, so WriteAt #2 is the first group commit!
    let rules = vec![
        Rule {
            op: Op::WriteAt,
            path: PathMatch::Prefix(dir.clone()),
            action: Action::Delay(Duration::from_millis(350)),
            nth: Some(2),
            one_in: 1,
        },
        Rule {
            op: Op::SyncData,
            path: PathMatch::Prefix(dir.clone()),
            action: Action::SyncFailure,
            nth: Some(1),
            one_in: 1,
        },
    ];
    let fs = FaultFs::new(RealFs::default(), 2, rules).expect("faultfs");
    let cfg = SharedWalConfig {
        max_buffer_bytes: 256,
        ..SharedWalConfig::default()
    };
    let (wal, _) = open_collect(fs, &dir, cfg, SharedWalMode::BackgroundGroupCommit).expect("open");
    for t in 1..=8u64 {
        wal.register_tablet(TabletId(t), Epoch(1), TabletSeq::ZERO)
            .expect("reg");
    }
    let wal = Arc::new(wal);

    let first = wal
        .enqueue_frame(SharedWalWrite::data(
            TabletId(1),
            Epoch(1),
            TabletSeq(1),
            ScopeId(0),
            WalFrameKind::Samples,
            0,
            1,
            &[0xAA; 80],
        ))
        .expect("first");

    let t0 = Instant::now();
    while !wal.shared.inner.lock().buf.is_empty() {
        assert!(t0.elapsed() < Duration::from_secs(5));
        std::thread::sleep(Duration::from_millis(1));
    }

    // Overfills the 256-byte buffer while Group 1 is delayed in WriteAt.
    let queued = wal
        .enqueue_frame(SharedWalWrite::data(
            TabletId(2),
            Epoch(1),
            TabletSeq(1),
            ScopeId(0),
            WalFrameKind::Samples,
            0,
            1,
            &[0xBB; 240],
        ))
        .expect("queued");

    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .expect("rt");
    let w_async = wal.clone();
    let async_waiter = rt.spawn(async move { w_async.wait_durable_async(queued.frame_seq).await });

    let mut blocked = Vec::new();
    for tid in 3..=6u64 {
        let w = wal.clone();
        blocked.push(std::thread::spawn(move || {
            w.append_frame(SharedWalWrite::data(
                TabletId(tid),
                Epoch(1),
                TabletSeq(1),
                ScopeId(0),
                WalFrameKind::Samples,
                0,
                1,
                &[0xCC; 120],
            ))
        }));
    }

    let t0 = Instant::now();
    while wal.space_waiters() < 4 {
        assert!(t0.elapsed() < Duration::from_millis(320));
        std::thread::sleep(Duration::from_millis(1));
    }

    assert!(matches!(
        wal.wait_durable(first.frame_seq),
        Err(Error::Failed(_))
    ));
    assert!(matches!(
        wal.wait_durable(queued.frame_seq),
        Err(Error::Failed(_))
    ));
    assert!(matches!(
        rt.block_on(async_waiter).expect("join async"),
        Err(Error::Failed(_))
    ));
    for h in blocked {
        let res = h.join().expect("join blocked");
        assert!(matches!(res, Err(Error::Failed(_))));
    }
    assert_eq!(wal.durable_snapshot().durable_frame_seq, 0);
    assert!(wal.tablet_durable_state(TabletId(1)).is_err());
    assert!(wal
        .append_frame(SharedWalWrite::fence(TabletId(1), Epoch(2)))
        .is_err());

    // Part B: Sweep injected faults across write/sync/open/rotation calls and verify zero false acks.
    for (op, action) in [
        (Op::WriteAt, Action::Eio),
        (Op::WriteAt, Action::Enospc),
        (Op::WriteAt, Action::ShortWrite(3)),
        (Op::WriteAt, Action::TornWrite(11)),
        (Op::SyncData, Action::SyncFailure),
        (Op::SyncAll, Action::SyncFailure),
        (Op::SyncDir, Action::SyncFailure),
        (Op::Open, Action::Enospc),
    ] {
        for nth in 1..=6u64 {
            let td = tempfile::tempdir().expect("tempdir");
            let dir = td.path().join("wal");
            std::fs::create_dir_all(&dir).expect("mkdir");
            let rules = vec![Rule {
                op,
                path: PathMatch::Prefix(dir.clone()),
                action: action.clone(),
                nth: Some(nth),
                one_in: 1,
            }];
            let fs = FaultFs::new(RealFs::default(), 17, rules).expect("faultfs");
            let mut acked_seq = 0u64;
            if let Ok((wal, _)) =
                open_collect(fs, &dir, cfg_small(), SharedWalMode::BackgroundGroupCommit)
            {
                if wal
                    .register_tablet(TabletId(1), Epoch(1), TabletSeq::ZERO)
                    .is_ok()
                {
                    for s in 1..=30u64 {
                        let p = make_payload(1, s);
                        match wal.append_frame(SharedWalWrite::data(
                            TabletId(1),
                            Epoch(1),
                            TabletSeq(s),
                            ScopeId(1),
                            WalFrameKind::Samples,
                            0,
                            1,
                            &p,
                        )) {
                            Ok(_) => acked_seq = s,
                            Err(_) => break,
                        }
                    }
                }
                drop(wal);
            }

            let (_reopened, got) = open_collect(
                RealFs::default(),
                &dir,
                cfg_small(),
                SharedWalMode::ManualStep,
            )
            .unwrap_or_else(|e| {
                panic!("recovery failed after {op:?} {action:?} nth={nth} (acked={acked_seq}): {e}")
            });
            assert!(
                got.len() as u64 >= acked_seq,
                "{op:?} {action:?} nth={nth}: recovered {} < acked {acked_seq}",
                got.len()
            );
            for (idx, item) in got.iter().enumerate() {
                let s = idx as u64 + 1;
                assert_eq!(item.header.tablet_seq, TabletSeq(s));
                assert_eq!(item.payload, make_payload(1, s));
            }
        }
    }
}

#[test]
fn contracts_1_to_5_recovery_and_corruption_rejection() {
    // Seed 24 frames across multiple segments.
    let td = tempfile::tempdir().expect("tempdir");
    let dir = td.path().join("wal");
    let (wal, _) = open_collect(
        RealFs::default(),
        &dir,
        cfg_small(),
        SharedWalMode::BackgroundGroupCommit,
    )
    .expect("open");
    wal.register_tablet(TabletId(1), Epoch(1), TabletSeq::ZERO)
        .expect("reg");
    for s in 1..=24u64 {
        wal.append_frame(SharedWalWrite::data(
            TabletId(1),
            Epoch(1),
            TabletSeq(s),
            ScopeId(1),
            WalFrameKind::Samples,
            0,
            1,
            &make_payload(1, s),
        ))
        .expect("append");
    }
    wal.close().expect("close");
    drop(wal);

    // Contract 1: ReadAt EIO on any segment is fatal and modifies nothing.
    let before: Vec<(PathBuf, Vec<u8>)> = segment_files(&dir)
        .into_iter()
        .map(|p| {
            let b = std::fs::read(&p).expect("read");
            (p, b)
        })
        .collect();
    assert!(before.len() >= 3);
    for (victim, _) in &before {
        let rules = vec![Rule::once(
            Op::ReadAt,
            PathMatch::Exact(victim.clone()),
            Action::Eio,
        )];
        let fs = FaultFs::new(RealFs::default(), 3, rules).expect("faultfs");
        assert!(open_collect(fs, &dir, cfg_small(), SharedWalMode::ManualStep).is_err());
        let after: Vec<(PathBuf, Vec<u8>)> = segment_files(&dir)
            .into_iter()
            .map(|p| {
                let b = std::fs::read(&p).expect("read");
                (p, b)
            })
            .collect();
        assert_eq!(before, after);
    }

    // Contract 2: ReadDir / ReadDirEntry EIO, unrecognised files, and segment gaps are fatal.
    let fs_dir_eio = FaultFs::new(
        RealFs::default(),
        4,
        vec![Rule::once(Op::ReadDir, PathMatch::Any, Action::Eio)],
    )
    .expect("faultfs");
    assert!(open_collect(fs_dir_eio, &dir, cfg_small(), SharedWalMode::ManualStep).is_err());

    let fs_entry_eio = FaultFs::new(
        RealFs::default(),
        5,
        vec![Rule::once(Op::ReadDirEntry, PathMatch::Any, Action::Eio)],
    )
    .expect("faultfs");
    assert!(open_collect(fs_entry_eio, &dir, cfg_small(), SharedWalMode::ManualStep).is_err());

    std::fs::write(dir.join("unexpected.tmp"), b"bad").expect("write junk");
    assert!(open_collect(
        RealFs::default(),
        &dir,
        cfg_small(),
        SharedWalMode::ManualStep
    )
    .is_err());
    std::fs::remove_file(dir.join("unexpected.tmp")).expect("rm junk");

    let mid_backup = std::fs::read(&before[1].0).expect("read mid");
    std::fs::remove_file(&before[1].0).expect("rm mid");
    assert!(open_collect(
        RealFs::default(),
        &dir,
        cfg_small(),
        SharedWalMode::ManualStep
    )
    .is_err());
    std::fs::write(&before[1].0, &mid_backup).expect("restore mid");

    // Contract 3: Zero padding recovers (truncated in newest, retained in sealed); >=8 zero bytes + nonzero is fatal.
    for pad in [1usize, 3, 7, 8, 64, 1024] {
        for sealed in [false, true] {
            let td_pad = tempfile::tempdir().expect("tempdir");
            let dir_pad = td_pad.path().join("wal");
            let (w, _) = open_collect(
                RealFs::default(),
                &dir_pad,
                cfg_small(),
                SharedWalMode::BackgroundGroupCommit,
            )
            .expect("open");
            w.register_tablet(TabletId(1), Epoch(1), TabletSeq::ZERO)
                .expect("reg");
            for s in 1..=26u64 {
                w.append_frame(SharedWalWrite::data(
                    TabletId(1),
                    Epoch(1),
                    TabletSeq(s),
                    ScopeId(1),
                    WalFrameKind::Samples,
                    0,
                    1,
                    &make_payload(1, s),
                ))
                .expect("append");
            }
            w.close().expect("close");
            drop(w);

            let files = segment_files(&dir_pad);
            assert!(files.len() >= 3);
            let target = if sealed {
                files[0].clone()
            } else {
                files[files.len() - 1].clone()
            };
            let orig = std::fs::read(&target).expect("read");
            let mut padded = orig.clone();
            padded.extend(std::iter::repeat_n(0u8, pad));

            if sealed || pad >= 8 {
                let mut bad = padded.clone();
                bad.push(0x01);
                std::fs::write(&target, &bad).expect("write bad");
                assert!(
                    open_collect(
                        RealFs::default(),
                        &dir_pad,
                        cfg_small(),
                        SharedWalMode::ManualStep
                    )
                    .is_err(),
                    "pad={pad} sealed={sealed} nonzero after zeros must fail"
                );
                assert_eq!(std::fs::read(&target).expect("read"), bad);
            }

            std::fs::write(&target, &padded).expect("write padded");
            let (reopened, got) = open_collect(
                RealFs::default(),
                &dir_pad,
                cfg_small(),
                SharedWalMode::ManualStep,
            )
            .expect("recover zero padding");
            assert_eq!(got.len(), 26);
            drop(reopened);
            let after_len = std::fs::read(&target).expect("read").len();
            if sealed {
                assert_eq!(after_len, padded.len());
            } else {
                assert_eq!(after_len, orig.len());
            }
        }
    }

    // Torn final frame in newest segment vs mid-file / CRC corruption.
    let td_torn = tempfile::tempdir().expect("tempdir");
    let dir_torn = td_torn.path().join("wal");
    let (w_torn, _) = open_collect(
        RealFs::default(),
        &dir_torn,
        SharedWalConfig {
            segment_bytes: 1 << 20,
            ..cfg_small()
        },
        SharedWalMode::BackgroundGroupCommit,
    )
    .expect("open");
    w_torn
        .register_tablet(TabletId(1), Epoch(1), TabletSeq::ZERO)
        .expect("reg");
    for s in 1..=5u64 {
        w_torn
            .append_frame(SharedWalWrite::data(
                TabletId(1),
                Epoch(1),
                TabletSeq(s),
                ScopeId(1),
                WalFrameKind::Samples,
                0,
                1,
                &make_payload(1, s),
            ))
            .expect("append");
    }
    w_torn.close().expect("close");
    drop(w_torn);

    let files_torn = segment_files(&dir_torn);
    assert_eq!(files_torn.len(), 1);
    let target = files_torn[0].clone();
    let orig = std::fs::read(&target).expect("read");
    let last_frame_len = TABLET_WAL_HEADER_LEN + make_payload(1, 5).len();
    let last_start = orig.len() - last_frame_len;

    for keep in [1usize, 7, 15, 29, 39, 45, 47, 48, 49, last_frame_len - 1] {
        std::fs::write(&target, &orig[..last_start + keep]).expect("write torn");
        let (reopened, got) = open_collect(
            RealFs::default(),
            &dir_torn,
            cfg_small(),
            SharedWalMode::ManualStep,
        )
        .unwrap_or_else(|e| panic!("torn keep={keep} must recover cleanly: {e}"));
        assert_eq!(got.len(), 4);
        drop(reopened);
        assert_eq!(std::fs::read(&target).expect("read").len(), last_start);
        for f in segment_files(&dir_torn) {
            if f != target {
                std::fs::remove_file(f).expect("rm extra");
            }
        }
    }

    // Corrupt complete frame header, complete frame payload, interior frame, and partial header CRC (offset 45).
    for flip in [
        WAL_SEGMENT_HEADER_LEN + 4,
        WAL_SEGMENT_HEADER_LEN + TABLET_WAL_HEADER_LEN + 2,
        last_start + 10,
        orig.len() - 1,
    ] {
        let mut bad = orig.clone();
        bad[flip] ^= 0x40;
        std::fs::write(&target, &bad).expect("write corrupt");
        assert!(
            open_collect(
                RealFs::default(),
                &dir_torn,
                cfg_small(),
                SharedWalMode::ManualStep
            )
            .is_err(),
            "flip at {flip} must be rejected"
        );
        assert_eq!(std::fs::read(&target).expect("read"), bad);
    }

    let mut bad_partial_crc = orig[..last_start + 46].to_vec();
    bad_partial_crc[last_start + 45] ^= 0xFF;
    std::fs::write(&target, &bad_partial_crc).expect("write bad partial crc");
    assert!(open_collect(
        RealFs::default(),
        &dir_torn,
        cfg_small(),
        SharedWalMode::ManualStep
    )
    .is_err());

    // Contract 5 + double-crash witness on CrashFs.
    let crash = CrashFs::new();
    let root = Path::new("/node");
    ensure_dir_durable(&crash, root).expect("ensure root");
    let wal_dir = root.join("shared_wal");

    // Fail first parent SyncDir; retry in new session must still resync parent so crash image retains directory.
    let fs_fail_parent = FaultFs::new(
        crash.clone(),
        6,
        vec![Rule::once(
            Op::SyncDir,
            PathMatch::Exact(root.to_path_buf()),
            Action::SyncFailure,
        )],
    )
    .expect("faultfs");
    assert!(open_collect(
        fs_fail_parent,
        &wal_dir,
        cfg_small(),
        SharedWalMode::BackgroundGroupCommit
    )
    .is_err());

    let restarted = crash.process_restart();
    // Inject SyncData failure on first group so frame 1 stays only in page cache, then restart process and ack frame 2.
    let fs_fail_sync = FaultFs::new(
        restarted.clone(),
        7,
        vec![Rule::once(
            Op::SyncData,
            PathMatch::Prefix(wal_dir.clone()),
            Action::SyncFailure,
        )],
    )
    .expect("faultfs");
    let (w1, _) = open_collect(
        fs_fail_sync,
        &wal_dir,
        cfg_small(),
        SharedWalMode::BackgroundGroupCommit,
    )
    .expect("open w1");
    w1.register_tablet(TabletId(1), Epoch(1), TabletSeq::ZERO)
        .expect("reg");
    assert!(w1
        .append_frame(SharedWalWrite::data(
            TabletId(1),
            Epoch(1),
            TabletSeq(1),
            ScopeId(1),
            WalFrameKind::Samples,
            0,
            1,
            b"cached-unsynced",
        ))
        .is_err());
    drop(w1);

    let restarted2 = restarted.process_restart();
    let (w2, replayed_cached) = open_collect(
        restarted2.clone(),
        &wal_dir,
        cfg_small(),
        SharedWalMode::BackgroundGroupCommit,
    )
    .expect("open w2");
    assert_eq!(replayed_cached.len(), 1);
    w2.append_frame(SharedWalWrite::data(
        TabletId(1),
        Epoch(1),
        TabletSeq(2),
        ScopeId(1),
        WalFrameKind::Samples,
        0,
        1,
        b"acked-after-restart",
    ))
    .expect("append seq 2");
    let power_loss = restarted2.crash_image();
    drop(w2);

    let (_w3, final_frames) = open_collect(
        power_loss.recover(),
        &wal_dir,
        cfg_small(),
        SharedWalMode::ManualStep,
    )
    .expect("recover power loss");
    assert_eq!(final_frames.len(), 2);
}

#[test]
fn crashfs_enumerated_crash_images_preserve_all_acked_multi_tablet_batches() {
    let crash = CrashFs::new();
    let root = Path::new("/db");
    ensure_dir_durable(&crash, root).expect("ensure root");
    let dir = root.join("wal");
    let cfg = SharedWalConfig {
        segment_bytes: 320,
        ..cfg_small()
    };

    let (wal, _) = open_collect(
        crash.clone(),
        &dir,
        cfg.clone(),
        SharedWalMode::BackgroundGroupCommit,
    )
    .expect("open");
    for t in 1..=4u64 {
        wal.register_tablet(TabletId(t), Epoch(1), TabletSeq::ZERO)
            .expect("reg");
    }

    crash.start_recording(128).expect("start_recording");
    let mut acked_batches_at: Vec<usize> = Vec::new();
    let mut reclaim_step = usize::MAX;

    for seq in 1..=5u64 {
        let payloads: Vec<Vec<u8>> = (1..=4u64)
            .map(|t| vec![(t as u8) * 10 + seq as u8; 16])
            .collect();
        let writes: Vec<SharedWalWrite<'_>> = (1..=4u64)
            .zip(payloads.iter())
            .map(|(t, p)| {
                SharedWalWrite::data(
                    TabletId(t),
                    Epoch(1),
                    TabletSeq(seq),
                    ScopeId(1),
                    WalFrameKind::Samples,
                    0,
                    1,
                    p,
                )
            })
            .collect();
        wal.submit_atomic_batch(&writes).expect("submit batch");
        acked_batches_at.push(crash.steps().len());

        if seq == 3 {
            for t in 1..=4u64 {
                wal.advance_tablet_checkpoint_cut(TabletId(t), TabletSeq(2))
                    .expect("cut");
            }
            reclaim_step = crash.steps().len();
            let reclaimed = wal.reclaim_segments().expect("reclaim");
            assert!(
                !reclaimed.is_empty(),
                "expected at least one segment reclaimed"
            );
        }
    }
    wal.close().expect("close");

    let steps = crash.steps();
    assert!(steps.len() < 128);
    let mut total_images = 0usize;

    for (step_idx, step) in steps.iter().enumerate() {
        let acked_seq = acked_batches_at.iter().filter(|&&s| s <= step_idx).count() as u64;
        let cut_seq = if step_idx >= reclaim_step { 2u64 } else { 0u64 };
        for image in step.crash_images(4096).expect("crash_images") {
            total_images += 1;
            let (reopened, got) = open_collect(
                image.recover(),
                &dir,
                cfg.clone(),
                SharedWalMode::ManualStep,
            )
            .unwrap_or_else(|e| panic!("step {step_idx} failed recovery: {e}"));
            let states = reopened.all_tablet_durable_states().expect("states");
            if acked_seq > cut_seq {
                for t in 1..=4u64 {
                    let st = states
                        .get(&TabletId(t))
                        .unwrap_or_else(|| panic!("step {step_idx}: missing tablet {t}"));
                    assert!(
                        st.durable_seq.0 >= acked_seq,
                        "step {step_idx}: tablet {t} durable_seq {} < acked {acked_seq}",
                        st.durable_seq.0
                    );
                }
            }
            // Verify every recovered frame payload matches its header coordinates.
            for item in &got {
                let t = item.header.tablet_id.0;
                let s = item.header.tablet_seq.0;
                assert_eq!(item.payload, vec![(t as u8) * 10 + s as u8; 16]);
            }
        }
    }
    assert!(
        total_images > 100,
        "expected >100 enumerated crash images, got {total_images}"
    );
}

#[test]
fn fence_and_watermark_persist_across_crash_and_block_stale_epochs() {
    let crash = CrashFs::new();
    let root = Path::new("/fence_node");
    ensure_dir_durable(&crash, root).expect("ensure root");
    let dir = root.join("wal");

    let (wal, _) = open_collect(
        crash.clone(),
        &dir,
        cfg_small(),
        SharedWalMode::BackgroundGroupCommit,
    )
    .expect("open");
    wal.register_tablet(TabletId(1), Epoch(1), TabletSeq::ZERO)
        .expect("reg t1");
    wal.register_tablet(TabletId(2), Epoch(1), TabletSeq::ZERO)
        .expect("reg t2");

    for seq in 1..=3u64 {
        wal.append_frame(SharedWalWrite::data(
            TabletId(1),
            Epoch(1),
            TabletSeq(seq),
            ScopeId(2),
            WalFrameKind::Samples,
            0,
            1,
            b"e1-data",
        ))
        .expect("e1 write");
    }

    // Watermark frame with seq=0 and seq=3 should persist without changing durable_seq=3.
    wal.append_frame(SharedWalWrite::watermark(
        TabletId(1),
        Epoch(1),
        TabletSeq::ZERO,
        b"wm0",
    ))
    .expect("wm0");
    let wm_receipt = wal
        .append_frame(SharedWalWrite::watermark(
            TabletId(1),
            Epoch(1),
            TabletSeq(3),
            b"wm3",
        ))
        .expect("wm3");
    assert_eq!(wm_receipt.durable_seq, TabletSeq(3));

    // Durable Fence to Epoch(4) (tablet_seq == 0) immediately blocks Epoch(1..=3).
    let fenced = wal.fence_tablet(TabletId(1), Epoch(4)).expect("fence");
    assert_eq!(fenced, Epoch(4));
    assert!(wal
        .append_frame(SharedWalWrite::data(
            TabletId(1),
            Epoch(3),
            TabletSeq(4),
            ScopeId(2),
            WalFrameKind::Samples,
            0,
            1,
            b"stale",
        ))
        .is_err());

    let image = crash.crash_image();
    drop(wal);

    // Recover from cold power-loss image and verify Epoch(1..=3) remain blocked!
    let (reopened, got) = open_collect(
        image.recover(),
        &dir,
        cfg_small(),
        SharedWalMode::BackgroundGroupCommit,
    )
    .expect("recover");
    assert_eq!(got.len(), 6);
    assert_eq!(
        reopened.tablet_durable_state(TabletId(1)).expect("st"),
        Some(TabletDurableState {
            fenced_epoch: Epoch(4),
            durable_seq: TabletSeq(3),
        })
    );
    reopened
        .register_tablet(TabletId(2), Epoch(1), TabletSeq::ZERO)
        .expect("reg t2 after crash");

    let node_outcomes = reopened
        .submit_node_batch(&[
            SharedWalWrite::data(
                TabletId(1),
                Epoch(2),
                TabletSeq(4),
                ScopeId(2),
                WalFrameKind::Samples,
                0,
                1,
                b"stale-after-crash",
            ),
            SharedWalWrite::data(
                TabletId(2),
                Epoch(1),
                TabletSeq(1),
                ScopeId(2),
                WalFrameKind::Samples,
                0,
                1,
                b"t2-fresh",
            ),
        ])
        .expect("submit_node_batch");
    assert_eq!(
        node_outcomes[0],
        Err(ContractError::StaleEpoch {
            tablet_id: TabletId(1),
            request_epoch: Epoch(2),
            fenced_epoch: Epoch(4),
        })
    );
    assert!(node_outcomes[1].is_ok());

    // Epoch(4) contiguous seq=4 succeeds.
    let ok = reopened
        .append_frame(SharedWalWrite::data(
            TabletId(1),
            Epoch(4),
            TabletSeq(4),
            ScopeId(2),
            WalFrameKind::Samples,
            0,
            1,
            b"e4-valid",
        ))
        .expect("e4 write");
    assert_eq!(ok.durable_seq, TabletSeq(4));
}

#[test]
fn per_tablet_checkpoint_cut_reclamation_and_unregister_unblocks_slow_tablet() {
    let td = tempfile::tempdir().expect("tempdir");
    let dir = td.path().join("wal");
    let cfg = SharedWalConfig {
        segment_bytes: 1 << 20,
        ..cfg_small()
    };
    let (wal, _) = open_collect(
        RealFs::default(),
        &dir,
        cfg.clone(),
        SharedWalMode::BackgroundGroupCommit,
    )
    .expect("open");

    for t in 1..=16u64 {
        wal.register_tablet(TabletId(t), Epoch(1), TabletSeq::ZERO)
            .expect("reg");
    }

    // Segment 0: only fast tablets 1..=15 write seq 1..=2, then rotate.
    for seq in 1..=2u64 {
        let writes: Vec<SharedWalWrite<'_>> = (1..=15u64)
            .map(|t| {
                SharedWalWrite::data(
                    TabletId(t),
                    Epoch(1),
                    TabletSeq(seq),
                    ScopeId(1),
                    WalFrameKind::Samples,
                    0,
                    1,
                    b"fast-seg0",
                )
            })
            .collect();
        wal.submit_atomic_batch(&writes).expect("seg0 writes");
    }
    wal.rotate_active_segment().expect("rotate seg0");

    // Segment 1: slow TabletId(16) writes seq 1, and fast tablets 1..=15 write seq 3, then rotate.
    let mut seg1_writes: Vec<SharedWalWrite<'_>> = (1..=15u64)
        .map(|t| {
            SharedWalWrite::data(
                TabletId(t),
                Epoch(1),
                TabletSeq(3),
                ScopeId(1),
                WalFrameKind::Samples,
                0,
                1,
                b"fast-seg1",
            )
        })
        .collect();
    seg1_writes.push(SharedWalWrite::data(
        TabletId(16),
        Epoch(1),
        TabletSeq(1),
        ScopeId(1),
        WalFrameKind::Samples,
        0,
        1,
        b"slow-t16",
    ));
    wal.submit_atomic_batch(&seg1_writes).expect("seg1 writes");
    wal.rotate_active_segment().expect("rotate seg1");

    // Active Segment 2: fast tablets 1..=15 write seq 4.
    let seg2_writes: Vec<SharedWalWrite<'_>> = (1..=15u64)
        .map(|t| {
            SharedWalWrite::data(
                TabletId(t),
                Epoch(1),
                TabletSeq(4),
                ScopeId(1),
                WalFrameKind::Samples,
                0,
                1,
                b"fast-seg2-active",
            )
        })
        .collect();
    wal.submit_atomic_batch(&seg2_writes).expect("seg2 writes");
    assert_eq!(wal.segment_count(), 3);

    // Advance checkpoint_cut_seq = 4 for fast tablets 1..=15, leaving slow TabletId(16) at cut = 0.
    for t in 1..=15u64 {
        wal.advance_tablet_checkpoint_cut(TabletId(t), TabletSeq(4))
            .expect("cut fast");
    }

    // Segment 0 (untouched by Tablet 16) is reclaimed, while Segment 1 (touched by Tablet 16) is blocked!
    let r1 = wal.reclaim_segments().expect("reclaim 1");
    assert_eq!(r1, vec![0]);
    assert_eq!(wal.segment_count(), 2);

    // Migrate out / delete slow TabletId(16) -> unregister_tablet immediately unblocks Segment 1,
    // while Active Segment 2 is NEVER reclaimed even though all cuts cover seq 4!
    assert!(wal.unregister_tablet(TabletId(16)).expect("unregister t16"));
    let r2 = wal.reclaim_segments().expect("reclaim 2");
    assert_eq!(r2, vec![1]);
    assert_eq!(wal.segment_count(), 1);
    assert_eq!(segment_files(&dir), vec![dir.join(seg_name(2))]);

    wal.close().expect("close");
    drop(wal);

    // Reopen with baselines for remaining tablets 1..=15 at durable_seq=3 (before Segment 2).
    let baselines: Vec<TabletWalBaseline> = (1..=15u64)
        .map(|t| TabletWalBaseline {
            tablet_id: TabletId(t),
            fenced_epoch: Epoch(1),
            durable_seq: TabletSeq(3),
            checkpoint_cut_seq: TabletSeq(3),
        })
        .collect();
    let mut replayed = 0usize;
    let reopened = SharedWal::open_with_baselines(
        RealFs::default(),
        &dir,
        cfg,
        SharedWalMode::ManualStep,
        &baselines,
        |_| {
            replayed += 1;
            Ok(())
        },
    )
    .expect("reopen after GC");
    assert_eq!(replayed, 15);
    for t in 1..=15u64 {
        assert_eq!(
            reopened
                .tablet_durable_state(TabletId(t))
                .expect("st")
                .expect("present")
                .durable_seq,
            TabletSeq(4)
        );
    }
}

#[test]
fn manual_step_mode_deterministic_threadless_execution() {
    let crash = CrashFs::new();
    let root = Path::new("/sim");
    ensure_dir_durable(&crash, root).expect("ensure root");
    let dir = root.join("wal");

    let (wal, _) = open_collect(crash.clone(), &dir, cfg_small(), SharedWalMode::ManualStep)
        .expect("open manual");
    for t in 1..=4u64 {
        wal.register_tablet(TabletId(t), Epoch(1), TabletSeq::ZERO)
            .expect("reg");
    }

    // Blocking convenience APIs reject misuse in ManualStep mode instead of hanging.
    assert!(wal
        .append_frame(SharedWalWrite::fence(TabletId(1), Epoch(2)))
        .is_err());

    let enqueued = wal
        .enqueue_node_batch(&[
            SharedWalWrite::data(
                TabletId(1),
                Epoch(1),
                TabletSeq(1),
                ScopeId(2),
                WalFrameKind::Samples,
                0,
                2,
                b"sim-t1-s1",
            ),
            SharedWalWrite::data(
                TabletId(2),
                Epoch(1),
                TabletSeq(1),
                ScopeId(2),
                WalFrameKind::SamplesWithDefs,
                hourwing_tablet_contract::WAL_FLAG_HAS_INLINE_SERIES_DEFS,
                1,
                b"sim-t2-s1",
            ),
        ])
        .expect("enqueue_node_batch");
    let max_fseq = enqueued.max_frame_seq.expect("max_fseq");

    // Before step_flush_group(): durable watermarks have NOT advanced!
    assert_eq!(wal.durable_snapshot().durable_frame_seq, 0);
    assert_eq!(
        wal.tablet_durable_state(TabletId(1))
            .expect("st")
            .expect("t1")
            .durable_seq,
        TabletSeq::ZERO
    );
    assert!(wal.wait_durable(max_fseq).is_err());

    // Step group commit once synchronously!
    let stats = wal.step_flush_group().expect("step_flush_group");
    assert_eq!(
        stats,
        SimGroupCommitStats {
            flushed_frames: 2,
            touched_tablets: 2,
            sync_ops: 1,
        }
    );
    assert_eq!(
        wal.step_flush_group().expect("empty step"),
        SimGroupCommitStats {
            flushed_frames: 0,
            touched_tablets: 0,
            sync_ops: 0,
        }
    );

    wal.wait_durable(max_fseq).expect("durable after step");
    let resolved = wal.resolve_enqueued_batch(enqueued).expect("resolve");
    assert_eq!(resolved.len(), 2);
    assert_eq!(resolved[0].as_ref().expect("r0").durable_seq, TabletSeq(1));
    assert_eq!(resolved[1].as_ref().expect("r1").durable_seq, TabletSeq(1));

    // Enqueue one more unstepped frame, then simulate sudden crash (Drop in ManualStep does NOT flush!).
    wal.enqueue_frame(SharedWalWrite::data(
        TabletId(3),
        Epoch(1),
        TabletSeq(1),
        ScopeId(2),
        WalFrameKind::Samples,
        0,
        1,
        b"unstepped-lost-on-crash",
    ))
    .expect("enqueue unstepped");
    let crashed = crash.crash_image();
    drop(wal);

    let (reopened, got) = open_collect(
        crashed.recover(),
        &dir,
        cfg_small(),
        SharedWalMode::ManualStep,
    )
    .expect("recover sim");
    assert_eq!(got.len(), 2);
    assert!(reopened
        .tablet_durable_state(TabletId(3))
        .expect("st")
        .is_none());
}

#[test]
fn s1_open_with_baselines_handles_retained_pre_cut_old_epoch_frames_and_rejects_gaps() {
    let td = tempfile::tempdir().expect("tempdir");
    let dir = td.path().join("wal_s1");
    let cfg = SharedWalConfig {
        segment_bytes: 1 << 20,
        ..cfg_small()
    };

    // Subcase A: Slow TabletId(2) holds Segment 0 containing TabletId(1)'s pre-checkpoint frames
    // (Epoch(1), seq=1..=2) and Fence(Epoch(2)); TabletId(1) checkpoints at cut=2, writes (Epoch(2), seq=3),
    // promotes to Epoch(3) in Manifest, and writes (Epoch(3), seq=4) + Fence(Epoch(4)) in Segment 1.
    let (wal, _) = open_collect(
        RealFs::default(),
        &dir,
        cfg.clone(),
        SharedWalMode::BackgroundGroupCommit,
    )
    .expect("open");
    wal.register_tablet(TabletId(1), Epoch(1), TabletSeq::ZERO)
        .expect("reg t1");
    wal.register_tablet(TabletId(2), Epoch(1), TabletSeq::ZERO)
        .expect("reg t2");

    for seq in 1..=2u64 {
        wal.append_frame(SharedWalWrite::data(
            TabletId(1),
            Epoch(1),
            TabletSeq(seq),
            ScopeId(1),
            WalFrameKind::Samples,
            0,
            1,
            &make_payload(1, seq),
        ))
        .expect("t1 seg0");
    }
    wal.fence_tablet(TabletId(1), Epoch(2)).expect("t1 fence2");
    wal.append_frame(SharedWalWrite::data(
        TabletId(2),
        Epoch(1),
        TabletSeq(1),
        ScopeId(1),
        WalFrameKind::Samples,
        0,
        1,
        &make_payload(2, 1),
    ))
    .expect("t2 seg0");
    wal.rotate_active_segment().expect("rotate seg0");

    wal.append_frame(SharedWalWrite::data(
        TabletId(1),
        Epoch(2),
        TabletSeq(3),
        ScopeId(1),
        WalFrameKind::Samples,
        0,
        1,
        &make_payload(1, 3),
    ))
    .expect("t1 seq3 e2");
    wal.append_frame(SharedWalWrite::data(
        TabletId(1),
        Epoch(3),
        TabletSeq(4),
        ScopeId(1),
        WalFrameKind::Samples,
        0,
        1,
        &make_payload(1, 4),
    ))
    .expect("t1 seq4 e3");
    wal.fence_tablet(TabletId(1), Epoch(4)).expect("t1 fence4");

    // TabletId(1) checkpoints cut=2 and persists Epoch(3) in Manifest, while slow TabletId(2) stays at cut=0.
    wal.advance_tablet_manifest_state(TabletId(1), TabletSeq(2), Epoch(3))
        .expect("advance t1 manifest");
    assert!(
        wal.reclaim_segments().expect("reclaim").is_empty(),
        "slow TabletId(2) at cut=0 must retain Segment 0"
    );
    wal.close().expect("close");
    drop(wal);

    let baselines = [
        TabletWalBaseline {
            tablet_id: TabletId(1),
            fenced_epoch: Epoch(3),
            durable_seq: TabletSeq(2),
            checkpoint_cut_seq: TabletSeq(2),
        },
        TabletWalBaseline {
            tablet_id: TabletId(2),
            fenced_epoch: Epoch(1),
            durable_seq: TabletSeq::ZERO,
            checkpoint_cut_seq: TabletSeq::ZERO,
        },
    ];

    let mut replayed_coords: Vec<(TabletId, WalFrameKind, Epoch, TabletSeq)> = Vec::new();
    let reopened = SharedWal::open_with_baselines(
        RealFs::default(),
        &dir,
        cfg.clone(),
        SharedWalMode::BackgroundGroupCommit,
        &baselines,
        |f| {
            replayed_coords.push((
                f.header.tablet_id,
                f.header.kind,
                f.header.epoch,
                f.header.tablet_seq,
            ));
            Ok(())
        },
    )
    .expect("open_with_baselines must accept retained pre-cut & pre-epoch frames");

    // Pre-cut (seq 1, 2) and pre-Manifest Fence(Epoch(2)) on TabletId(1) MUST be filtered out!
    assert_eq!(
        replayed_coords,
        vec![
            (TabletId(2), WalFrameKind::Samples, Epoch(1), TabletSeq(1)),
            (TabletId(1), WalFrameKind::Samples, Epoch(2), TabletSeq(3)),
            (TabletId(1), WalFrameKind::Samples, Epoch(3), TabletSeq(4)),
            (TabletId(1), WalFrameKind::Fence, Epoch(4), TabletSeq::ZERO),
        ]
    );
    assert_eq!(
        reopened.tablet_durable_state(TabletId(1)).expect("st t1"),
        Some(TabletDurableState {
            fenced_epoch: Epoch(4),
            durable_seq: TabletSeq(4),
        })
    );
    assert_eq!(
        reopened
            .tablet_manifest_fenced_epoch(TabletId(1))
            .expect("mf t1"),
        Some(Epoch(3))
    );
    assert_eq!(
        reopened.tablet_durable_state(TabletId(2)).expect("st t2"),
        Some(TabletDurableState {
            fenced_epoch: Epoch(1),
            durable_seq: TabletSeq(1),
        })
    );
    reopened.close().expect("close reopened");
    drop(reopened);

    // Subcase B: TabletId(1) has zero frames > cut=4, while Manifest promoted TabletId(1) to Epoch(6).
    // Reopening must replay 0 frames for TabletId(1) AND preserve Epoch(6) (not regress to WAL's Epoch(4))!
    let baselines_promoted = [
        TabletWalBaseline {
            tablet_id: TabletId(1),
            fenced_epoch: Epoch(6),
            durable_seq: TabletSeq(4),
            checkpoint_cut_seq: TabletSeq(4),
        },
        TabletWalBaseline {
            tablet_id: TabletId(2),
            fenced_epoch: Epoch(1),
            durable_seq: TabletSeq(1),
            checkpoint_cut_seq: TabletSeq::ZERO,
        },
    ];
    let mut t1_replayed = 0usize;
    let reopened_b = SharedWal::open_with_baselines(
        RealFs::default(),
        &dir,
        cfg.clone(),
        SharedWalMode::BackgroundGroupCommit,
        &baselines_promoted,
        |f| {
            if f.header.tablet_id == TabletId(1) {
                t1_replayed += 1;
            }
            Ok(())
        },
    )
    .expect("open_with_baselines with higher Manifest epoch");
    assert_eq!(t1_replayed, 0);
    assert_eq!(
        reopened_b.tablet_durable_state(TabletId(1)).expect("st t1"),
        Some(TabletDurableState {
            fenced_epoch: Epoch(6),
            durable_seq: TabletSeq(4),
        })
    );
    assert!(matches!(
        reopened_b
            .submit_node_batch(&[SharedWalWrite::data(
                TabletId(1),
                Epoch(5),
                TabletSeq(5),
                ScopeId(1),
                WalFrameKind::Samples,
                0,
                1,
                b"stale-e5",
            )])
            .expect("batch")[0],
        Err(ContractError::StaleEpoch {
            fenced_epoch: Epoch(6),
            ..
        })
    ));

    // Reclaim Segment 0 & Segment 1 cleanly once both tablets advance their Manifest state,
    // leaving only post-reclaim Segment 3+ starting at TabletId(1) seq=5.
    reopened_b
        .append_frame(SharedWalWrite::data(
            TabletId(1),
            Epoch(6),
            TabletSeq(5),
            ScopeId(1),
            WalFrameKind::Samples,
            0,
            1,
            &make_payload(1, 5),
        ))
        .expect("t1 seq5");
    reopened_b
        .advance_tablet_manifest_state(TabletId(1), TabletSeq(4), Epoch(6))
        .expect("t1 m");
    reopened_b
        .advance_tablet_manifest_state(TabletId(2), TabletSeq(1), Epoch(1))
        .expect("t2 m");
    let reclaimed = reopened_b.reclaim_segments().expect("reclaim old segs");
    assert!(!reclaimed.is_empty());
    reopened_b.close().expect("close b");
    drop(reopened_b);

    // Subcase C (Negative): WAL now begins at TabletId(1) seq=5; passing baseline cut=3 (missing seq=4!)
    // MUST fail with Error::Corrupt without invoking `apply` for TabletId(1)!
    let gapped_baselines = [TabletWalBaseline {
        tablet_id: TabletId(1),
        fenced_epoch: Epoch(6),
        durable_seq: TabletSeq(3),
        checkpoint_cut_seq: TabletSeq(3),
    }];
    let mut applied_on_gap = 0usize;
    let gap_res = SharedWal::open_with_baselines(
        RealFs::default(),
        &dir,
        cfg.clone(),
        SharedWalMode::ManualStep,
        &gapped_baselines,
        |_| {
            applied_on_gap += 1;
            Ok(())
        },
    );
    assert!(
        matches!(gap_res, Err(Error::Corrupt(_))),
        "expected Error::Corrupt on checkpoint_cut_seq gap, got: {}",
        gap_res.err().map_or_else(|| "Ok".into(), |e| e.to_string())
    );
    assert_eq!(applied_on_gap, 0);

    // Subcase D (Negative): baseline claims durable_seq=8 > surviving WAL tail seq=5 -> Error::Corrupt!
    let truncated_baselines = [TabletWalBaseline {
        tablet_id: TabletId(1),
        fenced_epoch: Epoch(6),
        durable_seq: TabletSeq(8),
        checkpoint_cut_seq: TabletSeq(4),
    }];
    let trunc_res = SharedWal::open_with_baselines(
        RealFs::default(),
        &dir,
        cfg,
        SharedWalMode::ManualStep,
        &truncated_baselines,
        |_| Ok(()),
    );
    assert!(matches!(trunc_res, Err(Error::Corrupt(_))));
}

#[test]
fn s2_fence_frame_blocks_segment_reclamation_until_manifest_fenced_epoch_persisted() {
    let crash = CrashFs::new();
    let root = Path::new("/s2_node");
    ensure_dir_durable(&crash, root).expect("ensure root");
    let dir = root.join("wal");
    let cfg = SharedWalConfig {
        segment_bytes: 1 << 20,
        ..cfg_small()
    };

    let (wal, _) = open_collect(
        crash.clone(),
        &dir,
        cfg.clone(),
        SharedWalMode::BackgroundGroupCommit,
    )
    .expect("open");
    wal.register_tablet(TabletId(1), Epoch(1), TabletSeq::ZERO)
        .expect("reg t1");
    wal.register_tablet(TabletId(2), Epoch(1), TabletSeq::ZERO)
        .expect("reg t2");

    // Segment 0: TabletId(1) writes data seq=1; TabletId(2) ONLY writes Fence(Epoch(5), tablet_seq=0)!
    wal.append_frame(SharedWalWrite::data(
        TabletId(1),
        Epoch(1),
        TabletSeq(1),
        ScopeId(1),
        WalFrameKind::Samples,
        0,
        1,
        b"t1-seg0-s1",
    ))
    .expect("t1 s1");
    assert_eq!(
        wal.fence_tablet(TabletId(2), Epoch(5)).expect("fence t2"),
        Epoch(5)
    );
    wal.rotate_active_segment().expect("rotate seg0");
    assert_eq!(wal.segment_count(), 2);
    assert_eq!(
        wal.closed_segments()[0]
            .per_tablet_max_epoch
            .get(&TabletId(2))
            .copied(),
        Some(Epoch(5))
    );

    // TabletId(1) checkpoints cut=1; even calling advance_tablet_checkpoint_cut(TabletId(2), 0)
    // MUST NOT advance TabletId(2)'s manifest_fenced_epoch beyond Epoch(1)!
    wal.advance_tablet_checkpoint_cut(TabletId(1), TabletSeq(1))
        .expect("cut t1");
    wal.advance_tablet_checkpoint_cut(TabletId(2), TabletSeq::ZERO)
        .expect("cut t2");
    assert_eq!(
        wal.tablet_manifest_fenced_epoch(TabletId(2))
            .expect("mf t2"),
        Some(Epoch(1))
    );

    // Segment 0 reclamation MUST be blocked by TabletId(2)'s un-manifested Fence(Epoch(5))!
    assert_eq!(
        wal.reclaim_segments().expect("reclaim blocked"),
        Vec::<u64>::new()
    );
    assert_eq!(wal.segment_count(), 2);

    // Power-loss crash right now (while Manifest still holds Epoch(1) for TabletId(2)):
    // Fence(Epoch(5)) survives in Segment 0 and continues blocking both stale epochs AND reclamation!
    let pre_manifest_crash = crash.crash_image();
    let old_manifest_baselines = [
        TabletWalBaseline {
            tablet_id: TabletId(1),
            fenced_epoch: Epoch(1),
            durable_seq: TabletSeq(1),
            checkpoint_cut_seq: TabletSeq(1),
        },
        TabletWalBaseline {
            tablet_id: TabletId(2),
            fenced_epoch: Epoch(1),
            durable_seq: TabletSeq::ZERO,
            checkpoint_cut_seq: TabletSeq::ZERO,
        },
    ];
    let mut fence_replayed = false;
    let recovered_early = SharedWal::open_with_baselines(
        pre_manifest_crash.recover(),
        &dir,
        cfg.clone(),
        SharedWalMode::BackgroundGroupCommit,
        &old_manifest_baselines,
        |f| {
            if f.header.tablet_id == TabletId(2)
                && f.header.kind == WalFrameKind::Fence
                && f.header.epoch == Epoch(5)
            {
                fence_replayed = true;
            }
            Ok(())
        },
    )
    .expect("recover pre-manifest crash");
    assert!(
        fence_replayed,
        "Fence(Epoch(5)) must be replayed on crash before Manifest update"
    );
    assert_eq!(
        recovered_early
            .tablet_durable_state(TabletId(2))
            .expect("st t2"),
        Some(TabletDurableState {
            fenced_epoch: Epoch(5),
            durable_seq: TabletSeq::ZERO,
        })
    );
    assert_eq!(
        recovered_early.reclaim_segments().expect("still blocked"),
        Vec::<u64>::new(),
        "reopened WAL must still block reclaiming Segment 0 until Manifest persists Epoch(5)"
    );
    drop(recovered_early);

    // Now persist Epoch(5) in Manifest via advance_tablet_manifest_state -> Segment 0 becomes reclaimable!
    assert_eq!(
        wal.advance_tablet_manifest_state(TabletId(2), TabletSeq::ZERO, Epoch(5))
            .expect("advance t2 manifest"),
        (TabletSeq::ZERO, Epoch(5))
    );
    assert_eq!(wal.reclaim_segments().expect("reclaim unblocked"), vec![0]);
    assert_eq!(wal.segment_count(), 1);

    // Power-loss crash after Segment 0 is unlinked: reopening with updated Manifest Epoch(5)
    // preserves TabletId(2)'s Epoch(5) fence with zero regression!
    let post_manifest_crash = crash.crash_image();
    drop(wal);

    let updated_manifest_baselines = [
        TabletWalBaseline {
            tablet_id: TabletId(1),
            fenced_epoch: Epoch(1),
            durable_seq: TabletSeq(1),
            checkpoint_cut_seq: TabletSeq(1),
        },
        TabletWalBaseline {
            tablet_id: TabletId(2),
            fenced_epoch: Epoch(5),
            durable_seq: TabletSeq::ZERO,
            checkpoint_cut_seq: TabletSeq::ZERO,
        },
    ];
    let recovered_after_gc = SharedWal::open_with_baselines(
        post_manifest_crash.recover(),
        &dir,
        cfg.clone(),
        SharedWalMode::BackgroundGroupCommit,
        &updated_manifest_baselines,
        |_| Ok(()),
    )
    .expect("recover post-GC crash");
    assert_eq!(
        recovered_after_gc
            .tablet_durable_state(TabletId(2))
            .expect("st t2"),
        Some(TabletDurableState {
            fenced_epoch: Epoch(5),
            durable_seq: TabletSeq::ZERO,
        })
    );
    assert!(matches!(
        recovered_after_gc
            .submit_node_batch(&[SharedWalWrite::data(
                TabletId(2),
                Epoch(4),
                TabletSeq(1),
                ScopeId(1),
                WalFrameKind::Samples,
                0,
                1,
                b"stale-e4",
            )])
            .expect("batch")[0],
        Err(ContractError::StaleEpoch {
            fenced_epoch: Epoch(5),
            ..
        })
    ));
    assert_eq!(
        recovered_after_gc
            .append_frame(SharedWalWrite::data(
                TabletId(2),
                Epoch(5),
                TabletSeq(1),
                ScopeId(1),
                WalFrameKind::Samples,
                0,
                1,
                b"valid-e5",
            ))
            .expect("valid e5")
            .durable_seq,
        TabletSeq(1)
    );
    drop(recovered_after_gc);

    // Also verify on RealFs that unregister_tablet releases an un-manifested Fence hold for a deleted/migrated tablet.
    let td_real = tempfile::tempdir().expect("tempdir");
    let real_dir = td_real.path().join("wal_real_s2");
    let (rwal, _) = open_collect(
        RealFs::default(),
        &real_dir,
        cfg,
        SharedWalMode::BackgroundGroupCommit,
    )
    .expect("open real");
    rwal.register_tablet(TabletId(1), Epoch(1), TabletSeq::ZERO)
        .expect("reg 1");
    rwal.register_tablet(TabletId(2), Epoch(1), TabletSeq::ZERO)
        .expect("reg 2");
    rwal.fence_tablet(TabletId(2), Epoch(7)).expect("fence 7");
    rwal.rotate_active_segment().expect("rotate");
    assert!(rwal.reclaim_segments().expect("blocked").is_empty());
    assert!(rwal.unregister_tablet(TabletId(2)).expect("unreg 2"));
    assert_eq!(
        rwal.reclaim_segments().expect("reclaimed after unreg"),
        vec![0]
    );
}
