// SPDX-License-Identifier: Apache-2.0
use hourwing_faultfs::{protocol::*, *};
use std::{
    io,
    path::{Path, PathBuf},
    time::{Duration, Instant},
};
#[path = "../examples/support/demo.rs"]
mod demo;
fn p(s: &str) -> &Path {
    Path::new(s)
}
fn durable(fs: &impl Fs, path: &str, bytes: &[u8]) {
    let temp = format!("{path}.tmp");
    atomic_replace(fs, p(&temp), p(path), bytes).unwrap();
}
fn read(fs: &impl Fs, path: &str) -> Vec<u8> {
    let f = fs.open(p(path), Open::READ).unwrap();
    let mut bytes = vec![0; f.metadata().unwrap().len as usize];
    read_exact_at(&f, &mut bytes, 0).unwrap();
    bytes
}
fn code<T>(r: io::Result<T>, expected: i32) {
    assert_eq!(r.err().unwrap().raw_os_error(), Some(expected));
}
fn injected(fs: CrashFs, op: Op, path: &str, action: Action) -> FaultFs<CrashFs> {
    FaultFs::new(
        fs,
        7,
        vec![Rule::once(op, PathMatch::Exact(path.into()), action)],
    )
    .unwrap()
}

#[test]
fn data_and_namespace_require_separate_barriers() {
    let fs = CrashFs::new();
    let f = fs.open(p("/a"), Open::NEW).unwrap();
    write_all_at(&f, b"ack", 0).unwrap();
    f.sync_data().unwrap();
    assert!(fs.crash_image().files().is_empty());
    fs.sync_dir(p("/")).unwrap();
    assert_eq!(read(&fs.crash_image().recover(), "/a"), b"ack");
    write_all_at(&f, b"BAD", 0).unwrap();
    fs.sync_dir(p("/")).unwrap();
    assert_eq!(read(&fs.crash_image().recover(), "/a"), b"ack");
    f.sync_all().unwrap();
    assert_eq!(read(&fs.crash_image().recover(), "/a"), b"BAD");
}

/// Generated operation traces checked against an independent byte-vector persistence oracle.
#[test]
fn property_unsynced_bytes_and_lengths_never_enter_durable_floor() {
    for seed in 0..256u64 {
        let fs = CrashFs::new();
        durable(&fs, "/a", b"baseline");
        let f = fs.open(p("/a"), Open::RW).unwrap();
        let append = fs
            .open(
                p("/a"),
                Open {
                    append: true,
                    ..Open::READ
                },
            )
            .unwrap();
        let mut live = b"baseline".to_vec();
        let mut synced = live.clone();
        let mut rng = seed + 1;
        for step in 0..48 {
            rng = rng
                .wrapping_mul(6364136223846793005)
                .wrapping_add(1442695040888963407);
            let at = ((rng >> 32) % 32) as usize;
            let value = (rng >> 16) as u8;
            match rng % 7 {
                0 | 1 => {
                    f.write_at(&[value; 3], at as u64).unwrap();
                    live.resize(live.len().max(at + 3), 0);
                    live[at..at + 3].fill(value);
                }
                2 => {
                    f.set_len(at as u64).unwrap();
                    live.resize(at, 0);
                }
                3 => {
                    f.fallocate(at as u64, 2).unwrap();
                    live.resize(live.len().max(at + 2), 0);
                }
                4 => {
                    append.append(&[value]).unwrap();
                    live.push(value);
                }
                5 => {
                    if step % 2 == 0 {
                        f.sync_data().unwrap();
                    } else {
                        f.sync_all().unwrap();
                    }
                    synced = live.clone();
                }
                _ => fs.sync_dir(p("/")).unwrap(),
            }
            assert_eq!(read(&fs, "/a"), live, "live seed={seed},step={step}");
            assert_eq!(
                fs.crash_image().files()[p("/a")],
                synced,
                "durable seed={seed},step={step}"
            );
        }
    }
}

#[test]
fn property_namespace_images_do_not_promote_dirty_file_bytes() {
    for n in 1..=64 {
        let fs = CrashFs::new();
        let f = fs.open(p("/a"), Open::NEW).unwrap();
        f.write_at(&vec![n as u8; n], 0).unwrap();
        for image in fs.checkpoint().namespace_images(8).unwrap() {
            assert!(image.files().values().all(Vec::is_empty));
        }
    }
}

#[test]
fn reviewed_index_cleanup_bug_and_ordering_fix() {
    let broken = demo::index_recovery(false).unwrap();
    let fixed = demo::index_recovery(true).unwrap();
    assert!(broken.invalid > 0);
    assert_eq!(fixed.invalid, 0);
    assert!(broken.images > broken.steps);
    assert!(!broken.witnesses.is_empty());
}

#[test]
fn atomic_replace_preserves_old_or_new_at_every_cut() {
    let fs = CrashFs::new();
    durable(&fs, "/a", b"old");
    fs.start_recording(64).unwrap();
    atomic_replace(&fs, p("/temp"), p("/a"), b"new").unwrap();
    for step in fs.steps() {
        for image in step.crash_images(64).unwrap() {
            let files = image.files();
            assert!(files[p("/a")] == b"old" || files[p("/a")] == b"new");
        }
    }
    assert_eq!(read(&fs.crash_image().recover(), "/a"), b"new");
}

#[test]
fn publish_outputs_then_manifest_then_delete_is_safe_at_every_cut() {
    let fs = CrashFs::new();
    durable(&fs, "/old", b"data");
    durable(&fs, "/MANIFEST", b"old");
    let f = fs.open(p("/new"), Open::NEW).unwrap();
    f.write_at(b"data", 0).unwrap();
    fs.start_recording(64).unwrap();
    publish_manifest_and_delete(
        &fs,
        p("/temp"),
        p("/MANIFEST"),
        b"new",
        &["/new".into()],
        &["/old".into()],
    )
    .unwrap();
    for step in fs.steps() {
        for image in step.crash_images(256).unwrap() {
            let files = image.files();
            let m = &files[p("/MANIFEST")];
            let input = if m == b"old" {
                p("/old")
            } else {
                assert_eq!(m, b"new");
                p("/new")
            };
            assert_eq!(files.get(input).unwrap(), b"data");
        }
    }
}

#[test]
fn initialization_retry_must_sync_parent_even_when_directory_exists() {
    let base = CrashFs::new();
    let fault = injected(base.clone(), Op::SyncDir, "/", Action::SyncFailure);
    code(ensure_dir_durable(&fault, p("/db")), libc::EIO);
    assert!(base.crash_image().recover().metadata(p("/db")).is_err());
    code(fault.mkdir(p("/anything")), libc::EIO);
    let recovery = base.process_restart();
    ensure_dir_durable(&recovery, p("/db")).unwrap();
    assert!(
        recovery
            .crash_image()
            .recover()
            .metadata(p("/db"))
            .unwrap()
            .is_dir
    );
}

#[test]
fn syncing_a_child_does_not_make_its_parent_entry_durable() {
    let fs = CrashFs::new();
    fs.mkdir(p("/db")).unwrap();
    durable(&fs, "/db/a", b"ack");
    assert!(fs.crash_image().files().is_empty());
    fs.sync_dir(p("/")).unwrap();
    assert_eq!(read(&fs.crash_image().recover(), "/db/a"), b"ack");
}

#[test]
fn sync_error_poison_covers_clones_handles_and_all_mutators() {
    for op in [Op::SyncData, Op::SyncAll, Op::SyncDir] {
        let base = CrashFs::new();
        durable(&base, "/a", b"old");
        let fs = injected(
            base.clone(),
            op,
            if op == Op::SyncDir { "/" } else { "/a" },
            Action::SyncFailure,
        );
        let f = fs.open(p("/a"), Open::RW).unwrap();
        let result = match op {
            Op::SyncData => f.sync_data(),
            Op::SyncAll => f.sync_all(),
            _ => fs.sync_dir(p("/")),
        };
        code(result, libc::EIO);
        code(f.sync_data(), libc::EIO);
        code(f.sync_all(), libc::EIO);
        code(fs.sync_dir(p("/")), libc::EIO);
        code(f.write_at(b"BAD", 0), libc::EIO);
        code(f.set_len(0), libc::EIO);
        code(f.fallocate(0, 4), libc::EIO);
        code(fs.clone().open(p("/b"), Open::NEW), libc::EIO);
        code(fs.unlink(p("/a")), libc::EIO);
        code(fs.rename(p("/a"), p("/b")), libc::EIO);
        code(fs.mkdir(p("/b")), libc::EIO);
        assert_eq!(read(&fs, "/a"), b"old");
        assert_eq!(fs.faults().len(), 1);
        assert_eq!(read(&base.crash_image().recover(), "/a"), b"old");
    }
}

#[test]
fn all_publication_barrier_failures_prevent_input_deletion() {
    for (op, path, nth) in [
        (Op::SyncAll, "/new", 1),
        (Op::SyncDir, "/", 1),
        (Op::SyncAll, "/temp", 1),
        (Op::SyncDir, "/", 2),
    ] {
        let base = CrashFs::new();
        durable(&base, "/old", b"data");
        durable(&base, "/MANIFEST", b"old");
        durable(&base, "/new", b"data");
        let mut rule = Rule::once(op, PathMatch::Exact(path.into()), Action::SyncFailure);
        rule.nth = Some(nth);
        let fs = FaultFs::new(base.clone(), 0, vec![rule]).unwrap();
        code(
            publish_manifest_and_delete(
                &fs,
                p("/temp"),
                p("/MANIFEST"),
                b"new",
                &["/new".into()],
                &["/old".into()],
            ),
            libc::EIO,
        );
        assert_eq!(read(&base, "/old"), b"data");
    }
}

#[test]
fn short_writes_reads_and_zero_progress_are_handled() {
    let fs = injected(CrashFs::new(), Op::WriteAt, "/a", Action::ShortWrite(2));
    let f = fs.open(p("/a"), Open::NEW).unwrap();
    write_all_at(&f, b"abcdef", 0).unwrap();
    assert_eq!(read(&fs, "/a"), b"abcdef");
    let base = CrashFs::new();
    durable(&base, "/a", b"abcdef");
    let fs = injected(base, Op::ReadAt, "/a", Action::ShortRead(2));
    assert_eq!(read(&fs, "/a"), b"abcdef");
    let fs = injected(CrashFs::new(), Op::WriteAt, "/a", Action::ShortWrite(0));
    let f = fs.open(p("/a"), Open::NEW).unwrap();
    assert_eq!(
        write_all_at(&f, b"x", 0).unwrap_err().kind(),
        io::ErrorKind::WriteZero
    );
}

#[test]
fn torn_prefix_is_persistent_without_flushing_unrelated_dirty_bytes() {
    let base = CrashFs::new();
    durable(&base, "/a", b"abcdefgh");
    let fs = injected(base.clone(), Op::WriteAt, "/a", Action::TornWrite(2));
    let f = fs.open(p("/a"), Open::RW).unwrap();
    let other = base.open(p("/a"), Open::RW).unwrap();
    other.write_at(b"DIRT", 4).unwrap();
    code(f.write_at(b"WXYZ", 0), libc::EIO);
    assert_eq!(read(&base.crash_image().recover(), "/a"), b"WXcdefgh");
    assert_eq!(read(&base, "/a"), b"WXcdDIRT");
}

#[test]
fn torn_append_and_short_append() {
    for action in [Action::TornWrite(2), Action::ShortWrite(2)] {
        let base = CrashFs::new();
        durable(&base, "/a", b"old");
        let fs = injected(base.clone(), Op::Append, "/a", action.clone());
        let f = fs
            .open(
                p("/a"),
                Open {
                    append: true,
                    ..Open::READ
                },
            )
            .unwrap();
        match action {
            Action::TornWrite(_) => {
                code(f.append(b"new"), libc::EIO);
                assert_eq!(read(&base.crash_image().recover(), "/a"), b"oldne");
            }
            _ => {
                assert_eq!(f.append(b"new").unwrap(), 2);
                assert_eq!(read(&base.crash_image().recover(), "/a"), b"old");
            }
        }
        code(f.write_at(b"x", 0), libc::EINVAL);
    }
}

#[test]
fn enospc_eio_read_and_entry_errors_propagate() {
    let base = CrashFs::new();
    durable(&base, "/a", b"ack");
    for (op, action, expected) in [
        (Op::ReadAt, Action::Eio, libc::EIO),
        (Op::ReadDirEntry, Action::Eio, libc::EIO),
        (Op::WriteAt, Action::Enospc, libc::ENOSPC),
        (Op::Fallocate, Action::Enospc, libc::ENOSPC),
    ] {
        let fs = injected(base.process_restart(), op, "/a", action);
        let f = fs.open(p("/a"), Open::RW).unwrap();
        match op {
            Op::ReadAt => code(f.read_at(&mut [0; 3], 0), expected),
            Op::ReadDirEntry => code(fs.read_dir(p("/")), expected),
            Op::WriteAt => code(f.write_at(b"BAD", 0), expected),
            _ => code(f.fallocate(0, 8), expected),
        }
        assert_eq!(read(&base.crash_image().recover(), "/a"), b"ack");
    }
}

#[test]
fn seed_path_occurrence_and_rename_target_are_deterministic() {
    fn campaign(seed: u64) -> Vec<u64> {
        let rule = Rule {
            op: Op::WriteAt,
            path: PathMatch::Prefix("/db".into()),
            action: Action::Eio,
            nth: None,
            one_in: 3,
        };
        let base = CrashFs::new();
        ensure_dir_durable(&base, p("/db")).unwrap();
        let fs = FaultFs::new(base, seed, vec![rule]).unwrap();
        let f = fs.open(p("/db/a"), Open::NEW).unwrap();
        let other = fs.open(p("/other"), Open::NEW).unwrap();
        for _ in 0..100 {
            let _ = f.write_at(b"x", 0);
            other.write_at(b"x", 0).unwrap();
        }
        fs.faults().into_iter().map(|r| r.call).collect()
    }
    assert_eq!(campaign(42), campaign(42));
    assert_ne!(campaign(42), campaign(43));
    let base = CrashFs::new();
    durable(&base, "/a", b"a");
    let fs = injected(base, Op::Rename, "/b", Action::Eio);
    code(fs.rename(p("/a"), p("/b")), libc::EIO);
    fs.rename(p("/a"), p("/b")).unwrap();
    assert_eq!(read(&fs, "/b"), b"a");
}

#[test]
fn delay_is_applied_before_the_call() {
    let fs = injected(
        CrashFs::new(),
        Op::Open,
        "/a",
        Action::Delay(Duration::from_millis(2)),
    );
    let start = Instant::now();
    fs.open(p("/a"), Open::NEW).unwrap();
    assert!(start.elapsed() >= Duration::from_millis(2));
    assert_eq!(fs.faults().len(), 1);
}

#[test]
fn open_flags_holes_handles_and_rename_identity() {
    let fs = CrashFs::new();
    let f = fs.open(p("/a"), Open::NEW).unwrap();
    code(fs.open(p("/a"), Open::NEW), libc::EEXIST);
    code(fs.open(p("/b"), Open::default()), libc::EINVAL);
    f.write_at(b"x", 3).unwrap();
    assert_eq!(read(&fs, "/a"), b"\0\0\0x");
    let inode = f.metadata().unwrap().inode;
    fs.rename(p("/a"), p("/b")).unwrap();
    assert_eq!(fs.metadata(p("/b")).unwrap().inode, inode);
    fs.unlink(p("/b")).unwrap();
    assert_eq!(f.read_at(&mut [0; 4], 0).unwrap(), 4);
    f.sync_all().unwrap();
    code(fs.open(p("/b"), Open::READ), libc::ENOENT);
    code(
        f.read_at(&mut [0; 1], u64::MAX)
            .map(|n| {
                assert_eq!(n, 0);
            })
            .and_then(|_| f.write_at(b"x", u64::MAX)),
        libc::EFBIG,
    );
}

#[test]
fn cross_directory_rename_requires_both_directory_syncs() {
    let fs = CrashFs::new();
    ensure_dir_durable(&fs, p("/a")).unwrap();
    ensure_dir_durable(&fs, p("/b")).unwrap();
    durable(&fs, "/a/file", b"data");
    fs.rename(p("/a/file"), p("/b/file")).unwrap();
    assert!(fs.crash_image().files().contains_key(p("/a/file")));
    fs.sync_dir(p("/b")).unwrap();
    fs.sync_dir(p("/a")).unwrap();
    let image = fs.crash_image();
    assert_eq!(read(&image.recover(), "/b/file"), b"data");
    assert!(!image.files().contains_key(p("/a/file")));
}

#[test]
fn complete_namespace_subsets_are_bounded_and_do_not_silently_truncate() {
    let fs = CrashFs::new();
    for name in ["/a", "/b", "/c"] {
        fs.open(p(name), Open::NEW).unwrap();
    }
    assert_eq!(fs.checkpoint().crash_images(8).unwrap().len(), 8);
    code(fs.checkpoint().crash_images(7), libc::E2BIG);
    fs.start_recording(2).unwrap();
    fs.metadata(p("/a")).unwrap();
    code(fs.mkdir(p("/db")), libc::E2BIG);
    code(fs.metadata(p("/db")), libc::E2BIG);
}

#[test]
fn invalid_helper_paths_are_rejected_before_mutation() {
    let fs = CrashFs::new();
    durable(&fs, "/MANIFEST", b"old");
    code(
        stabilize_then_delete(&fs, p("/MANIFEST"), &[PathBuf::from("/MANIFEST")]),
        libc::EINVAL,
    );
    code(
        atomic_replace(&fs, p("/MANIFEST"), p("/MANIFEST"), b"new"),
        libc::EINVAL,
    );
    code(
        publish_manifest_and_delete(
            &fs,
            p("/temp"),
            p("/MANIFEST"),
            b"new",
            &["/out".into()],
            &["/out".into()],
        ),
        libc::EINVAL,
    );
    assert_eq!(read(&fs, "/MANIFEST"), b"old");
    assert_eq!(fs.read_dir(p("/")).unwrap().len(), 1);
}

#[test]
fn invalid_rules_and_paths_are_rejected() {
    assert!(FaultFs::new(
        CrashFs::new(),
        0,
        vec![Rule::once(
            Op::ReadAt,
            PathMatch::Any,
            Action::ShortWrite(1)
        )]
    )
    .is_err());
    code(CrashFs::new().open(p("/a/../b"), Open::NEW), libc::EINVAL);
}

#[test]
fn possible_writeback_is_distinct_from_the_durability_guarantee() {
    let fs = CrashFs::new();
    durable(&fs, "/a", b"old");
    fs.open(p("/a"), Open::RW)
        .unwrap()
        .write_at(b"NEW", 0)
        .unwrap();
    assert_eq!(read(&fs.crash_image().recover(), "/a"), b"old");
    let versions: std::collections::BTreeSet<_> = fs
        .checkpoint()
        .crash_images(8)
        .unwrap()
        .into_iter()
        .map(|i| i.files()[p("/a")].clone())
        .collect();
    assert_eq!(
        versions,
        std::collections::BTreeSet::from([
            b"old".to_vec(),
            b"Nld".to_vec(),
            b"NEd".to_vec(),
            b"NEW".to_vec()
        ])
    );
}

#[test]
fn independent_dirty_writes_enumerate_the_cartesian_product_of_prefixes() {
    let fs = CrashFs::new();
    durable(&fs, "/a", b"aaaa");
    let f = fs.open(p("/a"), Open::RW).unwrap();
    f.write_at(b"XX", 0).unwrap();
    f.write_at(b"YY", 2).unwrap();
    let images = fs.checkpoint().crash_images(9).unwrap();
    assert_eq!(images.len(), 9);
    let versions: std::collections::BTreeSet<_> = images
        .into_iter()
        .map(|i| i.files()[p("/a")].clone())
        .collect();
    assert_eq!(versions.len(), 9);
    assert!(versions.contains(b"aaYY".as_slice()));
    assert!(versions.contains(b"XXaa".as_slice()));
    assert!(versions.contains(b"XXYY".as_slice()));
    code(fs.checkpoint().crash_images(8), libc::E2BIG);
    f.sync_all().unwrap();
    assert_eq!(fs.checkpoint().crash_images(1).unwrap().len(), 1);
}

#[test]
fn forced_torn_prefix_cannot_be_undone_by_older_pending_overwrites() {
    let fs = CrashFs::new();
    durable(&fs, "/a", b"abcdef");
    fs.open(p("/a"), Open::RW)
        .unwrap()
        .write_at(b"BBBB", 0)
        .unwrap();
    let fault = injected(fs.clone(), Op::WriteAt, "/a", Action::TornWrite(2));
    code(
        fault.open(p("/a"), Open::RW).unwrap().write_at(b"XXXX", 0),
        libc::EIO,
    );
    for image in fs.checkpoint().crash_images(16).unwrap() {
        assert_eq!(&image.files()[p("/a")][..2], b"XX");
    }
}

#[test]
fn every_filesystem_boundary_accepts_path_specific_errno_injection() {
    for op in [
        Op::Open,
        Op::ReadAt,
        Op::WriteAt,
        Op::Append,
        Op::SetLen,
        Op::Fallocate,
        Op::SyncData,
        Op::SyncAll,
        Op::SyncDir,
        Op::Rename,
        Op::Unlink,
        Op::Mkdir,
        Op::ReadDir,
        Op::ReadDirEntry,
        Op::Metadata,
        Op::FileMetadata,
    ] {
        for (action, expected) in [(Action::Eio, libc::EIO), (Action::Enospc, libc::ENOSPC)] {
            let base = CrashFs::new();
            durable(&base, "/a", b"ack");
            let path = match op {
                Op::SyncDir | Op::ReadDir => "/",
                Op::Rename => "/b",
                Op::Mkdir => "/db",
                _ => "/a",
            };
            let fs = injected(base, op, path, action);
            let result = if op == Op::Open {
                fs.open(p("/a"), Open::READ).map(|_| ())
            } else {
                let f = fs.open(p("/a"), Open::RW).unwrap();
                match op {
                    Op::ReadAt => f.read_at(&mut [0; 3], 0).map(|_| ()),
                    Op::WriteAt => f.write_at(b"new", 0).map(|_| ()),
                    Op::Append => fs
                        .open(
                            p("/a"),
                            Open {
                                append: true,
                                ..Open::READ
                            },
                        )
                        .unwrap()
                        .append(b"x")
                        .map(|_| ()),
                    Op::SetLen => f.set_len(0),
                    Op::Fallocate => f.fallocate(0, 8),
                    Op::SyncData => f.sync_data(),
                    Op::SyncAll => f.sync_all(),
                    Op::SyncDir => fs.sync_dir(p("/")),
                    Op::Rename => fs.rename(p("/a"), p("/b")),
                    Op::Unlink => fs.unlink(p("/a")),
                    Op::Mkdir => fs.mkdir(p("/db")),
                    Op::ReadDir | Op::ReadDirEntry => fs.read_dir(p("/")).map(|_| ()),
                    Op::Metadata => fs.metadata(p("/a")).map(|_| ()),
                    Op::FileMetadata => f.metadata().map(|_| ()),
                    _ => unreachable!(),
                }
            };
            code(result, expected);
            assert_eq!(fs.faults().len(), 1);
        }
    }
}
