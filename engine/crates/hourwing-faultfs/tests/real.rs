// SPDX-License-Identifier: Apache-2.0
use hourwing_faultfs::{protocol::*, *};
use std::{
    path::{Path, PathBuf},
    sync::atomic::{AtomicU64, Ordering},
};
static NEXT: AtomicU64 = AtomicU64::new(0);
struct Scratch(PathBuf);
impl Scratch {
    fn new() -> Self {
        let root = std::env::var_os("HOURWING_FAULTFS_SCRATCH")
            .or_else(|| std::env::var_os("FAULTFS_SCRATCH"))
            .map(PathBuf::from)
            .unwrap_or(Path::new(env!("CARGO_MANIFEST_DIR")).join(".scratch"));
        std::fs::create_dir_all(&root).unwrap();
        let path = root.join(format!(
            "test-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        ensure_dir_durable(&RealFs::default(), &path).unwrap();
        Self(path)
    }
}
impl Drop for Scratch {
    fn drop(&mut self) {
        std::fs::remove_dir_all(&self.0).unwrap();
    }
}

#[test]
fn try_exclusive_releases_lock_with_duplicate_descriptor_still_open() {
    let scratch = Scratch::new();
    let path = scratch.0.join("LOCK");
    std::fs::write(&path, b"").unwrap();
    let file = std::fs::File::open(&path).unwrap();
    // Like ColdCopy, acquire on a read-only descriptor. The clone shares its open file description.
    let duplicate = file.try_clone().unwrap();
    let owner = LockGuard::try_exclusive(file).unwrap();
    let fs = RealFs::default();

    assert_eq!(
        fs.lock_exclusive(&path)
            .err()
            .and_then(|error| error.raw_os_error()),
        Some(libc::EWOULDBLOCK)
    );
    drop(owner);

    let _new_owner = fs
        .lock_exclusive(&path)
        .expect("dropping the guard must unlock while its duplicate is still open");
    drop(duplicate);
}

#[test]
fn real_lock_releases_while_a_child_still_has_the_inherited_descriptor() {
    use std::{
        io::{self, Read, Write},
        os::{
            fd::AsRawFd,
            unix::{net::UnixStream, process::CommandExt},
        },
        process::{Command, Stdio},
        time::Duration,
    };

    let scratch = Scratch::new();
    let path = scratch.0.join("LOCK");
    let open = || RealFs::default().lock_exclusive(&path);
    let owner = open().unwrap();
    let (mut parent, child) = UnixStream::pair().unwrap();
    let timeout = Some(Duration::from_secs(10));
    parent.set_read_timeout(timeout).unwrap();
    child.set_read_timeout(timeout).unwrap();
    let mut command = Command::new(std::env::current_exe().unwrap());
    command.arg("--help").stdout(Stdio::null());
    // SAFETY: The hook only exchanges bytes using async-signal-safe syscalls.
    // It parks the child before exec closes the inherited CLOEXEC lock descriptor.
    unsafe {
        command.pre_exec(move || {
            let fd = child.as_raw_fd();
            let mut byte = [0];
            if libc::write(fd, byte.as_ptr().cast(), 1) != 1
                || libc::read(fd, byte.as_mut_ptr().cast(), 1) != 1
            {
                return Err(io::Error::last_os_error());
            }
            Ok(())
        });
    }
    let spawn = std::thread::spawn(move || command.status().unwrap());
    parent.read_exact(&mut [0]).unwrap();

    let while_owned = open();
    drop(owner);
    let takeover = open();
    let competing = open();
    parent.write_all(&[0]).unwrap();
    assert!(spawn.join().unwrap().success());

    let denied = |result: io::Result<LockGuard>| {
        assert_eq!(
            result.err().and_then(|e| e.raw_os_error()),
            Some(libc::EWOULDBLOCK)
        );
    };
    denied(while_owned);
    let successor = takeover.expect("an inherited descriptor kept the old lock alive");
    denied(competing);
    denied(open());
    drop(successor);
    assert!(open().is_ok());
}

#[test]
fn real_lock_child_drop_preserves_the_live_owner() {
    const FIXTURE: &str = "HOURWING_FAULTFS_LOCK_OWNER_FIXTURE";
    if let Some(path) = std::env::var_os(FIXTURE) {
        let open = || RealFs::default().lock_exclusive(Path::new(&path));
        let owner = open().unwrap();
        // SAFETY: This subprocess runs only this test. The fork child drops
        // the descriptor guard and immediately exits without Rust teardown.
        let pid = unsafe { libc::fork() };
        assert!(pid >= 0, "fork: {}", std::io::Error::last_os_error());
        if pid == 0 {
            drop(owner);
            // SAFETY: Exit without running inherited process-wide cleanup.
            unsafe { libc::_exit(0) };
        }
        let mut status = 0;
        // SAFETY: Waits for the fixture's own child with a live status pointer.
        assert_eq!(unsafe { libc::waitpid(pid, &mut status, 0) }, pid);
        assert_eq!(status, 0);
        assert_eq!(
            open().err().and_then(|error| error.raw_os_error()),
            Some(libc::EWOULDBLOCK),
            "the fork child released the live parent's lock"
        );
        drop(owner);
        assert!(open().is_ok());
        return;
    }

    let scratch = Scratch::new();
    let output = std::process::Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "real_lock_child_drop_preserves_the_live_owner",
            "--test-threads=1",
        ])
        .env(FIXTURE, scratch.0.join("LOCK"))
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
}

fn conformance(fs: &impl Fs, dir: &Path) {
    let name = dir.join("file");
    let to = dir.join("renamed");
    let f = fs.open(&name, Open::NEW).unwrap();
    write_all_at(&f, b"hello", 0).unwrap();
    f.fallocate(0, 16).unwrap();
    assert_eq!(f.metadata().unwrap().len, 16);
    let mut buf = [0; 16];
    read_exact_at(&f, &mut buf, 0).unwrap();
    assert_eq!(&buf[..5], b"hello");
    assert_eq!(&buf[5..], &[0; 11]);
    f.set_len(5).unwrap();
    f.sync_data().unwrap();
    fs.sync_dir(dir).unwrap();
    let append = fs
        .open(
            &name,
            Open {
                append: true,
                ..Open::READ
            },
        )
        .unwrap();
    assert_eq!(append.append(b"!").unwrap(), 1);
    append.sync_all().unwrap();
    fs.rename(&name, &to).unwrap();
    fs.sync_dir(dir).unwrap();
    assert_eq!(f.metadata().unwrap().inode, fs.metadata(&to).unwrap().inode);
    let mut read = [0; 6];
    read_exact_at(&f, &mut read, 0).unwrap();
    assert_eq!(&read, b"hello!");
    assert_eq!(fs.read_dir(dir).unwrap().len(), 1);
    let ro = fs.open(&to, Open::READ).unwrap();
    assert!(ro.set_len(0).is_err());
    ro.sync_all().unwrap();
    fs.unlink(&to).unwrap();
    fs.sync_dir(dir).unwrap();
    assert!(fs.read_dir(dir).unwrap().is_empty());
    assert_eq!(f.read_at(&mut read, 0).unwrap(), 6); // inode held after unlink
}
#[test]
fn real_and_simulated_backends_share_regular_file_semantics() {
    let scratch = Scratch::new();
    conformance(&RealFs::default(), &scratch.0);
    conformance(&CrashFs::new(), Path::new("/"));
}
#[test]
fn real_strong_publication_and_recovery_cleanup() {
    let scratch = Scratch::new();
    let fs = RealFs::default();
    let dir = &scratch.0;
    atomic_replace(&fs, &dir.join("temp"), &dir.join("MANIFEST"), b"old").unwrap();
    atomic_replace(&fs, &dir.join("temp"), &dir.join("MANIFEST"), b"new").unwrap();
    let old = dir.join("old");
    fs.open(&old, Open::NEW).unwrap();
    stabilize_then_delete(&fs, &dir.join("MANIFEST"), &[old]).unwrap();
    assert_eq!(std::fs::read(dir.join("MANIFEST")).unwrap(), b"new");
}
#[test]
fn real_directory_open_barrier_error_poisons_existing_handles() {
    let scratch = Scratch::new();
    let fs = RealFs::default();
    let file = fs.open(&scratch.0.join("a"), Open::NEW).unwrap();
    file.write_at(b"x", 0).unwrap();
    assert!(fs.sync_dir(&scratch.0.join("missing")).is_err());
    assert!(file.write_at(b"y", 0).is_err());
    assert!(file.sync_all().is_err());
    assert!(fs.clone().mkdir(&scratch.0.join("new")).is_err());
    assert_eq!(file.read_at(&mut [0; 1], 0).unwrap(), 1);
}
#[test]
fn real_torn_fault_delegates_prefix_then_strong_sync() {
    let scratch = Scratch::new();
    let path = scratch.0.join("a");
    let fs = RealFs::default();
    let file = fs.open(&path, Open::NEW).unwrap();
    write_all_at(&file, b"abcdef", 0).unwrap();
    file.sync_all().unwrap();
    fs.sync_dir(&scratch.0).unwrap();
    let fault = FaultFs::new(
        fs,
        1,
        vec![Rule::once(
            Op::WriteAt,
            PathMatch::Exact(path.clone()),
            Action::TornWrite(2),
        )],
    )
    .unwrap();
    let file = fault.open(&path, Open::RW).unwrap();
    assert_eq!(
        file.write_at(b"WXYZ", 0).unwrap_err().raw_os_error(),
        Some(libc::EIO)
    );
    assert_eq!(std::fs::read(path).unwrap(), b"WXcdef");
}
#[test]
fn real_missing_directory_entry_errors_are_not_empty_scans() {
    let scratch = Scratch::new();
    let path = scratch.0.join("acknowledged");
    let fs = RealFs::default();
    fs.open(&path, Open::NEW).unwrap();
    let fault = FaultFs::new(
        fs,
        1,
        vec![Rule::once(
            Op::ReadDirEntry,
            PathMatch::Exact(path.clone()),
            Action::Eio,
        )],
    )
    .unwrap();
    assert_eq!(
        fault.read_dir(&scratch.0).unwrap_err().raw_os_error(),
        Some(libc::EIO)
    );
    assert!(path.exists());
}
