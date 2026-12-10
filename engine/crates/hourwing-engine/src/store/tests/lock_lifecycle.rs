use super::*;
use hourwing_faultfs::{DirEntry, LockGuard, Metadata, RealFile};
use std::{io, sync::mpsc};

const WAIT: Duration = Duration::from_secs(10);

struct WalDropGate {
    entered: mpsc::Sender<()>,
    release: Mutex<mpsc::Receiver<()>>,
}

struct PausedWalDrop {
    real: RealFs,
    gate: Arc<WalDropGate>,
    wal_clone: bool,
}

impl Clone for PausedWalDrop {
    fn clone(&self) -> Self {
        Self {
            real: self.real.clone(),
            gate: self.gate.clone(),
            wal_clone: true,
        }
    }
}

impl Drop for PausedWalDrop {
    fn drop(&mut self) {
        // Wal::open owns the clone. Its shared state drops this field before
        // it drops the active segment, after joining the final committer.
        if self.wal_clone && self.gate.entered.send(()).is_ok() {
            self.gate.release.lock().recv_timeout(WAIT).unwrap();
        }
    }
}

impl Fs for PausedWalDrop {
    type File = RealFile;

    fn open(&self, path: &Path, flags: Open) -> io::Result<RealFile> {
        self.real.open(path, flags)
    }
    fn rename(&self, from: &Path, to: &Path) -> io::Result<()> {
        self.real.rename(from, to)
    }
    fn unlink(&self, path: &Path) -> io::Result<()> {
        self.real.unlink(path)
    }
    fn mkdir(&self, path: &Path) -> io::Result<()> {
        self.real.mkdir(path)
    }
    fn read_dir(&self, path: &Path) -> io::Result<Vec<DirEntry>> {
        self.real.read_dir(path)
    }
    fn sync_dir(&self, path: &Path) -> io::Result<()> {
        self.real.sync_dir(path)
    }
    fn metadata(&self, path: &Path) -> io::Result<Metadata> {
        self.real.metadata(path)
    }
    fn lock_exclusive(&self, path: &Path) -> io::Result<LockGuard> {
        self.real.lock_exclusive(path)
    }
}

#[test]
fn standalone_reopen_requires_complete_wal_teardown() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let (entered, in_wal_drop) = mpsc::channel();
    let (release, resume) = mpsc::channel();
    let fs = PausedWalDrop {
        real: RealFs::default(),
        gate: Arc::new(WalDropGate {
            entered,
            release: Mutex::new(resume),
        }),
        wal_clone: false,
    };
    let store = Store::open(fs, root, cfg_manual()).unwrap();
    let mut acknowledged = Oracle::new();
    write(&store, &[(0, T0, 42.0)], &mut acknowledged).unwrap();

    let mut pending = Batch::default();
    let labels = labels_of(0);
    pending.push_series(
        labels.iter().map(|(k, v)| (k.as_slice(), v.as_slice())),
        [(T0 + 1, 43.0)],
    );
    store.ingest(&mut pending).unwrap().unwrap();

    let destroy = std::thread::spawn(move || drop(store));
    in_wal_drop.recv_timeout(WAIT).unwrap();
    let attempt = Store::open(RealFs::default(), root, cfg_manual());
    release.send(()).unwrap();
    destroy.join().unwrap();
    let would_block = io::Error::from_raw_os_error(libc::EWOULDBLOCK).to_string();
    match attempt {
        Ok(_) => panic!("another store opened before WAL teardown finished"),
        Err(Error::Io(message))
            if message.starts_with("lock ") && message.ends_with(&would_block) => {}
        Err(e) => panic!("unexpected takeover error: {e}"),
    }

    let reopened = Store::open(RealFs::default(), root, cfg_manual()).unwrap();
    let recovered = read_all(&reopened);
    assert_contains(&recovered, &acknowledged, "acknowledged before shutdown");
    assert_eq!(recovered[&labels][&(T0 + 1)], 43.0f64.to_bits());
}
