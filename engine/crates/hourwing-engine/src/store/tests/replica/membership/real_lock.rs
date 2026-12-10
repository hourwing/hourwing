use super::*;
use hourwing_faultfs::{DirEntry, LockGuard, Metadata, RealFile};
use std::io;
use std::path::PathBuf;
use std::sync::{mpsc, Arc, Mutex};
use std::time::Duration;

const WAIT: Duration = Duration::from_secs(30);

struct PauseAfterLock {
    held: mpsc::Sender<()>,
    resume: Mutex<mpsc::Receiver<()>>,
}

#[derive(Default)]
struct Trace {
    locks: Vec<std::result::Result<(), io::ErrorKind>>,
    mutations: Vec<PathBuf>,
}

#[derive(Clone, Default)]
struct ObservedFs {
    real: RealFs,
    trace: Arc<Mutex<Trace>>,
    pause: Option<Arc<PauseAfterLock>>,
}

impl ObservedFs {
    fn mutation(&self, path: &Path) {
        self.trace.lock().unwrap().mutations.push(path.to_owned());
    }
}

// Each contender has its own RealFs and trace. All file mutations require a
// writable descriptor, so observing opens also catches create/truncate and
// distinguishes the loser's writes from the winner's writes to the same path.
impl Fs for ObservedFs {
    type File = RealFile;

    fn lock_exclusive(&self, path: &Path) -> io::Result<LockGuard> {
        let lock = self.real.lock_exclusive(path);
        self.trace
            .lock()
            .unwrap()
            .locks
            .push(lock.as_ref().map(|_| ()).map_err(io::Error::kind));
        if let (Ok(_), Some(pause)) = (&lock, &self.pause) {
            pause.held.send(()).unwrap();
            pause.resume.lock().unwrap().recv_timeout(WAIT).unwrap();
        }
        lock
    }

    fn open(&self, path: &Path, flags: Open) -> io::Result<RealFile> {
        if flags.write || flags.append || flags.create || flags.create_new || flags.truncate {
            self.mutation(path);
        }
        self.real.open(path, flags)
    }

    fn mkdir(&self, path: &Path) -> io::Result<()> {
        self.mutation(path);
        self.real.mkdir(path)
    }

    fn rename(&self, from: &Path, to: &Path) -> io::Result<()> {
        self.mutation(from);
        self.mutation(to);
        self.real.rename(from, to)
    }

    fn unlink(&self, path: &Path) -> io::Result<()> {
        self.mutation(path);
        self.real.unlink(path)
    }

    fn metadata(&self, path: &Path) -> io::Result<Metadata> {
        self.real.metadata(path)
    }

    fn read_dir(&self, path: &Path) -> io::Result<Vec<DirEntry>> {
        self.real.read_dir(path)
    }

    fn sync_dir(&self, path: &Path) -> io::Result<()> {
        self.real.sync_dir(path)
    }
}

#[test]
fn competing_preregistrations_publish_only_the_flock_winner() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let ab = enrollment(ReplicaRole::Primary);
    let ac = ReplicaEnrollment {
        secondary: ReplicaMember {
            node: 8,
            incarnation: 11,
            store_id: 48,
        },
        ..ab
    };
    let leader_fs = ObservedFs::default();
    let loser = ObservedFs::default();
    let lock_path = root.join("LOCK");

    let winner = std::thread::scope(|scope| {
        let (held, locked) = mpsc::channel();
        let (resume, proceed) = mpsc::channel();
        let first = ObservedFs {
            pause: Some(Arc::new(PauseAfterLock {
                held,
                resume: Mutex::new(proceed),
            })),
            ..leader_fs.clone()
        };
        let creating = scope.spawn(move || Store::create_replica(first, root, cfg_manual(), ab));
        locked.recv_timeout(WAIT).unwrap();
        // The kernel lock is held, while the root is still unprovisioned.
        let names: Vec<_> = std::fs::read_dir(root)
            .unwrap()
            .map(|e| e.unwrap().path())
            .collect();
        assert_eq!(names.as_slice(), std::slice::from_ref(&lock_path));
        assert!(matches!(
            Store::create_replica(loser.clone(), root, cfg_manual(), ac),
            Err(Error::Io(_))
        ));
        resume.send(()).unwrap();
        creating.join().unwrap().unwrap()
    });

    let manifest = root.join("MANIFEST");
    // Positive control: the same observer sees the winner's publication and WAL open.
    {
        let trace = leader_fs.trace.lock().unwrap();
        assert!(trace.mutations.contains(&manifest));
        assert!(trace.mutations.contains(&root.join("MANIFEST.tmp")));
        let wal_dir = root.join("wal");
        assert!(trace
            .mutations
            .iter()
            .any(|p| p.parent() == Some(wal_dir.as_path())));
    }
    let published = std::fs::read(&manifest).unwrap();
    assert_eq!(
        Manifest::decode(&published).unwrap().replica_enrollment,
        Some(ab)
    );
    assert!(matches!(
        Store::create_replica(loser.clone(), root, cfg_manual(), ac),
        Err(Error::Io(_))
    ));
    drop(winner);

    assert!(matches!(
        Store::create_replica(loser.clone(), root, cfg_manual(), ac),
        Err(Error::Invalid(_))
    ));
    assert!(matches!(
        Store::open_replica(loser.clone(), root, cfg_manual(), ac),
        Err(Error::Invalid(_))
    ));
    let trace = loser.trace.lock().unwrap();
    assert_eq!(
        trace.locks,
        [
            Err(io::ErrorKind::WouldBlock),
            Err(io::ErrorKind::WouldBlock),
            Ok(()),
            Ok(())
        ]
    );
    assert!(
        trace.mutations.iter().all(|p| p == root || p == &lock_path),
        "losing enrollment attempted storage mutation: {:?}",
        trace.mutations
    );
    assert_eq!(std::fs::read(&manifest).unwrap(), published);
    let reopened = Store::open_replica(RealFs::default(), root, cfg_manual(), ab).unwrap();
    reopened.check_replica_enrollment(ab).unwrap();
}
