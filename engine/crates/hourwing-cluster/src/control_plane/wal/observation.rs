// SPDX-License-Identifier: Apache-2.0

use super::*;
use hourwing_faultfs::{DirEntry, Metadata, RealFile};

// Inject the writer exactly after the segment size sample. No sleeps or
// timing assumptions, and the observer can never mutate the real files.
struct Interleave<A> {
    reader: RealFs,
    segment: PathBuf,
    action: Mutex<Option<A>>,
}

impl<A: FnOnce() + Send> Fs for Interleave<A> {
    type File = RealFile;

    fn metadata(&self, path: &Path) -> io::Result<Metadata> {
        let stat = self.reader.metadata(path)?;
        if path == self.segment {
            if let Some(action) = self.action.lock().take() {
                action();
                let after = self.reader.metadata(path)?;
                assert_ne!(stat, after, "exercise the previous metadata equality check");
                println!(
                    "observation before={} after={} same_inode={}",
                    stat.len,
                    after.len,
                    stat.inode == after.inode
                );
            }
        }
        Ok(stat)
    }

    fn open(&self, path: &Path, flags: Open) -> io::Result<RealFile> {
        assert!(flags.read && !flags.write && !flags.append && !flags.create && !flags.truncate);
        self.reader.open(path, flags)
    }

    fn read_dir(&self, path: &Path) -> io::Result<Vec<DirEntry>> {
        self.reader.read_dir(path)
    }

    fn rename(&self, _: &Path, _: &Path) -> io::Result<()> {
        panic!("read-only")
    }
    fn unlink(&self, _: &Path) -> io::Result<()> {
        panic!("read-only")
    }
    fn mkdir(&self, _: &Path) -> io::Result<()> {
        panic!("read-only")
    }
    fn sync_dir(&self, _: &Path) -> io::Result<()> {
        panic!("read-only")
    }
}

fn observe(path: &Path, action: impl FnOnce() + Send) -> io::Result<CpStoreInner> {
    let fs = Interleave {
        reader: RealFs::default(),
        segment: segment_path(path, 1)?,
        action: Mutex::new(Some(action)),
    };
    recovery::inspect(&fs, path, cluster_versions())
}

#[test]
fn concurrent_append_extends_the_checked_prefix_but_never_hides_a_bad_frame() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join(MANIFEST);
    let store = socket::RaftDisk::open_store(path.clone(), false, cluster_versions()).unwrap();
    let first = CpVote::new(1, 1);
    let second = CpVote::new(2, 2);
    store.write_record(Record::Vote(first)).unwrap();
    let observed = observe(&path, || {
        store.write_record(Record::Vote(second)).unwrap();
    })
    .unwrap();
    assert_eq!(observed.vote, Some(second));
    assert_eq!(
        serde_json::to_vec(&observed).unwrap(),
        store.durable_image().unwrap()
    );

    let segment = segment_path(&path, 1).unwrap();
    let original = std::fs::read(&segment).unwrap();
    let bad = observe(&path, || {
        store.write_record(Record::Vote(CpVote::new(3, 3))).unwrap();
        let file = RealFs::default().open(&segment, Open::RW).unwrap();
        write_all_at(&file, b"!", file.metadata().unwrap().len - 1).unwrap();
    });
    assert!(bad.err().unwrap().to_string().contains("payload checksum"));
    std::fs::write(&segment, &original).unwrap();

    let tail = observe(&path, || {
        let file = RealFs::default().open(&segment, Open::RW).unwrap();
        write_all_at(&file, b"HWR", original.len() as u64).unwrap();
    });
    assert!(tail.err().unwrap().to_string().contains("incomplete"));
    assert_eq!(
        std::fs::metadata(&segment).unwrap().len(),
        original.len() as u64 + 3
    );
    std::fs::write(&segment, &original).unwrap();

    let replacement = observe(&path, || {
        std::fs::rename(&segment, dir.path().join("saved")).unwrap();
        std::fs::write(&segment, &original).unwrap();
    });
    assert!(replacement.is_err());
}

// Pause a real checkpoint between create_new and writing its header.
// The reader owns the only sender that can release the writer.
struct PauseOnCreate {
    disk: RealFs,
    next: PathBuf,
    created: std::sync::mpsc::Sender<std::sync::mpsc::Sender<()>>,
}

impl Fs for PauseOnCreate {
    type File = RealFile;

    fn open(&self, path: &Path, flags: Open) -> io::Result<RealFile> {
        let file = self.disk.open(path, flags)?;
        if flags.create_new && path == self.next {
            let (resume, wait) = std::sync::mpsc::channel();
            self.created.send(resume).unwrap();
            wait.recv().unwrap();
        }
        Ok(file)
    }

    fn metadata(&self, path: &Path) -> io::Result<Metadata> {
        self.disk.metadata(path)
    }
    fn read_dir(&self, path: &Path) -> io::Result<Vec<DirEntry>> {
        self.disk.read_dir(path)
    }
    fn rename(&self, from: &Path, to: &Path) -> io::Result<()> {
        self.disk.rename(from, to)
    }
    fn unlink(&self, path: &Path) -> io::Result<()> {
        self.disk.unlink(path)
    }
    fn mkdir(&self, path: &Path) -> io::Result<()> {
        self.disk.mkdir(path)
    }
    fn sync_dir(&self, path: &Path) -> io::Result<()> {
        self.disk.sync_dir(path)
    }
}

#[test]
fn short_successor_requires_publication_of_the_exact_observed_generation() {
    let vote = CpVote::new(1, 1);
    for (version, rotate_again) in [(1, false), (1, true), (2, false)] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join(MANIFEST);
        let (wal, mut state) =
            Wal::open(RealFs::default(), path.clone(), false, cluster_versions()).unwrap();
        let next = segment_path(&path, 2).unwrap();
        let reader = Interleave {
            reader: RealFs::default(),
            segment: next.clone(),
            action: Mutex::new(None::<fn()>),
        };
        let (created, ready) = std::sync::mpsc::channel();
        let disk = PauseOnCreate {
            disk: RealFs::default(),
            next,
            created,
        };
        let path = path.as_path();
        std::thread::scope(|scope| {
            let writer = scope.spawn(move || {
                state.vote = Some(vote);
                state.catalog.cluster_version = version;
                let installed =
                    Wal::checkpoint(&disk, path, Some(&wal.active), &state, None).unwrap();
                if rotate_again {
                    Wal::checkpoint(&disk, path, Some(&installed), &state, None).unwrap();
                }
            });
            let resume = ready.recv().unwrap();
            let versions = VersionRange { min: 1, max: 1 };
            assert_eq!(reader.metadata(&reader.segment).unwrap().len, 0);
            assert!(recovery::inspect(&reader, path, versions).is_err());
            assert!(recovery::inspect_live(&reader, path, versions, || {}).is_err());
            let observed = recovery::inspect_live(&reader, path, versions, move || {
                resume.send(()).unwrap();
                writer.join().unwrap();
            });
            if version == 2 {
                assert_eq!(observed.err().unwrap().kind(), io::ErrorKind::Unsupported);
            } else if rotate_again {
                assert!(observed.is_err());
            } else {
                assert_eq!(observed.unwrap().vote, Some(vote));
            }
        });
    }
}
