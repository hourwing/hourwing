// SPDX-License-Identifier: Apache-2.0

use super::{ArchivedPart, PartObjects};
use hourwing_faultfs::{read_exact_at, write_all_at, File, Fs, Open, RealFs};
use std::fs;
use std::io::{self, ErrorKind};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

/// A dedicated, trusted local object directory on a filesystem with hard links.
/// Each operation uses its own filesystem session, independent of the tablet WAL.
#[derive(Clone)]
pub struct DirectoryObjects {
    root: PathBuf,
}

impl DirectoryObjects {
    /// The caller provisions the directory separately from the tablet store.
    pub fn open(root: &Path) -> io::Result<Self> {
        let root = root.canonicalize()?;
        if !root.is_dir() {
            return Err(ErrorKind::NotADirectory.into());
        }
        Ok(Self { root })
    }
}

struct StagingFile(PathBuf);

impl Drop for StagingFile {
    fn drop(&mut self) {
        // Only paths successfully created with O_EXCL below are ours to remove.
        let _ = fs::remove_file(&self.0);
    }
}

impl PartObjects for DirectoryObjects {
    fn put_if_absent(&self, part: &ArchivedPart, bytes: &[u8]) -> io::Result<()> {
        part.verify(bytes)?;
        let fs = RealFs::default();
        let target = self.root.join(part.object_name());
        // Even an existing name may follow a lost directory sync. The caller will
        // always GET and verify the final object before issuing a receipt.
        if target.try_exists()? {
            return fs.sync_dir(&self.root);
        }
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let (temp, file) = loop {
            let id = NEXT.fetch_add(1, Ordering::Relaxed);
            let path = self
                .root
                .join(format!(".l1-upload-{}-{id}", std::process::id()));
            match fs.open(&path, Open::NEW) {
                Ok(file) => break (StagingFile(path), file),
                Err(err) if err.kind() == ErrorKind::AlreadyExists => continue,
                Err(err) => return Err(err),
            }
        };
        write_all_at(&file, bytes, 0)?;
        file.sync_all()?;
        if file.metadata()?.len != bytes.len() as u64 {
            return Err(ErrorKind::InvalidData.into());
        }
        let mut scratch = [0u8; 16 * 1024];
        let mut offset = 0;
        for chunk in bytes.chunks(scratch.len()) {
            let buf = &mut scratch[..chunk.len()];
            read_exact_at(&file, buf, offset)?;
            if buf != chunk {
                return Err(ErrorKind::InvalidData.into());
            }
            offset += chunk.len() as u64;
        }
        // Unlike rename, link cannot replace the winner of a concurrent publication.
        match fs::hard_link(&temp.0, target) {
            Ok(()) => {}
            Err(e) if e.kind() == ErrorKind::AlreadyExists => {}
            Err(e) => return Err(e),
        }
        drop(temp);
        fs.sync_dir(&self.root)
    }

    fn get(&self, part: &ArchivedPart, dst: &mut [u8]) -> io::Result<()> {
        let path = self.root.join(part.object_name());
        if !fs::symlink_metadata(&path)?.is_file() || dst.len() != part.bytes() {
            return Err(ErrorKind::InvalidData.into());
        }
        let file = RealFs::default().open(&path, Open::READ)?;
        if file.metadata()?.len != dst.len() as u64 {
            return Err(ErrorKind::InvalidData.into());
        }
        read_exact_at(&file, dst, 0)
    }
}
