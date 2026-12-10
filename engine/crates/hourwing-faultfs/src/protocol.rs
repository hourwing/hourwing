// SPDX-License-Identifier: Apache-2.0
//! Ordered publication helpers. Caller serializes publication and validates formats/checksums.
use crate::{errno, normalize, write_all_at, File, Fs, Open};
use std::{
    collections::BTreeSet,
    io,
    path::{Path, PathBuf},
};

fn parent(path: &Path) -> io::Result<&Path> {
    path.parent()
        .map(|p| {
            if p.as_os_str().is_empty() {
                Path::new(".")
            } else {
                p
            }
        })
        .ok_or_else(|| errno(libc::EINVAL))
}
/// Also sync the parent when the directory already exists (including initialization retries).
/// Its parent must already have been established durably; this is not recursive mkdir.
pub fn ensure_dir_durable(fs: &impl Fs, path: &Path) -> io::Result<()> {
    match fs.mkdir(path) {
        Err(e) if e.kind() == io::ErrorKind::AlreadyExists => {
            if !fs.metadata(path)?.is_dir {
                return Err(errno(libc::ENOTDIR));
            }
        }
        result => result?,
    }
    fs.sync_dir(parent(path)?)
}

/// Adjacent, exclusively created temp → complete write → strongest file sync → rename → dir sync.
/// On error leave the temp/namespace alone for recovery; success is the only publication receipt.
pub fn atomic_replace(fs: &impl Fs, temp: &Path, dest: &Path, bytes: &[u8]) -> io::Result<()> {
    if normalize(parent(temp)?)? != normalize(parent(dest)?)?
        || normalize(temp)? == normalize(dest)?
    {
        return Err(errno(libc::EINVAL));
    }
    let f = fs.open(temp, Open::NEW)?;
    write_all_at(&f, bytes, 0)?;
    f.sync_all()?;
    fs.rename(temp, dest)?;
    fs.sync_dir(parent(dest)?)
}

/// A process restart can see uncommitted cache state. Reestablish both barriers before cleanup.
pub fn stabilize_manifest(fs: &impl Fs, manifest: &Path) -> io::Result<()> {
    fs.open(manifest, Open::READ)?.sync_all()?;
    fs.sync_dir(parent(manifest)?)
}

fn validate_cleanup(manifest: &Path, inputs: &[PathBuf], reserved: &[PathBuf]) -> io::Result<()> {
    let dir = normalize(parent(manifest)?)?;
    let mut names = BTreeSet::from([normalize(manifest)?]);
    for p in reserved.iter().chain(inputs) {
        if normalize(parent(p)?)? != dir || !names.insert(normalize(p)?) {
            return Err(errno(libc::EINVAL));
        }
    }
    Ok(())
}
fn delete(fs: &impl Fs, manifest: &Path, inputs: &[PathBuf]) -> io::Result<()> {
    for p in inputs {
        fs.unlink(p)?;
    }
    fs.sync_dir(parent(manifest)?)
}
/// Sync outputs and their names, publish manifest, then and only then reclaim old inputs.
/// All paths are in the same directory and disjoint. Manifest bytes must reference outputs.
/// This function cannot interpret a component's manifest or validate its referenced set.
pub fn publish_manifest_and_delete(
    fs: &impl Fs,
    temp: &Path,
    manifest: &Path,
    bytes: &[u8],
    outputs: &[PathBuf],
    inputs: &[PathBuf],
) -> io::Result<()> {
    let mut reserved = outputs.to_vec();
    reserved.push(temp.into());
    validate_cleanup(manifest, inputs, &reserved)?;
    for p in outputs {
        fs.open(p, Open::READ)?.sync_all()?;
    }
    fs.sync_dir(parent(manifest)?)?;
    atomic_replace(fs, temp, manifest, bytes)?;
    delete(fs, manifest, inputs)
}
/// Only call after validating the manifest AND every referenced output. No incomplete scans.
pub fn stabilize_then_delete(fs: &impl Fs, manifest: &Path, inputs: &[PathBuf]) -> io::Result<()> {
    validate_cleanup(manifest, inputs, &[])?;
    stabilize_manifest(fs, manifest)?;
    delete(fs, manifest, inputs)
}
