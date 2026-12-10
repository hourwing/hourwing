// SPDX-License-Identifier: Apache-2.0
use hourwing_faultfs::{
    protocol::{atomic_replace, ensure_dir_durable, stabilize_then_delete},
    write_all_at, CrashFs, File, Fs, Open,
};
use std::{
    collections::BTreeMap,
    io,
    path::{Path, PathBuf},
};

pub struct Campaign {
    pub steps: usize,
    pub images: usize,
    pub invalid: usize,
    pub witnesses: Vec<String>,
    pub checked_images: Vec<serde_json::Value>,
}

pub fn index_recovery(fixed: bool) -> io::Result<Campaign> {
    let fs = CrashFs::new();
    ensure_dir_durable(&fs, Path::new("/db"))?;
    for (name, bytes) in [
        ("old", b"acknowledged-payload".as_slice()),
        ("MANIFEST", b"old".as_slice()),
        ("new", b"acknowledged-payload".as_slice()),
    ] {
        atomic_replace(
            &fs,
            &Path::new("/db").join(format!("{name}.tmp")),
            &Path::new("/db").join(name),
            bytes,
        )?;
    }
    let temp = fs.open(Path::new("/db/MANIFEST.tmp"), Open::NEW)?;
    write_all_at(&temp, b"new", 0)?;
    temp.sync_all()?;
    fs.rename(Path::new("/db/MANIFEST.tmp"), Path::new("/db/MANIFEST"))?;
    // First crash is only a PROCESS crash. Kernel cache still exposes the new manifest.
    let recovery = fs.process_restart();
    recovery.start_recording(64)?;
    let manifest = recovery.open(Path::new("/db/MANIFEST"), Open::READ)?;
    let mut observed = [0; 3];
    hourwing_faultfs::read_exact_at(&manifest, &mut observed, 0)?;
    assert_eq!(&observed, b"new");
    if fixed {
        stabilize_then_delete(
            &recovery,
            Path::new("/db/MANIFEST"),
            &[PathBuf::from("/db/old")],
        )?;
    } else {
        recovery.unlink(Path::new("/db/old"))?;
        recovery.sync_dir(Path::new("/db"))?;
    }
    let steps = recovery.steps();
    let mut report = Campaign {
        steps: steps.len(),
        images: 0,
        invalid: 0,
        witnesses: vec![],
        checked_images: vec![],
    };
    for (cut, step) in steps.iter().enumerate() {
        for (choice, image) in step.crash_images(4096)?.into_iter().enumerate() {
            report.images += 1;
            let files = image.files();
            let valid = files.get(Path::new("/db/MANIFEST")).is_some_and(|m| {
                let path = if m == b"old" {
                    "/db/old"
                } else if m == b"new" {
                    "/db/new"
                } else {
                    return false;
                };
                files
                    .get(Path::new(path))
                    .is_some_and(|b| b == b"acknowledged-payload")
            });
            // Also materialize the image as an Fs, so recovery users need no special reader.
            let cold = image.recover();
            let f = cold.open(Path::new("/db/MANIFEST"), Open::READ)?;
            let mut manifest_bytes = [0; 3];
            hourwing_faultfs::read_exact_at(&f, &mut manifest_bytes, 0)?;
            assert!(manifest_bytes == *b"old" || manifest_bytes == *b"new");
            report.checked_images.push(serde_json::json!({"cut":cut,"choice":choice,
                "op":format!("{:?}",step.op),"valid":valid,
                "files":files.iter().map(|(path,bytes)| (path.to_string_lossy().into_owned(),bytes.clone())).collect::<BTreeMap<_,_>>() }));
            if !valid {
                report.invalid += 1;
                report.witnesses.push(format!(
                    "cut={cut},choice={choice},op={:?},files={files:?}",
                    step.op
                ));
            }
        }
    }
    Ok(report)
}
