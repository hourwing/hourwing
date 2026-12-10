// SPDX-License-Identifier: Apache-2.0
#[path = "support/demo.rs"]
mod demo;
use hourwing_faultfs::{
    protocol::{atomic_replace, ensure_dir_durable},
    Action, CrashFs, FaultFs, File, Fs, Op, Open, PathMatch, RealFs, Rule,
};
use serde_json::json;
use std::{hint::black_box, io, path::Path, time::Instant};

fn writes(fs: &impl Fs, iterations: usize) -> io::Result<f64> {
    let file = fs.open(Path::new("/bench"), Open::NEW)?;
    let bytes = [42; 32];
    let start = Instant::now();
    for i in 0..iterations {
        black_box(file.write_at(black_box(&bytes), 0)?);
        if i % 64 == 63 {
            file.sync_data()?;
        }
    }
    let elapsed = start.elapsed().as_nanos() as f64 / iterations as f64;
    let mut readback = [0; 32];
    hourwing_faultfs::read_exact_at(&file, &mut readback, 0)?;
    assert_eq!(readback, bytes);
    Ok(elapsed)
}
fn main() -> io::Result<()> {
    let mode = std::env::args().nth(1).unwrap_or_else(|| "crash".into());
    let output = match mode.as_str() {
        "crash" => {
            let broken = demo::index_recovery(false)?;
            let fixed = demo::index_recovery(true)?;
            assert!(broken.invalid > 0);
            assert_eq!(fixed.invalid, 0);
            json!({"kind":"correctness", "broken":{"steps":broken.steps,"images":broken.images,"invalid":broken.invalid,"witnesses":broken.witnesses,"checked_images":broken.checked_images},
                "fixed":{"steps":fixed.steps,"images":fixed.images,"invalid":fixed.invalid,"checked_images":fixed.checked_images}})
        }
        "overhead" => {
            let n = 20000;
            let plain = writes(&CrashFs::new(), n)?;
            let wrapped = writes(&FaultFs::new(CrashFs::new(), 20261107, vec![])?, n)?;
            let never = Rule {
                op: Op::WriteAt,
                path: PathMatch::Exact("/bench".into()),
                action: Action::Eio,
                nth: Some(u64::MAX),
                one_in: 1,
            };
            let rule = writes(&FaultFs::new(CrashFs::new(), 20261107, vec![never])?, n)?;
            json!({"kind":"relative_microbenchmark", "iterations":n,"bytes_per_write":32,"sync_every_writes":64,
                "plain_ns_per_write":plain,"wrapped_ns_per_write":wrapped,"one_rule_ns_per_write":rule})
        }
        "real" => {
            let scratch = std::env::var_os("HOURWING_FAULTFS_SCRATCH")
                .or_else(|| std::env::var_os("FAULTFS_SCRATCH"))
                .map(std::path::PathBuf::from)
                .unwrap_or(std::env::current_dir()?.join(".scratch"));
            std::fs::create_dir_all(&scratch)?;
            let base = scratch.join(format!("real-{}", std::process::id()));
            let result = (|| {
                let fs = RealFs::default();
                ensure_dir_durable(&fs, &base)?;
                let n = 4;
                let start = Instant::now();
                for i in 0..n {
                    atomic_replace(
                        &fs,
                        &base.join(format!("temp-{i}")),
                        &base.join("MANIFEST"),
                        b"durable-payload",
                    )?;
                }
                let ms = start.elapsed().as_secs_f64() * 1000.0 / f64::from(n);
                assert_eq!(std::fs::read(base.join("MANIFEST"))?, b"durable-payload");
                Ok(
                    json!({"kind":"relative_microbenchmark", "replacements":n,"mean_ms_per_replace":ms,
                    "primitive":if cfg!(target_os="macos") {"F_FULLFSYNC"} else {"fsync"}}),
                )
            })();
            let cleanup = std::fs::remove_dir_all(&base);
            match result {
                Ok(v) => {
                    cleanup?;
                    v
                }
                Err(e) => return Err(e),
            }
        }
        _ => {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "use crash, overhead or real",
            ))
        }
    };
    println!("{output}");
    Ok(())
}
