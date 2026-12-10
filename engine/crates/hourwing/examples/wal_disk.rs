//! Replay a loadgen payload file directly into the store and measure WAL reclamation.
use hourwing_engine::query::parse_selector;
use hourwing_engine::store::{Store, StoreConfig};
use hourwing_faultfs::RealFs;
use sha2::{Digest, Sha256};
use std::error::Error;
use std::fs::{self, File};
use std::io::{BufRead, BufReader, Read};
use std::os::unix::fs::MetadataExt;
use std::path::Path;

fn disk_usage(path: &Path) -> std::io::Result<(u64, u64)> {
    let metadata = fs::metadata(path)?;
    if !metadata.is_dir() {
        return Ok((metadata.blocks() * 512, metadata.len()));
    }
    let mut totals = (metadata.blocks() * 512, 0);
    for entry in fs::read_dir(path)? {
        let (allocated, file_bytes) = disk_usage(&entry?.path())?;
        totals.0 += allocated;
        totals.1 += file_bytes;
    }
    Ok(totals)
}

fn snapshot(root: &Path, phase: &str) -> std::io::Result<()> {
    let (total, _) = disk_usage(root)?;
    let (data, _) = disk_usage(&root.join("data"))?;
    let (wal, wal_file_bytes) = disk_usage(&root.join("wal"))?;
    println!("{phase},{total},{data},{wal},{wal_file_bytes}");
    Ok(())
}

fn exported(store: &Store<RealFs>) -> Result<(u64, u64, String), Box<dyn Error>> {
    let selector = parse_selector(r#"{job="avalanche"}"#)?;
    let mut digest = Sha256::new();
    let (mut series, mut samples) = (0, 0);
    store.export(&selector, i64::MIN, i64::MAX, |s, timestamps, values| {
        let mut labels = Vec::new();
        s.labels(&mut labels);
        digest.update((labels.len() as u64).to_le_bytes());
        for (name, value) in labels {
            for text in [name, value] {
                digest.update((text.len() as u64).to_le_bytes());
                digest.update(text);
            }
        }
        digest.update((timestamps.len() as u64).to_le_bytes());
        for (&t, &v) in timestamps.iter().zip(values) {
            digest.update(t.to_le_bytes());
            digest.update(v.to_bits().to_le_bytes());
        }
        series += 1;
        samples += timestamps.len() as u64;
        Ok(())
    })?;
    assert_eq!(series, store.stats().series as u64);
    Ok((series, samples, format!("{:x}", digest.finalize())))
}

fn main() -> Result<(), Box<dyn Error>> {
    let args: Vec<_> = std::env::args_os().skip(1).collect();
    let [input, root] = args.as_slice() else {
        return Err("usage: wal_disk PAYLOADS_BIN|--reopen DB_DIR".into());
    };
    let root = Path::new(root);
    let cfg = StoreConfig {
        background: false,
        ..StoreConfig::default()
    };
    if input == "--reopen" {
        if !root.join("MANIFEST").is_file() {
            return Err("missing database manifest".into());
        }
        let store = Store::open(RealFs::default(), root, cfg)?;
        println!("reopened: {:?}", exported(&store)?);
        store.close()?;
        return Ok(());
    }

    fs::create_dir(root)?;
    let store = Store::open(RealFs::default(), root, cfg.clone())?;
    let mut reader = BufReader::new(File::open(input)?);
    let (mut body, mut decoded) = (Vec::new(), Vec::new());
    let (mut acked, mut sealed, mut checkpointed) = (0, 0, 0);
    while !reader.fill_buf()?.is_empty() {
        if acked - checkpointed >= 10_000_000 {
            assert!(store.checkpoint()?);
            checkpointed = acked;
            sealed = acked;
        } else if acked - sealed >= cfg.seal_rows as u64 {
            assert!(store.seal()?);
            sealed = acked;
        }
        let mut len = [0; 4];
        reader.read_exact(&mut len)?;
        let len = u32::from_le_bytes(len) as usize;
        if len > 64 << 20 {
            return Err("oversize payload frame".into());
        }
        body.resize(len, 0);
        reader.read_exact(&mut body)?;
        hourwing_remote::snappy_decompress(&body, 64 << 20, &mut decoded)?;
        let mut batch = hourwing::decode_batch(&decoded)?;
        let lsn = store.ingest(&mut batch)?.ok_or("empty request")?;
        store.wait_durable(lsn)?;
        acked += batch.n_samples() as u64;
    }
    println!("phase,total_allocated_bytes,data_allocated_bytes,wal_allocated_bytes,wal_file_bytes");
    snapshot(root, "after_write")?;
    assert!(store.checkpoint()?);
    snapshot(root, "live_after_checkpoint")?;
    let live = exported(&store)?;
    assert_eq!(live.1, acked);
    store.close()?;
    drop(store);
    snapshot(root, "after_close")?;

    let reopened = Store::open(RealFs::default(), root, cfg)?;
    snapshot(root, "after_reopen")?;
    let persisted = exported(&reopened)?;
    assert_eq!(persisted, live);
    println!("verified: {persisted:?}");
    reopened.close()?;
    Ok(())
}
