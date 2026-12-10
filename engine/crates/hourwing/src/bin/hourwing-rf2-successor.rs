//! Acceptance supervisor installs only a data-only seed under an authenticated commitment.
//! No operation votes, authenticates a voter, changes an active route, or accepts a peer.
//! The destination is a new generation beneath a private, already durable parent directory.
use hourwing_engine::catalog;
use hourwing_engine::manifest::{CatalogEntry, Manifest, PartEntry, StreamEpoch};
use hourwing_engine::metric_metadata::{self, SeedMetadata};
use hourwing_engine::part::Part;
use hourwing_engine::replica_batch::{ReplicaEnrollment, ReplicaMember, ReplicaRole};
use hourwing_engine::store::{Store, StoreConfig, SuccessorBinding};
use hourwing_engine::successor_history::{self, HistorySeed};
use hourwing_faultfs::{File as _, Fs, Open, RealFs};
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::collections::BTreeSet;
use std::error::Error;
use std::fs::{self, File, OpenOptions};
use std::io::{Read, Write};
use std::os::unix::fs::{DirBuilderExt, MetadataExt, OpenOptionsExt};
use std::path::{Path, PathBuf};

type Result<T> = std::result::Result<T, Box<dyn Error>>;
const MAX_DATA: u64 = 256 << 20;
const PORTABLE_METADATA: &str = "metric-metadata.bin";

fn require(ok: bool, reason: &str) -> Result<()> {
    if !ok {
        return Err(reason.to_string().into());
    }
    Ok(())
}

fn digest(s: &str) -> Result<[u8; 32]> {
    require(
        s.len() == 64
            && s.bytes()
                .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b)),
        "invalid SHA-256",
    )?;
    let mut value = [0; 32];
    for (i, item) in value.iter_mut().enumerate() {
        *item = u8::from_str_radix(&s[2 * i..2 * i + 2], 16)?;
    }
    Ok(value)
}

fn regular(path: &Path) -> Result<File> {
    let f = OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
        .open(path)?;
    require(f.metadata()?.is_file(), "expected regular file")?;
    Ok(f)
}

fn bounded(path: &Path, max: u64) -> Result<Vec<u8>> {
    let mut body = Vec::new();
    regular(path)?.take(max + 1).read_to_end(&mut body)?;
    require(body.len() as u64 <= max, "descriptor too large")?;
    Ok(body)
}

fn contract(path: &Path, role: &str) -> Result<ReplicaEnrollment> {
    let raw = bounded(path, 512)?;
    let words = std::str::from_utf8(&raw)?
        .split_whitespace()
        .map(str::parse::<u64>)
        .collect::<std::result::Result<Vec<_>, _>>()?;
    let [stream, epoch, a, ai, ad, b, bi, bd] = words[..] else {
        return Err("eight contract words required".into());
    };
    let role = match role {
        "primary" => ReplicaRole::Primary,
        "secondary" => ReplicaRole::Secondary,
        _ => return Err("invalid role".into()),
    };
    Ok(ReplicaEnrollment {
        stream: stream.try_into()?,
        epoch,
        role,
        primary: ReplicaMember {
            node: a,
            incarnation: ai,
            store_id: ad,
        },
        secondary: ReplicaMember {
            node: b,
            incarnation: bi,
            store_id: bd,
        },
    })
}

fn names(path: &Path, limit: usize) -> Result<BTreeSet<String>> {
    require(
        fs::symlink_metadata(path)?.is_dir(),
        "expected real directory",
    )?;
    fs::read_dir(path)?
        .take(limit + 1)
        .map(|entry| {
            Ok(entry?
                .file_name()
                .into_string()
                .map_err(|_| "non-UTF8 file name")?)
        })
        .collect()
}

fn number(row: &Value, key: &str) -> Result<u64> {
    row[key]
        .as_u64()
        .ok_or_else(|| format!("invalid unsigned field {key}").into())
}

fn keys(row: &Value, expected: &[&str]) -> Result<()> {
    let obj = row.as_object().ok_or("expected seed object")?;
    require(
        obj.len() == expected.len() && expected.iter().all(|k| obj.contains_key(*k)),
        "unexpected seed keys",
    )
}

struct Seed {
    manifest: Manifest,
    files: Vec<(String, u64, [u8; 32])>,
    history: Option<(Vec<u8>, HistorySeed)>,
}

fn inspect(
    path: &Path,
    install: ReplicaEnrollment,
    binding: SuccessorBinding,
    deferred: bool,
) -> Result<Seed> {
    require(
        names(path, 2)? == BTreeSet::from(["seed.json".to_owned(), "data".to_owned()]),
        "unexpected seed inputs",
    )?;
    let raw = bounded(&path.join("seed.json"), 1 << 20)?;
    require(
        <[u8; 32]>::from(Sha256::digest(&raw)) == binding.seed,
        "wrong seed descriptor digest",
    )?;
    let doc: Value = serde_json::from_slice(&raw)?;
    let schema = number(&doc, "schema")?;
    if schema == 4 {
        return inspect_history(path, install, binding, raw, deferred);
    }
    require(!deferred, "deferred install requires schema 4")?;
    let mut canonical = serde_json::to_vec(&doc)?;
    canonical.push(b'\n');
    require(canonical == raw, "seed must be canonical JSON")?;
    require(matches!(schema, 1..=3), "unknown seed schema")?;
    let with_metadata = schema == 2;
    let empty_seed = schema == 3;
    let mut expected = vec![
        "schema",
        "stream",
        "old_epoch",
        "floor",
        "checkpoint",
        "replay_from",
        "next_gen",
        "next_local",
        "next_file_seq",
        "parts",
        "catalogs",
    ];
    if with_metadata {
        expected.push("metric_metadata");
    }
    keys(&doc, &expected)?;
    let old = number(&doc, "old_epoch")?;
    let floor = number(&doc, "floor")?;
    require(
        number(&doc, "stream")? == u64::from(install.stream)
            && old > 0
            && old < floor
            && floor == install.epoch,
        "wrong seed scope or fence",
    )?;
    let mut m = Manifest {
        store_id: match install.role {
            ReplicaRole::Primary => install.primary.store_id,
            ReplicaRole::Secondary => install.secondary.store_id,
        },
        stream_epoch: Some(StreamEpoch {
            stream: install.stream,
            installed: install.epoch,
            minimum: install.epoch,
        }),
        replica_enrollment: Some(install),
        successor: Some(binding),
        successor_seed_cut: number(&doc, "replay_from")?,
        successor_empty_seed: empty_seed,
        checkpoint: number(&doc, "checkpoint")?,
        replay_from: number(&doc, "replay_from")?,
        next_gen: number(&doc, "next_gen")?,
        next_local: number(&doc, "next_local")?,
        next_file_seq: number(&doc, "next_file_seq")?,
        ..Default::default()
    };
    let parts = doc["parts"].as_array().ok_or("missing seed parts")?;
    let catalogs = doc["catalogs"].as_array().ok_or("missing seed catalogs")?;
    let metadata_only = with_metadata && parts.is_empty() && catalogs.is_empty();
    require(
        m.replay_from > 0 && m.replay_from < u64::MAX,
        "invalid WAL cut",
    )?;
    if empty_seed {
        require(
            parts.is_empty() && catalogs.is_empty(),
            "empty seed has data entries",
        )?;
        require(
            [m.checkpoint, m.next_gen, m.next_local, m.next_file_seq] == [0; 4],
            "empty seed has nonzero watermarks",
        )?;
    } else if !metadata_only {
        require(
            [m.checkpoint, m.next_gen, m.next_local, m.next_file_seq]
                .iter()
                .all(|&n| n > 0 && n < u64::MAX),
            "invalid watermarks",
        )?;
    }
    let mut files = Vec::new();
    let mut total = 0u64;
    for (group, items) in [("parts", parts), ("catalogs", catalogs)] {
        require(
            (empty_seed || metadata_only || !items.is_empty()) && items.len() <= 4096,
            "invalid seed entries",
        )?;
        for row in items {
            let seq = number(row, "seq")?;
            let size = number(row, "size")?;
            total = total.checked_add(size).ok_or("size overflow")?;
            require(size > 0 && total <= MAX_DATA, "invalid file size")?;
            let name = if group == "parts" {
                keys(
                    row,
                    &[
                        "seq",
                        "day",
                        "gen_lo",
                        "gen_hi",
                        "size",
                        "n_samples",
                        "sha256",
                    ],
                )?;
                let n_samples = number(row, "n_samples")?;
                require(n_samples > 0, "empty part")?;
                m.parts.push(PartEntry {
                    seq,
                    size,
                    day: row["day"].as_i64().ok_or("invalid day")?.try_into()?,
                    gen_lo: number(row, "gen_lo")?,
                    gen_hi: number(row, "gen_hi")?,
                    n_samples,
                });
                format!("part-{seq:016x}.cdp")
            } else {
                keys(row, &["seq", "size", "n_series", "sha256"])?;
                let n_series = number(row, "n_series")?;
                require(
                    n_series > 0 && n_series <= m.next_local,
                    "invalid catalog size",
                )?;
                m.catalogs.push(CatalogEntry {
                    seq,
                    size,
                    n_series,
                });
                format!("cat-{seq:016x}.cdc")
            };
            files.push((
                name,
                size,
                digest(row["sha256"].as_str().ok_or("invalid file digest")?)?,
            ));
        }
    }
    if with_metadata {
        let row = &doc["metric_metadata"];
        keys(row, &["size", "sha256"])?;
        let size = number(row, "size")?;
        require(
            size > 0 && size <= metric_metadata::MAX_FILE_BYTES as u64 && size <= MAX_DATA - total,
            "invalid metric metadata size",
        )?;
        let sha256 = digest(row["sha256"].as_str().ok_or("invalid file digest")?)?;
        m.successor_seed_metadata = Some(SeedMetadata { size, sha256 });
        files.push((PORTABLE_METADATA.to_owned(), size, sha256));
    }
    // Reuse all engine manifest invariants, including cross-kind unique sequence numbers.
    Manifest::decode(&m.encode())?;
    require(
        names(&path.join("data"), files.len())? == files.iter().map(|f| f.0.clone()).collect(),
        "unexpected data inventory",
    )?;
    Ok(Seed {
        manifest: m,
        files,
        history: None,
    })
}

fn inspect_history(
    path: &Path,
    contract: ReplicaEnrollment,
    binding: SuccessorBinding,
    raw: Vec<u8>,
    deferred: bool,
) -> Result<Seed> {
    require(
        deferred == (contract.role == ReplicaRole::Secondary),
        "schema 4 requires complete install on the primary or deferred install on the secondary",
    )?;
    let history = HistorySeed::decode(&raw, contract, binding)?;
    let manifest = history.initial_manifest(deferred);
    let mut files = Vec::new();
    for catalog in &history.catalogs {
        let entry = &catalog.entry;
        files.push((
            format!("cat-{:016x}.cdc", entry.seq),
            entry.size,
            catalog.sha256,
        ));
    }
    if let Some(metadata) = manifest.successor_seed_metadata {
        files.push((PORTABLE_METADATA.to_owned(), metadata.size, metadata.sha256));
    }
    let requested: BTreeSet<_> = files.iter().map(|f| f.0.clone()).collect();
    let mut complete = requested.clone();
    for part in history.parts.values() {
        let entry = &part.entry;
        let name = format!("part-{:016x}.cdp", entry.seq);
        complete.insert(name.clone());
        if !deferred {
            files.push((name, entry.size, part.sha256));
        }
    }
    // A deferred install can use the full seed folder or a catalog-only transfer of it.
    let actual = names(&path.join("data"), complete.len())?;
    require(
        actual == complete || (deferred && actual == requested),
        "unexpected data inventory",
    )?;
    Ok(Seed {
        manifest,
        files,
        history: Some((raw, history)),
    })
}

fn create_staged_file(to: &Path) -> Result<File> {
    Ok(OpenOptions::new()
        .create_new(true)
        .write(true)
        .mode(0o600)
        .open(to)?)
}

fn copy_verified(fs: &RealFs, from: &Path, to: &Path, size: u64, expected: [u8; 32]) -> Result<()> {
    let mut input = regular(from)?;
    require(input.metadata()?.len() == size, "seed size mismatch")?;
    let mut out = create_staged_file(to)?;
    let mut h = Sha256::new();
    let mut buf = [0; 65536];
    let mut remaining = size;
    while remaining != 0 {
        let n = remaining.min(buf.len() as u64) as usize;
        input.read_exact(&mut buf[..n])?;
        h.update(&buf[..n]);
        out.write_all(&buf[..n])?;
        remaining -= n as u64;
    }
    require(
        input.read(&mut buf[..1])? == 0 && <[u8; 32]>::from(h.finalize()) == expected,
        "seed contents mismatch",
    )?;
    fs.open(to, Open::READ)?.sync_all()?;
    Ok(())
}

#[cfg(any(target_os = "linux", target_os = "macos"))]
fn publish(from: &Path, to: &Path) -> Result<()> {
    use std::{ffi::CString, os::unix::ffi::OsStrExt};
    let src = CString::new(from.as_os_str().as_bytes())?;
    let dst = CString::new(to.as_os_str().as_bytes())?;
    // Both paths under the already checked private generation parent. Do not replace a winner.
    #[cfg(target_os = "linux")]
    let rc = unsafe {
        libc::syscall(
            libc::SYS_renameat2,
            libc::AT_FDCWD,
            src.as_ptr(),
            libc::AT_FDCWD,
            dst.as_ptr(),
            libc::RENAME_NOREPLACE,
        )
    };
    #[cfg(target_os = "macos")]
    let rc = unsafe { libc::renamex_np(src.as_ptr(), dst.as_ptr(), libc::RENAME_EXCL) };
    if rc != 0 {
        return Err(std::io::Error::last_os_error().into());
    }
    Ok(())
}
#[cfg(not(any(target_os = "linux", target_os = "macos")))]
fn publish(_: &Path, _: &Path) -> Result<()> {
    Err("atomic no-replace directory publish required".into())
}

#[derive(Clone, Copy)]
enum SeedCheck {
    Complete,
    Progressive,
    Partial,
}

impl SeedCheck {
    fn for_install(progressive: bool, role: ReplicaRole) -> Self {
        match (progressive, role) {
            (false, _) => Self::Complete,
            (true, ReplicaRole::Primary) => Self::Progressive,
            (true, ReplicaRole::Secondary) => Self::Partial,
        }
    }
}

fn open(
    root: &Path,
    c: ReplicaEnrollment,
    binding: SuccessorBinding,
    mode: SeedCheck,
) -> Result<Store<RealFs>> {
    let cfg = StoreConfig {
        background: false,
        ..Default::default()
    };
    let open = match mode {
        SeedCheck::Complete => Store::open_successor,
        SeedCheck::Progressive => Store::open_successor_progressive,
        SeedCheck::Partial => Store::open_successor_deferred,
    };
    Ok(open(RealFs::default(), root, cfg, c, binding)?)
}

/// Verify every page of the seed, including typed values, against the catalog and allocation cut.
fn verify_history(data: &Path, manifest: &Manifest, history: Option<&HistorySeed>) -> Result<()> {
    let fs = RealFs::default();
    let mut ids = BTreeSet::new();
    for entry in &manifest.catalogs {
        let path = data.join(format!("cat-{:016x}.cdc", entry.seq));
        let file = fs.open(&path, Open::READ)?;
        let count = catalog::read_all(&file, entry.size, |sid, _| {
            if sid >= manifest.next_local || !ids.insert(sid) {
                return Err(hourwing_engine::Error::corrupt(
                    "invalid seed catalog series ID",
                ));
            }
            Ok(())
        })?;
        require(count == entry.n_series, "seed catalog count differs")?;
    }
    for entry in &manifest.parts {
        let path = data.join(format!("part-{:016x}.cdp", entry.seq));
        let file = fs.open(&path, Open::READ)?;
        let part = Part::open_file(file, entry.seq, Some(entry.size))?;
        let check_series = |sid| {
            if !ids.contains(&sid) {
                return Err(hourwing_engine::Error::corrupt(
                    "seed part references undefined series",
                ));
            }
            Ok(())
        };
        if let Some(history) = history {
            history.parts[&entry.seq].verify(&part, check_series)?;
        } else {
            let count = part.verify_with_series(check_series)?;
            require(count == entry.n_samples, "seed part sample count differs")?;
        }
    }
    Ok(())
}

fn existing_generation(
    src: &Path,
    dst: &Path,
    c: ReplicaEnrollment,
    binding: SuccessorBinding,
    deferred: bool,
) -> Result<bool> {
    match fs::symlink_metadata(dst) {
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(false),
        Err(e) => return Err(e.into()),
        Ok(m) => require(m.is_dir(), "generation must be a directory")?,
    }
    // Reject unrelated destinations before opening a WAL or creating a lock file.
    let m = Manifest::decode(&bounded(&dst.join("MANIFEST"), 16 << 20)?)?;
    require(
        m.replica_enrollment == Some(c)
            && m.successor == Some(binding)
            && (m.successor_progressive && c.role == ReplicaRole::Secondary) == deferred,
        "existing generation has a different contract or binding",
    )?;
    if !m.successor_progressive {
        // A legacy install retry can run after the transfer was discarded. If the
        // authenticated descriptor is still available, disallow a schema-4 downgrade.
        let source_is_progressive =
            bounded(&src.join("seed.json"), successor_history::MAX_DESCRIPTOR)
                .ok()
                .filter(|raw| <[u8; 32]>::from(Sha256::digest(raw)) == binding.seed)
                .and_then(|raw| serde_json::from_slice::<Value>(&raw).ok())
                .is_some_and(|doc| doc["schema"].as_u64() == Some(4));
        require(
            !source_is_progressive,
            "expected an installed progressive successor",
        )?;
    }
    open(
        dst,
        c,
        binding,
        SeedCheck::for_install(m.successor_progressive, c.role),
    )?
    .close()?;
    RealFs::default().sync_dir(dst.parent().ok_or("missing generation parent")?)?;
    Ok(true)
}

fn fresh_stage(parent: &Path) -> Result<PathBuf> {
    let mut random = File::open("/dev/urandom")?;
    loop {
        let mut bytes = [0; 16];
        random.read_exact(&mut bytes)?;
        let stage = parent.join(format!(".rf2-{:032x}", u128::from_le_bytes(bytes)));
        match fs::DirBuilder::new().mode(0o700).create(&stage) {
            Ok(()) => return Ok(stage),
            Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => continue,
            Err(e) => return Err(e.into()),
        }
    }
}

fn write_generation(
    stage: &Path,
    src: &Path,
    seed: &Seed,
    c: ReplicaEnrollment,
    binding: SuccessorBinding,
) -> Result<()> {
    let fs = RealFs::default();
    let data = stage.join("data");
    fs::create_dir(&data)?;
    for (name, size, hash) in &seed.files {
        let input = src.join("data").join(name);
        if name == PORTABLE_METADATA {
            let bytes = bounded(&input, *size)?;
            require(
                bytes.len() as u64 == *size && <[u8; 32]>::from(Sha256::digest(&bytes)) == *hash,
                "seed metric metadata contents mismatch",
            )?;
            let rebound = metric_metadata::rebind_portable(&bytes, seed.manifest.store_id)?;
            let dest = stage.join(metric_metadata::FILE_NAME);
            create_staged_file(&dest)?.write_all(&rebound)?;
            fs.open(&dest, Open::READ)?.sync_all()?;
        } else {
            copy_verified(&fs, &input, &data.join(name), *size, *hash)?;
        }
    }
    verify_history(
        &data,
        &seed.manifest,
        seed.history.as_ref().map(|(_, history)| history),
    )?;
    if let Some((raw, _)) = &seed.history {
        let inventory = stage.join(successor_history::FILE_NAME);
        create_staged_file(&inventory)?.write_all(raw)?;
        fs.open(&inventory, Open::READ)?.sync_all()?;
    }
    fs.sync_dir(&data)?;
    let manifest = stage.join("MANIFEST");
    create_staged_file(&manifest)?.write_all(&seed.manifest.encode())?;
    fs.open(&manifest, Open::READ)?.sync_all()?;
    fs.sync_dir(stage)?;
    open(
        stage,
        c,
        binding,
        SeedCheck::for_install(seed.manifest.successor_progressive, c.role),
    )?
    .close()?;
    fs.sync_dir(stage)?;
    Ok(())
}

fn install(
    src: &Path,
    dst: &Path,
    c: ReplicaEnrollment,
    binding: SuccessorBinding,
    deferred: bool,
) -> Result<()> {
    let parent = dst.parent().ok_or("missing generation parent")?;
    let name = dst
        .file_name()
        .and_then(|x| x.to_str())
        .ok_or("invalid generation name")?;
    require(
        !name.starts_with('.') && parent.is_absolute() && parent.canonicalize()? == parent,
        "require canonical private generation parent",
    )?;
    let meta = fs::symlink_metadata(parent)?;
    require(
        meta.is_dir() && meta.uid() == unsafe { libc::geteuid() } && meta.mode() & 0o077 == 0,
        "require private owned generation parent",
    )?;
    if existing_generation(src, dst, c, binding, deferred)? {
        return Ok(());
    }
    let seed = inspect(src, c, binding, deferred)?;
    let stage = fresh_stage(parent)?;
    let result =
        write_generation(&stage, src, &seed, c, binding).and_then(|()| publish(&stage, dst));
    if let Err(error) = result {
        // Never inspect or delete a previous process's staging directory.
        fs::remove_dir_all(&stage)?;
        if error
            .downcast_ref::<std::io::Error>()
            .is_some_and(|e| e.kind() == std::io::ErrorKind::AlreadyExists)
            && existing_generation(src, dst, c, binding, deferred)?
        {
            return Ok(());
        }
        return Err(error);
    }
    RealFs::default().sync_dir(parent)?;
    Ok(())
}

fn main() -> Result<()> {
    let args: Vec<_> = std::env::args().skip(1).collect();
    if let [mode, path] = args.as_slice() {
        if mode == "bounds" {
            let file = RealFs::default().open(Path::new(path), Open::READ)?;
            let part = Part::open_file(file, 0, None)?;
            let (min_time, max_time) = part.verify_bounds_with_series(|_| Ok(()))?;
            println!(
                "{}",
                serde_json::json!({"min_time": min_time, "max_time": max_time})
            );
            return Ok(());
        }
    }
    let (mode, src, root, contract_path, role, commit, seed) = match args.as_slice() {
        [mode,src,root,c,r,a,b] if matches!(mode.as_str(), "install" | "install-deferred") =>
            (mode.as_str(), Some(PathBuf::from(src)), root, c, r, a, b),
        [mode,root,c,r,a,b] if matches!(mode.as_str(), "check" | "check-progressive" | "check-partial") =>
            (mode.as_str(), None, root, c, r, a, b),
        _ => return Err("install|install-deferred SEED_DIR NEW_GENERATION CONTRACT ROLE CONFIG_SHA SEED_SHA | check|check-progressive|check-partial GENERATION CONTRACT ROLE CONFIG_SHA SEED_SHA | bounds PART_PATH".into())
    };
    let binding = SuccessorBinding {
        committed_config: digest(commit)?,
        seed: digest(seed)?,
    };
    require(binding.valid(), "missing commit or seed digest")?;
    let c = contract(Path::new(contract_path), role)?;
    let root = Path::new(root);
    if let Some(src) = src {
        install(&src, root, c, binding, mode == "install-deferred")?;
    } else {
        File::open(root.parent().ok_or("missing parent")?)?.sync_all()?;
        let mode = match mode {
            "check-progressive" => SeedCheck::Progressive,
            "check-partial" => SeedCheck::Partial,
            _ => SeedCheck::Complete,
        };
        open(root, c, binding, mode)?.close()?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use hourwing::{decode_write_request, WriteProtocol};

    #[test]
    fn seed_checks_typed_pages_and_their_catalog() {
        let tmp = tempfile::tempdir().unwrap();
        let cfg = StoreConfig {
            background: false,
            ..Default::default()
        };
        let store = Store::open(RealFs::default(), tmp.path(), cfg).unwrap();
        let mut raw = Vec::new();
        hourwing_remote::snappy_decompress(
            include_bytes!("../http/write_ack/process_tests/rw2-start.snappy"),
            1 << 20,
            &mut raw,
        )
        .unwrap();
        let mut batch = decode_write_request(WriteProtocol::V2, &raw, None).unwrap();
        let lsn = store.ingest(&mut batch).unwrap().unwrap();
        store.wait_durable(lsn).unwrap();
        assert!(store.checkpoint().unwrap());
        let parts = store.persisted_parts();
        assert_eq!(parts.len(), 1);
        assert_eq!(
            (
                parts[0].version,
                parts[0].num_float_samples,
                parts[0].num_histogram_samples
            ),
            (3, 1, 2)
        );
        store.close().unwrap();
        drop(store);

        let data = tmp.path().join("data");
        let mut manifest =
            Manifest::decode(&fs::read(tmp.path().join("MANIFEST")).unwrap()).unwrap();
        verify_history(&data, &manifest, None).unwrap();
        manifest.catalogs.clear();
        assert!(verify_history(&data, &manifest, None)
            .unwrap_err()
            .to_string()
            .contains("undefined series"));
    }
}
