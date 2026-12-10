//! Supervisor-selected, loopback-only inspection and offline secondary fencing.
use hourwing::shards::ShardSet;
use hourwing_engine::replica_batch::ReplicaMember;
use hourwing_engine::store::{
    ReplicaEnrollment, ReplicaRole, Store, StoreConfig, SuccessorBinding,
};
use hourwing_faultfs::{LockGuard, RealFs};
use std::error::Error;
use std::fs::{self, File, OpenOptions};
use std::io::{self, Write};
use std::net::SocketAddr;
use std::os::unix::fs::OpenOptionsExt;
use std::path::{Path, PathBuf};
use std::sync::Arc;

type Result<T> = std::result::Result<T, Box<dyn Error>>;

fn contract(path: &Path, role: &str) -> Result<ReplicaEnrollment> {
    let role = match role {
        "primary" => ReplicaRole::Primary,
        "secondary" => ReplicaRole::Secondary,
        _ => return Err("role must be primary or secondary".into()),
    };
    let words = fs::read_to_string(path)?
        .split_whitespace()
        .map(str::parse::<u64>)
        .collect::<std::result::Result<Vec<_>, _>>()?;
    let [stream, epoch, a, ai, ad, b, bi, bd] = words[..] else {
        return Err("expected eight contract words: stream epoch primary-node incarnation disk secondary-node incarnation disk".into());
    };
    let member = |node, incarnation, store_id| ReplicaMember {
        node,
        incarnation,
        store_id,
    };
    Ok(ReplicaEnrollment {
        stream: stream.try_into()?,
        epoch,
        role,
        primary: member(a, ai, ad),
        secondary: member(b, bi, bd),
    })
}

fn digest(word: &str) -> Result<[u8; 32]> {
    if word.len() != 64
        || !word
            .bytes()
            .all(|c| c.is_ascii_digit() || (b'a'..=b'f').contains(&c))
    {
        return Err("expected a SHA-256 of 64 lowercase hex characters".into());
    }
    let mut digest = [0; 32];
    for (i, byte) in digest.iter_mut().enumerate() {
        *byte = u8::from_str_radix(&word[i * 2..i * 2 + 2], 16)?;
    }
    Ok(digest)
}

pub fn fence(args: impl Iterator<Item = String>) -> Result<()> {
    let args: Vec<_> = args.collect();
    let proof = if let [mode, root, shard, floor] = args.as_slice() {
        if mode != "--shard-dir" {
            crate::usage();
        }
        ShardSet::fence_secondary(Path::new(root), shard.parse()?, floor.parse()?)?
    } else if args.len() == 8 {
        let mut dir = None;
        let mut old = None;
        let mut role = None;
        let mut floor = None;
        for pair in args.chunks_exact(2) {
            let slot = match pair[0].as_str() {
                "--data-dir" => &mut dir,
                "--contract" => &mut old,
                "--role" => &mut role,
                "--floor" => &mut floor,
                _ => crate::usage(),
            };
            if slot.replace(pair[1].as_str()).is_some() {
                crate::usage();
            }
        }
        let (Some(dir), Some(old), Some(role), Some(floor)) = (dir, old, role, floor) else {
            crate::usage();
        };
        let old = contract(Path::new(old), role)?;
        hourwing::fence::fixed_secondary(Path::new(dir), old, floor.parse()?)?
    } else {
        crate::usage();
    };
    let mut out = io::stdout().lock();
    serde_json::to_writer(&mut out, &proof)?;
    writeln!(out)?;
    out.flush()?;
    Ok(())
}

#[derive(Default)]
pub struct SuccessorArgs {
    pub dir: Option<PathBuf>,
    pub contract: Option<PathBuf>,
    pub role: Option<String>,
    pub config_sha: Option<String>,
    pub seed_sha: Option<String>,
}

impl SuccessorArgs {
    pub fn requested(&self) -> bool {
        self.dir.is_some()
            || self.contract.is_some()
            || self.role.is_some()
            || self.config_sha.is_some()
            || self.seed_sha.is_some()
    }

    pub fn serve(self, listen: &str, threads: usize) -> Result<()> {
        let Self {
            dir: Some(dir),
            contract: Some(contract_path),
            role: Some(role),
            config_sha: Some(config_sha),
            seed_sha: Some(seed_sha),
        } = self
        else {
            crate::usage();
        };
        let listen: SocketAddr = listen.parse()?;
        if !listen.ip().is_loopback() {
            return Err("successor inspection requires a loopback IP address".into());
        }
        let enrollment = contract(&contract_path, &role)?;
        let binding = SuccessorBinding {
            committed_config: digest(&config_sha)?,
            seed: digest(&seed_sha)?,
        };
        let (store, _source_lock) = ColdCopy::new(&dir)?.open(enrollment, binding)?;
        eprintln!(
            "hourwing: offline single-replica inspection of {} (stream {}, epoch {}, role {})",
            dir.display(),
            enrollment.stream,
            enrollment.epoch,
            role
        );
        // Store::close checkpoints. Drop releases this read session without calling it.
        Ok(crate::runtime(threads)
            .block_on(crate::http::serve_successor(Arc::new(store), listen))?)
    }
}

struct ColdCopy {
    scratch: tempfile::TempDir,
    source_lock: LockGuard,
}

fn read_regular(path: &Path) -> io::Result<File> {
    let file = OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
        .open(path)?;
    if !file.metadata()?.is_file() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("expected regular file {}", path.display()),
        ));
    }
    Ok(file)
}

fn copy_file(from: &Path, to: &Path) -> io::Result<()> {
    io::copy(&mut read_regular(from)?, &mut File::create_new(to)?)?;
    Ok(())
}

impl ColdCopy {
    fn new(root: &Path) -> Result<Self> {
        if !fs::symlink_metadata(root)?.is_dir() {
            return Err("expected installed successor directory".into());
        }
        let source_lock = LockGuard::try_exclusive(read_regular(&root.join("LOCK"))?)
            .map_err(|e| format!("lock installed successor {}: {e}", root.display()))?;
        for name in ["data", "wal"] {
            if !fs::symlink_metadata(root.join(name))?.is_dir() {
                return Err(
                    format!("expected real {name} directory in installed successor").into(),
                );
            }
        }
        // Store::open_successor opens an active WAL and can clean up a recovered
        // tail. Give recovery a private byte copy, keeping the installed directory
        // locked and its files read-only for the life of the HTTP server.
        let temp_parent = std::env::temp_dir().canonicalize()?;
        if temp_parent.starts_with(root.canonicalize()?) {
            return Err("temporary directory must be outside the installed successor".into());
        }
        let scratch = tempfile::Builder::new()
            .prefix("hourwing-successor-read-")
            .tempdir_in(temp_parent)?;
        for entry in fs::read_dir(root)? {
            let entry = entry?;
            let name = entry.file_name();
            let target = scratch.path().join(&name);
            if name == "LOCK" {
                continue;
            }
            if (name == "data" || name == "wal") && entry.file_type()?.is_dir() {
                fs::create_dir(&target)?;
                for file in fs::read_dir(entry.path())? {
                    let file = file?;
                    copy_file(&file.path(), &target.join(file.file_name()))?;
                }
            } else {
                copy_file(&entry.path(), &target)?;
            }
        }
        Ok(Self {
            scratch,
            source_lock,
        })
    }

    fn open(
        self,
        enrollment: ReplicaEnrollment,
        binding: SuccessorBinding,
    ) -> Result<(Store<RealFs>, LockGuard)> {
        let config = StoreConfig {
            background: false,
            // Leave replayed rows in memory, even if the WAL exceeds normal seal
            // thresholds. The engine checkpoints automatically after a sealed replay.
            seal_rows: usize::MAX,
            checkpoint_bytes: usize::MAX,
            ..StoreConfig::default()
        };
        let store = Store::open_successor(
            RealFs::default(),
            self.scratch.path(),
            config,
            enrollment,
            binding,
        )?;
        store.check_stream_epoch(enrollment.stream, enrollment.epoch)?;
        // Reads use the recovered catalog in memory and the open part handles.
        // Remove scratch names before listening so an abrupt stop leaves no copy.
        self.scratch.close()?;
        Ok((store, self.source_lock))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use hourwing_engine::manifest::Manifest;
    use hourwing_engine::metric_metadata::Updates;
    use hourwing_engine::query::parse_selector;
    use hourwing_engine::replica_batch::{ReplicaBatch, ReplicaKey};
    use hourwing_engine::store::Batch;
    use std::collections::BTreeMap;

    #[test]
    fn successor_cold_read_checks_binding_role_and_replayed_fence_without_touching_source() {
        let base = tempfile::tempdir().unwrap();
        let root = base.path().join("installed");
        let path = base.path().join("contract");
        fs::write(&path, "3 8 22 4 202 33 5 303\n").unwrap();
        let enrolled = contract(&path, "secondary").unwrap();
        let pins = SuccessorBinding {
            committed_config: [1; 32],
            seed: [2; 32],
        };
        let config = || StoreConfig {
            background: false,
            ..StoreConfig::default()
        };
        let old = Store::create_replica(RealFs::default(), &root, config(), enrolled).unwrap();
        let key = ReplicaKey {
            stream: enrolled.stream,
            epoch: enrolled.epoch,
            sequence: 1,
            primary: enrolled.primary,
            secondary: enrolled.secondary,
        };
        let mut batch = Batch::default();
        batch.push_series(
            [(b"__name__".as_slice(), b"sample_metric".as_slice())],
            [(1000, 3.0)],
        );
        let lsn = old
            .ingest_replica(
                &mut batch,
                ReplicaBatch {
                    key,
                    digest: [3; 32],
                },
            )
            .unwrap();
        old.wait_durable(lsn).unwrap();
        let mut updates = Updates::default();
        updates.push(hourwing_remote::MetricMetadata {
            family: "sample_metric",
            kind: "gauge",
            help: "sample help",
            unit: "seconds",
        });
        old.record_metric_metadata(&updates).unwrap();
        old.close().unwrap();
        drop(old);

        let manifest_path = root.join("MANIFEST");
        let mut manifest = Manifest::decode(&fs::read(&manifest_path).unwrap()).unwrap();
        manifest.successor = Some(pins);
        manifest.successor_seed_cut = manifest.replay_from;
        manifest.replica_receipts.clear();
        fs::write(&manifest_path, manifest.encode()).unwrap();
        let inventory = || {
            let mut files = BTreeMap::new();
            for dir in [root.clone(), root.join("data"), root.join("wal")] {
                for entry in fs::read_dir(dir).unwrap() {
                    let path = entry.unwrap().path();
                    if path.is_file() {
                        files.insert(path.clone(), fs::read(path).unwrap());
                    }
                }
            }
            files
        };
        let before = inventory();
        let cold = |enrollment, binding| ColdCopy::new(&root).unwrap().open(enrollment, binding);
        assert!(cold(
            ReplicaEnrollment {
                role: ReplicaRole::Primary,
                ..enrolled
            },
            pins
        )
        .is_err());
        assert!(cold(
            enrolled,
            SuccessorBinding {
                committed_config: [4; 32],
                ..pins
            }
        )
        .is_err());
        assert!(cold(
            enrolled,
            SuccessorBinding {
                seed: [4; 32],
                ..pins
            }
        )
        .is_err());
        assert_eq!(inventory(), before);
        let (store, lock) = cold(enrolled, pins).unwrap();
        assert!(!store.root().exists());
        assert!(ColdCopy::new(&root).is_err());
        let mut samples = Vec::new();
        let selector = parse_selector("sample_metric").unwrap();
        store
            .export(&selector, 0, 1000, |_, timestamps, values| {
                samples.extend(timestamps.iter().copied().zip(values.iter().copied()));
                Ok(())
            })
            .unwrap();
        assert_eq!(samples, [(1000, 3.0)]);
        assert_eq!(
            store.metric_metadata().unwrap().families()["sample_metric"][0].help,
            "sample help"
        );
        drop(store);
        drop(lock);
        assert_eq!(inventory(), before);

        let active =
            Store::open_successor(RealFs::default(), &root, config(), enrolled, pins).unwrap();
        active
            .fence_stream(enrolled.stream, enrolled.epoch + 1)
            .unwrap();
        drop(active);
        let fenced = inventory();
        assert_eq!(fenced[&manifest_path], before[&manifest_path]);
        assert!(cold(enrolled, pins).is_err());
        assert_eq!(inventory(), fenced);
    }
}
