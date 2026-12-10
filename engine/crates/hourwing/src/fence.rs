//! Durable checkpoint and write fence for an offline RF2 secondary.
use crate::shards::{CONTROL, LAYOUT};
use hourwing_engine::manifest::Manifest;
use hourwing_engine::store::{ReplicaEnrollment, ReplicaRole, Store, StoreConfig};
use hourwing_engine::Error;
use hourwing_faultfs::RealFs;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::{fs, io, path::Path};

pub fn fixed_secondary(root: &Path, old: ReplicaEnrollment, floor: u64) -> Result<Value, Error> {
    let root = root
        .canonicalize()
        .map_err(|e| Error::io("resolve source disk", e))?;
    // Sharded ingress publishes intent outside the disk before touching either copy.
    // Even a cleanly openable disk can contain only part of a pending HTTP request.
    for ancestor in root.ancestors() {
        for name in [LAYOUT, CONTROL] {
            match fs::symlink_metadata(ancestor.join(name)) {
                Ok(_) => {
                    return Err(Error::invalid(
                        "use fence --shard-dir for a local shard disk",
                    ))
                }
                Err(e) if e.kind() == io::ErrorKind::NotFound => {}
                Err(e) => return Err(Error::io("check source coverage ownership", e)),
            }
        }
    }
    checkpoint_and_fence(&root, old, floor, |_, _| Ok(()))
}

pub(crate) fn checkpoint_and_fence(
    root: &Path,
    old: ReplicaEnrollment,
    floor: u64,
    validate: impl FnOnce(&Manifest, usize) -> Result<(), Error>,
) -> Result<Value, Error> {
    if old.role != ReplicaRole::Secondary || floor <= old.epoch {
        return Err(Error::invalid(
            "fence requires the old secondary and a floor above its epoch",
        ));
    }
    let config = StoreConfig {
        background: false,
        ..StoreConfig::default()
    };
    let store = Store::open_replica(RealFs::default(), root, config, old)?;
    store.checkpoint()?;
    // A fence with no new sample data is synced in WAL. Keep the portable cut at
    // the manifest's data prefix and report the WAL durability position separately.
    let raw =
        fs::read(root.join("MANIFEST")).map_err(|e| Error::io("read checkpointed MANIFEST", e))?;
    let manifest = Manifest::decode(&raw)?;
    let stats = store.stats();
    if stats.replay_from != manifest.replay_from
        || stats.durable_lsn < manifest.replay_from
        || stats.staged_rows != 0
        || stats.mem_generations != 0
    {
        return Err(Error::corrupt(
            "source does not have a durable checkpoint cut",
        ));
    }
    let metadata_bytes = store.metric_metadata()?.bytes();
    validate(&manifest, metadata_bytes)?;
    store.fence_stream(old.stream, floor)?;
    let fenced = store.stats();
    if store.check_stream_epoch(old.stream, old.epoch).is_ok()
        || store.check_stream_epoch(old.stream, floor).is_ok()
        || fenced.durable_lsn != fenced.next_lsn
    {
        return Err(Error::corrupt(
            "fence did not leave an inactive, fully synced source",
        ));
    }
    store.close()?;
    let receipts: Vec<_> = manifest
        .replica_receipts
        .iter()
        .map(|receipt| {
            json!({
                "sequence": receipt.batch.key.sequence,
                "sha256": hex(&receipt.batch.digest),
                "last_lsn": receipt.last_lsn,
            })
        })
        .collect();
    Ok(json!({
        "stream": old.stream,
        "installed": old.epoch,
        "minimum": floor,
        "role": "secondary",
        "store_id": store.store_id(),
        "checkpoint": manifest.checkpoint,
        "cut": manifest.replay_from,
        "replay_from": manifest.replay_from,
        "manifest_sha256": hex(&Sha256::digest(raw)),
        "durable_exclusive": fenced.durable_lsn,
        "metadata_bytes": metadata_bytes,
        "receipts": receipts,
    }))
}

pub(crate) fn hex(bytes: &[u8]) -> String {
    use std::fmt::Write;
    let mut result = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        write!(&mut result, "{byte:02x}").unwrap();
    }
    result
}

#[cfg(test)]
mod tests {
    use super::*;
    use hourwing_engine::replica_batch::{ReplicaBatch, ReplicaKey, ReplicaMember};
    use hourwing_engine::store::Batch;

    #[test]
    fn fixed_fence_reports_the_original_receipt_and_synced_wal_cut() {
        let base = tempfile::tempdir().unwrap();
        let root = base.path().join("secondary");
        let old = ReplicaEnrollment {
            stream: 3,
            epoch: 7,
            role: ReplicaRole::Secondary,
            primary: ReplicaMember {
                node: 11,
                incarnation: 2,
                store_id: 101,
            },
            secondary: ReplicaMember {
                node: 22,
                incarnation: 4,
                store_id: 202,
            },
        };
        let config = StoreConfig {
            background: false,
            ..StoreConfig::default()
        };
        let store = Store::create_replica(RealFs::default(), &root, config, old).unwrap();
        let mut batch = Batch::default();
        batch.push_series(
            [(b"__name__".as_slice(), b"fixture".as_slice())],
            [(1000, 4.0)],
        );
        let key = ReplicaKey {
            primary: old.primary,
            secondary: old.secondary,
            stream: old.stream,
            epoch: old.epoch,
            sequence: 1,
        };
        let digest = [8; 32];
        let lsn = store
            .ingest_replica(&mut batch, ReplicaBatch { key, digest })
            .unwrap();
        store.wait_durable(lsn).unwrap();
        drop(store);

        let proof = fixed_secondary(&root, old, 8).unwrap();
        assert_eq!(proof["store_id"], old.secondary.store_id);
        assert_eq!(proof["cut"], lsn + 1);
        assert_eq!(proof["durable_exclusive"], lsn + 2);
        assert_eq!(
            proof["receipts"],
            json!([{ "sequence": 1, "sha256": hex(&digest), "last_lsn": lsn }])
        );
        assert_eq!(fixed_secondary(&root, old, 8).unwrap(), proof);
    }
}
