use super::{read_file, Fingerprint, LAYOUT};
use crate::receipts::Instance;
use crate::replica::local::request_sequence;
use crate::replica::{Installation, Member};
use hourwing_engine::replica_batch::MAX_REPLICA_RECEIPTS;
use hourwing_engine::store::SuccessorBinding;
use hourwing_engine::Error;
use hourwing_faultfs::RealFs;
use serde::Deserialize;
use serde_json::value::RawValue;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::collections::BTreeSet;
use std::path::Path;

pub(super) const LAYOUT_FORMAT: u64 = 1;
pub(super) const SLOT_COUNT: usize = 4096;
pub(super) const SHARD_SPLIT: usize = SLOT_COUNT / 2;
pub(super) const EPOCH: u64 = 1;
const SUCCESSOR_EPOCH: u64 = 2;
// Two histories of 1,024 quoted 64-byte hashes, plus layout fields and whitespace.
const MAX_LAYOUT_BYTES: u64 = 192 * 1024;

pub(super) struct Layout {
    pub ids: [u64; 4],
    pub successors: [Option<Successor>; 2],
}

pub(super) struct Successor {
    pub install: Installation,
    pub binding: SuccessorBinding,
    pub cut: u64,
    pub covered: BTreeSet<Fingerprint>,
    pub progressive: bool,
    inherited_tail: Option<Fingerprint>,
}

impl Successor {
    pub fn local_anchor(
        &self,
        committed: Option<Fingerprint>,
    ) -> Result<Option<Fingerprint>, Error> {
        match committed {
            digest if digest == self.inherited_tail => Ok(None),
            Some(digest) if !self.covered.contains(&digest) => Ok(Some(digest)),
            _ => Err(Error::corrupt(
                "committed shard anchor disagrees with successor coverage",
            )),
        }
    }
}

#[derive(Deserialize)]
struct LayoutRecord {
    format: u64,
    routing: Value,
    store_ids: [u64; 4],
    successors: Option<[Option<Box<RawValue>>; 2]>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct SuccessorRecord {
    epoch: u64,
    primary: [u64; 3],
    secondary: [u64; 3],
    config_sha256: String,
    seed_sha256: String,
    covered: Vec<String>,
    genesis_sha256: String,
    cut: u64,
    #[serde(default, deserialize_with = "present_schema")]
    seed_schema: Option<u64>,
}

fn present_schema<'de, D: serde::Deserializer<'de>>(input: D) -> Result<Option<u64>, D::Error> {
    u64::deserialize(input).map(Some)
}

fn digest(word: &str) -> Result<Fingerprint, Error> {
    let invalid = || Error::corrupt("expected 64 lowercase hex characters for a shard digest");
    if word.len() != 64
        || !word
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
    {
        return Err(invalid());
    }
    let mut digest = [0; 32];
    for (i, byte) in digest.iter_mut().enumerate() {
        *byte = u8::from_str_radix(&word[2 * i..2 * i + 2], 16).map_err(|_| invalid())?;
    }
    Ok(digest)
}

fn member([node, incarnation, store_id]: [u64; 3]) -> Member {
    Member {
        instance: Instance { node, incarnation },
        store_id,
    }
}

impl SuccessorRecord {
    fn read(raw: &RawValue, shard: usize, ids: [u64; 4]) -> Result<Successor, Error> {
        if !raw.get().starts_with('{') {
            return Err(Error::corrupt("expected a shard successor record object"));
        }
        let record: Self = serde_json::from_str(raw.get())
            .map_err(|error| Error::corrupt(format!("invalid shard successor record: {error}")))?;
        record.validate(shard, ids)
    }

    fn config_digest(&self, shard: usize) -> Fingerprint {
        let proposal_member = |[node, incarnation, store]: [u64; 3]| json!({ "incarnation": incarnation, "node": node, "store": store });
        // serde_json's sorted object keys and compact serialization match the local
        // voter's canonical ASCII JSON. Only fixed keys, hex strings, and integers occur.
        let mut proposal = json!({
            "covered": self.covered,
            "cut": self.cut,
            "genesis_sha256": self.genesis_sha256,
            "new_epoch": self.epoch,
            "old_epoch": EPOCH,
            "primary": proposal_member(self.primary),
            "replica": proposal_member(self.secondary),
            "root_sha256": self.seed_sha256,
            "stream": shard,
        });
        if let Some(schema) = self.seed_schema {
            proposal["seed_schema"] = json!(schema);
        }
        let mut hash = Sha256::new();
        hash.update(proposal.to_string());
        hash.update(b"\n");
        hash.finalize().into()
    }

    fn validate(self, shard: usize, ids: [u64; 4]) -> Result<Successor, Error> {
        let primary = member(self.primary);
        let secondary = member(self.secondary);
        if self.seed_schema.is_some_and(|schema| schema != 4) {
            return Err(Error::corrupt("unsupported shard successor seed schema"));
        }
        if self.epoch != SUCCESSOR_EPOCH
            || primary != installation(shard, ids).secondary
            || secondary.instance
                != (Instance {
                    node: 5 + shard as u64,
                    incarnation: 1,
                })
            || secondary.store_id == 0
            || ids.contains(&secondary.store_id)
        {
            return Err(Error::corrupt(
                "invalid shard successor epoch or membership",
            ));
        }
        let binding = SuccessorBinding {
            committed_config: digest(&self.config_sha256)?,
            seed: digest(&self.seed_sha256)?,
        };
        if !binding.valid() {
            return Err(Error::corrupt("empty shard successor commitment"));
        }
        if self.covered.len() > MAX_REPLICA_RECEIPTS {
            return Err(Error::corrupt("oversized shard successor receipt history"));
        }
        digest(&self.genesis_sha256)?;
        if self.cut == 0 {
            return Err(Error::corrupt("invalid shard successor replay cut"));
        }
        if self.config_digest(shard) != binding.committed_config {
            return Err(Error::corrupt(
                "shard successor proposal does not match the config digest",
            ));
        }
        let mut covered = BTreeSet::new();
        let mut sequences = BTreeSet::new();
        let mut inherited_tail = None;
        for word in self.covered {
            let digest = digest(&word)?;
            if !covered.insert(digest) || !sequences.insert(request_sequence(digest)) {
                return Err(Error::corrupt(
                    "duplicate key in shard successor receipt history",
                ));
            }
            inherited_tail = Some(digest);
        }
        Ok(Successor {
            install: Installation {
                stream: shard as u32,
                epoch: self.epoch,
                primary,
                secondary,
            },
            binding,
            cut: self.cut,
            covered,
            progressive: self.seed_schema == Some(4),
            inherited_tail,
        })
    }
}

pub(super) fn installation(shard: usize, ids: [u64; 4]) -> Installation {
    let old_member = |index: usize| member([index as u64 + 1, 1, ids[index]]);
    Installation {
        stream: shard as u32,
        epoch: EPOCH,
        primary: old_member(shard * 2),
        secondary: old_member(shard * 2 + 1),
    }
}

pub(super) fn valid_ids(ids: [u64; 4]) -> bool {
    ids.iter()
        .enumerate()
        .all(|(index, id)| *id != 0 && !ids[..index].contains(id))
}

pub(super) fn routing_identity() -> Value {
    json!({
        "hash": "xxh3-128",
        "label_bytes": "canonical-name-ff-value-ff-v1",
        "slots": SLOT_COUNT,
        "shard_starts": [0, SHARD_SPLIT],
    })
}

pub(super) fn read_layout(fs: &RealFs, root: &Path) -> Result<Layout, Error> {
    let raw = read_file(fs, &root.join(LAYOUT), MAX_LAYOUT_BYTES)?;
    let incompatible = || Error::corrupt("incompatible shard layout format or routing identity");
    if raw.iter().find(|byte| !byte.is_ascii_whitespace()) != Some(&b'{') {
        return Err(incompatible());
    }
    let layout: LayoutRecord = serde_json::from_slice(&raw)
        .map_err(|error| Error::corrupt(format!("incompatible shard layout: {error}")))?;
    if layout.routing != routing_identity() {
        return Err(incompatible());
    }
    let ids = layout.store_ids;
    if !valid_ids(ids) {
        return Err(Error::corrupt(
            "shard layout requires four distinct nonzero store IDs",
        ));
    }
    let successors = match (layout.format, layout.successors) {
        (LAYOUT_FORMAT, None) if raw.len() <= 4096 => [None, None],
        (SUCCESSOR_EPOCH, Some([left, right])) => [
            left.as_deref()
                .map(|record| SuccessorRecord::read(record, 0, ids))
                .transpose()?,
            right
                .as_deref()
                .map(|record| SuccessorRecord::read(record, 1, ids))
                .transpose()?,
        ],
        _ => return Err(incompatible()),
    };
    if let [Some(left), Some(right)] = &successors {
        if left.install.secondary.store_id == right.install.secondary.store_id {
            return Err(Error::corrupt("duplicate shard successor store ID"));
        }
    }
    Ok(Layout { ids, successors })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn layout_bounds_each_of_the_two_inherited_histories() {
        let root = tempfile::tempdir().unwrap();
        let path = root.path().join(LAYOUT);
        let slot = |shard: usize, count: usize| {
            let id = [22, 44][shard];
            let record = SuccessorRecord {
                epoch: 2,
                primary: [2 + 2 * shard as u64, 1, id],
                secondary: [5 + shard as u64, 1, 55 + shard as u64],
                config_sha256: String::new(),
                seed_sha256: "ab".repeat(32),
                genesis_sha256: "bc".repeat(32),
                covered: (2..count + 2)
                    .map(|n| format!("{n:016x}{}", "0".repeat(48)))
                    .collect(),
                cut: 3000,
                seed_schema: None,
            };
            json!({
                "epoch": record.epoch, "primary": record.primary, "secondary": record.secondary,
                "config_sha256": crate::fence::hex(&record.config_digest(shard)),
                "seed_sha256": record.seed_sha256, "genesis_sha256": record.genesis_sha256,
                "covered": record.covered, "cut": record.cut,
            })
        };
        let mut layout = json!({
            "format": 2, "routing": routing_identity(), "store_ids": [11, 22, 33, 44],
            "successors": [slot(0, MAX_REPLICA_RECEIPTS), slot(1, MAX_REPLICA_RECEIPTS)],
        });
        std::fs::write(&path, serde_json::to_vec_pretty(&layout).unwrap()).unwrap();
        let opened = read_layout(&RealFs::default(), root.path()).unwrap();
        assert!(opened
            .successors
            .iter()
            .all(|record| { record.as_ref().unwrap().covered.len() == MAX_REPLICA_RECEIPTS }));
        layout["successors"][0] = slot(0, MAX_REPLICA_RECEIPTS + 1);
        std::fs::write(path, serde_json::to_vec_pretty(&layout).unwrap()).unwrap();
        let error = read_layout(&RealFs::default(), root.path()).err().unwrap();
        assert!(error
            .to_string()
            .contains("oversized shard successor receipt history"));
    }
}
