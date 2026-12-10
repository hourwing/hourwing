use super::{shard_for, unavailable, Control, Disk, LocalPair, ShardSet};
use hourwing_engine::metric_metadata::{record_bytes, Catalog, Updates, MAX_CATALOG_BYTES};
use hourwing_engine::Error;
use sha2::{Digest, Sha256};
use std::sync::{Arc, Mutex, Weak};

#[derive(Default)]
pub(super) struct CatalogAgreement(Mutex<Option<[Weak<Catalog>; 2]>>);

impl CatalogAgreement {
    // Callers capture both immutable snapshots under the shard coverage lock.
    fn agrees(&self, copies: &[Arc<Catalog>; 2]) -> Result<bool, Error> {
        let mut verified = self.0.lock().map_err(|_| Error::Closed)?;
        if verified.as_ref().is_some_and(|previous| {
            previous
                .iter()
                .zip(copies)
                .all(|(old, current)| std::ptr::eq(old.as_ptr(), Arc::as_ptr(current)))
        }) {
            return Ok(true);
        }
        let [primary, secondary] = copies;
        if primary != secondary {
            return Ok(false);
        }
        // Weak references prevent pointer reuse without retaining old catalog contents.
        *verified = Some([Arc::downgrade(primary), Arc::downgrade(secondary)]);
        Ok(true)
    }
}

pub(crate) fn owner(family: &str) -> usize {
    shard_for(&[(b"__name__", family.as_bytes())])
}

fn snapshots(shard: usize, [primary, secondary]: [&Disk; 2]) -> Result<[Arc<Catalog>; 2], Error> {
    let read = |store: &Disk| {
        store
            .metric_metadata()
            .map_err(|error| unavailable(format!("shard {shard} metadata unavailable: {error}")))
    };
    Ok([read(primary)?, read(secondary)?])
}

fn divergent(shard: usize) -> Error {
    unavailable(format!("shard {shard} metadata catalogs disagree"))
}

fn committed_size_mismatch(shard: usize) -> Error {
    unavailable(format!(
        "shard {shard} metadata byte count disagrees with committed coverage"
    ))
}

pub(crate) fn fingerprint(catalog: &Catalog) -> [u8; 32] {
    let mut hash = Sha256::new();
    hash.update(b"hourwing-shard-metadata-v1");
    for (family, entries) in catalog.families() {
        hash.update((entries.len() as u64).to_be_bytes());
        for entry in entries {
            for field in [family.as_str(), entry.kind, &entry.help, &entry.unit] {
                hash.update((field.len() as u64).to_be_bytes());
                hash.update(field.as_bytes());
            }
        }
    }
    hash.finalize().into()
}

pub(super) fn validate_member(shard: usize, store: &Disk, control: Control) -> Result<(), Error> {
    let catalog = store.metric_metadata()?;
    let committed = control.metadata_bytes[shard];
    if catalog.bytes() != committed {
        return Err(committed_size_mismatch(shard));
    }
    if control.proofs[shard].is_some_and(|proof| proof.metadata != fingerprint(&catalog)) {
        return Err(divergent(shard));
    }
    Ok(())
}

pub(super) fn validate_successor(
    shard: usize,
    pair: &LocalPair,
    control: Control,
) -> Result<(), Error> {
    let [primary, secondary] = snapshots(shard, [&pair.primary, &pair.secondary])?;
    let committed = control.metadata_bytes[shard];
    let retrying = control.pending.is_some();
    if secondary.bytes() < committed || (!retrying && secondary.bytes() != committed) {
        return Err(committed_size_mismatch(shard));
    }
    if primary != secondary {
        let primary_extends_secondary = secondary.families().iter().all(|(family, entries)| {
            primary
                .families()
                .get(family)
                .is_some_and(|new| new.starts_with(entries))
        });
        if !retrying
            || secondary.bytes() != committed
            || primary.bytes() <= committed
            || !primary_extends_secondary
        {
            return Err(divergent(shard));
        }
    }
    Ok(())
}

pub(crate) fn remaining([left, right]: [usize; 2]) -> Result<usize, Error> {
    // Charge each record once across the two owners, regardless of replication.
    MAX_CATALOG_BYTES
        .checked_sub(left)
        .and_then(|remaining| remaining.checked_sub(right))
        .ok_or_else(|| unavailable("shard metadata exceeds the global catalog limit"))
}

fn admit(
    updates: &Updates,
    catalogs: &mut [Option<Arc<Catalog>>; 2],
    bytes: [usize; 2],
) -> Result<[Updates; 2], Error> {
    let mut admitted = [Updates::default(), Updates::default()];
    let mut bytes = remaining(bytes)?;
    for record in updates.iter() {
        let shard = owner(record.family);
        let catalog = catalogs[shard]
            .as_mut()
            .ok_or_else(|| unavailable(format!("shard {shard} metadata coverage unavailable")))?;
        if catalog.can_admit(record, bytes) {
            Arc::make_mut(catalog).insert(record);
            admitted[shard].push(record);
            bytes -= record_bytes(record);
        }
    }
    Ok(admitted)
}

impl ShardSet {
    /// Capture both shard catalogs at one committed coverage cut.
    pub fn metric_metadata(&self) -> Result<[Arc<Catalog>; 2], Error> {
        let coverage = self.coverage.read().map_err(|_| Error::Closed)?;
        coverage.check_committed()?;
        let committed = |shard: usize| {
            let control = coverage.control;
            if self.progressive_successor(shard).is_some() {
                return self
                    .select_read_store(shard, &[], control)?
                    .metric_metadata();
            }
            let pair = self.available_pair(shard)?;
            let copies = snapshots(shard, [&pair.primary, &pair.secondary])?;
            if !self.metadata_agreement[shard].agrees(&copies)? {
                return Err(divergent(shard));
            }
            let [primary, _] = copies;
            if primary.bytes() != control.metadata_bytes[shard] {
                return Err(committed_size_mismatch(shard));
            }
            Ok(primary)
        };
        Ok([committed(0)?, committed(1)?])
    }

    // Called under the coverage write lock before publishing any part of the request.
    pub(super) fn prepare_metadata(
        &self,
        updates: &Updates,
        control: Control,
    ) -> Result<([Updates; 2], [usize; 2]), Error> {
        let mut bytes = control.metadata_bytes;
        if updates.is_empty() {
            return Ok(([Updates::default(), Updates::default()], bytes));
        }
        let retrying = control.pending.is_some();
        let mut expected = [None, None];
        let mut repair = [None, None];
        for record in updates.iter() {
            let shard = owner(record.family);
            if expected[shard].is_some() {
                continue;
            }
            let pair = self.available_pair(shard)?;
            if let Some(successor) = self.progressive_successor(shard) {
                super::progressive::validate_pair(pair, successor, control)?;
            }
            let copies = snapshots(shard, [&pair.primary, &pair.secondary])?;
            let agrees = self.metadata_agreement[shard].agrees(&copies)?;
            let [primary, secondary] = copies;
            let committed = control.metadata_bytes[shard];
            if !agrees && (!retrying || secondary.bytes() != committed) {
                return Err(divergent(shard));
            }
            if primary.bytes() < committed
                || secondary.bytes() < committed
                || (!retrying && secondary.bytes() != committed)
            {
                return Err(committed_size_mismatch(shard));
            }
            if !agrees {
                repair[shard] = Some(primary);
            }
            // On retry a matching pair may have already completed its part of the request.
            // Those entries consume at most the bytes replay would have charged anyway.
            // An untouched owner is accounted for by its committed byte count, even offline.
            bytes[shard] = secondary.bytes();
            expected[shard] = Some(secondary);
        }

        let admitted = admit(updates, &mut expected, bytes)?;
        for (shard, catalog) in expected.into_iter().enumerate() {
            let Some(catalog) = catalog else {
                continue;
            };
            if repair[shard]
                .as_ref()
                .is_some_and(|primary| primary != &catalog)
                || (bytes[shard] > control.metadata_bytes[shard] && !admitted[shard].is_empty())
            {
                return Err(divergent(shard));
            }
            bytes[shard] = catalog.bytes();
        }
        Ok((admitted, bytes))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use hourwing_remote::MetricMetadata;

    #[test]
    fn global_catalog_budget_follows_wire_order_across_owners() {
        const RECORD_SIZE: usize = 8 << 10;
        let help = "x".repeat(RECORD_SIZE);
        let mut catalogs = [Catalog::default(), Catalog::default()];
        for i in 0..MAX_CATALOG_BYTES / RECORD_SIZE - 1 {
            let family = format!("seed_{i}");
            let mut record = MetricMetadata {
                family: &family,
                kind: "gauge",
                help: "",
                unit: "",
            };
            record.help = &help[..RECORD_SIZE - record_bytes(record)];
            catalogs[owner(&family)].insert(record);
        }
        let bytes = catalogs.each_ref().map(Catalog::bytes);
        assert_eq!(remaining(bytes).unwrap(), RECORD_SIZE);

        let mut updates = Updates::default();
        for family in ["route_1", "route_0"] {
            updates.push(MetricMetadata {
                family,
                kind: "gauge",
                help: &help[..5000],
                unit: "",
            });
        }
        let mut catalogs = catalogs.map(|catalog| Some(Arc::new(catalog)));
        let [left, right] = admit(&updates, &mut catalogs, bytes).unwrap();
        assert!(left.is_empty());
        assert_eq!(
            right.iter().map(|record| record.family).collect::<Vec<_>>(),
            ["route_1"]
        );

        let bytes = catalogs
            .each_ref()
            .map(|catalog| catalog.as_ref().unwrap().bytes());
        let replay = admit(&updates, &mut catalogs, bytes).unwrap();
        assert!(replay.iter().all(Updates::is_empty));
    }
}
