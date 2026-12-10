// SPDX-License-Identifier: Apache-2.0
//! Metric descriptions are append-only and infrequent. Read and write quorums
//! intersect even when ingress moves, including a stateless gateway.
use super::*;
use crate::peer_rpc::{METADATA_READ, METADATA_WRITE};

pub(super) type Families = BTreeMap<String, Vec<PersistedMetricRecord>>;

pub(super) fn records(cat: &MetadataCatalog, metric: Option<&str>) -> Families {
    let entries = |(name, infos): (&String, &Vec<hourwing_engine::metric_metadata::MetricInfo>)| {
        (
            name.clone(),
            infos
                .iter()
                .map(|info| PersistedMetricRecord {
                    kind: info.kind.to_owned(),
                    help: info.help.clone(),
                    unit: info.unit.clone(),
                })
                .collect(),
        )
    };
    match metric {
        Some(name) => cat
            .families()
            .get_key_value(name)
            .into_iter()
            .map(entries)
            .collect(),
        None => cat.families().iter().map(entries).collect(),
    }
}

impl ClusterRuntime {
    pub(super) fn local_metadata(&self, scope: ScopeId, metric: Option<&str>) -> Families {
        self.metadata_by_scope
            .read()
            .get(&scope)
            .map(|cat| records(cat, metric))
            .unwrap_or_default()
    }

    pub(super) fn apply_local_metadata(
        &self,
        scope: ScopeId,
        updates: &Families,
    ) -> Result<(), String> {
        let _guard = self.persist_lock.lock();
        let catalogs = self.metadata_by_scope.read();
        let empty = MetadataCatalog::default();
        let current = catalogs.get(&scope).map(Arc::as_ref).unwrap_or(&empty);
        let mut updated: Option<MetadataCatalog> = None;
        for (family, items) in updates {
            for item in items {
                let record = MetricMetadata {
                    family,
                    kind: leak_or_static_metric_kind(&item.kind),
                    help: &item.help,
                    unit: &item.unit,
                };
                if updated
                    .as_ref()
                    .unwrap_or(current)
                    .can_admit(record, usize::MAX)
                {
                    updated
                        .get_or_insert_with(|| current.clone())
                        .insert(record);
                }
            }
        }
        if let Some(cat) = updated {
            let mut next = catalogs.clone();
            drop(catalogs);
            next.insert(scope, Arc::new(cat));
            self.save_cluster_meta(&next)?;
            *self.metadata_by_scope.write() = next;
        }
        Ok(())
    }

    fn metadata_quorum<T>(
        &self,
        local: impl Fn() -> Result<T, String>,
        remote: impl Fn(&crate::peer_rpc::PeerRpc, u64) -> io::Result<T>,
    ) -> Result<Vec<T>, ClusterHttpError> {
        let Some(product) = &self.product else {
            return local()
                .map(|v| vec![v])
                .map_err(ClusterHttpError::unavailable);
        };
        let rpc = &product.rpc;
        let mut replies = Vec::new();
        for id in rpc.peers.keys().copied() {
            let value = if id == rpc.id {
                local()
            } else {
                remote(rpc, id).map_err(|e| e.to_string())
            };
            if let Ok(reply) = value {
                replies.push(reply);
            }
        }
        if replies.len() <= rpc.peers.len() / 2 {
            return Err(ClusterHttpError::unavailable(
                "metric metadata quorum unavailable",
            ));
        }
        Ok(replies)
    }

    pub(super) fn replicate_metadata(
        &self,
        scope: ScopeId,
        updates: &MetadataUpdates,
    ) -> Result<(), ClusterHttpError> {
        let mut families = Families::new();
        for rec in updates.iter() {
            families
                .entry(rec.family.to_owned())
                .or_default()
                .push(PersistedMetricRecord {
                    kind: rec.kind.to_owned(),
                    help: rec.help.to_owned(),
                    unit: rec.unit.to_owned(),
                });
        }
        self.metadata_quorum(
            || self.apply_local_metadata(scope, &families),
            |rpc, id| rpc.call(id, METADATA_WRITE, &(scope, &families)),
        )?;
        Ok(())
    }

    pub(super) fn read_metadata(
        &self,
        scope: ScopeId,
        metric: Option<&str>,
    ) -> Result<Families, ClusterHttpError> {
        let replies = self.metadata_quorum(
            || Ok(self.local_metadata(scope, metric)),
            |rpc, id| rpc.call(id, METADATA_READ, &(scope, metric)),
        )?;
        let mut merged = Families::new();
        for families in replies {
            for (name, infos) in families {
                let target = merged.entry(name).or_default();
                for info in infos {
                    if !target
                        .iter()
                        .any(|r| r.kind == info.kind && r.help == info.help && r.unit == info.unit)
                    {
                        target.push(info);
                    }
                }
            }
        }
        Ok(merged)
    }
}
