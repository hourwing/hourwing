//! Bounded offline evidence from an enrolled store in the active generation.
use super::*;
use hourwing_engine::store::ExportBudget;
use hourwing_remote::SampleValue;
use serde_json::{json, Value};
use std::io::Write;

fn hex(bytes: &[u8]) -> String {
    use std::fmt::Write;
    let mut out = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        write!(&mut out, "{byte:02x}").unwrap();
    }
    out
}

impl ShardSet {
    pub fn inspect_store(root: &Path, which: &str) -> Result<(), Error> {
        let (shard, role) = match which {
            "0:primary" => (0, ReplicaRole::Primary),
            "0:secondary" => (0, ReplicaRole::Secondary),
            "1:primary" => (1, ReplicaRole::Primary),
            "1:secondary" => (1, ReplicaRole::Secondary),
            _ => {
                return Err(Error::invalid(
                    "expected 0:primary, 0:secondary, 1:primary, or 1:secondary",
                ))
            }
        };
        let fs = RealFs::default();
        let root = root
            .canonicalize()
            .map_err(local_error("resolve shard directory"))?;
        let _lock = lock(&fs, &root)?;
        let layout = read_layout(&fs, &root)?;
        let control = read_control(&fs, &root)?;
        let config = StoreConfig {
            background: false,
            ..StoreConfig::default()
        };
        let (install, store, anchor) = if let Some(successor) = &layout.successors[shard] {
            let pair = open_pair(&root, &layout, shard, control, config)?;
            let store = match role {
                ReplicaRole::Primary => pair.primary,
                ReplicaRole::Secondary => pair.secondary,
            };
            let anchor = successor.local_anchor(control.committed[shard])?.or(control
                .pending
                .filter(|digest| !successor.covered.contains(digest)));
            (pair.install, store, anchor)
        } else {
            let install = installation(shard, layout.ids);
            let store = open_disk(&root, install, role, config)?;
            (install, store, control.committed[shard].or(control.pending))
        };
        if !store.missing_history().is_empty() {
            return Err(unavailable(
                "cannot inspect all samples from an incomplete shard replica",
            ));
        }
        let anchor = anchor.unwrap_or_default();
        let receipts = store.replica_history(crate::replica::identity(
            install,
            request_sequence(anchor),
            anchor,
        ))?;
        let stats = store.stats();
        let mut points = Vec::new();
        let mut budget = ExportBudget::new(100_000, 2_000_000);
        store.export_with_start_timestamps_bounded(
            &[], i64::MIN, i64::MAX, &mut budget,
            |series, times, values, starts| {
                let mut labels = Vec::new();
                series.labels(&mut labels);
                let labels: serde_json::Map<String, Value> = labels.into_iter().map(|(name, value)| (
                    String::from_utf8_lossy(name).into_owned(),
                    json!(String::from_utf8_lossy(value)),
                )).collect();
                for ((&timestamp, value), &start_timestamp) in times.iter().zip(values).zip(starts) {
                    let sample = match value {
                        SampleValue::Float(value) => json!({
                            "kind": "float", "value_bits": format!("{:016x}", value.to_bits()),
                        }),
                        SampleValue::Histogram(value) => {
                            let mut wire = Vec::new();
                            histogram::encode_sample(timestamp, value, &mut wire);
                            json!({"kind": "histogram", "schema": value.schema, "wire_hex": hex(&wire)})
                        }
                    };
                    points.push(json!({
                        "labels": labels, "timestamp": timestamp, "start_timestamp": start_timestamp,
                        "sample": sample,
                    }));
                }
                Ok(())
            },
        )?;
        let receipts: Vec<_> = receipts
            .iter()
            .map(|receipt| {
                json!({
                    "sequence": receipt.batch.key.sequence, "sha256": hex(&receipt.batch.digest),
                    "last_lsn": receipt.last_lsn,
                })
            })
            .collect();
        store.close()?;
        let mut stdout = std::io::stdout().lock();
        serde_json::to_writer(&mut stdout, &json!({
            "shard": shard, "role": if role == ReplicaRole::Primary { "primary" } else { "secondary" },
            "store_id": store.store_id(), "epoch": install.epoch, "durable_exclusive": stats.durable_lsn,
            "staged_rows": stats.staged_rows, "disk_float_rows": stats.disk_samples - stats.disk_histograms,
            "disk_histogram_rows": stats.disk_histograms, "receipts": receipts, "points": points,
        })).map_err(|error| unavailable(format!("write shard inspection: {error}")))?;
        writeln!(stdout).map_err(local_error("finish shard inspection"))
    }
}
