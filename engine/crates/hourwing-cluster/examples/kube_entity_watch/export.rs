// SPDX-License-Identifier: Apache-2.0
//! Local /api/v1/export float JSONL. Each input is limited to 4 MiB.
//! Accept up to 256 lines of 512 KiB, 8,192 points per series and 32,768 in total.
//! Stage the whole report (8 MiB on the CLI) before writing stdout.

#[path = "compare.rs"]
mod compare;
#[path = "summary.rs"]
mod summary;

use super::import::{import_watch_history, MAX_INPUT_BYTES};
use super::BUDGET;
use compare::Compare;
use hourwing_remote::{Label, Sample, SeriesBuf};
use hourwing_tablet_contract::series::entity::EntityScope;
use hourwing_tablet_contract::series::prom_entity::{
    PointResolution, PromBinding, PromEntityResolver, Unresolved,
};
use hourwing_tablet_contract::{
    CanonicalLabel, ReadWatermark, ReplicaSeriesDirectory, ScopeId, SeriesDef, SlotRange, TabletId,
};
use serde::de::{MapAccess, Visitor};
use serde::{Deserialize, Deserializer, Serialize};
use serde_json::{json, Value};
use std::collections::BTreeSet;
use std::error::Error;
use std::fmt;
use std::io::{self, Write};
use summary::{Summary, Window};

pub(super) const USAGE: &str = "usage: kube_entity_watch SCOPE CLUSTER NAMESPACE DIRECTORY METRIC \
    (INSTANCE AT_MS | --export pod|direct-pod FILE.jsonl | \
    --summary pod|direct-pod FILE.jsonl DEPLOYMENT_UID FROM_MS UNTIL_MS | \
    --compare pod|direct-pod FILE.jsonl DEPLOYMENT_UID FROM_MS SPLIT_MS UNTIL_MS) < capture.json";

#[derive(Clone, Copy)]
enum Mode<'a> {
    Points,
    Summary(Window<'a>),
    Compare(compare::Windows<'a>),
}

pub(super) struct Query<'a> {
    binding: &'a str,
    mode: Mode<'a>,
}

impl<'a> Query<'a> {
    pub(super) fn points(binding: &'a str) -> Self {
        Self {
            binding,
            mode: Mode::Points,
        }
    }

    pub(super) fn parse(args: &'a [String]) -> Result<(Self, &'a str), Box<dyn Error>> {
        match args {
            [flag, binding, file] if flag == "--export" => Ok((Self::points(binding), file)),
            [flag, binding, file, uid, from, until] if flag == "--summary" => {
                let window = Window::new(uid, from.parse()?, until.parse()?)?;
                Ok((
                    Self {
                        binding,
                        mode: Mode::Summary(window),
                    },
                    file,
                ))
            }
            [flag, binding, file, uid, from, split, until] if flag == "--compare" => {
                let windows =
                    compare::Windows::new(uid, from.parse()?, split.parse()?, until.parse()?)?;
                Ok((
                    Self {
                        binding,
                        mode: Mode::Compare(windows),
                    },
                    file,
                ))
            }
            _ => Err(USAGE.into()),
        }
    }
}

// Write into a private buffer with a hard byte limit, including newlines.
// A shared Node UID can appear in many groups, so a bound on the input
// alone does not bound the serialized output to the same size.
struct Output {
    bytes: Vec<u8>,
    remaining: usize,
}

impl Output {
    fn line(&mut self, record: &impl Serialize) -> Result<(), Box<dyn Error>> {
        serde_json::to_writer(&mut *self, record)?;
        self.write_all(b"\n")?;
        Ok(())
    }
}

impl Write for Output {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        self.remaining = self
            .remaining
            .checked_sub(bytes.len())
            .ok_or_else(|| io::Error::other("export report exceeds output budget"))?;
        self.bytes.extend_from_slice(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

#[derive(Deserialize)]
struct Directory {
    tablet_id: TabletId,
    slots: [u16; 2],
    watermark: ReadWatermark,
    series: Vec<SeriesDef>,
}

pub(super) fn directory(
    scope: ScopeId,
    input: &[u8],
) -> Result<(ReplicaSeriesDirectory, ReadWatermark), Box<dyn Error>> {
    let export: Directory = serde_json::from_slice(input)?;
    if !export.tablet_id.is_valid() || !export.watermark.epoch.is_nonzero() {
        return Err("invalid tablet or epoch".into());
    }
    let [start, end] = export.slots;
    let slots = SlotRange::new(start, end).map_err(|e| format!("invalid slots: {e:?}"))?;
    let mut directory = ReplicaSeriesDirectory::new(export.tablet_id, slots);
    for def in export.series {
        if def.scope_id != scope {
            return Err("foreign scope in series export".into());
        }
        directory
            .apply_series_def(def)
            .map_err(|e| format!("invalid series: {e:?}"))?;
    }
    Ok((directory, export.watermark))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Row {
    #[serde(deserialize_with = "labels")]
    metric: Vec<CanonicalLabel>,
    timestamps: Vec<i64>,
    values: Vec<Value>,
}

// Keep duplicate keys visible. A normal JSON map silently replaces an
// earlier issuer or UID. Only a complete, unique directory key can match.
fn labels<'de, D: Deserializer<'de>>(de: D) -> Result<Vec<CanonicalLabel>, D::Error> {
    struct Labels;
    impl<'de> Visitor<'de> for Labels {
        type Value = Vec<CanonicalLabel>;

        fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            f.write_str("a metric label object")
        }

        fn visit_map<M: MapAccess<'de>>(self, mut map: M) -> Result<Self::Value, M::Error> {
            let mut labels = Vec::new();
            while let Some((name, value)) = map.next_entry()? {
                if labels.len() == 512 {
                    return Err(serde::de::Error::custom("too many labels"));
                }
                labels.push(CanonicalLabel { name, value });
            }
            labels.sort_unstable();
            Ok(labels)
        }
    }
    de.deserialize_map(Labels)
}

impl Row {
    fn label(&self, name: &str) -> Option<&str> {
        self.metric
            .iter()
            .find(|l| l.name == name)
            .map(|l| l.value.as_str())
    }

    fn series(&self) -> Result<SeriesBuf<'_>, &'static str> {
        if !(1..=8192).contains(&self.timestamps.len())
            || self.timestamps.len() != self.values.len()
            || !self.timestamps.windows(2).all(|pair| pair[0] < pair[1])
        {
            return Err("expected 1..8192 increasing millisecond timestamps and matching values");
        }
        let mut samples = Vec::with_capacity(self.timestamps.len());
        for (&timestamp, raw) in self.timestamps.iter().zip(&self.values) {
            let value = match raw {
                Value::Number(n) => n.as_f64().ok_or("invalid float")?,
                Value::String(s) if s == "Infinity" => f64::INFINITY,
                Value::String(s) if s == "-Infinity" => f64::NEG_INFINITY,
                // Export loses the distinction between NaN and stale NaN.
                // Keep the raw point, but never submit it for attribution.
                Value::Null => continue,
                _ => return Err("invalid exported value"),
            };
            samples.push(Sample { timestamp, value });
        }
        Ok(SeriesBuf {
            labels: self
                .metric
                .iter()
                .map(|l| Label {
                    name: l.name.as_bytes(),
                    value: l.value.as_bytes(),
                })
                .collect(),
            samples,
            ..SeriesBuf::default()
        })
    }
}

fn describe(record: &mut Value, point: PointResolution<'_>) {
    match point.placement {
        Ok((evidence, p)) => {
            record["match"] = json!("resolved");
            record["evidence"] = json!(format!("{evidence:?}"));
            record["instance"] = json!(p.instance);
            record["pod"] = json!(p.pod);
            record["pod_uid"] = json!(p.pod_uid);
            record["node_uid"] = json!(p.node_uid);
            record["replica_set_uid"] = json!(p.replica_set_uid);
            record["deployment_uid"] = json!(p.deployment_uid);
            record["from_ms"] = json!(p.from_ms);
            record["until_ms"] = json!(p.until_ms);
        }
        Err(reason) => {
            record["match"] = json!(match reason {
                Unresolved::PodUidConflict
                | Unresolved::PodNameConflict
                | Unresolved::EndpointConflict
                | Unresolved::HistoryConflict => "conflict",
                _ => "unknown",
            });
            record["reason"] = json!(format!("{reason:?}"));
        }
    }
}

pub(super) fn report(
    owner: EntityScope<'_>,
    metric: &str,
    query: Query<'_>,
    definitions: &[u8],
    capture: &[u8],
    raw: &[u8],
    max_output_bytes: usize,
) -> Result<Vec<u8>, Box<dyn Error>> {
    let binding = PromBinding {
        owner,
        metric,
        cluster_label: "cluster",
        namespace_label: "namespace",
        pod_uid_labels: &["pod_uid"],
        pod_name_label: Some("pod"),
        direct_endpoint_label: match query.binding {
            "pod" => None,
            "direct-pod" => Some("instance"),
            _ => return Err("expected pod or direct-pod binding".into()),
        },
    };
    if definitions.len() > MAX_INPUT_BYTES || raw.len() > MAX_INPUT_BYTES {
        return Err("input exceeds 4 MiB".into());
    }
    let (directory, watermark) = directory(owner.scope, definitions)?;
    let (history, versions) = import_watch_history(owner, capture, BUDGET, Some(BUDGET))
        .map_err(|e| format!("watch import failed: {e}"))?;
    let versions = versions.ok_or("missing Pod history")?;
    let resolver =
        PromEntityResolver::register(binding, &versions, &history, &directory, watermark)
            .map_err(|e| format!("invalid metric binding: {e:?}"))?;

    // A UID lookup alone does not consult the directory. Require the entire
    // label set at this cut even for UID hits. Export merges ID aliases, so
    // consume each key once and identify the source by line, never a guessed ID.
    let mut visible: BTreeSet<_> = directory
        .visible_series_in_scope(owner.scope, watermark)
        .into_iter()
        .map(|def| def.canonical_labels)
        .collect();
    let mut output = Output {
        bytes: Vec::new(),
        remaining: max_output_bytes,
    };
    let mut summary = match query.mode {
        Mode::Summary(window) => Some(Summary::new(
            window,
            owner,
            metric,
            query.binding,
            watermark,
        )),
        _ => None,
    };
    let mut compare = match query.mode {
        Mode::Compare(windows) => Some(Compare::new(
            windows,
            owner,
            metric,
            query.binding,
            watermark,
        )),
        _ => None,
    };
    let mut remaining = 32_768usize;
    for (i, text) in std::str::from_utf8(raw)?.lines().enumerate() {
        let line = i + 1;
        if line > 256 || text.len() > 512 << 10 {
            return Err(format!("export line {line}: series or line size limit exceeded").into());
        }
        if !text.trim_start().starts_with('{') {
            return Err(format!("export line {line}: expected a JSON object").into());
        }
        let row: Row = serde_json::from_str(text)
            .map_err(|e| format!("invalid export line {line} at column {}", e.column()))?;
        if row.label("__name__") != Some(metric)
            || row.label(binding.cluster_label) != owner.cluster
            || row.label(binding.namespace_label) != Some(owner.namespace)
        {
            return Err(format!("export line {line}: metric or issuer mismatch").into());
        }
        if binding.direct_endpoint_label.is_some() && row.label("service_vip").is_some() {
            return Err(format!("export line {line}: service VIP contradicts direct-pod").into());
        }
        if !visible.remove(&row.metric) {
            return Err(format!("export line {line}: duplicate or invisible series").into());
        }
        remaining = remaining
            .checked_sub(row.timestamps.len())
            .ok_or("export exceeds 32768 points")?;
        let series = row
            .series()
            .map_err(|e| format!("export line {line}: {e}"))?;
        let mut points = resolver
            .resolve_series(owner, &series, BUDGET)
            .map_err(|e| format!("export line {line}: resolution failed: {e:?}"))?
            .into_iter();
        for (&ts, value) in row.timestamps.iter().zip(&row.values) {
            // Consume the same verified stream in every mode. Nulls did
            // not enter the resolver, and filtering never shifts its cursor.
            let point = if value.is_null() {
                None
            } else {
                Some(
                    points
                        .next()
                        .filter(|p| p.timestamp_ms == ts)
                        .ok_or("missing point")?,
                )
            };
            if let Some(summary) = &mut summary {
                summary.observe(ts, point);
                continue;
            }
            if let Some(compare) = &mut compare {
                compare.observe(ts, point);
                continue;
            }
            let mut record = json!({
                "line": line, "scope": owner.scope, "cluster": owner.cluster,
                "namespace": owner.namespace, "metric": metric, "watermark": watermark,
                "at_ms": ts, "value": value
            });
            if let Some(point) = point {
                describe(&mut record, point);
            } else {
                record["match"] = json!("unknown");
                record["reason"] = json!("NaNOrStale");
            }
            output.line(&record)?;
        }
    }
    if let Some(summary) = summary {
        output.line(&summary)?;
    } else if let Some(compare) = compare {
        output.line(&compare.finish())?;
    }
    Ok(output.bytes)
}
