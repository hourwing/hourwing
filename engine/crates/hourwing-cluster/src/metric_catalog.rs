// SPDX-License-Identifier: Apache-2.0
//! Bounded sender-advertised metric family metadata, kept per scope in memory.

use hourwing_remote::MetricMetadata;
use std::collections::BTreeMap;

const MAX_UPDATE_BYTES: usize = 64 << 10;
const MAX_CATALOG_BYTES: usize = 1 << 20;
const MAX_PER_FAMILY: usize = 8;
const MAX_RECORD_BYTES: usize = 8 << 10;
// Allow for the records, map and vector allocations as well as the text.
const RECORD_OVERHEAD: usize = 128;

const KINDS: [&str; 8] = [
    "unknown",
    "counter",
    "gauge",
    "histogram",
    "gaugehistogram",
    "summary",
    "info",
    "stateset",
];

fn record_bytes(record: MetricMetadata<'_>) -> usize {
    RECORD_OVERHEAD
        .saturating_add(record.family.len())
        .saturating_add(record.help.len())
        .saturating_add(record.unit.len())
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct MetricInfo {
    pub(crate) kind: &'static str,
    pub(crate) help: String,
    pub(crate) unit: String,
}

impl MetricInfo {
    fn new(record: MetricMetadata<'_>) -> Self {
        Self {
            kind: record.kind,
            help: record.help.to_owned(),
            unit: record.unit.to_owned(),
        }
    }

    fn as_record<'a>(&'a self, family: &'a str) -> MetricMetadata<'a> {
        MetricMetadata {
            family,
            kind: self.kind,
            help: &self.help,
            unit: &self.unit,
        }
    }

    fn matches(&self, record: MetricMetadata<'_>) -> bool {
        self.kind == record.kind && self.help == record.help && self.unit == record.unit
    }
}

/// Records advertised by one write request, capped at `MAX_UPDATE_BYTES`.
#[derive(Default)]
pub(crate) struct Updates {
    records: Vec<(String, MetricInfo)>,
    bytes: usize,
}

impl Updates {
    pub(crate) fn push(&mut self, record: MetricMetadata<'_>) {
        let bytes = record_bytes(record);
        if bytes <= MAX_RECORD_BYTES && bytes <= MAX_UPDATE_BYTES - self.bytes {
            self.records
                .push((record.family.to_owned(), MetricInfo::new(record)));
            self.bytes += bytes;
        }
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.records.is_empty()
    }

    pub(crate) fn iter(&self) -> impl Iterator<Item = MetricMetadata<'_>> + '_ {
        self.records
            .iter()
            .map(|(family, info)| info.as_record(family))
    }
}

/// Distinct records per family in arrival order, bounded per family and in total bytes.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct Catalog {
    families: BTreeMap<String, Vec<MetricInfo>>,
    bytes: usize,
}

impl Catalog {
    pub(crate) fn families(&self) -> &BTreeMap<String, Vec<MetricInfo>> {
        &self.families
    }

    /// Checks for a novel entry that fits both this catalog and the caller's remaining budget.
    pub(crate) fn can_admit(
        &self,
        record: MetricMetadata<'_>,
        remaining_global_bytes: usize,
    ) -> bool {
        let bytes = record_bytes(record);
        bytes <= MAX_RECORD_BYTES
            && bytes <= remaining_global_bytes
            && bytes <= MAX_CATALOG_BYTES - self.bytes
            && KINDS.contains(&record.kind)
            && self.families.get(record.family).is_none_or(|entries| {
                entries.len() < MAX_PER_FAMILY && !entries.iter().any(|info| info.matches(record))
            })
    }

    /// Adds an admissible entry in arrival order within its family.
    pub(crate) fn insert(&mut self, record: MetricMetadata<'_>) {
        if !self.can_admit(record, MAX_CATALOG_BYTES) {
            return;
        }
        self.families
            .entry(record.family.to_owned())
            .or_default()
            .push(MetricInfo::new(record));
        self.bytes += record_bytes(record);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn record<'a>(family: &'a str, help: &'a str) -> MetricMetadata<'a> {
        MetricMetadata {
            family,
            kind: "counter",
            help,
            unit: "",
        }
    }

    #[test]
    fn catalog_dedupes_and_caps_each_family() {
        let mut catalog = Catalog::default();
        catalog.insert(record("up", "a"));
        catalog.insert(record("up", "a"));
        assert_eq!(catalog.families()["up"].len(), 1);
        let helps: Vec<String> = (0..MAX_PER_FAMILY * 2).map(|i| format!("h{i}")).collect();
        for help in &helps {
            catalog.insert(record("up", help));
        }
        assert_eq!(catalog.families()["up"].len(), MAX_PER_FAMILY);
        assert!(!catalog.can_admit(
            MetricMetadata {
                kind: "not-a-kind",
                ..record("other", "x")
            },
            usize::MAX
        ));
    }

    #[test]
    fn updates_drop_records_over_the_request_budget() {
        let mut updates = Updates::default();
        let help = "x".repeat(MAX_RECORD_BYTES);
        updates.push(record("too_big", &help));
        assert!(updates.is_empty());
        updates.push(record("up", "ok"));
        assert_eq!(updates.iter().count(), 1);
    }
}
