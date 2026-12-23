// SPDX-License-Identifier: Apache-2.0
//! Per-node filesystem watermark monitoring and hysteresis for placement exclusion and
//! bounded evacuation (Stage 2 S5-1).
//!
//! Each storage node samples its data-volume filesystem capacity via `hourwing_faultfs::filesystem_space`
//! and attaches an optional [`DiskUsageReport`] to periodic `PRESENCE` announcements:
//! - **High watermark** (default `85%`): node is excluded from receiving new primary/secondary
//!   placements during rebalancing and repair while keeping existing tablets serving.
//! - **Critical watermark** (default `95%`): node rejects new client writes fail-closed (`503`)
//!   to avoid `ENOSPC` pool poisoning, and the control-plane leader evacuates its primaries and
//!   secondaries in bounded batches onto healthy peers (`>= 2` non-critical peers required).

use hourwing_tablet_contract::{MonoInstant, NodeId};
use parking_lot::Mutex;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, AtomicU8, Ordering};
use std::sync::Arc;

pub const DEFAULT_DISK_HIGH_WATERMARK_PERCENT: u8 = 85;
pub const DEFAULT_DISK_CRITICAL_WATERMARK_PERCENT: u8 = 95;
/// Hysteresis margin (percentage points) required before stepping down from High or Critical.
const CLEAR_HYSTERESIS_PERCENT: f64 = 2.0;
/// Reports older than this are treated as stale for placement decisions.
const REPORT_STALE_NS: u64 = 15_000_000_000;

/// Configured per-cluster disk watermark thresholds (percentage of filesystem capacity used).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct DiskWatermarkConfig {
    pub high_percent: u8,
    pub critical_percent: u8,
}

impl Default for DiskWatermarkConfig {
    fn default() -> Self {
        Self {
            high_percent: DEFAULT_DISK_HIGH_WATERMARK_PERCENT,
            critical_percent: DEFAULT_DISK_CRITICAL_WATERMARK_PERCENT,
        }
    }
}

impl DiskWatermarkConfig {
    pub fn from_options(high: Option<u8>, critical: Option<u8>) -> Result<Self, String> {
        let cfg = Self {
            high_percent: high.unwrap_or(DEFAULT_DISK_HIGH_WATERMARK_PERCENT),
            critical_percent: critical.unwrap_or(DEFAULT_DISK_CRITICAL_WATERMARK_PERCENT),
        };
        cfg.validate()?;
        Ok(cfg)
    }

    pub fn validate(self) -> Result<(), String> {
        if !(50..=98).contains(&self.high_percent) {
            return Err(format!(
                "disk_high_watermark_percent must be in 50..=98 (got {})",
                self.high_percent
            ));
        }
        if !(51..=99).contains(&self.critical_percent) {
            return Err(format!(
                "disk_critical_watermark_percent must be in 51..=99 (got {})",
                self.critical_percent
            ));
        }
        if self.high_percent >= self.critical_percent {
            return Err(format!(
                "disk_high_watermark_percent ({}) must be strictly less than disk_critical_watermark_percent ({})",
                self.high_percent, self.critical_percent
            ));
        }
        Ok(())
    }

    /// Evaluates the next watermark level for `used_percent`, applying hysteresis when stepping down.
    pub fn evaluate(self, prev: DiskWatermarkLevel, used_percent: f64) -> DiskWatermarkLevel {
        let high = f64::from(self.high_percent);
        let crit = f64::from(self.critical_percent);
        if used_percent >= crit {
            return DiskWatermarkLevel::Critical;
        }
        if prev == DiskWatermarkLevel::Critical
            && used_percent >= (crit - CLEAR_HYSTERESIS_PERCENT).max(high)
        {
            return DiskWatermarkLevel::Critical;
        }
        if used_percent >= high {
            return DiskWatermarkLevel::High;
        }
        if matches!(
            prev,
            DiskWatermarkLevel::High | DiskWatermarkLevel::Critical
        ) && used_percent >= (high - CLEAR_HYSTERESIS_PERCENT).max(0.0)
        {
            return DiskWatermarkLevel::High;
        }
        DiskWatermarkLevel::Ok
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum DiskWatermarkLevel {
    #[default]
    Ok = 0,
    High = 1,
    Critical = 2,
}

impl DiskWatermarkLevel {
    pub const fn as_u8(self) -> u8 {
        self as u8
    }

    pub const fn from_u8(v: u8) -> Self {
        match v {
            1 => Self::High,
            2 => Self::Critical,
            _ => Self::Ok,
        }
    }

    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Ok => "ok",
            Self::High => "high",
            Self::Critical => "critical",
        }
    }
}

/// Optional filesystem usage telemetry carried inside `StoragePresence`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct DiskUsageReport {
    pub total_bytes: u64,
    pub available_bytes: u64,
}

impl DiskUsageReport {
    pub(crate) fn capture_local(path: &Path) -> Option<Self> {
        let space = hourwing_faultfs::filesystem_space(path).ok()?;
        (space.total_bytes > 0).then_some(Self {
            total_bytes: space.total_bytes,
            available_bytes: space.available_bytes.min(space.total_bytes),
        })
    }

    pub(crate) fn used_percent(self) -> f64 {
        hourwing_faultfs::FilesystemSpace {
            total_bytes: self.total_bytes,
            available_bytes: self.available_bytes,
        }
        .used_percent()
    }
}

#[derive(Clone, Copy, Debug)]
struct NodeDiskUsage {
    at: MonoInstant,
    report: DiskUsageReport,
    level: DiskWatermarkLevel,
}

#[derive(Default)]
struct MonitorInner {
    nodes: BTreeMap<NodeId, NodeDiskUsage>,
}

/// Atomic point-in-time snapshot of filesystem watermarks for `live_nodes`, computed under one
/// monitor lock and one monotonic timestamp.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct DiskWatermarkSnapshot {
    /// Nodes whose fresh report is High or Critical (must not receive new placements).
    pub(crate) high_or_critical: BTreeSet<u64>,
    /// Nodes whose fresh report is Critical (raw set; never cleared even if `< 2` healthy peers
    /// remain, so callers never mistake an un-evacuable critical node for a healthy target).
    pub(crate) critical: BTreeSet<u64>,
    /// Live nodes with a missing or stale (`> REPORT_STALE_NS`) disk report.
    pub(crate) unknown: BTreeSet<u64>,
    /// Critical nodes eligible to be evacuated (`>= 2` non-critical live nodes remain).
    pub(crate) evacuation_sources: BTreeSet<u64>,
}

impl DiskWatermarkSnapshot {
    /// Complete set of nodes that must be excluded from proactive new placements:
    /// high, critical, and unknown (missing/stale) disk telemetry.
    pub(crate) fn avoid_targets(&self) -> BTreeSet<u64> {
        let mut avoid = self.high_or_critical.clone();
        avoid.extend(self.critical.iter().copied());
        avoid.extend(self.unknown.iter().copied());
        avoid
    }
}

/// Thread-safe per-voter disk-watermark monitor shared across leadership handoffs.
#[derive(Clone)]
pub(crate) struct DiskWatermarkMonitor {
    config: DiskWatermarkConfig,
    inner: Arc<Mutex<MonitorInner>>,
    evacuations_triggered: Arc<AtomicU64>,
}

impl Default for DiskWatermarkMonitor {
    fn default() -> Self {
        Self::new(DiskWatermarkConfig::default())
    }
}

impl DiskWatermarkMonitor {
    pub(crate) fn new(config: DiskWatermarkConfig) -> Self {
        Self {
            config,
            inner: Arc::new(Mutex::new(MonitorInner::default())),
            evacuations_triggered: Arc::new(AtomicU64::new(0)),
        }
    }

    pub(crate) fn record(&self, node: NodeId, at: MonoInstant, report: DiskUsageReport) {
        if report.total_bytes == 0 {
            return;
        }
        let mut inner = self.inner.lock();
        let prev = inner
            .nodes
            .get(&node)
            .map_or(DiskWatermarkLevel::Ok, |s| s.level);
        if inner.nodes.get(&node).is_some_and(|s| at.0 < s.at.0) {
            return;
        }
        let used_pct = report.used_percent();
        let next = self.config.evaluate(prev, used_pct);
        if next != prev {
            match next {
                DiskWatermarkLevel::Critical => tracing::warn!(
                    node = node.0,
                    used_percent = format_args!("{used_pct:.1}"),
                    threshold = self.config.critical_percent,
                    "storage node crossed critical disk watermark"
                ),
                DiskWatermarkLevel::High => tracing::warn!(
                    node = node.0,
                    used_percent = format_args!("{used_pct:.1}"),
                    threshold = self.config.high_percent,
                    "storage node crossed high disk watermark"
                ),
                DiskWatermarkLevel::Ok => tracing::info!(
                    node = node.0,
                    used_percent = format_args!("{used_pct:.1}"),
                    "storage node disk usage returned below watermark"
                ),
            }
        }
        inner.nodes.insert(
            node,
            NodeDiskUsage {
                at,
                report,
                level: next,
            },
        );
    }

    /// Exports high/critical/unknown/evacuation_sources consistently under one lock and one `now`.
    pub(crate) fn snapshot(
        &self,
        live_nodes: &BTreeSet<u64>,
        now: MonoInstant,
    ) -> DiskWatermarkSnapshot {
        let inner = self.inner.lock();
        let mut snap = DiskWatermarkSnapshot::default();
        for &id in live_nodes {
            match inner
                .nodes
                .get(&NodeId(id))
                .filter(|entry| now.0.saturating_sub(entry.at.0) <= REPORT_STALE_NS)
            {
                None => {
                    snap.unknown.insert(id);
                }
                Some(entry) => match entry.level {
                    DiskWatermarkLevel::Critical => {
                        snap.critical.insert(id);
                        snap.high_or_critical.insert(id);
                    }
                    DiskWatermarkLevel::High => {
                        snap.high_or_critical.insert(id);
                    }
                    DiskWatermarkLevel::Ok => {}
                },
            }
        }
        if live_nodes.len() >= 3 && live_nodes.len().saturating_sub(snap.critical.len()) >= 2 {
            snap.evacuation_sources = snap.critical.clone();
        }
        snap
    }

    /// Nodes at or above the critical disk watermark among `live_nodes`.
    /// Returns empty if fewer than two non-critical peers remain (cannot evacuate RF=2 pairs).
    #[cfg(test)]
    pub(crate) fn critical_nodes(
        &self,
        live_nodes: &BTreeSet<u64>,
        now: MonoInstant,
    ) -> BTreeSet<u64> {
        self.snapshot(live_nodes, now).evacuation_sources
    }

    /// Nodes at or above the high disk watermark (including critical) to avoid for new placements.
    #[cfg(test)]
    pub(crate) fn high_or_critical_nodes(
        &self,
        live_nodes: &BTreeSet<u64>,
        now: MonoInstant,
    ) -> BTreeSet<u64> {
        self.snapshot(live_nodes, now).high_or_critical
    }

    pub(crate) fn note_evacuation(&self) {
        self.evacuations_triggered.fetch_add(1, Ordering::Relaxed);
    }

    pub(crate) fn status_json(
        &self,
        live_nodes: &BTreeSet<u64>,
        now: MonoInstant,
    ) -> serde_json::Value {
        let inner = self.inner.lock();
        let mut high_nodes = Vec::new();
        let mut critical_nodes = Vec::new();
        let mut unknown_nodes = Vec::new();
        let mut per_node = BTreeMap::new();
        for &id in live_nodes {
            if let Some(entry) = inner
                .nodes
                .get(&NodeId(id))
                .filter(|entry| now.0.saturating_sub(entry.at.0) <= REPORT_STALE_NS)
            {
                match entry.level {
                    DiskWatermarkLevel::High => high_nodes.push(id),
                    DiskWatermarkLevel::Critical => critical_nodes.push(id),
                    DiskWatermarkLevel::Ok => {}
                }
                let used = (entry.report.used_percent() * 100.0).round() / 100.0;
                per_node.insert(
                    id.to_string(),
                    serde_json::json!({
                        "total_bytes": entry.report.total_bytes,
                        "available_bytes": entry.report.available_bytes,
                        "used_percent": used,
                        "state": entry.level.as_str(),
                    }),
                );
            } else {
                unknown_nodes.push(id);
            }
        }
        serde_json::json!({
            "high_percent": self.config.high_percent,
            "critical_percent": self.config.critical_percent,
            "high_nodes": high_nodes,
            "critical_nodes": critical_nodes,
            "unknown_nodes": unknown_nodes,
            "evacuations_triggered": self.evacuations_triggered.load(Ordering::Relaxed),
            "nodes": per_node,
        })
    }
}

/// Per-process local filesystem usage monitor shared between `SocketControlPlane` (periodic
/// `PRESENCE` sampling) and `ProductRuntime` (lock-free critical-watermark write admission and
/// `/metrics` + `/api/v1/status/cluster` reporting).
pub(crate) struct LocalDiskState {
    config: DiskWatermarkConfig,
    path: PathBuf,
    level: AtomicU8,
    last_report: Mutex<Option<DiskUsageReport>>,
}

impl LocalDiskState {
    pub(crate) fn new(path: PathBuf, config: DiskWatermarkConfig) -> Arc<Self> {
        let state = Arc::new(Self {
            config,
            path,
            level: AtomicU8::new(DiskWatermarkLevel::Ok.as_u8()),
            last_report: Mutex::new(None),
        });
        let _ = state.refresh();
        state
    }

    /// Samples filesystem space, applies hysteresis, updates the lock-free level atomic,
    /// and returns the latest report (if available).
    pub(crate) fn refresh(&self) -> Option<DiskUsageReport> {
        let report = DiskUsageReport::capture_local(&self.path)?;
        let mut last = self.last_report.lock();
        let prev = DiskWatermarkLevel::from_u8(self.level.load(Ordering::Acquire));
        let used_pct = report.used_percent();
        let next = self.config.evaluate(prev, used_pct);
        if next != prev {
            match next {
                DiskWatermarkLevel::Critical => tracing::error!(
                    used_percent = format_args!("{used_pct:.1}"),
                    threshold = self.config.critical_percent,
                    path = %self.path.display(),
                    "local disk usage exceeded critical watermark; rejecting writes fail-closed"
                ),
                DiskWatermarkLevel::High => tracing::warn!(
                    used_percent = format_args!("{used_pct:.1}"),
                    threshold = self.config.high_percent,
                    path = %self.path.display(),
                    "local disk usage exceeded high watermark; refusing new placements"
                ),
                DiskWatermarkLevel::Ok => tracing::info!(
                    used_percent = format_args!("{used_pct:.1}"),
                    path = %self.path.display(),
                    "local disk usage returned below watermark"
                ),
            }
        }
        self.level.store(next.as_u8(), Ordering::Release);
        *last = Some(report);
        Some(report)
    }

    #[inline]
    pub(crate) fn level(&self) -> DiskWatermarkLevel {
        DiskWatermarkLevel::from_u8(self.level.load(Ordering::Acquire))
    }

    #[inline]
    pub(crate) fn is_critical(&self) -> bool {
        self.level() == DiskWatermarkLevel::Critical
    }

    pub(crate) fn snapshot(
        &self,
    ) -> (
        DiskWatermarkConfig,
        DiskWatermarkLevel,
        Option<DiskUsageReport>,
    ) {
        let report = *self.last_report.lock();
        let level = self.level();
        (self.config, level, report)
    }

    pub(crate) fn status_json(&self) -> serde_json::Value {
        let _ = self.refresh();
        let (cfg, level, report) = self.snapshot();
        match report {
            Some(r) => serde_json::json!({
                "total_bytes": r.total_bytes,
                "available_bytes": r.available_bytes,
                "used_percent": (r.used_percent() * 100.0).round() / 100.0,
                "state": level.as_str(),
                "high_percent": cfg.high_percent,
                "critical_percent": cfg.critical_percent,
            }),
            None => serde_json::json!({
                "state": level.as_str(),
                "high_percent": cfg.high_percent,
                "critical_percent": cfg.critical_percent,
            }),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn report_pct(pct: f64) -> DiskUsageReport {
        let total = 100_000_000_000u64;
        let avail = ((total as f64) * ((100.0 - pct) / 100.0)).round() as u64;
        DiskUsageReport {
            total_bytes: total,
            available_bytes: avail,
        }
    }

    #[test]
    fn config_validates_bounds_and_ordering() {
        assert!(DiskWatermarkConfig::default().validate().is_ok());
        assert!(DiskWatermarkConfig::from_options(Some(80), Some(90)).is_ok());
        assert!(DiskWatermarkConfig::from_options(Some(90), Some(90)).is_err());
        assert!(DiskWatermarkConfig::from_options(Some(92), Some(90)).is_err());
        assert!(DiskWatermarkConfig::from_options(Some(49), Some(95)).is_err());
        assert!(DiskWatermarkConfig::from_options(Some(85), Some(100)).is_err());
    }

    #[test]
    fn hysteresis_prevents_flapping_across_boundaries() {
        let cfg = DiskWatermarkConfig {
            high_percent: 85,
            critical_percent: 95,
        };
        let mon = DiskWatermarkMonitor::new(cfg);
        let live: BTreeSet<u64> = [1, 2, 3].into_iter().collect();
        let t0 = MonoInstant(1_000_000_000);
        mon.record(NodeId(1), t0, report_pct(84.5));
        mon.record(NodeId(2), t0, report_pct(40.0));
        mon.record(NodeId(3), t0, report_pct(40.0));
        assert!(mon.high_or_critical_nodes(&live, t0).is_empty());

        // Cross high watermark -> avoided for placement, not critical yet.
        let t1 = MonoInstant(2_000_000_000);
        mon.record(NodeId(1), t1, report_pct(86.0));
        assert_eq!(mon.high_or_critical_nodes(&live, t1), BTreeSet::from([1]));
        assert!(mon.critical_nodes(&live, t1).is_empty());

        // Dropping to 84.0% stays High due to 2% hysteresis; 82.9% clears.
        let t2 = MonoInstant(3_000_000_000);
        mon.record(NodeId(1), t2, report_pct(84.0));
        assert_eq!(mon.high_or_critical_nodes(&live, t2), BTreeSet::from([1]));
        let t3 = MonoInstant(4_000_000_000);
        mon.record(NodeId(1), t3, report_pct(82.9));
        assert!(mon.high_or_critical_nodes(&live, t3).is_empty());

        // Cross critical watermark -> triggers evacuation when >= 2 peers are healthy.
        let t4 = MonoInstant(5_000_000_000);
        mon.record(NodeId(1), t4, report_pct(95.5));
        assert_eq!(mon.critical_nodes(&live, t4), BTreeSet::from([1]));

        // Cluster-wide critical (2 of 3 nodes full) suppresses evacuation to protect RF=2.
        mon.record(NodeId(2), t4, report_pct(96.0));
        assert!(mon.critical_nodes(&live, t4).is_empty());

        // Snapshot still exposes raw critical nodes even when evacuation_sources is empty.
        let snap = mon.snapshot(&live, t4);
        assert_eq!(snap.critical, BTreeSet::from([1, 2]));
        assert_eq!(snap.high_or_critical, BTreeSet::from([1, 2]));
        assert!(snap.evacuation_sources.is_empty());
        assert!(snap.unknown.is_empty());

        // Stale reports move into `unknown` and are included in `avoid_targets()`.
        let t_stale = MonoInstant(t4.0 + REPORT_STALE_NS + 1);
        mon.record(NodeId(3), t_stale, report_pct(40.0));
        let stale_snap = mon.snapshot(&live, t_stale);
        assert_eq!(stale_snap.unknown, BTreeSet::from([1, 2]));
        assert_eq!(stale_snap.avoid_targets(), BTreeSet::from([1, 2]));
    }
}
