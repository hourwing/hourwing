// SPDX-License-Identifier: Apache-2.0
//! Relative slow-disk detection and hysteresis for bounded primary/secondary evacuation (W6).
//!
//! Each storage node reports its cumulative OS sync counters (`DATA_SYNC` + `FULL_SYNC`) inside
//! periodic `PRESENCE` announcements. Voters evaluate sustained per-window sync latency relative
//! to healthy peers:
//! - Single spikes are observation-only (`CONSECUTIVE_SLOW_WINDOWS = 3`).
//! - Cluster-wide slowdowns (fewer than two healthy peers, or no `>= 3x` peer-relative deviation)
//!   never trigger migrations.
//! - Suspect nodes are excluded from receiving new primary/secondary placements until they sustain
//!   healthy sync windows backed by real sync measurements (including bounded local recovery probe
//!   fsyncs when evacuated and idle). Idle silence never clears suspicion on its own.
//! - Evacuation is suppressed if fewer than two healthy live peers remain, while suspect nodes
//!   remain in the avoidance set so ordinary rebalancing never places tablets back onto them.

use hourwing_faultfs::{File, Fs, Open, RealFs};
use hourwing_tablet_contract::{MonoInstant, NodeId};
use parking_lot::Mutex;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};
use std::io;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

/// Minimum sync operations in one window to evaluate average sync latency without slow-sync hits.
const MIN_WINDOW_SYNCS: u64 = 4;
/// Minimum interval between evaluated windows for a single node.
const MIN_WINDOW_NS: u64 = 400_000_000;
/// Samples older than this no longer represent current disk behavior.
const WINDOW_STALE_NS: u64 = 8_000_000_000;
/// Absolute floor (ms) for average sync latency to be considered slow.
const SLOW_AVG_MS: f64 = 35.0;
/// Average sync latency (ms) below which a window counts as healthy for re-admission.
const HEALTHY_AVG_MS: f64 = 25.0;
/// Relative multiplier over healthy peer median latency required to isolate a single slow disk.
const RELATIVE_RATIO: f64 = 3.0;
/// Consecutive slow windows required before flagging a node suspect.
const CONSECUTIVE_SLOW_WINDOWS: u32 = 3;
/// Consecutive healthy windows required before clearing suspicion.
const HEALTHY_WINDOWS_TO_CLEAR: u32 = 6;
/// Base flap backoff before re-admitting a repeatedly flapping disk (`flap_count >= 2`):
/// doubles per repeated flap (20s -> 40s -> 80s -> 120s cap) while still requiring
/// `HEALTHY_WINDOWS_TO_CLEAR` consecutive healthy windows.
const BASE_FLAP_BACKOFF_NS: u64 = 20_000_000_000;
const MAX_FLAP_BACKOFF_NS: u64 = 120_000_000_000;
/// Sustained healthy interval that decays `flap_count` by 1 (5 minutes, matching the default
/// `dead_node_delay` operational recovery horizon and 5-minute slow-disk soak window).
const FLAP_DECAY_INTERVAL_NS: u64 = 300_000_000_000;
/// Poll interval for the dedicated local recovery-probe task (matches 1 s `PRESENCE` cadence).
pub(crate) const LOCAL_PROBE_POLL_MS: u64 = 1_000;
/// Hard frequency ceiling between local recovery probe fsyncs (at most 1 Hz).
/// Four 1 Hz probes form one `MIN_WINDOW_SYNCS` window every ~4 s (inside `WINDOW_STALE_NS = 8 s`)
/// and six healthy windows clear suspicion in ~24 s after recovery.
pub(crate) const PROBE_MIN_INTERVAL_NS: u64 = 1_000_000_000;
const PROBE_FILENAME: &str = ".slow-disk-probe";

/// Cumulative OS sync telemetry carried optionally in `StoragePresence`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct SyncHealthReport {
    /// Cumulative syncs slower than `hourwing_faultfs::latency::SLOW_SYNC` (100 ms).
    pub slow_syncs: u64,
    /// Total completed `DATA_SYNC` + `FULL_SYNC` calls since process start.
    pub sync_count: u64,
    /// Cumulative `DATA_SYNC` + `FULL_SYNC` duration in microseconds.
    pub sync_sum_us: u64,
}

impl SyncHealthReport {
    pub(crate) fn capture_local() -> Self {
        use hourwing_faultfs::latency::{DATA_SYNC, FULL_SYNC};
        Self {
            slow_syncs: DATA_SYNC
                .slow_syncs()
                .saturating_add(FULL_SYNC.slow_syncs()),
            sync_count: DATA_SYNC.count().saturating_add(FULL_SYNC.count()),
            sync_sum_us: DATA_SYNC.sum_us().saturating_add(FULL_SYNC.sum_us()),
        }
    }
}

#[derive(Clone, Copy, Debug)]
struct WindowSample {
    at: MonoInstant,
    avg_ms: f64,
    delta_count: u64,
}

/// Separated slow-disk placement view for the rebalance planner.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct SlowDiskView {
    /// Suspect nodes eligible for active evacuation. Empty when fewer than two healthy live
    /// peers remain (`live_nodes.len() < 3` or `live_nodes.len() - avoid.len() < 2`).
    pub(crate) evacuate: BTreeSet<u64>,
    /// All currently suspect nodes among `live_nodes`. Non-empty suppresses ordinary
    /// rebalancing and excludes these nodes from new placements even when evacuation is halted.
    pub(crate) avoid: BTreeSet<u64>,
}

#[derive(Default)]
struct NodeDiskState {
    last_report: Option<(MonoInstant, SyncHealthReport)>,
    last_window: Option<WindowSample>,
    consecutive_slow: u32,
    consecutive_healthy: u32,
    suspect: bool,
    suspect_since: Option<MonoInstant>,
    last_slow_at: Option<MonoInstant>,
    flap_count: u32,
    flap_decay_at: Option<MonoInstant>,
}

#[derive(Default)]
struct MonitorInner {
    nodes: BTreeMap<NodeId, NodeDiskState>,
}

/// Thread-safe per-voter slow-disk detector shared across leadership handoffs.
#[derive(Clone, Default)]
pub(crate) struct SlowDiskMonitor {
    inner: Arc<Mutex<MonitorInner>>,
    migrations_triggered: Arc<AtomicU64>,
}

impl SlowDiskMonitor {
    /// Records one presence sync report and updates the sender's suspicion state relative to peers.
    pub(crate) fn record(&self, node: NodeId, at: MonoInstant, report: SyncHealthReport) {
        let mut inner = self.inner.lock();
        let entry = inner.nodes.entry(node).or_default();
        let Some((prev_at, prev)) = entry.last_report else {
            entry.last_report = Some((at, report));
            return;
        };
        if at.0 <= prev_at.0 {
            return;
        }
        decay_flap_count(entry, at);
        // Process restart resets monotonic counters; re-baseline without flagging.
        if report.sync_count < prev.sync_count
            || report.sync_sum_us < prev.sync_sum_us
            || report.slow_syncs < prev.slow_syncs
        {
            entry.last_report = Some((at, report));
            entry.last_window = None;
            entry.consecutive_slow = 0;
            entry.consecutive_healthy = 0;
            return;
        }
        let elapsed_ns = at.0.saturating_sub(prev_at.0);
        if elapsed_ns < MIN_WINDOW_NS {
            return;
        }
        let delta_count = report.sync_count - prev.sync_count;
        let delta_slow = report.slow_syncs - prev.slow_syncs;
        let delta_sum_us = report.sync_sum_us - prev.sync_sum_us;

        // Wait until enough syncs accumulate unless slow syncs already appeared.
        // Idle silence never clears suspicion; an evacuated slow node must emit real
        // healthy probe windows to prove recovery.
        if delta_count < MIN_WINDOW_SYNCS && delta_slow < 2 {
            return;
        }

        let avg_ms = if delta_count > 0 {
            (delta_sum_us as f64) / (delta_count as f64) / 1000.0
        } else {
            0.0
        };
        entry.last_report = Some((at, report));
        entry.last_window = Some(WindowSample {
            at,
            avg_ms,
            delta_count,
        });

        // Gather fresh peer averages to distinguish single-disk stalls from cluster-wide I/O pressure.
        let mut peer_avgs: Vec<f64> = inner
            .nodes
            .iter()
            .filter(|(&other, _)| other != node)
            .filter_map(|(_, st)| {
                let w = st.last_window?;
                (at.0.saturating_sub(w.at.0) <= WINDOW_STALE_NS && w.delta_count > 0)
                    .then_some(w.avg_ms)
            })
            .collect();
        peer_avgs.sort_by(f64::total_cmp);
        let peer_median_ms = if peer_avgs.is_empty() {
            None
        } else {
            Some(peer_avgs[peer_avgs.len() / 2])
        };

        let relative_floor =
            peer_median_ms.map_or(SLOW_AVG_MS, |m| (m * RELATIVE_RATIO).max(SLOW_AVG_MS));
        let window_slow = peer_median_ms.is_some()
            && (delta_slow >= 2 || avg_ms >= SLOW_AVG_MS)
            && avg_ms >= relative_floor;

        let entry = inner.nodes.entry(node).or_default();
        if window_slow {
            entry.consecutive_slow = entry.consecutive_slow.saturating_add(1);
            entry.consecutive_healthy = 0;
            entry.last_slow_at = Some(at);
            entry.flap_decay_at = Some(at);
            if !entry.suspect && entry.consecutive_slow >= CONSECUTIVE_SLOW_WINDOWS {
                entry.suspect = true;
                entry.suspect_since = Some(at);
                entry.flap_count = entry.flap_count.saturating_add(1);
                tracing::warn!(
                    node = node.0,
                    avg_sync_ms = format_args!("{avg_ms:.1}"),
                    delta_slow,
                    peer_median_ms = peer_median_ms.unwrap_or(0.0),
                    flap_count = entry.flap_count,
                    "marking storage node slow-disk suspect"
                );
            }
        } else {
            entry.consecutive_slow = 0;
            if entry.suspect {
                if delta_slow == 0 && avg_ms < HEALTHY_AVG_MS {
                    entry.consecutive_healthy = entry.consecutive_healthy.saturating_add(1);
                    let backoff = flap_backoff_ns(entry.flap_count);
                    let anchor = entry.last_slow_at.or(entry.suspect_since).unwrap_or(at);
                    if entry.consecutive_healthy >= HEALTHY_WINDOWS_TO_CLEAR
                        && at.0.saturating_sub(anchor.0) >= backoff
                    {
                        entry.suspect = false;
                        entry.suspect_since = None;
                        entry.consecutive_healthy = 0;
                        // Keep flap_count intact on recovery; decay only over sustained
                        // healthy time (`FLAP_DECAY_INTERVAL_NS`).
                        entry.flap_decay_at = Some(at);
                        tracing::info!(
                            node = node.0,
                            avg_sync_ms = format_args!("{avg_ms:.1}"),
                            flap_count = entry.flap_count,
                            "storage node cleared slow-disk suspicion"
                        );
                    }
                } else {
                    entry.consecutive_healthy = 0;
                    if delta_slow > 0 || avg_ms >= SLOW_AVG_MS {
                        entry.last_slow_at = Some(at);
                        entry.flap_decay_at = Some(at);
                    }
                }
            }
        }
    }

    /// Returns whether `node_id` is currently marked slow-disk suspect.
    pub(crate) fn is_suspect(&self, node_id: u64) -> bool {
        let inner = self.inner.lock();
        inner
            .nodes
            .get(&NodeId(node_id))
            .is_some_and(|entry| entry.suspect)
    }

    /// Evaluates separated evacuation and avoidance sets among `live_nodes`.
    ///
    /// If fewer than two healthy live peers remain, `evacuate` is cleared to protect RF=2,
    /// while `avoid` retains every suspect node so ordinary rebalancing never migrates
    /// tablets onto slow disks.
    pub(crate) fn evaluate(&self, live_nodes: &BTreeSet<u64>) -> SlowDiskView {
        let inner = self.inner.lock();
        let avoid: BTreeSet<u64> = live_nodes
            .iter()
            .copied()
            .filter(|&id| {
                inner
                    .nodes
                    .get(&NodeId(id))
                    .is_some_and(|entry| entry.suspect)
            })
            .collect();
        // Never evacuate if fewer than two healthy peers exist to hold RF=2 pairs.
        let evacuate =
            if live_nodes.len() >= 3 && live_nodes.len().saturating_sub(avoid.len()) >= 2 {
                avoid.clone()
            } else {
                BTreeSet::new()
            };
        SlowDiskView { evacuate, avoid }
    }

    #[cfg(test)]
    pub(crate) fn suspect_nodes(
        &self,
        live_nodes: &BTreeSet<u64>,
        _now: MonoInstant,
    ) -> BTreeSet<u64> {
        self.evaluate(live_nodes).avoid
    }

    pub(crate) fn note_migration(&self) {
        self.migrations_triggered.fetch_add(1, Ordering::Relaxed);
    }

    pub(crate) fn migrations_triggered(&self) -> u64 {
        self.migrations_triggered.load(Ordering::Relaxed)
    }

    pub(crate) fn status_json(&self, live_nodes: &BTreeSet<u64>) -> serde_json::Value {
        let view = self.evaluate(live_nodes);
        let suspects: Vec<u64> = view.avoid.into_iter().collect();
        let evacuating: Vec<u64> = view.evacuate.into_iter().collect();
        serde_json::json!({
            "suspect_nodes": suspects,
            "evacuating_nodes": evacuating,
            "migrations_triggered": self.migrations_triggered(),
        })
    }
}

fn decay_flap_count(entry: &mut NodeDiskState, at: MonoInstant) {
    if entry.suspect || entry.flap_count == 0 {
        return;
    }
    let Some(anchor) = entry.flap_decay_at.or(entry.last_slow_at) else {
        return;
    };
    let elapsed = at.0.saturating_sub(anchor.0);
    let steps = u32::try_from(elapsed / FLAP_DECAY_INTERVAL_NS).unwrap_or(u32::MAX);
    if steps > 0 {
        entry.flap_count = entry.flap_count.saturating_sub(steps);
        entry.flap_decay_at = if entry.flap_count == 0 {
            None
        } else {
            let next_ns = anchor
                .0
                .saturating_add(u64::from(steps).saturating_mul(FLAP_DECAY_INTERVAL_NS));
            Some(MonoInstant(next_ns))
        };
    }
}

fn flap_backoff_ns(flap_count: u32) -> u64 {
    if flap_count <= 1 {
        return 0;
    }
    let shift = (flap_count - 2).min(3);
    BASE_FLAP_BACKOFF_NS
        .saturating_mul(1u64 << shift)
        .min(MAX_FLAP_BACKOFF_NS)
}

/// Snapshot of local node state used to decide whether a recovery probe fsync is needed.
#[derive(Clone, Copy, Debug)]
pub(crate) struct LocalProbeContext {
    pub(crate) now: MonoInstant,
    pub(crate) sync_health: SyncHealthReport,
    pub(crate) is_voter: bool,
    pub(crate) self_suspect: bool,
    pub(crate) self_evacuated: bool,
    pub(crate) disk_critical: bool,
}

/// One bounded, isolated recovery probe write + `fdatasync` / `F_FULLFSYNC`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct ProbeWork {
    path: PathBuf,
    seq: u64,
}

/// Outcome of executing one [`ProbeWork`].
#[derive(Debug)]
pub(crate) struct ProbeOutcome {
    /// Whether `sync_data` was invoked (and therefore recorded in `DATA_SYNC`).
    pub(crate) synced: bool,
    pub(crate) result: io::Result<()>,
}

impl ProbeWork {
    /// Overwrites 8 bytes at offset 0 of a dedicated scratch file using an isolated `RealFs`
    /// session and calls `sync_data()`. Never touches storage pool locks or WAL state, and
    /// feeds real disk latency into `hourwing_faultfs::latency::DATA_SYNC`.
    pub(crate) fn execute(self) -> ProbeOutcome {
        let fs = RealFs::default();
        let flags = Open {
            read: true,
            write: true,
            create: true,
            ..Open::default()
        };
        let file = match fs.open(&self.path, flags) {
            Ok(file) => file,
            Err(err) => {
                return ProbeOutcome {
                    synced: false,
                    result: Err(err),
                };
            }
        };
        let payload = self.seq.to_le_bytes();
        match file.write_at(&payload, 0) {
            Ok(n) if n == payload.len() => {}
            Ok(_) => {
                return ProbeOutcome {
                    synced: false,
                    result: Err(io::Error::new(
                        io::ErrorKind::WriteZero,
                        "short write on slow-disk probe file",
                    )),
                };
            }
            Err(err) => {
                return ProbeOutcome {
                    synced: false,
                    result: Err(err),
                };
            }
        }
        let result = file.sync_data();
        ProbeOutcome {
            synced: true,
            result,
        }
    }
}

/// Rate-limited local disk probe scheduler for evacuated or suspect storage nodes.
///
/// Healthy nodes never emit probe fsyncs. Active nodes whose organic writes already produce
/// `>= MIN_WINDOW_SYNCS` syncs per poll interval also skip probes. When probing is active,
/// frequency is hard-capped at `<= 1 Hz` (`PROBE_MIN_INTERVAL_NS`).
pub(crate) struct LocalSyncProbe {
    path: PathBuf,
    last_poll_counts: Option<(SyncHealthReport, u64)>,
    local_window_base: Option<(MonoInstant, SyncHealthReport)>,
    last_probe_at: Option<MonoInstant>,
    probe_seq: u64,
    probe_syncs_completed: u64,
    local_consecutive_slow: u32,
    local_consecutive_healthy: u32,
    local_slow_active: bool,
}

impl LocalSyncProbe {
    pub(crate) fn new(dir: PathBuf) -> Self {
        Self {
            path: dir.join(PROBE_FILENAME),
            last_poll_counts: None,
            local_window_base: None,
            last_probe_at: None,
            probe_seq: 0,
            probe_syncs_completed: 0,
            local_consecutive_slow: 0,
            local_consecutive_healthy: 0,
            local_slow_active: false,
        }
    }

    fn update_local_slow_state(&mut self, at: MonoInstant, report: SyncHealthReport) {
        let Some((prev_at, prev)) = self.local_window_base else {
            self.local_window_base = Some((at, report));
            return;
        };
        if at.0 <= prev_at.0 {
            return;
        }
        if report.sync_count < prev.sync_count
            || report.sync_sum_us < prev.sync_sum_us
            || report.slow_syncs < prev.slow_syncs
        {
            self.local_window_base = Some((at, report));
            self.local_consecutive_slow = 0;
            self.local_consecutive_healthy = 0;
            return;
        }
        if at.0.saturating_sub(prev_at.0) < MIN_WINDOW_NS {
            return;
        }
        let delta_count = report.sync_count - prev.sync_count;
        let delta_slow = report.slow_syncs - prev.slow_syncs;
        let delta_sum_us = report.sync_sum_us - prev.sync_sum_us;
        if delta_count < MIN_WINDOW_SYNCS && delta_slow < 2 {
            return;
        }
        let avg_ms = if delta_count > 0 {
            (delta_sum_us as f64) / (delta_count as f64) / 1000.0
        } else {
            0.0
        };
        self.local_window_base = Some((at, report));
        if delta_slow >= 2 || avg_ms >= SLOW_AVG_MS {
            self.local_consecutive_slow = self.local_consecutive_slow.saturating_add(1);
            self.local_consecutive_healthy = 0;
            if self.local_consecutive_slow >= CONSECUTIVE_SLOW_WINDOWS {
                self.local_slow_active = true;
            }
        } else {
            self.local_consecutive_slow = 0;
            if self.local_slow_active {
                if delta_slow == 0 && avg_ms < HEALTHY_AVG_MS {
                    self.local_consecutive_healthy =
                        self.local_consecutive_healthy.saturating_add(1);
                    if self.local_consecutive_healthy >= HEALTHY_WINDOWS_TO_CLEAR {
                        self.local_slow_active = false;
                        self.local_consecutive_healthy = 0;
                    }
                } else {
                    self.local_consecutive_healthy = 0;
                }
            }
        }
    }

    /// Evaluates whether one recovery probe sync should execute now.
    pub(crate) fn poll(&mut self, ctx: LocalProbeContext) -> Option<ProbeWork> {
        self.update_local_slow_state(ctx.now, ctx.sync_health);
        let organic_delta = match self.last_poll_counts {
            Some((prev_report, prev_probes)) => {
                let total_delta = ctx
                    .sync_health
                    .sync_count
                    .saturating_sub(prev_report.sync_count);
                let probe_delta = self.probe_syncs_completed.saturating_sub(prev_probes);
                total_delta.saturating_sub(probe_delta)
            }
            None => {
                self.last_poll_counts = Some((ctx.sync_health, self.probe_syncs_completed));
                return None;
            }
        };
        self.last_poll_counts = Some((ctx.sync_health, self.probe_syncs_completed));

        let needs_recovery_evidence =
            ctx.self_suspect || ctx.self_evacuated || (!ctx.is_voter && self.local_slow_active);
        if !needs_recovery_evidence || ctx.disk_critical || organic_delta >= MIN_WINDOW_SYNCS {
            return None;
        }
        if self
            .last_probe_at
            .is_some_and(|prev| ctx.now.0.saturating_sub(prev.0) < PROBE_MIN_INTERVAL_NS)
        {
            return None;
        }
        self.last_probe_at = Some(ctx.now);
        self.probe_seq = self.probe_seq.saturating_add(1);
        Some(ProbeWork {
            path: self.path.clone(),
            seq: self.probe_seq,
        })
    }

    pub(crate) fn finish_probe(&mut self, synced: bool) {
        if synced {
            self.probe_syncs_completed = self.probe_syncs_completed.saturating_add(1);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn nodes3() -> BTreeSet<u64> {
        [1, 2, 3].into_iter().collect()
    }

    fn feed_step(
        mon: &SlowDiskMonitor,
        at_sec: u64,
        totals: &mut [(u64, SyncHealthReport); 3],
        add: [(u64, u64, u64); 3],
    ) {
        let at = MonoInstant(at_sec * 1_000_000_000);
        for (idx, (slow, cnt, avg_ms)) in add.into_iter().enumerate() {
            let (id, rep) = &mut totals[idx];
            rep.slow_syncs += slow;
            rep.sync_count += cnt;
            rep.sync_sum_us += cnt * avg_ms * 1_000;
            mon.record(NodeId(*id), at, *rep);
        }
    }

    #[test]
    fn single_spike_does_not_flag_but_three_sustained_relative_windows_do() {
        let mon = SlowDiskMonitor::default();
        let mut totals = [
            (1, SyncHealthReport::default()),
            (2, SyncHealthReport::default()),
            (3, SyncHealthReport::default()),
        ];
        // Baseline sample at t=1s
        feed_step(&mon, 1, &mut totals, [(0, 10, 4), (0, 10, 4), (0, 10, 4)]);
        // One slow spike on node 1 at t=2s -> observation only
        feed_step(&mon, 2, &mut totals, [(2, 10, 80), (0, 10, 4), (0, 10, 4)]);
        assert!(mon
            .suspect_nodes(&nodes3(), MonoInstant(2_000_000_000))
            .is_empty());
        // Healthy window resets consecutive count
        feed_step(&mon, 3, &mut totals, [(0, 10, 5), (0, 10, 4), (0, 10, 4)]);
        // Three sustained slow windows on node 1
        for s in 4..=6 {
            feed_step(&mon, s, &mut totals, [(2, 10, 75), (0, 10, 5), (0, 10, 5)]);
        }
        assert_eq!(
            mon.suspect_nodes(&nodes3(), MonoInstant(6_000_000_000)),
            BTreeSet::from([1])
        );
        // Recovery requires sustained healthy windows
        for s in 7..=11 {
            feed_step(&mon, s, &mut totals, [(0, 10, 5), (0, 10, 5), (0, 10, 5)]);
            assert_eq!(
                mon.suspect_nodes(&nodes3(), MonoInstant(s * 1_000_000_000)),
                BTreeSet::from([1]),
                "must hold suspicion through hysteresis window {s}"
            );
        }
        feed_step(&mon, 12, &mut totals, [(0, 10, 5), (0, 10, 5), (0, 10, 5)]);
        assert!(mon
            .suspect_nodes(&nodes3(), MonoInstant(12_000_000_000))
            .is_empty());
    }

    #[test]
    fn cluster_wide_slowdown_never_triggers_migration() {
        let mon = SlowDiskMonitor::default();
        let mut totals = [
            (1, SyncHealthReport::default()),
            (2, SyncHealthReport::default()),
            (3, SyncHealthReport::default()),
        ];
        feed_step(
            &mon,
            1,
            &mut totals,
            [(0, 10, 60), (0, 10, 60), (0, 10, 60)],
        );
        for s in 2..=6 {
            feed_step(
                &mon,
                s,
                &mut totals,
                [(4, 10, 70), (4, 10, 65), (4, 10, 72)],
            );
        }
        let view = mon.evaluate(&nodes3());
        assert!(view.evacuate.is_empty());
        assert!(view.avoid.is_empty());
    }

    #[test]
    fn idle_evacuated_node_requires_healthy_probes_instead_of_idle_cooldown() {
        let mon = SlowDiskMonitor::default();
        let mut totals = [
            (1, SyncHealthReport::default()),
            (2, SyncHealthReport::default()),
            (3, SyncHealthReport::default()),
        ];
        feed_step(&mon, 1, &mut totals, [(0, 10, 4), (0, 10, 4), (0, 10, 4)]);
        feed_step(&mon, 2, &mut totals, [(0, 10, 4), (0, 10, 4), (0, 10, 4)]);
        for s in 3..=5 {
            feed_step(&mon, s, &mut totals, [(3, 10, 90), (0, 10, 4), (0, 10, 4)]);
        }
        assert_eq!(
            mon.suspect_nodes(&nodes3(), MonoInstant(5_000_000_000)),
            BTreeSet::from([1])
        );
        // Node 1 is evacuated and stops reporting sync deltas; advancing well past the
        // legacy 20s / 120s idle cooldown must NOT clear suspicion (neither via zero-delta
        // presence reports nor via suspect_nodes reads).
        for s in [20_u64, 26, 150, 600] {
            let at = MonoInstant(s * 1_000_000_000);
            mon.record(NodeId(1), at, totals[0].1);
            assert_eq!(
                mon.suspect_nodes(&nodes3(), at),
                BTreeSet::from([1]),
                "idle node 1 must stay suspect at t={s}s without healthy probe evidence"
            );
        }
        // Periodic slow probes (4 syncs @ 85ms every 4s) must keep node 1 suspect.
        for step in 1..=3_u64 {
            let s = 600 + step * 4;
            feed_step(&mon, s, &mut totals, [(0, 4, 85), (0, 10, 4), (0, 10, 4)]);
            assert_eq!(
                mon.suspect_nodes(&nodes3(), MonoInstant(s * 1_000_000_000)),
                BTreeSet::from([1]),
                "still-slow probe window at t={s}s must not clear suspicion"
            );
        }
        // Only sustained healthy probe windows (6 consecutive windows < 25ms) clear suspicion.
        for step in 1..=5_u64 {
            let s = 612 + step * 4;
            feed_step(&mon, s, &mut totals, [(0, 4, 4), (0, 10, 4), (0, 10, 4)]);
            assert_eq!(
                mon.suspect_nodes(&nodes3(), MonoInstant(s * 1_000_000_000)),
                BTreeSet::from([1]),
                "must hold suspicion through healthy probe window {step}/6"
            );
        }
        let clear_s = 612 + 6 * 4;
        feed_step(
            &mon,
            clear_s,
            &mut totals,
            [(0, 4, 4), (0, 10, 4), (0, 10, 4)],
        );
        assert!(mon
            .suspect_nodes(&nodes3(), MonoInstant(clear_s * 1_000_000_000))
            .is_empty());
    }

    #[test]
    fn flapping_disk_accumulates_backoff_and_decays_over_time() {
        let mon = SlowDiskMonitor::default();
        let mut totals = [
            (1, SyncHealthReport::default()),
            (2, SyncHealthReport::default()),
            (3, SyncHealthReport::default()),
        ];
        feed_step(&mon, 1, &mut totals, [(0, 10, 4), (0, 10, 4), (0, 10, 4)]);
        feed_step(&mon, 2, &mut totals, [(0, 10, 4), (0, 10, 4), (0, 10, 4)]);

        // Flap 1: 3 slow windows -> suspect, then 6 healthy windows -> clears.
        for s in 3..=5 {
            feed_step(&mon, s, &mut totals, [(2, 10, 85), (0, 10, 4), (0, 10, 4)]);
        }
        assert_eq!(
            mon.suspect_nodes(&nodes3(), MonoInstant(5_000_000_000)),
            BTreeSet::from([1])
        );
        for s in 6..=11 {
            feed_step(&mon, s, &mut totals, [(0, 10, 4), (0, 10, 4), (0, 10, 4)]);
        }
        assert!(mon
            .suspect_nodes(&nodes3(), MonoInstant(11_000_000_000))
            .is_empty());

        // Flap 2 immediately after recovery: backoff must accumulate (20s minimum hold),
        // so 6 healthy windows in 6 seconds must NOT clear suspicion yet.
        for s in 12..=14 {
            feed_step(&mon, s, &mut totals, [(2, 10, 85), (0, 10, 4), (0, 10, 4)]);
        }
        assert_eq!(
            mon.suspect_nodes(&nodes3(), MonoInstant(14_000_000_000)),
            BTreeSet::from([1])
        );
        for s in 15..=33 {
            feed_step(&mon, s, &mut totals, [(0, 10, 4), (0, 10, 4), (0, 10, 4)]);
            assert_eq!(
                mon.suspect_nodes(&nodes3(), MonoInstant(s * 1_000_000_000)),
                BTreeSet::from([1]),
                "flapping node 1 must hold suspicion through 20s backoff at t={s}s"
            );
        }
        feed_step(&mon, 34, &mut totals, [(0, 10, 4), (0, 10, 4), (0, 10, 4)]);
        assert!(mon
            .suspect_nodes(&nodes3(), MonoInstant(34_000_000_000))
            .is_empty());

        // After sustained healthy time (2 * 300s = 600s decay for flap_count=2), backoff resets
        // so a new isolated slow episode clears again after 6 healthy windows.
        feed_step(&mon, 635, &mut totals, [(0, 10, 4), (0, 10, 4), (0, 10, 4)]);
        for s in 636..=638 {
            feed_step(&mon, s, &mut totals, [(2, 10, 85), (0, 10, 4), (0, 10, 4)]);
        }
        assert_eq!(
            mon.suspect_nodes(&nodes3(), MonoInstant(638_000_000_000)),
            BTreeSet::from([1])
        );
        for s in 639..=643 {
            feed_step(&mon, s, &mut totals, [(0, 10, 4), (0, 10, 4), (0, 10, 4)]);
            assert_eq!(
                mon.suspect_nodes(&nodes3(), MonoInstant(s * 1_000_000_000)),
                BTreeSet::from([1])
            );
        }
        feed_step(&mon, 644, &mut totals, [(0, 10, 4), (0, 10, 4), (0, 10, 4)]);
        assert!(mon
            .suspect_nodes(&nodes3(), MonoInstant(644_000_000_000))
            .is_empty());
    }

    #[test]
    fn evaluate_separates_evacuate_and_avoid_for_two_suspects_two_nodes_and_offline_peer() {
        let mon = SlowDiskMonitor::default();
        let mut r1 = SyncHealthReport::default();
        let mut r2 = SyncHealthReport::default();
        let mut r3 = SyncHealthReport::default();
        let mut r4 = SyncHealthReport::default();
        let record_node = |id: u64, rep: &mut SyncHealthReport, sec: u64, avg_ms: u64| {
            rep.sync_count += 10;
            rep.sync_sum_us += 10 * avg_ms * 1_000;
            mon.record(NodeId(id), MonoInstant(sec * 1_000_000_000), *rep);
        };
        for s in 1..=2 {
            record_node(1, &mut r1, s, 4);
            record_node(2, &mut r2, s, 4);
            record_node(3, &mut r3, s, 4);
            record_node(4, &mut r4, s, 4);
        }
        // Flag node 1 suspect.
        for s in 3..=5 {
            record_node(1, &mut r1, s, 85);
            record_node(2, &mut r2, s, 4);
            record_node(3, &mut r3, s, 4);
            record_node(4, &mut r4, s, 4);
        }
        let v3 = mon.evaluate(&nodes3());
        assert_eq!(v3.evacuate, BTreeSet::from([1]));
        assert_eq!(v3.avoid, BTreeSet::from([1]));

        // Two-node live set (2-node cluster or 3-node cluster with node 3 offline):
        // evacuation is suppressed, but node 1 remains in avoid.
        let nodes2: BTreeSet<u64> = [1, 2].into_iter().collect();
        let v2 = mon.evaluate(&nodes2);
        assert!(v2.evacuate.is_empty());
        assert_eq!(v2.avoid, BTreeSet::from([1]));

        // Node 2 also becomes suspect -> {1, 2} both suspect.
        for s in 14..=16 {
            record_node(3, &mut r3, s, 4);
            record_node(4, &mut r4, s, 4);
            record_node(2, &mut r2, s, 85);
        }
        // In a 3-node cluster, only 1 healthy peer remains: evacuate is empty, avoid keeps {1, 2}.
        let v3_two = mon.evaluate(&nodes3());
        assert!(v3_two.evacuate.is_empty());
        assert_eq!(v3_two.avoid, BTreeSet::from([1, 2]));

        // In a 4-node cluster, 2 healthy peers {3, 4} remain: both {1, 2} can evacuate.
        let nodes4: BTreeSet<u64> = [1, 2, 3, 4].into_iter().collect();
        let v4_two = mon.evaluate(&nodes4);
        assert_eq!(v4_two.evacuate, BTreeSet::from([1, 2]));
        assert_eq!(v4_two.avoid, BTreeSet::from([1, 2]));
    }

    #[test]
    fn local_sync_probe_skips_healthy_and_busy_nodes_and_caps_rate_at_1hz() {
        let dir = tempfile::tempdir().unwrap();
        let mut probe = LocalSyncProbe::new(dir.path().to_path_buf());
        let mut rep = SyncHealthReport::default();

        // Healthy voter (both idle and busy) never emits a probe and never creates the file.
        for s in 1..=5_u64 {
            if s > 2 {
                rep.sync_count += 10;
                rep.sync_sum_us += 40_000;
            }
            assert!(probe
                .poll(LocalProbeContext {
                    now: MonoInstant(s * 1_000_000_000),
                    sync_health: rep,
                    is_voter: true,
                    self_suspect: false,
                    self_evacuated: false,
                    disk_critical: false,
                })
                .is_none());
        }
        assert!(!dir.path().join(PROBE_FILENAME).exists());

        // Suspect node with active organic writes (>= 4 syncs/s) skips probing.
        rep.sync_count += 8;
        rep.sync_sum_us += 680_000;
        assert!(probe
            .poll(LocalProbeContext {
                now: MonoInstant(6_000_000_000),
                sync_health: rep,
                is_voter: true,
                self_suspect: true,
                self_evacuated: false,
                disk_critical: false,
            })
            .is_none());

        // Evacuated + idle suspect node with critical disk suppresses probe.
        assert!(probe
            .poll(LocalProbeContext {
                now: MonoInstant(7_000_000_000),
                sync_health: rep,
                is_voter: true,
                self_suspect: true,
                self_evacuated: true,
                disk_critical: true,
            })
            .is_none());

        // Evacuated + idle suspect node emits 1 probe and executes a real 8-byte DATA_SYNC.
        let work = probe
            .poll(LocalProbeContext {
                now: MonoInstant(8_000_000_000),
                sync_health: rep,
                is_voter: true,
                self_suspect: true,
                self_evacuated: true,
                disk_critical: false,
            })
            .expect("idle suspect node must schedule a probe");
        let before_syncs = hourwing_faultfs::latency::DATA_SYNC.count();
        let outcome = work.execute();
        assert!(outcome.synced);
        assert!(outcome.result.is_ok());
        assert!(hourwing_faultfs::latency::DATA_SYNC.count() > before_syncs);
        let probe_file = dir.path().join(PROBE_FILENAME);
        assert_eq!(std::fs::metadata(&probe_file).unwrap().len(), 8);
        probe.finish_probe(outcome.synced);
        rep.sync_count += 1;

        // Hard 1 Hz rate limit: sub-second polls must not schedule another probe.
        for delta_ms in [100_u64, 500, 999] {
            assert!(probe
                .poll(LocalProbeContext {
                    now: MonoInstant(8_000_000_000 + delta_ms * 1_000_000),
                    sync_health: rep,
                    is_voter: true,
                    self_suspect: true,
                    self_evacuated: true,
                    disk_critical: false,
                })
                .is_none());
        }

        // At +1.0s, next probe is allowed and overwrites the same 8-byte file in place.
        let work2 = probe
            .poll(LocalProbeContext {
                now: MonoInstant(9_000_000_000),
                sync_health: rep,
                is_voter: true,
                self_suspect: true,
                self_evacuated: true,
                disk_critical: false,
            })
            .expect("probe must be allowed again after 1s interval");
        let outcome2 = work2.execute();
        assert!(outcome2.synced);
        assert!(outcome2.result.is_ok());
        assert_eq!(std::fs::metadata(&probe_file).unwrap().len(), 8);
        probe.finish_probe(outcome2.synced);
    }

    #[test]
    fn local_sync_probe_learner_self_detects_slow_and_stops_after_recovery() {
        let dir = tempfile::tempdir().unwrap();
        let mut probe = LocalSyncProbe::new(dir.path().to_path_buf());
        let mut rep = SyncHealthReport::default();

        // Baseline + 3 local slow windows on a non-voter learner.
        assert!(probe
            .poll(LocalProbeContext {
                now: MonoInstant(1_000_000_000),
                sync_health: rep,
                is_voter: false,
                self_suspect: false,
                self_evacuated: false,
                disk_critical: false,
            })
            .is_none());
        for s in 2..=4_u64 {
            rep.sync_count += 6;
            rep.sync_sum_us += 6 * 85_000;
            // Active writes still arriving -> no probe yet.
            assert!(probe
                .poll(LocalProbeContext {
                    now: MonoInstant(s * 1_000_000_000),
                    sync_health: rep,
                    is_voter: false,
                    self_suspect: false,
                    self_evacuated: false,
                    disk_critical: false,
                })
                .is_none());
        }
        // Writes stop: learner probes at 1 Hz until 6 healthy windows (24 probes).
        for step in 0..24_u64 {
            let s = 5 + step;
            let work = probe.poll(LocalProbeContext {
                now: MonoInstant(s * 1_000_000_000),
                sync_health: rep,
                is_voter: false,
                self_suspect: false,
                self_evacuated: false,
                disk_critical: false,
            });
            assert!(work.is_some(), "expected learner probe at step {step}");
            probe.finish_probe(true);
            rep.sync_count += 1;
            rep.sync_sum_us += 4_000;
        }
        // After 6th healthy window (24 healthy probe syncs), probing stops.
        assert!(probe
            .poll(LocalProbeContext {
                now: MonoInstant(29_000_000_000),
                sync_health: rep,
                is_voter: false,
                self_suspect: false,
                self_evacuated: false,
                disk_critical: false,
            })
            .is_none());
    }
}
