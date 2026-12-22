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
//!   healthy syncs (or outlast an exponentially backed-off cooldown when completely idle).

use hourwing_tablet_contract::{MonoInstant, NodeId};
use parking_lot::Mutex;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};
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
/// Consecutive healthy windows required before clearing suspicion under active writes.
const HEALTHY_WINDOWS_TO_CLEAR: u32 = 6;
/// Base cooldown before re-admitting an idle evacuated node (doubles on repeated flapping).
const BASE_IDLE_COOLDOWN_NS: u64 = 20_000_000_000;
const MAX_IDLE_COOLDOWN_NS: u64 = 120_000_000_000;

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
        // Process restart resets monotonic counters; re-baseline without flagging.
        if report.sync_count < prev.sync_count
            || report.sync_sum_us < prev.sync_sum_us
            || report.slow_syncs < prev.slow_syncs
        {
            entry.last_report = Some((at, report));
            entry.last_window = None;
            entry.consecutive_slow = 0;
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
        if delta_count < MIN_WINDOW_SYNCS && delta_slow < 2 {
            // Even when completely idle, clear suspicion only after cooldown elapses.
            if entry.suspect {
                let cooldown = idle_cooldown_ns(entry.flap_count);
                let anchor = entry.last_slow_at.or(entry.suspect_since).unwrap_or(at);
                if at.0.saturating_sub(anchor.0) >= cooldown {
                    entry.suspect = false;
                    entry.suspect_since = None;
                    entry.consecutive_slow = 0;
                    entry.consecutive_healthy = 0;
                }
            }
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
            if !entry.suspect && entry.consecutive_slow >= CONSECUTIVE_SLOW_WINDOWS {
                entry.suspect = true;
                entry.suspect_since = Some(at);
                entry.flap_count = entry.flap_count.saturating_add(1);
                tracing::warn!(
                    node = node.0,
                    avg_sync_ms = format_args!("{avg_ms:.1}"),
                    delta_slow,
                    peer_median_ms = peer_median_ms.unwrap_or(0.0),
                    "marking storage node slow-disk suspect"
                );
            }
        } else {
            entry.consecutive_slow = 0;
            if entry.suspect {
                if delta_slow == 0 && avg_ms < HEALTHY_AVG_MS {
                    entry.consecutive_healthy = entry.consecutive_healthy.saturating_add(1);
                    if entry.consecutive_healthy >= HEALTHY_WINDOWS_TO_CLEAR {
                        entry.suspect = false;
                        entry.suspect_since = None;
                        entry.consecutive_healthy = 0;
                        entry.flap_count = entry.flap_count.saturating_sub(1);
                        tracing::info!(
                            node = node.0,
                            avg_sync_ms = format_args!("{avg_ms:.1}"),
                            "storage node cleared slow-disk suspicion"
                        );
                    }
                } else {
                    entry.consecutive_healthy = 0;
                }
            }
        }
    }

    /// Returns currently suspect slow-disk nodes among `live_nodes`.
    /// Returns an empty set if fewer than two healthy nodes remain (cluster-wide slowdown guard).
    pub(crate) fn suspect_nodes(
        &self,
        live_nodes: &BTreeSet<u64>,
        now: MonoInstant,
    ) -> BTreeSet<u64> {
        if live_nodes.len() < 3 {
            return BTreeSet::new();
        }
        let mut inner = self.inner.lock();
        let mut suspects = BTreeSet::new();
        for &id in live_nodes {
            let Some(entry) = inner.nodes.get_mut(&NodeId(id)) else {
                continue;
            };
            if !entry.suspect {
                continue;
            }
            let cooldown = idle_cooldown_ns(entry.flap_count);
            let anchor = entry.last_slow_at.or(entry.suspect_since).unwrap_or(now);
            let idle = entry
                .last_window
                .is_none_or(|w| now.0.saturating_sub(w.at.0) > WINDOW_STALE_NS);
            if idle && now.0.saturating_sub(anchor.0) >= cooldown {
                entry.suspect = false;
                entry.suspect_since = None;
                entry.consecutive_slow = 0;
                entry.consecutive_healthy = 0;
                continue;
            }
            suspects.insert(id);
        }
        // Never evacuate if fewer than two healthy peers exist to hold RF=2 pairs.
        if live_nodes.len().saturating_sub(suspects.len()) < 2 {
            return BTreeSet::new();
        }
        suspects
    }

    pub(crate) fn note_migration(&self) {
        self.migrations_triggered.fetch_add(1, Ordering::Relaxed);
    }

    pub(crate) fn migrations_triggered(&self) -> u64 {
        self.migrations_triggered.load(Ordering::Relaxed)
    }

    pub(crate) fn status_json(
        &self,
        live_nodes: &BTreeSet<u64>,
        now: MonoInstant,
    ) -> serde_json::Value {
        let suspects: Vec<u64> = self.suspect_nodes(live_nodes, now).into_iter().collect();
        serde_json::json!({
            "suspect_nodes": suspects,
            "migrations_triggered": self.migrations_triggered(),
        })
    }
}

fn idle_cooldown_ns(flap_count: u32) -> u64 {
    let shift = flap_count.saturating_sub(1).min(3);
    BASE_IDLE_COOLDOWN_NS
        .saturating_mul(1u64 << shift)
        .min(MAX_IDLE_COOLDOWN_NS)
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
        assert!(mon
            .suspect_nodes(&nodes3(), MonoInstant(6_000_000_000))
            .is_empty());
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
}
