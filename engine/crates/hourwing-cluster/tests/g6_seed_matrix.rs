// SPDX-License-Identifier: Apache-2.0
//! Gate `M1-G6` criterion G6-3: randomized three-node fault schedules.
//!
//! Each seed bootstraps a fresh 3-node `DiskClusterSimHarness` and runs a seeded schedule that
//! interleaves foreground writes, L0/L1 compaction, `T_switch` promotion, D5 whole-tablet
//! migration, `CrashFs` power loss with failover, reboot with backfill and donor reclaim, and
//! control-plane partitions (isolated leader, isolated follower, cut leader link). `Inv1`-`Inv10`
//! are checked after every step. At the end every node is restored and the reads of every route
//! key must match the client ledger: every acknowledged sample is present and nothing appears
//! that was never sent.
//!
//! Profiles (`HOURWING_G6_PROFILE`):
//! - `v1`: the original schedule, kept unchanged so older receipts reproduce.
//! - `v2` (default) adds:
//!   - same-tag retries of recent writes, which must return the original receipts (`Inv6`);
//!   - strong reads during the schedule, checked against the client ledger (`Inv5`);
//!   - writes through a router snapshot taken before a migration or failover, which must fail
//!     or commit in the tablet's current epoch (`Inv1`);
//!   - crashes that also cut the node's control-plane voter off;
//!   - reboot and backfill as separate steps, so faults can land between them.
//!
//! - `v3` (W6) adds planned stop (graceful lease revocation + immediate failover without lease wait),
//!   short-stop return (rejoin keeping local prefix and copying only missing tail), and long-stop
//!   backfill (interim secondary completes full history while stopped node remains offline).
//!
//! Receipts count every op as selected, effective, no-op or rejected, and record the peak
//! `CrashFs` usage of any node.
//!
//! Environment:
//! - `HOURWING_G6_SEEDS` (default 16) and `HOURWING_G6_SEED_START` (default 0) pick the seeds.
//! - `HOURWING_G6_STEPS` (default 20) sets the steps per seed.
//! - `HOURWING_G6_PROFILE` is `v1`, `v2` (default), or `v3`.
//! - `HOURWING_G6_RECEIPT` writes a JSON receipt to that path.
//! - `HOURWING_G6_TRACE=1` prints every step of every seed.
//! - `HOURWING_G6_STOP_ON_FAILURE=1` stops after the first failing seed and writes its receipt.

#![forbid(unsafe_code)]

mod client_invariants;
mod g8_5_membership;

use hourwing_cluster::sim_harness::{
    ClusterWriteReceipt, DiskClusterSimHarness, SimClusterConfig, SimHarnessError,
};
use hourwing_faultfs::CrashLimits;
use hourwing_router::{IncomingSample, IncomingWriteSeries, RouteKey, StatelessRouter};
use hourwing_tablet_contract::{
    CanonicalLabel, Clock, NodeId, SampleValue, ScopeGroupId, TabletId,
};
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::time::{Duration, Instant};

const NODES: [NodeId; 3] = [NodeId(1), NodeId(2), NodeId(3)];
const ROUTE_KEYS: [&str; 3] = ["alpha", "beta", "gamma"];
const HOSTS: u64 = 6;
const STEP_MS: i64 = 1_000;
const STEP_NS: u64 = 1_000_000_000;
const RETRY_WINDOW: usize = 8;
const RETRY_MAX_AGE_MS: i64 = 300_000;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Profile {
    V1,
    V2,
    V3,
}

impl Profile {
    fn from_env() -> Self {
        match std::env::var("HOURWING_G6_PROFILE").ok().as_deref() {
            Some("v1") => Profile::V1,
            None | Some("v2") => Profile::V2,
            Some("v3") => Profile::V3,
            Some(other) => panic!("unknown HOURWING_G6_PROFILE {other:?}"),
        }
    }

    fn name(self) -> &'static str {
        match self {
            Profile::V1 => "v1",
            Profile::V2 => "v2",
            Profile::V3 => "v3",
        }
    }

    fn is_modern(self) -> bool {
        matches!(self, Profile::V2 | Profile::V3)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum Op {
    Write,
    RetryWrite,
    StrongRead,
    Compact,
    Promote,
    Migrate,
    CrashFailover,
    CrashWithVoter,
    PlannedStop,
    ShortStopReturn,
    LongStopBackfill,
    RebootBackfill,
    Reboot,
    Backfill,
    ReclaimDonors,
    IsolateLeader,
    IsolateFollower,
    CutLeaderLink,
    Heal,
}

impl Op {
    fn name(self) -> &'static str {
        match self {
            Op::Write => "write",
            Op::RetryWrite => "retry_write",
            Op::StrongRead => "strong_read",
            Op::Compact => "compact",
            Op::Promote => "promote",
            Op::Migrate => "migrate",
            Op::CrashFailover => "crash_failover",
            Op::CrashWithVoter => "crash_with_voter",
            Op::PlannedStop => "planned_stop",
            Op::ShortStopReturn => "short_stop_return",
            Op::LongStopBackfill => "long_stop_backfill",
            Op::RebootBackfill => "reboot_backfill",
            Op::Reboot => "reboot",
            Op::Backfill => "backfill",
            Op::ReclaimDonors => "reclaim_donors",
            Op::IsolateLeader => "isolate_leader",
            Op::IsolateFollower => "isolate_follower",
            Op::CutLeaderLink => "cut_leader_link",
            Op::Heal => "heal",
        }
    }
}

const STALE_ROUTER_WRITE: &str = "stale_router_write";

/// What an op actually did. A selected op can be a no-op (nothing to compact, no migration
/// candidate) or be rejected by an unhealthy cluster, which is allowed as long as it fails closed.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Outcome {
    Effective,
    Noop,
    Rejected,
}

struct Rng(u64);

impl Rng {
    fn new(seed: u64) -> Self {
        Self(
            seed.wrapping_mul(6_364_136_223_846_793_005)
                .wrapping_add(1_442_695_040_888_963_407)
                | 1,
        )
    }

    fn next(&mut self) -> u64 {
        self.0 ^= self.0 >> 12;
        self.0 ^= self.0 << 25;
        self.0 ^= self.0 >> 27;
        self.0.wrapping_mul(0x2545_F491_4F6C_DD1D)
    }

    fn below(&mut self, n: u64) -> u64 {
        self.next() % n
    }
}

fn mk_series(host: u64, ts: i64, value: f64) -> IncomingWriteSeries {
    IncomingWriteSeries {
        raw_labels: vec![
            (b"__name__".to_vec(), b"g6_metric".to_vec()),
            (b"host".to_vec(), format!("h-{host}").into_bytes()),
        ],
        samples: vec![IncomingSample::float(ts, value)],
    }
}

fn canonical(host: u64) -> Vec<CanonicalLabel> {
    vec![
        CanonicalLabel {
            name: "__name__".to_owned(),
            value: "g6_metric".to_owned(),
        },
        CanonicalLabel {
            name: "host".to_owned(),
            value: format!("h-{host}"),
        },
    ]
}

fn violation(invariant: &'static str, details: String) -> SimHarnessError {
    SimHarnessError::InvariantViolation { invariant, details }
}

fn commit_set(receipt: &ClusterWriteReceipt) -> BTreeSet<(u32, u64, u64, u64)> {
    receipt
        .tablet_commits
        .iter()
        .map(|(sg, tid, r, _)| (sg.0, tid.0, r.epoch.0, r.tablet_seq.0))
        .collect()
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Partition {
    None,
    Node(NodeId),
    Link(NodeId, NodeId),
}

#[derive(Clone)]
struct SentWrite {
    tag: u64,
    rk: usize,
    host: u64,
    ts: i64,
    sent_mono_ms: u64,
    value: f64,
    receipt: Option<ClusterWriteReceipt>,
}

#[derive(Default)]
struct OpCounts {
    selected: BTreeMap<&'static str, u64>,
    effective: BTreeMap<&'static str, u64>,
    noop: BTreeMap<&'static str, u64>,
    rejected: BTreeMap<&'static str, u64>,
}

impl OpCounts {
    fn record(&mut self, op: &'static str, outcome: Outcome) {
        let bucket = match outcome {
            Outcome::Effective => &mut self.effective,
            Outcome::Noop => &mut self.noop,
            Outcome::Rejected => &mut self.rejected,
        };
        *bucket.entry(op).or_default() += 1;
    }

    fn merge(&mut self, other: &OpCounts) {
        for (into, from) in [
            (&mut self.selected, &other.selected),
            (&mut self.effective, &other.effective),
            (&mut self.noop, &other.noop),
            (&mut self.rejected, &other.rejected),
        ] {
            for (op, n) in from {
                *into.entry(op).or_default() += n;
            }
        }
    }
}

struct SeedRun {
    seed: u64,
    profile: Profile,
    rng: Rng,
    harness: DiskClusterSimHarness,
    route_keys: Vec<RouteKey>,
    promoted: Vec<bool>,
    next_group: u32,
    next_tag: u64,
    ts: i64,
    crashed: Option<NodeId>,
    planned_down: bool,
    partition: Partition,
    backfill_pending: bool,
    prefixes_kept: usize,
    attempted: BTreeMap<(usize, u64), BTreeSet<(i64, u64)>>,
    acked: BTreeMap<(usize, u64), Vec<(i64, f64)>>,
    recent: VecDeque<SentWrite>,
    counts: OpCounts,
    max_disk_bytes: usize,
    max_disk_inodes: usize,
}

#[derive(Debug)]
enum SeedFailure {
    Invariant {
        step: usize,
        op: &'static str,
        detail: String,
    },
    Harness {
        step: usize,
        op: &'static str,
        detail: String,
    },
    Readback {
        detail: String,
    },
}

impl SeedFailure {
    fn is_invariant(&self) -> bool {
        matches!(
            self,
            SeedFailure::Invariant { .. } | SeedFailure::Readback { .. }
        )
    }
}

impl std::fmt::Display for SeedFailure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            SeedFailure::Invariant { step, op, detail } => {
                write!(f, "invariant violation at step {step} ({op}): {detail}")
            }
            SeedFailure::Harness { step, op, detail } => {
                write!(f, "harness error at step {step} ({op}): {detail}")
            }
            SeedFailure::Readback { detail } => write!(f, "readback mismatch: {detail}"),
        }
    }
}

fn classify(step: usize, op: Op, err: SimHarnessError) -> SeedFailure {
    match err {
        SimHarnessError::InvariantViolation { invariant, details } => SeedFailure::Invariant {
            step,
            op: op.name(),
            detail: format!("{invariant}: {details}"),
        },
        other => SeedFailure::Harness {
            step,
            op: op.name(),
            detail: other.to_string(),
        },
    }
}

impl SeedRun {
    fn new(seed: u64, profile: Profile) -> Result<Self, SimHarnessError> {
        let harness = DiskClusterSimHarness::bootstrap(SimClusterConfig::default())?;
        let route_keys = ROUTE_KEYS
            .iter()
            .map(|name| RouteKey::parse(&format!("seed-{seed}:{name}")).expect("route key"))
            .collect::<Vec<_>>();
        Ok(Self {
            seed,
            profile,
            rng: Rng::new(seed),
            harness,
            promoted: vec![false; route_keys.len()],
            route_keys,
            next_group: 10,
            next_tag: 1,
            ts: STEP_MS,
            crashed: None,
            planned_down: false,
            partition: Partition::None,
            backfill_pending: false,
            prefixes_kept: 0,
            attempted: BTreeMap::new(),
            acked: BTreeMap::new(),
            recent: VecDeque::new(),
            counts: OpCounts::default(),
            max_disk_bytes: 0,
            max_disk_inodes: 0,
        })
    }

    fn healthy(&self) -> bool {
        self.crashed.is_none() && self.partition == Partition::None && !self.backfill_pending
    }

    fn leader_id(&self) -> Result<NodeId, SimHarnessError> {
        Ok(self.harness.control_plane().active_leader()?.voter_id())
    }

    fn tick(&mut self) -> Result<(), SimHarnessError> {
        self.harness.advance_clock_ns(STEP_NS);
        self.harness.send_all_heartbeats()
    }

    fn track_disk(&mut self) {
        for (bytes, inodes) in self.harness.disk_usage().into_values() {
            self.max_disk_bytes = self.max_disk_bytes.max(bytes);
            self.max_disk_inodes = self.max_disk_inodes.max(inodes);
        }
    }

    fn pick_op(&mut self) -> Result<Op, SimHarnessError> {
        loop {
            let op = match self.profile {
                Profile::V1 => match self.rng.below(100) {
                    0..=39 => Op::Write,
                    40..=47 => Op::Compact,
                    48..=52 => Op::Promote,
                    53..=61 => Op::Migrate,
                    62..=70 => Op::CrashFailover,
                    71..=78 => Op::RebootBackfill,
                    79..=82 => Op::ReclaimDonors,
                    83..=87 => Op::IsolateLeader,
                    88..=91 => Op::IsolateFollower,
                    92..=94 => Op::CutLeaderLink,
                    _ => Op::Heal,
                },
                Profile::V2 => match self.rng.below(100) {
                    0..=29 => Op::Write,
                    30..=35 => Op::RetryWrite,
                    36..=43 => Op::StrongRead,
                    44..=46 => {
                        // With a live, reclaimable donor, give real retirement the compact slot.
                        // The v1 schedule always follows its original draws.
                        if self.reclaimable_donors()?.is_empty() {
                            Op::Compact
                        } else {
                            Op::ReclaimDonors
                        }
                    }
                    47..=49 => Op::Compact,
                    50..=53 => Op::Promote,
                    54..=60 => Op::Migrate,
                    61..=66 => Op::CrashFailover,
                    67..=69 => Op::CrashWithVoter,
                    70..=75 => Op::Reboot,
                    76..=79 => Op::Backfill,
                    80..=82 => {
                        if self.reclaimable_donors()?.is_empty() {
                            continue;
                        }
                        Op::ReclaimDonors
                    }
                    83..=86 => Op::IsolateLeader,
                    87..=89 => Op::IsolateFollower,
                    90..=92 => Op::CutLeaderLink,
                    _ => Op::Heal,
                },
                Profile::V3 => match self.rng.below(100) {
                    0..=25 => Op::Write,
                    26..=31 => Op::RetryWrite,
                    32..=38 => Op::StrongRead,
                    39..=41 => {
                        if self.reclaimable_donors()?.is_empty() {
                            Op::Compact
                        } else {
                            Op::ReclaimDonors
                        }
                    }
                    42..=44 => Op::Compact,
                    45..=47 => Op::Promote,
                    48..=52 => Op::Migrate,
                    53..=58 => Op::PlannedStop,
                    59..=64 => Op::ShortStopReturn,
                    65..=70 => Op::LongStopBackfill,
                    71..=74 => Op::CrashFailover,
                    75..=77 => Op::CrashWithVoter,
                    78..=82 => Op::Reboot,
                    83..=85 => Op::Backfill,
                    86..=88 => {
                        if self.reclaimable_donors()?.is_empty() {
                            continue;
                        }
                        Op::ReclaimDonors
                    }
                    89..=92 => Op::IsolateLeader,
                    93..=95 => Op::IsolateFollower,
                    96..=97 => Op::CutLeaderLink,
                    _ => Op::Heal,
                },
            };
            let unpromoted = self.promoted.iter().any(|p| !p);
            let allowed = match op {
                Op::Write | Op::Compact | Op::ReclaimDonors => true,
                Op::RetryWrite | Op::StrongRead => self.profile.is_modern(),
                Op::Promote => match self.profile {
                    Profile::V1 => self.crashed.is_none() && unpromoted,
                    Profile::V2 | Profile::V3 => {
                        self.crashed.is_none() && !self.backfill_pending && unpromoted
                    }
                },
                Op::Migrate | Op::CrashFailover => self.crashed.is_none(),
                Op::PlannedStop => {
                    self.profile == Profile::V3 && self.crashed.is_none() && !self.backfill_pending
                }
                Op::ShortStopReturn => {
                    self.profile == Profile::V3 && self.crashed.is_some() && self.planned_down
                }
                Op::LongStopBackfill => self.profile == Profile::V3 && self.crashed.is_some(),
                Op::CrashWithVoter => self.crashed.is_none() && self.partition == Partition::None,
                Op::RebootBackfill => self.profile == Profile::V1 && self.crashed.is_some(),
                Op::Reboot => self.crashed.is_some(),
                Op::Backfill => self.crashed.is_none() && self.backfill_pending,
                Op::IsolateLeader | Op::IsolateFollower | Op::CutLeaderLink => {
                    self.partition == Partition::None
                }
                Op::Heal => self.partition != Partition::None,
            };
            if allowed {
                return Ok(op);
            }
        }
    }

    fn record_attempt(&mut self, rk: usize, host: u64, ts: i64, value: f64) {
        self.attempted
            .entry((rk, host))
            .or_default()
            .insert((ts, value.to_bits()));
    }

    fn record_ack(&mut self, rk: usize, host: u64, ts: i64, value: f64) {
        self.acked.entry((rk, host)).or_default().push((ts, value));
    }

    fn remember(&mut self, sent: SentWrite) {
        self.recent.push_back(sent);
        if self.recent.len() > RETRY_WINDOW {
            self.recent.pop_front();
        }
    }

    fn alloc_tag(&mut self) -> u64 {
        let tag = self.next_tag;
        self.next_tag += 1;
        tag
    }

    fn write(&mut self) -> Result<Outcome, SimHarnessError> {
        let rk = self.rng.below(self.route_keys.len() as u64) as usize;
        let host = self.rng.below(HOSTS);
        let ts = self.ts;
        let value = (self.seed as f64) * 1_000_000.0 + ts as f64 + host as f64 / 8.0;
        let route_key = self.route_keys[rk].clone();
        let tag = match self.profile {
            Profile::V1 => None,
            Profile::V2 | Profile::V3 => Some(self.alloc_tag()),
        };
        self.record_attempt(rk, host, ts, value);
        let receipt = self.harness.write_series_for_route_key(
            &route_key,
            tag,
            &[mk_series(host, ts, value)],
            ts,
        )?;
        self.record_ack(rk, host, ts, value);
        if let Some(tag) = tag {
            self.remember(SentWrite {
                tag,
                rk,
                host,
                ts,
                sent_mono_ms: self.harness.clock().now().0 / 1_000_000,
                value,
                receipt: Some(receipt),
            });
        }
        Ok(Outcome::Effective)
    }

    /// Resends a recent write with the same tag and payload. An acknowledged original must come
    /// back as the same receipts with every sub-batch marked as a retry hit, even after the tablet
    /// moved or failed over (`Inv6`).
    fn retry_write(&mut self) -> Result<Outcome, SimHarnessError> {
        let now_mono_ms = self.harness.clock().now().0 / 1_000_000;
        let candidates: Vec<usize> = self
            .recent
            .iter()
            .enumerate()
            .filter(|(_, w)| {
                self.ts - w.ts < RETRY_MAX_AGE_MS
                    && now_mono_ms.saturating_sub(w.sent_mono_ms) < RETRY_MAX_AGE_MS as u64
            })
            .map(|(i, _)| i)
            .collect();
        if candidates.is_empty() {
            return Ok(Outcome::Noop);
        }
        let idx = candidates[self.rng.below(candidates.len() as u64) as usize];
        let sent = self.recent[idx].clone();
        let route_key = self.route_keys[sent.rk].clone();
        let result = self.harness.write_series_for_route_key(
            &route_key,
            Some(sent.tag),
            &[mk_series(sent.host, sent.ts, sent.value)],
            self.ts,
        );
        match (result, &sent.receipt) {
            (Ok(retry), Some(original)) => {
                let all_hits = retry.tablet_commits.iter().all(|(_, _, _, hit)| *hit);
                if commit_set(&retry) != commit_set(original) || !all_hits {
                    return Err(violation(
                        "Inv6CrossFailoverIdempotency",
                        format!(
                            "retry of tag {} returned {:?} (all retry hits: {all_hits}), original {:?}",
                            sent.tag,
                            commit_set(&retry),
                            commit_set(original)
                        ),
                    ));
                }
                Ok(Outcome::Effective)
            }
            (Ok(retry), None) => {
                self.record_ack(sent.rk, sent.host, sent.ts, sent.value);
                self.recent[idx].receipt = Some(retry);
                Ok(Outcome::Effective)
            }
            (Err(e @ SimHarnessError::InvariantViolation { .. }), _) => Err(e),
            (Err(e), Some(_)) if self.healthy() => Err(e),
            (Err(_), _) => Ok(Outcome::Rejected),
        }
    }

    /// Writes through a router snapshot taken before the last migration or failover. The write
    /// must fail, or commit only in each tablet's current catalog epoch (`Inv1`).
    fn stale_router_write(&mut self, stale: StatelessRouter) -> Result<Outcome, SimHarnessError> {
        let rk = self.rng.below(self.route_keys.len() as u64) as usize;
        let host = self.rng.below(HOSTS);
        let ts = self.ts;
        let value = (self.seed as f64) * 1_000_000.0 + ts as f64 + host as f64 / 8.0 + 0.5;
        let route_key = self.route_keys[rk].clone();
        let tag = self.alloc_tag();
        self.record_attempt(rk, host, ts, value);
        let fresh = std::mem::replace(self.harness.router_mut(), stale);
        let result = self.harness.write_series_for_route_key(
            &route_key,
            Some(tag),
            &[mk_series(host, ts, value)],
            ts,
        );
        *self.harness.router_mut() = fresh;
        self.harness.refresh_router()?;
        let (receipt, outcome) = match result {
            Ok(receipt) => {
                let cat = self
                    .harness
                    .control_plane()
                    .active_leader()?
                    .store()
                    .catalog_snapshot();
                for (sg, tid, r, _) in &receipt.tablet_commits {
                    let current = cat.tablets.get(&(sg.0, tid.0)).map(|t| t.epoch);
                    if current != Some(r.epoch.0) {
                        return Err(violation(
                            "Inv1SinglePrimaryPerEpoch",
                            format!(
                                "stale-router write committed {sg:?}/{tid:?} in epoch {}, catalog epoch {current:?}",
                                r.epoch.0
                            ),
                        ));
                    }
                }
                self.record_ack(rk, host, ts, value);
                (Some(receipt), Outcome::Effective)
            }
            Err(e @ SimHarnessError::InvariantViolation { .. }) => return Err(e),
            Err(_) => (None, Outcome::Rejected),
        };
        self.remember(SentWrite {
            tag,
            rk,
            host,
            ts,
            sent_mono_ms: self.harness.clock().now().0 / 1_000_000,
            value,
            receipt,
        });
        Ok(outcome)
    }

    fn maybe_stale_router_write(
        &mut self,
        before: Option<StatelessRouter>,
        outcome: Outcome,
    ) -> Result<(), SimHarnessError> {
        let Some(stale) = before else {
            return Ok(());
        };
        if outcome != Outcome::Effective || self.rng.below(2) != 0 {
            return Ok(());
        }
        *self.counts.selected.entry(STALE_ROUTER_WRITE).or_default() += 1;
        let outcome = self.stale_router_write(stale)?;
        self.counts.record(STALE_ROUTER_WRITE, outcome);
        Ok(())
    }

    /// Reads one route key with a strong read and checks it against the client ledger (`Inv5`).
    fn strong_read(&mut self) -> Result<Outcome, SimHarnessError> {
        let written: Vec<usize> = (0..self.route_keys.len())
            .filter(|&rk| self.attempted.keys().any(|(r, _)| *r == rk))
            .collect();
        if written.is_empty() {
            return Ok(Outcome::Noop);
        }
        let rk = written[self.rng.below(written.len() as u64) as usize];
        match self.ledger_check(rk) {
            Ok(()) => Ok(Outcome::Effective),
            Err(e @ SimHarnessError::InvariantViolation { .. }) => Err(e),
            Err(e) if self.healthy() => Err(e),
            Err(_) => Ok(Outcome::Rejected),
        }
    }

    fn ledger_check(&mut self, rk: usize) -> Result<(), SimHarnessError> {
        let name = ROUTE_KEYS[rk];
        let route_key = self.route_keys[rk].clone();
        let result =
            self.harness
                .query_range_for_route_key(&route_key, 0, self.ts + STEP_MS, None)?;
        for ((_, host), points) in self.acked.iter().filter(|((r, _), _)| *r == rk) {
            let got = result
                .series_points
                .get(&canonical(*host))
                .map(Vec::as_slice)
                .unwrap_or_default();
            for &(ts, value) in points {
                let found = got.iter().any(|(gts, gv)| {
                    *gts == ts
                        && matches!(gv, SampleValue::Float(v) if v.to_bits() == value.to_bits())
                });
                if !found {
                    return Err(violation(
                        "Inv5ReadCompletenessFailClosed",
                        format!(
                            "{name} h-{host} acked sample at {ts} missing (read {} points)",
                            got.len()
                        ),
                    ));
                }
            }
        }
        for (labels, points) in &result.series_points {
            let host = (0..HOSTS).find(|&h| canonical(h) == *labels);
            let sent = host.and_then(|h| self.attempted.get(&(rk, h)));
            for (ts, value) in points {
                let known = match (sent, value) {
                    (Some(sent), SampleValue::Float(v)) => sent.contains(&(*ts, v.to_bits())),
                    _ => false,
                };
                if !known {
                    return Err(violation(
                        "Inv5ReadCompletenessFailClosed",
                        format!("{name} returned {labels:?} at {ts} = {value:?}, never sent"),
                    ));
                }
            }
        }
        Ok(())
    }

    fn promote(&mut self) -> Result<Outcome, SimHarnessError> {
        let candidates: Vec<usize> = (0..self.promoted.len())
            .filter(|&i| !self.promoted[i])
            .collect();
        let rk = candidates[self.rng.below(candidates.len() as u64) as usize];
        let switch_ts = self.ts + STEP_MS;
        let route_key = self.route_keys[rk].clone();
        self.harness.promote_tenant_to_dedicated_group(
            &route_key,
            ScopeGroupId(self.next_group),
            switch_ts,
        )?;
        self.next_group += 1;
        self.promoted[rk] = true;
        self.ts = switch_ts;
        Ok(Outcome::Effective)
    }

    fn migrate(&mut self) -> Result<Outcome, SimHarnessError> {
        let cat = self
            .harness
            .control_plane()
            .active_leader()?
            .store()
            .catalog_snapshot();
        let strict = self.profile.is_modern();
        let candidates: Vec<(u32, u64, u64, u64)> = cat
            .tablets
            .values()
            .filter(|t| t.active_migration.is_none() && t.secondary_caught_up)
            .filter(|t| !strict || t.primary_caught_up)
            .filter_map(|t| {
                t.secondary
                    .map(|s| (t.scope_group, t.tablet_id, t.primary, s))
            })
            .collect();
        if candidates.is_empty() {
            return Ok(Outcome::Noop);
        }
        let (sg, tid, primary, secondary) =
            candidates[self.rng.below(candidates.len() as u64) as usize];
        let Some(target) = NODES
            .into_iter()
            .find(|n| n.0 != primary && n.0 != secondary)
        else {
            return Ok(Outcome::Noop);
        };
        let source = if self.rng.below(2) == 0 {
            NodeId(primary)
        } else {
            NodeId(secondary)
        };
        self.harness
            .run_full_tablet_migration(ScopeGroupId(sg), TabletId(tid), source, target)?;
        Ok(Outcome::Effective)
    }

    fn crash_failover(&mut self) -> Result<Outcome, SimHarnessError> {
        let victim = NODES[self.rng.below(3) as usize];
        self.harness.crash_node_power_loss(victim)?;
        self.crashed = Some(victim);
        self.planned_down = false;
        self.harness.advance_clock_ns(8 * STEP_NS);
        self.harness.failover_tablets_from_crashed_node(victim)?;
        Ok(Outcome::Effective)
    }

    fn planned_stop(&mut self) -> Result<Outcome, SimHarnessError> {
        let victim = NODES[self.rng.below(3) as usize];
        self.harness.planned_stop_node(victim)?;
        self.crashed = Some(victim);
        self.planned_down = true;
        Ok(Outcome::Effective)
    }

    fn short_stop_return(&mut self) -> Result<Outcome, SimHarnessError> {
        let Some(victim) = self.crashed.take() else {
            return Ok(Outcome::Noop);
        };
        self.planned_down = false;
        let stats = self.harness.short_stop_return_node(victim)?;
        self.prefixes_kept += stats.prefixes_kept;
        // Finish any remaining interim tablets that had no donor on `victim`.
        let _ = self.harness.run_background_backfill(None)?;
        self.backfill_pending = false;
        Ok(if stats.tablets_returned > 0 {
            Outcome::Effective
        } else {
            Outcome::Noop
        })
    }

    fn long_stop_backfill(&mut self) -> Result<Outcome, SimHarnessError> {
        let Some(victim) = self.crashed else {
            return Ok(Outcome::Noop);
        };
        let completed = self.harness.long_stop_backfill_while_offline(victim)?;
        self.planned_down = false;
        self.backfill_pending = false;
        Ok(if completed > 0 {
            Outcome::Effective
        } else {
            Outcome::Noop
        })
    }

    /// Power loss that also takes the node's control-plane voter off the network, so a crashed
    /// leader forces an election before the failover.
    fn crash_with_voter(&mut self) -> Result<Outcome, SimHarnessError> {
        let victim = NODES[self.rng.below(3) as usize];
        self.isolate_node(victim)?;
        self.harness.crash_node_power_loss(victim)?;
        self.crashed = Some(victim);
        self.planned_down = false;
        self.harness.advance_clock_ns(8 * STEP_NS);
        self.harness.failover_tablets_from_crashed_node(victim)?;
        Ok(Outcome::Effective)
    }

    fn reboot_backfill(&mut self) -> Result<Outcome, SimHarnessError> {
        let Some(victim) = self.crashed.take() else {
            return Ok(Outcome::Noop);
        };
        self.planned_down = false;
        self.harness.reboot_crashed_node(victim)?;
        self.harness.run_background_backfill(None)?;
        Ok(Outcome::Effective)
    }

    fn reboot(&mut self) -> Result<Outcome, SimHarnessError> {
        let Some(victim) = self.crashed.take() else {
            return Ok(Outcome::Noop);
        };
        self.planned_down = false;
        self.harness.reboot_crashed_node(victim)?;
        self.backfill_pending = true;
        Ok(Outcome::Effective)
    }

    fn backfill(&mut self) -> Result<Outcome, SimHarnessError> {
        let completed = self.harness.run_background_backfill(None)?;
        self.backfill_pending = false;
        Ok(if completed == 0 {
            Outcome::Noop
        } else {
            Outcome::Effective
        })
    }

    fn compact(&mut self) -> Result<Outcome, SimHarnessError> {
        let (l0, l1) = self.harness.checkpoint_and_compact_all()?;
        Ok(if l0 + l1 == 0 {
            Outcome::Noop
        } else {
            Outcome::Effective
        })
    }

    fn reclaimable_donors(&self) -> Result<Vec<(ScopeGroupId, TabletId, NodeId)>, SimHarnessError> {
        let cat = self
            .harness
            .control_plane()
            .active_leader()?
            .store()
            .catalog_snapshot();
        let mut retire = Vec::new();
        for t in cat.tablets.values() {
            if !(t.primary_caught_up && t.secondary_caught_up) || t.active_migration.is_some() {
                continue;
            }
            for &donor in t.retained_donors.keys() {
                if Some(NodeId(donor)) != self.crashed {
                    retire.push((
                        ScopeGroupId(t.scope_group),
                        TabletId(t.tablet_id),
                        NodeId(donor),
                    ));
                }
            }
        }
        Ok(retire)
    }

    fn reclaim_donors(&mut self) -> Result<Outcome, SimHarnessError> {
        let retire = self.reclaimable_donors()?;
        if retire.is_empty() {
            return Ok(Outcome::Noop);
        }
        for (group, tid, donor) in retire {
            self.harness
                .retire_and_reclaim_retained_donor(group, tid, donor)?;
        }
        Ok(Outcome::Effective)
    }

    /// Cuts `target` off the control-plane network. If it was the leader, waits for a new leader
    /// and its silence window.
    fn isolate_node(&mut self, target: NodeId) -> Result<(), SimHarnessError> {
        let was_leader = self.leader_id()? == target;
        let cluster = self.harness.control_plane().cluster().clone();
        cluster.network_hub().isolate_node(target.0);
        if was_leader {
            self.harness.advance_clock_ns(3_100_000_000);
            let candidate = NODES
                .into_iter()
                .filter(|&n| n != target)
                .nth(self.rng.below(2) as usize)
                .expect("candidate");
            if cluster.current_leader_handle().is_none() {
                let _ = cluster.trigger_election_on(candidate);
            }
            let new_leader = cluster.wait_for_leader(Duration::from_secs(5))?;
            let silence = new_leader.silence_window_remaining_ns(self.harness.clock().now());
            self.harness.advance_clock_ns(silence + 1);
        }
        self.partition = Partition::Node(target);
        Ok(())
    }

    fn isolate(&mut self, leader: bool) -> Result<Outcome, SimHarnessError> {
        let leader_id = self.leader_id()?;
        let target = if leader {
            leader_id
        } else {
            let followers: Vec<NodeId> = NODES.into_iter().filter(|&n| n != leader_id).collect();
            followers[self.rng.below(2) as usize]
        };
        self.isolate_node(target)?;
        Ok(Outcome::Effective)
    }

    fn cut_leader_link(&mut self) -> Result<Outcome, SimHarnessError> {
        let leader_id = self.leader_id()?;
        let followers: Vec<NodeId> = NODES.into_iter().filter(|&n| n != leader_id).collect();
        let peer = followers[self.rng.below(2) as usize];
        self.harness
            .control_plane()
            .cluster()
            .network_hub()
            .block_symmetric(leader_id.0, peer.0);
        self.partition = Partition::Link(leader_id, peer);
        Ok(Outcome::Effective)
    }

    fn heal(&mut self) -> Result<Outcome, SimHarnessError> {
        let cluster = self.harness.control_plane().cluster().clone();
        cluster.network_hub().heal_all();
        cluster.wait_for_log_convergence(Duration::from_secs(5))?;
        self.partition = Partition::None;
        Ok(Outcome::Effective)
    }

    fn apply(&mut self, op: Op) -> Result<Outcome, SimHarnessError> {
        let before = (self.profile.is_modern()
            && matches!(
                op,
                Op::Migrate | Op::CrashFailover | Op::CrashWithVoter | Op::PlannedStop
            ))
        .then(|| self.harness.router().clone());
        let outcome = match op {
            Op::Write => self.write(),
            Op::RetryWrite => self.retry_write(),
            Op::StrongRead => self.strong_read(),
            Op::Compact => self.compact(),
            Op::Promote => self.promote(),
            Op::Migrate => self.migrate(),
            Op::CrashFailover => self.crash_failover(),
            Op::CrashWithVoter => self.crash_with_voter(),
            Op::PlannedStop => self.planned_stop(),
            Op::ShortStopReturn => self.short_stop_return(),
            Op::LongStopBackfill => self.long_stop_backfill(),
            Op::RebootBackfill => self.reboot_backfill(),
            Op::Reboot => self.reboot(),
            Op::Backfill => self.backfill(),
            Op::ReclaimDonors => self.reclaim_donors(),
            Op::IsolateLeader => self.isolate(true),
            Op::IsolateFollower => self.isolate(false),
            Op::CutLeaderLink => self.cut_leader_link(),
            Op::Heal => self.heal(),
        }?;
        self.maybe_stale_router_write(before, outcome)?;
        Ok(outcome)
    }

    fn run(&mut self, steps: usize) -> Result<(), SeedFailure> {
        let trace = std::env::var_os("HOURWING_G6_TRACE").is_some();
        for step in 0..steps {
            let op = self.pick_op().map_err(|e| SeedFailure::Harness {
                step,
                op: "select",
                detail: e.to_string(),
            })?;
            if trace {
                eprintln!("seed {} step {step}: {}", self.seed, op.name());
            }
            *self.counts.selected.entry(op.name()).or_default() += 1;
            let outcome = self.apply(op).map_err(|e| classify(step, op, e))?;
            self.counts.record(op.name(), outcome);
            self.ts += STEP_MS;
            self.tick().map_err(|e| classify(step, op, e))?;
            self.harness
                .verify_all_invariants()
                .map_err(|e| classify(step, op, e))?;
            self.track_disk();
        }
        self.restore(steps)?;
        self.readback()
    }

    fn restore(&mut self, step: usize) -> Result<(), SeedFailure> {
        if self.partition != Partition::None {
            self.heal().map_err(|e| classify(step, Op::Heal, e))?;
        }
        if self.crashed.is_some() {
            self.reboot_backfill()
                .map_err(|e| classify(step, Op::RebootBackfill, e))?;
        }
        self.harness
            .run_background_backfill(None)
            .map_err(|e| classify(step, Op::RebootBackfill, e))?;
        self.backfill_pending = false;
        self.tick().map_err(|e| classify(step, Op::Heal, e))?;
        self.harness
            .verify_all_invariants()
            .map_err(|e| classify(step, Op::Heal, e))?;
        self.track_disk();
        Ok(())
    }

    fn readback(&mut self) -> Result<(), SeedFailure> {
        for (rk, name) in ROUTE_KEYS.iter().enumerate() {
            if !self.attempted.keys().any(|(r, _)| *r == rk) {
                continue;
            }
            self.ledger_check(rk).map_err(|e| SeedFailure::Readback {
                detail: format!("{name}: {e}"),
            })?;
        }
        Ok(())
    }
}

fn env_u64(name: &str, default: u64) -> u64 {
    std::env::var(name)
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(default)
}

#[test]
fn g6_reclaim_selection_reflects_the_disk_state_in_v2() {
    // Seed 53 draws donor retirement first. A fresh cluster has no old replica to retire.
    for (profile, expected) in [(Profile::V1, 1), (Profile::V2, 0)] {
        let mut run = SeedRun::new(53, profile).unwrap();
        run.run(1).unwrap();
        assert_eq!(
            run.counts.noop.get("reclaim_donors").copied().unwrap_or(0),
            expected
        );
        run.harness.shutdown().unwrap();
    }

    let mut run = SeedRun::new(53, Profile::V2).unwrap();
    run.write().unwrap();
    let (group, tid, _, _) = run
        .recent
        .back()
        .unwrap()
        .receipt
        .as_ref()
        .unwrap()
        .tablet_commits[0];
    let cat = run
        .harness
        .control_plane()
        .active_leader()
        .unwrap()
        .store()
        .catalog_snapshot();
    let old = NodeId(cat.tablets[&(group.0, tid.0)].primary);
    run.harness.crash_node_power_loss(old).unwrap();
    run.harness.advance_clock_ns(8 * STEP_NS);
    run.harness.failover_tablets_from_crashed_node(old).unwrap();
    run.harness.reboot_crashed_node(old).unwrap();
    run.harness.run_background_backfill(None).unwrap();
    run.rng = Rng::new(53);
    run.run(1).unwrap();
    assert_eq!(run.counts.effective.get("reclaim_donors"), Some(&1));
    run.harness.shutdown().unwrap();
}

#[test]
fn g6_three_node_seeded_fault_matrix() {
    let seeds = env_u64("HOURWING_G6_SEEDS", 16);
    let start = env_u64("HOURWING_G6_SEED_START", 0);
    let steps = env_u64("HOURWING_G6_STEPS", 20) as usize;
    let profile = Profile::from_env();
    let stop_on_failure = std::env::var("HOURWING_G6_STOP_ON_FAILURE").as_deref() == Ok("1");
    let started = Instant::now();

    let mut totals = OpCounts::default();
    let mut acked_samples = 0u64;
    let mut attempted_samples = 0u64;
    let mut max_disk_bytes = 0usize;
    let mut max_disk_inodes = 0usize;
    let mut failures = Vec::new();
    let mut executed = 0;
    for seed in start..start + seeds {
        if stop_on_failure && !failures.is_empty() {
            break;
        }
        executed += 1;
        let mut run = match SeedRun::new(seed, profile) {
            Ok(run) => run,
            Err(e) => {
                failures.push((
                    seed,
                    SeedFailure::Harness {
                        step: 0,
                        op: "bootstrap",
                        detail: e.to_string(),
                    },
                ));
                continue;
            }
        };
        let outcome = run.run(steps);
        totals.merge(&run.counts);
        acked_samples += run.acked.values().map(|v| v.len() as u64).sum::<u64>();
        attempted_samples += run.attempted.values().map(|v| v.len() as u64).sum::<u64>();
        max_disk_bytes = max_disk_bytes.max(run.max_disk_bytes);
        max_disk_inodes = max_disk_inodes.max(run.max_disk_inodes);
        let _ = run.harness.shutdown();
        if let Err(failure) = outcome {
            eprintln!("seed {seed}: {failure}");
            failures.push((seed, failure));
        }
    }

    let violations = failures.iter().filter(|(_, f)| f.is_invariant()).count();
    let harness_errors = failures.len() - violations;
    let elapsed = started.elapsed().as_secs_f64();
    eprintln!(
        "G6-3 {}: seeds {start}..{} steps {steps} violations {violations} harness_errors {harness_errors} acked_samples {acked_samples} attempted_samples {attempted_samples} max_disk_bytes {max_disk_bytes} max_disk_inodes {max_disk_inodes} in {elapsed:.1}s\n  selected {:?}\n  effective {:?}\n  noop {:?}\n  rejected {:?}",
        profile.name(),
        start + executed,
        totals.selected,
        totals.effective,
        totals.noop,
        totals.rejected,
    );

    if let Ok(path) = std::env::var("HOURWING_G6_RECEIPT") {
        let receipt = serde_json::json!({
            "gate": "M1-G6",
            "criterion": "G6-3",
            "profile": profile.name(),
            "seed_start": start,
            "seeds": executed,
            "steps_per_seed": steps,
            "ops": totals.selected,
            "effective_ops": totals.effective,
            "noop_ops": totals.noop,
            "rejected_ops": totals.rejected,
            "acked_samples": acked_samples,
            "attempted_samples": attempted_samples,
            "max_disk_bytes": max_disk_bytes,
            "max_disk_inodes": max_disk_inodes,
            "invariant_violations": violations,
            "harness_errors": harness_errors,
            "failures": failures
                .iter()
                .map(|(seed, f)| serde_json::json!({"seed": seed, "failure": f.to_string()}))
                .collect::<Vec<_>>(),
            "elapsed_seconds": elapsed,
            "passed": failures.is_empty(),
        });
        std::fs::write(&path, serde_json::to_vec_pretty(&receipt).expect("json"))
            .expect("write receipt");
    }

    assert!(
        failures.is_empty(),
        "{violations} invariant violations and {harness_errors} harness errors over {executed} seeds"
    );
}

/// Seeds 57, 144 and 182 once left a node in both the active pair and `retained_donors` after a
/// migration or failover moved the tablet back onto it, so reclaiming that "donor" deleted a live
/// replica. Keep them as a fixed regression on the `v1` schedule that found them.
#[test]
fn g6_rejoined_member_is_not_a_retained_donor() {
    for seed in [57, 144, 182] {
        let mut run = SeedRun::new(seed, Profile::V1).expect("bootstrap");
        let outcome = run.run(20);
        let _ = run.harness.shutdown();
        if let Err(failure) = outcome {
            panic!("seed {seed}: {failure}");
        }
    }
}

/// A full disk must fail writes closed: no acknowledgement for data that is not durable on both
/// replicas, invariants still hold, and once space is back the cluster accepts writes again and
/// every acknowledged sample reads back.
#[test]
fn g6_disk_full_fails_closed_and_recovers() {
    use hourwing_tablet_contract::{
        CommittedReadView, ContractError, ReadWatermark, TabletRole, TabletStorageEngine, TimeRange,
    };

    let mut run = SeedRun::new(4242, Profile::V2).expect("bootstrap");
    for _ in 0..6 {
        run.write().expect("write before disk full");
        run.ts += STEP_MS;
        run.tick().expect("tick");
    }
    // Pin the probes to the same series so every phase exercises the same storage session.
    let last = run.recent.back().expect("acknowledged write");
    let (rk, host) = (last.rk, last.host);
    let receipt = last.receipt.as_ref().expect("client received a receipt");
    let &[(sg, tid, before, false)] = receipt.tablet_commits.as_slice() else {
        panic!("expected one fresh tablet commit: {receipt:?}");
    };
    let scope = receipt.scope_id;
    let catalog = run
        .harness
        .control_plane()
        .active_leader()
        .unwrap()
        .store()
        .catalog_snapshot();
    let tablet = &catalog.tablets[&(sg.0, tid.0)];
    let primary = NodeId(tablet.primary);
    let secondary = NodeId(tablet.secondary.expect("RF=2 secondary"));
    let route_key = run.route_keys[rk].clone();
    let write_probe = |run: &mut SeedRun| {
        let ts = run.ts;
        run.ts += STEP_MS;
        let tag = run.alloc_tag();
        let value = ts as f64;
        run.record_attempt(rk, host, ts, value);
        let receipt = run.harness.write_series_for_route_key(
            &route_key,
            Some(tag),
            &[mk_series(host, ts, value)],
            ts,
        )?;
        let &[(s, t, ack, false)] = receipt.tablet_commits.as_slice() else {
            panic!("expected one fresh tablet commit: {receipt:?}");
        };
        assert_eq!(
            (receipt.scope_id, s, t, ack.epoch),
            (scope, sg, tid, before.epoch)
        );
        run.record_ack(rk, host, ts, value);
        Ok::<_, SimHarnessError>(ack)
    };

    let normal = SimClusterConfig::default().disk_limits;
    let (bytes, inodes) = run.harness.disk_usage()[&primary];
    run.harness
        .set_node_disk_limits(
            primary,
            CrashLimits {
                max_total_bytes: bytes,
                max_nodes: inodes,
                ..normal
            },
        )
        .expect("fill primary disk");
    let mut failed_ts = BTreeSet::new();
    for i in 0..=6 {
        if i == 6 {
            run.harness
                .set_node_disk_limits(primary, normal)
                .expect("restore disk");
        }
        failed_ts.insert(run.ts);
        let err = write_probe(&mut run).expect_err("old session must reject the probe");
        let SimHarnessError::Contract(ContractError::StorageIo(detail)) = err else {
            panic!("unexpected write rejection: {err}");
        };
        if i == 0 {
            // StorageIo retains the rendered OS error. ENOSPC is errno 28 on Linux and macOS.
            assert!(
                detail.ends_with("(os error 28)"),
                "expected ENOSPC: {detail}"
            );
        } else {
            assert!(
                detail.contains("fail-stop poisoned"),
                "expected poisoned session: {detail}"
            );
        }
        run.tick().expect("heartbeat during fault");
        run.harness
            .verify_all_invariants()
            .expect("invariants while writes are rejected");
    }

    let reconcile = |run: &mut SeedRun| {
        run.readback().expect("read back every acknowledged sample");
        // readback permits any attempted point in its reverse check, including rejected probes.
        let read = run
            .harness
            .query_range_for_route_key(&route_key, 0, run.ts, None)
            .expect("strong read for rejected writes");
        for (labels, points) in read.series_points {
            for (ts, _) in points {
                assert!(
                    !failed_ts.contains(&ts),
                    "rejected probe visible at {ts}: {labels:?}"
                );
            }
        }
    };
    let restart_pair = |run: &mut SeedRun| {
        for node in [primary, secondary] {
            run.harness.crash_node_power_loss(node).expect("power cut");
            run.harness
                .reboot_crashed_node(node)
                .expect("reopen durable image");
        }
    };
    restart_pair(&mut run);
    reconcile(&mut run);

    let mut last_seq = before.tablet_seq;
    for _ in 0..6 {
        let ack = write_probe(&mut run).expect("fresh dual-disk commit from the original pair");
        assert!(
            ack.tablet_seq > last_seq,
            "receipt reused a sequence: {ack:?}"
        );
        last_seq = ack.tablet_seq;
        run.tick().expect("tick");
    }
    // Discard volatile state again and read each original replica directly.
    restart_pair(&mut run);
    let expected: Vec<_> = run.acked[&(rk, host)]
        .iter()
        .map(|&(ts, v)| (ts, SampleValue::Float(v)))
        .collect();
    for (node, role) in [
        (primary, TabletRole::Primary),
        (secondary, TabletRole::Secondary),
    ] {
        let pool = run.harness.storage_node(node).unwrap().pool().unwrap();
        let fence = pool.tablet_fence_state(tid).unwrap();
        assert_eq!(
            (fence.role, fence.installed_epoch),
            (role, before.epoch),
            "{node:?}"
        );
        assert_eq!(
            (fence.durable_seq, fence.committed_seq),
            (last_seq, last_seq),
            "{node:?}"
        );
        let view = pool
            .open_read_view(tid, scope, ReadWatermark::new(before.epoch, last_seq))
            .unwrap();
        let series = view
            .visible_series()
            .into_iter()
            .find(|s| s.canonical_labels == canonical(host))
            .expect("recovered series");
        let points: Vec<_> = view
            .query_series_samples(series.series_id, TimeRange::inclusive(0, run.ts).unwrap())
            .unwrap()
            .into_iter()
            .map(|s| (s.timestamp_ms, s.value))
            .collect();
        assert_eq!(points, expected, "samples on {node:?}");
    }
    run.harness
        .verify_all_invariants()
        .expect("invariants after recovery");
    reconcile(&mut run);
    run.harness.shutdown().expect("shutdown");
}

// Seed 53 picks an empty reclaim on v1. Read the counters produced by one actual step.
#[test]
fn n13_one_scheduled_step_has_one_outcome_per_operation() {
    for profile in [Profile::V1, Profile::V2] {
        let mut run = SeedRun::new(53, profile).unwrap();
        run.run(1).unwrap();
        let counts = &run.counts;
        let additional = counts
            .selected
            .get(STALE_ROUTER_WRITE)
            .copied()
            .unwrap_or(0);
        assert_eq!(counts.selected.values().sum::<u64>(), 1 + additional);
        let keys: BTreeSet<_> = [
            &counts.selected,
            &counts.effective,
            &counts.noop,
            &counts.rejected,
        ]
        .into_iter()
        .flat_map(|map| map.keys().copied())
        .collect();
        for op in keys {
            let count = |map: &BTreeMap<&'static str, u64>| map.get(op).copied().unwrap_or(0);
            assert_eq!(
                count(&counts.effective) + count(&counts.noop) + count(&counts.rejected),
                count(&counts.selected),
                "N13 outcome count for {op}"
            );
        }
        if profile == Profile::V1 {
            assert_eq!(counts.noop.get("reclaim_donors"), Some(&1));
        }
        run.harness.shutdown().unwrap();
    }
}

/// W6 G6-3 v3 schedule exercising planned stop (graceful lease revocation), short-stop return
/// (rejoin preserving local prefix and copying only missing tail), and long-stop backfill
/// (interim secondary completes full history while the stopped node remains offline).
#[test]
fn g6_v3_planned_stop_short_return_long_backfill() {
    let mut totals = OpCounts::default();
    let mut prefixes_kept = 0usize;
    let mut acked = 0usize;
    for seed in 0..32u64 {
        let mut run = SeedRun::new(seed, Profile::V3).expect("bootstrap v3");
        let outcome = run.run(30);
        totals.merge(&run.counts);
        prefixes_kept += run.prefixes_kept;
        acked += run.acked.values().map(Vec::len).sum::<usize>();
        let _ = run.harness.shutdown();
        if let Err(failure) = outcome {
            panic!("v3 seed {seed}: {failure}");
        }
    }
    assert!(
        totals.effective.get("planned_stop").copied().unwrap_or(0) > 0,
        "expected effective planned_stop ops: {:?}",
        totals.effective
    );
    assert!(
        totals
            .effective
            .get("short_stop_return")
            .copied()
            .unwrap_or(0)
            > 0,
        "expected effective short_stop_return ops: {:?}",
        totals.effective
    );
    assert!(
        totals
            .effective
            .get("long_stop_backfill")
            .copied()
            .unwrap_or(0)
            > 0,
        "expected effective long_stop_backfill ops: {:?}",
        totals.effective
    );
    assert!(
        prefixes_kept > 0,
        "short_stop_return must preserve local prefixes on returning nodes"
    );
    assert!(acked > 0, "expected acknowledged samples verified in v3");
}
