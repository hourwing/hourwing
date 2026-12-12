// SPDX-License-Identifier: Apache-2.0
//! Injected monotonic `Clock`, primary `MonotonicReadLease` double-check gate, and control-plane
//! bidirectional-drift-safe silence / lease-revocation rules (Contract Item 10; D3, H1, DEF-6, Invariants 9 & 10).

use crate::error::{ContractError, Result};
use crate::ids::{Epoch, ReadWatermark, TabletId, TabletSeq};
use crate::retry_ledger::{MonoInstant, MonoMillis};
use std::sync::atomic::{AtomicU64, Ordering};

/// Default heartbeat period (`1s` = `1_000_000_000 ns`, D3).
pub const DEFAULT_HEARTBEAT_INTERVAL_NS: u64 = 1_000_000_000;
/// Default node failure detection timeout (`T_detect = 8s`, D3).
pub const DEFAULT_T_DETECT_NS: u64 = 8_000_000_000;
/// Default nominal read lease duration (`T_lease = 6s`, D3).
pub const DEFAULT_T_LEASE_NOMINAL_NS: u64 = 6_000_000_000;
/// Default crystal oscillator drift bound (`ε = 1% = 10_000 ppm`, yielding `5.94s` local lease).
pub const DEFAULT_MAX_CLOCK_DRIFT_PPM: u64 = 10_000;
/// Default control-plane Raft election timeout (`3s`) used in `silence >= drift_inflated(T_election + T_lease)`.
pub const DEFAULT_ELECTION_TIMEOUT_NS: u64 = 3_000_000_000;

/// Monotonic clock boundary injected into replication, lease, and storage state machines.
///
/// Implementations MUST be monotonic and deterministic in simulation; code in this crate never calls
/// `std::time::Instant::now` or wall-clock APIs directly.
pub trait Clock: Send + Sync {
    /// Returns the current monotonic instant in nanoseconds.
    fn now(&self) -> MonoInstant;

    /// Returns the current monotonic timestamp in milliseconds.
    #[inline]
    fn now_millis(&self) -> MonoMillis {
        self.now().to_millis()
    }
}

/// Deterministic atomic monotonic clock for unit tests and single-process seed simulations.
#[derive(Debug, Default)]
pub struct SimClock {
    nanos: AtomicU64,
}

impl SimClock {
    pub const fn new(initial_ns: u64) -> Self {
        Self {
            nanos: AtomicU64::new(initial_ns),
        }
    }

    pub fn advance_ns(&self, delta_ns: u64) -> MonoInstant {
        let prev = self.nanos.fetch_add(delta_ns, Ordering::SeqCst);
        MonoInstant(prev.saturating_add(delta_ns))
    }

    pub fn advance_ms(&self, delta_ms: u64) -> MonoInstant {
        self.advance_ns(delta_ms.saturating_mul(1_000_000))
    }

    pub fn set_ns(&self, target_ns: u64) -> Result<()> {
        let cur = self.nanos.load(Ordering::SeqCst);
        if target_ns < cur {
            return Err(ContractError::InvalidArgument(
                "SimClock cannot move backwards",
            ));
        }
        self.nanos.store(target_ns, Ordering::SeqCst);
        Ok(())
    }
}

impl Clock for SimClock {
    #[inline]
    fn now(&self) -> MonoInstant {
        MonoInstant(self.nanos.load(Ordering::SeqCst))
    }
}

/// Validated timing configuration for D3 / H1 / DEF-6 monotonic read leases.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct LeaseTimingConfig {
    pub heartbeat_interval_ns: u64,
    pub t_detect_ns: u64,
    pub t_lease_nominal_ns: u64,
    pub max_drift_ppm: u64,
    pub t_election_timeout_ns: u64,
}

impl Default for LeaseTimingConfig {
    fn default() -> Self {
        Self {
            heartbeat_interval_ns: DEFAULT_HEARTBEAT_INTERVAL_NS,
            t_detect_ns: DEFAULT_T_DETECT_NS,
            t_lease_nominal_ns: DEFAULT_T_LEASE_NOMINAL_NS,
            max_drift_ppm: DEFAULT_MAX_CLOCK_DRIFT_PPM,
            t_election_timeout_ns: DEFAULT_ELECTION_TIMEOUT_NS,
        }
    }
}

impl LeaseTimingConfig {
    pub fn validate(self) -> Result<()> {
        if self.heartbeat_interval_ns == 0
            || self.t_lease_nominal_ns == 0
            || self.t_election_timeout_ns == 0
        {
            return Err(ContractError::InvalidArgument(
                "lease timing intervals must be > 0",
            ));
        }
        if self.max_drift_ppm >= 100_000 {
            return Err(ContractError::InvalidArgument(
                "max_drift_ppm must be < 100_000 (10%)",
            ));
        }
        // D3 + DEF-6 bidirectional drift safety inequality:
        // ceil((T_lease + heartbeat_interval) * (1 + ε) / (1 - ε)) < T_detect
        let nominal_lhs = self
            .t_lease_nominal_ns
            .checked_add(self.heartbeat_interval_ns)
            .ok_or(ContractError::InvalidArgument("lease timing overflow"))?;
        let inflated_lhs = self.drift_inflated_ns(nominal_lhs);
        if inflated_lhs >= self.t_detect_ns {
            return Err(ContractError::InvalidArgument(
                "D3/DEF-6 invariant violated: require drift_inflated(t_lease + heartbeat_interval) < t_detect",
            ));
        }
        Ok(())
    }

    /// Conservative bidirectional crystal-drift upper bound `ceil(nominal_ns * (1 + ε) / (1 - ε))` (DEF-6).
    ///
    /// Eliminates overlap when an outgoing leader/primary runs slow at `(1 - ε)` while the new
    /// control-plane Leader measures elapsed silence or timeout on a fast `(1 + ε)` oscillator.
    #[inline]
    pub const fn drift_inflated_ns(self, nominal_ns: u64) -> u64 {
        let num = (nominal_ns as u128) * ((1_000_000u64 + self.max_drift_ppm) as u128);
        let den = 1_000_000u64.saturating_sub(self.max_drift_ppm) as u128;
        num.div_ceil(den) as u64
    }

    /// Conservative lower bound `floor(nominal_ns * (1 - ε) / (1 + ε))` on a duration that another
    /// node measured as `nominal_ns`, counted on this node's clock (DEF-6).
    #[inline]
    pub const fn drift_deflated_ns(self, nominal_ns: u64) -> u64 {
        let num = (nominal_ns as u128) * (1_000_000u64.saturating_sub(self.max_drift_ppm) as u128);
        let den = (1_000_000u64 + self.max_drift_ppm) as u128;
        (num / den) as u64
    }

    /// Drift-discounted local lease duration `floor(T_lease * (1 - ε))` (`5.94s` for `6s` at `1%` drift).
    #[inline]
    pub const fn effective_local_lease_ns(self) -> u64 {
        let num = (self.t_lease_nominal_ns as u128)
            * (1_000_000u64.saturating_sub(self.max_drift_ppm) as u128);
        (num / 1_000_000u128) as u64
    }

    /// Required control-plane post-election silence duration `drift_inflated(T_election + T_lease)` (H1 / DEF-6).
    #[inline]
    pub const fn leader_silence_duration_ns(self) -> u64 {
        let base = self
            .t_election_timeout_ns
            .saturating_add(self.t_lease_nominal_ns);
        self.drift_inflated_ns(base)
    }

    /// Silence after the newest check-quorum contact that any voter of a new control-plane leader
    /// reports, `drift_inflated(quorum_window + T_lease)`: a leader of an older term renewed a
    /// tablet lease only within `quorum_window` of a contact with one of these voters, and the
    /// lease ends one `T_lease` later (TLA+ `CpFailoverElection`).
    #[inline]
    pub const fn contact_silence_duration_ns(self, quorum_window_ns: u64) -> u64 {
        self.drift_inflated_ns(quorum_window_ns.saturating_add(self.t_lease_nominal_ns))
    }

    /// Conservative wait duration `drift_inflated(T_lease)` after `last_lease_grant_at` when `RevokeLeaseAck` is absent (DEF-6).
    #[inline]
    pub const fn planned_switch_lease_wait_ns(self) -> u64 {
        self.drift_inflated_ns(self.t_lease_nominal_ns)
    }
}

/// Signed/typed receipt returned by an outgoing primary after revoking its local read lease (H1 / D5 step 4).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RevokeLeaseAck {
    pub tablet_id: TabletId,
    pub revoked_up_to_epoch: Epoch,
}

/// Per-query execution ticket issued by [`MonotonicReadLease::check_before_read`] and verified
/// again right before returning HTTP 200 in [`MonotonicReadLease::check_before_return`].
#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct ReadExecutionTicket {
    pub tablet_id: TabletId,
    pub watermark: ReadWatermark,
    /// Hard local monotonic deadline (`expires_at`) beyond which the read result MUST be discarded.
    pub deadline: MonoInstant,
}

/// Primary-side monotonic read lease state machine (D3, H1, Invariants 9 & 10).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MonotonicReadLease {
    tablet_id: TabletId,
    config: LeaseTimingConfig,
    epoch: Epoch,
    expires_at: Option<MonoInstant>,
    revoked_up_to_epoch: Epoch,
}

impl MonotonicReadLease {
    pub fn new(tablet_id: TabletId, epoch: Epoch, config: LeaseTimingConfig) -> Result<Self> {
        if !tablet_id.is_valid() || !epoch.is_nonzero() {
            return Err(ContractError::InvalidArgument(
                "tablet_id and epoch must be >= 1",
            ));
        }
        config.validate()?;
        Ok(Self {
            tablet_id,
            config,
            epoch,
            expires_at: None,
            revoked_up_to_epoch: Epoch::ZERO,
        })
    }

    #[inline]
    pub const fn epoch(&self) -> Epoch {
        self.epoch
    }

    #[inline]
    pub const fn expires_at(&self) -> Option<MonoInstant> {
        self.expires_at
    }

    /// Grants or renews the tablet primary read lease from `heartbeat_sent_at` (captured BEFORE sending the RPC).
    ///
    /// Enforces H1: `control_plane_leader_lease_valid` MUST be `true` (the control-plane Raft Leader
    /// confirmed quorum within its last election timeout).
    pub fn grant_or_renew(
        &mut self,
        epoch: Epoch,
        heartbeat_sent_at: MonoInstant,
        control_plane_leader_lease_valid: bool,
        clock: &dyn Clock,
    ) -> Result<MonoInstant> {
        self.check_grant(
            epoch,
            heartbeat_sent_at,
            control_plane_leader_lease_valid,
            clock,
        )?;
        let candidate_expiry =
            heartbeat_sent_at.saturating_add_ns(self.config.effective_local_lease_ns());
        let next_expiry = self
            .expires_at
            .map_or(candidate_expiry, |cur| cur.max(candidate_expiry));
        self.expires_at = Some(next_expiry);
        Ok(next_expiry)
    }

    fn check_grant(
        &mut self,
        epoch: Epoch,
        heartbeat_sent_at: MonoInstant,
        control_plane_leader_lease_valid: bool,
        clock: &dyn Clock,
    ) -> Result<()> {
        if !control_plane_leader_lease_valid {
            return Err(ContractError::ControlPlaneLeaderLeaseExpired);
        }
        if epoch < self.epoch {
            return Err(ContractError::StaleEpoch {
                tablet_id: self.tablet_id,
                request_epoch: epoch,
                fenced_epoch: self.epoch,
            });
        }
        if epoch <= self.revoked_up_to_epoch {
            return Err(ContractError::LeaseRevoked {
                tablet_id: self.tablet_id,
                revoked_epoch: self.revoked_up_to_epoch,
            });
        }
        let now = clock.now();
        if heartbeat_sent_at > now {
            return Err(ContractError::InvalidArgument(
                "heartbeat_sent_at cannot be in the future of local monotonic clock",
            ));
        }
        if epoch > self.epoch {
            self.epoch = epoch;
            self.expires_at = None;
        }
        Ok(())
    }

    /// Install the exact local lifetime authorized by one ordered heartbeat reply.
    /// A shorter reply caps existing tickets too. Revocation and epoch checks remain in force.
    pub fn install_heartbeat_grant(
        &mut self,
        epoch: Epoch,
        sent: MonoInstant,
        granted_ns: u64,
        clock: &dyn Clock,
    ) -> Result<()> {
        if granted_ns == 0 {
            return Err(ContractError::ControlPlaneLeaderLeaseExpired);
        }
        self.check_grant(epoch, sent, true, clock)?;
        let duration = granted_ns.min(self.config.effective_local_lease_ns());
        self.expires_at = Some(sent.saturating_add_ns(duration));
        Ok(())
    }

    /// Discard a transient grant without forgetting a confirmed revocation.
    pub fn clear_grant(&mut self) {
        self.expires_at = None;
    }

    /// Explicitly revokes the local read lease for `<= min_epoch` during planned migration/handoff (H1).
    pub fn revoke(&mut self, min_epoch: Epoch) -> RevokeLeaseAck {
        let target = min_epoch.max(self.epoch);
        if target > self.revoked_up_to_epoch {
            self.revoked_up_to_epoch = target;
        }
        if self.epoch <= self.revoked_up_to_epoch {
            self.expires_at = None;
        }
        RevokeLeaseAck {
            tablet_id: self.tablet_id,
            revoked_up_to_epoch: self.revoked_up_to_epoch,
        }
    }

    /// Gate 1 of 2: verifies lease validity and `min_visible_seq` BEFORE executing a strong-consistent read.
    pub fn check_before_read(
        &self,
        expected_epoch: Epoch,
        committed_seq: TabletSeq,
        min_visible_seq: Option<TabletSeq>,
        clock: &dyn Clock,
    ) -> Result<ReadExecutionTicket> {
        if expected_epoch < self.epoch {
            return Err(ContractError::StaleEpoch {
                tablet_id: self.tablet_id,
                request_epoch: expected_epoch,
                fenced_epoch: self.epoch,
            });
        }
        if self.epoch <= self.revoked_up_to_epoch {
            return Err(ContractError::LeaseRevoked {
                tablet_id: self.tablet_id,
                revoked_epoch: self.revoked_up_to_epoch,
            });
        }
        if expected_epoch != self.epoch {
            return Err(ContractError::ReadLeaseUnavailable {
                tablet_id: self.tablet_id,
                epoch: expected_epoch,
            });
        }
        let Some(deadline) = self.expires_at else {
            return Err(ContractError::ReadLeaseUnavailable {
                tablet_id: self.tablet_id,
                epoch: self.epoch,
            });
        };
        let now = clock.now();
        if now >= deadline {
            return Err(ContractError::ReadLeaseUnavailable {
                tablet_id: self.tablet_id,
                epoch: self.epoch,
            });
        }
        if let Some(req_seq) = min_visible_seq {
            if committed_seq < req_seq {
                return Err(ContractError::ReadWatermarkNotReached {
                    tablet_id: self.tablet_id,
                    committed_seq,
                    required_seq: req_seq,
                });
            }
        }
        Ok(ReadExecutionTicket {
            tablet_id: self.tablet_id,
            watermark: ReadWatermark::new(self.epoch, committed_seq),
            deadline,
        })
    }

    /// Gate 2 of 2: re-checks local monotonic clock and revocation status RIGHT BEFORE returning HTTP 200 (D3 / H1).
    ///
    /// Intercepts long fsync stalls, OS scheduling pauses, or VM live migrations that crossed `deadline`.
    pub fn check_before_return(
        &self,
        ticket: &ReadExecutionTicket,
        clock: &dyn Clock,
    ) -> Result<ReadWatermark> {
        if ticket.tablet_id != self.tablet_id || ticket.watermark.epoch != self.epoch {
            return Err(ContractError::StaleEpoch {
                tablet_id: self.tablet_id,
                request_epoch: ticket.watermark.epoch,
                fenced_epoch: self.epoch,
            });
        }
        if self.epoch <= self.revoked_up_to_epoch {
            return Err(ContractError::LeaseRevoked {
                tablet_id: self.tablet_id,
                revoked_epoch: self.revoked_up_to_epoch,
            });
        }
        let now = clock.now();
        let active_expiry = self.expires_at.unwrap_or(MonoInstant::ZERO);
        let effective_deadline = ticket.deadline.min(active_expiry);
        if now >= effective_deadline {
            return Err(ContractError::ReadLeaseExpiredDuringExecution {
                tablet_id: self.tablet_id,
                epoch: self.epoch,
                expired_at_ns: effective_deadline.0,
                checked_at_ns: now.0,
            });
        }
        Ok(ticket.watermark)
    }
}

/// Control-plane Raft Leader gate enforcing bidirectional-drift-inflated post-election silence
/// and planned-switch lease revocation / expiry before bumping any tablet epoch (H1, DEF-6, Invariant 10).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ControlPlaneEpochGate {
    config: LeaseTimingConfig,
    silence_ready_at: MonoInstant,
}

impl ControlPlaneEpochGate {
    /// Silence counted from the election: `drift_inflated(T_election + T_lease)`.
    pub fn new(leader_elected_at: MonoInstant, config: LeaseTimingConfig) -> Result<Self> {
        config.validate()?;
        Ok(Self {
            config,
            silence_ready_at: leader_elected_at
                .saturating_add_ns(config.leader_silence_duration_ns()),
        })
    }

    /// Silence counted from `last_contact`, the newest check-quorum contact reported by the
    /// voters that elected this leader, translated to this leader's clock.
    pub fn after_last_contact(
        last_contact: MonoInstant,
        quorum_window_ns: u64,
        config: LeaseTimingConfig,
    ) -> Result<Self> {
        config.validate()?;
        Ok(Self {
            config,
            silence_ready_at: last_contact
                .saturating_add_ns(config.contact_silence_duration_ns(quorum_window_ns)),
        })
    }

    #[inline]
    pub fn silence_ready_at(&self) -> MonoInstant {
        self.silence_ready_at
    }

    /// Verifies that the control-plane Leader holds `leader_lease_valid`, has exited its post-election
    /// silence window, and that the outgoing primary's read lease is either revoked or naturally expired.
    pub fn authorize_epoch_advance(
        &self,
        tablet_id: TabletId,
        current_epoch: Epoch,
        leader_lease_valid: bool,
        last_lease_grant_at: Option<MonoInstant>,
        revoke_ack: Option<RevokeLeaseAck>,
        clock: &dyn Clock,
    ) -> Result<Epoch> {
        if !leader_lease_valid {
            return Err(ContractError::ControlPlaneLeaderLeaseExpired);
        }
        let now = clock.now();
        let ready_at = self.silence_ready_at();
        if now < ready_at {
            return Err(ContractError::ControlPlaneSilenceWindowActive {
                now_ns: now.0,
                ready_at_ns: ready_at.0,
            });
        }

        let revoked_ok = revoke_ack.is_some_and(|ack| {
            ack.tablet_id == tablet_id && ack.revoked_up_to_epoch >= current_epoch
        });
        if !revoked_ok {
            if let Some(last_grant) = last_lease_grant_at {
                // DEF-6: inflate nominal `t_lease_nominal_ns` by `(1 + ε) / (1 - ε)` so even if
                // CP Leader's crystal runs `+ε` fast while outgoing primary runs `-ε` slow, zero overlap occurs!
                let safe_after =
                    last_grant.saturating_add_ns(self.config.planned_switch_lease_wait_ns());
                if now < safe_after {
                    return Err(ContractError::OldPrimaryLeaseStillActive {
                        tablet_id,
                        safe_after_ns: safe_after.0,
                    });
                }
            }
        }
        current_epoch.checked_next()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn default_lease_timing_computes_5940ms_local_lease_and_bidirectional_drift_inflated_silence() {
        let cfg = LeaseTimingConfig::default();
        cfg.validate().expect("valid default");
        assert_eq!(cfg.effective_local_lease_ns(), 5_940_000_000);
        // ceil(9_000_000_000 * 1_010_000 / 990_000) = 9_181_818_182 ns
        assert_eq!(cfg.leader_silence_duration_ns(), 9_181_818_182);
        // ceil(6_000_000_000 * 1_010_000 / 990_000) = 6_121_212_122 ns
        assert_eq!(cfg.planned_switch_lease_wait_ns(), 6_121_212_122);
        // ceil(7_000_000_000 * 1_010_000 / 990_000) = 7_141_414_142 ns
        assert_eq!(
            cfg.contact_silence_duration_ns(1_000_000_000),
            7_141_414_142
        );
        // floor(5_000_000_000 * 990_000 / 1_010_000) = 4_900_990_099 ns
        assert_eq!(cfg.drift_deflated_ns(5_000_000_000), 4_900_990_099);

        // Tightened T_detect check rejects 7.1s (since drift_inflated(6s + 1s) = 7.1414s >= 7.1s!)
        let unsafe_detect = LeaseTimingConfig {
            t_detect_ns: 7_100_000_000,
            ..cfg
        };
        assert!(unsafe_detect.validate().is_err());
    }

    #[test]
    fn double_check_read_lease_intercepts_process_stall_and_revocation_before_return() {
        let clock = SimClock::new(1_000_000_000);
        let cfg = LeaseTimingConfig::default();
        let mut lease = MonotonicReadLease::new(TabletId(4), Epoch(2), cfg).expect("lease");

        assert_eq!(
            lease.grant_or_renew(Epoch(2), MonoInstant(900_000_000), false, &clock),
            Err(ContractError::ControlPlaneLeaderLeaseExpired)
        );

        let exp = lease
            .grant_or_renew(Epoch(2), MonoInstant(900_000_000), true, &clock)
            .expect("grant");
        assert_eq!(exp, MonoInstant(6_840_000_000));

        clock.set_ns(2_000_000_000).expect("t=2s");
        assert_eq!(
            lease.check_before_read(Epoch(2), TabletSeq(49), Some(TabletSeq(50)), &clock),
            Err(ContractError::ReadWatermarkNotReached {
                tablet_id: TabletId(4),
                committed_seq: TabletSeq(49),
                required_seq: TabletSeq(50),
            })
        );

        let ticket = lease
            .check_before_read(Epoch(2), TabletSeq(50), Some(TabletSeq(50)), &clock)
            .expect("before read ok");

        clock.set_ns(6_839_999_999).expect("just before expiry");
        assert_eq!(
            lease.check_before_return(&ticket, &clock),
            Ok(ReadWatermark::new(Epoch(2), TabletSeq(50)))
        );

        clock.advance_ns(1);
        assert_eq!(
            lease.check_before_return(&ticket, &clock),
            Err(ContractError::ReadLeaseExpiredDuringExecution {
                tablet_id: TabletId(4),
                epoch: Epoch(2),
                expired_at_ns: 6_840_000_000,
                checked_at_ns: 6_840_000_000,
            })
        );

        clock.set_ns(7_000_000_000).expect("t=7s");
        lease
            .grant_or_renew(Epoch(2), MonoInstant(6_950_000_000), true, &clock)
            .expect("renew");
        let ticket2 = lease
            .check_before_read(Epoch(2), TabletSeq(55), None, &clock)
            .expect("ticket2");

        let ack = lease.revoke(Epoch(2));
        assert_eq!(
            ack,
            RevokeLeaseAck {
                tablet_id: TabletId(4),
                revoked_up_to_epoch: Epoch(2),
            }
        );
        assert_eq!(
            lease.check_before_return(&ticket2, &clock),
            Err(ContractError::LeaseRevoked {
                tablet_id: TabletId(4),
                revoked_epoch: Epoch(2),
            })
        );
    }

    #[test]
    fn control_plane_epoch_gate_enforces_silence_window_and_planned_revocation() {
        let clock = SimClock::new(10_000_000_000);
        let cfg = LeaseTimingConfig::default();
        let gate = ControlPlaneEpochGate::new(clock.now(), cfg).expect("gate");
        let silence_ready = 10_000_000_000 + cfg.leader_silence_duration_ns(); // 19_181_818_182

        // Naive 9.0s (19_000_000_000) is STILL inside the bidirectional-drift-inflated silence window!
        clock.set_ns(19_000_000_000).expect("19.0s");
        assert_eq!(
            gate.authorize_epoch_advance(
                TabletId(1),
                Epoch(1),
                true,
                None,
                Some(RevokeLeaseAck {
                    tablet_id: TabletId(1),
                    revoked_up_to_epoch: Epoch(1),
                }),
                &clock
            ),
            Err(ContractError::ControlPlaneSilenceWindowActive {
                now_ns: 19_000_000_000,
                ready_at_ns: silence_ready,
            })
        );

        // At silence_ready, old primary was granted lease at 16.0s -> safe_after = 16s + 6_121_212_122 = 22_121_212_122!
        clock.set_ns(silence_ready).expect("silence_ready");
        let expected_safe_after = 16_000_000_000 + cfg.planned_switch_lease_wait_ns();
        assert_eq!(
            gate.authorize_epoch_advance(
                TabletId(1),
                Epoch(1),
                true,
                Some(MonoInstant(16_000_000_000)),
                None,
                &clock
            ),
            Err(ContractError::OldPrimaryLeaseStillActive {
                tablet_id: TabletId(1),
                safe_after_ns: expected_safe_after,
            })
        );

        // With RevokeLeaseAck at silence_ready -> immediately authorized!
        assert_eq!(
            gate.authorize_epoch_advance(
                TabletId(1),
                Epoch(1),
                true,
                Some(MonoInstant(16_000_000_000)),
                Some(RevokeLeaseAck {
                    tablet_id: TabletId(1),
                    revoked_up_to_epoch: Epoch(1),
                }),
                &clock
            ),
            Ok(Epoch(2))
        );
    }

    #[test]
    fn extreme_10000ppm_bidirectional_opposing_clock_skew_has_zero_lease_overlap() {
        // Adversarial DEF-6 scenario at max_drift_ppm = 10_000 (±1%):
        // - Old CP Leader runs -1% slow (rate = 0.99): its 3s check-quorum lease lasts until
        //   true real time t_real = 3_000_000_000 * 100 / 99 = 3_030_303_030 ns.
        // - At the very last nanosecond of its check-quorum lease, Old CP Leader renews Old Primary.
        // - Old Primary ALSO runs -1% slow (rate = 0.99): its local 5.94s lease lasts
        //   5_940_000_000 * 100 / 99 = 6_000_000_000 ns of true real time, expiring at
        //   t_real_old_primary_expires = 3_030_303_030 + 6_000_000_000 = 9_030_303_030 ns!
        // - Meanwhile, New CP Leader is elected at t_real = 0 and runs +1% FAST (rate = 1.01)!
        let cfg = LeaseTimingConfig::default();
        let old_primary_clock = SimClock::new(100_000_000_000);
        let new_cp_clock = SimClock::new(500_000_000_000);

        let mut old_primary_lease =
            MonotonicReadLease::new(TabletId(1), Epoch(1), cfg).expect("old lease");
        let gate = ControlPlaneEpochGate::new(new_cp_clock.now(), cfg).expect("new cp gate");

        let slow_local_delta = |real_ns: u64| -> u64 { ((real_ns as u128 * 99) / 100) as u64 };
        let fast_local_delta = |real_ns: u64| -> u64 { ((real_ns as u128 * 101) / 100) as u64 };

        // At t_real = 3_030_303_030 ns, Old CP Leader (slow) is at 2_999_999_999 ns (< 3s) and renews Old Primary!
        let real_last_renew = 3_030_303_030u64;
        let old_p_base = 100_000_000_000u64;
        old_primary_clock
            .set_ns(old_p_base + slow_local_delta(real_last_renew))
            .expect("set old_p");
        old_primary_lease
            .grant_or_renew(Epoch(1), old_primary_clock.now(), true, &old_primary_clock)
            .expect("last renew");

        // Probe at t_real = 9_030_303_029 ns (Old Primary STILL holds valid lease!) -> New CP Leader MUST block!
        let real_probe_active = 9_030_303_029u64;
        old_primary_clock
            .set_ns(old_p_base + slow_local_delta(real_probe_active))
            .expect("old active");
        assert!(old_primary_lease
            .check_before_read(Epoch(1), TabletSeq(10), None, &old_primary_clock)
            .is_ok());

        new_cp_clock
            .set_ns(500_000_000_000 + fast_local_delta(real_probe_active))
            .expect("new cp probe");
        assert!(matches!(
            gate.authorize_epoch_advance(TabletId(1), Epoch(1), true, None, None, &new_cp_clock),
            Err(ContractError::ControlPlaneSilenceWindowActive { .. })
        ));

        // Find the earliest true real time when New CP Leader's +1% fast clock reaches silence_ready_at:
        // ceil(9_181_818_182 * 100 / 101) = 9_090_909_092 ns!
        let real_new_cp_ready =
            ((cfg.leader_silence_duration_ns() as u128 * 100).div_ceil(101)) as u64;
        assert!(real_new_cp_ready > 9_030_303_030);

        old_primary_clock
            .set_ns(old_p_base + slow_local_delta(real_new_cp_ready))
            .expect("old at new_cp_ready");
        new_cp_clock
            .set_ns(500_000_000_000 + fast_local_delta(real_new_cp_ready))
            .expect("new cp ready");

        // At real_new_cp_ready, Old Primary's lease has ALREADY expired on its -1% slow clock -> ZERO OVERLAP!
        assert!(matches!(
            old_primary_lease.check_before_read(Epoch(1), TabletSeq(10), None, &old_primary_clock),
            Err(ContractError::ReadLeaseUnavailable { .. })
        ));
        assert_eq!(
            gate.authorize_epoch_advance(TabletId(1), Epoch(1), true, None, None, &new_cp_clock),
            Ok(Epoch(2))
        );
    }
}
