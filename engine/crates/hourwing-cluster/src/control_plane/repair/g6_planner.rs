// SPDX-License-Identifier: Apache-2.0
//! Deterministic G6 traces through the product repair planner and catalog state machine.
//! Supply heartbeat observations and committed requests in memory, without running Raft.
#![cfg(test)]

use super::*;

const SECOND: u64 = 1_000_000_000;

struct Trace {
    catalog: CpReplicatedCatalog,
    leader: LeaderVolatileMemory,
    now: MonoInstant,
}

impl Trace {
    fn new(tablets: u16) -> Self {
        let specs = crate::runtime::build_uniform_shared_specs(3, tablets).unwrap();
        let mut trace = Self {
            catalog: CpReplicatedCatalog::default(),
            leader: LeaderVolatileMemory::new(),
            now: MonoInstant(10 * SECOND),
        };
        trace
            .leader
            .begin_leader_term(1, MonoInstant::ZERO, &election::Presence::default());
        trace.leader.epoch_gate = Some(
            ControlPlaneEpochGate::after_last_contact(
                MonoInstant::ZERO,
                SECOND,
                LeaseTimingConfig::default(),
            )
            .unwrap(),
        );
        trace.apply(CpRequest::BootstrapCluster {
            storage_nodes: vec![1, 2, 3],
            shared_shuffle_k: DEFAULT_SHARED_SHUFFLE_K,
            initial_tablets: specs.iter().map(SerTabletSpec::from).collect(),
        });
        trace.hear(&[1, 2, 3], 40);
        trace
    }

    fn apply(&mut self, request: CpRequest) {
        let reply = self.catalog.apply_request(request);
        assert!(matches!(reply, CpResponse::CatalogVersion(_)), "{reply:?}");
    }

    // Healthy nodes send both a placement announcement and a heartbeat. Only active
    // members report an installed epoch and a committed watermark for the tablet.
    fn hear(&mut self, nodes: &[u64], committed: u64) {
        let term = self.leader.observed_leader_term;
        for &node in nodes {
            self.leader
                .record_placement_presence(NodeId(node), Some(term), self.now);
            let reports: Vec<_> = self
                .catalog
                .tablets
                .values()
                .filter(|t| t.primary == node || t.secondary == Some(node))
                .map(|t| ReplicaWatermark {
                    group: ScopeGroupId(t.scope_group),
                    tablet: TabletId(t.tablet_id),
                    epoch: Epoch(t.epoch),
                    committed,
                })
                .collect();
            self.leader
                .observe_heartbeat(NodeId(node), self.now, &reports);
        }
    }

    // Check the complete batch of (tablet, primary, secondary), including quiet passes.
    fn plan(&mut self, expected: &[(u64, u64, u64)]) {
        let timing = LeaseTimingConfig::default();
        assert_eq!(self.leader.silence_remaining_ns(self.now), 0);
        let up = self
            .leader
            .up_nodes(&self.catalog, self.now, timing.t_detect_ns);
        let missing = self
            .leader
            .missing_nodes(&self.catalog, self.now, timing.t_detect_ns);
        let departing = self.leader.departing.iter().map(|n| n.0).collect();
        let (changes, stuck) = self.catalog.plan_reconfigurations(
            &up,
            &missing,
            &departing,
            &self.leader,
            self.now,
            timing,
        );
        assert!(stuck.is_empty(), "{stuck:?}");
        let pairs: Vec<_> = changes
            .iter()
            .map(|c| (c.tablet_id, c.new_primary, c.new_secondary.unwrap()))
            .collect();
        assert_eq!(pairs, expected, "at {:?}", self.now);
        if changes.is_empty() {
            return;
        }
        let next: Vec<_> = changes
            .iter()
            .map(|c| Some(self.catalog.tablets[&(c.scope_group, c.tablet_id)].epoch + 1))
            .collect();
        match self
            .catalog
            .apply_request(CpRequest::ReconfigureTablets(changes))
        {
            CpResponse::Reconfigured { epochs, .. } => assert_eq!(epochs, next),
            other => panic!("{other:?}"),
        }
    }

    // Supply a full-coverage report through the last reconfiguration cut, as
    // leader_coverage does. A heartbeat by itself cannot verify a replica.
    fn covered(&mut self, tablet_id: u64, node: u64) {
        let t = &self.catalog.tablets[&(0, tablet_id)];
        let tid = TabletId(tablet_id);
        assert_eq!(self.leader.installed[&(tid, NodeId(node))], Epoch(t.epoch));
        assert!(
            self.leader.watermarks[&(ScopeGroupId(t.scope_group), tid, NodeId(node))]
                >= t.committed_seq
        );
        self.apply(CpRequest::RecordCoverageMilestone(SerCoverageMilestone {
            replica_node: Some(node),
            scope_group: t.scope_group,
            tablet_id,
            epoch: t.epoch,
            committed_seq: t.committed_seq,
            remaining_pending_time_ranges: vec![],
            fully_caught_up: true,
        }));
    }

    fn secondary(&self) -> ReplicaRouteState {
        let snapshot = self
            .catalog
            .build_routing_snapshot(&VolatileLeaderOverlay {
                watermarks: self.leader.watermarks.clone(),
                ..Default::default()
            })
            .unwrap();
        snapshot
            .group_topology(ScopeGroupId::SHARED)
            .unwrap()
            .tablets()[0]
            .secondary
            .clone()
            .unwrap()
    }

    // One tablet, primary 1, secondary 2. Preserve the local copy that node 2 took offline.
    fn lose_secondary(&mut self) -> CoverageManifest {
        let local = self.secondary().coverage;
        self.now = self
            .now
            .saturating_add_ns(LeaseTimingConfig::default().t_detect_ns);
        self.hear(&[1, 3], 40);
        self.plan(&[]);
        self.now = self.now.saturating_add_ns(1);
        self.plan(&[(1, 1, 3)]);
        self.apply(CpRequest::SetNodeMembership {
            node_id: 2,
            healthy: false,
        });
        self.hear(&[1, 3], 40);
        self.covered(1, 1);
        let t = &self.catalog.tablets[&(0, 1)];
        assert_eq!(t.secondary_backfill_cut_seq, 40);
        assert!(t.retained_donors[&2].holds_history());
        assert!(!self.catalog.assignments_for(3)[0].backfill);
        local
    }

    fn finish_copy(&mut self, member: u64, donor: u64, milestone: CoverageMilestone) {
        assert!(milestone.fully_caught_up);
        let mut report = SerCoverageMilestone::from_contract(Some(NodeId(member)), &milestone);
        let cut = self.catalog.tablets[&(report.scope_group, report.tablet_id)].committed_seq;
        assert!(report.committed_seq >= cut);
        report.committed_seq = cut;
        let retire = CpRequest::RetireRetainedDonor {
            scope_group: 0,
            tablet_id: 1,
            donor_node: donor,
        };
        assert!(matches!(
            self.catalog.apply_request(retire.clone()),
            CpResponse::Rejected(_)
        ));
        self.apply(CpRequest::RecordCoverageMilestone(report));
        self.apply(retire);
        assert!(self.catalog.stable_pairs());
        self.plan(&[]);
    }
}

#[test]
fn planned_leader_departure_requires_new_evidence_before_return() {
    // Node 1 holds primaries 1 and 4, a secondary on 3, and no copy of 2.
    let mut trace = Trace::new(4);
    let last_seen = trace.now;
    let presence = election::Presence::default();
    presence.record(NodeId(1), last_seen);
    for id in [1, 4] {
        assert!(trace
            .leader
            .renew_primary_lease(TabletId(id), NodeId(1), Epoch(1), trace.now));
    }
    trace.leader.departing.insert(NodeId(1));
    trace.plan(&[(3, 3, 2)]);
    for lease in trace.leader.primary_leases.values_mut() {
        lease.revoked_at_mono = Some(trace.now);
    }
    trace.plan(&[(1, 2, 3), (4, 2, 3)]);
    trace.hear(&[2, 3], 40);
    for (id, primary) in [(1, 2), (3, 3), (4, 2)] {
        trace.covered(id, primary);
    }

    // The successor inherits a follower's PRESENCE snapshot, but no departure notice.
    let timing = LeaseTimingConfig::default();
    let elected = last_seen.saturating_add_ns(SECOND / 4);
    let gate = ControlPlaneEpochGate::after_last_contact(elected, SECOND, timing).unwrap();
    trace.now = gate.silence_ready_at();
    trace.leader = LeaderVolatileMemory::new();
    trace.leader.begin_leader_term(2, elected, &presence);
    trace.leader.epoch_gate = Some(gate);
    trace.hear(&[2, 3], 47);
    assert!(trace.now.0 - last_seen.0 < timing.t_detect_ns);
    assert_eq!(trace.leader.heartbeat_seen_mono[&NodeId(1)], last_seen);
    // The old planner returned all three tablets in this window.
    trace.plan(&[]);
    // A delayed announcement from the old term cannot volunteer node 1 either.
    trace
        .leader
        .record_placement_presence(NodeId(1), Some(1), trace.now);
    trace.plan(&[]);

    trace.now = last_seen.saturating_add_ns(timing.t_detect_ns + 1);
    trace.hear(&[2, 3], 48);
    trace.plan(&[]);
    trace.apply(CpRequest::SetNodeMembership {
        node_id: 1,
        healthy: false,
    });
    trace.now = last_seen.saturating_add_ns(20 * SECOND);
    trace.hear(&[2, 3], 60);
    // A heartbeat alone can end suspicion. Wait for the new-term announcement.
    trace.leader.observe_heartbeat(NodeId(1), trace.now, &[]);
    trace.plan(&[]);
    trace.hear(&[1], 40);
    trace.plan(&[(1, 2, 1), (3, 3, 1), (4, 2, 1)]);
    trace.apply(CpRequest::SetNodeMembership {
        node_id: 1,
        healthy: true,
    });
    trace.hear(&[1, 2, 3], 60);
    for (id, primary, interim) in [(1, 2, 3), (3, 3, 2), (4, 2, 3)] {
        let t = &trace.catalog.tablets[&(0, id)];
        assert_eq!((t.epoch, t.secondary_backfill_cut_seq), (3, 60));
        assert!(t.backfill_started);
        trace.covered(id, primary);
        trace.covered(id, 1);
        trace.apply(CpRequest::RetireRetainedDonor {
            scope_group: 0,
            tablet_id: id,
            donor_node: interim,
        });
    }
    assert!(trace.catalog.stable_pairs());
    trace.plan(&[]);
}

#[test]
fn transient_absence_returns_only_the_missing_tail() {
    let mut trace = Trace::new(1);
    let local = trace.lose_secondary();
    trace.now = trace.now.saturating_add_ns(SECOND);
    trace.hear(&[1, 3], 47);
    trace.hear(&[2], 40);
    trace.plan(&[(1, 1, 2)]);
    trace.apply(CpRequest::SetNodeMembership {
        node_id: 2,
        healthy: true,
    });
    let t = &trace.catalog.tablets[&(0, 1)];
    let interim = &t.retained_donors[&3];
    assert_eq!((interim.from_seq, interim.max_donatable_seq), (41, 47));
    let assignment = &trace.catalog.assignments_for(2)[0];
    assert!(assignment.backfill && !assignment.verified);
    assert_eq!(assignment.sources[0], NodeId(1));
    let mut copy = local
        .rejoin(
            assignment.epoch,
            local.committed_seq,
            local.committed_seq,
            TabletSeq(t.secondary_backfill_cut_seq),
            assignment.sources[0],
        )
        .unwrap();
    assert_eq!(copy.pending_seq_ranges(), &[seqs(41, 47)]);
    assert!(copy.covered_seqs_contains(seqs(1, 40)));
    trace.hear(&[1, 2], 47);
    trace.covered(1, 1);
    trace.plan(&[]);
    let done = copy
        .install_backfill_slice(None, CoverageManifest::ALL_TIME)
        .unwrap();
    assert!(copy.covered_seqs_contains(seqs(1, 47)));
    trace.finish_copy(2, 3, done);
}

fn seqs(first: u64, last: u64) -> SeqRange {
    SeqRange::new(TabletSeq(first), TabletSeq(last)).unwrap()
}

#[test]
fn long_absence_backfills_incrementally_without_displacing_a_copy_in_progress() {
    let mut trace = Trace::new(1);
    trace.lose_secondary();
    trace.now = trace.now.saturating_add_ns(DEFAULT_DEAD_NODE_DELAY_NS);
    trace.hear(&[1, 3], 47);
    trace.plan(&[]);
    // The socket planner's timer supplies this command. Exercise its apply and the
    // subsequent planner passes without a socket or a wall-clock wait.
    trace.apply(CpRequest::StartBackfill {
        scope_group: 0,
        tablet_id: 1,
        epoch: 2,
    });
    let route = trace.secondary();
    assert_eq!(route.node_id, NodeId(3));
    assert!(route.backfill_started);
    let mut copy = route.coverage;
    assert_eq!(copy.pending_seq_ranges(), &[seqs(1, 40)]);
    assert!(copy.covered_seqs_contains(seqs(41, 47)));

    let first = copy
        .install_backfill_slice(None, TimeRange::inclusive(i64::MIN, -1).unwrap())
        .unwrap();
    let rest = TimeRange::inclusive(0, i64::MAX).unwrap();
    assert!(!first.fully_caught_up);
    assert_eq!(copy.pending_time_ranges(), &[rest]);
    assert!(copy.ensure_slice_exportable(seqs(1, 40), rest).is_err());
    copy.record_committed_write(seqs(48, 52), None).unwrap();
    trace.now = trace.now.saturating_add_ns(SECOND);
    trace.hear(&[1, 3], 52);
    trace.hear(&[2], 40);
    trace.plan(&[]);
    trace.apply(CpRequest::SetNodeMembership {
        node_id: 2,
        healthy: true,
    });
    let assignment = &trace.catalog.assignments_for(3)[0];
    assert_eq!(assignment.assignment, Assignment::Secondary);
    assert!(assignment.backfill && !assignment.verified);
    assert_eq!(assignment.sources[0], NodeId(1));
    let done = copy.install_backfill_slice(None, rest).unwrap();
    assert!(copy.covered_seqs_contains(seqs(1, 52)));
    copy.ensure_slice_exportable(seqs(1, 52), CoverageManifest::ALL_TIME)
        .unwrap();
    trace.finish_copy(3, 2, done);
}
