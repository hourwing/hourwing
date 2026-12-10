// SPDX-License-Identifier: Apache-2.0
use hourwing_cluster::sim_harness::{DiskClusterSimHarness, SimClusterConfig};
use hourwing_router::{IncomingSample, IncomingWriteSeries, RouteKey};
use hourwing_tablet_contract::{
    NodeId, ReadWatermark, ScopeGroupId, SubBatchReceipt, TabletId, TabletRole,
};

fn written_pair() -> (DiskClusterSimHarness, TabletId, SubBatchReceipt) {
    let mut h = DiskClusterSimHarness::bootstrap(SimClusterConfig {
        tablets_per_group: 1,
        shared_shuffle_k: 1,
        ..Default::default()
    })
    .unwrap();
    let series = IncomingWriteSeries {
        raw_labels: vec![(b"__name__".to_vec(), b"observed".to_vec())],
        samples: vec![IncomingSample::float(100, 1.0)],
    };
    let reply = h
        .write_series_for_route_key(
            &RouteKey::parse("test:history").unwrap(),
            Some(1),
            &[series],
            100,
        )
        .unwrap();
    let &[(ScopeGroupId::SHARED, tid, receipt, false)] = reply.tablet_commits.as_slice() else {
        panic!("expected one original commit");
    };
    (h, tid, receipt)
}

fn replace_member(h: &mut DiskClusterSimHarness, node: NodeId) {
    h.crash_node_power_loss(node).unwrap();
    h.advance_clock_ns(10_000_000_000);
    h.failover_tablets_from_crashed_node(node).unwrap();
    h.reboot_crashed_node(node).unwrap();
    assert_eq!(h.run_background_backfill(None).unwrap(), 1);
}

#[test]
fn rebooted_donor_clamp_uses_the_epoch_of_the_receipted_prefix() {
    let (mut h, tid, ack) = written_pair();
    replace_member(&mut h, NodeId(2));
    let n = NodeId(1);
    h.crash_node_power_loss(n).unwrap();
    h.advance_clock_ns(10_000_000_000);
    h.failover_tablets_from_crashed_node(n).unwrap();
    h.reboot_crashed_node(n)
        .expect("reopen previous-epoch prefix");
    let f = h
        .storage_node(n)
        .unwrap()
        .pool()
        .unwrap()
        .tablet_fence_state(tid)
        .unwrap();
    assert!(f.installed_epoch > ack.epoch);
    assert_eq!(
        f.donor_clamp,
        Some(ReadWatermark::new(ack.epoch, ack.tablet_seq))
    );
    h.shutdown().unwrap();
}

#[test]
fn former_donor_may_return_to_the_active_pair() {
    let (mut h, tid, _) = written_pair();
    replace_member(&mut h, NodeId(2));
    let key = (ScopeGroupId::SHARED.0, tid.0);
    let initial = h
        .control_plane()
        .active_leader()
        .unwrap()
        .store()
        .catalog_snapshot();
    assert!(initial.tablets[&key].retained_donors.contains_key(&2));
    h.crash_node_power_loss(NodeId(3)).unwrap();
    h.advance_clock_ns(10_000_000_000);
    h.failover_tablets_from_crashed_node(NodeId(3))
        .expect("admit returning secondary");
    let after = h
        .control_plane()
        .active_leader()
        .unwrap()
        .store()
        .catalog_snapshot();
    let t = &after.tablets[&key];
    assert_eq!((t.primary, t.secondary), (1, Some(2)));
    assert!(!t.retained_donors.contains_key(&2));
    let fence = h
        .storage_node(NodeId(2))
        .unwrap()
        .pool()
        .unwrap()
        .tablet_fence_state(tid)
        .unwrap();
    assert_eq!(
        (fence.role, fence.installed_epoch.0),
        (TabletRole::Secondary, t.epoch)
    );
    h.shutdown().unwrap();
}
