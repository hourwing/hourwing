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
