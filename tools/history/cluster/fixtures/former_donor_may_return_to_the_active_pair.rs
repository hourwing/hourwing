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
