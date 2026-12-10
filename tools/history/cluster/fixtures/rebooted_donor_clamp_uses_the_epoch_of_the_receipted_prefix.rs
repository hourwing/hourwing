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
