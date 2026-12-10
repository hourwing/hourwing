#[test]
fn history_committed_equals_durable_at_a_delivery_substep() {
    let mut sim = PacificaSimulator::new(deterministic_sim_config(102, 4)).unwrap();
    let b = make_sub_batch(TabletId(1), Epoch(1), ScopeId(2), 1, 3, "qps", 1000, 10.0);
    sim.send_client_write(NodeId(1), vec![b]).unwrap();
    sim.advance_time_and_deliver(200_000_000)
        .expect("legal delivery substeps");
    assert_eq!(sim.max_acked_seq(), TabletSeq::FIRST);
}
