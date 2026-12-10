#[test]
fn history_current_cp_term_survives_short_restart() {
    let mut sim = PacificaSimulator::new(deterministic_sim_config(202, 4)).unwrap();
    sim.elect_new_cp_leader(NodeId(2), false).unwrap();
    sim.advance_time_and_deliver(1_200_000_000).unwrap();
    let node = NodeId(1);
    assert_eq!(sim.replica_fsm(node).unwrap().highest_cp_term_seen(), 2);
    sim.crash_node(node);
    sim.advance_time_and_deliver(500_000_000).unwrap();
    sim.recover_node(node).expect("reopen with observed term");
    assert_eq!(sim.replica_fsm(node).unwrap().highest_cp_term_seen(), 2);
}
