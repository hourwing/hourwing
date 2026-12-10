#[test]
fn history_live_majority_can_commit() {
    let sim = PacificaSimulator::new(deterministic_sim_config(201, 5)).unwrap();
    let leader = sim.cp_member(sim.active_cp_leader()).unwrap();
    assert!(leader.leader_lease_valid() && leader.has_live_raft_quorum());
    assert!(
        leader.can_commit_raft_mutation(),
        "healthy three-voter quorum can commit"
    );
}
