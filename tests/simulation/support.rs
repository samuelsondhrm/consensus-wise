use raft_core::{CoreConfig, RaftCore, election::ElectionTimer};
use raft_types::{
    Configuration, EmptyNodeId, HardState, LogIndex, LogicalTime, NodeId, RecoveredState,
    TimerGeneration,
};

pub fn node(value: &str) -> Result<NodeId, EmptyNodeId> {
    NodeId::try_from(value.to_owned())
}

pub fn recovered() -> Result<RecoveredState, EmptyNodeId> {
    Ok(RecoveredState {
        hard_state: HardState::default(),
        snapshot: None,
        log: Vec::new(),
        initial_configuration: Configuration {
            index: LogIndex(0),
            voters: [
                (node("n1")?, "localhost:7001".into()),
                (node("n2")?, "localhost:7002".into()),
                (node("n3")?, "localhost:7003".into()),
                (node("n4")?, "localhost:7004".into()),
            ]
            .into(),
        },
    })
}

pub fn core(recovered: RecoveredState) -> Result<RaftCore, Box<dyn std::error::Error>> {
    core_for("n1", recovered)
}

pub fn core_for(
    id: &str,
    recovered: RecoveredState,
) -> Result<RaftCore, Box<dyn std::error::Error>> {
    core_with(id, recovered, u64::MAX)
}

pub fn core_with(
    id: &str,
    recovered: RecoveredState,
    snapshot_trigger_entries: u64,
) -> Result<RaftCore, Box<dyn std::error::Error>> {
    Ok(RaftCore::new(
        recovered,
        CoreConfig {
            node_id: node(id)?,
            election_timer: ElectionTimer {
                generation: TimerGeneration(4),
                deadline: LogicalTime(900),
            },
            snapshot_trigger_entries,
            max_pending_membership: 64,
            max_membership_bytes: 262_144,
        },
    )?)
}
