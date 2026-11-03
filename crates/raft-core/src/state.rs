use raft_types::{CoreStatus, LeaderHint, LogIndex, LogicalTime, NodeId, RecoveredState, Role};

use crate::{election::ElectionTimer, membership};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CoreConfig {
    pub node_id: NodeId,
    pub election_timer: ElectionTimer,
}

#[derive(Debug)]
pub(crate) struct State {
    pub recovered: RecoveredState,
    pub role: Role,
    pub commit_index: LogIndex,
    pub last_applied: LogIndex,
    pub logical_time: LogicalTime,
}

impl State {
    pub fn new(recovered: RecoveredState) -> Self {
        let boundary = recovered
            .snapshot
            .as_ref()
            .map_or(LogIndex(0), |snapshot| snapshot.meta.last_included_index);
        Self {
            recovered,
            role: Role::Follower,
            commit_index: boundary,
            last_applied: boundary,
            logical_time: LogicalTime(0),
        }
    }

    pub fn status(&self) -> CoreStatus {
        let committed_configuration = self.recovered.snapshot.as_ref().map_or_else(
            || self.recovered.initial_configuration.clone(),
            |snapshot| snapshot.meta.committed_configuration.clone(),
        );
        let effective_configuration =
            membership::effective_configuration(&committed_configuration, &self.recovered.log)
                .clone();
        CoreStatus {
            role: self.role,
            term: self.recovered.hard_state.current_term,
            leader_hint: LeaderHint::default(),
            effective_configuration,
            committed_configuration,
            commit_index: self.commit_index,
            last_applied: self.last_applied,
            staged_learners: Vec::new(),
        }
    }
}
