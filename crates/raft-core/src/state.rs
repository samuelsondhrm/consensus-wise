use raft_types::{CoreStatus, HardState, LogIndex, LogicalTime, NodeId, RecoveredState, Role};

use crate::{
    election::ElectionTimer,
    log::{Log, LogError},
};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CoreConfig {
    pub node_id: NodeId,
    pub election_timer: ElectionTimer,
}

#[derive(Debug)]
pub(crate) struct State {
    pub hard: HardState,
    pub log: Log,
    pub role: Role,
    pub commit_index: LogIndex,
    pub last_applied: LogIndex,
    pub logical_time: LogicalTime,
}

impl State {
    pub fn new(recovered: RecoveredState) -> Result<Self, LogError> {
        let log = Log::new(&recovered)?;
        let boundary = log.boundary();
        Ok(Self {
            hard: recovered.hard_state,
            log,
            role: Role::Follower,
            commit_index: boundary,
            last_applied: boundary,
            logical_time: LogicalTime(0),
        })
    }

    pub fn status(&self) -> Result<CoreStatus, LogError> {
        let committed_configuration = self.log.configuration_at(self.commit_index)?.clone();
        Ok(CoreStatus {
            role: self.role,
            term: self.hard.current_term,
            leader_hint: raft_types::LeaderHint::default(),
            effective_configuration: self.log.effective_configuration().clone(),
            committed_configuration,
            commit_index: self.commit_index,
            last_applied: self.last_applied,
            staged_learners: Vec::new(),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use raft_types::{
        Configuration, ConfigurationChange, HardState, LogEntry, LogPayload, Member, RequestKey,
        Term,
    };

    fn config_state() -> Result<(State, Configuration, Configuration), Box<dyn std::error::Error>> {
        let node = |value: &str| NodeId::try_from(value.to_owned());
        let initial = Configuration {
            index: LogIndex(0),
            voters: [
                (node("n1")?, "n1:7000".into()),
                (node("n2")?, "n2:7000".into()),
            ]
            .into(),
        };
        let mut updated = initial.clone();
        updated.index = LogIndex(1);
        updated.voters.insert(node("n3")?, "n3:7000".into());
        let recovered = RecoveredState {
            hard_state: HardState::default(),
            snapshot: None,
            log: vec![LogEntry {
                index: LogIndex(1),
                term: Term(1),
                payload: LogPayload::ConfigChange {
                    key: RequestKey {
                        client_id: "admin".into(),
                        request_id: "1".into(),
                    },
                    change: ConfigurationChange::Add {
                        member: Member {
                            node_id: node("n3")?,
                            address: "n3:7000".into(),
                        },
                    },
                    resulting_configuration: updated.clone(),
                },
            }],
            initial_configuration: initial.clone(),
        };
        Ok((State::new(recovered)?, initial, updated))
    }

    #[test]
    fn configuration_views_follow_commit_index() -> Result<(), Box<dyn std::error::Error>> {
        let (mut state, initial, updated) = config_state()?;
        let status = state.status()?;
        assert_eq!(status.effective_configuration, updated);
        assert_eq!(status.committed_configuration, initial);
        state.commit_index = LogIndex(1);
        let status = state.status()?;
        assert_eq!(status.effective_configuration, updated);
        assert_eq!(status.committed_configuration, updated);
        Ok(())
    }

    #[test]
    fn truncating_uncommitted_configuration_rolls_back_views()
    -> Result<(), Box<dyn std::error::Error>> {
        let (mut state, initial, updated) = config_state()?;
        let status = state.status()?;
        assert_eq!(status.effective_configuration, updated);
        assert_eq!(status.committed_configuration, initial);

        state.log.truncate_from(LogIndex(1))?;
        let status = state.status()?;
        assert_eq!(status.effective_configuration, initial);
        assert_eq!(status.committed_configuration, initial);
        Ok(())
    }

    #[test]
    fn status_rejects_commit_index_past_log_end() -> Result<(), Box<dyn std::error::Error>> {
        let (mut state, _, _) = config_state()?;
        state.commit_index = LogIndex(2);
        assert_eq!(state.status(), Err(LogError::Missing(LogIndex(2))));
        Ok(())
    }
}
