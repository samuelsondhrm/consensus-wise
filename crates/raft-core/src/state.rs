use raft_types::{
    ClientRequest, Configuration, CoreStatus, EffectId, HardState, LocalToken, LogIndex,
    LogPayload, LogicalTime, NodeId, ReadContext, RecoveredState, RequestKey, Role, RpcId,
    RpcResponse, SnapshotMeta, Term, TimerGeneration,
};
use std::collections::{BTreeMap, BTreeSet, VecDeque};

use crate::{
    election::ElectionTimer,
    log::{Log, LogError},
    membership::{Learner, MembershipRequest},
    replication::Progress,
};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CoreConfig {
    pub node_id: NodeId,
    pub election_timer: ElectionTimer,
    /// Applied entries past the snapshot boundary that trigger `CreateSnapshot`.
    pub snapshot_trigger_entries: u64,
    pub max_pending_membership: usize,
    pub max_membership_bytes: usize,
}

#[derive(Debug)]
pub(crate) struct State {
    pub hard: HardState,
    pub log: Log,
    pub role: Role,
    pub commit_index: LogIndex,
    pub last_applied: LogIndex,
    pub logical_time: LogicalTime,
    pub leader: Option<NodeId>,
    pub timer: ElectionTimer,
    pub next_id: u64,
    pub pending: BTreeMap<EffectId, Pending>,
    pub votes: BTreeSet<NodeId>,
    pub rpcs: BTreeMap<RpcId, SentRpc>,
    pub epoch: TimerGeneration,
    pub selecting_timeout: bool,
    pub election_armed: bool,
    pub durable_end: LogIndex,
    pub leader_ready: bool,
    pub heartbeat_generation: TimerGeneration,
    /// Leader-only; rebuilt on every election win.
    pub progress: BTreeMap<NodeId, Progress>,
    /// Highest index already handed to `ApplyCommitted`.
    pub apply_requested: LogIndex,
    /// Proposals awaiting apply, keyed by log index; index + term identify the entry.
    pub clients: BTreeMap<LogIndex, ClientWaiter>,
    pub membership_queue: VecDeque<MembershipRequest>,
    pub learner: Option<Learner>,
    /// Request identities retained by the recovered snapshot state machine.
    pub snapshot_requests: BTreeMap<RequestKey, LogPayload>,
    pub snapshot_meta: Option<SnapshotMeta>,
    pub read_rounds: BTreeMap<ReadContext, ReadRound>,
    pub pending_reads: VecDeque<(LocalToken, ReadTarget, LogIndex)>,
    /// End indexes of committed batches awaiting ordered apply acknowledgements.
    pub apply_batches: VecDeque<LogIndex>,
    /// The one create or install awaiting its storage completion.
    pub snapshot_job: Option<SnapshotJob>,
    /// Follower-side bytes of an incoming snapshot, received in order.
    pub staging: Option<Staging>,
    /// Leader-only outgoing snapshot per peer; rebuilt on every election win.
    pub transfers: BTreeMap<NodeId, Transfer>,
    /// Outstanding chunk reads and the peer each one is for.
    pub chunk_reads: BTreeMap<EffectId, NodeId>,
}

#[derive(Debug)]
pub(crate) enum SnapshotJob {
    Create {
        effect_id: EffectId,
        through_index: LogIndex,
        term: Term,
    },
    Install {
        effect_id: EffectId,
        rpc_id: RpcId,
        meta: SnapshotMeta,
        requests: BTreeMap<RequestKey, LogPayload>,
    },
}

#[derive(Debug)]
pub(crate) struct Staging {
    pub meta: SnapshotMeta,
    pub bytes: Vec<u8>,
}

#[derive(Debug)]
pub(crate) struct Transfer {
    pub meta: SnapshotMeta,
    /// Next byte the peer expects.
    pub offset: u64,
    /// A chunk read or snapshot RPC is outstanding.
    pub busy: bool,
}

#[derive(Debug)]
pub(crate) struct ClientWaiter {
    pub token: LocalToken,
    pub term: Term,
    pub membership: bool,
}

#[derive(Debug)]
pub(crate) enum ReadTarget {
    Request(ClientRequest),
    Configuration(Configuration),
}
#[derive(Debug)]
pub(crate) struct ReadRound {
    pub token: LocalToken,
    pub target: ReadTarget,
    pub read_index: LogIndex,
    pub term: Term,
    pub configuration: Configuration,
    pub votes: BTreeSet<NodeId>,
}

#[derive(Debug)]
pub(crate) enum Continuation {
    Campaign,
    Reply {
        rpc_id: RpcId,
        response: RpcResponse,
        /// Commit index to adopt once the reply is released.
        commit: LogIndex,
    },
    LeaderNoop,
    None,
}

#[derive(Debug)]
pub(crate) struct Pending {
    pub end: LogIndex,
    pub acknowledged: bool,
    pub epoch: TimerGeneration,
    pub term: Term,
    pub action: Continuation,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum RpcKind {
    Vote,
    Append,
    Read(ReadContext),
    Snapshot,
}

#[derive(Debug)]
pub(crate) struct SentRpc {
    pub peer: NodeId,
    pub term: Term,
    pub generation: TimerGeneration,
    pub kind: RpcKind,
}

impl State {
    pub fn new(recovered: RecoveredState, timer: ElectionTimer) -> Result<Self, LogError> {
        let log = Log::new(&recovered)?;
        let snapshot_meta = recovered
            .snapshot
            .as_ref()
            .map(|snapshot| snapshot.meta.clone());
        let snapshot_requests = recovered.snapshot.map_or_else(BTreeMap::new, |snapshot| {
            snapshot
                .state_machine
                .dedup
                .into_iter()
                .map(|record| (record.key, record.payload))
                .collect()
        });
        let boundary = log.boundary();
        let durable_end = log.last_index();
        Ok(Self {
            hard: recovered.hard_state,
            log,
            role: Role::Follower,
            commit_index: boundary,
            last_applied: boundary,
            logical_time: LogicalTime(0),
            leader: None,
            timer,
            next_id: 1,
            pending: BTreeMap::new(),
            votes: BTreeSet::new(),
            rpcs: BTreeMap::new(),
            epoch: TimerGeneration(0),
            selecting_timeout: false,
            election_armed: true,
            durable_end,
            leader_ready: false,
            heartbeat_generation: TimerGeneration(0),
            progress: BTreeMap::new(),
            apply_requested: boundary,
            clients: BTreeMap::new(),
            membership_queue: VecDeque::new(),
            learner: None,
            snapshot_requests,
            snapshot_meta,
            read_rounds: BTreeMap::new(),
            pending_reads: VecDeque::new(),
            apply_batches: VecDeque::new(),
            snapshot_job: None,
            staging: None,
            transfers: BTreeMap::new(),
            chunk_reads: BTreeMap::new(),
        })
    }

    pub fn status(&self) -> Result<CoreStatus, LogError> {
        let committed_configuration = self.log.configuration_at(self.commit_index)?.clone();
        Ok(CoreStatus {
            role: self.role,
            term: self.hard.current_term,
            leader_hint: raft_types::LeaderHint {
                leader_id: self.leader.clone(),
                leader_address: self
                    .leader
                    .as_ref()
                    .and_then(|id| {
                        self.log
                            .effective_configuration()
                            .voters
                            .get(id)
                            .or_else(|| committed_configuration.voters.get(id))
                    })
                    .cloned(),
            },
            effective_configuration: self.log.effective_configuration().clone(),
            committed_configuration,
            commit_index: self.commit_index,
            last_applied: self.last_applied,
            staged_learners: self
                .learner
                .iter()
                .map(|learner| learner.member.clone())
                .collect(),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use raft_types::{
        Configuration, ConfigurationChange, HardState, LogEntry, LogPayload, Member, RequestKey,
        Term, TimerGeneration,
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
        Ok((
            State::new(
                recovered,
                ElectionTimer {
                    generation: TimerGeneration(0),
                    deadline: LogicalTime(0),
                },
            )?,
            initial,
            updated,
        ))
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
