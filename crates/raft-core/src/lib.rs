//! Pure elections and durable leader establishment; replication and authority admission
//! remain unavailable. Incoming `AppendEntries` are conservatively rejected, including
//! empty heartbeats; valid leader contact still resets the election timeout.
pub mod election;
pub mod log;
pub mod membership;
pub mod replication;
pub mod state;

pub use raft_types::{CoreStatus, Effect, RaftEvent};
pub use state::CoreConfig;

use log::LogError;
use raft_types::{
    AppendResponse, ClientError, ClientResponse, EffectId, ErrorCode, HardState,
    InstallSnapshotResponse, LogIndex, LogicalTime, Millis, Outcome, PersistBatch, Role, RpcId,
    RpcRequest, RpcResponse, Term, TimerGeneration, TimerKind, VoteResponse,
};
use state::{Continuation, Pending, RpcKind, SentRpc, State};

type Decisions = Result<Vec<Effect>, String>;

#[derive(Debug)]
pub struct RaftCore {
    state: State,
    config: CoreConfig,
    stopped: bool,
}

impl RaftCore {
    /// Recovery supplies a validated durable suffix, not a committed suffix.
    /// The runtime arms the initial configured election deadline once on startup.
    /// Subsequent resets use the timeout selection event/effect handshake.
    ///
    /// # Errors
    /// Rejects noncontiguous recovery or an exhausted log index.
    pub fn new(
        recovered: raft_types::RecoveredState,
        config: CoreConfig,
    ) -> Result<Self, LogError> {
        if recovered.log.iter().any(|e| e.index.0 == u64::MAX)
            || recovered
                .snapshot
                .as_ref()
                .is_some_and(|s| s.meta.last_included_index.0 == u64::MAX)
        {
            return Err(LogError::Missing(LogIndex(u64::MAX)));
        }
        Ok(Self {
            state: State::new(recovered, config.election_timer)?,
            config,
            stopped: false,
        })
    }

    /// # Errors
    /// Rejects a commit boundary outside the retained log.
    pub fn status(&self) -> Result<CoreStatus, LogError> {
        self.state.status()
    }

    /// Execute effects in emission order on the ordered storage worker. Receipt
    /// delivery may be reordered; dependent actions wait for the acknowledged prefix.
    #[must_use]
    pub fn step(&mut self, event: RaftEvent) -> Vec<Effect> {
        if self.stopped {
            return Vec::new();
        }
        let result = self.handle(event).and_then(|mut effects| {
            if self.state.role != Role::Leader
                && !self.state.election_armed
                && !self.state.selecting_timeout
            {
                effects.push(self.reset_timer()?);
            }
            Ok(effects)
        });
        match result {
            Ok(effects) => effects,
            Err(reason) => {
                self.stopped = true;
                vec![Effect::StopNode { reason }]
            }
        }
    }

    fn handle(&mut self, event: RaftEvent) -> Decisions {
        match event {
            RaftEvent::ElectionTimeoutSelected {
                generation,
                logical_time,
                delay,
            } => {
                if !self.state.selecting_timeout || generation != self.state.timer.generation {
                    return Ok(vec![]);
                }
                if delay.0 == 0 || logical_time < self.state.logical_time {
                    return Err("invalid election timeout selection".into());
                }
                let deadline = logical_time
                    .0
                    .checked_add(delay.0)
                    .ok_or("election deadline overflow")?;
                self.state.logical_time = logical_time;
                self.state.timer.deadline = LogicalTime(deadline);
                self.state.selecting_timeout = false;
                self.state.election_armed = true;
                Ok(vec![Effect::ArmTimer {
                    kind: TimerKind::Election,
                    generation,
                    delay,
                }])
            }
            RaftEvent::TimerFired {
                kind,
                generation,
                logical_time,
            } => {
                if logical_time < self.state.logical_time {
                    return Ok(vec![]);
                }
                match kind {
                    TimerKind::Election
                        if self.state.role != Role::Leader
                            && self.state.election_armed
                            && self.state.timer.accepts(generation, logical_time) =>
                    {
                        self.state.logical_time = logical_time;
                        self.state.election_armed = false;
                        self.campaign()
                    }
                    TimerKind::Heartbeat
                        if self.state.role == Role::Leader
                            && self.state.leader_ready
                            && generation == self.state.heartbeat_generation =>
                    {
                        self.state.logical_time = logical_time;
                        self.heartbeat()
                    }
                    _ => Ok(vec![]),
                }
            }
            RaftEvent::RpcReceived {
                rpc_id,
                from,
                message,
            } => self.rpc_received(rpc_id, &from, message),
            RaftEvent::RpcCompleted {
                rpc_id,
                peer,
                sent_term,
                generation,
                result,
            } => self.rpc_completed(rpc_id, &peer, sent_term, generation, &result),
            RaftEvent::Persisted { effect_id, result } => {
                let receipt = result.map_err(|e| e.to_string())?;
                if !self.state.pending.contains_key(&effect_id) {
                    return Ok(vec![]);
                }
                self.persisted(effect_id, &receipt)
            }
            RaftEvent::ClientReceived { local_token, .. } => {
                let response = if self.state.role == Role::Leader {
                    ClientResponse::Error(ClientError {
                        code: ErrorCode::Unavailable,
                        message: "replication and leader authority are unavailable".into(),
                        retryable: true,
                        outcome: Outcome::NotSubmitted,
                    })
                } else {
                    ClientResponse::NotLeader(
                        self.state.status().map_err(|e| e.to_string())?.leader_hint,
                    )
                };
                Ok(vec![Effect::ReplyClient {
                    local_token,
                    response,
                }])
            }
            RaftEvent::ClientExpired { .. } => Ok(vec![]),
            RaftEvent::SnapshotPrepared { result, .. }
            | RaftEvent::SnapshotInstalled { result, .. } => snapshot_completion(result),
            RaftEvent::Applied { .. } => {
                Err("unsupported application or snapshot completion".into())
            }
        }
    }

    fn id(&mut self) -> Result<u64, String> {
        let id = self.state.next_id;
        self.state.next_id = id.checked_add(1).ok_or("effect/RPC id overflow")?;
        Ok(id)
    }

    fn advance_epoch(&mut self) -> Result<(), String> {
        self.state.epoch.0 = self
            .state
            .epoch
            .0
            .checked_add(1)
            .ok_or("campaign epoch overflow")?;
        self.state.votes.clear();
        self.state.leader_ready = false;
        Ok(())
    }

    fn reset_timer(&mut self) -> Result<Effect, String> {
        self.state.timer.generation.0 = self
            .state
            .timer
            .generation
            .0
            .checked_add(1)
            .ok_or("election generation overflow")?;
        self.state.election_armed = false;
        self.state.selecting_timeout = true;
        Ok(Effect::SelectElectionTimeout {
            generation: self.state.timer.generation,
        })
    }

    fn observe_term(&mut self, term: Term) -> Result<bool, String> {
        if term <= self.state.hard.current_term {
            return Ok(false);
        }
        self.advance_epoch()?;
        self.state.hard = HardState {
            current_term: term,
            voted_for: None,
        };
        self.state.role = Role::Follower;
        self.state.leader = None;
        Ok(true)
    }

    fn persist(
        &mut self,
        action: Continuation,
        entries: Vec<raft_types::LogEntry>,
    ) -> Result<Effect, String> {
        let id = EffectId(self.id()?);
        self.state.pending.insert(
            id,
            Pending {
                end: self.state.log.last_index(),
                acknowledged: false,
                epoch: self.state.epoch,
                term: self.state.hard.current_term,
                action,
            },
        );
        Ok(Effect::Persist {
            effect_id: id,
            batch: PersistBatch {
                effect_id: id,
                hard_state: Some(self.state.hard.clone()),
                truncate_from: None,
                entries,
            },
        })
    }

    fn campaign(&mut self) -> Decisions {
        let timer = self.reset_timer()?;
        if !self
            .state
            .log
            .effective_configuration()
            .voters
            .contains_key(&self.config.node_id)
        {
            return Ok(vec![timer]);
        }
        let term = Term(
            self.state
                .hard
                .current_term
                .0
                .checked_add(1)
                .ok_or("term overflow")?,
        );
        self.advance_epoch()?;
        self.state.hard = HardState {
            current_term: term,
            voted_for: Some(self.config.node_id.clone()),
        };
        self.state.role = Role::Candidate;
        self.state.leader = None;
        Ok(vec![self.persist(Continuation::Campaign, vec![])?, timer])
    }

    fn persisted(&mut self, id: EffectId, receipt: &raft_types::StorageReceipt) -> Decisions {
        let pending = self
            .state
            .pending
            .get_mut(&id)
            .ok_or("missing pending write")?;
        if receipt.effect_id != id || receipt.durable_log_end != pending.end {
            return Err("invalid storage receipt identity or log end".into());
        }
        pending.acknowledged = true;
        let mut effects = vec![];
        while self
            .state
            .pending
            .first_key_value()
            .is_some_and(|(_, p)| p.acknowledged)
        {
            let (_, pending) = self
                .state
                .pending
                .pop_first()
                .ok_or("missing acknowledged write")?;
            self.state.durable_end = pending.end;
            if pending.epoch != self.state.epoch || pending.term != self.state.hard.current_term {
                continue;
            }
            match pending.action {
                Continuation::Campaign if self.state.role == Role::Candidate => {
                    self.state.votes.insert(self.config.node_id.clone());
                    if membership::has_quorum(
                        self.state.log.effective_configuration(),
                        &self.state.votes,
                    ) {
                        effects.extend(self.become_leader()?);
                    } else {
                        effects.extend(self.request_votes()?);
                    }
                }
                Continuation::Reply { rpc_id, response } => {
                    effects.push(Effect::ReplyRpc { rpc_id, response });
                }
                Continuation::LeaderNoop if self.state.role == Role::Leader => {
                    self.state.leader_ready = true;
                    effects.extend(self.heartbeat()?);
                }
                _ => {}
            }
        }
        Ok(effects)
    }

    fn send(
        &mut self,
        peer: raft_types::NodeId,
        kind: RpcKind,
        message: RpcRequest,
    ) -> Result<Effect, String> {
        // One outstanding RPC of each kind per peer bounds retained correlations.
        self.state
            .rpcs
            .retain(|_, r| r.peer != peer || r.kind != kind);
        let rpc_id = RpcId(self.id()?);
        let term = self.state.hard.current_term;
        let generation = self.state.epoch;
        self.state.rpcs.insert(
            rpc_id,
            SentRpc {
                peer: peer.clone(),
                term,
                generation,
                kind,
            },
        );
        Ok(Effect::SendRpc {
            rpc_id,
            peer,
            message,
            term,
            generation,
        })
    }

    fn peers(&self) -> Vec<raft_types::NodeId> {
        self.state
            .log
            .effective_configuration()
            .voters
            .keys()
            .filter(|id| **id != self.config.node_id)
            .cloned()
            .collect()
    }

    fn request_votes(&mut self) -> Decisions {
        let mut effects = vec![];
        for peer in self.peers() {
            let message = RpcRequest::Vote(raft_types::VoteRequest {
                term: self.state.hard.current_term,
                candidate_id: self.config.node_id.clone(),
                last_log_index: self.state.log.last_index(),
                last_log_term: self.state.log.last_term(),
            });
            effects.push(self.send(peer, RpcKind::Vote, message)?);
        }
        Ok(effects)
    }

    fn become_leader(&mut self) -> Decisions {
        self.state.role = Role::Leader;
        self.state.leader = Some(self.config.node_id.clone());
        self.state.election_armed = false;
        self.state.selecting_timeout = false;
        // Log::append also computes the following index; reserve that sentinel.
        let next = self
            .state
            .log
            .last_index()
            .0
            .checked_add(1)
            .filter(|n| *n < u64::MAX)
            .ok_or("log index overflow")?;
        let entry = raft_types::LogEntry {
            index: LogIndex(next),
            term: self.state.hard.current_term,
            payload: raft_types::LogPayload::Noop,
        };
        self.state
            .log
            .append(std::slice::from_ref(&entry))
            .map_err(|e| e.to_string())?;
        Ok(vec![self.persist(Continuation::LeaderNoop, vec![entry])?])
    }

    fn heartbeat(&mut self) -> Decisions {
        let mut effects = vec![];
        let prev_log_index = self.state.durable_end;
        let prev_log_term = self
            .state
            .log
            .term_at(prev_log_index)
            .map_err(|e| e.to_string())?;
        for peer in self.peers() {
            let message = RpcRequest::Append(raft_types::AppendRequest {
                term: self.state.hard.current_term,
                leader_id: self.config.node_id.clone(),
                prev_log_index,
                prev_log_term,
                entries: vec![],
                leader_commit: self.state.commit_index,
                read_context: None,
            });
            effects.push(self.send(peer, RpcKind::Append, message)?);
        }
        self.state
            .logical_time
            .0
            .checked_add(200)
            .ok_or("heartbeat deadline overflow")?;
        self.state.heartbeat_generation.0 = self
            .state
            .heartbeat_generation
            .0
            .checked_add(1)
            .ok_or("heartbeat generation overflow")?;
        effects.push(Effect::ArmTimer {
            kind: TimerKind::Heartbeat,
            generation: self.state.heartbeat_generation,
            delay: Millis(200),
        });
        Ok(effects)
    }

    fn reply(&mut self, rpc_id: RpcId, response: RpcResponse, changed: bool) -> Decisions {
        if changed || !self.state.pending.is_empty() {
            Ok(vec![self.persist(
                Continuation::Reply { rpc_id, response },
                vec![],
            )?])
        } else {
            Ok(vec![Effect::ReplyRpc { rpc_id, response }])
        }
    }

    fn rpc_received(
        &mut self,
        rpc_id: RpcId,
        from: &raft_types::NodeId,
        message: RpcRequest,
    ) -> Decisions {
        match message {
            RpcRequest::Vote(req) => {
                let mut changed = self.observe_term(req.term)?;
                let voter = |id: &raft_types::NodeId| {
                    self.state
                        .log
                        .effective_configuration()
                        .voters
                        .contains_key(id)
                };
                let grant = req.term == self.state.hard.current_term
                    && req.last_log_term <= req.term
                    && (req.last_log_index.0 == 0) == (req.last_log_term.0 == 0)
                    && from == &req.candidate_id
                    && voter(&req.candidate_id)
                    && voter(&self.config.node_id)
                    && (req.last_log_term, req.last_log_index)
                        >= (self.state.log.last_term(), self.state.log.last_index())
                    && self
                        .state
                        .hard
                        .voted_for
                        .as_ref()
                        .is_none_or(|id| id == &req.candidate_id);
                let mut effects = vec![];
                if grant {
                    changed |= self.state.hard.voted_for.is_none();
                    self.state.hard.voted_for = Some(req.candidate_id);
                    effects.push(self.reset_timer()?);
                }
                effects.extend(self.reply(
                    rpc_id,
                    RpcResponse::Vote(VoteResponse {
                        term: self.state.hard.current_term,
                        vote_granted: grant,
                    }),
                    changed,
                )?);
                Ok(effects)
            }
            RpcRequest::Append(req) => {
                let changed = self.observe_term(req.term)?;
                let mut effects = vec![];
                // An uncommitted configuration may already exclude the legitimate leader.
                if req.term == self.state.hard.current_term
                    && from == &req.leader_id
                    && Self::well_formed_append(&req)
                {
                    if self.state.role != Role::Follower {
                        self.advance_epoch()?;
                    }
                    self.state.role = Role::Follower;
                    self.state.leader = Some(req.leader_id);
                    effects.push(self.reset_timer()?);
                }
                effects.extend(self.reply(
                    rpc_id,
                    RpcResponse::Append(AppendResponse {
                        term: self.state.hard.current_term,
                        success: false,
                        match_index: self.state.log.boundary(),
                        conflict_index: None,
                        conflict_term: None,
                        read_context: req.read_context,
                    }),
                    changed,
                )?);
                Ok(effects)
            }
            RpcRequest::Snapshot(req) => {
                let changed = self.observe_term(req.term)?;
                self.reply(
                    rpc_id,
                    RpcResponse::Snapshot(InstallSnapshotResponse {
                        term: self.state.hard.current_term,
                        accepted: false,
                        next_offset: 0,
                        installed: false,
                    }),
                    changed,
                )
            }
        }
    }

    fn well_formed_append(req: &raft_types::AppendRequest) -> bool {
        if req.prev_log_term > req.term || (req.prev_log_index.0 == 0) != (req.prev_log_term.0 == 0)
        {
            return false;
        }
        let mut index = req.prev_log_index.0;
        let mut term = req.prev_log_term;
        for entry in &req.entries {
            let Some(next) = index.checked_add(1) else {
                return false;
            };
            if entry.index.0 != next
                || entry.term < term
                || entry.term.0 == 0
                || entry.term > req.term
            {
                return false;
            }
            index = next;
            term = entry.term;
        }
        true
    }

    fn rpc_completed(
        &mut self,
        rpc_id: RpcId,
        peer: &raft_types::NodeId,
        sent: Term,
        generation: TimerGeneration,
        result: &Result<RpcResponse, raft_types::TransportError>,
    ) -> Decisions {
        let Some(rpc) = self.state.rpcs.get(&rpc_id) else {
            return Ok(vec![]);
        };
        if &rpc.peer != peer || rpc.term != sent || rpc.generation != generation {
            return Ok(vec![]);
        }
        let response_term = match result {
            Ok(RpcResponse::Vote(r)) if rpc.kind == RpcKind::Vote => Some(r.term),
            Ok(RpcResponse::Append(r)) if rpc.kind == RpcKind::Append => Some(r.term),
            Err(_) => None,
            _ => return Ok(vec![]),
        };
        self.state.rpcs.remove(&rpc_id);
        if response_term.is_some_and(|term| term > self.state.hard.current_term) {
            self.observe_term(response_term.ok_or("missing response term")?)?;
            return Ok(vec![self.persist(Continuation::None, vec![])?]);
        }
        if self.state.role == Role::Candidate
            && sent == self.state.hard.current_term
            && generation == self.state.epoch
            && matches!(result, Ok(RpcResponse::Vote(VoteResponse { term, vote_granted: true })) if *term == sent)
            && self
                .state
                .log
                .effective_configuration()
                .voters
                .contains_key(peer)
        {
            self.state.votes.insert(peer.clone());
            if membership::has_quorum(self.state.log.effective_configuration(), &self.state.votes) {
                return self.become_leader();
            }
        }
        Ok(vec![])
    }
}

fn snapshot_completion(
    result: Result<raft_types::SnapshotReceipt, raft_types::StorageError>,
) -> Decisions {
    // Snapshot execution is unavailable, so completions cannot advance any boundary.
    match result {
        Err(raft_types::StorageError::Io(error) | raft_types::StorageError::Corruption(error)) => {
            Err(error)
        }
        Err(
            raft_types::StorageError::Unsupported(_)
            | raft_types::StorageError::InvalidBatch(_)
            | raft_types::StorageError::Compacted(_),
        )
        | Ok(_) => Ok(vec![]),
    }
}

#[cfg(test)]
mod overflow_tests {
    use super::*;

    fn core() -> Result<RaftCore, Box<dyn std::error::Error>> {
        let node_id = raft_types::NodeId::try_from("n1".to_owned())?;
        let recovered = raft_types::RecoveredState {
            hard_state: HardState::default(),
            snapshot: None,
            log: vec![],
            initial_configuration: raft_types::Configuration {
                index: LogIndex(0),
                voters: [(node_id.clone(), "n1:1".into())].into(),
            },
        };
        Ok(RaftCore::new(
            recovered,
            CoreConfig {
                node_id,
                election_timer: election::ElectionTimer {
                    generation: TimerGeneration(1),
                    deadline: LogicalTime(10),
                },
            },
        )?)
    }

    #[test]
    fn exhausted_counters_fail_stop_without_emitting_work() -> Result<(), Box<dyn std::error::Error>>
    {
        for counter in 0..4 {
            let mut core = core()?;
            match counter {
                0 => core.state.next_id = u64::MAX,
                1 => core.state.epoch = TimerGeneration(u64::MAX),
                2 => core.state.hard.current_term = Term(u64::MAX),
                _ => core.state.timer.generation = TimerGeneration(u64::MAX),
            }
            let generation = core.state.timer.generation;
            let effects = core.step(RaftEvent::TimerFired {
                kind: TimerKind::Election,
                generation,
                logical_time: LogicalTime(10),
            });
            assert!(matches!(effects.as_slice(), [Effect::StopNode { .. }]));
        }
        Ok(())
    }

    #[test]
    fn exhausted_heartbeat_counter_and_deadline_fail_stop() -> Result<(), Box<dyn std::error::Error>>
    {
        for overflow_time in [false, true] {
            let mut core = core()?;
            core.state.role = Role::Leader;
            core.state.leader_ready = true;
            if !overflow_time {
                core.state.heartbeat_generation = TimerGeneration(u64::MAX);
            }
            let effects = core.step(RaftEvent::TimerFired {
                kind: TimerKind::Heartbeat,
                generation: core.state.heartbeat_generation,
                logical_time: LogicalTime(if overflow_time { u64::MAX } else { 10 }),
            });
            assert!(matches!(effects.as_slice(), [Effect::StopNode { .. }]));
        }
        Ok(())
    }

    #[test]
    fn exhausted_recovered_log_index_is_rejected_before_log_arithmetic()
    -> Result<(), Box<dyn std::error::Error>> {
        let core = core()?;
        let recovered = raft_types::RecoveredState {
            hard_state: HardState::default(),
            snapshot: None,
            log: vec![raft_types::LogEntry {
                index: LogIndex(u64::MAX),
                term: Term(1),
                payload: raft_types::LogPayload::Noop,
            }],
            initial_configuration: core.state.log.effective_configuration().clone(),
        };
        assert!(RaftCore::new(recovered, core.config).is_err());
        Ok(())
    }

    #[test]
    fn leader_noop_index_overflow_fails_stop() -> Result<(), Box<dyn std::error::Error>> {
        let mut core = core()?;
        let index = LogIndex(u64::MAX - 1);
        let recovered = raft_types::RecoveredState {
            hard_state: HardState::default(),
            log: vec![],
            initial_configuration: core.state.log.effective_configuration().clone(),
            snapshot: Some(raft_types::RecoveredSnapshot {
                meta: raft_types::SnapshotMeta {
                    format_version: 1,
                    snapshot_id: "s".into(),
                    last_included_index: index,
                    last_included_term: Term(0),
                    committed_configuration: core.state.log.effective_configuration().clone(),
                    byte_len: 0,
                    sha256: String::new(),
                },
                state_machine: raft_types::StateMachineSnapshot {
                    last_applied: index,
                    ..Default::default()
                },
            }),
        };
        core.state = State::new(recovered, core.config.election_timer)?;
        let effects = core.step(RaftEvent::TimerFired {
            kind: TimerKind::Election,
            generation: TimerGeneration(1),
            logical_time: LogicalTime(10),
        });
        let id = effects
            .iter()
            .find_map(|effect| match effect {
                Effect::Persist { effect_id, .. } => Some(*effect_id),
                _ => None,
            })
            .ok_or("missing persist")?;
        let effects = core.step(RaftEvent::Persisted {
            effect_id: id,
            result: Ok(raft_types::StorageReceipt {
                effect_id: id,
                durable_log_end: index,
            }),
        });
        assert!(matches!(effects.as_slice(), [Effect::StopNode { .. }]));
        Ok(())
    }
}
