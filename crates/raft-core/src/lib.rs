//! Pure elections, log replication, commitment and committed-entry apply work.
//! Leaders propose client writes and transactions once their no-op is durable;
mod base64;
pub mod election;
pub mod log;
pub mod membership;
pub mod replication;
mod snapshot;
pub mod state;

pub use raft_types::{CoreStatus, Effect, RaftEvent};
pub use state::CoreConfig;

use log::LogError;
use raft_types::{
    AppendResponse, AppliedEntry, ApplyResult, ClientCommand, ClientError, ClientRequest,
    ClientResponse, ClientSuccess, EffectId, ErrorCode, HardState, InstallSnapshotResponse,
    LocalToken, LogIndex, LogPayload, LogView, LogViewEntry, LogicalTime, Millis, NodeId,
    Operation, Outcome, PersistBatch, ReadContext, RequestKey, Role, RpcId, RpcRequest,
    RpcResponse, Term, TimerGeneration, TimerKind, VoteResponse,
};
use replication::{AppendOutcome, Progress};
use state::{ClientWaiter, Continuation, Pending, ReadRound, ReadTarget, RpcKind, SentRpc, State};

/// Contract cap on estimated serialized entry bytes per `AppendEntries`.
const MAX_APPEND_BYTES: usize = 512 * 1024;
/// Bounds per-peer append correlations; heartbeats resume once replies or timeouts free a slot.
const MAX_APPENDS_IN_FLIGHT: usize = 4;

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

    /// A snapshot boundary and retained suffix at the core's current indexes.
    /// Call after `ServeRead` in the actor; the runtime trims the encoded page to its frame limit.
    #[must_use]
    pub fn log_view(&self, from_index: Option<LogIndex>, limit: Option<u64>) -> LogView {
        let start = from_index.unwrap_or(LogIndex(0));
        let mut retained = self
            .state
            .log
            .entries()
            .iter()
            .filter(|entry| entry.index >= start);
        let max = limit
            .and_then(|n| usize::try_from(n).ok())
            .unwrap_or(usize::MAX);
        let entries: Vec<_> = retained
            .by_ref()
            .take(max)
            .map(|entry| LogViewEntry {
                entry: entry.clone(),
                committed: entry.index <= self.state.commit_index,
            })
            .collect();
        let next_from = retained.next().map(|entry| entry.index);
        LogView {
            term: self.state.hard.current_term,
            leader_id: self.state.leader.clone(),
            commit_index: self.state.commit_index,
            last_applied: self.state.last_applied,
            snapshot_meta: self.state.snapshot_meta.clone(),
            entries,
            next_from,
        }
    }

    /// Execute effects in emission order on the ordered storage worker. Receipt
    /// delivery may be reordered; dependent actions wait for the acknowledged prefix.
    #[must_use]
    pub fn step(&mut self, event: RaftEvent) -> Vec<Effect> {
        if self.stopped {
            return Vec::new();
        }
        let result = self.handle(event).and_then(|mut effects| {
            if self.state.role == Role::Leader {
                effects.extend(self.advance_membership()?);
            } else {
                self.abandon_membership(&mut effects)?;
                let commit = self.state.commit_index;
                self.state.clients.retain(|index, waiter| {
                    if waiter.membership && *index <= commit {
                        return true;
                    }
                    effects.push(Effect::ReplyClient {
                        local_token: waiter.token,
                        response: ClientResponse::Error(ClientError {
                            code: ErrorCode::Unavailable,
                            message: "leadership changed before the request was applied".into(),
                            retryable: true,
                            outcome: Outcome::Unknown,
                        }),
                    });
                    false
                });
            }
            if self.state.read_rounds.values().any(|round| {
                self.state.role != Role::Leader
                    || round.term != self.state.hard.current_term
                    || round.configuration != *self.state.log.effective_configuration()
            }) {
                let hint = self.state.status().map_err(|e| e.to_string())?.leader_hint;
                let response = if self.state.role == Role::Leader {
                    ClientResponse::Error(ClientError {
                        code: ErrorCode::Unavailable,
                        message: "read authority changed during quorum confirmation".into(),
                        retryable: true,
                        outcome: Outcome::NotSubmitted,
                    })
                } else {
                    ClientResponse::NotLeader(hint)
                };
                for round in std::mem::take(&mut self.state.read_rounds).into_values() {
                    effects.push(Effect::ReplyClient {
                        local_token: round.token,
                        response: response.clone(),
                    });
                }
                for (local_token, _, _) in self.state.pending_reads.drain(..) {
                    effects.push(Effect::ReplyClient {
                        local_token,
                        response: response.clone(),
                    });
                }
            }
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
            RaftEvent::ClientReceived {
                local_token,
                key,
                request,
                deadline,
            } => self.client_received(local_token, key, request, deadline),
            RaftEvent::ClientExpired { local_token } => self.expire_client(local_token),
            RaftEvent::SnapshotPrepared {
                effect_id,
                metadata,
                result,
            } => self.snapshot_prepared(effect_id, metadata, result),
            RaftEvent::SnapshotInstalled {
                effect_id,
                metadata,
                result,
            } => self.snapshot_installed(effect_id, &metadata, result),
            RaftEvent::SnapshotChunkRead { effect_id, result } => {
                self.chunk_read(effect_id, result)
            }
            RaftEvent::Applied {
                through_index,
                results,
            } => self.applied(through_index, results),
        }
    }

    fn client_received(
        &mut self,
        local_token: LocalToken,
        key: RequestKey,
        request: ClientRequest,
        deadline: LogicalTime,
    ) -> Decisions {
        if self.state.role != Role::Leader {
            let hint = self.state.status().map_err(|e| e.to_string())?.leader_hint;
            return Ok(vec![Effect::ReplyClient {
                local_token,
                response: ClientResponse::NotLeader(hint),
            }]);
        }
        if let ClientRequest::ChangeMembership(change) = request {
            return Ok(self
                .receive_membership(local_token, key, change, deadline)
                .into_iter()
                .collect());
        }
        if (matches!(
            &request,
            ClientRequest::RequestLog { .. } | ClientRequest::ClusterStatus
        ) || matches!(&request, ClientRequest::Execute(command) if is_read(command)))
            && self.state.leader_ready
            && self.state.log.term_at(self.state.commit_index) == Ok(self.state.hard.current_term)
        {
            self.state.pending_reads.push_back((
                local_token,
                ReadTarget::Request(request),
                self.state.commit_index,
            ));
            return self.start_next_read();
        }
        let command = match request {
            ClientRequest::Execute(command) if self.state.leader_ready && !is_read(&command) => {
                command
            }
            _ => {
                return Ok(vec![Effect::ReplyClient {
                    local_token,
                    response: ClientResponse::Error(ClientError {
                        code: ErrorCode::Unavailable,
                        message: "leader authority for this request is unavailable".into(),
                        retryable: true,
                        outcome: Outcome::NotSubmitted,
                    }),
                }]);
            }
        };
        let payload = LogPayload::Client {
            key: key.clone(),
            command,
        };
        if self.queued_conflict(&key, None)
            || self.request_conflicts(&key, |existing| existing == &payload)
        {
            return Ok(vec![Effect::ReplyClient {
                local_token,
                response: ClientResponse::Error(ClientError {
                    code: ErrorCode::RequestConflict,
                    message: "request key was already used with a different payload".into(),
                    retryable: false,
                    outcome: Outcome::NotSubmitted,
                }),
            }]);
        }
        self.propose(local_token, payload)
    }

    fn propose(&mut self, local_token: LocalToken, payload: LogPayload) -> Decisions {
        let membership = matches!(&payload, LogPayload::ConfigChange { .. });
        let entry = raft_types::LogEntry {
            index: self.next_log_index()?,
            term: self.state.hard.current_term,
            payload,
        };
        self.state
            .log
            .append(std::slice::from_ref(&entry))
            .map_err(|e| e.to_string())?;
        self.state.clients.insert(
            entry.index,
            ClientWaiter {
                token: local_token,
                term: entry.term,
                membership,
            },
        );
        let mut effects = vec![self.persist(Continuation::None, None, vec![entry])?];
        for peer in self.replica_peers()? {
            effects.extend(self.replicate(&peer, false)?);
        }
        Ok(effects)
    }

    fn expire_client(&mut self, local_token: LocalToken) -> Decisions {
        self.expire_membership(local_token);
        self.state
            .clients
            .retain(|_, waiter| waiter.token != local_token);
        self.state
            .pending_reads
            .retain(|(token, _, _)| *token != local_token);
        let expired = self
            .state
            .read_rounds
            .iter()
            .find_map(|(context, round)| (round.token == local_token).then_some(*context));
        if let Some(context) = expired {
            self.state.read_rounds.remove(&context);
            return self.start_next_read();
        }
        Ok(vec![])
    }

    fn start_next_read(&mut self) -> Decisions {
        let mut effects = Vec::new();
        while self.state.read_rounds.is_empty() {
            let Some((token, target, read_index)) = self.state.pending_reads.pop_front() else {
                break;
            };
            let configuration = self.state.log.effective_configuration().clone();
            let context = ReadContext(self.id()?);
            let votes = [self.config.node_id.clone()].into();
            if membership::has_quorum(&configuration, &votes)
                && read_index <= self.state.last_applied
            {
                effects.push(read_response(token, read_index, target));
                continue;
            }
            self.state.read_rounds.insert(
                context,
                ReadRound {
                    token,
                    target,
                    read_index,
                    term: self.state.hard.current_term,
                    configuration: configuration.clone(),
                    votes,
                },
            );
            effects.extend(self.send_missing_read_probes()?);
        }
        Ok(effects)
    }

    fn send_missing_read_probes(&mut self) -> Decisions {
        let mut effects = Vec::new();
        let contexts: Vec<_> = self.state.read_rounds.keys().copied().collect();
        for context in contexts {
            let Some(round) = self.state.read_rounds.get(&context) else {
                continue;
            };
            let term = round.term;
            let configuration = round.configuration.clone();
            let votes = round.votes.clone();
            if self.state.role != Role::Leader
                || term != self.state.hard.current_term
                || configuration != *self.state.log.effective_configuration()
                || membership::has_quorum(&configuration, &votes)
            {
                continue;
            }
            let peers: Vec<_> =
                configuration
                    .voters
                    .keys()
                    .filter(|peer| {
                        **peer != self.config.node_id
                            && !votes.contains(*peer)
                            && !self.state.rpcs.values().any(|rpc| {
                                &rpc.peer == *peer && matches!(rpc.kind, RpcKind::Read(_))
                            })
                    })
                    .cloned()
                    .collect();
            for peer in peers {
                let message = RpcRequest::Append(raft_types::AppendRequest {
                    term,
                    leader_id: self.config.node_id.clone(),
                    prev_log_index: self.state.log.last_index(),
                    prev_log_term: self.state.log.last_term(),
                    entries: Vec::new(),
                    leader_commit: self.state.commit_index,
                    read_context: Some(context),
                });
                effects.push(self.send(peer, RpcKind::Read(context), message)?);
            }
        }
        Ok(effects)
    }

    fn read_completed(
        &mut self,
        context: ReadContext,
        peer: &NodeId,
        result: &Result<RpcResponse, raft_types::TransportError>,
    ) -> Decisions {
        let Some(round) = self.state.read_rounds.get_mut(&context) else {
            return Ok(vec![]);
        };
        if self.state.role != Role::Leader
            || round.term != self.state.hard.current_term
            || round.configuration != *self.state.log.effective_configuration()
        {
            return Ok(vec![]);
        }
        if !matches!(result, Ok(RpcResponse::Append(response))
            if response.term == round.term && response.read_context == Some(context))
        {
            return Ok(vec![]);
        }
        if !round.configuration.voters.contains_key(peer) {
            return Ok(vec![]);
        }
        round.votes.insert(peer.clone());
        self.serve_applied_reads()
    }

    fn serve_applied_reads(&mut self) -> Decisions {
        let ready = self.state.read_rounds.iter().find_map(|(context, round)| {
            (self.state.role == Role::Leader
                && round.term == self.state.hard.current_term
                && round.configuration == *self.state.log.effective_configuration()
                && membership::has_quorum(&round.configuration, &round.votes)
                && round.read_index <= self.state.last_applied)
                .then_some(*context)
        });
        let Some(context) = ready else {
            return Ok(vec![]);
        };
        let round = self
            .state
            .read_rounds
            .remove(&context)
            .ok_or("missing ready read round")?;
        let mut effects = vec![read_response(round.token, round.read_index, round.target)];
        effects.extend(self.start_next_read()?);
        Ok(effects)
    }

    fn applied(&mut self, through: LogIndex, results: Vec<AppliedEntry>) -> Decisions {
        let expected_end = self.state.apply_batches.front().copied();
        let mut expected_index = self.state.last_applied.0.checked_add(1);
        let contiguous = results.iter().all(|result| {
            let Some(index) = expected_index else {
                return false;
            };
            if result.index.0 != index {
                return false;
            }
            expected_index = index.checked_add(1);
            true
        });
        if !contiguous
            || results.last().map(|r| r.index) != Some(through)
            || expected_end != Some(through)
        {
            return Err("applied results do not match the requested committed entries".into());
        }
        self.state.apply_batches.pop_front();
        self.state.last_applied = through;
        let mut effects = self.serve_applied_reads()?;
        for AppliedEntry { index, result } in results {
            let Some(waiter) = self.state.clients.remove(&index) else {
                continue;
            };
            let ours = self.state.log.term_at(index).map_err(|e| e.to_string())? == waiter.term;
            let response = match result {
                ApplyResult::Client(result) if ours => {
                    ClientResponse::Success(ClientSuccess::Execution(result))
                }
                ApplyResult::Configuration(config) if ours && waiter.membership => {
                    ClientResponse::Success(ClientSuccess::Configuration(config))
                }
                // Another leader's entry won this index; the proposal may sit elsewhere.
                _ => ClientResponse::Error(ClientError {
                    code: ErrorCode::Unavailable,
                    message: "leadership changed before the request committed".into(),
                    retryable: true,
                    outcome: Outcome::Unknown,
                }),
            };
            effects.push(Effect::ReplyClient {
                local_token: waiter.token,
                response,
            });
        }
        effects.extend(self.maybe_snapshot()?);
        Ok(effects)
    }

    fn next_log_index(&self) -> Result<LogIndex, String> {
        // Log::append also computes the following index; reserve that sentinel.
        self.state
            .log
            .last_index()
            .0
            .checked_add(1)
            .filter(|n| *n < u64::MAX)
            .map(LogIndex)
            .ok_or_else(|| "log index overflow".into())
    }

    /// Raise the commit index and hand every newly committed entry to apply, once.
    fn commit_to(&mut self, index: LogIndex) -> Decisions {
        if index <= self.state.commit_index {
            return Ok(vec![]);
        }
        let prior = self.state.commit_index;
        self.state.commit_index = index;
        let entries: Vec<_> = self
            .state
            .log
            .entries_from(LogIndex(self.state.apply_requested.0 + 1))
            .map_err(|e| e.to_string())?
            .iter()
            .take_while(|e| e.index <= index)
            .cloned()
            .collect();
        let Some(last) = entries.last() else {
            return Ok(vec![]);
        };
        self.state.apply_requested = last.index;
        self.state.apply_batches.push_back(last.index);
        let mut effects = vec![Effect::ApplyCommitted { entries }];
        self.membership_committed(prior, &mut effects)?;
        Ok(effects)
    }

    fn leader_commit(&mut self) -> Decisions {
        let mut matches: std::collections::BTreeMap<NodeId, LogIndex> = self
            .state
            .progress
            .iter()
            .map(|(id, p)| (id.clone(), p.match_index.min(self.state.durable_end)))
            .collect();
        // The leader counts only its durable replica.
        matches.insert(self.config.node_id.clone(), self.state.durable_end);
        let commit = replication::advance_commit(
            &self.state.log,
            self.state.log.effective_configuration(),
            self.state.hard.current_term,
            self.state.commit_index,
            &matches,
        );
        self.commit_to(commit)
    }

    /// `force` sends even with replies outstanding (heartbeats); otherwise only
    /// an idle peer with entries to receive gets a new request.
    fn replicate(&mut self, peer: &NodeId, force: bool) -> Decisions {
        if self.state.role != Role::Leader || self.peer_address(peer).is_none() {
            return Ok(vec![]);
        }
        let last = self.state.log.last_index();
        let progress = self
            .state
            .progress
            .entry(peer.clone())
            .or_insert_with(|| Progress::new(last));
        let in_flight = progress.in_flight();
        if in_flight >= MAX_APPENDS_IN_FLIGHT
            || (!force && (in_flight > 0 || progress.next_index > last))
        {
            return Ok(vec![]);
        }
        let batch =
            match replication::next_batch(&self.state.log, progress.next_index, MAX_APPEND_BYTES) {
                Ok(batch) => batch,
                Err(LogError::Compacted(_)) => return self.send_snapshot(peer),
                Err(error) => return Err(error.to_string()),
            };
        let message = RpcRequest::Append(raft_types::AppendRequest {
            term: self.state.hard.current_term,
            leader_id: self.config.node_id.clone(),
            prev_log_index: batch.prev_log_index,
            prev_log_term: batch.prev_log_term,
            entries: batch.entries,
            leader_commit: self.state.commit_index,
            read_context: None,
        });
        let effect = self.send(peer.clone(), RpcKind::Append, message)?;
        if let Effect::SendRpc {
            rpc_id,
            message: RpcRequest::Append(request),
            ..
        } = &effect
            && let Some(progress) = self.state.progress.get_mut(peer)
        {
            progress.record_sent(*rpc_id, request);
        }
        Ok(vec![effect])
    }

    fn append_completed(
        &mut self,
        rpc_id: RpcId,
        peer: &NodeId,
        result: &Result<RpcResponse, raft_types::TransportError>,
    ) -> Decisions {
        let term = self.state.hard.current_term;
        let Some(progress) = self.state.progress.get_mut(peer) else {
            return Ok(vec![]);
        };
        let Ok(RpcResponse::Append(response)) = result else {
            // Transport failure: the next heartbeat retries.
            progress.record_failed(rpc_id);
            return Ok(vec![]);
        };
        let outcome = progress.record_response(rpc_id, response, term, &self.state.log);
        let mut effects = match outcome {
            AppendOutcome::Matched { advanced: true } => self.leader_commit()?,
            _ => vec![],
        };
        if outcome != AppendOutcome::Stale {
            effects.extend(self.replicate(peer, false)?);
        }
        Ok(effects)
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

    /// Callers apply the write to the in-memory log first; `end` is its new last index.
    fn persist(
        &mut self,
        action: Continuation,
        truncate_from: Option<LogIndex>,
        entries: Vec<raft_types::LogEntry>,
    ) -> Result<Effect, String> {
        if matches!(
            self.state.snapshot_job,
            Some(state::SnapshotJob::Install { .. })
        ) {
            // The runtime delivers SnapshotInstalled before any other event.
            return Err("log write requested while a snapshot install is pending".into());
        }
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
                truncate_from,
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
        // Wait out a slow self-vote fsync: a new term would discard it and never request votes.
        if self.state.role == Role::Candidate
            && self.state.pending.values().any(|pending| {
                matches!(pending.action, Continuation::Campaign)
                    && pending.term == self.state.hard.current_term
                    && pending.epoch == self.state.epoch
            })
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
        Ok(vec![
            self.persist(Continuation::Campaign, None, vec![])?,
            timer,
        ])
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
                Continuation::Reply {
                    rpc_id,
                    response,
                    commit,
                } => {
                    effects.push(Effect::ReplyRpc { rpc_id, response });
                    effects.extend(self.commit_to(commit)?);
                }
                Continuation::LeaderNoop if self.state.role == Role::Leader => {
                    self.state.leader_ready = true;
                    effects.extend(self.heartbeat()?);
                }
                _ => {}
            }
        }
        if self.state.role == Role::Leader {
            effects.extend(self.leader_commit()?);
        }
        Ok(effects)
    }

    fn send(
        &mut self,
        peer: raft_types::NodeId,
        kind: RpcKind,
        message: RpcRequest,
    ) -> Result<Effect, String> {
        // One outstanding vote per peer; appends are bounded by MAX_APPENDS_IN_FLIGHT.
        if kind == RpcKind::Vote {
            self.state
                .rpcs
                .retain(|_, r| r.peer != peer || r.kind != kind);
        }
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
        let index = self.next_log_index()?;
        // Start each peer just before the no-op so the first append carries it.
        let last = self.state.log.last_index();
        self.state.progress = self
            .peers()
            .into_iter()
            .map(|peer| (peer, Progress::new(last)))
            .collect();
        self.state.transfers.clear();
        self.state.chunk_reads.clear();
        let entry = raft_types::LogEntry {
            index,
            term: self.state.hard.current_term,
            payload: raft_types::LogPayload::Noop,
        };
        self.state
            .log
            .append(std::slice::from_ref(&entry))
            .map_err(|e| e.to_string())?;
        Ok(vec![self.persist(
            Continuation::LeaderNoop,
            None,
            vec![entry],
        )?])
    }

    fn heartbeat(&mut self) -> Decisions {
        let mut effects = self.send_missing_read_probes()?;
        for peer in self.replica_peers()? {
            effects.extend(self.replicate(&peer, true)?);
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

    fn reply(
        &mut self,
        rpc_id: RpcId,
        response: RpcResponse,
        changed: bool,
        commit: LogIndex,
    ) -> Decisions {
        if changed || !self.state.pending.is_empty() {
            Ok(vec![self.persist(
                Continuation::Reply {
                    rpc_id,
                    response,
                    commit,
                },
                None,
                vec![],
            )?])
        } else {
            let mut effects = vec![Effect::ReplyRpc { rpc_id, response }];
            effects.extend(self.commit_to(commit)?);
            Ok(effects)
        }
    }

    fn rpc_received(
        &mut self,
        rpc_id: RpcId,
        from: &raft_types::NodeId,
        message: RpcRequest,
    ) -> Decisions {
        match message {
            RpcRequest::Vote(request) => self.vote_received(rpc_id, from, request),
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
                    self.state.leader = Some(req.leader_id.clone());
                    effects.push(self.reset_timer()?);
                    effects.extend(self.append_accepted(rpc_id, &req, changed)?);
                    return Ok(effects);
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
                    self.state.commit_index,
                )?);
                Ok(effects)
            }
            RpcRequest::Snapshot(req) => {
                let changed = self.observe_term(req.term)?;
                if req.term != self.state.hard.current_term || from != &req.leader_id {
                    return self.reply(
                        rpc_id,
                        RpcResponse::Snapshot(InstallSnapshotResponse {
                            term: self.state.hard.current_term,
                            accepted: false,
                            next_offset: 0,
                            installed: false,
                        }),
                        changed,
                        self.state.commit_index,
                    );
                }
                if self.state.role != Role::Follower {
                    self.advance_epoch()?;
                }
                self.state.role = Role::Follower;
                self.state.leader = Some(req.leader_id.clone());
                let mut effects = vec![self.reset_timer()?];
                effects.extend(self.snapshot_chunk(rpc_id, *req, changed)?);
                Ok(effects)
            }
        }
    }

    fn vote_received(
        &mut self,
        rpc_id: RpcId,
        from: &NodeId,
        req: raft_types::VoteRequest,
    ) -> Decisions {
        // A stale removed server must not disrupt voters that know the new membership.
        let config = self.state.log.effective_configuration();
        if config.index.0 != 0 && !config.voters.contains_key(&req.candidate_id) {
            return self.reply(
                rpc_id,
                RpcResponse::Vote(VoteResponse {
                    term: self.state.hard.current_term,
                    vote_granted: false,
                }),
                false,
                self.state.commit_index,
            );
        }
        let mut changed = self.observe_term(req.term)?;
        let voters = &self.state.log.effective_configuration().voters;
        let grant = req.term == self.state.hard.current_term
            && req.last_log_term <= req.term
            && (req.last_log_index.0 == 0) == (req.last_log_term.0 == 0)
            && from == &req.candidate_id
            && voters.contains_key(&req.candidate_id)
            && voters.contains_key(&self.config.node_id)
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
            self.state.commit_index,
        )?);
        Ok(effects)
    }

    /// `AppendEntries` from the current leader of the current term.
    fn append_accepted(
        &mut self,
        rpc_id: RpcId,
        req: &raft_types::AppendRequest,
        changed: bool,
    ) -> Decisions {
        let mut effects = vec![];
        let accepted = replication::follower_append(
            &self.state.log,
            self.state.commit_index,
            self.state.hard.current_term,
            req,
        )
        .map_err(|e| e.to_string())?;
        let response = RpcResponse::Append(accepted.response);
        if let Some(write) = accepted.write {
            write
                .apply_to(&mut self.state.log)
                .map_err(|e| e.to_string())?;
            // The reply waits for this write to become durable.
            effects.push(self.persist(
                Continuation::Reply {
                    rpc_id,
                    response,
                    commit: accepted.commit_to,
                },
                write.truncate_from,
                write.entries,
            )?);
        } else {
            effects.extend(self.reply(rpc_id, response, changed, accepted.commit_to)?);
        }
        Ok(effects)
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
            Ok(RpcResponse::Append(r))
                if matches!(rpc.kind, RpcKind::Append | RpcKind::Read(_)) =>
            {
                Some(r.term)
            }
            Ok(RpcResponse::Snapshot(r)) if rpc.kind == RpcKind::Snapshot => Some(r.term),
            Err(_) => None,
            _ => return Ok(vec![]),
        };
        let kind = rpc.kind;
        self.state.rpcs.remove(&rpc_id);
        if response_term.is_some_and(|term| term > self.state.hard.current_term) {
            self.observe_term(response_term.ok_or("missing response term")?)?;
            return Ok(vec![self.persist(Continuation::None, None, vec![])?]);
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
        if kind == RpcKind::Append
            && self.state.role == Role::Leader
            && sent == self.state.hard.current_term
            && generation == self.state.epoch
        {
            return self.append_completed(rpc_id, peer, result);
        }
        if kind == RpcKind::Snapshot
            && self.state.role == Role::Leader
            && sent == self.state.hard.current_term
            && generation == self.state.epoch
        {
            return self.snapshot_completed(peer, result);
        }
        if let RpcKind::Read(context) = kind
            && self.state.role == Role::Leader
            && sent == self.state.hard.current_term
            && generation == self.state.epoch
        {
            return self.read_completed(context, peer, result);
        }
        Ok(vec![])
    }
}

fn read_response(token: LocalToken, read_index: LogIndex, target: ReadTarget) -> Effect {
    match target {
        ReadTarget::Request(request) => Effect::ServeRead {
            local_token: token,
            read_index,
            request,
        },
        ReadTarget::Configuration(config) => Effect::ReplyClient {
            local_token: token,
            response: ClientResponse::Success(ClientSuccess::Configuration(config)),
        },
    }
}

/// Standalone reads go through read authority, not the log.
fn is_read(command: &ClientCommand) -> bool {
    matches!(
        command,
        ClientCommand::Single(
            Operation::Ping {} | Operation::Get { .. } | Operation::Strlen { .. }
        )
    )
}

fn snapshot_completion(
    result: Result<raft_types::SnapshotReceipt, raft_types::StorageError>,
) -> Decisions {
    // Untracked completions cannot move any boundary.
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
                snapshot_trigger_entries: u64::MAX,
                max_pending_membership: 64,
                max_membership_bytes: 262_144,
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

#[cfg(test)]
mod read_authority_tests {
    use super::*;

    #[test]
    #[expect(clippy::too_many_lines)]
    fn effective_configuration_change_cancels_a_quorum_ready_read() -> Result<(), String> {
        let node = |id: &str| NodeId::try_from(id.to_owned()).map_err(|error| error.to_string());
        let mut configuration = raft_types::Configuration {
            index: LogIndex(0),
            voters: ["n1", "n2", "n3"]
                .into_iter()
                .map(|id| Ok((node(id)?, format!("{id}:1"))))
                .collect::<Result<_, String>>()?,
        };
        let mut core = RaftCore::new(
            raft_types::RecoveredState {
                hard_state: HardState::default(),
                snapshot: None,
                log: vec![],
                initial_configuration: configuration.clone(),
            },
            CoreConfig {
                node_id: node("n1")?,
                election_timer: election::ElectionTimer {
                    generation: TimerGeneration(1),
                    deadline: LogicalTime(10),
                },
                snapshot_trigger_entries: u64::MAX,
                max_pending_membership: 64,
                max_membership_bytes: 262_144,
            },
        )
        .map_err(|error| error.to_string())?;
        let leader = node("n1")?;
        core.state.hard.current_term = Term(1);
        core.state.role = Role::Leader;
        core.state.leader = Some(leader);
        core.state.leader_ready = true;
        core.state
            .log
            .append(&[raft_types::LogEntry {
                index: LogIndex(1),
                term: Term(1),
                payload: raft_types::LogPayload::Noop,
            }])
            .map_err(|error| error.to_string())?;
        core.state.commit_index = LogIndex(1);
        core.state.durable_end = LogIndex(1);
        core.state.apply_requested = LogIndex(1);

        let read = core.step(RaftEvent::ClientReceived {
            local_token: LocalToken(70),
            key: RequestKey {
                client_id: "reader".into(),
                request_id: "70".into(),
            },
            request: ClientRequest::ClusterStatus,
            deadline: LogicalTime(10_000),
        });
        let (rpc_id, generation, context) = read
            .iter()
            .find_map(|effect| match effect {
                Effect::SendRpc {
                    rpc_id,
                    generation,
                    peer,
                    message: RpcRequest::Append(append),
                    ..
                } if peer.as_ref() == "n2" => Some((*rpc_id, *generation, append.read_context?)),
                _ => None,
            })
            .ok_or("missing read probe")?;
        let pending_apply = core.step(RaftEvent::RpcCompleted {
            rpc_id,
            peer: node("n2")?,
            sent_term: Term(1),
            generation,
            result: Ok(RpcResponse::Append(AppendResponse {
                term: Term(1),
                success: true,
                match_index: LogIndex(0),
                conflict_index: None,
                conflict_term: None,
                read_context: Some(context),
            })),
        });
        assert!(
            !pending_apply
                .iter()
                .any(|effect| matches!(effect, Effect::ServeRead { .. }))
        );

        configuration.index = LogIndex(2);
        configuration.voters.insert(node("n4")?, "n4:1".into());
        core.state
            .log
            .append(&[raft_types::LogEntry {
                index: LogIndex(2),
                term: Term(1),
                payload: raft_types::LogPayload::ConfigChange {
                    key: RequestKey {
                        client_id: "admin".into(),
                        request_id: "1".into(),
                    },
                    change: raft_types::ConfigurationChange::Add {
                        member: raft_types::Member {
                            node_id: node("n4")?,
                            address: "n4:1".into(),
                        },
                    },
                    resulting_configuration: configuration,
                },
            }])
            .map_err(|error| error.to_string())?;
        let cancelled = core.step(RaftEvent::ClientExpired {
            local_token: LocalToken(999),
        });
        assert!(cancelled.iter().any(|effect| matches!(effect,
            Effect::ReplyClient {
                local_token: LocalToken(70),
                response: ClientResponse::Error(error),
            } if error.outcome == Outcome::NotSubmitted)));
        assert!(
            !cancelled
                .iter()
                .any(|effect| matches!(effect, Effect::ServeRead { .. }))
        );
        Ok(())
    }
}
