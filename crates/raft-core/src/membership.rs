use std::collections::BTreeSet;

use raft_types::{
    ClientError, ClientResponse, Configuration, ConfigurationChange, Effect, ErrorCode, LocalToken,
    LogEntry, LogIndex, LogPayload, LogicalTime, Member, NodeId, Outcome, RequestKey, Role,
    StructuredEvent, canonical_peer_address,
};

use crate::{
    Decisions, RaftCore,
    state::{ReadTarget, RpcKind},
};

#[derive(Debug)]
pub(crate) struct MembershipRequest {
    token: LocalToken,
    key: RequestKey,
    change: ConfigurationChange,
    deadline: LogicalTime,
}

#[derive(Debug)]
pub(crate) struct Learner {
    pub member: Member,
    target: LogIndex,
}

#[must_use]
pub fn has_quorum(configuration: &Configuration, acknowledgments: &BTreeSet<NodeId>) -> bool {
    let eligible = configuration
        .voters
        .keys()
        .filter(|node| acknowledgments.contains(*node))
        .count();
    eligible > configuration.voters.len() / 2
}

#[must_use]
pub fn effective_configuration<'a>(
    boundary_configuration: &'a Configuration,
    retained_suffix: &'a [LogEntry],
) -> &'a Configuration {
    retained_suffix
        .iter()
        .rev()
        .find_map(|entry| match &entry.payload {
            LogPayload::ConfigChange {
                resulting_configuration,
                ..
            } => Some(resulting_configuration),
            LogPayload::Noop | LogPayload::Client { .. } => None,
        })
        .unwrap_or(boundary_configuration)
}

impl RaftCore {
    /// Endpoint for a voter, staged learner or voter whose removal is not yet committed.
    #[must_use]
    pub fn peer_address(&self, peer: &NodeId) -> Option<&str> {
        self.state
            .log
            .effective_configuration()
            .voters
            .get(peer)
            .or_else(|| {
                self.state
                    .learner
                    .as_ref()
                    .filter(|learner| &learner.member.node_id == peer)
                    .map(|learner| &learner.member.address)
            })
            .or_else(|| {
                let log = &self.state.log;
                (log.effective_configuration().index > self.state.commit_index)
                    .then(|| log.configuration_at(self.state.commit_index).ok())
                    .flatten()?
                    .voters
                    .get(peer)
            })
            .map(String::as_str)
    }

    pub(crate) fn replica_peers(&self) -> Result<Vec<NodeId>, String> {
        let mut peers = self.peers();
        let effective = self.state.log.effective_configuration();
        if effective.index > self.state.commit_index {
            let committed = self
                .state
                .log
                .configuration_at(self.state.commit_index)
                .map_err(|error| error.to_string())?;
            peers.extend(
                committed
                    .voters
                    .keys()
                    .filter(|peer| {
                        **peer != self.config.node_id && !effective.voters.contains_key(*peer)
                    })
                    .cloned(),
            );
        }
        if let Some(learner) = &self.state.learner {
            peers.push(learner.member.node_id.clone());
        }
        Ok(peers)
    }

    pub(crate) fn request_conflicts(
        &self,
        key: &RequestKey,
        matches: impl Fn(&LogPayload) -> bool,
    ) -> bool {
        self.state
            .snapshot_requests
            .get(key)
            .is_some_and(|existing| !matches(existing))
            || self
                .state
                .log
                .entries()
                .iter()
                .any(|entry| match &entry.payload {
                    LogPayload::Client { key: existing, .. }
                    | LogPayload::ConfigChange { key: existing, .. } => {
                        existing == key && !matches(&entry.payload)
                    }
                    LogPayload::Noop => false,
                })
    }

    pub(crate) fn queued_conflict(
        &self,
        key: &RequestKey,
        change: Option<&ConfigurationChange>,
    ) -> bool {
        self.state
            .membership_queue
            .iter()
            .any(|request| &request.key == key && change != Some(&request.change))
    }

    pub(crate) fn receive_membership(
        &mut self,
        token: LocalToken,
        key: RequestKey,
        mut change: ConfigurationChange,
        deadline: LogicalTime,
    ) -> Option<Effect> {
        if let ConfigurationChange::Add { member } = &mut change {
            match canonical_peer_address(&member.address) {
                Ok(address) => member.address = address,
                Err(message) => {
                    return Some(denied(token, ErrorCode::InvalidRequest, message, false));
                }
            }
        }
        if self.queued_conflict(&key, Some(&change))
            || self.request_conflicts(&key, |payload| {
                matches!(payload, LogPayload::ConfigChange { change: old, .. } if old == &change)
            })
        {
            return Some(denied(token, ErrorCode::RequestConflict, "request key was already used with a different payload", false));
        }
        if self.state.membership_queue.len() >= self.config.max_pending_membership {
            return Some(denied(
                token,
                ErrorCode::Busy,
                "membership queue is full",
                true,
            ));
        }
        self.state.membership_queue.push_back(MembershipRequest {
            token,
            key,
            change,
            deadline,
        });
        None
    }

    fn applied_configuration(&self, key: &RequestKey) -> Option<&Configuration> {
        let payload = self.state.snapshot_requests.get(key).or_else(|| {
            self.state.log.entries().iter()
                .take_while(|entry| entry.index <= self.state.last_applied)
                .map(|entry| &entry.payload)
                .find(|payload| matches!(payload, LogPayload::ConfigChange { key: entry, .. } if entry == key))
        })?;
        match payload {
            LogPayload::ConfigChange {
                resulting_configuration,
                ..
            } => Some(resulting_configuration),
            _ => None,
        }
    }

    pub(crate) fn advance_membership(&mut self) -> Decisions {
        let mut effects = Vec::new();
        while let Some(request) = self.state.membership_queue.front() {
            if request.deadline <= self.state.logical_time {
                effects.push(denied(
                    request.token,
                    ErrorCode::Timeout,
                    "membership request expired before proposal",
                    true,
                ));
                self.state.membership_queue.pop_front();
                self.cancel_learner();
                continue;
            }
            if !self.state.leader_ready
                || self.state.log.term_at(self.state.commit_index)
                    != Ok(self.state.hard.current_term)
            {
                break;
            }
            if self.state.learner.is_none()
                && let Some(configuration) = self.applied_configuration(&request.key).cloned()
            {
                self.state.pending_reads.push_back((
                    request.token,
                    ReadTarget::Configuration(configuration),
                    self.state.commit_index,
                ));
                self.state.membership_queue.pop_front();
                effects.extend(self.start_next_read()?);
                continue;
            }
            let effective = self.state.log.effective_configuration();
            if effective.index > self.state.last_applied {
                // The outstanding transition is reconstructed from the retained log.
                break;
            }
            if let Some(learner) = &self.state.learner {
                if self
                    .state
                    .progress
                    .get(&learner.member.node_id)
                    .is_none_or(|progress| progress.match_index < learner.target)
                {
                    break;
                }
            } else {
                if let Err(message) = validate_change(effective, &request.change) {
                    effects.push(denied(
                        request.token,
                        ErrorCode::InvalidRequest,
                        message,
                        false,
                    ));
                    self.state.membership_queue.pop_front();
                    continue;
                }
                if let ConfigurationChange::Add { member } = &request.change {
                    self.state.learner = Some(Learner {
                        member: member.clone(),
                        target: self.state.log.last_index(),
                    });
                    let peer = member.node_id.clone();
                    effects.push(self.membership_event("membership_staged")?);
                    effects.extend(self.replicate(&peer, true)?);
                    break;
                }
            }
            let request = self
                .state
                .membership_queue
                .pop_front()
                .ok_or("missing membership request")?;
            let resulting_configuration =
                change_configuration(effective, &request.change, self.next_log_index()?);
            let payload = LogPayload::ConfigChange {
                key: request.key,
                change: request.change,
                resulting_configuration,
            };
            if serde_json::to_writer(ByteBudget(self.config.max_membership_bytes), &payload)
                .is_err()
            {
                self.cancel_learner();
                effects.push(denied(
                    request.token,
                    ErrorCode::FrameTooLarge,
                    "configuration entry exceeds the wire budget",
                    false,
                ));
                continue;
            }
            self.state.learner = None;
            effects.extend(self.propose(request.token, payload)?);
            effects.push(self.membership_event("membership_proposed")?);
            break;
        }
        Ok(effects)
    }

    fn forget_peer(&mut self, peer: &NodeId) {
        self.state.progress.remove(peer);
        self.state.transfers.remove(peer);
        self.state.chunk_reads.retain(|_, target| target != peer);
        self.state
            .rpcs
            .retain(|_, rpc| &rpc.peer != peer || matches!(rpc.kind, RpcKind::Read(_)));
    }

    fn cancel_learner(&mut self) {
        if let Some(learner) = self.state.learner.take() {
            self.forget_peer(&learner.member.node_id);
        }
    }

    pub(crate) fn expire_membership(&mut self, token: LocalToken) {
        if self
            .state
            .membership_queue
            .front()
            .is_some_and(|request| request.token == token)
        {
            self.cancel_learner();
        }
        self.state
            .membership_queue
            .retain(|request| request.token != token);
    }

    pub(crate) fn abandon_membership(&mut self, effects: &mut Vec<Effect>) -> Result<(), String> {
        self.cancel_learner();
        if !self.state.membership_queue.is_empty() {
            let hint = self
                .state
                .status()
                .map_err(|error| error.to_string())?
                .leader_hint;
            effects.extend(self.state.membership_queue.drain(..).map(|request| {
                Effect::ReplyClient {
                    local_token: request.token,
                    response: ClientResponse::NotLeader(hint.clone()),
                }
            }));
        }
        Ok(())
    }

    pub(crate) fn membership_committed(
        &mut self,
        prior: LogIndex,
        effects: &mut Vec<Effect>,
    ) -> Result<(), String> {
        let log = &self.state.log;
        let effective = log.effective_configuration();
        if effective.index <= prior || effective.index > self.state.commit_index {
            return Ok(());
        }
        effects.push(self.membership_event("membership_committed")?);
        if self.state.role != Role::Leader {
            return Ok(());
        }
        if effective.voters.contains_key(&self.config.node_id) {
            let previous = log
                .configuration_at(prior)
                .map_err(|error| error.to_string())?;
            if let Some(peer) = previous
                .voters
                .keys()
                .find(|peer| !effective.voters.contains_key(*peer))
                .cloned()
            {
                self.forget_peer(&peer);
            }
        } else {
            self.advance_epoch()?;
            self.state.role = Role::Follower;
            self.state.leader = None;
        }
        Ok(())
    }

    fn membership_event(&self, name: &str) -> Result<Effect, String> {
        Ok(Effect::EmitEvent {
            structured_fields: StructuredEvent {
                event: name.into(),
                node_id: self.config.node_id.clone(),
                status: self.status().map_err(|error| error.to_string())?,
            },
        })
    }
}

fn change_configuration(
    current: &Configuration,
    change: &ConfigurationChange,
    index: LogIndex,
) -> Configuration {
    let mut next = current.clone();
    next.index = index;
    match change {
        ConfigurationChange::Add { member } => {
            next.voters
                .insert(member.node_id.clone(), member.address.clone());
        }
        ConfigurationChange::Remove { node_id } => {
            next.voters.remove(node_id);
        }
    }
    next
}

fn validate_change(
    config: &Configuration,
    change: &ConfigurationChange,
) -> Result<(), &'static str> {
    match change {
        ConfigurationChange::Add { member } => {
            if config.voters.contains_key(&member.node_id) {
                return Err("node is already a voter");
            }
            if config.voters.values().any(|address| {
                canonical_peer_address(address).is_ok_and(|address| address == member.address)
            }) {
                return Err("peer address is already in use");
            }
        }
        ConfigurationChange::Remove { node_id } => {
            if !config.voters.contains_key(node_id) {
                return Err("node is not a voter");
            }
            if config.voters.len() == 1 {
                return Err("cannot remove the last voter");
            }
        }
    }
    Ok(())
}

fn denied(token: LocalToken, code: ErrorCode, message: &str, retryable: bool) -> Effect {
    Effect::ReplyClient {
        local_token: token,
        response: ClientResponse::Error(ClientError {
            code,
            message: message.into(),
            retryable,
            outcome: Outcome::NotSubmitted,
        }),
    }
}

struct ByteBudget(usize);

impl std::io::Write for ByteBudget {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        let written = bytes.len().min(self.0);
        self.0 -= written;
        Ok(written)
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}
