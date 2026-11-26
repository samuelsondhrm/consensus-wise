use kv_state_machine::{KvStateMachine, StateMachine};
use raft_storage::{MemoryStorage, SnapshotChunk, Storage, snapshot_meta};
use raft_types::{
    AppliedEntry, ClientCommand, ClientRequest, ClientResponse, ClientResult, ClientSuccess,
    Effect, EffectId, LocalToken, LogEntry, LogPayload, LogicalTime, Millis, NodeId, PersistBatch,
    RaftEvent, Role, RpcId, RpcRequest, RpcResponse, Term, TimerGeneration, TimerKind,
    TransportError, VoteResponse,
};
use std::collections::{BTreeMap, BTreeSet};

use crate::engine::{Delivery, Simulator};
use crate::support::{core, core_for, core_with, node, recovered};

/// Small enough that every snapshot in these tests spans several chunks.
pub(crate) const SNAPSHOT_CHUNK_BYTES: usize = 256;

pub(crate) type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

#[derive(Debug)]
struct ReturnRoute {
    caller: NodeId,
    rpc_id: RpcId,
    term: Term,
    generation: TimerGeneration,
}

/// Routes actual core RPCs; only transport loss, timeouts and ACK delays are scripted.
#[derive(Debug)]
pub(crate) struct ElectionCluster {
    pub(crate) sim: Simulator,
    storage: BTreeMap<NodeId, MemoryStorage>,
    kv: BTreeMap<NodeId, KvStateMachine>,
    returns: BTreeMap<(NodeId, RpcId), ReturnRoute>,
    pending: BTreeMap<(NodeId, EffectId), PersistBatch>,
    acknowledged_votes: BTreeSet<(NodeId, Term, NodeId)>,
    acknowledged_noops: BTreeSet<(NodeId, Term)>,
    delivered_votes: BTreeSet<(NodeId, Term, NodeId)>,
    pub(crate) leaders: BTreeMap<Term, NodeId>,
    next_wire_id: u64,
    split: bool,
    response_delays: BTreeMap<(NodeId, NodeId), u64>,
    /// Entries each live state machine applied, in order; reset on restart.
    pub(crate) applied: BTreeMap<NodeId, Vec<LogEntry>>,
    pub(crate) replies: Vec<(NodeId, LocalToken, ClientResponse)>,
    pub(crate) isolated: BTreeSet<NodeId>,
    snapshot_trigger_entries: u64,
    /// Applied entries captured by each published snapshot ID.
    snapshots: BTreeMap<String, Vec<LogEntry>>,
    /// Drop the first accepted partial snapshot reply whose `next_offset` exceeds this.
    pub(crate) drop_snapshot_reply_after: Option<u64>,
}

impl ElectionCluster {
    pub(crate) fn new(split: bool) -> TestResult<Self> {
        Self::build(split, u64::MAX)
    }

    pub(crate) fn with_snapshots(snapshot_trigger_entries: u64) -> TestResult<Self> {
        Self::build(false, snapshot_trigger_entries)
    }

    fn build(split: bool, snapshot_trigger_entries: u64) -> TestResult<Self> {
        let mut cluster = Self {
            sim: Simulator::default(),
            storage: BTreeMap::new(),
            kv: BTreeMap::new(),
            returns: BTreeMap::new(),
            pending: BTreeMap::new(),
            acknowledged_votes: BTreeSet::new(),
            acknowledged_noops: BTreeSet::new(),
            delivered_votes: BTreeSet::new(),
            leaders: BTreeMap::new(),
            next_wire_id: 1,
            split,
            response_delays: BTreeMap::new(),
            applied: BTreeMap::new(),
            replies: Vec::new(),
            isolated: BTreeSet::new(),
            snapshot_trigger_entries,
            snapshots: BTreeMap::new(),
            drop_snapshot_reply_after: None,
        };
        for (id, deadline) in [
            ("n1", 900),
            ("n2", if split { 900 } else { 1100 }),
            ("n3", 1300),
            ("n4", 1500),
        ] {
            cluster.add_node(id, deadline)?;
        }
        Ok(cluster)
    }

    pub(crate) fn add_node(&mut self, id: &str, deadline: u64) -> TestResult {
        let id_node = node(id)?;
        let mut storage = MemoryStorage::new(recovered()?.initial_configuration);
        self.sim.add_node(
            id_node.clone(),
            core_with(id, storage.recover()?, self.snapshot_trigger_entries)?,
        );
        self.storage.insert(id_node.clone(), storage);
        self.kv.insert(id_node.clone(), KvStateMachine::default());
        self.schedule(
            id_node,
            deadline,
            RaftEvent::TimerFired {
                kind: TimerKind::Election,
                generation: TimerGeneration(4),
                logical_time: LogicalTime(deadline),
            },
        )
    }

    pub(crate) fn check(&self, condition: bool, message: &str) -> TestResult {
        if !condition {
            return Err(format!("{message}\ntrace: {:#?}", self.sim.trace).into());
        }
        Ok(())
    }

    pub(crate) fn schedule(&mut self, node_id: NodeId, at: u64, event: RaftEvent) -> TestResult {
        self.sim.schedule(Delivery {
            at: LogicalTime(at),
            node_id,
            event,
        })?;
        Ok(())
    }

    fn connected(&self, from: &NodeId, to: &NodeId) -> bool {
        !self.isolated.contains(from)
            && !self.isolated.contains(to)
            && (!self.split
                || matches!(from.as_ref(), "n1" | "n3") == matches!(to.as_ref(), "n1" | "n3"))
    }

    /// Crash a node, discard unsynced writes and its in-flight routes, then
    /// restart it from durable storage with a fresh state machine.
    pub(crate) fn restart(&mut self, id: &str, election_at: u64) -> TestResult {
        self.crash(id)?;
        let id = node(id)?;
        let storage = self.storage.get_mut(&id).ok_or("storage missing")?;
        storage.crash();
        let recovered = storage.recover()?;
        let mut kv = KvStateMachine::default();
        // The state machine restarts from the recovered snapshot, if any.
        if let Some(snapshot) = &recovered.snapshot {
            kv.restore_snapshot(snapshot.state_machine.clone())?;
            let entries = self
                .snapshots
                .get(&snapshot.meta.snapshot_id)
                .ok_or("recovered an unknown snapshot")?;
            self.applied.insert(id.clone(), entries.clone());
        }
        self.kv.insert(id.clone(), kv);
        self.check_applied(&id)?;
        self.sim.add_node(
            id.clone(),
            core_with(id.as_ref(), recovered, self.snapshot_trigger_entries)?,
        );
        self.schedule(
            id,
            election_at,
            RaftEvent::TimerFired {
                kind: TimerKind::Election,
                generation: TimerGeneration(4),
                logical_time: LogicalTime(election_at),
            },
        )
    }

    /// Stop a node and drop its in-flight routes; `restart` brings it back.
    pub(crate) fn crash(&mut self, id: &str) -> TestResult {
        let id = node(id)?;
        self.sim.remove_node(&id);
        self.returns
            .retain(|(owner, _), route| *owner != id && route.caller != id);
        self.pending.retain(|(owner, _), _| *owner != id);
        self.applied.remove(&id);
        self.kv.remove(&id);
        Ok(())
    }

    pub(crate) fn status(&self, id: &str) -> TestResult<raft_types::CoreStatus> {
        Ok(self.sim.node(&node(id)?).ok_or("node missing")?.status()?)
    }

    pub(crate) fn durable_leader(&self, id: &str, term: u64) -> TestResult<bool> {
        let status = self.status(id)?;
        Ok(status.role == Role::Leader
            && status.term == Term(term)
            && self.acknowledged_noops.contains(&(node(id)?, Term(term))))
    }

    pub(crate) fn partition_2_2(&mut self) {
        self.split = true;
    }

    pub(crate) fn heal(&mut self) {
        self.split = false;
        self.isolated.clear();
    }

    pub(crate) fn delay_responses(&mut self, from: &str, to: &str, delay: u64) -> TestResult {
        self.response_delays.insert((node(from)?, node(to)?), delay);
        Ok(())
    }

    pub(crate) fn run_until(&mut self, done: impl Fn(&Self) -> TestResult<bool>) -> TestResult {
        for _ in 0..2000 {
            if done(self)? {
                return Ok(());
            }
            if let Err(error) = self.advance() {
                return Err(format!("{error}\ntrace: {:#?}", self.sim.trace).into());
            }
        }
        self.check(false, "event budget exhausted")
    }

    fn advance(&mut self) -> TestResult {
        let effects = self.sim.step().ok_or("event queue exhausted")?;
        let delivery = self.sim.trace.last().ok_or("delivery missing")?.0.clone();
        let owner = delivery.node_id;
        self.record_delivery(&owner, delivery.event)?;
        self.run_effects(&owner, effects)?;
        self.check_leaders()
    }

    fn run_effects(&mut self, owner: &NodeId, effects: Vec<Effect>) -> TestResult {
        let owner = owner.clone();
        let now = self.sim.now().0;
        for effect in effects {
            match effect {
                Effect::Persist { effect_id, batch } => {
                    let receipt = self
                        .storage
                        .get_mut(&owner)
                        .ok_or("storage missing")?
                        .persist(&batch)?;
                    self.pending.insert((owner.clone(), effect_id), batch);
                    // The ordered worker finishes now; delivery is a later, independent event.
                    self.schedule(
                        owner.clone(),
                        now + 3,
                        RaftEvent::Persisted {
                            effect_id,
                            result: Ok(receipt),
                        },
                    )?;
                }
                Effect::SelectElectionTimeout { generation } => {
                    let delay = match owner.as_ref() {
                        "n1" => 900,
                        "n2" => 1200,
                        "n3" => 1800,
                        _ => 2100,
                    };
                    self.schedule(
                        owner.clone(),
                        now + 1,
                        RaftEvent::ElectionTimeoutSelected {
                            generation,
                            logical_time: LogicalTime(now + 1),
                            delay: Millis(delay),
                        },
                    )?;
                }
                Effect::ArmTimer {
                    kind,
                    generation,
                    delay,
                } => {
                    self.schedule(
                        owner.clone(),
                        now + delay.0,
                        RaftEvent::TimerFired {
                            kind,
                            generation,
                            logical_time: LogicalTime(now + delay.0),
                        },
                    )?;
                }
                Effect::SendRpc {
                    rpc_id,
                    peer,
                    message,
                    term,
                    generation,
                } => self.send_rpc(
                    peer,
                    message,
                    ReturnRoute {
                        caller: owner.clone(),
                        rpc_id,
                        term,
                        generation,
                    },
                )?,
                Effect::ReplyRpc { rpc_id, response } => {
                    self.reply_rpc(&owner, rpc_id, response)?;
                }
                Effect::ApplyCommitted { entries } => self.apply(&owner, entries, now)?,
                Effect::ReplyClient {
                    local_token,
                    response,
                } => self.replies.push((owner.clone(), local_token, response)),
                Effect::ServeRead {
                    local_token,
                    request,
                    ..
                } => self.serve_read(&owner, local_token, request)?,
                Effect::EmitEvent { .. } => {}
                Effect::StopNode { reason } => {
                    return Err(format!("node {owner:?} stopped: {reason}").into());
                }
                effect @ (Effect::CreateSnapshot { .. }
                | Effect::InstallSnapshot { .. }
                | Effect::ReadSnapshotChunk { .. }) => self.snapshot_effect(&owner, effect, now)?,
            }
        }
        Ok(())
    }

    fn serve_read(
        &mut self,
        owner: &NodeId,
        local_token: LocalToken,
        request: ClientRequest,
    ) -> TestResult {
        let ClientRequest::Execute(ClientCommand::Single(operation)) = request else {
            return Err("unexpected non-query ServeRead".into());
        };
        let result = self
            .kv
            .get(owner)
            .ok_or("state machine missing")?
            .query(&operation)?;
        self.replies.push((
            owner.clone(),
            local_token,
            ClientResponse::Success(ClientSuccess::Execution(ClientResult::Single(result))),
        ));
        Ok(())
    }

    fn snapshot_effect(&mut self, owner: &NodeId, effect: Effect, now: u64) -> TestResult {
        let owner = owner.clone();
        match effect {
            Effect::CreateSnapshot {
                effect_id,
                through_index,
                term,
                configuration,
            } => self.create_snapshot(&owner, effect_id, through_index, term, configuration)?,
            Effect::InstallSnapshot {
                effect_id,
                meta,
                bytes,
            } => {
                let storage = self.storage.get_mut(&owner).ok_or("storage missing")?;
                let result = storage.publish_snapshot(&meta, &bytes);
                if result.is_ok() {
                    self.kv
                        .get_mut(&owner)
                        .ok_or("state machine missing")?
                        .restore_snapshot(serde_json::from_slice(&bytes)?)?;
                    let entries = self
                        .snapshots
                        .get(&meta.snapshot_id)
                        .ok_or("installed an unknown snapshot")?;
                    self.applied.insert(owner.clone(), entries.clone());
                    self.check_applied(&owner)?;
                }
                self.complete_now(
                    &owner,
                    RaftEvent::SnapshotInstalled {
                        effect_id,
                        metadata: meta,
                        result,
                    },
                )?;
            }
            Effect::ReadSnapshotChunk {
                effect_id,
                snapshot_id,
                offset,
            } => {
                let storage = self.storage.get_mut(&owner).ok_or("storage missing")?;
                let result = storage.read_snapshot(&SnapshotChunk {
                    id: snapshot_id,
                    offset,
                    max_bytes: SNAPSHOT_CHUNK_BYTES,
                });
                self.schedule(
                    owner.clone(),
                    now + 1,
                    RaftEvent::SnapshotChunkRead { effect_id, result },
                )?;
            }
            other => return Err(format!("not a snapshot effect: {other:?}").into()),
        }
        Ok(())
    }

    /// Capture the KV state at the boundary requested by core.
    fn create_snapshot(
        &mut self,
        owner: &NodeId,
        effect_id: EffectId,
        through_index: raft_types::LogIndex,
        term: Term,
        configuration: raft_types::Configuration,
    ) -> TestResult {
        let kv = self.kv.get(owner).ok_or("state machine missing")?;
        if kv.last_applied() != through_index {
            return Err(
                format!("{owner:?} snapshot at {through_index:?} is not the applied end").into(),
            );
        }
        let bytes = serde_json::to_vec(&kv.export_snapshot()?)?;
        let meta = snapshot_meta(through_index, term, configuration, &bytes);
        let storage = self.storage.get_mut(owner).ok_or("storage missing")?;
        let result = storage.publish_snapshot(&meta, &bytes);
        let entries = self
            .applied
            .get(owner)
            .cloned()
            .ok_or("applied prefix missing")?;
        self.snapshots.insert(meta.snapshot_id.clone(), entries);
        self.complete_now(
            owner,
            RaftEvent::SnapshotPrepared {
                effect_id,
                metadata: meta,
                result,
            },
        )
    }

    /// Snapshot completions reach core before any other event, as in the runtime.
    fn complete_now(&mut self, owner: &NodeId, event: RaftEvent) -> TestResult {
        let effects = self
            .sim
            .deliver_now(owner.clone(), event)
            .ok_or("snapshot owner missing")?;
        self.run_effects(owner, effects)
    }

    /// Apply committed entries in order and return the actual application results.
    fn apply(&mut self, owner: &NodeId, entries: Vec<LogEntry>, now: u64) -> TestResult {
        let mut results = Vec::with_capacity(entries.len());
        let kv = self.kv.get_mut(owner).ok_or("state machine missing")?;
        let applied = self.applied.entry(owner.clone()).or_default();
        for entry in entries {
            results.push(AppliedEntry {
                index: entry.index,
                result: kv.apply(entry.index, &entry.payload)?,
            });
            applied.push(entry);
        }
        self.check_applied(owner)?;
        let through_index = results.last().ok_or("empty apply")?.index;
        self.schedule(
            owner.clone(),
            now + 1,
            RaftEvent::Applied {
                through_index,
                results,
            },
        )?;
        Ok(())
    }

    fn check_applied(&self, owner: &NodeId) -> TestResult {
        let prefix = self.applied.get(owner).map_or(&[][..], Vec::as_slice);
        let state = self.kv.get(owner).ok_or("state machine missing")?;
        let mut equal_index = None;
        for (peer, other) in &self.kv {
            if peer == owner {
                continue;
            }
            let other_prefix = self.applied.get(peer).map_or(&[][..], Vec::as_slice);
            if !prefix.iter().zip(other_prefix).all(|(a, b)| a == b) {
                return Err(format!("{owner:?} and {peer:?} applied incompatible prefixes").into());
            }
            if state.last_applied() == other.last_applied() {
                let expected = match &equal_index {
                    Some(snapshot) => snapshot,
                    None => equal_index.insert(state.export_snapshot()?),
                };
                if *expected != other.export_snapshot()? {
                    return Err(format!(
                        "{owner:?} and {peer:?} disagree on application state at {:?}",
                        state.last_applied()
                    )
                    .into());
                }
            }
        }
        Ok(())
    }

    fn record_delivery(&mut self, owner: &NodeId, event: RaftEvent) -> TestResult {
        match event {
            RaftEvent::RpcCompleted {
                peer,
                sent_term,
                result: Ok(RpcResponse::Vote(vote)),
                ..
            } if vote.vote_granted && vote.term == sent_term => {
                self.delivered_votes
                    .insert((owner.clone(), vote.term, peer));
            }
            RaftEvent::Persisted { effect_id, result } => {
                result?;
                let batch = self
                    .pending
                    .remove(&(owner.clone(), effect_id))
                    .ok_or("unknown ACK")?;
                if let Some(hard) = batch.hard_state
                    && let Some(candidate) = hard.voted_for
                {
                    self.acknowledged_votes
                        .insert((owner.clone(), hard.current_term, candidate));
                }
                for entry in batch.entries {
                    if entry.payload == LogPayload::Noop {
                        self.acknowledged_noops.insert((owner.clone(), entry.term));
                    }
                }
            }
            _ => {}
        }
        Ok(())
    }

    fn check_leaders(&mut self) -> TestResult {
        for id in self.storage.keys() {
            if let Some(core) = self.sim.node(id) {
                let status = core.status()?;
                if status.role == Role::Leader {
                    if let Some(previous) = self.leaders.get(&status.term) {
                        self.check(previous == id, "two different leaders in the same term")?;
                    } else {
                        let mut votes: BTreeSet<_> = self
                            .delivered_votes
                            .iter()
                            .filter(|(candidate, term, _)| candidate == id && *term == status.term)
                            .map(|(_, _, voter)| voter.clone())
                            .collect();
                        let durable_self_vote = self.acknowledged_votes.contains(&(
                            id.clone(),
                            status.term,
                            id.clone(),
                        ));
                        votes.insert(id.clone());
                        self.check(
                            durable_self_vote
                                && raft_core::membership::has_quorum(
                                    &status.effective_configuration,
                                    &votes,
                                ),
                            "leader elected before durable votes formed a quorum",
                        )?;
                        self.leaders.insert(status.term, id.clone());
                    }
                }
            }
        }
        Ok(())
    }

    fn send_rpc(&mut self, peer: NodeId, message: RpcRequest, route: ReturnRoute) -> TestResult {
        let owner = &route.caller;
        match &message {
            RpcRequest::Vote(request) => self.check(
                self.acknowledged_votes
                    .contains(&(owner.clone(), route.term, owner.clone()))
                    && request.candidate_id == *owner,
                "vote sent before self-vote ACK",
            )?,
            RpcRequest::Append(_) | RpcRequest::Snapshot(_) => self.check(
                self.acknowledged_noops
                    .contains(&(owner.clone(), route.term)),
                "replication sent before no-op ACK",
            )?,
        }
        if self.sim.node(&peer).is_none() || !self.connected(owner, &peer) {
            return self.time_out(peer, route);
        }
        // Receiver-local IDs avoid collisions between senders' independent counters.
        let incoming = RpcId(self.next_wire_id);
        self.next_wire_id += 1;
        let from = owner.clone();
        self.returns.insert((peer.clone(), incoming), route);
        self.schedule(
            peer,
            self.sim.now().0 + 2,
            RaftEvent::RpcReceived {
                rpc_id: incoming,
                from,
                message,
            },
        )
    }

    /// A lost request or reply completes like the real transport: an RPC timeout.
    fn time_out(&mut self, peer: NodeId, route: ReturnRoute) -> TestResult {
        self.schedule(
            route.caller,
            self.sim.now().0 + 750,
            RaftEvent::RpcCompleted {
                rpc_id: route.rpc_id,
                peer,
                sent_term: route.term,
                generation: route.generation,
                result: Err(TransportError::Timeout),
            },
        )
    }

    fn reply_rpc(&mut self, owner: &NodeId, rpc_id: RpcId, response: RpcResponse) -> TestResult {
        let route = self
            .returns
            .remove(&(owner.clone(), rpc_id))
            .ok_or("reply has no request")?;
        if let RpcResponse::Vote(vote) = &response
            && vote.vote_granted
        {
            self.check(
                self.acknowledged_votes
                    .contains(&(owner.clone(), vote.term, route.caller.clone())),
                "vote granted before persistence ACK",
            )?;
        }
        if self.sim.node(&route.caller).is_none() {
            return Ok(());
        }
        if let RpcResponse::Snapshot(reply) = &response
            && reply.accepted
            && !reply.installed
            && self
                .drop_snapshot_reply_after
                .is_some_and(|after| reply.next_offset > after)
        {
            self.drop_snapshot_reply_after = None;
            return self.time_out(owner.clone(), route);
        }
        if !self.connected(owner, &route.caller) {
            return self.time_out(owner.clone(), route);
        }
        let delay = self
            .response_delays
            .get(&(route.caller.clone(), owner.clone()))
            .copied()
            .unwrap_or_default();
        self.schedule(
            route.caller,
            self.sim.now().0 + 2 + delay,
            RaftEvent::RpcCompleted {
                rpc_id: route.rpc_id,
                peer: owner.clone(),
                sent_term: route.term,
                generation: route.generation,
                result: Ok(response),
            },
        )
    }
}

#[test]
fn four_real_nodes_elect_then_remaining_three_reelect_after_leader_crash() -> TestResult {
    let mut cluster = ElectionCluster::new(false)?;
    cluster.run_until(|c| c.durable_leader("n1", 1))?;
    cluster.check(
        cluster
            .acknowledged_votes
            .iter()
            .filter(|(_, term, candidate)| *term == Term(1) && candidate.as_ref() == "n1")
            .count()
            >= 3,
        "first leader lacks three ACKed real votes",
    )?;
    let first = cluster
        .storage
        .get_mut(&node("n1")?)
        .ok_or("storage missing")?
        .recover()?;
    cluster.check(
        first
            .log
            .iter()
            .any(|entry| entry.term == Term(1) && entry.payload == LogPayload::Noop),
        "first leader no-op not durable",
    )?;
    cluster.sim.remove_node(&node("n1")?);
    cluster
        .storage
        .get_mut(&node("n1")?)
        .ok_or("storage missing")?
        .crash();
    cluster.run_until(|c| c.durable_leader("n2", 2))?;
    let initial = recovered()?.initial_configuration;
    for id in ["n2", "n3", "n4"] {
        let status = cluster.status(id)?;
        cluster.check(
            status.effective_configuration == initial && status.committed_configuration == initial,
            "leader crash changed the four-voter configuration",
        )?;
        cluster.check(
            cluster
                .acknowledged_votes
                .contains(&(node(id)?, Term(2), node("n2")?)),
            "reelection lacks a survivor's actual durable vote",
        )?;
    }
    cluster.check(
        cluster.sim.node(&node("n1")?).is_none(),
        "crashed leader is still running",
    )?;
    cluster.check(
        cluster.leaders == [(Term(1), node("n1")?), (Term(2), node("n2")?)].into(),
        "unexpected leadership history",
    )?;
    Ok(())
}

#[test]
fn four_real_nodes_split_two_votes_each_then_heal_and_retry_in_next_term() -> TestResult {
    let mut cluster = ElectionCluster::new(true)?;
    cluster.run_until(|c| Ok(c.sim.trace.iter().filter(|(delivery, _)| matches!(&delivery.event,
        RaftEvent::RpcCompleted { result: Ok(RpcResponse::Vote(vote)), .. } if vote.term == Term(1) && vote.vote_granted)).count() == 2))?;
    for (candidate, follower) in [("n1", "n3"), ("n2", "n4")] {
        let status = cluster.status(candidate)?;
        cluster.check(
            status.role == Role::Candidate && status.term == Term(1),
            "split candidate unexpectedly won",
        )?;
        let votes: BTreeSet<_> = cluster
            .acknowledged_votes
            .iter()
            .filter(|(_, term, voted_for)| *term == Term(1) && voted_for.as_ref() == candidate)
            .map(|(voter, _, _)| voter.clone())
            .collect();
        cluster.check(
            votes == [node(candidate)?, node(follower)?].into(),
            "candidate did not have exactly self plus one real follower",
        )?;
        cluster.check(
            cluster
                .delivered_votes
                .contains(&(node(candidate)?, Term(1), node(follower)?)),
            "split candidate did not receive its real follower grant",
        )?;
    }
    cluster.check(cluster.leaders.is_empty(), "split vote elected a leader")?;
    cluster.split = false;
    cluster.run_until(|c| c.durable_leader("n1", 2))?;
    cluster.check(
        cluster.leaders == [(Term(2), node("n1")?)].into(),
        "retry did not elect only the term-two leader",
    )?;
    cluster.check(
        cluster
            .acknowledged_votes
            .iter()
            .filter(|(_, term, voted_for)| *term == Term(2) && voted_for.as_ref() == "n1")
            .count()
            >= 3,
        "retry won without three real ACKed votes",
    )?;
    for id in ["n1", "n2", "n3", "n4"] {
        cluster.check(
            cluster.status(id)?.effective_configuration == recovered()?.initial_configuration,
            "split vote changed membership",
        )?;
    }
    Ok(())
}

fn campaign(raft: &mut raft_core::RaftCore) -> Vec<Effect> {
    raft.step(RaftEvent::TimerFired {
        kind: TimerKind::Election,
        generation: TimerGeneration(4),
        logical_time: LogicalTime(900),
    })
}

fn durable_effect(
    raft: &mut raft_core::RaftCore,
    storage: &mut MemoryStorage,
    effect: &Effect,
) -> Result<Vec<Effect>, Box<dyn std::error::Error>> {
    let Effect::Persist { effect_id, batch } = effect else {
        return Ok(Vec::new());
    };
    let receipt = storage.persist(batch)?;
    Ok(raft.step(RaftEvent::Persisted {
        effect_id: *effect_id,
        result: Ok(receipt),
    }))
}

fn vote_request(from: &str, term: u64) -> Result<RpcRequest, Box<dyn std::error::Error>> {
    Ok(RpcRequest::Vote(raft_types::VoteRequest {
        term: Term(term),
        candidate_id: node(from)?,
        last_log_index: raft_types::LogIndex(0),
        last_log_term: Term(0),
    }))
}

fn campaign_rpcs(
    raft: &mut raft_core::RaftCore,
    storage: &mut MemoryStorage,
) -> Result<Vec<Effect>, Box<dyn std::error::Error>> {
    let effects = campaign(raft);
    let persist = effects
        .iter()
        .find(|effect| matches!(effect, Effect::Persist { .. }))
        .ok_or("campaign persistence missing")?;
    durable_effect(raft, storage, persist)
}

#[test]
fn delayed_campaign_persistence_after_higher_term_cannot_revive_candidate()
-> Result<(), Box<dyn std::error::Error>> {
    let initial = recovered()?.initial_configuration;
    let mut raft = core(recovered()?)?;
    let mut storage = MemoryStorage::new(initial);
    let effects = campaign(&mut raft);
    let pending = effects
        .iter()
        .find(|e| matches!(e, Effect::Persist { .. }))
        .ok_or("persist missing")?
        .clone();
    let higher = raft.step(RaftEvent::RpcReceived {
        rpc_id: RpcId(999),
        from: node("n2")?,
        message: RpcRequest::Vote(raft_types::VoteRequest {
            term: Term(2),
            candidate_id: node("n2")?,
            last_log_index: raft_types::LogIndex(0),
            last_log_term: Term(0),
        }),
    });
    assert!(higher.iter().any(|e| matches!(e, Effect::Persist { .. })));
    let out = durable_effect(&mut raft, &mut storage, &pending)?;
    assert!(!out.iter().any(|e| matches!(e, Effect::SendRpc { .. })));
    assert_ne!(raft.status()?.role, Role::Leader);
    Ok(())
}

#[test]
fn campaign_waits_for_self_vote_persistence_before_sending_requests()
-> Result<(), Box<dyn std::error::Error>> {
    let mut raft = core(recovered()?)?;
    let effects = campaign(&mut raft);
    assert!(effects.iter().any(|e| matches!(e, Effect::Persist { .. })));
    assert!(!effects.iter().any(|e| matches!(e, Effect::SendRpc { .. })));
    assert_eq!(raft.status()?.term, Term(1));
    assert_ne!(raft.status()?.role, Role::Leader);
    Ok(())
}

#[test]
fn memory_storage_restart_preserves_vote_and_four_members_stay_configured()
-> Result<(), Box<dyn std::error::Error>> {
    let state = recovered()?;
    let initial = state.initial_configuration.clone();
    let n2 = node("n2")?;
    let mut storage = MemoryStorage::new(initial.clone());
    let mut raft = core_for("n2", state)?;
    let response = raft.step(RaftEvent::RpcReceived {
        rpc_id: RpcId(1),
        from: node("n1")?,
        message: RpcRequest::Vote(raft_types::VoteRequest {
            term: Term(1),
            candidate_id: node("n1")?,
            last_log_index: raft_types::LogIndex(0),
            last_log_term: Term(0),
        }),
    });
    let persist = response
        .iter()
        .find(|e| matches!(e, Effect::Persist { .. }))
        .ok_or("vote was not persisted")?;
    let _ = durable_effect(&mut raft, &mut storage, persist)?;
    storage.crash();
    let recovered = storage.recover()?;
    assert_eq!(recovered.hard_state.voted_for, Some(node("n1")?));
    let mut restarted = core_for("n2", recovered)?;
    let retry = restarted.step(RaftEvent::RpcReceived {
        rpc_id: RpcId(2),
        from: node("n3")?,
        message: RpcRequest::Vote(raft_types::VoteRequest {
            term: Term(1),
            candidate_id: node("n3")?,
            last_log_index: raft_types::LogIndex(0),
            last_log_term: Term(0),
        }),
    });
    assert!(!retry.iter().any(|e| matches!(
        e,
        Effect::ReplyRpc {
            response: RpcResponse::Vote(VoteResponse {
                vote_granted: true,
                ..
            }),
            ..
        }
    )));
    assert_eq!(initial.voters.len(), 4);
    assert!(initial.voters.contains_key(&n2));
    Ok(())
}

#[test]
fn stale_duplicate_and_mismatched_vote_replies_cannot_form_quorum()
-> Result<(), Box<dyn std::error::Error>> {
    let state = recovered()?;
    let mut storage = MemoryStorage::new(state.initial_configuration.clone());
    let mut raft = core(state)?;
    let sends = campaign_rpcs(&mut raft, &mut storage)?;
    let requests = sends
        .iter()
        .filter_map(|effect| match effect {
            Effect::SendRpc {
                rpc_id,
                peer,
                term,
                generation,
                message: RpcRequest::Vote(_),
            } => Some((*rpc_id, peer.clone(), *term, *generation)),
            _ => None,
        })
        .collect::<Vec<_>>();
    assert_eq!(requests.len(), 3);
    let (rpc_id, peer, term, generation) = requests.first().ok_or("vote RPC missing")?.clone();
    let invalid = RaftEvent::RpcCompleted {
        rpc_id,
        peer: node("n4")?,
        sent_term: term,
        generation,
        result: Ok(RpcResponse::Vote(VoteResponse {
            term,
            vote_granted: true,
        })),
    };
    assert_eq!(raft.step(invalid), []);
    let valid = RaftEvent::RpcCompleted {
        rpc_id,
        peer: peer.clone(),
        sent_term: term,
        generation,
        result: Ok(RpcResponse::Vote(VoteResponse {
            term,
            vote_granted: true,
        })),
    };
    assert_eq!(raft.step(valid.clone()), []);
    assert_eq!(raft.step(valid), []);
    assert_eq!(raft.status()?.role, Role::Candidate);
    assert_eq!(raft.status()?.term, term);
    Ok(())
}

#[test]
fn durable_vote_survives_crash_before_its_receipt_is_delivered()
-> Result<(), Box<dyn std::error::Error>> {
    let state = recovered()?;
    let initial = state.initial_configuration.clone();
    let mut storage = MemoryStorage::new(initial);
    let mut raft = core_for("n2", state)?;
    let effects = raft.step(RaftEvent::RpcReceived {
        rpc_id: RpcId(50),
        from: node("n1")?,
        message: vote_request("n1", 1)?,
    });
    let persist = effects
        .iter()
        .find(|effect| matches!(effect, Effect::Persist { .. }))
        .ok_or("vote was not persisted")?;
    let Effect::Persist { batch, .. } = persist else {
        unreachable!()
    };
    storage.persist(batch)?;
    storage.crash();
    let recovered = storage.recover()?;
    assert_eq!(recovered.hard_state.current_term, Term(1));
    assert_eq!(recovered.hard_state.voted_for, Some(node("n1")?));
    let mut restarted = core_for("n2", recovered)?;
    let retry = restarted.step(RaftEvent::RpcReceived {
        rpc_id: RpcId(51),
        from: node("n3")?,
        message: vote_request("n3", 1)?,
    });
    assert!(!retry.iter().any(|effect| matches!(
        effect,
        Effect::ReplyRpc {
            response: RpcResponse::Vote(VoteResponse {
                vote_granted: true,
                ..
            }),
            ..
        }
    )));
    Ok(())
}

#[test]
fn out_of_order_persisted_events_wait_for_receipt_prefix() -> TestResult {
    let n2 = node("n2")?;
    let n3 = node("n3")?;
    let mut storage = MemoryStorage::new(recovered()?.initial_configuration);
    let mut sim = Simulator::default();
    sim.add_node(n2.clone(), core_for("n2", storage.recover()?)?);
    for (at, from, rpc_id, term) in [(0, "n2", 10, 1), (1, "n3", 11, 2)] {
        sim.schedule(Delivery {
            at: LogicalTime(at),
            node_id: n2.clone(),
            event: RaftEvent::RpcReceived {
                rpc_id: RpcId(rpc_id),
                from: node(from)?,
                message: vote_request(from, term)?,
            },
        })?;
    }

    let mut receipts = Vec::new();
    for _ in 0..2 {
        let effects = sim.step().ok_or("vote delivery missing")?;
        let (effect_id, receipt) = effects
            .iter()
            .find_map(|effect| match effect {
                Effect::Persist { effect_id, batch } => Some((*effect_id, storage.persist(batch))),
                _ => None,
            })
            .ok_or("vote persistence missing")?;
        receipts.push((effect_id, receipt?));
    }
    assert_eq!(storage.recover()?.hard_state.voted_for, Some(n3.clone()));
    let mut receipts = receipts.into_iter();
    let older = receipts.next().ok_or("older receipt missing")?;
    let newer = receipts.next().ok_or("newer receipt missing")?;
    for (at, (effect_id, receipt)) in [(2, newer.clone()), (3, older.clone())] {
        sim.schedule(Delivery {
            at: LogicalTime(at),
            node_id: n2.clone(),
            event: RaftEvent::Persisted {
                effect_id,
                result: Ok(receipt),
            },
        })?;
    }

    assert_eq!(sim.step().ok_or("new receipt missing")?, []);
    let effects = sim.step().ok_or("old receipt missing")?;
    assert!(effects.iter().any(|effect| matches!(
        effect,
        Effect::ReplyRpc {
            rpc_id: RpcId(11),
            response: RpcResponse::Vote(VoteResponse {
                term: Term(2),
                vote_granted: true
            })
        }
    )));
    assert!(!effects.iter().any(|effect| matches!(
        effect,
        Effect::ReplyRpc {
            rpc_id: RpcId(10),
            response: RpcResponse::Vote(VoteResponse {
                vote_granted: true,
                ..
            })
        }
    )));
    assert_eq!(
        sim.node(&n2).ok_or("node missing")?.status()?.role,
        Role::Follower
    );
    assert_eq!(sim.node(&n2).ok_or("node missing")?.status()?.term, Term(2));
    assert_eq!(storage.recover()?.hard_state.voted_for, Some(n3));
    assert!(sim.trace.windows(2).any(|events| {
        let (Some(first), Some(second)) = (events.first(), events.get(1)) else {
            return false;
        };
        matches!(
            (&first.0.event, &second.0.event),
            (RaftEvent::Persisted { effect_id: first, .. }, RaftEvent::Persisted { effect_id: second, .. })
                if *first == newer.0 && *second == older.0
        )
    }));
    Ok(())
}
