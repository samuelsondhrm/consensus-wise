mod apply_log;
mod logs;
#[cfg(test)]
mod tests;
mod wire;

use crate::{
    config::{ConfigError, NodeConfig},
    storage_worker::{PersistSubmission, StorageWorker, SubmitError, WorkerError},
};
use kv_state_machine::{ApplyError, KvStateMachine, RestoreError, StateMachine};
use raft_core::{CoreConfig, RaftCore, election::ElectionTimer, log::LogError};
use raft_transport::{
    protocol::{Request, Response},
    send_async,
    tcp::{ListenerOptions, serve},
};
use raft_types::{
    AppliedEntry, ClientCommand, ClientRequest, ClientResult, ClientSuccess, CommandLimits,
    CoreStatus, Effect, ErrorCode, LocalToken, LogEntry, LogIndex, LogicalTime, Millis, NodeId,
    Operation, Outcome, RaftEvent, RecoveredState, RpcId, RpcRequest, StorageError, Term,
    TimerGeneration, TimerKind, TransportError,
};
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, BTreeSet, VecDeque},
    future::{Future, pending},
    sync::Arc,
    time::{Duration, Instant},
};
use tokio::{
    net::TcpListener,
    sync::{Notify, mpsc, oneshot},
    task::{JoinError, JoinSet},
};
use wire::ReplyKind;

const DEFAULT_LOG_PAGE_SIZE: u64 = 100;

#[derive(Debug, thiserror::Error)]
pub enum ActorError {
    #[error(transparent)]
    Config(#[from] ConfigError),
    #[error(transparent)]
    Core(#[from] LogError),
    #[error(transparent)]
    Restore(#[from] RestoreError),
    #[error(transparent)]
    Apply(#[from] ApplyError),
    #[error(transparent)]
    Worker(#[from] WorkerError),
    #[error(transparent)]
    Storage(#[from] StorageError),
    #[error(transparent)]
    Transport(#[from] TransportError),
    #[error("outbound RPC task failed: {0}")]
    RpcTask(#[from] JoinError),
    #[error("storage worker disconnected")]
    WorkerDisconnected,
    #[error("initial election delay is outside the configured range")]
    ElectionDelay,
    #[error("invalid or unrepresentable {0} deadline")]
    Deadline(&'static str),
    #[error("request IDs exhausted")]
    IdExhausted,
    #[error("{0} capacity exhausted")]
    Capacity(&'static str),
    #[error("core reply does not match the waiting request")]
    ReplyKind,
    #[error("read index {requested:?} is ahead of applied index {applied:?}")]
    ReadIndexNotApplied {
        requested: LogIndex,
        applied: LogIndex,
    },
    #[error("core requested unsupported effect {0}")]
    UnsupportedEffect(&'static str),
    #[error("core stopped the node: {0}")]
    Stopped(String),
}

/// Routes TCP requests and effects through a single owner of core and application state.
/// The caller supplies recovered storage and an initial election delay from the configured range.
///
/// # Errors
/// Reports invalid startup state, network and storage failures, or a stopped core.
pub async fn serve_node(
    listener: TcpListener,
    config: NodeConfig,
    storage: StorageWorker,
    recovered: RecoveredState,
    election_delay: Millis,
) -> Result<(), ActorError> {
    serve_node_until(
        listener,
        config,
        storage,
        recovered,
        election_delay,
        pending(),
    )
    .await
}

/// Serves a recovered node until the supplied shutdown future resolves or the node fails.
/// Shutdown closes ingress and connections, cancels outbound RPCs, and drains accepted
/// storage commands. A client that lost its connection may have an unknown outcome.
/// The storage worker must be fresh, with no commands already submitted.
///
/// # Errors
/// Reports startup, runtime and storage failures, including storage errors during shutdown.
pub async fn serve_node_until(
    listener: TcpListener,
    config: NodeConfig,
    storage: StorageWorker,
    recovered: RecoveredState,
    election_delay: Millis,
    shutdown: impl Future<Output = ()>,
) -> Result<(), ActorError> {
    config.validate()?;
    if !(config.timing.election_min_ms..=config.timing.election_max_ms).contains(&election_delay.0)
    {
        return Err(ActorError::ElectionDelay);
    }
    if recovered.initial_configuration != config.initial_configuration {
        return Err(StorageError::Corruption(
            "recovered initial configuration differs from node configuration".into(),
        )
        .into());
    }
    let mut kv = KvStateMachine::default();
    if let Some(snapshot) = &recovered.snapshot {
        if snapshot.state_machine.last_applied != snapshot.meta.last_included_index {
            return Err(StorageError::Corruption(
                "recovered snapshot has inconsistent applied index".into(),
            )
            .into());
        }
        kv.restore_snapshot(snapshot.state_machine.clone())?;
    }
    let epoch = Instant::now();
    let generation = TimerGeneration(0);
    let core_config = CoreConfig {
        node_id: config.node_id.clone(),
        election_timer: ElectionTimer {
            generation,
            deadline: LogicalTime(election_delay.0),
        },
    };
    let applied_index = recovered
        .snapshot
        .as_ref()
        .map_or(LogIndex(0), |snapshot| snapshot.meta.last_included_index);
    let core = RaftCore::new(recovered, core_config)?;
    let mut actor = Actor::new(config, core, kv, applied_index, storage, epoch);
    actor.arm_timer(TimerKind::Election, generation, election_delay, epoch)?;
    actor.serve(listener, shutdown).await
}

trait EventCore {
    fn step(&mut self, event: RaftEvent) -> Vec<Effect>;
    fn address(&self, peer: &NodeId) -> Result<Option<String>, ActorError>;
    fn status(&self) -> Result<CoreStatus, LogError>;
    fn log_view(&self, from_index: Option<LogIndex>, limit: Option<u64>) -> raft_types::LogView;
}

impl EventCore for RaftCore {
    fn step(&mut self, event: RaftEvent) -> Vec<Effect> {
        self.step(event)
    }

    fn address(&self, peer: &NodeId) -> Result<Option<String>, ActorError> {
        let status = self.status()?;
        Ok(status
            .effective_configuration
            .voters
            .get(peer)
            .cloned()
            .or_else(|| {
                status
                    .staged_learners
                    .into_iter()
                    .find(|member| &member.node_id == peer)
                    .map(|member| member.address)
            }))
    }

    fn status(&self) -> Result<CoreStatus, LogError> {
        self.status()
    }

    fn log_view(&self, from_index: Option<LogIndex>, limit: Option<u64>) -> raft_types::LogView {
        self.log_view(from_index, limit)
    }
}

struct Inbound {
    request: Request,
    deadline: Instant,
    reply: oneshot::Sender<Response>,
}

#[derive(Clone)]
struct Ingress {
    requests: mpsc::Sender<Inbound>,
    cancelled: Arc<Notify>,
}

struct ResponseWait<'a> {
    reply: oneshot::Receiver<Response>,
    cancelled: &'a Notify,
}

impl Drop for ResponseWait<'_> {
    fn drop(&mut self) {
        self.reply.close();
        self.cancelled.notify_one();
    }
}

impl Ingress {
    async fn request(&self, request: Request, deadline: Instant) -> Response {
        if Instant::now() >= deadline {
            return expired(Outcome::NotSubmitted);
        }
        let (reply, receiver) = oneshot::channel();
        match self.requests.try_send(Inbound {
            request,
            deadline,
            reply,
        }) {
            Ok(()) => {}
            Err(mpsc::error::TrySendError::Full(_)) => return busy(),
            Err(mpsc::error::TrySendError::Closed(_)) => return unavailable(Outcome::NotSubmitted),
        }
        let mut wait = ResponseWait {
            reply: receiver,
            cancelled: &self.cancelled,
        };
        match tokio::time::timeout_at(deadline.into(), &mut wait.reply).await {
            Ok(Ok(response)) => response,
            Ok(Err(_)) => unavailable(Outcome::Unknown),
            Err(_) => expired(Outcome::Unknown),
        }
    }
}

fn expired(outcome: Outcome) -> Response {
    wire::error(
        ErrorCode::Timeout,
        "request deadline expired",
        true,
        outcome,
    )
}

fn unavailable(outcome: Outcome) -> Response {
    wire::error(
        ErrorCode::Unavailable,
        "Raft actor unavailable",
        true,
        outcome,
    )
}

fn busy() -> Response {
    wire::error(
        ErrorCode::Busy,
        "Raft actor at capacity",
        true,
        Outcome::NotSubmitted,
    )
}

struct Waiter {
    kind: ReplyKind,
    deadline: Instant,
    reply: oneshot::Sender<Response>,
}

#[derive(Clone, Copy)]
struct Timer {
    kind: TimerKind,
    generation: TimerGeneration,
    deadline: Instant,
}

struct Outbound {
    rpc_id: RpcId,
    peer: NodeId,
    message: RpcRequest,
    term: Term,
    generation: TimerGeneration,
    deadline: Instant,
    address: Option<String>,
}

impl Outbound {
    async fn send(self, max_frame_bytes: usize) -> RaftEvent {
        let (request, kind) = wire::outbound(self.rpc_id, self.message);
        let result = match self.address {
            Some(address) => send_async(&address, &request, self.deadline, max_frame_bytes)
                .await
                .and_then(|reply| wire::decode_rpc(reply.response, kind)),
            None => Err(TransportError::Connection(format!(
                "no address for peer {}",
                self.peer.as_ref()
            ))),
        };
        RaftEvent::RpcCompleted {
            rpc_id: self.rpc_id,
            peer: self.peer,
            sent_term: self.term,
            generation: self.generation,
            result,
        }
    }
}

struct Actor<C> {
    config: NodeConfig,
    core: C,
    kv: KvStateMachine,
    applied_index: LogIndex,
    storage: StorageWorker,
    epoch: Instant,
    next_id: u64,
    election: Option<Timer>,
    heartbeat: Option<Timer>,
    waiters: BTreeMap<u64, Waiter>,
    persists: VecDeque<PersistSubmission>,
    outbox: VecDeque<Outbound>,
    active_peers: BTreeSet<NodeId>,
    rpc_tasks: JoinSet<RaftEvent>,
}

impl<C: EventCore> Actor<C> {
    fn new(
        config: NodeConfig,
        core: C,
        kv: KvStateMachine,
        applied_index: LogIndex,
        storage: StorageWorker,
        epoch: Instant,
    ) -> Self {
        Self {
            config,
            core,
            kv,
            applied_index,
            storage,
            epoch,
            next_id: 1,
            election: None,
            heartbeat: None,
            waiters: BTreeMap::new(),
            persists: VecDeque::new(),
            outbox: VecDeque::new(),
            active_peers: BTreeSet::new(),
            rpc_tasks: JoinSet::new(),
        }
    }

    async fn serve(
        mut self,
        listener: TcpListener,
        shutdown: impl Future<Output = ()>,
    ) -> Result<(), ActorError> {
        let capacity = self.config.limits.actor_channel_capacity;
        let (requests, mut inbox) = mpsc::channel(capacity);
        let cancelled = Arc::new(Notify::new());
        let ingress = Ingress {
            requests,
            cancelled: Arc::clone(&cancelled),
        };
        let options = ListenerOptions {
            max_frame_bytes: self.config.limits.max_frame_bytes,
            max_connections: capacity,
            request_timeout: Duration::from_millis(self.config.timing.client_deadline_ms),
        };
        match self.core.status() {
            Ok(status) => self.log("node_started", json!({ "status": status })),
            Err(error) => self.log("node_started", json!({ "status_error": error.to_string() })),
        }
        let result = {
            let listener = serve(listener, options, move |envelope, _, deadline| {
                let ingress = ingress.clone();
                async move { ingress.request(envelope.request, deadline).await }
            });
            tokio::select! {
                biased;
                () = shutdown => Ok(()),
                result = self.run(&mut inbox, &cancelled) => result,
                result = listener => result.map_err(ActorError::from),
            }
        };
        // Dropping the listener future closes its socket and aborts its connection tasks.
        drop(inbox);
        self.finish(result).await
    }

    async fn finish(mut self, result: Result<(), ActorError>) -> Result<(), ActorError> {
        self.log(
            "node_stopping",
            json!({
                "error": result.as_ref().err().map(ToString::to_string),
                "waiters": self.waiters.len(),
                "deferred_persists": self.persists.len(),
                "pending_persists": self.storage.pending(),
                "queued_rpcs": self.outbox.len(),
                "active_rpcs": self.rpc_tasks.len(),
            }),
        );
        self.waiters.clear();
        self.persists.clear();
        self.outbox.clear();
        self.rpc_tasks.shutdown().await;

        let node_id = &self.config.node_id;
        let drained = drain_storage(self.storage, node_id).await;
        if let Err(error) = &drained {
            logs::emit(
                node_id,
                "storage_shutdown_failed",
                json!({ "error": error.to_string() }),
            );
        }
        let result = result.and(drained);
        logs::emit(
            node_id,
            "node_stopped",
            json!({
                "error": result.as_ref().err().map(ToString::to_string),
            }),
        );
        result
    }

    fn log(&self, event: &str, fields: Value) {
        logs::emit(&self.config.node_id, event, fields);
    }

    async fn run(
        &mut self,
        inbox: &mut mpsc::Receiver<Inbound>,
        cancelled: &Notify,
    ) -> Result<(), ActorError> {
        loop {
            self.expire_waiters()?;
            let timer = self.next_timer();
            let wake = timer
                .map(|timer| timer.deadline)
                .into_iter()
                .chain(self.waiters.values().map(|waiter| waiter.deadline))
                .min();
            tokio::select! {
                inbound = inbox.recv(), if self.persists.is_empty() => {
                    let Some(inbound) = inbound else { return Ok(()); };
                    self.receive(inbound)?;
                }
                completion = self.storage.next_completion() => {
                    let event = completion?.ok_or(ActorError::WorkerDisconnected)?;
                    if let Some(error) = log_storage_completion(&self.config.node_id, &event, false) {
                        let error = error.clone();
                        for effect in self.core.step(event) {
                            if let Effect::EmitEvent { structured_fields } = effect {
                                logs::core_event(&structured_fields);
                            }
                        }
                        return Err(error.into());
                    }
                    self.step(event)?;
                    self.flush_storage()?;
                }
                completed = self.rpc_tasks.join_next(), if !self.rpc_tasks.is_empty() => {
                    if let Some(event) = completed {
                        let event = event?;
                        if let RaftEvent::RpcCompleted { rpc_id, peer, sent_term, generation, result } = &event {
                            self.active_peers.remove(peer);
                            self.log("rpc_completed", json!({
                                "rpc_id": rpc_id,
                                "peer_id": peer,
                                "sent_term": sent_term,
                                "timer_generation": generation,
                                "error": result.as_ref().err().map(ToString::to_string),
                            }));
                        }
                        self.step(event)?;
                        self.launch_rpcs();
                    }
                }
                () = cancelled.notified() => {}
                () = wait_until(wake) => {
                    let now = Instant::now();
                    if let Some(timer) = timer.filter(|timer| timer.deadline <= now) {
                        *self.timer_slot(timer.kind) = None;
                        let logical_time = self.logical_time(now);
                        self.log("timer_fired", json!({
                            "timer_kind": timer_name(timer.kind),
                            "timer_generation": timer.generation,
                            "logical_time_ms": logical_time,
                        }));
                        self.step(RaftEvent::TimerFired {
                            kind: timer.kind,
                            generation: timer.generation,
                            logical_time,
                        })?;
                    }
                }
            }
        }
    }

    fn receive(&mut self, inbound: Inbound) -> Result<(), ActorError> {
        if inbound.reply.is_closed() {
            return Ok(());
        }
        if Instant::now() >= inbound.deadline {
            let _ = inbound.reply.send(expired(Outcome::NotSubmitted));
            return Ok(());
        }
        if self.waiters.len() >= self.config.limits.actor_channel_capacity {
            let _ = inbound.reply.send(busy());
            return Ok(());
        }
        let id = self.next_id;
        self.next_id = id.checked_add(1).ok_or(ActorError::IdExhausted)?;
        let (event, kind) = wire::inbound(inbound.request, id, self.logical_time(inbound.deadline));
        if let Err(reason) = self.validate_client(&event) {
            let _ = inbound.reply.send(wire::error(
                ErrorCode::InvalidRequest,
                reason,
                false,
                Outcome::NotSubmitted,
            ));
            return Ok(());
        }
        if inbound.reply.is_closed() {
            return Ok(());
        }
        if Instant::now() >= inbound.deadline {
            let _ = inbound.reply.send(expired(Outcome::NotSubmitted));
            return Ok(());
        }
        self.waiters.insert(
            id,
            Waiter {
                kind,
                deadline: inbound.deadline,
                reply: inbound.reply,
            },
        );
        if let RaftEvent::RpcReceived {
            rpc_id,
            from,
            message,
        } = &event
        {
            self.log(
                "rpc_received",
                json!({
                    "rpc_id": rpc_id,
                    "peer_id": from,
                    "rpc_kind": rpc_name(message),
                }),
            );
        }
        self.step(event)
    }

    fn validate_client(&self, event: &RaftEvent) -> Result<(), String> {
        let RaftEvent::ClientReceived { key, request, .. } = event else {
            return Ok(());
        };
        if matches!(
            request,
            ClientRequest::Execute(_) | ClientRequest::ChangeMembership(_)
        ) && (key.client_id.trim().is_empty()
            || !key
                .request_id
                .parse::<u64>()
                .is_ok_and(|id| id.to_string() == key.request_id))
        {
            return Err("invalid client identity or request ID".into());
        }
        if let ClientRequest::Execute(command) = request {
            self.kv
                .validate(
                    command,
                    &CommandLimits {
                        max_payload_bytes: self.config.limits.max_command_bytes,
                        max_transaction_operations: self.config.limits.max_transaction_operations,
                    },
                )
                .map_err(|error| error.to_string())?;
        }
        Ok(())
    }

    fn expire_waiters(&mut self) -> Result<(), ActorError> {
        let now = Instant::now();
        let expired_ids: Vec<_> = self
            .waiters
            .iter()
            .filter_map(|(&id, waiter)| {
                (waiter.deadline <= now || waiter.reply.is_closed()).then_some(id)
            })
            .collect();
        for id in expired_ids {
            if let Some(waiter) = self.waiters.remove(&id) {
                let _ = waiter.reply.send(expired(Outcome::Unknown));
                if waiter.kind == ReplyKind::Client {
                    self.step(RaftEvent::ClientExpired {
                        local_token: LocalToken(id),
                    })?;
                }
            }
        }
        Ok(())
    }

    fn reply(&mut self, id: u64, kind: ReplyKind, response: Response) -> Result<(), ActorError> {
        let Some(waiter) = self.waiters.get(&id) else {
            return Ok(());
        };
        if waiter.kind != kind {
            return Err(ActorError::ReplyKind);
        }
        if waiter.reply.is_closed() || waiter.deadline <= Instant::now() {
            // Leave it for expiry so the core still receives ClientExpired.
            return Ok(());
        }
        if let Some(waiter) = self.waiters.remove(&id) {
            let _ = waiter.reply.send(response);
        }
        Ok(())
    }

    fn step(&mut self, event: RaftEvent) -> Result<(), ActorError> {
        let mut effects: Vec<_> = self.core.step(event).into_iter().rev().collect();
        while let Some(effect) = effects.pop() {
            match effect {
                Effect::SelectElectionTimeout { generation } => {
                    let logical_time = self.logical_time(Instant::now());
                    let delay = Millis(fastrand::u64(
                        self.config.timing.election_min_ms..=self.config.timing.election_max_ms,
                    ));
                    let selected = self.core.step(RaftEvent::ElectionTimeoutSelected {
                        generation,
                        logical_time,
                        delay,
                    });
                    effects.extend(selected.into_iter().rev());
                }
                Effect::Persist { effect_id, batch } => {
                    self.flush_storage()?;
                    if self.persists.len() >= self.config.limits.actor_channel_capacity {
                        return Err(ActorError::Capacity("pending persistence"));
                    }
                    self.persists.push_back((effect_id, batch));
                    self.flush_storage()?;
                }
                Effect::SendRpc {
                    rpc_id,
                    peer,
                    message,
                    term,
                    generation,
                } => {
                    self.launch_rpcs();
                    if self.outbox.len() >= self.config.limits.actor_channel_capacity {
                        return Err(ActorError::Capacity("pending outbound RPC"));
                    }
                    let address = self.core.address(&peer)?;
                    let deadline = deadline_after(
                        Instant::now(),
                        Millis(self.config.timing.rpc_timeout_ms),
                        "RPC",
                    )?;
                    self.outbox.push_back(Outbound {
                        rpc_id,
                        peer,
                        message,
                        term,
                        generation,
                        deadline,
                        address,
                    });
                    self.launch_rpcs();
                }
                Effect::ReplyRpc { rpc_id, response } => {
                    let (response, kind) = wire::rpc_response(response);
                    self.reply(rpc_id.0, kind, response)?;
                }
                Effect::ReplyClient {
                    local_token,
                    response,
                } => {
                    self.reply(
                        local_token.0,
                        ReplyKind::Client,
                        wire::client_response(response),
                    )?;
                }
                Effect::ArmTimer {
                    kind,
                    generation,
                    delay,
                } => self.arm_timer(kind, generation, delay, Instant::now())?,
                Effect::StopNode { reason } => return Err(ActorError::Stopped(reason)),
                Effect::ApplyCommitted { entries } => {
                    effects.extend(self.apply_committed(&entries)?.into_iter().rev());
                }
                Effect::ServeRead {
                    local_token,
                    read_index,
                    request,
                } => self.serve_read(local_token, read_index, request)?,
                Effect::CreateSnapshot { .. } => {
                    return Err(ActorError::UnsupportedEffect("CreateSnapshot"));
                }
                Effect::InstallSnapshot { .. } => {
                    return Err(ActorError::UnsupportedEffect("InstallSnapshot"));
                }
                Effect::EmitEvent { structured_fields } => logs::core_event(&structured_fields),
            }
        }
        Ok(())
    }

    fn apply_committed(&mut self, entries: &[LogEntry]) -> Result<Vec<Effect>, ActorError> {
        let Some(last) = entries.last() else {
            return Ok(vec![]);
        };
        let mut results = Vec::with_capacity(entries.len());
        for entry in entries {
            let result = self.kv.apply(entry.index, &entry.payload)?;
            results.push(AppliedEntry {
                index: entry.index,
                result,
            });
        }
        self.applied_index = last.index;
        let applied = self.core.step(RaftEvent::Applied {
            through_index: last.index,
            results,
        });
        apply_log::emit(self, entries);
        Ok(applied)
    }

    fn serve_read(
        &mut self,
        local_token: LocalToken,
        read_index: LogIndex,
        request: ClientRequest,
    ) -> Result<(), ActorError> {
        if self.applied_index < read_index {
            return Err(ActorError::ReadIndexNotApplied {
                requested: read_index,
                applied: self.applied_index,
            });
        }
        let result = match request {
            ClientRequest::Execute(ClientCommand::Single(
                op @ (Operation::Ping {} | Operation::Get { .. } | Operation::Strlen { .. }),
            )) => {
                let value = self
                    .kv
                    .query(&op)
                    .map_err(|_| ActorError::UnsupportedEffect("KV query"))?;
                ClientSuccess::Execution(ClientResult::Single(value))
            }
            ClientRequest::ClusterStatus => ClientSuccess::Status(Box::new(self.core.status()?)),
            ClientRequest::RequestLog { from_index, limit } => {
                let limit = limit
                    .unwrap_or(DEFAULT_LOG_PAGE_SIZE)
                    .min(DEFAULT_LOG_PAGE_SIZE);
                ClientSuccess::Log(Box::new(self.core.log_view(from_index, Some(limit))))
            }
            _ => return Err(ActorError::UnsupportedEffect("ServeRead request")),
        };
        self.reply(
            local_token.0,
            ReplyKind::Client,
            wire::client_response(raft_types::ClientResponse::Success(result)),
        )
    }

    fn flush_storage(&mut self) -> Result<(), ActorError> {
        while let Some((id, batch)) = self.persists.pop_front() {
            match self.storage.try_persist(id, batch) {
                Ok(()) => self.log("storage_submitted", json!({ "effect_id": id })),
                Err(SubmitError::Full(submission)) => {
                    self.persists.push_front(submission);
                    break;
                }
                Err(SubmitError::Closed(_)) => return Err(ActorError::WorkerDisconnected),
            }
        }
        Ok(())
    }

    fn launch_rpcs(&mut self) {
        while self.rpc_tasks.len() < self.config.limits.actor_channel_capacity {
            let ready = self
                .outbox
                .iter()
                .position(|rpc| !self.active_peers.contains(&rpc.peer));
            let Some(rpc) = ready.and_then(|index| self.outbox.remove(index)) else {
                break;
            };
            self.active_peers.insert(rpc.peer.clone());
            self.log(
                "rpc_started",
                json!({
                    "rpc_id": rpc.rpc_id,
                    "peer_id": rpc.peer,
                    "rpc_kind": rpc_name(&rpc.message),
                    "sent_term": rpc.term,
                    "timer_generation": rpc.generation,
                }),
            );
            self.rpc_tasks
                .spawn(rpc.send(self.config.limits.max_frame_bytes));
        }
    }

    fn logical_time(&self, now: Instant) -> LogicalTime {
        LogicalTime(
            u64::try_from(now.saturating_duration_since(self.epoch).as_millis())
                .unwrap_or(u64::MAX),
        )
    }

    fn arm_timer(
        &mut self,
        kind: TimerKind,
        generation: TimerGeneration,
        delay: Millis,
        now: Instant,
    ) -> Result<(), ActorError> {
        let deadline = deadline_after(now, delay, "timer")?;
        *self.timer_slot(kind) = Some(Timer {
            kind,
            generation,
            deadline,
        });
        self.log(
            "timer_armed",
            json!({
                "timer_kind": timer_name(kind),
                "timer_generation": generation,
                "delay_ms": delay,
            }),
        );
        Ok(())
    }

    fn timer_slot(&mut self, kind: TimerKind) -> &mut Option<Timer> {
        match kind {
            TimerKind::Election => &mut self.election,
            TimerKind::Heartbeat => &mut self.heartbeat,
        }
    }

    fn next_timer(&self) -> Option<Timer> {
        [self.election, self.heartbeat]
            .into_iter()
            .flatten()
            .min_by_key(|timer| timer.deadline)
    }
}

async fn drain_storage(storage: StorageWorker, node_id: &NodeId) -> Result<(), ActorError> {
    let mut first_error = None;
    for event in storage.shutdown().await? {
        if let Some(error) = log_storage_completion(node_id, &event, true) {
            first_error.get_or_insert_with(|| error.clone());
        }
    }
    first_error.map_or(Ok(()), |error| Err(error.into()))
}

fn log_storage_completion<'a>(
    node_id: &NodeId,
    event: &'a RaftEvent,
    during_shutdown: bool,
) -> Option<&'a StorageError> {
    let RaftEvent::Persisted { effect_id, result } = event else {
        return None;
    };
    let error = result.as_ref().err();
    logs::emit(
        node_id,
        "storage_completed",
        json!({
            "effect_id": effect_id,
            "during_shutdown": during_shutdown,
            "error": error.map(ToString::to_string),
        }),
    );
    error
}

fn timer_name(kind: TimerKind) -> &'static str {
    match kind {
        TimerKind::Election => "election",
        TimerKind::Heartbeat => "heartbeat",
    }
}

fn rpc_name(request: &RpcRequest) -> &'static str {
    match request {
        RpcRequest::Vote(_) => "request_vote",
        RpcRequest::Append(_) => "append_entries",
        RpcRequest::Snapshot(_) => "install_snapshot",
    }
}

fn deadline_after(now: Instant, delay: Millis, label: &'static str) -> Result<Instant, ActorError> {
    now.checked_add(Duration::from_millis(delay.0))
        .ok_or(ActorError::Deadline(label))
}

async fn wait_until(deadline: Option<Instant>) {
    if let Some(deadline) = deadline {
        tokio::time::sleep_until(deadline.into()).await;
    } else {
        pending::<()>().await;
    }
}
