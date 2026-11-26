mod reads;
mod snapshots;

use super::*;
use raft_storage::{Fault, MemoryStorage, Storage};
use raft_transport::{
    codec::WIRE_VERSION,
    protocol::{RequestEnvelope, ResponseResult},
};
use raft_types::{
    ClientCommand, ClientResponse, EffectId, LeaderHint, LogIndex, Operation, PersistBatch,
    ReadContext, RequestKey, Role, RpcResponse, StorageReceipt, StructuredEvent, VoteRequest,
    VoteResponse,
};
use std::net::SocketAddr;
use tokio::{task::JoinHandle, time::timeout};

type TestResult = Result<(), Box<dyn std::error::Error + Send + Sync>>;
const WAIT: Duration = Duration::from_secs(3);

fn config() -> Result<NodeConfig, ConfigError> {
    NodeConfig::from_json(include_bytes!("../../../../configs/node.example.json"))
}

async fn memory(config: &NodeConfig) -> Result<(StorageWorker, RecoveredState), WorkerError> {
    let initial = config.initial_configuration.clone();
    StorageWorker::start(config.limits.actor_channel_capacity, move || {
        Ok(MemoryStorage::new(initial))
    })
    .await
}

fn ping() -> Request {
    Request::Execute {
        key: RequestKey {
            client_id: "client".into(),
            request_id: "1".into(),
        },
        command: ClientCommand::Single(Operation::Ping {}),
    }
}

async fn exchange(address: SocketAddr, request: Request) -> Result<Response, TransportError> {
    let envelope = RequestEnvelope {
        version: WIRE_VERSION,
        id: "wire-id".into(),
        request,
    };
    Ok(send_async(
        &address.to_string(),
        &envelope,
        Instant::now() + WAIT,
        1_048_576,
    )
    .await?
    .response)
}

struct Script<F> {
    step: F,
    addresses: BTreeMap<NodeId, String>,
    status: CoreStatus,
}

impl<F: FnMut(RaftEvent) -> Vec<Effect>> EventCore for Script<F> {
    fn step(&mut self, event: RaftEvent) -> Vec<Effect> {
        (self.step)(event)
    }

    fn address(&self, peer: &NodeId) -> Result<Option<String>, ActorError> {
        Ok(self.addresses.get(peer).cloned())
    }

    fn status(&self) -> Result<CoreStatus, LogError> {
        Ok(self.status.clone())
    }

    fn log_view(&self, _from_index: Option<LogIndex>, _limit: Option<u64>) -> raft_types::LogView {
        raft_types::LogView {
            term: self.status.term,
            leader_id: self.status.leader_hint.leader_id.clone(),
            commit_index: self.status.commit_index,
            last_applied: self.status.last_applied,
            snapshot_meta: None,
            entries: Vec::new(),
            next_from: None,
        }
    }
}

fn follower_status(config: &NodeConfig) -> CoreStatus {
    CoreStatus {
        role: Role::Follower,
        term: Term(0),
        leader_hint: LeaderHint::default(),
        effective_configuration: config.initial_configuration.clone(),
        committed_configuration: config.initial_configuration.clone(),
        commit_index: LogIndex(0),
        last_applied: LogIndex(0),
        staged_learners: Vec::new(),
    }
}

fn actor<F: FnMut(RaftEvent) -> Vec<Effect>>(
    config: NodeConfig,
    storage: StorageWorker,
    step: F,
) -> Actor<Script<F>> {
    let status = follower_status(&config);
    Actor::new(
        config,
        Script {
            step,
            addresses: BTreeMap::new(),
            status,
        },
        KvStateMachine::default(),
        storage,
        Instant::now(),
    )
}

async fn start<C: EventCore + Send + 'static>(
    actor: Actor<C>,
) -> std::io::Result<(SocketAddr, JoinHandle<Result<(), ActorError>>)> {
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let address = listener.local_addr()?;
    Ok((address, tokio::spawn(actor.serve(listener, pending()))))
}

async fn next(
    events: &mut mpsc::UnboundedReceiver<RaftEvent>,
) -> Result<RaftEvent, Box<dyn std::error::Error + Send + Sync>> {
    Ok(timeout(WAIT, events.recv()).await?.ok_or("missing event")?)
}

fn not_leader(local_token: LocalToken) -> Effect {
    Effect::ReplyClient {
        local_token,
        response: ClientResponse::NotLeader(LeaderHint::default()),
    }
}

fn vote_request(node_id: NodeId) -> VoteRequest {
    VoteRequest {
        term: Term(2),
        candidate_id: node_id,
        last_log_index: LogIndex(0),
        last_log_term: Term(0),
    }
}

#[tokio::test]
async fn real_core_routes_tcp_client_request_and_rejects_invalid_identity() -> TestResult {
    let config = config()?;
    let (storage, recovered) = memory(&config).await?;
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let address = listener.local_addr()?;
    let delay = Millis(config.timing.election_max_ms);
    let (stop, shutdown) = oneshot::channel();
    let server = tokio::spawn(serve_node_until(
        listener,
        config,
        storage,
        recovered,
        delay,
        async {
            let _ = shutdown.await;
        },
    ));
    let invalid = Request::Execute {
        key: RequestKey {
            client_id: "client".into(),
            request_id: "01".into(),
        },
        command: ClientCommand::Single(Operation::Ping {}),
    };
    assert!(
        matches!(exchange(address, invalid).await?, Response::Error { error }
        if error.code == ErrorCode::InvalidRequest && error.outcome == Outcome::NotSubmitted)
    );
    assert!(matches!(
        exchange(address, ping()).await?,
        Response::NotLeader {
            retryable: true,
            ..
        }
    ));
    stop.send(()).map_err(|()| "shutdown receiver dropped")?;
    timeout(WAIT, server).await???;
    Ok(())
}

#[tokio::test]
async fn wire_id_reuse_on_distinct_connections_routes_each_rpc_reply() -> TestResult {
    let config = config()?;
    let (storage, _) = memory(&config).await?;
    let (tx, mut events) = mpsc::unbounded_channel();
    let actor = actor(config, storage, move |event| {
        let _ = tx.send(event.clone());
        match event {
            RaftEvent::RpcReceived {
                rpc_id,
                message: RpcRequest::Vote(request),
                ..
            } => {
                vec![Effect::ReplyRpc {
                    rpc_id,
                    response: RpcResponse::Vote(VoteResponse {
                        term: request.term,
                        vote_granted: request.candidate_id.as_ref() == "candidate-a",
                    }),
                }]
            }
            _ => Vec::new(),
        }
    });
    let (address, server) = start(actor).await?;
    let a = NodeId::try_from("candidate-a".to_owned())?;
    let b = NodeId::try_from("candidate-b".to_owned())?;
    let (first, second) = tokio::join!(
        exchange(address, Request::RequestVote(vote_request(a.clone()))),
        exchange(address, Request::RequestVote(vote_request(b.clone()))),
    );
    assert!(matches!(
        first?,
        Response::Ok {
            result: ResponseResult::Vote(VoteResponse {
                vote_granted: true,
                ..
            })
        }
    ));
    assert!(matches!(
        second?,
        Response::Ok {
            result: ResponseResult::Vote(VoteResponse {
                vote_granted: false,
                ..
            })
        }
    ));
    let RaftEvent::RpcReceived {
        rpc_id: id1,
        from: from1,
        ..
    } = next(&mut events).await?
    else {
        return Err("first vote event missing".into());
    };
    let RaftEvent::RpcReceived {
        rpc_id: id2,
        from: from2,
        ..
    } = next(&mut events).await?
    else {
        return Err("second vote event missing".into());
    };
    assert_ne!(id1, id2);
    assert_eq!(BTreeSet::from([from1, from2]), BTreeSet::from([a, b]));
    server.abort();
    Ok(())
}

#[tokio::test]
async fn rearming_replaces_old_generation_and_keeps_other_timer() -> TestResult {
    let config = config()?;
    let (storage, _) = memory(&config).await?;
    let (tx, mut events) = mpsc::unbounded_channel();
    let actor = actor(config, storage, move |event| match event {
        RaftEvent::ClientReceived { local_token, .. } => vec![
            Effect::ArmTimer {
                kind: TimerKind::Election,
                generation: TimerGeneration(1),
                delay: Millis(0),
            },
            Effect::ArmTimer {
                kind: TimerKind::Election,
                generation: TimerGeneration(2),
                delay: Millis(20),
            },
            Effect::ArmTimer {
                kind: TimerKind::Heartbeat,
                generation: TimerGeneration(3),
                delay: Millis(5),
            },
            not_leader(local_token),
        ],
        event => {
            let _ = tx.send(event);
            Vec::new()
        }
    });
    let (address, server) = start(actor).await?;
    exchange(address, ping()).await?;
    assert!(matches!(
        next(&mut events).await?,
        RaftEvent::TimerFired {
            kind: TimerKind::Heartbeat,
            generation: TimerGeneration(3),
            ..
        }
    ));
    assert!(matches!(next(&mut events).await?, RaftEvent::TimerFired {
        kind: TimerKind::Election, generation: TimerGeneration(2), logical_time: LogicalTime(at),
    } if at >= 20));
    server.abort();
    Ok(())
}

#[tokio::test]
async fn expired_waiter_is_processed_before_coincident_timer_and_replaces_it() -> TestResult {
    let config = config()?;
    let (storage, _) = memory(&config).await?;
    let deadline = Instant::now() + Duration::from_millis(30);
    let (tx, mut events) = mpsc::unbounded_channel();
    let actor = actor(config, storage, move |event| {
        let _ = tx.send(event.clone());
        match event {
            RaftEvent::ClientExpired { .. } => vec![Effect::ArmTimer {
                kind: TimerKind::Heartbeat,
                generation: TimerGeneration(2),
                delay: Millis(1_000),
            }],
            _ => Vec::new(),
        }
    });
    let (reply, _receive) = oneshot::channel();
    let mut actor = actor;
    actor.waiters.insert(
        1,
        Waiter {
            kind: ReplyKind::Client,
            deadline,
            reply,
            read: None,
        },
    );
    actor.heartbeat = Some(Timer {
        kind: TimerKind::Heartbeat,
        generation: TimerGeneration(1),
        deadline,
    });
    let (requests, mut inbox) = mpsc::channel(1);
    let cancelled = Arc::new(Notify::new());
    let running = tokio::spawn(async move { actor.run(&mut inbox, &cancelled).await });

    assert!(matches!(
        next(&mut events).await?,
        RaftEvent::ClientExpired {
            local_token: LocalToken(1)
        }
    ));
    assert!(
        timeout(Duration::from_millis(30), events.recv())
            .await
            .is_err()
    );
    running.abort();
    drop(requests);
    Ok(())
}

#[tokio::test]
async fn late_core_reply_does_not_succeed_before_client_expiry_is_processed() -> TestResult {
    let config = config()?;
    let (storage, _) = memory(&config).await?;
    let mut actor = actor(config, storage, |_| Vec::new());
    let (reply, mut receive) = oneshot::channel();
    actor.waiters.insert(
        1,
        Waiter {
            kind: ReplyKind::Client,
            deadline: Instant::now(),
            reply,
            read: None,
        },
    );

    actor.reply(
        1,
        ReplyKind::Client,
        wire::client_response(ClientResponse::NotLeader(LeaderHint::default())),
    )?;
    assert!(receive.try_recv().is_err());
    actor.expire_waiters()?;
    assert!(matches!(
        timeout(WAIT, receive).await??,
        Response::Error { error } if error.code == ErrorCode::Timeout
    ));
    actor.finish(Ok(())).await?;
    Ok(())
}

#[tokio::test]
async fn election_timeout_selection_round_trips_and_arms_each_generation() -> TestResult {
    let mut config = config()?;
    config.timing.election_min_ms = 10;
    config.timing.election_max_ms = 20;
    let (storage, _) = memory(&config).await?;
    let (tx, mut events) = mpsc::unbounded_channel();
    let mut generation = 40;
    let mut actor = actor(config, storage, move |event| match event {
        RaftEvent::ClientExpired { .. } => {
            generation += 1;
            vec![Effect::SelectElectionTimeout {
                generation: TimerGeneration(generation),
            }]
        }
        RaftEvent::ElectionTimeoutSelected {
            generation, delay, ..
        } => {
            let _ = tx.send(event);
            vec![Effect::ArmTimer {
                kind: TimerKind::Election,
                generation,
                delay,
            }]
        }
        _ => Vec::new(),
    });

    let mut previous_time = LogicalTime(0);
    for generation in 41..=43 {
        let before = Instant::now();
        actor.step(RaftEvent::ClientExpired {
            local_token: LocalToken(generation),
        })?;
        let after = Instant::now();
        let RaftEvent::ElectionTimeoutSelected {
            generation: selected_generation,
            logical_time,
            delay,
        } = next(&mut events).await?
        else {
            return Err("election timeout selection missing".into());
        };
        assert_eq!(selected_generation, TimerGeneration(generation));
        assert!(logical_time >= previous_time);
        assert!((10..=20).contains(&delay.0));
        previous_time = logical_time;
        let timer = actor.election.ok_or("election timer was not armed")?;
        assert_eq!(timer.generation, selected_generation);
        assert!(timer.deadline >= before + Duration::from_millis(delay.0));
        assert!(timer.deadline <= after + Duration::from_millis(delay.0));
    }
    Ok(())
}

#[tokio::test]
async fn real_core_election_reset_selects_and_arms_a_fresh_timeout() -> TestResult {
    let mut config = config()?;
    config.timing.election_min_ms = 10;
    config.timing.election_max_ms = 20;
    let (storage, recovered) = memory(&config).await?;
    let epoch = Instant::now();
    let core = RaftCore::new(
        recovered,
        CoreConfig {
            node_id: config.node_id.clone(),
            election_timer: ElectionTimer {
                generation: TimerGeneration(0),
                deadline: LogicalTime(0),
            },
            snapshot_trigger_entries: u64::MAX,
            max_pending_membership: config.limits.max_pending_membership,
            max_membership_bytes: config.limits.membership_bytes(),
        },
    )?;
    let mut actor = Actor::new(config, core, KvStateMachine::default(), storage, epoch);

    let candidate = NodeId::try_from("node-2".to_owned())?;
    let before = Instant::now();
    actor.step(RaftEvent::RpcReceived {
        rpc_id: RpcId(1),
        from: candidate.clone(),
        message: RpcRequest::Vote(VoteRequest {
            term: Term(0),
            candidate_id: candidate,
            last_log_index: LogIndex(0),
            last_log_term: Term(0),
        }),
    })?;
    let after = Instant::now();

    let timer = actor
        .election
        .ok_or("core election reset did not arm timer")?;
    assert_eq!(timer.generation, TimerGeneration(1));
    assert!(timer.deadline >= before + Duration::from_millis(10));
    assert!(timer.deadline <= after + Duration::from_millis(20));
    Ok(())
}

struct GatedStorage {
    memory: MemoryStorage,
    started: mpsc::UnboundedSender<EffectId>,
    release: std::sync::mpsc::Receiver<()>,
}

impl Storage for GatedStorage {
    fn recover(&mut self) -> Result<RecoveredState, StorageError> {
        self.memory.recover()
    }

    fn persist(&mut self, batch: &PersistBatch) -> Result<StorageReceipt, StorageError> {
        self.started
            .send(batch.effect_id)
            .map_err(|error| StorageError::Io(error.to_string()))?;
        self.release
            .recv_timeout(WAIT)
            .map_err(|error| StorageError::Io(error.to_string()))?;
        self.memory.persist(batch)
    }
}

fn persist(id: u64) -> Effect {
    Effect::Persist {
        effect_id: EffectId(id),
        batch: PersistBatch {
            effect_id: EffectId(id),
            hard_state: None,
            truncate_from: None,
            entries: Vec::new(),
        },
    }
}

#[tokio::test]
async fn actor_retries_full_worker_in_order_and_routes_reply_after_receipts() -> TestResult {
    let mut config = config()?;
    config.limits.actor_channel_capacity = 1;
    let initial = config.initial_configuration.clone();
    let (started, mut starts) = mpsc::unbounded_channel();
    let (release, gate) = std::sync::mpsc::channel();
    let (storage, _) = StorageWorker::start(1, move || {
        Ok(GatedStorage {
            memory: MemoryStorage::new(initial),
            started,
            release: gate,
        })
    })
    .await?;
    let (tx, mut events) = mpsc::unbounded_channel();
    let mut token = None;
    let actor = actor(config, storage, move |event| {
        let _ = tx.send(event.clone());
        match event {
            RaftEvent::ClientReceived { local_token, .. } => {
                token = Some(local_token);
                vec![persist(1), persist(2)]
            }
            RaftEvent::Persisted {
                effect_id: EffectId(2),
                result: Ok(_),
            } => token.take().map(not_leader).into_iter().collect(),
            _ => Vec::new(),
        }
    });
    let (address, server) = start(actor).await?;
    let mut client = tokio::spawn(exchange(address, ping()));
    assert!(matches!(
        next(&mut events).await?,
        RaftEvent::ClientReceived { .. }
    ));
    assert_eq!(timeout(WAIT, starts.recv()).await?, Some(EffectId(1)));
    assert!(timeout(Duration::ZERO, &mut client).await.is_err());
    release.send(())?;
    assert_eq!(timeout(WAIT, starts.recv()).await?, Some(EffectId(2)));
    assert!(matches!(
        next(&mut events).await?,
        RaftEvent::Persisted {
            effect_id: EffectId(1),
            result: Ok(_)
        }
    ));
    assert!(timeout(Duration::ZERO, &mut client).await.is_err());
    release.send(())?;
    assert!(matches!(
        next(&mut events).await?,
        RaftEvent::Persisted {
            effect_id: EffectId(2),
            result: Ok(_)
        }
    ));
    assert!(matches!(
        timeout(WAIT, client).await???,
        Response::NotLeader { .. }
    ));
    server.abort();
    Ok(())
}

#[tokio::test]
async fn persistence_error_reaches_core_and_terminates_node() -> TestResult {
    let config = config()?;
    let initial = config.initial_configuration.clone();
    let (storage, _) = StorageWorker::start(1, move || {
        let mut storage = MemoryStorage::new(initial);
        storage.fail_next(Fault::Sync);
        Ok(storage)
    })
    .await?;
    let (tx, mut events) = mpsc::unbounded_channel();
    let actor = actor(config, storage, move |event| {
        let _ = tx.send(event.clone());
        match event {
            RaftEvent::ClientReceived { .. } => vec![persist(1)],
            _ => Vec::new(),
        }
    });
    let (address, server) = start(actor).await?;
    let client = tokio::spawn(exchange(address, ping()));
    assert!(matches!(
        next(&mut events).await?,
        RaftEvent::ClientReceived { .. }
    ));
    assert!(matches!(
        next(&mut events).await?,
        RaftEvent::Persisted {
            effect_id: EffectId(1),
            result: Err(_)
        }
    ));
    assert!(matches!(
        timeout(WAIT, server).await??,
        Err(ActorError::Storage(_))
    ));
    assert!(timeout(WAIT, client).await??.is_err());
    Ok(())
}

#[tokio::test]
async fn shutdown_drains_accepted_persist_and_reports_sync_failure() -> TestResult {
    for fail_sync in [false, true] {
        let mut config = config()?;
        config.limits.actor_channel_capacity = 1;
        let initial = config.initial_configuration.clone();
        let (started, mut starts) = mpsc::unbounded_channel();
        let (release, gate) = std::sync::mpsc::channel();
        let (storage, _) = StorageWorker::start(1, move || {
            let mut memory = MemoryStorage::new(initial);
            if fail_sync {
                memory.fail_next(Fault::Sync);
            }
            Ok(GatedStorage {
                memory,
                started,
                release: gate,
            })
        })
        .await?;
        let actor = actor(config, storage, |event| match event {
            RaftEvent::ClientReceived { .. } => vec![persist(1), persist(2)],
            _ => Vec::new(),
        });
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let address = listener.local_addr()?;
        let (stop, shutdown) = oneshot::channel();
        let server = tokio::spawn(actor.serve(listener, async {
            let _ = shutdown.await;
        }));
        let client = tokio::spawn(exchange(address, ping()));
        assert_eq!(timeout(WAIT, starts.recv()).await?, Some(EffectId(1)));
        stop.send(()).map_err(|()| "shutdown receiver dropped")?;

        // The listener closes while the accepted write is still gated.
        assert!(timeout(WAIT, client).await??.is_err());
        assert!(
            timeout(WAIT, tokio::net::TcpStream::connect(address))
                .await?
                .is_err()
        );
        assert!(!server.is_finished());
        release.send(())?;

        let result = timeout(WAIT, server).await??;
        if fail_sync {
            assert!(matches!(result, Err(ActorError::Storage(_))));
        } else {
            result?;
        }
        assert_eq!(timeout(WAIT, starts.recv()).await?, None);
    }
    Ok(())
}

#[tokio::test]
async fn core_log_effect_does_not_interrupt_client_reply() -> TestResult {
    let config = config()?;
    let (storage, _) = memory(&config).await?;
    let fields = StructuredEvent {
        event: "election_started".into(),
        node_id: config.node_id.clone(),
        status: CoreStatus {
            role: Role::Candidate,
            term: Term(1),
            ..follower_status(&config)
        },
    };
    let actor = actor(config, storage, move |event| match event {
        RaftEvent::ClientReceived { local_token, .. } => vec![
            Effect::EmitEvent {
                structured_fields: fields.clone(),
            },
            not_leader(local_token),
        ],
        _ => Vec::new(),
    });
    let (address, server) = start(actor).await?;
    assert!(matches!(
        exchange(address, ping()).await?,
        Response::NotLeader { .. }
    ));
    server.abort();
    Ok(())
}

#[tokio::test]
async fn admin_tcp_keeps_request_identity_and_routes_out_of_order_replies() -> TestResult {
    use raft_types::{ClientSuccess, ConfigurationChange, Member};

    let config = config()?;
    let (storage, _) = memory(&config).await?;
    let learner = NodeId::try_from("node-5".to_owned())?;
    let removed = config.node_id.clone();
    let mut pending = Vec::new();
    let (tx, mut events) = mpsc::unbounded_channel();
    let initial = config.initial_configuration.clone();
    let actor = actor(config, storage, move |event| {
        let RaftEvent::ClientReceived {
            local_token,
            key,
            request,
            ..
        } = event
        else {
            return Vec::new();
        };
        let (index, voters) = match &request {
            ClientRequest::ChangeMembership(ConfigurationChange::Add { member }) => {
                let mut voters = initial.voters.clone();
                voters.insert(member.node_id.clone(), member.address.clone());
                (LogIndex(10), voters)
            }
            ClientRequest::ChangeMembership(ConfigurationChange::Remove { node_id }) => {
                let mut voters = initial.voters.clone();
                voters.remove(node_id);
                (LogIndex(11), voters)
            }
            _ => return Vec::new(),
        };
        let _ = tx.send((key, request));
        pending.push(Effect::ReplyClient {
            local_token,
            response: ClientResponse::Success(ClientSuccess::Configuration(
                raft_types::Configuration { index, voters },
            )),
        });
        if pending.len() == 2 {
            return pending.drain(..).rev().collect();
        }
        Vec::new()
    });
    let (address, server) = start(actor).await?;
    let add_key = RequestKey {
        client_id: "join-admin".into(),
        request_id: "19".into(),
    };
    let remove_key = RequestKey {
        client_id: "remove-admin".into(),
        request_id: "23".into(),
    };
    let target = "node-5:7000".to_owned();
    let (add, remove) = tokio::join!(
        exchange(
            address,
            Request::AddMember {
                key: add_key.clone(),
                node_id: learner.clone(),
                address: target.clone()
            }
        ),
        exchange(
            address,
            Request::RemoveMember {
                key: remove_key.clone(),
                node_id: removed.clone()
            }
        ),
    );
    assert!(
        matches!(add?, Response::Ok { result: ResponseResult::Client(ClientSuccess::Configuration(config)) }
        if config.index == LogIndex(10) && config.voters.get(&learner) == Some(&target))
    );
    assert!(
        matches!(remove?, Response::Ok { result: ResponseResult::Client(ClientSuccess::Configuration(config)) }
        if config.index == LogIndex(11) && !config.voters.contains_key(&removed))
    );
    let received = [
        timeout(WAIT, events.recv()).await?,
        timeout(WAIT, events.recv()).await?,
    ];
    assert!(received.contains(&Some((
        add_key,
        ClientRequest::ChangeMembership(ConfigurationChange::Add {
            member: Member {
                node_id: learner,
                address: target
            },
        })
    ))));
    assert!(received.contains(&Some((
        remove_key,
        ClientRequest::ChangeMembership(ConfigurationChange::Remove { node_id: removed })
    ))));
    server.abort();
    Ok(())
}

#[tokio::test]
async fn outbound_rpc_preserves_term_generation_and_serializes_each_peer() -> TestResult {
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let peer_address = listener.local_addr()?.to_string();
    let gate = Arc::new(Notify::new());
    let release = Arc::clone(&gate);
    let (tx, mut received) = mpsc::unbounded_channel();
    let peer_server = tokio::spawn(serve(
        listener,
        ListenerOptions {
            max_frame_bytes: 1_048_576,
            max_connections: 2,
            request_timeout: WAIT,
        },
        move |envelope, _, _| {
            let gate = Arc::clone(&gate);
            let _ = tx.send(envelope.id.clone());
            async move {
                if envelope.id == "raft-7" {
                    gate.notified().await;
                    Response::Ok {
                        result: ResponseResult::Vote(VoteResponse {
                            term: Term(3),
                            vote_granted: false,
                        }),
                    }
                } else {
                    Response::NotLeader {
                        leader_id: None,
                        leader_address: None,
                        retryable: true,
                    }
                }
            }
        },
    ));
    let mut config = config()?;
    config.timing.rpc_timeout_ms = 1500;
    let node_id = config.node_id.clone();
    let (storage, _) = memory(&config).await?;
    let peer = NodeId::try_from("peer".to_owned())?;
    let target = peer.clone();
    let (tx, mut events) = mpsc::unbounded_channel();
    let mut actor = actor(config, storage, move |event| match event {
        RaftEvent::ClientReceived { local_token, .. } => {
            let mut effects: Vec<_> = [7, 8]
                .into_iter()
                .map(|id| Effect::SendRpc {
                    rpc_id: RpcId(id),
                    peer: target.clone(),
                    message: RpcRequest::Vote(vote_request(node_id.clone())),
                    term: Term(2),
                    generation: TimerGeneration(id + 10),
                })
                .collect();
            effects.push(not_leader(local_token));
            effects
        }
        event => {
            let _ = tx.send(event);
            Vec::new()
        }
    });
    actor.core.addresses.insert(peer.clone(), peer_address);
    let (address, server) = start(actor).await?;
    exchange(address, ping()).await?;
    assert_eq!(
        timeout(WAIT, received.recv()).await?.as_deref(),
        Some("raft-7")
    );
    assert!(
        timeout(Duration::from_millis(30), received.recv())
            .await
            .is_err()
    );
    release.notify_one();
    assert!(matches!(next(&mut events).await?, RaftEvent::RpcCompleted {
        rpc_id: RpcId(7), peer: actual, sent_term: Term(2), generation: TimerGeneration(17),
        result: Ok(RpcResponse::Vote(VoteResponse { term: Term(3), vote_granted: false })),
    } if actual == peer));
    assert_eq!(
        timeout(WAIT, received.recv()).await?.as_deref(),
        Some("raft-8")
    );
    assert!(matches!(next(&mut events).await?, RaftEvent::RpcCompleted {
        rpc_id: RpcId(8), peer: actual, sent_term: Term(2), generation: TimerGeneration(18),
        result: Err(TransportError::InvalidFrame(_)),
    } if actual == peer));
    server.abort();
    peer_server.abort();
    Ok(())
}

#[test]
fn rpc_started_fields_include_append_read_context_and_queue_wait() -> TestResult {
    let enqueued_at = Instant::now();
    let peer = NodeId::try_from("peer".to_owned())?;
    let rpc = Outbound {
        rpc_id: RpcId(17),
        peer,
        message: RpcRequest::Append(raft_types::AppendRequest {
            term: Term(3),
            leader_id: NodeId::try_from("leader".to_owned())?,
            prev_log_index: LogIndex(0),
            prev_log_term: Term(0),
            entries: Vec::new(),
            leader_commit: LogIndex(0),
            read_context: Some(ReadContext(42)),
        }),
        term: Term(3),
        generation: TimerGeneration(8),
        enqueued_at,
        deadline: enqueued_at + WAIT,
        address: None,
    };

    assert_eq!(
        rpc_started_fields(&rpc, enqueued_at + Duration::from_millis(7)),
        json!({
            "rpc_id": RpcId(17),
            "peer_id": "peer",
            "rpc_kind": "append_entries",
            "sent_term": Term(3),
            "timer_generation": TimerGeneration(8),
            "read_context": 42,
            "queue_wait_ms": 7,
        })
    );
    let RpcRequest::Append(mut append) = rpc.message else {
        return Err("expected append request".into());
    };
    append.read_context = None;
    let heartbeat = Outbound {
        message: RpcRequest::Append(append),
        ..rpc
    };
    assert_eq!(
        rpc_started_fields(&heartbeat, enqueued_at + Duration::from_millis(3)).get("read_context"),
        Some(&Value::Null),
    );
    Ok(())
}

#[tokio::test]
async fn cancelled_and_expired_waiters_notify_core_and_release_capacity() -> TestResult {
    let mut config = config()?;
    config.limits.actor_channel_capacity = 1;
    let (storage, _) = memory(&config).await?;
    let (tx, mut events) = mpsc::unbounded_channel();
    let mut actor = actor(config, storage, move |event| {
        let _ = tx.send(event);
        Vec::new()
    });
    let (requests, mut inbox) = mpsc::channel(1);
    let cancelled = Arc::new(Notify::new());
    let ingress = Ingress {
        requests,
        cancelled: Arc::clone(&cancelled),
    };
    let server = tokio::spawn(async move { actor.run(&mut inbox, &cancelled).await });
    let handle = ingress.clone();
    let client = tokio::spawn(async move { handle.request(ping(), Instant::now() + WAIT).await });
    let RaftEvent::ClientReceived {
        local_token: first, ..
    } = next(&mut events).await?
    else {
        return Err("first client was not admitted".into());
    };
    client.abort();
    assert!(
        matches!(next(&mut events).await?, RaftEvent::ClientExpired { local_token } if local_token == first)
    );

    let handle = ingress.clone();
    let client = tokio::spawn(async move {
        handle
            .request(ping(), Instant::now() + Duration::from_millis(100))
            .await
    });
    let RaftEvent::ClientReceived {
        local_token: second,
        ..
    } = next(&mut events).await?
    else {
        return Err("second client was not admitted".into());
    };
    assert_ne!(first, second);
    assert!(
        matches!(timeout(WAIT, client).await??, Response::Error { error }
        if error.code == ErrorCode::Timeout && error.outcome == Outcome::Unknown)
    );
    assert!(
        matches!(next(&mut events).await?, RaftEvent::ClientExpired { local_token } if local_token == second)
    );
    server.abort();
    Ok(())
}

#[tokio::test]
async fn full_ingress_rejects_before_proposal() -> TestResult {
    let (requests, _inbox) = mpsc::channel(1);
    let ingress = Ingress {
        requests,
        cancelled: Arc::new(Notify::new()),
    };
    let (reply, _receiver) = oneshot::channel();
    let deadline = Instant::now() + WAIT;
    ingress
        .requests
        .try_send(Inbound {
            request: ping(),
            deadline,
            reply,
        })
        .map_err(|_| "empty queue rejected first request")?;
    assert!(
        matches!(ingress.request(ping(), deadline).await, Response::Error { error }
        if error.code == ErrorCode::Busy && error.outcome == Outcome::NotSubmitted)
    );
    Ok(())
}

#[tokio::test]
async fn unavailable_effect_stops_actor_without_acknowledging_client() -> TestResult {
    let config = config()?;
    let (storage, _) = memory(&config).await?;
    let actor = actor(config, storage, |event| match event {
        RaftEvent::ClientReceived { local_token, .. } => vec![
            Effect::ServeRead {
                local_token,
                read_index: LogIndex(0),
                request: ClientRequest::Execute(ClientCommand::Transaction(Vec::new())),
            },
            not_leader(local_token),
        ],
        _ => Vec::new(),
    });
    let mut actor = actor;
    actor.core.status.role = Role::Leader;
    let (address, server) = start(actor).await?;
    let client = tokio::spawn(exchange(address, ping()));
    assert!(matches!(
        timeout(WAIT, server).await??,
        Err(ActorError::UnsupportedEffect(
            "ServeRead for a write request"
        ))
    ));
    assert!(timeout(WAIT, client).await??.is_err());
    Ok(())
}

#[tokio::test]
async fn committed_entries_apply_to_kv_and_report_results_to_core() -> TestResult {
    let config = config()?;
    let (storage, _) = memory(&config).await?;
    let (applied, mut applied_events) = mpsc::unbounded_channel();
    let mut token = None;
    let actor = actor(config, storage, move |event| match event {
        RaftEvent::ClientReceived { local_token, .. } => {
            token = Some(local_token);
            let entry = |index, operation| raft_types::LogEntry {
                index: LogIndex(index),
                term: Term(1),
                payload: raft_types::LogPayload::Client {
                    key: RequestKey {
                        client_id: "c".into(),
                        request_id: index.to_string(),
                    },
                    command: ClientCommand::Single(operation),
                },
            };
            vec![Effect::ApplyCommitted {
                entries: vec![
                    entry(
                        1,
                        Operation::Set {
                            key: "k".into(),
                            value: "v".into(),
                        },
                    ),
                    entry(2, Operation::Get { key: "k".into() }),
                ],
            }]
        }
        event @ RaftEvent::Applied { .. } => {
            let _ = applied.send(event);
            token.map(not_leader).into_iter().collect()
        }
        _ => Vec::new(),
    });
    let (address, _server) = start(actor).await?;
    let _ = timeout(WAIT, exchange(address, ping())).await??;
    let event = timeout(WAIT, applied_events.recv())
        .await?
        .ok_or("no applied event")?;
    let result = |index, result| raft_types::AppliedEntry {
        index: LogIndex(index),
        result: raft_types::ApplyResult::Client(raft_types::ClientResult::Single(result)),
    };
    assert_eq!(
        event,
        RaftEvent::Applied {
            through_index: LogIndex(2),
            results: vec![
                result(1, raft_types::OperationResult::Ok {}),
                result(2, raft_types::OperationResult::Value("v".into())),
            ],
        }
    );
    Ok(())
}

#[tokio::test]
async fn apply_error_stops_actor_without_reporting_partial_results() -> TestResult {
    let config = config()?;
    let (storage, _) = memory(&config).await?;
    let (applied, mut applied_events) = mpsc::unbounded_channel();
    let actor = actor(config, storage, move |event| match event {
        RaftEvent::ClientReceived { .. } => {
            let entry = |index, operation| raft_types::LogEntry {
                index: LogIndex(index),
                term: Term(1),
                payload: raft_types::LogPayload::Client {
                    key: RequestKey {
                        client_id: "c".into(),
                        request_id: index.to_string(),
                    },
                    command: ClientCommand::Single(operation),
                },
            };
            vec![Effect::ApplyCommitted {
                entries: vec![
                    entry(
                        1,
                        Operation::Set {
                            key: "k".into(),
                            value: "v".into(),
                        },
                    ),
                    entry(3, Operation::Get { key: "k".into() }),
                ],
            }]
        }
        event @ RaftEvent::Applied { .. } => {
            let _ = applied.send(event);
            Vec::new()
        }
        _ => Vec::new(),
    });
    let (address, server) = start(actor).await?;
    let client = tokio::spawn(exchange(address, ping()));
    assert!(matches!(
        timeout(WAIT, server).await??,
        Err(ActorError::Apply(ApplyError::OutOfOrder {
            expected: LogIndex(2),
            got: LogIndex(3),
        }))
    ));
    assert!(timeout(WAIT, client).await??.is_err());
    assert!(applied_events.try_recv().is_err());
    Ok(())
}

#[tokio::test]
async fn invalid_transaction_never_reaches_core() -> TestResult {
    let config = config()?;
    let (storage, _) = memory(&config).await?;
    let (received, mut events) = mpsc::unbounded_channel();
    let actor = actor(config, storage, move |event| {
        let _ = received.send(event);
        Vec::new()
    });
    let (address, server) = start(actor).await?;
    let invalid = Request::Execute {
        key: RequestKey {
            client_id: "client".into(),
            request_id: "1".into(),
        },
        command: ClientCommand::Transaction(Vec::new()),
    };
    assert!(matches!(
        exchange(address, invalid).await?,
        Response::Error { error }
            if error.code == ErrorCode::InvalidRequest && error.outcome == Outcome::NotSubmitted
    ));
    server.abort();
    assert!(server.await.is_err());
    assert!(events.try_recv().is_err());
    Ok(())
}

#[tokio::test]
async fn conflicting_committed_request_stops_actor_without_completion() -> TestResult {
    use raft_types::{LogEntry, LogPayload};

    let config = config()?;
    let (storage, _) = memory(&config).await?;
    let key = RequestKey {
        client_id: "same-client".into(),
        request_id: "1".into(),
    };
    let expected = key.clone();
    let (applied, mut completions) = mpsc::unbounded_channel();
    let actor = actor(config, storage, move |event| match event {
        RaftEvent::ClientReceived { .. } => {
            let entries = [(1, "first"), (2, "different")]
                .into_iter()
                .map(|(index, value)| LogEntry {
                    index: LogIndex(index),
                    term: Term(1),
                    payload: LogPayload::Client {
                        key: key.clone(),
                        command: ClientCommand::Single(Operation::Append {
                            key: "k".into(),
                            value: value.into(),
                        }),
                    },
                })
                .collect();
            vec![Effect::ApplyCommitted { entries }]
        }
        RaftEvent::Applied { .. } => {
            let _ = applied.send(event);
            Vec::new()
        }
        _ => Vec::new(),
    });
    let (address, server) = start(actor).await?;
    let client = tokio::spawn(exchange(address, ping()));
    assert!(matches!(
        timeout(WAIT, server).await??,
        Err(ActorError::Apply(ApplyError::RequestConflict(key))) if key == expected
    ));
    assert!(timeout(WAIT, client).await??.is_err());
    assert!(timeout(WAIT, completions.recv()).await?.is_none());
    Ok(())
}
