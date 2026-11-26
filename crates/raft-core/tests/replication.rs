//! Durability gates around replication: follower replies and leader self-counting.
use raft_core::{CoreConfig, RaftCore, election::ElectionTimer};
use raft_types::{
    AppendRequest, AppendResponse, ClientCommand, ClientRequest, Configuration, Effect, EffectId,
    HardState, LocalToken, LogEntry, LogIndex, LogPayload, LogicalTime, NodeId, Operation,
    RaftEvent, RecoveredState, RequestKey, RpcId, RpcRequest, RpcResponse, StorageReceipt, Term,
    TimerGeneration, TimerKind, VoteResponse,
};

type TestResult = Result<(), Box<dyn std::error::Error>>;

fn node(id: &str) -> Result<NodeId, raft_types::EmptyNodeId> {
    NodeId::try_from(id.to_owned())
}

fn core() -> Result<RaftCore, Box<dyn std::error::Error>> {
    let recovered = RecoveredState {
        hard_state: HardState::default(),
        snapshot: None,
        log: vec![],
        initial_configuration: Configuration {
            index: LogIndex(0),
            voters: ["n1", "n2", "n3"]
                .iter()
                .map(|id| Ok((node(id)?, format!("{id}:1"))))
                .collect::<Result<_, raft_types::EmptyNodeId>>()?,
        },
    };
    Ok(RaftCore::new(
        recovered,
        CoreConfig {
            node_id: node("n1")?,
            election_timer: ElectionTimer {
                generation: TimerGeneration(1),
                deadline: LogicalTime(10),
            },
            snapshot_trigger_entries: u64::MAX,
            max_pending_membership: 64,
            max_membership_bytes: 262_144,
        },
    )?)
}

fn core_with_log(
    log: Vec<LogEntry>,
    snapshot: Option<raft_types::RecoveredSnapshot>,
) -> Result<RaftCore, Box<dyn std::error::Error>> {
    let mut core = core()?;
    let recovered = RecoveredState {
        hard_state: HardState::default(),
        snapshot,
        log,
        initial_configuration: core.status()?.effective_configuration,
    };
    core = RaftCore::new(
        recovered,
        CoreConfig {
            node_id: node("n1")?,
            election_timer: ElectionTimer {
                generation: TimerGeneration(1),
                deadline: LogicalTime(10),
            },
            snapshot_trigger_entries: u64::MAX,
            max_pending_membership: 64,
            max_membership_bytes: 262_144,
        },
    )?;
    Ok(core)
}

fn make_ready_leader(
    core: &mut RaftCore,
    previous_end: u64,
) -> Result<Vec<Effect>, Box<dyn std::error::Error>> {
    let campaign = core.step(RaftEvent::TimerFired {
        kind: TimerKind::Election,
        generation: TimerGeneration(1),
        logical_time: LogicalTime(10),
    });
    let votes = core.step(persisted(&campaign, previous_end)?);
    let (rpc_id, generation) = votes
        .iter()
        .find_map(|effect| match effect {
            Effect::SendRpc {
                rpc_id,
                peer,
                generation,
                message: RpcRequest::Vote(_),
                ..
            } if peer.as_ref() == "n2" => Some((*rpc_id, *generation)),
            _ => None,
        })
        .ok_or("no vote request")?;
    let elected = core.step(RaftEvent::RpcCompleted {
        rpc_id,
        peer: node("n2")?,
        sent_term: Term(1),
        generation,
        result: Ok(RpcResponse::Vote(VoteResponse {
            term: Term(1),
            vote_granted: true,
        })),
    });
    let noop = core.step(persisted(&elected, previous_end + 1)?);
    let (rpc_id, generation) = noop
        .iter()
        .find_map(|effect| match effect {
            Effect::SendRpc {
                rpc_id,
                peer,
                generation,
                message: RpcRequest::Append(_),
                ..
            } if peer.as_ref() == "n2" => Some((*rpc_id, *generation)),
            _ => None,
        })
        .ok_or("no noop append")?;
    Ok(core.step(RaftEvent::RpcCompleted {
        rpc_id,
        peer: node("n2")?,
        sent_term: Term(1),
        generation,
        result: Ok(RpcResponse::Append(AppendResponse {
            term: Term(1),
            success: true,
            match_index: LogIndex(previous_end + 1),
            conflict_index: None,
            conflict_term: None,
            read_context: None,
        })),
    }))
}

fn four_voter_core() -> Result<RaftCore, Box<dyn std::error::Error>> {
    let recovered = RecoveredState {
        hard_state: HardState::default(),
        snapshot: None,
        log: vec![],
        initial_configuration: Configuration {
            index: LogIndex(0),
            voters: ["n1", "n2", "n3", "n4"]
                .iter()
                .map(|id| Ok((node(id)?, format!("{id}:1"))))
                .collect::<Result<_, raft_types::EmptyNodeId>>()?,
        },
    };
    Ok(RaftCore::new(
        recovered,
        CoreConfig {
            node_id: node("n1")?,
            election_timer: ElectionTimer {
                generation: TimerGeneration(1),
                deadline: LogicalTime(10),
            },
            snapshot_trigger_entries: u64::MAX,
            max_pending_membership: 64,
            max_membership_bytes: 262_144,
        },
    )?)
}

fn make_four_voter_leader(core: &mut RaftCore) -> TestResult {
    let campaign = core.step(RaftEvent::TimerFired {
        kind: TimerKind::Election,
        generation: TimerGeneration(1),
        logical_time: LogicalTime(10),
    });
    let campaign = core.step(persisted(&campaign, 0)?);
    let vote_rpc = |effects: &[Effect], id: &str| {
        effects.iter().find_map(|effect| match effect {
            Effect::SendRpc {
                rpc_id,
                generation,
                peer,
                message: RpcRequest::Vote(_),
                ..
            } if peer.as_ref() == id => Some((*rpc_id, *generation)),
            _ => None,
        })
    };
    let (rpc2, generation) = vote_rpc(&campaign, "n2").ok_or("missing vote for n2")?;
    let response = |rpc_id, peer: &str, granted| -> Result<RaftEvent, raft_types::EmptyNodeId> {
        Ok(RaftEvent::RpcCompleted {
            rpc_id,
            peer: node(peer)?,
            sent_term: Term(1),
            generation,
            result: Ok(RpcResponse::Vote(VoteResponse {
                term: Term(1),
                vote_granted: granted,
            })),
        })
    };
    let _ = core.step(response(rpc2, "n2", true)?);
    let (rpc3, _) = vote_rpc(&campaign, "n3").ok_or("missing vote for n3")?;
    let elected = core.step(response(rpc3, "n3", true)?);
    let noop = core.step(persisted(&elected, 1)?);
    let append_rpc = |effects: &[Effect], id: &str| {
        effects.iter().find_map(|effect| match effect {
            Effect::SendRpc {
                rpc_id,
                generation,
                peer,
                message: RpcRequest::Append(append),
                ..
            } if peer.as_ref() == id && append.read_context.is_none() => {
                Some((*rpc_id, *generation))
            }
            _ => None,
        })
    };
    for id in ["n2", "n3"] {
        let (rpc_id, generation) = append_rpc(&noop, id).ok_or("missing noop replication")?;
        let _ = core.step(RaftEvent::RpcCompleted {
            rpc_id,
            peer: node(id)?,
            sent_term: Term(1),
            generation,
            result: Ok(RpcResponse::Append(AppendResponse {
                term: Term(1),
                success: true,
                match_index: LogIndex(1),
                conflict_index: None,
                conflict_term: None,
                read_context: None,
            })),
        });
    }
    Ok(())
}

fn read_probe(
    effects: &[Effect],
    peer_id: &str,
) -> Option<(RpcId, TimerGeneration, raft_types::ReadContext)> {
    effects.iter().find_map(|effect| match effect {
        Effect::SendRpc {
            rpc_id,
            generation,
            peer,
            message: RpcRequest::Append(append),
            ..
        } if peer.as_ref() == peer_id => Some((*rpc_id, *generation, append.read_context?)),
        _ => None,
    })
}

fn read_with_timed_out_probe(
    core: &mut RaftCore,
) -> Result<(raft_types::ReadContext, RpcId), Box<dyn std::error::Error>> {
    let request = core.step(RaftEvent::ClientReceived {
        local_token: LocalToken(80),
        key: RequestKey {
            client_id: "reader".into(),
            request_id: "80".into(),
        },
        request: ClientRequest::Execute(ClientCommand::Single(Operation::Get { key: "k".into() })),
        deadline: LogicalTime(10_000),
    });
    let (rpc2, gen2, context) = read_probe(&request, "n2").ok_or("missing read probe n2")?;
    let (rpc3, gen3, _) = read_probe(&request, "n3").ok_or("missing read probe n3")?;
    assert!(read_probe(&request, "n4").is_some());
    let ack = |rpc_id, generation, peer: &str| -> Result<RaftEvent, raft_types::EmptyNodeId> {
        Ok(RaftEvent::RpcCompleted {
            rpc_id,
            peer: node(peer)?,
            sent_term: Term(1),
            generation,
            result: Ok(RpcResponse::Append(AppendResponse {
                term: Term(1),
                success: true,
                match_index: LogIndex(1),
                conflict_index: None,
                conflict_term: None,
                read_context: Some(context),
            })),
        })
    };
    let acked = core.step(ack(rpc2, gen2, "n2")?);
    assert!(
        !acked
            .iter()
            .any(|effect| matches!(effect, Effect::ServeRead { .. }))
    );
    let timeout = core.step(RaftEvent::RpcCompleted {
        rpc_id: rpc3,
        peer: node("n3")?,
        sent_term: Term(1),
        generation: gen3,
        result: Err(raft_types::TransportError::Timeout),
    });
    assert!(
        !timeout
            .iter()
            .any(|effect| matches!(effect, Effect::ServeRead { .. }))
    );
    Ok((context, rpc3))
}

#[test]
fn read_probe_is_retried_after_timeout() -> TestResult {
    let mut core = four_voter_core()?;
    make_four_voter_leader(&mut core)?;
    let (context, old_rpc) = read_with_timed_out_probe(&mut core)?;
    let heartbeat = core.step(RaftEvent::TimerFired {
        kind: TimerKind::Heartbeat,
        generation: TimerGeneration(1),
        logical_time: LogicalTime(210),
    });
    let retry = read_probe(&heartbeat, "n3").ok_or("missing retried read probe")?;
    assert_eq!(retry.2, context);
    assert_ne!(retry.0, old_rpc);
    assert!(read_probe(&heartbeat, "n2").is_none());
    assert!(read_probe(&heartbeat, "n4").is_none());
    assert!(
        !heartbeat
            .iter()
            .any(|effect| matches!(effect, Effect::ServeRead { .. }))
    );
    let repeated_heartbeat = core.step(RaftEvent::TimerFired {
        kind: TimerKind::Heartbeat,
        generation: TimerGeneration(2),
        logical_time: LogicalTime(410),
    });
    assert!(read_probe(&repeated_heartbeat, "n3").is_none());
    let completed = core.step(RaftEvent::RpcCompleted {
        rpc_id: retry.0,
        peer: node("n3")?,
        sent_term: Term(1),
        generation: retry.1,
        result: Ok(RpcResponse::Append(AppendResponse {
            term: Term(1),
            success: false,
            match_index: LogIndex(0),
            conflict_index: None,
            conflict_term: None,
            read_context: Some(context),
        })),
    });
    assert!(
        !completed
            .iter()
            .any(|effect| matches!(effect, Effect::ServeRead { .. }))
    );
    let applied = core.step(RaftEvent::Applied {
        through_index: LogIndex(1),
        results: applied_through(1),
    });
    assert!(applied.iter().any(|effect| matches!(
        effect,
        Effect::ServeRead {
            local_token: LocalToken(80),
            read_index: LogIndex(1),
            ..
        }
    )));
    Ok(())
}

#[test]
fn expired_read_probe_still_observes_a_higher_term() -> TestResult {
    let mut core = core()?;
    make_ready_leader(&mut core, 0)?;
    let read = core.step(RaftEvent::ClientReceived {
        local_token: LocalToken(81),
        key: RequestKey {
            client_id: "reader".into(),
            request_id: "81".into(),
        },
        request: ClientRequest::ClusterStatus,
        deadline: LogicalTime(10_000),
    });
    let (rpc_id, generation, context) = read_probe(&read, "n2").ok_or("missing read probe")?;
    let _ = core.step(RaftEvent::ClientExpired {
        local_token: LocalToken(81),
    });

    let response = core.step(RaftEvent::RpcCompleted {
        rpc_id,
        peer: node("n2")?,
        sent_term: Term(1),
        generation,
        result: Ok(RpcResponse::Append(AppendResponse {
            term: Term(2),
            success: false,
            match_index: LogIndex(0),
            conflict_index: None,
            conflict_term: None,
            read_context: Some(context),
        })),
    });
    assert_eq!(core.status()?.term, Term(2));
    assert!(response.iter().any(|effect| matches!(effect,
        Effect::Persist { batch, .. } if batch.hard_state.as_ref().is_some_and(|hard| hard.current_term == Term(2)))));
    assert!(
        !response
            .iter()
            .any(|effect| matches!(effect, Effect::ServeRead { .. }))
    );
    Ok(())
}

fn client_entry(index: u64, key: RequestKey, command: ClientCommand) -> LogEntry {
    LogEntry {
        index: LogIndex(index),
        term: Term(1),
        payload: LogPayload::Client { key, command },
    }
}

fn set_command(value: &str) -> ClientCommand {
    ClientCommand::Single(Operation::Set {
        key: "k".into(),
        value: value.into(),
    })
}

fn submit(core: &mut RaftCore, token: u64, key: RequestKey, command: ClientCommand) -> Vec<Effect> {
    core.step(RaftEvent::ClientReceived {
        local_token: LocalToken(token),
        key,
        request: ClientRequest::Execute(command),
        deadline: LogicalTime(10_000),
    })
}

fn conflict_response(effects: &[Effect], token: u64) -> bool {
    effects.iter().any(|effect| matches!(effect,
        Effect::ReplyClient { local_token: LocalToken(t), response: raft_types::ClientResponse::Error(error) }
            if *t == token && error.code == raft_types::ErrorCode::RequestConflict
                && error.outcome == raft_types::Outcome::NotSubmitted && !error.retryable))
}

fn applied_through(through: u64) -> Vec<raft_types::AppliedEntry> {
    (1..=through)
        .map(|index| raft_types::AppliedEntry {
            index: LogIndex(index),
            result: raft_types::ApplyResult::Noop,
        })
        .collect()
}

fn commit_client_entry(core: &mut RaftCore, index: u64) -> TestResult {
    let proposal = submit(
        core,
        index,
        RequestKey {
            client_id: "batch-test".into(),
            request_id: index.to_string(),
        },
        set_command("v"),
    );
    let (rpc_id, generation) = proposal
        .iter()
        .find_map(|effect| match effect {
            Effect::SendRpc {
                rpc_id,
                peer,
                generation,
                message: RpcRequest::Append(_),
                ..
            } if peer.as_ref() == "n2" => Some((*rpc_id, *generation)),
            _ => None,
        })
        .ok_or("no client append")?;
    let _ = core.step(persisted(&proposal, index)?);
    let _ = core.step(RaftEvent::RpcCompleted {
        rpc_id,
        peer: node("n2")?,
        sent_term: Term(1),
        generation,
        result: Ok(RpcResponse::Append(AppendResponse {
            term: Term(1),
            success: true,
            match_index: LogIndex(index),
            conflict_index: None,
            conflict_term: None,
            read_context: None,
        })),
    });
    Ok(())
}

#[test]
#[expect(clippy::too_many_lines)]
fn read_needs_fresh_correlated_quorum_after_current_term_commit() -> TestResult {
    let mut core = core()?;
    let request = ClientRequest::Execute(ClientCommand::Single(Operation::Get { key: "k".into() }));
    let read = |core: &mut RaftCore, token| {
        core.step(RaftEvent::ClientReceived {
            local_token: LocalToken(token),
            key: RequestKey {
                client_id: "reader".into(),
                request_id: token.to_string(),
            },
            request: request.clone(),
            deadline: LogicalTime(10_000),
        })
    };
    assert!(matches!(
        read(&mut core, 1).as_slice(),
        [Effect::ReplyClient {
            response: raft_types::ClientResponse::NotLeader(_),
            ..
        }]
    ));
    let committed = make_ready_leader(&mut core, 0)?;
    assert!(
        committed
            .iter()
            .any(|effect| matches!(effect, Effect::ApplyCommitted { .. }))
    );
    let first = read(&mut core, 2);
    let (rpc_id, generation, context) = first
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
        .ok_or("missing read heartbeat")?;
    assert!(
        !first
            .iter()
            .any(|effect| matches!(effect, Effect::ServeRead { .. }))
    );
    let queued = read(&mut core, 3);
    assert_eq!(queued, Vec::<Effect>::new());
    let stale = core.step(RaftEvent::RpcCompleted {
        rpc_id,
        peer: node("n2")?,
        sent_term: Term(1),
        generation,
        result: Ok(RpcResponse::Append(AppendResponse {
            term: Term(1),
            success: false,
            match_index: LogIndex(0),
            conflict_index: None,
            conflict_term: None,
            read_context: None,
        })),
    });
    assert_eq!(stale, Vec::<Effect>::new());
    let second = first
        .iter()
        .find_map(|effect| match effect {
            Effect::SendRpc {
                rpc_id,
                generation,
                peer,
                ..
            } if peer.as_ref() == "n3" => Some((*rpc_id, *generation)),
            _ => None,
        })
        .ok_or("missing second read heartbeat")?;
    let served = core.step(RaftEvent::RpcCompleted {
        rpc_id: second.0,
        peer: node("n3")?,
        sent_term: Term(1),
        generation: second.1,
        result: Ok(RpcResponse::Append(AppendResponse {
            term: Term(1),
            success: false,
            match_index: LogIndex(0),
            conflict_index: None,
            conflict_term: None,
            read_context: Some(context),
        })),
    });
    assert!(
        !served
            .iter()
            .any(|effect| matches!(effect, Effect::ServeRead { .. }))
    );
    let applied = core.step(RaftEvent::Applied {
        through_index: LogIndex(1),
        results: applied_through(1),
    });
    assert!(applied.iter().any(|effect| matches!(
        effect,
        Effect::ServeRead {
            local_token: LocalToken(2),
            read_index: LogIndex(1),
            ..
        }
    )));
    assert!(applied.iter().any(|effect| matches!(effect,
        Effect::SendRpc { message: RpcRequest::Append(append), .. }
            if append.read_context.is_some_and(|next| next != context))));
    Ok(())
}

#[test]
fn delayed_reply_from_old_read_context_cannot_serve_queued_read() -> TestResult {
    let mut core = core()?;
    make_ready_leader(&mut core, 0)?;
    let read = |core: &mut RaftCore, token| {
        core.step(RaftEvent::ClientReceived {
            local_token: LocalToken(token),
            key: RequestKey {
                client_id: "reader".into(),
                request_id: token.to_string(),
            },
            request: ClientRequest::ClusterStatus,
            deadline: LogicalTime(10_000),
        })
    };
    let first = read(&mut core, 11);
    let queued = read(&mut core, 12);
    assert_eq!(queued, []);
    let rpc_to = |effects: &[Effect], target: &str| {
        effects.iter().find_map(|effect| match effect {
            Effect::SendRpc {
                rpc_id,
                generation,
                peer,
                message: RpcRequest::Append(append),
                ..
            } if peer.as_ref() == target => Some((*rpc_id, *generation, append.read_context?)),
            _ => None,
        })
    };
    let (old_rpc, old_generation, old_context) = rpc_to(&first, "n2").ok_or("missing n2")?;
    let (finish_rpc, finish_generation, _) = rpc_to(&first, "n3").ok_or("missing n3")?;
    let authority = core.step(RaftEvent::RpcCompleted {
        rpc_id: finish_rpc,
        peer: node("n3")?,
        sent_term: Term(1),
        generation: finish_generation,
        result: Ok(RpcResponse::Append(AppendResponse {
            term: Term(1),
            success: true,
            match_index: LogIndex(0),
            conflict_index: None,
            conflict_term: None,
            read_context: Some(old_context),
        })),
    });
    assert!(!authority.iter().any(|effect| matches!(
        effect,
        Effect::ServeRead {
            local_token: LocalToken(11),
            ..
        }
    )));
    let first_served = core.step(RaftEvent::Applied {
        through_index: LogIndex(1),
        results: applied_through(1),
    });
    assert!(first_served.iter().any(|effect| matches!(
        effect,
        Effect::ServeRead {
            local_token: LocalToken(11),
            read_index: LogIndex(1),
            ..
        }
    )));
    let new_context = first_served
        .iter()
        .find_map(|effect| match effect {
            Effect::SendRpc {
                message: RpcRequest::Append(append),
                ..
            } => append.read_context,
            _ => None,
        })
        .ok_or("missing next read context")?;
    assert_ne!(new_context, old_context);

    let delayed = core.step(RaftEvent::RpcCompleted {
        rpc_id: old_rpc,
        peer: node("n2")?,
        sent_term: Term(1),
        generation: old_generation,
        result: Ok(RpcResponse::Append(AppendResponse {
            term: Term(1),
            success: true,
            match_index: LogIndex(0),
            conflict_index: None,
            conflict_term: None,
            read_context: Some(old_context),
        })),
    });
    assert!(!delayed.iter().any(|effect| matches!(
        effect,
        Effect::ServeRead {
            local_token: LocalToken(12),
            ..
        }
    )));
    Ok(())
}

#[test]
fn read_barrier_covers_commit_while_multiple_apply_batches_are_pending() -> TestResult {
    let mut core = core()?;
    make_ready_leader(&mut core, 0)?;
    let read = core.step(RaftEvent::ClientReceived {
        local_token: LocalToken(30),
        key: RequestKey {
            client_id: "reader".into(),
            request_id: "30".into(),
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
        .ok_or("missing read round")?;
    commit_client_entry(&mut core, 2)?;
    commit_client_entry(&mut core, 3)?;
    assert_eq!(core.status()?.commit_index, LogIndex(3));
    assert_eq!(core.status()?.last_applied, LogIndex(0));
    let served = core.step(RaftEvent::RpcCompleted {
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
        !served
            .iter()
            .any(|effect| matches!(effect, Effect::ServeRead { .. }))
    );
    assert_eq!(core.status()?.last_applied, LogIndex(0));
    let ready = core.step(RaftEvent::Applied {
        through_index: LogIndex(1),
        results: applied_through(1),
    });
    assert!(ready.iter().any(|effect| matches!(
        effect,
        Effect::ServeRead {
            local_token: LocalToken(30),
            read_index: LogIndex(1),
            ..
        }
    )));
    Ok(())
}

#[test]
#[expect(clippy::too_many_lines)]
fn duplicate_read_reply_from_one_voter_counts_once() -> TestResult {
    let configuration = Configuration {
        index: LogIndex(0),
        voters: ["n1", "n2", "n3", "n4", "n5"]
            .iter()
            .map(|id| Ok((node(id)?, format!("{id}:1"))))
            .collect::<Result<_, raft_types::EmptyNodeId>>()?,
    };
    let mut core = RaftCore::new(
        RecoveredState {
            hard_state: HardState::default(),
            snapshot: None,
            log: vec![],
            initial_configuration: configuration,
        },
        CoreConfig {
            node_id: node("n1")?,
            election_timer: ElectionTimer {
                generation: TimerGeneration(1),
                deadline: LogicalTime(10),
            },
            snapshot_trigger_entries: u64::MAX,
            max_pending_membership: 64,
            max_membership_bytes: 262_144,
        },
    )?;
    let campaign = core.step(RaftEvent::TimerFired {
        kind: TimerKind::Election,
        generation: TimerGeneration(1),
        logical_time: LogicalTime(10),
    });
    let votes = core.step(persisted(&campaign, 0)?);
    let vote_rpcs: Vec<_> = votes
        .iter()
        .filter_map(|effect| match effect {
            Effect::SendRpc {
                rpc_id,
                generation,
                peer,
                message: RpcRequest::Vote(_),
                ..
            } if peer.as_ref() == "n2" || peer.as_ref() == "n3" => {
                Some((*rpc_id, *generation, peer.clone()))
            }
            _ => None,
        })
        .collect();
    let mut became_leader = Vec::new();
    for (rpc_id, generation, peer) in vote_rpcs {
        became_leader = core.step(RaftEvent::RpcCompleted {
            rpc_id,
            peer,
            sent_term: Term(1),
            generation,
            result: Ok(RpcResponse::Vote(VoteResponse {
                term: Term(1),
                vote_granted: true,
            })),
        });
    }
    let ready = core.step(persisted(&became_leader, 1)?);
    for id in ["n2", "n3"] {
        let (rpc_id, generation) = ready
            .iter()
            .find_map(|effect| match effect {
                Effect::SendRpc {
                    rpc_id,
                    generation,
                    peer,
                    message: RpcRequest::Append(append),
                    ..
                } if peer.as_ref() == id && append.read_context.is_none() => {
                    Some((*rpc_id, *generation))
                }
                _ => None,
            })
            .ok_or("missing noop replication")?;
        let _ = core.step(RaftEvent::RpcCompleted {
            rpc_id,
            peer: node(id)?,
            sent_term: Term(1),
            generation,
            result: Ok(RpcResponse::Append(AppendResponse {
                term: Term(1),
                success: true,
                match_index: LogIndex(1),
                conflict_index: None,
                conflict_term: None,
                read_context: None,
            })),
        });
    }
    let request = core.step(RaftEvent::ClientReceived {
        local_token: LocalToken(40),
        key: RequestKey {
            client_id: "reader".into(),
            request_id: "40".into(),
        },
        request: ClientRequest::ClusterStatus,
        deadline: LogicalTime(10_000),
    });
    let find_rpc = |effects: &[Effect], id: &str| {
        effects.iter().find_map(|effect| match effect {
            Effect::SendRpc {
                rpc_id,
                generation,
                peer,
                message: RpcRequest::Append(append),
                ..
            } if peer.as_ref() == id => Some((*rpc_id, *generation, append.read_context?)),
            _ => None,
        })
    };
    let (rpc2, generation2, context) = find_rpc(&request, "n2").ok_or("missing n2")?;
    let read_reply = |rpc_id, peer: &str| -> Result<RaftEvent, raft_types::EmptyNodeId> {
        Ok(RaftEvent::RpcCompleted {
            rpc_id,
            peer: node(peer)?,
            sent_term: Term(1),
            generation: generation2,
            result: Ok(RpcResponse::Append(AppendResponse {
                term: Term(1),
                success: true,
                match_index: LogIndex(0),
                conflict_index: None,
                conflict_term: None,
                read_context: Some(context),
            })),
        })
    };
    let first = core.step(read_reply(rpc2, "n2")?);
    assert!(
        !first
            .iter()
            .any(|effect| matches!(effect, Effect::ServeRead { .. }))
    );
    let duplicate = core.step(read_reply(rpc2, "n2")?);
    assert!(
        !duplicate
            .iter()
            .any(|effect| matches!(effect, Effect::ServeRead { .. }))
    );
    let (rpc3, _, _) = find_rpc(&request, "n3").ok_or("missing n3")?;
    let authority = core.step(read_reply(rpc3, "n3")?);
    assert!(
        !authority
            .iter()
            .any(|effect| matches!(effect, Effect::ServeRead { .. }))
    );
    let quorum = core.step(RaftEvent::Applied {
        through_index: LogIndex(1),
        results: applied_through(1),
    });
    assert!(quorum.iter().any(|effect| matches!(
        effect,
        Effect::ServeRead {
            local_token: LocalToken(40),
            ..
        }
    )));
    Ok(())
}

#[test]
fn expiring_active_read_starts_queued_round_with_new_context() -> TestResult {
    let mut core = core()?;
    make_ready_leader(&mut core, 0)?;
    let read = |core: &mut RaftCore, token| {
        core.step(RaftEvent::ClientReceived {
            local_token: LocalToken(token),
            key: RequestKey {
                client_id: "reader".into(),
                request_id: token.to_string(),
            },
            request: ClientRequest::ClusterStatus,
            deadline: LogicalTime(10_000),
        })
    };
    let first = read(&mut core, 51);
    assert_eq!(read(&mut core, 52), []);
    let rpc = first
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
    let quorum = core.step(RaftEvent::RpcCompleted {
        rpc_id: rpc.0,
        peer: node("n2")?,
        sent_term: Term(1),
        generation: rpc.1,
        result: Ok(RpcResponse::Append(AppendResponse {
            term: Term(1),
            success: true,
            match_index: LogIndex(0),
            conflict_index: None,
            conflict_term: None,
            read_context: Some(rpc.2),
        })),
    });
    assert!(
        !quorum
            .iter()
            .any(|effect| matches!(effect, Effect::ServeRead { .. }))
    );
    let context = |effects: &[Effect]| {
        effects.iter().find_map(|effect| match effect {
            Effect::SendRpc {
                message: RpcRequest::Append(append),
                ..
            } => append.read_context,
            _ => None,
        })
    };
    let old_context = rpc.2;
    let next = core.step(RaftEvent::ClientExpired {
        local_token: LocalToken(51),
    });
    let next_context = context(&next).ok_or("queued read did not start")?;
    assert_ne!(old_context, next_context);
    assert!(!next.iter().any(|effect| matches!(
        effect,
        Effect::ServeRead {
            local_token: LocalToken(51),
            ..
        }
    )));
    Ok(())
}

#[test]
fn losing_leadership_releases_write_waiter_with_unknown_without_undoing_proposal() -> TestResult {
    let mut core = core()?;
    make_ready_leader(&mut core, 0)?;
    let proposal = submit(
        &mut core,
        61,
        RequestKey {
            client_id: "writer".into(),
            request_id: "61".into(),
        },
        set_command("v"),
    );
    assert!(
        proposal
            .iter()
            .any(|effect| matches!(effect, Effect::Persist { .. }))
    );
    let effects = core.step(RaftEvent::RpcReceived {
        rpc_id: RpcId(900),
        from: node("n2")?,
        message: RpcRequest::Append(AppendRequest {
            term: Term(2),
            leader_id: node("n2")?,
            prev_log_index: LogIndex(1),
            prev_log_term: Term(1),
            entries: Vec::new(),
            leader_commit: LogIndex(0),
            read_context: None,
        }),
    });
    assert!(effects.iter().any(|effect| matches!(effect,
        Effect::ReplyClient {
            local_token: LocalToken(61),
            response: raft_types::ClientResponse::Error(error),
        } if error.outcome == raft_types::Outcome::Unknown)));
    assert!(matches!(
        core.log_view(None, None)
            .entries
            .last()
            .map(|entry| entry.entry.index),
        Some(LogIndex(2))
    ));
    Ok(())
}

#[test]
fn higher_term_cancels_pending_read() -> TestResult {
    let mut core = core()?;
    make_ready_leader(&mut core, 0)?;
    let effects = core.step(RaftEvent::ClientReceived {
        local_token: LocalToken(8),
        key: RequestKey {
            client_id: "reader".into(),
            request_id: "8".into(),
        },
        request: ClientRequest::ClusterStatus,
        deadline: LogicalTime(10_000),
    });
    let (rpc_id, generation, context) = effects
        .iter()
        .find_map(|effect| match effect {
            Effect::SendRpc {
                rpc_id,
                generation,
                message: RpcRequest::Append(append),
                ..
            } => Some((*rpc_id, *generation, append.read_context?)),
            _ => None,
        })
        .ok_or("missing read heartbeat")?;
    let held = core.step(RaftEvent::RpcCompleted {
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
        !held
            .iter()
            .any(|effect| matches!(effect, Effect::ServeRead { .. }))
    );
    let (rpc_id, generation) = effects
        .iter()
        .find_map(|effect| match effect {
            Effect::SendRpc {
                rpc_id,
                generation,
                peer,
                ..
            } if peer.as_ref() == "n3" => Some((*rpc_id, *generation)),
            _ => None,
        })
        .ok_or("missing n3 read probe")?;
    let cancelled = core.step(RaftEvent::RpcCompleted {
        rpc_id,
        peer: node("n3")?,
        sent_term: Term(1),
        generation,
        result: Ok(RpcResponse::Append(AppendResponse {
            term: Term(2),
            success: false,
            match_index: LogIndex(0),
            conflict_index: None,
            conflict_term: None,
            read_context: Some(context),
        })),
    });
    assert!(cancelled.iter().any(|effect| matches!(
        effect,
        Effect::ReplyClient {
            local_token: LocalToken(8),
            response: raft_types::ClientResponse::NotLeader(_)
        }
    )));
    assert!(
        !cancelled
            .iter()
            .any(|effect| matches!(effect, Effect::ServeRead { .. }))
    );
    Ok(())
}

#[test]
fn log_view_pages_snapshot_suffix_and_commit_labels() -> TestResult {
    let configuration = core()?.status()?.effective_configuration;
    let snapshot = raft_types::RecoveredSnapshot {
        meta: raft_types::SnapshotMeta {
            format_version: 1,
            snapshot_id: "s10".into(),
            last_included_index: LogIndex(10),
            last_included_term: Term(1),
            committed_configuration: configuration,
            byte_len: 0,
            sha256: String::new(),
        },
        state_machine: raft_types::StateMachineSnapshot {
            last_applied: LogIndex(10),
            ..Default::default()
        },
    };
    let mut core = core_with_log(vec![noop(11, 1), noop(12, 1)], Some(snapshot))?;
    make_ready_leader(&mut core, 12)?;
    let proposal = submit(
        &mut core,
        14,
        RequestKey {
            client_id: "writer".into(),
            request_id: "14".into(),
        },
        set_command("v"),
    );
    assert!(
        proposal
            .iter()
            .any(|effect| matches!(effect, Effect::Persist { .. }))
    );
    let page = core.log_view(Some(LogIndex(1)), Some(2));
    assert_eq!(
        page.snapshot_meta
            .as_ref()
            .map(|meta| meta.last_included_index),
        Some(LogIndex(10))
    );
    assert_eq!(
        page.entries
            .iter()
            .map(|entry| entry.entry.index)
            .collect::<Vec<_>>(),
        vec![LogIndex(11), LogIndex(12)]
    );
    assert!(page.entries.iter().all(|entry| entry.committed));
    assert_eq!(page.next_from, Some(LogIndex(13)));
    let suffix = core.log_view(Some(page.next_from.ok_or("missing next page")?), Some(2));
    assert_eq!(
        suffix
            .entries
            .iter()
            .map(|entry| entry.committed)
            .collect::<Vec<_>>(),
        vec![true, false]
    );
    assert_eq!(suffix.next_from, None);
    Ok(())
}

#[test]
fn partial_apply_ack_for_requested_batch_fails_stop() -> TestResult {
    let mut core = core_with_log(vec![noop(1, 1), noop(2, 1)], None)?;
    let committed = make_ready_leader(&mut core, 2)?;
    assert!(committed.iter().any(|effect| matches!(effect,
        Effect::ApplyCommitted { entries } if entries.first().map(|entry| entry.index) == Some(LogIndex(1))
            && entries.last().map(|entry| entry.index) == Some(LogIndex(3)))));

    let effects = core.step(RaftEvent::Applied {
        through_index: LogIndex(2),
        results: applied_through(2),
    });
    assert!(matches!(effects.as_slice(), [Effect::StopNode { .. }]));
    assert!(!effects.iter().any(|effect| matches!(
        effect,
        Effect::ReplyClient {
            response: raft_types::ClientResponse::Success(_),
            ..
        }
    )));
    Ok(())
}

#[test]
fn apply_acknowledges_fifo_batches_even_when_later_batch_is_pending() -> TestResult {
    let mut core = core_with_log(vec![noop(1, 1), noop(2, 1)], None)?;
    let first = make_ready_leader(&mut core, 2)?;
    assert!(
        first
            .iter()
            .any(|effect| matches!(effect, Effect::ApplyCommitted { entries }
        if entries.first().map(|entry| entry.index) == Some(LogIndex(1))
            && entries.last().map(|entry| entry.index) == Some(LogIndex(3))))
    );
    commit_client_entry(&mut core, 4)?;

    let first_ack = core.step(RaftEvent::Applied {
        through_index: LogIndex(3),
        results: applied_through(3),
    });
    assert!(
        !first_ack
            .iter()
            .any(|effect| matches!(effect, Effect::StopNode { .. }))
    );
    assert_eq!(core.status()?.last_applied, LogIndex(3));

    let second_ack = core.step(RaftEvent::Applied {
        through_index: LogIndex(4),
        results: vec![raft_types::AppliedEntry {
            index: LogIndex(4),
            result: raft_types::ApplyResult::Client(raft_types::ClientResult::Single(
                raft_types::OperationResult::Ok {},
            )),
        }],
    });
    assert!(
        !second_ack
            .iter()
            .any(|effect| matches!(effect, Effect::StopNode { .. }))
    );
    assert_eq!(core.status()?.last_applied, LogIndex(4));
    Ok(())
}

#[test]
fn apply_ack_for_later_batch_before_earliest_batch_fails_stop() -> TestResult {
    let mut core = core_with_log(vec![noop(1, 1), noop(2, 1)], None)?;
    let _ = make_ready_leader(&mut core, 2)?;
    commit_client_entry(&mut core, 4)?;

    let effects = core.step(RaftEvent::Applied {
        through_index: LogIndex(4),
        results: applied_through(4),
    });
    assert!(matches!(effects.as_slice(), [Effect::StopNode { .. }]));
    Ok(())
}

#[test]
fn leader_rejects_conflicting_request_identity_before_appending() -> TestResult {
    let key = RequestKey {
        client_id: "c".into(),
        request_id: "same".into(),
    };
    let entry = client_entry(1, key.clone(), set_command("first"));
    let mut core = core_with_log(vec![entry], None)?;
    let _ = make_ready_leader(&mut core, 1)?;
    let _ = core.step(RaftEvent::Applied {
        through_index: LogIndex(2),
        results: vec![
            raft_types::AppliedEntry {
                index: LogIndex(1),
                result: raft_types::ApplyResult::Client(raft_types::ClientResult::Single(
                    raft_types::OperationResult::Ok {},
                )),
            },
            raft_types::AppliedEntry {
                index: LogIndex(2),
                result: raft_types::ApplyResult::Noop,
            },
        ],
    });
    assert_eq!(core.status()?.last_applied, LogIndex(2));

    let rejected = submit(&mut core, 1, key.clone(), set_command("different"));
    assert!(conflict_response(&rejected, 1));
    assert!(
        !rejected
            .iter()
            .any(|effect| matches!(effect, Effect::Persist { .. } | Effect::SendRpc { .. }))
    );

    let in_flight_key = RequestKey {
        client_id: "c".into(),
        request_id: "pending".into(),
    };
    let pending = submit(&mut core, 4, in_flight_key.clone(), set_command("pending"));
    assert!(
        pending
            .iter()
            .any(|effect| matches!(effect, Effect::Persist { batch, .. }
            if batch.entries.iter().any(|entry| entry.index == LogIndex(3))))
    );
    let rejected = submit(&mut core, 5, in_flight_key, set_command("conflicting"));
    assert!(conflict_response(&rejected, 5));
    assert!(!rejected.iter().any(|effect| matches!(
        effect,
        Effect::Persist { .. } | Effect::SendRpc { .. } | Effect::StopNode { .. }
    )));

    let duplicate = submit(&mut core, 2, key, set_command("first"));
    assert!(
        duplicate
            .iter()
            .any(|effect| matches!(effect, Effect::Persist { batch, .. }
        if batch.entries.iter().any(|entry| entry.index == LogIndex(4))))
    );
    let distinct = submit(
        &mut core,
        3,
        RequestKey {
            client_id: "other".into(),
            request_id: "same".into(),
        },
        set_command("different"),
    );
    assert!(
        distinct
            .iter()
            .any(|effect| matches!(effect, Effect::Persist { batch, .. }
                if batch.entries.iter().any(|entry| entry.index == LogIndex(5))))
    );
    assert!(
        !distinct
            .iter()
            .any(|effect| matches!(effect, Effect::StopNode { .. }))
    );
    Ok(())
}

#[test]
fn leader_rejects_conflict_with_compacted_snapshot_identity() -> TestResult {
    let key = RequestKey {
        client_id: "c".into(),
        request_id: "snap".into(),
    };
    let config = core()?.status()?.effective_configuration;
    let snapshot = raft_types::RecoveredSnapshot {
        meta: raft_types::SnapshotMeta {
            format_version: 1,
            snapshot_id: "s".into(),
            last_included_index: LogIndex(5),
            last_included_term: Term(1),
            committed_configuration: config,
            byte_len: 0,
            sha256: String::new(),
        },
        state_machine: raft_types::StateMachineSnapshot {
            last_applied: LogIndex(5),
            dedup: vec![raft_types::DedupRecord {
                key: key.clone(),
                payload: LogPayload::Client {
                    key: key.clone(),
                    command: set_command("original"),
                },
                result: raft_types::ApplyResult::Client(raft_types::ClientResult::Single(
                    raft_types::OperationResult::Ok {},
                )),
            }],
            ..Default::default()
        },
    };
    let mut core = core_with_log(vec![], Some(snapshot))?;
    let _ = make_ready_leader(&mut core, 5)?;
    let rejected = submit(&mut core, 1, key, set_command("different"));
    assert!(conflict_response(&rejected, 1));
    assert!(!rejected.iter().any(|effect| matches!(
        effect,
        Effect::Persist { .. } | Effect::SendRpc { .. } | Effect::StopNode { .. }
    )));
    Ok(())
}

#[test]
fn leader_rejects_client_key_used_by_configuration_change() -> TestResult {
    let key = RequestKey {
        client_id: "admin".into(),
        request_id: "shared".into(),
    };
    let mut configuration = core()?.status()?.effective_configuration;
    configuration.index = LogIndex(1);
    let removed = node("n3")?;
    configuration.voters.remove(&removed);
    let entry = LogEntry {
        index: LogIndex(1),
        term: Term(1),
        payload: LogPayload::ConfigChange {
            key: key.clone(),
            change: raft_types::ConfigurationChange::Remove { node_id: removed },
            resulting_configuration: configuration,
        },
    };
    let mut core = core_with_log(vec![entry], None)?;
    let _ = make_ready_leader(&mut core, 1)?;
    let rejected = submit(&mut core, 1, key, set_command("client"));
    assert!(conflict_response(&rejected, 1));
    assert!(!rejected.iter().any(|effect| matches!(
        effect,
        Effect::Persist { .. } | Effect::SendRpc { .. } | Effect::StopNode { .. }
    )));
    Ok(())
}

fn persisted(effects: &[Effect], end: u64) -> Result<RaftEvent, &'static str> {
    effects
        .iter()
        .find_map(|e| match e {
            Effect::Persist { effect_id, .. } => Some(RaftEvent::Persisted {
                effect_id: *effect_id,
                result: Ok(StorageReceipt {
                    effect_id: *effect_id,
                    durable_log_end: LogIndex(end),
                }),
            }),
            _ => None,
        })
        .ok_or("missing persist")
}

fn persist_id(effects: &[Effect]) -> Option<EffectId> {
    effects.iter().find_map(|e| match e {
        Effect::Persist { effect_id, .. } => Some(*effect_id),
        _ => None,
    })
}

fn noop(index: u64, term: u64) -> LogEntry {
    LogEntry {
        index: LogIndex(index),
        term: Term(term),
        payload: LogPayload::Noop,
    }
}

#[test]
fn follower_acknowledges_entries_and_commit_only_after_they_are_durable() -> TestResult {
    let mut core = core()?;
    let effects = core.step(RaftEvent::RpcReceived {
        rpc_id: RpcId(7),
        from: node("n2")?,
        message: RpcRequest::Append(AppendRequest {
            term: Term(1),
            leader_id: node("n2")?,
            prev_log_index: LogIndex(0),
            prev_log_term: Term(0),
            entries: vec![noop(1, 1), noop(2, 1)],
            leader_commit: LogIndex(2),
            read_context: None,
        }),
    });
    let Some(Effect::Persist { batch, .. }) =
        effects.iter().find(|e| matches!(e, Effect::Persist { .. }))
    else {
        return Err("entries were not persisted".into());
    };
    assert_eq!(batch.entries, vec![noop(1, 1), noop(2, 1)]);
    assert!(
        !effects
            .iter()
            .any(|e| matches!(e, Effect::ReplyRpc { .. } | Effect::ApplyCommitted { .. }))
    );
    assert_eq!(core.status()?.commit_index, LogIndex(0));

    let released = core.step(persisted(&effects, 2)?);
    assert!(released.iter().any(|e| matches!(e,
        Effect::ReplyRpc { rpc_id: RpcId(7), response: RpcResponse::Append(r) }
            if r.success && r.match_index == LogIndex(2))));
    assert!(released.iter().any(|e| matches!(e,
        Effect::ApplyCommitted { entries } if *entries == vec![noop(1, 1), noop(2, 1)])));
    assert_eq!(core.status()?.commit_index, LogIndex(2));
    Ok(())
}

#[test]
fn leader_counts_itself_only_after_its_write_is_durable() -> TestResult {
    let mut core = core()?;
    // Win term 1 with n2's vote, then make the no-op durable.
    let campaign = core.step(RaftEvent::TimerFired {
        kind: TimerKind::Election,
        generation: TimerGeneration(1),
        logical_time: LogicalTime(10),
    });
    let votes = core.step(persisted(&campaign, 0)?);
    let (rpc_id, generation) = votes
        .iter()
        .find_map(|e| match e {
            Effect::SendRpc {
                rpc_id,
                peer,
                generation,
                ..
            } if peer.as_ref() == "n2" => Some((*rpc_id, *generation)),
            _ => None,
        })
        .ok_or("no vote request to n2")?;
    let noop_write = core.step(RaftEvent::RpcCompleted {
        rpc_id,
        peer: node("n2")?,
        sent_term: Term(1),
        generation,
        result: Ok(RpcResponse::Vote(VoteResponse {
            term: Term(1),
            vote_granted: true,
        })),
    });
    let heartbeat = core.step(persisted(&noop_write, 1)?);
    let append_to_n2 = |effects: &[Effect]| {
        effects.iter().find_map(|e| match e {
            Effect::SendRpc {
                rpc_id,
                peer,
                generation,
                message: RpcRequest::Append(r),
                ..
            } if peer.as_ref() == "n2" => Some((*rpc_id, *generation, r.clone())),
            _ => None,
        })
    };
    let (noop_rpc, generation, request) = append_to_n2(&heartbeat).ok_or("no heartbeat")?;
    assert_eq!(request.entries, vec![noop(1, 1)]);
    let ack = |rpc_id, match_index| RaftEvent::RpcCompleted {
        rpc_id,
        peer: node("n2").unwrap_or_else(|_| unreachable!()),
        sent_term: Term(1),
        generation,
        result: Ok(RpcResponse::Append(AppendResponse {
            term: Term(1),
            success: true,
            match_index: LogIndex(match_index),
            conflict_index: None,
            conflict_term: None,
            read_context: None,
        })),
    };
    let _ = core.step(ack(noop_rpc, 1));
    assert_eq!(core.status()?.commit_index, LogIndex(1));

    let proposal = core.step(RaftEvent::ClientReceived {
        local_token: LocalToken(5),
        key: RequestKey {
            client_id: "c".into(),
            request_id: "1".into(),
        },
        request: ClientRequest::Execute(ClientCommand::Single(Operation::Set {
            key: "k".into(),
            value: "v".into(),
        })),
        deadline: LogicalTime(10_000),
    });
    let write_id = persist_id(&proposal).ok_or("write not persisted")?;
    let (write_rpc, _, request) = append_to_n2(&proposal).ok_or("write not replicated")?;
    assert_eq!(request.entries.len(), 1);

    // n2 alone is not a quorum of three while the leader's own copy is not durable.
    let early = core.step(ack(write_rpc, 2));
    assert!(
        !early
            .iter()
            .any(|e| matches!(e, Effect::ApplyCommitted { .. }))
    );
    assert_eq!(core.status()?.commit_index, LogIndex(1));

    let durable = core.step(RaftEvent::Persisted {
        effect_id: write_id,
        result: Ok(StorageReceipt {
            effect_id: write_id,
            durable_log_end: LogIndex(2),
        }),
    });
    assert!(durable.iter().any(|e| matches!(e,
        Effect::ApplyCommitted { entries } if matches!(entries.as_slice(), [only] if only.index == LogIndex(2)))));
    assert_eq!(core.status()?.commit_index, LogIndex(2));
    Ok(())
}
