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
        },
    )?)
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
