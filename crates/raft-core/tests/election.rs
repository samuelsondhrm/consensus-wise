use raft_core::{CoreConfig, RaftCore, election::ElectionTimer};
use raft_types::{
    Configuration, Effect, HardState, LogIndex, LogicalTime, NodeId, PersistBatch, RaftEvent,
    RecoveredState, Role, RpcRequest, TimerGeneration, TimerKind,
};
type TestResult = Result<(), Box<dyn std::error::Error>>;

fn node(s: &str) -> Result<NodeId, raft_types::EmptyNodeId> {
    NodeId::try_from(s.to_owned())
}
fn setup() -> Result<(RaftCore, NodeId), Box<dyn std::error::Error>> {
    setup_with(&["n1", "n2", "n3"], HardState::default(), vec![])
}

fn setup_with(
    voters: &[&str],
    hard_state: HardState,
    log: Vec<raft_types::LogEntry>,
) -> Result<(RaftCore, NodeId), Box<dyn std::error::Error>> {
    let me = node("n1")?;
    let recovered = RecoveredState {
        hard_state,
        snapshot: None,
        log,
        initial_configuration: Configuration {
            index: LogIndex(0),
            voters: voters
                .iter()
                .map(|s| Ok((node(s)?, format!("{s}:1"))))
                .collect::<Result<_, raft_types::EmptyNodeId>>()?,
        },
    };
    Ok((
        RaftCore::new(
            recovered,
            CoreConfig {
                node_id: me.clone(),
                election_timer: ElectionTimer {
                    generation: TimerGeneration(1),
                    deadline: LogicalTime(10),
                },
                snapshot_trigger_entries: u64::MAX,
                max_pending_membership: 64,
                max_membership_bytes: 262_144,
            },
        )?,
        me,
    ))
}

#[test]
fn campaign_self_vote_is_persisted_before_requests() -> TestResult {
    let (mut core, _) = setup()?;
    let effects = core.step(RaftEvent::TimerFired {
        kind: TimerKind::Election,
        generation: TimerGeneration(1),
        logical_time: LogicalTime(10),
    });
    assert_eq!(core.status()?.role, Role::Candidate);
    assert!(effects.iter().any(|e| matches!(e, Effect::Persist { batch: PersistBatch { hard_state: Some(h), .. }, .. } if h.current_term.0 == 1)));
    assert!(!effects.iter().any(|e| matches!(
        e,
        Effect::SendRpc {
            message: RpcRequest::Vote(_),
            ..
        }
    )));
    Ok(())
}

#[test]
fn stale_election_generation_does_not_campaign() -> TestResult {
    let (mut core, _) = setup()?;
    let effects = core.step(RaftEvent::TimerFired {
        kind: TimerKind::Election,
        generation: TimerGeneration(0),
        logical_time: LogicalTime(99),
    });
    assert_eq!(effects.len(), 0);
    assert_eq!(core.status()?.role, Role::Follower);
    Ok(())
}

fn vote(
    candidate: &str,
    from: &str,
    term: u64,
    index: u64,
    log_term: u64,
) -> Result<RaftEvent, raft_types::EmptyNodeId> {
    Ok(RaftEvent::RpcReceived {
        rpc_id: raft_types::RpcId(90),
        from: node(from)?,
        message: RpcRequest::Vote(raft_types::VoteRequest {
            term: raft_types::Term(term),
            candidate_id: node(candidate)?,
            last_log_index: LogIndex(index),
            last_log_term: raft_types::Term(log_term),
        }),
    })
}

fn persist(
    effects: &[Effect],
) -> Result<(raft_types::EffectId, PersistBatch), Box<dyn std::error::Error>> {
    effects
        .iter()
        .find_map(|effect| match effect {
            Effect::Persist { effect_id, batch } => Some((*effect_id, batch.clone())),
            _ => None,
        })
        .ok_or_else(|| "missing persist".into())
}

fn ack(
    core: &mut RaftCore,
    effects: &[Effect],
    end: u64,
) -> Result<Vec<Effect>, Box<dyn std::error::Error>> {
    let (effect_id, _) = persist(effects)?;
    Ok(core.step(RaftEvent::Persisted {
        effect_id,
        result: Ok(raft_types::StorageReceipt {
            effect_id,
            durable_log_end: LogIndex(end),
        }),
    }))
}

#[test]
fn rejected_higher_term_vote_is_durable_before_reply() -> TestResult {
    let (mut core, _) = setup()?;
    let effects = core.step(vote("outsider", "outsider", 5, 0, 0)?);
    let (_, batch) = persist(&effects)?;
    assert_eq!(
        batch.hard_state.ok_or("hard state")?.current_term,
        raft_types::Term(5)
    );
    assert!(!effects.iter().any(|e| matches!(e, Effect::ReplyRpc { .. })));
    assert!(ack(&mut core, &effects, 0)?.iter().any(|e| matches!(e,
        Effect::ReplyRpc { response: raft_types::RpcResponse::Vote(r), .. } if !r.vote_granted)));
    Ok(())
}

#[test]
fn mismatched_vote_identity_is_not_granted() -> TestResult {
    let (mut core, _) = setup()?;
    let effects = core.step(vote("n2", "n3", 1, 0, 0)?);
    let replies = if persist(&effects).is_ok() {
        ack(&mut core, &effects, 0)?
    } else {
        effects
    };
    assert!(!replies.iter().any(|e| matches!(e,
        Effect::ReplyRpc { response: raft_types::RpcResponse::Vote(r), .. } if r.vote_granted)));
    Ok(())
}

#[test]
fn known_receipt_with_wrong_log_end_stops() -> TestResult {
    let (mut core, _) = setup()?;
    let effects = core.step(vote("n2", "n2", 1, 0, 0)?);
    assert!(
        ack(&mut core, &effects, 4)?
            .iter()
            .any(|e| matches!(e, Effect::StopNode { .. }))
    );
    Ok(())
}

fn timeout(generation: u64, now: u64) -> RaftEvent {
    RaftEvent::TimerFired {
        kind: TimerKind::Election,
        generation: TimerGeneration(generation),
        logical_time: LogicalTime(now),
    }
}

fn selection(effects: &[Effect]) -> Result<TimerGeneration, Box<dyn std::error::Error>> {
    effects
        .iter()
        .find_map(|e| match e {
            Effect::SelectElectionTimeout { generation } => Some(*generation),
            _ => None,
        })
        .ok_or_else(|| "missing timeout selection".into())
}

fn select(core: &mut RaftCore, generation: TimerGeneration, now: u64, delay: u64) -> Vec<Effect> {
    core.step(RaftEvent::ElectionTimeoutSelected {
        generation,
        logical_time: LogicalTime(now),
        delay: raft_types::Millis(delay),
    })
}

fn complete(
    send: &Effect,
    term: u64,
    granted: bool,
) -> Result<RaftEvent, Box<dyn std::error::Error>> {
    let Effect::SendRpc {
        rpc_id,
        peer,
        term: sent_term,
        generation,
        message,
    } = send
    else {
        return Err("not send".into());
    };
    let response = match message {
        RpcRequest::Vote(_) => raft_types::RpcResponse::Vote(raft_types::VoteResponse {
            term: raft_types::Term(term),
            vote_granted: granted,
        }),
        RpcRequest::Append(_) => raft_types::RpcResponse::Append(raft_types::AppendResponse {
            term: raft_types::Term(term),
            success: granted,
            match_index: LogIndex(0),
            conflict_index: None,
            conflict_term: None,
            read_context: None,
        }),
        RpcRequest::Snapshot(_) => return Err("unexpected snapshot".into()),
    };
    Ok(RaftEvent::RpcCompleted {
        rpc_id: *rpc_id,
        peer: peer.clone(),
        sent_term: *sent_term,
        generation: *generation,
        result: Ok(response),
    })
}

fn sends(effects: &[Effect]) -> Vec<Effect> {
    effects
        .iter()
        .filter(|e| matches!(e, Effect::SendRpc { .. }))
        .cloned()
        .collect()
}

fn campaign(core: &mut RaftCore) -> Result<Vec<Effect>, Box<dyn std::error::Error>> {
    let effects = core.step(timeout(1, 10));
    ack(core, &effects, 0)
}

fn leader(core: &mut RaftCore) -> Result<Vec<Effect>, Box<dyn std::error::Error>> {
    let requests = sends(&campaign(core)?);
    let effects = core.step(complete(requests.first().ok_or("vote request")?, 1, true)?);
    assert_eq!(core.status()?.role, Role::Leader);
    assert_eq!(sends(&effects), Vec::<Effect>::new());
    ack(core, &effects, 1)
}

fn append(
    from: &str,
    leader: &str,
    term: u64,
    prev_index: u64,
    prev_term: u64,
) -> Result<RaftEvent, raft_types::EmptyNodeId> {
    Ok(RaftEvent::RpcReceived {
        rpc_id: raft_types::RpcId(91),
        from: node(from)?,
        message: RpcRequest::Append(raft_types::AppendRequest {
            term: raft_types::Term(term),
            leader_id: node(leader)?,
            prev_log_index: LogIndex(prev_index),
            prev_log_term: raft_types::Term(prev_term),
            entries: vec![],
            leader_commit: LogIndex(0),
            read_context: None,
        }),
    })
}

#[test]
fn grant_selects_and_arms_exactly_once_with_external_delay() -> TestResult {
    let (mut core, _) = setup()?;
    let effects = core.step(vote("n2", "n2", 1, 0, 0)?);
    let generation = selection(&effects)?;
    assert_eq!(core.step(timeout(1, 100)), Vec::<Effect>::new());
    let arm = select(&mut core, generation, 100, 37);
    assert!(
        matches!(arm.as_slice(), [Effect::ArmTimer { generation: g, delay: raft_types::Millis(37), .. }] if *g == generation)
    );
    assert_eq!(select(&mut core, generation, 101, 42), Vec::<Effect>::new());
    assert_eq!(core.step(timeout(generation.0, 136)), Vec::<Effect>::new());
    let retry = core.step(timeout(generation.0, 137));
    assert!(selection(&retry)? > generation);
    Ok(())
}

#[test]
fn split_vote_retry_uses_new_term_and_fresh_selection() -> TestResult {
    let (mut core, _) = setup()?;
    let start = core.step(timeout(1, 10));
    let generation = selection(&start)?;
    let requests = sends(&ack(&mut core, &start, 0)?);
    for request in &requests {
        assert_eq!(
            core.step(complete(request, 1, false)?),
            Vec::<Effect>::new()
        );
    }
    select(&mut core, generation, 10, 23);
    let retry = core.step(timeout(generation.0, 33));
    assert_eq!(core.status()?.term, raft_types::Term(2));
    assert_ne!(selection(&retry)?, generation);
    assert_eq!(sends(&retry), Vec::<Effect>::new());
    assert_eq!(sends(&ack(&mut core, &retry, 0)?).len(), 2);
    Ok(())
}

#[test]
fn timeout_selection_does_not_invalidate_campaign_votes() -> TestResult {
    let (mut core, _) = setup()?;
    let start = core.step(timeout(1, 10));
    let generation = selection(&start)?;
    let requests = sends(&ack(&mut core, &start, 0)?);
    select(&mut core, generation, 10, 99);
    let _ = core.step(complete(requests.first().ok_or("vote")?, 1, true)?);
    assert_eq!(core.status()?.role, Role::Leader);
    assert_eq!(core.step(timeout(generation.0, 200)), Vec::<Effect>::new());
    assert_eq!(select(&mut core, generation, 200, 99), Vec::<Effect>::new());
    Ok(())
}

#[test]
fn leader_heartbeat_higher_term_is_persisted_and_election_rearmed() -> TestResult {
    let (mut core, _) = setup()?;
    let heartbeats = sends(&leader(&mut core)?);
    let effects = core.step(complete(heartbeats.first().ok_or("heartbeat")?, 8, false)?);
    assert_eq!(core.status()?.role, Role::Follower);
    assert_eq!(
        persist(&effects)?.1.hard_state.ok_or("hard")?.current_term,
        raft_types::Term(8)
    );
    selection(&effects)?;
    assert_eq!(core.status()?.leader_hint.leader_id, None);
    Ok(())
}

#[test]
fn malformed_append_does_not_reset_timeout() -> TestResult {
    let (mut core, _) = setup()?;
    let effects = core.step(append("n2", "n2", 0, 0, 9)?);
    assert!(
        !effects
            .iter()
            .any(|e| matches!(e, Effect::SelectElectionTimeout { .. }))
    );
    assert_eq!(core.status()?.leader_hint.leader_id, None);
    Ok(())
}

#[test]
fn delayed_campaign_and_vote_grant_cannot_escape_higher_term() -> TestResult {
    let (mut core, _) = setup()?;
    let old = core.step(timeout(1, 10));
    let higher = core.step(vote("n2", "n2", 3, 0, 0)?);
    assert_eq!(ack(&mut core, &higher, 0)?, Vec::<Effect>::new());
    let effects = ack(&mut core, &old, 0)?;
    assert_eq!(sends(&effects), Vec::<Effect>::new());
    assert!(effects.iter().any(|e| matches!(e, Effect::ReplyRpc { response: raft_types::RpcResponse::Vote(r), .. } if r.term.0 == 3 && r.vote_granted)));
    assert_eq!(core.status()?.role, Role::Follower);
    Ok(())
}

#[test]
fn delayed_grant_is_suppressed_after_higher_rejected_vote() -> TestResult {
    let (mut core, _) = setup()?;
    let old = core.step(vote("n2", "n2", 1, 0, 0)?);
    let higher = core.step(vote("outsider", "outsider", 2, 0, 0)?);
    assert_eq!(ack(&mut core, &old, 0)?, Vec::<Effect>::new());
    assert!(ack(&mut core, &higher, 0)?.iter().any(|e| matches!(e, Effect::ReplyRpc { response: raft_types::RpcResponse::Vote(r), .. } if r.term.0 == 2 && !r.vote_granted)));
    Ok(())
}

#[test]
fn reordered_success_waits_for_earlier_failure_and_failure_stops_forever() -> TestResult {
    let (mut core, _) = setup()?;
    let old = core.step(vote("n2", "n2", 1, 0, 0)?);
    let higher = core.step(vote("n3", "n3", 2, 0, 0)?);
    assert_eq!(ack(&mut core, &higher, 0)?, Vec::<Effect>::new());
    let effects = core.step(RaftEvent::Persisted {
        effect_id: persist(&old)?.0,
        result: Err(raft_types::StorageError::Io("sync failed".into())),
    });
    assert!(matches!(effects.as_slice(), [Effect::StopNode { .. }]));
    assert_eq!(ack(&mut core, &old, 0)?, Vec::<Effect>::new());
    assert_eq!(core.step(timeout(1, 900)), Vec::<Effect>::new());
    Ok(())
}

#[test]
fn wrong_peer_term_generation_and_type_do_not_consume_vote_correlation() -> TestResult {
    let (mut core, _) = setup()?;
    let requests = sends(&campaign(&mut core)?);
    let event = complete(requests.first().ok_or("vote")?, 1, true)?;
    for variant in 0..4 {
        let mut wrong = event.clone();
        if let RaftEvent::RpcCompleted {
            peer,
            sent_term,
            generation,
            result,
            ..
        } = &mut wrong
        {
            match variant {
                0 => *peer = node("outsider")?,
                1 => *sent_term = raft_types::Term(9),
                2 => *generation = TimerGeneration(99),
                _ => {
                    *result = Ok(raft_types::RpcResponse::Append(
                        raft_types::AppendResponse {
                            term: raft_types::Term(9),
                            success: true,
                            match_index: LogIndex(0),
                            conflict_index: None,
                            conflict_term: None,
                            read_context: None,
                        },
                    ));
                }
            }
        }
        assert_eq!(core.step(wrong), Vec::<Effect>::new());
        assert_eq!(core.status()?.role, Role::Candidate);
    }
    let _ = core.step(event.clone());
    assert_eq!(core.status()?.role, Role::Leader);
    assert_eq!(core.step(event), Vec::<Effect>::new());
    Ok(())
}

#[test]
fn accepted_leader_contact_persists_term_and_hint_even_prefix_mismatch() -> TestResult {
    let (mut core, _) = setup()?;
    let effects = core.step(append("n2", "n2", 4, 50, 3)?);
    selection(&effects)?;
    assert_eq!(
        persist(&effects)?.1.hard_state.ok_or("hard")?.current_term,
        raft_types::Term(4)
    );
    assert!(!effects.iter().any(|e| matches!(e, Effect::ReplyRpc { .. })));
    assert_eq!(core.status()?.leader_hint.leader_id, Some(node("n2")?));
    let reply = ack(&mut core, &effects, 0)?;
    assert!(reply.iter().any(|e| matches!(e, Effect::ReplyRpc { response: raft_types::RpcResponse::Append(r), .. } if !r.success)));
    Ok(())
}

#[test]
fn stale_or_identity_mismatched_append_does_not_reset() -> TestResult {
    let (mut core, _) = setup()?;
    let effects = core.step(vote("n2", "n2", 3, 0, 0)?);
    ack(&mut core, &effects, 0)?;
    for event in [append("n3", "n2", 3, 0, 0)?, append("n2", "n2", 2, 0, 0)?] {
        let effects = core.step(event);
        assert!(
            !effects
                .iter()
                .any(|e| matches!(e, Effect::SelectElectionTimeout { .. }))
        );
    }
    Ok(())
}

#[test]
fn noop_receipt_is_validated_and_heartbeats_wait_for_durability() -> TestResult {
    let (mut core, _) = setup()?;
    let requests = sends(&campaign(&mut core)?);
    let noop = core.step(complete(requests.first().ok_or("vote")?, 1, true)?);
    assert!(matches!(
        persist(&noop)?.1.entries.as_slice(),
        [raft_types::LogEntry {
            payload: raft_types::LogPayload::Noop,
            ..
        }]
    ));
    assert_eq!(sends(&noop), Vec::<Effect>::new());
    assert!(
        ack(&mut core, &noop, 0)?
            .iter()
            .any(|e| matches!(e, Effect::StopNode { .. }))
    );
    Ok(())
}

#[test]
fn old_candidate_reply_higher_term_steps_down_a_leader() -> TestResult {
    let (mut core, _) = setup()?;
    let requests = sends(&campaign(&mut core)?);
    let noop = core.step(complete(requests.first().ok_or("vote")?, 1, true)?);
    ack(&mut core, &noop, 1)?;
    let effects = core.step(complete(requests.last().ok_or("vote")?, 9, false)?);
    assert_eq!(core.status()?.role, Role::Follower);
    assert_eq!(
        persist(&effects)?.1.hard_state.ok_or("hard")?.current_term,
        raft_types::Term(9)
    );
    Ok(())
}

#[test]
fn four_voters_need_three_unique_votes() -> TestResult {
    let (mut core, _) = setup_with(&["n1", "n2", "n3", "n4"], HardState::default(), vec![])?;
    let requests = sends(&campaign(&mut core)?);
    let first = complete(requests.first().ok_or("vote")?, 1, true)?;
    assert_eq!(core.step(first.clone()), Vec::<Effect>::new());
    assert_eq!(core.step(first), Vec::<Effect>::new());
    assert_eq!(core.status()?.role, Role::Candidate);
    let _ = core.step(complete(requests.get(1).ok_or("vote")?, 1, true)?);
    assert_eq!(core.status()?.role, Role::Leader);
    Ok(())
}

#[test]
fn restart_and_concurrent_requests_cannot_vote_twice() -> TestResult {
    let (mut core, _) = setup()?;
    let first = core.step(vote("n2", "n2", 2, 0, 0)?);
    let second = core.step(vote("n3", "n3", 2, 0, 0)?);
    assert!(
        !second
            .iter()
            .any(|e| matches!(e, Effect::SelectElectionTimeout { .. }))
    );
    assert_eq!(ack(&mut core, &second, 0)?, Vec::<Effect>::new());
    let replies = ack(&mut core, &first, 0)?;
    assert_eq!(replies.iter().filter(|e| matches!(e, Effect::ReplyRpc { response: raft_types::RpcResponse::Vote(r), .. } if r.vote_granted)).count(), 1);
    let hard = persist(&first)?.1.hard_state.ok_or("hard")?;
    let (mut restarted, _) = setup_with(&["n1", "n2", "n3"], hard, vec![])?;
    let denied = restarted.step(vote("n3", "n3", 2, 0, 0)?);
    assert!(
        matches!(denied.as_slice(), [Effect::ReplyRpc { response: raft_types::RpcResponse::Vote(r), .. }] if !r.vote_granted)
    );
    Ok(())
}

#[test]
fn nonvoter_neither_campaigns_nor_grants() -> TestResult {
    let (mut core, _) = setup_with(&["n2", "n3"], HardState::default(), vec![])?;
    let effects = core.step(timeout(1, 10));
    selection(&effects)?;
    assert!(persist(&effects).is_err());
    assert_eq!(core.status()?.role, Role::Follower);
    let effects = core.step(vote("n2", "n2", 1, 0, 0)?);
    assert!(
        !effects
            .iter()
            .any(|e| matches!(e, Effect::SelectElectionTimeout { .. }))
    );
    assert!(ack(&mut core, &effects, 0)?.iter().any(|e| matches!(e, Effect::ReplyRpc { response: raft_types::RpcResponse::Vote(r), .. } if !r.vote_granted)));
    Ok(())
}

#[test]
fn log_freshness_is_term_first_then_index_and_rejections_do_not_reset() -> TestResult {
    for (term, index, granted) in [(1, 99, false), (2, 0, false), (2, 1, true), (3, 1, true)] {
        let log = vec![raft_types::LogEntry {
            index: LogIndex(1),
            term: raft_types::Term(2),
            payload: raft_types::LogPayload::Noop,
        }];
        let (mut core, _) = setup_with(
            &["n1", "n2", "n3"],
            HardState {
                current_term: raft_types::Term(2),
                voted_for: None,
            },
            log,
        )?;
        let effects = core.step(vote("n2", "n2", 3, index, term)?);
        assert_eq!(
            effects
                .iter()
                .any(|e| matches!(e, Effect::SelectElectionTimeout { .. })),
            granted
        );
        assert!(ack(&mut core, &effects, 1)?.iter().any(|e| matches!(e, Effect::ReplyRpc { response: raft_types::RpcResponse::Vote(r), .. } if r.vote_granted == granted)));
    }
    Ok(())
}

fn client() -> RaftEvent {
    RaftEvent::ClientReceived {
        local_token: raft_types::LocalToken(1),
        key: raft_types::RequestKey {
            client_id: "c".into(),
            request_id: "1".into(),
        },
        request: raft_types::ClientRequest::ClusterStatus,
        deadline: LogicalTime(1000),
    }
}

#[test]
fn durable_noop_never_admits_clients_and_follower_redirects_known_hint() -> TestResult {
    let (mut core, _) = setup()?;
    let effects = leader(&mut core)?;
    // The first append starts before the no-op, so it carries it.
    assert!(sends(&effects).iter().all(|e| matches!(e, Effect::SendRpc { message: RpcRequest::Append(r), .. } if r.prev_log_index == LogIndex(0) && matches!(r.entries.as_slice(), [only] if only.index == LogIndex(1)))));
    assert_eq!(core.status()?.commit_index, LogIndex(0));
    assert!(
        matches!(core.step(client()).as_slice(), [Effect::ReplyClient { response: raft_types::ClientResponse::Error(e), .. }] if e.code == raft_types::ErrorCode::Unavailable)
    );
    let effects = core.step(append("n2", "n2", 2, 0, 0)?);
    ack(&mut core, &effects, 1)?;
    assert!(
        matches!(core.step(client()).as_slice(), [Effect::ReplyClient { response: raft_types::ClientResponse::NotLeader(h), .. }] if h.leader_id == Some(node("n2")?) && h.leader_address.as_deref() == Some("n2:1"))
    );
    Ok(())
}

#[test]
fn stale_noop_receipt_does_not_send_heartbeats_or_revive_leadership() -> TestResult {
    let (mut core, _) = setup()?;
    let requests = sends(&campaign(&mut core)?);
    let noop = core.step(complete(requests.first().ok_or("vote")?, 1, true)?);
    let higher = core.step(vote("n2", "n2", 2, 1, 1)?);
    assert_eq!(ack(&mut core, &higher, 1)?, Vec::<Effect>::new());
    let effects = ack(&mut core, &noop, 1)?;
    assert_eq!(sends(&effects), Vec::<Effect>::new());
    assert_eq!(core.status()?.role, Role::Follower);
    assert_eq!(core.status()?.term, raft_types::Term(2));
    Ok(())
}

#[test]
fn delayed_vote_response_higher_term_is_observed_as_follower() -> TestResult {
    let (mut core, _) = setup()?;
    let requests = sends(&campaign(&mut core)?);
    let contact = core.step(append("n2", "n2", 1, 0, 0)?);
    assert_eq!(core.status()?.role, Role::Follower);
    assert_ne!(contact, Vec::<Effect>::new());
    let effects = core.step(complete(requests.first().ok_or("vote")?, 7, false)?);
    assert_eq!(
        persist(&effects)?.1.hard_state.ok_or("hard")?.current_term,
        raft_types::Term(7)
    );
    Ok(())
}

#[test]
fn known_receipt_with_mismatched_effect_id_stops() -> TestResult {
    let (mut core, _) = setup()?;
    let effects = core.step(timeout(1, 10));
    let effect_id = persist(&effects)?.0;
    let stopped = core.step(RaftEvent::Persisted {
        effect_id,
        result: Ok(raft_types::StorageReceipt {
            effect_id: raft_types::EffectId(999),
            durable_log_end: LogIndex(0),
        }),
    });
    assert!(matches!(stopped.as_slice(), [Effect::StopNode { .. }]));
    Ok(())
}

#[test]
fn invalid_selected_delay_or_deadline_overflow_stops() -> TestResult {
    for (now, delay) in [(10, 0), (u64::MAX, 1), (9, 1)] {
        let (mut core, _) = setup()?;
        let effects = core.step(timeout(1, 10));
        let generation = selection(&effects)?;
        assert!(matches!(
            select(&mut core, generation, now, delay).as_slice(),
            [Effect::StopNode { .. }]
        ));
    }
    Ok(())
}

#[test]
fn replaced_timeout_selection_and_heartbeat_timer_are_stale() -> TestResult {
    let (mut core, _) = setup()?;
    let first = core.step(vote("n2", "n2", 1, 0, 0)?);
    let second = core.step(vote("n2", "n2", 1, 0, 0)?);
    assert_eq!(
        select(&mut core, selection(&first)?, 10, 20),
        Vec::<Effect>::new()
    );
    assert!(matches!(
        select(&mut core, selection(&second)?, 10, 20).as_slice(),
        [Effect::ArmTimer { .. }]
    ));
    let (mut core, _) = setup()?;
    let effects = leader(&mut core)?;
    let generation = effects
        .iter()
        .find_map(|e| match e {
            Effect::ArmTimer {
                kind: TimerKind::Heartbeat,
                generation,
                ..
            } => Some(*generation),
            _ => None,
        })
        .ok_or("heartbeat timer")?;
    let event = RaftEvent::TimerFired {
        kind: TimerKind::Heartbeat,
        generation,
        logical_time: LogicalTime(210),
    };
    assert_ne!(sends(&core.step(event.clone())), Vec::<Effect>::new());
    assert_eq!(core.step(event), Vec::<Effect>::new());
    Ok(())
}

#[test]
fn singleton_self_vote_and_noop_are_separately_durable() -> TestResult {
    let (mut core, _) = setup_with(&["n1"], HardState::default(), vec![])?;
    let start = core.step(timeout(1, 10));
    assert_eq!(core.status()?.role, Role::Candidate);
    let noop = ack(&mut core, &start, 0)?;
    assert_eq!(core.status()?.role, Role::Leader);
    assert_eq!(persist(&noop)?.1.entries.len(), 1);
    assert_eq!(sends(&noop), Vec::<Effect>::new());
    let effects = ack(&mut core, &noop, 1)?;
    assert!(effects.iter().any(|e| matches!(
        e,
        Effect::ArmTimer {
            kind: TimerKind::Heartbeat,
            ..
        }
    )));
    // A single voter commits its durable no-op alone and hands it to apply.
    assert_eq!(core.status()?.commit_index, LogIndex(1));
    assert!(effects.iter().any(|e| matches!(e, Effect::ApplyCommitted { entries } if matches!(entries.as_slice(), [only] if only.index == LogIndex(1)))));
    Ok(())
}

#[test]
fn snapshot_higher_term_is_durably_rejected_without_installation() -> TestResult {
    let (mut core, _) = setup()?;
    let effects = core.step(RaftEvent::RpcReceived {
        rpc_id: raft_types::RpcId(92),
        from: node("n2")?,
        message: RpcRequest::Snapshot(Box::new(raft_types::InstallSnapshotRequest {
            term: raft_types::Term(9),
            leader_id: node("n2")?,
            meta: raft_types::SnapshotMeta {
                format_version: 1,
                snapshot_id: "s".into(),
                last_included_index: LogIndex(1),
                last_included_term: raft_types::Term(1),
                committed_configuration: core.status()?.effective_configuration,
                byte_len: 0,
                sha256: String::new(),
            },
            offset: 0,
            data_base64: String::new(),
            done: true,
        })),
    });
    assert_eq!(
        persist(&effects)?.1.hard_state.ok_or("hard")?.current_term,
        raft_types::Term(9)
    );
    assert!(ack(&mut core, &effects, 0)?.iter().any(|e| matches!(e, Effect::ReplyRpc { response: raft_types::RpcResponse::Snapshot(r), .. } if !r.accepted && !r.installed)));
    Ok(())
}

#[test]
fn slow_self_vote_persist_delays_the_next_campaign() -> TestResult {
    let (mut core, _) = setup()?;
    let first = core.step(timeout(1, 10));
    let generation = selection(&first)?;
    select(&mut core, generation, 10, 100);
    // The self-vote fsync is still in flight when the next timeout fires.
    let second = core.step(timeout(generation.0, 110));
    assert_eq!(core.status()?.term, raft_types::Term(1));
    assert!(persist(&second).is_err());
    let requests = ack(&mut core, &first, 0)?;
    assert!(requests.iter().any(|e| matches!(e,
        Effect::SendRpc { message: RpcRequest::Vote(v), .. } if v.term == raft_types::Term(1))));
    Ok(())
}
