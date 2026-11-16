use raft_core::{CoreConfig, RaftCore, election::ElectionTimer};
use raft_types::{
    Configuration, Effect, HardState, LogIndex, LogicalTime, NodeId, RaftEvent, RecoveredState,
    SnapshotMeta, SnapshotReceipt, StorageError, TimerGeneration, TimerKind,
};

fn core() -> Result<RaftCore, Box<dyn std::error::Error>> {
    let node_id = NodeId::try_from("n1".to_owned())?;
    Ok(RaftCore::new(
        core_recovered()?,
        CoreConfig {
            node_id,
            election_timer: ElectionTimer {
                generation: TimerGeneration(1),
                deadline: LogicalTime(10),
            },
        },
    )?)
}

fn core_with_snapshot(index: u64) -> Result<RaftCore, Box<dyn std::error::Error>> {
    let mut recovered = core_recovered()?;
    recovered.hard_state.current_term = raft_types::Term(2);
    recovered.snapshot = Some(raft_types::RecoveredSnapshot {
        meta: SnapshotMeta {
            last_included_index: LogIndex(index),
            last_included_term: raft_types::Term(2),
            ..metadata()?
        },
        state_machine: raft_types::StateMachineSnapshot {
            last_applied: LogIndex(index),
            ..Default::default()
        },
    });
    Ok(RaftCore::new(
        recovered,
        CoreConfig {
            node_id: NodeId::try_from("n1".to_owned())?,
            election_timer: ElectionTimer {
                generation: TimerGeneration(1),
                deadline: LogicalTime(10),
            },
        },
    )?)
}

#[test]
fn applied_at_max_after_snapshot_boundary_fails_stopped_without_overflow()
-> Result<(), Box<dyn std::error::Error>> {
    let mut core = core_with_snapshot(u64::MAX - 1)?;
    let event = || RaftEvent::Applied {
        through_index: LogIndex(u64::MAX),
        results: vec![raft_types::AppliedEntry {
            index: LogIndex(u64::MAX),
            result: raft_types::ApplyResult::Noop,
        }],
    };

    assert!(
        core.step(event())
            .iter()
            .any(|effect| matches!(effect, Effect::StopNode { .. }))
    );
    assert_eq!(core.step(event()), Vec::<Effect>::new());
    Ok(())
}

fn core_recovered() -> Result<RecoveredState, Box<dyn std::error::Error>> {
    let voters = ["n1", "n2", "n3"]
        .into_iter()
        .map(|name| Ok((NodeId::try_from(name.to_owned())?, format!("{name}:1"))))
        .collect::<Result<_, raft_types::EmptyNodeId>>()?;
    Ok(RecoveredState {
        hard_state: HardState::default(),
        snapshot: None,
        log: vec![],
        initial_configuration: Configuration {
            index: LogIndex(0),
            voters,
        },
    })
}

#[test]
fn ordinary_persist_invalid_batch_fail_stops() -> Result<(), Box<dyn std::error::Error>> {
    let mut core = core()?;
    let effects = core.step(RaftEvent::TimerFired {
        kind: TimerKind::Election,
        generation: TimerGeneration(1),
        logical_time: LogicalTime(10),
    });
    let effect_id = effects
        .iter()
        .find_map(|effect| match effect {
            Effect::Persist { effect_id, .. } => Some(*effect_id),
            _ => None,
        })
        .ok_or("campaign did not emit a persist effect")?;

    let effects = core.step(RaftEvent::Persisted {
        effect_id,
        result: Err(StorageError::InvalidBatch("invalid batch".into())),
    });
    assert!(
        effects
            .iter()
            .any(|effect| matches!(effect, Effect::StopNode { .. }))
    );
    Ok(())
}

fn metadata() -> Result<SnapshotMeta, Box<dyn std::error::Error>> {
    Ok(SnapshotMeta {
        format_version: 1,
        snapshot_id: "snapshot".into(),
        last_included_index: LogIndex(0),
        last_included_term: raft_types::Term(0),
        committed_configuration: Configuration {
            index: LogIndex(0),
            voters: [(NodeId::try_from("n1".to_owned())?, "n1:1".into())]
                .into_iter()
                .collect(),
        },
        byte_len: 0,
        sha256: String::new(),
    })
}

fn completion(
    prepared: bool,
    result: Result<SnapshotReceipt, StorageError>,
) -> Result<RaftEvent, Box<dyn std::error::Error>> {
    let effect_id = raft_types::EffectId(99);
    let metadata = metadata()?;
    Ok(if prepared {
        RaftEvent::SnapshotPrepared {
            effect_id,
            metadata,
            result,
        }
    } else {
        RaftEvent::SnapshotInstalled {
            effect_id,
            metadata,
            result,
        }
    })
}

#[test]
fn snapshot_validation_errors_do_not_stop_node_and_voting_continues()
-> Result<(), Box<dyn std::error::Error>> {
    for prepared in [true, false] {
        for error in [
            StorageError::InvalidBatch("bad snapshot".into()),
            StorageError::Compacted(LogIndex(1)),
            StorageError::Unsupported("snapshot"),
        ] {
            let mut core = core()?;
            let before = core.status()?;
            let effects = core.step(completion(prepared, Err(error))?);
            assert!(
                !effects
                    .iter()
                    .any(|effect| matches!(effect, Effect::StopNode { .. }))
            );
            let after = core.status()?;
            assert_eq!(after.term, before.term);
            assert_eq!(after.commit_index, before.commit_index);
            assert_eq!(after.last_applied, before.last_applied);

            let effects = core.step(RaftEvent::RpcReceived {
                rpc_id: raft_types::RpcId(1),
                from: NodeId::try_from("n2".to_owned())?,
                message: raft_types::RpcRequest::Vote(raft_types::VoteRequest {
                    term: raft_types::Term(1),
                    candidate_id: NodeId::try_from("n2".to_owned())?,
                    last_log_index: LogIndex(0),
                    last_log_term: raft_types::Term(0),
                }),
            });
            let persist = effects
                .iter()
                .find_map(|effect| match effect {
                    Effect::Persist { effect_id, batch } => Some((*effect_id, batch)),
                    _ => None,
                })
                .ok_or("vote was not persisted")?;
            assert_eq!(
                persist
                    .1
                    .hard_state
                    .as_ref()
                    .and_then(|hard| hard.voted_for.as_ref()),
                Some(&NodeId::try_from("n2".to_owned())?)
            );
            assert!(
                !effects
                    .iter()
                    .any(|effect| matches!(effect, Effect::StopNode { .. }))
            );
        }
    }
    Ok(())
}

#[test]
fn snapshot_io_and_corruption_errors_fail_stop() -> Result<(), Box<dyn std::error::Error>> {
    for prepared in [true, false] {
        for error in [
            StorageError::Io("disk".into()),
            StorageError::Corruption("bad".into()),
        ] {
            let mut core = core()?;
            assert!(
                core.step(completion(prepared, Err(error))?)
                    .iter()
                    .any(|effect| matches!(effect, Effect::StopNode { .. }))
            );
            assert_eq!(
                core.step(completion(
                    prepared,
                    Ok(SnapshotReceipt {
                        snapshot_id: "s".into(),
                        durable_log_end: LogIndex(0)
                    }),
                )?),
                Vec::<Effect>::new()
            );
        }
    }
    Ok(())
}

#[test]
fn unsolicited_snapshot_completions_cannot_change_consensus_state()
-> Result<(), Box<dyn std::error::Error>> {
    let mut core = core_with_snapshot(5)?;
    let before = core.status()?;
    for prepared in [true, false] {
        let effects = core.step(completion(
            prepared,
            Ok(SnapshotReceipt {
                snapshot_id: "s".into(),
                durable_log_end: LogIndex(5),
            }),
        )?);
        assert_eq!(effects, Vec::<Effect>::new());
        assert_eq!(core.status()?, before);
    }
    Ok(())
}

#[test]
fn stale_or_unimplemented_snapshot_rpc_is_rejected_without_install_effects()
-> Result<(), Box<dyn std::error::Error>> {
    let mut core = core_with_snapshot(5)?;
    for included in [4, 5] {
        let config = core.status()?.effective_configuration;
        let effects = core.step(RaftEvent::RpcReceived {
            rpc_id: raft_types::RpcId(included),
            from: NodeId::try_from("n2".to_owned())?,
            message: raft_types::RpcRequest::Snapshot(Box::new(
                raft_types::InstallSnapshotRequest {
                    term: raft_types::Term(2),
                    leader_id: NodeId::try_from("n2".to_owned())?,
                    meta: SnapshotMeta {
                        last_included_index: LogIndex(included),
                        last_included_term: raft_types::Term(2),
                        committed_configuration: config,
                        ..metadata()?
                    },
                    offset: 0,
                    data_base64: String::new(),
                    done: true,
                },
            )),
        });
        assert!(effects.iter().any(|effect| matches!(effect, Effect::ReplyRpc { response: raft_types::RpcResponse::Snapshot(reply), .. } if !reply.accepted && !reply.installed && reply.next_offset == 0)));
        assert!(!effects.iter().any(|effect| matches!(
            effect,
            Effect::InstallSnapshot { .. } | Effect::CreateSnapshot { .. }
        )));
    }
    Ok(())
}
