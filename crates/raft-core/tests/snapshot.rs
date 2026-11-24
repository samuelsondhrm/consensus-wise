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
            snapshot_trigger_entries: u64::MAX,
            max_pending_membership: 64,
            max_membership_bytes: 262_144,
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
            snapshot_trigger_entries: u64::MAX,
            max_pending_membership: 64,
            max_membership_bytes: 262_144,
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
fn snapshot_already_covered_by_the_commit_index_reports_installed_without_install_effects()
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
        assert!(effects.iter().any(|effect| matches!(effect, Effect::ReplyRpc { response: raft_types::RpcResponse::Snapshot(reply), .. } if reply.accepted && reply.installed)));
        assert!(!effects.iter().any(|effect| matches!(
            effect,
            Effect::InstallSnapshot { .. } | Effect::CreateSnapshot { .. }
        )));
        assert_eq!(core.status()?.commit_index, LogIndex(5));
    }
    Ok(())
}

type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

fn n2() -> Result<NodeId, raft_types::EmptyNodeId> {
    NodeId::try_from("n2".to_owned())
}

/// Independent of the core codec, so the two check each other.
fn encode(bytes: &[u8]) -> String {
    const DIGITS: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut text = String::new();
    for group in bytes.chunks(3) {
        let byte = |i: usize| u32::from(group.get(i).copied().unwrap_or_default());
        let bits = (byte(0) << 16) | (byte(1) << 8) | byte(2);
        for position in 0..4 {
            let index = usize::try_from((bits >> (18 - 6 * position)) & 63).unwrap_or_default();
            text.push(match DIGITS.get(index) {
                Some(digit) if position <= group.len() => char::from(*digit),
                _ => '=',
            });
        }
    }
    text
}

/// n1 as a follower of leader n2 in term 1, receiving a snapshot at index 3.
struct Transfer {
    core: RaftCore,
    meta: SnapshotMeta,
    bytes: Vec<u8>,
    next_rpc: u64,
}

impl Transfer {
    fn new() -> TestResult<Self> {
        let mut core = core()?;
        let bytes = serde_json::to_vec(&raft_types::StateMachineSnapshot {
            last_applied: LogIndex(3),
            ..Default::default()
        })?;
        let configuration = core.status()?.effective_configuration;
        let meta =
            raft_storage::snapshot_meta(LogIndex(3), raft_types::Term(1), configuration, &bytes);
        // Adopt term 1 first so chunks do not need a hard-state write.
        let effects = core.step(RaftEvent::RpcReceived {
            rpc_id: raft_types::RpcId(1),
            from: n2()?,
            message: raft_types::RpcRequest::Vote(raft_types::VoteRequest {
                term: raft_types::Term(1),
                candidate_id: n2()?,
                last_log_index: LogIndex(0),
                last_log_term: raft_types::Term(0),
            }),
        });
        let effect_id = effects
            .iter()
            .find_map(|effect| match effect {
                Effect::Persist { effect_id, .. } => Some(*effect_id),
                _ => None,
            })
            .ok_or("term change was not persisted")?;
        let _ = core.step(RaftEvent::Persisted {
            effect_id,
            result: Ok(raft_types::StorageReceipt {
                effect_id,
                durable_log_end: LogIndex(0),
            }),
        });
        Ok(Self {
            core,
            meta,
            bytes,
            next_rpc: 10,
        })
    }

    fn send(&mut self, offset: u64, data: String, done: bool) -> TestResult<Vec<Effect>> {
        self.next_rpc += 1;
        Ok(self.core.step(RaftEvent::RpcReceived {
            rpc_id: raft_types::RpcId(self.next_rpc),
            from: n2()?,
            message: raft_types::RpcRequest::Snapshot(Box::new(
                raft_types::InstallSnapshotRequest {
                    term: raft_types::Term(1),
                    leader_id: n2()?,
                    meta: self.meta.clone(),
                    offset,
                    data_base64: data,
                    done,
                },
            )),
        }))
    }

    fn chunk(&self, from: usize, to: usize) -> String {
        encode(self.bytes.get(from..to).unwrap_or_default())
    }

    /// Sends the whole snapshot as one final chunk and returns the install effect ID.
    fn send_all(&mut self) -> TestResult<raft_types::EffectId> {
        let all = self.chunk(0, self.bytes.len());
        let effects = self.send(0, all, true)?;
        assert!(reply(&effects).is_none(), "reply must wait for the install");
        effects
            .iter()
            .find_map(|effect| match effect {
                Effect::InstallSnapshot {
                    effect_id, bytes, ..
                } if *bytes == self.bytes => Some(*effect_id),
                _ => None,
            })
            .ok_or_else(|| "no install effect with the staged bytes".into())
    }
}

fn reply(effects: &[Effect]) -> Option<raft_types::InstallSnapshotResponse> {
    effects.iter().find_map(|effect| match effect {
        Effect::ReplyRpc {
            response: raft_types::RpcResponse::Snapshot(reply),
            ..
        } => Some(reply.clone()),
        _ => None,
    })
}

fn answer(effects: &[Effect]) -> TestResult<(bool, u64)> {
    let reply = reply(effects).ok_or("chunk was not answered")?;
    assert!(!reply.installed);
    Ok((reply.accepted, reply.next_offset))
}

#[test]
fn follower_stages_chunks_in_order_and_reports_the_offset_it_expects() -> TestResult {
    let mut transfer = Transfer::new()?;
    let first = transfer.chunk(0, 4);
    assert_eq!(answer(&transfer.send(0, first, false)?)?, (true, 4));
    // A resent chunk after a lost reply, or a gap, reports the staged end.
    for offset in [2, 8] {
        let data = transfer.chunk(4, 8);
        assert_eq!(answer(&transfer.send(offset, data, false)?)?, (false, 4));
    }
    assert_eq!(
        answer(&transfer.send(4, "not base64!".into(), false)?)?,
        (false, 4)
    );
    // `done` before the advertised length discards the staged bytes.
    let short = transfer.chunk(4, 8);
    assert_eq!(answer(&transfer.send(4, short, true)?)?, (false, 0));
    let second = transfer.chunk(4, 8);
    assert_eq!(answer(&transfer.send(4, second, false)?)?, (false, 0));
    transfer.send_all()?;
    Ok(())
}

#[test]
fn install_completion_replies_and_moves_the_boundary_or_lets_the_leader_retry() -> TestResult {
    for rejected in [true, false] {
        let mut transfer = Transfer::new()?;
        let effect_id = transfer.send_all()?;
        let result = if rejected {
            Err(StorageError::InvalidBatch("sha256 mismatch".into()))
        } else {
            Ok(SnapshotReceipt {
                snapshot_id: transfer.meta.snapshot_id.clone(),
                durable_log_end: LogIndex(3),
            })
        };
        let effects = transfer.core.step(RaftEvent::SnapshotInstalled {
            effect_id,
            metadata: transfer.meta.clone(),
            result,
        });
        assert!(!effects.iter().any(|e| matches!(e, Effect::StopNode { .. })));
        let reply = reply(&effects).ok_or("install was not answered")?;
        let status = transfer.core.status()?;
        if rejected {
            assert_eq!(
                (reply.accepted, reply.installed, reply.next_offset),
                (false, false, 0)
            );
            assert_eq!(status.commit_index, LogIndex(0));
            // The leader can restart the transfer.
            transfer.send_all()?;
        } else {
            assert!(reply.accepted && reply.installed);
            assert_eq!(
                (status.commit_index, status.last_applied),
                (LogIndex(3), LogIndex(3))
            );
            let view = transfer.core.log_view(None, None);
            assert_eq!(view.snapshot_meta, Some(transfer.meta.clone()));
        }
    }
    Ok(())
}
