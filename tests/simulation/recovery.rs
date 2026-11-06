use raft_types::{
    ConfigurationChange, Effect, EffectId, LogEntry, LogIndex, LogPayload, RaftEvent,
    RecoveredSnapshot, RequestKey, Role, SnapshotMeta, StateMachineSnapshot, StorageError, Term,
};

use crate::support::{core, node, recovered};

#[test]
fn recovery_keeps_suffix_uncommitted_and_restores_snapshot_membership()
-> Result<(), Box<dyn std::error::Error>> {
    let mut state = recovered()?;
    state.hard_state.current_term = Term(7);
    state.hard_state.voted_for = Some(node("n2")?);
    let mut committed = state.initial_configuration.clone();
    committed.index = LogIndex(8);
    committed.voters.remove(&node("n4")?);
    state.snapshot = Some(RecoveredSnapshot {
        meta: SnapshotMeta {
            format_version: 1,
            snapshot_id: "s10".into(),
            last_included_index: LogIndex(10),
            last_included_term: Term(6),
            committed_configuration: committed.clone(),
            byte_len: 0,
            sha256: String::new(),
        },
        state_machine: StateMachineSnapshot {
            last_applied: LogIndex(10),
            ..StateMachineSnapshot::default()
        },
    });
    let mut effective = committed.clone();
    effective.index = LogIndex(11);
    effective.voters.remove(&node("n3")?);
    state.log.push(LogEntry {
        index: LogIndex(11),
        term: Term(7),
        payload: LogPayload::ConfigChange {
            key: RequestKey {
                client_id: "admin".into(),
                request_id: "2".into(),
            },
            change: ConfigurationChange::Remove {
                node_id: node("n3")?,
            },
            resulting_configuration: effective.clone(),
        },
    });
    let status = core(state)?.status()?;
    assert_eq!(status.role, Role::Follower);
    assert_eq!(status.term, Term(7));
    assert_eq!(
        (status.commit_index, status.last_applied),
        (LogIndex(10), LogIndex(10))
    );
    assert_eq!(status.committed_configuration, committed);
    assert_eq!(status.effective_configuration, effective);
    Ok(())
}

#[test]
fn durable_suffix_without_snapshot_is_not_committed() -> Result<(), Box<dyn std::error::Error>> {
    let mut state = recovered()?;
    state.log.push(LogEntry {
        index: LogIndex(1),
        term: Term(1),
        payload: LogPayload::Noop,
    });
    let status = core(state)?.status()?;
    assert_eq!(
        (status.commit_index, status.last_applied),
        (LogIndex(0), LogIndex(0))
    );
    Ok(())
}

#[test]
fn recovery_rejects_gaps_in_the_durable_suffix() -> Result<(), Box<dyn std::error::Error>> {
    let mut state = recovered()?;
    state.log.push(LogEntry {
        index: LogIndex(2),
        term: Term(1),
        payload: LogPayload::Noop,
    });
    assert!(core(state).is_err());
    Ok(())
}

#[test]
fn storage_failure_stops_node_without_followup_effects() -> Result<(), Box<dyn std::error::Error>> {
    let mut raft = core(recovered()?)?;
    assert_eq!(
        raft.step(RaftEvent::Persisted {
            effect_id: EffectId(1),
            result: Err(StorageError::Io("disk failure".into())),
        }),
        vec![Effect::StopNode {
            reason: "storage I/O failure: disk failure".into()
        }]
    );
    assert_eq!(
        raft.step(RaftEvent::ClientExpired {
            local_token: raft_types::LocalToken(1)
        }),
        Vec::<Effect>::new()
    );
    Ok(())
}

#[test]
fn core_recovers_from_memory_storage_after_crash() -> Result<(), Box<dyn std::error::Error>> {
    use raft_storage::{Fault, MemoryStorage, Storage};
    use raft_types::{HardState, PersistBatch};

    let mut storage = MemoryStorage::new(recovered()?.initial_configuration);
    storage.persist(&PersistBatch {
        effect_id: EffectId(1),
        hard_state: Some(HardState {
            current_term: Term(3),
            voted_for: Some(node("n2")?),
        }),
        truncate_from: None,
        entries: vec![LogEntry {
            index: LogIndex(1),
            term: Term(3),
            payload: LogPayload::Noop,
        }],
    })?;
    storage.fail_next(Fault::Sync);
    let lost = PersistBatch {
        effect_id: EffectId(2),
        hard_state: None,
        truncate_from: None,
        entries: vec![LogEntry {
            index: LogIndex(2),
            term: Term(3),
            payload: LogPayload::Noop,
        }],
    };
    assert!(storage.persist(&lost).is_err());
    storage.crash();
    let state = storage.recover()?;
    assert_eq!(state.log.len(), 1);
    let status = core(state)?.status()?;
    assert_eq!(status.term, Term(3));
    assert_eq!(status.commit_index, LogIndex(0));
    Ok(())
}
