use super::*;
use raft_storage::{FileStorage, SnapshotChunk, snapshot_meta};
use raft_types::{
    InstallSnapshotRequest, InstallSnapshotResponse, LogEntry, LogPayload, OperationResult,
    SnapshotMeta, SnapshotReceipt, StateMachineSnapshot,
};
use std::{fs, path::PathBuf};

fn append() -> LogPayload {
    LogPayload::Client {
        key: RequestKey {
            client_id: "client".into(),
            request_id: "1".into(),
        },
        command: ClientCommand::Single(Operation::Append {
            key: "k".into(),
            value: "x".into(),
        }),
    }
}

#[tokio::test]
async fn snapshot_tcp_limits_raw_bytes_and_returns_the_peer_resume_offset() -> TestResult {
    let mut config = config()?;
    config.limits.snapshot_chunk_bytes = 4;
    let (storage, _) = memory(&config).await?;
    let leader_id = config.node_id.clone();
    let peer = NodeId::try_from("node-2".to_owned())?;
    let expected = InstallSnapshotRequest {
        term: Term(3),
        leader_id: leader_id.clone(),
        meta: snapshot_meta(
            LogIndex(9),
            Term(2),
            config.initial_configuration.clone(),
            b"abcdefgh",
        ),
        offset: 4,
        data_base64: "ZWZnaA==".into(), // Four raw bytes.
        done: true,
    };
    let mut over_limit = expected.clone();
    // Five raw bytes have the same padded wire length as four.
    over_limit.data_base64 = "ZGVmZ2g=".into();
    let reply = InstallSnapshotResponse {
        term: Term(3),
        accepted: false,
        next_offset: 0,
        installed: false,
    };
    let response = reply.clone();
    let (tx, mut requests) = mpsc::unbounded_channel();
    let receiver = actor(config, storage, move |event| match event {
        RaftEvent::RpcReceived {
            rpc_id,
            from,
            message: RpcRequest::Snapshot(request),
        } => {
            let _ = tx.send((from, request));
            vec![Effect::ReplyRpc {
                rpc_id,
                response: RpcResponse::Snapshot(response.clone()),
            }]
        }
        _ => Vec::new(),
    });
    let (address, server) = start(receiver).await?;
    assert!(
        matches!(exchange(address, Request::InstallSnapshot(Box::new(over_limit.clone()))).await?,
        Response::Error { error } if error.code == ErrorCode::InvalidRequest
        && error.outcome == Outcome::NotSubmitted)
    );

    let outbound = |request| Outbound {
        rpc_id: RpcId(7),
        peer: peer.clone(),
        message: RpcRequest::Snapshot(Box::new(request)),
        term: Term(3),
        generation: TimerGeneration(2),
        enqueued_at: Instant::now(),
        deadline: Instant::now() + WAIT,
        address: Some(address.to_string()),
    };
    assert!(matches!(
        outbound(over_limit).send(1_048_576, 4).await,
        RaftEvent::RpcCompleted {
            rpc_id: RpcId(7),
            result: Err(TransportError::InvalidFrame(_)),
            ..
        }
    ));
    assert!(requests.try_recv().is_err());

    assert_eq!(
        outbound(expected.clone()).send(1_048_576, 4).await,
        RaftEvent::RpcCompleted {
            rpc_id: RpcId(7),
            peer,
            sent_term: Term(3),
            generation: TimerGeneration(2),
            result: Ok(RpcResponse::Snapshot(reply)),
        }
    );
    assert_eq!(
        timeout(WAIT, requests.recv()).await?,
        Some((leader_id, Box::new(expected)))
    );
    server.abort();
    Ok(())
}

#[tokio::test]
async fn creates_at_the_applied_boundary_and_recovers_kv_and_dedup_from_disk() -> TestResult {
    struct RemoveDir(PathBuf);
    impl Drop for RemoveDir {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }

    let config = config()?;
    let dir = RemoveDir(std::env::temp_dir().join(format!(
        "raft-runtime-snapshot-{}-{:016x}",
        std::process::id(),
        fastrand::u64(..)
    )));
    fs::create_dir(&dir.0)?;
    let cluster_id = config.cluster_id.clone();
    let node_id = config.node_id.clone();
    let initial = config.initial_configuration.clone();
    let path = dir.0.clone();
    let (storage, _) = StorageWorker::start(1, move || {
        Ok(FileStorage::open(path, cluster_id, node_id, initial))
    })
    .await?;
    let (tx, mut events) = mpsc::unbounded_channel();
    let expected_config = config.initial_configuration.clone();
    let create = |index| Effect::CreateSnapshot {
        effect_id: EffectId(index),
        through_index: LogIndex(index),
        term: Term(1),
        configuration: expected_config.clone(),
    };
    let mut actor = actor(config.clone(), storage, move |event| {
        let _ = tx.send(event);
        Vec::new()
    });
    let payload = append();
    let _ = actor.kv.apply(LogIndex(1), &payload)?;
    actor.dispatch(vec![create(2)])?;
    actor.run_snapshot().await?;
    assert!(matches!(
        next(&mut events).await?,
        RaftEvent::SnapshotPrepared {
            effect_id: EffectId(2),
            result: Err(StorageError::InvalidBatch(_)),
            ..
        }
    ));
    assert!(!dir.0.join("snapshots/current.json").exists());

    actor.dispatch(vec![create(1)])?;
    actor.run_snapshot().await?;
    assert!(matches!(
        next(&mut events).await?,
        RaftEvent::SnapshotPrepared { effect_id: EffectId(1), result: Ok(_), metadata, }
            if metadata.last_included_index == LogIndex(1) && metadata.committed_configuration == expected_config
    ));
    actor.finish(Ok(())).await?;
    let mut backend = FileStorage::open(&dir.0, config.cluster_id, config.node_id, expected_config);
    let snapshot = backend
        .recover()?
        .snapshot
        .ok_or("missing recovered snapshot")?;
    assert_eq!(snapshot.meta.last_included_index, LogIndex(1));
    let mut restarted = KvStateMachine::default();
    restarted.restore_snapshot(snapshot.state_machine)?;
    let _ = restarted.apply(LogIndex(2), &payload)?;
    assert_eq!(
        restarted.query(&Operation::Get { key: "k".into() })?,
        OperationResult::Value("x".into())
    );
    Ok(())
}

struct PublishProbe {
    storage: MemoryStorage,
    calls: mpsc::UnboundedSender<()>,
    fail: bool,
}

impl Storage for PublishProbe {
    fn recover(&mut self) -> Result<RecoveredState, StorageError> {
        self.storage.recover()
    }

    fn publish_snapshot(
        &mut self,
        meta: &SnapshotMeta,
        bytes: &[u8],
    ) -> Result<SnapshotReceipt, StorageError> {
        let _ = self.calls.send(());
        if self.fail {
            self.storage.fail_next(Fault::Sync);
        }
        self.storage.publish_snapshot(meta, bytes)
    }
}

#[tokio::test]
async fn installs_only_after_validation_and_durable_publication() -> TestResult {
    for (invalid_kv, fail_write) in [(true, false), (false, true), (false, false)] {
        let config = config()?;
        let initial = config.initial_configuration.clone();
        let (calls, mut attempts) = mpsc::unbounded_channel();
        let (storage, _) = StorageWorker::start(1, move || {
            Ok(PublishProbe {
                storage: MemoryStorage::new(initial),
                calls,
                fail: fail_write,
            })
        })
        .await?;
        let (tx, mut events) = mpsc::unbounded_channel();
        let mut donor = KvStateMachine::default();
        let _ = donor.apply(LogIndex(1), &LogPayload::Noop)?;
        let _ = donor.apply(LogIndex(2), &append())?;
        let mut snapshot = donor.export_snapshot()?;
        if invalid_kv {
            snapshot.dedup.extend(donor.export_snapshot()?.dedup);
        }
        let bytes = serde_json::to_vec(&snapshot)?;
        let meta = snapshot_meta(
            LogIndex(2),
            Term(1),
            config.initial_configuration.clone(),
            &bytes,
        );
        let mut actor = actor(config, storage, move |event| {
            let _ = tx.send(event);
            Vec::new()
        });
        let _ = actor.kv.apply(LogIndex(1), &LogPayload::Noop)?;
        let mut effects = Vec::new();
        if !invalid_kv {
            effects.push(Effect::ApplyCommitted {
                entries: vec![LogEntry {
                    index: LogIndex(3),
                    term: Term(1),
                    payload: append(),
                }],
            });
        }
        effects.push(Effect::InstallSnapshot {
            effect_id: EffectId(4),
            meta,
            bytes,
        });
        actor.dispatch(effects)?;
        assert_eq!(actor.kv.last_applied(), LogIndex(1));
        let result = actor.run_snapshot().await;
        let RaftEvent::SnapshotInstalled {
            effect_id,
            result: published,
            ..
        } = next(&mut events).await?
        else {
            return Err("expected install completion".into());
        };
        assert_eq!(effect_id, EffectId(4));
        if invalid_kv {
            result?;
            assert!(matches!(published, Err(StorageError::InvalidBatch(_))));
            assert_eq!(actor.kv.last_applied(), LogIndex(1));
            assert!(attempts.try_recv().is_err());
        } else if fail_write {
            assert!(matches!(
                result,
                Err(ActorError::Storage(StorageError::Io(_)))
            ));
            assert!(matches!(published, Err(StorageError::Io(_))));
            assert_eq!(actor.kv.last_applied(), LogIndex(1));
            assert_eq!(timeout(WAIT, attempts.recv()).await?, Some(()));
            assert!(events.try_recv().is_err());
        } else {
            result?;
            assert!(published.is_ok());
            assert_eq!(timeout(WAIT, attempts.recv()).await?, Some(()));
            assert!(matches!(
                next(&mut events).await?,
                RaftEvent::Applied {
                    through_index: LogIndex(3),
                    ..
                }
            ));
            assert_eq!(
                actor.kv.query(&Operation::Get { key: "k".into() })?,
                OperationResult::Value("x".into())
            );
        }
        actor.storage.shutdown().await?;
    }
    Ok(())
}

#[tokio::test]
async fn worker_orders_wal_publication_and_chunk_reads_under_one_budget() -> TestResult {
    use crate::storage_worker::{SnapshotPublication, SnapshotSubmission};

    let initial = config()?.initial_configuration;
    let bytes = serde_json::to_vec(&StateMachineSnapshot {
        last_applied: LogIndex(1),
        values: BTreeMap::new(),
        dedup: Vec::new(),
    })?;
    let metadata = snapshot_meta(LogIndex(1), Term(1), initial.clone(), &bytes);
    let (mut worker, _) = StorageWorker::start(3, move || Ok(MemoryStorage::new(initial))).await?;
    worker.try_persist(
        EffectId(1),
        PersistBatch {
            effect_id: EffectId(1),
            hard_state: None,
            truncate_from: None,
            entries: vec![LogEntry {
                index: LogIndex(1),
                term: Term(1),
                payload: LogPayload::Noop,
            }],
        },
    )?;
    worker.try_publish_snapshot(SnapshotSubmission {
        publication: SnapshotPublication::Create,
        effect_id: EffectId(2),
        metadata: metadata.clone(),
        bytes: bytes.clone(),
    })?;
    let chunk = SnapshotChunk {
        id: metadata.snapshot_id,
        offset: 2,
        max_bytes: 7,
    };
    let read = worker.try_read_snapshot(chunk.clone())?;
    assert_eq!(worker.pending(), 3);
    assert!(matches!(
        worker.try_read_snapshot(chunk),
        Err(mpsc::error::TrySendError::Full(_))
    ));
    let actual = timeout(WAIT, read).await??;
    assert_eq!(actual, bytes.get(2..9).ok_or("missing expected chunk")?);
    assert_eq!(worker.pending(), 2);
    let completions = worker.shutdown().await?;
    assert!(matches!(
        completions.as_slice(),
        [
            RaftEvent::Persisted {
                effect_id: EffectId(1),
                result: Ok(_),
                ..
            },
            RaftEvent::SnapshotPrepared {
                effect_id: EffectId(2),
                result: Ok(_),
                ..
            },
        ]
    ));
    Ok(())
}

#[tokio::test]
async fn chunk_reads_return_to_core_and_never_stall_snapshot_publication() -> TestResult {
    let mut config = config()?;
    config.limits.snapshot_chunk_bytes = 4;
    let initial = config.initial_configuration.clone();
    let bytes = serde_json::to_vec(&StateMachineSnapshot {
        last_applied: LogIndex(1),
        values: BTreeMap::new(),
        dedup: Vec::new(),
    })?;
    let meta = snapshot_meta(LogIndex(1), Term(1), initial.clone(), &bytes);
    let mut published = MemoryStorage::new(initial);
    published.recover()?;
    published.publish_snapshot(&meta, &bytes)?;
    let (storage, _) = StorageWorker::start(4, move || Ok(published)).await?;
    let (tx, mut events) = mpsc::unbounded_channel();
    let mut actor = actor(config.clone(), storage, move |event| {
        let _ = tx.send(event);
        Vec::new()
    });
    let _ = actor.kv.apply(LogIndex(1), &LogPayload::Noop)?;
    let _ = actor.kv.apply(LogIndex(2), &LogPayload::Noop)?;
    // `dispatch` pops from the end: the read is queued first.
    actor.dispatch(vec![
        Effect::CreateSnapshot {
            effect_id: EffectId(2),
            through_index: LogIndex(2),
            term: Term(1),
            configuration: config.initial_configuration.clone(),
        },
        Effect::ReadSnapshotChunk {
            effect_id: EffectId(1),
            snapshot_id: meta.snapshot_id.clone(),
            offset: 2,
        },
    ])?;
    // The read still holds its worker slot; publication must not wait for it.
    timeout(WAIT, actor.run_snapshot()).await??;
    assert!(matches!(
        next(&mut events).await?,
        RaftEvent::SnapshotPrepared {
            effect_id: EffectId(2),
            result: Ok(_),
            ..
        }
    ));
    let read = timeout(WAIT, actor.rpc_tasks.join_next())
        .await?
        .ok_or("missing chunk read")??;
    assert_eq!(
        read,
        RaftEvent::SnapshotChunkRead {
            effect_id: EffectId(1),
            result: Ok(bytes.get(2..6).ok_or("short snapshot")?.to_vec()),
        }
    );
    actor.storage.shutdown().await?;
    Ok(())
}

/// Memory storage whose chunk reads wait for the test to release them.
struct GatedReads {
    storage: MemoryStorage,
    gate: std::sync::mpsc::Receiver<()>,
}

impl Storage for GatedReads {
    fn recover(&mut self) -> Result<RecoveredState, StorageError> {
        self.storage.recover()
    }

    fn persist(&mut self, batch: &PersistBatch) -> Result<StorageReceipt, StorageError> {
        self.storage.persist(batch)
    }

    fn publish_snapshot(
        &mut self,
        meta: &SnapshotMeta,
        bytes: &[u8],
    ) -> Result<SnapshotReceipt, StorageError> {
        self.storage.publish_snapshot(meta, bytes)
    }

    fn read_snapshot(&mut self, chunk: &SnapshotChunk) -> Result<Vec<u8>, StorageError> {
        self.gate
            .recv()
            .map_err(|_| StorageError::Io("read gate closed".into()))?;
        self.storage.read_snapshot(chunk)
    }
}

fn persist(id: u64, index: u64) -> Effect {
    Effect::Persist {
        effect_id: EffectId(id),
        batch: PersistBatch {
            effect_id: EffectId(id),
            hard_state: None,
            truncate_from: None,
            entries: vec![LogEntry {
                index: LogIndex(index),
                term: Term(1),
                payload: LogPayload::Noop,
            }],
        },
    }
}

#[tokio::test]
async fn publication_waits_for_a_held_read_slot_and_keeps_persist_order() -> TestResult {
    let mut config = config()?;
    config.limits.actor_channel_capacity = 1;
    let initial = config.initial_configuration.clone();
    let state = |index| {
        serde_json::to_vec(&StateMachineSnapshot {
            last_applied: LogIndex(index),
            values: BTreeMap::new(),
            dedup: Vec::new(),
        })
    };
    let first = state(1)?;
    let meta = snapshot_meta(LogIndex(1), Term(1), initial.clone(), &first);
    let mut published = MemoryStorage::new(initial.clone());
    published.recover()?;
    published.publish_snapshot(&meta, &first)?;
    let (release, gate) = std::sync::mpsc::channel();
    let (storage, _) = StorageWorker::start(1, move || {
        Ok(GatedReads {
            storage: published,
            gate,
        })
    })
    .await?;
    let (tx, mut events) = mpsc::unbounded_channel();
    let mut actor = actor(config, storage, move |event| {
        let _ = tx.send(event);
        Vec::new()
    });
    let _ = actor.kv.apply(LogIndex(1), &LogPayload::Noop)?;
    let _ = actor.kv.apply(LogIndex(2), &LogPayload::Noop)?;
    // `dispatch` pops from the end: read, persist 2, create at 2, persist 3.
    actor.dispatch(vec![
        persist(4, 3),
        Effect::CreateSnapshot {
            effect_id: EffectId(3),
            through_index: LogIndex(2),
            term: Term(1),
            configuration: initial,
        },
        persist(2, 2),
        Effect::ReadSnapshotChunk {
            effect_id: EffectId(1),
            snapshot_id: meta.snapshot_id.clone(),
            offset: 0,
        },
    ])?;
    // The read holds the only slot, so persist 2 is deferred behind it.
    assert_eq!(actor.persists.len(), 1);
    let run = async {
        while actor.snapshot.is_some() {
            actor.run_snapshot().await?;
        }
        Ok::<_, ActorError>(())
    };
    let unblock = async {
        tokio::task::yield_now().await;
        release.send(())
    };
    let (ran, released) = timeout(WAIT, async { tokio::join!(run, unblock) }).await?;
    ran?;
    released?;

    let mut order = Vec::new();
    while order.len() < 3 {
        order.push(match next(&mut events).await? {
            RaftEvent::Persisted {
                effect_id,
                result: Ok(_),
            } => format!("persisted {}", effect_id.0),
            RaftEvent::SnapshotPrepared {
                effect_id,
                result: Ok(_),
                ..
            } => format!("prepared {}", effect_id.0),
            other => return Err(format!("unexpected event {other:?}").into()),
        });
        if order.len() == 2 {
            // Persist 3 follows the snapshot and completes through the normal loop.
            let completion = actor.storage.next_completion().await?;
            actor.on_storage_completion(completion)?;
        }
    }
    assert_eq!(order, ["persisted 2", "prepared 3", "persisted 4"]);
    let read = timeout(WAIT, actor.rpc_tasks.join_next())
        .await?
        .ok_or("missing chunk read")??;
    assert_eq!(
        read,
        RaftEvent::SnapshotChunkRead {
            effect_id: EffectId(1),
            result: Ok(first),
        }
    );
    actor.storage.shutdown().await?;
    Ok(())
}
