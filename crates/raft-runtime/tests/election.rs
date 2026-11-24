use std::sync::{Arc, Mutex};
use std::time::Duration;

use raft_core::{CoreConfig, RaftCore, election::ElectionTimer};
use raft_runtime::storage_worker::StorageWorker;
use raft_storage::{Fault, MemoryStorage, Storage};
use raft_types::{
    Configuration, Effect, LogIndex, LogicalTime, NodeId, PersistBatch, RaftEvent, RecoveredState,
    RpcId, RpcRequest, RpcResponse, StorageError, StorageReceipt, Term, TimerGeneration,
    VoteRequest,
};
use tokio::time::timeout;

type TestResult = Result<(), Box<dyn std::error::Error>>;

#[derive(Debug)]
struct SharedStorage(Arc<Mutex<MemoryStorage>>);

impl Storage for SharedStorage {
    fn recover(&mut self) -> Result<RecoveredState, StorageError> {
        self.0
            .lock()
            .map_err(|e| StorageError::Io(e.to_string()))?
            .recover()
    }

    fn persist(&mut self, batch: &PersistBatch) -> Result<StorageReceipt, StorageError> {
        self.0
            .lock()
            .map_err(|e| StorageError::Io(e.to_string()))?
            .persist(batch)
    }
}

fn node(id: &str) -> Result<NodeId, raft_types::EmptyNodeId> {
    NodeId::try_from(id.to_owned())
}

fn config() -> Result<CoreConfig, raft_types::EmptyNodeId> {
    Ok(CoreConfig {
        node_id: node("n1")?,
        election_timer: ElectionTimer {
            generation: TimerGeneration(1),
            deadline: LogicalTime(900),
        },
        snapshot_trigger_entries: u64::MAX,
        max_pending_membership: 64,
        max_membership_bytes: 262_144,
    })
}

fn vote(id: u64, candidate: NodeId) -> RaftEvent {
    RaftEvent::RpcReceived {
        rpc_id: RpcId(id),
        from: candidate.clone(),
        message: RpcRequest::Vote(VoteRequest {
            term: Term(1),
            candidate_id: candidate,
            last_log_index: LogIndex(0),
            last_log_term: Term(0),
        }),
    }
}

fn configuration() -> Result<Configuration, raft_types::EmptyNodeId> {
    Ok(Configuration {
        index: LogIndex(0),
        voters: [
            (node("n1")?, "n1:7000".into()),
            (node("n2")?, "n2:7000".into()),
            (node("n3")?, "n3:7000".into()),
            (node("n4")?, "n4:7000".into()),
        ]
        .into(),
    })
}

#[tokio::test]
async fn worker_completion_gates_vote_and_recovery_prevents_double_vote() -> TestResult {
    let storage = Arc::new(Mutex::new(MemoryStorage::new(configuration()?)));
    let shared = Arc::clone(&storage);
    let (mut worker, recovered) =
        StorageWorker::start(4, move || Ok(SharedStorage(shared))).await?;
    let mut core = RaftCore::new(recovered, config()?)?;
    let effects = core.step(vote(1, node("n2")?));
    assert!(
        !effects
            .iter()
            .any(|effect| matches!(effect, Effect::ReplyRpc { .. }))
    );
    let mut submissions = 0;
    for effect in effects {
        if let Effect::Persist { effect_id, batch } = effect {
            worker.try_persist(effect_id, batch)?;
            submissions += 1;
        }
    }
    assert_eq!(submissions, 1);
    let completion = timeout(Duration::from_secs(3), worker.next_completion())
        .await??
        .ok_or("missing persistence completion")?;
    let effects = core.step(completion);
    assert!(effects.iter().any(|effect| matches!(effect,
        Effect::ReplyRpc { rpc_id: RpcId(1), response: RpcResponse::Vote(reply) }
            if reply.term == Term(1) && reply.vote_granted
    )));
    assert_eq!(
        timeout(Duration::from_secs(3), worker.shutdown()).await??,
        [] as [RaftEvent; 0]
    );
    drop(core);

    storage.lock().map_err(|e| e.to_string())?.crash();
    let shared = Arc::clone(&storage);
    let (worker, recovered) = StorageWorker::start(4, move || Ok(SharedStorage(shared))).await?;
    assert_eq!(recovered.hard_state.current_term, Term(1));
    assert_eq!(recovered.hard_state.voted_for, Some(node("n2")?));
    let mut restarted = RaftCore::new(recovered, config()?)?;
    let effects = restarted.step(vote(2, node("n3")?));
    assert!(effects.iter().any(|effect| matches!(effect,
        Effect::ReplyRpc { rpc_id: RpcId(2), response: RpcResponse::Vote(reply) }
            if reply.term == Term(1) && !reply.vote_granted
    )));
    assert!(
        !effects
            .iter()
            .any(|effect| matches!(effect, Effect::Persist { .. }))
    );
    timeout(Duration::from_secs(3), worker.shutdown()).await??;
    Ok(())
}

#[tokio::test]
async fn worker_sync_failure_stops_core_without_granting_vote() -> TestResult {
    let mut storage = MemoryStorage::new(configuration()?);
    storage.fail_next(Fault::Sync);
    let (mut worker, recovered) = StorageWorker::start(4, move || Ok(storage)).await?;
    let mut core = RaftCore::new(recovered, config()?)?;
    let effects = core.step(vote(1, node("n2")?));
    assert!(
        !effects
            .iter()
            .any(|effect| matches!(effect, Effect::ReplyRpc { .. }))
    );
    let mut submissions = 0;
    for effect in effects {
        if let Effect::Persist { effect_id, batch } = effect {
            worker.try_persist(effect_id, batch)?;
            submissions += 1;
        }
    }
    assert_eq!(submissions, 1);
    let completion = timeout(Duration::from_secs(3), worker.next_completion())
        .await??
        .ok_or("missing persistence completion")?;
    assert!(matches!(
        &completion,
        RaftEvent::Persisted { result: Err(_), .. }
    ));
    assert!(matches!(
        core.step(completion).as_slice(),
        [Effect::StopNode { .. }]
    ));
    assert_eq!(core.step(vote(2, node("n3")?)), [] as [Effect; 0]);
    timeout(Duration::from_secs(3), worker.shutdown()).await??;
    Ok(())
}
