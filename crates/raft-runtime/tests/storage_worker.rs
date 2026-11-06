use raft_runtime::storage_worker::{StorageWorker, SubmitError, WorkerError};
use raft_storage::{Fault, MemoryStorage, Storage};
use raft_types::{
    Configuration, EffectId, LogEntry, LogIndex, LogPayload, PersistBatch, RaftEvent,
    RecoveredState, StorageError, StorageReceipt, Term,
};
use std::{
    collections::BTreeMap,
    rc::Rc,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
        mpsc as sync_mpsc,
    },
    thread::{self, ThreadId},
    time::Duration,
};
use tokio::{sync::mpsc, time::timeout};

type TestResult = Result<(), Box<dyn std::error::Error>>;
const DEADLINE: Duration = Duration::from_secs(3);

fn configuration() -> Configuration {
    Configuration {
        index: LogIndex(0),
        voters: BTreeMap::new(),
    }
}

fn batch(id: u64, index: u64) -> PersistBatch {
    PersistBatch {
        effect_id: EffectId(id),
        hard_state: None,
        truncate_from: None,
        entries: vec![LogEntry {
            index: LogIndex(index),
            term: Term(1),
            payload: LogPayload::Noop,
        }],
    }
}

async fn next(worker: &mut StorageWorker) -> Result<RaftEvent, Box<dyn std::error::Error>> {
    timeout(DEADLINE, worker.next_completion())
        .await??
        .ok_or_else(|| "missing completion".into())
}

async fn stop(worker: StorageWorker) -> Result<Vec<RaftEvent>, Box<dyn std::error::Error>> {
    Ok(timeout(DEADLINE, worker.shutdown()).await??)
}

fn completion(
    event: RaftEvent,
    expected: u64,
) -> Result<Result<StorageReceipt, StorageError>, Box<dyn std::error::Error>> {
    match event {
        RaftEvent::Persisted { effect_id, result } => {
            assert_eq!(effect_id, EffectId(expected));
            Ok(result)
        }
        _ => Err("unexpected completion event".into()),
    }
}

#[derive(Debug)]
struct Call {
    stage: &'static str,
    effect: Option<EffectId>,
    thread: ThreadId,
}

#[derive(Debug, Default)]
enum Behavior {
    #[default]
    Normal,
    Fail(u64),
    WrongReceipt,
    Panic,
    Block {
        release: sync_mpsc::Receiver<()>,
    },
}

#[derive(Debug, Default)]
enum CallFault {
    #[default]
    None,
    Error,
    Panic,
}

#[derive(Debug, Default)]
struct Options {
    open_fault: CallFault,
    recover_fault: CallFault,
    recover_gate: Option<sync_mpsc::Receiver<()>>,
    behavior: Behavior,
}

#[derive(Debug)]
struct ProbeStorage {
    memory: MemoryStorage,
    calls: mpsc::UnboundedSender<Call>,
    options: Options,
    _thread_local: Rc<()>,
}

impl ProbeStorage {
    fn record(&self, stage: &'static str, effect: Option<EffectId>) {
        record(&self.calls, stage, effect);
    }
}

fn record(calls: &mpsc::UnboundedSender<Call>, stage: &'static str, effect: Option<EffectId>) {
    let _ = calls.send(Call {
        stage,
        effect,
        thread: thread::current().id(),
    });
}

impl Storage for ProbeStorage {
    fn recover(&mut self) -> Result<RecoveredState, StorageError> {
        self.record("recover", None);
        if matches!(self.options.recover_fault, CallFault::Panic) {
            std::panic::resume_unwind(Box::new("recovery panic"));
        }
        if let Some(gate) = &self.options.recover_gate {
            gate.recv()
                .map_err(|error| StorageError::Io(error.to_string()))?;
        }
        if matches!(self.options.recover_fault, CallFault::Error) {
            return Err(StorageError::Corruption("injected recovery failure".into()));
        }
        self.memory.recover()
    }

    fn persist(&mut self, batch: &PersistBatch) -> Result<StorageReceipt, StorageError> {
        self.record("persist", Some(batch.effect_id));
        match &self.options.behavior {
            Behavior::Fail(id) if *id == batch.effect_id.0 => {
                return Err(StorageError::Io("injected persistence failure".into()));
            }
            Behavior::Panic => std::panic::resume_unwind(Box::new("persistence panic")),
            Behavior::Block { release } => {
                release
                    .recv()
                    .map_err(|error| StorageError::Io(error.to_string()))?;
            }
            _ => {}
        }
        let mut receipt = self.memory.persist(batch)?;
        if matches!(self.options.behavior, Behavior::WrongReceipt) {
            receipt.effect_id = EffectId(999);
        }
        self.record("persisted", Some(batch.effect_id));
        Ok(receipt)
    }
}

impl Drop for ProbeStorage {
    fn drop(&mut self) {
        self.record("drop", None);
    }
}

fn probe(
    options: Options,
) -> (
    impl FnOnce() -> Result<ProbeStorage, StorageError> + Send + 'static,
    mpsc::UnboundedReceiver<Call>,
) {
    let (calls, receiver) = mpsc::unbounded_channel();
    let open = move || {
        record(&calls, "open", None);
        if matches!(options.open_fault, CallFault::Panic) {
            std::panic::resume_unwind(Box::new("open panic"));
        }
        if matches!(options.open_fault, CallFault::Error) {
            return Err(StorageError::Io("injected open failure".into()));
        }
        Ok(ProbeStorage {
            memory: MemoryStorage::new(configuration()),
            calls,
            options,
            _thread_local: Rc::new(()),
        })
    };
    (open, receiver)
}

async fn call(
    calls: &mut mpsc::UnboundedReceiver<Call>,
    expected: &str,
) -> Result<Call, Box<dyn std::error::Error>> {
    let call = timeout(DEADLINE, calls.recv())
        .await?
        .ok_or("missing storage call")?;
    assert_eq!(call.stage, expected);
    Ok(call)
}

#[tokio::test]
async fn memory_backend_completions_preserve_submission_order_and_receipts() -> TestResult {
    let (mut worker, recovered) =
        StorageWorker::start(3, || Ok(MemoryStorage::new(configuration()))).await?;
    assert_eq!(recovered.log, []);
    for id in 1..=3 {
        worker.try_persist(EffectId(id), batch(id, id))?;
    }
    assert_eq!(worker.pending(), 3);
    for id in 1..=3 {
        let receipt = completion(next(&mut worker).await?, id)??;
        assert_eq!(receipt.effect_id, EffectId(id));
        assert_eq!(receipt.durable_log_end, LogIndex(id));
    }
    assert_eq!(worker.pending(), 0);
    assert_eq!(stop(worker).await?, []);
    Ok(())
}

#[tokio::test]
async fn non_send_storage_is_opened_recovered_used_and_dropped_on_one_os_thread() -> TestResult {
    let caller = thread::current().id();
    let (open, mut calls) = probe(Options::default());
    let (mut worker, _) = StorageWorker::start(1, open).await?;
    let owner = call(&mut calls, "open").await?.thread;
    assert_ne!(owner, caller);
    assert_eq!(call(&mut calls, "recover").await?.thread, owner);
    worker.try_persist(EffectId(1), batch(1, 1))?;
    completion(next(&mut worker).await?, 1)??;
    assert_eq!(stop(worker).await?, []);
    for stage in ["persist", "persisted", "drop"] {
        assert_eq!(call(&mut calls, stage).await?.thread, owner);
    }
    assert!(timeout(DEADLINE, calls.recv()).await?.is_none());
    Ok(())
}

#[tokio::test]
async fn startup_waits_for_recovery_before_exposing_worker() -> TestResult {
    let (release, gate) = sync_mpsc::channel();
    let (open, mut calls) = probe(Options {
        recover_gate: Some(gate),
        ..Options::default()
    });
    let startup = tokio::spawn(StorageWorker::start(1, open));
    call(&mut calls, "open").await?;
    call(&mut calls, "recover").await?;
    assert!(!startup.is_finished());
    release.send(())?;
    let (worker, _) = timeout(DEADLINE, startup).await???;
    assert_eq!(stop(worker).await?, []);
    Ok(())
}

#[tokio::test]
async fn cancelling_startup_releases_channels_and_storage_after_recovery_returns() -> TestResult {
    let (release, gate) = sync_mpsc::channel();
    let (open, mut calls) = probe(Options {
        recover_gate: Some(gate),
        ..Options::default()
    });
    let startup = tokio::spawn(StorageWorker::start(1, open));
    call(&mut calls, "open").await?;
    call(&mut calls, "recover").await?;
    startup.abort();
    let result = timeout(DEADLINE, startup).await?;
    assert!(matches!(result, Err(error) if error.is_cancelled()));
    release.send(())?;
    call(&mut calls, "drop").await?;
    assert!(timeout(DEADLINE, calls.recv()).await?.is_none());
    Ok(())
}

#[tokio::test]
async fn shutdown_after_first_error_drains_rejections_without_more_backend_writes() -> TestResult {
    let (open, mut calls) = probe(Options {
        behavior: Behavior::Fail(1),
        ..Options::default()
    });
    let (mut worker, _) = StorageWorker::start(3, open).await?;
    for id in 1..=3 {
        worker.try_persist(EffectId(id), batch(id, id))?;
    }
    let original = completion(next(&mut worker).await?, 1)?
        .err()
        .ok_or("missing failure")?;
    let remaining = stop(worker).await?;
    assert_eq!(remaining.len(), 2);
    for (id, event) in (2..).zip(remaining) {
        assert_eq!(completion(event, id)?, Err(original.clone()));
    }
    let mut writes = 0;
    while let Some(call) = timeout(DEADLINE, calls.recv()).await? {
        if call.stage == "persist" {
            writes += 1;
        }
    }
    assert_eq!(writes, 1);
    Ok(())
}

#[tokio::test]
async fn opening_and_recovery_errors_prevent_startup() -> TestResult {
    for options in [
        Options {
            open_fault: CallFault::Error,
            ..Options::default()
        },
        Options {
            recover_fault: CallFault::Error,
            ..Options::default()
        },
    ] {
        let (open, _) = probe(options);
        assert!(matches!(
            StorageWorker::start(1, open).await,
            Err(WorkerError::Recovery(_))
        ));
    }
    Ok(())
}

#[tokio::test]
async fn invalid_capacities_are_rejected_without_invoking_factory() -> TestResult {
    for capacity in [0, tokio::sync::Semaphore::MAX_PERMITS + 1] {
        let called = Arc::new(AtomicBool::new(false));
        let tracker = Arc::clone(&called);
        let result = StorageWorker::start(capacity, move || {
            tracker.store(true, Ordering::SeqCst);
            Ok(MemoryStorage::new(configuration()))
        })
        .await;
        assert!(matches!(result, Err(WorkerError::InvalidCapacity)));
        assert!(!called.load(Ordering::SeqCst));
    }
    Ok(())
}

#[tokio::test]
async fn first_failure_is_forwarded_and_later_writes_never_reach_backend() -> TestResult {
    let (open, mut calls) = probe(Options {
        behavior: Behavior::Fail(2),
        ..Options::default()
    });
    let (mut worker, _) = StorageWorker::start(3, open).await?;
    for id in 1..=3 {
        worker.try_persist(EffectId(id), batch(id, id))?;
    }
    completion(next(&mut worker).await?, 1)??;
    let original = completion(next(&mut worker).await?, 2)?
        .err()
        .ok_or("missing failure")?;
    assert_eq!(
        completion(next(&mut worker).await?, 3)?,
        Err(original.clone())
    );
    worker.try_persist(EffectId(4), batch(4, 4))?;
    assert_eq!(completion(next(&mut worker).await?, 4)?, Err(original));
    assert_eq!(stop(worker).await?, []);
    let mut persisted = Vec::new();
    while let Some(call) = timeout(DEADLINE, calls.recv()).await? {
        if call.stage == "persist" {
            persisted.push(call.effect);
        }
    }
    assert_eq!(persisted, [Some(EffectId(1)), Some(EffectId(2))]);
    Ok(())
}

#[tokio::test]
async fn mismatched_effect_and_batch_ids_fail_before_storage_and_poison_worker() -> TestResult {
    let (open, mut calls) = probe(Options::default());
    let (mut worker, _) = StorageWorker::start(2, open).await?;
    worker.try_persist(EffectId(10), batch(1, 1))?;
    worker.try_persist(EffectId(2), batch(2, 1))?;
    assert!(matches!(
        completion(next(&mut worker).await?, 10)?,
        Err(StorageError::InvalidBatch(_))
    ));
    assert!(completion(next(&mut worker).await?, 2)?.is_err());
    assert_eq!(stop(worker).await?, []);
    while let Some(call) = timeout(DEADLINE, calls.recv()).await? {
        assert_ne!(call.stage, "persist");
    }
    Ok(())
}

#[tokio::test]
async fn unexpected_receipt_id_is_never_acknowledged_as_success() -> TestResult {
    let (open, mut calls) = probe(Options {
        behavior: Behavior::WrongReceipt,
        ..Options::default()
    });
    let (mut worker, _) = StorageWorker::start(2, open).await?;
    worker.try_persist(EffectId(1), batch(1, 1))?;
    worker.try_persist(EffectId(2), batch(2, 2))?;
    for id in 1..=2 {
        assert!(matches!(
            completion(next(&mut worker).await?, id)?,
            Err(StorageError::Corruption(_))
        ));
    }
    assert_eq!(stop(worker).await?, []);
    let mut writes = 0;
    while let Some(call) = timeout(DEADLINE, calls.recv()).await? {
        if call.stage == "persist" {
            writes += 1;
        }
    }
    assert_eq!(writes, 1);
    Ok(())
}

#[tokio::test]
async fn busy_submission_returns_ownership_and_retries_preserve_order() -> TestResult {
    let (release, gate) = sync_mpsc::channel();
    let (open, mut calls) = probe(Options {
        behavior: Behavior::Block { release: gate },
        ..Options::default()
    });
    let (mut worker, _) = StorageWorker::start(2, open).await?;
    call(&mut calls, "open").await?;
    call(&mut calls, "recover").await?;
    worker.try_persist(EffectId(1), batch(1, 1))?;
    call(&mut calls, "persist").await?;
    worker.try_persist(EffectId(2), batch(2, 2))?;
    let Err(SubmitError::Full((id, unsent))) = worker.try_persist(EffectId(3), batch(3, 3)) else {
        return Err("expected bounded backpressure".into());
    };
    assert_eq!(id, EffectId(3));
    assert_eq!(unsent, batch(3, 3));
    for _ in 0..3 {
        release.send(())?;
    }
    completion(next(&mut worker).await?, 1)??;
    worker.try_persist(id, unsent)?;
    for id in 2..=3 {
        completion(next(&mut worker).await?, id)??;
    }
    assert_eq!(stop(worker).await?, []);
    Ok(())
}

#[tokio::test]
async fn unconsumed_completions_keep_capacity_reserved() -> TestResult {
    let (open, mut calls) = probe(Options::default());
    let (mut worker, _) = StorageWorker::start(1, open).await?;
    call(&mut calls, "open").await?;
    call(&mut calls, "recover").await?;
    worker.try_persist(EffectId(1), batch(1, 1))?;
    call(&mut calls, "persist").await?;
    call(&mut calls, "persisted").await?;
    assert!(matches!(
        worker.try_persist(EffectId(2), batch(2, 2)),
        Err(SubmitError::Full(_))
    ));
    assert_eq!(worker.pending(), 1);
    completion(next(&mut worker).await?, 1)??;
    worker.try_persist(EffectId(2), batch(2, 2))?;
    completion(next(&mut worker).await?, 2)??;
    assert_eq!(stop(worker).await?, []);
    Ok(())
}

#[tokio::test]
async fn shutdown_drains_full_queues_in_order_and_joins_thread() -> TestResult {
    let (open, mut calls) = probe(Options::default());
    let (mut worker, _) = StorageWorker::start(3, open).await?;
    for id in 1..=3 {
        worker.try_persist(EffectId(id), batch(id, id))?;
    }
    let events = stop(worker).await?;
    assert_eq!(events.len(), 3);
    for (id, event) in (1..).zip(events) {
        completion(event, id)??;
    }
    let mut dropped = false;
    while let Some(call) = timeout(DEADLINE, calls.recv()).await? {
        dropped |= call.stage == "drop";
    }
    assert!(dropped);
    Ok(())
}

#[tokio::test]
async fn cancelled_completion_wait_does_not_lose_event_or_capacity() -> TestResult {
    let (release, gate) = sync_mpsc::channel();
    let (open, mut calls) = probe(Options {
        behavior: Behavior::Block { release: gate },
        ..Options::default()
    });
    let (mut worker, _) = StorageWorker::start(1, open).await?;
    call(&mut calls, "open").await?;
    call(&mut calls, "recover").await?;
    worker.try_persist(EffectId(1), batch(1, 1))?;
    call(&mut calls, "persist").await?;
    assert!(
        timeout(Duration::ZERO, worker.next_completion())
            .await
            .is_err()
    );
    assert_eq!(worker.pending(), 1);
    release.send(())?;
    completion(next(&mut worker).await?, 1)??;
    assert_eq!(worker.pending(), 0);
    assert_eq!(stop(worker).await?, []);
    Ok(())
}

#[tokio::test]
async fn dropping_receiver_does_not_block_worker_completion_forever() -> TestResult {
    let (release, gate) = sync_mpsc::channel();
    let (open, mut calls) = probe(Options {
        behavior: Behavior::Block { release: gate },
        ..Options::default()
    });
    let (mut worker, _) = StorageWorker::start(1, open).await?;
    call(&mut calls, "open").await?;
    call(&mut calls, "recover").await?;
    worker.try_persist(EffectId(1), batch(1, 1))?;
    call(&mut calls, "persist").await?;
    drop(worker);
    release.send(())?;
    call(&mut calls, "persisted").await?;
    call(&mut calls, "drop").await?;
    assert!(timeout(DEADLINE, calls.recv()).await?.is_none());
    Ok(())
}

#[tokio::test]
async fn storage_panics_during_open_or_recovery_fail_startup() -> TestResult {
    for options in [
        Options {
            open_fault: CallFault::Panic,
            ..Options::default()
        },
        Options {
            recover_fault: CallFault::Panic,
            ..Options::default()
        },
    ] {
        let (open, _) = probe(options);
        assert!(matches!(
            StorageWorker::start(1, open).await,
            Err(WorkerError::Recovery(StorageError::Io(_)))
        ));
    }
    Ok(())
}

#[tokio::test]
async fn panic_during_persist_becomes_one_failure_and_rejects_later_writes() -> TestResult {
    let (open, mut calls) = probe(Options {
        behavior: Behavior::Panic,
        ..Options::default()
    });
    let (mut worker, _) = StorageWorker::start(2, open).await?;
    worker.try_persist(EffectId(1), batch(1, 1))?;
    worker.try_persist(EffectId(2), batch(2, 2))?;
    for id in 1..=2 {
        assert!(matches!(
            completion(next(&mut worker).await?, id)?,
            Err(StorageError::Io(_))
        ));
    }
    assert_eq!(stop(worker).await?, []);
    let mut writes = 0;
    while let Some(call) = timeout(DEADLINE, calls.recv()).await? {
        if call.stage == "persist" {
            writes += 1;
        }
    }
    assert_eq!(writes, 1);
    Ok(())
}

#[tokio::test]
async fn real_memory_write_and_sync_failures_are_forwarded() -> TestResult {
    for fault in [Fault::Write, Fault::Sync] {
        let (mut worker, _) = StorageWorker::start(2, move || {
            let mut storage = MemoryStorage::new(configuration());
            storage.fail_next(fault);
            Ok(storage)
        })
        .await?;
        worker.try_persist(EffectId(1), batch(1, 1))?;
        worker.try_persist(EffectId(2), batch(2, 2))?;
        for id in 1..=2 {
            assert!(matches!(
                completion(next(&mut worker).await?, id)?,
                Err(StorageError::Io(_))
            ));
        }
        assert_eq!(stop(worker).await?, []);
    }
    Ok(())
}

#[tokio::test]
async fn recovered_wal_state_is_returned_before_new_commands() -> TestResult {
    let (mut worker, recovered) = StorageWorker::start(1, || {
        let mut storage = MemoryStorage::new(configuration());
        storage.persist(&batch(1, 1))?;
        storage.crash();
        Ok(storage)
    })
    .await?;
    assert_eq!(recovered.log.len(), 1);
    assert_eq!(
        recovered.log.first().ok_or("recovered entry")?.index,
        LogIndex(1)
    );
    worker.try_persist(EffectId(2), batch(2, 2))?;
    assert_eq!(
        completion(next(&mut worker).await?, 2)??.durable_log_end,
        LogIndex(2)
    );
    assert_eq!(stop(worker).await?, []);
    Ok(())
}
