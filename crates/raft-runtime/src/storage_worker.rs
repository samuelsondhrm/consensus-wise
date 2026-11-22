use raft_storage::{SnapshotChunk, Storage};
use raft_types::{
    EffectId, PersistBatch, RaftEvent, RecoveredState, SnapshotMeta, SnapshotReceipt, StorageError,
    StorageReceipt,
};
use std::{
    future::Future,
    io,
    panic::{AssertUnwindSafe, catch_unwind},
    sync::Arc,
    thread,
};
use tokio::sync::{OwnedSemaphorePermit, Semaphore, mpsc, oneshot};

pub type PersistSubmission = (EffectId, PersistBatch);
pub type SubmitError = mpsc::error::TrySendError<PersistSubmission>;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SnapshotPublication {
    Create,
    Install,
}

#[derive(Debug)]
pub struct SnapshotSubmission {
    pub publication: SnapshotPublication,
    pub effect_id: EffectId,
    pub metadata: SnapshotMeta,
    pub bytes: Vec<u8>,
}

impl SnapshotPublication {
    pub(crate) fn complete(
        self,
        effect_id: EffectId,
        metadata: SnapshotMeta,
        result: Result<SnapshotReceipt, StorageError>,
    ) -> RaftEvent {
        match self {
            Self::Create => RaftEvent::SnapshotPrepared {
                effect_id,
                metadata,
                result,
            },
            Self::Install => RaftEvent::SnapshotInstalled {
                effect_id,
                metadata,
                result,
            },
        }
    }
}

type ReadReply = (OwnedSemaphorePermit, Result<Vec<u8>, StorageError>);

#[derive(Debug)]
enum Command {
    Persist(PersistSubmission),
    Publish(Box<SnapshotSubmission>),
    Read {
        chunk: SnapshotChunk,
        result: oneshot::Sender<ReadReply>,
        slot: OwnedSemaphorePermit,
    },
}

#[derive(Debug, thiserror::Error)]
pub enum WorkerError {
    #[error(
        "storage worker capacity must be between 1 and {}",
        Semaphore::MAX_PERMITS
    )]
    InvalidCapacity,
    #[error("cannot start storage thread: {0}")]
    Spawn(#[source] io::Error),
    #[error("storage startup failed: {0}")]
    Recovery(#[source] StorageError),
    #[error("storage thread closed its startup channel")]
    StartupClosed,
    #[error("storage thread stopped with {pending} incomplete persistence commands")]
    Incomplete { pending: usize },
    #[error("storage thread panicked outside a storage call")]
    ThreadPanicked,
    #[error("cannot join storage thread: {0}")]
    Join(#[from] tokio::task::JoinError),
}

#[derive(Debug)]
pub struct StorageWorker {
    commands: Option<mpsc::Sender<Command>>,
    completions: mpsc::Receiver<RaftEvent>,
    thread: Option<thread::JoinHandle<()>>,
    capacity: usize,
    pending: usize,
    read_slots: Arc<Semaphore>,
}

impl StorageWorker {
    /// Opens and recovers storage on its owning thread before accepting writes.
    /// The factory crosses threads, but its returned storage need not implement Send.
    ///
    /// # Errors
    /// Reports invalid capacity, thread creation, recovery and thread failures.
    pub async fn start<F, S>(
        capacity: usize,
        open: F,
    ) -> Result<(Self, RecoveredState), WorkerError>
    where
        F: FnOnce() -> Result<S, StorageError> + Send + 'static,
        S: Storage + 'static,
    {
        if capacity == 0 || capacity > Semaphore::MAX_PERMITS {
            return Err(WorkerError::InvalidCapacity);
        }
        let (command_tx, command_rx) = mpsc::channel(capacity);
        let (completion_tx, completion_rx) = mpsc::channel(capacity);
        let (ready_tx, ready_rx) = oneshot::channel();
        let handle = thread::Builder::new()
            .name("raft-storage".into())
            .spawn(move || run_worker(open, command_rx, &completion_tx, ready_tx))
            .map_err(WorkerError::Spawn)?;
        let mut worker = Self {
            commands: Some(command_tx),
            completions: completion_rx,
            thread: Some(handle),
            capacity,
            pending: 0,
            read_slots: Arc::new(Semaphore::new(capacity)),
        };
        match ready_rx.await {
            Ok(Ok(recovered)) => Ok((worker, recovered)),
            Ok(Err(error)) => {
                worker.join().await?;
                Err(WorkerError::Recovery(error))
            }
            Err(_) => {
                worker.join().await?;
                Err(WorkerError::StartupClosed)
            }
        }
    }

    /// Submits a persistence effect without waiting for disk I/O or queue capacity.
    ///
    /// # Errors
    /// Full and Closed return ownership of the unsent `(effect_id, batch)`.
    /// Accepted commands receive one ordered `Persisted` event while the worker is live.
    pub fn try_persist(
        &mut self,
        effect_id: EffectId,
        batch: PersistBatch,
    ) -> Result<(), SubmitError> {
        self.submit((effect_id, batch), |submission| {
            Ok(Command::Persist(submission))
        })?;
        self.pending += 1;
        Ok(())
    }

    /// Queues publication on the same thread and in the same FIFO as WAL writes.
    ///
    /// # Errors
    /// Full and Closed return ownership of the unsent submission.
    pub fn try_publish_snapshot(
        &mut self,
        submission: SnapshotSubmission,
    ) -> Result<(), mpsc::error::TrySendError<Box<SnapshotSubmission>>> {
        self.submit(Box::new(submission), |submission| {
            Ok(Command::Publish(submission))
        })?;
        self.pending += 1;
        Ok(())
    }

    /// Queues a chunk read behind prior storage commands. The returned future
    /// holds its share of the outstanding-work budget until the result is consumed.
    ///
    /// # Errors
    /// Full and Closed return the unsent chunk request. The future reports backend
    /// errors or a disconnected worker.
    pub fn try_read_snapshot(
        &mut self,
        chunk: SnapshotChunk,
    ) -> Result<
        impl Future<Output = Result<Vec<u8>, StorageError>> + use<>,
        mpsc::error::TrySendError<SnapshotChunk>,
    > {
        let slots = Arc::clone(&self.read_slots);
        let (result, received) = oneshot::channel();
        self.submit(chunk, move |chunk| {
            let Ok(slot) = slots.try_acquire_owned() else {
                // Capacity was checked before reserving the command. Returning
                // the request also releases the unused queue reservation.
                return Err(chunk);
            };
            Ok(Command::Read {
                chunk,
                result,
                slot,
            })
        })?;
        Ok(async move {
            let (_slot, result) = received
                .await
                .map_err(|_| StorageError::Io("storage thread dropped snapshot read".into()))?;
            result
        })
    }

    fn submit<T>(
        &self,
        submission: T,
        command: impl FnOnce(T) -> Result<Command, T>,
    ) -> Result<(), mpsc::error::TrySendError<T>> {
        use mpsc::error::TrySendError::{Closed, Full};

        let Some(commands) = self.commands.as_ref().filter(|sender| !sender.is_closed()) else {
            return Err(Closed(submission));
        };
        // Completed-but-unconsumed work still occupies the budget.
        if self.pending() >= self.capacity {
            return Err(Full(submission));
        }
        let permit = match commands.try_reserve() {
            Ok(permit) => permit,
            Err(Full(())) => return Err(Full(submission)),
            Err(Closed(())) => return Err(Closed(submission)),
        };
        permit.send(command(submission).map_err(Full)?);
        Ok(())
    }

    /// Waits for the next completion. Cancellation leaves the event and budget intact.
    ///
    /// # Errors
    /// Reports a disconnected thread that has left accepted work incomplete.
    pub async fn next_completion(&mut self) -> Result<Option<RaftEvent>, WorkerError> {
        match self.completions.recv().await {
            Some(event) => {
                self.pending -= 1;
                Ok(Some(event))
            }
            None if self.pending != 0 => Err(WorkerError::Incomplete {
                pending: self.pending,
            }),
            None => Ok(None),
        }
    }

    /// Accepted persists and publications whose completion is not yet received.
    #[must_use]
    pub fn pending_completions(&self) -> usize {
        self.pending
    }

    /// Resolves once a chunk read releases its budget slot, or at once if a slot is free.
    pub async fn read_released(&self) {
        // The semaphore is never closed while the worker exists.
        let _ = self.read_slots.acquire().await;
    }

    #[must_use]
    pub fn pending(&self) -> usize {
        self.pending + (self.capacity - self.read_slots.available_permits())
    }

    /// Closes ingress, drains accepted completions and joins the storage thread.
    /// Returns completions not yet delivered to the caller, in order.
    ///
    /// # Errors
    /// Reports incomplete work or thread failures. Requires a Tokio runtime.
    /// A storage call that never returns cannot be interrupted by shutdown.
    pub async fn shutdown(mut self) -> Result<Vec<RaftEvent>, WorkerError> {
        drop(self.commands.take());
        let mut events = Vec::with_capacity(self.pending);
        while let Some(event) = self.completions.recv().await {
            self.pending -= 1;
            events.push(event);
        }
        self.join().await?;
        if self.pending != 0 {
            return Err(WorkerError::Incomplete {
                pending: self.pending,
            });
        }
        Ok(events)
    }

    async fn join(&mut self) -> Result<(), WorkerError> {
        if let Some(handle) = self.thread.take() {
            tokio::task::spawn_blocking(move || handle.join())
                .await?
                .map_err(|_| WorkerError::ThreadPanicked)?;
        }
        Ok(())
    }
}

impl Drop for StorageWorker {
    fn drop(&mut self) {
        drop(self.commands.take());
        self.completions.close();
    }
}

fn run_worker<F, S>(
    open: F,
    mut commands: mpsc::Receiver<Command>,
    completions: &mpsc::Sender<RaftEvent>,
    ready: oneshot::Sender<Result<RecoveredState, StorageError>>,
) where
    F: FnOnce() -> Result<S, StorageError>,
    S: Storage,
{
    let mut storage = match storage_call("open", open) {
        Ok(storage) => storage,
        Err(error) => {
            let _ = ready.send(Err(error));
            return;
        }
    };
    let recovered = match storage_call("recover", || storage.recover()) {
        Ok(recovered) => recovered,
        Err(error) => {
            let _ = ready.send(Err(error));
            return;
        }
    };
    if ready.send(Ok(recovered)).is_err() {
        return;
    }
    let mut failure: Option<StorageError> = None;
    while let Some(command) = commands.blocking_recv() {
        let event = match command {
            Command::Persist((effect_id, batch)) => {
                let result = match &failure {
                    Some(error) => Err(error.clone()),
                    None => persist(&mut storage, effect_id, &batch),
                };
                if let Err(error) = &result {
                    failure = Some(error.clone());
                }
                RaftEvent::Persisted { effect_id, result }
            }
            Command::Publish(submission) => {
                let result = match &failure {
                    Some(error) => Err(error.clone()),
                    None => publish(&mut storage, &submission),
                };
                if let Err(error) = &result
                    && snapshot_failure_is_fatal(error)
                {
                    failure = Some(error.clone());
                }
                submission
                    .publication
                    .complete(submission.effect_id, submission.metadata, result)
            }
            Command::Read {
                chunk,
                result,
                slot,
            } => {
                let read = match &failure {
                    Some(error) => Err(error.clone()),
                    None => storage_call("read snapshot", || storage.read_snapshot(&chunk)),
                };
                if let Err(error) = &read
                    && snapshot_failure_is_fatal(error)
                {
                    failure = Some(error.clone());
                }
                let _ = result.send((slot, read));
                continue;
            }
        };
        if completions.blocking_send(event).is_err() {
            return;
        }
    }
}

pub(crate) fn snapshot_failure_is_fatal(error: &StorageError) -> bool {
    matches!(error, StorageError::Io(_) | StorageError::Corruption(_))
}

fn publish<S: Storage>(
    storage: &mut S,
    submission: &SnapshotSubmission,
) -> Result<SnapshotReceipt, StorageError> {
    let receipt = storage_call("publish snapshot", || {
        storage.publish_snapshot(&submission.metadata, &submission.bytes)
    })?;
    if receipt.snapshot_id != submission.metadata.snapshot_id
        || receipt.durable_log_end < submission.metadata.last_included_index
    {
        return Err(StorageError::Corruption(
            "unexpected snapshot receipt".into(),
        ));
    }
    Ok(receipt)
}

fn persist<S: Storage>(
    storage: &mut S,
    effect_id: EffectId,
    batch: &PersistBatch,
) -> Result<StorageReceipt, StorageError> {
    if effect_id != batch.effect_id {
        return Err(StorageError::InvalidBatch(
            "effect ID differs from batch effect ID".into(),
        ));
    }
    let receipt = storage_call("persist", || storage.persist(batch))?;
    if receipt.effect_id != effect_id {
        return Err(StorageError::Corruption(
            "storage receipt has an unexpected effect ID".into(),
        ));
    }
    Ok(receipt)
}

fn storage_call<T>(
    operation: &str,
    call: impl FnOnce() -> Result<T, StorageError>,
) -> Result<T, StorageError> {
    match catch_unwind(AssertUnwindSafe(call)) {
        Ok(result) => result,
        Err(_) => Err(StorageError::Io(format!(
            "storage panicked during {operation}"
        ))),
    }
}
