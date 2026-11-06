use raft_storage::Storage;
use raft_types::{EffectId, PersistBatch, RaftEvent, RecoveredState, StorageError, StorageReceipt};
use std::{
    io,
    panic::{AssertUnwindSafe, catch_unwind},
    thread,
};
use tokio::sync::{Semaphore, mpsc, oneshot};

pub type PersistSubmission = (EffectId, PersistBatch);
pub type SubmitError = mpsc::error::TrySendError<PersistSubmission>;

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
    commands: Option<mpsc::Sender<PersistSubmission>>,
    completions: mpsc::Receiver<RaftEvent>,
    thread: Option<thread::JoinHandle<()>>,
    capacity: usize,
    pending: usize,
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
        let submission = (effect_id, batch);
        let Some(commands) = &self.commands else {
            return Err(mpsc::error::TrySendError::Closed(submission));
        };
        if commands.is_closed() {
            return Err(mpsc::error::TrySendError::Closed(submission));
        }
        // Completed-but-unconsumed events still occupy the outstanding-work budget.
        if self.pending >= self.capacity {
            return Err(mpsc::error::TrySendError::Full(submission));
        }
        commands.try_send(submission)?;
        self.pending += 1;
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

    #[must_use]
    pub fn pending(&self) -> usize {
        self.pending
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
    mut commands: mpsc::Receiver<PersistSubmission>,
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
    while let Some((effect_id, batch)) = commands.blocking_recv() {
        let result = if let Some(error) = &failure {
            Err(error.clone())
        } else {
            persist(&mut storage, effect_id, &batch)
        };
        if let Err(error) = &result {
            failure = Some(error.clone());
        }
        if completions
            .blocking_send(RaftEvent::Persisted { effect_id, result })
            .is_err()
        {
            return;
        }
    }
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
