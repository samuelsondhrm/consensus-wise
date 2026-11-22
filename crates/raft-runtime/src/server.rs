use crate::{
    actor::{ActorError, LogFormat, serve_node_with_log_format},
    config::{ConfigError, NodeConfig},
    storage_worker::{StorageWorker, WorkerError},
};
use raft_storage::{FileStorage, SnapshotChunk, Storage};
use raft_types::{
    Millis, PersistBatch, RecoveredState, SnapshotMeta, SnapshotReceipt, StorageError,
    StorageReceipt,
};
use std::{
    fs::{self, File, TryLockError},
    future::Future,
    io,
    path::{Path, PathBuf},
};
use tokio::{net::TcpListener, runtime::Builder};

#[derive(Debug, thiserror::Error)]
pub enum ServerError {
    #[error(transparent)]
    Config(#[from] ConfigError),
    #[error("cannot initialize server runtime: {0}")]
    Runtime(#[source] io::Error),
    #[error("cannot register shutdown signals: {0}")]
    Signal(#[source] io::Error),
    #[error("cannot recover storage at {path}: {source}")]
    Recovery {
        path: PathBuf,
        #[source]
        source: WorkerError,
    },
    #[error("cannot bind listener to {address}: {source}")]
    Bind {
        address: String,
        #[source]
        source: io::Error,
    },
    #[error(transparent)]
    Actor(#[from] ActorError),
}

/// Runs a server backed by a locked data directory until shutdown or failure.
///
/// # Errors
/// Reports invalid configuration, startup, recovery, network or actor failures.
///
/// # Panics
/// Must be called from outside a Tokio runtime.
pub fn run(config_path: &Path) -> Result<(), ServerError> {
    run_with_log_format(config_path, LogFormat::default())
}

/// Runs a durable server with the selected stderr event format.
///
/// # Errors
/// Reports invalid configuration, startup, recovery, network or actor failures.
///
/// # Panics
/// Must be called from outside a Tokio runtime.
pub fn run_with_log_format(config_path: &Path, format: LogFormat) -> Result<(), ServerError> {
    let config = NodeConfig::load(config_path)?;
    let runtime = Builder::new_current_thread()
        .enable_all()
        .build()
        .map_err(ServerError::Runtime)?;
    runtime.block_on(async {
        let shutdown = shutdown_signal().map_err(ServerError::Signal)?;
        serve(config, shutdown, format).await
    })
}

async fn serve(
    config: NodeConfig,
    shutdown: impl Future<Output = ()>,
    format: LogFormat,
) -> Result<(), ServerError> {
    let storage_config = config.clone();
    let (storage, recovered) =
        StorageWorker::start(config.limits.actor_channel_capacity, move || {
            LockedStorage::open(storage_config)
        })
        .await
        .map_err(|source| ServerError::Recovery {
            path: config.data_dir.clone(),
            source,
        })?;

    let listener = match TcpListener::bind(config.listen_address.as_str()).await {
        Ok(listener) => listener,
        Err(source) => {
            // Recovery succeeded, but no storage commands have been submitted.
            storage.shutdown().await.map_err(ActorError::from)?;
            return Err(ServerError::Bind {
                address: config.listen_address,
                source,
            });
        }
    };
    let election_delay = Millis(fastrand::u64(
        config.timing.election_min_ms..=config.timing.election_max_ms,
    ));
    serve_node_with_log_format(
        listener,
        config,
        storage,
        recovered,
        election_delay,
        shutdown,
        format,
    )
    .await?;
    Ok(())
}

#[cfg(unix)]
fn shutdown_signal() -> io::Result<impl Future<Output = ()>> {
    use tokio::signal::unix::{SignalKind, signal};

    let mut interrupt = signal(SignalKind::interrupt())?;
    let mut terminate = signal(SignalKind::terminate())?;
    Ok(async move {
        tokio::select! {
            _ = interrupt.recv() => {}
            _ = terminate.recv() => {}
        }
    })
}

#[cfg(windows)]
fn shutdown_signal() -> io::Result<impl Future<Output = ()>> {
    let mut interrupt = tokio::signal::windows::ctrl_c()?;
    Ok(async move {
        let _ = interrupt.recv().await;
    })
}

struct LockedStorage {
    backend: FileStorage,
    // Dropped after the backend on the worker thread, even if the caller is cancelled.
    _lock: File,
}

impl LockedStorage {
    fn open(config: NodeConfig) -> Result<Self, StorageError> {
        fs::create_dir_all(&config.data_dir)
            .map_err(|error| StorageError::Io(format!("create data directory: {error}")))?;
        let lock = File::options()
            .write(true)
            .create(true)
            .truncate(false)
            .open(config.data_dir.join(".raft.lock"))
            .map_err(|error| StorageError::Io(format!("open data directory lock: {error}")))?;
        lock.try_lock().map_err(|error| match error {
            TryLockError::WouldBlock => StorageError::Io("data directory is already locked".into()),
            TryLockError::Error(error) => {
                StorageError::Io(format!("acquire data directory lock: {error}"))
            }
        })?;
        let backend = FileStorage::open(
            config.data_dir,
            config.cluster_id,
            config.node_id,
            config.initial_configuration,
        );
        Ok(Self {
            backend,
            _lock: lock,
        })
    }
}

impl Storage for LockedStorage {
    fn recover(&mut self) -> Result<RecoveredState, StorageError> {
        self.backend.recover()
    }

    fn persist(&mut self, batch: &PersistBatch) -> Result<StorageReceipt, StorageError> {
        self.backend.persist(batch)
    }

    fn publish_snapshot(
        &mut self,
        meta: &SnapshotMeta,
        bytes: &[u8],
    ) -> Result<SnapshotReceipt, StorageError> {
        self.backend.publish_snapshot(meta, bytes)
    }

    fn read_snapshot(&mut self, chunk: &SnapshotChunk) -> Result<Vec<u8>, StorageError> {
        self.backend.read_snapshot(chunk)
    }
}
