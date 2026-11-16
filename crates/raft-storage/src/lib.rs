//! Ordered storage worker API, executed off the async runtime.
mod file;
mod memory;
mod snapshot;
pub mod wal;

pub use file::{FileStorage, META_FORMAT_VERSION};
pub use memory::{Fault, MemoryStorage};
pub use snapshot::{SNAPSHOT_FORMAT_VERSION, sha256_hex, snapshot_meta, verify_snapshot};

use raft_types::{
    PersistBatch, RecoveredState, SnapshotMeta, SnapshotReceipt, StorageError, StorageReceipt,
};

pub trait Storage {
    /// # Errors
    /// Returns an error if recovery is unavailable or persisted data cannot be validated.
    fn recover(&mut self) -> Result<RecoveredState, StorageError> {
        Err(StorageError::Unsupported("recover"))
    }

    /// # Errors
    /// Returns an error unless the complete batch reaches the durable boundary.
    fn persist(&mut self, _batch: &PersistBatch) -> Result<StorageReceipt, StorageError> {
        Err(StorageError::Unsupported("persist"))
    }

    /// # Errors
    /// Returns an error unless the complete snapshot is durably published.
    fn publish_snapshot(
        &mut self,
        _meta: &SnapshotMeta,
        _bytes: &[u8],
    ) -> Result<SnapshotReceipt, StorageError> {
        Err(StorageError::Unsupported("publish_snapshot"))
    }

    /// # Errors
    /// Returns an error when the requested snapshot chunk cannot be read.
    fn read_snapshot(&mut self, _chunk: &SnapshotChunk) -> Result<Vec<u8>, StorageError> {
        Err(StorageError::Unsupported("read_snapshot"))
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SnapshotChunk {
    pub id: String,
    pub offset: u64,
    pub max_bytes: usize,
}

#[derive(Debug, Default)]
pub struct UnavailableStorage;

impl Storage for UnavailableStorage {}
