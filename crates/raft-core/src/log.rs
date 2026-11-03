//! PIC2 owns logical log lookup, snapshot boundaries and suffix repair.
use raft_types::{LogIndex, StorageError, Term};

/// # Errors
/// Always reports unsupported until snapshot-aware logical log lookup is implemented.
pub fn term_at(_index: LogIndex) -> Result<Term, StorageError> {
    Err(StorageError::Unsupported("logical log lookup"))
}
