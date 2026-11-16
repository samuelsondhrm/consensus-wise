//! Snapshot identity, integrity checks and recovery shared by both backends.
use raft_types::{
    Configuration, LogIndex, RecoveredSnapshot, SnapshotMeta, StateMachineSnapshot, StorageError,
    Term,
};
use sha2::{Digest, Sha256};
use std::fmt::Write;

use crate::wal::{WalState, decode_records};

pub const SNAPSHOT_FORMAT_VERSION: u32 = 1;
const MAX_SNAPSHOT_ID_LEN: usize = 64;

#[must_use]
pub fn sha256_hex(bytes: &[u8]) -> String {
    Sha256::digest(bytes)
        .iter()
        .fold(String::with_capacity(64), |mut hex, byte| {
            let _ = write!(hex, "{byte:02x}");
            hex
        })
}

/// Metadata for `bytes`, the `serde_json` encoding of a `StateMachineSnapshot`
/// whose `last_applied` is `through_index`.
#[must_use]
pub fn snapshot_meta(
    through_index: LogIndex,
    term: Term,
    committed_configuration: Configuration,
    bytes: &[u8],
) -> SnapshotMeta {
    SnapshotMeta {
        format_version: SNAPSHOT_FORMAT_VERSION,
        snapshot_id: format!("{}-{}", through_index.0, term.0),
        last_included_index: through_index,
        last_included_term: term,
        committed_configuration,
        byte_len: bytes.len() as u64,
        sha256: sha256_hex(bytes),
    }
}

/// Checks `bytes` against `meta` and decodes the state machine payload.
///
/// # Errors
/// `InvalidBatch` for an unknown version, unsafe ID, length or hash mismatch,
/// undecodable payload, or a payload not captured at the boundary.
pub fn verify_snapshot(
    meta: &SnapshotMeta,
    bytes: &[u8],
) -> Result<StateMachineSnapshot, StorageError> {
    let invalid = |reason: String| Err(StorageError::InvalidBatch(reason));
    if meta.format_version != SNAPSHOT_FORMAT_VERSION {
        return invalid(format!(
            "unsupported snapshot format version {}",
            meta.format_version
        ));
    }
    let id = &meta.snapshot_id;
    check_id(id)?;
    if bytes.len() as u64 != meta.byte_len {
        return invalid(format!(
            "snapshot {id} has {} bytes, expected {}",
            bytes.len(),
            meta.byte_len
        ));
    }
    if sha256_hex(bytes) != meta.sha256 {
        return invalid(format!("snapshot {id} sha256 mismatch"));
    }
    let state: StateMachineSnapshot = serde_json::from_slice(bytes)
        .map_err(|error| StorageError::InvalidBatch(format!("snapshot {id} payload: {error}")))?;
    if state.last_applied != meta.last_included_index {
        return invalid(format!(
            "snapshot {id} captured at {}, boundary is {}",
            state.last_applied.0, meta.last_included_index.0
        ));
    }
    if meta.last_included_index.0.checked_add(1).is_none() {
        return invalid(format!(
            "snapshot {id} boundary cannot be followed by a log index"
        ));
    }
    if meta.committed_configuration.index > meta.last_included_index {
        return invalid(format!("snapshot {id} configuration is past its boundary"));
    }
    Ok(state)
}

/// The ID becomes a file name and may come from a peer.
///
/// # Errors
/// `InvalidBatch` unless the ID is 1-64 ASCII letters, digits, `-` or `_`.
pub fn check_id(id: &str) -> Result<(), StorageError> {
    if id.is_empty()
        || id.len() > MAX_SNAPSHOT_ID_LEN
        || !id
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || byte == b'-' || byte == b'_')
    {
        return Err(StorageError::InvalidBatch(format!(
            "unsafe snapshot id {id:?}"
        )));
    }
    Ok(())
}

#[derive(Debug)]
pub(crate) struct Recovered {
    pub state: WalState,
    pub snapshot: Option<RecoveredSnapshot>,
    /// Valid WAL prefix; bytes after it are a torn final record.
    pub valid_len: usize,
}

/// Replays the WAL and applies the published snapshot boundary, ignoring WAL
/// entries at or below it (the WAL may predate the snapshot's rewrite).
pub(crate) fn recover(
    wal: &[u8],
    snapshot: Option<(SnapshotMeta, &[u8])>,
) -> Result<Recovered, StorageError> {
    let decoded = decode_records(wal)?;
    let mut state = WalState::replay(&decoded.batches)?;
    let snapshot = match snapshot {
        None if state.base.0 > 0 => {
            return Err(StorageError::Corruption(
                "compacted WAL without a published snapshot".into(),
            ));
        }
        None => None,
        Some((meta, bytes)) => {
            let state_machine = verify_snapshot(&meta, bytes)
                .map_err(|error| StorageError::Corruption(error.to_string()))?;
            state
                .compact(meta.last_included_index, meta.last_included_term)
                .map_err(|error| StorageError::Corruption(error.to_string()))?;
            Some(RecoveredSnapshot {
                meta,
                state_machine,
            })
        }
    };
    Ok(Recovered {
        state,
        snapshot,
        valid_len: decoded.valid_len,
    })
}

/// # Errors
/// `InvalidBatch` when `offset` is past the end of the snapshot.
pub(crate) fn chunk(bytes: &[u8], offset: u64, max_bytes: usize) -> Result<Vec<u8>, StorageError> {
    let start = usize::try_from(offset)
        .ok()
        .filter(|start| *start <= bytes.len())
        .ok_or_else(|| {
            StorageError::InvalidBatch(format!(
                "snapshot offset {offset} is past {} bytes",
                bytes.len()
            ))
        })?;
    let end = start.saturating_add(max_bytes).min(bytes.len());
    Ok(bytes.get(start..end).unwrap_or_default().to_vec())
}

/// Snapshots never move the boundary backward or republish it.
pub(crate) fn check_newer(state: &WalState, meta: &SnapshotMeta) -> Result<(), StorageError> {
    if meta.last_included_index <= state.base {
        return Err(StorageError::InvalidBatch(format!(
            "stale snapshot at {}, boundary is already {}",
            meta.last_included_index.0, state.base.0
        )));
    }
    Ok(())
}

pub(crate) fn not_current(id: &str) -> StorageError {
    StorageError::InvalidBatch(format!("snapshot {id:?} is not the published snapshot"))
}
