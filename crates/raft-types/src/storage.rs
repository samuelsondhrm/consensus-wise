use crate::{
    Configuration, EffectId, HardState, LogEntry, LogIndex, SnapshotMeta, StateMachineSnapshot,
};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PersistBatch {
    pub effect_id: EffectId,
    pub hard_state: Option<HardState>,
    pub truncate_from: Option<LogIndex>,
    pub entries: Vec<LogEntry>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StorageReceipt {
    pub effect_id: EffectId,
    pub durable_log_end: LogIndex,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SnapshotReceipt {
    pub snapshot_id: String,
    pub durable_log_end: LogIndex,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RecoveredSnapshot {
    pub meta: SnapshotMeta,
    pub state_machine: StateMachineSnapshot,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RecoveredState {
    pub hard_state: HardState,
    pub snapshot: Option<RecoveredSnapshot>,
    pub log: Vec<LogEntry>,
    pub initial_configuration: Configuration,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StagedSnapshotHandle(pub String);

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum StorageError {
    #[error("unsupported storage operation: {0}")]
    Unsupported(&'static str),
    #[error("storage I/O failure: {0}")]
    Io(String),
    #[error("storage corruption: {0}")]
    Corruption(String),
    #[error("log index {0:?} has been compacted")]
    Compacted(LogIndex),
}
