use crate::{
    AppliedEntry, ClientRequest, ClientResponse, Configuration, CoreStatus, EffectId, LocalToken,
    LogEntry, LogIndex, LogicalTime, Millis, NodeId, PersistBatch, RequestKey, RpcId, RpcRequest,
    RpcResponse, SnapshotMeta, SnapshotReceipt, StorageError, StorageReceipt, Term,
    TimerGeneration, TransportError,
};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TimerKind {
    Election,
    Heartbeat,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RaftEvent {
    /// Runtime-selected delay for the latest election reset request.
    ElectionTimeoutSelected {
        generation: TimerGeneration,
        logical_time: LogicalTime,
        delay: Millis,
    },
    RpcReceived {
        rpc_id: RpcId,
        from: NodeId,
        message: RpcRequest,
    },
    RpcCompleted {
        rpc_id: RpcId,
        peer: NodeId,
        sent_term: Term,
        generation: TimerGeneration,
        result: Result<RpcResponse, TransportError>,
    },
    TimerFired {
        kind: TimerKind,
        generation: TimerGeneration,
        logical_time: LogicalTime,
    },
    ClientReceived {
        local_token: LocalToken,
        key: RequestKey,
        request: ClientRequest,
        deadline: LogicalTime,
    },
    Persisted {
        effect_id: EffectId,
        result: Result<StorageReceipt, StorageError>,
    },
    Applied {
        through_index: LogIndex,
        results: Vec<AppliedEntry>,
    },
    SnapshotPrepared {
        effect_id: EffectId,
        metadata: SnapshotMeta,
        result: Result<SnapshotReceipt, StorageError>,
    },
    SnapshotInstalled {
        effect_id: EffectId,
        metadata: SnapshotMeta,
        result: Result<SnapshotReceipt, StorageError>,
    },
    /// Raw bytes for a `ReadSnapshotChunk`; empty only at the end of the snapshot.
    SnapshotChunkRead {
        effect_id: EffectId,
        result: Result<Vec<u8>, StorageError>,
    },
    ClientExpired {
        local_token: LocalToken,
    },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StructuredEvent {
    pub event: String,
    pub node_id: NodeId,
    pub status: CoreStatus,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Effect {
    /// Select a fresh randomized delay and return `ElectionTimeoutSelected`.
    SelectElectionTimeout {
        generation: TimerGeneration,
    },
    Persist {
        effect_id: EffectId,
        batch: PersistBatch,
    },
    SendRpc {
        rpc_id: RpcId,
        peer: NodeId,
        message: RpcRequest,
        term: Term,
        generation: TimerGeneration,
    },
    ReplyRpc {
        rpc_id: RpcId,
        response: RpcResponse,
    },
    ArmTimer {
        kind: TimerKind,
        generation: TimerGeneration,
        delay: Millis,
    },
    ApplyCommitted {
        entries: Vec<LogEntry>,
    },
    ServeRead {
        local_token: LocalToken,
        read_index: LogIndex,
        request: ClientRequest,
    },
    ReplyClient {
        local_token: LocalToken,
        response: ClientResponse,
    },
    CreateSnapshot {
        effect_id: EffectId,
        through_index: LogIndex,
        term: Term,
        /// Committed at `through_index`, not the later effective configuration.
        configuration: Configuration,
    },
    InstallSnapshot {
        effect_id: EffectId,
        meta: SnapshotMeta,
        bytes: Vec<u8>,
    },
    /// Read up to the runtime's chunk limit of the published snapshot at
    /// `offset` and return `SnapshotChunkRead`.
    ReadSnapshotChunk {
        effect_id: EffectId,
        snapshot_id: String,
        offset: u64,
    },
    EmitEvent {
        structured_fields: StructuredEvent,
    },
    StopNode {
        reason: String,
    },
}
