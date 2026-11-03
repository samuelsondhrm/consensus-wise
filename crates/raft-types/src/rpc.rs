use serde::{Deserialize, Serialize};

use crate::{LogEntry, LogIndex, NodeId, ReadContext, SnapshotMeta, Term};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct VoteRequest {
    pub term: Term,
    pub candidate_id: NodeId,
    pub last_log_index: LogIndex,
    pub last_log_term: Term,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct VoteResponse {
    pub term: Term,
    pub vote_granted: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AppendRequest {
    pub term: Term,
    pub leader_id: NodeId,
    pub prev_log_index: LogIndex,
    pub prev_log_term: Term,
    pub entries: Vec<LogEntry>,
    pub leader_commit: LogIndex,
    pub read_context: Option<ReadContext>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AppendResponse {
    pub term: Term,
    pub success: bool,
    pub match_index: LogIndex,
    pub conflict_index: Option<LogIndex>,
    pub conflict_term: Option<Term>,
    pub read_context: Option<ReadContext>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct InstallSnapshotRequest {
    pub term: Term,
    pub leader_id: NodeId,
    pub meta: SnapshotMeta,
    pub offset: u64,
    pub data_base64: String,
    pub done: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct InstallSnapshotResponse {
    pub term: Term,
    pub accepted: bool,
    pub next_offset: u64,
    pub installed: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RpcRequest {
    Vote(VoteRequest),
    Append(AppendRequest),
    Snapshot(Box<InstallSnapshotRequest>),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RpcResponse {
    Vote(VoteResponse),
    Append(AppendResponse),
    Snapshot(InstallSnapshotResponse),
}

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum TransportError {
    #[error("unsupported transport operation: {0}")]
    Unsupported(&'static str),
    #[error("RPC deadline expired")]
    Timeout,
    #[error("connection failure: {0}")]
    Connection(String),
    #[error("invalid frame: {0}")]
    InvalidFrame(String),
}
