use serde::{Deserialize, Serialize};

use crate::{
    ClientCommand, ClientResult, Configuration, ConfigurationChange, CoreStatus, LeaderHint,
    LogIndex, LogView,
};

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ClientRequest {
    Execute(ClientCommand),
    RequestLog {
        from_index: Option<LogIndex>,
        limit: Option<u64>,
    },
    ChangeMembership(ConfigurationChange),
    ClusterStatus,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ErrorCode {
    InvalidRequest,
    UnsupportedVersion,
    FrameTooLarge,
    RequestConflict,
    Busy,
    Unavailable,
    Timeout,
    StorageFailure,
    InternalError,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Outcome {
    NotSubmitted,
    Unknown,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ClientError {
    pub code: ErrorCode,
    pub message: String,
    pub retryable: bool,
    pub outcome: Outcome,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(untagged)]
pub enum ClientSuccess {
    Execution(ClientResult),
    Configuration(Configuration),
    Log(Box<LogView>),
    Status(Box<CoreStatus>),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ClientResponse {
    Success(ClientSuccess),
    NotLeader(LeaderHint),
    Error(ClientError),
}
