use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

use crate::{ClientCommand, LogIndex, NodeId, RequestKey, Term};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Member {
    pub node_id: NodeId,
    pub address: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Configuration {
    pub index: LogIndex,
    pub voters: BTreeMap<NodeId, String>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct HardState {
    pub current_term: Term,
    pub voted_for: Option<NodeId>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ConfigurationChange {
    Add { member: Member },
    Remove { node_id: NodeId },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum LogPayload {
    Noop,
    Client {
        key: RequestKey,
        command: ClientCommand,
    },
    ConfigChange {
        key: RequestKey,
        change: ConfigurationChange,
        resulting_configuration: Configuration,
    },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LogEntry {
    pub index: LogIndex,
    pub term: Term,
    pub payload: LogPayload,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SnapshotMeta {
    pub format_version: u32,
    pub snapshot_id: String,
    pub last_included_index: LogIndex,
    pub last_included_term: Term,
    pub committed_configuration: Configuration,
    pub byte_len: u64,
    pub sha256: String,
}
