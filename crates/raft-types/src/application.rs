use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

use crate::{Configuration, LogIndex, LogPayload, RequestKey};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub enum Operation {
    Ping {},
    Get {
        key: String,
    },
    Set {
        key: String,
        value: String,
    },
    #[serde(rename = "strln", alias = "strlen")]
    Strlen {
        key: String,
    },
    Del {
        key: String,
    },
    Append {
        key: String,
        value: String,
    },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ClientCommand {
    Single(Operation),
    Transaction(Vec<Operation>),
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum OperationResult {
    Pong {},
    Ok {},
    Value(String),
    Length(u64),
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ClientResult {
    Single(OperationResult),
    Transaction(Vec<OperationResult>),
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ApplyResult {
    Noop,
    Client(ClientResult),
    Configuration(Configuration),
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AppliedEntry {
    pub index: LogIndex,
    pub result: ApplyResult,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DedupRecord {
    pub key: RequestKey,
    pub payload: LogPayload,
    pub result: ApplyResult,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct StateMachineSnapshot {
    pub last_applied: LogIndex,
    pub values: BTreeMap<String, String>,
    pub dedup: Vec<DedupRecord>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CommandLimits {
    pub max_payload_bytes: usize,
    pub max_transaction_operations: usize,
}

impl Default for CommandLimits {
    fn default() -> Self {
        Self {
            max_payload_bytes: 262_144,
            max_transaction_operations: 256,
        }
    }
}
