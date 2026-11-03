use serde::{Deserialize, Serialize};

use crate::{Configuration, LogEntry, LogIndex, Member, NodeId, SnapshotMeta, Term};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Role {
    Follower,
    Candidate,
    Leader,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct LeaderHint {
    pub leader_id: Option<NodeId>,
    pub leader_address: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CoreStatus {
    pub role: Role,
    pub term: Term,
    pub leader_hint: LeaderHint,
    pub effective_configuration: Configuration,
    pub committed_configuration: Configuration,
    pub commit_index: LogIndex,
    pub last_applied: LogIndex,
    pub staged_learners: Vec<Member>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LogViewEntry {
    pub entry: LogEntry,
    pub committed: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LogView {
    pub term: Term,
    pub leader_id: Option<NodeId>,
    pub commit_index: LogIndex,
    pub last_applied: LogIndex,
    pub snapshot_meta: Option<SnapshotMeta>,
    pub entries: Vec<LogViewEntry>,
    pub next_from: Option<LogIndex>,
}
