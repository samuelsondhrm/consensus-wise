use raft_types::{
    AppendRequest, AppendResponse, ClientCommand, ClientError, ClientSuccess,
    InstallSnapshotRequest, InstallSnapshotResponse, LogIndex, NodeId, RequestKey, VoteRequest,
    VoteResponse,
};
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RequestEnvelope {
    pub version: u32,
    pub id: String,
    #[serde(flatten)]
    pub request: Request,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "method", content = "params", rename_all = "snake_case")]
pub enum Request {
    Execute {
        #[serde(flatten)]
        key: RequestKey,
        command: ClientCommand,
    },
    RequestLog {
        from_index: Option<LogIndex>,
        limit: Option<u64>,
    },
    AddMember {
        #[serde(flatten)]
        key: RequestKey,
        node_id: NodeId,
        address: String,
    },
    RemoveMember {
        #[serde(flatten)]
        key: RequestKey,
        node_id: NodeId,
    },
    ClusterStatus {},
    RequestVote(VoteRequest),
    AppendEntries(AppendRequest),
    InstallSnapshot(Box<InstallSnapshotRequest>),
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ResponseEnvelope {
    pub version: u32,
    pub id: String,
    #[serde(flatten)]
    pub response: Response,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "status", rename_all = "snake_case")]
pub enum Response {
    Ok {
        result: ResponseResult,
    },
    NotLeader {
        leader_id: Option<NodeId>,
        leader_address: Option<String>,
        retryable: bool,
    },
    Error {
        error: ClientError,
    },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(untagged)]
pub enum ResponseResult {
    Client(ClientSuccess),
    Vote(VoteResponse),
    Append(AppendResponse),
    Snapshot(InstallSnapshotResponse),
}
