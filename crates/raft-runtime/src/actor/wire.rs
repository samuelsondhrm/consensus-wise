use raft_transport::protocol::{Request, RequestEnvelope, Response, ResponseResult};
use raft_types::{
    ClientError, ClientRequest, ClientResponse, ConfigurationChange, ErrorCode,
    InstallSnapshotRequest, LocalToken, LogicalTime, Member, NodeId, Outcome, RaftEvent,
    RequestKey, RpcId, RpcRequest, RpcResponse, TransportError,
};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum ReplyKind {
    Client,
    Vote,
    Append,
    Snapshot,
}

pub(super) fn check_snapshot_chunk(
    request: &InstallSnapshotRequest,
    max_raw_bytes: usize,
) -> Result<(), String> {
    let encoded = request.data_base64.as_str();
    let digits = encoded
        .strip_suffix("==")
        .or_else(|| encoded.strip_suffix('='))
        .unwrap_or(encoded)
        .len();
    // Each complete group of four digits encodes three bytes. The core decodes
    // and validates the payload when deciding whether to stage the chunk.
    let raw_bytes = digits / 4 * 3 + digits % 4 * 3 / 4;
    if raw_bytes > max_raw_bytes {
        return Err(format!(
            "snapshot chunk encodes {raw_bytes} bytes, above the configured limit of {max_raw_bytes}"
        ));
    }
    Ok(())
}

pub(super) fn inbound(request: Request, id: u64, deadline: LogicalTime) -> (RaftEvent, ReplyKind) {
    let (key, request) = match request {
        Request::RequestVote(request) => {
            let from = request.candidate_id.clone();
            return inbound_rpc(id, from, RpcRequest::Vote(request), ReplyKind::Vote);
        }
        Request::AppendEntries(request) => {
            let from = request.leader_id.clone();
            return inbound_rpc(id, from, RpcRequest::Append(request), ReplyKind::Append);
        }
        Request::InstallSnapshot(request) => {
            let from = request.leader_id.clone();
            return inbound_rpc(id, from, RpcRequest::Snapshot(request), ReplyKind::Snapshot);
        }
        Request::Execute { key, command } => (Some(key), ClientRequest::Execute(command)),
        Request::RequestLog { from_index, limit } => {
            (None, ClientRequest::RequestLog { from_index, limit })
        }
        Request::AddMember {
            key,
            node_id,
            address,
        } => (
            Some(key),
            ClientRequest::ChangeMembership(ConfigurationChange::Add {
                member: Member { node_id, address },
            }),
        ),
        Request::RemoveMember { key, node_id } => (
            Some(key),
            ClientRequest::ChangeMembership(ConfigurationChange::Remove { node_id }),
        ),
        Request::ClusterStatus {} => (None, ClientRequest::ClusterStatus),
    };
    let key = key.unwrap_or_else(|| RequestKey {
        client_id: String::new(),
        request_id: id.to_string(),
    });
    (
        RaftEvent::ClientReceived {
            local_token: LocalToken(id),
            key,
            request,
            deadline,
        },
        ReplyKind::Client,
    )
}

fn inbound_rpc(
    id: u64,
    from: NodeId,
    message: RpcRequest,
    kind: ReplyKind,
) -> (RaftEvent, ReplyKind) {
    (
        RaftEvent::RpcReceived {
            rpc_id: RpcId(id),
            from,
            message,
        },
        kind,
    )
}

pub(super) fn client_response(response: ClientResponse) -> Response {
    match response {
        ClientResponse::Success(result) => Response::Ok {
            result: ResponseResult::Client(result),
        },
        ClientResponse::NotLeader(hint) => Response::NotLeader {
            leader_id: hint.leader_id,
            leader_address: hint.leader_address,
            retryable: true,
        },
        ClientResponse::Error(error) => Response::Error { error },
    }
}

pub(super) fn error(
    code: ErrorCode,
    message: impl Into<String>,
    retryable: bool,
    outcome: Outcome,
) -> Response {
    Response::Error {
        error: ClientError {
            code,
            message: message.into(),
            retryable,
            outcome,
        },
    }
}

pub(super) fn rpc_response(response: RpcResponse) -> (Response, ReplyKind) {
    let (result, kind) = match response {
        RpcResponse::Vote(result) => (ResponseResult::Vote(result), ReplyKind::Vote),
        RpcResponse::Append(result) => (ResponseResult::Append(result), ReplyKind::Append),
        RpcResponse::Snapshot(result) => (ResponseResult::Snapshot(result), ReplyKind::Snapshot),
    };
    (Response::Ok { result }, kind)
}

pub(super) fn outbound(rpc_id: RpcId, message: RpcRequest) -> (RequestEnvelope, ReplyKind) {
    let (request, kind) = match message {
        RpcRequest::Vote(request) => (Request::RequestVote(request), ReplyKind::Vote),
        RpcRequest::Append(request) => (Request::AppendEntries(request), ReplyKind::Append),
        RpcRequest::Snapshot(request) => (Request::InstallSnapshot(request), ReplyKind::Snapshot),
    };
    (
        RequestEnvelope {
            version: raft_transport::codec::WIRE_VERSION,
            id: format!("raft-{}", rpc_id.0),
            request,
        },
        kind,
    )
}

pub(super) fn decode_rpc(
    response: Response,
    expected: ReplyKind,
) -> Result<RpcResponse, TransportError> {
    match response {
        Response::Ok {
            result: ResponseResult::Vote(result),
        } if expected == ReplyKind::Vote => Ok(RpcResponse::Vote(result)),
        Response::Ok {
            result: ResponseResult::Append(result),
        } if expected == ReplyKind::Append => Ok(RpcResponse::Append(result)),
        Response::Ok {
            result: ResponseResult::Snapshot(result),
        } if expected == ReplyKind::Snapshot => Ok(RpcResponse::Snapshot(result)),
        Response::Error { error } => Err(TransportError::Connection(format!(
            "peer refused RPC with {:?}",
            error.code
        ))),
        _ => Err(TransportError::InvalidFrame(
            "response kind does not match RPC".into(),
        )),
    }
}
