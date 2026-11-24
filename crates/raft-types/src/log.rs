use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

use crate::{ClientCommand, LogIndex, NodeId, RequestKey, Term};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Member {
    pub node_id: NodeId,
    pub address: String,
}

/// Returns a canonical peer endpoint without performing DNS resolution.
///
/// # Errors
/// Rejects malformed endpoints, wildcard hosts, and zero ports.
pub fn canonical_peer_address(address: &str) -> Result<String, &'static str> {
    if let Ok(socket) = address.parse::<std::net::SocketAddr>() {
        if socket.port() == 0 || socket.ip().is_unspecified() {
            return Err("expected a concrete host and nonzero port");
        }
        return Ok(socket.to_string());
    }
    let (host, port) = address
        .rsplit_once(':')
        .ok_or("expected host:port or [IPv6]:port")?;
    if port.is_empty() || !port.bytes().all(|byte| byte.is_ascii_digit()) {
        return Err("expected a decimal port");
    }
    let port: u16 = port
        .parse()
        .ok()
        .filter(|port| *port != 0)
        .ok_or("expected a nonzero u16 port")?;
    let host = host.strip_suffix('.').unwrap_or(host);
    if let Ok(ip) = host.parse::<std::net::Ipv4Addr>() {
        if ip.is_unspecified() {
            return Err("expected a concrete host and nonzero port");
        }
        return Ok(format!("{ip}:{port}"));
    }
    if host.is_empty()
        || host.len() > 253
        || !host.split('.').all(|label| {
            !label.is_empty()
                && label.len() <= 63
                && !label.starts_with('-')
                && !label.ends_with('-')
                && label
                    .bytes()
                    .all(|byte| byte.is_ascii_alphanumeric() || byte == b'-' || byte == b'_')
        })
    {
        return Err("expected an IP address or ASCII hostname");
    }
    Ok(format!("{}:{port}", host.to_ascii_lowercase()))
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
