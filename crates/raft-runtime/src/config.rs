use raft_types::{Configuration, LogIndex, NodeId};
use serde::{
    Deserialize, Deserializer,
    de::{self, MapAccess, Visitor},
};
use std::{
    collections::{BTreeMap, BTreeSet, btree_map::Entry},
    fmt, fs, io,
    net::SocketAddr,
    path::{Path, PathBuf},
};

const ENVELOPE_RESERVE_BYTES: usize = 4096;

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NodeConfig {
    pub cluster_id: String,
    pub node_id: NodeId,
    pub listen_address: String,
    pub advertise_address: String,
    pub data_dir: PathBuf,
    pub mode: StartupMode,
    #[serde(deserialize_with = "deserialize_configuration")]
    pub initial_configuration: Configuration,
    pub limits: Limits,
    pub timing: Timing,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum StartupMode {
    Bootstrap,
    Join,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Limits {
    pub max_frame_bytes: usize,
    pub max_command_bytes: usize,
    pub max_transaction_operations: usize,
    pub snapshot_chunk_bytes: usize,
    pub max_append_batch_bytes: usize,
    pub actor_channel_capacity: usize,
    pub max_pending_membership: usize,
    pub redirect_attempts: usize,
    pub snapshot_trigger_entries: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Timing {
    pub client_deadline_ms: u64,
    pub heartbeat_ms: u64,
    pub election_min_ms: u64,
    pub election_max_ms: u64,
    pub rpc_timeout_ms: u64,
}

#[derive(Debug, thiserror::Error)]
pub enum ConfigError {
    #[error("cannot read configuration {path}: {source}")]
    Read {
        path: PathBuf,
        #[source]
        source: io::Error,
    },
    #[error("invalid configuration JSON: {0}")]
    Json(#[from] serde_json::Error),
    #[error("invalid configuration field {field}: {reason}")]
    Invalid { field: String, reason: String },
}

impl NodeConfig {
    /// Reads and validates configuration without opening sockets or modifying storage.
    /// Relative data paths remain relative to the process working directory.
    ///
    /// # Errors
    /// Reports file I/O, JSON schema or field validation failures.
    pub fn load(path: &Path) -> Result<Self, ConfigError> {
        let bytes = fs::read(path).map_err(|source| ConfigError::Read {
            path: path.to_path_buf(),
            source,
        })?;
        Self::from_json(&bytes)
    }

    /// # Errors
    /// Rejects invalid JSON, unknown or missing fields and invalid configuration values.
    pub fn from_json(bytes: &[u8]) -> Result<Self, ConfigError> {
        let config: Self = serde_json::from_slice(bytes)?;
        config.validate()?;
        Ok(config)
    }

    /// # Errors
    /// Reports the first invalid identity, endpoint, membership, path, limit or timing field.
    pub fn validate(&self) -> Result<(), ConfigError> {
        nonblank("cluster_id", &self.cluster_id)?;
        nonblank("node_id", self.node_id.as_ref())?;
        let listen: SocketAddr = self
            .listen_address
            .parse()
            .map_err(|_| invalid("listen_address", "expected an IP address and nonzero port"))?;
        if listen.port() == 0 {
            return Err(invalid("listen_address", "port must be nonzero"));
        }
        let advertise = peer_address("advertise_address", &self.advertise_address)?;
        if self.data_dir.as_os_str().is_empty()
            || self
                .data_dir
                .to_str()
                .is_none_or(|path| path.trim().is_empty() || path.contains('\0'))
        {
            return Err(invalid(
                "data_dir",
                "expected a nonempty path without NUL bytes",
            ));
        }
        self.validate_membership(&advertise)?;
        self.validate_limits()?;
        self.validate_timing()
    }

    fn validate_membership(&self, advertise: &str) -> Result<(), ConfigError> {
        if self.initial_configuration.index != LogIndex(0) {
            return Err(invalid("initial_configuration.index", "must be zero"));
        }
        if self.initial_configuration.voters.len() != 4 {
            return Err(invalid(
                "initial_configuration.voters",
                "must contain exactly four initial voters",
            ));
        }
        let mut addresses = BTreeSet::new();
        for (node, address) in &self.initial_configuration.voters {
            let field = format!("initial_configuration.voters.{}", node.as_ref());
            nonblank(&field, node.as_ref())?;
            let normalized = peer_address(&field, address)?;
            if !addresses.insert(normalized) {
                return Err(invalid(&field, "duplicate voter address"));
            }
        }
        let own_address = self.initial_configuration.voters.get(&self.node_id);
        match self.mode {
            StartupMode::Bootstrap => {
                let own_address = own_address
                    .ok_or_else(|| invalid("mode", "bootstrap node must be an initial voter"))?;
                if peer_address("advertise_address", own_address)? != advertise {
                    return Err(invalid(
                        "advertise_address",
                        "must match this node's initial voter address",
                    ));
                }
            }
            StartupMode::Join => {
                if own_address.is_some() {
                    return Err(invalid("mode", "join node must not be an initial voter"));
                }
                if addresses.contains(advertise) {
                    return Err(invalid(
                        "advertise_address",
                        "join node must have a distinct address",
                    ));
                }
            }
        }
        Ok(())
    }

    fn validate_limits(&self) -> Result<(), ConfigError> {
        let limits = &self.limits;
        for (field, value) in [
            ("max_frame_bytes", limits.max_frame_bytes),
            ("max_command_bytes", limits.max_command_bytes),
            (
                "max_transaction_operations",
                limits.max_transaction_operations,
            ),
            ("snapshot_chunk_bytes", limits.snapshot_chunk_bytes),
            ("max_append_batch_bytes", limits.max_append_batch_bytes),
            ("actor_channel_capacity", limits.actor_channel_capacity),
            ("max_pending_membership", limits.max_pending_membership),
            ("redirect_attempts", limits.redirect_attempts),
        ] {
            if value == 0 {
                return Err(invalid(format!("limits.{field}"), "must be nonzero"));
            }
        }
        if limits.snapshot_trigger_entries == 0 {
            return Err(invalid(
                "limits.snapshot_trigger_entries",
                "must be nonzero",
            ));
        }
        if limits.actor_channel_capacity > tokio::sync::Semaphore::MAX_PERMITS {
            return Err(invalid(
                "limits.actor_channel_capacity",
                "exceeds the Tokio bounded-channel capacity limit",
            ));
        }
        if u32::try_from(limits.max_frame_bytes).is_err() {
            return Err(invalid(
                "limits.max_frame_bytes",
                "must fit the u32 wire prefix",
            ));
        }
        let configuration_bytes = serde_json::to_vec(&self.initial_configuration)?.len();
        let reserve = configuration_bytes
            .checked_add(ENVELOPE_RESERVE_BYTES)
            .ok_or_else(|| invalid("limits.max_frame_bytes", "metadata size overflows usize"))?;
        let budget = limits.max_frame_bytes.checked_sub(reserve).ok_or_else(|| {
            invalid(
                "limits.max_frame_bytes",
                "too small for configuration and envelope reserve",
            )
        })?;
        for (field, value) in [
            ("max_command_bytes", limits.max_command_bytes),
            ("max_append_batch_bytes", limits.max_append_batch_bytes),
        ] {
            if value > budget {
                return Err(invalid(
                    format!("limits.{field}"),
                    "must fit within max_frame_bytes after metadata reserve",
                ));
            }
        }
        let encoded_chunk = limits
            .snapshot_chunk_bytes
            .checked_add(2)
            .map(|length| length / 3)
            .and_then(|groups| groups.checked_mul(4))
            .ok_or_else(|| invalid("limits.snapshot_chunk_bytes", "base64 size overflows usize"))?;
        if encoded_chunk > budget {
            return Err(invalid(
                "limits.snapshot_chunk_bytes",
                "base64-encoded chunk exceeds frame budget",
            ));
        }
        Ok(())
    }

    fn validate_timing(&self) -> Result<(), ConfigError> {
        let timing = &self.timing;
        for (field, value) in [
            ("client_deadline_ms", timing.client_deadline_ms),
            ("heartbeat_ms", timing.heartbeat_ms),
            ("election_min_ms", timing.election_min_ms),
            ("election_max_ms", timing.election_max_ms),
            ("rpc_timeout_ms", timing.rpc_timeout_ms),
        ] {
            if value == 0 {
                return Err(invalid(format!("timing.{field}"), "must be nonzero"));
            }
        }
        if timing.heartbeat_ms >= timing.election_min_ms {
            return Err(invalid(
                "timing.heartbeat_ms",
                "must be less than election_min_ms",
            ));
        }
        if timing.election_min_ms >= timing.election_max_ms {
            return Err(invalid(
                "timing.election_max_ms",
                "must be greater than election_min_ms",
            ));
        }
        Ok(())
    }
}

fn invalid(field: impl Into<String>, reason: impl Into<String>) -> ConfigError {
    ConfigError::Invalid {
        field: field.into(),
        reason: reason.into(),
    }
}

fn nonblank(field: &str, value: &str) -> Result<(), ConfigError> {
    if value.trim().is_empty() {
        return Err(invalid(field, "must not be empty or whitespace-only"));
    }
    Ok(())
}

fn peer_address(field: &str, address: &str) -> Result<String, ConfigError> {
    if let Ok(socket) = address.parse::<SocketAddr>() {
        if socket.port() == 0 || socket.ip().is_unspecified() {
            return Err(invalid(field, "expected a concrete host and nonzero port"));
        }
        return Ok(socket.to_string());
    }
    let (host, port) = address
        .rsplit_once(':')
        .ok_or_else(|| invalid(field, "expected host:port or [IPv6]:port"))?;
    if port.is_empty() || !port.bytes().all(|byte| byte.is_ascii_digit()) {
        return Err(invalid(field, "expected a decimal port"));
    }
    let port: u16 = port
        .parse()
        .ok()
        .filter(|port| *port != 0)
        .ok_or_else(|| invalid(field, "expected a nonzero u16 port"))?;
    let host = host.strip_suffix('.').unwrap_or(host);
    if let Ok(ip) = host.parse::<std::net::Ipv4Addr>() {
        if ip.is_unspecified() {
            return Err(invalid(field, "expected a concrete host and nonzero port"));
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
        return Err(invalid(field, "expected an IP address or ASCII hostname"));
    }
    Ok(format!("{}:{port}", host.to_ascii_lowercase()))
}

fn deserialize_configuration<'de, D: Deserializer<'de>>(
    deserializer: D,
) -> Result<Configuration, D::Error> {
    #[derive(Deserialize)]
    #[serde(deny_unknown_fields)]
    struct Input {
        index: LogIndex,
        #[serde(deserialize_with = "unique_voters")]
        voters: BTreeMap<NodeId, String>,
    }
    let input = Input::deserialize(deserializer)?;
    Ok(Configuration {
        index: input.index,
        voters: input.voters,
    })
}

fn unique_voters<'de, D: Deserializer<'de>>(
    deserializer: D,
) -> Result<BTreeMap<NodeId, String>, D::Error> {
    struct Voters;

    impl<'de> Visitor<'de> for Voters {
        type Value = BTreeMap<NodeId, String>;

        fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
            formatter.write_str("initial_configuration.voters with unique node IDs")
        }

        fn visit_map<M: MapAccess<'de>>(self, mut map: M) -> Result<Self::Value, M::Error> {
            let mut voters = BTreeMap::new();
            while let Some((node, address)) = map.next_entry::<NodeId, String>()? {
                match voters.entry(node) {
                    Entry::Vacant(entry) => {
                        entry.insert(address);
                    }
                    Entry::Occupied(entry) => {
                        return Err(de::Error::custom(format!(
                            "duplicate initial_configuration.voters node ID {}",
                            entry.key().as_ref()
                        )));
                    }
                }
            }
            Ok(voters)
        }
    }
    deserializer.deserialize_map(Voters)
}
