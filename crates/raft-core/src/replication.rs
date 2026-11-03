//! PIC2 owns durable append handling, replication progress and commit advancement.
use raft_types::{AppendRequest, Effect, Unsupported};

/// # Errors
/// Always reports unsupported; no append is acknowledged by the scaffold.
pub fn append(_request: &AppendRequest) -> Result<Vec<Effect>, Unsupported> {
    Err(Unsupported {
        feature: "AppendEntries replication",
    })
}
