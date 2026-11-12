//! Actor, configuration loading and ordered effect execution.
pub mod actor;
pub mod config;
pub mod storage_worker;

use raft_types::{Effect, Unsupported};
use std::path::Path;

/// # Errors
/// Always reports unsupported until durable server startup is available.
pub fn run(_config_path: &Path) -> Result<(), Unsupported> {
    Err(Unsupported {
        feature: "server runtime",
    })
}

/// # Errors
/// Always reports unsupported; no effect is silently acknowledged.
pub fn execute_effect(_effect: &Effect) -> Result<(), Unsupported> {
    Err(Unsupported {
        feature: "runtime effect execution",
    })
}
