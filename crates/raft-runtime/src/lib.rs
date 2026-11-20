//! Actor, configuration loading and ordered effect execution.
pub mod actor;
pub mod config;
mod server;
pub mod storage_worker;

pub use actor::LogFormat;
use raft_types::{Effect, Unsupported};
pub use server::{ServerError, run, run_with_log_format};

/// # Errors
/// Always reports unsupported; no effect is silently acknowledged.
pub fn execute_effect(_effect: &Effect) -> Result<(), Unsupported> {
    Err(Unsupported {
        feature: "runtime effect execution",
    })
}
