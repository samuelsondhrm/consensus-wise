//! PIC4 owns the actor, configuration loading and ordered effect execution.
use raft_types::{Effect, Unsupported};
use std::path::Path;

/// # Errors
/// Always reports unsupported until PIC4 supplies startup and runtime wiring.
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
