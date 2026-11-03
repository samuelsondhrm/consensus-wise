//! Canonical contracts shared by all owners. No I/O, clocks or runtime dependencies.

mod application;
mod client;
mod events;
mod ids;
mod log;
mod rpc;
mod status;
mod storage;

pub use application::*;
pub use client::*;
pub use events::*;
pub use ids::*;
pub use log::*;
pub use rpc::*;
pub use status::*;
pub use storage::*;

/// An interface whose implementation belongs to a later scaffold handoff.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("unsupported: {feature} is not implemented")]
pub struct Unsupported {
    /// The unavailable subsystem or operation.
    pub feature: &'static str,
}
