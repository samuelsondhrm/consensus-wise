//! Canonical contracts shared by all owners. No I/O, clocks or runtime dependencies.

/// An interface whose implementation belongs to a later scaffold handoff.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("unsupported: {feature} is not implemented")]
pub struct Unsupported {
    /// The unavailable subsystem or operation.
    pub feature: &'static str,
}
