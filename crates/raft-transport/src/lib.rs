//! PIC4 owns envelope validation, bounded framing and network I/O.
pub mod codec;
pub mod protocol;

use protocol::{RequestEnvelope, ResponseEnvelope};
use raft_types::TransportError;

/// # Errors
/// Always reports unsupported until TCP request/response handling is implemented.
pub fn send(
    _address: &str,
    _request: &RequestEnvelope,
) -> Result<ResponseEnvelope, TransportError> {
    Err(TransportError::Unsupported("TCP request"))
}
