use crate::protocol::{RequestEnvelope, ResponseEnvelope};
use raft_types::TransportError;

pub const MAX_FRAME_BYTES: usize = 1_048_576;

/// # Errors
/// Always reports unsupported until bounded length-prefixed framing is implemented.
pub fn decode_request(_frame: &[u8]) -> Result<RequestEnvelope, TransportError> {
    Err(TransportError::Unsupported("frame decoding"))
}

/// # Errors
/// Always reports unsupported until bounded length-prefixed framing is implemented.
pub fn encode_response(_response: &ResponseEnvelope) -> Result<Vec<u8>, TransportError> {
    Err(TransportError::Unsupported("frame encoding"))
}
