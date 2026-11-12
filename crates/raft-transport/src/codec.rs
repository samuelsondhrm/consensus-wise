use crate::protocol::{RequestEnvelope, ResponseEnvelope};
use raft_types::TransportError;
use serde::{Serialize, de::DeserializeOwned};
use std::io::{self, Write};

/// Maximum JSON payload length; the four-byte prefix is not included.
pub const MAX_FRAME_BYTES: usize = 1_048_576;
pub const WIRE_VERSION: u32 = 1;
pub(crate) const HEADER_BYTES: usize = 4;

/// # Errors
/// Rejects malformed, oversized or unsupported-version request frames.
pub fn decode_request(frame: &[u8]) -> Result<RequestEnvelope, TransportError> {
    decode_request_with_limit(frame, MAX_FRAME_BYTES)
}

/// # Errors
/// Rejects malformed, oversized or unsupported-version response frames.
pub fn decode_response(frame: &[u8]) -> Result<ResponseEnvelope, TransportError> {
    decode_response_with_limit(frame, MAX_FRAME_BYTES)
}

/// # Errors
/// Rejects serialization failures, oversized payloads and unsupported versions.
pub fn encode_request(request: &RequestEnvelope) -> Result<Vec<u8>, TransportError> {
    encode_request_with_limit(request, MAX_FRAME_BYTES)
}

/// # Errors
/// Rejects serialization failures, oversized payloads and unsupported versions.
pub fn encode_response(response: &ResponseEnvelope) -> Result<Vec<u8>, TransportError> {
    encode_response_with_limit(response, MAX_FRAME_BYTES)
}

/// Decodes exactly one frame using a limit measured in JSON payload bytes.
///
/// # Errors
/// Rejects incomplete headers, length mismatches, oversized payloads, invalid
/// UTF-8/JSON, invalid envelopes and unsupported versions.
pub fn decode_request_with_limit(
    frame: &[u8],
    max_payload_bytes: usize,
) -> Result<RequestEnvelope, TransportError> {
    let request: RequestEnvelope = decode(frame, max_payload_bytes)?;
    validate_version(request.version)?;
    Ok(request)
}

/// Decodes exactly one frame using a limit measured in JSON payload bytes.
///
/// # Errors
/// Rejects incomplete headers, length mismatches, oversized payloads, invalid
/// UTF-8/JSON, invalid envelopes and unsupported versions.
pub fn decode_response_with_limit(
    frame: &[u8],
    max_payload_bytes: usize,
) -> Result<ResponseEnvelope, TransportError> {
    let response: ResponseEnvelope = decode(frame, max_payload_bytes)?;
    validate_version(response.version)?;
    Ok(response)
}

/// Encodes one frame, bounding the output while serializing its JSON payload.
///
/// # Errors
/// Rejects unsupported versions, serialization failures, payloads above the limit
/// and lengths that cannot be represented by the u32 wire prefix.
pub fn encode_request_with_limit(
    request: &RequestEnvelope,
    max_payload_bytes: usize,
) -> Result<Vec<u8>, TransportError> {
    validate_version(request.version)?;
    encode(request, max_payload_bytes)
}

/// Encodes one frame, bounding the output while serializing its JSON payload.
///
/// # Errors
/// Rejects unsupported versions, serialization failures, payloads above the limit
/// and lengths that cannot be represented by the u32 wire prefix.
pub fn encode_response_with_limit(
    response: &ResponseEnvelope,
    max_payload_bytes: usize,
) -> Result<Vec<u8>, TransportError> {
    validate_version(response.version)?;
    encode(response, max_payload_bytes)
}

fn validate_version(version: u32) -> Result<(), TransportError> {
    if version != WIRE_VERSION {
        return Err(TransportError::InvalidFrame(format!(
            "unsupported wire version {version}; expected {WIRE_VERSION}"
        )));
    }
    Ok(())
}

fn decode<T: DeserializeOwned>(
    frame: &[u8],
    max_payload_bytes: usize,
) -> Result<T, TransportError> {
    let header: [u8; HEADER_BYTES] = frame
        .get(..HEADER_BYTES)
        .and_then(|bytes| bytes.try_into().ok())
        .ok_or_else(|| TransportError::InvalidFrame("truncated frame header".into()))?;
    let payload_len = payload_length(header, max_payload_bytes)?;
    let payload = frame
        .get(HEADER_BYTES..)
        .filter(|payload| payload.len() == payload_len)
        .ok_or_else(|| TransportError::InvalidFrame("frame payload length mismatch".into()))?;
    std::str::from_utf8(payload)
        .map_err(|error| TransportError::InvalidFrame(format!("invalid UTF-8 payload: {error}")))?;
    serde_json::from_slice(payload)
        .map_err(|error| TransportError::InvalidFrame(format!("invalid JSON envelope: {error}")))
}

pub(crate) fn payload_length(
    header: [u8; HEADER_BYTES],
    max_payload_bytes: usize,
) -> Result<usize, TransportError> {
    let length = usize::try_from(u32::from_be_bytes(header))
        .map_err(|_| TransportError::InvalidFrame("frame length does not fit usize".into()))?;
    if length > max_payload_bytes {
        return Err(TransportError::InvalidFrame(
            "frame payload exceeds limit".into(),
        ));
    }
    Ok(length)
}

fn encode<T: Serialize>(message: &T, max_payload_bytes: usize) -> Result<Vec<u8>, TransportError> {
    let mut writer = PayloadWriter {
        bytes: Vec::new(),
        max_payload_bytes,
    };
    serde_json::to_writer(&mut writer, message).map_err(|error| {
        TransportError::InvalidFrame(format!("cannot encode envelope: {error}"))
    })?;
    let payload_len = u32::try_from(writer.bytes.len())
        .map_err(|_| TransportError::InvalidFrame("frame payload exceeds u32 length".into()))?;
    let frame_len = HEADER_BYTES
        .checked_add(writer.bytes.len())
        .ok_or_else(|| TransportError::InvalidFrame("frame length overflows usize".into()))?;
    let mut frame = Vec::with_capacity(frame_len);
    frame.extend_from_slice(&payload_len.to_be_bytes());
    frame.extend_from_slice(&writer.bytes);
    Ok(frame)
}

#[derive(Debug)]
struct PayloadWriter {
    bytes: Vec<u8>,
    max_payload_bytes: usize,
}

impl Write for PayloadWriter {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        let Some(length) = self.bytes.len().checked_add(bytes.len()) else {
            return Err(io::Error::other("frame payload length overflows usize"));
        };
        if length > self.max_payload_bytes || u32::try_from(length).is_err() {
            return Err(io::Error::other("frame payload exceeds limit"));
        }
        self.bytes.extend_from_slice(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}
