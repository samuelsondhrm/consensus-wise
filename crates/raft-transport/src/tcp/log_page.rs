use crate::{
    codec::encode_response_with_limit,
    protocol::{Response, ResponseEnvelope, ResponseResult},
};
use raft_types::{ClientError, ClientSuccess, ErrorCode, Outcome, TransportError};

pub(super) fn encode(
    mut envelope: ResponseEnvelope,
    max_frame_bytes: usize,
) -> Result<Vec<u8>, TransportError> {
    loop {
        let error = match encode_response_with_limit(&envelope, max_frame_bytes) {
            Ok(frame) => return Ok(frame),
            Err(error) => error,
        };
        let Response::Ok {
            result: ResponseResult::Client(ClientSuccess::Log(page)),
        } = &mut envelope.response
        else {
            return Err(error);
        };
        if page.entries.len() <= 1 {
            // Returning a cursor with no entries would strand the client at this index.
            envelope.response = Response::Error {
                error: ClientError {
                    code: ErrorCode::FrameTooLarge,
                    message: "log page exceeds frame limit".into(),
                    retryable: false,
                    outcome: Outcome::NotSubmitted,
                },
            };
            return encode_response_with_limit(&envelope, max_frame_bytes);
        }

        // Retry with a contiguous prefix. Measure the real envelope because
        // the wire ID, JSON escaping and next_from also use frame space.
        let keep = page.entries.len().div_ceil(2);
        let first_omitted = page.entries.get(keep).ok_or(TransportError::InvalidFrame(
            "invalid log page split".into(),
        ))?;
        page.next_from = Some(first_omitted.entry.index);
        page.entries.truncate(keep);
    }
}
