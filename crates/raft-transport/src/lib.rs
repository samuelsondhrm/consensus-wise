//! Envelope validation, bounded framing and network I/O.
pub mod codec;
pub mod protocol;
pub mod tcp;

pub use tcp::{send, send_async, send_with_deadline};
