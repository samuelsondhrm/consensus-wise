use crate::{
    codec::{
        HEADER_BYTES, MAX_FRAME_BYTES, WIRE_VERSION, decode_request_with_limit,
        decode_response_with_limit, encode_request_with_limit, encode_response_with_limit,
        payload_length,
    },
    protocol::{RequestEnvelope, Response, ResponseEnvelope},
};
use raft_types::TransportError;
use std::{
    future::Future,
    io,
    net::SocketAddr,
    sync::Arc,
    time::{Duration, Instant},
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    runtime::{Builder, Handle},
    task::JoinSet,
};

const DEFAULT_TIMEOUT: Duration = Duration::from_secs(10);

/// Sends one request using the default frame limit and a ten-second deadline.
///
/// # Errors
/// Reports connection, timeout and frame errors. Call outside a Tokio runtime.
pub fn send(address: &str, request: &RequestEnvelope) -> Result<ResponseEnvelope, TransportError> {
    send_with_deadline(address, request, Instant::now() + DEFAULT_TIMEOUT)
}

/// Sends one request from synchronous code with a caller-supplied absolute deadline.
///
/// # Errors
/// Reports connection, timeout and frame errors. Call outside a Tokio runtime.
pub fn send_with_deadline(
    address: &str,
    request: &RequestEnvelope,
    deadline: Instant,
) -> Result<ResponseEnvelope, TransportError> {
    check_deadline(deadline)?;
    if Handle::try_current().is_ok() {
        return Err(TransportError::Connection(
            "use send_async inside a Tokio runtime".into(),
        ));
    }
    let runtime = Builder::new_current_thread()
        .enable_io()
        .enable_time()
        .build()
        .map_err(|error| connection_error("start TCP runtime", &error))?;
    let result = runtime.block_on(send_async(address, request, deadline, MAX_FRAME_BYTES));
    // A timed-out DNS lookup may still be running in Tokio's blocking pool.
    runtime.shutdown_background();
    result
}

/// Exchanges one frame in each direction over a fresh TCP connection.
///
/// # Errors
/// Reports connection errors, expiry of the shared deadline, invalid frames and
/// response IDs that do not match the request.
pub async fn send_async(
    address: &str,
    request: &RequestEnvelope,
    deadline: Instant,
    max_frame_bytes: usize,
) -> Result<ResponseEnvelope, TransportError> {
    with_deadline(deadline, async {
        let frame = encode_request_with_limit(request, max_frame_bytes)?;
        check_deadline(deadline)?;
        let mut stream = TcpStream::connect(address)
            .await
            .map_err(|error| connection_error("connect", &error))?;
        check_deadline(deadline)?;
        write_frame(&mut stream, &frame).await?;
        drop(frame);
        let frame = read_frame(&mut stream, max_frame_bytes).await?;
        let response = decode_response_with_limit(&frame, max_frame_bytes)?;
        if response.id != request.id {
            return Err(TransportError::InvalidFrame(
                "response ID does not match request ID".into(),
            ));
        }
        Ok(response)
    })
    .await
}

#[derive(Debug, Clone, Copy)]
pub struct ListenerOptions {
    pub max_frame_bytes: usize,
    pub max_connections: usize,
    pub request_timeout: Duration,
}

/// Serves one request per connection. The handler receives the peer and the same
/// deadline used for reading the request and writing the response.
///
/// # Errors
/// Reports invalid listener options, accept failures and handler panics.
/// A connection with a frame or I/O error is closed independently.
pub async fn serve<F, Fut>(
    listener: TcpListener,
    options: ListenerOptions,
    handler: F,
) -> Result<(), TransportError>
where
    F: Fn(RequestEnvelope, SocketAddr, Instant) -> Fut + Send + Sync + 'static,
    Fut: Future<Output = Response> + Send + 'static,
{
    if options.max_connections == 0
        || options.max_frame_bytes == 0
        || u32::try_from(options.max_frame_bytes).is_err()
        || options.request_timeout.is_zero()
        || Instant::now()
            .checked_add(options.request_timeout)
            .is_none()
    {
        return Err(TransportError::Connection(
            "invalid listener options".into(),
        ));
    }
    let handler = Arc::new(handler);
    let mut connections = JoinSet::new();
    loop {
        tokio::select! {
            completed = connections.join_next(), if !connections.is_empty() => {
                if let Some(Err(error)) = completed {
                    return Err(TransportError::Connection(format!("connection task failed: {error}")));
                }
            }
            accepted = listener.accept(), if connections.len() < options.max_connections => {
                let (stream, peer) = match accepted {
                    Ok(connection) => connection,
                    Err(error) if matches!(
                        error.kind(),
                        io::ErrorKind::Interrupted | io::ErrorKind::ConnectionAborted
                    ) => continue,
                    Err(error) => return Err(connection_error("accept", &error)),
                };
                let deadline = Instant::now().checked_add(options.request_timeout)
                    .ok_or_else(|| TransportError::Connection("listener timeout overflows deadline".into()))?;
                let handler = Arc::clone(&handler);
                connections.spawn(async move {
                    let _ = with_deadline(deadline, respond(
                        stream, peer, deadline, options.max_frame_bytes, handler.as_ref(),
                    )).await;
                });
            }
        }
    }
}

async fn respond<F, Fut>(
    mut stream: TcpStream,
    peer: SocketAddr,
    deadline: Instant,
    max_frame_bytes: usize,
    handler: &F,
) -> Result<(), TransportError>
where
    F: Fn(RequestEnvelope, SocketAddr, Instant) -> Fut,
    Fut: Future<Output = Response>,
{
    let frame = read_frame(&mut stream, max_frame_bytes).await?;
    let request = decode_request_with_limit(&frame, max_frame_bytes)?;
    drop(frame);
    check_deadline(deadline)?;
    let id = request.id.clone();
    let response = handler(request, peer, deadline).await;
    check_deadline(deadline)?;
    let frame = encode_response_with_limit(
        &ResponseEnvelope {
            version: WIRE_VERSION,
            id,
            response,
        },
        max_frame_bytes,
    )?;
    check_deadline(deadline)?;
    write_frame(&mut stream, &frame).await
}

async fn read_frame(
    stream: &mut TcpStream,
    max_frame_bytes: usize,
) -> Result<Vec<u8>, TransportError> {
    let mut header = [0; HEADER_BYTES];
    stream
        .read_exact(&mut header)
        .await
        .map_err(|error| read_error("header", &error))?;
    let length = payload_length(header, max_frame_bytes)?;
    let frame_length = HEADER_BYTES
        .checked_add(length)
        .ok_or_else(|| TransportError::InvalidFrame("frame length overflows usize".into()))?;
    let mut frame = Vec::new();
    frame
        .try_reserve_exact(frame_length)
        .map_err(|error| TransportError::InvalidFrame(format!("cannot allocate frame: {error}")))?;
    frame.extend_from_slice(&header);
    frame.resize(frame_length, 0);
    let body = frame
        .get_mut(HEADER_BYTES..)
        .ok_or_else(|| TransportError::InvalidFrame("missing frame payload".into()))?;
    stream
        .read_exact(body)
        .await
        .map_err(|error| read_error("payload", &error))?;
    Ok(frame)
}

async fn write_frame(stream: &mut TcpStream, frame: &[u8]) -> Result<(), TransportError> {
    stream
        .write_all(frame)
        .await
        .map_err(|error| connection_error("write frame", &error))
}

async fn with_deadline<T>(
    deadline: Instant,
    operation: impl Future<Output = Result<T, TransportError>>,
) -> Result<T, TransportError> {
    check_deadline(deadline)?;
    let result = tokio::time::timeout_at(deadline.into(), operation)
        .await
        .map_err(|_| TransportError::Timeout)?;
    check_deadline(deadline)?;
    result
}

fn check_deadline(deadline: Instant) -> Result<(), TransportError> {
    if Instant::now() >= deadline {
        return Err(TransportError::Timeout);
    }
    Ok(())
}

fn read_error(part: &str, error: &io::Error) -> TransportError {
    if error.kind() == io::ErrorKind::UnexpectedEof {
        return TransportError::InvalidFrame(format!("truncated frame {part}"));
    }
    connection_error("read frame", error)
}

fn connection_error(operation: &str, error: &io::Error) -> TransportError {
    if error.kind() == io::ErrorKind::TimedOut {
        return TransportError::Timeout;
    }
    TransportError::Connection(format!("{operation}: {error}"))
}
