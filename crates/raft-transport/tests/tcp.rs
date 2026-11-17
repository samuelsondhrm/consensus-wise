use raft_transport::{
    codec::{MAX_FRAME_BYTES, WIRE_VERSION, decode_response, encode_request, encode_response},
    protocol::{Request, RequestEnvelope, Response, ResponseEnvelope, ResponseResult},
    send, send_async, send_with_deadline,
    tcp::{ListenerOptions, serve},
};
use raft_types::{
    ClientCommand, ClientResult, ClientSuccess, ErrorCode, LogEntry, LogIndex, LogPayload, LogView,
    LogViewEntry, Operation, OperationResult, Outcome, RequestKey, Term, TransportError,
};
use std::{
    sync::Arc,
    time::{Duration, Instant},
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    sync::{Notify, mpsc, oneshot},
    time::timeout,
};

type TestResult = Result<(), Box<dyn std::error::Error + Send + Sync>>;
const WAIT: Duration = Duration::from_secs(3);

fn log_entry(index: u64) -> LogViewEntry {
    LogViewEntry {
        entry: LogEntry {
            index: LogIndex(index),
            term: Term(1),
            payload: LogPayload::Client {
                key: RequestKey {
                    client_id: "client".into(),
                    request_id: index.to_string(),
                },
                command: ClientCommand::Single(Operation::Set {
                    key: "k".into(),
                    value: "\\\"é".repeat(40),
                }),
            },
        },
        committed: index <= 3,
    }
}

fn log_response(entries: Vec<LogViewEntry>, next_from: Option<LogIndex>) -> Response {
    Response::Ok {
        result: ResponseResult::Client(ClientSuccess::Log(Box::new(LogView {
            term: Term(1),
            leader_id: None,
            commit_index: LogIndex(3),
            last_applied: LogIndex(3),
            snapshot_meta: None,
            entries,
            next_from,
        }))),
    }
}

#[tokio::test]
async fn listener_pages_log_responses_by_the_full_encoded_envelope() -> TestResult {
    let id = "log\\\"é".repeat(24);
    let first = ResponseEnvelope {
        version: WIRE_VERSION,
        id: id.clone(),
        response: log_response(vec![log_entry(1), log_entry(2)], Some(LogIndex(3))),
    };
    let last = ResponseEnvelope {
        version: WIRE_VERSION,
        id: id.clone(),
        response: log_response(vec![log_entry(3), log_entry(4)], None),
    };
    let max_frame_bytes = encode_response(&first)?
        .len()
        .max(encode_response(&last)?.len())
        - 4;
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let address = listener.local_addr()?.to_string();
    let server = tokio::spawn(serve(
        listener,
        ListenerOptions {
            max_frame_bytes,
            ..options()
        },
        |envelope, _, _| async move {
            let Request::RequestLog { from_index, .. } = envelope.request else {
                return pong();
            };
            let first_index = from_index.map_or(1, |index| index.0);
            log_response((first_index..=4).map(log_entry).collect(), None)
        },
    ));
    let mut request = RequestEnvelope {
        version: WIRE_VERSION,
        id: id.clone(),
        request: Request::RequestLog {
            from_index: None,
            limit: None,
        },
    };
    let deadline = Instant::now() + WAIT;
    assert_eq!(
        send_async(&address, &request, deadline, max_frame_bytes).await?,
        first
    );
    request.request = Request::RequestLog {
        from_index: Some(LogIndex(3)),
        limit: None,
    };
    assert_eq!(
        send_async(&address, &request, deadline, max_frame_bytes).await?,
        last
    );
    server.abort();
    Ok(())
}

#[tokio::test]
async fn listener_returns_a_correlated_error_if_one_log_entry_cannot_fit() -> TestResult {
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let address = listener.local_addr()?.to_string();
    let max_frame_bytes = 220;
    let server = tokio::spawn(serve(
        listener,
        ListenerOptions {
            max_frame_bytes,
            ..options()
        },
        |_, _, _| async { log_response(vec![log_entry(1)], None) },
    ));
    let request = RequestEnvelope {
        version: WIRE_VERSION,
        id: "oversized-log".into(),
        request: Request::RequestLog {
            from_index: None,
            limit: None,
        },
    };
    let reply = send_async(&address, &request, Instant::now() + WAIT, max_frame_bytes).await?;
    assert_eq!(reply.id, request.id);
    assert!(matches!(
        reply.response,
        Response::Error { error }
            if error.code == ErrorCode::FrameTooLarge && error.outcome == Outcome::NotSubmitted
    ));
    server.abort();
    Ok(())
}

fn request(id: &str) -> RequestEnvelope {
    RequestEnvelope {
        version: WIRE_VERSION,
        id: id.into(),
        request: Request::Execute {
            key: RequestKey {
                client_id: "tcp-test".into(),
                request_id: "1".into(),
            },
            command: ClientCommand::Single(Operation::Ping {}),
        },
    }
}

fn pong() -> Response {
    Response::Ok {
        result: ResponseResult::Client(ClientSuccess::Execution(ClientResult::Single(
            OperationResult::Pong {},
        ))),
    }
}

fn response(id: &str) -> ResponseEnvelope {
    ResponseEnvelope {
        version: WIRE_VERSION,
        id: id.into(),
        response: pong(),
    }
}

fn options() -> ListenerOptions {
    ListenerOptions {
        max_frame_bytes: MAX_FRAME_BYTES,
        max_connections: 2,
        request_timeout: WAIT,
    }
}

#[tokio::test]
async fn async_and_sync_clients_round_trip_with_correlated_responses() -> TestResult {
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let address = listener.local_addr()?;
    let server = tokio::spawn(serve(
        listener,
        options(),
        |request, peer, deadline| async move {
            assert!(peer.ip().is_loopback());
            assert!(Instant::now() < deadline);
            assert_eq!(request.request, self::request("expected").request);
            pong()
        },
    ));
    let host = format!("localhost:{}", address.port());
    let reply = send_async(
        &host,
        &request("async"),
        Instant::now() + WAIT,
        MAX_FRAME_BYTES,
    )
    .await?;
    assert_eq!(reply, response("async"));
    let (result_tx, result_rx) = oneshot::channel();
    let client = std::thread::spawn(move || {
        let _ = result_tx.send(send(&address.to_string(), &request("sync")));
    });
    assert_eq!(timeout(WAIT, result_rx).await???, response("sync"));
    client.join().map_err(|_| "sync client thread panicked")?;
    server.abort();
    Ok(())
}

#[tokio::test]
async fn listener_reads_fragmented_request_and_closes_after_one_response() -> TestResult {
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let address = listener.local_addr()?;
    let server = tokio::spawn(serve(listener, options(), |_, _, _| async { pong() }));
    let mut stream = TcpStream::connect(address).await?;
    for bytes in encode_request(&request("fragmented"))?.chunks(3) {
        stream.write_all(bytes).await?;
        tokio::task::yield_now().await;
    }
    let mut bytes = Vec::new();
    timeout(WAIT, stream.read_to_end(&mut bytes)).await??;
    assert_eq!(decode_response(&bytes)?, response("fragmented"));
    server.abort();
    Ok(())
}

#[tokio::test]
async fn invalid_connections_close_and_listener_keeps_serving() -> TestResult {
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let address = listener.local_addr()?;
    let (called, mut calls) = mpsc::unbounded_channel();
    let server = tokio::spawn(serve(
        listener,
        ListenerOptions {
            max_frame_bytes: 512,
            ..options()
        },
        move |request, _, _| {
            let _ = called.send(request.id);
            async { pong() }
        },
    ));
    // The oversized header is rejected without waiting for a body.
    for (bytes, eof) in [
        (513_u32.to_be_bytes().to_vec(), false),
        (vec![0, 0], true),
        (vec![0, 0, 0, 8, b'{'], true),
        (vec![0, 0, 0, 1, b'{'], false),
    ] {
        let mut stream = TcpStream::connect(address).await?;
        stream.write_all(&bytes).await?;
        if eof {
            stream.shutdown().await?;
        }
        let mut byte = [0];
        assert_eq!(
            timeout(Duration::from_secs(1), stream.read(&mut byte)).await??,
            0
        );
    }
    assert!(matches!(
        calls.try_recv(),
        Err(mpsc::error::TryRecvError::Empty)
    ));
    assert_eq!(
        send_async(
            &address.to_string(),
            &request("valid"),
            Instant::now() + WAIT,
            512
        )
        .await?,
        response("valid")
    );
    assert_eq!(timeout(WAIT, calls.recv()).await?.as_deref(), Some("valid"));
    server.abort();
    Ok(())
}

#[tokio::test]
async fn client_rejects_wrong_response_id_and_invalid_lengths() -> TestResult {
    let sent = request("expected");
    let encoded = encode_request(&sent)?;
    for bytes in [
        encode_response(&response("wrong"))?,
        vec![0, 0, 0, 20, b'{'],
        513_u32.to_be_bytes().to_vec(),
    ] {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let address = listener.local_addr()?;
        let expected = encoded.clone();
        let peer = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await?;
            let mut received = vec![0; expected.len()];
            stream.read_exact(&mut received).await?;
            assert_eq!(received, expected);
            for chunk in bytes.chunks(2) {
                stream.write_all(chunk).await?;
                tokio::task::yield_now().await;
            }
            stream.shutdown().await
        });
        let result = send_async(&address.to_string(), &sent, Instant::now() + WAIT, 512).await;
        assert!(matches!(result, Err(TransportError::InvalidFrame(_))));
        timeout(WAIT, peer).await???;
    }
    Ok(())
}

#[tokio::test]
async fn expired_deadline_prevents_any_connection() -> TestResult {
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let address = listener.local_addr()?.to_string();
    let expired = Instant::now();
    assert_eq!(
        send_async(&address, &request("expired"), expired, MAX_FRAME_BYTES).await,
        Err(TransportError::Timeout)
    );
    assert_eq!(
        send_with_deadline(&address, &request("expired-sync"), expired),
        Err(TransportError::Timeout)
    );
    assert!(timeout(Duration::ZERO, listener.accept()).await.is_err());
    Ok(())
}

#[tokio::test]
async fn response_progress_does_not_extend_client_deadline() -> TestResult {
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let address = listener.local_addr()?.to_string();
    let request = request("slow");
    let request_length = encode_request(&request)?.len();
    let frame = encode_response(&response("slow"))?;
    let (header, body) = frame.split_at_checked(4).ok_or("response header")?;
    let (header, body) = (header.to_vec(), body.to_vec());
    let peer = tokio::spawn(async move {
        let (mut stream, _) = listener.accept().await?;
        stream.read_exact(&mut vec![0; request_length]).await?;
        tokio::time::sleep(Duration::from_millis(140)).await;
        stream.write_all(&header).await?;
        tokio::time::sleep(Duration::from_millis(140)).await;
        let _ = stream.write_all(&body).await;
        Ok::<_, std::io::Error>(())
    });
    let result = send_async(
        &address,
        &request,
        Instant::now() + Duration::from_millis(240),
        MAX_FRAME_BYTES,
    )
    .await;
    assert_eq!(result, Err(TransportError::Timeout));
    timeout(WAIT, peer).await???;
    Ok(())
}

#[tokio::test]
async fn listener_bounds_concurrency_and_releases_slot_after_completion() -> TestResult {
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let address = listener.local_addr()?.to_string();
    let release = Arc::new(Notify::new());
    let gate = Arc::clone(&release);
    let (entered, mut entries) = mpsc::unbounded_channel();
    let server = tokio::spawn(serve(
        listener,
        ListenerOptions {
            max_connections: 1,
            ..options()
        },
        move |request, _, _| {
            let gate = Arc::clone(&gate);
            let _ = entered.send(request.id.clone());
            async move {
                if request.id == "first" {
                    gate.notified().await;
                }
                pong()
            }
        },
    ));
    let first_address = address.clone();
    let first = tokio::spawn(async move {
        send_async(
            &first_address,
            &request("first"),
            Instant::now() + WAIT,
            MAX_FRAME_BYTES,
        )
        .await
    });
    assert_eq!(
        timeout(WAIT, entries.recv()).await?.as_deref(),
        Some("first")
    );
    let mut second = TcpStream::connect(address).await?;
    second
        .write_all(&encode_request(&request("second"))?)
        .await?;
    assert!(
        timeout(Duration::from_millis(50), entries.recv())
            .await
            .is_err()
    );
    release.notify_one();
    assert_eq!(timeout(WAIT, first).await???, response("first"));
    assert_eq!(
        timeout(WAIT, entries.recv()).await?.as_deref(),
        Some("second")
    );
    let mut bytes = Vec::new();
    timeout(WAIT, second.read_to_end(&mut bytes)).await??;
    assert_eq!(decode_response(&bytes)?, response("second"));
    server.abort();
    Ok(())
}

#[tokio::test]
async fn listener_times_out_handler_and_recovers_connection_slot() -> TestResult {
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let address = listener.local_addr()?.to_string();
    let (entered, mut entries) = mpsc::unbounded_channel();
    let server = tokio::spawn(serve(
        listener,
        ListenerOptions {
            max_connections: 1,
            request_timeout: Duration::from_millis(200),
            ..options()
        },
        move |request, _, _| {
            let _ = entered.send(request.id.clone());
            async move {
                if request.id == "blocked" {
                    std::future::pending::<()>().await;
                }
                pong()
            }
        },
    ));
    let mut blocked = TcpStream::connect(&address).await?;
    blocked
        .write_all(&encode_request(&request("blocked"))?)
        .await?;
    assert_eq!(
        timeout(WAIT, entries.recv()).await?.as_deref(),
        Some("blocked")
    );
    assert_eq!(timeout(WAIT, blocked.read(&mut [0])).await??, 0);
    assert_eq!(
        send_async(
            &address,
            &request("next"),
            Instant::now() + WAIT,
            MAX_FRAME_BYTES
        )
        .await?,
        response("next")
    );
    server.abort();
    Ok(())
}
