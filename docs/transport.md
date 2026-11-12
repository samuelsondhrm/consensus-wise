# TCP/JSON transport

`raft-transport::codec` encodes and decodes complete request and response frames.
`raft-transport::tcp` handles one framed request and response per TCP connection.

## Frame format

```text
payload_len: u32 big-endian | payload_len bytes of UTF-8 JSON
```

The prefix counts bytes of the serialized JSON, including escaping and envelope
fields. It does not count the four-byte prefix. `MAX_FRAME_BYTES` is 1,048,576
payload bytes. Payloads exactly at the limit are accepted.

Each decode call consumes exactly one complete frame. A short header, mismatched
payload length, trailing bytes, concatenated frames, invalid UTF-8/JSON or an
invalid envelope produces `TransportError::InvalidFrame`. UTF-8 is checked over
the entire payload, including unknown fields. Wire version must be 1 for both
encoding and decoding.

The JSON representations are those in `protocol.rs` and `raft-types`; the codec
does not replace domain types or validate application commands, request sequence
numbers, log consistency, snapshot hashes or leader authority. `strlen` decodes
as an alias and encodes as `strln` through the existing operation type.

## API

| Default-limit function | Configured-limit counterpart | Result |
|---|---|---|
| `encode_request(&RequestEnvelope)` | `encode_request_with_limit(&RequestEnvelope, usize)` | complete frame bytes |
| `decode_request(&[u8])` | `decode_request_with_limit(&[u8], usize)` | `RequestEnvelope` |
| `encode_response(&ResponseEnvelope)` | `encode_response_with_limit(&ResponseEnvelope, usize)` | complete frame bytes |
| `decode_response(&[u8])` | `decode_response_with_limit(&[u8], usize)` | `ResponseEnvelope` |

All functions return `Result<_, TransportError>`. Configured limits count payload
bytes and cannot bypass the u32 wire length representation. A zero limit admits
no envelope. Version, serialization and size errors use `InvalidFrame`; a future
server adapter must translate these local failures into appropriate wire errors.

Decoding checks the declared length against the limit before parsing or allocating
deserialized data. Encoding serializes through a limited writer, stopping before
the buffered payload exceeds the limit rather than building an unlimited JSON
buffer and rejecting it afterward. Successful encoding then adds the prefix.

## TCP exchange

| API | Use |
|---|---|
| `send(address, request)` | Synchronous client with a ten-second deadline and the default frame limit |
| `send_with_deadline(address, request, deadline)` | Synchronous client sharing an absolute deadline across attempts |
| `send_async(address, request, deadline, max_frame_bytes)` | Asynchronous client with a configurable frame limit |
| `tcp::serve(listener, options, handler)` | Serve an already-bound Tokio listener with a configurable connection limit and request timeout |

The synchronous client creates a current-thread Tokio runtime for one exchange.
Call it from synchronous code outside Tokio. The async client shares its
absolute deadline across resolution, connection, frame write and frame read.
On expiry the caller gets `TransportError::Timeout` and the connection is
dropped. Tokio delegates hostname resolution to a blocking thread. An in-progress
OS lookup can continue in the background after the caller's deadline.

Both sides read the entire four-byte header, check the declared length before
allocating a frame buffer, then read exactly the announced body. The listener
passes the decoded request, peer address and connection deadline to the handler.
The handler returns a `Response`. The transport adds the wire version and the
request ID, and the client verifies that the returned ID matches. Once the
response is written, the connection closes.

The listener's deadline starts at accept and covers the read, handler and write.
When active tasks reach the configured limit, additional connections wait in the
OS listen backlog. A malformed or timed-out connection is closed on its own.
Dropping the listener future cancels its active connection tasks. The server
binary will use this listener when the Raft actor is wired.

## Verification

From the repository root:

```sh
cargo test -p raft-transport --locked
./scripts/check.sh
```

The transport tests cover golden fixtures, all request methods and response
variants, operation aliases, Unicode/escaped values, malformed headers and
payloads, unsupported versions, exact/default/configured size limits, and a
maximum-size command wrapped in AppendEntries. The TCP tests use loopback
connections to cover synchronous and async clients, partial frames, invalid
lengths, request ID correlation, shared deadlines and connection capacity.
Their handlers exercise transport independently of Raft consensus.
