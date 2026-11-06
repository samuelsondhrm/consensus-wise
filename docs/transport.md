# TCP/JSON frame codec

`raft-transport::codec` encodes and decodes complete request and response frames.
TCP connection handling is not implemented yet.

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

The codec accepts slices, not streams. Future TCP code must read the complete
four-byte header, validate the length before allocating a body buffer, read that
body fully under a deadline, then invoke the decoder. Partial TCP reads are not
complete codec frames.

## Verification

From the repository root:

```sh
cargo test -p raft-transport --locked
./scripts/check.sh
```

The transport tests cover golden fixtures, all request methods and response
variants, operation aliases, Unicode/escaped values, malformed headers and
payloads, unsupported versions, exact/default/configured size limits, and a
maximum-size command wrapped in AppendEntries. The integration fixture target
continues to check compatibility with shared domain types. These checks do not
claim a running TCP service or Raft cluster.
