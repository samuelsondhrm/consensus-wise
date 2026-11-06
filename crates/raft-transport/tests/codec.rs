use raft_transport::codec::{
    MAX_FRAME_BYTES, decode_request, decode_request_with_limit, decode_response,
    decode_response_with_limit, encode_request, encode_request_with_limit, encode_response,
    encode_response_with_limit,
};
use raft_transport::protocol::{
    Request, RequestEnvelope, Response, ResponseEnvelope, ResponseResult,
};
use raft_types::{
    ClientCommand, ClientResult, ClientSuccess, Operation, OperationResult, TransportError,
};
use serde_json::{Value, json};

type TestResult = Result<(), Box<dyn std::error::Error>>;

const REQUEST: &str = include_str!("../../../tests/fixtures/execute-ping.json");
const RESPONSES: [&str; 3] = [
    include_str!("../../../tests/fixtures/pong.json"),
    include_str!("../../../tests/fixtures/not-leader.json"),
    include_str!("../../../tests/fixtures/timeout.json"),
];

fn frame(payload: &[u8]) -> Result<Vec<u8>, std::num::TryFromIntError> {
    let mut bytes = u32::try_from(payload.len())?.to_be_bytes().to_vec();
    bytes.extend_from_slice(payload);
    Ok(bytes)
}

fn reject(frame: &[u8], limit: usize) {
    assert!(matches!(
        decode_request_with_limit(frame, limit),
        Err(TransportError::InvalidFrame(_))
    ));
    assert!(matches!(
        decode_response_with_limit(frame, limit),
        Err(TransportError::InvalidFrame(_))
    ));
}

fn set_request(value: String) -> Result<RequestEnvelope, serde_json::Error> {
    let mut request: RequestEnvelope = serde_json::from_str(REQUEST)?;
    request.request = Request::Execute {
        key: raft_types::RequestKey {
            client_id: "client".into(),
            request_id: "1".into(),
        },
        command: ClientCommand::Single(Operation::Set {
            key: "key".into(),
            value,
        }),
    };
    Ok(request)
}

fn value_response(value: String) -> ResponseEnvelope {
    ResponseEnvelope {
        version: 1,
        id: "rpc-100".into(),
        response: Response::Ok {
            result: ResponseResult::Client(ClientSuccess::Execution(ClientResult::Single(
                OperationResult::Value(value),
            ))),
        },
    }
}

#[test]
fn request_fixture_round_trips_through_complete_frame() -> TestResult {
    let fixture: RequestEnvelope = serde_json::from_str(REQUEST)?;
    assert_eq!(decode_request(&frame(REQUEST.as_bytes())?)?, fixture);
    let encoded = encode_request(&fixture)?;
    assert_eq!(decode_request(&encoded)?, fixture);
    assert_eq!(
        serde_json::from_slice::<Value>(encoded.get(4..).ok_or("payload")?)?,
        serde_json::from_str::<Value>(REQUEST)?
    );
    Ok(())
}

#[test]
fn response_fixtures_preserve_status_nulls_and_error_outcome() -> TestResult {
    for fixture in RESPONSES {
        let expected: ResponseEnvelope = serde_json::from_str(fixture)?;
        assert_eq!(decode_response(&frame(fixture.as_bytes())?)?, expected);
        let encoded = encode_response(&expected)?;
        assert_eq!(decode_response(&encoded)?, expected);
        assert_eq!(
            serde_json::from_slice::<Value>(encoded.get(4..).ok_or("payload")?)?,
            serde_json::from_str::<Value>(fixture)?
        );
    }
    Ok(())
}

#[test]
fn all_request_methods_round_trip() -> TestResult {
    let configuration = json!({"index":0,"voters":{"n1":"n1:7001"}});
    let meta = json!({
        "format_version":1,"snapshot_id":"s1","last_included_index":1,
        "last_included_term":1,"committed_configuration":configuration,
        "byte_len":2,"sha256":"test-hash"
    });
    for (method, params) in [
        ("request_log", json!({"from_index":1,"limit":10})),
        ("cluster_status", json!({})),
        (
            "add_member",
            json!({"client_id":"c","request_id":"1","node_id":"n2","address":"n2:7002"}),
        ),
        (
            "remove_member",
            json!({"client_id":"c","request_id":"2","node_id":"n2"}),
        ),
        (
            "request_vote",
            json!({"term":2,"candidate_id":"n1","last_log_index":1,"last_log_term":1}),
        ),
        (
            "append_entries",
            json!({
                "term":2,"leader_id":"n1","prev_log_index":0,"prev_log_term":0,
                "entries":[{"index":1,"term":2,"payload":"noop"}],
                "leader_commit":0,"read_context":7
            }),
        ),
        (
            "install_snapshot",
            json!({"term":2,"leader_id":"n1","meta":meta,"offset":0,"data_base64":"e30=","done":true}),
        ),
    ] {
        let value = json!({"version":1,"id":"rpc-1","method":method,"params":params});
        let decoded = decode_request(&frame(&serde_json::to_vec(&value)?)?)?;
        assert_eq!(serde_json::to_value(&decoded)?, value);
        assert_eq!(decode_request(&encode_request(&decoded)?)?, decoded);
    }
    Ok(())
}

#[test]
fn all_operations_and_transactions_round_trip() -> TestResult {
    let operations = [
        json!({"ping":{}}),
        json!({"get":{"key":"日本🍣"}}),
        json!({"set":{"key":"","value":""}}),
        json!({"strln":{"key":"k"}}),
        json!({"del":{"key":"k"}}),
        json!({"append":{"key":"k","value":"\"\n\\🍣"}}),
    ];
    let mut commands: Vec<Value> = operations.iter().map(|op| json!({"single":op})).collect();
    commands.push(json!({"transaction":operations}));
    for command in commands {
        let value = json!({
            "version":1,"id":"rpc-1","method":"execute",
            "params":{"client_id":"c","request_id":"1","command":command}
        });
        let decoded = decode_request(&frame(&serde_json::to_vec(&value)?)?)?;
        assert_eq!(serde_json::to_value(&decoded)?, value);
        assert_eq!(decode_request(&encode_request(&decoded)?)?, decoded);
    }
    Ok(())
}

#[test]
fn strlen_alias_encodes_as_strln() -> TestResult {
    let value = json!({
        "version":1,"id":"rpc-1","method":"execute",
        "params":{"client_id":"c","request_id":"1","command":{"single":{"strlen":{"key":"k"}}}}
    });
    let request = decode_request(&frame(&serde_json::to_vec(&value)?)?)?;
    let encoded = encode_request(&request)?;
    let payload: Value = serde_json::from_slice(encoded.get(4..).ok_or("payload")?)?;
    assert_eq!(
        payload.pointer("/params/command/single"),
        Some(&json!({"strln":{"key":"k"}}))
    );
    Ok(())
}

#[test]
fn rpc_and_client_success_responses_round_trip() -> TestResult {
    let configuration = json!({"index":0,"voters":{"n1":"n1:7001"}});
    for result in [
        json!({"term":2,"vote_granted":true}),
        json!({"term":2,"success":false,"match_index":0,"conflict_index":1,"conflict_term":null,"read_context":7}),
        json!({"term":2,"accepted":true,"next_offset":2,"installed":true}),
        json!({"single":{"ok":{}}}),
        json!({"single":{"length":3}}),
        json!({"single":{"value":""}}),
        json!({"transaction":[{"ok":{}},{"value":"日本🍣"}]}),
        configuration.clone(),
        json!({"term":2,"leader_id":"n1","commit_index":1,"last_applied":1,"snapshot_meta":null,"entries":[],"next_from":null}),
        json!({
            "role":"leader","term":2,"leader_hint":{"leader_id":"n1","leader_address":"n1:7001"},
            "effective_configuration":configuration,"committed_configuration":configuration,
            "commit_index":1,"last_applied":1,"staged_learners":[]
        }),
    ] {
        let value = json!({"version":1,"id":"rpc-1","status":"ok","result":result});
        let decoded = decode_response(&frame(&serde_json::to_vec(&value)?)?)?;
        assert_eq!(serde_json::to_value(&decoded)?, value);
        assert_eq!(decode_response(&encode_response(&decoded)?)?, decoded);
    }
    Ok(())
}

#[test]
fn incomplete_headers_and_empty_payloads_are_rejected() {
    for bytes in [vec![], vec![0], vec![0, 0], vec![0, 0, 0], vec![0, 0, 0, 0]] {
        reject(&bytes, MAX_FRAME_BYTES);
    }
}

#[test]
fn truncated_frames_and_concatenated_frames_are_rejected() -> TestResult {
    let encoded = frame(REQUEST.as_bytes())?;
    for length in 4..encoded.len() {
        reject(
            encoded.get(..length).ok_or("frame prefix")?,
            MAX_FRAME_BYTES,
        );
    }
    let mut trailing = encoded.clone();
    trailing.push(0);
    reject(&trailing, MAX_FRAME_BYTES);
    let mut concatenated = encoded.clone();
    concatenated.extend_from_slice(&encoded);
    reject(&concatenated, MAX_FRAME_BYTES);
    Ok(())
}

#[test]
fn declared_lengths_are_big_endian_and_bounded_before_parsing() -> TestResult {
    for header in [[0xff, 0xff, 0xff, 0xff], [0, 0x10, 0, 1], [2, 0, 0, 0]] {
        let Err(TransportError::InvalidFrame(message)) = decode_request(&header) else {
            return Err("oversized header must fail".into());
        };
        assert!(message.contains("exceeds limit"));
        reject(&header, MAX_FRAME_BYTES);
    }
    Ok(())
}

#[test]
fn invalid_utf8_is_rejected_even_in_ignored_fields() -> TestResult {
    reject(&frame(&[0xff])?, MAX_FRAME_BYTES);
    let mut payload = REQUEST
        .trim_end()
        .strip_suffix('}')
        .ok_or("object")?
        .as_bytes()
        .to_vec();
    payload.extend_from_slice(b",\"extension\":\"");
    payload.push(0xff);
    payload.extend_from_slice(b"\"}");
    reject(&frame(&payload)?, MAX_FRAME_BYTES);
    Ok(())
}

#[test]
fn invalid_json_and_envelopes_are_rejected() -> TestResult {
    for payload in [
        "{",
        "{}",
        "null",
        "[]",
        "true",
        "{}{}",
        "{}garbage",
        r#"{"version":1,"id":"rpc-1"}"#,
        r#"{"version":"1","id":"rpc-1","method":"cluster_status","params":{}}"#,
        r#"{"version":1,"id":1,"method":"cluster_status","params":{}}"#,
        r#"{"version":1,"id":"rpc-1","method":"unknown","params":{}}"#,
        r#"{"version":1,"id":"rpc-1","method":"request_vote","params":{"term":1,"candidate_id":"","last_log_index":0,"last_log_term":0}}"#,
    ] {
        reject(&frame(payload.as_bytes())?, MAX_FRAME_BYTES);
    }
    assert!(decode_response(&frame(REQUEST.as_bytes())?).is_err());
    assert!(decode_request(&frame(RESPONSES.first().ok_or("fixture")?.as_bytes())?).is_err());
    Ok(())
}

#[test]
fn extra_json_values_inside_a_complete_payload_are_rejected() -> TestResult {
    for fixture in std::iter::once(REQUEST).chain(RESPONSES) {
        let payload = format!("{} {{}}", fixture.trim());
        reject(&frame(payload.as_bytes())?, MAX_FRAME_BYTES);
    }
    Ok(())
}

#[test]
fn unsupported_versions_are_rejected_in_both_directions() -> TestResult {
    for version in [0, 2, u32::MAX] {
        let mut request: RequestEnvelope = serde_json::from_str(REQUEST)?;
        request.version = version;
        assert!(encode_request(&request).is_err());
        reject(&frame(&serde_json::to_vec(&request)?)?, MAX_FRAME_BYTES);
        let mut response = value_response("value".into());
        response.version = version;
        assert!(encode_response(&response).is_err());
        reject(&frame(&serde_json::to_vec(&response)?)?, MAX_FRAME_BYTES);
    }
    Ok(())
}

#[test]
fn configured_limits_apply_to_serialized_bytes_in_both_directions() -> TestResult {
    let request = set_request("\"\n\\🍣".repeat(10))?;
    let response = value_response("\"\n\\🍣".repeat(10));
    let request_len = serde_json::to_vec(&request)?.len();
    let response_len = serde_json::to_vec(&response)?.len();
    let encoded = encode_request_with_limit(&request, request_len)?;
    assert_eq!(decode_request_with_limit(&encoded, request_len)?, request);
    assert!(encode_request_with_limit(&request, request_len - 1).is_err());
    assert!(decode_request_with_limit(&encoded, request_len - 1).is_err());
    let encoded = encode_response_with_limit(&response, response_len)?;
    assert_eq!(
        decode_response_with_limit(&encoded, response_len)?,
        response
    );
    assert!(encode_response_with_limit(&response, response_len - 1).is_err());
    assert!(decode_response_with_limit(&encoded, response_len - 1).is_err());
    assert!(encode_request_with_limit(&request, 0).is_err());
    assert!(encode_response_with_limit(&response, 0).is_err());
    reject(&[0, 0, 0, 1, b' '], 0);
    Ok(())
}

#[test]
fn default_limit_accepts_exact_request_boundary_and_rejects_one_more_byte() -> TestResult {
    let base = serde_json::to_vec(&set_request(String::new())?)?.len();
    let request = set_request("x".repeat(MAX_FRAME_BYTES - base))?;
    let encoded = encode_request(&request)?;
    assert_eq!(encoded.len(), MAX_FRAME_BYTES + 4);
    assert_eq!(encoded.get(..4), Some([0, 0x10, 0, 0].as_slice()));
    assert_eq!(decode_request(&encoded)?, request);
    let too_large = set_request("x".repeat(MAX_FRAME_BYTES - base + 1))?;
    assert!(encode_request(&too_large).is_err());
    reject(&frame(&serde_json::to_vec(&too_large)?)?, MAX_FRAME_BYTES);
    Ok(())
}

#[test]
fn default_limit_accepts_exact_response_boundary_and_rejects_one_more_byte() -> TestResult {
    let base = serde_json::to_vec(&value_response(String::new()))?.len();
    let response = value_response("x".repeat(MAX_FRAME_BYTES - base));
    let encoded = encode_response(&response)?;
    assert_eq!(encoded.len(), MAX_FRAME_BYTES + 4);
    assert_eq!(decode_response(&encoded)?, response);
    let too_large = value_response("x".repeat(MAX_FRAME_BYTES - base + 1));
    assert!(encode_response(&too_large).is_err());
    reject(&frame(&serde_json::to_vec(&too_large)?)?, MAX_FRAME_BYTES);
    Ok(())
}

#[test]
fn maximum_command_fits_inside_append_entries_frame() -> TestResult {
    let request = set_request(String::new())?;
    let Request::Execute { key, mut command } = request.request else {
        return Err("execute request expected".into());
    };
    let base = serde_json::to_vec(&command)?.len();
    command = ClientCommand::Single(Operation::Set {
        key: "key".into(),
        value: "x".repeat(262_144 - base),
    });
    assert_eq!(serde_json::to_vec(&command)?.len(), 262_144);
    let value = json!({
        "version":1,"id":"append-1","method":"append_entries",
        "params":{
            "term":1,"leader_id":"n1","prev_log_index":0,"prev_log_term":0,
            "entries":[{"index":1,"term":1,"payload":{"client":{"key":key,"command":command}}}],
            "leader_commit":0,"read_context":null
        }
    });
    let request: RequestEnvelope = serde_json::from_value(value)?;
    let encoded = encode_request(&request)?;
    assert!(encoded.len() < MAX_FRAME_BYTES);
    assert_eq!(decode_request(&encoded)?, request);
    Ok(())
}
