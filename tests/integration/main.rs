//! Golden wire fixtures consumed across the public crate boundaries.
use kv_state_machine::{StateMachine, UnavailableStateMachine};
use raft_storage::{Storage, UnavailableStorage};
use raft_transport::protocol::{RequestEnvelope, ResponseEnvelope};
use raft_types::{
    ClientCommand, EffectId, NodeId, Operation, OperationResult, PersistBatch, StorageError,
};
use serde_json::{Value, json};

#[test]
fn execute_request_preserves_wire_shape() -> Result<(), Box<dyn std::error::Error>> {
    let fixture = include_str!("../fixtures/execute-ping.json");
    let request: RequestEnvelope = serde_json::from_str(fixture)?;
    assert_eq!(
        serde_json::to_value(request)?,
        serde_json::from_str::<Value>(fixture)?
    );
    Ok(())
}

#[test]
fn response_fixtures_preserve_tags_nulls_and_outcome() -> Result<(), Box<dyn std::error::Error>> {
    for fixture in [
        include_str!("../fixtures/pong.json"),
        include_str!("../fixtures/not-leader.json"),
        include_str!("../fixtures/timeout.json"),
    ] {
        let response: ResponseEnvelope = serde_json::from_str(fixture)?;
        assert_eq!(
            serde_json::to_value(response)?,
            serde_json::from_str::<Value>(fixture)?
        );
    }
    Ok(())
}

#[test]
fn operations_and_results_use_frozen_json() -> Result<(), Box<dyn std::error::Error>> {
    for (operation, expected) in [
        (Operation::Ping {}, json!({"ping":{}})),
        (
            Operation::Get { key: "k".into() },
            json!({"get":{"key":"k"}}),
        ),
        (
            Operation::Set {
                key: "k".into(),
                value: String::new(),
            },
            json!({"set":{"key":"k","value":""}}),
        ),
        (
            Operation::Strlen { key: "k".into() },
            json!({"strln":{"key":"k"}}),
        ),
        (
            Operation::Del { key: "k".into() },
            json!({"del":{"key":"k"}}),
        ),
        (
            Operation::Append {
                key: "k".into(),
                value: "v".into(),
            },
            json!({"append":{"key":"k","value":"v"}}),
        ),
    ] {
        assert_eq!(serde_json::to_value(&operation)?, expected);
        assert_eq!(serde_json::from_value::<Operation>(expected)?, operation);
    }
    for (result, expected) in [
        (OperationResult::Pong {}, json!({"pong":{}})),
        (OperationResult::Ok {}, json!({"ok":{}})),
        (OperationResult::Value(String::new()), json!({"value":""})),
        (OperationResult::Length(3), json!({"length":3})),
    ] {
        assert_eq!(serde_json::to_value(&result)?, expected);
        assert_eq!(serde_json::from_value::<OperationResult>(expected)?, result);
    }
    let command: ClientCommand =
        serde_json::from_value(json!({"transaction":[{"strlen":{"key":"k"}},{"ping":{}}]}))?;
    assert_eq!(
        serde_json::to_value(command)?,
        json!({"transaction":[{"strln":{"key":"k"}},{"ping":{}}]})
    );
    Ok(())
}

#[test]
fn empty_node_identity_is_rejected_at_decode_boundary() -> Result<(), Box<dyn std::error::Error>> {
    assert!(serde_json::from_str::<NodeId>(r#""""#).is_err());
    let id: NodeId = serde_json::from_str(r#""node-1""#)?;
    assert_eq!(serde_json::to_value(id)?, json!("node-1"));
    Ok(())
}

#[test]
fn unavailable_subsystems_never_report_success() {
    let mut storage = UnavailableStorage;
    let batch = PersistBatch {
        effect_id: EffectId(1),
        hard_state: None,
        truncate_from: None,
        entries: Vec::new(),
    };
    assert!(matches!(
        storage.persist(&batch),
        Err(StorageError::Unsupported("persist"))
    ));
    assert!(storage.recover().is_err());
    assert!(UnavailableStateMachine.query(&Operation::Ping {}).is_err());
    assert!(raft_transport::codec::decode_request(&[0, 0, 0, 2, b'{', b'}']).is_err());
    assert!(
        raft_runtime::execute_effect(&raft_types::Effect::StopNode {
            reason: "test".into()
        })
        .is_err()
    );
}
