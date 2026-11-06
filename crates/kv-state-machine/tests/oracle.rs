use kv_state_machine::{KvStateMachine, StateMachine};
use raft_types::{ApplyResult, ClientCommand, ClientResult, LogIndex, LogPayload, RequestKey};
use serde_json::Value;

#[test]
fn oracle_fixture_is_canonical_and_matches_apply() -> Result<(), Box<dyn std::error::Error>> {
    let steps: Vec<Value> =
        serde_json::from_str(include_str!("../../../tests/fixtures/kv-oracle.json"))?;
    let mut kv = KvStateMachine::default();
    for (index, step) in (1..).zip(&steps) {
        let raw_command = step.get("command").ok_or("step without command")?;
        let raw_result = step.get("result").ok_or("step without result")?;
        let command: ClientCommand = serde_json::from_value(raw_command.clone())?;
        let expected: ClientResult = serde_json::from_value(raw_result.clone())?;
        assert_eq!(&serde_json::to_value(&command)?, raw_command);
        assert_eq!(&serde_json::to_value(&expected)?, raw_result);

        if let (ClientCommand::Single(operation), ClientResult::Single(result)) =
            (&command, &expected)
            && let Ok(observed) = kv.query(operation)
        {
            assert_eq!(&observed, result, "query disagrees at step {index}");
        }
        let payload = LogPayload::Client {
            key: RequestKey {
                client_id: "oracle".into(),
                request_id: index.to_string(),
            },
            command,
        };
        assert_eq!(
            kv.apply(LogIndex(index), &payload)?,
            ApplyResult::Client(expected),
            "apply disagrees at step {index}"
        );
    }
    Ok(())
}
