//! Serialized application boundary; no placeholder reports successful apply.
use std::collections::BTreeMap;

use raft_types::{
    ApplyResult, ClientCommand, ClientResult, CommandLimits, LogIndex, LogPayload, Operation,
    OperationResult, StateMachineSnapshot, Unsupported,
};

/// Every variant means the command was never proposed.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum ValidationError {
    #[error("transaction has {operations} operations; allowed range is 1 to {max}")]
    TransactionSize { operations: usize, max: usize },
    #[error("command is {bytes} bytes when serialized; limit is {max}")]
    PayloadTooLarge { bytes: usize, max: usize },
    #[error("command cannot be serialized: {0}")]
    Encoding(String),
    #[error(transparent)]
    Unsupported(#[from] Unsupported),
}

/// Any variant means the entry was not applied and the node must stop.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum ApplyError {
    #[error("expected log index {expected:?}, got {got:?}")]
    OutOfOrder { expected: LogIndex, got: LogIndex },
    #[error(transparent)]
    Unsupported(#[from] Unsupported),
}

pub trait StateMachine {
    /// # Errors
    /// Rejects unsupported or invalid commands before proposal.
    fn validate(
        &self,
        _command: &ClientCommand,
        _limits: &CommandLimits,
    ) -> Result<(), ValidationError> {
        Err(Unsupported {
            feature: "command validation",
        }
        .into())
    }

    /// # Errors
    /// Returns an error if the entry is not the next contiguous index or apply is unavailable.
    fn apply(
        &mut self,
        _index: LogIndex,
        _payload: &LogPayload,
    ) -> Result<ApplyResult, ApplyError> {
        Err(Unsupported {
            feature: "state machine apply",
        }
        .into())
    }

    /// # Errors
    /// Returns an error if the query cannot be served.
    fn query(&self, _operation: &Operation) -> Result<OperationResult, Unsupported> {
        Err(Unsupported {
            feature: "state machine query",
        })
    }

    /// # Errors
    /// Returns an error if a coherent application snapshot cannot be captured.
    fn export_snapshot(&self) -> Result<StateMachineSnapshot, Unsupported> {
        Err(Unsupported {
            feature: "state machine snapshot export",
        })
    }

    /// # Errors
    /// Returns an error if snapshot validation or complete restoration fails.
    fn restore_snapshot(&mut self, _snapshot: StateMachineSnapshot) -> Result<(), Unsupported> {
        Err(Unsupported {
            feature: "state machine snapshot restore",
        })
    }
}

#[derive(Debug, Default)]
pub struct UnavailableStateMachine;

impl StateMachine for UnavailableStateMachine {}

#[derive(Debug, Default)]
pub struct KvStateMachine {
    values: BTreeMap<String, String>,
    last_applied: LogIndex,
}

impl KvStateMachine {
    fn get(&self, key: &str) -> String {
        self.values.get(key).cloned().unwrap_or_default()
    }

    fn length(&self, key: &str) -> u64 {
        // Unicode scalar values, not bytes.
        self.values
            .get(key)
            .map_or(0, |value| value.chars().count() as u64)
    }

    fn execute(&mut self, operation: &Operation) -> OperationResult {
        match operation {
            Operation::Ping {} => OperationResult::Pong {},
            Operation::Get { key } => OperationResult::Value(self.get(key)),
            Operation::Strlen { key } => OperationResult::Length(self.length(key)),
            Operation::Set { key, value } => {
                self.values.insert(key.clone(), value.clone());
                OperationResult::Ok {}
            }
            Operation::Del { key } => {
                OperationResult::Value(self.values.remove(key).unwrap_or_default())
            }
            Operation::Append { key, value } => {
                self.values.entry(key.clone()).or_default().push_str(value);
                OperationResult::Ok {}
            }
        }
    }
}

impl StateMachine for KvStateMachine {
    fn validate(
        &self,
        command: &ClientCommand,
        limits: &CommandLimits,
    ) -> Result<(), ValidationError> {
        if let ClientCommand::Transaction(operations) = command
            && (operations.is_empty() || operations.len() > limits.max_transaction_operations)
        {
            return Err(ValidationError::TransactionSize {
                operations: operations.len(),
                max: limits.max_transaction_operations,
            });
        }
        let bytes = serde_json::to_vec(command)
            .map_err(|error| ValidationError::Encoding(error.to_string()))?
            .len();
        if bytes > limits.max_payload_bytes {
            return Err(ValidationError::PayloadTooLarge {
                bytes,
                max: limits.max_payload_bytes,
            });
        }
        Ok(())
    }

    fn apply(&mut self, index: LogIndex, payload: &LogPayload) -> Result<ApplyResult, ApplyError> {
        let expected = LogIndex(self.last_applied.0.saturating_add(1));
        if index != expected {
            return Err(ApplyError::OutOfOrder {
                expected,
                got: index,
            });
        }
        // shortcut: retries are not deduplicated yet, add the request-result cache before wiring apply to the log.
        let result = match payload {
            LogPayload::Noop => ApplyResult::Noop,
            LogPayload::Client {
                command: ClientCommand::Single(operation),
                ..
            } => ApplyResult::Client(ClientResult::Single(self.execute(operation))),
            // Operations cannot fail and apply holds &mut self, so applying in place is all-or-nothing.
            LogPayload::Client {
                command: ClientCommand::Transaction(operations),
                ..
            } => ApplyResult::Client(ClientResult::Transaction(
                operations
                    .iter()
                    .map(|operation| self.execute(operation))
                    .collect(),
            )),
            LogPayload::ConfigChange {
                resulting_configuration,
                ..
            } => ApplyResult::Configuration(resulting_configuration.clone()),
        };
        self.last_applied = index;
        Ok(result)
    }

    fn query(&self, operation: &Operation) -> Result<OperationResult, Unsupported> {
        match operation {
            Operation::Ping {} => Ok(OperationResult::Pong {}),
            Operation::Get { key } => Ok(OperationResult::Value(self.get(key))),
            Operation::Strlen { key } => Ok(OperationResult::Length(self.length(key))),
            Operation::Set { .. } | Operation::Del { .. } | Operation::Append { .. } => {
                Err(Unsupported {
                    feature: "query of a mutating operation",
                })
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use raft_types::{Configuration, ConfigurationChange, EmptyNodeId, NodeId, RequestKey};

    fn client(command: ClientCommand) -> LogPayload {
        LogPayload::Client {
            key: RequestKey {
                client_id: "test".into(),
                request_id: "1".into(),
            },
            command,
        }
    }

    fn apply_next(
        kv: &mut KvStateMachine,
        payload: &LogPayload,
    ) -> Result<ApplyResult, ApplyError> {
        kv.apply(LogIndex(kv.last_applied.0 + 1), payload)
    }

    fn run(kv: &mut KvStateMachine, operation: Operation) -> Option<OperationResult> {
        match apply_next(kv, &client(ClientCommand::Single(operation))) {
            Ok(ApplyResult::Client(ClientResult::Single(result))) => Some(result),
            _ => None,
        }
    }

    fn set(key: &str, value: &str) -> Operation {
        Operation::Set {
            key: key.into(),
            value: value.into(),
        }
    }

    fn append(key: &str, value: &str) -> Operation {
        Operation::Append {
            key: key.into(),
            value: value.into(),
        }
    }

    fn get(key: &str) -> Operation {
        Operation::Get { key: key.into() }
    }

    fn strln(key: &str) -> Operation {
        Operation::Strlen { key: key.into() }
    }

    fn del(key: &str) -> Operation {
        Operation::Del { key: key.into() }
    }

    fn value(text: &str) -> OperationResult {
        OperationResult::Value(text.into())
    }

    #[test]
    fn ping_returns_pong() {
        let mut kv = KvStateMachine::default();
        assert_eq!(
            run(&mut kv, Operation::Ping {}),
            Some(OperationResult::Pong {})
        );
    }

    #[test]
    fn missing_key_reads_empty_and_zero_length() {
        let mut kv = KvStateMachine::default();
        assert_eq!(run(&mut kv, get("x")), Some(value("")));
        assert_eq!(run(&mut kv, strln("x")), Some(OperationResult::Length(0)));
    }

    #[test]
    fn set_overwrites_and_accepts_empty_value() {
        let mut kv = KvStateMachine::default();
        assert_eq!(run(&mut kv, set("k", "a")), Some(OperationResult::Ok {}));
        assert_eq!(run(&mut kv, set("k", "b")), Some(OperationResult::Ok {}));
        assert_eq!(run(&mut kv, get("k")), Some(value("b")));
        assert_eq!(run(&mut kv, set("k", "")), Some(OperationResult::Ok {}));
        assert_eq!(run(&mut kv, get("k")), Some(value("")));
        assert_eq!(run(&mut kv, strln("k")), Some(OperationResult::Length(0)));
    }

    #[test]
    fn del_returns_previous_value_then_key_is_gone() {
        let mut kv = KvStateMachine::default();
        assert_eq!(run(&mut kv, set("k", "v")), Some(OperationResult::Ok {}));
        assert_eq!(run(&mut kv, del("k")), Some(value("v")));
        assert_eq!(run(&mut kv, get("k")), Some(value("")));
        assert_eq!(run(&mut kv, del("k")), Some(value("")));
    }

    #[test]
    fn append_creates_missing_key_and_concatenates() {
        let mut kv = KvStateMachine::default();
        assert_eq!(run(&mut kv, append("1", "A")), Some(OperationResult::Ok {}));
        assert_eq!(
            run(&mut kv, append("1", "BC")),
            Some(OperationResult::Ok {})
        );
        assert_eq!(run(&mut kv, get("1")), Some(value("ABC")));
        assert_eq!(run(&mut kv, strln("1")), Some(OperationResult::Length(3)));
    }

    #[test]
    fn strln_counts_unicode_scalars() {
        let mut kv = KvStateMachine::default();
        assert_eq!(
            run(&mut kv, set("u", "héllo日本🍣")),
            Some(OperationResult::Ok {})
        );
        assert_eq!(run(&mut kv, strln("u")), Some(OperationResult::Length(8)));
    }

    #[test]
    fn query_reads_without_mutating_and_rejects_writes() {
        let mut kv = KvStateMachine::default();
        assert_eq!(run(&mut kv, set("k", "v")), Some(OperationResult::Ok {}));
        assert_eq!(kv.query(&Operation::Ping {}), Ok(OperationResult::Pong {}));
        assert_eq!(kv.query(&get("k")), Ok(value("v")));
        assert_eq!(kv.query(&strln("k")), Ok(OperationResult::Length(1)));
        assert!(kv.query(&del("k")).is_err());
        assert!(kv.query(&append("k", "x")).is_err());
        assert_eq!(kv.query(&get("k")), Ok(value("v")));
    }

    #[test]
    fn transaction_applies_in_order_with_read_your_writes() {
        let mut kv = KvStateMachine::default();
        let batch = client(ClientCommand::Transaction(vec![
            set("a", "1"),
            append("a", "2"),
            get("a"),
            Operation::Ping {},
            strln("a"),
            del("a"),
            get("a"),
        ]));
        assert_eq!(
            apply_next(&mut kv, &batch),
            Ok(ApplyResult::Client(ClientResult::Transaction(vec![
                OperationResult::Ok {},
                OperationResult::Ok {},
                value("12"),
                OperationResult::Pong {},
                OperationResult::Length(2),
                value("12"),
                value(""),
            ])))
        );
        assert_eq!(kv.last_applied, LogIndex(1));
    }

    #[test]
    fn metadata_entries_advance_index_without_touching_values() -> Result<(), EmptyNodeId> {
        let mut kv = KvStateMachine::default();
        assert_eq!(run(&mut kv, set("k", "v")), Some(OperationResult::Ok {}));
        assert_eq!(
            apply_next(&mut kv, &LogPayload::Noop),
            Ok(ApplyResult::Noop)
        );
        let configuration = Configuration {
            index: LogIndex(3),
            voters: BTreeMap::new(),
        };
        let change = LogPayload::ConfigChange {
            key: RequestKey {
                client_id: "admin".into(),
                request_id: "1".into(),
            },
            change: ConfigurationChange::Remove {
                node_id: NodeId::try_from("n1".to_owned())?,
            },
            resulting_configuration: configuration.clone(),
        };
        assert_eq!(
            apply_next(&mut kv, &change),
            Ok(ApplyResult::Configuration(configuration))
        );
        assert_eq!(kv.last_applied, LogIndex(3));
        assert_eq!(kv.query(&get("k")), Ok(value("v")));
        Ok(())
    }

    #[test]
    fn apply_rejects_gaps_and_replays_without_mutating() {
        let mut kv = KvStateMachine::default();
        let entry = client(ClientCommand::Single(append("k", "x")));
        assert_eq!(
            kv.apply(LogIndex(2), &entry),
            Err(ApplyError::OutOfOrder {
                expected: LogIndex(1),
                got: LogIndex(2)
            })
        );
        assert!(kv.apply(LogIndex(1), &entry).is_ok());
        assert_eq!(
            kv.apply(LogIndex(1), &entry),
            Err(ApplyError::OutOfOrder {
                expected: LogIndex(2),
                got: LogIndex(1)
            })
        );
        assert_eq!(kv.query(&get("k")), Ok(value("x")));
        assert_eq!(kv.last_applied, LogIndex(1));
    }

    fn validate(command: &ClientCommand) -> Result<(), ValidationError> {
        KvStateMachine::default().validate(command, &CommandLimits::default())
    }

    fn transaction_of(count: usize) -> ClientCommand {
        ClientCommand::Transaction(vec![Operation::Ping {}; count])
    }

    #[test]
    fn validate_accepts_single_and_bounded_transactions() {
        assert_eq!(validate(&ClientCommand::Single(set("k", "v"))), Ok(()));
        assert_eq!(validate(&transaction_of(1)), Ok(()));
        assert_eq!(validate(&transaction_of(256)), Ok(()));
    }

    #[test]
    fn validate_rejects_empty_and_oversized_transactions() {
        assert_eq!(
            validate(&transaction_of(0)),
            Err(ValidationError::TransactionSize {
                operations: 0,
                max: 256
            })
        );
        assert_eq!(
            validate(&transaction_of(257)),
            Err(ValidationError::TransactionSize {
                operations: 257,
                max: 256
            })
        );
    }

    #[test]
    fn validate_limits_serialized_payload_size() {
        let limits = CommandLimits {
            max_payload_bytes: 64,
            ..CommandLimits::default()
        };
        let kv = KvStateMachine::default();
        assert_eq!(
            kv.validate(&ClientCommand::Single(set("k", "short")), &limits),
            Ok(())
        );
        assert!(matches!(
            kv.validate(&ClientCommand::Single(set("k", &"x".repeat(64))), &limits),
            Err(ValidationError::PayloadTooLarge { max: 64, .. })
        ));
        let big = ClientCommand::Single(set("k", &"x".repeat(262_144)));
        assert!(matches!(
            validate(&big),
            Err(ValidationError::PayloadTooLarge { max: 262_144, .. })
        ));
    }

    #[test]
    fn unavailable_validation_is_not_success() {
        assert!(matches!(
            UnavailableStateMachine.validate(&transaction_of(1), &CommandLimits::default()),
            Err(ValidationError::Unsupported(_))
        ));
    }
}
