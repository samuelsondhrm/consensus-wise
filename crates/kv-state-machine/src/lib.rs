//! Serialized application boundary; no placeholder reports successful apply.
use std::collections::BTreeMap;

use raft_types::{
    ApplyResult, ClientCommand, ClientResult, CommandLimits, DedupRecord, LogIndex, LogPayload,
    Operation, OperationResult, RequestKey, StateMachineSnapshot, Unsupported,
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
    #[error("request key {0:?} was committed with a different payload")]
    RequestConflict(RequestKey),
    #[error(transparent)]
    Unsupported(#[from] Unsupported),
}

/// Any variant means the current state was left unchanged.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum RestoreError {
    #[error("snapshot at {snapshot:?} would roll back state applied through {applied:?}")]
    Stale {
        snapshot: LogIndex,
        applied: LogIndex,
    },
    #[error("snapshot repeats request key {0:?}")]
    DuplicateRequestKey(RequestKey),
    #[error("dedup record {0:?} does not match its payload key")]
    MismatchedRequestKey(RequestKey),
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
    fn restore_snapshot(&mut self, _snapshot: StateMachineSnapshot) -> Result<(), RestoreError> {
        Err(Unsupported {
            feature: "state machine snapshot restore",
        }
        .into())
    }
}

#[derive(Debug, Default)]
pub struct UnavailableStateMachine;

impl StateMachine for UnavailableStateMachine {}

#[derive(Debug, Default)]
pub struct KvStateMachine {
    values: BTreeMap<String, String>,
    last_applied: LogIndex,
    dedup: BTreeMap<RequestKey, DedupRecord>,
}

impl KvStateMachine {
    #[must_use]
    pub fn last_applied(&self) -> LogIndex {
        self.last_applied
    }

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
        let request_key = match payload {
            LogPayload::Client {
                key,
                command:
                    ClientCommand::Transaction(_)
                    | ClientCommand::Single(
                        Operation::Set { .. } | Operation::Append { .. } | Operation::Del { .. },
                    ),
            }
            | LogPayload::ConfigChange { key, .. } => Some(key),
            LogPayload::Client { .. } | LogPayload::Noop => None,
        };
        if let Some(key) = request_key
            && let Some(record) = self.dedup.get(key)
        {
            if record.payload != *payload {
                return Err(ApplyError::RequestConflict(key.clone()));
            }
            self.last_applied = index;
            return Ok(record.result.clone());
        }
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
        if let Some(key) = request_key {
            self.dedup.insert(
                key.clone(),
                DedupRecord {
                    key: key.clone(),
                    payload: payload.clone(),
                    result: result.clone(),
                },
            );
        }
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

    fn export_snapshot(&self) -> Result<StateMachineSnapshot, Unsupported> {
        Ok(StateMachineSnapshot {
            last_applied: self.last_applied,
            values: self.values.clone(),
            dedup: self.dedup.values().cloned().collect(),
        })
    }

    fn restore_snapshot(&mut self, snapshot: StateMachineSnapshot) -> Result<(), RestoreError> {
        if snapshot.last_applied < self.last_applied {
            return Err(RestoreError::Stale {
                snapshot: snapshot.last_applied,
                applied: self.last_applied,
            });
        }
        let mut dedup = BTreeMap::new();
        for record in snapshot.dedup {
            let payload_key = match &record.payload {
                LogPayload::Client { key, .. } | LogPayload::ConfigChange { key, .. } => Some(key),
                LogPayload::Noop => None,
            };
            if payload_key != Some(&record.key) {
                return Err(RestoreError::MismatchedRequestKey(record.key));
            }
            if dedup.contains_key(&record.key) {
                return Err(RestoreError::DuplicateRequestKey(record.key));
            }
            dedup.insert(record.key.clone(), record);
        }
        *self = Self {
            values: snapshot.values,
            last_applied: snapshot.last_applied,
            dedup,
        };
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use raft_types::{Configuration, ConfigurationChange, EmptyNodeId, NodeId, RequestKey};
    use std::sync::atomic::{AtomicUsize, Ordering};

    fn client(command: ClientCommand) -> LogPayload {
        static NEXT_REQUEST_ID: AtomicUsize = AtomicUsize::new(1);
        LogPayload::Client {
            key: RequestKey {
                client_id: "test".into(),
                request_id: NEXT_REQUEST_ID.fetch_add(1, Ordering::Relaxed).to_string(),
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

    fn record(client_id: &str, request_id: &str) -> DedupRecord {
        let key = RequestKey {
            client_id: client_id.into(),
            request_id: request_id.into(),
        };
        DedupRecord {
            key: key.clone(),
            payload: LogPayload::Client {
                key,
                command: ClientCommand::Single(append("k", "x")),
            },
            result: ApplyResult::Client(ClientResult::Single(OperationResult::Ok {})),
        }
    }

    fn snapshot(last_applied: u64, dedup: Vec<DedupRecord>) -> StateMachineSnapshot {
        StateMachineSnapshot {
            last_applied: LogIndex(last_applied),
            values: BTreeMap::from([("k".to_owned(), "v".to_owned())]),
            dedup,
        }
    }

    #[test]
    fn snapshot_round_trip_restores_state_and_index() {
        let mut source = KvStateMachine::default();
        assert_eq!(
            run(&mut source, set("a", "1")),
            Some(OperationResult::Ok {})
        );
        assert_eq!(
            run(&mut source, append("a", "2")),
            Some(OperationResult::Ok {})
        );
        let exported = source.export_snapshot();
        assert_eq!(exported.as_ref().map(|s| s.last_applied), Ok(LogIndex(2)));

        let mut restored = KvStateMachine::default();
        assert_eq!(exported.map(|s| restored.restore_snapshot(s)), Ok(Ok(())));
        assert_eq!(restored.query(&get("a")), Ok(value("12")));
        assert_eq!(
            run(&mut restored, append("a", "3")),
            Some(OperationResult::Ok {})
        );
        assert_eq!(restored.last_applied, LogIndex(3));
    }

    #[test]
    fn snapshot_encoding_is_deterministic_and_dedup_sorted() {
        let mut first = KvStateMachine::default();
        let mut second = KvStateMachine::default();
        let records = vec![record("b", "1"), record("a", "2"), record("a", "10")];
        let reversed = records.iter().rev().cloned().collect();
        assert_eq!(first.restore_snapshot(snapshot(5, records)), Ok(()));
        assert_eq!(second.restore_snapshot(snapshot(5, reversed)), Ok(()));

        let first = first.export_snapshot();
        let keys: Option<Vec<RequestKey>> = first
            .as_ref()
            .ok()
            .map(|s| s.dedup.iter().map(|r| r.key.clone()).collect());
        assert_eq!(
            keys,
            Some(vec![
                record("a", "10").key,
                record("a", "2").key,
                record("b", "1").key
            ])
        );
        let encode = |s: &StateMachineSnapshot| serde_json::to_vec(s).ok();
        assert_eq!(
            first.as_ref().ok().and_then(encode),
            second.export_snapshot().as_ref().ok().and_then(encode)
        );
    }

    #[test]
    fn restore_rejects_invalid_snapshots_without_changing_state() {
        let mut kv = KvStateMachine::default();
        assert_eq!(kv.restore_snapshot(snapshot(5, vec![])), Ok(()));

        assert_eq!(
            kv.restore_snapshot(snapshot(4, vec![])),
            Err(RestoreError::Stale {
                snapshot: LogIndex(4),
                applied: LogIndex(5)
            })
        );
        assert_eq!(
            kv.restore_snapshot(snapshot(6, vec![record("a", "1"), record("a", "1")])),
            Err(RestoreError::DuplicateRequestKey(record("a", "1").key))
        );
        let mut mismatched = record("a", "1");
        mismatched.key = record("b", "1").key;
        assert_eq!(
            kv.restore_snapshot(snapshot(6, vec![mismatched])),
            Err(RestoreError::MismatchedRequestKey(record("b", "1").key))
        );
        assert_eq!(kv.last_applied, LogIndex(5));
        assert!(kv.dedup.is_empty());
    }

    #[test]
    fn unavailable_snapshot_is_not_success() {
        let mut kv = UnavailableStateMachine;
        assert!(kv.export_snapshot().is_err());
        assert!(matches!(
            kv.restore_snapshot(StateMachineSnapshot::default()),
            Err(RestoreError::Unsupported(_))
        ));
    }

    fn keyed_client(client_id: &str, request_id: &str, command: ClientCommand) -> LogPayload {
        let key = RequestKey {
            client_id: client_id.into(),
            request_id: request_id.into(),
        };
        LogPayload::Client { key, command }
    }

    #[test]
    fn retries_return_cached_results_without_reexecution() -> Result<(), Box<dyn std::error::Error>>
    {
        let mut kv = KvStateMachine::default();
        let append_entry =
            keyed_client("client", "append", ClientCommand::Single(append("k", "x")));
        let first = kv.apply(LogIndex(1), &append_entry)?;
        assert_eq!(kv.apply(LogIndex(2), &append_entry), Ok(first));
        assert_eq!(kv.query(&get("k")), Ok(value("x")));

        kv.apply(
            LogIndex(3),
            &keyed_client("client", "set", ClientCommand::Single(set("k", "before"))),
        )?;
        let deletion = keyed_client("client", "del", ClientCommand::Single(del("k")));
        let first_delete = kv.apply(LogIndex(4), &deletion)?;
        kv.apply(
            LogIndex(5),
            &keyed_client(
                "client",
                "set-again",
                ClientCommand::Single(set("k", "after")),
            ),
        )?;
        assert_eq!(kv.apply(LogIndex(6), &deletion), Ok(first_delete));
        assert_eq!(kv.query(&get("k")), Ok(value("after")));

        let txn = keyed_client(
            "client",
            "txn",
            ClientCommand::Transaction(vec![append("k", "!"), get("k"), del("k")]),
        );
        let first_txn = kv.apply(LogIndex(7), &txn)?;
        kv.apply(
            LogIndex(8),
            &keyed_client(
                "client",
                "restore",
                ClientCommand::Single(set("k", "later")),
            ),
        )?;
        assert_eq!(kv.apply(LogIndex(9), &txn), Ok(first_txn));
        assert_eq!(kv.query(&get("k")), Ok(value("later")));
        Ok(())
    }

    #[test]
    fn config_retries_deduplicate_and_request_ids_are_client_scoped()
    -> Result<(), Box<dyn std::error::Error>> {
        let mut kv = KvStateMachine::default();
        let config = Configuration {
            index: LogIndex(1),
            voters: BTreeMap::new(),
        };
        let change = LogPayload::ConfigChange {
            key: RequestKey {
                client_id: "admin".into(),
                request_id: "same".into(),
            },
            change: ConfigurationChange::Remove {
                node_id: NodeId::try_from("n1".to_owned())?,
            },
            resulting_configuration: config,
        };
        let result = kv.apply(LogIndex(1), &change)?;
        assert_eq!(kv.apply(LogIndex(2), &change), Ok(result));
        let a = keyed_client("a", "1", ClientCommand::Single(append("k", "a")));
        let b = keyed_client("b", "1", ClientCommand::Single(append("k", "b")));
        kv.apply(LogIndex(3), &a)?;
        kv.apply(LogIndex(4), &b)?;
        assert_eq!(kv.query(&get("k")), Ok(value("ab")));
        Ok(())
    }

    #[test]
    fn conflicting_payload_is_fail_stop_without_advancing_or_mutating() -> Result<(), ApplyError> {
        let mut kv = KvStateMachine::default();
        let original = keyed_client("c", "1", ClientCommand::Single(append("k", "x")));
        kv.apply(LogIndex(1), &original)?;
        let conflict = keyed_client("c", "1", ClientCommand::Single(append("k", "y")));
        assert_eq!(
            kv.apply(LogIndex(2), &conflict),
            Err(ApplyError::RequestConflict(RequestKey {
                client_id: "c".into(),
                request_id: "1".into()
            }))
        );
        assert_eq!(kv.last_applied, LogIndex(1));
        assert_eq!(kv.query(&get("k")), Ok(value("x")));
        Ok(())
    }

    #[test]
    fn snapshot_restore_preserves_retry_cache_and_uncached_reads_remain_fresh()
    -> Result<(), Box<dyn std::error::Error>> {
        let mut source = KvStateMachine::default();
        source.apply(
            LogIndex(1),
            &keyed_client("c", "write", ClientCommand::Single(append("k", "x"))),
        )?;
        let snapshot = source.export_snapshot()?;
        let mut restored = KvStateMachine::default();
        restored.restore_snapshot(snapshot)?;
        let retry = keyed_client("c", "write", ClientCommand::Single(append("k", "x")));
        let cached = source
            .dedup
            .values()
            .next()
            .ok_or("missing dedup entry")?
            .result
            .clone();
        assert_eq!(restored.apply(LogIndex(2), &retry), Ok(cached));
        assert_eq!(restored.query(&get("k")), Ok(value("x")));

        let read = keyed_client("c", "read", ClientCommand::Single(get("k")));
        assert_eq!(
            restored.apply(LogIndex(3), &read),
            Ok(ApplyResult::Client(ClientResult::Single(value("x"))))
        );
        restored.apply(
            LogIndex(4),
            &keyed_client("c", "change", ClientCommand::Single(set("k", "new"))),
        )?;
        assert_eq!(
            restored.apply(LogIndex(5), &read),
            Ok(ApplyResult::Client(ClientResult::Single(value("new"))))
        );
        assert!(!restored.dedup.contains_key(&RequestKey {
            client_id: "c".into(),
            request_id: "read".into()
        }));

        let read_transaction =
            keyed_client("c", "read-txn", ClientCommand::Transaction(vec![get("k")]));
        let first_transaction = restored.apply(LogIndex(6), &read_transaction)?;
        restored.apply(
            LogIndex(7),
            &keyed_client(
                "c",
                "change-again",
                ClientCommand::Single(set("k", "newer")),
            ),
        )?;
        assert_eq!(
            restored.apply(LogIndex(8), &read_transaction),
            Ok(first_transaction)
        );
        assert_eq!(restored.query(&get("k")), Ok(value("newer")));
        assert!(restored.dedup.contains_key(&RequestKey {
            client_id: "c".into(),
            request_id: "read-txn".into()
        }));
        Ok(())
    }

    /// A follower restored from a snapshot at any index, then replaying the suffix,
    /// returns the same results and ends in the same state as a full replay.
    #[test]
    fn snapshot_at_any_index_then_suffix_replay_matches_full_replay()
    -> Result<(), Box<dyn std::error::Error>> {
        let first_append = keyed_client("c", "1", ClientCommand::Single(append("k", "x")));
        let transaction = keyed_client(
            "c",
            "3",
            ClientCommand::Transaction(vec![
                get("missing"),
                append("u", "日本"),
                strln("u"),
                del("k"),
                get("k"),
                append("k", "🍣"),
            ]),
        );
        let log = [
            first_append.clone(),
            keyed_client("c", "2", ClientCommand::Single(set("u", "héllo"))),
            transaction.clone(),
            first_append,
            LogPayload::Noop,
            transaction,
            keyed_client("c", "4", ClientCommand::Single(get("u"))),
            keyed_client("d", "1", ClientCommand::Single(append("k", "!"))),
        ];

        let mut full = KvStateMachine::default();
        let expected = (1..)
            .zip(&log)
            .map(|(index, payload)| full.apply(LogIndex(index), payload))
            .collect::<Result<Vec<_>, _>>()?;
        assert_eq!(
            expected.get(3),
            expected.first(),
            "retried append is cached"
        );
        assert_eq!(
            expected.get(5),
            expected.get(2),
            "retried transaction is cached"
        );
        assert_eq!(full.query(&get("k")), Ok(value("🍣!")));
        assert_eq!(full.query(&get("u")), Ok(value("héllo日本")));
        let final_state = full.export_snapshot()?;

        for cut in 0..=log.len() {
            let mut leader = KvStateMachine::default();
            for (index, payload) in (1..).zip(log.iter().take(cut)) {
                leader.apply(LogIndex(index), payload)?;
            }
            let mut follower = KvStateMachine::default();
            follower.restore_snapshot(leader.export_snapshot()?)?;
            let replayed = (1..)
                .zip(&log)
                .skip(cut)
                .map(|(index, payload)| follower.apply(LogIndex(index), payload))
                .collect::<Result<Vec<_>, _>>()?;
            assert_eq!(
                replayed,
                expected.get(cut..).unwrap_or_default(),
                "cut {cut}"
            );
            assert_eq!(follower.export_snapshot()?, final_state, "cut {cut}");
        }
        Ok(())
    }
}
