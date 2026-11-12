//! In-memory backend with the ordered durability semantics of the disk WAL.
use raft_types::{
    Configuration, PersistBatch, RecoveredState, SnapshotMeta, SnapshotReceipt, StorageError,
    StorageReceipt,
};

use crate::snapshot::{self, verify_snapshot};
use crate::wal::{WalState, encode_record};
use crate::{SnapshotChunk, Storage};

/// A failure injected into the next `persist` or `publish_snapshot` call.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Fault {
    /// Nothing is written.
    Write,
    /// `persist`: the record is written but never synced, so `crash` discards it.
    /// `publish_snapshot`: the snapshot is published but the WAL is not rewritten.
    Sync,
}

/// Holds WAL bytes in memory: `written` is what a process restart would see,
/// the synced prefix is what survives `crash`. After a failure or crash the
/// backend refuses writes until it is recovered.
#[derive(Debug, Clone)]
pub struct MemoryStorage {
    initial_configuration: Configuration,
    written: Vec<u8>,
    synced: usize,
    state: WalState,
    snapshot: Option<(SnapshotMeta, Vec<u8>)>,
    next_fault: Option<Fault>,
    failed: bool,
}

impl MemoryStorage {
    #[must_use]
    pub fn new(initial_configuration: Configuration) -> Self {
        Self {
            initial_configuration,
            written: Vec::new(),
            synced: 0,
            state: WalState::default(),
            snapshot: None,
            next_fault: None,
            failed: false,
        }
    }

    pub fn fail_next(&mut self, fault: Fault) {
        self.next_fault = Some(fault);
    }

    /// Power loss: every unsynced write is gone. Call `recover` next.
    pub fn crash(&mut self) {
        self.written.truncate(self.synced);
        self.next_fault = None;
        self.failed = true;
    }

    #[must_use]
    pub fn written(&self) -> &[u8] {
        &self.written
    }

    #[must_use]
    pub fn synced(&self) -> &[u8] {
        self.written.get(..self.synced).unwrap_or_default()
    }
}

impl Storage for MemoryStorage {
    fn recover(&mut self) -> Result<RecoveredState, StorageError> {
        let published = self
            .snapshot
            .as_ref()
            .map(|(meta, bytes)| (meta.clone(), bytes.as_slice()));
        let recovered = snapshot::recover(&self.written, published)?;
        self.written.truncate(recovered.valid_len);
        self.synced = recovered.valid_len;
        self.state = recovered.state.clone();
        self.failed = false;
        Ok(RecoveredState {
            hard_state: recovered.state.hard_state,
            snapshot: recovered.snapshot,
            log: recovered.state.log,
            initial_configuration: self.initial_configuration.clone(),
        })
    }

    fn publish_snapshot(
        &mut self,
        meta: &SnapshotMeta,
        bytes: &[u8],
    ) -> Result<SnapshotReceipt, StorageError> {
        if self.failed {
            return Err(StorageError::Io(
                "storage must be recovered before writing again".into(),
            ));
        }
        verify_snapshot(meta, bytes)?;
        let mut next = self.state.clone();
        snapshot::check_newer(&next, meta)?;
        next.compact(meta.last_included_index, meta.last_included_term)?;
        let record = next.base_record()?;
        match self.next_fault.take() {
            Some(Fault::Write) => {
                self.failed = true;
                return Err(StorageError::Io("injected snapshot write failure".into()));
            }
            Some(Fault::Sync) => {
                self.snapshot = Some((meta.clone(), bytes.to_vec()));
                self.failed = true;
                return Err(StorageError::Io("injected WAL rewrite failure".into()));
            }
            None => {}
        }
        self.snapshot = Some((meta.clone(), bytes.to_vec()));
        self.synced = record.len();
        self.written = record;
        self.state = next;
        Ok(SnapshotReceipt {
            snapshot_id: meta.snapshot_id.clone(),
            durable_log_end: self.state.last_index(),
        })
    }

    fn read_snapshot(&mut self, request: &SnapshotChunk) -> Result<Vec<u8>, StorageError> {
        match &self.snapshot {
            Some((meta, bytes)) if meta.snapshot_id == request.id => {
                snapshot::chunk(bytes, request.offset, request.max_bytes)
            }
            _ => Err(snapshot::not_current(&request.id)),
        }
    }

    fn persist(&mut self, batch: &PersistBatch) -> Result<StorageReceipt, StorageError> {
        if self.failed {
            return Err(StorageError::Io(
                "storage must be recovered before writing again".into(),
            ));
        }
        self.state.check(batch)?;
        let record = encode_record(batch)?;
        match self.next_fault.take() {
            Some(Fault::Write) => {
                self.failed = true;
                return Err(StorageError::Io("injected write failure".into()));
            }
            Some(Fault::Sync) => {
                self.written.extend_from_slice(&record);
                self.failed = true;
                return Err(StorageError::Io("injected sync failure".into()));
            }
            None => {}
        }
        self.written.extend_from_slice(&record);
        self.synced = self.written.len();
        self.state.push(batch);
        Ok(StorageReceipt {
            effect_id: batch.effect_id,
            durable_log_end: self.state.last_index(),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use raft_types::{EffectId, HardState, LogEntry, LogIndex, LogPayload, NodeId, Term};
    use std::collections::BTreeMap;

    type TestResult = Result<(), Box<dyn std::error::Error>>;

    fn storage() -> MemoryStorage {
        MemoryStorage::new(Configuration {
            index: LogIndex(0),
            voters: BTreeMap::new(),
        })
    }

    fn noop(index: u64, term: u64) -> LogEntry {
        LogEntry {
            index: LogIndex(index),
            term: Term(term),
            payload: LogPayload::Noop,
        }
    }

    fn batch(effect: u64, truncate_from: Option<u64>, entries: Vec<LogEntry>) -> PersistBatch {
        PersistBatch {
            effect_id: EffectId(effect),
            hard_state: None,
            truncate_from: truncate_from.map(LogIndex),
            entries,
        }
    }

    fn vote(effect: u64, term: u64, node: &str) -> Result<PersistBatch, raft_types::EmptyNodeId> {
        Ok(PersistBatch {
            hard_state: Some(HardState {
                current_term: Term(term),
                voted_for: Some(NodeId::try_from(node.to_owned())?),
            }),
            ..batch(effect, None, Vec::new())
        })
    }

    fn indexes(state: &RecoveredState) -> Vec<(u64, u64)> {
        state
            .log
            .iter()
            .map(|entry| (entry.index.0, entry.term.0))
            .collect()
    }

    #[test]
    fn receipts_follow_batch_order_and_durable_end() -> TestResult {
        let mut storage = storage();
        let receipts = [
            storage.persist(&vote(1, 1, "n1")?)?,
            storage.persist(&batch(2, None, vec![noop(1, 1), noop(2, 1)]))?,
            storage.persist(&batch(3, None, Vec::new()))?,
            storage.persist(&batch(4, None, vec![noop(3, 1)]))?,
        ];
        assert_eq!(
            receipts.map(|receipt| (receipt.effect_id.0, receipt.durable_log_end.0)),
            [(1, 0), (2, 2), (3, 2), (4, 3)]
        );
        storage.crash();
        let recovered = storage.recover()?;
        assert_eq!(indexes(&recovered), [(1, 1), (2, 1), (3, 1)]);
        assert_eq!(recovered.hard_state.current_term, Term(1));
        Ok(())
    }

    #[test]
    fn conflict_truncation_survives_restart() -> TestResult {
        let mut storage = storage();
        storage.persist(&batch(1, None, vec![noop(1, 1), noop(2, 1), noop(3, 1)]))?;
        let receipt = storage.persist(&batch(2, Some(2), vec![noop(2, 2)]))?;
        assert_eq!(receipt.durable_log_end, LogIndex(2));
        storage.persist(&batch(3, Some(3), Vec::new()))?;
        storage.crash();
        assert_eq!(indexes(&storage.recover()?), [(1, 1), (2, 2)]);
        Ok(())
    }

    #[test]
    fn restart_after_vote_cannot_vote_again_in_same_term() -> TestResult {
        let mut storage = storage();
        storage.persist(&vote(1, 2, "n2")?)?;
        storage.crash();
        let recovered = storage.recover()?;
        assert_eq!(
            recovered.hard_state,
            vote(1, 2, "n2")?.hard_state.unwrap_or_default()
        );
        let before = storage.written().len();
        assert!(matches!(
            storage.persist(&vote(2, 2, "n3")?),
            Err(StorageError::InvalidBatch(_))
        ));
        assert!(matches!(
            storage.persist(&PersistBatch {
                hard_state: Some(HardState::default()),
                ..batch(3, None, Vec::new())
            }),
            Err(StorageError::InvalidBatch(_))
        ));
        assert_eq!(storage.written().len(), before);
        storage.persist(&vote(4, 2, "n2")?)?;
        storage.persist(&vote(5, 3, "n3")?)?;
        Ok(())
    }

    #[test]
    fn invalid_log_batches_are_rejected_before_writing() -> TestResult {
        let mut storage = storage();
        storage.persist(&batch(1, None, vec![noop(1, 1)]))?;
        for invalid in [
            batch(2, None, vec![noop(3, 1)]),
            batch(3, None, vec![noop(2, 1), noop(4, 1)]),
            batch(4, Some(0), Vec::new()),
            batch(5, Some(3), vec![noop(3, 1)]),
            batch(6, Some(1), vec![noop(2, 1)]),
        ] {
            assert!(matches!(
                storage.persist(&invalid),
                Err(StorageError::InvalidBatch(_))
            ));
        }
        assert_eq!(storage.written(), storage.synced());
        assert_eq!(indexes(&storage.recover()?), [(1, 1)]);
        Ok(())
    }

    #[test]
    fn sync_failure_is_lost_on_crash_and_blocks_later_writes() -> TestResult {
        let mut storage = storage();
        storage.persist(&batch(1, None, vec![noop(1, 1)]))?;
        storage.fail_next(Fault::Sync);
        assert!(matches!(
            storage.persist(&batch(2, None, vec![noop(2, 1)])),
            Err(StorageError::Io(_))
        ));
        assert!(storage.written().len() > storage.synced().len());
        assert!(matches!(
            storage.persist(&batch(3, None, vec![noop(2, 1)])),
            Err(StorageError::Io(_))
        ));
        storage.crash();
        assert_eq!(indexes(&storage.recover()?), [(1, 1)]);
        storage.persist(&batch(4, None, vec![noop(2, 2)]))?;
        Ok(())
    }

    #[test]
    fn unsynced_write_is_visible_after_process_restart_without_crash() -> TestResult {
        let mut storage = storage();
        storage.fail_next(Fault::Sync);
        assert!(storage.persist(&batch(1, None, vec![noop(1, 1)])).is_err());
        assert_eq!(indexes(&storage.recover()?), [(1, 1)]);
        Ok(())
    }

    #[test]
    fn write_failure_writes_nothing() -> TestResult {
        let mut storage = storage();
        storage.fail_next(Fault::Write);
        assert!(matches!(
            storage.persist(&batch(1, None, vec![noop(1, 1)])),
            Err(StorageError::Io(_))
        ));
        assert_eq!(storage.written(), b"");
        assert!(storage.persist(&batch(2, None, vec![noop(1, 1)])).is_err());
        assert_eq!(indexes(&storage.recover()?), []);
        Ok(())
    }

    #[test]
    fn torn_final_record_is_truncated_on_recovery() -> TestResult {
        let mut storage = storage();
        storage.persist(&batch(1, None, vec![noop(1, 1)]))?;
        let valid = storage.written().len();
        storage.persist(&batch(2, None, vec![noop(2, 1)]))?;
        storage.written.truncate(storage.written.len() - 3);
        storage.synced = storage.written.len();
        assert_eq!(indexes(&storage.recover()?), [(1, 1)]);
        assert_eq!(storage.written().len(), valid);
        storage.persist(&batch(3, None, vec![noop(2, 2)]))?;
        assert_eq!(indexes(&storage.recover()?), [(1, 1), (2, 2)]);
        Ok(())
    }
}
