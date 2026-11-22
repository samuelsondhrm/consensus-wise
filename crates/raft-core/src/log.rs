//! Logical log lookup, snapshot boundaries and suffix repair.
//!
//! Every public index is a logical Raft index. Entries above the boundary are
//! stored contiguously; the boundary itself (index 0, or a snapshot's last
//! included index) has a known term but no entry.
use raft_types::{Configuration, LogEntry, LogIndex, RecoveredState, Term};

use crate::membership;

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum LogError {
    #[error("log index {0:?} has been compacted")]
    Compacted(LogIndex),
    #[error("log index {0:?} is beyond the last entry")]
    Missing(LogIndex),
    #[error("expected log index {expected:?}, found {found:?}")]
    NotContiguous { expected: LogIndex, found: LogIndex },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Log {
    boundary: LogIndex,
    boundary_term: Term,
    boundary_configuration: Configuration,
    entries: Vec<LogEntry>,
}

impl Log {
    /// # Errors
    /// Rejects a recovered suffix that does not start right after the boundary
    /// or has gaps.
    pub fn new(recovered: &RecoveredState) -> Result<Self, LogError> {
        let (boundary, boundary_term, boundary_configuration) =
            recovered.snapshot.as_ref().map_or_else(
                || {
                    (
                        LogIndex(0),
                        Term(0),
                        recovered.initial_configuration.clone(),
                    )
                },
                |snapshot| {
                    (
                        snapshot.meta.last_included_index,
                        snapshot.meta.last_included_term,
                        snapshot.meta.committed_configuration.clone(),
                    )
                },
            );
        let mut log = Self {
            boundary,
            boundary_term,
            boundary_configuration,
            entries: Vec::new(),
        };
        log.append(&recovered.log)?;
        Ok(log)
    }

    #[must_use]
    pub fn boundary(&self) -> LogIndex {
        self.boundary
    }

    #[must_use]
    pub fn last_index(&self) -> LogIndex {
        self.entries
            .last()
            .map_or(self.boundary, |entry| entry.index)
    }

    #[must_use]
    pub fn last_term(&self) -> Term {
        self.entries
            .last()
            .map_or(self.boundary_term, |entry| entry.term)
    }

    /// The retained suffix after the boundary.
    #[must_use]
    pub fn entries(&self) -> &[LogEntry] {
        &self.entries
    }

    /// # Errors
    /// `Compacted` below the boundary, `Missing` past the last entry.
    pub fn term_at(&self, index: LogIndex) -> Result<Term, LogError> {
        if index == self.boundary {
            return Ok(self.boundary_term);
        }
        self.entry(index).map(|entry| entry.term)
    }

    /// # Errors
    /// `Compacted` at or below the boundary, `Missing` past the last entry.
    pub fn entry(&self, index: LogIndex) -> Result<&LogEntry, LogError> {
        self.entries
            .get(self.position(index)?)
            .ok_or(LogError::Missing(index))
    }

    /// Contiguous entries from `from` (inclusive) to the end; empty when
    /// `from` is one past the last entry.
    ///
    /// # Errors
    /// `Compacted` at or below the boundary, `Missing` beyond the next index.
    pub fn entries_from(&self, from: LogIndex) -> Result<&[LogEntry], LogError> {
        let start = self.position_or_end(from)?;
        self.entries.get(start..).ok_or(LogError::Missing(from))
    }

    /// Whether the local log has `term` at `index` (`AppendEntries` consistency).
    #[must_use]
    pub fn matches(&self, index: LogIndex, term: Term) -> bool {
        self.term_at(index) == Ok(term)
    }

    /// The first incoming index whose local entry exists with a different
    /// term. Entries at or below the boundary are committed and never conflict.
    #[must_use]
    pub fn first_conflict(&self, incoming: &[LogEntry]) -> Option<LogIndex> {
        incoming
            .iter()
            .filter(|entry| entry.index > self.boundary)
            .find(|entry| {
                self.entry(entry.index)
                    .is_ok_and(|local| local.term != entry.term)
            })
            .map(|entry| entry.index)
    }

    /// Drops `from` and everything after it.
    ///
    /// # Errors
    /// `Compacted` at or below the boundary, `Missing` beyond the next index.
    pub fn truncate_from(&mut self, from: LogIndex) -> Result<(), LogError> {
        let start = self.position_or_end(from)?;
        self.entries.truncate(start);
        Ok(())
    }

    /// # Errors
    /// Rejects entries that do not continue exactly after the last index;
    /// nothing is appended in that case.
    pub fn append(&mut self, entries: &[LogEntry]) -> Result<(), LogError> {
        let mut expected = LogIndex(self.last_index().0 + 1);
        for entry in entries {
            if entry.index != expected {
                return Err(LogError::NotContiguous {
                    expected,
                    found: entry.index,
                });
            }
            expected = LogIndex(expected.0 + 1);
        }
        self.entries.extend_from_slice(entries);
        Ok(())
    }

    /// Moves the boundary to a snapshot above the current one. The suffix is kept
    /// only when it continues the snapshot, matching the storage WAL rule.
    pub fn compact_to(&mut self, index: LogIndex, term: Term, configuration: Configuration) {
        if self.matches(index, term) {
            self.entries.retain(|entry| entry.index > index);
        } else {
            self.entries.clear();
        }
        self.boundary = index;
        self.boundary_term = term;
        self.boundary_configuration = configuration;
    }

    /// First retained index holding `term`, scanning back from `from` while the
    /// term stays the same. Never returns an index at or below the boundary.
    #[must_use]
    pub fn first_index_of_term(&self, from: LogIndex, term: Term) -> LogIndex {
        let mut first = from;
        while first.0 > self.boundary.0 + 1 && self.matches(LogIndex(first.0 - 1), term) {
            first = LogIndex(first.0 - 1);
        }
        first
    }

    /// Last retained index holding `term`, if any.
    #[must_use]
    pub fn last_index_of_term(&self, term: Term) -> Option<LogIndex> {
        self.entries
            .iter()
            .rev()
            .find(|entry| entry.term == term)
            .map(|entry| entry.index)
    }

    /// Latest configuration in the log, committed or not.
    #[must_use]
    pub fn effective_configuration(&self) -> &Configuration {
        membership::effective_configuration(&self.boundary_configuration, &self.entries)
    }

    /// Configuration in force at `index`, e.g. the committed configuration
    /// when `index` is the commit index.
    ///
    /// # Errors
    /// `Compacted` below the boundary, `Missing` past the last entry.
    pub fn configuration_at(&self, index: LogIndex) -> Result<&Configuration, LogError> {
        let end = if index == self.boundary {
            0
        } else {
            self.position(index)? + 1
        };
        let prefix = self.entries.get(..end).ok_or(LogError::Missing(index))?;
        Ok(membership::effective_configuration(
            &self.boundary_configuration,
            prefix,
        ))
    }

    fn position(&self, index: LogIndex) -> Result<usize, LogError> {
        if index <= self.boundary {
            return Err(LogError::Compacted(index));
        }
        if index > self.last_index() {
            return Err(LogError::Missing(index));
        }
        usize::try_from(index.0 - self.boundary.0 - 1).map_err(|_| LogError::Missing(index))
    }

    fn position_or_end(&self, index: LogIndex) -> Result<usize, LogError> {
        if index.0 == self.last_index().0 + 1 {
            return Ok(self.entries.len());
        }
        self.position(index)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use raft_types::{
        ConfigurationChange, HardState, LogPayload, Member, NodeId, RecoveredSnapshot, RequestKey,
        SnapshotMeta, StateMachineSnapshot,
    };

    type TestResult = Result<(), Box<dyn std::error::Error>>;

    fn noop(index: u64, term: u64) -> LogEntry {
        LogEntry {
            index: LogIndex(index),
            term: Term(term),
            payload: LogPayload::Noop,
        }
    }

    fn config(index: u64, nodes: &[&str]) -> Result<Configuration, raft_types::EmptyNodeId> {
        let mut voters = std::collections::BTreeMap::new();
        for node in nodes {
            voters.insert(
                NodeId::try_from((*node).to_owned())?,
                format!("{node}:7000"),
            );
        }
        Ok(Configuration {
            index: LogIndex(index),
            voters,
        })
    }

    fn add(
        index: u64,
        term: u64,
        resulting: Configuration,
    ) -> Result<LogEntry, raft_types::EmptyNodeId> {
        Ok(LogEntry {
            index: LogIndex(index),
            term: Term(term),
            payload: LogPayload::ConfigChange {
                key: RequestKey {
                    client_id: "admin".into(),
                    request_id: index.to_string(),
                },
                change: ConfigurationChange::Add {
                    member: Member {
                        node_id: NodeId::try_from("n5".to_owned())?,
                        address: "n5:7000".into(),
                    },
                },
                resulting_configuration: resulting,
            },
        })
    }

    fn recovered(log: Vec<LogEntry>) -> Result<RecoveredState, raft_types::EmptyNodeId> {
        Ok(RecoveredState {
            hard_state: HardState::default(),
            snapshot: None,
            log,
            initial_configuration: config(0, &["n1", "n2", "n3", "n4"])?,
        })
    }

    fn snapshotted(log: Vec<LogEntry>) -> Result<RecoveredState, raft_types::EmptyNodeId> {
        let mut state = recovered(log)?;
        state.snapshot = Some(RecoveredSnapshot {
            meta: SnapshotMeta {
                format_version: 1,
                snapshot_id: "s10".into(),
                last_included_index: LogIndex(10),
                last_included_term: Term(3),
                committed_configuration: config(8, &["n1", "n2", "n3"])?,
                byte_len: 0,
                sha256: String::new(),
            },
            state_machine: StateMachineSnapshot {
                last_applied: LogIndex(10),
                ..StateMachineSnapshot::default()
            },
        });
        Ok(state)
    }

    #[test]
    fn empty_log_has_sentinel_at_index_zero() -> TestResult {
        let log = Log::new(&recovered(Vec::new())?)?;
        assert_eq!((log.last_index(), log.last_term()), (LogIndex(0), Term(0)));
        assert_eq!(log.term_at(LogIndex(0)), Ok(Term(0)));
        assert!(log.matches(LogIndex(0), Term(0)));
        assert_eq!(
            log.entry(LogIndex(0)),
            Err(LogError::Compacted(LogIndex(0)))
        );
        assert_eq!(
            log.term_at(LogIndex(1)),
            Err(LogError::Missing(LogIndex(1)))
        );
        assert_eq!(log.entries_from(LogIndex(1)), Ok(&[][..]));
        assert_eq!(
            log.entries_from(LogIndex(2)),
            Err(LogError::Missing(LogIndex(2)))
        );
        Ok(())
    }

    #[test]
    fn append_is_contiguous_or_rejected_whole() -> TestResult {
        let mut log = Log::new(&recovered(vec![noop(1, 1)])?)?;
        log.append(&[noop(2, 1), noop(3, 2)])?;
        assert_eq!((log.last_index(), log.last_term()), (LogIndex(3), Term(2)));
        assert_eq!(
            log.append(&[noop(4, 2), noop(6, 2)]),
            Err(LogError::NotContiguous {
                expected: LogIndex(5),
                found: LogIndex(6)
            })
        );
        assert_eq!(log.last_index(), LogIndex(3));
        assert_eq!(
            log.append(&[noop(3, 2)]),
            Err(LogError::NotContiguous {
                expected: LogIndex(4),
                found: LogIndex(3)
            })
        );
        assert_eq!(
            log.entries_from(LogIndex(2))?,
            &[noop(2, 1), noop(3, 2)][..]
        );
        assert!(Log::new(&recovered(vec![noop(2, 1)])?).is_err());
        Ok(())
    }

    #[test]
    fn conflicting_suffix_is_found_and_truncated() -> TestResult {
        let mut log = Log::new(&recovered(vec![noop(1, 1), noop(2, 1), noop(3, 2)])?)?;
        let incoming = [noop(2, 1), noop(3, 3), noop(4, 3)];
        assert_eq!(log.first_conflict(&incoming), Some(LogIndex(3)));
        assert_eq!(
            log.first_conflict(&[noop(2, 1), noop(3, 2), noop(4, 2)]),
            None
        );
        log.truncate_from(LogIndex(3))?;
        log.append(incoming.get(1..).ok_or("slice")?)?;
        assert_eq!(
            log.entries_from(LogIndex(1))?,
            &[noop(1, 1), noop(2, 1), noop(3, 3), noop(4, 3)][..]
        );
        log.truncate_from(LogIndex(5))?;
        assert_eq!(log.last_index(), LogIndex(4));
        assert_eq!(
            log.truncate_from(LogIndex(6)),
            Err(LogError::Missing(LogIndex(6)))
        );
        assert_eq!(
            log.truncate_from(LogIndex(0)),
            Err(LogError::Compacted(LogIndex(0)))
        );
        Ok(())
    }

    #[test]
    fn snapshot_boundary_keeps_global_indexes() -> TestResult {
        let mut log = Log::new(&snapshotted(vec![noop(11, 3), noop(12, 4)])?)?;
        assert_eq!(log.boundary(), LogIndex(10));
        assert_eq!(log.term_at(LogIndex(10)), Ok(Term(3)));
        assert_eq!(
            log.term_at(LogIndex(9)),
            Err(LogError::Compacted(LogIndex(9)))
        );
        assert_eq!(log.entry(LogIndex(12))?.term, Term(4));
        assert_eq!(
            log.entries_from(LogIndex(10)),
            Err(LogError::Compacted(LogIndex(10)))
        );
        assert_eq!(log.first_conflict(&[noop(10, 9), noop(11, 3)]), None);
        assert_eq!(
            log.truncate_from(LogIndex(10)),
            Err(LogError::Compacted(LogIndex(10)))
        );
        log.truncate_from(LogIndex(11))?;
        assert_eq!((log.last_index(), log.last_term()), (LogIndex(10), Term(3)));
        assert!(Log::new(&snapshotted(vec![noop(1, 1)])?).is_err());
        Ok(())
    }

    #[test]
    fn truncating_config_entry_rolls_back_effective_configuration() -> TestResult {
        let expanded = config(12, &["n1", "n2", "n3", "n5"])?;
        let mut log = Log::new(&snapshotted(vec![
            noop(11, 3),
            add(12, 4, expanded.clone())?,
            noop(13, 4),
        ])?)?;
        let boundary = config(8, &["n1", "n2", "n3"])?;
        assert_eq!(log.effective_configuration(), &expanded);
        assert_eq!(log.configuration_at(LogIndex(10))?, &boundary);
        assert_eq!(log.configuration_at(LogIndex(11))?, &boundary);
        assert_eq!(log.configuration_at(LogIndex(13))?, &expanded);
        assert_eq!(
            log.configuration_at(LogIndex(9)),
            Err(LogError::Compacted(LogIndex(9)))
        );
        log.truncate_from(LogIndex(12))?;
        assert_eq!(log.effective_configuration(), &boundary);
        Ok(())
    }
}
