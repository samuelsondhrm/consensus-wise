//! `AppendEntries` consistency, per-peer progress and commit advancement.
//!
//! Pure decisions over the logical log. Term handling, timers and the
//! durability wait before replying belong to the caller.
use std::collections::{BTreeMap, BTreeSet};

use raft_types::{
    AppendRequest, AppendResponse, Configuration, EffectId, HardState, LogEntry, LogIndex, NodeId,
    PersistBatch, RpcId, Term,
};

use crate::log::{Log, LogError};
use crate::membership::has_quorum;

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum ReplicationError {
    #[error("append entries are not contiguous after index {0:?}")]
    Malformed(LogIndex),
    /// A leader tried to replace a committed entry; safety is already lost.
    #[error("append conflicts with committed entry {0:?}")]
    CommittedConflict(LogIndex),
    #[error(transparent)]
    Log(#[from] LogError),
}

/// A log change accepted from a leader: persist it, and apply it to the
/// in-memory log in the same order.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LogWrite {
    pub truncate_from: Option<LogIndex>,
    pub entries: Vec<LogEntry>,
}

impl LogWrite {
    #[must_use]
    pub fn into_batch(self, effect_id: EffectId, hard_state: Option<HardState>) -> PersistBatch {
        PersistBatch {
            effect_id,
            hard_state,
            truncate_from: self.truncate_from,
            entries: self.entries,
        }
    }

    /// # Errors
    /// Fails when the write does not fit the log it was computed from.
    pub fn apply_to(&self, log: &mut Log) -> Result<(), LogError> {
        if let Some(from) = self.truncate_from {
            log.truncate_from(from)?;
        }
        log.append(&self.entries)
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FollowerAppend {
    /// Must not be sent before every earlier persist and `write` are durable.
    pub response: AppendResponse,
    pub write: Option<LogWrite>,
    /// Commit index to adopt when `response` is released; never below the input.
    pub commit_to: LogIndex,
}

/// Follower side of `AppendEntries`, for a request already accepted at
/// `current_term` from the current leader.
///
/// # Errors
/// `Malformed` for non-contiguous entries, `CommittedConflict` when an entry at
/// or below `commit_index` would be replaced.
pub fn follower_append(
    log: &Log,
    commit_index: LogIndex,
    current_term: Term,
    request: &AppendRequest,
) -> Result<FollowerAppend, ReplicationError> {
    let prev = request.prev_log_index;
    for (expected, entry) in (prev.0 + 1..).zip(&request.entries) {
        if entry.index.0 != expected {
            return Err(ReplicationError::Malformed(prev));
        }
    }
    let respond = |success, match_index, conflict_index, conflict_term| AppendResponse {
        term: current_term,
        success,
        match_index,
        conflict_index,
        conflict_term,
        read_context: request.read_context,
    };
    let reject = |conflict_index, conflict_term| FollowerAppend {
        response: respond(false, LogIndex(0), Some(conflict_index), conflict_term),
        write: None,
        commit_to: commit_index,
    };

    // Below the boundary the prefix is committed, so it matches any leader.
    if prev >= log.boundary() {
        match log.term_at(prev) {
            Ok(term) if term == request.prev_log_term => {}
            Ok(term) => {
                return Ok(reject(log.first_index_of_term(prev, term), Some(term)));
            }
            Err(_) => return Ok(reject(LogIndex(log.last_index().0 + 1), None)),
        }
    }

    let skip = usize::try_from(log.boundary().0.saturating_sub(prev.0)).unwrap_or(usize::MAX);
    let fresh = request.entries.get(skip..).unwrap_or_default();
    let write = if let Some(conflict) = log.first_conflict(fresh) {
        if conflict <= commit_index {
            return Err(ReplicationError::CommittedConflict(conflict));
        }
        Some(LogWrite {
            truncate_from: Some(conflict),
            entries: fresh
                .iter()
                .filter(|entry| entry.index >= conflict)
                .cloned()
                .collect(),
        })
    } else {
        let new: Vec<_> = fresh
            .iter()
            .filter(|entry| entry.index > log.last_index())
            .cloned()
            .collect();
        (!new.is_empty()).then_some(LogWrite {
            truncate_from: None,
            entries: new,
        })
    };

    let match_index = LogIndex(prev.0 + request.entries.len() as u64);
    Ok(FollowerAppend {
        response: respond(true, match_index, None, None),
        write,
        commit_to: commit_index.max(request.leader_commit.min(match_index)),
    })
}

/// Entries to send to a peer whose next index is `next_index`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AppendBatch {
    pub prev_log_index: LogIndex,
    pub prev_log_term: Term,
    pub entries: Vec<LogEntry>,
}

/// Caps entries at `max_bytes` of estimated `serde_json` size, but always
/// includes one entry when any is available.
///
/// # Errors
/// `Compacted` when the peer needs a snapshot instead.
pub fn next_batch(
    log: &Log,
    next_index: LogIndex,
    max_bytes: usize,
) -> Result<AppendBatch, LogError> {
    let prev_log_index = LogIndex(next_index.0.saturating_sub(1));
    let prev_log_term = log.term_at(prev_log_index)?;
    let mut total = 0usize;
    let mut entries = Vec::new();
    for entry in log.entries_from(next_index)? {
        let size = serde_json::to_vec(entry).map_or(usize::MAX, |bytes| bytes.len());
        if !entries.is_empty() && total.saturating_add(size) > max_bytes {
            break;
        }
        total = total.saturating_add(size);
        entries.push(entry.clone());
    }
    Ok(AppendBatch {
        prev_log_index,
        prev_log_term,
        entries,
    })
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Sent {
    term: Term,
    prev_log_index: LogIndex,
    last_index: LogIndex,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AppendOutcome {
    /// Unknown, already handled or other-term RPC; nothing changed.
    Stale,
    /// The follower holds the request prefix; `advanced` when `match_index` grew.
    Matched { advanced: bool },
    /// Log mismatch; `next_index` moved back, send again.
    Rejected,
}

/// Leader's view of one voter or learner.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Progress {
    pub next_index: LogIndex,
    pub match_index: LogIndex,
    in_flight: BTreeMap<RpcId, Sent>,
}

impl Progress {
    #[must_use]
    pub fn new(leader_last_index: LogIndex) -> Self {
        Self {
            next_index: LogIndex(leader_last_index.0 + 1),
            match_index: LogIndex(0),
            in_flight: BTreeMap::new(),
        }
    }

    pub fn record_sent(&mut self, rpc_id: RpcId, request: &AppendRequest) {
        self.in_flight.insert(
            rpc_id,
            Sent {
                term: request.term,
                prev_log_index: request.prev_log_index,
                last_index: LogIndex(request.prev_log_index.0 + request.entries.len() as u64),
            },
        );
    }

    #[must_use]
    pub fn in_flight(&self) -> usize {
        self.in_flight.len()
    }

    /// Transport failure: forget the RPC; progress is unchanged.
    pub fn record_failed(&mut self, rpc_id: RpcId) {
        self.in_flight.remove(&rpc_id);
    }

    /// Handles a reply whose term is not higher than `current_term` (the
    /// caller steps down first otherwise). Each RPC is counted at most once.
    pub fn record_response(
        &mut self,
        rpc_id: RpcId,
        response: &AppendResponse,
        current_term: Term,
        log: &Log,
    ) -> AppendOutcome {
        let Some(sent) = self.in_flight.remove(&rpc_id) else {
            return AppendOutcome::Stale;
        };
        if sent.term != current_term || response.term != current_term {
            return AppendOutcome::Stale;
        }
        if response.success {
            let matched = response.match_index.min(sent.last_index);
            let advanced = matched > self.match_index;
            self.match_index = self.match_index.max(matched);
            self.next_index = self.next_index.max(LogIndex(self.match_index.0 + 1));
            return AppendOutcome::Matched { advanced };
        }
        let hint = match (response.conflict_term, response.conflict_index) {
            (Some(term), Some(index)) => log
                .last_index_of_term(term)
                .map_or(index, |last| LogIndex(last.0 + 1)),
            (None, Some(index)) => index,
            _ => sent.prev_log_index,
        };
        // The rejected prev cannot be the match point; match_index already is one.
        let next = hint.min(sent.prev_log_index).min(self.next_index);
        self.next_index = next.max(LogIndex(self.match_index.0 + 1));
        AppendOutcome::Rejected
    }
}

/// Highest index replicated on a quorum of `configuration` and from
/// `current_term`, or `commit_index` when nothing new commits. `matches` must
/// include the leader only at its durable log end.
#[must_use]
pub fn advance_commit(
    log: &Log,
    configuration: &Configuration,
    current_term: Term,
    commit_index: LogIndex,
    matches: &BTreeMap<NodeId, LogIndex>,
) -> LogIndex {
    let mut candidates: Vec<LogIndex> = matches
        .values()
        .copied()
        .filter(|index| *index > commit_index)
        .collect();
    candidates.sort_unstable_by(|a, b| b.cmp(a));
    candidates.dedup();
    for candidate in candidates {
        match log.term_at(candidate) {
            Ok(term) if term == current_term => {}
            Ok(term) if term < current_term => break,
            _ => continue,
        }
        let acknowledged: BTreeSet<NodeId> = matches
            .iter()
            .filter(|(_, matched)| **matched >= candidate)
            .map(|(node, _)| node.clone())
            .collect();
        if has_quorum(configuration, &acknowledged) {
            return candidate;
        }
    }
    commit_index
}

#[cfg(test)]
mod tests {
    use super::*;
    use raft_storage::{MemoryStorage, Storage};
    use raft_types::{
        ClientCommand, LogPayload, Operation, ReadContext, RecoveredSnapshot, RecoveredState,
        RequestKey, SnapshotMeta, StateMachineSnapshot,
    };

    type TestResult = Result<(), Box<dyn std::error::Error>>;

    fn node(id: &str) -> Result<NodeId, raft_types::EmptyNodeId> {
        NodeId::try_from(id.to_owned())
    }

    fn config(nodes: &[&str]) -> Result<Configuration, raft_types::EmptyNodeId> {
        let mut voters = BTreeMap::new();
        for id in nodes {
            voters.insert(node(id)?, format!("{id}:7000"));
        }
        Ok(Configuration {
            index: LogIndex(0),
            voters,
        })
    }

    fn noop(index: u64, term: u64) -> LogEntry {
        LogEntry {
            index: LogIndex(index),
            term: Term(term),
            payload: LogPayload::Noop,
        }
    }

    fn entries(terms: &[(u64, u64)]) -> Vec<LogEntry> {
        terms
            .iter()
            .map(|&(index, term)| noop(index, term))
            .collect()
    }

    fn recovered(log: Vec<LogEntry>) -> Result<RecoveredState, raft_types::EmptyNodeId> {
        Ok(RecoveredState {
            hard_state: HardState::default(),
            snapshot: None,
            log,
            initial_configuration: config(&["n1", "n2", "n3", "n4"])?,
        })
    }

    fn log_of(terms: &[(u64, u64)]) -> Result<Log, Box<dyn std::error::Error>> {
        Ok(Log::new(&recovered(entries(terms))?)?)
    }

    /// Snapshot through index 10 at term 3, then `terms`.
    fn compacted(terms: &[(u64, u64)]) -> Result<Log, Box<dyn std::error::Error>> {
        let mut state = recovered(entries(terms))?;
        state.snapshot = Some(RecoveredSnapshot {
            meta: SnapshotMeta {
                format_version: 1,
                snapshot_id: "s10".into(),
                last_included_index: LogIndex(10),
                last_included_term: Term(3),
                committed_configuration: config(&["n1", "n2", "n3", "n4"])?,
                byte_len: 0,
                sha256: String::new(),
            },
            state_machine: StateMachineSnapshot {
                last_applied: LogIndex(10),
                ..StateMachineSnapshot::default()
            },
        });
        Ok(Log::new(&state)?)
    }

    fn request(
        prev: (u64, u64),
        sent: &[(u64, u64)],
        leader_commit: u64,
    ) -> Result<AppendRequest, raft_types::EmptyNodeId> {
        Ok(AppendRequest {
            term: Term(5),
            leader_id: node("n1")?,
            prev_log_index: LogIndex(prev.0),
            prev_log_term: Term(prev.1),
            entries: entries(sent),
            leader_commit: LogIndex(leader_commit),
            read_context: Some(ReadContext(7)),
        })
    }

    fn indexes(log: &Log) -> Vec<(u64, u64)> {
        log.entries()
            .iter()
            .map(|entry| (entry.index.0, entry.term.0))
            .collect()
    }

    #[test]
    fn heartbeat_on_matching_log_needs_no_write() -> TestResult {
        let log = log_of(&[(1, 1), (2, 1)])?;
        let decision = follower_append(&log, LogIndex(0), Term(5), &request((2, 1), &[], 9)?)?;
        assert_eq!(decision.write, None);
        assert!(decision.response.success);
        assert_eq!(decision.response.match_index, LogIndex(2));
        assert_eq!(decision.response.read_context, Some(ReadContext(7)));
        assert_eq!(decision.response.term, Term(5));
        assert_eq!(decision.commit_to, LogIndex(2));
        Ok(())
    }

    #[test]
    fn new_entries_are_appended_and_commit_is_capped_by_match() -> TestResult {
        let mut log = log_of(&[(1, 1)])?;
        let decision = follower_append(
            &log,
            LogIndex(0),
            Term(5),
            &request((1, 1), &[(2, 4), (3, 5)], 2)?,
        )?;
        let write = decision.write.ok_or("write")?;
        assert_eq!(write.truncate_from, None);
        assert_eq!(decision.response.match_index, LogIndex(3));
        assert_eq!(decision.commit_to, LogIndex(2));
        write.apply_to(&mut log)?;
        assert_eq!(indexes(&log), [(1, 1), (2, 4), (3, 5)]);
        Ok(())
    }

    #[test]
    fn missing_prev_rejects_with_next_index_hint() -> TestResult {
        let log = log_of(&[(1, 1)])?;
        let decision = follower_append(&log, LogIndex(1), Term(5), &request((4, 2), &[], 4)?)?;
        assert!(!decision.response.success);
        assert_eq!(decision.response.conflict_index, Some(LogIndex(2)));
        assert_eq!(decision.response.conflict_term, None);
        assert_eq!((decision.write, decision.commit_to), (None, LogIndex(1)));
        Ok(())
    }

    #[test]
    fn mismatched_prev_term_reports_first_index_of_that_term() -> TestResult {
        let log = log_of(&[(1, 1), (2, 2), (3, 2), (4, 2)])?;
        let decision = follower_append(&log, LogIndex(0), Term(5), &request((4, 3), &[], 4)?)?;
        assert!(!decision.response.success);
        assert_eq!(decision.response.conflict_term, Some(Term(2)));
        assert_eq!(decision.response.conflict_index, Some(LogIndex(2)));
        Ok(())
    }

    #[test]
    fn conflicting_uncommitted_suffix_is_replaced() -> TestResult {
        let mut log = log_of(&[(1, 1), (2, 1), (3, 1)])?;
        let decision =
            follower_append(&log, LogIndex(1), Term(5), &request((1, 1), &[(2, 2)], 0)?)?;
        let write = decision.write.ok_or("write")?;
        assert_eq!(write.truncate_from, Some(LogIndex(2)));
        assert_eq!(decision.response.match_index, LogIndex(2));
        write.apply_to(&mut log)?;
        assert_eq!(indexes(&log), [(1, 1), (2, 2)]);
        Ok(())
    }

    #[test]
    fn stale_request_keeps_longer_suffix_and_acks_only_its_prefix() -> TestResult {
        let log = log_of(&[(1, 1), (2, 1), (3, 1)])?;
        let decision =
            follower_append(&log, LogIndex(0), Term(5), &request((0, 0), &[(1, 1)], 3)?)?;
        assert_eq!(decision.write, None);
        assert_eq!(decision.response.match_index, LogIndex(1));
        assert_eq!(decision.commit_to, LogIndex(1));
        Ok(())
    }

    #[test]
    fn replacing_a_committed_entry_is_fatal() -> TestResult {
        let log = log_of(&[(1, 1), (2, 1)])?;
        assert_eq!(
            follower_append(&log, LogIndex(2), Term(5), &request((1, 1), &[(2, 2)], 2)?),
            Err(ReplicationError::CommittedConflict(LogIndex(2)))
        );
        Ok(())
    }

    #[test]
    fn non_contiguous_entries_are_malformed() -> TestResult {
        let log = log_of(&[])?;
        assert_eq!(
            follower_append(&log, LogIndex(0), Term(5), &request((0, 0), &[(2, 1)], 0)?),
            Err(ReplicationError::Malformed(LogIndex(0)))
        );
        Ok(())
    }

    #[test]
    fn entries_below_snapshot_boundary_are_skipped() -> TestResult {
        let log = compacted(&[])?;
        let decision = follower_append(
            &log,
            LogIndex(10),
            Term(5),
            &request((8, 2), &[(9, 3), (10, 3), (11, 4)], 11)?,
        )?;
        let write = decision.write.ok_or("write")?;
        assert_eq!(
            (write.truncate_from, write.entries),
            (None, entries(&[(11, 4)]))
        );
        assert_eq!(decision.response.match_index, LogIndex(11));

        let old = follower_append(&log, LogIndex(10), Term(5), &request((5, 1), &[(6, 1)], 6)?)?;
        assert!(old.response.success);
        assert_eq!((old.write, old.response.match_index), (None, LogIndex(6)));
        assert_eq!(old.commit_to, LogIndex(10));
        Ok(())
    }

    #[test]
    fn follower_write_is_accepted_by_storage() -> TestResult {
        let mut storage = MemoryStorage::new(config(&["n1"])?);
        storage.recover()?;
        let first = follower_append(
            &log_of(&[])?,
            LogIndex(0),
            Term(5),
            &request((0, 0), &[(1, 1), (2, 1)], 0)?,
        )?;
        storage.persist(&first.write.ok_or("write")?.into_batch(EffectId(1), None))?;
        let mut log = log_of(&[(1, 1), (2, 1)])?;
        let second = follower_append(
            &log,
            LogIndex(0),
            Term(5),
            &request((1, 1), &[(2, 5), (3, 5)], 0)?,
        )?;
        let write = second.write.ok_or("write")?;
        let receipt = storage.persist(&write.clone().into_batch(EffectId(2), None))?;
        write.apply_to(&mut log)?;
        assert_eq!(receipt.durable_log_end, log.last_index());
        assert_eq!(indexes(&log), [(1, 1), (2, 5), (3, 5)]);
        Ok(())
    }

    #[test]
    fn batch_is_capped_but_never_empty() -> TestResult {
        let big = LogEntry {
            index: LogIndex(1),
            term: Term(1),
            payload: LogPayload::Client {
                key: RequestKey {
                    client_id: "c".into(),
                    request_id: "1".into(),
                },
                command: ClientCommand::Single(Operation::Set {
                    key: "k".into(),
                    value: "v".repeat(100),
                }),
            },
        };
        let mut log = log_of(&[])?;
        log.append(&[big, noop(2, 1), noop(3, 1)])?;
        let one = next_batch(&log, LogIndex(1), 10)?;
        assert_eq!(
            (one.prev_log_index, one.prev_log_term),
            (LogIndex(0), Term(0))
        );
        assert_eq!(one.entries.len(), 1);
        assert_eq!(next_batch(&log, LogIndex(2), 1 << 20)?.entries.len(), 2);
        let empty = next_batch(&log, LogIndex(4), 10)?;
        assert_eq!(
            (empty.prev_log_index, empty.entries.len()),
            (LogIndex(3), 0)
        );
        assert_eq!(
            next_batch(&compacted(&[(11, 4)])?, LogIndex(10), 10),
            Err(LogError::Compacted(LogIndex(9)))
        );
        assert_eq!(
            next_batch(&compacted(&[(11, 4)])?, LogIndex(11), 10)?.prev_log_term,
            Term(3)
        );
        Ok(())
    }

    fn sent(
        progress: &mut Progress,
        rpc: u64,
        prev: u64,
        count: u64,
    ) -> Result<(), raft_types::EmptyNodeId> {
        let terms: Vec<_> = (prev + 1..=prev + count).map(|index| (index, 5)).collect();
        progress.record_sent(RpcId(rpc), &request((prev, 5), &terms, 0)?);
        Ok(())
    }

    fn ok(match_index: u64) -> AppendResponse {
        AppendResponse {
            term: Term(5),
            success: true,
            match_index: LogIndex(match_index),
            conflict_index: None,
            conflict_term: None,
            read_context: None,
        }
    }

    fn rejected(conflict_index: u64, conflict_term: Option<u64>) -> AppendResponse {
        AppendResponse {
            success: false,
            match_index: LogIndex(0),
            conflict_index: Some(LogIndex(conflict_index)),
            conflict_term: conflict_term.map(Term),
            ..ok(0)
        }
    }

    #[test]
    fn progress_counts_each_rpc_once_and_never_regresses() -> TestResult {
        let log = log_of(&[(1, 5), (2, 5), (3, 5), (4, 5)])?;
        let mut progress = Progress::new(LogIndex(0));
        sent(&mut progress, 1, 0, 2)?;
        sent(&mut progress, 2, 0, 4)?;
        assert_eq!(
            progress.record_response(RpcId(2), &ok(4), Term(5), &log),
            AppendOutcome::Matched { advanced: true }
        );
        assert_eq!(
            progress.record_response(RpcId(2), &ok(4), Term(5), &log),
            AppendOutcome::Stale
        );
        assert_eq!(
            progress.record_response(RpcId(1), &ok(2), Term(5), &log),
            AppendOutcome::Matched { advanced: false }
        );
        assert_eq!(
            (progress.match_index, progress.next_index),
            (LogIndex(4), LogIndex(5))
        );
        assert_eq!(progress.in_flight(), 0);

        sent(&mut progress, 3, 4, 0)?;
        assert_eq!(
            progress.record_response(RpcId(3), &ok(4), Term(6), &log),
            AppendOutcome::Stale
        );
        sent(&mut progress, 4, 4, 0)?;
        progress.record_failed(RpcId(4));
        assert_eq!(
            progress.record_response(RpcId(4), &ok(4), Term(5), &log),
            AppendOutcome::Stale
        );
        Ok(())
    }

    #[test]
    fn success_cannot_ack_beyond_what_was_sent() -> TestResult {
        let log = log_of(&[(1, 5), (2, 5)])?;
        let mut progress = Progress::new(LogIndex(2));
        sent(&mut progress, 1, 0, 1)?;
        progress.record_response(RpcId(1), &ok(2), Term(5), &log);
        assert_eq!(progress.match_index, LogIndex(1));
        Ok(())
    }

    #[test]
    fn rejection_hints_move_next_index_back_but_not_below_match() -> TestResult {
        let log = log_of(&[(1, 1), (2, 2), (3, 2), (4, 4), (5, 5)])?;
        let mut progress = Progress::new(LogIndex(5));

        sent(&mut progress, 1, 5, 0)?;
        assert_eq!(
            progress.record_response(RpcId(1), &rejected(3, None), Term(5), &log),
            AppendOutcome::Rejected
        );
        assert_eq!(progress.next_index, LogIndex(3));

        sent(&mut progress, 2, 2, 0)?;
        progress.record_response(RpcId(2), &rejected(2, Some(3)), Term(5), &log);
        assert_eq!(progress.next_index, LogIndex(2));

        let mut progress = Progress::new(LogIndex(5));
        sent(&mut progress, 3, 4, 0)?;
        progress.record_response(RpcId(3), &rejected(2, Some(2)), Term(5), &log);
        assert_eq!(progress.next_index, LogIndex(4));

        progress.match_index = LogIndex(3);
        sent(&mut progress, 4, 3, 0)?;
        progress.record_response(RpcId(4), &rejected(1, None), Term(5), &log);
        assert_eq!(progress.next_index, LogIndex(4));
        Ok(())
    }

    fn matches(
        pairs: &[(&str, u64)],
    ) -> Result<BTreeMap<NodeId, LogIndex>, raft_types::EmptyNodeId> {
        pairs
            .iter()
            .map(|&(id, index)| Ok((node(id)?, LogIndex(index))))
            .collect()
    }

    #[test]
    fn commit_needs_three_of_four_voters() -> TestResult {
        let log = log_of(&[(1, 5), (2, 5), (3, 5)])?;
        let voters = config(&["n1", "n2", "n3", "n4"])?;
        let advance = |pairs| -> Result<LogIndex, raft_types::EmptyNodeId> {
            Ok(advance_commit(
                &log,
                &voters,
                Term(5),
                LogIndex(0),
                &matches(pairs)?,
            ))
        };
        assert_eq!(advance(&[("n1", 3), ("n2", 3)])?, LogIndex(0));
        assert_eq!(advance(&[("n1", 3), ("n2", 3), ("n3", 1)])?, LogIndex(1));
        assert_eq!(
            advance(&[("n1", 3), ("n2", 2), ("n3", 3), ("n4", 0)])?,
            LogIndex(2)
        );
        assert_eq!(advance(&[("n1", 3), ("n2", 3), ("n5", 3)])?, LogIndex(0));
        Ok(())
    }

    #[test]
    fn earlier_term_entries_commit_only_through_a_current_term_entry() -> TestResult {
        let log = log_of(&[(1, 2), (2, 3), (3, 5)])?;
        let voters = config(&["n1", "n2", "n3"])?;
        let all_at = |index| matches(&[("n1", 3), ("n2", index), ("n3", index)]);
        assert_eq!(
            advance_commit(&log, &voters, Term(5), LogIndex(0), &all_at(2)?),
            LogIndex(0)
        );
        assert_eq!(
            advance_commit(&log, &voters, Term(5), LogIndex(0), &all_at(3)?),
            LogIndex(3)
        );
        assert_eq!(
            advance_commit(&log, &voters, Term(5), LogIndex(3), &all_at(3)?),
            LogIndex(3)
        );
        Ok(())
    }
}
