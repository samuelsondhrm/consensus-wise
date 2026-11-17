//! WAL record codec and replay. One record holds exactly one `PersistBatch`.
//!
//! Record layout, integers big-endian:
//! `payload_len: u32 | crc32: u32 | version: u8 | payload: [u8; payload_len]`.
//! The CRC-32 (IEEE) covers the version byte and the payload; the payload is
//! the JSON encoding of the batch.
use raft_types::{EffectId, HardState, LogEntry, LogIndex, PersistBatch, StorageError, Term};

pub const WAL_FORMAT_VERSION: u8 = 1;

/// # Errors
/// Fails when the batch cannot be serialized or exceeds the u32 length field.
pub fn encode_record(batch: &PersistBatch) -> Result<Vec<u8>, StorageError> {
    let payload =
        serde_json::to_vec(batch).map_err(|error| StorageError::InvalidBatch(error.to_string()))?;
    let len = u32::try_from(payload.len())
        .map_err(|_| StorageError::InvalidBatch("record exceeds u32 length".into()))?;
    let mut body = Vec::with_capacity(payload.len() + 1);
    body.push(WAL_FORMAT_VERSION);
    body.extend_from_slice(&payload);
    let mut record = Vec::with_capacity(body.len() + 8);
    record.extend_from_slice(&len.to_be_bytes());
    record.extend_from_slice(&crc32(&body).to_be_bytes());
    record.extend_from_slice(&body);
    Ok(record)
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DecodedWal {
    pub batches: Vec<PersistBatch>,
    /// Length of the valid prefix. Bytes after it are one torn final record
    /// and must be truncated before appending again.
    pub valid_len: usize,
}

/// Only the final record may be torn (short, or bad checksum ending at EOF),
/// because every acknowledged record was synced before the next was written.
///
/// # Errors
/// `Corruption` for a bad record followed by more bytes, an unknown version,
/// or a payload that is not a batch.
pub fn decode_records(bytes: &[u8]) -> Result<DecodedWal, StorageError> {
    let mut batches = Vec::new();
    let mut offset = 0;
    while let Some(rest) = bytes.get(offset..).filter(|rest| !rest.is_empty()) {
        let Some((crc, body)) = split_record(rest) else {
            break;
        };
        let end = offset + 8 + body.len();
        if crc32(body) != crc {
            if end == bytes.len() {
                break;
            }
            return Err(StorageError::Corruption(format!(
                "WAL checksum mismatch at byte {offset} before later data"
            )));
        }
        match body.split_first() {
            Some((&WAL_FORMAT_VERSION, payload)) => {
                batches.push(serde_json::from_slice(payload).map_err(|error| {
                    StorageError::Corruption(format!("WAL record at byte {offset}: {error}"))
                })?);
            }
            _ => {
                return Err(StorageError::Corruption(format!(
                    "unsupported WAL record version at byte {offset}"
                )));
            }
        }
        offset = end;
    }
    Ok(DecodedWal {
        batches,
        valid_len: offset,
    })
}

/// Returns `(crc, version + payload)`, or `None` when the record is short.
fn split_record(rest: &[u8]) -> Option<(u32, &[u8])> {
    let len = usize::try_from(read_u32(rest, 0)?).ok()?;
    let crc = read_u32(rest, 4)?;
    let body = rest.get(8..len.checked_add(9)?)?;
    Some((crc, body))
}

fn read_u32(bytes: &[u8], at: usize) -> Option<u32> {
    Some(u32::from_be_bytes(bytes.get(at..at + 4)?.try_into().ok()?))
}

fn crc32(bytes: &[u8]) -> u32 {
    let mut crc = u32::MAX;
    for &byte in bytes {
        crc ^= u32::from(byte);
        for _ in 0..8 {
            crc = (crc >> 1) ^ (0xEDB8_8320 & (crc & 1).wrapping_neg());
        }
    }
    !crc
}

/// Durable hard state and log, rebuilt by replaying batches in WAL order.
/// `log` holds the entries after `base`; `base` is 0 until a compaction.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct WalState {
    pub hard_state: HardState,
    pub base: LogIndex,
    pub log: Vec<LogEntry>,
}

impl WalState {
    /// A compacted WAL starts with a record truncating from `base + 1`, which
    /// sets the base; every other record must continue the log.
    ///
    /// # Errors
    /// `Corruption` when the durable records break term, vote or log continuity.
    pub fn replay(batches: &[PersistBatch]) -> Result<Self, StorageError> {
        let mut state = Self::default();
        if let Some(from) = batches.first().and_then(|batch| batch.truncate_from) {
            state.base = LogIndex(from.0.saturating_sub(1));
        }
        for batch in batches {
            state
                .check(batch)
                .map_err(|error| StorageError::Corruption(error.to_string()))?;
            state.push(batch);
        }
        Ok(state)
    }

    #[must_use]
    pub fn last_index(&self) -> LogIndex {
        self.log.last().map_or(self.base, |entry| entry.index)
    }

    #[must_use]
    pub fn term_at(&self, index: LogIndex) -> Option<Term> {
        self.log
            .iter()
            .find(|entry| entry.index == index)
            .map(|entry| entry.term)
    }

    /// Moves the base to a snapshot boundary. Entries after it are kept only
    /// when the local entry at the boundary has the snapshot's term (or the
    /// base is already there); otherwise the whole suffix is discarded.
    ///
    /// # Errors
    /// `InvalidBatch` when `index` is below the current base.
    pub fn compact(&mut self, index: LogIndex, term: Term) -> Result<(), StorageError> {
        if index < self.base {
            return Err(invalid(&format!(
                "snapshot boundary {} is below WAL base {}",
                index.0, self.base.0
            )));
        }
        if index == self.base || self.term_at(index) == Some(term) {
            self.log.retain(|entry| entry.index > index);
        } else {
            self.log.clear();
        }
        self.base = index;
        Ok(())
    }

    /// The single record of a rewritten WAL: latest hard state plus the
    /// retained suffix, starting at `base + 1`.
    ///
    /// # Errors
    /// Fails when the record cannot be encoded.
    pub fn base_record(&self) -> Result<Vec<u8>, StorageError> {
        let truncate_from = self.base.0.checked_add(1).ok_or_else(|| {
            StorageError::Corruption("WAL base cannot be followed by a log index".into())
        })?;
        encode_record(&PersistBatch {
            effect_id: EffectId(0),
            hard_state: Some(self.hard_state.clone()),
            truncate_from: Some(LogIndex(truncate_from)),
            entries: self.log.clone(),
        })
    }

    /// Rejects batches that would make the durable state unsafe or unreadable.
    ///
    /// # Errors
    /// `InvalidBatch` for a term regression, a changed vote within a term,
    /// truncation outside the log, or non-contiguous entries.
    pub fn check(&self, batch: &PersistBatch) -> Result<(), StorageError> {
        if let Some(next) = &batch.hard_state {
            let current = &self.hard_state;
            if next.current_term < current.current_term {
                return Err(invalid("term regression"));
            }
            if next.current_term == current.current_term
                && current.voted_for.is_some()
                && next.voted_for != current.voted_for
            {
                return Err(invalid("vote changed within a term"));
            }
        }
        if batch.truncate_from.is_none() && batch.entries.is_empty() {
            return Ok(());
        }
        let last_index = self.last_index().0;
        let next_index = last_index.checked_add(1);
        let start = match batch.truncate_from {
            Some(from) if from <= self.base || next_index.is_some_and(|next| from.0 > next) => {
                return Err(invalid(&format!(
                    "truncation from {} outside log ending at {}",
                    from.0, last_index
                )));
            }
            Some(from) => from.0,
            None => next_index.ok_or_else(|| invalid("log index space is exhausted"))?,
        };
        for (offset, entry) in batch.entries.iter().enumerate() {
            let expected = u64::try_from(offset)
                .ok()
                .and_then(|offset| start.checked_add(offset))
                .ok_or_else(|| invalid("log index space is exhausted"))?;
            if entry.index.0 != expected {
                return Err(invalid(&format!(
                    "entry {} is not contiguous, expected {expected}",
                    entry.index.0
                )));
            }
        }
        Ok(())
    }

    /// Applies a batch that already passed `check`.
    pub fn push(&mut self, batch: &PersistBatch) {
        if let Some(hard_state) = &batch.hard_state {
            self.hard_state = hard_state.clone();
        }
        if let Some(from) = batch.truncate_from {
            self.log.retain(|entry| entry.index < from);
        }
        self.log.extend_from_slice(&batch.entries);
    }
}

fn invalid(reason: &str) -> StorageError {
    StorageError::InvalidBatch(reason.to_owned())
}

#[cfg(test)]
mod tests {
    use super::*;
    use raft_types::{ClientCommand, EffectId, LogPayload, NodeId, Operation, RequestKey, Term};

    type TestResult = Result<(), Box<dyn std::error::Error>>;

    const FIXTURE: &[u8] = include_bytes!("../../../tests/fixtures/wal-v1.bin");

    fn fixture_batches() -> Result<Vec<PersistBatch>, raft_types::EmptyNodeId> {
        Ok(vec![
            PersistBatch {
                effect_id: EffectId(1),
                hard_state: Some(HardState {
                    current_term: Term(2),
                    voted_for: Some(NodeId::try_from("n1".to_owned())?),
                }),
                truncate_from: None,
                entries: vec![
                    LogEntry {
                        index: LogIndex(1),
                        term: Term(2),
                        payload: LogPayload::Noop,
                    },
                    LogEntry {
                        index: LogIndex(2),
                        term: Term(2),
                        payload: LogPayload::Client {
                            key: RequestKey {
                                client_id: "c1".into(),
                                request_id: "1".into(),
                            },
                            command: ClientCommand::Single(Operation::Set {
                                key: "k".into(),
                                value: "v".into(),
                            }),
                        },
                    },
                ],
            },
            PersistBatch {
                effect_id: EffectId(2),
                hard_state: Some(HardState {
                    current_term: Term(3),
                    voted_for: None,
                }),
                truncate_from: Some(LogIndex(2)),
                entries: vec![LogEntry {
                    index: LogIndex(2),
                    term: Term(3),
                    payload: LogPayload::Noop,
                }],
            },
        ])
    }

    fn first_record_len() -> usize {
        FIXTURE
            .get(..4)
            .and_then(|len| len.try_into().ok())
            .map_or(0, |len| u32::from_be_bytes(len) as usize + 9)
    }

    #[test]
    fn crc32_matches_ieee_check_value() {
        assert_eq!(crc32(b"123456789"), 0xCBF4_3926);
    }

    #[test]
    fn fixture_bytes_round_trip() -> TestResult {
        let batches = fixture_batches()?;
        let mut encoded = Vec::new();
        for batch in &batches {
            encoded.extend(encode_record(batch)?);
        }
        assert_eq!(encoded, FIXTURE);
        assert_eq!(
            decode_records(FIXTURE)?,
            DecodedWal {
                batches,
                valid_len: FIXTURE.len()
            }
        );
        Ok(())
    }

    #[test]
    fn replay_applies_truncation_and_latest_hard_state() -> TestResult {
        let state = WalState::replay(&decode_records(FIXTURE)?.batches)?;
        assert_eq!(state.hard_state.current_term, Term(3));
        assert_eq!(state.hard_state.voted_for, None);
        assert_eq!(
            state
                .log
                .iter()
                .map(|entry| (entry.index, entry.term))
                .collect::<Vec<_>>(),
            vec![(LogIndex(1), Term(2)), (LogIndex(2), Term(3))]
        );
        Ok(())
    }

    #[test]
    fn short_final_record_is_torn() -> TestResult {
        let first = first_record_len();
        for cut in [first + 3, first + 8, FIXTURE.len() - 1] {
            let decoded = decode_records(FIXTURE.get(..cut).ok_or("cut")?)?;
            assert_eq!((decoded.batches.len(), decoded.valid_len), (1, first));
        }
        let decoded = decode_records(FIXTURE.get(..first - 1).ok_or("cut")?)?;
        assert_eq!((decoded.batches.len(), decoded.valid_len), (0, 0));
        Ok(())
    }

    #[test]
    fn bad_checksum_is_torn_only_when_final() -> TestResult {
        let mut bytes = FIXTURE.to_vec();
        *bytes.last_mut().ok_or("empty")? ^= 1;
        let decoded = decode_records(&bytes)?;
        assert_eq!(
            (decoded.batches.len(), decoded.valid_len),
            (1, first_record_len())
        );

        let mut bytes = FIXTURE.to_vec();
        *bytes.get_mut(first_record_len() - 1).ok_or("index")? ^= 1;
        assert!(matches!(
            decode_records(&bytes),
            Err(StorageError::Corruption(_))
        ));
        Ok(())
    }

    #[test]
    fn unknown_version_with_valid_checksum_is_corruption() -> TestResult {
        let mut record = encode_record(fixture_batches()?.first().ok_or("batch")?)?;
        *record.get_mut(8).ok_or("index")? = 2;
        let crc = crc32(record.get(8..).ok_or("body")?);
        record.splice(4..8, crc.to_be_bytes());
        assert!(matches!(
            decode_records(&record),
            Err(StorageError::Corruption(_))
        ));
        Ok(())
    }

    #[test]
    fn replay_rejects_records_that_break_continuity() -> TestResult {
        let mut batches = fixture_batches()?;
        batches.reverse();
        assert!(matches!(
            WalState::replay(&batches),
            Err(StorageError::Corruption(_))
        ));
        Ok(())
    }

    #[test]
    fn base_record_rejects_unrepresentable_boundary_and_accepts_max_predecessor() -> TestResult {
        let max = WalState {
            base: LogIndex(u64::MAX),
            ..WalState::default()
        };
        assert!(matches!(
            max.base_record(),
            Err(StorageError::Corruption(_))
        ));

        let predecessor = WalState {
            base: LogIndex(u64::MAX - 1),
            ..WalState::default()
        };
        let decoded = decode_records(&predecessor.base_record()?)?;
        assert_eq!(
            decoded
                .batches
                .first()
                .ok_or("base record is missing")?
                .truncate_from,
            Some(LogIndex(u64::MAX))
        );
        Ok(())
    }
}
