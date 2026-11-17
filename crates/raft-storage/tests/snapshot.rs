use std::collections::BTreeMap;
use std::fs;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};

use raft_storage::{
    Fault, FileStorage, MemoryStorage, SnapshotChunk, Storage, sha256_hex, snapshot_meta,
    verify_snapshot,
};
use raft_types::{
    Configuration, EffectId, HardState, LogEntry, LogIndex, LogPayload, NodeId, PersistBatch,
    RecoveredState, SnapshotMeta, StateMachineSnapshot, StorageError, Term,
};

type TestResult = Result<(), Box<dyn std::error::Error>>;

struct TempDir(PathBuf);

impl TempDir {
    fn new() -> Self {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        Self(std::env::temp_dir().join(format!(
            "raft-snapshot-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        )))
    }

    fn path(&self, name: &str) -> PathBuf {
        self.0.join(name)
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn configuration() -> Result<Configuration, raft_types::EmptyNodeId> {
    Ok(Configuration {
        index: LogIndex(0),
        voters: [(NodeId::try_from("n1".to_owned())?, "n1:7000".into())].into(),
    })
}

fn file_storage(dir: &TempDir) -> Result<FileStorage, raft_types::EmptyNodeId> {
    Ok(FileStorage::open(
        &dir.0,
        "c1",
        NodeId::try_from("n1".to_owned())?,
        configuration()?,
    ))
}

fn noops(from: u64, to: u64, term: u64) -> Vec<LogEntry> {
    (from..=to)
        .map(|index| LogEntry {
            index: LogIndex(index),
            term: Term(term),
            payload: LogPayload::Noop,
        })
        .collect()
}

fn batch(effect: u64, truncate_from: Option<u64>, entries: Vec<LogEntry>) -> PersistBatch {
    PersistBatch {
        effect_id: EffectId(effect),
        hard_state: None,
        truncate_from: truncate_from.map(LogIndex),
        entries,
    }
}

fn vote(effect: u64, term: u64) -> Result<PersistBatch, raft_types::EmptyNodeId> {
    Ok(PersistBatch {
        hard_state: Some(HardState {
            current_term: Term(term),
            voted_for: Some(NodeId::try_from("n1".to_owned())?),
        }),
        ..batch(effect, None, Vec::new())
    })
}

fn snapshot(index: u64, term: u64) -> Result<(SnapshotMeta, Vec<u8>), Box<dyn std::error::Error>> {
    let state = StateMachineSnapshot {
        last_applied: LogIndex(index),
        values: BTreeMap::from([("k".to_owned(), format!("v{index}"))]),
        dedup: Vec::new(),
    };
    let bytes = serde_json::to_vec(&state)?;
    Ok((
        snapshot_meta(LogIndex(index), Term(term), configuration()?, &bytes),
        bytes,
    ))
}

fn indexes(state: &RecoveredState) -> Vec<(u64, u64)> {
    state
        .log
        .iter()
        .map(|entry| (entry.index.0, entry.term.0))
        .collect()
}

fn boundary(state: &RecoveredState) -> Option<(u64, u64)> {
    state.snapshot.as_ref().map(|snapshot| {
        (
            snapshot.meta.last_included_index.0,
            snapshot.meta.last_included_term.0,
        )
    })
}

/// Entries 1..=5 at term 1 and a durable vote in term 2.
fn seed(storage: &mut impl Storage) -> TestResult {
    storage.recover()?;
    storage.persist(&vote(1, 2)?)?;
    storage.persist(&batch(2, None, noops(1, 5, 1)))?;
    Ok(())
}

fn compaction_keeps_matching_suffix(storage: &mut impl Storage) -> TestResult {
    seed(storage)?;
    let (meta, bytes) = snapshot(3, 1)?;
    let receipt = storage.publish_snapshot(&meta, &bytes)?;
    assert_eq!(
        (receipt.snapshot_id.as_str(), receipt.durable_log_end),
        ("3-1", LogIndex(5))
    );

    let recovered = storage.recover()?;
    assert_eq!(boundary(&recovered), Some((3, 1)));
    assert_eq!(indexes(&recovered), [(4, 1), (5, 1)]);
    assert_eq!(recovered.hard_state.current_term, Term(2));
    let state_machine = recovered.snapshot.ok_or("snapshot")?.state_machine;
    assert_eq!(
        state_machine.values.get("k").map(String::as_str),
        Some("v3")
    );

    assert!(matches!(
        storage.persist(&batch(3, Some(3), noops(3, 3, 2))),
        Err(StorageError::InvalidBatch(_))
    ));
    storage.persist(&batch(4, Some(5), noops(5, 6, 2)))?;
    assert_eq!(indexes(&storage.recover()?), [(4, 1), (5, 2), (6, 2)]);
    Ok(())
}

fn mismatched_boundary_discards_suffix(storage: &mut impl Storage) -> TestResult {
    seed(storage)?;
    let (meta, bytes) = snapshot(4, 2)?;
    assert_eq!(
        storage.publish_snapshot(&meta, &bytes)?.durable_log_end,
        LogIndex(4)
    );
    storage.persist(&batch(3, None, noops(5, 5, 2)))?;
    let recovered = storage.recover()?;
    assert_eq!(boundary(&recovered), Some((4, 2)));
    assert_eq!(indexes(&recovered), [(5, 2)]);
    Ok(())
}

fn snapshot_past_log_end_moves_boundary(storage: &mut impl Storage) -> TestResult {
    seed(storage)?;
    let (meta, bytes) = snapshot(10, 2)?;
    storage.publish_snapshot(&meta, &bytes)?;
    assert!(storage.persist(&batch(3, None, noops(6, 6, 2))).is_err());
    storage.persist(&batch(4, None, noops(11, 11, 2)))?;
    assert_eq!(indexes(&storage.recover()?), [(11, 2)]);
    Ok(())
}

fn stale_snapshot_is_rejected(storage: &mut impl Storage) -> TestResult {
    seed(storage)?;
    let (meta, bytes) = snapshot(4, 1)?;
    storage.publish_snapshot(&meta, &bytes)?;
    for (index, term) in [(4, 1), (2, 1)] {
        let (stale, stale_bytes) = snapshot(index, term)?;
        assert!(matches!(
            storage.publish_snapshot(&stale, &stale_bytes),
            Err(StorageError::InvalidBatch(_))
        ));
    }
    let recovered = storage.recover()?;
    assert_eq!(boundary(&recovered), Some((4, 1)));
    assert_eq!(indexes(&recovered), [(5, 1)]);
    Ok(())
}

fn max_boundary_is_rejected_without_poisoning_storage(storage: &mut impl Storage) -> TestResult {
    seed(storage)?;
    let (current_meta, current_bytes) = snapshot(3, 1)?;
    storage.publish_snapshot(&current_meta, &current_bytes)?;
    let before = storage.recover()?;

    let (max_meta, max_bytes) = snapshot(u64::MAX, 1)?;
    assert!(matches!(
        storage.publish_snapshot(&max_meta, &max_bytes),
        Err(StorageError::InvalidBatch(_))
    ));

    let after = storage.recover()?;
    assert_eq!(boundary(&after), boundary(&before));
    assert_eq!(indexes(&after), indexes(&before));
    assert_eq!(after.hard_state, before.hard_state);
    assert_eq!(after.snapshot, before.snapshot);
    storage.persist(&batch(3, None, noops(6, 6, 1)))?;
    assert_eq!(indexes(&storage.recover()?), [(4, 1), (5, 1), (6, 1)]);
    Ok(())
}

fn max_predecessor_boundary_remains_valid(storage: &mut impl Storage) -> TestResult {
    storage.recover()?;
    let (meta, bytes) = snapshot(u64::MAX - 1, 1)?;
    assert_eq!(
        storage.publish_snapshot(&meta, &bytes)?.durable_log_end,
        LogIndex(u64::MAX - 1)
    );
    storage.persist(&batch(
        u64::MAX,
        None,
        vec![LogEntry {
            index: LogIndex(u64::MAX),
            term: Term(1),
            payload: LogPayload::Noop,
        }],
    ))?;
    let recovered = storage.recover()?;
    assert_eq!(boundary(&recovered), Some((u64::MAX - 1, 1)));
    assert_eq!(indexes(&recovered), [(u64::MAX, 1)]);
    Ok(())
}

fn max_index_allows_control_batches_and_truncation(storage: &mut impl Storage) -> TestResult {
    storage.recover()?;
    let (meta, bytes) = snapshot(u64::MAX - 1, 1)?;
    storage.publish_snapshot(&meta, &bytes)?;
    storage.persist(&batch(
        1,
        None,
        vec![LogEntry {
            index: LogIndex(u64::MAX),
            term: Term(1),
            payload: LogPayload::Noop,
        }],
    ))?;

    let receipt = storage.persist(&vote(2, 2)?)?;
    assert_eq!(receipt.durable_log_end, LogIndex(u64::MAX));
    assert!(matches!(
        storage.persist(&PersistBatch {
            hard_state: Some(HardState {
                current_term: Term(2),
                voted_for: Some(NodeId::try_from("n2".to_owned())?),
            }),
            ..batch(3, None, Vec::new())
        }),
        Err(StorageError::InvalidBatch(_))
    ));
    storage.persist(&batch(4, None, Vec::new()))?;
    assert!(matches!(
        storage.persist(&batch(
            5,
            None,
            vec![LogEntry {
                index: LogIndex(u64::MAX),
                term: Term(2),
                payload: LogPayload::Noop,
            }]
        )),
        Err(StorageError::InvalidBatch(_))
    ));

    storage.persist(&batch(
        6,
        Some(u64::MAX),
        vec![LogEntry {
            index: LogIndex(u64::MAX),
            term: Term(2),
            payload: LogPayload::Noop,
        }],
    ))?;
    let replaced = storage.recover()?;
    assert_eq!(indexes(&replaced), [(u64::MAX, 2)]);
    assert_eq!(replaced.hard_state.current_term, Term(2));
    assert_eq!(
        replaced.hard_state.voted_for,
        Some(NodeId::try_from("n1".to_owned())?)
    );

    let receipt = storage.persist(&batch(7, Some(u64::MAX), Vec::new()))?;
    assert_eq!(receipt.durable_log_end, LogIndex(u64::MAX - 1));
    let deleted = storage.recover()?;
    assert_eq!(indexes(&deleted), []);
    assert_eq!(deleted.hard_state.current_term, Term(2));
    Ok(())
}

fn later_snapshot_supersedes_earlier(storage: &mut impl Storage) -> TestResult {
    seed(storage)?;
    for index in [2, 4] {
        let (meta, bytes) = snapshot(index, 1)?;
        storage.publish_snapshot(&meta, &bytes)?;
    }
    let recovered = storage.recover()?;
    assert_eq!(boundary(&recovered), Some((4, 1)));
    assert_eq!(indexes(&recovered), [(5, 1)]);
    assert!(
        storage
            .read_snapshot(&SnapshotChunk {
                id: "2-1".into(),
                offset: 0,
                max_bytes: 8,
            })
            .is_err()
    );
    Ok(())
}

fn chunks_reassemble_published_bytes(storage: &mut impl Storage) -> TestResult {
    seed(storage)?;
    let (meta, bytes) = snapshot(3, 1)?;
    storage.publish_snapshot(&meta, &bytes)?;
    let mut received = Vec::new();
    loop {
        let chunk = storage.read_snapshot(&SnapshotChunk {
            id: meta.snapshot_id.clone(),
            offset: received.len() as u64,
            max_bytes: 7,
        })?;
        assert!(chunk.len() <= 7);
        if chunk.is_empty() {
            break;
        }
        received.extend(chunk);
    }
    assert_eq!(received, bytes);
    for (id, offset) in [("9-9", 0), ("3-1", bytes.len() as u64 + 1)] {
        assert!(
            storage
                .read_snapshot(&SnapshotChunk {
                    id: id.into(),
                    offset,
                    max_bytes: 7,
                })
                .is_err()
        );
    }
    Ok(())
}

macro_rules! both_backends {
    ($($scenario:ident),+ $(,)?) => {
        mod memory {
            use super::*;
            $(#[test]
            fn $scenario() -> TestResult {
                super::$scenario(&mut MemoryStorage::new(configuration()?))
            })+
        }
        mod file {
            use super::*;
            $(#[test]
            fn $scenario() -> TestResult {
                let dir = TempDir::new();
                super::$scenario(&mut file_storage(&dir)?)
            })+
        }
    };
}

both_backends!(
    compaction_keeps_matching_suffix,
    mismatched_boundary_discards_suffix,
    snapshot_past_log_end_moves_boundary,
    stale_snapshot_is_rejected,
    max_boundary_is_rejected_without_poisoning_storage,
    max_predecessor_boundary_remains_valid,
    max_index_allows_control_batches_and_truncation,
    later_snapshot_supersedes_earlier,
    chunks_reassemble_published_bytes,
);

#[test]
fn file_rejects_max_boundary_before_publication_mutates_files() -> TestResult {
    let dir = TempDir::new();
    let mut storage = file_storage(&dir)?;
    seed(&mut storage)?;
    let (current_meta, current_bytes) = snapshot(3, 1)?;
    storage.publish_snapshot(&current_meta, &current_bytes)?;
    let paths = [
        dir.path("wal.log"),
        dir.path("snapshots/current.json"),
        dir.path("snapshots/3-1.snap"),
    ];
    let before = paths.iter().map(fs::read).collect::<Result<Vec<_>, _>>()?;

    let (max_meta, max_bytes) = snapshot(u64::MAX, 1)?;
    assert!(matches!(
        storage.publish_snapshot(&max_meta, &max_bytes),
        Err(StorageError::InvalidBatch(_))
    ));
    let after = paths.iter().map(fs::read).collect::<Result<Vec<_>, _>>()?;
    assert_eq!(after, before);
    storage.persist(&batch(3, None, noops(6, 6, 1)))?;
    assert_eq!(indexes(&storage.recover()?), [(4, 1), (5, 1), (6, 1)]);
    Ok(())
}

#[test]
fn file_recovery_reports_max_boundary_snapshot_as_corruption() -> TestResult {
    let dir = TempDir::new();
    file_storage(&dir)?.recover()?;
    let (meta, bytes) = snapshot(u64::MAX, 1)?;
    fs::write(
        dir.path("snapshots/current.json"),
        serde_json::to_vec(&meta)?,
    )?;
    fs::write(
        dir.path(&format!("snapshots/{}.snap", meta.snapshot_id)),
        bytes,
    )?;
    assert!(matches!(
        file_storage(&dir)?.recover(),
        Err(StorageError::Corruption(_))
    ));
    Ok(())
}

#[test]
fn sha256_matches_known_vector() {
    assert_eq!(
        sha256_hex(b"abc"),
        "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"
    );
}

#[test]
fn verify_rejects_bad_metadata_or_payload() -> TestResult {
    let (meta, bytes) = snapshot(3, 1)?;
    assert_eq!(verify_snapshot(&meta, &bytes)?.last_applied, LogIndex(3));
    let (other_boundary, _) = snapshot(4, 1)?;
    let cases = [
        SnapshotMeta {
            byte_len: meta.byte_len + 1,
            ..meta.clone()
        },
        SnapshotMeta {
            sha256: sha256_hex(b"other"),
            ..meta.clone()
        },
        SnapshotMeta {
            snapshot_id: "../escape".into(),
            ..meta.clone()
        },
        SnapshotMeta {
            format_version: 2,
            ..meta.clone()
        },
        SnapshotMeta {
            last_included_index: other_boundary.last_included_index,
            ..meta.clone()
        },
    ];
    for bad in cases {
        assert!(matches!(
            verify_snapshot(&bad, &bytes),
            Err(StorageError::InvalidBatch(_))
        ));
    }
    let mut storage = MemoryStorage::new(configuration()?);
    seed(&mut storage)?;
    let mut flipped = bytes.clone();
    *flipped.last_mut().ok_or("empty")? ^= 1;
    assert!(storage.publish_snapshot(&meta, &flipped).is_err());
    assert_eq!(boundary(&storage.recover()?), None);
    Ok(())
}

#[test]
fn memory_crash_between_publication_and_rewrite_ignores_old_prefix() -> TestResult {
    let mut storage = MemoryStorage::new(configuration()?);
    seed(&mut storage)?;
    let (meta, bytes) = snapshot(3, 1)?;
    storage.fail_next(Fault::Sync);
    assert!(storage.publish_snapshot(&meta, &bytes).is_err());
    assert!(storage.persist(&batch(3, None, noops(6, 6, 1))).is_err());
    storage.crash();
    let recovered = storage.recover()?;
    assert_eq!(boundary(&recovered), Some((3, 1)));
    assert_eq!(indexes(&recovered), [(4, 1), (5, 1)]);
    assert_eq!(recovered.hard_state.current_term, Term(2));
    Ok(())
}

#[test]
fn memory_failed_publication_keeps_old_state() -> TestResult {
    let mut storage = MemoryStorage::new(configuration()?);
    seed(&mut storage)?;
    let (meta, bytes) = snapshot(3, 1)?;
    storage.fail_next(Fault::Write);
    assert!(storage.publish_snapshot(&meta, &bytes).is_err());
    storage.crash();
    let recovered = storage.recover()?;
    assert_eq!(boundary(&recovered), None);
    assert_eq!(recovered.log.len(), 5);
    Ok(())
}

#[test]
fn file_crash_between_publication_and_rewrite_ignores_old_prefix() -> TestResult {
    let dir = TempDir::new();
    let mut storage = file_storage(&dir)?;
    seed(&mut storage)?;
    let old_wal = fs::read(dir.path("wal.log"))?;
    let (meta, bytes) = snapshot(3, 1)?;
    storage.publish_snapshot(&meta, &bytes)?;
    drop(storage);
    fs::write(dir.path("wal.log"), &old_wal)?;

    let recovered = file_storage(&dir)?.recover()?;
    assert_eq!(boundary(&recovered), Some((3, 1)));
    assert_eq!(indexes(&recovered), [(4, 1), (5, 1)]);
    assert_eq!(recovered.hard_state.current_term, Term(2));
    Ok(())
}

#[test]
fn file_crash_before_manifest_keeps_old_state_and_cleans_up() -> TestResult {
    let dir = TempDir::new();
    let mut storage = file_storage(&dir)?;
    seed(&mut storage)?;
    drop(storage);
    let (_, bytes) = snapshot(3, 1)?;
    fs::write(dir.path("snapshots/3-1.snap"), &bytes)?;
    fs::write(dir.path("snapshots/current.json.tmp"), b"{")?;
    fs::write(dir.path("wal.log.tmp"), b"partial")?;

    let recovered = file_storage(&dir)?.recover()?;
    assert_eq!(boundary(&recovered), None);
    assert_eq!(recovered.log.len(), 5);
    let mut left: Vec<_> = fs::read_dir(dir.path("snapshots"))?
        .map(|entry| entry.map(|entry| entry.file_name()))
        .collect::<Result<_, _>>()?;
    left.extend(
        fs::read_dir(&dir.0)?
            .map(|entry| entry.map(|entry| entry.file_name()))
            .collect::<Result<Vec<_>, _>>()?,
    );
    left.sort();
    assert_eq!(left, ["meta.json", "snapshots", "wal.log"]);
    Ok(())
}

#[test]
fn file_damaged_or_missing_snapshot_fails_closed() -> TestResult {
    let dir = TempDir::new();
    let mut storage = file_storage(&dir)?;
    seed(&mut storage)?;
    let (meta, bytes) = snapshot(3, 1)?;
    storage.publish_snapshot(&meta, &bytes)?;
    drop(storage);

    let mut damaged = bytes.clone();
    *damaged.first_mut().ok_or("empty")? ^= 1;
    fs::write(dir.path("snapshots/3-1.snap"), &damaged)?;
    assert!(matches!(
        file_storage(&dir)?.recover(),
        Err(StorageError::Corruption(_))
    ));

    fs::remove_file(dir.path("snapshots/3-1.snap"))?;
    assert!(matches!(
        file_storage(&dir)?.recover(),
        Err(StorageError::Corruption(_))
    ));
    Ok(())
}
