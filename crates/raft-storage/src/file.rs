//! Filesystem backend: `meta.json` identity file plus one append-only WAL.
use std::fs::{self, File, OpenOptions};
use std::io::{self, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};

use raft_types::{
    Configuration, NodeId, PersistBatch, RecoveredState, StorageError, StorageReceipt,
};
use serde::{Deserialize, Serialize};

use crate::Storage;
use crate::wal::{WalState, decode_records, encode_record};

pub const META_FORMAT_VERSION: u32 = 1;
const META_FILE: &str = "meta.json";
const META_TEMP_FILE: &str = "meta.json.tmp";
const WAL_FILE: &str = "wal.log";

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Meta {
    format_version: u32,
    cluster_id: String,
    node_id: NodeId,
}

/// Every acknowledged batch was fsynced before its receipt. Opening does no I/O;
/// `recover` bootstraps or validates the directory and must succeed before `persist`.
#[derive(Debug)]
pub struct FileStorage {
    dir: PathBuf,
    meta: Meta,
    initial_configuration: Configuration,
    wal: Option<File>,
    state: WalState,
}

impl FileStorage {
    #[must_use]
    pub fn open(
        dir: impl Into<PathBuf>,
        cluster_id: impl Into<String>,
        node_id: NodeId,
        initial_configuration: Configuration,
    ) -> Self {
        Self {
            dir: dir.into(),
            meta: Meta {
                format_version: META_FORMAT_VERSION,
                cluster_id: cluster_id.into(),
                node_id,
            },
            initial_configuration,
            wal: None,
            state: WalState::default(),
        }
    }

    fn check_identity(&self) -> Result<(), StorageError> {
        let meta_path = self.dir.join(META_FILE);
        let wal_path = self.dir.join(WAL_FILE);
        match fs::read(&meta_path) {
            Ok(bytes) => {
                let found: Meta = serde_json::from_slice(&bytes).map_err(|error| {
                    StorageError::Corruption(format!("{}: {error}", meta_path.display()))
                })?;
                if found.format_version != META_FORMAT_VERSION {
                    return Err(StorageError::Corruption(format!(
                        "unsupported meta.json format version {}",
                        found.format_version
                    )));
                }
                if found.cluster_id != self.meta.cluster_id || found.node_id != self.meta.node_id {
                    return Err(StorageError::Corruption(format!(
                        "data directory belongs to cluster {:?} node {:?}, not cluster {:?} node {:?}",
                        found.cluster_id,
                        found.node_id.as_ref(),
                        self.meta.cluster_id,
                        self.meta.node_id.as_ref()
                    )));
                }
                Ok(())
            }
            Err(error) if error.kind() == io::ErrorKind::NotFound => {
                if wal_path.try_exists().map_err(io_error("check WAL"))? {
                    return Err(StorageError::Corruption(
                        "WAL exists without meta.json".into(),
                    ));
                }
                self.bootstrap()
            }
            Err(error) => Err(io_error("read meta.json")(error)),
        }
    }

    fn bootstrap(&self) -> Result<(), StorageError> {
        let bytes = serde_json::to_vec(&self.meta)
            .map_err(|error| StorageError::Io(format!("encode meta.json: {error}")))?;
        let temp = self.dir.join(META_TEMP_FILE);
        let mut file = File::create(&temp).map_err(io_error("create meta.json"))?;
        file.write_all(&bytes)
            .map_err(io_error("write meta.json"))?;
        file.sync_all().map_err(io_error("sync meta.json"))?;
        fs::rename(&temp, self.dir.join(META_FILE)).map_err(io_error("publish meta.json"))?;
        sync_dir(&self.dir)
    }
}

impl Storage for FileStorage {
    fn recover(&mut self) -> Result<RecoveredState, StorageError> {
        self.wal = None;
        fs::create_dir_all(&self.dir).map_err(io_error("create data directory"))?;
        self.check_identity()?;

        let wal_path = self.dir.join(WAL_FILE);
        let created = !wal_path.try_exists().map_err(io_error("check WAL"))?;
        let mut wal = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(&wal_path)
            .map_err(io_error("open WAL"))?;
        if created {
            sync_dir(&self.dir)?;
        }
        let mut bytes = Vec::new();
        wal.read_to_end(&mut bytes).map_err(io_error("read WAL"))?;
        let decoded = decode_records(&bytes)?;
        let state = WalState::replay(&decoded.batches)?;
        if decoded.valid_len < bytes.len() {
            let valid_len = u64::try_from(decoded.valid_len)
                .map_err(|_| StorageError::Corruption("WAL length exceeds u64".into()))?;
            wal.set_len(valid_len)
                .map_err(io_error("truncate torn WAL record"))?;
            wal.sync_all().map_err(io_error("sync truncated WAL"))?;
        }
        wal.seek(SeekFrom::End(0)).map_err(io_error("seek WAL"))?;

        self.wal = Some(wal);
        self.state = state.clone();
        Ok(RecoveredState {
            hard_state: state.hard_state,
            snapshot: None,
            log: state.log,
            initial_configuration: self.initial_configuration.clone(),
        })
    }

    fn persist(&mut self, batch: &PersistBatch) -> Result<StorageReceipt, StorageError> {
        let Some(wal) = self.wal.as_mut() else {
            return Err(StorageError::Io(
                "storage must be recovered before writing".into(),
            ));
        };
        self.state.check(batch)?;
        let record = encode_record(batch)?;
        // A failed write or sync leaves the file state unknown; only recover() may resume.
        let written = wal
            .write_all(&record)
            .map_err(io_error("write WAL record"))
            .and_then(|()| wal.sync_data().map_err(io_error("sync WAL record")));
        if let Err(error) = written {
            self.wal = None;
            return Err(error);
        }
        self.state.push(batch);
        Ok(StorageReceipt {
            effect_id: batch.effect_id,
            durable_log_end: self.state.last_index(),
        })
    }
}

fn io_error(context: &'static str) -> impl Fn(io::Error) -> StorageError {
    move |error| StorageError::Io(format!("{context}: {error}"))
}

fn sync_dir(dir: &Path) -> Result<(), StorageError> {
    // shortcut: Windows cannot fsync a directory handle, so the sync is skipped there; deployments run on Linux.
    if !cfg!(unix) {
        return Ok(());
    }
    File::open(dir)
        .and_then(|dir| dir.sync_all())
        .map_err(io_error("sync data directory"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use raft_types::{EffectId, HardState, LogEntry, LogIndex, LogPayload, Term};
    use std::collections::BTreeMap;
    use std::sync::atomic::{AtomicU64, Ordering};

    type TestResult = Result<(), Box<dyn std::error::Error>>;

    struct TempDir(PathBuf);

    impl TempDir {
        fn new() -> Self {
            static NEXT: AtomicU64 = AtomicU64::new(0);
            let name = format!(
                "raft-storage-{}-{}",
                std::process::id(),
                NEXT.fetch_add(1, Ordering::Relaxed)
            );
            Self(std::env::temp_dir().join(name))
        }

        fn wal(&self) -> PathBuf {
            self.0.join(WAL_FILE)
        }
    }

    impl Drop for TempDir {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }

    fn node(id: &str) -> Result<NodeId, raft_types::EmptyNodeId> {
        NodeId::try_from(id.to_owned())
    }

    fn open_as(
        dir: &TempDir,
        cluster: &str,
        id: &str,
    ) -> Result<FileStorage, raft_types::EmptyNodeId> {
        Ok(FileStorage::open(
            &dir.0,
            cluster,
            node(id)?,
            Configuration {
                index: LogIndex(0),
                voters: BTreeMap::new(),
            },
        ))
    }

    fn open(dir: &TempDir) -> Result<FileStorage, raft_types::EmptyNodeId> {
        open_as(dir, "c1", "n1")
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

    fn vote(effect: u64, term: u64, id: &str) -> Result<PersistBatch, raft_types::EmptyNodeId> {
        Ok(PersistBatch {
            hard_state: Some(HardState {
                current_term: Term(term),
                voted_for: Some(node(id)?),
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
    fn bootstrap_writes_meta_and_empty_wal() -> TestResult {
        let dir = TempDir::new();
        let recovered = open(&dir)?.recover()?;
        assert_eq!(recovered.hard_state, HardState::default());
        assert_eq!(recovered.log, []);
        let meta: Meta = serde_json::from_slice(&fs::read(dir.0.join(META_FILE))?)?;
        assert_eq!(meta, open(&dir)?.meta);
        assert_eq!(fs::read(dir.wal())?, b"");
        assert!(!dir.0.join(META_TEMP_FILE).exists());
        Ok(())
    }

    #[test]
    fn persist_requires_recover() -> TestResult {
        let dir = TempDir::new();
        assert!(matches!(
            open(&dir)?.persist(&batch(1, None, vec![noop(1, 1)])),
            Err(StorageError::Io(_))
        ));
        Ok(())
    }

    #[test]
    fn acknowledged_batches_survive_restart_with_receipts() -> TestResult {
        let dir = TempDir::new();
        let mut storage = open(&dir)?;
        storage.recover()?;
        let receipts = [
            storage.persist(&vote(1, 1, "n1")?)?,
            storage.persist(&batch(2, None, vec![noop(1, 1), noop(2, 1), noop(3, 1)]))?,
            storage.persist(&batch(3, Some(2), vec![noop(2, 2)]))?,
            storage.persist(&batch(4, None, Vec::new()))?,
        ];
        assert_eq!(
            receipts.map(|receipt| (receipt.effect_id.0, receipt.durable_log_end.0)),
            [(1, 0), (2, 3), (3, 2), (4, 2)]
        );
        drop(storage);

        let mut restarted = open(&dir)?;
        let recovered = restarted.recover()?;
        assert_eq!(indexes(&recovered), [(1, 1), (2, 2)]);
        assert_eq!(
            recovered.hard_state,
            vote(1, 1, "n1")?.hard_state.unwrap_or_default()
        );
        restarted.persist(&batch(5, None, vec![noop(3, 2)]))?;
        assert_eq!(indexes(&open(&dir)?.recover()?), [(1, 1), (2, 2), (3, 2)]);
        Ok(())
    }

    #[test]
    fn restart_after_vote_cannot_vote_again_in_same_term() -> TestResult {
        let dir = TempDir::new();
        let mut storage = open(&dir)?;
        storage.recover()?;
        storage.persist(&vote(1, 2, "n2")?)?;
        drop(storage);

        let mut restarted = open(&dir)?;
        restarted.recover()?;
        let before = fs::read(dir.wal())?;
        assert!(matches!(
            restarted.persist(&vote(2, 2, "n3")?),
            Err(StorageError::InvalidBatch(_))
        ));
        assert_eq!(fs::read(dir.wal())?, before);
        restarted.persist(&vote(3, 3, "n3")?)?;
        Ok(())
    }

    #[test]
    fn crash_before_write_leaves_no_record() -> TestResult {
        let dir = TempDir::new();
        let mut storage = open(&dir)?;
        storage.recover()?;
        storage.persist(&batch(1, None, vec![noop(1, 1)]))?;
        // The second batch was produced but the process died before persist ran.
        drop(storage);
        assert_eq!(indexes(&open(&dir)?.recover()?), [(1, 1)]);
        Ok(())
    }

    #[test]
    fn written_but_unacknowledged_record_is_recovered_as_suffix() -> TestResult {
        let dir = TempDir::new();
        open(&dir)?.recover()?;
        // Bytes reached the file but no receipt was delivered before the crash.
        let record = encode_record(&batch(1, None, vec![noop(1, 1)]))?;
        fs::write(dir.wal(), &record)?;
        assert_eq!(indexes(&open(&dir)?.recover()?), [(1, 1)]);
        Ok(())
    }

    #[test]
    fn torn_final_record_is_truncated_then_appended_after() -> TestResult {
        let dir = TempDir::new();
        let mut storage = open(&dir)?;
        storage.recover()?;
        storage.persist(&batch(1, None, vec![noop(1, 1)]))?;
        let valid = fs::read(dir.wal())?;
        drop(storage);

        let torn = encode_record(&batch(2, None, vec![noop(2, 1)]))?;
        for cut in [3, 8, torn.len() - 1] {
            let mut bytes = valid.clone();
            bytes.extend_from_slice(torn.get(..cut).ok_or("cut")?);
            fs::write(dir.wal(), &bytes)?;
            let mut restarted = open(&dir)?;
            assert_eq!(indexes(&restarted.recover()?), [(1, 1)]);
            assert_eq!(fs::read(dir.wal())?, valid);
            drop(restarted);
        }

        let mut restarted = open(&dir)?;
        restarted.recover()?;
        restarted.persist(&batch(3, None, vec![noop(2, 2)]))?;
        assert_eq!(indexes(&open(&dir)?.recover()?), [(1, 1), (2, 2)]);
        Ok(())
    }

    #[test]
    fn bad_record_before_valid_data_fails_closed() -> TestResult {
        let dir = TempDir::new();
        let mut storage = open(&dir)?;
        storage.recover()?;
        storage.persist(&batch(1, None, vec![noop(1, 1)]))?;
        storage.persist(&batch(2, None, vec![noop(2, 1)]))?;
        drop(storage);

        let mut bytes = fs::read(dir.wal())?;
        *bytes.get_mut(10).ok_or("index")? ^= 1;
        fs::write(dir.wal(), &bytes)?;
        assert!(matches!(
            open(&dir)?.recover(),
            Err(StorageError::Corruption(_))
        ));
        assert_eq!(fs::read(dir.wal())?, bytes);
        Ok(())
    }

    #[test]
    fn identity_mismatch_fails_closed() -> TestResult {
        let dir = TempDir::new();
        open(&dir)?.recover()?;
        for (cluster, id) in [("c2", "n1"), ("c1", "n2")] {
            assert!(matches!(
                open_as(&dir, cluster, id)?.recover(),
                Err(StorageError::Corruption(_))
            ));
        }
        open(&dir)?.recover()?;
        Ok(())
    }

    #[test]
    fn unknown_meta_version_fails_closed() -> TestResult {
        let dir = TempDir::new();
        open(&dir)?.recover()?;
        fs::write(
            dir.0.join(META_FILE),
            br#"{"format_version":2,"cluster_id":"c1","node_id":"n1"}"#,
        )?;
        assert!(matches!(
            open(&dir)?.recover(),
            Err(StorageError::Corruption(_))
        ));
        Ok(())
    }

    #[test]
    fn wal_without_meta_fails_closed() -> TestResult {
        let dir = TempDir::new();
        open(&dir)?.recover()?;
        fs::remove_file(dir.0.join(META_FILE))?;
        assert!(matches!(
            open(&dir)?.recover(),
            Err(StorageError::Corruption(_))
        ));
        assert!(!dir.0.join(META_FILE).exists());
        Ok(())
    }
}
