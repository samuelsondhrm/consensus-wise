use super::{Actor, ActorError, EventCore, log_storage_completion};
use crate::storage_worker::{SnapshotPublication, SnapshotSubmission};
use kv_state_machine::{KvStateMachine, StateMachine};
use raft_storage::{snapshot_meta, verify_snapshot};
use raft_types::{
    Configuration, Effect, EffectId, LogIndex, RaftEvent, SnapshotMeta, StorageError, Term,
};

pub(super) struct QueuedSnapshot {
    job: SnapshotJob,
    following: Vec<Effect>,
}

pub(super) enum SnapshotJob {
    Create {
        effect_id: EffectId,
        through_index: LogIndex,
        term: Term,
        configuration: Configuration,
    },
    Install {
        effect_id: EffectId,
        meta: SnapshotMeta,
        bytes: Vec<u8>,
    },
}

enum Prepared {
    Publish {
        submission: SnapshotSubmission,
        restored: Option<KvStateMachine>,
    },
    Rejected(RaftEvent),
}

impl SnapshotJob {
    fn prepare(self, kv: &KvStateMachine) -> Prepared {
        match self {
            Self::Create {
                effect_id,
                through_index,
                term,
                configuration,
            } => {
                let publication = SnapshotPublication::Create;
                let bytes = capture(kv, through_index);
                let metadata = snapshot_meta(
                    through_index,
                    term,
                    configuration,
                    bytes.as_deref().unwrap_or_default(),
                );
                match bytes {
                    Ok(bytes) => Prepared::Publish {
                        submission: SnapshotSubmission {
                            publication,
                            effect_id,
                            metadata,
                            bytes,
                        },
                        restored: None,
                    },
                    Err(error) => {
                        Prepared::Rejected(publication.complete(effect_id, metadata, Err(error)))
                    }
                }
            }
            Self::Install {
                effect_id,
                meta,
                bytes,
            } => {
                let publication = SnapshotPublication::Install;
                match restore(kv, &meta, &bytes) {
                    Ok(restored) => Prepared::Publish {
                        submission: SnapshotSubmission {
                            publication,
                            effect_id,
                            metadata: meta,
                            bytes,
                        },
                        restored: Some(restored),
                    },
                    Err(error) => {
                        Prepared::Rejected(publication.complete(effect_id, meta, Err(error)))
                    }
                }
            }
        }
    }
}

fn capture(kv: &KvStateMachine, through_index: LogIndex) -> Result<Vec<u8>, StorageError> {
    if kv.last_applied() != through_index {
        return Err(StorageError::InvalidBatch(format!(
            "snapshot boundary {} differs from last applied index {}",
            through_index.0,
            kv.last_applied().0
        )));
    }
    let snapshot = kv
        .export_snapshot()
        .map_err(|error| StorageError::Unsupported(error.feature))?;
    serde_json::to_vec(&snapshot).map_err(|error| StorageError::InvalidBatch(error.to_string()))
}

fn restore(
    kv: &KvStateMachine,
    meta: &SnapshotMeta,
    bytes: &[u8],
) -> Result<KvStateMachine, StorageError> {
    if meta.last_included_index <= kv.last_applied() {
        return Err(StorageError::InvalidBatch(format!(
            "snapshot boundary {} is not newer than last applied index {}",
            meta.last_included_index.0,
            kv.last_applied().0
        )));
    }
    let snapshot = verify_snapshot(meta, bytes)?;
    let mut candidate = KvStateMachine::default();
    candidate
        .restore_snapshot(snapshot)
        .map_err(|error| StorageError::InvalidBatch(error.to_string()))?;
    Ok(candidate)
}

impl<C: EventCore> Actor<C> {
    pub(super) fn queue_snapshot(
        &mut self,
        job: SnapshotJob,
        following: Vec<Effect>,
    ) -> Result<(), ActorError> {
        if self.snapshot.is_some() {
            return Err(ActorError::OverlappingSnapshot);
        }
        self.snapshot = Some(QueuedSnapshot { job, following });
        Ok(())
    }

    pub(super) async fn run_snapshot(&mut self) -> Result<(), ActorError> {
        // Process earlier persist receipts and any work they authorize before
        // changing the durable snapshot boundary.
        self.flush_storage()?;
        if self.storage.pending() > 0 {
            let completion = self.storage.next_completion().await?;
            return self.on_storage_completion(completion);
        }

        let Some(QueuedSnapshot { job, mut following }) = self.snapshot.take() else {
            return Ok(());
        };
        let event = match job.prepare(&self.kv) {
            Prepared::Rejected(event) => event,
            Prepared::Publish {
                submission,
                restored,
            } => {
                let id = submission.effect_id;
                let publication = submission.publication;
                self.storage
                    .try_publish_snapshot(submission)
                    .map_err(|error| match error {
                        tokio::sync::mpsc::error::TrySendError::Closed(_) => {
                            ActorError::WorkerDisconnected
                        }
                        tokio::sync::mpsc::error::TrySendError::Full(_) => {
                            ActorError::Capacity("snapshot publication")
                        }
                    })?;
                let event = self
                    .storage
                    .next_completion()
                    .await?
                    .ok_or(ActorError::WorkerDisconnected)?;
                let (kind, effect_id, success) = match &event {
                    RaftEvent::SnapshotPrepared {
                        effect_id, result, ..
                    } => (SnapshotPublication::Create, *effect_id, result.is_ok()),
                    RaftEvent::SnapshotInstalled {
                        effect_id, result, ..
                    } => (SnapshotPublication::Install, *effect_id, result.is_ok()),
                    _ => return Err(ActorError::SnapshotCompletion),
                };
                if id != effect_id || publication != kind {
                    return Err(ActorError::SnapshotCompletion);
                }
                if success && let Some(restored) = restored {
                    self.kv = restored;
                }
                event
            }
        };
        if let Some(error) = log_storage_completion(&self.logger(), &event, false) {
            let error = error.clone();
            self.notify_fatal_storage(event);
            return Err(error.into());
        }
        following.extend(self.core.step(event).into_iter().rev());
        self.dispatch(following)
    }
}
