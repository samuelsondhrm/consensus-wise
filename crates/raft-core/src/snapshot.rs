//! Snapshot creation, leader-side chunked transfer and follower installation.
//!
//! Transfer: the leader reads one chunk through the storage worker
//! (`ReadSnapshotChunk` -> `SnapshotChunkRead`) and sends it. The follower
//! stages chunks in order and answers with the next offset it expects, so a
//! lost request or reply resumes where the follower stopped. The last chunk
//! becomes `InstallSnapshot`; its reply waits for `SnapshotInstalled`.
use std::collections::BTreeMap;

use raft_types::{
    Effect, EffectId, InstallSnapshotRequest, InstallSnapshotResponse, LogIndex, LogPayload,
    NodeId, RequestKey, Role, RpcId, RpcRequest, RpcResponse, SnapshotMeta, SnapshotReceipt,
    StateMachineSnapshot, StorageError, TransportError,
};

use crate::state::{RpcKind, SnapshotJob, Staging, Transfer};
use crate::{Decisions, RaftCore, base64, snapshot_completion};

fn fatal(error: &StorageError) -> bool {
    matches!(error, StorageError::Io(_) | StorageError::Corruption(_))
}

impl RaftCore {
    /// After an apply acknowledgement: snapshot once enough applied entries
    /// sit above the boundary and nothing else is being applied or published.
    pub(crate) fn maybe_snapshot(&mut self) -> Decisions {
        let through_index = self.state.last_applied;
        let since = through_index.0.saturating_sub(self.state.log.boundary().0);
        if since == 0
            || since < self.config.snapshot_trigger_entries
            || self.state.snapshot_job.is_some()
            || !self.state.apply_batches.is_empty()
        {
            return Ok(vec![]);
        }
        let term = self
            .state
            .log
            .term_at(through_index)
            .map_err(|e| e.to_string())?;
        let configuration = self
            .state
            .log
            .configuration_at(through_index)
            .map_err(|e| e.to_string())?
            .clone();
        let effect_id = EffectId(self.id()?);
        self.state.snapshot_job = Some(SnapshotJob::Create {
            effect_id,
            through_index,
            term,
        });
        Ok(vec![Effect::CreateSnapshot {
            effect_id,
            through_index,
            term,
            configuration,
        }])
    }

    pub(crate) fn snapshot_prepared(
        &mut self,
        effect_id: EffectId,
        metadata: SnapshotMeta,
        result: Result<SnapshotReceipt, StorageError>,
    ) -> Decisions {
        let (through_index, term) = match self.state.snapshot_job.take() {
            Some(SnapshotJob::Create {
                effect_id: id,
                through_index,
                term,
            }) if id == effect_id => (through_index, term),
            other => {
                self.state.snapshot_job = other;
                return snapshot_completion(result);
            }
        };
        let receipt = match result {
            Ok(receipt) => receipt,
            // Nothing was published; the next apply tries again.
            Err(error) => return snapshot_completion(Err(error)),
        };
        if metadata.last_included_index != through_index
            || metadata.last_included_term != term
            || receipt.snapshot_id != metadata.snapshot_id
        {
            return Err("snapshot completion does not match the requested boundary".into());
        }
        // Retries of compacted requests still need their payload for conflict checks.
        for entry in self.state.log.entries() {
            if entry.index > through_index {
                break;
            }
            if let LogPayload::Client { key, .. } | LogPayload::ConfigChange { key, .. } =
                &entry.payload
            {
                self.state
                    .snapshot_requests
                    .insert(key.clone(), entry.payload.clone());
            }
        }
        self.compact(metadata);
        // Peers below the new boundary switch to snapshot transfer on their next send.
        Ok(vec![])
    }

    fn compact(&mut self, meta: SnapshotMeta) {
        self.state.log.compact_to(
            meta.last_included_index,
            meta.last_included_term,
            meta.committed_configuration.clone(),
        );
        self.state.snapshot_meta = Some(meta);
    }

    /// Leader: start or continue the transfer to a peer whose next entry is compacted.
    pub(crate) fn send_snapshot(&mut self, peer: &NodeId) -> Decisions {
        let meta = self
            .state
            .snapshot_meta
            .clone()
            .ok_or("compacted log without snapshot metadata")?;
        if self.state.transfers.get(peer).is_some_and(|t| t.busy) {
            return Ok(vec![]);
        }
        let effect_id = EffectId(self.id()?);
        let transfer = self
            .state
            .transfers
            .entry(peer.clone())
            .or_insert_with(|| Transfer {
                meta: meta.clone(),
                offset: 0,
                busy: false,
            });
        if transfer.meta != meta {
            *transfer = Transfer {
                meta,
                offset: 0,
                busy: false,
            };
        }
        transfer.busy = true;
        let effect = Effect::ReadSnapshotChunk {
            effect_id,
            snapshot_id: transfer.meta.snapshot_id.clone(),
            offset: transfer.offset,
        };
        self.state.chunk_reads.insert(effect_id, peer.clone());
        Ok(vec![effect])
    }

    pub(crate) fn chunk_read(
        &mut self,
        effect_id: EffectId,
        result: Result<Vec<u8>, StorageError>,
    ) -> Decisions {
        let Some(peer) = self.state.chunk_reads.remove(&effect_id) else {
            return Ok(vec![]);
        };
        let bytes = match result {
            Ok(bytes) => bytes,
            Err(error) if fatal(&error) => return Err(error.to_string()),
            // Superseded snapshot or a full queue: restart on the next heartbeat.
            Err(_) => {
                self.state.transfers.remove(&peer);
                return Ok(vec![]);
            }
        };
        let Some(transfer) = self.state.transfers.get(&peer) else {
            return Ok(vec![]);
        };
        if self.state.role != Role::Leader {
            return Ok(vec![]);
        }
        let byte_len = transfer.meta.byte_len;
        let end = transfer
            .offset
            .checked_add(bytes.len() as u64)
            .filter(|end| *end <= byte_len && (*end == byte_len || !bytes.is_empty()));
        let Some(end) = end else {
            self.state.transfers.remove(&peer);
            return Ok(vec![]);
        };
        let message = RpcRequest::Snapshot(Box::new(InstallSnapshotRequest {
            term: self.state.hard.current_term,
            leader_id: self.config.node_id.clone(),
            meta: transfer.meta.clone(),
            offset: transfer.offset,
            data_base64: base64::encode(&bytes),
            done: end == byte_len,
        }));
        Ok(vec![self.send(peer, RpcKind::Snapshot, message)?])
    }

    /// Leader: a snapshot RPC of the current term completed.
    pub(crate) fn snapshot_completed(
        &mut self,
        peer: &NodeId,
        result: &Result<RpcResponse, TransportError>,
    ) -> Decisions {
        let term = self.state.hard.current_term;
        let Some(transfer) = self.state.transfers.get_mut(peer) else {
            return Ok(vec![]);
        };
        transfer.busy = false;
        let Ok(RpcResponse::Snapshot(response)) = result else {
            // Lost request or reply: the next heartbeat resends from `offset`.
            return Ok(vec![]);
        };
        if response.term != term {
            return Ok(vec![]);
        }
        if !response.installed {
            transfer.offset = response.next_offset.min(transfer.meta.byte_len);
            return self.send_snapshot(peer);
        }
        let index = transfer.meta.last_included_index;
        self.state.transfers.remove(peer);
        if let Some(progress) = self.state.progress.get_mut(peer) {
            progress.match_index = progress.match_index.max(index);
            progress.next_index = progress.next_index.max(LogIndex(index.0 + 1));
        }
        let mut effects = self.leader_commit()?;
        effects.extend(self.replicate(peer, false)?);
        Ok(effects)
    }

    /// Follower: an `InstallSnapshot` chunk from the current leader.
    pub(crate) fn snapshot_chunk(
        &mut self,
        rpc_id: RpcId,
        req: InstallSnapshotRequest,
        changed: bool,
    ) -> Decisions {
        let term = self.state.hard.current_term;
        let commit = self.state.commit_index;
        let meta = req.meta;
        let reply = |accepted, next_offset, installed| {
            RpcResponse::Snapshot(InstallSnapshotResponse {
                term,
                accepted,
                next_offset,
                installed,
            })
        };
        // The committed log already covers it.
        if meta.last_included_index <= commit {
            self.state.staging = None;
            return self.reply(rpc_id, reply(true, meta.byte_len, true), changed, commit);
        }
        if meta.last_included_term.0 == 0 || meta.last_included_term > req.term {
            return self.reply(rpc_id, reply(false, 0, false), changed, commit);
        }
        if req.offset == 0 {
            self.state.staging = Some(Staging {
                meta: meta.clone(),
                bytes: Vec::new(),
            });
        }
        let staged = match &self.state.staging {
            Some(staging) if staging.meta == meta => staging.bytes.len() as u64,
            _ => return self.reply(rpc_id, reply(false, 0, false), changed, commit),
        };
        if req.offset != staged {
            return self.reply(rpc_id, reply(false, staged, false), changed, commit);
        }
        let Some(chunk) = base64::decode(&req.data_base64) else {
            return self.reply(rpc_id, reply(false, staged, false), changed, commit);
        };
        let end = staged
            .checked_add(chunk.len() as u64)
            .filter(|end| *end <= meta.byte_len && (!req.done || *end == meta.byte_len));
        let Some(end) = end else {
            self.state.staging = None;
            return self.reply(rpc_id, reply(false, 0, false), changed, commit);
        };
        // Install only from a quiet core so no WAL write or apply races the
        // storage swap; the leader resends this last chunk.
        if req.done
            && (changed
                || !self.state.pending.is_empty()
                || !self.state.apply_batches.is_empty()
                || self.state.snapshot_job.is_some())
        {
            return self.reply(rpc_id, reply(false, staged, false), changed, commit);
        }
        if let Some(staging) = &mut self.state.staging {
            staging.bytes.extend_from_slice(&chunk);
        }
        if !req.done {
            return self.reply(rpc_id, reply(true, end, false), changed, commit);
        }
        let bytes = self
            .state
            .staging
            .take()
            .map(|staging| staging.bytes)
            .unwrap_or_default();
        let requests: BTreeMap<RequestKey, LogPayload> =
            match serde_json::from_slice::<StateMachineSnapshot>(&bytes) {
                Ok(state) if state.last_applied == meta.last_included_index => state
                    .dedup
                    .into_iter()
                    .map(|record| (record.key, record.payload))
                    .collect(),
                _ => return self.reply(rpc_id, reply(false, 0, false), changed, commit),
            };
        let effect_id = EffectId(self.id()?);
        self.state.snapshot_job = Some(SnapshotJob::Install {
            effect_id,
            rpc_id,
            meta: meta.clone(),
            requests,
        });
        Ok(vec![Effect::InstallSnapshot {
            effect_id,
            meta,
            bytes,
        }])
    }

    pub(crate) fn snapshot_installed(
        &mut self,
        effect_id: EffectId,
        metadata: &SnapshotMeta,
        result: Result<SnapshotReceipt, StorageError>,
    ) -> Decisions {
        let (rpc_id, meta, requests) = match self.state.snapshot_job.take() {
            Some(SnapshotJob::Install {
                effect_id: id,
                rpc_id,
                meta,
                requests,
            }) if id == effect_id => (rpc_id, meta, requests),
            other => {
                self.state.snapshot_job = other;
                return snapshot_completion(result);
            }
        };
        let term = self.state.hard.current_term;
        let reply = |installed: bool, next_offset| Effect::ReplyRpc {
            rpc_id,
            response: RpcResponse::Snapshot(InstallSnapshotResponse {
                term,
                accepted: installed,
                next_offset,
                installed,
            }),
        };
        let receipt = match result {
            Ok(receipt) => receipt,
            Err(error) if fatal(&error) => return Err(error.to_string()),
            // Rejected before publication; the leader restarts the transfer.
            Err(_) => return Ok(vec![reply(false, 0)]),
        };
        if *metadata != meta || receipt.snapshot_id != meta.snapshot_id {
            return Err("snapshot install completion does not match the staged snapshot".into());
        }
        if !self.state.pending.is_empty() {
            return Err("log writes overlapped a snapshot install".into());
        }
        let index = meta.last_included_index;
        let byte_len = meta.byte_len;
        self.compact(meta);
        if receipt.durable_log_end != self.state.log.last_index() {
            return Err("snapshot install receipt does not match the retained log".into());
        }
        self.state.snapshot_requests = requests;
        self.state.durable_end = receipt.durable_log_end;
        // The runtime restored the state machine at the boundary.
        self.state.commit_index = self.state.commit_index.max(index);
        self.state.last_applied = self.state.last_applied.max(index);
        self.state.apply_requested = self.state.apply_requested.max(index);
        Ok(vec![reply(true, byte_len)])
    }
}
