# Storage protocol

The storage contract covers logical log operations, durable WAL persistence, and
storage-side snapshot publication and recovery. Implementations are in
`raft-core/src/log.rs` and `raft-storage`. Memory and file backends share WAL
validation and snapshot helpers. `RaftCore::step` uses the replication helpers
for log matching, peer progress and commitment. The runtime worker calls the
synchronous snapshot publication and read APIs. Core triggers snapshots and
transfers them to lagging followers (see Snapshot transfer below).

## Logical log

`Log` stores the boundary (index 0 with term 0, or the snapshot's last included
index/term and committed configuration) plus a contiguous suffix. All public
indexes are logical; the Vec offset is private (`index - boundary - 1`).

| Call                         | Below boundary | At boundary       | Past last entry |
| ---------------------------- | -------------- | ----------------- | --------------- |
| `term_at`                    | `Compacted`    | boundary term     | `Missing`       |
| `entry`                      | `Compacted`    | `Compacted`       | `Missing`       |
| `entries_from`, `truncate_from` | `Compacted` | `Compacted`       | `Missing` beyond last+1; last+1 is empty / no-op |
| `configuration_at`           | `Compacted`    | boundary config   | `Missing`       |

`append` accepts only entries continuing at last+1 and appends all or nothing.
`first_conflict` returns the first incoming index whose local term differs; entries at
or below the boundary never conflict. Refusing to truncate committed entries is the
caller's check (core knows the commit index).

Membership mapping (with PIC1): `effective_configuration()` is the latest config entry
in the retained log, else the boundary config. `configuration_at(commit_index)` is the
committed configuration, and also what `CreateSnapshot` carries for `through_index`.
Truncating a config entry rolls the effective view back automatically, because the
view is derived from the log, not stored.

## Data directory

```
<data_dir>/
  .raft.lock       server process lock
  meta.json        written once at bootstrap, never rewritten
  wal.log          single WAL file, records appended in order
  snapshots/
    current.json   SnapshotMeta of the published snapshot (the manifest)
    <id>.snap      snapshot bytes; only the published one is kept
```

Temp files end in `.tmp`. `recover()` deletes them and any `.snap` that is not
the published one; they are leftovers of an interrupted publication.

`meta.json`: `{"format_version":1,"cluster_id":"<id>","node_id":"<id>"}`. The backend
is opened with the configured cluster_id/node_id; `recover()` fails closed if either
differs or the version is unknown. Missing `meta.json` with an empty directory means
bootstrap; missing `meta.json` next to an existing WAL or manifest is corruption.

Server startup takes an exclusive OS file lock on `.raft.lock` before opening
the backend. The worker holds it for the backend's lifetime. The file remains
on disk and the OS releases the lock when the worker closes the handle or the
process exits. Keep the lock file in place while a node is running.

## WAL record (format version 1)

```
payload_len: u32 BE | crc32: u32 BE | version: u8 = 1 | payload: payload_len bytes
```

- CRC-32/IEEE (poly 0xEDB88320, check value of "123456789" = 0xCBF43926) over
  version byte + payload.
- Payload is the compact `serde_json` encoding of one `PersistBatch`
  (`effect_id`, `hard_state`, `truncate_from`, `entries`). One batch = one record,
  so a crash keeps the whole batch or none of it. Hard state lives only in the WAL.
- Golden fixture: `tests/fixtures/wal-v1.bin` (two records, generated independently
  with Python `zlib.crc32`). It is checked byte-for-byte by
  `raft-storage` `wal::tests::fixture_bytes_round_trip`.

Replay applies each batch in order: replace hard state if present, drop entries
`>= truncate_from`, append entries. The final state is `RecoveredState.hard_state`
and `.log`. Nothing is marked committed.

## Batch validation (before anything is written)

`persist` rejects with `StorageError::InvalidBatch`, writing nothing, when:

- `hard_state.current_term` is lower than the durable term;
- same term, a vote was already durable, and `voted_for` differs (no double vote, no
  un-vote);
- `truncate_from` is at/below the compacted boundary or beyond last+1;
- entries do not start at `truncate_from` (or last+1) and stay contiguous.

The same checks run on replay; a durable WAL that breaks them is `Corruption`.

## Crash boundaries

| Crash point                         | On restart                                       |
| ----------------------------------- | ------------------------------------------------ |
| Before write                        | Batch absent; no receipt was sent                |
| During write (torn final record)    | Short or bad-checksum final record discarded; file truncated to the last valid record |
| After write, before fsync           | Record may or may not exist; no receipt was sent, so both are safe |
| After fsync, before receipt/ACK     | Record present; core re-learns it as an uncommitted suffix |
| After receipt                       | Record present                                   |

Fail-stop cases: bad checksum followed by more bytes, valid checksum with unknown
version, undecodable payload, replay validation failure, identity mismatch. Any
`persist` error is fail-stop for core; the backend also refuses further writes until
`recover()`.

## Memory backend

Same synchronous `Storage` API and the same record bytes as the disk WAL.

- `written()` is what a process restart sees; `synced()` is what survives `crash()`.
- `fail_next(Fault::Write)`: nothing written, error returned.
- `fail_next(Fault::Sync)`: record written but not synced, error returned; `crash()`
  drops it, a plain `recover()` (process restart) still sees it.
- After a failure or `crash()`, `persist` errors until `recover()`.
- Delayed or reordered `Persisted` delivery is the simulator's job: call `persist`,
  hold the receipt, schedule the `Persisted` event later.
- `publish_snapshot` with `Fault::Write` publishes nothing; with `Fault::Sync` it
  publishes the snapshot but leaves the old WAL, modeling a crash between the two.

## Disk backend

`FileStorage::open(data_dir, cluster_id, node_id, initial_configuration)` does no
I/O. The server's `StorageWorker::start` factory acquires the lock and constructs
the backend. The worker then calls `recover()` for the following steps.

1. creates `data_dir` if needed;
2. validates `meta.json` (version, cluster_id, node_id), or bootstraps it when neither
   it nor `wal.log` exists (write `meta.json.tmp`, fsync, rename, fsync directory);
3. opens or creates `wal.log`, decodes and replays it, truncates and fsyncs a torn
   final record, and positions at the end.

`persist` validates the batch, appends one record and `sync_data`s before returning
the receipt. A write or sync error drops the file handle, so every later `persist`
fails until `recover()` re-reads the file. Directory fsync is skipped on non-Unix
hosts (Windows cannot open a directory handle); containers run on Linux.

Crash-point tests live in `raft-storage/src/file.rs`: crash before write, written but
unacknowledged record, acknowledged batches across restart, restart after vote, torn
final record (several cut points), mid-file corruption, identity mismatch, unknown
meta version, WAL without `meta.json`. Losing an unsynced write on power failure is
modeled by `MemoryStorage::crash()`, not by the disk tests.

## Snapshots

Payload: the compact `serde_json` encoding of `StateMachineSnapshot`. Helpers in
`raft-storage`:

- `snapshot_meta(through_index, term, committed_configuration, bytes)` builds the
  metadata: `format_version` 1, `snapshot_id` `"<index>-<term>"`, `byte_len`, and
  lowercase hex `sha256` (crate `sha2`, pinned in the workspace).
- `verify_snapshot(meta, bytes)` checks version, ID (1-64 of `[A-Za-z0-9_-]`, since
  it becomes a file name and may come from a peer), length, sha256, that the payload
   decodes, that `last_applied` equals the boundary, that the configuration index
   is not past it, and that the boundary has a representable following index.
   A boundary of `u64::MAX` is invalid. Failures are `InvalidBatch`; on recovery
   they become `Corruption`.

`publish_snapshot(meta, bytes)` is the only compaction step:

1. verify; reject a boundary at or below the current one (`InvalidBatch`, nothing
   changes);
2. write `<id>.snap`, then `current.json` (each: temp, fsync, rename, fsync dir);
3. rewrite `wal.log` the same way as a single record: latest hard state, retained
   suffix, `truncate_from = boundary + 1`;
4. delete the previous `.snap` (best effort).

The retained suffix is the local entries after the boundary when the local entry at
the boundary has the snapshot's term; otherwise it is empty. The receipt's
`durable_log_end` is the boundary or the last retained entry. Any I/O error leaves
the backend refusing writes until `recover()`.

WAL replay: when the first record has `truncate_from = Some(f)`, the WAL's base is
`f - 1` (a rewritten WAL); otherwise 0. A base above 0 without a published snapshot,
or above the snapshot boundary, is corruption.

| Crash point                        | On restart                                           |
| ---------------------------------- | ---------------------------------------------------- |
| Before `current.json` is renamed   | Old snapshot (or none) and old WAL; leftovers removed |
| After manifest, before WAL rewrite | New snapshot; old WAL entries at or below it ignored, matching suffix kept |
| After WAL rewrite                  | New snapshot and rewritten WAL                       |
| Snapshot file damaged or missing   | `Corruption`, fail-stop                              |

`read_snapshot({id, offset, max_bytes})` returns at most `max_bytes` from `offset`
of the published snapshot; empty at the end. A non-current ID or an offset past the
end is `InvalidBatch`, so a transfer for a superseded snapshot must restart.

Tests: `raft-storage/tests/snapshot.rs` runs the same scenarios on both backends,
plus the crash points above.

## Replication helpers (`raft-core/src/replication.rs`)

Pure functions; term handling and effect plumbing stay in the core facade.

- `follower_append(log, commit_index, current_term, request)`: consistency check
  against `prev_log_index/term`, rejection hints (`conflict_index` = last+1 when prev
  is missing, else first index of the conflicting term with `conflict_term`), skips
  entries at or below the snapshot boundary, truncates only from the first real
  conflict, fails with `CommittedConflict` if that is at or below `commit_index`.
  Success acknowledges `prev + entries.len()` only. Returns the `LogWrite` to persist
  (or `None`) and `commit_to = max(commit, min(leader_commit, match))`.
- `next_batch(log, next_index, max_bytes)`: prev index/term plus entries capped by
  `serde_json` size, never empty when entries exist; `Compacted` means send a snapshot.
- `Progress`: per-peer `next_index`/`match_index` with in-flight RPCs keyed by
  `RpcId`. Each reply is counted once; unknown, duplicate or other-term replies are
  `Stale`; `match_index` never regresses and never exceeds what that RPC carried;
  rejections move `next_index` back using the hints, but not below `match_index + 1`.
- `advance_commit(log, configuration, term, commit, matches)`: highest index with a
  quorum (via `membership::has_quorum`) whose entry is from the current term. The
  leader belongs in `matches` only at its durable log end.

### Core wiring (`RaftCore::step`)

- Follower: an accepted `AppendEntries` runs `follower_append`; a non-empty write is
  applied to the in-memory log and persisted as one batch (hard state, truncation,
  entries). The reply and the adopted `commit_to` wait in the pending table until that
  batch and every earlier one are acknowledged.
- Leader: winning builds one `Progress` per peer starting before the no-op, so the
  first append carries it. Heartbeats and new proposals send `next_batch` (512 KiB
  cap); at most 4 appends per peer are in flight, and heartbeats send even with
  replies outstanding. Replies feed `record_response`; a rejection or newly
  available entries trigger the next send to that peer.
- Commit: recomputed after each advancing reply and after each local receipt, with
  the leader counted at `durable_end`. Every commit increase emits one
  `ApplyCommitted` with the entries after the last requested index, once. Its
  complete acknowledgment range is consumed in FIFO order.
- Clients: once the no-op is durable, writes and transactions become one `Client`
  entry and a waiter keyed by index + term. `Applied` answers it with the result, or
  `unavailable`/`unknown` when another term's entry won that index. Losing
  leadership releases outstanding waiters with a retryable unknown outcome; it
  does not undo proposals. Standalone reads, `request_log` and `cluster_status`
  receive core read authority. Runtime executes `ServeRead` after the
  application index barrier. Membership requires staged catch-up and serialized
  reconfiguration. `ClientExpired` drops the waiter, never the entry.
- Runtime: `ApplyCommitted` applies each entry to the KV state machine in order and
  returns one `Applied`; an apply error stops the node.
- Peers whose next entry is compacted receive the snapshot instead (see Snapshot
  transfer). In-flight duplicate proposals are not coalesced; application dedup
  prevents repeated mutation and preserves the original result.

## Runtime boundary

The ordered storage worker owns the backend and performs recovery before serving.
Persist effects are submitted FIFO; receipts identify the exact batch. A WAL
persistence error is fail-stop. Snapshot validation failures are `InvalidBatch`
and do not publish; storage I/O and corruption errors remain fatal. Snapshot
publication, manifest/hash validation, WAL checkpointing,
compaction and chunk reads are provided by the storage backends. Snapshot effects
run one at a time; their completion reaches core before any other event. When
chunk reads hold every worker slot, the actor keeps the snapshot job, submits
earlier deferred persists first and publishes once a slot frees.

## Snapshot transfer

- Trigger: after an `Applied` acknowledgement, every node emits `CreateSnapshot`
  at `last_applied` once at least `snapshot_trigger_entries` applied entries sit
  above the boundary, no apply batch is outstanding and no snapshot effect is
  pending. `SnapshotPrepared` moves the core boundary with the storage rule
  (keep the suffix when the boundary term matches) and keeps request keys of the
  compacted entries for conflict checks.
- Leader: a peer whose next entry is compacted gets the published snapshot. Core
  emits `ReadSnapshotChunk { effect_id, snapshot_id, offset }`; the runtime reads
  at most `limits.snapshot_chunk_bytes` and returns `SnapshotChunkRead`. Core
  sends the chunk as base64 with `done` set on the last byte. One chunk is in
  flight per peer. The reply's `next_offset` selects the next chunk; a lost RPC
  resends from the last acknowledged offset on the next heartbeat. A read error
  other than I/O or corruption (for example, a superseded snapshot) restarts the
  transfer from offset 0 with the current snapshot. `installed=true` sets the
  peer's match index to the boundary and resumes appends.
- Follower: chunks are staged in order; offset 0 restarts staging. A gap, a
  repeated chunk or invalid base64 is answered with `accepted=false` and the
  staged length, so the leader resumes there. A snapshot already covered by the
  commit index is answered `installed=true` without installing. The last chunk
  becomes `InstallSnapshot` only when no WAL write, apply batch or other snapshot
  is outstanding; otherwise the leader resends it. The reply waits for
  `SnapshotInstalled`: success moves the boundary, commit and applied indexes and
  replaces the request keys from the snapshot; a validation rejection answers
  `accepted=false, next_offset=0`.

Verification: `cargo test -p raft-core --test simulation --locked snapshots`
covers compaction on every node, catch-up of a follower behind the compacted log,
restart from the installed snapshot, and a lost reply resumed from the follower's
offset.
