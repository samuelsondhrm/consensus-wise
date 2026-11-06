# Storage protocol (PIC2)

Status: S1. Implemented: logical log (`raft-core/src/log.rs`), WAL record codec and
replay (`raft-storage/src/wal.rs`), memory backend (`raft-storage/src/memory.rs`).
Disk backend, `meta.json` handling and snapshots are designed here but not built yet.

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
  meta.json        written once at bootstrap, never rewritten
  wal.log          single WAL file, records appended in order
  snapshots/       published snapshots (S4)
```

`meta.json`: `{"format_version":1,"cluster_id":"<id>","node_id":"<id>"}`. The backend
is opened with the configured cluster_id/node_id; `recover()` fails closed if either
differs or the version is unknown. Missing `meta.json` with an empty directory means
bootstrap; missing `meta.json` next to an existing WAL is corruption.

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
- `truncate_from` is 0 or beyond last+1;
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
- Snapshot methods still return `Unsupported` (S4).

## Proposed handoffs (need sign-off)

**PIC4, worker completion.** One dedicated OS thread owns the `Storage` value and
reads commands from a bounded channel in submission order. Each `Persist{effect_id,
batch}` yields exactly one `RaftEvent::Persisted{effect_id, result}` sent back to the
actor, in the same order. `effect_id` in the effect equals `batch.effect_id`. On the
first `Err` the worker forwards it and then rejects later writes; core stops the node.
`recover()` runs on that thread before the actor starts.

**PIC3, snapshot payload.** Snapshot bytes are the compact `serde_json` encoding of
`StateMachineSnapshot` (`values` is a `BTreeMap`, so keys are sorted; `dedup` sorted by
`RequestKey`). Its `last_applied` must equal `SnapshotMeta.last_included_index`.
`byte_len`/`sha256` are computed over exactly those bytes; `format_version` = 1.
`SnapshotMeta` is stored next to the bytes in `snapshots/`.

**PIC1, core use.** Build `Log::new(&recovered)` in `State::new` instead of keeping the
raw `RecoveredState.log`; compute status configs with `effective_configuration()` and
`configuration_at(commit_index)`.
