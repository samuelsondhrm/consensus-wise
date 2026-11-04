# Decisions and course clarifications

## Scaffold notes (3 November 2026)

These notes record scaffold decisions within the team's agreed task allocation.

- Toolchain: Rust 1.99.1, the installed compiler used to verify the scaffold;
  edition 2024. Direct dependency versions are exact and Cargo.lock is committed.
- Root simulation/integration files are explicit test targets of raft-core and
  raft-runtime. A virtual workspace root does not discover them automatically.
- Shared domain records live in raft-types; wire envelopes live in raft-transport.
  Empty-object Serde variants and canonical strln spelling have golden fixtures.
- Additional local-only identifiers are LocalToken, LogicalTime and Millis.
  Logical time is injected in milliseconds. CoreConfig takes the caller-selected
  election deadline and generation.
- Storage read_snapshot groups id/offset/max_bytes in SnapshotChunk. PersistBatch
  carries its effect ID so the ordered storage worker can return an exact receipt.
- The initial core is follower-only. Unsupported consensus events stop it instead
  of manufacturing success. This behavior must be replaced by S2 transitions.
- Configuration lookup and the shared quorum helper implement only the foundational
  membership views. Admission, staging, removal and current-term guards remain
  later sprint work.
- Lints forbid unsafe Rust and unfinished panic/todo/unimplemented stubs, and CI
  denies warnings. Dependency expansion (including Tokio) belongs to the owners
  implementing the corresponding subsystem.
- Automated checks use cargo test, including doctests and both root harnesses. This
  environment has no cargo-nextest installation; no additional test runner is
  needed to reproduce the committed GitLab job.
- Public library seams and snapshot payload scaffolds need consuming-owner review
  before integration. Concrete storage formats are not frozen by these Rust derives alone.

## Pending official QnA

| Question                                                    | Frozen working decision                                                            | Owner / revisit                              |
| ----------------------------------------------------------- | ---------------------------------------------------------------------------------- | -------------------------------------------- |
| May concurrent add/remove arrivals serialize?               | One in-flight voter change; bounded queue; normal writes continue during staging   | PIC1 / before membership implementation      |
| Must an ordinary restart register again?                    | Reuse durable identity and directory; existing voter reconnects without add_member | PIC1 / before membership implementation      |
| Do ping, request_log and diagnostics need quorum authority? | All public reads require the same fresh leader authority barrier                   | PIC1 / before replicated service integration |
| Are atomic batches accepted for the transaction bonus?      | One log entry, staged atomic application, ordered results                          | PIC3 / before transaction integration        |
| What are length and missing-key rules?                      | Unicode scalar count, missing length zero; accept strlen alias, encode strln       | PIC3 / before initial integration            |
| What history should request_log expose after compaction?    | Snapshot boundary and labeled retained suffix                                      | PIC2 / before snapshot integration           |
| What is the exact impairment command?                       | Recover official PDF/QnA command before implementation                             | PIC4 / before release rehearsal              |

No official answers are recorded yet. Review the original course materials when
available; the referenced PDF/specification files were not present in this checkout.

## Revisions

### Contract v1.1: storage and snapshot contracts (4 November 2026)

Reason: the v1.0 storage/snapshot contract left gaps that block implementation
(no path for follower chunk staging, snapshot metadata unknown to runtime, no
on-disk identity, joiner initial configuration, unspecified WAL compaction) and
wording that would make a correct implementation fail (torn tail, batch atomicity,
entry size versus frame, delayed completion placement).

Producer: PIC2. Consumers: PIC1 (core, simulator), PIC3 (export, validation limits),
PIC4 (effect execution, server configuration).

| #   | Decision                                                                                                                                                                                          | Affected contract                                    | Owners           |
| --- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ---------------------------------------------------- | ---------------- |
| A1  | Core stages InstallSnapshot chunks in memory by snapshot ID (expected next offset only, bounded by byte_len); staging is not durable. `Effect::InstallSnapshot` carries bytes, not a staged handle | `Effect::InstallSnapshot`, `StagedSnapshotHandle`    | PIC1, PIC2, PIC4 |
| A2  | `Effect::CreateSnapshot` adds `term` and `configuration`; runtime exports only when last_applied equals through_index, otherwise reports a failed SnapshotPrepared                                  | `Effect::CreateSnapshot`                             | PIC1, PIC3, PIC4 |
| A3  | `meta.json` (`format_version`, `cluster_id`, `node_id`) written at bootstrap; storage is opened with the configured identity and `recover()` fails closed on mismatch                               | storage open/recover, server configuration           | PIC2, PIC4       |
| A4  | Every node, joiners included, gets the same initial configuration and cluster_id; join mode only means "not an initial voter"                                                                     | server configuration, join mode                      | PIC1, PIC4       |
| A5  | `publish_snapshot` is the only compaction step: publish snapshot, then atomically rewrite the WAL to latest hard state plus retained suffix; recovery ignores entries at/below the boundary       | `Storage::publish_snapshot`, recovery                | PIC2, PIC4       |
| B1  | A final WAL record that is short or fails its checksum is torn and discarded, then the file is truncated to the last valid record; a bad record before valid data is fail-stop                    | recovery rules                                       | PIC2             |
| B2  | One PersistBatch is exactly one WAL record; hard state lives in the WAL (no `hard-state.json`, single WAL file instead of segments)                                                                | WAL format, data directory layout                    | PIC1, PIC2       |
| B3  | Frame invariant: the largest admissible entry fits one append_entries frame; core caps batches at 512 KiB estimated serialized size, always at least one entry                                    | AppendEntries batching, validation limits            | PIC2, PIC3, PIC4 |
| B4  | Memory backend models written versus synced data and `crash()`; delayed/reordered completion is simulator scheduling                                                                              | memory backend, simulator                            | PIC1, PIC2       |

Migration and data compatibility: no storage format or snapshot has been written yet,
so there is nothing to migrate. Wire DTOs are unchanged; `install_snapshot` keeps its
frozen params and result.

Code changes: `raft-types` `Effect::CreateSnapshot` now carries `term` and
`configuration`, `Effect::InstallSnapshot` carries `bytes`, and `StagedSnapshotHandle`
is removed. Identity checks arrive with the storage backends and the server
configuration loader; `configs/node.example.json` already carries `cluster_id` and
`max_append_batch_bytes`.

Test changes: crash-point tests gain a torn final record (short and bad-checksum) and
a crash between snapshot publication and WAL rewrite; recovery rejects mismatched
identity; a maximum-size entry replicates in one AppendEntries; snapshot staging
rejects unexpected offsets and oversize transfers.

Integration impact: lands before G1 so all modules compile against the revised effects.

## Revision record template

For an actual change, record date, reason, producer/consuming owners, affected
contracts/fixtures, migration and data compatibility, test changes and integration impact.
Keep the task allocation and affected implementation documentation consistent.
Wire/storage changes after initial integration also need affected-owner review
and a schema/version decision.
