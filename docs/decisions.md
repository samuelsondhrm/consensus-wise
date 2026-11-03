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

## Revision record template

For an actual change, record date, reason, producer/consuming owners, affected
contracts/fixtures, migration and data compatibility, test changes and integration impact.
Keep the task allocation and affected implementation documentation consistent.
Wire/storage changes after initial integration also need affected-owner review
and a schema/version decision.
