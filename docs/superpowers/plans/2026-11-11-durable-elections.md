# Durable Elections Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development or superpowers:executing-plans to implement this plan task-by-task.

**Goal:** Implement the consensus owner's durable-election increment, with deterministic failure tests and runtime persistence integration.

**Architecture:** Keep election state and durability continuations inside the pure core. Execute persistence through existing storage implementations, and schedule acknowledgments independently in the simulator. Leave log matching and full replication with the existing replication boundary.

**Tech Stack:** Rust 2024, existing Cargo workspace, Tokio only in runtime tests.

**Spec:** `docs/01_PIC1_RAFT_CONSENSUS.md`, S2; `docs/00_CONTRACT_FREEZE.md`.

## Global Constraints

- No sockets, Tokio, disk access or wall clock inside core.
- Vote persistence precedes dependent RPC requests/replies.
- Unique effective voters determine quorum; four voters require three votes.
- Stale timers, RPCs and durable completions cannot revive leadership.
- Storage errors fail-stop; no client service before current-term authority.
- Preserve unrelated untracked planning documents; do not commit them.
- Branch and commits describe implemented functionality, not planning labels.

## Review Focus

- Higher terms arriving during pending persistence must suppress obsolete replies without losing durable reality.
- Duplicate, ineligible and miscorrelated replies must never create a quorum.
- Restart after a durable grant must preserve one vote per term.
- Rejected votes and stale contact must not indefinitely reset election deadlines.
- A locally durable no-op does not establish committed authority or permit client service.

## Task 1: Pure durable election state machine

**Files:** `crates/raft-core/src/{lib,state,election}.rs`, `crates/raft-core/tests/`.
**Interfaces:** Preserve `RaftCore::new`, `step`, `status`; consume canonical vote RPCs, persistence receipts and shared quorum helper. Add only the input needed for runtime-selected election deadlines and heartbeat timing.

- [x] Add failing tests for campaign persistence, vote eligibility/freshness, quorum correlation, higher terms, timer generations and failure handling; run `cargo test -p raft-core` to record missing behavior.
- [x] Implement follower/candidate/leader transitions and persistence continuations; emit a current-term no-op and heartbeat effects without acknowledging unsupported replication or serving clients.
- [x] Run focused core library/election tests (42 passed); simulator compatibility is Task 2.
- [x] Review and commit as `feat(raft-core): implement persistence-gated elections` (`b0b0088`).

## Task 2: Deterministic scheduling and recovery tests

**Files:** `tests/simulation/{engine,support,main}.rs`, new election simulations and existing affected harness callers.
**Interfaces:** Drive `RaftCore::step`; persist batches synchronously using memory storage but schedule `Persisted` separately. Consume Task 1's finalized timer API.

- [x] Add split-vote, stale timer, higher term, duplicate vote, delayed/reordered completion and crash/restart-after-vote coverage; repair failed fixtures without weakening core assertions.
- [x] Extend the existing simulator to route election effects and preserve durable storage across restart.
- [x] Verify leader loss permits the remaining three voters to elect without changing configuration; record replayable scheduling evidence.
- [x] Run `cargo test -p raft-core --test simulation --locked` (21 passed), then commit as `test(simulation): cover election faults and durable restarts` (`85b0755`).

## Task 3: Runtime persistence integration and documentation

**Files:** new `crates/raft-runtime/tests/election.rs`, `docs/architecture.md`, `docs/checkpoints/G2.md`, affected API documentation.
**Interfaces:** `StorageWorker::start`, `try_persist`, `next_completion`, `shutdown`; existing `MemoryStorage` recovery; pure core from Task 1. Repository investigation confirmed no filesystem backend exists yet.

- [x] Write a test that grants only after the real ordered storage worker completes, then restart from the same synced memory WAL and reject a conflicting same-term vote. This does not demonstrate process/disk durability.
- [x] Connect existing APIs in the test, without adding a substitute actor/network runtime.
- [x] Document timer injection, durability ordering, no-op/replication boundary and unresolved real-process integration.
- [x] Run `scripts/check.sh` (177 tests passed, formatting/compilation/Clippy/build passed); independently review changes and resolve findings.
- [x] Commit runtime pair tests as `test(runtime): verify durable vote recovery through storage worker` (`75aa4a7`) and documentation as `docs(consensus): explain election durability and integration limits`.

## Baseline and execution

- Baseline: `cargo test --workspace`: 132 passed.
- Branch: `feat/durable-elections`, based on `a21b8e9`.
- User explicitly requested proceeding without further design questions. Use bounded implementation agents and independent review; coordinator verifies the integrated workspace.
- Full four-process network integration is not claimed by these core/storage tests; record dependencies and actual evidence separately.
