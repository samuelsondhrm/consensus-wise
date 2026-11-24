# Project decisions

This document records decisions that define current contracts. Implementation
boundaries and unavailable behavior are described in [architecture](architecture.md),
[elections](elections.md), and [storage](storage.md).

## Shared contracts and formats

- Rust 2024; exact direct dependency versions are locked in `Cargo.lock`.
- Shared domain records live in `raft-types`; wire envelopes and framing live in
  `raft-transport`. Empty-object operation/result variants remain JSON objects, and
  `strlen` is accepted as an alias while the canonical operation name is `strln`.
- Logical time is injected in milliseconds. The core does not own a clock or random
  source; the caller selects election delays.
- WAL format version 1 stores one `PersistBatch` per record, including hard state.
  The data directory has one `wal.log`; storage identity is checked against
  `meta.json` during recovery.
- Snapshot format version 1 stores compact JSON state-machine bytes and metadata
  containing boundary, configuration, length and SHA-256. Snapshot publication is
  the compaction operation: publish metadata and bytes, then checkpoint the WAL with
  the retained suffix.
- Append batches use a 512 KiB serialized-size cap and include at least one entry
  when entries remain. Entry validation keeps the largest admissible entry within
  one append frame.

## Consensus and application policy

- A candidate's term and self-vote, and any granted vote, must be durable before
  dependent RPCs or positive replies. Persistence effects are FIFO; completion
  delivery may be reordered, and the core gates dependent actions on the durable
  prefix.
- Leadership first durably appends a current-term no-op. Client writes and
  transactions are admitted after that receipt, committed by a current-term quorum,
  then applied before success is returned.
- A transaction is one log entry executed under one exclusive application call;
  queries and snapshot export cannot interleave with its operations. Application
  results preserve operation order.
- Deduplication retains complete results for mutations, transactions and
  configuration entries. Cache
  identity/payload conflicts are rejected before proposal using snapshot identities
  and retained log entries. A conflicting committed payload is an invariant failure
  and stops the node. Cache entries are unbounded by design; eviction would weaken
  retry safety. Snapshot export and restore preserve sorted cache records.
- Membership policy uses serialized single-voter changes, not joint consensus.
  The latest log configuration is effective before commitment; truncation restores
  the prior view, and a removed leader steps down when its removal commits.
  Caught-up learners become voters only when their configuration entry is
  appended. Membership retries confirm fresh quorum authority before returning
  the original applied configuration.
- String length counts Unicode scalar values; a missing key has length zero.
- Public standalone reads and diagnostics require a fresh leader-authority barrier.
  Membership changes require their own serialized staging and reconfiguration
  lifecycle; the read barrier alone is not sufficient.

## Read and request-log handoff

- Core admits `ping`, `get`, `strln`, `request_log`, and `cluster_status` only after
  the leader has committed an entry in its current term. Each request gets a new
  `read_context` on an empty AppendEntries round. A quorum of distinct voters in
  the same effective configuration must echo that context in the current term.
  An old heartbeat or another request's context cannot confirm the round.
- Core captures `read_index` before sending probes. Once the quorum confirms and
  local application reaches that index, core emits
  `ServeRead { local_token, read_index, request }`. The actor checks that its KV
  state has applied through the index before serving the request. Diagnostics use
  `RaftCore::status()` for `cluster_status` and
  `RaftCore::log_view(from_index, limit)` for `request_log`.
- A term, leadership, or effective-configuration change cancels pending reads;
  `ClientExpired` removes its waiter. Core handles one quorum round at a time and
  queues later reads. A failed quorum cannot return a successful read.
- `log_view` includes snapshot metadata and only retained entries after the
  boundary. It labels entries using the current `commit_index`, and `next_from`
  is the first retained entry after the page. The runtime chooses a finite page
  and trims it to the encoded TCP frame limit; it never invents compacted entries.

## Current implementation limits

The heartbeat interval is fixed at 200 ms in core; the runtime heartbeat config
field does not currently alter it. Election timeout selection uses the actor's
configured range. The worker executes snapshot publication and reads; core
triggers snapshots after `limits.snapshot_trigger_entries` applied entries and
transfers them in chunks. Runtime serves standalone reads and diagnostics
after the core's quorum authority and the application index barrier.
Membership changes are unavailable
pending staging and reconfiguration. These limitations do not change the durable
write and transaction path.

## Course clarifications

Official answers to the following course questions are not recorded. The project
policies remain the defaults unless an official requirement supersedes them.

| Question | Project policy |
| --- | --- |
| Atomic transaction batches for the bonus | One committed entry with atomic application and ordered results |
| Concurrent membership requests | Serialized admission, one in-flight voter change, normal writes continue during staging |
| Ordinary restart registration | Reuse durable identity and directory; no automatic `add_member` |
| Log history after compaction | Snapshot boundary plus the retained suffix, not an invented complete history |
| Length unit and absent keys | Unicode scalar count; a missing key has length zero |
| `strln` versus `strlen` | Accept both, encode `strln` |
| Quorum for ping and diagnostics | The same fresh leader-authority barrier as other standalone reads |
| Exact impairment command | Use the official PDF/QnA parameters; no invented replacement |
