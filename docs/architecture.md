# Architecture and implementation boundaries

The core owns durable election semantics; replication, client authority and runtime
integration remain separate work. The bounded frame codec is implemented, while TCP
and runtime wiring remain unavailable. This document distinguishes core behavior
from a working Raft cluster.

## Dependency direction

raft-types holds shared domain records and Serde representations. Core, storage
and KV depend only on those shared contracts. Transport owns envelopes and framing;
runtime depends on all five libraries. The server invokes runtime; the separate
CLI depends on transport/types. Core has no Tokio, transport, runtime, filesystem
or KV dependency. There is no Raft library dependency.

## Published interfaces

| Surface           | Signature / location                                                      |
| ----------------- | ------------------------------------------------------------------------- |
| Core construction | RaftCore::new(RecoveredState, CoreConfig) -> Result<RaftCore, LogError>  |
| Core input        | RaftCore::step(RaftEvent) -> Vec<Effect>                                  |
| Local status      | RaftCore::status() -> Result<CoreStatus, LogError>                        |
| Timer input       | ElectionTimer { generation: TimerGeneration, deadline: LogicalTime }      |
| Membership views  | effective_configuration(&Configuration, &[LogEntry]) -> &Configuration    |
| Quorum            | has_quorum(&Configuration, &BTreeSet<NodeId>) -> bool                     |
| Storage           | Storage::{recover, persist, publish_snapshot, read_snapshot}              |
| Memory storage    | MemoryStorage::{new, fail_next, crash, written, synced}                   |
| Logical log       | raft-core log::Log (term_at, entries_from, truncate_from, append, ...)    |
| Application       | StateMachine::{validate, apply, query, export_snapshot, restore_snapshot} |
| Wire              | raft-transport/src/protocol.rs RequestEnvelope / ResponseEnvelope         |
| Configuration     | NodeConfig::{load, from_json, validate} in raft-runtime config           |
| Storage worker    | StorageWorker::{start, try_persist, next_completion, shutdown}            |
| Runtime           | run(&Path), execute_effect(&Effect), both unavailable                     |
| Simulator         | tests/simulation/engine.rs Simulator::{add_node, schedule, step}          |

All shared IDs, log entries, commands, results, events/effects and status records
come from raft-types. Numeric IDs are transparent u64 newtypes. NodeId validates
nonempty strings at construction/decoding. RequestKey retains the frozen String
fields; canonical decimal/sequence validation belongs to PIC3's admission boundary.
Operation::Ping {}, OperationResult::Pong {} and OperationResult::Ok {} intentionally
use empty struct variants to encode empty JSON objects. Strlen accepts strlen but
always encodes strln. Domain representations are reused by wire DTOs.

RecoveredState is a trusted, storage-validated input, not raw WAL data. PIC2 must
validate log continuity, identity, snapshots, hashes and configuration history.
PIC4 must restore the decoded application snapshot before delivering events.
Core starts as follower with unknown leader, recovered term/vote and commit/applied
at the snapshot boundary (zero without a snapshot). A retained durable suffix is
not automatically committed. Effective membership comes from its latest config
entry; committed membership initially comes from the snapshot or initial config.
Election transitions use durable hard state: a candidate's self-vote and term must
be persisted before vote requests that depend on them, and a granted vote is not
replied to until its term/vote update is durable. Voting is limited to eligible
voters and requires an up-to-date candidate log; each node grants at most one vote
per term. Quorum counts distinct voters in the effective configuration. See
[elections](elections.md) for semantics and the current handoff boundary.

Live core state owns hard state and the logical `Log`, not the recovery bundle.
Status derives effective membership from `Log::effective_configuration()` and
committed membership from `Log::configuration_at(commit_index)`. Construction
and status lookups propagate `LogError` rather than substituting a configuration.

Contract v1.1 (see decisions.md) revises these seams. CreateSnapshot carries the
boundary term and committed configuration; InstallSnapshot carries the complete
snapshot bytes, with chunks staged in core memory, so there is no staged handle type.
Storage backends will be opened with the configured cluster and node identity and
validate it against meta.json on recovery. A memory backend exists (see storage.md);
the disk backend does not yet. One PersistBatch is one
WAL record holding hard state, truncation and entries in a single WAL file, and
publish_snapshot is the only compaction step.

Timer generations and deadlines are supplied by the caller. LogicalTime and Millis
use milliseconds within a process/simulation epoch; no real clock or random sampling
occurs inside core. Runtime supplies randomized election delays through the
`SelectElectionTimeout`/`ElectionTimeoutSelected` handshake, then executes the
returned `ArmTimer`; the initial configured timer is armed on startup. Stale
generations and early election timer deliveries do not start elections.

Follower client requests yield NotLeader. Elections and vote RPC handling are core
responsibilities; they do not imply working append replication, client service, or
network execution. Storage failures stop the node, and a stopped core produces no
further effects. Local status() is an inspection API: exposing cluster_status over
the network still requires the frozen leader authority barrier.

Storage and application traits have explicit unavailable defaults, implemented by
UnavailableStorage and UnavailableStateMachine. TCP transport and replication
APIs also fail explicitly. The bounded request/response frame codec is implemented
(see [transport.md](transport.md)). Logical log lookup is implemented in raft-core
log.rs. Their owning PICs must replace the remaining stubs.
The ordered StorageWorker executes persistence commands and validates IDs, but is
not yet wired to actor effects. Only MemoryStorage currently implements Storage;
there is no filesystem backend. A memory crash/recovery exercise is not evidence of
durable disk restart, and a storage-worker pair test is not a running cluster.
Four-process G2 is not complete. The runtime never treats returned effect order as
proof of completion. A Persist effect's ID must equal its batch ID and be
correlated with Persisted. The ordered
storage worker implements execution and ID validation (see
[storage-worker.md](storage-worker.md)); actor effect dispatch is not implemented yet.

Snapshot application data is a typed handoff schema containing sorted KV maps,
last_applied and complete dedup records. PIC2/PIC3 must review canonical dedup ordering,
validation and serialized format before implementing persistence. The frame codec
validates wire version, payload bounds and UTF-8/JSON envelopes. Request identity
and application admission validation remain separate from framing; decoding a
request is not evidence that it can be proposed or applied.

Runtime configuration loading and validation are implemented independently of
the actor (see [configuration](../configs/README.md)). The server validates its
configuration before startup; `--check-config` exits after that validation without
opening sockets or modifying data. Actual runtime startup remains unavailable.

## Simulator use

Run cargo test -p raft-core --test simulation --locked. schedule() takes an explicit
logical timestamp, node identity and typed event. Delivery sorts by time and then
FIFO insertion order. Timer event timestamps must match delivery timestamps.
Unknown destinations and scheduling into the logical past are rejected.

step() delivers one event to the real core and records the event/effects in trace.
It never fabricates durable receipts or network replies. Explicit schedules replay
without a seed or wall clock. Random faults, seed capture, persistence models and
full safety invariants are later sprint work; PIC2/PIC3/PIC4 contribute their models.
