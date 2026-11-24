# Architecture and implementation boundaries

The core implements durability-gated elections, log replication, commitment and
committed-entry apply work (see `docs/storage.md`). The runtime actor connects the
TCP adapter to core events, the storage worker and the KV state machine. Core
authorizes reads and runtime waits for application before answering. Core
triggers snapshots and transfers them to lagging followers and staged learners.
It serializes membership changes using configurations stored in the log.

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
| Disk storage      | FileStorage::open(data_dir, cluster_id, node_id, initial_configuration)  |
| Snapshot helpers  | snapshot_meta, verify_snapshot, sha256_hex (raft-storage)                 |
| Replication       | follower_append, next_batch, Progress, advance_commit (raft-core)         |
| Logical log       | raft-core log::Log (term_at, entries_from, truncate_from, append, ...)    |
| Application       | StateMachine::{validate, apply, query, export_snapshot, restore_snapshot} |
| Wire              | raft-transport/src/protocol.rs RequestEnvelope / ResponseEnvelope         |
| TCP               | raft-transport send_with_deadline, send_async, tcp::serve                |
| Configuration     | NodeConfig::{load, from_json, validate} in raft-runtime config           |
| Storage worker    | StorageWorker::{start, try_persist, try_publish_snapshot, try_read_snapshot, next_completion, shutdown} |
| Actor             | raft_runtime::actor::serve_node(listener, config, storage, recovered, election_delay) |
| Server startup    | raft_runtime::run(&Path) with locked FileStorage recovery                 |
| Simulator         | tests/simulation/engine.rs Simulator::{add_node, schedule, step}          |

All shared IDs, log entries, commands, results, events/effects and status records
come from raft-types. Numeric IDs are transparent u64 newtypes. NodeId validates
nonempty strings at construction/decoding. The actor checks explicit request
keys for a nonblank client ID and a canonical decimal request ID. The CLI allocates
keys from a locked session file, accepts explicit overrides for retries, and follows
leader hints under one deadline. Wire-level stable request keys and the replicated
application cache provide retry deduplication independently of CLI ergonomics.
Operation::Ping {}, OperationResult::Pong {} and OperationResult::Ok {} intentionally
use empty struct variants to encode empty JSON objects. Strlen accepts strlen but
always encodes strln. Domain representations are reused by wire DTOs.

RecoveredState is a trusted, storage-validated input, not raw WAL data. Storage
recovery validates log continuity, identity, snapshots, hashes and configuration
history. The actor restores the decoded application snapshot before delivering events.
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

Contract v1.1 (see decisions.md) specifies these seams. CreateSnapshot carries the
boundary term and committed configuration; InstallSnapshot carries the complete
snapshot bytes. ReadSnapshotChunk asks the worker for one chunk of at most
`limits.snapshot_chunk_bytes` and returns SnapshotChunkRead to core.
The filesystem backend validates the configured cluster and node identity
against meta.json during WAL recovery. One PersistBatch is one
WAL record holding hard state, truncation and entries in a single WAL file, and
publish_snapshot is the only compaction step.

LogicalTime and Millis use milliseconds within a monotonic runtime or simulation
epoch. Startup supplies the initial election delay. Later, core requests a fresh
delay through SelectElectionTimeout; the actor samples within the configured
range and returns ElectionTimeoutSelected with the generation and logical time.
Core then supplies the timer delay and generation through ArmTimer.

Follower client requests yield NotLeader with a nullable leader hint. Leaders
propose writes and transactions after their no-op is durable and reply after
current-term quorum commitment and local application. Core confirms a fresh
quorum for standalone reads and diagnostics. It captures the commit index before
probing and emits `ServeRead` once the quorum confirms and application reaches
that index. WAL persistence failures stop the node; recoverable snapshot
validation errors do not. Local `status()` is an inspection API, not a public
read-authority bypass.

A leader waits for a current-term commit before processing the bounded admin
queue. Additions replicate to one nonvoting learner until it durably reaches
the captured target; ordinary KV requests continue. One `ConfigChange` entry
changes one voter. The latest log configuration takes effect on append and its
quorum commits the change; truncation restores the previous configuration. A
removed leader stops leading at commit and can deliver the result after apply.
Retries return the original configuration from the retained log or snapshot
after a fresh quorum check, without adding another configuration entry.

Storage and application traits have explicit unavailable defaults, implemented by
UnavailableStorage and UnavailableStateMachine. The TCP adapter exchanges
bounded request and response frames (see [transport.md](transport.md)).

## Durable startup

`raft_runtime::run` validates the configuration, creates a Tokio runtime and
registers shutdown signals. On the storage worker, startup opens and exclusively
locks `.raft.lock` in the data directory before it calls `FileStorage::recover`.
Recovery checks the configured cluster and node identity and replays the WAL.
After recovery succeeds, the runtime binds the configured listener and samples
the initial election delay from the configured range. `serve_node_until` restores
KV at the recovered snapshot boundary if a snapshot is available, constructs the
core, and starts accepting requests. File storage validates the published snapshot
and recovers its retained WAL suffix; the actor restores KV before serving.

Storage or bind errors exit startup with a nonzero status. The worker owns the
lock alongside its backend, so cancellation cannot release the lock while the
backend is still running. On Unix, SIGINT and SIGTERM resolve the actor's
shutdown future. On Windows, Ctrl+C resolves that future.

The `--check-config` command exits after validation, before runtime startup or
directory and socket operations. See [configuration](../configs/README.md).

## Actor and effect dispatch

One actor owns the core and KV state. TCP handlers submit decoded requests
through bounded ingress and await a reply on a oneshot channel. The actor assigns
local tokens and inbound RPC IDs independently of the wire ID. The transport
echoes the wire ID to the matching connection. Read-only administrative methods
without a wire request key use an internal key with an empty client ID.

Client cancellation or expiry releases the waiter and emits ClientExpired after
admission. A timeout after enqueueing may have an unknown outcome. Expiry
leaves any accepted proposal intact. The TCP adapter observes cancellation when
the handler future is dropped or reaches its deadline. An early peer disconnect
can remain undetected while the connection is waiting for a reply.

The actor runs one schedule per timer kind and replaces that schedule on rearm.
Outbound RPCs use the effective voter or staged learner address, with at most one
active call per peer. Completions preserve the sent term and generation for the
core to check. RPC deadlines include time spent queued in the actor.

Persist effects use the ordered [storage worker](storage-worker.md). A full
worker leaves the unsent batch in FIFO order while the actor receives completions.
Durability-dependent effects must be issued by the core after the matching
Persisted event. Storage failure is delivered to the core and terminates the actor.
Ingress, waiters, deferred writes and outbound RPCs are bounded. Ingress overload
reports Busy before admission. Exhausting the actor's deferred-effect capacity
reports a runtime error.

The actor handles SelectElectionTimeout, Persist, SendRpc, ReplyRpc, ReplyClient,
ArmTimer, ApplyCommitted, CreateSnapshot, InstallSnapshot, EmitEvent and StopNode.
Apply runs serially and returns
ordered AppliedEntry results to core; any apply failure terminates the actor
without an Applied event or partial success reply. Each emitted apply batch has
one complete acknowledgment range. Core accepts these ranges in FIFO order and
rejects partial, skipped, duplicate or out-of-order results.

For ServeRead, the actor waits until KV has applied through the read index.
An authorized read waiting on application occupies its existing bounded client
waiter. Expiry frees it. A term, leader-role, or effective-configuration change
invalidates it. KV queries use the state machine. Diagnostics use the core's
status and log_view APIs. Log pages request at most 128 entries from core,
then transport trims by the actual encoded envelope size.

Snapshot effects wait for earlier storage completions and suspend further
effect dispatch during publication. Creation checks the application boundary
before encoding. Installation verifies the bytes and restores into a
temporary state machine before submission. A successful receipt swaps in the
restored state and returns `SnapshotInstalled` before dispatch resumes. A
rejected restore leaves application state and disk untouched. I/O and
corruption errors stop the actor and recovery decides the durable boundary.

### Runtime logs and shutdown

The actor defaults to one JSON object per stderr line. Each record carries
`event`, `node_id`, `term`, `role`, `leader_id`, `commit_index`, and
`last_applied`. Core context is null when unavailable. The server's
`--log-format human` renders the same context in text.

| Events | Fields |
| --- | --- |
| `node_started`, core `EmitEvent` | `status` with term, role, leader hint, configurations, commit index and last applied. Startup reports `status_error` if the core status is unavailable. |
| `node_stopping`, `node_stopped` | `error` (null on a clean exit). The stopping record also reports waiter, persist and outbound RPC counts. |
| `rpc_received`, `rpc_started`, `rpc_completed` | Local `rpc_id`, `peer_id`, RPC kind for receive/start, sent term and timer generation for outbound calls. Completion reports any transport error. |
| `timer_armed`, `timer_fired` | Timer kind and generation with the configured delay or elapsed logical time in milliseconds. |
| `storage_submitted`, `storage_completed` | `effect_id`, with `during_shutdown` and any storage error on completion. |
| `entries_applied` | Entry indexes and request identities, plus post-apply core status. |
| `membership_staged`, `membership_proposed`, `membership_committed` | Core status with staged learner and effective/committed configurations. |
| `snapshot_completed` | Publication type, effect ID, snapshot ID and boundary, with any error. |
| `storage_shutdown_failed` | Error returned while draining or joining the worker. |

Log records omit request bodies, KV values and snapshot bytes. An RPC start
records task dispatch. An RPC completion with a null error records a decoded
reply. Raft consensus decisions are reported separately by the core through
`EmitEvent`. The actor writes logs synchronously and ignores log I/O errors.

Call `serve_node_until` with a shutdown future that resolves when the owner
requests a stop. On shutdown or a runtime error the actor drops the TCP
listener, cancels connection tasks and outbound RPCs, and releases waiters.
Clients whose connections close before a reply can have an unknown outcome.
The actor drains and joins the worker for batches already accepted by storage.
Deferred batches are discarded. Drained receipts are logged without producing
new Raft effects. A storage error during the drain fails a requested shutdown.
When the actor already failed, the original error is returned and any drain
failure is also logged. An in-progress storage call must return before the
worker can finish shutdown.

Snapshot application data contains sorted KV maps, last_applied and complete
dedup records. Mutations and transactions retain their canonical payload and
original result, so retries do not re-execute operations. Core rejects conflicting
identities before proposal; conflicting committed payloads fail-stop. Snapshot
restore rejects duplicate cache keys and mismatched payload keys. The frame codec
validates wire version, payload bounds and UTF-8/JSON envelopes. Request identity
and application admission validation remain separate from framing; decoding a
request is not evidence that it can be proposed or applied.

## Simulator use

Run cargo test -p raft-core --test simulation --locked. schedule() takes an explicit
logical timestamp, node identity and typed event. Delivery sorts by time and then
FIFO insertion order. Timer event timestamps must match delivery timestamps.
Unknown destinations and scheduling into the logical past are rejected.

step() delivers one event to the real core and records the event/effects in trace.
It never fabricates durable receipts or network replies. Test drivers execute
memory persistence and schedule acknowledgments and actual core RPCs explicitly.
Explicit schedules replay without a seed or wall clock. Election and replication
scenarios cover durable voting, quorum, suffix repair and restart. The server's
native process test exercises real TCP and filesystem recovery separately;
randomized fault generation and seed capture are not provided by the simulator.
