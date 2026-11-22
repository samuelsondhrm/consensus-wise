# Ordered storage worker

`raft_runtime::storage_worker::StorageWorker` adapts the synchronous `Storage`
trait to asynchronous runtime code. One dedicated OS thread owns the backend,
opens it, recovers it, executes WAL and snapshot commands and drops it. No thread per
write is created, and backend calls do not run on a Tokio async executor thread.
The existing `Storage` trait is unchanged.

The server starts a worker with its identity-checked, locked disk backend.

## Startup and API

| API | Behavior |
|---|---|
| `StorageWorker::start(capacity, open).await` | Run the factory and recovery on the storage thread; return `(worker, RecoveredState)` only after success |
| `try_persist(effect_id, batch)` | Submit without waiting; return `Full` or `Closed` with ownership of the unsent tuple |
| `try_publish_snapshot(submission)` | Queue create or install publication in the same FIFO as WAL writes |
| `try_read_snapshot(chunk)` | Queue a chunk read in that FIFO and return a future for its bytes |
| `next_completion().await` | Receive the next ordered `Persisted`, `SnapshotPrepared`, or `SnapshotInstalled`, or report an unexpected disconnect with incomplete work |
| `pending()` | Count accepted commands including completed results that have yet to be consumed |
| `pending_completions()` | Count accepted persists and publications whose completion has not been received; excludes chunk reads |
| `read_released().await` | Wait until a chunk read frees its budget slot; returns at once when a slot is free |
| `shutdown().await` | Close ingress, drain remaining events in order and join the thread; return those events to the caller |

The opening factory must be `Send + 'static`; the storage it constructs only
needs `Storage + 'static`. This lets a backend with thread-local state remain
entirely on its owning thread. Startup/recovery failure prevents a worker from
being exposed. The caller restores any recovered application snapshot and
constructs the core before starting participation in the cluster.

Both channels are bounded by `capacity`, which must be between 1 and
`tokio::sync::Semaphore::MAX_PERMITS`. Config validation also checks the upper
bound for `actor_channel_capacity`. Tokio is pinned in the workspace; only runtime
and synchronization features are needed for production worker code. Test macros
and timers are enabled for runtime tests.

## Persistence and errors

For every accepted submission while the worker is live:

1. The command effect ID must equal `batch.effect_id`.
2. The backend processes commands in submission order.
3. A successful receipt must contain that same effect ID.
4. The worker emits one `Persisted { effect_id, result }` in the same order.

`try_persist` returning success means only that a command was accepted. Durability
is established by a successful completion from the backend, and consensus
authority still belongs to the core.

On the first persistence or validation error, the worker forwards the original
error and latches it. Queued and later accepted submissions receive that error
without calling the backend again. Mismatched batch IDs produce `InvalidBatch`;
mismatched receipt IDs produce `Corruption`. Unwinding panics during open,
recovery or persistence become storage errors. A panicked backend is never used
for another persistence call.

The actor must deliver these events to core and honor its fail-stop decision;
this adapter does not independently mutate core state. An unexpected thread
failure or channel closure with incomplete work is a worker error, not success.
Worker errors also require the runtime to stop the node.

## Backpressure and deadlock prevention

The outstanding-work budget includes queued commands, the current storage call,
and completed-but-unconsumed events. It never exceeds channel capacity.

This ensures the completion channel has room for every accepted command, even
while the actor is temporarily busy. Merely bounding the command queue would not
provide this property: the backend could empty it while filling the completion
queue, and the actor could then block trying to enqueue another command.

The actor uses nonblocking `try_persist`, continues consuming completions, and
retries the returned tuple after capacity is available. It must preserve effect
order when retrying. It must not create an unbounded task or queue per rejected
submission. Canceling `next_completion` does not consume an event or free its
outstanding-work budget.

## Shutdown and cancellation

Graceful shutdown drains all accepted commands and returns any undelivered
completion events, including failure/rejection events. Joining uses a Tokio
blocking task so the async executor is not blocked by a thread join. No storage
calls are moved to that blocking pool.

Dropping the handle closes channels without blocking the executor; an in-progress
storage call can finish, after which the thread exits when it sees the closed
receiver. This is not a substitute for graceful draining. Likewise, cancellation
of startup closes its channels, but cannot interrupt an already executing backend
call. Shutdown requires an active Tokio runtime and cannot forcibly interrupt a
storage call that never returns. The runtime should apply its own operational
shutdown deadline.

Snapshot publication emits a completion with the effect ID and expected
snapshot metadata. Snapshot validation rejections are recoverable. I/O and
corruption errors latch the worker failure. Chunk reads return through a
one-shot response. The read keeps its share of the outstanding-work budget
until the receiver consumes the result or the worker discards it.

## Verification

```sh
cargo test -p raft-runtime --test storage_worker --locked
./scripts/check.sh
```

Tests use real `MemoryStorage` plus controlled blocking/failing backends. They
verify thread ownership (including a non-Send backend), startup ordering, restored
WAL state, ordered exact completions, bounded admission/retry, failure latching,
ID mismatches, write/sync failures, panic handling, cancellation, receiver loss and
shutdown with full queues. Synchronization gates and deadlines control scheduling;
fixed sleeps are not used as correctness assertions.
