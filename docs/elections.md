# Durable elections

The core election contract is about safe term and vote transitions, not a complete
Raft cluster. Core receives logical timer and RPC events and returns effects; the
runtime is responsible for executing persistence, sending RPCs, and delivering
completions. It neither samples a clock nor performs network or disk I/O.

## Election semantics

- A node begins as a follower using recovered `current_term` and `voted_for`.
  Recovery supplies validated state; a retained log suffix is not thereby
  committed.
- An accepted election timeout can start a campaign. The candidate advances its
  term and records its self-vote as hard state. It must wait for successful durable
  persistence before emitting vote requests dependent on that state.
- A vote is granted only for an eligible voter, in a non-stale term, when the
  candidate's last log term/index is at least as up to date as the voter's. A
  node grants at most one vote per term. Any changed term or vote must be durable
  before a positive vote reply is emitted.
- Votes count once per distinct eligible voter in the current effective
  configuration. A majority elects a leader; a split vote does not. A single-node
  configuration can satisfy its own majority.
- Higher terms supersede older leadership/campaign state. Stale RPC replies,
  duplicate votes and stale timer generations cannot revive an obsolete campaign.
  Failed persistence is fail-stop, never permission to vote or campaign anyway.
- Election delays are selected by the caller/runtime. The initial
  `CoreConfig::election_timer` supplies its generation and absolute logical
  deadline; the caller arms it at startup. Later resets emit
  `SelectElectionTimeout { generation }`. The caller samples a new delay and
  supplies `ElectionTimeoutSelected { generation, logical_time, delay }`; core
  returns the matching `ArmTimer`. Obsolete selections are ignored. Current
  selections require a positive delay, nondecreasing logical time, and a deadline
  that fits in `u64`. RPC correlation uses a separate campaign epoch so selecting
  a deadline does not invalidate votes already requested.

On election, the leader appends and persists a current-term no-op. Its matching
durable receipt enables immediate heartbeat emission and subsequent 200 ms
heartbeat timers, not client service. Heartbeats reference the locally durable
log boundary. Incoming well-formed same/current-term leader contact resets the
election deadline even when its log prefix is unmatched. AppendEntries replies
remain conservative rejections: this increment does not implement log matching,
replication progress, or no-op commitment. Snapshot requests are rejected without
pretending installation occurred; higher terms still become durable.

The heartbeat interval is currently fixed at 200 ms in core. The actor must
connect configurable runtime heartbeat timing before supporting other intervals.

Persistence effects must be executed in emission order. Acknowledgments may be
delivered out of order; core holds dependent actions until the acknowledged
prefix is complete and checks receipt identity and durable log end. A completion
can describe a valid old durable write without permitting its obsolete reply or
campaign to resume.

These semantics alone do not authorize client service. Writes and transactions are
admitted once the leader's no-op is durable and answered after commitment and apply;
standalone reads still need the read-authority barrier in the frozen contract.

## Handoff and evidence limits

The runtime now has an actor, TCP transport, and filesystem WAL recovery. The
actor handles timeout selection using the configured election range and feeds the
selected delay, generation, and logical time back into core before arming the
returned timer. These components still do not establish a complete replicated
service: the core facade rejects AppendEntries, and actor apply/read/snapshot
effects remain unsupported.

Keep these evidence levels distinct:

1. **Core simulation:** explicit events/effects can exercise delayed or reordered
   `Persisted` delivery and memory crash/recovery semantics. This tests core
   transitions, not actual disk persistence or network behavior.
2. **Storage-worker pair test:** core and the real ordered worker can be connected
   in a focused test using memory storage. This verifies the worker handoff and
   persistence ordering, not actor runtime integration or a cluster.
3. **G2 integration:** four real processes, TCP, and durable storage must support
   election, leader crash/re-election among the remaining three, and restart
   without double voting. This is not complete until those components and gate
   evidence exist. A simulated durable-memory restart is not a real disk restart.

The timer-selection event/effect variants extend the in-process API only; wire
RPCs and storage formats are unchanged.

## Snapshot rejection boundary

Snapshot completion validation failures (`InvalidBatch`, `Compacted`, or
`Unsupported`) do not stop core; storage `Io` and `Corruption` errors remain
fail-stop. This policy does not relax ordinary WAL persistence failures.
Untracked successful snapshot completions cannot change log, configuration,
commit or applied boundaries.

Snapshot transfer/install is not implemented yet. All incoming snapshot RPCs,
including stale snapshots, are rejected with `accepted=false`, `installed=false`,
and `next_offset=0`; no snapshot effect is emitted. A higher request term still
must be persisted before replying. Correlated transfer staging, rejection replies
for failed installs, and actual retry/install execution remain future integration
work, not behavior supplied by ignoring a completion.

## Run the checks

```sh
cargo test -p raft-core --test election --locked
cargo test -p raft-core --test simulation --locked
cargo test -p raft-runtime --test election --locked
cargo test -p raft-core --test snapshot --locked
scripts/check.sh
```

Simulation uses explicit logical event schedules, so failures can be reproduced
by running the named test without a wall-clock dependency.
