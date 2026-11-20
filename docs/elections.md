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
durable receipt starts per-peer replication and subsequent 200 ms heartbeat
timers. AppendEntries matching and suffix repair use the shared replication
helpers; successful replies wait for the corresponding durable writes. Commit
advancement uses a unique voter quorum and the current-term rule, counting the
leader only through its durable log end. Incoming well-formed same/current-term
leader contact resets the election deadline even when its log prefix is
unmatched. Snapshot requests are still rejected without pretending installation
occurred; higher terms become durable before the rejection reply.

The heartbeat interval is fixed at 200 ms in core. The runtime heartbeat
configuration field does not change this interval.

Persistence effects must be executed in emission order. Acknowledgments may be
delivered out of order; core holds dependent actions until the acknowledged
prefix is complete and checks receipt identity and durable log end. A completion
can describe a valid old durable write without permitting its obsolete reply or
campaign to resume.

These semantics alone do not authorize client service. Writes and transactions are
admitted once the leader's no-op is durable and answered after commitment and apply;
standalone reads still need the read-authority barrier in the frozen contract.

The state machine caches complete results for mutating requests, transactions,
and configuration entries. An identical request at a later log index advances
the applied boundary without executing twice. Conflicting request identities
are rejected before proposal using retained log entries and recovered snapshot
identities; a conflicting committed entry remains a fail-stop invariant error.
Cache records survive snapshot export/restore and are not evicted.

## Runtime boundary

The runtime owns an actor, TCP transport, and filesystem WAL recovery. The
actor handles timeout selection using the configured election range and feeds the
selected delay, generation, and logical time back into core before arming the
returned timer. The actor serially applies committed entries and returns ordered
results to core before client replies. A failed apply batch stops the actor
without reporting a partial success. Snapshot effects execute on the ordered
worker. Standalone reads and diagnostics use core read authority and the
runtime apply barrier. Membership admission and core snapshot transfer remain pending.

Keep these evidence levels distinct:

1. **Core simulation:** explicit events/effects can exercise delayed or reordered
   `Persisted` delivery and memory crash/recovery semantics. This tests core
   transitions, not actual disk persistence or network behavior.
2. **Storage-worker pair test:** core and the real ordered worker can be connected
   in a focused test using memory storage. This verifies the worker handoff and
   persistence ordering, not actor runtime integration or a cluster.
3. **Native process regression:** `process_election` starts four servers with
   separate durable directories, crashes the elected leader, retries an identical
   append through the remaining three, and checks its original result is applied
   once. The isolated restart phase persists a granted vote, crashes the process,
   and verifies that recovery rejects a different candidate in that same term.
   This is actual process coverage, distinct from simulation; it
   does not establish ReadIndex, partition safety or membership behavior.

The timer-selection event/effect variants extend the in-process API only; wire
RPCs and storage formats are unchanged.

## Snapshot rejection boundary

Snapshot completion validation failures (`InvalidBatch`, `Compacted`, or
`Unsupported`) do not stop core; storage `Io` and `Corruption` errors remain
fail-stop. This policy does not relax ordinary WAL persistence failures.
Untracked successful snapshot completions cannot change log, configuration,
commit or applied boundaries.

Core does not stage or install snapshot transfers. All incoming snapshot RPCs,
including stale snapshots, are rejected with `accepted=false`, `installed=false`,
and `next_offset=0`; no snapshot effect is emitted. A higher request term still
must be persisted before replying. No active transfer exists for receipt
correlation or offset resumption; ignoring a completion does not execute a retry
or an installation.

## Run the checks

```sh
cargo test -p raft-core --test election --locked
cargo test -p raft-core --test simulation --locked
cargo test -p raft-runtime --test election --locked
cargo test -p raft-core --test snapshot --locked
cargo test -p raft-storage --test snapshot --locked
cargo test -p raft-server --test process_election --locked
scripts/check.sh
```

Simulation uses explicit logical event schedules, so failures can be reproduced
by running the named test without a wall-clock dependency.
