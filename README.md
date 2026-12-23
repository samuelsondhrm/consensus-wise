# consensus-wise

A distributed key-value store in Rust, built on our own implementation of the Raft consensus algorithm.

<p align="center"><img src="docs/preview.gif" alt="Four Raft nodes in a terminal: a key is written, the leader is killed, another node becomes leader, and the key is read back" width="860"></p>

The demo runs four nodes. It writes a key, kills the leader, and waits for the others to elect a new one. The key is still there, and the cluster accepts new writes with three of four nodes.

_Consensus, one election at a time._

**consensus-wise** is a distributed key-value store built in Rust, with a
self-implemented Raft consensus algorithm at its core. Four servers work toward
one consistent view of the data, coordinating through leader election and a
replicated log. The project explores what it takes to keep that agreement when
nodes stop, connections fail, and cluster membership changes.

## Specifications

The intended system follows these specifications:

| Area                 | Specification                                                                                          |
| -------------------- | ------------------------------------------------------------------------------------------------------ |
| Language             | Rust 2024, with a pinned toolchain and dependency lockfile                                             |
| Consensus            | Self-implemented Raft; four initial voters, with three needed for a majority                           |
| Execution            | Pure consensus core with a Tokio actor runtime                                                         |
| Communication        | TCP with length-prefixed JSON messages and a separate CLI client                                       |
| Key-value operations | `ping`, `get`, `set`, `strln`, `del`, and `append`; `strlen` accepted as an alias                      |
| Consistency          | Leader-only requests, quorum-confirmed reads, and writes acknowledged after commitment and application |
| Persistence          | Durable write-ahead log, restart recovery, snapshots, and log compaction                               |
| Membership           | Serialized addition/removal of one voter at a time; new nodes catch up before promotion                |
| Transactions         | Atomic operation batches and request deduplication for safe retries                                    |
| Deployment           | Docker Compose, with Portainer CE and Dozzle for local operations                                      |

The current implementation provides shared contracts, persistence-gated election
transitions, durable log replication and committed writes/transactions, complete
retry-result caching, deterministic simulation, memory/file WAL and snapshot
storage, a TCP actor runtime, and a four-node Compose deployment. Standalone
reads are confirmed by a fresh quorum, and retrying a write or transaction with
the same request key and command returns its original result. The core supports
serialized membership changes, log compaction, and chunked snapshot transfer
to lagging voters and staged learners.

For implementation details, see the [architecture](docs/architecture.md),
[decisions](docs/decisions.md), [durable elections](docs/elections.md), and
[membership transition cases](docs/membership-transition-cases.md).

## How to run

Install Rust through `rustup`, then run these commands from the repository root.
The repository selects the pinned toolchain automatically; the first build
requires internet access to download dependencies.

### Build

```sh
cargo build --workspace --locked
```

### Server and client

See the [Compose guide](deploy/README.md) to run all four servers and a
separate CLI container. The [rehearsal guide](docs/demo.md) covers failure scenarios.

Inspect the available entry points:

```sh
cargo run -p raft-server --locked -- --help
cargo run -p raft-cli --locked -- --help
```

The binaries accept a server configuration path and a client target address.

Each server has a distinct node ID, endpoint and data directory. All four share
the same cluster ID and initial voter configuration; a majority requires three
voters. These commands illustrate one server and a client request, not the entire
cluster:

```sh
cargo run -p raft-server --locked -- --config configs/node.example.json
cargo run -p raft-cli --locked -- --node 127.0.0.1:7001 execute set example value
```

The server locks its data directory, recovers the on-disk Raft state, then
serves TCP. On macOS and Linux, Ctrl+C or SIGTERM requests an orderly shutdown.
The actor supplies randomized election delays to core on startup and subsequent
resets. Followers reply with `not_leader`. Leaders acknowledge writes and
transactions after commitment and local application. Standalone `ping`, `get`,
`strln`, `request-log` and `cluster-status` wait for fresh quorum authority and
the required applied index. With only two of the four voters reachable, the
leader cannot commit fresh writes or serve fresh reads. `member add` stages a
nonvoter until it catches up; `member remove` changes one voter at a time.
Both return the resulting configuration only after commitment and application.

The CLI takes its request key from a locked session file (`--session`, default
`.raft-cli-session.json`) and prints it to stderr. It follows `not_leader` hints with
the same request key, within 5 attempts and one total deadline. To retry an uncertain
request, pass the printed `--client-id` and `--request-id`; never reuse them for a
different operation. Concurrent clients need separate session files.

```sh
cargo run -p raft-server --locked -- --config configs/node.example.json --check-config
```

This check-only command exits successfully for valid configuration without
starting the runtime. See [configuration](configs/README.md) for validation rules.

The server tests cover leader failover, vote durability, and WAL recovery when a
restarted node catches up to the new leader.

```sh
cargo test -p raft-server --test config --locked
cargo test -p raft-server --test process_election --locked
```

### Tests and checks

The tests run locally without Docker:

```sh
cargo test --workspace --locked
cargo fmt --all -- --check
cargo clippy --workspace --all-targets --all-features --locked -- -D warnings
```

To run the deterministic simulator separately:

```sh
cargo test -p raft-core --test simulation --locked
```

The simulator exercises 2+2 and 3+1 partitions, delayed replies and catch-up
after healing without relying on real election timer races.

## Team and task allocation

**Course:** IF3130 - Parallel and Distributed Systems

**Team:** PanitiaLapanganZonaK1

| Name                    | NIM      | Responsibilities                                                                                                               |
| ----------------------- | -------- | ------------------------------------------------------------------------------------------------------------------------------ |
| Arghawisesa Dwinanda A  | 13524100 | Actor runtime, TCP/JSON transport, server, deployment, CI, and demo tooling                                                    |
| Samuelson Dharmawan T   | 13524001 | Log replication, commit advancement, durable storage, recovery, snapshots, and compaction                                      |
| Neswa Eka Anggara       | 13524136 | KV operations, atomic transactions, request deduplication, application snapshots, and CLI                                      |
| Nicholas Wise Saragih S | 13524037 | Initial repository scaffolding, shared contracts, elections, leader authority, membership policy, and deterministic simulation |
