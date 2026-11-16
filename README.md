# consensus-wise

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
transitions, deterministic simulation, an ordered storage worker, memory/file WAL
backends, and a TCP actor runtime. Core replication integration, client authority,
snapshot execution and deployment remain incomplete; this is not yet a complete
replicated service.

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

Inspect the available entry points:

```sh
cargo run -p raft-server --locked -- --help
cargo run -p raft-cli --locked -- --help
```

The binaries accept a server configuration path and a client seed address:

```sh
cargo run -p raft-server --locked -- --config configs/node.example.json
cargo run -p raft-cli --locked -- --node 127.0.0.1:7001 --client-id cli-a --request-id 1 execute ping
```

The server locks its data directory, recovers the on-disk Raft state, then
serves TCP. On macOS and Linux, Ctrl+C or SIGTERM requests an orderly shutdown.
The actor supplies randomized election delays to core on startup and subsequent
resets. Followers reply with `not_leader`. Leaders replicate and apply writes and
transactions; standalone reads and admin requests return `unavailable` until read
authority is integrated.

```sh
cargo run -p raft-server --locked -- --config configs/node.example.json --check-config
```

This check-only command exits successfully for valid configuration without
starting the runtime. See [configuration](configs/README.md) for validation rules.

The server tests cover disk recovery and process restart.

```sh
cargo test -p raft-server --test config --locked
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

## Team and task allocation

**Course:** IF3130 - Parallel and Distributed Systems

**Team:** PanitiaLapanganZonaK1

| Name                    | NIM      | Responsibilities                                                                                                               |
| ----------------------- | -------- | ------------------------------------------------------------------------------------------------------------------------------ |
| Arghawisesa Dwinanda A  | 13524100 | Actor runtime, TCP/JSON transport, server, deployment, CI, and demo tooling                                                    |
| Samuelson Dharmawan T   | 13524001 | Log replication, commit advancement, durable storage, recovery, snapshots, and compaction                                      |
| Neswa Eka Anggara       | 13524136 | KV operations, atomic transactions, request deduplication, application snapshots, and CLI                                      |
| Nicholas Wise Saragih S | 13524037 | Initial repository scaffolding, shared contracts, elections, leader authority, membership policy, and deterministic simulation |
