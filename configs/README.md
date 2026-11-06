# Node configuration

`node.example.json` contains the supported configuration schema and default values.
Validate it from the repository root without starting a server:

```sh
cargo run -p raft-server --locked -- --config configs/node.example.json --check-config
```

Success prints `configuration valid for node node-1` and exits with status 0.
Read, parse and validation failures print to stderr and exit with status 1. Invalid
CLI arguments use Clap's argument error handling. Ordinary startup also validates
configuration first, then reports that the runtime is not implemented yet.

## Loader API

`raft_runtime::config` exports:

| API/type | Purpose |
|---|---|
| `NodeConfig::load(&Path)` | Read JSON from disk, deserialize and validate |
| `NodeConfig::from_json(&[u8])` | Deserialize and validate JSON already in memory |
| `NodeConfig::validate(&self)` | Revalidate after a programmatic change |
| `StartupMode` | `Bootstrap` or `Join` |
| `Limits`, `Timing` | Typed resource limits and millisecond durations |
| `ConfigError` | `Read`, `Json` or `Invalid { field, reason }` |

All fields are required. Unknown fields, duplicate fields, duplicate voter IDs,
invalid enum values and wrong JSON types are rejected. Parse errors include
Serde's reason and JSON location; semantic errors identify the field and reason.
The loader reuses the shared `NodeId`, `LogIndex` and `Configuration` types.

Loading does not resolve DNS, open sockets, create directories, lock a data
directory or inspect/rewrite durable Raft state. Relative `data_dir` paths remain
relative to the process working directory, not to the configuration file. There
is no implicit environment-variable or `~` expansion. A path must be nonempty,
not whitespace-only and contain no NUL bytes. Directory accessibility and durable
identity checks belong to server startup.

## Identity, addresses and membership

- `cluster_id` and node IDs must not be empty or whitespace-only. IDs are not
  silently trimmed or rewritten.
- `listen_address` must be an IP socket address with a nonzero u16 port. Wildcard
  bind addresses such as `0.0.0.0:7001` and `[::]:7001` are allowed.
- Advertised and voter addresses must identify a concrete IPv4, bracketed IPv6
  or ASCII hostname with a nonzero port. Schemes, paths, whitespace and wildcard
  destinations are rejected. Hostname labels support letters, digits, hyphens and
  underscores; a trailing DNS dot is accepted.
- Endpoint comparisons normalize IP formatting, hostname case, a trailing DNS
  dot and decimal ports. DNS aliases are not resolved, so different names for the
  same machine cannot be detected here. The original configured strings remain
  unchanged.
- The initial configuration must have index 0 and exactly four voters with
  unique IDs and endpoint addresses. This is the bootstrap configuration, not the
  latest recovered or dynamically changed membership.
- In `bootstrap` mode, `node_id` must be one of those voters and its advertised
  endpoint must match the voter entry.
- In `join` mode, the new node's ID and endpoint must be distinct from the initial
  voters. Keep the same initial configuration and cluster ID as the existing
  nodes. Join mode alone does not grant voting rights.

Every process needs its own data directory. Validating one file cannot prove that
other nodes use identical cluster settings or distinct volumes; deployment and
startup must enforce those cross-process requirements. Staging deadlines and
connection limits are not part of the current schema and remain future work.

## Limits and timing

All numeric limits and durations must be positive. `max_frame_bytes` must fit the
u32 length prefix. The field measures JSON payload bytes, excluding the four-byte
prefix. `actor_channel_capacity` must not exceed Tokio's semaphore permit limit,
which bounds the storage worker's command and completion channels.

To avoid admitting payload limits that leave no space for their envelopes, this
loader uses the following conservative configuration policy:

```text
reserve = serialized initial configuration bytes + 4096
payload budget = max_frame_bytes - reserve
max_command_bytes <= payload budget
max_append_batch_bytes <= payload budget
4 * ceil(snapshot_chunk_bytes / 3) <= payload budget
```

The 4096-byte reserve is an implementation allowance for metadata, not a wire
format change or a mathematical bound on arbitrary future request IDs or snapshot
metadata. Actual serialized frames must still pass the transport codec's limit;
request admission and snapshot batching must enforce their own size bounds.
Arithmetic overflow is rejected rather than wrapped. A single entry may exceed
the append batch target while still fitting the frame, so the loader does not
require `max_command_bytes <= max_append_batch_bytes`.

The timeout relationship is:

```text
heartbeat_ms < election_min_ms < election_max_ms
```

RPC and client deadlines must be positive but are not otherwise coupled. These
checks validate settings; they do not implement timers, elections or retries.

## Tests

```sh
cargo test -p raft-runtime --test config --locked
cargo test -p raft-server --test config --locked
./scripts/check.sh
```

Coverage includes the existing example, filesystem errors, strict JSON schema,
duplicate identities/endpoints, bootstrap/join validation, IPv4/IPv6/DNS syntax,
resource budgets/base64 expansion/overflow, timing and the server's check-only
exit behavior. No Docker or running cluster is required.
