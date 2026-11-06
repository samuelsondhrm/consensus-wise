# KV state machine and client (PIC3)

Status: S1. Implemented: `KvStateMachine` (`crates/kv-state-machine/src/lib.rs`) and
the CLI grammar and output (`apps/cli/src/main.rs`). Not built yet: the
request-result cache, the session file, and redirect following.

## Operations

| Operation          | Result                   | Missing key           |
| ------------------ | ------------------------ | --------------------- |
| `ping`             | `Pong`                   |                       |
| `get key`          | `Value(current)`         | `Value("")`           |
| `set key value`    | `Ok`, overwrites         |                       |
| `strln key`        | `Length(n)`              | `Length(0)`           |
| `del key`          | `Value(previous)`        | `Value("")`           |
| `append key value` | `Ok`                     | creates the key       |

`strln` counts Unicode scalar values (`chars().count()`), not bytes. `strlen` is
accepted as an input alias and never encoded. Empty keys and values are valid.

## Validation

`StateMachine::validate(command, limits)` runs before proposal, and a rejected
command never enters the log. Limits come from `CommandLimits`:

- a transaction holds 1 to `max_transaction_operations` (default 256) operations,
  Ping included;
- the `serde_json` encoding of the `ClientCommand` is at most `max_payload_bytes`
  (default 262,144). The `RequestKey` is not counted.

## Apply

`apply(index, payload)` accepts only `last_applied + 1`. A gap or a replayed index
returns `ApplyError::OutOfOrder` without changing state.

| Payload               | Effect                                      | Result                        |
| --------------------- | ------------------------------------------- | ----------------------------- |
| `Noop`                | none                                        | `ApplyResult::Noop`           |
| `Client` single       | one operation                               | `Client(Single(..))`          |
| `Client` transaction  | operations in order, each sees earlier ones | `Client(Transaction([..]))`   |
| `ConfigChange`        | KV untouched; membership belongs to core    | `Configuration(resulting)`    |

A transaction is applied in place, not on a copy. No operation can fail once a
command has passed validation, and `apply` holds `&mut self`, so no read or
snapshot can observe a partial batch.

`query(operation)` serves Ping, Get and Strln without changing state and rejects
mutating operations. The runtime calls it only after the read authority barrier.

## Errors for the runtime

These types are local to kv-state-machine; `raft-types` is unchanged. The handling
column is a proposal for PIC4 and needs sign-off.

| Type              | Meaning                                    | Proposed runtime handling                          |
| ----------------- | ------------------------------------------ | -------------------------------------------------- |
| `ValidationError` | command rejected, never proposed           | `invalid_request`, outcome `not_submitted`         |
| `ApplyError`      | entry not applied; invariant broken        | stop the node (`StopNode`), never reply success    |
| `RestoreError`    | snapshot rejected; current state unchanged | failed `SnapshotInstalled`, keep the old state     |

Each type also has an `Unsupported` variant used only by `UnavailableStateMachine`.

## Snapshot payload

The byte format and checksum rules are in [storage.md](storage.md#proposed-handoffs-need-sign-off).
`export_snapshot` returns `last_applied`, the sorted `values` map and the dedup records
sorted by `RequestKey`. `RequestKey` orders by `client_id`, then `request_id` as text,
so `"10"` sorts before `"2"`; the order is deterministic, not numeric.

`restore_snapshot` validates the whole snapshot before replacing state. It rejects a
`last_applied` below the current one, a repeated `RequestKey`, and a record whose key
differs from its payload key (or whose payload is `Noop`). A snapshot at the current
index is accepted; dropping redundant snapshots is the core's decision.

## Retry deduplication (not built)

`apply` does not consult the dedup records yet, so a retried mutation would run
twice. `apply` must not be wired to the log until the cache exists. The planned
behavior follows the contract: identical key and payload return the stored
result, the same key with a different payload is `request_conflict`, and standalone
reads and Ping are never cached. Restored records are kept, so snapshots from other
nodes stay complete.

## CLI

```sh
raft-cli --node HOST:PORT [--node HOST:PORT ...] [--timeout-ms 10000] \
         [--client-id ID --request-id N] COMMAND
```

| Command                                        | Request          | Needs identity |
| ---------------------------------------------- | ---------------- | -------------- |
| `execute ping\|get\|set\|strln\|del\|append ...` | `execute`        | yes            |
| `transaction --file FILE`                      | `execute`        | yes            |
| `request-log [--from N] [--limit N]`           | `request_log`    | no             |
| `member add NODE_ID ADDRESS`                   | `add_member`     | yes            |
| `member remove NODE_ID`                        | `remove_member`  | yes            |
| `cluster-status`                               | `cluster_status` | no             |

A transaction file is `{"operations": [OP, ...]}` using the wire operation JSON;
unknown fields are rejected. Values starting with `-` are accepted as values.

Results go to stdout, one line per operation: `PONG`, `OK`, a JSON-quoted string
(an empty value prints `""`), or an integer. Other successful responses print as
JSON. Diagnostics, `not_leader` hints and errors go to stderr. Exit codes: 0 only for
an applied result, 1 for a request failure or unknown outcome, 2 for invalid
arguments.

Seeds are tried in order under one total deadline that is never reset. A
`not_leader` reply is reported, not followed, until the redirect loop exists.

## Client identity

Today `--client-id` and `--request-id` are required for every request that carries a
`RequestKey`. They must be passed together, and `--request-id` is a decimal u64.

Planned session file (not built), selected with `--session PATH`:

- holds the `client_id` and the next `request_id`, created on first use;
- allocation takes an exclusive file lock, increments, and writes back before sending;
- two concurrent CLI processes use distinct session files, and therefore distinct
  client IDs; sharing one file serializes allocation but never reuses a number;
- the same `RequestKey` is kept across redirects, reconnects and timeouts. To resume
  an uncertain request, pass the reported `--client-id` and `--request-id` again.

## Fixtures

`tests/fixtures/kv-oracle.json` is an ordered list of canonical commands with the
result each produces when applied in sequence to an empty state machine. It covers
the assignment sequence (`ABC`, `SISTER`, `UwU`), missing keys, empty values,
Unicode and transactions. `crates/kv-state-machine/tests/oracle.rs` checks that the
JSON is canonical and that `apply` and `query` produce each result.
