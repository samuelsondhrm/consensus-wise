# Rehearse the Raft KV demonstration

Run from a clean checkout with the pinned Rust toolchain, Python 3,
and Docker Engine with Compose. Use the same Git revision for the build
and the rehearsal. Start with `git status --short` and `git log -5 --oneline`,
then show the core, actor, storage worker and client connections in the
[architecture](architecture.md).

## Rehearse the available system

```sh
./scripts/check.sh
docker compose -f deploy/compose.yaml build node-1
python3 scripts/compose_failover.py
python3 scripts/compose_kv.py
docker build -f deploy/Dockerfile.faults -t consensus-wise-faults:local .
python3 scripts/compose_partition.py
python3 scripts/compose_membership.py
```

These scripts create temporary networks and volumes. The failover script
identifies the actual leader from apply events, kills it, and checks the
former leader reuses its volume and applies the same index after restarting.
The KV script uses two concurrent client sessions, checks transaction results
and uses the original request key to retry after socket close. The partition
script checks connectivity, writes and convergence. The membership script
checks that writes continue during staging, then compares leader and joiner
log queries and retries leader removal. Keep the output and tested revision.

To observe a persistent demo cluster interactively, follow the
[deployment guide](../deploy/README.md). Use the optional dashboards or
`docker compose -f deploy/compose.yaml logs -f` to follow actor events.
Show a committed write on a follower seed and point out the CLI redirect.
Apply logs identify the term, leader, configuration and the index delivered
to the state machine. Capture the client identity from stderr before any
retry. Use separate `--session` paths for the two concurrent clients.

## Finish the course sequence as the dependencies land

1. Start four servers and an independent client. Apply the course impairment
   profile (`deploy/netem-course.json`) and capture the qdisc plus latency
   measurements. Docker Desktop on WSL2 lacks netem; on Windows, run the
   `deploy/local` configs natively on localhost with the course clumsy settings.
2. Show the heartbeat and leader. Run ping
   and the leader set/append/get sequence. Start reads from followers so the
   CLI demonstrates redirects. Use [course fixtures](../tests/fixtures/README.md)
   for operation arguments and expected output.
3. Run the ruby and ayumu clients concurrently, preserving each session's
   order. Verify the resulting values through follower seeds.
4. Kill the elected leader. Show the remaining three elect a successor,
   then continue with length, delete, and append. Bring the old node back
   with the same identity and volume. Show it catch up, then run the keys
   3/4 sequence and inspect the leader's `request-log`.
5. Start the joiner with the same initial voter list and add it. Query the log
   through the joiner and leader. Run concurrent remove/add requests and the
   two writes from the course sequence. Confirm that membership changes commit
   one at a time while writes proceed.
6. Show the atomic-transaction fixture. Stop one follower, write more than
   `limits.snapshot_trigger_entries` entries, restart it and show it catching
   up through a snapshot after compaction; verify KV and dedup after restart.
7. Remove fault rules and stop the cluster. Repeat from a clean checkout
   with the other team members before final sign-off.

Normal shutdown or restart keeps data.

```sh
docker compose -f deploy/compose.yaml --profile dashboards down
```

Use a new Compose project name for an independent rehearsal. Delete volumes
only for an explicit reset of that rehearsal project.

## Run the demonstration natively on Windows

Docker Desktop's WSL2 kernel has no netem, so the course allows localhost
with clumsy instead. Build once with `cargo build --release --locked`, then
start clumsy as Administrator with the course settings: filter
`outbound and loopback`, lag 100 ms, drop 5%, duplicate count 2 at 2%,
out of order 8%, all inbound and outbound. Show the delay with
`ping 127.0.0.1` before starting the servers.
The `deploy/local` configs use longer timing (5-10 s election, 4 s RPC
timeout; the core sends heartbeats every 200 ms regardless of `heartbeat_ms`) because every RPC opens a new TCP connection and the impaired
loopback adds about 250-700 ms per round trip. A request may still report an
unknown outcome; rerun it with the printed `--client-id` and `--request-id`.

Open one PowerShell terminal per server in the repository root:

```powershell
$env:RAFT_LOG_FORMAT = "human"
.\target\release\raft-server.exe --config deploy/local/node-1.json
```

Use `node-2` through `node-4` in the other terminals; `node-5` and `node-6`
start in join mode for the membership steps. Run the client from a separate
terminal and stop a server with Ctrl+C in its own terminal:

```powershell
.\target\release\raft-cli.exe --node 127.0.0.1:7001 --node 127.0.0.1:7002 execute ping
.\target\release\raft-cli.exe --node 127.0.0.1:7001 member add node-5 127.0.0.1:7005
```

`python scripts/local_demo.py` runs the whole course sequence unattended on
the same configs and reports each step. It wipes `data/local`; for a clean
manual run, delete that directory first.
