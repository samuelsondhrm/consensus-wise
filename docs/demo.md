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

## PIC4 impairment rehearsal

Use a new project name and clean volumes. This config is deliberately an
override: ordinary `compose.yaml` startup remains unchanged. It gives all six
identities 8-15 s election timing, 3 s RPC timeout, and 35 s server client
deadline. Always pass `--timeout-ms 45000` to `raft-cli`: its 10 s default is a
separate end-to-end deadline covering every redirect.

The rehearsal entrypoint waits for `$REHEARSAL_GATE_DIR/node-N.ready` before
running `raft-server`. The override requires `REHEARSAL_GATE_DIR`; set it to a
unique absolute directory per project. Its bind mount is read-only in every
container, so only the host runner can release a node. Thus initial nodes,
restarts, and joiners cannot begin Raft participation until the impairment
helper has installed and checked that node's qdisc. For a new local run:

```sh
PROJECT=pic4-$(date +%Y%m%d-%H%M%S)
mkdir -p /tmp/opencode
export REHEARSAL_GATE_DIR="$(mktemp -d "/tmp/opencode/$PROJECT-gates.XXXXXX")"
case "$REHEARSAL_GATE_DIR" in /*) ;; *) echo 'REHEARSAL_GATE_DIR must be absolute' >&2; exit 2;; esac
rm -f "$REHEARSAL_GATE_DIR"/node-{1,2,3,4,5,6}.ready
docker compose -p "$PROJECT" --profile joiners -f deploy/compose.yaml \
  -f deploy/compose.rehearsal.yaml config
docker compose -p "$PROJECT" --profile joiners -f deploy/compose.yaml \
  -f deploy/compose.rehearsal.yaml up -d node-1 node-2 node-3 node-4
```

For concurrent projects, create and export a different gate directory per
project; never share readiness markers between Compose projects.

Build the fault toolbox separately if it is not already available. Capture all
commands/output in the external one-off runner's transcript (`tee`); do not put
that runner or evidence in Git. `compose_netem.py on` reports the pre-profile
and impaired ping plus the active qdisc. For all four initial nodes:

```sh
docker build -f deploy/Dockerfile.faults -t consensus-wise-faults:local . &&
python3 scripts/compose_netem.py --project "$PROJECT" --rehearsal on \
  --profile-file deploy/netem-course.json &&
  touch "$REHEARSAL_GATE_DIR"/node-{1,2,3,4}.ready
```

Only after every qdisc is verified, release those four gates. Show `git status
--short`, `git log -5 --oneline`, [architecture](architecture.md), container
status, startup/election/heartbeat logs, qdisc and measured RTT. Use the
separate client container/session, show ping, the leader set/append/get and
follower redirects, then the ruby and ayumu sessions concurrently (preserve
each session's order). Include `--timeout-ms 45000` on every CLI invocation.
The initial course sequence and expected outputs are in
[course fixtures](../tests/fixtures/README.md).

When killing the elected leader, first remove its ready marker, then kill it.
After the three-node successor and the five required successful operations,
start the same Compose service so it retains identity and volume. Keep this
order before restart: `strln 1`, `strln 2`, `del 1`, `append 2 TE`,
`append 2 R`. Both lengths must be `3`; delete returns `ABC`. Immediately
before `start`, remove the old marker; after `start`, apply and verify netem on
that single node, capture RTT and `tc -s qdisc`, and only then recreate its
marker. Confirm catch-up/profile; then perform `set 3 ""`, `append 3 UwU`,
`append 4 Onii-Chan`, and `append 4 Daisuki`. Through the returning node verify
key 2=`SISTER`, key 3=`UwU`, key 4=`Onii-ChanDaisuki`; show leader
`request-log`.

Set `OLD_LEADER` to the elected service shown in the logs, then kill it:

```sh
OLD_LEADER=${OLD_LEADER:?set former leader, e.g. node-2}
dc=(docker compose -p "$PROJECT" --profile joiners --profile tools \
  -f deploy/compose.yaml -f deploy/compose.rehearsal.yaml)
rm -f "$REHEARSAL_GATE_DIR/$OLD_LEADER.ready" &&
  "${dc[@]}" kill -s SIGKILL "$OLD_LEADER"
```

Show the election on the three survivors. Set `LEADER` to the successor and
run the five operations sequentially, keeping each result:

```sh
LEADER=${LEADER:?set elected successor, e.g. node-3}
LEADER_ADDR="${LEADER}:7000"
SESSION=course-a5.json
"${dc[@]}" run --rm -T client --node "$LEADER_ADDR" --timeout-ms 45000 --session "$SESSION" execute strln 1
"${dc[@]}" run --rm -T client --node "$LEADER_ADDR" --timeout-ms 45000 --session "$SESSION" execute strln 2
"${dc[@]}" run --rm -T client --node "$LEADER_ADDR" --timeout-ms 45000 --session "$SESSION" execute del 1
"${dc[@]}" run --rm -T client --node "$LEADER_ADDR" --timeout-ms 45000 --session "$SESSION" execute append 2 TE
"${dc[@]}" run --rm -T client --node "$LEADER_ADDR" --timeout-ms 45000 --session "$SESSION" execute append 2 R
```

After all five operations succeed, restart the same service, retaining its
identity and named volume. The successor is the running peer for verification:

```sh
rm -f "$REHEARSAL_GATE_DIR/$OLD_LEADER.ready" &&
"${dc[@]}" start "$OLD_LEADER" &&
python3 scripts/compose_netem.py --project "$PROJECT" --rehearsal on \
  --nodes "$OLD_LEADER" --peer "$LEADER" --profile-file deploy/netem-course.json &&
  touch "$REHEARSAL_GATE_DIR/$OLD_LEADER.ready"
```

Use the same closed-gate order for both membership joiners. Start node-5 with
the four-voter initial configuration, apply netem targeted to it, record the
qdisc/RTT, then release its marker and add it as a member. Verify catch-up;
query `request-log` through the joiner (show the redirect) and directly via
leader. Later remove one member and start node-6 as a different joiner; install
and verify its qdisc before releasing it. While staging continues, submit
`set crocodilo bombardino` and `set tung-tung-tung sahur` without waiting for
synchronization. Once complete, show both request-log routes again. Do not
count container creation as membership change.

For each joiner, start it while gated, apply and verify netem, then release its
marker. Use `node-5` first, and `node-6` later after removal:

```sh
JOINER=node-5
rm -f "$REHEARSAL_GATE_DIR/$JOINER.ready" &&
"${dc[@]}" up -d "$JOINER" &&
python3 scripts/compose_netem.py --project "$PROJECT" --rehearsal on \
  --nodes "$JOINER" --peer "$LEADER" --profile-file deploy/netem-course.json &&
  touch "$REHEARSAL_GATE_DIR/$JOINER.ready"
```

The named-node helper commands (select a peer for a single node) are:

```sh
python3 scripts/compose_netem.py --project "$PROJECT" --rehearsal show --nodes node-1 --peer node-2
python3 scripts/compose_netem.py --project "$PROJECT" --rehearsal on --nodes node-5 --peer node-1 \
  --profile-file deploy/netem-course.json
```

The helper validates that `REHEARSAL_GATE_DIR` is set to an existing absolute
directory for every `--rehearsal` command. Its `--nodes` arguments follow the
operation, as shown above. For cleanup, include only currently running nodes
that still have rehearsal qdiscs; if a chosen peer has been stopped/removed,
`off` falls back to that node's default-route interface instead of requiring
the peer container to be running.

For every phase retain the RTT and `tc -s qdisc` output, timestamped full
Compose logs, and each operation's command/status in the external transcript.
At a failure, save those artifacts before any cleanup; keep the affected gate
closed. `compose_netem.py off` removes only its `2f01:` qdisc, and must be
called on every node where it was installed. Only after evidence is saved:

`on` prints and flushes targeted `tc -s qdisc show dev <interface>` output
immediately after install and before checking the qdisc or its safe rollback.
Keep the runner transcript attached from command start so failed verification
evidence is not lost.

```sh
docker compose -p "$PROJECT" --profile joiners -f deploy/compose.yaml \
  -f deploy/compose.rehearsal.yaml logs --timestamps --no-color >"/tmp/$PROJECT-compose.log" 2>&1
python3 scripts/compose_netem.py --project "$PROJECT" --rehearsal off --nodes node-1 node-2 node-3 node-4 node-5 node-6
docker compose -p "$PROJECT" --profile joiners -f deploy/compose.yaml \
  -f deploy/compose.rehearsal.yaml down --volumes --remove-orphans
rm -f "$REHEARSAL_GATE_DIR"/node-{1,2,3,4,5,6}.ready
rm -rf "$REHEARSAL_GATE_DIR"
```

Never run `down --volumes` against a normal/persistent project. Docker Desktop
on WSL2 lacks netem; on Windows use the `deploy/local` configs and course
clumsy settings instead.

## Bonus, separate from the official sequence

1. Show the atomic-transaction fixture. Stop one follower, write more than
   `limits.snapshot_trigger_entries` entries, restart it and show it catching
   up through a snapshot after compaction; verify KV and dedup after restart.
2. Remove fault rules and stop the cluster. Repeat from a clean checkout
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
