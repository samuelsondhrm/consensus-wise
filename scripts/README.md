# Project scripts

Run `./scripts/check.sh` for the same formatting, compilation, Clippy, test and
build checks used by CI. The script locates the repository root automatically
and stops at the first failure. It requires the pinned Rust toolchain.

## Compose integration

Build the image and run the integration scenario from the repository root.

```sh
docker compose -f deploy/compose.yaml build node-1
python3 scripts/compose_failover.py
python3 scripts/compose_kv.py
python3 scripts/compose_membership.py
```

The failover script creates its own Compose project and volumes, checks a real CLI
redirect, stops the current leader with SIGKILL, and waits for a quorum-backed
write by the replacement leader. It checks the returning node's apply index
and the voter configuration from actor logs. Failures include recent node logs
and request identities. The KV script uses separate simultaneous CLI sessions,
checks all six operations and diagnostics after quorum authority, and disconnects before reading a
reply. It waits for the original append to apply, retries its identity, then
checks that the value changed once. Each script removes its disposable project
and volumes.
The membership script adds the optional joiner while another removal is queued,
commits two writes during staging, and compares the leader's request log with
the joiner's redirected query. It removes the active leader and retries with
the same request key on the successor.

The snapshot script (`python3 scripts/compose_snapshot.py`) lowers
`snapshot_trigger_entries` through a temporary override, stops a follower while
the leader compacts, then checks that the follower installs the snapshot,
keeps the retry result and counts toward the quorum after the leader is killed.

Run the network scenario with the separate fault-tool image.

```sh
docker build -f deploy/Dockerfile.faults -t consensus-wise-faults:local .
python3 scripts/compose_partition.py
```

The partition test grants `NET_ADMIN` only to short-lived tooling containers.
It installs inbound and outbound TCP drops together in each affected disposable
node's network namespace. Filtering on one side is enough to cut both directions
without letting a higher-term RPC reach the isolated leader midway through setup.
The test checks all TCP paths, verifies read and write behavior under 2+2 and
3+1 splits, and checks suffix repair and restart after removing its rules.

For impairment rehearsal, use the same fault-tool image and provide a JSON
profile with a `source` string and `arguments` array. The array contains the
individual tokens that follow `netem` in the course command;
`deploy/netem-course.json` holds the profile from the course PDF.

```sh
python3 scripts/compose_netem.py --project consensus-wise on --profile-file deploy/netem-course.json
python3 scripts/compose_netem.py --project consensus-wise off
```

The command resolves each node's inter-node interface and measures ping
latency before and after applying the profile. It refuses to replace an
existing configured root qdisc and removes only the qdisc it installed.
Keep all four nodes running while you apply or remove the profile.

The named-node form is for the PIC4 rehearsal override, whose gated services
include node-1 through node-6. `--rehearsal` adds that Compose file and enables
the `joiners` profile; it requires `REHEARSAL_GATE_DIR` to point to an existing
absolute, per-run directory. Each container mounts that directory read-only;
the host runner owns marker creation/removal. `show` prints qdisc counters
without changing them.
For one selected node, supply a peer so the helper can resolve the right
network interface. Release that node's `$REHEARSAL_GATE_DIR/node-N.ready`
marker only after `on` succeeds and the reported `tc` output is captured.

```sh
PROJECT=pic4-local
mkdir -p /tmp/opencode
export REHEARSAL_GATE_DIR="$(mktemp -d "/tmp/opencode/$PROJECT-gates.XXXXXX")"
python3 scripts/compose_netem.py --project "$PROJECT" --rehearsal show --nodes node-1 --peer node-2
python3 scripts/compose_netem.py --project "$PROJECT" --rehearsal on --nodes node-5 --peer node-1 \
  --profile-file deploy/netem-course.json
python3 scripts/compose_netem.py --project "$PROJECT" --rehearsal off --nodes node-5 --peer node-1
```

Remove a ready marker before stopping/restarting its node; after `start`, install
and verify the qdisc before touching the marker again. The command prints
targeted qdisc stats before verification/automatic rollback; tee from command
start. For `off`, select only still-running nodes with installed qdiscs. A
stopped/removed peer is optional for cleanup; the helper falls back to the
selected node's default-route interface. Capture full logs and fault evidence
before cleanup, then remove the per-run directory once the project is down.
See [the PIC4 runbook](../docs/demo.md) for the
complete sequence, order, expected results, external runner invocation, and
project-scoped `down --volumes` cleanup.

## GitLab runner

The workspace job always runs `./scripts/check.sh`. Enable the image job
with the `RAFT_DOCKER_CI=1` CI variable once a runner tagged `linux` and
`docker` exposes a working Docker daemon to jobs. It renders Compose and
builds the local image. Run the network scenario locally or on a Docker
runner configured for its network namespace and capability requirements.
[GitLab Docker builds](https://docs.gitlab.com/ci/docker/using_docker_build/)
