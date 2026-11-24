# Run the four-node Raft cluster

Run these commands from the repository root with Docker Engine and Compose.

```sh
docker compose -f deploy/compose.yaml config --quiet
docker compose -f deploy/compose.yaml build node-1
docker compose -f deploy/compose.yaml up -d
docker compose -f deploy/compose.yaml ps
docker compose -f deploy/compose.yaml logs --tail=30
```

The multi-stage build packages `raft-server` and `raft-cli` in one image. The
servers use the DNS names `node-1` through `node-4` on port `7000` inside the
Compose network. Each has its own read-only config and named data volume.
All four start with the same voter list and need three votes for a majority.
The server ports are internal to the Compose network.

Run the client in a separate, disposable container on that network.
Wait for the first committed write to confirm readiness. During election,
the client may need to run again with the same printed request key.

```sh
docker compose -f deploy/compose.yaml run --rm -T client \
  --session ruby.json \
  --node node-1:7000 --node node-2:7000 --node node-3:7000 --node node-4:7000 \
  execute set ruby red
```

The expected reply is `OK`. If the first node is a follower with a known
leader, stderr shows the destination of the redirect. For a concurrent
client, use `--session ayumu.json`. The `client-sessions` volume keeps both
files across invocations. To retry an uncertain result, rerun the same
operation with the `--client-id` and `--request-id` printed on stderr. The
client also has the repository fixtures mounted read-only at `/fixtures`.

The servers accept writes, transactions, quorum-authorized standalone reads,
and diagnostics.

## Optional joiner

Start the extra server in explicit `join` mode with its own data volume.
Its identity and address are `node-5` and `node-5:7000`. It shares the
cluster ID and initial four-voter configuration with the other servers.

```sh
docker compose -f deploy/compose.yaml up -d node-5
docker compose -f deploy/compose.yaml logs node-5
docker compose -f deploy/compose.yaml restart node-5
```

Starting the container does not change the voter set. Add the joiner explicitly
from a separate client, then verify that a log query through it redirects to
the leader:

```sh
docker compose -f deploy/compose.yaml run --rm -T client \
  --node node-1:7000 --node node-2:7000 --node node-3:7000 --node node-4:7000 \
  member add node-5 node-5:7000
docker compose -f deploy/compose.yaml run --rm -T client \
  --node node-5:7000 request-log --limit 10
```

Wait for catch-up if the joiner has not learned the leader hint yet. Membership
replies contain the committed configuration. A stopped or restarted voter keeps
its identity and membership. To remove a voter, use `member remove NODE_ID`;
if removing the leader interrupts the reply, retry with the printed request key.

The joiner smoke test covers startup without admission. The membership scenario
also covers serialized add/remove under writes, the joiner's redirect, and
leader removal followed by retry on the new leader.

```sh
python3 scripts/compose_joiner.py
python3 scripts/compose_membership.py
```

Include `--profile joiners` in `docker compose ... down` to remove the
optional server along with the rest of the cluster while keeping volumes.

## Restart and stop

Restart a node with its existing data volume.

```sh
docker compose -f deploy/compose.yaml restart node-1
```

Stop the deployment while keeping the volumes for the next start.

```sh
docker compose -f deploy/compose.yaml down
```

## Optional local dashboards

```sh
docker compose -f deploy/compose.yaml --profile dashboards up -d portainer dozzle
```

Portainer is available on `https://127.0.0.1:9443` and Dozzle on
`http://127.0.0.1:8080`. Set `PORTAINER_PORT` or `DOZZLE_PORT` before starting
the services to use another local port. Portainer uses a self-signed
certificate on first launch and asks for initial admin setup. Its Docker
socket access grants control of the Docker daemon. Dozzle mounts the socket
read-only, uses the current Compose project as a log filter, and leaves
container actions and shell access disabled. The socket can expose data
about Docker containers to the dashboard process.

CLI operations are also available through `docker compose -f deploy/compose.yaml
ps`, `logs`, `stop`, and `start`. To select human-readable server logs, set
`RAFT_LOG_FORMAT=human` when starting the servers. The default JSON format
is required by the automated Compose scenarios. Include
`--profile dashboards` on `down` when dashboards are running. See
[Portainer setup](https://docs.portainer.io/start/install-ce/server/docker/linux)
and [Dozzle setup](https://dozzle.dev/guide/getting-started).
