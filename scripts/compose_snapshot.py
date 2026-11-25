#!/usr/bin/env python3
"""Catch up a stopped follower through InstallSnapshot after the leader compacts."""

import json
from pathlib import Path
import tempfile

from compose_scenario import NODES, ROOT, cluster, wait_for


TRIGGER = 8
WRITES = 3 * TRIGGER


def low_trigger_override(directory):
    services = {}
    for node in NODES:
        config = json.loads((ROOT / f"deploy/configs/{node}.json").read_text())
        config["limits"]["snapshot_trigger_entries"] = TRIGGER
        path = Path(directory) / f"{node}.json"
        path.write_text(json.dumps(config))
        services[node] = {"volumes": [{
            "type": "bind", "source": str(path), "target": "/etc/raft/node.json", "read_only": True,
        }]}
    override = Path(directory) / "compose.override.json"
    override.write_text(json.dumps({"services": services}))
    return override


def snapshot(compose, node, publication, beyond):
    record = wait_for(f"{node} to {publication} a snapshot beyond index {beyond}", lambda remaining: next((
        record for record in compose.records(node, remaining)
        if record["event"] == "snapshot_completed" and record["publication"] == publication
        and record["last_included_index"] > beyond
    ), None))
    if record["error"]:
        raise RuntimeError(f"{node} failed to {publication} a snapshot: {record['error']}")
    return record["last_included_index"]


def write(compose, request_id, operation, seeds=NODES):
    if compose.write(request_id, operation, seeds) != "OK":
        raise RuntimeError(f"Write {request_id} did not return OK")


def counter(compose, seeds):
    reply = compose.cli(("execute", "get", "counter"), seeds)
    if reply.returncode != 0:
        raise RuntimeError(f"Read failed: {reply.stderr}")
    return json.loads(reply.stdout)


def main():
    with tempfile.TemporaryDirectory() as directory, cluster(
            "snapshot", overrides=(low_trigger_override(directory),)) as compose:
        write(compose, 1, ("set", "counter", ""))
        leader, stopped_at, _ = compose.leader_for(1)
        lagging = next(node for node in NODES if node != leader)
        compose.run("stop", lagging)
        print(f"{lagging} stopped at index {stopped_at or 0}; writing {WRITES} entries")

        for request_id in range(2, WRITES + 2):
            write(compose, request_id, ("append", "counter", "x"), (leader,))
        compacted = snapshot(compose, leader, "create", stopped_at + TRIGGER)
        print(f"{leader} compacted its log through index {compacted}")

        compose.run("start", lagging)
        installed = snapshot(compose, lagging, "install", stopped_at)
        write(compose, WRITES + 2, ("set", "after-install", "yes"), (leader,))
        index, _ = wait_for(f"{lagging} to apply the post-install write",
                            lambda remaining: compose.applied(lagging, WRITES + 2, remaining))
        print(f"{lagging} installed a snapshot through index {installed}, then applied index {index}")

        write(compose, 2, ("append", "counter", "x"), (leader,))
        if counter(compose, (leader,)) != "x" * WRITES:
            raise RuntimeError("Retrying a compacted request applied it again")
        print("Retrying the compacted append returned its original result")

        compose.run("kill", "-s", "SIGKILL", leader)
        survivors = tuple(node for node in NODES if node != leader)
        write(compose, WRITES + 3, ("append", "counter", "!"), survivors)
        wait_for(f"{lagging} to apply a write that needs its vote in the quorum",
                 lambda remaining: compose.applied(lagging, WRITES + 3, remaining))
        if counter(compose, survivors) != "x" * WRITES + "!":
            raise RuntimeError("The surviving quorum lost compacted KV state")
        print(f"{leader} killed; the quorum including {lagging} committed on the compacted state")


if __name__ == "__main__":
    main()
