#!/usr/bin/env python3
"""Verify write availability and healing across actual container partitions."""

from contextlib import contextmanager
from itertools import permutations
import json
import subprocess

from compose_scenario import NODES, ROOT, cluster, wait_for


TOOLS = "consensus-wise-faults:local"
CHAIN = "RAFT_TEST_PARTITION"


def call(*args, check=True):
    result = subprocess.run(args, cwd=ROOT, capture_output=True, text=True, timeout=15)
    if check and result.returncode:
        raise RuntimeError(f"{' '.join(args)} failed\n{result.stderr}")
    return result


def endpoints(compose):
    result = {}
    for node in NODES:
        container = compose.run("ps", "-q", node).stdout.strip()
        settings = json.loads(call("docker", "inspect", container).stdout)[0]["NetworkSettings"]
        address = settings["Networks"][f"{compose.project}_default"]["IPAddress"]
        result[node] = (container, address)
    return result


def tool(container, *args, net_admin=False):
    capabilities = ("--cap-add", "NET_ADMIN") if net_admin else ()
    return call(
        "docker", "run", "--rm", "--network", f"container:{container}",
        "--cap-drop", "ALL", *capabilities, TOOLS, *args, check=False,
    )


def probe_connections(nodes, left, right):
    for src, dest in permutations(nodes, 2):
        result = tool(nodes[src][0], "nc", "-vz", "-w", "1", nodes[dest][1], "7000")
        opposed = (src in left and dest in right) or (src in right and dest in left)
        if opposed:
            if result.returncode != 1 or "timed out" not in result.stderr:
                raise RuntimeError(f"Expected a dropped TCP connection {src} -> {dest}: {result.stderr}")
        elif result.returncode != 0:
            raise RuntimeError(f"Expected an open TCP connection {src} -> {dest}: {result.stderr}")


@contextmanager
def partition(nodes, left, right):
    modified = []
    try:
        ips = [nodes[node][1] for node in left]
        # Cut both directions on one side so the isolated leader cannot see a newer term mid-setup.
        for node in right:
            container = nodes[node][0]
            modified.append(container)
            result = tool(
                container, "sh", "-ec", f'''
{{
    printf '%s\\n' '*filter' ':{CHAIN} - [0:0]'
    for peer in "$@"; do
        printf '%s\\n' "-A {CHAIN} -p tcp -s $peer -j DROP" "-A {CHAIN} -p tcp -d $peer -j DROP"
    done
    printf '%s\\n' '-I INPUT -j {CHAIN}' '-I OUTPUT -j {CHAIN}' COMMIT
}} | iptables-restore --noflush
''',
                "partition-on", *ips, net_admin=True,
            )
            if result.returncode != 0:
                raise RuntimeError(f"Cannot partition {node}: {result.stderr}")
        probe_connections(nodes, left, right)
        yield
    finally:
        failures = []
        for container in modified:
            result = tool(
                container, "sh", "-ec", f'''
for hook in INPUT OUTPUT; do
    if iptables -w 1 -C "$hook" -j {CHAIN} 2>/dev/null; then
        iptables -w 1 -D "$hook" -j {CHAIN}
    fi
done
if iptables -w 1 -S {CHAIN} >/dev/null 2>&1; then
    iptables -w 1 -F {CHAIN}
    iptables -w 1 -X {CHAIN}
fi
''',
                net_admin=True,
            )
            if result.returncode:
                failures.append(result.stderr)
        if failures:
            raise RuntimeError(f"Could not remove partition rules: {failures}")


def assert_no_commit(compose, nodes, request_id, key="partition-probe"):
    # Send directly to each target. A client redirect could otherwise escape
    # the minority and complete the request on the majority.
    for node in nodes:
        response = compose.direct_write(node, request_id, key, f"value-{request_id}")
        if response and response["status"] == "ok":
            raise RuntimeError(f"{node} committed {compose.project}/{request_id} without a quorum")
        if compose.applied(node, request_id, 5):
            raise RuntimeError(f"{node} logged application of {compose.project}/{request_id}")
        read = compose.direct_read(node)
        if read and read["status"] == "ok":
            raise RuntimeError(f"{node} served a read without fresh quorum authority")


def wait_for_all_applied(compose, request_id):
    _, index, _ = compose.leader_for(request_id)
    for node in NODES:
        wait_for(f"{node} to apply request {request_id} at index {index}",
                 lambda remaining: compose.applied(node, request_id, remaining, index))
    return index


def heal(compose, nodes, request_id):
    probe_connections(nodes, NODES, ())
    if compose.write(request_id, ("set", "partition-probe", f"healed-{request_id}")) != "OK":
        raise RuntimeError("Cluster did not commit a write after healing")
    return wait_for_all_applied(compose, request_id)


def durable_batch(compose, node, index, truncate_from, remaining, term=None):
    submissions = set()
    for record in compose.records(node, remaining):
        if (record["event"] == "storage_submitted" and record["first_index"] == index
                and record["truncate_from"] == truncate_from and record["entry_count"] > 0
                and (term is None or record["term"] == term)):
            submissions.add(record["effect_id"])
        if (record["event"] == "storage_completed" and record["effect_id"] in submissions
                and record["error"] is None and record["durable_log_end"] >= index):
            return record
    return None


def assert_replacement(compose, seeds, index, old_term):
    reply = compose.cli(("--session", "repair.json", "request-log", "--from", str(index),
                         "--limit", "1"), seeds)
    lines = reply.stdout.splitlines()
    if reply.returncode or len(lines) < 2:
        raise RuntimeError(f"Cannot verify the replacement at index {index}: {reply.stdout}{reply.stderr}")
    entry = lines[1]
    logged_index, term, state, _ = entry.split(maxsplit=3)
    if int(logged_index) != index or int(term.removeprefix("t")) <= old_term or state != "committed":
        raise RuntimeError(f"Expected a committed replacement in a newer term at index {index}: {entry}")


def main():
    call("docker", "image", "inspect", TOOLS)
    with cluster("partition") as compose:
        if compose.write(1, ("set", "ready", "yes")) != "OK":
            raise RuntimeError("Initial write did not succeed")
        leader, _, _ = compose.leader_for(1)
        control = compose.direct_write(leader, 2, "partition-probe", "before-split")
        if not control or control["status"] != "ok":
            raise RuntimeError("Direct write control did not commit before partitioning")
        nodes = endpoints(compose)
        with partition(nodes, NODES[:2], NODES[2:]):
            assert_no_commit(compose, NODES, 3)
            print("2+2: cross-side connections dropped; neither side completed reads or writes")
        suffix_index = heal(compose, nodes, 4) + 1

        leader, _, original = compose.leader_for(4)
        majority = tuple(node for node in NODES if node != leader)
        with partition(nodes, majority, (leader,)):
            assert_no_commit(compose, (leader,), 5, key="minority-only")
            wait_for(
                f"{leader} to persist minority request {compose.project}/5 at index {suffix_index}",
                lambda remaining: durable_batch(compose, leader, suffix_index, None, remaining,
                                                term=original["term"]),
            )
            if compose.write(6, ("set", "partition-probe", "majority"), majority) != "OK":
                raise RuntimeError("The three-voter side could not progress")
            majority_leader, _, _ = compose.leader_for(6, majority)
            read = compose.direct_read(majority_leader)
            if not read or read["status"] != "ok":
                raise RuntimeError("The majority leader could not confirm a read")
            assert_replacement(compose, majority, suffix_index, original["term"])
            print("3+1: the majority read and wrote; the isolated leader could not")
        heal(compose, nodes, 7)
        wait_for(
            f"{leader} to durably replace its suffix from index {suffix_index}",
            lambda remaining: durable_batch(compose, leader, suffix_index, suffix_index, remaining),
        )
        compose.run("kill", "-s", "SIGKILL", leader)
        compose.run("start", leader)
        if compose.write(8, ("set", "partition-probe", "restarted"), majority) != "OK":
            raise RuntimeError("Cluster did not commit a write after the repaired node restarted")
        wait_for_all_applied(compose, 8)
        assert_replacement(compose, (leader,), suffix_index, original["term"])
        reply = compose.cli(("--session", "repair.json", "execute", "get", "minority-only"), (leader,))
        if reply.returncode or reply.stdout.strip() != '\"\"' or compose.applied(leader, 5, 5):
            raise RuntimeError(f"Minority request {compose.project}/5 became visible after repair")
        print(f"{leader} replaced its uncommitted entry at index {suffix_index}, then restarted"
              " and caught up from the same volume; the minority write never applied")


if __name__ == "__main__":
    main()
