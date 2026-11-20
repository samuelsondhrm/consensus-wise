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
        for side, opponents in ((left, right), (right, left)):
            ips = [nodes[node][1] for node in opponents]
            for node in side:
                container = nodes[node][0]
                modified.append(container)
                # Only this disposable node's network namespace is modified.
                result = tool(
                    container, "sh", "-ec", f'''
iptables -w 1 -N {CHAIN}
iptables -w 1 -I OUTPUT -j {CHAIN}
for peer in "$@"; do iptables -w 1 -A {CHAIN} -d "$peer" -p tcp -j DROP; done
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
if iptables -w 1 -C OUTPUT -j {CHAIN} 2>/dev/null; then
    iptables -w 1 -D OUTPUT -j {CHAIN}
fi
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


def assert_no_commit(compose, nodes, request_id):
    # Send directly to each target. A client redirect could otherwise escape
    # the minority and complete the request on the majority.
    for node in nodes:
        response = compose.direct_write(node, request_id, "partition-probe", f"value-{request_id}")
        if response and response["status"] == "ok":
            raise RuntimeError(f"{node} committed {compose.project}/{request_id} without a quorum")
        if compose.applied(node, request_id, 5):
            raise RuntimeError(f"{node} logged application of {compose.project}/{request_id}")
        read = compose.direct_read(node)
        if read and read["status"] == "ok":
            raise RuntimeError(f"{node} served a read without fresh quorum authority")


def heal(compose, nodes, request_id):
    probe_connections(nodes, NODES, ())
    if compose.write(request_id, ("set", "partition-probe", f"healed-{request_id}")) != "OK":
        raise RuntimeError("Cluster did not commit a write after healing")
    _, index, _ = compose.leader_for(request_id)
    for node in NODES:
        wait_for(f"{node} to apply healed index {index}",
                 lambda remaining: compose.applied(node, request_id, remaining, index))


def main():
    call("docker", "image", "inspect", TOOLS)
    with cluster("partition") as compose:
        if compose.write(1, ("set", "ready", "yes")) != "OK":
            raise RuntimeError("Initial write did not succeed")
        leader, _, _ = compose.leader_for(1)
        control = compose.direct_write(leader, 7, "partition-probe", "before-split")
        if not control or control["status"] != "ok":
            raise RuntimeError("Direct write control did not commit before partitioning")
        nodes = endpoints(compose)
        with partition(nodes, NODES[:2], NODES[2:]):
            assert_no_commit(compose, NODES, 2)
            print("2+2: cross-side connections dropped; neither side completed reads or writes")
        heal(compose, nodes, 3)

        leader, _, _ = compose.leader_for(3)
        majority = tuple(node for node in NODES if node != leader)
        with partition(nodes, majority, (leader,)):
            if compose.write(4, ("set", "partition-probe", "majority"), majority) != "OK":
                raise RuntimeError("The three-voter side could not progress")
            assert_no_commit(compose, (leader,), 5)
            majority_leader, _, _ = compose.leader_for(4, majority)
            read = compose.direct_read(majority_leader)
            if not read or read["status"] != "ok":
                raise RuntimeError("The majority leader could not confirm a read")
            print("3+1: the majority read and wrote; the isolated leader could not")
        heal(compose, nodes, 6)
        print("Both partitions healed; all four nodes applied the post-heal writes")


if __name__ == "__main__":
    main()
