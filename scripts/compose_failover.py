#!/usr/bin/env python3
"""Exercise failover and rejoin in a disposable Compose project."""

from compose_scenario import NODES, VOTERS, cluster, wait_for


def write(compose, request_id, seeds=NODES, require_redirect=False):
    value = f"value-{request_id}"
    if compose.write(request_id, ("set", "failover-probe", value), seeds, require_redirect) != "OK":
        raise RuntimeError(f"Write {request_id} did not return OK")


def check_voters(status):
    for field in ("effective_configuration", "committed_configuration"):
        if status[field]["voters"] != VOTERS:
            raise RuntimeError(f"{field} changed: {status[field]}")


def main():
    with cluster("failover") as compose:
        write(compose, 1)
        old_leader, _, original = compose.leader_for(1)
        check_voters(original)
        survivors = tuple(node for node in NODES if node != old_leader)
        write(compose, 2, survivors[:1], require_redirect=True)

        compose.run("kill", "-s", "SIGKILL", old_leader)
        write(compose, 3, survivors)
        new_leader, index, replacement = compose.leader_for(3, survivors)
        check_voters(replacement)
        if replacement["term"] <= original["term"]:
            raise RuntimeError("The successor did not advance the term")
        print(f"{old_leader} stopped; {new_leader} committed index {index} with three voters up")

        compose.run("start", old_leader)
        caught_up, recovered = wait_for(
            f"{old_leader} to apply write 3",
            lambda remaining: compose.applied(old_leader, 3, remaining, index),
        )
        check_voters(recovered)
        if caught_up != index or recovered["last_applied"] < index:
            raise RuntimeError(f"{old_leader} reported inconsistent apply boundary")
        print(f"{old_leader} rejoined with its original volume and applied index {caught_up}")


if __name__ == "__main__":
    main()
