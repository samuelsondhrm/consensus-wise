#!/usr/bin/env python3
"""Exercise serialized membership, a joiner's redirect, and leader removal."""

from concurrent.futures import ThreadPoolExecutor
import json

from compose_joiner import JOINER
from compose_scenario import NODES, VOTERS, cluster, wait_for


def member(compose, seeds, request_id, *change):
    return compose.cli(("--client-id", compose.project, "--request-id", str(request_id),
                        "member", *change), seeds, request_timeout=10_000, timeout=15)


def configuration(reply, expected):
    if reply.returncode != 0:
        raise RuntimeError(f"Membership request failed: {reply.stderr}")
    config = json.loads(reply.stdout)
    if config["voters"] != expected:
        raise RuntimeError(f"Unexpected voter configuration: {config}")
    return config["index"]


def output(reply):
    if reply.returncode != 0:
        raise RuntimeError(f"CLI request failed: {reply.stderr}")
    return reply.stdout


def main():
    with cluster("membership", extra_profiles=("joiners",)) as compose:
        if compose.write(1, ("set", "ready", "yes")) != "OK":
            raise RuntimeError("Initial write did not commit")
        leader, _, _ = compose.leader_for(1)
        follower = next(node for node in NODES if node != leader)
        five_voters = {**VOTERS, JOINER: f"{JOINER}:7000"}
        four_voters = {node: address for node, address in five_voters.items() if node != follower}

        with ThreadPoolExecutor(max_workers=2) as pool:
            add = pool.submit(member, compose, (leader,), 2, "add", JOINER, five_voters[JOINER])
            wait_for("the unreachable joiner to be staged", lambda remaining: next((
                event for event in compose.records(leader, remaining)
                if event["event"] == "membership_staged"
                and event["status"]["effective_configuration"]["voters"] == VOTERS
            ), None))
            remove = pool.submit(member, compose, (leader,), 3, "remove", follower)
            if (compose.write(4, ("set", "during-staging", "a")) != "OK"
                    or compose.write(5, ("append", "during-staging", "b")) != "OK"):
                raise RuntimeError("KV did not progress while the joiner was unreachable")
            if add.done() or remove.done():
                raise RuntimeError("Membership completed before the staged joiner could catch up")
            compose.run("up", "-d", "--no-build", JOINER)
            added = configuration(add.result(), five_voters)
            removed = configuration(remove.result(), four_voters)
        if added >= removed:
            raise RuntimeError("The two configuration changes did not serialize")
        wait_for("the joiner to apply the removal", lambda remaining: compose.applied(JOINER, 3, remaining, removed))
        args = ("request-log", "--from", str(added), "--limit", "2")
        direct = output(compose.cli(args, (leader,)))
        redirected = compose.cli(args, (JOINER,))
        if (output(redirected) != direct or "not leader, redirecting to" not in redirected.stderr
                or any(not any(line.startswith(f"{index} ") and "committed" in line
                               for line in direct.splitlines()) for index in (added, removed))):
            raise RuntimeError(f"The joiner and leader did not expose the same committed membership log: {direct}")
        print(f"{JOINER} caught up and redirected request-log; committed add/remove at {added}/{removed}")

        survivors = {node: address for node, address in four_voters.items() if node != leader}
        self_remove = ("remove", leader)
        original = configuration(member(compose, (leader,), 6, *self_remove), survivors)
        if compose.write(7, ("set", "after-leader-removal", "ok"), tuple(survivors)) != "OK":
            raise RuntimeError("The surviving voters could not commit after leader removal")
        successor, _, _ = compose.leader_for(7, tuple(survivors))
        retried = configuration(member(compose, (successor,), 6, *self_remove), survivors)
        hit = compose.applied(leader, 6, 5, retried)
        if not hit or hit[1]["role"] != "follower":
            raise RuntimeError("The removed leader did not apply its own removal as a follower")
        if original != retried:
            raise RuntimeError("Retry returned a different configuration from the original removal")
        value = output(compose.cli(("execute", "get", "during-staging"), (successor,)))
        if value.strip() != '"ab"':
            raise RuntimeError(f"The writes made during staging did not survive leader removal: {value}")
        print(f"{leader} stepped down at {retried}; {successor} returned the original result for request 6")


if __name__ == "__main__":
    main()
