#!/usr/bin/env python3
"""Verify that starting and restarting an explicit joiner leaves four voters."""

import json

from compose_scenario import NODES, ROOT, VOTERS, cluster, wait_for


JOINER = "node-5"
INITIAL = {"index": 0, "voters": VOTERS}


def assert_initial_config(status):
    for field in ("effective_configuration", "committed_configuration"):
        if status[field] != INITIAL:
            raise RuntimeError(f"Unexpected {field}: {status[field]}")


def joiner_after_timeouts(compose, boot, remaining):
    records = compose.records(JOINER, remaining)
    starts = [i for i, record in enumerate(records) if record["event"] == "node_started"]
    if len(starts) < boot:
        return None
    run = records[starts[boot - 1]:]
    assert_initial_config(run[0]["status"])
    if any(record.get("role") in {"candidate", "leader"} or (
            record["event"] == "rpc_started" and record.get("rpc_kind") == "request_vote"
    ) for record in run):
        raise RuntimeError(f"{JOINER} campaigned before admission")
    elections = [record for record in run if record["event"] == "timer_fired"
                 and record.get("timer_kind") == "election"]
    return run[0]["status"] if len(elections) >= 2 else None


def main():
    files = ROOT / "deploy/configs"
    configs = {node: json.loads((files / f"{node}.json").read_text())
               for node in (*NODES, JOINER)}
    if any(config["initial_configuration"] != INITIAL
           or config["cluster_id"] != configs[JOINER]["cluster_id"] for config in configs.values()):
        raise RuntimeError("The joiner and initial voters must share the cluster ID and initial configuration")

    with cluster("joiner", extra_profiles=("joiners",)) as compose:
        if compose.run("ps", "-q", JOINER).stdout.strip():
            raise RuntimeError("The normal four-node startup also started the optional joiner")
        if compose.write(1, ("set", "joiner-check", "before")) != "OK":
            raise RuntimeError("The initial four voters did not commit a write")
        voter, index, status = compose.leader_for(1)
        compose.run("up", "-d", "--no-build", JOINER)
        wait_for(f"{JOINER} to stay a follower across two election timeouts",
                 lambda remaining: joiner_after_timeouts(compose, 1, remaining))

        vote = compose.frame("request_vote", {
            "term": status["term"], "candidate_id": voter,
            "last_log_index": index, "last_log_term": status["term"],
        })
        reply = compose.direct_exchange(JOINER, vote)
        if not reply or reply["status"] != "ok" or reply["result"] != {
            "term": status["term"], "vote_granted": False,
        }:
            raise RuntimeError(f"Expected the joiner to deny a vote to {voter}: {reply}")

        compose.run("restart", JOINER)
        wait_for(f"{JOINER} to recover without campaigning",
                 lambda remaining: joiner_after_timeouts(compose, 2, remaining))
        if compose.write(2, ("set", "joiner-check", "after")) != "OK":
            raise RuntimeError("The initial voters did not commit after the joiner restart")
        _, _, status = compose.leader_for(2)
        assert_initial_config(status)
        print("Optional joiner started and restarted as a nonvoter; all four original voters remained")


if __name__ == "__main__":
    main()
