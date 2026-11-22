#!/usr/bin/env python3
"""Exercise the course CLI, concurrent sessions and retry across failover."""

from concurrent.futures import ThreadPoolExecutor
import json
from pathlib import Path
import tempfile

from compose_scenario import NODES, ROOT, cluster, wait_for


def require_output(reply, expected):
    if reply.returncode != 0 or reply.stdout.splitlines() != expected:
        raise RuntimeError(f"Expected {expected!r}; got {reply.stdout!r}\n{reply.stderr}")


def send_and_disconnect(compose, leader):
    frame = compose.execute_frame(2, {"append": {"key": "retry-key", "value": "x"}})
    # The sender closes its socket after the frame and never reads a response.
    compose.run(
        "run", "--rm", "-T", "--entrypoint", "bash", "client",
        "-ec", 'cat >"/dev/tcp/$1/7000"', "write-frame", leader, payload=frame,
    )
    wait_for("the first append to apply after disconnect",
             lambda remaining: compose.applied(leader, 2, remaining))


def run_course_sequence(compose, follower):
    steps = json.loads((ROOT / "tests/fixtures/course-sequence.json").read_text())
    for step in steps:
        args = step["args"]
        if args[:2] == ["transaction", "--file"]:
            args = [*args[:2], f"/fixtures/{Path(args[2]).name}"]
        reply = compose.cli(("--session", "course.json", *args), (follower,))
        require_output(reply, step["stdout"])
        if "not leader, redirecting to" not in reply.stderr:
            raise RuntimeError(f"Expected a redirect from {follower} for {args!r}: {reply.stderr}")
    print(f"Course fixture passed all {len(steps)} commands through a follower redirect")


def write_and_read_session(compose, name, value, follower, directory):
    session = ("--session", f"{name}.json")
    require_output(compose.cli((*session, "execute", "set", name, value), (follower,)), ["OK"])
    fixture = Path(directory) / f"{name}.json"
    fixture.write_text(json.dumps({"operations": [
        {"append": {"key": name, "value": "!"}},
        {"get": {"key": name}},
        {"strlen": {"key": name}},
    ]}))
    require_output(
        compose.cli((*session, "transaction", "--file", "/transaction.json"), (follower,),
                    volume=f"{fixture}:/transaction.json:ro"),
        ["OK", json.dumps(f"{value}!"), str(len(value) + 1)],
    )
    require_output(compose.cli((*session, "execute", "ping"), (follower,)), ["PONG"])
    require_output(compose.cli((*session, "execute", "get", name), (follower,)), [json.dumps(f"{value}!")])
    require_output(compose.cli((*session, "execute", "strln", name), (follower,)), [str(len(value) + 1)])
    require_output(compose.cli((*session, "execute", "del", name), (follower,)), [json.dumps(f"{value}!")])
    require_output(compose.cli((*session, "execute", "append", name, value), (follower,)), ["OK"])
    require_output(compose.cli((*session, "execute", "get", name), (follower,)), [json.dumps(value)])


def main():
    with cluster("kv") as compose:
        if compose.write(1, ("set", "ready", "yes")) != "OK":
            raise RuntimeError("Initial write did not succeed")
        leader, _, _ = compose.leader_for(1)
        followers = tuple(node for node in NODES if node != leader)
        run_course_sequence(compose, followers[0])
        with tempfile.TemporaryDirectory(prefix="consensus-kv-") as directory:
            with ThreadPoolExecutor(max_workers=2) as pool:
                ruby = pool.submit(write_and_read_session, compose, "ruby", "red", followers[0], directory)
                ayumu = pool.submit(write_and_read_session, compose, "ayumu", "blue", followers[1], directory)
                ruby.result()
                ayumu.result()
        print("Concurrent CLI sessions verified all six operations and transaction read-your-writes")
        status = compose.cli(("--session", "diagnostics.json", "cluster-status"), followers[:1])
        if status.returncode or json.loads(status.stdout)["role"] != "leader":
            raise RuntimeError(f"Authorized cluster status failed: {status.stdout} {status.stderr}")
        page = compose.cli(("--session", "diagnostics.json", "request-log", "--limit", "2"), followers[:1])
        lines = page.stdout.splitlines()
        if (page.returncode or len(lines) != 4 or " committed " not in lines[2]
                or not lines[-1].startswith("more: --from ")):
            raise RuntimeError(f"Authorized request-log failed: {page.stdout} {page.stderr}")
        cursor = lines[-1].split()[-1]
        following = compose.cli(("--session", "diagnostics.json", "request-log", "--from", cursor,
                                 "--limit", "2"), followers[:1])
        next_lines = following.stdout.splitlines()
        if following.returncode or (len(next_lines) < 2 or not next_lines[1].startswith(f"{cursor} ")
                                    or int(cursor) != int(lines[2].split()[0]) + 1):
            raise RuntimeError(f"Request-log skipped or repeated an entry: {following.stdout} {following.stderr}")

        send_and_disconnect(compose, leader)
        compose.run("kill", "-s", "SIGKILL", leader)
        if compose.write(2, ("append", "retry-key", "x"), followers) != "OK":
            raise RuntimeError("Retry did not return its cached result")
        conflicting = compose.cli(("--client-id", compose.project, "--request-id", "2",
                                   "execute", "append", "retry-key", "different"), followers)
        if (conflicting.returncode == 0 or "RequestConflict:" not in conflicting.stderr
                or "outcome: NotSubmitted" not in conflicting.stderr):
            raise RuntimeError(f"Expected request_conflict for {compose.project}/2: {conflicting.stderr}")
        if compose.write(3, ("del", "retry-key"), followers) != '"x"':
            raise RuntimeError("The lost-response append must mutate the value exactly once")
        print("After a lost reply and leader crash, retry preserved a single append and rejected a conflicting payload")


if __name__ == "__main__":
    main()
