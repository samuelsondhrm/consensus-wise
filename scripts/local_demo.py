#!/usr/bin/env python3
"""Rehearse the course demo sequence against native servers on localhost.

Uses the deploy/local configs and release binaries. It wipes data/local first.
"""

from concurrent.futures import ThreadPoolExecutor
import json
import os
import re
from pathlib import Path
import shutil
import subprocess
import time

ROOT = Path(__file__).resolve().parents[1]
EXE = ".exe" if os.name == "nt" else ""
SERVER = ROOT / f"target/release/raft-server{EXE}"
CLI = ROOT / f"target/release/raft-cli{EXE}"
DATA = ROOT / "data/local"
LOGS = ROOT / "data/local-demo"
ADDRESSES = {f"node-{i}": f"127.0.0.1:700{i}" for i in range(1, 7)}
INITIAL = ("node-1", "node-2", "node-3", "node-4")

processes = {}
failures = []


def start(node):
    log = open(LOGS / f"{node}.log", "a")
    processes[node] = subprocess.Popen(
        [SERVER, "--config", f"deploy/local/{node}.json"], cwd=ROOT, stdout=log, stderr=log,
        env={**os.environ, "RAFT_LOG_FORMAT": "human"},
    )


def cli(args, seeds, session="main", timeout_ms=20000):
    nodes = [word for node in seeds for word in ("--node", ADDRESSES[node])]
    return subprocess.run(
        [CLI, "--session", str(LOGS / f"{session}.json"), *nodes, "--timeout-ms", str(timeout_ms), *args],
        cwd=ROOT, capture_output=True, text=True, timeout=timeout_ms / 1000 + 10,
    )


def step(label, args, seeds, expected=None, attempts=3, **options):
    key = []
    for attempt in range(1, attempts + 1):
        reply = cli([*key, *args], seeds, **options)
        output = reply.stdout.strip()
        passed = reply.returncode == 0 and expected in (None, output)
        if passed or reply.returncode == 0:
            break
        # Lost packets can leave the outcome unknown; retrying with the same key applies it once.
        if match := re.search(r"--client-id (\S+) --request-id (\d+)", reply.stderr):
            key = ["--client-id", match[1], "--request-id", match[2]]
        print(f"      retry {attempt}: {reply.stderr.strip().splitlines()[-1]}")
    redirect = " (redirected)" if "redirecting" in reply.stderr else ""
    print(f"[{'OK ' if passed else 'BAD'}] {label}: {' '.join(args)} -> {output}{redirect}")
    if not passed:
        failures.append(f"{label}: {' '.join(args)}")
        print(f"      stderr: {reply.stderr.strip()[-400:]}")


def leader(nodes):
    deadline = time.monotonic() + 90
    while time.monotonic() < deadline:
        reply = cli(["cluster-status"], nodes, timeout_ms=20000)
        if reply.returncode == 0:
            return json.loads(reply.stdout)["leader_hint"]["leader_id"]
        time.sleep(0.5)
    raise RuntimeError(f"No leader among {nodes}")


def concurrent(pool, *jobs):
    for job in [pool.submit(step, *args, **options) for args, options in jobs]:
        job.result()


def main():
    shutil.rmtree(DATA, ignore_errors=True)
    shutil.rmtree(LOGS, ignore_errors=True)
    LOGS.mkdir(parents=True)
    for node in INITIAL:
        start(node)
    try:
        print("== Heartbeat")
        lead = leader(INITIAL)
        followers = [node for node in INITIAL if node != lead]
        print(f"leader: {lead}")
        step("ping", ["execute", "ping"], [followers[0]], "PONG")

        print("== Log replication")
        for args, expected in ((["set", "1", "A"], "OK"), (["append", "1", "BC"], "OK"),
                               (["set", "2", "SI"], "OK"), (["append", "2", "S"], "OK"),
                               (["get", "1"], '"ABC"')):
            step("to leader", ["execute", *args], [lead], expected)
        step("to follower", ["execute", "get", "1"], [followers[0]], '"ABC"')
        step("to follower", ["execute", "get", "2"], [followers[0]], '"SIS"')

        def client(name, key, value):
            step(name, ["execute", "set", key, value], [lead], "OK", session=name)
            step(name, ["execute", "append", key, "-yori-mo-anata"], [lead], "OK", session=name)

        with ThreadPoolExecutor(2) as pool:
            for job in [pool.submit(client, "ruby", "ruby-chan", "choco-minto"),
                        pool.submit(client, "ayumu", "ayumu-chan", "strawberry-flavor")]:
                job.result()
        step("other follower", ["execute", "get", "ruby-chan"], [followers[1]], '"choco-minto-yori-mo-anata"')
        step("other follower", ["execute", "get", "ayumu-chan"], [followers[2]],
             '"strawberry-flavor-yori-mo-anata"')

        print("== Leader election")
        processes[lead].kill()
        survivors = followers
        successor = leader(survivors)
        print(f"killed {lead}; new leader: {successor}")
        for args, expected in ((["strln", "1"], "3"), (["strln", "2"], "3"), (["del", "1"], '"ABC"'),
                               (["append", "2", "TE"], "OK"), (["append", "2", "R"], "OK")):
            step("to new leader", ["execute", *args], [successor], expected)
        start(lead)
        print(f"restarted {lead} with its address and data")
        for args in (["set", "3", ""], ["append", "3", "UwU"], ["append", "4", "Onii-Chan"],
                     ["append", "4", "Daisuki"]):
            step("to leader", ["execute", *args], [successor], "OK")
        for key, expected in (("2", '"SISTER"'), ("3", '"UwU"'), ("4", '"Onii-ChanDaisuki"')):
            step("to restarted node", ["execute", "get", key], [lead], expected)
        step("leader log", ["request-log"], [successor])

        print("== Membership change")
        start("node-5")
        step("add", ["member", "add", "node-5", ADDRESSES["node-5"]], [successor], timeout_ms=120000)
        step("new node log", ["request-log"], ["node-5"])
        removed = next(node for node in INITIAL if node != successor)
        start("node-6")
        with ThreadPoolExecutor(4) as pool:
            concurrent(
                pool,
                (("remove", ["member", "remove", removed], [successor]), {"session": "m1", "timeout_ms": 120000}),
                (("add", ["member", "add", "node-6", ADDRESSES["node-6"]], [successor]),
                 {"session": "m2", "timeout_ms": 120000}),
                (("write", ["execute", "set", "crocodilo", "bombardino"], [successor], "OK"), {"session": "w1"}),
                (("write", ["execute", "set", "tung-tung-tung", "sahur"], [successor], "OK"), {"session": "w2"}),
            )
        step("new node log", ["request-log"], ["node-6"])
        step("final status", ["cluster-status"], [successor])
    finally:
        for process in processes.values():
            process.kill()
    print(f"Logs: {LOGS}")
    if failures:
        raise SystemExit("Failed steps:\n" + "\n".join(failures))
    print("All steps passed")


if __name__ == "__main__":
    main()
