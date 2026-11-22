#!/usr/bin/env python3
"""Apply or remove an explicitly supplied netem profile in a Compose cluster."""

import argparse
import json
from pathlib import Path
import signal
import subprocess
import sys

from compose_partition import TOOLS, call, endpoints, tool
from compose_scenario import Compose, NODES


HANDLE = "2f01:"


def command(container, *args, net_admin=False):
    result = tool(container, *args, net_admin=net_admin)
    if result.returncode:
        raise RuntimeError(f"{' '.join(args)} failed: {result.stderr.strip()}")
    return result.stdout


def interfaces(nodes):
    for index, node in enumerate(NODES):
        container, _ = nodes[node]
        peer = nodes[NODES[(index + 1) % len(NODES)]][1]
        routes = json.loads(command(container, "ip", "-j", "route", "get", peer))
        dev = routes[0].get("dev")
        if not dev or dev == "lo":
            raise RuntimeError(f"Cannot identify the inter-node interface for {node}")
        yield node, container, dev, peer


def qdiscs(container, dev):
    return json.loads(command(container, "tc", "-j", "qdisc", "show", "dev", dev))


def installed(container, dev):
    return any(qdisc.get("kind") == "netem" and qdisc.get("handle") == HANDLE
               for qdisc in qdiscs(container, dev))


def remove(configured):
    failures = []
    for node, container, dev, _ in configured:
        try:
            if installed(container, dev):
                command(container, "tc", "qdisc", "del", "dev", dev, "root", "handle", HANDLE,
                        net_admin=True)
            if installed(container, dev):
                raise RuntimeError(f"{node}: netem qdisc still installed")
            print(f"{node} {dev}: {command(container, 'tc', 'qdisc', 'show', 'dev', dev).strip()}")
        except (RuntimeError, OSError, subprocess.TimeoutExpired) as error:
            failures.append(str(error))
    if failures:
        raise RuntimeError("\n".join(failures))


def measure(configured, phase):
    for node, container, _, peer in configured:
        result = tool(container, "ping", "-c", "3", "-i", "0.2", "-W", "1", peer)
        if "packets transmitted" not in result.stdout:
            raise RuntimeError(f"{node}: latency probe failed: {result.stderr.strip()}")
        print(f"{node} {phase} to {peer}\n{result.stdout.rstrip()}")


def apply(configured, path):
    profile = json.loads(path.read_text())
    source, args = profile["source"], profile["arguments"]
    if (not isinstance(source, str) or not source.strip() or not isinstance(args, list)
            or not args or not all(isinstance(arg, str) and arg and not arg.isspace() for arg in args)):
        raise RuntimeError("Profile requires a source and a nonempty list of netem argument tokens")
    for node, container, dev, _ in configured:
        if any(qdisc.get("root") and qdisc.get("kind") != "noqueue"
               for qdisc in qdiscs(container, dev)):
            raise RuntimeError(f"{node} {dev} already has a configured root qdisc")

    print(f"Profile source: {source}")
    measure(configured, "before netem")
    attempted = []
    try:
        for entry in configured:
            node, container, dev, _ = entry
            attempted.append(entry)
            command(container, "tc", "qdisc", "add", "dev", dev, "root", "handle", HANDLE,
                    "netem", *args, net_admin=True)
            if not installed(container, dev):
                raise RuntimeError(f"{node} {dev}: netem did not become active")
            print(f"{node} {dev}: {command(container, 'tc', '-s', 'qdisc', 'show', 'dev', dev).strip()}")
        measure(configured, "with netem")
    except BaseException:
        try:
            remove(attempted)
        except RuntimeError as cleanup:
            print(cleanup, file=sys.stderr)
        raise


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--project", required=True, help="Name of an existing Raft Compose project")
    modes = parser.add_subparsers(dest="operation", required=True)
    on = modes.add_parser("on")
    on.add_argument("--profile-file", type=Path, required=True)
    modes.add_parser("off")
    args = parser.parse_args()
    call("docker", "image", "inspect", TOOLS)
    configured = list(interfaces(endpoints(Compose("netem", project=args.project))))
    if args.operation == "on":
        apply(configured, args.profile_file)
    else:
        remove(configured)


def interrupt(_signal, _frame):
    raise KeyboardInterrupt


if __name__ == "__main__":
    signal.signal(signal.SIGTERM, interrupt)
    try:
        main()
    except (KeyboardInterrupt, RuntimeError, OSError, ValueError, KeyError, subprocess.TimeoutExpired) as error:
        sys.exit(str(error) or "netem command interrupted")
