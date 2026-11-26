#!/usr/bin/env python3
"""Apply or remove an explicitly supplied netem profile in a Compose cluster."""

import argparse
import json
from pathlib import Path
import signal
import subprocess
import sys

from compose_partition import TOOLS, call, tool
from compose_scenario import Compose, NODES, ROOT


HANDLE = "2f01:"


def command(container, *args, net_admin=False):
    result = tool(container, *args, net_admin=net_admin)
    if result.returncode:
        raise RuntimeError(f"{' '.join(args)} failed: {result.stderr.strip()}")
    return result.stdout


def selected_endpoints(compose, names, selected):
    result = {}
    for node in names:
        container = compose.run("ps", "-a", "-q", node).stdout.strip()
        if not container:
            result[node] = (None, None)
            continue
        inspected = json.loads(call("docker", "inspect", container).stdout)[0]
        settings = inspected["NetworkSettings"]
        network = settings["Networks"].get(f"{compose.project}_default", {})
        address = network.get("IPAddress")
        if node in selected and not inspected["State"]["Running"]:
            raise RuntimeError(f"{node} is not running; only running nodes can be inspected or changed")
        result[node] = (container, address)
    return result


def interfaces(nodes, selected, peer_names, operation):
    for node, peer_name in zip(selected, peer_names):
        container, _ = nodes[node]
        peer = nodes[peer_name][1]
        if peer:
            routes = json.loads(command(container, "ip", "-j", "route", "get", peer))
        elif operation in ("off", "show"):
            routes = json.loads(command(container, "ip", "-j", "route", "show", "default"))
        else:
            raise RuntimeError(f"No route target available for {node}; provide a running peer")
        dev = routes[0].get("dev")
        if not dev or dev == "lo":
            raise RuntimeError(f"Cannot identify the inter-node interface for {node}")
        yield node, container, dev, peer or "default route"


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
            print(f"{node} {dev}: verification evidence before rollback if needed:\n"
                  f"{command(container, 'tc', '-s', 'qdisc', 'show', 'dev', dev).strip()}",
                  flush=True)
            if not installed(container, dev):
                raise RuntimeError(f"{node} {dev}: netem did not become active")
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
    parser.add_argument("--rehearsal", action="store_true",
                        help="include the six-node rehearsal Compose override")

    def add_node_args(command_parser):
        command_parser.add_argument("--nodes", nargs="+", choices=tuple(f"node-{i}" for i in range(1, 7)),
                                    help="running nodes to inspect or impair (default: four voters)")
        command_parser.add_argument("--peer", choices=tuple(f"node-{i}" for i in range(1, 7)),
                                    help="route target node for a single selected node")

    modes = parser.add_subparsers(dest="operation", required=True)
    on = modes.add_parser("on")
    add_node_args(on)
    on.add_argument("--profile-file", type=Path, required=True)
    off = modes.add_parser("off")
    add_node_args(off)
    show = modes.add_parser("show")
    add_node_args(show)
    args = parser.parse_args()
    selected = args.nodes or list(NODES)
    if len(selected) == 1 and not args.peer:
        parser.error("--peer is required when --nodes selects one node")
    peer_names = ([args.peer] if len(selected) == 1 else
                  [selected[(index + 1) % len(selected)] for index in range(len(selected))])
    names = tuple(dict.fromkeys((*selected, *peer_names)))
    overrides = (ROOT / "deploy/compose.rehearsal.yaml",) if args.rehearsal else ()
    if args.rehearsal:
        import os
        gate_dir = Path(os.environ.get("REHEARSAL_GATE_DIR", ""))
        if not gate_dir.is_absolute() or not gate_dir.is_dir():
            parser.error("--rehearsal requires REHEARSAL_GATE_DIR to be an existing absolute directory")
        os.environ["COMPOSE_PROFILES"] = "joiners"
        names = tuple(dict.fromkeys((*names, *(f"node-{i}" for i in range(1, 7)))))
    call("docker", "image", "inspect", TOOLS)
    compose = Compose("netem", project=args.project, overrides=overrides)
    endpoints = selected_endpoints(compose, names, selected)
    configured = list(interfaces(endpoints, selected, peer_names, args.operation))
    if args.operation == "on":
        apply(configured, args.profile_file)
    elif args.operation == "off":
        remove(configured)
    else:
        for node, container, dev, _ in configured:
            print(f"{node} {dev}: {command(container, 'tc', '-s', 'qdisc', 'show', 'dev', dev).strip()}")


def interrupt(_signal, _frame):
    raise KeyboardInterrupt


if __name__ == "__main__":
    signal.signal(signal.SIGTERM, interrupt)
    try:
        main()
    except (KeyboardInterrupt, RuntimeError, OSError, ValueError, KeyError, subprocess.TimeoutExpired) as error:
        sys.exit(str(error) or "netem command interrupted")
