"""Common lifecycle and probes for disposable Compose scenarios."""

from contextlib import contextmanager
import json
import os
from pathlib import Path
import signal
import subprocess
import sys
import time
from uuid import uuid4


ROOT = Path(__file__).resolve().parents[1]
NODES = tuple(f"node-{index}" for index in range(1, 5))
VOTERS = {node: f"{node}:7000" for node in NODES}
WAIT = 25


def wait_for(description, probe):
    deadline = time.monotonic() + WAIT
    while (remaining := deadline - time.monotonic()) > 0:
        result = probe(remaining)
        if result is not None:
            return result
        time.sleep(0.1)
    raise RuntimeError(f"Timed out waiting for {description}")


class Compose:
    def __init__(self, scenario, *, project=None, overrides=()):
        self.project = project or f"consensus-{scenario}-{uuid4().hex[:12]}"
        self.command = [
            "docker", "compose", "-p", self.project, "-f", str(ROOT / "deploy/compose.yaml"),
            *(word for path in overrides for word in ("-f", str(path))),
        ]

    def run(self, *args, timeout=30, check=True, payload=None):
        result = self.run_raw(*args, timeout=timeout, payload=payload)
        result.stdout = result.stdout.decode(errors="replace")
        result.stderr = result.stderr.decode(errors="replace")
        if check and result.returncode:
            raise RuntimeError(f"{' '.join(args)} failed\n{result.stdout}{result.stderr}")
        return result

    def run_raw(self, *args, timeout=30, payload=None):
        return subprocess.run(
            [*self.command, *args], cwd=ROOT, capture_output=True, input=payload, timeout=timeout,
            env={**os.environ, "RAFT_LOG_FORMAT": "json"},
        )

    def direct_write(self, node, request_id, key, value):
        frame = self.execute_frame(request_id, {"set": {"key": key, "value": value}})
        return self.direct_exchange(node, frame)

    def direct_read(self, node):
        frame = self.execute_frame(100, {"get": {"key": "partition-probe"}})
        return self.direct_exchange(node, frame)

    def direct_exchange(self, node, frame):
        result = self.run_raw(
            "run", "--rm", "-T", "--entrypoint", "timeout", "client", "2", "bash", "-ec",
            'exec 3<>"/dev/tcp/$1/7000"; cat >&3; cat <&3', "exchange-frame", node,
            timeout=8, payload=frame,
        )
        if result.returncode == 124 and not result.stdout:
            return None
        if result.returncode:
            raise RuntimeError(f"Direct exchange with {node} failed: {result.stderr!r}")
        if len(result.stdout) < 4 or int.from_bytes(result.stdout[:4], "big") != len(result.stdout) - 4:
            raise RuntimeError(f"Direct exchange with {node} returned a malformed frame")
        envelope = json.loads(result.stdout[4:])
        if envelope.get("version") != 1 or envelope.get("id") != self.project:
            raise RuntimeError(f"Direct exchange with {node} lost its wire correlation")
        return envelope

    def execute_frame(self, request_id, operation):
        return self.frame("execute", {
            "client_id": self.project,
            "request_id": str(request_id),
            "command": {"single": operation},
        })

    def frame(self, method, params):
        payload = json.dumps({
            "version": 1,
            "id": self.project,
            "method": method,
            "params": params,
        }).encode()
        return len(payload).to_bytes(4, "big") + payload

    def cli(self, args, seeds=NODES, *, timeout=6, request_timeout=1200, volume=None):
        addresses = [word for node in seeds for word in ("--node", f"{node}:7000")]
        mount = ("-v", volume) if volume else ()
        return self.run(
            "run", "--rm", "-T", *mount, "client", *addresses,
            "--timeout-ms", str(request_timeout), *args, check=False, timeout=timeout,
        )

    def write(self, request_id, operation, seeds=NODES, require_redirect=False):
        def probe(remaining):
            try:
                result = self.cli(
                    ("--client-id", self.project, "--request-id", str(request_id), "execute", *operation),
                    seeds, timeout=min(remaining, 6),
                )
            except subprocess.TimeoutExpired:
                return None
            if result.returncode == 0:
                if not require_redirect or "not leader, redirecting to" in result.stderr:
                    print(f"{self.project}/{request_id}: committed using seeds {', '.join(seeds)}")
                    return result.stdout.strip()
            return None

        return wait_for(f"write {request_id} via {seeds}", probe)

    def records(self, node, remaining):
        try:
            output = self.run("logs", "--no-color", "--no-log-prefix", node, timeout=remaining)
        except subprocess.TimeoutExpired:
            return []
        return [json.loads(line) for line in output.stdout.splitlines() if line.startswith("{")]

    def applied(self, node, request_id, remaining, index=None):
        for record in reversed(self.records(node, remaining)):
            if record.get("event") != "entries_applied" or not record.get("status"):
                continue
            for entry in record["entries"]:
                if (index is None or entry["index"] == index) and entry["request_key"] == {
                    "client_id": self.project,
                    "request_id": str(request_id),
                }:
                    return entry["index"], record["status"]
        return None

    def leader_for(self, request_id, nodes=NODES):
        def probe(remaining):
            deadline = time.monotonic() + remaining
            for node in nodes:
                budget = deadline - time.monotonic()
                if budget <= 0:
                    return None
                hit = self.applied(node, request_id, budget)
                if hit and hit[1]["role"] == "leader":
                    return node, *hit
            return None

        return wait_for(f"leader applying write {request_id}", probe)


@contextmanager
def cluster(scenario, *, extra_profiles=(), overrides=()):
    def interrupted(_signal, _frame):
        raise KeyboardInterrupt

    compose = Compose(scenario, overrides=overrides)
    previous = signal.signal(signal.SIGTERM, interrupted)
    print(f"Compose test project and client ID: {compose.project}", flush=True)
    try:
        compose.run("up", "-d", "--no-build")
        yield compose
    except Exception:
        try:
            logs = compose.run("logs", "--no-color", "--tail", "100", timeout=10, check=False)
            print(logs.stdout, end="", file=sys.stderr)
            print(logs.stderr, end="", file=sys.stderr)
        except subprocess.TimeoutExpired:
            print(f"Could not collect logs for {compose.project} before the deadline", file=sys.stderr)
        raise
    finally:
        try:
            profiles = [word for profile in ("tools", *extra_profiles) for word in ("--profile", profile)]
            compose.run(*profiles, "down", "--volumes", "--remove-orphans")
        finally:
            signal.signal(signal.SIGTERM, previous)
