"""E2E test for dynamic cluster join via CLUSTER MEET."""

from contextlib import ExitStack, contextmanager
import os
from pathlib import Path
import socket
import subprocess
import sys
import tempfile
import time

sys.path.insert(0, str(Path(__file__).resolve().parent))
from client import Client, check


def free_port():
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


@contextmanager
def start_cluster_node(binary, directory, client_port, bus_port):
    directory.mkdir(parents=True, exist_ok=True)
    env = {k: v for k, v in os.environ.items() if not k.startswith("FYRODB_")}
    env.update(
        TMPDIR=str(directory),
        FYRODB_BIND="127.0.0.1",
        FYRODB_PORT=str(client_port),
        FYRODB_WORKERS="1",
        FYRODB_SHARDS="4",
        FYRODB_RDB_PATH=str(directory / "dump.rdb"),
        FYRODB_RDB_INTERVAL="0",
        FYRODB_CLUSTER_ENABLED="true",
        FYRODB_NODE_ID=f"127.0.0.1:{client_port}",
        FYRODB_CLUSTER_PORT=str(bus_port),
        FYRODB_CLUSTER_CONFIG_FILE=str(directory / "nodes.conf"),
        FYRODB_CLUSTER_HEARTBEAT_MS="200",
        FYRODB_CLUSTER_SUSPECT_MS="2000",
    )
    with (directory / "server.log").open("w+") as log:
        proc = subprocess.Popen([binary], cwd=directory, env=env, stdout=log, stderr=log)
        try:
            deadline = time.monotonic() + 10
            while proc.poll() is None and time.monotonic() < deadline:
                try:
                    with Client(port=client_port, timeout=1) as client:
                        if client.call("PING") == "PONG":
                            break
                except OSError:
                    time.sleep(0.05)
            else:
                raise RuntimeError(f"{directory.name} failed to start")
            yield
            assert proc.poll() is None, f"{directory.name} exited during the test"
        except BaseException:
            log.seek(0)
            print(f"{directory.name} server log:\n{log.read()[-4000:]}", file=sys.stderr)
            raise
        finally:
            if proc.poll() is None:
                proc.terminate()
            try:
                proc.wait(timeout=10)
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.wait()


def has_node_state(nodes_text, target_id, state):
    return any(
        line.startswith(target_id + " ") and state in line.split()
        for line in nodes_text.splitlines()
    )


def main(binary):
    with tempfile.TemporaryDirectory(prefix="fyro-cluster-join-e2e-") as tmp, ExitStack() as stack:
        seed_port, seed_bus = free_port(), free_port()
        join_port, join_bus = free_port(), free_port()
        root = Path(tmp)
        stack.enter_context(start_cluster_node(binary, root / "seed", seed_port, seed_bus))
        stack.enter_context(start_cluster_node(binary, root / "joiner", join_port, join_bus))

        seed = stack.enter_context(Client(port=seed_port, timeout=5))
        joiner = stack.enter_context(Client(port=join_port, timeout=5))

        check(joiner.call("CLUSTER", "SLOTS") == [], "unconfigured joiner starts with empty CLUSTER SLOTS")
        check(joiner.call("CLUSTER", "MEET", "127.0.0.1", str(seed_port), str(seed_bus)) == "OK", "CLUSTER MEET succeeded")

        seed_id = f"127.0.0.1:{seed_port}"
        join_id = f"127.0.0.1:{join_port}"
        deadline = time.monotonic() + 10
        while time.monotonic() < deadline:
            if has_node_state(seed.call("CLUSTER", "NODES"), join_id, "connected") and has_node_state(joiner.call("CLUSTER", "NODES"), seed_id, "connected"):
                break
            time.sleep(0.1)
        else:
            raise AssertionError(
                f"CLUSTER NODES did not converge:\nseed:\n{seed.call('CLUSTER', 'NODES')}\njoiner:\n{joiner.call('CLUSTER', 'NODES')}"
            )
        check(True, "both seed and joiner CLUSTER NODES list each other as connected")

        # Unreachable peer must not crash and must report an error or non-connected state.
        dead_port, dead_bus = free_port(), free_port()
        dead_id = f"127.0.0.1:{dead_port}"
        reply = joiner.call("CLUSTER", "MEET", "127.0.0.1", str(dead_port), str(dead_bus))
        if isinstance(reply, Exception):
            check(True, f"unreachable CLUSTER MEET returned error: {reply}")
        else:
            check(reply == "OK", "unreachable CLUSTER MEET returned OK pending handshake")
            time.sleep(0.2)
            nodes_text = joiner.call("CLUSTER", "NODES")
            check(
                has_node_state(nodes_text, dead_id, "disconnected")
                or not has_node_state(nodes_text, dead_id, "connected"),
                "unreachable peer is not reported as connected",
            )
        check(joiner.call("PING") == "PONG", "node stays alive after MEET to unreachable address")


if __name__ == "__main__":
    bin_path = sys.argv[1] if len(sys.argv) > 1 else os.path.join(os.environ.get("CARGO_TARGET_DIR", "target"), "release", "fyro_db")
    main(str(Path(bin_path).resolve()))
