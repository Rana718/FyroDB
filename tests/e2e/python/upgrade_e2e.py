"""Clusters of two versions: upgrade_e2e.py <old binary> <new binary>"""
from contextlib import ExitStack
from pathlib import Path
import sys
import tempfile
import threading
import time

from client import Client
import cluster_e2e as c

MEMBERS = [("a", "master -", "0-8191"), ("b", "master -", "8192-16383"), ("ra", "slave a", ""), ("rb", "slave b", "")]
FAST = dict(FYRODB_CLUSTER_SUSPECT_MS="1500", FYRODB_CLUSTER_HEARTBEAT_MS="300")


def on_owner(ports, links, port, *command):
    """Runs `command` where its key lives now; returns the reply and the port."""
    deadline = time.monotonic() + 20
    while time.monotonic() < deadline:
        try:
            if port not in links:
                links[port] = Client(port=port, binary=True, timeout=2)
            reply = links[port].call(*command)
        except (OSError, ValueError):
            links.pop(port, None)
            reply = None
            failed = True
        else:
            failed = isinstance(reply, Exception)
        if not failed:
            return reply, port
        if str(reply).startswith("MOVED"):
            port = int(str(reply).rsplit(":", 1)[1])
        else:
            port = ports[(ports.index(port) + 1) % len(ports)]
        time.sleep(.02)
    raise AssertionError(f"no node answers {command}: {reply!r}")


def write_until(ports, stop, confirmed, tag):
    links, port, turn = {}, ports[0], 0
    while not stop.is_set():
        turn += 1
        key = f"{tag}{turn % 60}"
        reply, port = on_owner(ports, links, port, "SET", key, str(turn))
        assert reply == "OK", reply
        confirmed[key] = turn


def check_takeover(old, new, root, old_primary):
    versions = {name: old if (name == "a") == old_primary else new for name, *_ in MEMBERS}
    with c.cluster(new, root, MEMBERS, binaries=versions, **FAST) as ((a, b, ra, _), _ports, stop):
        slot = a.call("CLUSTER", "KEYSLOT", "k{bar}")
        assert a.call("SET", "k{bar}", "v") == "OK"
        c.wait_caught_up(a, ra)
        time.sleep(1)
        stop[0]()
        c.wait_for(lambda: c.owner(b, slot) == c.owner(ra, slot) == b"ra", "nobody took over", 15)
        assert ra.call("GET", "k{bar}") == b"v"
        c.wait_for(lambda: ra.call("SET", "k{bar}", "w") == "OK", "no writes after the takeover", 10)
    print(f"ok   {'an old' if old_primary else 'a new'} primary among nodes of the other version is replaced")


def check_rolling(old, new, root, order):
    files = {name: str(root / f"{name}.rdb") for name, *_ in MEMBERS}
    root.mkdir()
    with c.cluster(new, root / "m", MEMBERS, binaries=dict.fromkeys(files, old), files=files, **FAST) as (
            _clients, ports, stop), ExitStack() as restarted:
        done, confirmed, broken = threading.Event(), [{} for _ in range(3)], []

        def write(index):
            try:
                write_until(ports, done, confirmed[index], f"w{index}-")
            except Exception as error:
                broken.append(error)

        writers = [threading.Thread(target=write, args=(index,)) for index in range(3)]
        for writer in writers:
            writer.start()
        try:
            time.sleep(1)
            for node in order:
                stop[node]()
                restarted.enter_context(c.cluster.restart(node))
                time.sleep(5)
        finally:
            done.set()
            for writer in writers:
                writer.join()
        assert not broken, broken
        time.sleep(1)
        links, lost = {}, []
        for key, turn in ((key, turn) for part in confirmed for key, turn in part.items()):
            value, _ = on_owner(ports, links, ports[1], "GET", key)
            if value is None or int(value) < turn:
                lost.append((key, turn, value))
        assert not lost, f"lost {len(lost)} confirmed writes: {lost[:3]}"
    print(f"ok   an upgrade node by node, in the order {order}, loses nothing under writes")


if __name__ == "__main__":
    old, new = (str(Path(path).resolve()) for path in sys.argv[1:3])
    with tempfile.TemporaryDirectory(prefix="fyrodb-upgrade-") as work:
        jobs = [(check_takeover, True), (check_takeover, False), (check_rolling, (2, 3, 0, 1)), (check_rolling, (0, 1, 2, 3))]
        for number, (check, argument) in enumerate(jobs):
            check(old, new, Path(work) / str(number), argument)
