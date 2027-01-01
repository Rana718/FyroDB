"""Exercise slot routing, migration and replication over real loopback connections."""

from contextlib import ExitStack, contextmanager
import errno
import os
from pathlib import Path
import random
import shutil
import signal
import socket
import subprocess
import sys
import tempfile
import threading
import time
import zlib

from aof_e2e import small_disk
from client import Client

PAIR = [("a", "master -", "0-16383"), ("r", "slave a", "")]
THREE = [("a", "master -", "0-8191"), ("b", "master -", "8192-16383"), ("r", "slave a", "")]
QUICK = dict(FYRODB_CLUSTER_SUSPECT_MS="1500", FYRODB_CLUSTER_HEARTBEAT_MS="300")


@contextmanager
def node(binary, directory, port, cluster_env=None):
    directory.mkdir()
    env = {k: v for k, v in os.environ.items() if not k.startswith("FYRODB_")}
    env.update(TMPDIR=str(directory), FYRODB_BIND="127.0.0.1", FYRODB_PORT=str(port), FYRODB_WORKERS="1",
               FYRODB_SHARDS="4", FYRODB_RDB_PATH=str(directory / "dump.rdb"),
               FYRODB_RDB_INTERVAL="0")
    env.update(cluster_env or {})
    with (directory / "server.log").open("w+") as log:
        proc = subprocess.Popen([binary], cwd=directory, env=env, stdout=log, stderr=log)
        try:
            deadline = time.monotonic() + 10
            while proc.poll() is None and time.monotonic() < deadline:
                try:
                    with Client(port=port, timeout=1) as client:
                        if client.call("PING") == "PONG":
                            break
                except OSError:
                    time.sleep(.05)
            else:
                raise RuntimeError(f"{directory.name} failed to start")
            yield proc
            assert proc.poll() is None or getattr(proc, "may_exit", False), \
                f"{directory.name} exited during the test"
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


def expect_error(reply, message):
    assert isinstance(reply, Exception) and str(reply) == message, (reply, message)


def owner(client, slot):
    matches = [primary[2] for lo, hi, primary, *_ in client.call("CLUSTER", "SLOTS")
               if lo <= slot <= hi]
    assert len(matches) == 1, (slot, matches)
    return matches[0]


def check_routing(a, b, ports):
    left, right = "value{bar}", "value{foo}"
    slot = b.call("CLUSTER", "KEYSLOT", right)
    moved = f"MOVED {slot} 127.0.0.1:{ports[1]}"
    payload = bytes(range(256)) * 256
    assert a.call("SET", left, payload) == "OK"
    assert b.call("SET", right, b"original") == "OK"
    cross_slot = "CROSSSLOT Keys in request don't hash to the same slot"
    expect_error(a.call("MSET", left, "bad", right, "bad"), cross_slot)
    assert b.call("GET", right) == b"original"

    # Cross the 64-command run boundary with redirects on either side of it.
    commands = [("GET", right if i in (63, 65) else left) for i in range(67)]
    a.send_pipeline([*commands, ("PING",)])
    for i in range(67):
        if i in (63, 65):
            expect_error(a.read(), moved)
        else:
            assert a.read() == payload, f"corrupt or misplaced large reply {i}"
    assert a.read() == "PONG"
    print("ok   routed binary replies, MOVED ordering and all-or-nothing CROSSSLOT rejection")


def check_overlapping_reads(writer, port):
    key = "changing{bar}"
    old = bytes(range(256)) * 256
    new = bytes(reversed(range(256))) * 257
    with Client(port=port, binary=True, timeout=10) as reader:
        for before, after in [(old, new), (new, old)]:
            assert writer.call("SET", key, before) == "OK"
            reader.send_pipeline([("GET", key)] * 65)
            assert writer.call("SET", key, after) == "OK"
            reader.send("GET", key)
            seen_after = False
            for i in range(65):
                reply = reader.read()
                assert reply == after or (not seen_after and reply == before), f"torn or stale reply {i}"
                seen_after |= reply == after
            assert reader.read() == after, "GET issued after acknowledged SET returned the old value"
    print("ok   pending large replies survive binary overwrites in both size directions")


def check_migration(a, b, ports):
    key = "import{foo}"
    slot = b.call("CLUSTER", "KEYSLOT", key)
    moved = f"MOVED {slot} 127.0.0.1:{ports[1]}"
    assert owner(a, slot) == owner(b, slot) == b"b"
    assert a.call("CLUSTER", "SETSLOT", slot, "IMPORTING", "b") == "OK"
    assert b.call("CLUSTER", "SETSLOT", slot, "MIGRATING", "a") == "OK"
    expect_error(b.call("GET", key), f"ASK {slot} 127.0.0.1:{ports[0]}")
    expect_error(a.call("SET", key, "denied"), moved)
    a.send("ASKING")
    a.send("SET", key, "imported")
    a.send("SET", key, "denied")
    assert a.read() == "OK" and a.read() == "OK"
    expect_error(a.read(), moved)
    with Client(port=ports[0], binary=True, timeout=5) as other:
        assert a.call("ASKING") == "OK"
        expect_error(other.call("GET", key), moved)
        assert a.call("GET", key) == b"imported"
        expect_error(a.call("GET", key), moved)

    for client in (b, a):
        assert client.call("CLUSTER", "SETSLOT", slot, "NODE", "a") == "OK"
    assert a.call("CLUSTER", "SETSLOT", slot, "STABLE") == "OK"
    for client in (a, b):
        assert [owner(client, k) for k in (slot-1, slot, slot+1)] == [b"b", b"a", b"b"]
    expect_error(b.call("GET", key), f"MOVED {slot} 127.0.0.1:{ports[0]}")
    assert a.call("GET", key) == b"imported"
    print("ok   ASK handoff, connection-local one-shot ASKING and live owner refresh")


def check_reads_during_handoff(a, b, ports):
    # Keys still on the source are served there; the others are asked for at the target.
    here, gone = "here{foo}", "gone{foo}"
    slot = b.call("CLUSTER", "KEYSLOT", here)
    assert b.call("SET", here, "v") == "OK"
    assert a.call("CLUSTER", "SETSLOT", slot, "IMPORTING", "b") == "OK"
    assert b.call("CLUSTER", "SETSLOT", slot, "MIGRATING", "a") == "OK"
    ask = f"ASK {slot} 127.0.0.1:{ports[0]}"
    b.send_pipeline([("GET", here), ("GET", gone), ("GET", here), ("SET", here, "w"), ("GET", here)])
    assert b.read() == b"v"
    expect_error(b.read(), ask)
    assert [b.read() for _ in range(3)] == [b"v", "OK", b"w"]
    expect_error(b.call("MGET", here, gone), "TRYAGAIN Multiple keys request during rehashing of slot")
    assert b.call("DEL", here) == 1
    expect_error(b.call("GET", here), ask)
    for client in (a, b):
        assert client.call("CLUSTER", "SETSLOT", slot, "STABLE") == "OK"
    assert a.call("HELLO")[8:12] == [b"mode", b"cluster", b"role", b"master"]
    print("ok   a slot being handed off keeps serving the keys that are still there")


def check_runs(a, b, ports):
    # Each command of a run is answered as if it had come alone.
    slot = b.call("CLUSTER", "KEYSLOT", "{foo}")
    moved, ask = (f"{kind} {slot} 127.0.0.1:{port}" for kind, port in [("MOVED", ports[1]), ("ASK", ports[0])])

    def replies(client, commands):
        client.send_pipeline(commands)
        found = [client.read() for _ in commands]
        return [str(reply) if isinstance(reply, Exception) else reply for reply in found]

    run = [("SETEX", "s{bar}", 100, "5"), ("INCR", "s{bar}"), ("INCR", "s{foo}"), ("INCR", "s{bar}"),
           ("EXPIRE", "s{bar}", "x"), ("EXPIRE", "s{bar}", 1000), ("GETRANGE", "s{foo}", 0, -1),
           ("APPEND", "s{bar}", "0"), ("INCR", "s{bar}"), ("PSETEX", "s{foo}", 1000, "v"), ("GETRANGE", "s{bar}", 0, -1)]
    invalid = "ERR invalid expire time in 'expire' command"
    assert replies(a, run) == ["OK", 6, moved, 7, invalid, 1, moved, 2, 71, moved, b"71"]
    assert 900 < a.call("TTL", "s{bar}") <= 1000

    run = [("HSET", "h{bar}", "f", "1"), ("HSET", "h{bar}", "g", "2"), ("HSET", "h{foo}", "f", "1"), ("HSET", "h{bar}", "f", "3"),
           ("HGET", "h{bar}", "f"), ("HGET", "s{bar}", "f"), ("HGET", "h{foo}", "f"), ("HGET", "h{bar}", "none"), ("HGET", "h{bar}", "g"),
           ("RPUSH", "l{bar}", "a"), ("RPUSH", "l{bar}", "b", "c"), ("RPUSH", "l{foo}", "a"), ("LRANGE", "l{bar}", 0, -1), ("LRANGE", "l{foo}", 0, -1)]
    wrong_type = "WRONGTYPE Operation against a key holding the wrong kind of value"
    assert replies(a, run) == [1, 1, moved, 0, b"3", wrong_type, moved, None, b"2", 1, 3, moved, [b"a", b"b", b"c"], moved]

    assert replies(b, [("SET", "here{foo}", "1"), ("SET", "bye{foo}", "1")]) == ["OK", "OK"]
    assert b.call("HSET", "hash{foo}", "f", "1") == 1
    assert a.call("CLUSTER", "SETSLOT", slot, "IMPORTING", "b") == "OK"
    assert b.call("CLUSTER", "SETSLOT", slot, "MIGRATING", "a") == "OK"
    run = [("INCR", "here{foo}"), ("INCR", "here{foo}"), ("INCR", "gone{foo}"), ("INCRBY", "here{foo}", 5)]
    assert replies(b, run) == [2, 3, ask, 8]
    run = [("HGET", "hash{foo}", "f"), ("HGET", "gone{foo}", "f"), ("HGET", "hash{foo}", "f"),
           ("HSET", "hash{foo}", "f", "2"), ("HSET", "gone{foo}", "f", "2"), ("HSET", "hash{foo}", "g", "2")]
    assert replies(b, run) == [b"1", ask, b"1", 0, ask, 1]
    run = [("ASKING",), ("HSET", "in{foo}", "f", "1"), ("HSET", "in{foo}", "g", "1"), ("ASKING",), ("HGET", "in{foo}", "f"),
           ("HGET", "in{foo}", "f"), ("ASKING",), ("DEL", "in{foo}")]
    assert replies(a, run) == ["OK", 1, moved, "OK", b"1", moved, "OK", 1]
    # ASKING lets in one command, whichever way that one is run.
    run = [("ASKING",), ("INCR", "in{foo}"), ("INCR", "in{foo}"), ("ASKING",), ("EXPIRE", "in{foo}", -1),
           ("INCR", "in{foo}"), ("ASKING",), ("SETEX", "in{foo}", 0, "v"), ("APPEND", "in{foo}", "v")]
    assert replies(a, run) == ["OK", 1, moved, "OK", 1, moved, "OK", "ERR invalid expire time in 'setex' command", moved]
    for client in (a, b):
        assert client.call("CLUSTER", "SETSLOT", slot, "STABLE") == "OK"
    assert b.call("DEL", "here{foo}", "bye{foo}", "hash{foo}") == 3
    print("ok   runs of commands stop at redirects, moving keys and ASKING")


def info_number(client, field):
    info = client.call("INFO").decode()
    return int(dict(line.split(":", 1) for line in info.splitlines() if ":" in line)[field])


def check_replication(a, replica):
    values = {f"row:{i}{{bar}}": bytes([i, 0, 255, 13, 10]) for i in range(130)}
    expect_error(replica.call("SET", "row:0{bar}", "bad"),
                 "READONLY You can't write against a read only replica.")
    a.send_pipeline(("SET", key, value) for key, value in values.items())
    assert all(a.read() == "OK" for _ in values)
    values["row:0{bar}"] = b"replaced\x00\xff"
    assert a.call("SET", "row:0{bar}", values["row:0{bar}"]) == "OK"
    assert a.call("DEL", "row:1{bar}") == 1
    del values["row:1{bar}"]
    target = info_number(a, "cluster_replication_next_offset") - 1
    assert target >= 132
    deadline = time.monotonic() + 15
    while info_number(replica, "cluster_replica_applied_offset") < target:
        observed_owner = owner(replica, 5061)
        assert observed_owner == b"a", f"replica changed owner to {observed_owner!r} with the primary alive"
        if time.monotonic() >= deadline:
            applied = info_number(replica, "cluster_replica_applied_offset")
            raise AssertionError(f"replica still at {applied}, expected at least {target}")
        time.sleep(.05)
    assert replica.call("SAVE") == "OK"
    return values


def freeze(process):
    # On a busy machine it can run on for a while, and confirm a write.
    process.send_signal(signal.SIGSTOP)
    stat = Path(f"/proc/{process.pid}/stat")
    wait_for(lambda: stat.read_text().rsplit(")", 1)[1].split()[0] == "T", "it was not stopped")


def wait_caught_up(primary, replica):
    target = info_number(primary, "cluster_replication_next_offset") - 1

    def caught_up():
        # v0.7.0 answers nothing else while it loads a snapshot.
        if "snapshot is installing" in str(replica.call("INFO")):
            return False
        return info_number(replica, "cluster_replica_applied_offset") == target
    wait_for(caught_up, "the replica did not catch up")


def check_unusual_changes_replicate(a, replica):
    a.send_pipeline([("SET", "n{bar}", "1", "EX", "1000"), ("INCRBY", "n{bar}", "4"), ("APPEND", "n{bar}", "0"),
                     ("SETNX", "s{bar}", "first"), ("SETNX", "s{bar}", "second"), ("GETSET", "s{bar}", "third"),
                     ("SETRANGE", "s{bar}", "5", "!"), ("EXPIRE", "s{bar}", "500"), ("INCR", "n{bar}")])
    assert [a.read() for _ in range(9)] == ["OK", 5, 2, 1, 0, b"first", 6, 1, 51]
    wait_caught_up(a, replica)
    replica.call("READONLY")
    assert [replica.call("GET", key) for key in ("n{bar}", "s{bar}")] == [b"51", b"third!"]
    assert replica.call("TTL", "n{bar}") > 900 and 400 < replica.call("TTL", "s{bar}") <= 500
    replica.call("READWRITE")
    # A key that is not text used to stop replication, and FLUSHALL never reached it.
    assert a.call("SET", b"\xff\xfe{bar}", b"\x00") == "OK"
    assert a.call("SET", "next{bar}", "v") == "OK"
    wait_caught_up(a, replica)
    assert replica.call("DBSIZE") == a.call("DBSIZE")
    assert a.call("FLUSHALL") == "OK"
    wait_for(lambda: replica.call("DBSIZE") == 0, "FLUSHALL did not reach the replica")
    assert a.call("SET", "again{bar}", "v") == "OK"
    wait_caught_up(a, replica)
    assert replica.call("DBSIZE") == 1
    print("ok   binary keys and FLUSHALL reach the replica")


def check_streams_replicate(a, replica):
    for i in range(1, 121):
        assert a.call("XADD", "s", "MAXLEN", "~", "1000", f"{i}-0", "n", str(i)) == b"%d-0" % i
    assert a.call("XGROUP", "CREATE", "s", "g", "0") == "OK"
    assert len(a.call("XREADGROUP", "GROUP", "g", "c", "COUNT", "110", "STREAMS", "s", ">")[0][1]) == 110
    assert a.call("XACK", "s", "g", "1-0", "2-0") == 2
    assert a.call("EVAL", "return redis.call('XADD', KEYS[1], '200-0', 'f', 'v')", "1", "s") == b"200-0"
    wait_caught_up(a, replica)
    assert replica.call("READONLY") == "OK"
    for command in ("XRANGE", "s", "-", "+"), ("XPENDING", "s", "g"), ("XINFO", "GROUPS", "s"):
        assert replica.call(*command) == a.call(*command), command
    print("ok   stream entries, reads of groups and acknowledgements reach the replica")


def check_restarts_keep_replicas_complete(binary, root):
    # "In sync" must mean that the replica has everything: data the primary read
    # from its snapshot, and data a crashed replica lost.
    root.mkdir()
    files = {name: str(root / f"{name}.rdb") for name in "ar"}
    with socket.socket() as reservation:
        reservation.bind(("127.0.0.1", 0))
        port = reservation.getsockname()[1]
    with node(binary, root / "seed", port, {"FYRODB_RDB_PATH": files["a"]}), \
            Client(port=port, binary=True, timeout=5) as client:
        client.send_pipeline(("SET", f"old:{i}", "v") for i in range(200))
        assert all(client.read() == "OK" for _ in range(200))
        assert client.call("SAVE") == "OK"
    with cluster(binary, root / "nodes", PAIR, files=files) as ((a, replica), _, stop):
        assert a.call("DBSIZE") == 200
        assert a.call("SET", "new", "v") == "OK"
        wait_caught_up(a, replica)
        assert replica.call("DBSIZE") == 201
        assert replica.call("SAVE") == "OK"
        a.send_pipeline(("SET", f"late:{i}", "v") for i in range(100))
        assert all(a.read() == "OK" for _ in range(100))
        wait_caught_up(a, replica)
        saved = Path(files["r"]).read_bytes()
        stop[1]()
        # What a kill -9 leaves behind: the last save, not the one at shutdown.
        Path(files["r"]).write_bytes(saved)
        Path(files["r"] + ".repl").unlink()
        with cluster.restart(1) as returned:
            wait_for(lambda: returned.call("DBSIZE") == 301, "the restarted replica stayed incomplete")
    print("ok   new and restarted replicas get data that is older than the log")


def check_healthy_startup(a, b, replica):
    slot = a.call("CLUSTER", "KEYSLOT", "startup{bar}")
    assert a.call("SET", "startup{bar}", "alive") == "OK"
    target = info_number(a, "cluster_replication_next_offset") - 1
    deadline = time.monotonic() + 15
    while True:
        for client in (a, b, replica):
            observed = owner(client, slot)
            assert observed == b"a", f"unexpected primary {observed!r} during healthy startup"
        if (all(info_number(c, "cluster_peer_healthy") == 2 for c in (a, b, replica))
                and info_number(replica, "cluster_replica_applied_offset") >= target):
            break
        if time.monotonic() >= deadline:
            raise AssertionError("cluster failed to establish healthy links and replicate the startup write")
        # Links that are never idle need heartbeats too.
        assert a.call("SET", "startup{bar}", "alive") == "OK"
        time.sleep(.05)
    print("ok   three healthy nodes converge without promoting the replica at startup")


def check_primary_loss(b, replica, stop_primary, timeout_ms):
    slot = b.call("CLUSTER", "KEYSLOT", "startup{bar}")
    started = time.monotonic()
    stop_primary()
    deadline = started + timeout_ms / 1000 + 15
    reported_unavailable_slots = False
    while True:
        owners = [owner(client, slot) for client in (b, replica)]
        info = dict(line.split(b":", 1) for line in b.call("CLUSTER", "INFO").splitlines())
        if info[b"cluster_state"] == b"fail":
            reported_unavailable_slots |= int(info[b"cluster_slots_pfail"]) + int(info[b"cluster_slots_fail"]) > 0
        elapsed = time.monotonic() - started
        if b"r" in owners:
            assert elapsed >= timeout_ms / 1000, f"primary replaced after only {elapsed:.3f}s"
        if owners == [b"r", b"r"]:
            break
        if time.monotonic() >= deadline:
            raise AssertionError(f"surviving nodes did not reassign the failed primary's slots: {owners}")
        time.sleep(.05)
    assert reported_unavailable_slots, "cluster reported healthy slots throughout the primary outage"
    assert replica.call("GET", "startup{bar}") == b"alive"
    written = replica.call("SET", "startup{bar}", "after failover")
    assert written == "OK", f"promoted primary rejected a write: {written!r}"
    assert replica.call("GET", "startup{bar}") == b"after failover"
    assert owner(b, 16383) == owner(replica, 16383) == b"b"
    print("ok   sustained primary loss triggers quorum slot reassignment after the suspicion timeout")


def wait_for(condition, message, seconds=15):
    deadline = time.monotonic() + seconds
    while not condition():
        if time.monotonic() >= deadline:
            raise AssertionError(message)
        time.sleep(.05)


def check_topology_change_keeps_the_cluster_alive(a, b, replica, ports):
    # One change on ONE node: the bus must carry it to the others, and
    # replication and heartbeats must survive the epoch it bumps.
    slot = 100
    assert a.call("CLUSTER", "SETSLOT", slot, "NODE", "b") == "OK"
    wait_for(lambda: all(owner(c, slot) == b"b" for c in (a, b, replica)),
             "a topology change made on one node did not reach the others")
    print("ok   a topology change on one node propagates to every node")

    assert a.call("SET", "after-change{bar}", "replicated") == "OK"
    target = info_number(a, "cluster_replication_next_offset") - 1
    wait_for(lambda: info_number(replica, "cluster_replica_applied_offset") >= target,
             "replication stopped after the topology epoch changed")
    wait_for(lambda: all(info_number(c, "cluster_peer_healthy") == 2 for c in (a, b, replica)),
             "peer heartbeats stopped after the topology epoch changed")
    print("ok   replication and heartbeats survive a topology epoch change")


def check_returning_primary_learns_it_was_replaced(restart_primary, port, slot, new_owner):
    with restart_primary() as revived:
        wait_for(lambda: owner(revived, slot) == new_owner,
                 "a primary that was down during failover kept its stale ownership")
    print("ok   a returning primary learns the failover it missed")


def check_failover_and_back(binary, root):
    # Two failovers in a row: the replaced primary has to follow the new one, or
    # the second loses everything written since the first.
    root.mkdir()
    files = {name: str(root / f"{name}.rdb") for name in "abr"}
    with cluster(binary, root / "nodes", THREE, files=files, **QUICK) as ((a, b, r), _, stop):
        slot = b.call("CLUSTER", "KEYSLOT", "x{bar}")
        assert a.call("SET", "x{bar}", "1") == "OK" and a.call("SET", "gone{bar}", "1") == "OK"
        wait_caught_up(a, r)
        assert r.call("DBSIZE") == 2
        stop[0]()
        wait_for(lambda: owner(r, slot) == owner(b, slot) == b"r", "no failover")
        assert r.call("DEL", "gone{bar}") == 1
        assert r.call("SET", "x{bar}", "2") == "OK" and r.call("SET", "y{bar}", "2") == "OK"

        # Back with old data, and its new primary is lost at once: old data must not win.
        with cluster.restart(0):
            pass
        with cluster.restart(0) as a:
            wait_for(lambda: a.call("DBSIZE") == 2 and info_number(a, "cluster_replica_applied_offset") > 0,
                     "the replaced primary did not follow the new one")
            wait_caught_up(r, a)
            assert Path(files["a"] + ".replaced").is_file(), "its own data was not kept"
            expect_error(a.call("SET", "x{bar}", "bad"),
                         "READONLY You can't write against a read only replica.")
            roles = {line.split()[0]: line.split()[2:4] for line in b.call("CLUSTER", "NODES").decode().splitlines()}
            assert roles["a"] == ["slave", "r"], roles
            assert r.call("SET", "z{bar}", "2") == "OK"
            wait_caught_up(r, a)
            time.sleep(1)  # some heartbeats, to tell the others that it is in sync
            stop[2]()
            wait_for(lambda: owner(a, slot) == owner(b, slot) == b"a", "no failover back")
            assert [a.call("GET", k) for k in ("x{bar}", "y{bar}", "z{bar}", "gone{bar}")] == [b"2", b"2", b"2", None]
            assert a.call("SET", "x{bar}", "3") == "OK"
            with cluster.restart(2) as r:
                wait_for(lambda: info_number(r, "cluster_replica_applied_offset") > 0, "r did not follow a")
                wait_caught_up(a, r)
                assert r.call("DBSIZE") == 3 and r.call("SAVE") == "OK"
                # Its role changes back with what it copied, not with its older log.
                assert a.call("SET", "x{bar}", "4") == "OK"
                wait_caught_up(a, r)
    print("ok   a replaced primary follows the new one, and can take over again")


def check_silent_primary_is_replaced(binary, root):
    # A frozen or unplugged machine closes no connection. Its replica has to take
    # over all the same, and once awake it must not accept a single write.
    with cluster(binary, root, THREE, **QUICK) as ((a, b, r), _, _stop):
        slot = a.call("CLUSTER", "KEYSLOT", "k{bar}")
        assert a.call("SET", "k{bar}", "before") == "OK"
        wait_caught_up(a, r)
        frozen = cluster.procs[0]
        freeze(frozen)
        try:
            wait_for(lambda: owner(r, slot) == owner(b, slot) == b"r", "a frozen primary was not replaced")
            wait_for(lambda: r.call("SET", "k{bar}", "after") == "OK", "the new primary takes no writes")
            # Waits in its socket, like that of a client that has not noticed.
            a.send_pipeline([("SET", "k{bar}", "late")] * 50)
        finally:
            frozen.send_signal(signal.SIGCONT)
        for _ in range(50):
            reply = a.read()
            assert isinstance(reply, Exception), f"a replaced primary confirmed a write: {reply!r}"
        assert r.call("GET", "k{bar}") == b"after"
        wait_for(lambda: owner(a, slot) == b"r", "the woken primary did not learn of the new one")
    print("ok   a frozen primary is replaced, and confirms no write when it wakes up")


def check_cut_off_primary_stops(binary, root):
    # Most of the others and the replica gone: they may have replaced this node.
    with cluster(binary, root, THREE, **QUICK) as ((a, b, r), _, _stop):
        assert a.call("SET", "k{bar}", "v") == "OK"
        others = cluster.procs[1:]
        # A node counts once failure reports from before it was seen have expired.
        time.sleep(1.5 + 2 * .3 + .5)
        freeze(others[1])
        try:
            until = time.monotonic() + 3
            while time.monotonic() < until:
                reply = a.call("SET", "k{bar}", "alone")
                assert reply == "OK", f"a lost replica alone stopped writes: {reply!r}"
                time.sleep(.01)
            freeze(others[0])
            wait_for(lambda: str(a.call("SET", "k{bar}", "x")).startswith("CLUSTERDOWN"),
                     "a cut-off primary kept accepting writes", 3)
            assert a.call("GET", "k{bar}") is not None, "reads go on"
            a.send_pipeline([("GETRANGE", "k{bar}", 0, -1), ("APPEND", "k{bar}", "x"), ("GETRANGE", "k{bar}", 0, -1)])
            first, refused, last = [a.read() for _ in range(3)]
            assert first == last is not None and str(refused).startswith("CLUSTERDOWN"), (first, refused, last)
            assert b"cluster_state:fail" in a.call("CLUSTER", "INFO")
        finally:
            for proc in others:
                proc.send_signal(signal.SIGCONT)
        wait_for(lambda: a.call("SET", "k{bar}", "again") == "OK", "writes did not come back")
        assert owner(a, 100) == b"a"
    print("ok   a primary cut off from the others stops accepting writes, and resumes")


def check_split_has_one_primary(binary, root):
    # The nodes cannot reach `a`, and its clients still can. Before another node
    # accepts a write to its slots, `a` must have confirmed its last.
    network = Network()
    with cluster(binary, root, THREE, network=network, **QUICK) as ((a, b, r), ports, _stop):
        slot = a.call("CLUSTER", "KEYSLOT", "k{bar}")
        assert a.call("SET", "before{bar}", "v") == "OK"
        wait_caught_up(a, r)
        for turn in range(3):
            primary, replica = (a, r) if turn % 2 == 0 else (r, a)
            name, successor = ("a", b"r") if turn % 2 == 0 else ("r", b"a")
            time.sleep(1.5 + 2 * .3 + 1)  # until all are settled, and the replica is known to be in sync
            stop, last, refused, problems = threading.Event(), [time.monotonic()], [], []

            def write():
                try:
                    with Client(port=ports[0 if primary is a else 2], binary=True, timeout=10) as client:
                        while not stop.is_set():
                            reply = client.call("SET", "k{bar}", "x")
                            if reply == "OK":
                                last[0] = time.monotonic()
                            else:
                                refused.append(str(reply).split()[0])
                except Exception as error:
                    problems.append(repr(error))

            writer = threading.Thread(target=write)
            writer.start()
            try:
                time.sleep(.3)
                network.cut(name)
                since = time.monotonic()
                wait_for(lambda: replica.call("SET", "k{bar}", "new") == "OK", "nobody took over", 15)
                first = time.monotonic()
                assert last[0] < first, "two primaries accepted writes at once"
                time.sleep(1)
                assert last[0] < first, "the old primary went on"
                assert last[0] - since < 1.5, f"it stopped only after {last[0] - since:.2f} s"
                assert refused and set(refused) == {"CLUSTERDOWN"}, set(refused)
                network.heal()
                wait_for(lambda: owner(primary, slot) == owner(b, slot) == successor, "the old primary did not learn")
                wait_for(lambda: primary.call("CLUSTER", "MYID") and b"cluster_state:ok" in b.call("INFO"), "not healthy")
            finally:
                network.heal()
                stop.set()
                writer.join()
            assert not problems, problems
            assert replica.call("GET", "k{bar}") == b"new" and replica.call("GET", "before{bar}") == b"v"
            wait_caught_up(replica, primary)
    print("ok   a split never has two primaries that accept writes, and heals")


def check_wait(binary, root):
    with cluster(binary, root / "wait", PAIR) as ((a, r), _, _stop):
        for turn in range(50):
            assert a.call("SET", "w", str(turn)) == "OK" and a.call("WAIT", 1, 5000) == 1
            assert info_number(r, "cluster_replica_applied_offset") >= turn + 1
        # Nothing to wait for, and replies in order after one that waited.
        assert a.call("WAIT", 0, 0) == 1
        a.send_pipeline([("SET", "w", "x"), ("WAIT", 1, 5000), ("GET", "w")])
        assert [a.read() for _ in range(3)] == ["OK", 1, b"x"]
        expect_error(r.call("WAIT", 0, 0), "ERR WAIT cannot be used with replica instances.")
        frozen = cluster.procs[1]
        freeze(frozen)
        try:
            assert a.call("SET", "w", "alone") == "OK"
            since = time.monotonic()
            assert a.call("WAIT", 1, 300) == 0 and .29 < time.monotonic() - since < 1
            a.send_pipeline([("WAIT", 1, 0)])
            time.sleep(.3)
        finally:
            frozen.send_signal(signal.SIGCONT)
        assert a.read() == 1
    print("ok   WAIT tells how many replicas have the writes, and gives up in time")

    with cluster(binary, root / "least", PAIR, FYRODB_CLUSTER_MIN_REPLICAS="1",
                 FYRODB_CLUSTER_MIN_REPLICAS_MAX_LAG_MS="1000") as ((a, r), _, _stop):
        wait_for(lambda: a.call("SET", "w", "v") == "OK", "writes are refused with a replica in sync")
        until = time.monotonic() + 3
        while time.monotonic() < until:
            reply = a.call("SET", "w", "v")
            assert reply == "OK", f"refused with a replica in sync: {reply!r}"
            if random.random() < .01:
                time.sleep(.2)
        frozen = cluster.procs[1]
        freeze(frozen)
        try:
            since = time.monotonic()
            wait_for(lambda: str(a.call("SET", "w", "x")).startswith("NOREPLICAS"), "writes go on alone", 3)
            assert time.monotonic() - since < 1.5
            assert a.call("GET", "w") is not None
        finally:
            frozen.send_signal(signal.SIGCONT)
        wait_for(lambda: a.call("SET", "w", "v") == "OK", "writes did not come back")
    print("ok   a primary that needs a replica refuses writes soon after it is lost")


def check_restarted_replica_follows_soon(binary, root):
    # What the primary sent as the connection broke is not waited for, however
    # long it would take to suspect a node.
    files = {name: str(root / f"{name}.rdb") for name in "ar"}
    root.mkdir()
    with cluster(binary, root / "nodes", PAIR, files=files,
                 FYRODB_CLUSTER_SUSPECT_MS="40000") as ((a, _r), _, stop):
        assert a.call("SET", "k", "v") == "OK" and a.call("WAIT", 1, 5000) == 1
        for turn in range(3):
            if turn == 0:
                stop[1]()
                time.sleep(1.5)
            with cluster.restart(1):
                assert a.call("SET", "k", str(turn)) == "OK"
                assert a.call("WAIT", 1, 8000) == 1, "the restarted replica is not fed"
    print("ok   a restarted replica is fed again at once")


def check_wait_never_overstates(binary, root):
    root.mkdir()
    # Data from a snapshot is in no log, and this replica cannot connect at all.
    files = {name: str(root / f"{name}.rdb") for name in "ar"}
    with cluster(binary, root / "filled", PAIR, files=files) as ((a, _r), _, _stop):
        assert a.call("SET", "old", "v") == "OK" and a.call("SAVE") == "OK"
    for left in root.glob("a.rdb.*"):
        left.unlink()
    Path(files["r"]).unlink(missing_ok=True)
    with cluster(binary, root / "apart", PAIR, files=files,
                 member_env={"r": {"FYRODB_CLUSTER_AUTH": "another"}}) as ((a, r), _, _stop):
        assert a.call("DBSIZE") == 1 and r.call("DBSIZE") == 0
        assert a.call("WAIT", 1, 100) == 0, "a replica without data was counted"

    # A replica that comes back empty has nothing until it is fed again.
    with cluster(binary, root / "emptied", PAIR) as ((a, r), _, stop):
        value = "x" * 100_000
        for turn in range(200):
            assert a.call("SET", f"k{turn}", value) == "OK"
        assert a.call("WAIT", 1, 10_000) == 1
        stop[1]()
        wait_for(lambda: a.call("WAIT", 0, 0) == 0, "a replica that is gone still counts")
        with cluster.restart(1) as r:
            counted = 0
            until = time.monotonic() + 20
            while not counted and time.monotonic() < until:
                counted = a.call("WAIT", 1, 1)
                held = r.call("DBSIZE")
                assert not counted or held == 200, f"counted with {held} of 200 keys"
            assert counted, "it was not fed again"

    # The node that a client waits on is replaced meanwhile.
    with cluster(binary, root / "replaced", THREE, **QUICK) as ((a, b, r), _, _stop):
        slot = a.call("CLUSTER", "KEYSLOT", "k{bar}")
        assert a.call("SET", "k{bar}", "v") == "OK" and a.call("WAIT", 1, 5000) == 1
        time.sleep(1)
        a.send_pipeline([("WAIT", 5, 0)])
        time.sleep(.2)
        frozen = cluster.procs[0]
        freeze(frozen)
        try:
            wait_for(lambda: owner(b, slot) == owner(r, slot) == b"r", "no failover")
        finally:
            frozen.send_signal(signal.SIGCONT)
        reply = a.read()
        assert str(reply).startswith("UNBLOCKED"), reply
    print("ok   WAIT counts no replica that lacks the data, and ends when the node is replaced")

    # A replica that keeps up counts, even if new writes come in all the time.
    with cluster(binary, root / "busy", PAIR, FYRODB_CLUSTER_MIN_REPLICAS="1",
                 FYRODB_CLUSTER_MIN_REPLICAS_MAX_LAG_MS="3000") as ((a, _r), ports, _stop):
        wait_for(lambda: a.call("SET", "w", "v") == "OK", "writes are refused with a replica in sync")
        until, refused = time.monotonic() + 5, []

        def write(tag):
            with Client(port=ports[0], binary=True, timeout=30) as client:
                turn = 0
                while time.monotonic() < until and not refused:
                    client.send_pipeline([("SET", f"{tag}{turn + i}", "x" * 1000) for i in range(100)])
                    turn = (turn + 100) % 2000
                    refused.extend(reply for reply in (client.read() for _ in range(100)) if reply != "OK")

        writers = [threading.Thread(target=write, args=(tag,)) for tag in "xyz"]
        for writer in writers:
            writer.start()
        for writer in writers:
            writer.join()
        assert not refused, f"refused under load: {refused[0]!r}"
    print("ok   a replica that keeps up under constant writes counts as one")


def fill_disk(process, disk):
    ballast = Path(f"/proc/{process.pid}/root{disk}") / "ballast"
    with open(ballast, "wb", buffering=0) as file:
        try:
            while file.write(bytes(4096)):
                pass
        except OSError as error:
            assert error.errno == errno.ENOSPC, error
    return ballast


def write_until_refused(client, port, key):
    """Whether writes are refused; `False` when the server is gone."""
    for _ in range(200):
        try:
            reply = client.call("SET", key, "x" * 5000)
        except (OSError, ValueError):
            try:
                client = Client(port=port, binary=True, timeout=10)
            except OSError:
                return False
            continue
        if reply != "OK":
            assert str(reply).startswith("MISCONF"), reply
            return True
    raise AssertionError("the disk never got full")


def check_full_disk(binary, root):
    root.mkdir()
    command, disk = small_disk(binary, root, 8)
    if command is None:
        return print("skip a full disk in a cluster: needs a user namespace to mount a small one")
    env = {"FYRODB_AOF": "1", "FYRODB_AOF_DIR": str(disk / "aof"), "FYRODB_AOF_REWRITE_MB": "0"}
    full = dict(binaries={"a": command}, member_env={"a": env})

    # Two nodes cannot replace one another, so the primary goes on with reads.
    with cluster(binary, root / "pair", PAIR, **full) as ((a, _r), ports, _stop):
        assert a.call("SET", "k", "v") == "OK" and a.call("WAIT", 1, 5000) == 1
        time.sleep(2)
        ballast = fill_disk(cluster.procs[0], disk)
        assert write_until_refused(a, ports[0], "fill"), "a primary that nobody can replace stopped"
        with Client(port=ports[0], binary=True, timeout=10) as client:
            assert client.call("GET", "k") == b"v"
            ballast.unlink()
            wait_for(lambda: client.call("SET", "k", "w") == "OK", "writes did not come back")

    # With a majority left, the replica takes over instead.
    with cluster(binary, root / "three", THREE, **QUICK, **full) as ((a, b, r), ports, _stop):
        slot = a.call("CLUSTER", "KEYSLOT", "k{bar}")
        assert a.call("SET", "k{bar}", "v") == "OK" and a.call("WAIT", 1, 5000) == 1
        time.sleep(2)
        fill_disk(cluster.procs[0], disk)
        assert not write_until_refused(a, ports[0], "fill{bar}"), "a primary that can be replaced went on"
        wait_for(lambda: owner(b, slot) == owner(r, slot) == b"r", "no failover")
        assert r.call("GET", "k{bar}") == b"v"
        assert cluster.procs[0].wait(10) == 1
        cluster.procs[0].may_exit = True

    # Keys do not leave a node that cannot note that they are gone.
    two = [("b", "master -", "0-8191"), ("a", "master -", "8192-16383")]
    with cluster(binary, root / "move", two, **full) as ((b, a), ports, _stop):
        slot = a.call("CLUSTER", "KEYSLOT", "{foo}")
        assert all(a.call("SET", f"k{i}{{foo}}", "v") == "OK" for i in range(20))
        time.sleep(1.5)
        fill_disk(cluster.procs[1], disk)
        assert write_until_refused(a, ports[1], "fill{foo}")
        with Client(port=ports[1], binary=True, timeout=10) as a:
            assert b.call("CLUSTER", "SETSLOT", slot, "IMPORTING", "a") == "OK"
            assert a.call("CLUSTER", "SETSLOT", slot, "MIGRATING", "b") == "OK"
            keys = [f"k{i}{{foo}}" for i in range(20)]
            reply = a.call("MIGRATE", "127.0.0.1", ports[0], "", 0, 5000, "KEYS", *keys)
            assert str(reply).startswith("MISCONF"), reply
            assert all(a.call("GET", key) == b"v" for key in keys)
            # The node that owns the slot may have room.
            assert str(a.call("SET", "k{bar}", "v")).startswith("MOVED")
    print("ok   a full disk stops a primary only if it can be replaced, and keeps its keys there")


def check_killed_primary_keeps_its_writes(binary, root):
    # Without an append-only file, writes since the last save are in the journal alone. A primary
    # back before it is replaced must have them again, and never differ from its replica.
    root.mkdir()
    harms = {
        "whole": lambda journal: None,
        "flushed": lambda journal: None,
        "damaged": lambda journal: flip_bit(journal, len(journal.read_bytes()) * 3 // 4),
        "cut short": lambda journal: journal.write_bytes(journal.read_bytes()[:-30]),
        "gone": lambda journal: journal.unlink(),
    }
    for number, (state, harm) in enumerate(harms.items()):
        for saved in (True, False):
            work = root / f"{number}{saved}"
            work.mkdir()
            files = {name: str(work / f"{name}.rdb") for name in "ar"}
            loses = state not in ("whole", "flushed")
            with cluster(binary, work / "nodes", PAIR, files=files, **(QUICK if loses else {})) as ((a, r), _, stop):
                for turn in range(50):
                    assert a.call("SET", f"k{turn}", "old") == "OK"
                if saved:
                    assert a.call("SAVE") == "OK"
                for turn in range(50):
                    assert a.call("SET", f"late{turn}", "v") == "OK"
                assert a.call("SET", "k0", "new") == "OK" and a.call("DEL", "k1") == 1
                assert a.call("SET", "ttl", "v", "PX", 600_000) == "OK"
                if state == "flushed":
                    assert a.call("FLUSHALL") == "OK" and a.call("SET", "k0", "new") == "OK"
                assert a.call("WAIT", 1, 5000) == 1
                if loses:
                    # Until it is noted how far the journal went.
                    time.sleep(1.3)
                cluster.kill(0)
                harm(Path(files["a"] + ".repllog"))
                with cluster.restart(0) as a:
                    if loses:
                        # It has to leave the writes to the node that has them.
                        a, r = r, a
                    wait_for(lambda: a.call("SET", "after", "v") == "OK", f"{state}: no writes after the restart", 15)
                    wait_for(lambda: a.call("WAIT", 1, 1000) == 1, "the other did not follow", 15)
                    r.call("READONLY")
                    keys = sorted(a.call("KEYS", "*"))
                    assert keys == sorted(r.call("KEYS", "*")), f"{state}: they hold different keys"
                    assert all(a.call("GET", key) == r.call("GET", key) for key in keys), f"{state}: values differ"
                    if state == "flushed":
                        assert keys == [b"after", b"k0"], (keys, saved)
                    else:
                        assert len(keys) == 101 and a.call("GET", "k0") == b"new", (len(keys), saved)
                        assert a.call("GET", "k1") is None and 0 < a.call("PTTL", "ttl") <= 600_000
    print("ok   a killed primary has its writes back from the journal, or its replica takes over with them")


def check_primary_without_its_writes_is_replaced(binary, root):
    # It cannot get back what its damaged journal had, but a replica has it all.
    root.mkdir()
    files = {name: str(root / f"{name}.rdb") for name in "abr"}
    with cluster(binary, root / "nodes", THREE, files=files, **QUICK) as ((a, b, r), _, _stop):
        for turn in range(50):
            assert a.call("SET", f"k{turn}{{bar}}", "v") == "OK"
        assert a.call("WAIT", 1, 5000) == 1
        time.sleep(1)
        cluster.kill(0)
        journal = Path(files["a"] + ".repllog")
        flip_bit(journal, len(journal.read_bytes()) // 2)
        slot = b.call("CLUSTER", "KEYSLOT", "{bar}")
        with cluster.restart(0) as a:
            wait_for(lambda: owner(a, slot) == owner(b, slot) == owner(r, slot) == b"r", "it was not replaced", 15)
            assert r.call("DBSIZE") == 50, "writes are lost"
            wait_for(lambda: r.call("SET", "after{bar}", "v") == "OK", "no writes after the takeover")
            wait_for(lambda: a.call("DBSIZE") == 51, "it does not follow the new primary", 15)
    print("ok   a primary that lost writes lets a replica that has them take over")


def check_pair_gets_its_writes_back(binary, root):
    # The other node alone is no majority, so the one that lost writes votes too.
    # After a power failure the file can end early without a sign of it.
    root.mkdir()

    def lose_power(journal):
        run = Path(str(journal) + ".run")
        noted = run.read_bytes()
        assert noted[8:] == Path("/proc/sys/kernel/random/boot_id").read_bytes()
        run.write_bytes(bytes(8) + b"another run")
        cut_off(journal)

    def cut_off(journal):
        data, end = journal.read_bytes(), 21
        ends = []
        while end < len(data):
            end += 8 + int.from_bytes(data[end:end + 4], "little")
            ends.append(end)
        journal.write_bytes(data[:ends[-10]])

    harms = {"damaged": lambda journal: flip_bit(journal, len(journal.read_bytes()) // 2), "power": lose_power,
             "cut": cut_off}
    for state, harm in harms.items():
        work = root / state
        work.mkdir()
        files = {name: str(work / f"{name}.rdb") for name in "ar"}
        with cluster(binary, work / "nodes", PAIR, files=files, **QUICK) as ((a, r), _, _stop):
            for turn in range(50):
                assert a.call("SET", f"k{turn}", "v") == "OK"
            assert a.call("WAIT", 1, 5000) == 1
            time.sleep(1.3)
            cluster.kill(0)
            harm(Path(files["a"] + ".repllog"))
            with cluster.restart(0) as a:
                wait_for(lambda: r.call("SET", "after", "v") == "OK", f"{state}: no takeover", 15)
                assert r.call("DBSIZE") == 51, f"{state}: writes are lost"
                wait_for(lambda: a.call("DBSIZE") == 51, f"{state}: it does not follow", 15)
                reply = a.call("SET", "k0", "w")
                assert str(reply).startswith(("MOVED", "READONLY")), repr(reply)
    print("ok   one of two nodes that lost writes lets the other take over")


def check_writes_that_cannot_be_kept_are_refused(binary, root):
    root.mkdir()

    # The journal's disk is full.
    command, disk = small_disk(binary, root, 8)
    if command is None:
        print("skip a journal on a full disk: needs a user namespace to mount a small one")
    else:
        env = {"a": {"FYRODB_RDB_PATH": str(disk / "a.rdb")}}
        with cluster(binary, root / "full", PAIR, binaries={"a": command}, member_env=env) as ((a, r), ports, _stop):
            assert a.call("SET", "k", "v") == "OK" and a.call("WAIT", 1, 5000) == 1
            ballast = fill_disk(cluster.procs[0], disk)
            assert write_until_refused(a, ports[0], "fill")
            with Client(port=ports[0], binary=True, timeout=10) as client:
                assert client.call("GET", "k") == b"v"
                ballast.unlink()
                wait_for(lambda: client.call("SET", "k", "w") == "OK", "writes did not come back")
                assert client.call("WAIT", 1, 5000) == 1
                r.call("READONLY")
                assert r.call("GET", "k") == b"w" and r.call("GET", "fill") == client.call("GET", "fill")
            journal = Path(f"/proc/{cluster.procs[0].pid}/root{disk}") / "a.rdb.repllog"
            data, at = journal.read_bytes(), 21
            while at < len(data):
                size = int.from_bytes(data[at:at + 4], "little")
                record = data[at + 8:at + 8 + size]
                assert zlib.crc32(record) == int.from_bytes(data[at + 4:at + 8], "little"), "a torn record"
                at += 8 + size

    # Saves fail for good, and no replica has what the journal cannot drop.
    files = {name: str(root / f"{name}.rdb") for name in "ar"}
    with cluster(binary, root / "unsaved", PAIR, files=files) as ((a, _r), _, stop):
        assert a.call("SET", "k", "v") == "OK" and a.call("WAIT", 1, 5000) == 1
        blocker = Path(files["a"] + ".tmp")
        blocker.mkdir()
        stop[1]()
        value, written = "x" * 1_000_000, 0

        def write():
            nonlocal written
            reply = a.call("SET", f"big{written}", value)
            written += reply == "OK"
            return reply

        reply = "OK"
        while reply == "OK" and written < 3000:
            reply = write()
            time.sleep(0.002)
        assert str(reply).startswith("MISCONF"), "the journal grows without end"
        assert a.call("GET", "k") == b"v"
        cluster.kill(0)
        with cluster.restart(0) as a:
            assert a.call("DBSIZE") == written + 1, (a.call("DBSIZE"), written)
            blocker.rmdir()
            wait_for(lambda: write() == "OK", "writes did not come back", 45)
    shutil.rmtree(root)  # hundreds of megabytes
    print("ok   a primary refuses writes that a crash would lose")


def check_journal_is_saved_before_it_is_dropped(binary, root):
    # Without an append-only file or periodic saves, and with more written than
    # a journal keeps.
    root.mkdir()
    files = {name: str(root / f"{name}.rdb") for name in "ar"}
    with cluster(binary, root / "nodes", PAIR, files=files) as ((a, _r), _, _stop):
        value = "x" * 100_000

        def write(turn):
            assert a.call("SET", f"turn{turn}", "v") == "OK"
            for start in range(0, 1000, 20):
                a.send_pipeline([("SET", f"k{start + i}", f"{turn}-{value}") for i in range(20)])
                assert all(a.read() == "OK" for _ in range(20))
            return sum(file.stat().st_size for file in root.glob("a.rdb.repllog*"))

        # 100 MB a turn. After a slow save, the server waits longer for the next.
        turn = 0
        while write(turn) >= 300 << 20 or turn < 3:
            assert turn < 20, "nothing of the journal is dropped"
            turn += 1
            time.sleep(2)
        # No time for a save of the last one.
        turn += 1
        write(turn)
        assert Path(files["a"]).is_file(), "nothing was saved"
        cluster.kill(0)
        with cluster.restart(0) as a:
            assert a.call("DBSIZE") == 1001 + turn, a.call("DBSIZE")
            last = f"{turn}-".encode()
            assert all(a.call("GET", f"k{i}").startswith(last) for i in range(1000)), "older values came back"
    shutil.rmtree(root)  # hundreds of megabytes
    print("ok   a killed primary has every write back, however many there were")


def check_rejected_record_is_not_sent_forever(binary, root):
    root.mkdir()
    files = {name: str(root / f"{name}.rdb") for name in "ar"}
    aof = {"a": {"FYRODB_AOF": "1", "FYRODB_AOF_DIR": str(root / "aof")}}
    with cluster(binary, root / "nodes", PAIR, files=files, member_env=aof) as ((a, _r), _, stop):
        assert a.call("SET", "k0", "v") == "OK" and a.call("WAIT", 1, 5000) == 1
        stop[1]()
        for turn in range(1, 10):
            assert a.call("SET", f"k{turn}", "v") == "OK"
        stop[0]()
        # A record for the wrong slot, which a replica does not take.
        journal = Path(files["a"] + ".repllog")
        data, at = bytearray(journal.read_bytes()), 21
        for _ in range(5):
            at += 8 + int.from_bytes(data[at:at + 4], "little")
        end = at + 8 + int.from_bytes(data[at:at + 4], "little")
        data[at + 17] ^= 1
        data[at + 4:at + 8] = zlib.crc32(data[at + 8:end]).to_bytes(4, "little")
        journal.write_bytes(data)
        with cluster.restart(0) as a, cluster.restart(1) as r:
            wait_for(lambda: r.call("DBSIZE") == 10, "the replica is stuck", 15)
            assert a.call("SET", "after", "v") == "OK" and a.call("WAIT", 1, 5000) == 1
    print("ok   a replica that rejects a record gets a snapshot instead")


def flip_bit(path, at):
    data = bytearray(path.read_bytes())
    data[at] ^= 1
    path.write_bytes(data)


def check_unsynced_replica_is_not_promoted(binary, root):
    root.mkdir()
    files = {name: str(root / f"{name}.rdb") for name in "abr"}
    with cluster(binary, root / "nodes", THREE, files=files, **QUICK) as ((a, b, r), _, stop):
        slot = b.call("CLUSTER", "KEYSLOT", "x{bar}")
        assert a.call("SET", "x{bar}", "1") == "OK"
        wait_caught_up(a, r)
        stop[2]()
        stop[0]()
        Path(files["r"]).unlink()
        with cluster.restart(2) as empty:
            time.sleep(4)
            assert owner(empty, slot) == owner(b, slot) == b"a", "an empty replica replaced its primary"
            with cluster.restart(0) as a:
                assert a.call("GET", "x{bar}") == b"1"
                wait_for(lambda: empty.call("DBSIZE") == 1, "the replica did not catch up")
    print("ok   a replica without its primary's data is not promoted")


def check_replicate_at_runtime(binary, root):
    root.mkdir()
    members = [("a", "master -", "0-16383"), ("r", "master -", "")]
    files = {name: str(root / f"{name}.rdb") for name in "ar"}
    with cluster(binary, root / "nodes", members, files=files) as ((a, r), _, _stops):
        for i in range(50):
            assert a.call("SET", f"before:{i}", "v") == "OK"
        expect_error(r.call("CLUSTER", "REPLICATE", "nobody"), "ERR Unknown node")
        expect_error(a.call("CLUSTER", "REPLICATE", "r"),
                     "ERR To set a master the node must be empty and without assigned slots.")
        assert r.call("CLUSTER", "REPLICATE", "a") == "OK"
        assert a.call("SET", "after", "v") == "OK"
        wait_for(lambda: r.call("DBSIZE") == 51, "CLUSTER REPLICATE copied nothing")
        assert a.call("DEL", "after") == 1
        wait_for(lambda: r.call("DBSIZE") == 50, "a delete did not reach the new replica")
    print("ok   CLUSTER REPLICATE takes effect at once")


def check_replica_leaves_the_aof_alone(binary, root):
    # The snapshot made for a replica is not one a restart loads.
    root.mkdir()
    (root / "aof").mkdir()
    env = {"FYRODB_AOF": "1", "FYRODB_AOF_DIR": str(root / "aof")}
    members = [("a", "master -", "0-16383"), ("r", "master -", "")]
    files = {name: str(root / f"{name}.rdb") for name in "ar"}
    with cluster(binary, root / "nodes", members, files=files, member_env={"a": env}) as ((a, r), _, _stops):
        a.send_pipeline(("SET", f"k:{i}", "v") for i in range(200))
        assert all(a.read() == "OK" for _ in range(200))
        assert r.call("CLUSTER", "REPLICATE", "a") == "OK"
        wait_for(lambda: r.call("DBSIZE") == 200, "the replica has no snapshot")
        time.sleep(1.2)  # the append-only file is written every second
        copy = root / "copy"
        shutil.copytree(root / "aof", copy)
    with socket.socket() as reservation:
        reservation.bind(("127.0.0.1", 0))
        port = reservation.getsockname()[1]
    with node(binary, root / "crashed", port, {"FYRODB_AOF": "1", "FYRODB_AOF_DIR": str(copy)}), \
            Client(port=port, binary=True, timeout=5) as client:
        assert client.call("DBSIZE") == 200, "a joining replica cost the primary its append-only file"
    print("ok   a joining replica leaves the append-only file whole")


class SlotClient:
    """Follows MOVED, ASK and TRYAGAIN."""

    def __init__(self, ports):
        self.links = {port: Client(port=port, binary=True, timeout=10) for port in ports}
        self.home = ports[0]

    def call(self, *command):
        port, asking = self.home, False
        deadline = time.monotonic() + 10
        while time.monotonic() < deadline:
            link = self.links[port]
            if asking:
                assert link.call("ASKING") == "OK"
            reply = link.call(*command)
            if not isinstance(reply, Exception):
                return reply
            kind, *rest = str(reply).split()
            asking = kind == "ASK"
            if kind in ("MOVED", "ASK"):
                port = int(rest[1].rsplit(":", 1)[1])
                if kind == "MOVED":
                    self.home = port
            elif kind == "TRYAGAIN":
                port = self.home
                time.sleep(.001)
            else:
                raise reply
        raise AssertionError(f"{command} was redirected for 10 seconds")


def move_slot(source, target, target_port, slot, source_id, target_id):
    assert target.call("CLUSTER", "SETSLOT", slot, "IMPORTING", source_id) == "OK"
    assert source.call("CLUSTER", "SETSLOT", slot, "MIGRATING", target_id) == "OK"
    while keys := source.call("CLUSTER", "GETKEYSINSLOT", slot, 50):
        reply = source.call("MIGRATE", "127.0.0.1", target_port, "", 0, 5000, "REPLACE", "KEYS", *keys)
        assert reply in ("OK", "NOKEY"), reply
    for client in (target, source):
        assert client.call("CLUSTER", "SETSLOT", slot, "NODE", target_id) == "OK"


def check_slot_move(binary, root):
    members = [("a", "master -", "0-8191"), ("b", "master -", "8192-16383"),
               ("ra", "slave a", ""), ("rb", "slave b", "")]
    with cluster(binary, root, members) as ((a, b, ra, rb), ports, _):
        slot = b.call("CLUSTER", "KEYSLOT", "{foo}")
        cold = {b"cold%d\xff{foo}" % i: bytes([i % 256, 0, 255]) for i in range(500)}
        b.send_pipeline(("SET", key, value) for key, value in cold.items())
        assert all(b.read() == "OK" for _ in cold)
        assert b.call("ZADD", "rank{foo}", "1.5", "m") == 1 and b.call("SET", "ttl{foo}", "v", "EX", 1000) == "OK"

        keep = "Can't assign hashslot to a different node while I still hold keys for this hash slot."
        expect_error(b.call("CLUSTER", "SETSLOT", slot, "NODE", "a"), f"ERR {keep}")
        assert isinstance(b.call("MIGRATE", "127.0.0.1", ports[0], "ttl{foo}", 0, 1000), Exception)
        assert b.call("EXISTS", "ttl{foo}") == 1

        stop, problems = threading.Event(), []

        def write(worker):
            try:
                client, counts, turn = SlotClient([ports[1], ports[0]]), {}, 0
                while not stop.is_set():
                    turn += 1
                    key = f"n{worker}-{turn % 5}{{foo}}"
                    counts[key] = counts.get(key, 0) + 1
                    assert client.call("INCR", key) == counts[key], key
                    if turn % 7 == 0:
                        assert client.call("DEL", key) == 1 and client.call("GET", key) is None, key
                        del counts[key]
                for key, count in counts.items():
                    assert client.call("GET", key) == str(count).encode(), key
            except Exception as error:
                problems.append(repr(error))

        writers = [threading.Thread(target=write, args=(n,)) for n in range(3)]
        for writer in writers:
            writer.start()
        nodes = [(b, "b", ports[1]), (a, "a", ports[0])]
        for turn in range(21):
            (source, source_id, _), (target, target_id, port) = nodes[turn % 2], nodes[1 - turn % 2]
            move_slot(source, target, port, slot, source_id, target_id)
        stop.set()
        for writer in writers:
            writer.join()
        assert not problems, problems

        assert b.call("CLUSTER", "COUNTKEYSINSLOT", slot) == 0
        a.send_pipeline(("GET", key) for key in cold)
        assert [a.read() for _ in cold] == list(cold.values())
        assert a.call("ZSCORE", "rank{foo}", "m") == b"1.5" and 900 < a.call("TTL", "ttl{foo}") <= 1000
        wait_for(lambda: ra.call("DBSIZE") == a.call("DBSIZE") and rb.call("DBSIZE") == 0,
                 "the replicas did not follow the move")
    print("ok   MIGRATE moves a slot under writes, without losing or reviving a key")


def check_commands_follow_their_slot(binary, root):
    members = [("a", "master -", "0-8191"), ("b", "master -", "8192-16383")]
    with cluster(binary, root, members) as ((a, b), ports, _):
        slot = b.call("CLUSTER", "KEYSLOT", "{foo}")
        moved = lambda port: f"MOVED {slot} 127.0.0.1:{port}"
        # A transaction that cannot run here in full does not run at all.
        assert a.call("MULTI") == "OK" and a.call("SET", "x{bar}", "1") == "QUEUED"
        expect_error(a.call("SET", "y{foo}", "1"), moved(ports[1]))
        expect_error(a.call("EXEC"), "EXECABORT Transaction discarded because of previous errors.")
        assert a.call("GET", "x{bar}") is None

        assert b.call("MULTI") == "OK"
        assert b.call("INCR", "n{foo}") == b.call("INCR", "n{foo}") == "QUEUED"
        with Client(port=ports[1], binary=True, timeout=10) as blocked, \
                Client(port=ports[1], binary=True, timeout=10) as mover:
            blocked.send("BLPOP", "queue{foo}", "30")
            wait_for(lambda: info_number(mover, "blocked_clients") == 1, "the client did not block")
            move_slot(mover, a, ports[0], slot, "b", "a")
            expect_error(b.call("EXEC"), moved(ports[0]))
            expect_error(blocked.read(), moved(ports[0]))
        assert a.call("INCR", "n{foo}") == 1
    print("ok   transactions run in full or not at all, and blocked clients follow a moved slot")


def check_replica_reads(binary, root):
    with cluster(binary, root, PAIR) as ((a, r), ports, _):
        member = b"\xff\x00\x80"
        assert a.call("SET", "k", member) == "OK" and a.call("RPUSH", "l", member, "t") == 2
        assert a.call("ZADD", "z", "1", member) == 1 and a.call("HSET", "h", member, member) == 1
        moved = f"MOVED {r.call('CLUSTER', 'KEYSLOT', 'k')} 127.0.0.1:{ports[0]}"
        wait_for(lambda: "installing" not in str(r.call("GET", "k")), "the replica has no snapshot")
        expect_error(r.call("GET", "k"), moved)
        assert r.call("READONLY") == "OK"
        wait_for(lambda: r.call("HGET", "h", member) == member, "the replica does not answer reads")
        r.send_pipeline([("GET", "k")] * 50 + [("LRANGE", "l", 0, -1), ("ZSCORE", "z", member), ("MGET", "k")])
        assert [r.read() for _ in range(53)] == [member] * 50 + [[member, b"t"], b"1", [member]]
        r.send_pipeline([("HGET", "h", member)] * 5 + [("GETRANGE", "k", 0, 0)] * 3 + [("APPEND", "k", "x"), ("GETRANGE", "k", 0, 0)])
        found = [r.read() for _ in range(10)]
        assert found[:8] == [member] * 5 + [member[:1]] * 3 and found[9] == member[:1], found
        expect_error(found[8], "READONLY You can't write against a read only replica.")
        expect_error(r.call("SET", "k", "v"), "READONLY You can't write against a read only replica.")
        assert r.call("READWRITE") == "OK"
        expect_error(r.call("GET", "k"), moved)
    print("ok   a READONLY client reads from a replica, and only it")


def _file_checksum(data):
    value = 0xCBF29CE484222325
    for byte in data:
        value ^= byte
        value = (value * 0x100000001B3) & 0xFFFFFFFFFFFFFFFF
    return value


def complete_config(config):
    checksum = _file_checksum(config.encode())
    return config + f"# fyrodb-file-meta 0 {checksum:016x}\n"


def bind_restartable(sock):
    # Below the range for outgoing connections: one of those could take the port
    # of a stopped node, which then cannot start again.
    while True:
        try:
            return sock.bind(("127.0.0.1", random.randrange(12000, 32000)))
        except OSError as error:
            if error.errno != errno.EADDRINUSE:
                raise


class Network:
    """Passes the cluster bus on, and can cut a node off without closing anything."""

    HEADER = 48

    def __init__(self):
        self.names, self.cut_off, self.healed = {}, None, threading.Event()
        self.healed.set()

    def cut(self, name):
        self.cut_off = name
        self.healed.clear()

    def heal(self):
        self.cut_off = None
        self.healed.set()

    @staticmethod
    def stable_id(name):
        value = 0xcbf29ce484222325
        for byte in name.encode():
            value = (value ^ byte) * 0x1000000001b3 % 2**64
        return value

    @contextmanager
    def link(self, name, port):
        self.names[self.stable_id(name)] = name
        open_sockets = []
        with socket.socket() as listener:
            bind_restartable(listener)
            listener.listen(64)
            threading.Thread(target=self.accept, args=(listener, name, port, open_sockets), daemon=True).start()
            try:
                yield listener.getsockname()[1]
            finally:
                self.heal()
                # `close` alone does not wake the threads that wait in them.
                for sock in [listener, *open_sockets]:
                    try:
                        sock.shutdown(socket.SHUT_RDWR)
                    except OSError:
                        pass

    def accept(self, listener, name, port, open_sockets):
        while True:
            try:
                client, _ = listener.accept()
            except OSError:
                return
            open_sockets.append(client)
            threading.Thread(target=self.serve, args=(client, name, port, open_sockets), daemon=True).start()

    def serve(self, client, name, port, open_sockets):
        # Every frame names its sender, by the hash that `stable_id` in server.rs makes.
        try:
            header = client.recv(self.HEADER, socket.MSG_WAITALL)
            source = self.names[int.from_bytes(header[16:24], "big")]
            self.wait_if_cut(name, source)
            server = socket.create_connection(("127.0.0.1", port), timeout=5)
        except OSError:
            return client.close()
        server.settimeout(None)
        open_sockets.append(server)
        threading.Thread(target=self.pump, args=(server, client, b"", name, source), daemon=True).start()
        self.pump(client, server, header, name, source)

    def wait_if_cut(self, *ends):
        while self.cut_off and self.cut_off in ends:
            self.healed.wait()

    def pump(self, reader, writer, data, *ends):
        try:
            while True:
                self.wait_if_cut(*ends)
                writer.sendall(data)
                data = reader.recv(65536)
                if not data:
                    break
        except OSError:
            pass
        for sock in (reader, writer):
            try:
                sock.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass


@contextmanager
def cluster(binary, root, members, binaries=None, files=None, member_env=None, network=None, **settings):
    # `binaries` maps a node name to another server binary, for rolling upgrades.
    # `network` puts a `Network` between the nodes.
    root.mkdir()
    with ExitStack() as stack:
        count = len(members)
        sockets = [stack.enter_context(socket.socket()) for _ in range(2 * count)]
        for sock in sockets:
            bind_restartable(sock)
        ports = [sock.getsockname()[1] for sock in sockets]
        bus = ports[count:]
        if network:
            bus = [stack.enter_context(network.link(name, port)) for (name, *_), port in zip(members, bus)]
        config = "".join(f"{name} 127.0.0.1:{ports[i]}@127.0.0.1:{bus[i]} "
                         f"{role} 1 0 connected {slots}\n"
                         for i, (name, role, slots) in enumerate(members))
        stop = []
        envs = []
        procs = []
        for i, (name, _, _) in enumerate(members):
            conf = root / f"{name}.conf"
            conf.write_text(complete_config(config))
            sockets[i].close()
            sockets[i+count].close()
            lifetime = stack.enter_context(ExitStack())
            stop.append(lifetime.close)
            envs.append({
                **settings,
                "FYRODB_CLUSTER_ENABLED": "true", "FYRODB_NODE_ID": name,
                "FYRODB_WORKERS": "2" if name == "a" else "1",
                "FYRODB_CLUSTER_PORT": str(ports[i+count]), "FYRODB_CLUSTER_CONFIG_FILE": str(conf),
                **({"FYRODB_RDB_PATH": files[name]} if files else {}),
                **(member_env or {}).get(name, {}),
            })
            procs.append(lifetime.enter_context(
                node((binaries or {}).get(name, binary), root / name, ports[i], envs[i])))
        clients = [stack.enter_context(Client(port=p, binary=True, timeout=10))
                   for p in ports[:count]]
        for client, (name, _, _) in zip(clients, members):
            assert client.call("CLUSTER", "MYID") == name.encode()
        # A primary with a replica takes writes once it is in touch with the others.
        for client, (_, role, _) in zip(clients, members):
            if role.startswith("master"):
                wait_for(lambda: b"cluster_state:ok" in client.call("INFO"), "a primary did not get ready")
        restarts = []

        @contextmanager
        def restart(index):
            restarts.append(index)
            name = members[index][0]
            with node(binary, root / f"{name}-restarted{len(restarts)}", ports[index], envs[index]), \
                    Client(port=ports[index], binary=True, timeout=10) as client:
                yield client

        def kill(index):
            procs[index].may_exit = True
            procs[index].kill()
            procs[index].wait()

        cluster.kill = kill
        cluster.restart = restart
        cluster.procs = procs
        yield clients, ports[:count], stop


PRIMARIES = [("a", "master -", "0-8191"), ("b", "master -", "8192-16383")]


def check_collection_edits(binary, root):
    files = {name: str(root / f"{name}.rdb") for name in "ar"}
    with cluster(binary, root, PAIR, files=files) as ((a, r), _, _):
        assert r.call("READONLY") == "OK"
        fields = [(str(i), "old" * 32) for i in range(128)]
        assert a.call("HSET", "h", *(x for pair in fields for x in pair)) == 128
        assert a.call("RPUSH", "l", *[v for _, v in fields]) == 128
        assert a.call("ZADD", "z", *(x for i, _ in fields for x in (i, i))) == 128
        assert a.call("WAIT", 1, 5000) == 1
        assert a.call("SAVE") == "OK"
        journal = Path(files["a"] + ".repllog")
        cases = [
            (lambda i: ("HSET", "h", "0", i), ("HGET", "h", "0"), 0),
            (lambda i: ("LSET", "l", -1, i), ("LINDEX", "l", -1), "OK"),
            (lambda i: ("ZADD", "z", i, "0"), ("ZSCORE", "z", "0"), 0),
        ]
        for update, read, reply in cases:
            assert a.call(*update(100)) == reply
            start = journal.stat().st_size
            for i in range(101, 117):
                assert a.call(*update(i)) == reply
            assert a.call("WAIT", 1, 5000) == 1
            assert r.call(*read) == b"116"
            # Allow a full record if a background save crosses the run.
            assert 0 < journal.stat().st_size - start < 32000
        cluster.kill(0)
        with cluster.restart(0) as restarted:
            for _, read, _ in cases:
                assert restarted.call(*read) == b"116"
            assert restarted.call("HGET", "h", "1") == b"old" * 32
            assert restarted.call("LLEN", "l") == restarted.call("ZCARD", "z") == 128
    print("ok   collection overwrites reach a replica and survive a primary crash")


def first_half(binary, root):
    with cluster(binary, root / "routing", PRIMARIES) as ((a, b), ports, _):
        check_routing(a, b, ports)
        check_overlapping_reads(a, ports[0])
        assert b.call("DEL", "value{foo}") == 1
        check_reads_during_handoff(a, b, ports)
        check_runs(a, b, ports)
        check_migration(a, b, ports)

    with cluster(binary, root / "replication", PAIR) as ((a, replica), _, _stops):
        values = check_replication(a, replica)

    with socket.socket() as reservation:
        reservation.bind(("127.0.0.1", 0))
        port = reservation.getsockname()[1]
    snapshot = root / "replication" / "r" / "dump.rdb"
    assert snapshot.is_file()
    with node(binary, root / "restored", port, {"FYRODB_RDB_PATH": str(snapshot)}), \
            Client(port=port, binary=True, timeout=5) as client:
        assert client.call("DBSIZE") == len(values)
        assert client.call("GET", "row:1{bar}") is None
        assert all(client.call("GET", key) == value for key, value in values.items())
    print("ok   replica rejects writes and restores every acknowledged binary row and deletion")

    with cluster(binary, root / "unusual", PAIR) as ((a, replica), _, _stops):
        check_unusual_changes_replicate(a, replica)
        check_streams_replicate(a, replica)
    check_collection_edits(binary, root / "edits")
    check_restarts_keep_replicas_complete(binary, root / "restarts")
    check_replicate_at_runtime(binary, root / "replicate")
    check_replica_leaves_the_aof_alone(binary, root / "aof")
    check_slot_move(binary, root / "move")
    check_commands_follow_their_slot(binary, root / "follow")
    check_replica_reads(binary, root / "reads")
    check_failover_and_back(binary, root / "back")
    check_unsynced_replica_is_not_promoted(binary, root / "unsynced")
    check_silent_primary_is_replaced(binary, root / "silent")
    check_cut_off_primary_stops(binary, root / "cutoff")
    check_split_has_one_primary(binary, root / "split")
    check_wait(binary, root)
    check_restarted_replica_follows_soon(binary, root / "soon")
    check_wait_never_overstates(binary, root / "honest")


def second_half(binary, root):
    check_full_disk(binary, root / "full")
    check_killed_primary_keeps_its_writes(binary, root / "killed")
    check_primary_without_its_writes_is_replaced(binary, root / "lost")
    check_pair_gets_its_writes_back(binary, root / "lost-pair")
    check_writes_that_cannot_be_kept_are_refused(binary, root / "refused")
    check_journal_is_saved_before_it_is_dropped(binary, root / "long")
    check_rejected_record_is_not_sent_forever(binary, root / "rejected")

    timeout_ms = 6000
    with cluster(binary, root / "startup", [*PRIMARIES, ("r", "slave a", "")],
                 FYRODB_CLUSTER_SUSPECT_MS=str(timeout_ms)) as (clients, _, stop):
        check_healthy_startup(*clients)
        check_primary_loss(clients[1], clients[2], stop[0], timeout_ms)

    # After a topology change too: every bus frame used to carry the startup epoch, so the
    # first change silently stopped replication, heartbeats and failover.
    timeout_ms = 3000
    with cluster(binary, root / "changed", [*PRIMARIES, ("r", "slave a", "")],
                 FYRODB_CLUSTER_SUSPECT_MS=str(timeout_ms)) as (clients, ports, stop):
        check_healthy_startup(*clients)
        check_topology_change_keeps_the_cluster_alive(*clients, ports)
        check_primary_loss(clients[1], clients[2], stop[0], timeout_ms)
        slot = clients[1].call("CLUSTER", "KEYSLOT", "startup{bar}")
        check_returning_primary_learns_it_was_replaced(
            lambda: cluster.restart(0), ports[0], slot, b"r")


def main(binary, half=None):
    for number, checks in (("1", first_half), ("2", second_half)):
        if half in (None, number):
            with tempfile.TemporaryDirectory(prefix="fyro-cluster-e2e-") as tmp:
                checks(binary, Path(tmp))


if __name__ == "__main__":
    main(str(Path(sys.argv[1]).resolve()), *sys.argv[2:])
