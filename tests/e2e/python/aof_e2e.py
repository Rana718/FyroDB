"""E2E test for AOF persistence across kill -9 with TTL preservation."""

from concurrent.futures import ThreadPoolExecutor
import os
import random
import resource
import shlex
import shutil
import subprocess
from pathlib import Path
import sys
import tempfile
import threading
import time

sys.path.insert(0, str(Path(__file__).resolve().parent))
from client import Client, check, start_server


def main(binary):
    with tempfile.TemporaryDirectory(prefix="fyro-aof-e2e-") as tmp:
        work = Path(tmp)
        aof_env = {"FYRODB_AOF": "1", "FYRODB_AOF_DIR": str(work / "aof"), "FYRODB_AOF_FSYNC": "always"}
        with start_server(binary, work, extra_env=aof_env, kill_on_exit=True) as (proc, port):
            with Client(port=port, timeout=10) as c:
                for i in range(100):
                    assert c.call("SET", f"aof:k:{i}", f"val:{i}", "EX", "60") == "OK"
            proc.kill()
            proc.wait()

        assert not (work / "dump.rdb").exists(), "RDB should not be written when RDB_INTERVAL=0"

        with start_server(binary, work, extra_env=aof_env) as (_proc, port):
            with Client(port=port, timeout=10) as c:
                for i in range(100):
                    val = c.call("GET", f"aof:k:{i}")
                    assert val == f"val:{i}", f"aof:k:{i}: expected val:{i}, got {val!r}"
                    ttl = c.call("TTL", f"aof:k:{i}")
                    assert 0 < ttl <= 60, f"aof:k:{i}: expected 0 < TTL <= 60, got {ttl}"
        check(True, "all 100 AOF keys and TTLs survived kill -9 restart")

        # Runs of string commands log each change, and only changes.
        string_run = [("SET", "s:a", "1", "EX", "1000"), ("INCRBY", "s:a", "4"), ("APPEND", "s:a", "0"),
                      ("SETNX", "s:b", "first"), ("SETNX", "s:b", "second"), ("EXPIRE", "s:b", "500"),
                      ("GETSET", "s:c", "old"), ("GETSET", "s:c", "new"), ("SETRANGE", "s:c", "4", "xy"),
                      ("SET", "s:d", "v", "NX", "PX", "900000"), ("SET", "s:d", "w", "XX", "KEEPTTL")]
        run_env = {**aof_env, "FYRODB_AOF_DIR": str(work / "aof-runs")}
        state = [("GET", f"s:{key}") for key in "abcd"]
        with start_server(binary, work, extra_env=run_env, kill_on_exit=True) as (proc, port):
            with Client(port=port, timeout=10) as c:
                c.send_pipeline(string_run + state)
                before = [c.read() for _ in string_run + state][-4:]
            proc.kill()
            proc.wait()
        assert before == ["50", "first", "new\0xy", "w"], before
        with start_server(binary, work, extra_env=run_env) as (_proc, port):
            with Client(port=port, timeout=10) as c:
                assert [c.call(*get) for get in state] == before
                ttls = [c.call("TTL", f"s:{key}") for key in "abcd"]
                assert 900 < ttls[0] <= 1000 and 400 < ttls[1] <= 500 and ttls[2] == -1 and 800 < ttls[3] <= 900, ttls
        check(True, "a run of string commands survived kill -9 restart")



def check_agent_edits(binary):
    """Replay incremental records alone, across SAVE, and across an interrupted rewrite."""
    with tempfile.TemporaryDirectory(prefix="fyro-agent-aof-") as tmp:
        work = Path(tmp)
        logs = work / "aof"
        env = dict(FYRODB_AOF="1", FYRODB_AOF_DIR=str(logs), FYRODB_AOF_FSYNC="always",
                   FYRODB_AOF_REWRITE_MB="0")

        def server():
            return start_server(binary, work, extra_env=env, kill_on_exit=True)

        def state(c):
            return [c.call("AI.MEMORY.TURNS", "s", "COUNT", 200),
                    c.call("VCARD", "aimem:{s}:facts"),
                    c.call("VGETATTR", "aimem:{s}:facts", "f00"),
                    c.call("VEMB", "aimem:{s}:facts", "f00"),
                    c.call("AI.TASK.STATS", "jobs"),
                    c.call("HLEN", "h"), c.call("HGET", "h", b"\xff"),
                    c.call("HGET", "h", "f00")]

        with server() as (_, port), Client(port=port, binary=True) as c:
            for i in range(40):
                name = f"f{i:02d}"
                assert c.call("AI.MEMORY.APPEND", "s", "user", name, "WINDOW", 200) == i + 1
                assert c.call("AI.MEMORY.REMEMBER", "s", name, "fact " + name) == 1
                assert c.call("AI.TASK.PUSH", "jobs", "payload", "ID", name) == name.encode()
                assert c.call("HSET", "h", name, name) == 1
            expected = state(c)
            assert expected[1] == 40 and expected[4][1] == 40 and expected[5] == 40
        assert not (work / "dump.rdb").exists()
        with server() as (_, port), Client(port=port, binary=True) as c:
            assert state(c) == expected
            assert c.call("SAVE") == "OK"
            assert c.call("AI.MEMORY.APPEND", "s", "assistant", "hello", "WINDOW", 200) == 41
            assert c.call("AI.MEMORY.REMEMBER", "s", "f00", "changed", "TAGS", '{"a":1}') == 0
            assert c.call("HSET", "h", b"\xff", b"\x00\xfe") == 1
            assert c.call("HSET", "h", "f00", "changed") == 0
            assert c.call("AI.TASK.PUSH", "jobs", "priority", "PRIORITY", 5, "ID", "urgent") == b"urgent"
            expected = state(c)
            assert b"changed" in expected[2] and expected[-1] == b"changed"
        overlap = work / "before-compaction"
        shutil.copytree(logs, overlap)
        with server() as (_, port), Client(port=port, binary=True) as c:
            assert state(c) == expected
            assert c.call("SAVE") == "OK"
        # The new RDB reached disk before the old segments could be retired.
        with start_server(binary, work, extra_env={**env, "FYRODB_AOF_DIR": str(overlap)},
                          kill_on_exit=True) as (_, port), Client(port=port, binary=True) as c:
            assert state(c) == expected, "snapshot replayed the same append twice"
            assert c.call("AI.MEMORY.APPEND", "s", "user", "last", "WINDOW", 7) == 7
            assert c.call("AI.TASK.CLAIM", "jobs", "owner", "LEASE", 60000)[0][:2] == [b"urgent", b"priority"]
            assert c.call("AI.TASK.ACK", "jobs", "urgent", "CONSUMER", "owner") == 1
            expected = state(c)
        with start_server(binary, work, extra_env={**env, "FYRODB_AOF_DIR": str(overlap)},
                          kill_on_exit=True) as (_, port), Client(port=port, binary=True) as c:
            assert state(c) == expected
        check(True, "agent edits survive kills, snapshot overlap and compaction")


def check_member_changes(binary):
    """Single-key edits, coalesced commands and task transitions all survive replay."""
    with tempfile.TemporaryDirectory(prefix="fyro-member-aof-") as tmp:
        logs = Path(tmp) / "aof"
        env = dict(FYRODB_AOF="1", FYRODB_AOF_FSYNC="always", FYRODB_AOF_DIR=str(logs),
                   FYRODB_AOF_REWRITE_MB="0", FYRODB_WORKERS="1")

        def server():
            return start_server(binary, tmp, extra_env=env, kill_on_exit=True)

        def size():
            return sum(f.stat().st_size for f in logs.glob("*.log"))

        def state(c):
            return [c.call("HLEN", "h"), c.call("HMGET", "h", "0", "1", "2", "3", "4"),
                    sorted(c.call("SMEMBERS", "s")), c.call("ZRANGE", "z", 0, -1, "WITHSCORES"),
                    c.call("VCARD", "aimem:{s}:facts"), c.call("VISMEMBER", "aimem:{s}:facts", "0"),
                    c.call("AI.TASK.STATS", "b"), c.call("ZRANGE", "aitask:{b}:ready", 0, -1),
                    c.call("ZRANGE", "aitask:{b}:leased", 0, -1, "WITHSCORES"),
                    c.call("HMGET", "aitask:{b}:meta", "0", "1", "2", "3"),
                    c.call("HMGET", "aitask:{b}:data", "0", "1", "2", "3")]

        with server() as (_, port), Client(port=port, timeout=10) as c:
            for i in range(80):
                assert c.call("HSET", "h", i, "x" * 128) == 1
                assert c.call("SADD", "s", i) == 1
                assert c.call("ZADD", "z", i, i) == 1
                assert c.call("AI.MEMORY.REMEMBER", "s", i, f"fact {i}") == 1
                assert c.call("AI.TASK.PUSH", "b", "x" * 128, "ID", i) == str(i)
            assert c.call("SAVE") == "OK"
            initial = size()
            assert c.call("AI.MEMORY.FORGET", "s", 0, 1, 2) == 3
            assert c.call("HDEL", "h", 0, 1, 2, 2) == 3
            assert c.call("ZADD", "z", "XX", "GT", "CH", 9, 0, -1, 1) == 1
            assert c.call("ZREM", "z", 4, 5) == 2
            assert c.call("SREM", "s", 6, 7) == 2
            c.send_pipeline([("SADD", "s", "a"), ("SADD", "s", "b"),
                             ("ZADD", "z", 10, "a"), ("ZADD", "z", 20, "b")])
            assert [c.read() for _ in range(4)] == [1] * 4
            jobs = c.call("AI.TASK.CLAIM", "b", "worker", "COUNT", 3, "LEASE", 600000)
            assert [j[0] for j in jobs] == ["0", "1", "2"]
            assert c.call("AI.TASK.ACK", "b", 0, "CONSUMER", "worker") == 1
            assert c.call("AI.TASK.NACK", "b", 1, "CONSUMER", "worker") == 1
            assert size() - initial < 4096, "small changes rewrote whole collections"
            # A pending list image must not hide a DEL or be replayed after
            # a relative edit to a different type on the same key.
            for key, replacement in [
                ("reuse-s", ("SADD", "reuse-s", *range(21))),
                ("reuse-z", ("ZADD", "reuse-z", *(n for i in range(21) for n in (i, i)))),
            ]:
                assert c.call("RPUSH", key, *range(20)) == 20
                c.send_pipeline([("RPUSH", key, "next"), ("DEL", key), replacement])
                assert [c.read() for _ in range(3)] == [21, 1, 21]
            # The full image of a new list must cover its first deferred append.
            c.send_pipeline([("RPUSH", "aimem:{raw}:turns", *range(20)),
                             ("AI.MEMORY.APPEND", "raw", "user", "tail", "WINDOW", 50)])
            assert [c.read(), c.read()] == [20, 21]
            expected = state(c)
        with server() as (_, port), Client(port=port, timeout=10) as c:
            assert state(c) == expected
            assert c.call("SCARD", "reuse-s") == c.call("ZCARD", "reuse-z") == 21
            assert c.call("LLEN", "aimem:{raw}:turns") == 21
            assert c.call("AI.TASK.ACK", "b", 2, "CONSUMER", "other") == 0
            assert c.call("AI.TASK.ACK", "b", 2, "CONSUMER", "worker") == 1
            assert c.call("AI.TASK.CLAIM", "b", "w2", "LEASE", 600000)[0][::2] == ["1", 2]
            assert c.call("AI.TASK.ACK", "b", 1, "CONSUMER", "w2") == 1
            assert c.call("SAVE") == "OK"
            assert c.call("SADD", "s", *range(100, 170)) == 70
            assert c.call("PEXPIRE", "h", 600000) == 1
            assert c.call("HDEL", "h", 3) == 1
            assert c.call("AI.MEMORY.FORGET", "s", *range(3, 80)) == 77
            expected = state(c)
        with server() as (_, port), Client(port=port, timeout=10) as c:
            assert state(c) == expected
            assert c.call("PTTL", "h") > 0
            assert c.call("EXISTS", "aimem:{s}:facts", "aitask:{b}:leased") == 0
        check(True, "member edits, task ownership and fallback records survive kills and compaction")


def check_streams_survive_a_kill(binary):
    # XREADGROUP changes the group although it reads, and scripts record on their own.
    state = [("XRANGE", "s", "-", "+"), ("XPENDING", "s", "g"), ("XINFO", "GROUPS", "s"), ("XLEN", "t"), ("GET", "n")]
    with tempfile.TemporaryDirectory(prefix="fyro-stream-aof-e2e-") as tmp:
        env = {"FYRODB_AOF": "1", "FYRODB_AOF_DIR": str(Path(tmp) / "aof"), "FYRODB_AOF_FSYNC": "always"}
        with start_server(binary, tmp, extra_env=env, kill_on_exit=True) as (_proc, port), \
                Client(port=port, timeout=10) as c:
            for i in range(1, 251):
                assert c.call("XADD", "s", "MAXLEN", "=", "200", f"{i}-0", "n", str(i)) == f"{i}-0"
            assert c.call("XGROUP", "CREATE", "s", "g", "0") == "OK"
            read = c.call("XREADGROUP", "GROUP", "g", "c", "COUNT", "150", "STREAMS", "s", ">")[0][1]
            assert [entry[0] for entry in read] == [f"{i}-0" for i in range(51, 201)]
            assert c.call("XACK", "s", "g", *(entry[0] for entry in read[:140])) == 140
            script = "redis.call('XADD', KEYS[1], '1-1', 'f', 'v') return redis.call('INCR', KEYS[2])"
            assert [c.call("EVAL", script, "2", "t" if i == 0 else f"t{i}", "n") for i in range(3)] == [1, 2, 3]
            before = [c.call(*command) for command in state]
        with start_server(binary, tmp, extra_env=env) as (_proc, port), Client(port=port, timeout=10) as c:
            assert [c.call(*command) for command in state] == before
            left = c.call("XREADGROUP", "GROUP", "g", "c", "STREAMS", "s", ">")[0][1]
            assert [entry[0] for entry in left] == [f"{i}-0" for i in range(201, 251)]
    check(True, "streams, groups and what scripts wrote survive a kill")


def check_save_that_cannot_start(binary):
    # The user may start no more threads. That has to be reported, and must not
    # block the saves after it.
    if not hasattr(resource, "prlimit") or os.geteuid() == 0:
        return print("skip a save that cannot start: needs Linux and a user the limit applies to")
    with tempfile.TemporaryDirectory(prefix="fyro-save-e2e-") as tmp, \
            start_server(binary, tmp) as (proc, port), Client(port=port, timeout=10) as c:
        assert c.call("SET", "k", "v") == "OK"
        saved = c.call("LASTSAVE")
        soft, hard = resource.prlimit(proc.pid, resource.RLIMIT_NPROC)
        resource.prlimit(proc.pid, resource.RLIMIT_NPROC, (0, hard))
        time.sleep(1.1)
        for _ in range(2):
            reply = c.call("BGSAVE")
            assert isinstance(reply, Exception) and "could not start" in str(reply), reply
        info = str(c.call("INFO"))
        assert "rdb_last_bgsave_status:err" in info and "rdb_bgsave_in_progress:0" in info
        assert c.call("LASTSAVE") == saved, "a failed save is not the last one"
        resource.prlimit(proc.pid, resource.RLIMIT_NPROC, (soft, hard))
        assert c.call("BGSAVE") == "Background saving started"
        deadline = time.monotonic() + 10
        while c.call("LASTSAVE") == saved:
            assert time.monotonic() < deadline, "the save did not finish"
            time.sleep(.02)
        assert "rdb_last_bgsave_status:ok" in str(c.call("INFO"))
        assert (Path(tmp) / "dump.rdb").is_file()
    check(True, "a background save that cannot start is reported, and the next one works")


def small_disk(binary, work, megabytes):
    """A command that runs the server with its own small filesystem at `work`/disk."""
    disk = work / "disk"
    disk.mkdir()
    script = work / "server.sh"
    script.write_text(f"""#!/bin/sh
exec unshare --user --map-root-user --mount sh -c '
    mount -t tmpfs -o size={megabytes}m tmpfs "$1" && exec "$2"' sh {shlex.quote(str(disk))} {shlex.quote(binary)}
""")
    script.chmod(0o755)
    probe = ["unshare", "--user", "--map-root-user", "--mount", "mount", "-t", "tmpfs", "tmpfs", str(disk)]
    try:
        works = subprocess.run(probe, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL).returncode == 0
    except OSError:
        works = False
    return (str(script), disk) if works else (None, disk)


def check_full_disk(binary, fsync):
    # Writes are refused, reads go on, nothing that was confirmed is lost, and
    # writes come back by themselves.
    with tempfile.TemporaryDirectory(prefix="fyro-full-e2e-") as tmp:
        work = Path(tmp)
        command, disk = small_disk(binary, work, 8)
        if command is None:
            return print("skip a full disk: needs a user namespace to mount a small one")
        env = {"FYRODB_AOF": "1", "FYRODB_AOF_DIR": str(disk / "aof"), "FYRODB_AOF_FSYNC": fsync,
               "FYRODB_RDB_PATH": str(disk / "dump.rdb"), "FYRODB_AOF_REWRITE_MB": "0"}
        with start_server(command, work / "run", extra_env=env) as (proc, port):
            inside = Path(f"/proc/{proc.pid}/root{disk}")
            ballast = inside / "ballast"
            ballast.write_bytes(bytes(4 << 20))
            confirmed, refused, dropped, turn = {}, 0, 0, 0
            client = Client(port=port, timeout=10)
            while refused < 20:
                turn += 1
                assert turn < 3000, "the disk never got full"
                key, value = f"k{turn % 300}", f"{turn}:" + "x" * 5000
                try:
                    reply = client.call("SET", key, value)
                except (OSError, ValueError):
                    # Neither confirmed nor refused: it may be there.
                    dropped += 1
                    confirmed.pop(key, None)
                    client = Client(port=port, timeout=10)
                    continue
                if reply == "OK":
                    confirmed[key] = value
                else:
                    assert str(reply).startswith("MISCONF"), reply
                    refused += 1
            assert dropped >= 1, "the write that found the disk full was confirmed"
            assert str(client.call("DEL", "k1")).startswith("MISCONF")
            assert client.call("MULTI") == "OK"
            assert str(client.call("SET", "k1", "v")).startswith("MISCONF")
            assert str(client.call("EXEC")).startswith("EXECABORT")
            assert all(client.call("GET", key) == value for key, value in confirmed.items())
            assert "aof_last_write_status:err" in client.call("INFO")

            ballast.unlink()
            deadline = time.monotonic() + 10
            while str(client.call("SET", "again", "v")).startswith("MISCONF"):
                assert time.monotonic() < deadline, "writes did not come back"
                time.sleep(.05)
            confirmed["again"] = "v"
            assert "aof_last_write_status:ok" in client.call("INFO")
            saved = work / "saved"
            shutil.copytree(inside / "aof", saved)
        env = {"FYRODB_AOF": "1", "FYRODB_AOF_DIR": str(saved)}
        with start_server(binary, work / "again", extra_env=env) as (_proc, port), \
                Client(port=port, timeout=10) as client:
            wrong = [key for key, value in confirmed.items() if client.call("GET", key) != value]
            assert not wrong, f"the log lost confirmed writes: {wrong[:5]}"
    check(True, f"a full disk ({fsync}) refuses writes, keeps reads and loses nothing confirmed")


def check_log_starts_over(binary):
    # Without snapshots by the clock, only its growth keeps the log short.
    with tempfile.TemporaryDirectory(prefix="fyro-growth-e2e-") as tmp:
        work = Path(tmp)
        env = {"FYRODB_AOF": "1", "FYRODB_AOF_DIR": str(work / "aof"), "FYRODB_AOF_REWRITE_MB": "2"}
        size = lambda: sum(file.stat().st_size for file in (work / "aof").glob("*.log") if file.exists())
        with start_server(binary, work, extra_env=env, kill_on_exit=True) as (_proc, port), \
                Client(port=port, timeout=10) as client:
            for turn in range(1500):
                assert client.call("SET", f"k{turn % 50}", f"{turn}:" + "x" * 8000) == "OK"
            deadline = time.monotonic() + 15
            while size() > 2 << 20:
                assert time.monotonic() < deadline, f"the log keeps growing: {size()} bytes"
                time.sleep(.1)
            assert client.call("SET", "last", "v") == "OK"
        with start_server(binary, work, extra_env=env) as (_proc, port), Client(port=port, timeout=10) as client:
            assert client.call("DBSIZE") == 51 and client.call("GET", "last") == "v"
            assert all(client.call("GET", f"k{turn % 50}").startswith(f"{turn}:") for turn in range(1450, 1500))
    check(True, "the log starts over once it has grown enough, and keeps everything")


def check_log_starts_over_after_recovery(binary):
    # The damaged part must not make every later rewrite of the log fail.
    with tempfile.TemporaryDirectory(prefix="fyro-recover-e2e-") as tmp:
        work = Path(tmp)
        logs = lambda: [file for file in (work / "aof").glob("*.log")]
        env = {"FYRODB_AOF": "1", "FYRODB_AOF_DIR": str(work / "aof"), "FYRODB_AOF_REWRITE_MB": "0"}
        with start_server(binary, work, extra_env=env, kill_on_exit=True) as (_proc, port), \
                Client(port=port, timeout=10) as client:
            for turn in range(400):
                assert client.call("SET", f"k{turn}", "x" * 5000) == "OK"
        log = max(logs(), key=lambda file: file.stat().st_size)
        data = bytearray(log.read_bytes())
        data[len(data) // 2] ^= 255
        log.write_bytes(data)
        env |= {"FYRODB_AOF_REWRITE_MB": "1", "FYRODB_RECOVER": "1"}
        with start_server(binary, work, extra_env=env, kill_on_exit=True) as (_proc, port), \
                Client(port=port, timeout=10) as client:
            deadline = time.monotonic() + 15
            while sum(file.stat().st_size for file in logs()) > 0:
                assert time.monotonic() < deadline, "the log did not start over"
                time.sleep(.1)
            assert client.call("DBSIZE") == 399
        del env["FYRODB_RECOVER"]
        with start_server(binary, work, extra_env=env) as (_proc, port), Client(port=port, timeout=10) as client:
            assert client.call("DBSIZE") == 399
    check(True, "a recovered log starts over like any other")


def refusal(binary, work, env):
    """What a server that must not start says."""
    try:
        with start_server(binary, work, extra_env=env, kill_on_exit=True) as (_proc, port), \
                Client(port=port, timeout=10) as client:
            raise AssertionError(f"it started, with {client.call('DBSIZE')} keys")
    except RuntimeError:
        return (work / "server.log").read_text()


def check_lost_segments(binary, fsync):
    # A segment without what was on disk must not pass for an unused one.
    with tempfile.TemporaryDirectory(prefix="fyro-lost-e2e-") as tmp:
        work = Path(tmp)
        env = {"FYRODB_AOF": "1", "FYRODB_AOF_DIR": str(work / "aof"), "FYRODB_AOF_FSYNC": fsync}
        with start_server(binary, work, extra_env=env, kill_on_exit=True) as (_proc, port), \
                Client(port=port, timeout=10) as client:
            for turn in range(300):
                assert client.call("SET", f"k{turn}", "x" * 100) == "OK"
            # Segments are listed within a second.
            time.sleep(2.5)

        def cut(log):
            data = log.read_bytes()
            first = 4 + (int.from_bytes(data[:4], "little") & 0x7fffffff)
            assert len(data) > 10 * first
            log.write_bytes(data[:first])

        lose = {"emptied": lambda log: log.write_bytes(b""), "deleted": Path.unlink, "cut between records": cut}
        for how, damage in lose.items():
            again = work / how.split()[0]
            shutil.copytree(work / "aof", again / "aof")
            log = max((again / "aof").glob("*.log"), key=lambda file: file.stat().st_size)
            damage(log)
            env["FYRODB_AOF_DIR"] = str(again / "aof")
            try:
                said = refusal(binary, again, env)
            except AssertionError as error:
                raise AssertionError(f"a segment was {how} ({fsync}): {error}") from None
            assert log.name in said and "bytes of it were on disk" in said and "FYRODB_RECOVER=1" in said, said
            # What is left can be had, and is a normal log from then on.
            left = 1 if how.startswith("cut") else 0
            with start_server(binary, again, extra_env=env | {"FYRODB_RECOVER": "1"}, kill_on_exit=True) as (_proc, port), \
                    Client(port=port, timeout=10) as client:
                assert client.call("DBSIZE") == left
                assert client.call("SET", "new", "v") == "OK"
            with start_server(binary, again, extra_env=env, kill_on_exit=True) as (_proc, port), \
                    Client(port=port, timeout=10) as client:
                assert client.call("DBSIZE") == left + 1
    check(True, f"an emptied, deleted or cut segment is noticed ({fsync})")


def check_kills_are_no_damage(binary, lanes=12, kills=12):
    # Under writes and compactions, at any moment: what a kill leaves must
    # start, with everything that was confirmed.
    seen = {"listed": 0, "compacted": 0}

    def write(port, keys, confirmed, sent):
        try:
            with Client(port=port, timeout=10) as client:
                while True:
                    batch = [(random.choice(keys), str(random.getrandbits(60)) + "x" * random.randrange(2000))
                             for _ in range(random.randrange(1, 20))]
                    sent.append(batch)
                    client.send_pipeline([("SET", *pair) for pair in batch])
                    for key, value in batch:
                        assert client.read() == "OK"
                        confirmed[key] = value
        except (OSError, ValueError):
            pass

    def save(port):
        try:
            with Client(port=port, timeout=10) as client:
                while True:
                    time.sleep(random.uniform(0, 4))
                    client.call("SAVE")
        except (OSError, ValueError):
            pass

    def lane(number):
        with tempfile.TemporaryDirectory(prefix="fyro-kills-e2e-") as tmp:
            work = Path(tmp)
            fsync = ("everysec", "always", "no")[number % 3]
            env = {"FYRODB_AOF": "1", "FYRODB_AOF_DIR": str(work / "aof"), "FYRODB_AOF_FSYNC": fsync,
                   "FYRODB_AOF_REWRITE_MB": "0"}
            owned = [[f"{writer}:{key}" for key in range(50)] for writer in range(3)]
            confirmed, possible = {}, {}
            for turn in range(kills + 1):
                with start_server(binary, work, extra_env=env, kill_on_exit=True) as (proc, port):
                    with Client(port=port, timeout=10) as client:
                        for key in sum(owned, []):
                            value = client.call("GET", key)
                            assert value in possible.get(key, set()) | {confirmed.get(key)}, \
                                f"{key} is not what was confirmed ({fsync}, kill {turn})"
                            confirmed[key] = value
                    if turn == kills:
                        break
                    sent = [[] for _ in owned]
                    threads = [threading.Thread(target=write, args=(port, keys, confirmed, batches))
                               for keys, batches in zip(owned, sent)]
                    threads.append(threading.Thread(target=save, args=(port,)))
                    for thread in threads:
                        thread.start()
                    time.sleep(random.uniform(0, 5))
                    proc.kill()
                    proc.wait()
                    for thread in threads:
                        thread.join()
                # The batch without all its replies may be there or not.
                possible = {}
                for key, value in sum((batches[-1] for batches in sent if batches), []):
                    possible.setdefault(key, set()).add(value)
                sizes = work / "aof" / "aof-sizes"
                seen["listed"] += sizes.exists() and ".log" in sizes.read_text()
                seen["compacted"] += (work / "aof" / "aof-base").exists()

    with ThreadPoolExecutor(lanes) as pool:
        list(pool.map(lane, range(lanes)))
    assert min(seen.values()) > lanes * kills / 4, f"the kills came too early to show anything: {seen}"
    check(True, f"{lanes * kills} kills under writes and saves never look like damage ({seen})")


if __name__ == "__main__":
    bin_path = sys.argv[1] if len(sys.argv) > 1 else os.path.join(os.environ.get("CARGO_TARGET_DIR", "target"), "release", "fyro_db")
    main(str(Path(bin_path).resolve()))
    check_agent_edits(str(Path(bin_path).resolve()))
    check_member_changes(str(Path(bin_path).resolve()))
    check_streams_survive_a_kill(str(Path(bin_path).resolve()))
    check_save_that_cannot_start(str(Path(bin_path).resolve()))
    check_log_starts_over(str(Path(bin_path).resolve()))
    check_log_starts_over_after_recovery(str(Path(bin_path).resolve()))
    for policy in ("everysec", "no"):
        check_full_disk(str(Path(bin_path).resolve()), policy)
    with ThreadPoolExecutor(3) as pool:
        list(pool.map(lambda policy: check_lost_segments(str(Path(bin_path).resolve()), policy),
                      ("always", "everysec", "no")))
    check_kills_are_no_damage(str(Path(bin_path).resolve()))
