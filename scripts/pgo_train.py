#!/usr/bin/env python3
"""Training load for profile-guided builds: scripts/pgo_train.py <instrumented fyro_db> [rounds]

Starts throwaway servers, sends a broad command mix and stops them cleanly, so that each writes its profile.
"""
import os
import random
import signal
import socket
import struct
import subprocess
import sys
import tempfile
import time
from multiprocessing import Process

KEYS = 20000
OBJECTS = 500
MEMBERS = 200
DIM = 64
END = b"$8\r\n~~done~~\r\n"


def enc(*args):
    out = [b"*%d\r\n" % len(args)]
    for a in args:
        a = a if isinstance(a, bytes) else str(a).encode()
        out.append(b"$%d\r\n%s\r\n" % (len(a), a))
    return b"".join(out)


ECHO = enc("ECHO", "~~done~~")


class Client:
    def __init__(self, port):
        self.sock = socket.create_connection(("127.0.0.1", port), timeout=120)
        self.sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)

    def batch(self, payload):
        """Sends commands and reads until the reply to the closing ECHO."""
        self.sock.sendall(payload + ECHO)
        tail, first = b"", None
        while not tail.endswith(END):
            data = self.sock.recv(1 << 20)
            if not data:
                raise SystemExit("pgo_train: the server closed the connection")
            first = first or data
            tail = (tail + data)[-len(END):]
        return first

    def checked(self, *args):
        reply = self.batch(enc(*args))
        if reply.startswith(b"-"):
            raise SystemExit(f"pgo_train: {args[0]} failed: {reply[:200]!r}")


def value(r, size):
    return bytes(r.choices(b"abcdefghijklmnopqrstuvwxyz0123456789", k=16)) * (size // 16 + 1)


def commands(r):
    """(weight, generator) by command. The weights follow common use, not any benchmark."""
    pool = {n: value(r, n)[:n] for n in (8, 32, 100, 400, 1500, 8000)}
    sizes = random.Random(5).choices(list(pool), weights=(20, 30, 25, 15, 8, 2), k=1000)
    val = lambda: pool[r.choice(sizes)]
    key = lambda p="user": f"{p}:{r.randrange(KEYS)}"
    # Some lookups miss.
    look = lambda p="user": f"{p}:{r.randrange(KEYS * 11 // 10)}"
    obj = lambda p: f"{p}:{r.randrange(OBJECTS)}"
    member = lambda: f"member-{r.randrange(MEMBERS)}"
    field = lambda: f"field{r.randrange(30)}"
    score = lambda: r.choice((r.randrange(100000), round(r.random() * 1000, 3)))
    vec = lambda: struct.pack(f"<{DIM}f", *(r.gauss(0, 1) for _ in range(DIM)))
    many = lambda n, f: [f() for _ in range(n)]
    pairs = lambda n, f, g: [x for _ in range(n) for x in (f(), g())]
    n = r.randrange
    return {
        "strings": [
            (12, lambda: ("GET", look())),
            (10, lambda: ("SET", key(), val())),
            (4, lambda: ("SET", key(), val(), "EX", 100 + n(5000))),
            (1, lambda: ("SET", key("lock"), val(), "NX", "PX", 30000)),
            (1, lambda: ("SETEX", key(), 600, val())),
            (1, lambda: ("SETNX", key("lock"), val())),
            (1, lambda: ("GETSET", key(), val())),
            (3, lambda: ("INCR", key("count"))),
            (2, lambda: ("INCRBY", key("count"), n(100))),
            (1, lambda: ("DECR", key("count"))),
            (1, lambda: ("INCRBYFLOAT", key("float"), "1.5")),
            (3, lambda: ("MGET", *many(2 + n(14), look))),
            (2, lambda: ("MSET", *pairs(2 + n(9), key, val))),
            (1, lambda: ("APPEND", obj("log"), "x" * n(20))),
            (1, lambda: ("SETRANGE", key(), n(8), "abc")),
            (1, lambda: ("GETRANGE", look(), 0, n(40))),
            (2, lambda: ("SETBIT", obj("bits"), n(8000), n(2))),
            (1, lambda: ("GETBIT", obj("bits"), n(8000))),
        ],
        "keys": [
            (3, lambda: ("DEL", key("gone"))),
            (4, lambda: ("SET", key("gone"), val())),
            (1, lambda: ("DEL", *many(5, lambda: key("gone")))),
            (1, lambda: ("UNLINK", key("gone"))),
            (3, lambda: ("EXISTS", look())),
            (3, lambda: ("EXPIRE", look(), 1000 + n(5000))),
            (1, lambda: ("PEXPIRE", key("gone"), 1 + n(500))),
            (1, lambda: ("PERSIST", look())),
            (2, lambda: ("TTL", look())),
            (1, lambda: ("PTTL", look())),
            (1, lambda: ("TYPE", look())),
            (1, lambda: ("SCAN", n(1000), "COUNT", 10 + n(90))),
            (1, lambda: ("SCAN", n(1000), "MATCH", "user:1*", "COUNT", 20)),
            (1, lambda: ("PING",)),
        ],
        "hashes": [
            (4, lambda: ("HSET", obj("hash"), field(), val())),
            (2, lambda: ("HSET", obj("hash"), *pairs(5, field, val))),
            (5, lambda: ("HGET", obj("hash"), field())),
            (3, lambda: ("HGETALL", obj("smallhash"))),
            (1, lambda: ("HGETALL", obj("hash"))),
            (2, lambda: ("HMGET", obj("hash"), *many(4, field))),
            (3, lambda: ("HINCRBY", obj("tally"), field(), 1 + n(5))),
            (1, lambda: ("HDEL", obj("hash"), field())),
            (1, lambda: ("HEXISTS", obj("hash"), field())),
            (1, lambda: ("HLEN", obj("hash"))),
            (1, lambda: ("HSCAN", obj("hash"), 0, "COUNT", 10)),
        ],
        "lists": [
            (4, lambda: ("LPUSH", obj("queue"), val())),
            (3, lambda: ("RPUSH", obj("queue"), val(), val())),
            (4, lambda: ("RPOP", obj("queue"))),
            (4, lambda: ("LPOP", obj("queue"))),
            (3, lambda: ("LRANGE", obj("feed"), n(20), 20 + n(30))),
            (1, lambda: ("LLEN", obj("queue"))),
            (1, lambda: ("LTRIM", obj("queue"), 0, 200)),
            (1, lambda: ("LMOVE", obj("queue"), obj("queue"), "LEFT", "RIGHT")),
        ],
        "sets": [
            (4, lambda: ("SADD", obj("set"), member())),
            (1, lambda: ("SADD", obj("intset"), n(1000), n(1000))),
            (4, lambda: ("SISMEMBER", obj("set"), member())),
            (1, lambda: ("SISMEMBER", obj("intset"), n(1000))),
            (3, lambda: ("SREM", obj("set"), member())),
            (1, lambda: ("SMEMBERS", obj("smallset"))),
            (1, lambda: ("SCARD", obj("set"))),
            (1, lambda: ("SPOP", obj("set"))),
            (1, lambda: ("SINTER", obj("set"), obj("set"))),
            (1, lambda: ("SUNION", obj("set"), obj("smallset"))),
        ],
        "zsets": [
            (5, lambda: ("ZADD", obj("board"), score(), member())),
            (1, lambda: ("ZADD", obj("board"), *pairs(4, score, member))),
            (3, lambda: ("ZSCORE", obj("board"), member())),
            (3, lambda: ("ZINCRBY", obj("board"), 1 + n(9), member())),
            (3, lambda: ("ZRANGE", obj("board"), 0, 9 + n(10))),
            (1, lambda: ("ZRANGE", obj("board"), 0, 9, "WITHSCORES")),
            (1, lambda: ("ZREVRANGE", obj("board"), 0, 9, "WITHSCORES")),
            (2, lambda: ("ZRANGEBYSCORE", obj("board"), n(500), 5000 + n(50000), "LIMIT", 0, 10)),
            (2, lambda: ("ZRANK", obj("board"), member())),
            (1, lambda: ("ZREM", obj("board"), member())),
            (1, lambda: ("ZCARD", obj("board"))),
            (1, lambda: ("ZUNION", 2, obj("board"), obj("board"))),
        ],
        "streams": [
            (4, lambda: ("XADD", obj("stream"), "MAXLEN", "~", 500, "*", "event", val())),
            (2, lambda: ("XADD", obj("stream"), "*", "a", n(100), "b", "two")),
            (2, lambda: ("XRANGE", obj("stream"), "-", "+", "COUNT", 5)),
            (1, lambda: ("XREVRANGE", obj("stream"), "+", "-", "COUNT", 3)),
            (1, lambda: ("XLEN", obj("stream"))),
            (1, lambda: ("XREADGROUP", "GROUP", "g", "c", "COUNT", 2, "STREAMS", "jobs", ">")),
            (1, lambda: ("XADD", "jobs", "MAXLEN", "~", 500, "*", "job", n(100))),
        ],
        "other": [
            (1, lambda: ("SORT", obj("intset"), "LIMIT", 0, 10)),
            (3, lambda: ("PUBLISH", "news", val())),
            (2, lambda: ("PFADD", obj("hll"), n(100000))),
            (3, lambda: ("EVAL", "return redis.call('GET',KEYS[1])", 1, key())),
            (1, lambda: ("EVAL", "local v=redis.call('INCR',KEYS[1]) if v==1 then redis.call('EXPIRE',KEYS[1],60) end return v", 1, key("rate"))),
            (2, lambda: ("JSON.SET", obj("json"), "$", '{"name":"ann","age":%d,"tags":["a","b"],"at":{"x":1.5}}' % n(90))),
            (2, lambda: ("JSON.GET", obj("json"), "$.age")),
            (1, lambda: ("JSON.GET", obj("json"))),
            (1, lambda: ("MULTI",)),
            (1, lambda: ("SET", key(), val())),
            (1, lambda: ("EXEC",)),
        ],
        "search": [
            (2, lambda: ("HSET", f"doc:{n(3000)}", "v", vec(), "tag", f"t{n(20)}", "n", n(1000))),
            (4, lambda: ("FT.SEARCH", "hnsw", "*=>[KNN 10 @v $q AS d]", "NOCONTENT", "DIALECT", 2, "PARAMS", 2, "q", vec())),
            (1, lambda: ("FT.SEARCH", "flat", "*=>[KNN 10 @v $q AS d]", "NOCONTENT", "DIALECT", 2, "PARAMS", 2, "q", vec())),
            (1, lambda: ("FT.SEARCH", "hnsw", "@tag:{t%d}" % n(20), "LIMIT", 0, 10)),
            (1, lambda: ("FT.SEARCH", "hnsw", "@n:[%d +inf]" % n(900), "NOCONTENT")),
        ],
    }


def fill(port):
    c, r = Client(port), random.Random(7)
    out = []
    for i in range(KEYS):
        out.append(enc("SET", f"user:{i}", value(r, 32)[:8 + r.randrange(120)]))
    for i in range(OBJECTS):
        out.append(enc("HSET", f"smallhash:{i}", *(x for f in range(6) for x in (f"field{f}", "value"))))
        out.append(enc("RPUSH", f"feed:{i}", *(f"item-{x}" for x in range(100))))
        out.append(enc("SADD", f"smallset:{i}", *(f"m{x}" for x in range(12))))
        out.append(enc("SADD", f"set:{i}", *(f"member-{x}" for x in range(0, MEMBERS, 2))))
        out.append(enc("ZADD", f"board:{i}", *(y for x in range(MEMBERS) for y in (r.randrange(100000), f"member-{x}"))))
        out.append(enc("JSON.SET", f"json:{i}", "$", '{"age":1}'))
    for i in range(0, len(out), 500):
        c.batch(b"".join(out[i:i + 500]))
    c.checked("XGROUP", "CREATE", "jobs", "g", "$", "MKSTREAM")
    for name, kind, metric in (("hnsw", "HNSW", "COSINE"), ("flat", "FLAT", "L2")):
        c.checked("FT.CREATE", name, "ON", "HASH", "PREFIX", 1, "doc:", "SCHEMA", "v", "VECTOR", kind, 6,
                  "TYPE", "FLOAT32", "DIM", DIM, "DISTANCE_METRIC", metric, "tag", "TAG", "n", "NUMERIC")


def load(port, seed, rounds):
    c, r = Client(port), random.Random(seed)
    groups = commands(r)
    everyday = [x for name, group in groups.items() if name != "search" for x in group if x[1]()[0] not in ("MULTI", "EXEC")]
    for name, group in groups.items():
        for _, make in group:
            if name != "other":
                c.checked(*make())
    transaction = lambda: b"".join(enc(*make()) for _, make in groups["other"][-3:])

    def mixed(group, count):
        picks = r.choices([g for _, g in group], weights=[w for w, _ in group], k=count)
        return [enc(*g()) for g in picks]

    for _ in range(rounds):
        for name, group in groups.items():
            group = [x for x in group if x[1]()[0] not in ("MULTI", "EXEC")]
            few = name == "search"
            # The same command many times in a row, as bulk loads and benchmarks send it.
            for weight, make in group:
                for depth in (16, 64):
                    for _ in range(1 if few else 6 + weight):
                        c.batch(b"".join(enc(*make()) for _ in range(depth // (4 if few else 1))))
            for payload in mixed(group, 60 if few else 500):
                c.batch(payload)
        # All kinds side by side, as a busy application sends them.
        for depth in (4, 16, 64, 100):
            for _ in range(40):
                c.batch(b"".join(mixed(everyday, depth)))
        for payload in mixed(everyday, 2500):
            c.batch(payload)
        for _ in range(100):
            c.batch(transaction())


def train(binary, rounds, **settings):
    with tempfile.TemporaryDirectory(prefix="fyrodb-pgo-") as work:
        with socket.socket() as s:
            s.bind(("127.0.0.1", 0))
            port = s.getsockname()[1]
        env = {k: v for k, v in os.environ.items() if not k.startswith("FYRODB_")}
        env |= {"FYRODB_PORT": str(port), "FYRODB_BIND": "127.0.0.1", "FYRODB_WORKERS": "2",
                "FYRODB_WORKER_STACK_KB": "1024",
                "FYRODB_RDB_PATH": f"{work}/train.rdb", **settings}
        with open(f"{work}/log", "w+") as log:
            server = subprocess.Popen([binary], cwd=work, env=env, stdout=log, stderr=log)
            clients = []
            try:
                for _ in range(200):
                    if server.poll() is not None:
                        break
                    try:
                        Client(port).checked("PING")
                        break
                    except OSError:
                        time.sleep(0.1)
                if server.poll() is None:
                    fill(port)
                    clients = [Process(target=load, args=(port, seed, rounds)) for seed in range(4)]
                    for p in clients:
                        p.start()
                    for p in clients:
                        p.join()
                failed = any(p.exitcode != 0 for p in clients)
                server.send_signal(signal.SIGTERM)
                code = server.wait(60)
            finally:
                server.kill()
                server.wait()
            if failed or not clients or code != 0:
                log.seek(0)
                raise SystemExit(f"pgo_train: training failed (server exit code {code})\n{log.read()[-4000:]}")


if __name__ == "__main__":
    if len(sys.argv) not in (2, 3):
        raise SystemExit(__doc__)
    exe, rounds = os.path.abspath(sys.argv[1]), int(sys.argv[2]) if len(sys.argv) == 3 else 4
    start = time.time()
    train(exe, rounds)
    train(exe, rounds, FYRODB_AOF="1")
    print(f"pgo_train: done in {time.time() - start:.0f}s")
