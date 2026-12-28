from contextlib import contextmanager
import errno
import os
from pathlib import Path
import random
import socket
import subprocess
import time

PORT = int(os.environ.get("FYRODB_PORT", "8000"))


def free_port():
    # Below the range for outgoing connections, so that none takes the port
    # before the server does.
    while True:
        with socket.socket() as s:
            try:
                s.bind(("127.0.0.1", random.randrange(12000, 32000)))
            except OSError as error:
                if error.errno != errno.EADDRINUSE:
                    raise
            else:
                return s.getsockname()[1]


@contextmanager
def start_server(binary, work_dir, *, port=None, extra_env=None, cwd=None, kill_on_exit=False):
    port = free_port() if port is None else port
    work = Path(work_dir)
    work.mkdir(parents=True, exist_ok=True)
    env = {k: v for k, v in os.environ.items() if not k.startswith("FYRODB_")}
    env.update(
        FYRODB_BIND="127.0.0.1",
        FYRODB_PORT=str(port),
        FYRODB_WORKERS="2",
        FYRODB_RDB_INTERVAL="0",
        FYRODB_RDB_PATH=str(work / "dump.rdb"),
    )
    if extra_env:
        env.update(extra_env)
    with (work / "server.log").open("ab") as log:
        proc = subprocess.Popen([binary], cwd=cwd, env=env, stdout=log, stderr=log)
        try:
            deadline = time.monotonic() + 10
            while proc.poll() is None and time.monotonic() < deadline:
                try:
                    with Client(port=port, timeout=1) as c:
                        if c.call("PING") == "PONG":
                            break
                except OSError:
                    time.sleep(0.05)
            else:
                raise RuntimeError(f"server failed to start on port {port}")
            yield proc, port
        finally:
            if proc.poll() is None:
                proc.kill() if kill_on_exit else proc.terminate()
                try:
                    proc.wait(timeout=10)
                except subprocess.TimeoutExpired:
                    proc.kill()
                    proc.wait()

class Client:
    def __init__(self, *, port=None, timeout=None, binary=False):
        self.binary = binary
        self.s = socket.create_connection(("127.0.0.1", PORT if port is None else port), timeout=timeout)
        self.f = self.s.makefile("rb")

    @staticmethod
    def _frame(args):
        out = b"*%d\r\n" % len(args)
        for a in args:
            a = a if isinstance(a, bytes) else str(a).encode()
            out += b"$%d\r\n%s\r\n" % (len(a), a)
        return out

    def send(self, *args):
        self.s.sendall(self._frame(args))

    def send_pipeline(self, commands):
        self.s.sendall(b"".join(self._frame(args) for args in commands))

    def read(self):
        line = self.f.readline()
        if len(line) < 3 or not line.endswith(b"\r\n"):
            raise ValueError("incomplete RESP header")
        t, body = line[:1], line[1:-2]
        if t == b"*":
            n = int(body)
            return None if n < 0 else [self.read() for _ in range(n)]
        if t == b"$":
            n = int(body)
            if n < 0:
                return None
            d = self.f.read(n + 2)
            if len(d) != n + 2 or d[-2:] != b"\r\n":
                raise ValueError(f"incomplete {n}-byte bulk reply")
            return d[:-2] if self.binary else d[:-2].decode()
        if t == b":":
            return int(body)
        if t == b"-":
            return Exception(body.decode())
        if t == b"+":
            return body.decode()
        raise ValueError(f"unexpected RESP type {t!r}")

    def __enter__(self):
        return self

    def __exit__(self, *_):
        self.f.close()
        self.s.close()

    def call(self, *args):
        self.send(*args)
        return self.read()


def check(cond, msg):
    if not cond:
        raise SystemExit("FAIL: " + msg)
    print("ok  ", msg)


