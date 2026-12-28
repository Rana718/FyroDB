import os
from pathlib import Path
import socket
import subprocess
import sys
import tempfile
import time

root = Path(__file__).resolve().parents[3]
binary = Path(sys.argv[1] if len(sys.argv) > 1 else os.environ.get("FYRODB_BIN", str(Path(os.environ.get("CARGO_TARGET_DIR", root / "target")) / "release/fyro_db"))).resolve()
if not binary.is_file():
    raise SystemExit(f"Server binary does not exist: {binary}")

suites = ["blocking", "stream", "search", "text", "isolation", "integrity", "cluster", "cluster_join",
          "aof", "pubsub", "expiry", "types"]
# `run.py <binary> cluster` runs only that suite, `run.py <binary> -cluster` all others.
# `cluster:1` and `cluster:2` are its halves, which take about as long as each other.
chosen = sys.argv[2:]
unknown = {name.removeprefix("-") for name in chosen} - {*suites, "cluster:1", "cluster:2"}
if unknown:
    raise SystemExit(f"Unknown suites: {', '.join(sorted(unknown))}")
only = [name for name in chosen if not name.startswith("-")]
for name in [name for name in only or suites if f"-{name}" not in chosen]:
    name, *half = name.split(":")
    print(" ".join([f"=== Running {name}_e2e.py", *half, "==="]), flush=True)
    with tempfile.TemporaryDirectory(prefix="fyrodb-e2e-") as work:
        with socket.socket() as reservation:
            reservation.bind(("127.0.0.1", 0))
            port = reservation.getsockname()[1]
        env = dict(os.environ, FYRODB_PORT=str(port), FYRODB_RDB_PATH=str(Path(work) / "snapshot.rdb"), PYTHONDONTWRITEBYTECODE="1")
        server = None
        with open(Path(work) / "server.log", "wb") as log:
            try:
                if name in ["blocking", "stream"]:
                    server = subprocess.Popen([str(binary)], env=env, stdout=log, stderr=log)
                    for _ in range(100):
                        if server.poll() is not None:
                            raise RuntimeError("server exited during startup")
                        try:
                            with socket.create_connection(("127.0.0.1", port), timeout=0.1):
                                break
                        except OSError:
                            time.sleep(0.05)
                    else:
                        raise RuntimeError("server did not become ready")
                subprocess.run([sys.executable, str(Path(__file__).with_name(f"{name}_e2e.py")), str(binary), *half], env=env, cwd=root, check=True, timeout=300)
            finally:
                if server is not None:
                    server.terminate()
                    try:
                        server.wait(timeout=10)
                    except subprocess.TimeoutExpired:
                        server.kill()
                        server.wait()
                server_log = Path(work) / "server.log"
                if server_log.exists():
                    import shutil
                    shutil.copy(server_log, root / "server_failure.log")
                    print(f"Server log saved to {root / 'server_failure.log'}")
                else:
                    print("Server log not found")
print("All chosen Python end-to-end suites passed")
