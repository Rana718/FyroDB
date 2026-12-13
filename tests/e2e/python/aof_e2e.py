"""E2E test for AOF persistence across kill -9 with TTL preservation."""

import os
from pathlib import Path
import sys
import tempfile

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


if __name__ == "__main__":
    bin_path = sys.argv[1] if len(sys.argv) > 1 else os.path.join(os.environ.get("CARGO_TARGET_DIR", "target"), "release", "fyro_db")
    main(str(Path(bin_path).resolve()))
