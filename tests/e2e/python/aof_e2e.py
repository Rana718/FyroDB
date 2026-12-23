"""E2E test for AOF persistence across kill -9 with TTL preservation."""

import os
import resource
from pathlib import Path
import sys
import tempfile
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


if __name__ == "__main__":
    bin_path = sys.argv[1] if len(sys.argv) > 1 else os.path.join(os.environ.get("CARGO_TARGET_DIR", "target"), "release", "fyro_db")
    main(str(Path(bin_path).resolve()))
    check_save_that_cannot_start(str(Path(bin_path).resolve()))
