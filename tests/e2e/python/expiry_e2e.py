"""E2E test for real wall-clock key expiration with SET ... PX."""

import os
from pathlib import Path
import sys
import tempfile
import time

sys.path.insert(0, str(Path(__file__).resolve().parent))
from client import Client, check, start_server


def main(binary):
    with tempfile.TemporaryDirectory(prefix="fyro-expiry-e2e-") as tmp:
        with start_server(binary, Path(tmp)) as (_proc, port):
            with Client(port=port, timeout=5) as c:
                check(c.call("SET", "exp:key", "alive", "PX", "300") == "OK", "SET PX 300")
                check(c.call("GET", "exp:key") == "alive", "key value exists before expiry")
                check(c.call("EXISTS", "exp:key") == 1, "EXISTS is 1 before expiry")
                pttl = c.call("PTTL", "exp:key")
                check(0 < pttl <= 300, f"PTTL in (0, 300]: {pttl}")

                time.sleep(0.45)

                check(c.call("GET", "exp:key") is None, "GET returns None after expiry")
                check(c.call("EXISTS", "exp:key") == 0, "EXISTS is 0 after expiry")
                check(c.call("TTL", "exp:key") == -2, "TTL is -2 after expiry")
                check(c.call("PTTL", "exp:key") == -2, "PTTL is -2 after expiry")


if __name__ == "__main__":
    bin_path = sys.argv[1] if len(sys.argv) > 1 else os.path.join(os.environ.get("CARGO_TARGET_DIR", "target"), "release", "fyro_db")
    main(str(Path(bin_path).resolve()))
