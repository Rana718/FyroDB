from concurrent.futures import ThreadPoolExecutor
import os
from pathlib import Path
import sys
import time

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "tests" / "e2e" / "python"))
from client import Client

port = int(os.environ.get("FYRODB_PORT", "8000"))
clients = 16
pipeline = 32
batches = 128


def wait_for_server():
    deadline = time.monotonic() + 15
    while time.monotonic() < deadline:
        try:
            with Client(port=port, timeout=1) as client:
                if client.call("PING") == "PONG":
                    return
        except (OSError, ValueError):
            time.sleep(0.05)
    raise TimeoutError(f"FyroDB did not become ready on port {port}")


def verify_pipeline(worker):
    with Client(port=port, timeout=5) as client:
        for batch in range(batches):
            values = [f"e2e:{worker}:{batch}:{index}" for index in range(pipeline)]
            client.send_pipeline(("SET", value, value) for value in values)
            assert [client.read() for _ in values] == ["OK"] * pipeline
            client.send_pipeline(("GET", value) for value in values)
            assert [client.read() for _ in values] == values


if __name__ == "__main__":
    wait_for_server()
    started = time.monotonic()
    with ThreadPoolExecutor(clients) as executor:
        list(executor.map(verify_pipeline, range(clients)))
    count = clients * pipeline * batches * 2
    print(f"Verified {count:,} ordered SET and GET replies in {time.monotonic() - started:.2f}s")
