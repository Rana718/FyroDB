"""E2E test for Pub/Sub SUBSCRIBE, PUBLISH, message delivery, and UNSUBSCRIBE."""

import os
from pathlib import Path
import sys
import tempfile

sys.path.insert(0, str(Path(__file__).resolve().parent))
from client import Client, check, start_server


def main(binary):
    with tempfile.TemporaryDirectory(prefix="fyro-pubsub-e2e-") as tmp:
        with start_server(binary, Path(tmp)) as (_proc, port):
            with Client(port=port, timeout=5) as sub, Client(port=port, timeout=5) as pub:
                ack = sub.call("SUBSCRIBE", "news:updates")
                check(ack == ["subscribe", "news:updates", 1], f"SUBSCRIBE ack with count 1: {ack!r}")

                receivers = pub.call("PUBLISH", "news:updates", "hello-pubsub")
                check(receivers == 1, f"PUBLISH returned 1: {receivers!r}")

                msg = sub.read()
                check(msg == ["message", "news:updates", "hello-pubsub"], f"subscriber received exact message: {msg!r}")

                unsub = sub.call("UNSUBSCRIBE", "news:updates")
                check(unsub == ["unsubscribe", "news:updates", 0], f"UNSUBSCRIBE ack with count 0: {unsub!r}")

                after = pub.call("PUBLISH", "news:updates", "nobody-listening")
                check(after == 0, f"PUBLISH after UNSUBSCRIBE returned 0: {after!r}")
                check(sub.call("PING") == "PONG", "unsubscribed client returns to command mode")


if __name__ == "__main__":
    bin_path = sys.argv[1] if len(sys.argv) > 1 else os.path.join(os.environ.get("CARGO_TARGET_DIR", "target"), "release", "fyro_db")
    main(str(Path(bin_path).resolve()))
