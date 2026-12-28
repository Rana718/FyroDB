"""E2E smoke test for bitmap, geo, HyperLogLog, and JSON types."""

import json
import os
from pathlib import Path
import sys
import tempfile

sys.path.insert(0, str(Path(__file__).resolve().parent))
from client import Client, check, start_server


def main(binary):
    with tempfile.TemporaryDirectory(prefix="fyro-types-e2e-") as tmp:
        with start_server(binary, Path(tmp)) as (_proc, port):
            with Client(port=port, timeout=5) as c:
                # Bitmap
                check(c.call("SETBIT", "bm:k", "1", "1") == 0, "SETBIT offset 1 -> 0")
                check(c.call("SETBIT", "bm:k", "7", "1") == 0, "SETBIT offset 7 -> 0")
                check(c.call("SETBIT", "bm:k", "1", "0") == 1, "SETBIT clear offset 1 -> 1")
                check(c.call("GETBIT", "bm:k", "1") == 0, "GETBIT offset 1 -> 0")
                check(c.call("GETBIT", "bm:k", "7") == 1, "GETBIT offset 7 -> 1")
                check(c.call("BITCOUNT", "bm:k") == 1, "BITCOUNT -> 1")

                # Geo
                added = c.call("GEOADD", "geo:cities", "13.361389", "38.115556", "Palermo", "15.087269", "37.502669", "Catania")
                check(added == 2, f"GEOADD added 2: {added}")
                dist = float(c.call("GEODIST", "geo:cities", "Palermo", "Catania", "km"))
                check(165.0 < dist < 167.5, f"GEODIST Palermo-Catania km={dist:.3f}")
                pos = c.call("GEOPOS", "geo:cities", "Palermo", "Nowhere")
                check(len(pos) == 2 and pos[1] is None, f"GEOPOS returns pos + None: {pos!r}")
                check(abs(float(pos[0][0]) - 13.361389) < 1e-4 and abs(float(pos[0][1]) - 38.115556) < 1e-4, f"GEOPOS Palermo coords: {pos[0]!r}")

                # HyperLogLog
                check(c.call("PFADD", "hll:a", "x", "y", "z") == 1, "PFADD hll:a changed")
                check(c.call("PFADD", "hll:a", "x") == 0, "PFADD duplicate unchanged")
                check(c.call("PFCOUNT", "hll:a") == 3, "PFCOUNT hll:a == 3")
                check(c.call("PFADD", "hll:b", "z", "w") == 1, "PFADD hll:b changed")
                check(c.call("PFMERGE", "hll:ab", "hll:a", "hll:b") == "OK", "PFMERGE OK")
                check(c.call("PFCOUNT", "hll:ab") == 4, "PFCOUNT merged == 4")

                # JSON
                check(c.call("JSON.SET", "doc:1", "$", '{"a":1,"b":"ok"}') == "OK", "JSON.SET root OK")
                doc = json.loads(c.call("JSON.GET", "doc:1"))
                check(doc == {"a": 1, "b": "ok"}, f"JSON.GET root: {doc!r}")
                check(c.call("JSON.SET", "doc:1", "$.a", "2") == "OK", "JSON.SET $.a OK")
                sub = json.loads(c.call("JSON.GET", "doc:1", "$.a"))
                check(sub == 2, f"JSON.GET $.a: {sub!r}")


if __name__ == "__main__":
    bin_path = sys.argv[1] if len(sys.argv) > 1 else os.path.join(os.environ.get("CARGO_TARGET_DIR", "target"), "release", "fyro_db")
    main(str(Path(bin_path).resolve()))
