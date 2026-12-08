# /// script
# requires-python = ">=3.10"
# dependencies = ["numpy==2.5.5", "pyarrow==26.0.1"]
# ///
"""Convert a VectorDBBench parquet dataset to TEXMEX files for `bench -m ann`.

usage: uv run scripts/parquet2texmex.py SRC_DIR OUT_DIR PREFIX DIM BASE_ROWS

Reads SRC_DIR/{train,test,neighbors}.parquet and writes OUT_DIR/PREFIX_base.fvecs,
PREFIX_query.fvecs and PREFIX_groundtruth.ivecs (neighbour ids remapped to base
row indexes, which the harness uses as doc ids).
"""
import sys
import numpy as np
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

if len(sys.argv) != 6:
    sys.exit(__doc__)
src, out, prefix, dim, base_rows = sys.argv[1], sys.argv[2], sys.argv[3], int(sys.argv[4]), int(sys.argv[5])

def load(name):
    t = pq.read_table(f"{src}/{name}.parquet")
    print(f"== {name}.parquet rows={t.num_rows}")
    print(t.schema)
    return t

def is_list(ty):
    return pa.types.is_list(ty) or pa.types.is_large_list(ty) or pa.types.is_fixed_size_list(ty)

def list_col(t, prefer, elem_check):
    # Named column if it is a list of the right element type, else the first such column.
    cands = [f.name for f in t.schema if is_list(f.type) and elem_check(f.type.value_type)]
    if not cands:
        sys.exit(f"no suitable list column in {t.schema}")
    name = prefer if prefer in cands else cands[0]
    print(f"   using column {name!r}")
    return name

def to_matrix(t, name, dtype):
    arr = t.column(name).combine_chunks()
    lens = pc.list_value_length(arr)
    lo, hi = pc.min_max(lens).as_py().values()
    assert lo == hi, f"ragged lists in {name}: {lo}..{hi}"
    return np.asarray(arr.flatten().to_numpy(zero_copy_only=False), dtype=dtype).reshape(len(arr), lo)

def write_vecs(path, m, chunk=8192):
    # TEXMEX: per row, little-endian int32 dim then dim values. Chunked so
    # peak memory stays near one copy of the matrix.
    n, d = m.shape
    with open(path, "wb") as f:
        for lo in range(0, n, chunk):
            part = m[lo:lo + chunk]
            buf = np.empty((len(part), d + 1), dtype=m.dtype.newbyteorder("<"))
            buf.view(np.int32)[:, 0] = d
            buf[:, 1:] = part
            buf.tofile(f)
    print(f"   wrote {path} rows={n} dim={d}")

def sorted_by_id(t):
    assert "id" in t.column_names, f"no id column in {t.column_names}"
    return t.sort_by("id")

train = sorted_by_id(load("train"))
test = sorted_by_id(load("test"))
nbr = sorted_by_id(load("neighbors"))

is_float = lambda ty: pa.types.is_floating(ty)
is_int = lambda ty: pa.types.is_integer(ty)
emb = "emb"
x = to_matrix(train, list_col(train, emb, is_float), np.float32)
q = to_matrix(test, list_col(test, emb, is_float), np.float32)
g = to_matrix(nbr, list_col(nbr, "neighbors_id", is_int), np.int64)

tid = train.column("id").to_numpy()
qid = test.column("id").to_numpy()
nid = nbr.column("id").to_numpy()
assert x.shape == (base_rows, dim), f"base {x.shape}, want ({base_rows}, {dim})"
assert q.shape[1] == dim, f"query dim {q.shape[1]}"
assert (qid == nid).all(), "test ids do not match neighbors ids"
assert g.shape[0] == q.shape[0] and g.shape[1] >= 10, f"neighbors {g.shape}"
# ground-truth ids must be row indexes into the base file (bench uses the row index as doc id)
if not (tid == np.arange(len(tid))).all():
    print("   train ids are not 0..n-1; remapping neighbours to row indexes")
    r = np.searchsorted(tid, g)
    assert (tid[r] == g).all(), "neighbor id not found in train"
    g = r
assert g.min() >= 0 and g.max() < len(x)
print(f"   queries={q.shape[0]} neighbours/query={g.shape[1]}")

write_vecs(f"{out}/{prefix}_base.fvecs", x)
del x
write_vecs(f"{out}/{prefix}_query.fvecs", q)
write_vecs(f"{out}/{prefix}_groundtruth.ivecs", g.astype(np.int32))
