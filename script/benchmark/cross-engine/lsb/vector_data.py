# SPDX-FileCopyrightText: 2026 LakeSoul Contributors
#
# SPDX-License-Identifier: Apache-2.0
"""Track C datasets: vectors, a label column, queries and exact ground truth.

``sift`` is the ann-benchmarks SIFT-1M file, ``cohere`` the 1M Cohere Wikipedia
embeddings. Cohere vectors are normalised and searched with L2, which ranks
like cosine and is supported by every engine here. Each row gets a label in
0..99, so ``label < 10`` keeps about 10% of the rows and ``label < 1`` about 1%.

The first 90% of the rows are the base that is indexed; the last 10% are
appended in ten batches while the search-while-writing case runs. Ground truth
is exact L2 search with FAISS, for the base and for the full set, unfiltered
and under both filters.
"""

from __future__ import annotations

import argparse
import json

import numpy as np

from common import ROOT

DOWNLOADS = ROOT / "dl"
K = 10
FILTERS = {"all": None, "10pct": 10, "1pct": 1}
BATCHES = 10


def folder(name: str):
    return ROOT / "data" / f"vector_{name}"


def load(name: str) -> dict:
    """Arrays of a prepared dataset, memory-mapped."""
    path = folder(name)
    meta = json.loads((path / "meta.json").read_text())
    arrays = {
        f.stem: np.load(f, mmap_mode="r") for f in path.glob("*.npy")
    }
    return {**meta, **arrays}


def read_source(name: str, rows: int, queries: int) -> tuple[np.ndarray, np.ndarray]:
    if name == "sift":
        import h5py

        with h5py.File(DOWNLOADS / "sift-128-euclidean.hdf5") as f:
            return f["train"][:rows], f["test"][:queries]
    import pyarrow.parquet as pq

    def column(file: str, limit: int) -> np.ndarray:
        table = pq.read_table(DOWNLOADS / file).slice(0, limit)
        flat = table.column("emb").combine_chunks().flatten()
        return flat.to_numpy().reshape(len(table), -1).astype(np.float32)

    base = column("cohere1m.parquet", rows)
    query = column("cohere1m_test.parquet", queries)
    base /= np.linalg.norm(base, axis=1, keepdims=True)
    query /= np.linalg.norm(query, axis=1, keepdims=True)
    return base, query


def truth(base: np.ndarray, query: np.ndarray, labels: np.ndarray, limit) -> np.ndarray:
    import faiss

    keep = np.arange(len(base)) if limit is None else np.flatnonzero(labels[: len(base)] < limit)
    index = faiss.IndexFlatL2(base.shape[1])
    index.add(np.ascontiguousarray(base[keep]))
    found = index.search(np.ascontiguousarray(query), K)[1]
    return keep[found].astype(np.int64)


def prepare(name: str, rows: int, queries: int) -> None:
    base, query = read_source(name, rows, queries)
    # Labels follow the row id, so a filter selects the same rows in every engine.
    labels = (np.arange(len(base)) * 2654435761 % 2**32 % 100).astype(np.int32)
    split = len(base) * 9 // 10
    path = folder(name)
    path.mkdir(parents=True, exist_ok=True)
    np.save(path / "base.npy", base)
    np.save(path / "queries.npy", query)
    np.save(path / "labels.npy", labels)
    for scope, size in (("base", split), ("full", len(base))):
        for case, limit in FILTERS.items():
            np.save(path / f"gt_{scope}_{case}.npy", truth(base[:size], query, labels, limit))
    (path / "meta.json").write_text(
        json.dumps(
            {
                "name": name,
                "rows": len(base),
                "dim": base.shape[1],
                "queries": len(query),
                "split": split,
                "batches": BATCHES,
                "k": K,
            }
        )
    )
    print(f"wrote {path}: {len(base)} x {base.shape[1]}, {len(query)} queries")


def batches(data: dict, columns: tuple[str, ...] = ("id", "label", "vec")):
    """Arrow tables of the tail, one per append batch."""
    import pyarrow as pa

    base, labels, split = data["base"], data["labels"], data["split"]
    edges = np.linspace(split, data["rows"], data["batches"] + 1, dtype=int)
    for start, end in zip(edges[:-1], edges[1:]):
        ids = np.arange(start, end)
        fields = {
            "id": pa.array(ids, pa.int64()),
            "label": pa.array(labels[start:end], pa.int32()),
            "vec": pa.FixedSizeListArray.from_arrays(
                pa.array(np.asarray(base[start:end]).reshape(-1), pa.float32()),
                data["dim"],
            ),
        }
        yield pa.table({c: fields[c] for c in columns})


def head(data: dict):
    """Arrow table of the base rows."""
    import pyarrow as pa

    split = data["split"]
    return pa.table(
        {
            "id": pa.array(np.arange(split), pa.int64()),
            "label": pa.array(data["labels"][:split], pa.int32()),
            "vec": pa.FixedSizeListArray.from_arrays(
                pa.array(np.asarray(data["base"][:split]).reshape(-1), pa.float32()),
                data["dim"],
            ),
        }
    )


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--dataset", choices=["sift", "cohere"], required=True)
    parser.add_argument("--rows", type=int, default=1_000_000)
    parser.add_argument("--queries", type=int, default=1000)
    args = parser.parse_args()
    prepare(args.dataset, args.rows, args.queries)
