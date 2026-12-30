# SPDX-FileCopyrightText: 2026 LakeSoul Contributors
#
# SPDX-License-Identifier: Apache-2.0
"""Track D datasets: BEIR SciFact and TREC-COVID, as BEIR distributes them.

Each document becomes one row: an integer id, the BEIR id, and the title and
text joined into ``body``. Queries keep only those with relevance judgements.
"""

from __future__ import annotations

import argparse
import csv
import json
import zipfile

from common import ROOT

DOWNLOADS = ROOT / "dl"
DATASETS = ("scifact", "trec-covid")


def folder(name: str):
    return ROOT / "data" / f"text_{name}"


def load(name: str) -> dict:
    path = folder(name)
    return {
        "docs": path / "docs.parquet",
        "queries": json.loads((path / "queries.json").read_text()),
        "qrels": json.loads((path / "qrels.json").read_text()),
    }


def prepare(name: str) -> None:
    import pyarrow as pa
    import pyarrow.parquet as pq

    archive = zipfile.ZipFile(DOWNLOADS / f"{name}.zip")

    def lines(member: str):
        with archive.open(f"{name}/{member}") as f:
            for line in f:
                yield json.loads(line)

    docs = list(lines("corpus.jsonl"))
    ids = {doc["_id"]: i for i, doc in enumerate(docs)}
    with archive.open(f"{name}/qrels/test.tsv") as f:
        rows = list(csv.reader((line.decode() for line in f), delimiter="\t"))[1:]
    qrels: dict[str, dict[str, int]] = {}
    for query_id, doc_id, score in rows:
        if doc_id in ids and int(score) > 0:
            qrels.setdefault(query_id, {})[str(ids[doc_id])] = int(score)
    queries = {
        q["_id"]: " ".join(q["text"].split())
        for q in lines("queries.jsonl")
        if q["_id"] in qrels
    }
    path = folder(name)
    path.mkdir(parents=True, exist_ok=True)
    pq.write_table(
        pa.table(
            {
                "id": pa.array(range(len(docs)), pa.int64()),
                "doc": [d["_id"] for d in docs],
                "body": [f"{d.get('title', '')} {d.get('text', '')}".strip() for d in docs],
            }
        ),
        path / "docs.parquet",
    )
    (path / "queries.json").write_text(json.dumps(queries))
    (path / "qrels.json").write_text(json.dumps(qrels))
    print(f"wrote {path}: {len(docs)} docs, {len(queries)} queries")


def ndcg(ranked: list[int], judged: dict[str, int], k: int = 10) -> float:
    import math

    def dcg(gains: list[int]) -> float:
        return sum(g / math.log2(i + 2) for i, g in enumerate(gains))

    gains = [judged.get(str(doc), 0) for doc in ranked[:k]]
    ideal = sorted(judged.values(), reverse=True)[:k]
    return dcg(gains) / dcg(ideal) if ideal else 0.0


def recall(ranked: list[int], judged: dict[str, int], k: int = 100) -> float:
    return len({str(d) for d in ranked[:k]} & set(judged)) / len(judged) if judged else 0.0


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--dataset", choices=DATASETS, required=True)
    prepare(parser.parse_args().dataset)
