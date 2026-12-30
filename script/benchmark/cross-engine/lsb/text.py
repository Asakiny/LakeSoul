# SPDX-FileCopyrightText: 2026 LakeSoul Contributors
#
# SPDX-License-Identifier: Apache-2.0
"""Track D: BM25 full-text search for one engine on a BEIR dataset.

Every engine indexes ``body`` with English stemming and stop-word removal where
it offers them, and answers each query with its top 100 documents. Quality is
nDCG@10 and Recall@100 against the BEIR judgements; speed is the single-client
latency of the top-10 query. Query text is passed as plain words: the BEIR
queries are natural language, and each engine analyses them with its own
analyser.
"""

from __future__ import annotations

import argparse
import os
import re
import statistics
import time
from typing import Any

import s3
from common import CPUS, Log, drop_page_cache
from text_data import load, ndcg, recall

TOP = 100


def words(text: str) -> str:
    """Plain words only, so no engine reads a character as query syntax."""
    return " ".join(re.findall(r"\w+", text))


class Engine:
    name = ""

    def __init__(self, dataset: str) -> None:
        self.dataset = dataset
        self.table = f"text_{dataset.replace('-', '_')}"

    def build(self, docs: Any) -> None:
        raise NotImplementedError

    def search(self, query: str, k: int) -> list[int]:
        raise NotImplementedError

    def storage(self) -> dict[str, int]:
        raise NotImplementedError


class LakeSoul(Engine):
    name = "lakesoul"

    def __init__(self, dataset: str) -> None:
        super().__init__(dataset)
        from native import LakeSoul as Native

        self.engine = Native("default", 4, "text")

    def build(self, docs: Any) -> None:
        import pyarrow.parquet as pq

        self.engine.drop(self.table)
        table = pq.read_table(docs)
        handle = self.engine.catalog.create_table(
            self.table,
            path=f"s3://{self.engine.prefix(self.table)}",
            schema=table.schema,
            primary_keys=["id"],
            # One shard: BM25 statistics and candidates merge across shards,
            # and this track measures one query at a time.
            hash_bucket_num=1,
            text_index=[{"column": "body", "tokenizer": "en_stem"}],
        )
        handle.write_arrow(table, thread_num=CPUS)
        handle.build_text_index(column="body")
        self.con = self.engine.connect("text")

    def search(self, query: str, k: int) -> list[int]:
        sql = (
            f"SELECT id FROM {self.table} WHERE text_match(body, '{query}') "
            f"ORDER BY text_score(body, '{query}') DESC LIMIT {k}"
        )
        return [r[0] for r in self.con.execute(sql).fetchall()]

    def storage(self) -> dict[str, int]:
        return self.engine.storage(self.table)


class Lance(Engine):
    name = "lance"

    def __init__(self, dataset: str) -> None:
        super().__init__(dataset)
        from native import Lance as Native

        self.engine = Native("default", 1, "text")

    def build(self, docs: Any) -> None:
        import lance
        import pyarrow.parquet as pq

        self.engine.drop(self.table)
        data = lance.write_dataset(
            pq.read_table(docs),
            self.engine.uri(self.table),
            storage_options=self.engine.options,
        )
        data.create_scalar_index(
            "body", "INVERTED", stem=True, language="English", remove_stop_words=True
        )
        self.data = self.engine.dataset(self.table)

    def search(self, query: str, k: int) -> list[int]:
        from lance.query import MatchQuery

        found = self.data.to_table(
            columns=["id"], full_text_query=MatchQuery(query, "body"), limit=k
        )
        return found.column("id").to_pylist()

    def storage(self) -> dict[str, int]:
        return self.engine.storage(self.table)


class Doris(Engine):
    name = "doris"

    def __init__(self, dataset: str) -> None:
        super().__init__(dataset)
        import pymysql
        from native import Doris as Native

        self.engine = Native("default", 1, "text")
        self.con = pymysql.connect(
            host="127.0.0.1", port=9030, user="root", database="text", autocommit=True
        )
        self.run("SET enable_sql_cache = false")
        self.stage = f"lsbench/staging/text/{dataset}"

    def run(self, sql: str) -> list[tuple]:
        with self.con.cursor() as cur:
            cur.execute(sql)
            return list(cur.fetchall())

    def build(self, docs: Any) -> None:
        s3.delete(self.stage)
        from pyarrow import fs

        s3.filesystem().create_dir(self.stage)
        fs.copy_files(
            str(docs),
            f"{self.stage}/docs.parquet",
            source_filesystem=fs.LocalFileSystem(),
            destination_filesystem=s3.filesystem(),
        )
        self.run(f"DROP TABLE IF EXISTS {self.table} FORCE")
        self.run(
            f"CREATE TABLE {self.table} (id BIGINT NOT NULL, doc STRING, body STRING, "
            "INDEX idx_body (body) USING INVERTED PROPERTIES "
            "('parser' = 'english', 'support_phrase' = 'true')) "
            "DUPLICATE KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 1 "
            "PROPERTIES ('replication_num' = '1')"
        )
        self.run(
            f"INSERT INTO {self.table} SELECT id, doc, body FROM "
            + self.engine.tvf(f"s3://{self.stage}")
        )

    def search(self, query: str, k: int) -> list[int]:
        rows = self.run(
            f"SELECT id, score() AS s FROM {self.table} WHERE body MATCH_ANY '{query}' "
            f"ORDER BY s DESC LIMIT {k}"
        )
        return [r[0] for r in rows]

    def storage(self) -> dict[str, int]:
        return self.engine.storage(self.table)


ENGINES = {e.name: e for e in (LakeSoul, Lance, Doris)}


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--system", choices=sorted(ENGINES), required=True)
    parser.add_argument("--dataset", choices=["scifact", "trec-covid"], required=True)
    args = parser.parse_args()

    data = load(args.dataset)
    engine = ENGINES[args.system](args.dataset)
    log = Log("text", f"{args.system}-native", dataset=args.dataset)
    with log.timed("build", docs=len(data["qrels"])):
        engine.build(data["docs"])
    log.write("storage", **engine.storage())

    queries = {q: words(t) for q, t in data["queries"].items()}
    scores, recalls = [], []
    for query_id, text in queries.items():
        try:
            top = engine.search(text, TOP)
        except Exception as error:  # noqa: BLE001 - the failure is the result
            log.write("search", query=query_id, valid=False, error=str(error)[:300])
            continue
        scores.append(ndcg(top, data["qrels"][query_id]))
        recalls.append(recall(top, data["qrels"][query_id]))
    log.write(
        "quality",
        queries=len(scores),
        failed=len(queries) - len(scores),
        ndcg10=round(statistics.mean(scores), 4) if scores else None,
        recall100=round(statistics.mean(recalls), 4) if recalls else None,
    )

    drop_page_cache()
    latencies = []
    for text in queries.values():
        start = time.perf_counter()
        engine.search(text, 10)
        latencies.append(time.perf_counter() - start)
    ordered = sorted(latencies)
    log.write(
        "latency",
        p50_ms=round(statistics.median(latencies) * 1e3, 3),
        p99_ms=round(ordered[int(len(ordered) * 0.99) - 1] * 1e3, 3),
        qps=round(len(latencies) / sum(latencies), 1),
    )


if __name__ == "__main__":
    main()
