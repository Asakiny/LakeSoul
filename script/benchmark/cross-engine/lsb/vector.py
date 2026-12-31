# SPDX-FileCopyrightText: 2026 LakeSoul Contributors
#
# SPDX-License-Identifier: Apache-2.0
"""Track C: vector search for one engine, shaped after VectorDBBench cases.

Cases: load and index build, then for each search setting the recall and the
single-client latency of unfiltered and filtered (10%, 1%) top-10 search, the
throughput with eight clients, and search while the last 10% of rows is
appended. The dataset and the case shapes follow VectorDBBench; the driver is
this script, not VectorDBBench itself.

Every engine searches with its own index and default build settings unless a
variant says otherwise. The search setting is swept because no default reaches
the same recall on every engine; the report picks, per engine, the cheapest
setting that reaches recall 0.95.
"""

from __future__ import annotations

import argparse
import os
import statistics
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from typing import Any

import numpy as np

import s3
from common import CPUS, MEM_GB, Log, drop_page_cache
from vector_data import FILTERS, batches, head, load

K = 10
CLIENTS = 8


def literal(vector: np.ndarray) -> str:
    return "[" + ",".join(f"{x:.7g}" for x in vector) + "]"


def _lease_conflict(error: BaseException) -> bool:
    text = str(error)
    return any(
        marker in text
        for marker in (
            "vector index read lease was lost",
            "index read lease renewal failed",
            "lost pins:",
            "index read lease expired",
            "index read lease was released",
        )
    )


class Searcher:
    """One engine. ``connect`` returns a client usable from one thread."""

    name = ""
    #: variant -> search settings swept on the main board
    sweeps: dict[str, list[Any]] = {}

    def __init__(self, variant: str, data: dict) -> None:
        self.variant = variant
        self.data = data
        self.table = f"vec_{data['name']}"

    def build(self) -> None:
        raise NotImplementedError

    def append(self, batch: Any) -> None:
        raise NotImplementedError

    def connect(self) -> Any:
        raise NotImplementedError

    def tune(self, client: Any, setting: Any) -> None:
        raise NotImplementedError

    def search(self, client: Any, query: np.ndarray, limit: int | None) -> list[int]:
        raise NotImplementedError

    def storage(self) -> dict[str, int]:
        raise NotImplementedError

    def drop(self) -> None:
        raise NotImplementedError


class LakeSoul(Searcher):
    name = "lakesoul"
    sweeps = {"default": [8, 16, 32, 64, 128, 256], "index": [8, 16, 32, 64, 128, 256]}

    def __init__(self, variant: str, data: dict) -> None:
        super().__init__(variant, data)
        from native import LakeSoul as Engine

        self.engine = Engine("default", 4, "vector")
        # One shard per table: the shard count trades query latency for write
        # parallelism, and this track measures queries.
        self.buckets = 1

    def build(self) -> None:
        import pyarrow as pa

        self.drop()
        reader = pa.Table.to_reader(head(self.data), max_chunksize=65536)
        handle = self.engine.catalog.create_table(
            self.table,
            path=f"s3://{self.engine.prefix(self.table)}",
            schema=reader.schema,
            primary_keys=["id"],
            hash_bucket_num=self.buckets,
            vector_index=[
                {
                    "column": "vec",
                    "dim": self.data["dim"],
                    # LakeSoul's guide: about sqrt(rows), 1024-4096 for 1M rows.
                    "nlist": 1024 if self.data["split"] > 200_000 else 128,
                    "total_bits": 7,
                    "metric": "L2",
                }
            ],
        )
        handle.write_arrow(reader, thread_num=CPUS)
        handle.build_vector_index(column="vec")

    def append(self, batch: Any) -> None:
        import pyarrow as pa

        handle = self.engine.catalog.table(self.table)
        handle.write_arrow(pa.Table.to_reader(batch, max_chunksize=65536), thread_num=CPUS)
        # The documented way to make appended rows indexed; the background
        # worker would otherwise catch up on its own schedule.
        handle.build_vector_index(column="vec")

    def connect(self) -> Any:
        return self.engine.connect("vector")

    def tune(self, client: Any, setting: Any) -> None:
        rerank = "index" if self.variant == "index" else "exact"
        client.execute(f"SET lakesoul_vector_search.nprobe = {int(setting)}")
        client.execute(f"SET lakesoul_vector_search.rerank = '{rerank}'")

    def search(self, client: Any, query: np.ndarray, limit: int | None) -> list[int]:
        where = "" if limit is None else f"WHERE label < {limit} "
        sql = f"SELECT id FROM {self.table} {where}ORDER BY vec <-> '{literal(query)}' LIMIT {K}"
        try:
            return [r[0] for r in client.execute(sql).fetchall()]
        except Exception as error:
            # Temporary harness workaround for LakeSoul 4.1.0: a lost index
            # read lease aborts the statement. One retry rebuilds the snapshot.
            if not _lease_conflict(error):
                raise
            return [r[0] for r in client.execute(sql).fetchall()]

    def storage(self) -> dict[str, int]:
        return self.engine.storage(self.table)

    def drop(self) -> None:
        self.engine.drop(self.table)


class Lance(Searcher):
    name = "lance"
    sweeps = {"default": [5, 10, 20, 40, 80], "rq": [5, 10, 20, 40, 80]}

    def __init__(self, variant: str, data: dict) -> None:
        super().__init__(variant, data)
        from native import Lance as Engine

        self.engine = Engine("default", 1, "vector")

    def build(self) -> None:
        import lance

        self.drop()
        data = lance.write_dataset(
            head(self.data), self.engine.uri(self.table), storage_options=self.engine.options
        )
        data.create_scalar_index("label", "BTREE")
        partitions = 1024 if self.data["split"] > 200_000 else 128
        if self.variant == "rq":
            data.create_index("vec", "IVF_RQ", metric="L2", num_partitions=partitions)
        else:
            # IVF_PQ needs dim % sub_vectors == 0; 8-dim sub-vectors otherwise.
            dim = self.data["dim"]
            sub = dim // 16 if dim % 16 == 0 else dim // 8
            data.create_index(
                "vec", "IVF_PQ", metric="L2", num_partitions=partitions, num_sub_vectors=sub
            )

    def append(self, batch: Any) -> None:
        import lance

        lance.write_dataset(
            batch,
            self.engine.uri(self.table),
            mode="append",
            storage_options=self.engine.options,
        )
        data = self.engine.dataset(self.table)
        data.optimize.optimize_indices()

    def connect(self) -> Any:
        return self.engine.dataset(self.table)

    def tune(self, client: Any, setting: Any) -> None:
        self.nprobes = int(setting)

    def search(self, client: Any, query: np.ndarray, limit: int | None) -> list[int]:
        found = client.to_table(
            columns=["id"],
            nearest={
                "column": "vec",
                "q": query,
                "k": K,
                "nprobes": self.nprobes,
                # Re-rank candidates on the raw vectors, as the other engines do.
                "refine_factor": 10,
            },
            filter=None if limit is None else f"label < {limit}",
            prefilter=True,
        )
        return found.column("id").to_pylist()

    def storage(self) -> dict[str, int]:
        return self.engine.storage(self.table)

    def drop(self) -> None:
        self.engine.drop(self.table)


class PgVector(Searcher):
    name = "pgvector"
    sweeps = {"default": [10, 20, 40, 80, 160, 320]}

    def __init__(self, variant: str, data: dict) -> None:
        super().__init__(variant, data)
        self.dim = data["dim"]

    def connect(self) -> Any:
        import psycopg

        con = psycopg.connect(
            host="127.0.0.1",
            dbname="lsbench_vector",
            user=os.environ["LAKESOUL_PG_USERNAME"],
            password=os.environ["LAKESOUL_PG_PASSWORD"],
            autocommit=True,
        )
        con.execute(f"SET max_parallel_workers_per_gather = {CPUS - 1}")
        con.execute(f"SET work_mem = '{MEM_GB * 1024 // 8}MB'")
        return con

    def _copy(self, con: Any, table: Any) -> None:
        ids = table.column("id").to_pylist()
        labels = table.column("label").to_pylist()
        vectors = np.asarray(table.column("vec").to_pylist(), dtype=np.float32)
        with con.cursor().copy(f"COPY {self.table} (id, label, vec) FROM STDIN") as copy:
            for i, label, vec in zip(ids, labels, vectors):
                copy.write_row((i, label, literal(vec)))

    def build(self) -> None:
        con = self.connect()
        con.execute(f"DROP TABLE IF EXISTS {self.table}")
        con.execute(
            f"CREATE TABLE {self.table} (id bigint PRIMARY KEY, label int, vec vector({self.dim}))"
        )
        self._copy(con, head(self.data))
        con.execute(f"CREATE INDEX ON {self.table} (label)")
        con.execute(
            f"CREATE INDEX ON {self.table} USING hnsw (vec vector_l2_ops) "
            "WITH (m = 16, ef_construction = 200)"
        )
        con.execute(f"VACUUM ANALYZE {self.table}")

    def append(self, batch: Any) -> None:
        # HNSW maintains itself on insert.
        self._copy(self.connect(), batch)

    def tune(self, client: Any, setting: Any) -> None:
        client.execute(f"SET hnsw.ef_search = {int(setting)}")
        # Keep searching the graph when a filter removes most candidates.
        client.execute("SET hnsw.iterative_scan = relaxed_order")

    def search(self, client: Any, query: np.ndarray, limit: int | None) -> list[int]:
        where = "" if limit is None else f"WHERE label < {limit} "
        sql = f"SELECT id FROM {self.table} {where}ORDER BY vec <-> '{literal(query)}' LIMIT {K}"
        return [r[0] for r in client.execute(sql).fetchall()]

    def storage(self) -> dict[str, int]:
        con = self.connect()
        size = con.execute(f"SELECT pg_total_relation_size('{self.table}')").fetchall()[0][0]
        return {"files": 1, "bytes": int(size)}

    def drop(self) -> None:
        self.connect().execute(f"DROP TABLE IF EXISTS {self.table}")


class Doris(Searcher):
    name = "doris"
    sweeps = {"default": [16, 32, 64, 128, 256], "ivf": [8, 16, 32, 64, 128]}

    def __init__(self, variant: str, data: dict) -> None:
        super().__init__(variant, data)
        from native import Doris as Engine

        self.engine = Engine("default", 1, "vector")
        self.stage = f"lsbench/staging/vector/{data['name']}"

    def connect(self) -> Any:
        import pymysql

        con = pymysql.connect(
            host="127.0.0.1", port=9030, user="root", database="vector", autocommit=True
        )
        with con.cursor() as cur:
            # Result caches would time a cache hit instead of the search.
            cur.execute("SET enable_sql_cache = false")
            cur.execute("SET enable_query_cache = false")
        return con

    @staticmethod
    def run(con: Any, sql: str) -> list[tuple]:
        with con.cursor() as cur:
            cur.execute(sql)
            return list(cur.fetchall())

    def _insert(self, con: Any, batch: Any, part: str) -> None:
        import pyarrow as pa
        import pyarrow.parquet as pq

        # Doris reads vectors from Parquet lists through the S3 TVF.
        flat = pa.table(
            {
                "id": batch.column("id"),
                "label": batch.column("label"),
                "vec": batch.column("vec").cast(pa.list_(pa.float32())),
            }
        )
        s3.delete(f"{self.stage}/{part}")
        pq.write_table(flat, f"{self.stage}/{part}/part.parquet", filesystem=s3.filesystem())
        self.run(
            con,
            f"INSERT INTO {self.table} SELECT id, label, vec FROM "
            + self.engine.tvf(f"s3://{self.stage}/{part}"),
        )

    def build(self) -> None:
        con = self.connect()
        index = (
            '"index_type"="ivf", "nlist"="1024"'
            if self.variant == "ivf"
            else '"index_type"="hnsw", "max_degree"="32", "ef_construction"="200"'
        )
        self.run(con, f"DROP TABLE IF EXISTS {self.table} FORCE")
        self.run(
            con,
            f"CREATE TABLE {self.table} (id BIGINT NOT NULL, label INT NOT NULL, "
            f"vec ARRAY<FLOAT> NOT NULL, INDEX idx_label (label) USING INVERTED, "
            f"INDEX idx_vec (vec) USING ANN PROPERTIES ({index}, "
            f'"metric_type"="l2_distance", "dim"="{self.data["dim"]}")) '
            "DUPLICATE KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 1 "
            "PROPERTIES ('replication_num' = '1')",
        )
        self._insert(con, head(self.data), "base")

    def append(self, batch: Any) -> None:
        self._insert(self.connect(), batch, f"tail{time.time_ns()}")

    def tune(self, client: Any, setting: Any) -> None:
        variable = "ivf_nprobe" if self.variant == "ivf" else "hnsw_ef_search"
        self.run(client, f"SET {variable} = {int(setting)}")

    def search(self, client: Any, query: np.ndarray, limit: int | None) -> list[int]:
        where = "" if limit is None else f"WHERE label < {limit} "
        rows = self.run(
            client,
            f"SELECT id FROM {self.table} {where}"
            f"ORDER BY l2_distance_approximate(vec, {literal(query)}) ASC LIMIT {K}",
        )
        return [r[0] for r in rows]

    def storage(self) -> dict[str, int]:
        return self.engine.storage(self.table)

    def drop(self) -> None:
        self.run(self.connect(), f"DROP TABLE IF EXISTS {self.table} FORCE")


ENGINES = {e.name: e for e in (LakeSoul, Lance, PgVector, Doris)}


def recall(found: list[list[int]], truth: np.ndarray) -> float:
    hits = sum(len(set(f) & set(t.tolist())) for f, t in zip(found, truth))
    return hits / (len(found) * K)


def measure(engine: Searcher, queries: np.ndarray, limit, setting) -> dict[str, Any]:
    """Single-client latencies on a cold cache, then eight-client throughput."""
    client = engine.connect()
    engine.tune(client, setting)
    drop_page_cache()
    found, latencies = [], []
    for query in queries:
        start = time.perf_counter()
        found.append(engine.search(client, query, limit))
        latencies.append(time.perf_counter() - start)
    local = threading.local()

    def one(query: np.ndarray) -> None:
        if not hasattr(local, "client"):
            local.client = engine.connect()
            engine.tune(local.client, setting)
        engine.search(local.client, query, limit)

    start = time.perf_counter()
    with ThreadPoolExecutor(CLIENTS) as pool:
        list(pool.map(one, list(queries) * 2))
    seconds = time.perf_counter() - start
    ordered = sorted(latencies)
    return {
        "found": found,
        "p50_ms": round(statistics.median(latencies) * 1e3, 3),
        "p99_ms": round(ordered[int(len(ordered) * 0.99) - 1] * 1e3, 3),
        "qps": round(len(queries) * 2 / seconds, 1),
    }


def writing(engine: Searcher, data: dict, setting, log: Log) -> None:
    """Search with one client while the tail arrives in batches."""
    client = engine.connect()
    engine.tune(client, setting)
    queries = data["queries"]
    stop = threading.Event()
    latencies: list[float] = []

    def search_loop() -> None:
        i = 0
        while not stop.is_set():
            start = time.perf_counter()
            engine.search(client, queries[i % len(queries)], None)
            latencies.append(time.perf_counter() - start)
            i += 1

    thread = threading.Thread(target=search_loop)
    thread.start()
    start = time.perf_counter()
    try:
        for n, batch in enumerate(batches(data)):
            engine.append(batch)
    finally:
        stop.set()
        thread.join()
    seconds = time.perf_counter() - start
    found = [engine.search(client, q, None) for q in queries]
    ordered = sorted(latencies) or [0.0]
    log.write(
        "write_load",
        setting=setting,
        seconds=round(seconds, 3),
        rows=data["rows"] - data["split"],
        searches=len(latencies),
        p99_ms=round(ordered[int(len(ordered) * 0.99) - 1] * 1e3, 3),
        recall_after=round(recall(found, data["gt_full_all"]), 4),
    )


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--system", choices=sorted(ENGINES), required=True)
    parser.add_argument("--variant", default="default")
    parser.add_argument("--dataset", required=True)
    parser.add_argument("--queries", type=int, default=1000, help="queries per case")
    parser.add_argument("--skip-write-load", action="store_true")
    args = parser.parse_args()

    data = load(args.dataset)
    engine = ENGINES[args.system](args.variant, data)
    log = Log("vector", f"{args.system}-native", variant=args.variant, dataset=args.dataset)
    with log.timed("build", rows=data["split"]):
        engine.build()
    log.write("storage", state="indexed", **engine.storage())
    queries = np.asarray(data["queries"][: args.queries])
    settings = engine.sweeps[args.variant]
    for setting in settings:
        for case, limit in FILTERS.items():
            result = measure(engine, queries, limit, setting)
            found = result.pop("found")
            log.write(
                "search",
                case=case,
                setting=setting,
                recall=round(recall(found, data[f"gt_base_{case}"][: len(queries)]), 4),
                # Queries answered with fewer than k rows. A selective filter
                # exposes an engine that does not refill candidates it dropped.
                short=sum(len(f) < K for f in found),
                **result,
            )
    if not args.skip_write_load:
        # The middle setting: enough recall to be meaningful, cheap enough to
        # keep the search loop busy while rows arrive.
        writing(engine, data, settings[len(settings) // 2], log)
        log.write("storage", state="appended", **engine.storage())


if __name__ == "__main__":
    main()
