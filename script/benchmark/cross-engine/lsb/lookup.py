# SPDX-FileCopyrightText: 2026 LakeSoul Contributors
#
# SPDX-License-Identifier: Apache-2.0
"""Track E: primary-key lookups on the table track A left after its last round.

Each lookup asks for one key's ``seq``, ``qty`` and ``cents`` and is checked
against the generated answer. Latency is measured with one client and with
eight. Spark systems run one client and a tenth of the keys: a Spark SQL query
per key measures job scheduling more than the format, which the report says.
"""

from __future__ import annotations

import argparse
import statistics
import time
from concurrent.futures import ThreadPoolExecutor

from common import Log, drop_page_cache
from native import SYSTEMS, open_engine
from upsert import table_name
from upsert_data import spec

CLIENTS = 8


def measure(engine, relation: str, keys: list[int], expected: dict, clients: int) -> dict:
    def lookup(key: int) -> bool:
        rows = engine.query(f"SELECT seq, qty, cents FROM {relation} WHERE id = {key}")
        got = [int(v) for v in rows[0]] if len(rows) == 1 else None
        return got == expected[key]

    drop_page_cache()
    latencies, wrong = [], 0
    start_all = time.perf_counter()
    if clients == 1:
        for key in keys:
            start = time.perf_counter()
            wrong += not lookup(key)
            latencies.append(time.perf_counter() - start)
    else:
        # One client per thread. DuckDB and the Doris driver need their own
        # cursor or connection; the engines here are reopened per thread.
        def one(key: int) -> tuple[bool, float]:
            local = engine.thread_client()
            start = time.perf_counter()
            rows = local(f"SELECT seq, qty, cents FROM {relation} WHERE id = {key}")
            seconds = time.perf_counter() - start
            got = [int(v) for v in rows[0]] if len(rows) == 1 else None
            return got == expected[key], seconds

        with ThreadPoolExecutor(clients) as pool:
            for ok, seconds in pool.map(one, keys):
                wrong += not ok
                latencies.append(seconds)
    total = time.perf_counter() - start_all
    ordered = sorted(latencies)
    return {
        "clients": clients,
        "keys": len(keys),
        "wrong": wrong,
        "valid": wrong == 0,
        "p50_ms": round(statistics.median(latencies) * 1e3, 3),
        "p99_ms": round(ordered[int(len(ordered) * 0.99) - 1] * 1e3, 3),
        "qps": round(len(keys) / total, 1),
    }


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--system", choices=SYSTEMS, required=True)
    parser.add_argument("--variant", default="default")
    parser.add_argument("--dataset", required=True)
    parser.add_argument("--buckets", type=int, default=8)
    args = parser.parse_args()

    data = spec(args.dataset)
    expected = {row[0]: list(row[1:]) for row in data["lookup_rows"]}
    keys = list(expected)
    spark = args.system.endswith("-spark")
    if spark:
        keys = keys[: max(1, len(keys) // 10)]
    log = Log("lookup", args.system, variant=args.variant, dataset=args.dataset)
    engine = open_engine(args.system, args.variant, args.buckets, "bench")
    table = table_name(args.dataset, args.variant)
    relation = engine.relation(table)
    engine.use()
    log.write("lookup", **measure(engine, relation, keys, expected, 1))
    if not spark and hasattr(engine, "thread_client"):
        log.write("lookup", **measure(engine, relation, keys, expected, CLIENTS))
    engine.close()


if __name__ == "__main__":
    main()
