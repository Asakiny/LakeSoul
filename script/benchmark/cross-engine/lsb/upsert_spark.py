# SPDX-FileCopyrightText: 2026 LakeSoul Contributors
#
# SPDX-License-Identifier: Apache-2.0
"""Track A on Spark: one table format per process."""

from __future__ import annotations

import argparse

from common import Log
from spark_formats import FORMATS, session
from upsert_data import QUERIES, dataset, spec


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--format", choices=FORMATS, required=True)
    parser.add_argument("--variant", default="default")
    parser.add_argument("--dataset", required=True)
    parser.add_argument("--buckets", type=int, default=8)
    parser.add_argument("--query-every", type=int, default=1, help="rounds between queries")
    parser.add_argument("--warm", type=int, default=3)
    args = parser.parse_args()

    data = spec(args.dataset)
    log = Log(
        "upsert",
        f"{args.format}-spark",
        variant=args.variant,
        dataset=args.dataset,
        buckets=args.buckets,
    )
    cls = FORMATS[args.format]
    spark = session(cls, f"upsert-{args.format}")
    fmt = cls(spark, args.variant, args.buckets, "bench")
    fmt.setup()
    table = f"upsert_{args.dataset}_{args.variant}"
    fmt.drop(table)

    def source(seq: int):
        return spark.read.parquet(dataset(args.dataset).replace("s3://", "s3a://") + f"/r{seq}")

    # Start the JVM code paths on throwaway input, so round 0 is not charged
    # for Spark start-up.
    source(0).limit(1000).selectExpr("sum(qty)").collect()

    def queries(seq: int, state: str) -> None:
        rel = fmt.relation(table)
        for name, sql in QUERIES.items():
            log.query(
                name,
                lambda sql=sql: [list(r) for r in spark.sql(sql.format(t=rel)).collect()],
                expected=data["expected"][seq][name],
                warm=args.warm,
                round=seq,
                state=state,
            )

    with log.timed("load", round=0, rows=data["row_counts"][0]):
        fmt.load(table, source(0), ["id"])
    log.write("storage", round=0, state="loaded", **fmt.storage(table))
    queries(0, "loaded")
    for seq in range(1, data["rounds"] + 1):
        with log.timed("upsert", round=seq, rows=data["row_counts"][seq]):
            fmt.upsert(table, source(seq), ["id"])
        if seq % args.query_every == 0 or seq == data["rounds"]:
            queries(seq, "merged-on-read")
    before = fmt.storage(table)
    log.write("storage", round=seq, state="merged-on-read", **before)
    with log.timed("compact", round=seq):
        fmt.compact(table)
    after = fmt.storage(table)
    # An engine may accept the call and decide there is nothing to do; its
    # "compacted" timings would then describe the uncompacted table.
    log.write("storage", round=seq, state="compacted", changed=after != before, **after)
    queries(seq, "compacted")
    spark.stop()


if __name__ == "__main__":
    main()
