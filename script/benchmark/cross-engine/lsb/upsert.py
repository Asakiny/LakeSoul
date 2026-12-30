# SPDX-FileCopyrightText: 2026 LakeSoul Contributors
#
# SPDX-License-Identifier: Apache-2.0
"""Track A: bulk load, rounds of upserts, then compaction, for one system.

The final table is kept: track E looks keys up in it.
"""

from __future__ import annotations

import argparse

from common import Log
from native import SYSTEMS, open_engine
from upsert_data import QUERIES, dataset, spec


def table_name(data: str, variant: str) -> str:
    return f"upsert_{data}_{variant}"


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--system", choices=SYSTEMS, required=True)
    parser.add_argument("--variant", default="default")
    parser.add_argument("--dataset", required=True)
    parser.add_argument("--buckets", type=int, default=8)
    parser.add_argument("--query-every", type=int, default=1, help="rounds between queries")
    parser.add_argument("--warm", type=int, default=3)
    args = parser.parse_args()

    data = spec(args.dataset)
    root = dataset(args.dataset)
    log = Log(
        "upsert",
        args.system,
        variant=args.variant,
        dataset=args.dataset,
        buckets=args.buckets,
    )
    engine = open_engine(args.system, args.variant, args.buckets, "bench")
    table = table_name(args.dataset, args.variant)
    engine.drop(table)
    engine.warm_up(f"{root}/r0")

    def queries(seq: int, state: str) -> None:
        relation = engine.relation(table)
        for name, sql in QUERIES.items():
            log.query(
                name,
                lambda sql=sql: engine.query(sql.format(t=relation)),
                expected=data["expected"][seq][name],
                warm=args.warm,
                round=seq,
                state=state,
            )

    with log.timed("load", round=0, rows=data["row_counts"][0]):
        engine.load(table, f"{root}/r0", ["id"])
    log.write("storage", round=0, state="loaded", **engine.storage(table))
    queries(0, "loaded")
    seq = 0
    for seq in range(1, data["rounds"] + 1):
        with log.timed("upsert", round=seq, rows=data["row_counts"][seq]):
            engine.upsert(table, f"{root}/r{seq}", ["id"])
        if seq % args.query_every == 0 or seq == data["rounds"]:
            queries(seq, "updated")
    before = engine.storage(table)
    log.write("storage", round=seq, state="updated", **before)
    if not engine.can_compact:
        log.write("compact", round=seq, skipped="no user-triggered compaction on this path")
        engine.close()
        return
    with log.timed("compact", round=seq):
        engine.compact(table)
    after = engine.storage(table)
    # An engine may accept the call and decide there is nothing to do; its
    # "compacted" timings would then describe the uncompacted table.
    log.write("storage", round=seq, state="compacted", changed=after != before, **after)
    queries(seq, "compacted")
    engine.close()


if __name__ == "__main__":
    main()
