# SPDX-FileCopyrightText: 2026 LakeSoul Contributors
#
# SPDX-License-Identifier: Apache-2.0
"""Track A through each engine's own write and query path."""

from __future__ import annotations

import argparse

from common import Log
from native import ENGINES
from upsert_data import QUERIES, dataset, spec


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--engine", choices=ENGINES, required=True)
    parser.add_argument("--variant", default="default")
    parser.add_argument("--dataset", required=True)
    parser.add_argument("--buckets", type=int, default=8)
    parser.add_argument("--query-every", type=int, default=1)
    parser.add_argument("--warm", type=int, default=3)
    args = parser.parse_args()

    data = spec(args.dataset)
    cls = ENGINES[args.engine]
    if args.variant not in cls.variants:
        parser.error(f"{args.engine} variants: {', '.join(cls.variants)}")
    log = Log(
        "upsert",
        f"{args.engine}-native",
        variant=args.variant,
        dataset=args.dataset,
        buckets=args.buckets,
    )
    engine = cls(args.variant, args.buckets, "bench")
    table = f"upsert_{args.dataset}_{args.variant}"
    engine.drop(table)
    root = dataset(args.dataset)

    def queries(seq: int, state: str) -> None:
        for name, sql in QUERIES.items():
            log.query(
                name,
                lambda sql=sql: engine.query(sql.format(t=engine.relation(table))),
                expected=data["expected"][seq][name],
                warm=args.warm,
                round=seq,
                state=state,
            )

    with log.timed("load", round=0, rows=data["row_counts"][0]):
        engine.load(table, f"{root}/r0", ["id"])
    log.write("storage", round=0, state="loaded", **engine.storage(table))
    queries(0, "loaded")
    for seq in range(1, data["rounds"] + 1):
        with log.timed("upsert", round=seq, rows=data["row_counts"][seq]):
            engine.upsert(table, f"{root}/r{seq}", ["id"])
        if seq % args.query_every == 0 or seq == data["rounds"]:
            queries(seq, "merged-on-read")
    before = engine.storage(table)
    log.write("storage", round=seq, state="merged-on-read", **before)
    if not engine.can_compact:
        log.write("compact", round=seq, skipped="no user-triggered compaction on this path")
        return
    with log.timed("compact", round=seq):
        engine.compact(table)
    after = engine.storage(table)
    # An engine may accept the call and decide there is nothing to do; its
    # "compacted" timings would then describe the uncompacted table.
    log.write("storage", round=seq, state="compacted", changed=after != before, **after)
    queries(seq, "compacted")


if __name__ == "__main__":
    main()
