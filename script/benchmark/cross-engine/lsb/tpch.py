# SPDX-FileCopyrightText: 2026 LakeSoul Contributors
#
# SPDX-License-Identifier: Apache-2.0
"""Track B: the 22 TPC-H queries. Derived from TPC-H, not a TPC result.

``prepare`` generates the data with tpchgen-cli, uploads it, and computes the
reference answers with DuckDB. ``run`` loads one system and runs the queries.
Tables are append-only everywhere: this track measures scans, joins and
aggregation, and track A measures merging.
"""

from __future__ import annotations

import argparse
import json
import math
import re
import shutil
import subprocess
from datetime import date, datetime
from decimal import Decimal
from pathlib import Path
from typing import Any

from pyarrow import fs

import s3
from common import BUCKET, MEM_GB, ROOT, Log
from native import SYSTEMS, open_engine

TABLES = "region nation supplier customer part partsupp orders lineitem".split()
QUERY_DIR = Path(__file__).resolve().parent.parent / "tpch"


def source(sf: str, table: str) -> str:
    return f"s3://{BUCKET}/staging/tpch/sf{sf}/{table}"


def queries(sf: str) -> dict[str, str]:
    out = {}
    for path in sorted(QUERY_DIR.glob("q*.sql")):
        text = re.sub(r"^--.*\n", "", path.read_text(), flags=re.M)
        out[path.stem] = text.replace("{{SF}}", str(float(sf))).strip().rstrip(";")
    return out


def answers_file(sf: str) -> Path:
    return ROOT / "data" / f"tpch_sf{sf}_answers.json"


def plain(rows: list) -> list[list[Any]]:
    """JSON-safe rows: numbers as floats, dates as ISO text, CHAR unpadded."""

    def cell(value: Any) -> Any:
        if isinstance(value, bool) or value is None:
            return value
        if isinstance(value, (int, float, Decimal)):
            return float(value)
        if isinstance(value, (date, datetime)):
            return value.isoformat()[:10]
        return str(value).rstrip()

    return [[cell(v) for v in row] for row in rows]


def same(got: list, expected: list) -> bool:
    """Equal in order. Decimal averages may be rounded to two digits."""
    got = plain(got)
    if len(got) != len(expected):
        return False
    for left, right in zip(got, expected):
        if len(left) != len(right):
            return False
        for a, b in zip(left, right):
            if isinstance(a, float) and isinstance(b, float):
                if not math.isclose(a, b, rel_tol=1e-6, abs_tol=0.01):
                    return False
            elif a != b:
                return False
    return True


def prepare(sf: str) -> None:
    import duckdb

    local = ROOT / "data" / f"tpch_sf{sf}"
    shutil.rmtree(local, ignore_errors=True)
    parts = max(4, int(float(sf) * 2))
    for table in TABLES:
        count = 1 if table in ("region", "nation") else parts
        subprocess.run(
            [
                str(ROOT / "venv" / "bin" / "tpchgen-cli"),
                *("parquet", "-s", sf, f"--tables={table}", f"--parts={count}"),
                f"--output-dir={local}",
            ],
            check=True,
        )
        if (single := local / f"{table}.parquet").exists():
            (local / table).mkdir()
            single.rename(local / table / single.name)
        target = source(sf, table).removeprefix("s3://")
        s3.delete(target)
        fs.copy_files(
            str(local / table),
            target,
            source_filesystem=fs.LocalFileSystem(),
            destination_filesystem=s3.filesystem(),
        )
    con = duckdb.connect(config={"memory_limit": f"{MEM_GB}GB"})
    for table in TABLES:
        con.execute(f"CREATE VIEW {table} AS FROM read_parquet('{local}/{table}/*.parquet')")
    result = {name: plain(con.execute(sql).fetchall()) for name, sql in queries(sf).items()}
    answers_file(sf).write_text(json.dumps(result))
    shutil.rmtree(local)
    print(f"wrote {answers_file(sf)}")


def run(args: argparse.Namespace) -> None:
    log = Log("tpch", args.system, variant=args.variant, sf=args.sf)
    db = f"tpch_sf{args.sf}".replace(".", "_")
    engine = open_engine(args.system, args.variant, args.buckets, db)
    if not args.skip_load:
        engine.warm_up(source(args.sf, "nation"))
        files = total = 0
        for table in TABLES:
            engine.drop(table)
            with log.timed("load", table=table):
                engine.load(table, source(args.sf, table), [])
            used = engine.storage(table)
            files += used["files"]
            total += used["bytes"]
        log.write("storage", files=files, bytes=total)
    if args.system.endswith("-spark"):
        # The queries use the standard table names; formats expose their own.
        for table in TABLES:
            relation = engine.relation(table)
            if relation != table:
                engine.query(
                    f"CREATE OR REPLACE TEMPORARY VIEW {table} AS SELECT * FROM {relation}"
                )
    elif args.system == "lance-native":
        for table in TABLES:
            engine.relation(table)
    engine.use()
    expected = json.loads(answers_file(args.sf).read_text())
    for name, sql in queries(args.sf).items():
        if args.only and name not in args.only:
            continue
        log.query(
            name,
            lambda sql=sql: engine.query(sql),
            expected=expected[name],
            warm=args.warm,
            same=same,
        )
    engine.close()


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    generate = commands.add_parser("prepare")
    generate.add_argument("--sf", default="1")
    bench = commands.add_parser("run")
    bench.add_argument("--system", choices=SYSTEMS, required=True)
    bench.add_argument("--variant", default="default")
    bench.add_argument("--sf", default="1")
    bench.add_argument("--buckets", type=int, default=8, help="Doris distribution only")
    bench.add_argument("--warm", type=int, default=3)
    bench.add_argument("--skip-load", action="store_true")
    bench.add_argument("--only", nargs="*")
    args = parser.parse_args()
    prepare(args.sf) if args.command == "prepare" else run(args)


if __name__ == "__main__":
    main()
