# SPDX-FileCopyrightText: 2026 LakeSoul Contributors
#
# SPDX-License-Identifier: Apache-2.0
"""Primary-key update workload, shaped after Lake Loader.

Round 0 is a bulk load. Every later round is one Parquet change set holding
updates of existing keys and inserts of new ones, at most one row per key. Keys
are scattered (Lake Loader's ``Random`` key type), so no engine benefits from
key order. The expected answers after each round come from DuckDB replaying the
rounds, and are what the engines are checked against.
"""

from __future__ import annotations

import argparse
import json
import os
from typing import TYPE_CHECKING

from common import BUCKET, ROOT

if TYPE_CHECKING:
    import duckdb

# (name, SQL). `{t}` is the table. Integer results only, so every engine must
# match exactly.
QUERIES = {
    "full_agg": "SELECT count(*), sum(qty), sum(seq), sum(cents) FROM {t}",
    "key_checksum": "SELECT count(*), sum(qty * (id % 97)), sum(seq * (id % 89)) FROM {t}",
    "filter_group": (
        "SELECT grp, count(*), sum(cents) FROM {t} "
        "WHERE qty < 100 GROUP BY grp ORDER BY grp"
    ),
}
COLUMNS = ["id", "seq", "grp", "qty", "cents", "score", "name", "city", "note"]
MULTIPLIER = 2654435761  # odd, so i -> i * M mod 2^40 is a bijection
MASK = (1 << 40) - 1


def dataset(name: str) -> str:
    return f"s3://{BUCKET}/staging/upsert/{name}"


def spec(name: str) -> dict:
    return json.loads((ROOT / "data" / f"upsert_{name}.json").read_text())


def connect() -> duckdb.DuckDBPyConnection:
    # Imported here: the LakeSoul environment reads the specs without DuckDB.
    import duckdb

    con = duckdb.connect()
    con.execute("INSTALL httpfs; LOAD httpfs")
    con.execute(
        "CREATE SECRET (TYPE s3, KEY_ID ?, SECRET ?, ENDPOINT ?, URL_STYLE 'path', "
        "USE_SSL false, REGION ?)",
        [
            os.environ["AWS_ACCESS_KEY_ID"],
            os.environ["AWS_SECRET_ACCESS_KEY"],
            os.environ["AWS_ENDPOINT"].split("://", 1)[1],
            os.environ["AWS_REGION"],
        ],
    )
    return con


def rows(source: str, seq: int) -> str:
    """Full rows for the row numbers `i` of ``source``; values depend on (i, seq)."""
    h = f"hash(i, {seq}, 7)"
    return f"""
        SELECT ((i * {MULTIPLIER}) & {MASK})::BIGINT AS id,
               {seq}::BIGINT AS seq,
               ({h} % 64)::INTEGER AS grp,
               (hash(i, {seq}, 1) % 1000)::INTEGER AS qty,
               (hash(i, {seq}, 2) % 1000000)::BIGINT AS cents,
               (hash(i, {seq}, 3) % 1000000)::DOUBLE / 1e6 AS score,
               'user_' || (hash(i, {seq}, 4) % 1000000) AS name,
               'city_' || (hash(i, {seq}, 5) % 500) AS city,
               md5(i::VARCHAR || '-{seq}') || md5('{seq}-' || i::VARCHAR) AS note
        FROM ({source})"""


def updated(count: int, existing: int, pattern: str, seq: int) -> str:
    """``count`` distinct existing row numbers, uniform or skewed to recent rows."""
    if pattern == "uniform":
        pick = f"(hash(range, {seq}, 11) % {existing})::BIGINT"
    else:
        # Density concentrates near the newest keys: u^4 puts half of the
        # updates on the latest 6% of the table.
        pick = (
            f"({existing} - 1 - floor(pow((hash(range, {seq}, 11) % 1000000007) "
            f"/ 1000000007.0, 4) * {existing}))::BIGINT"
        )
    return f"SELECT DISTINCT {pick} AS i FROM range({count})"


def generate(args: argparse.Namespace) -> None:
    con = connect()
    root = dataset(args.name)
    con.execute("SET preserve_insertion_order = false")
    con.execute(f"CREATE TABLE ref AS {rows(f'SELECT range AS i FROM range({args.base})', 0)}")
    con.execute(f"COPY ref TO '{root}/r0' (FORMAT parquet, PER_THREAD_OUTPUT, OVERWRITE)")

    existing, expected = args.base, [answers(con)]
    sizes = [args.base]
    for seq in range(1, args.rounds + 1):
        updates = int(args.rows * args.update_ratio)
        inserts = args.rows - updates
        source = (
            f"{updated(updates, existing, args.pattern, seq)} UNION ALL "
            f"SELECT range AS i FROM range({existing}, {existing + inserts})"
        )
        con.execute(f"CREATE OR REPLACE TABLE delta AS {rows(source, seq)}")
        con.execute(f"COPY delta TO '{root}/r{seq}' (FORMAT parquet, PER_THREAD_OUTPUT, OVERWRITE)")
        con.execute("DELETE FROM ref USING delta WHERE ref.id = delta.id")
        con.execute("INSERT INTO ref SELECT * FROM delta")
        existing += inserts
        sizes.append(con.sql("SELECT count(*) FROM delta").fetchall()[0][0])
        expected.append(answers(con))
        print(f"round {seq}: {sizes[-1]} rows", flush=True)

    # Keys for point lookups: live keys and keys that were never written.
    hits = con.sql(f"SELECT id FROM ref ORDER BY hash(id, 5) LIMIT {args.lookups}").fetchall()
    points = con.sql(
        f"SELECT id, seq, qty, cents FROM ref ORDER BY hash(id, 5) LIMIT {args.lookups}"
    ).fetchall()
    out = ROOT / "data" / f"upsert_{args.name}.json"
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(
        json.dumps(
            {
                **{k: v for k, v in vars(args).items()},
                "row_counts": sizes,
                "expected": expected,
                "lookup_ids": [h[0] for h in hits],
                "lookup_rows": points,
            }
        )
    )
    print(f"wrote {out}")


def answers(con: duckdb.DuckDBPyConnection) -> dict[str, list]:
    return {
        name: [[int(v) for v in row] for row in con.sql(sql.format(t="ref")).fetchall()]
        for name, sql in QUERIES.items()
    }


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--name", required=True)
    parser.add_argument("--base", type=int, required=True, help="rows in round 0")
    parser.add_argument("--rounds", type=int, default=10)
    parser.add_argument("--rows", type=int, required=True, help="rows per change set")
    parser.add_argument("--update-ratio", type=float, default=0.8)
    parser.add_argument("--pattern", choices=["uniform", "recent"], default="uniform")
    parser.add_argument("--lookups", type=int, default=1000)
    generate(parser.parse_args())
