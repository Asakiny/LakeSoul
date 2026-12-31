# SPDX-FileCopyrightText: 2026 LakeSoul Contributors
#
# SPDX-License-Identifier: Apache-2.0
"""Engines driven through their own SQL or SDK instead of Spark.

Imports are local to each adapter: the LakeSoul SDK and pylance need different
pyarrow versions, so they live in different virtual environments.
"""

from __future__ import annotations

import os
import subprocess
import time
from typing import Any

import s3
from common import BUCKET, CPUS, MEM_GB, ROOT


def host_port() -> str:
    return os.environ["AWS_ENDPOINT"].split("://", 1)[1]


class Engine:
    name = ""
    variants: tuple[str, ...] = ("default",)
    #: Engines without a user-triggered compaction skip that step.
    can_compact = True

    def __init__(self, variant: str, buckets: int, db: str) -> None:
        self.variant = variant
        self.buckets = buckets
        self.db = db

    def load(self, table: str, source: str, keys: list[str]) -> None:
        """Create ``table`` from the Parquet files under the ``source`` prefix.

        Without ``keys`` the table is append-only: no merge path is involved.
        """
        raise NotImplementedError

    def upsert(self, table: str, source: str, keys: list[str]) -> None:
        raise NotImplementedError

    def query(self, sql: str) -> list[tuple[Any, ...]]:
        raise NotImplementedError

    def use(self) -> None:
        """Resolve unqualified table names against ``db``."""

    def warm_up(self, source: str) -> None:
        """Exclude start-up cost that a long-running service would not pay."""

    def close(self) -> None:
        """Release the engine; servers keep running."""

    def drop(self, table: str) -> None:
        raise NotImplementedError

    def compact(self, table: str) -> None:
        raise NotImplementedError

    def relation(self, table: str) -> str:
        return f"{self.db}.{table}"

    def storage(self, table: str) -> dict[str, int]:
        raise NotImplementedError


class LakeSoul(Engine):
    """Writes with the Python SDK's native writer, reads through pg_endpoint."""

    name = "lakesoul"
    variants = ("default", "parquet")
    can_compact = False

    def __init__(self, variant: str, buckets: int, db: str) -> None:
        super().__init__(variant, buckets, db)
        from lakesoul import LakeSoulCatalog

        self.format = "vortex-compact" if variant == "default" else variant
        self.options = {
            "fs.s3a.endpoint": os.environ["AWS_ENDPOINT"],
            "fs.s3a.access.key": os.environ["AWS_ACCESS_KEY_ID"],
            "fs.s3a.secret.key": os.environ["AWS_SECRET_ACCESS_KEY"],
            "fs.s3a.path.style.access": "true",
            "fs.s3a.endpoint.region": os.environ["AWS_REGION"],
        }
        # A PostgreSQL database of the endpoint is a LakeSoul namespace.
        with self.connect("default") as admin:
            known = admin.execute("SELECT datname FROM pg_database").fetchall()
            if (db,) not in known:
                admin.execute(f"CREATE DATABASE {db}")
        self.catalog = LakeSoulCatalog.from_env(
            namespace=db, object_store_options=self.options
        )
        self.con = self.connect(db)

    @staticmethod
    def connect(database: str):
        import psycopg

        return psycopg.connect(
            host="127.0.0.1",
            port=int(os.environ["LAKESOUL_PORT"]),
            user=os.environ["LAKESOUL_PG_USERNAME"],
            password="unused",
            dbname=database,
            autocommit=True,
        )

    def relation(self, table: str) -> str:
        return table

    def prefix(self, table: str) -> str:
        return f"{BUCKET}/lakesoul/native/{self.db}/{table}"

    def _reader(self, source: str):
        import pyarrow.dataset as ds

        path = source.removeprefix("s3://")
        data = ds.dataset(path, filesystem=s3.filesystem(), format="parquet")
        return data.scanner(batch_size=65536).to_reader()

    def load(self, table: str, source: str, keys: list[str], **create: Any) -> None:
        reader = self._reader(source)
        handle = self.catalog.create_table(
            table,
            path=f"s3://{self.prefix(table)}",
            schema=reader.schema,
            primary_keys=keys,
            hash_bucket_num=self.buckets if keys else None,
            **create,
        )
        handle.write_arrow(reader, format=self.format, thread_num=CPUS)

    def upsert(self, table: str, source: str, keys: list[str]) -> None:
        handle = self.catalog.table(table)
        handle.write_arrow(self._reader(source), format=self.format, thread_num=CPUS)

    def query(self, sql: str) -> list[tuple[Any, ...]]:
        return self.con.execute(sql).fetchall()

    def drop(self, table: str) -> None:
        self.con.execute(f"DROP TABLE IF EXISTS {table}")
        s3.delete(self.prefix(table))

    def thread_client(self):
        con = self.connect(self.db)
        return lambda sql: con.execute(sql).fetchall()

    def storage(self, table: str) -> dict[str, int]:
        return s3.usage(self.prefix(table))


class DuckLake(Engine):
    """DuckDB with a PostgreSQL DuckLake catalog and Parquet on the object store."""

    name = "ducklake"

    def __init__(self, variant: str, buckets: int, db: str) -> None:
        super().__init__(variant, buckets, db)
        import duckdb

        self.con = duckdb.connect(
            config={"threads": CPUS, "memory_limit": f"{MEM_GB}GB"},
        )
        for ext in ("ducklake", "postgres", "httpfs"):
            self.con.execute(f"INSTALL {ext}; LOAD {ext}")
        self.con.execute(
            "CREATE SECRET (TYPE s3, KEY_ID ?, SECRET ?, ENDPOINT ?, URL_STYLE 'path', "
            "USE_SSL false, REGION ?)",
            [
                os.environ["AWS_ACCESS_KEY_ID"],
                os.environ["AWS_SECRET_ACCESS_KEY"],
                host_port(),
                os.environ["AWS_REGION"],
            ],
        )
        self.con.execute(
            "ATTACH 'ducklake:postgres:host=127.0.0.1 dbname=lsbench_ducklake "
            f"user={os.environ['LAKESOUL_PG_USERNAME']} "
            f"password={os.environ['LAKESOUL_PG_PASSWORD']}' AS lake "
            f"(DATA_PATH 's3://{BUCKET}/ducklake/')"
        )
        self.con.execute(f"CREATE SCHEMA IF NOT EXISTS lake.{db}")

    def relation(self, table: str) -> str:
        return f"lake.{self.db}.{table}"

    def use(self) -> None:
        self.con.execute(f"USE lake.{self.db}")

    def load(self, table: str, source: str, keys: list[str]) -> None:
        self.con.execute(
            f"CREATE TABLE {self.relation(table)} AS "
            f"SELECT * FROM read_parquet('{source}/*.parquet')"
        )

    def upsert(self, table: str, source: str, keys: list[str]) -> None:
        on = " AND ".join(f"t.{k} = s.{k}" for k in keys)
        self.con.execute(
            f"MERGE INTO {self.relation(table)} t "
            f"USING (SELECT * FROM read_parquet('{source}/*.parquet')) s ON {on} "
            "WHEN MATCHED THEN UPDATE WHEN NOT MATCHED THEN INSERT"
        )

    def query(self, sql: str) -> list[tuple[Any, ...]]:
        return self.con.execute(sql).fetchall()

    def drop(self, table: str) -> None:
        self.con.execute(f"DROP TABLE IF EXISTS {self.relation(table)}")
        s3.delete(f"{BUCKET}/ducklake/{self.db}/{table}")

    def thread_client(self):
        cur = self.con.cursor()
        return lambda sql: cur.execute(sql).fetchall()

    def compact(self, table: str) -> None:
        self.con.execute(
            f"CALL ducklake_rewrite_data_files('lake', '{table}', schema => '{self.db}', "
            "delete_threshold => 0)"
        )
        self.con.execute(
            f"CALL ducklake_merge_adjacent_files('lake', '{table}', schema => '{self.db}')"
        )

    def storage(self, table: str) -> dict[str, int]:
        return s3.usage(f"{BUCKET}/ducklake/{self.db}/{table}")


class Doris(Engine):
    """Doris internal Unique Key table on local disk, loaded with the S3 TVF."""

    name = "doris"
    variants = ("default", "mor")

    def __init__(self, variant: str, buckets: int, db: str) -> None:
        super().__init__(variant, buckets, db)
        import pymysql

        self.con = pymysql.connect(
            host="127.0.0.1", port=9030, user="root", autocommit=True
        )
        self._run(f"CREATE DATABASE IF NOT EXISTS {db}")
        # Result caches would time a lookup instead of the query.
        for name in ("enable_sql_cache", "enable_query_cache"):
            self._run(f"SET {name} = false")
        self._run("SET query_timeout = 3600")
        self._run("SET insert_timeout = 3600")

    def _run(self, sql: str) -> list[tuple[Any, ...]]:
        with self.con.cursor() as cur:
            cur.execute(sql)
            return list(cur.fetchall())

    def tvf(self, source: str) -> str:
        return (
            f"S3('uri' = '{source}/*.parquet', 'format' = 'parquet', "
            f"'s3.endpoint' = '{os.environ['AWS_ENDPOINT']}', "
            f"'s3.region' = '{os.environ['AWS_REGION']}', "
            f"'s3.access_key' = '{os.environ['AWS_ACCESS_KEY_ID']}', "
            f"'s3.secret_key' = '{os.environ['AWS_SECRET_ACCESS_KEY']}', "
            "'use_path_style' = 'true')"
        )

    def load(self, table: str, source: str, keys: list[str]) -> None:
        described = self._run(f"DESC FUNCTION {self.tvf(source)}")
        columns = {row[0]: row[1] for row in described}
        # Key columns must come first and cannot be strings of unknown length.
        ordered = keys + [c for c in columns if c not in keys]
        body = ", ".join(
            f"`{c}` {columns[c]}{' NOT NULL' if c in keys else ''}" for c in ordered
        )
        first = ordered[0]
        model, props = f"DUPLICATE KEY({first})", {"replication_num": "1"}
        if keys:
            model = f"UNIQUE KEY({', '.join(keys)})"
            mow = "false" if self.variant == "mor" else "true"
            props["enable_unique_key_merge_on_write"] = mow
        properties = ", ".join(f"'{k}' = '{v}'" for k, v in props.items())
        self._run(
            f"CREATE TABLE {self.relation(table)} ({body}) {model} "
            f"DISTRIBUTED BY HASH({first}) BUCKETS {self.buckets} "
            f"PROPERTIES ({properties})"
        )
        self.upsert(table, source, keys)

    def upsert(self, table: str, source: str, keys: list[str]) -> None:
        columns = [r[0] for r in self._run(f"DESC {self.relation(table)}")]
        names = ", ".join(f"`{c}`" for c in columns)
        self._run(
            f"INSERT INTO {self.relation(table)} ({names}) "
            f"SELECT {names} FROM {self.tvf(source)}"
        )

    def query(self, sql: str) -> list[tuple[Any, ...]]:
        return self._run(sql)

    def use(self) -> None:
        self._run(f"USE {self.db}")

    def thread_client(self):
        import pymysql

        con = pymysql.connect(host="127.0.0.1", port=9030, user="root", autocommit=True)
        with con.cursor() as cur:
            cur.execute(f"USE {self.db}")
            for name in ("enable_sql_cache", "enable_query_cache"):
                cur.execute(f"SET {name} = false")

        def run(sql: str) -> list[tuple[Any, ...]]:
            with con.cursor() as cur:
                cur.execute(sql)
                return list(cur.fetchall())

        return run

    def drop(self, table: str) -> None:
        self._run(f"DROP TABLE IF EXISTS {self.relation(table)} FORCE")

    def _tablets(self, table: str) -> list[int]:
        return [int(r[0]) for r in self._run(f"SHOW TABLETS FROM {self.relation(table)}")]

    def compact(self, table: str) -> None:
        import json
        import urllib.request

        base = "http://127.0.0.1:8040/api/compaction"
        for tablet in self._tablets(table):
            url = f"{base}/run?tablet_id={tablet}&compact_type=full"
            urllib.request.urlopen(urllib.request.Request(url, method="POST"))
        for tablet in self._tablets(table):
            while True:
                url = f"{base}/run_status?tablet_id={tablet}"
                if not json.load(urllib.request.urlopen(url)).get("run_status"):
                    break
                time.sleep(0.5)

    def storage(self, table: str) -> dict[str, int]:
        root = ROOT / "doris" / "be" / "storage" / "data"
        files = total = 0
        for tablet in self._tablets(table):
            out = subprocess.run(
                ["find", str(root), "-path", f"*/{tablet}/*", "-type", "f", "-printf", "%s\n"],
                capture_output=True,
                text=True,
                check=True,
            ).stdout.split()
            files += len(out)
            total += sum(map(int, out))
        return {"files": files, "bytes": total}


class Lance(Engine):
    """Lance dataset updated with merge_insert and queried by DuckDB."""

    name = "lance"

    def __init__(self, variant: str, buckets: int, db: str) -> None:
        super().__init__(variant, buckets, db)
        import duckdb

        self.con = duckdb.connect(
            config={"threads": CPUS, "memory_limit": f"{MEM_GB}GB"}
        )
        self.options = {
            "aws_access_key_id": os.environ["AWS_ACCESS_KEY_ID"],
            "aws_secret_access_key": os.environ["AWS_SECRET_ACCESS_KEY"],
            "aws_endpoint": os.environ["AWS_ENDPOINT"],
            "aws_region": os.environ["AWS_REGION"],
            "allow_http": "true",
            "aws_virtual_hosted_style_request": "false",
        }
        self.tables: list[str] = []

    def uri(self, table: str) -> str:
        return f"s3://{BUCKET}/lance/{self.db}/{table}.lance"

    def dataset(self, table: str):
        import lance

        return lance.dataset(self.uri(table), storage_options=self.options)

    def _reader(self, source: str):
        import pyarrow.dataset as ds

        path = source.removeprefix("s3://")
        data = ds.dataset(path, filesystem=s3.filesystem(), format="parquet")
        return data.scanner(batch_size=65536).to_reader()

    def load(self, table: str, source: str, keys: list[str]) -> None:
        import lance

        data = lance.write_dataset(
            self._reader(source), self.uri(table), storage_options=self.options
        )
        for key in keys:
            # merge_insert joins on this index; without it every commit scans.
            data.create_scalar_index(key, "BTREE")

    def upsert(self, table: str, source: str, keys: list[str]) -> None:
        data = self.dataset(table)
        (
            data.merge_insert(keys)
            .when_matched_update_all()
            .when_not_matched_insert_all()
            .execute(self._reader(source))
        )
        self.dataset(table).optimize.optimize_indices()

    def relation(self, table: str) -> str:
        if table not in self.tables:
            self.tables.append(table)
        self.con.register(table, self.dataset(table))
        return table

    def query(self, sql: str) -> list[tuple[Any, ...]]:
        return self.con.execute(sql).fetchall()

    def drop(self, table: str) -> None:
        s3.delete(f"{BUCKET}/lance/{self.db}/{table}.lance")

    def thread_client(self):
        import duckdb

        con = duckdb.connect(config={"threads": 1})
        registered: dict[str, int] = {}

        def run(sql: str) -> list[tuple[Any, ...]]:
            # Re-register when a commit moved the dataset to a new version.
            for table in self.tables:
                data = self.dataset(table)
                if registered.get(table) != data.version:
                    con.register(table, data)
                    registered[table] = data.version
            return con.execute(sql).fetchall()

        return run

    def compact(self, table: str) -> None:
        self.dataset(table).optimize.compact_files()
        self.dataset(table).optimize.optimize_indices()

    def storage(self, table: str) -> dict[str, int]:
        return s3.usage(f"{BUCKET}/lance/{self.db}/{table}.lance")


ENGINES: dict[str, type[Engine]] = {
    e.name: e for e in (LakeSoul, DuckLake, Doris, Lance)
}

SPARK_FORMATS = ("lakesoul", "paimon", "iceberg", "hudi", "delta")
SYSTEMS = [f"{e}-native" for e in ENGINES] + [f"{f}-spark" for f in SPARK_FORMATS]


def open_engine(system: str, variant: str, buckets: int, db: str) -> Engine:
    """``<name>-native`` uses the engine itself, ``<format>-spark`` uses Spark."""
    name, path = system.rsplit("-", 1)
    if path == "spark":
        from spark_formats import SparkEngine

        return SparkEngine(name, variant, buckets, db)
    if variant not in ENGINES[name].variants:
        raise SystemExit(f"{name} variants: {', '.join(ENGINES[name].variants)}")
    return ENGINES[name](variant, buckets, db)
