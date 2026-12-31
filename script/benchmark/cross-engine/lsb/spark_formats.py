# SPDX-FileCopyrightText: 2026 LakeSoul Contributors
#
# SPDX-License-Identifier: Apache-2.0
"""Table-format adapters that run inside the same Spark session settings.

Every adapter writes to the same object store with its documented merge-on-read
upsert path. Bucketed formats (LakeSoul, Paimon, Hudi) get the same bucket
count. Anything not set here is the format's own default.
"""

from __future__ import annotations

import os
from urllib.parse import urlsplit

from pyspark.sql import DataFrame, SparkSession

import s3
from common import BUCKET, CPUS, MEM_GB, ROOT
from native import Engine

JARS = ROOT / "jars"
S3A_JARS = ["hadoop-aws.jar", "aws-sdk-v1.jar"]
ENDPOINT = os.environ["AWS_ENDPOINT"]
ACCESS = os.environ["AWS_ACCESS_KEY_ID"]
SECRET = os.environ["AWS_SECRET_ACCESS_KEY"]


def session(fmt: type[Format], app: str) -> SparkSession:
    jars = ",".join(str(JARS / j) for j in S3A_JARS + fmt.jars)
    conf = {
        "spark.jars": jars,
        "spark.driver.memory": f"{MEM_GB}g",
        "spark.sql.shuffle.partitions": str(CPUS * 2),
        "spark.sql.session.timeZone": "UTC",
        "spark.ui.enabled": "false",
        "spark.local.dir": str(ROOT / "data" / "spark-local"),
        "spark.sql.warehouse.dir": str(ROOT / "data" / "spark-warehouse"),
        "spark.hadoop.fs.s3a.endpoint": ENDPOINT,
        "spark.hadoop.fs.s3a.access.key": ACCESS,
        "spark.hadoop.fs.s3a.secret.key": SECRET,
        "spark.hadoop.fs.s3a.path.style.access": "true",
        "spark.hadoop.fs.s3a.connection.ssl.enabled": "false",
        "spark.hadoop.fs.s3.impl": "org.apache.hadoop.fs.s3a.S3AFileSystem",
        "spark.hadoop.fs.s3a.connection.maximum": "64",
        **fmt.conf(),
    }
    builder = SparkSession.builder.master(f"local[{CPUS}]").appName(app)
    for key, value in conf.items():
        builder = builder.config(key, value)
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    return spark


class Format:
    name = ""
    jars: list[str] = []
    #: variant name -> table properties; the first one is the default.
    variants: dict[str, dict[str, str]] = {"default": {}}

    def __init__(self, spark: SparkSession, variant: str, buckets: int, db: str) -> None:
        self.spark = spark
        self.variant = variant
        self.props = self.variants[variant]
        self.buckets = buckets
        self.db = db

    @staticmethod
    def conf() -> dict[str, str]:
        return {}

    def prefix(self, table: str) -> str:
        return f"{BUCKET}/{self.name}/{self.db}/{table}"

    def path(self, table: str) -> str:
        return f"s3a://{self.prefix(table)}"

    def setup(self) -> None:
        """Create the database when the format has one."""

    def drop(self, table: str) -> None:
        s3.delete(self.prefix(table))

    def load(self, table: str, df: DataFrame, keys: list[str]) -> None:
        raise NotImplementedError

    def upsert(self, table: str, df: DataFrame, keys: list[str]) -> None:
        raise NotImplementedError

    def compact(self, table: str) -> None:
        raise NotImplementedError

    def relation(self, table: str) -> str:
        """SQL name of the latest snapshot; called again after every commit."""
        raise NotImplementedError

    def storage(self, table: str) -> dict[str, int]:
        return s3.usage(self.prefix(table))


def merge_sql(target: str, keys: list[str]) -> str:
    on = " AND ".join(f"t.{k} = s.{k}" for k in keys)
    return (
        f"MERGE INTO {target} t USING changes s ON {on} "
        "WHEN MATCHED THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *"
    )


def ddl_columns(df: DataFrame, keys: list[str]) -> str:
    return ", ".join(
        f"{f.name} {f.dataType.simpleString()}{' NOT NULL' if f.name in keys else ''}"
        for f in df.schema.fields
    )


class LakeSoul(Format):
    name = "lakesoul"
    jars = ["lakesoul-spark.jar"]
    variants = {"default": {}, "parquet": {"physical_format": "parquet"}}

    @staticmethod
    def conf() -> dict[str, str]:
        return {
            "spark.sql.extensions": "com.dmetasoul.lakesoul.sql.LakeSoulSparkSessionExtension",
            "spark.sql.catalog.lakesoul": "org.apache.spark.sql.lakesoul.catalog.LakeSoulCatalog",
            "spark.sql.defaultCatalog": "lakesoul",
        }

    def setup(self) -> None:
        if fmt := self.props.get("physical_format"):
            self.spark.conf.set("spark.dmetasoul.lakesoul.native.io.physical_format", fmt)

    def _table(self, table: str):
        api = self.spark._jvm.com.dmetasoul.lakesoul.tables.LakeSoulTable
        return api.forPath(self.spark._jsparkSession, self.path(table))

    def drop(self, table: str) -> None:
        try:
            self._table(table).dropTable()
        except Exception as error:  # noqa: BLE001 - py4j wraps the Scala exception
            if "doesn't exist" not in str(error) and "not exist" not in str(error):
                raise
        super().drop(table)

    def load(self, table: str, df: DataFrame, keys: list[str]) -> None:
        writer = df.write.format("lakesoul").mode("overwrite")
        if keys:
            writer = writer.option("hashPartitions", ",".join(keys)).option(
                "hashBucketNum", str(self.buckets)
            )
        writer.save(self.path(table))

    def upsert(self, table: str, df: DataFrame, keys: list[str]) -> None:
        self._table(table).upsert(df._jdf, "")

    def compact(self, table: str) -> None:
        none = self.spark._jvm.scala.Option.empty()
        self._table(table).newCompaction("", "", "", none, none, none)

    def relation(self, table: str) -> str:
        view = f"{table}_view"
        self._table(table).toDF().createOrReplaceTempView(view)
        return view


class Paimon(Format):
    name = "paimon"
    jars = ["paimon-spark.jar", "paimon-s3.jar"]
    variants = {
        "default": {},
        "dv": {"deletion-vectors.enabled": "true"},
        "parquet": {"file.format": "parquet"},
    }

    @staticmethod
    def conf() -> dict[str, str]:
        catalog = "spark.sql.catalog.paimon"
        return {
            "spark.sql.extensions": "org.apache.paimon.spark.extensions.PaimonSparkSessionExtensions",
            catalog: "org.apache.paimon.spark.SparkCatalog",
            f"{catalog}.warehouse": f"s3://{BUCKET}/paimon",
            f"{catalog}.s3.endpoint": ENDPOINT,
            f"{catalog}.s3.access-key": ACCESS,
            f"{catalog}.s3.secret-key": SECRET,
            f"{catalog}.s3.path.style.access": "true",
        }

    def prefix(self, table: str) -> str:
        return f"{BUCKET}/paimon/{self.db}.db/{table}"

    def setup(self) -> None:
        self.spark.sql(f"CREATE DATABASE IF NOT EXISTS paimon.{self.db}")

    def drop(self, table: str) -> None:
        self.spark.sql(f"DROP TABLE IF EXISTS paimon.{self.db}.{table}")

    def load(self, table: str, df: DataFrame, keys: list[str]) -> None:
        props = dict(self.props)
        if keys:
            props |= {"primary-key": ",".join(keys), "bucket": str(self.buckets)}
        options = ", ".join(f"'{k}' = '{v}'" for k, v in props.items())
        self.spark.sql(
            f"CREATE TABLE paimon.{self.db}.{table} ({ddl_columns(df, keys)}) "
            + (f"TBLPROPERTIES ({options})" if options else "")
        )
        self.upsert(table, df, keys)

    def upsert(self, table: str, df: DataFrame, keys: list[str]) -> None:
        df.createOrReplaceTempView("changes")
        self.spark.sql(f"INSERT INTO paimon.{self.db}.{table} SELECT * FROM changes")

    def compact(self, table: str) -> None:
        self.spark.sql(f"CALL paimon.sys.compact(table => '{self.db}.{table}')").collect()

    def relation(self, table: str) -> str:
        return f"paimon.{self.db}.{table}"


class Iceberg(Format):
    name = "iceberg"
    jars = ["iceberg-spark.jar", "iceberg-aws.jar", "postgresql.jar"]
    variants = {"default": {"format-version": "3"}, "v2": {"format-version": "2"}}

    @staticmethod
    def conf() -> dict[str, str]:
        catalog = "spark.sql.catalog.iceberg"
        pg = urlsplit(os.environ["LAKESOUL_PG_URL"].removeprefix("jdbc:"))
        return {
            "spark.sql.extensions": (
                "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions"
            ),
            catalog: "org.apache.iceberg.spark.SparkCatalog",
            f"{catalog}.type": "jdbc",
            f"{catalog}.uri": f"jdbc:postgresql://{pg.netloc}/lsbench_iceberg",
            f"{catalog}.jdbc.user": os.environ["LAKESOUL_PG_USERNAME"],
            f"{catalog}.jdbc.password": os.environ["LAKESOUL_PG_PASSWORD"],
            f"{catalog}.warehouse": f"s3://{BUCKET}/iceberg",
            f"{catalog}.io-impl": "org.apache.iceberg.aws.s3.S3FileIO",
            f"{catalog}.s3.endpoint": ENDPOINT,
            f"{catalog}.s3.path-style-access": "true",
            f"{catalog}.s3.access-key-id": ACCESS,
            f"{catalog}.s3.secret-access-key": SECRET,
            f"{catalog}.client.region": os.environ["AWS_REGION"],
        }

    def setup(self) -> None:
        self.spark.sql(f"CREATE NAMESPACE IF NOT EXISTS iceberg.{self.db}")

    def drop(self, table: str) -> None:
        self.spark.sql(f"DROP TABLE IF EXISTS iceberg.{self.db}.{table} PURGE")
        super().drop(table)

    def load(self, table: str, df: DataFrame, keys: list[str]) -> None:
        props = {
            "write.delete.mode": "merge-on-read",
            "write.update.mode": "merge-on-read",
            "write.merge.mode": "merge-on-read",
            **self.props,
        }
        options = ", ".join(f"'{k}' = '{v}'" for k, v in props.items())
        df.createOrReplaceTempView("changes")
        self.spark.sql(
            f"CREATE TABLE iceberg.{self.db}.{table} USING iceberg "
            f"TBLPROPERTIES ({options}) AS SELECT * FROM changes"
        )

    def upsert(self, table: str, df: DataFrame, keys: list[str]) -> None:
        df.createOrReplaceTempView("changes")
        self.spark.sql(merge_sql(f"iceberg.{self.db}.{table}", keys))

    def compact(self, table: str) -> None:
        self.spark.sql(
            f"CALL iceberg.system.rewrite_data_files(table => '{self.db}.{table}', "
            "options => map('delete-file-threshold', '1', 'min-input-files', '2'))"
        ).collect()

    def relation(self, table: str) -> str:
        return f"iceberg.{self.db}.{table}"


class Delta(Format):
    name = "delta"
    jars = ["delta-spark.jar", "delta-storage.jar"]
    variants = {"default": {"delta.enableDeletionVectors": "true"}}

    @staticmethod
    def conf() -> dict[str, str]:
        return {
            "spark.sql.extensions": "io.delta.sql.DeltaSparkSessionExtension",
            "spark.sql.catalog.spark_catalog": "org.apache.spark.sql.delta.catalog.DeltaCatalog",
        }

    def load(self, table: str, df: DataFrame, keys: list[str]) -> None:
        options = ", ".join(f"'{k}' = '{v}'" for k, v in self.props.items())
        df.createOrReplaceTempView("changes")
        self.spark.sql(
            f"CREATE TABLE {self.relation(table)} USING delta "
            f"TBLPROPERTIES ({options}) AS SELECT * FROM changes"
        )

    def upsert(self, table: str, df: DataFrame, keys: list[str]) -> None:
        df.createOrReplaceTempView("changes")
        self.spark.sql(merge_sql(self.relation(table), keys))

    def compact(self, table: str) -> None:
        self.spark.sql(f"OPTIMIZE {self.relation(table)}").collect()

    def relation(self, table: str) -> str:
        return f"delta.`{self.path(table)}`"


class Hudi(Format):
    name = "hudi"
    jars = ["hudi-spark.jar"]
    variants = {"default": {}}

    @staticmethod
    def conf() -> dict[str, str]:
        return {
            "spark.serializer": "org.apache.spark.serializer.KryoSerializer",
            "spark.kryo.registrator": "org.apache.spark.HoodieSparkKryoRegistrar",
            "spark.sql.extensions": "org.apache.spark.sql.hudi.HoodieSparkSessionExtension",
            "spark.sql.catalog.spark_catalog": (
                "org.apache.spark.sql.hudi.catalog.HoodieCatalog"
            ),
        }

    def _write(self, table: str, df: DataFrame, keys: list[str], op: str, mode: str) -> None:
        ordering = "seq" if "seq" in df.columns else keys[0]
        (
            df.write.format("hudi")
            .option("hoodie.table.name", table)
            .option("hoodie.datasource.write.table.type", "MERGE_ON_READ")
            .option("hoodie.datasource.write.recordkey.field", ",".join(keys))
            .option("hoodie.datasource.write.precombine.field", ordering)
            .option("hoodie.datasource.write.partitionpath.field", "")
            .option(
                "hoodie.datasource.write.keygenerator.class",
                "org.apache.hudi.keygen.NonpartitionedKeyGenerator",
            )
            .option("hoodie.index.type", "BUCKET")
            .option("hoodie.bucket.index.num.buckets", str(self.buckets))
            .option("hoodie.datasource.write.operation", op)
            .option("hoodie.bulkinsert.shuffle.parallelism", str(CPUS * 2))
            .option("hoodie.upsert.shuffle.parallelism", str(CPUS * 2))
            .mode(mode)
            .save(self.path(table))
        )

    def load(self, table: str, df: DataFrame, keys: list[str]) -> None:
        if keys:
            self._write(table, df, keys, "bulk_insert", "overwrite")
            return
        # A keyless Hudi table: copy-on-write base files, record keys generated.
        (
            df.write.format("hudi")
            .option("hoodie.table.name", table)
            .option("hoodie.datasource.write.table.type", "COPY_ON_WRITE")
            .option("hoodie.datasource.write.partitionpath.field", "")
            .option("hoodie.datasource.write.operation", "bulk_insert")
            .option("hoodie.bulkinsert.shuffle.parallelism", str(CPUS * 2))
            .mode("overwrite")
            .save(self.path(table))
        )

    def upsert(self, table: str, df: DataFrame, keys: list[str]) -> None:
        self._write(table, df, keys, "upsert", "append")

    def compact(self, table: str) -> None:
        self.spark.sql(
            f"CALL run_compaction(op => 'scheduleAndExecute', path => '{self.path(table)}', "
            "options => 'hoodie.compact.inline.max.delta.commits=1')"
        ).collect()

    def relation(self, table: str) -> str:
        view = f"{table}_view"
        self.spark.read.format("hudi").load(self.path(table)).createOrReplaceTempView(view)
        return view


FORMATS: dict[str, type[Format]] = {
    f.name: f for f in (LakeSoul, Paimon, Iceberg, Hudi, Delta)
}


class SparkEngine(Engine):
    """Presents a table format as an engine whose SQL runs in Spark."""

    def __init__(self, fmt: str, variant: str, buckets: int, db: str) -> None:
        super().__init__(variant, buckets, db)
        cls = FORMATS[fmt]
        if variant not in cls.variants:
            raise SystemExit(f"{fmt} variants: {', '.join(cls.variants)}")
        self.spark = session(cls, f"lsbench-{fmt}")
        self.format = cls(self.spark, variant, buckets, db)
        self.format.setup()

    def _read(self, source: str) -> DataFrame:
        return self.spark.read.parquet(source.replace("s3://", "s3a://"))

    def warm_up(self, source: str) -> None:
        """Start the JVM read path, so the first load is not charged for it."""
        self._read(source).limit(1000).collect()

    def load(self, table: str, source: str, keys: list[str]) -> None:
        self.format.load(table, self._read(source), keys)

    def upsert(self, table: str, source: str, keys: list[str]) -> None:
        self.format.upsert(table, self._read(source), keys)

    def query(self, sql: str) -> list[tuple]:
        return [tuple(row) for row in self.spark.sql(sql).collect()]

    def drop(self, table: str) -> None:
        self.format.drop(table)

    def compact(self, table: str) -> None:
        self.format.compact(table)

    def relation(self, table: str) -> str:
        return self.format.relation(table)

    def storage(self, table: str) -> dict[str, int]:
        return self.format.storage(table)

    def close(self) -> None:
        self.spark.stop()
