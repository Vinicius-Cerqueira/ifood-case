"""Normalize source schemas and append previously unseen file versions to Bronze."""

from __future__ import annotations

import logging
from dataclasses import dataclass

from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T

from batch.config import Config, PublicationBlocked

log = logging.getLogger(__name__)

MAX_EXACT_DOUBLE_INTEGER = 2**53

# January stores passenger_count and RatecodeID as doubles. Other months use integers.
# Check that the integer values fit exactly in a double before combining the schemas.
# Silver checks that conversion back to BIGINT is lossless.

BRONZE_COLUMNS: dict[str, str] = {
    "VendorID": "BIGINT",
    "tpep_pickup_datetime": "TIMESTAMP_NTZ",
    "tpep_dropoff_datetime": "TIMESTAMP_NTZ",
    "passenger_count": "DOUBLE",
    "trip_distance": "DOUBLE",
    "RatecodeID": "DOUBLE",
    "store_and_fwd_flag": "STRING",
    "PULocationID": "BIGINT",
    "DOLocationID": "BIGINT",
    "payment_type": "BIGINT",
    "fare_amount": "DOUBLE",
    "extra": "DOUBLE",
    "mta_tax": "DOUBLE",
    "tip_amount": "DOUBLE",
    "tolls_amount": "DOUBLE",
    "improvement_surcharge": "DOUBLE",
    "total_amount": "DOUBLE",
    "congestion_surcharge": "DOUBLE",
    "airport_fee": "DOUBLE",
}
REQUIRED_COLUMNS = [
    "VendorID",
    "passenger_count",
    "total_amount",
    "tpep_pickup_datetime",
    "tpep_dropoff_datetime",
]
LINEAGE_COLUMNS = {"source_file": "STRING", "sha256": "STRING", "ingested_at": "TIMESTAMP"}

_INTEGER_TYPES = (T.ByteType, T.ShortType, T.IntegerType, T.LongType)
_INPUT_TYPES = {
    "BIGINT": _INTEGER_TYPES,
    "DOUBLE": (*_INTEGER_TYPES, T.FloatType, T.DoubleType),
    "TIMESTAMP_NTZ": (T.TimestampNTZType,),
    "STRING": (T.StringType,),
}


@dataclass(frozen=True)
class BronzeCast:
    destination: str  # Target column
    source: str | None  # Missing optional fields become NULL.
    data_type: str
    check_precision: bool  # Check the exact integer range before casting to DOUBLE.


def plan_bronze_casts(schema: T.StructType, ignore: tuple[str, ...] = ()) -> list[BronzeCast]:
    """Plan compatible casts from schema metadata alone.

    Reject unexpected fields, missing required fields, case collisions, timestamps with
    time zones and incompatible numeric types. Shared by batch and SDP."""
    by_name = {}
    for field in schema.fields:
        if field.name in ignore:
            continue
        key = field.name.lower()
        if key in by_name:
            raise PublicationBlocked([f"columns that differ only in case: {field.name}"])
        by_name[key] = field

    allowed = {c.lower() for c in BRONZE_COLUMNS}
    reasons = [f"unexpected column: {c.name}" for k, c in by_name.items() if k not in allowed]
    reasons += [f"missing required column: {c}" for c in REQUIRED_COLUMNS if c.lower() not in by_name]

    plan = []
    for name, data_type in BRONZE_COLUMNS.items():
        field = by_name.get(name.lower())
        if field is None:
            plan.append(BronzeCast(name, None, data_type, False))
            continue
        source = field.dataType
        if not isinstance(source, _INPUT_TYPES[data_type]):
            reasons.append(
                f"incompatible type in {field.name}: {source.simpleString()} -> {data_type.lower()}"
            )
            continue
        check_exact = data_type == "DOUBLE" and isinstance(source, _INTEGER_TYPES)
        plan.append(BronzeCast(name, field.name, data_type, check_exact))

    if reasons:
        raise PublicationBlocked(reasons)
    return plan


def precision_violations(plan: list[BronzeCast]) -> dict[str, Column]:
    """Check the exact integer range before casting. abs() can overflow for BIGINT_MIN."""
    limit = MAX_EXACT_DOUBLE_INTEGER
    return {
        cast.source: ~F.col(f"`{cast.source}`").between(-limit, limit)
        for cast in plan
        if cast.source is not None and cast.check_precision
    }


def project_bronze(df: DataFrame, plan: list[BronzeCast]) -> DataFrame:
    """Use the same column order, names and typed NULLs for batch and streaming."""
    columns = []
    for cast in plan:
        value = F.lit(None) if cast.source is None else F.col(f"`{cast.source}`")
        columns.append(value.cast(cast.data_type).alias(cast.destination))
    return df.select(*columns)


def with_lineage(df: DataFrame, file_name: str, sha256: str) -> DataFrame:
    return df.select(
        "*",
        F.lit(file_name).alias("source_file"),
        F.lit(sha256).alias("sha256"),
        F.current_timestamp().alias("ingested_at"),
    )


def normalize_bronze(df: DataFrame) -> DataFrame:
    """Check all precision-sensitive fields in one batch action before writing."""
    plan = plan_bronze_casts(df.schema)
    checks = precision_violations(plan)
    if checks:
        counts = [F.count(F.when(invalid, 1)).alias(name) for name, invalid in checks.items()]
        totals = df.agg(*counts).first().asDict()
        outside = [f"{c}: {n} values without an exact DOUBLE representation" for c, n in totals.items() if n]
        if outside:
            raise PublicationBlocked(outside)
    return project_bronze(df, plan)


def bronze_schema_ddl() -> str:
    columns = {**BRONZE_COLUMNS, **LINEAGE_COLUMNS}
    return ", ".join(f"`{name}` {dtype}" for name, dtype in columns.items())


def ensure_bronze_table(spark: SparkSession, table: str) -> None:
    spark.sql(
        f"CREATE TABLE IF NOT EXISTS {table} ({bronze_schema_ddl()}) "
        "USING DELTA TBLPROPERTIES ('delta.appendOnly' = 'true')"
    )


def version_in_bronze(spark: SparkSession, table: str, file_name: str, sha256: str) -> bool:
    return bool(
        spark.table(table)
        .where((F.col("source_file") == file_name) & (F.col("sha256") == sha256))
        .limit(1)
        .count()
    )


def ingest_bronze(spark: SparkSession, cfg: Config, file_name: str, sha256: str, path: str) -> bool:
    """Append an unseen file version. Return False on an identical replay.

    The existence check and append are separate operations. The job serializes its own
    runs. Publication checks detect duplicate loads from other concurrent writers."""
    ensure_bronze_table(spark, cfg.bronze)
    if version_in_bronze(spark, cfg.bronze, file_name, sha256):
        log.info("Bronze already contains %s (%s); nothing inserted", file_name, sha256)
        return False
    rows = normalize_bronze(spark.read.parquet(path))
    with_lineage(rows, file_name, sha256).write.mode("append").saveAsTable(cfg.bronze)
    log.info("Bronze received %s (%s)", file_name, sha256)
    return True
